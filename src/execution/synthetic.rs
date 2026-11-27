//! Independent synthetic counterparty. Its pool points to a disposable
//! broker-only database. This module has no Parity execution storage access.
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
    time::Duration,
};

use anyhow::{Result, bail, ensure};
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, types::Json};
use uuid::Uuid;

use super::{
    Account, AccountReport, Broker, BrokerAction, Capabilities, Dispatch, Disposition, Fill,
    Lookup, PreSend, REPORT_LIMIT, Rejection, Report, ReportedPosition, Response, Session, Side,
    Status, Validity,
};
use crate::market_data::Decimal;

#[derive(Clone, Copy, Default)]
pub struct Script {
    pub lose_response: bool,
    pub reject_place: bool,
    pub place_rejection: Option<Rejection>,
    pub rate_limit: bool,
    pub before_mutation_fill: Option<(i64, i64)>,
    pub immediate_fill: Option<(i64, i64)>,
    pub delay: Duration,
}

pub struct SyntheticBroker {
    pool: PgPool,
    searchable: bool,
    control: Mutex<Control>,
    mobile_ioc_prices: HashMap<Uuid, i64>,
}

#[derive(Default)]
struct Control {
    disconnected: bool,
    scripts: VecDeque<Script>,
}

impl SyntheticBroker {
    pub fn new(pool: PgPool, searchable: bool) -> Self {
        Self {
            pool,
            searchable,
            control: Mutex::new(Control::default()),
            mobile_ioc_prices: HashMap::new(),
        }
    }

    pub fn with_mobile_ioc_prices(mut self, prices: HashMap<Uuid, i64>) -> Self {
        self.mobile_ioc_prices = prices;
        self
    }

    pub async fn initialize(conn: &mut PgConnection) -> Result<()> {
        sqlx::raw_sql(
            "CREATE SCHEMA synthetic_broker;
             CREATE TABLE synthetic_broker.orders (
                account uuid NOT NULL, id uuid NOT NULL, side text NOT NULL,
                listing uuid NOT NULL, currency uuid NOT NULL, quantity_scale smallint NOT NULL,
                product text NOT NULL, signed_prices boolean NOT NULL,
                reports jsonb NOT NULL CHECK (jsonb_array_length(reports) BETWEEN 1 AND 128),
                PRIMARY KEY(account,id)
             );
             CREATE TABLE synthetic_broker.account_fence (account uuid PRIMARY KEY,tenant uuid NOT NULL);
             CREATE TABLE synthetic_broker.account_observation (
                 account uuid PRIMARY KEY,
                 payload jsonb NOT NULL CHECK(octet_length(payload::text)<=8192)
             );
             CREATE INDEX synthetic_positions ON synthetic_broker.orders(account,listing,product);
             CREATE TABLE synthetic_broker.mutations (
                account uuid NOT NULL, command uuid NOT NULL, broker_order uuid NOT NULL,
                FOREIGN KEY (account,broker_order) REFERENCES synthetic_broker.orders
             );
             CREATE INDEX synthetic_correlation ON synthetic_broker.mutations(account,command);
             REVOKE ALL ON SCHEMA synthetic_broker FROM PUBLIC;
             GRANT USAGE ON SCHEMA synthetic_broker TO parity_test_broker;
             GRANT SELECT,INSERT ON ALL TABLES IN SCHEMA synthetic_broker TO parity_test_broker;
             GRANT UPDATE (reports) ON synthetic_broker.orders TO parity_test_broker;
             GRANT UPDATE (tenant) ON synthetic_broker.account_fence TO parity_test_broker;",
        )
        .execute(conn)
        .await?;
        Ok(())
    }

    pub fn script(&self, script: Script) -> Result<()> {
        let mut state = self.control.lock().unwrap();
        ensure!(state.scripts.len() < 64, "synthetic script limit reached");
        state.scripts.push_back(script);
        Ok(())
    }

    pub fn disconnect(&self, disconnected: bool) {
        self.control.lock().unwrap().disconnected = disconnected;
    }

    async fn change(&self, request: Dispatch, script: Script) -> Result<Vec<Report>> {
        let mut tx = self.pool.begin().await?;
        lock_account(&mut tx, request.account).await?;
        let mut reports = match request.action {
            BrokerAction::Place { side, terms } => {
                // Deliberately permit duplicate external effects if a client
                // resends. Correlation lookup can therefore detect ambiguity.
                let id = Uuid::new_v4();
                let mut rejection = script
                    .place_rejection
                    .or(script.reject_place.then_some(Rejection::Margin));
                let product = terms.instruction.product.code();
                if let Some(expected) = terms.reduce_from {
                    let position: i64 = sqlx::query_scalar(
                        "SELECT coalesce(sum((reports->-1->>'cumulative')::bigint
                            * CASE side WHEN 'buy' THEN 1 ELSE -1 END),0)::bigint FROM synthetic_broker.orders
                         WHERE account=$1 AND listing=$2 AND product=$3 AND currency=$4 AND quantity_scale=$5",
                    ).bind(request.account.id).bind(request.listing).bind(product).bind(request.currency)
                      .bind(i16::from(request.quantity_scale)).fetch_one(&mut *tx).await?;
                    if position != expected
                        || (position > 0) != (side == Side::Sell)
                        || position.unsigned_abs() < terms.total as u64
                    {
                        rejection = Some(Rejection::PositionChanged);
                    }
                }
                let status = if rejection.is_some() {
                    Status::Rejected
                } else {
                    Status::Registered
                };
                let report = Report {
                    account: request.account,
                    listing: request.listing,
                    order: id,
                    venue_order: None,
                    sequence: 1,
                    effective_at: request.sent_at,
                    terms_revision: 1,
                    terms,
                    status,
                    cumulative: 0,
                    remaining: if rejection.is_some() { 0 } else { terms.total },
                    fill: None,
                    trigger_observed: None,
                    outcome: Some((
                        request.command,
                        rejection.map_or(Disposition::Accepted, Disposition::Rejected),
                    )),
                };
                let mut reports = vec![report];
                if rejection.is_none() {
                    if terms.instruction.order_type.is_stop() {
                        let mut waiting = next(&reports, request.sent_at)?;
                        waiting.status = Status::AwaitingTrigger;
                        reports.push(waiting);
                    } else if let Some((quantity, price)) = script.immediate_fill.or_else(|| {
                        (terms.instruction.validity == Validity::Ioc).then_some(())?;
                        let reference = *self.mobile_ioc_prices.get(&request.listing)?;
                        if terms.limit.is_some_and(|limit| match side {
                            Side::Buy => reference > limit,
                            Side::Sell => reference < limit,
                        }) {
                            return None;
                        }
                        Some((terms.total, reference))
                    }) {
                        push_fill(
                            &mut reports,
                            side,
                            quantity,
                            price,
                            request.sent_at,
                            request.signed_prices,
                        )?;
                    }
                    if terms.instruction.validity == Validity::Ioc
                        && !reports.last().unwrap().status.terminal()
                    {
                        let mut expired = next(&reports, request.sent_at)?;
                        expired.status = Status::Expired;
                        expired.remaining = 0;
                        reports.push(expired);
                    }
                }
                sqlx::query(
                    "INSERT INTO synthetic_broker.orders
                    (account,id,side,listing,currency,quantity_scale,product,signed_prices,reports)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                )
                .bind(request.account.id)
                .bind(id)
                .bind(match side {
                    Side::Buy => "buy",
                    Side::Sell => "sell",
                })
                .bind(request.listing)
                .bind(request.currency)
                .bind(i16::from(request.quantity_scale))
                .bind(product)
                .bind(request.signed_prices)
                .bind(Json(&reports))
                .execute(&mut *tx)
                .await?;
                reports
            }
            BrokerAction::Amend { broker_order, .. } | BrokerAction::Cancel { broker_order } => {
                let (mut ledger, side, signed_prices) =
                    lock(&mut tx, request.account, broker_order).await?;
                ensure!(
                    ledger.len() <= REPORT_LIMIT - 3,
                    "synthetic report capacity"
                );
                let original = ledger.len();
                if let Some((quantity, price)) = script.before_mutation_fill {
                    push_fill(
                        &mut ledger,
                        side,
                        quantity,
                        price,
                        request.sent_at,
                        signed_prices,
                    )?;
                }
                let mut report = next(&ledger, request.sent_at)?;
                let disposition = if report.status.terminal() {
                    Disposition::Rejected(Rejection::AlreadyClosed)
                } else {
                    match request.action {
                        BrokerAction::Amend { terms, .. } if terms.total <= report.cumulative => {
                            Disposition::Rejected(Rejection::InvalidTotal)
                        }
                        BrokerAction::Amend { terms, .. }
                            if !terms.instruction.prices(
                                side,
                                report.terms,
                                terms,
                                report.status,
                            ) =>
                        {
                            Disposition::Rejected(Rejection::TriggerAmendment)
                        }
                        BrokerAction::Amend { terms, .. } => {
                            report.terms_revision += 1;
                            report.terms = terms;
                            report.remaining = terms.total - report.cumulative;
                            Disposition::Accepted
                        }
                        BrokerAction::Cancel { .. } => {
                            report.status = Status::Canceled;
                            report.remaining = 0;
                            Disposition::Accepted
                        }
                        BrokerAction::Place { .. } => unreachable!(),
                    }
                };
                report.outcome = Some((request.command, disposition));
                ledger.push(report);
                save(&mut tx, &ledger).await?;
                ledger.split_off(original)
            }
        };
        sqlx::query("INSERT INTO synthetic_broker.mutations VALUES($1,$2,$3)")
            .bind(request.account.id)
            .bind(request.command)
            .bind(reports[0].order)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        // Dispatch may return the mutation before the concurrent fill appears.
        reports.reverse();
        Ok(reports)
    }

    pub async fn fill(
        &self,
        account: Account,
        id: Uuid,
        quantity: i64,
        price: i64,
        at: DateTime<Utc>,
    ) -> Result<Report> {
        let mut tx = self.pool.begin().await?;
        lock_account(&mut tx, account).await?;
        let (mut ledger, side, signed_prices) = lock(&mut tx, account, id).await?;
        push_fill(&mut ledger, side, quantity, price, at, signed_prices)?;
        save(&mut tx, &ledger).await?;
        tx.commit().await?;
        Ok(ledger.pop().unwrap())
    }

    pub async fn venue_accept(
        &self,
        account: Account,
        id: Uuid,
        at: DateTime<Utc>,
    ) -> Result<Report> {
        self.venue_transition(account, id, at, Status::Working)
            .await
    }

    pub async fn expire(&self, account: Account, id: Uuid, at: DateTime<Utc>) -> Result<Report> {
        self.venue_transition(account, id, at, Status::Expired)
            .await
    }

    pub async fn observe(
        &self,
        account: Account,
        id: Uuid,
        price: i64,
        at: DateTime<Utc>,
    ) -> Result<Option<Report>> {
        let mut tx = self.pool.begin().await?;
        lock_account(&mut tx, account).await?;
        let (mut ledger, side, signed_prices) = lock(&mut tx, account, id).await?;
        let mut report = next(&ledger, at)?;
        if report.status != Status::AwaitingTrigger || !report.terms.triggered(side, price) {
            return Ok(None);
        }
        ensure!(
            price > 0 || signed_prices,
            "synthetic observation violates price sign"
        );
        report.status = Status::Triggered;
        report.trigger_observed = Some(price);
        ledger.push(report.clone());
        save(&mut tx, &ledger).await?;
        tx.commit().await?;
        Ok(Some(report))
    }

    async fn venue_transition(
        &self,
        account: Account,
        id: Uuid,
        at: DateTime<Utc>,
        status: Status,
    ) -> Result<Report> {
        let mut tx = self.pool.begin().await?;
        lock_account(&mut tx, account).await?;
        let (mut ledger, _, _) = lock(&mut tx, account, id).await?;
        let mut report = next(&ledger, at)?;
        ensure!(!report.status.terminal(), "synthetic order is closed");
        if status == Status::Working {
            ensure!(
                matches!(report.status, Status::Registered | Status::Triggered),
                "venue already observed"
            );
            report.venue_order = Some(Uuid::new_v4());
        } else {
            report.remaining = 0;
        }
        report.status = status;
        ledger.push(report.clone());
        save(&mut tx, &ledger).await?;
        tx.commit().await?;
        Ok(report)
    }

    async fn read(&self, request: Lookup) -> Result<Option<Vec<Report>>> {
        let id = if let Some(id) = request.broker_order {
            id
        } else if let Some(command) = request.command.filter(|_| self.searchable) {
            let ids: Vec<Uuid> = sqlx::query_scalar(
                "SELECT DISTINCT broker_order FROM synthetic_broker.mutations
                 WHERE account=$1 AND command=$2 LIMIT 2",
            )
            .bind(request.account.id)
            .bind(command)
            .fetch_all(&self.pool)
            .await?;
            let [id] = ids.as_slice() else {
                return Ok(None);
            };
            *id
        } else {
            return Ok(None);
        };
        let result: Option<Json<Vec<Report>>> = sqlx::query_scalar(
            "SELECT reports FROM synthetic_broker.orders WHERE account=$1 AND id=$2",
        )
        .bind(request.account.id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(result
            .filter(|Json(reports)| {
                reports
                    .first()
                    .is_some_and(|r| r.account == request.account)
            })
            .map(|Json(reports)| reports))
    }

    async fn read_account(&self, account: Account, listing: Uuid) -> Result<Option<AccountReport>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let observation: Option<Json<AccountReport>> = sqlx::query_scalar(
            "SELECT payload FROM synthetic_broker.account_observation WHERE account=$1",
        )
        .bind(account.id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(Json(mut report)) = observation else {
            return Ok(None);
        };
        // Derive positions from the simulated broker's committed fills. The
        // pass-through balance and holdings data are separate source facts.
        let rows: Vec<(Uuid, i16, String, i64)> = sqlx::query_as(
            "SELECT currency,quantity_scale,product,sum((reports->-1->>'cumulative')::bigint
                    * CASE side WHEN 'buy' THEN 1 ELSE -1 END)::bigint
             FROM synthetic_broker.orders WHERE account=$1 AND listing=$2
             GROUP BY currency,quantity_scale,product LIMIT 33",
        )
        .bind(account.id)
        .bind(listing)
        .fetch_all(&mut *tx)
        .await?;
        ensure!(
            rows.len() <= 32,
            "synthetic position response exceeds budget"
        );
        report.positions = rows
            .into_iter()
            .map(|(currency, scale, product, quantity)| {
                Ok(ReportedPosition {
                    listing,
                    currency,
                    product: serde_json::from_value(serde_json::Value::String(product))?,
                    quantity: Decimal::new(i128::from(quantity), scale.try_into()?),
                })
            })
            .collect::<Result<_>>()?;
        report.holdings.retain(|holding| holding.listing == listing);
        tx.commit().await?;
        Ok(Some(report))
    }
}

impl Broker for SyntheticBroker {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            day_limit: true,
            amend_total: true,
            cancel: true,
            lookup_by_command: self.searchable,
            market: true,
            stop_limit: true,
            stop_market: true,
            ioc: true,
            financing: true,
            signed_commodity_futures: true,
            position_exit: true,
        }
    }

    fn session(&self) -> Session {
        if self.control.lock().unwrap().disconnected {
            Session::Interrupted
        } else {
            Session::Available
        }
    }

    async fn mutate(&self, request: Dispatch) -> Response {
        let script = {
            let mut control = self.control.lock().unwrap();
            if control.disconnected {
                return Response::NotSent(PreSend::Session);
            }
            control.scripts.pop_front().unwrap_or_default()
        };
        if script.rate_limit {
            return Response::NotSent(PreSend::RateLimited);
        }
        match self.change(request, script).await {
            Ok(reports) => {
                if !script.delay.is_zero() {
                    tokio::time::sleep(script.delay).await;
                }
                if script.lose_response {
                    Response::Unknown
                } else {
                    Response::Reports(reports)
                }
            }
            Err(_) => Response::Unknown,
        }
    }

    async fn lookup(&self, request: Lookup) -> Option<Vec<Report>> {
        if self.session() == Session::Interrupted {
            return None;
        }
        self.read(request).await.ok().flatten()
    }

    async fn account_report(&self, account: Account, listing: Uuid) -> Option<AccountReport> {
        if self.session() == Session::Interrupted {
            return None;
        }
        self.read_account(account, listing).await.ok().flatten()
    }
}

async fn lock_account(conn: &mut PgConnection, account: Account) -> Result<()> {
    let owner:Uuid=sqlx::query_scalar(
        "INSERT INTO synthetic_broker.account_fence(account,tenant) VALUES($1,$2)
         ON CONFLICT(account) DO UPDATE SET tenant=synthetic_broker.account_fence.tenant RETURNING tenant",
    ).bind(account.id).bind(account.tenant).fetch_one(conn).await?;
    ensure!(owner == account.tenant, "synthetic tenant mismatch");
    Ok(())
}

async fn lock(
    conn: &mut PgConnection,
    account: Account,
    id: Uuid,
) -> Result<(Vec<Report>, Side, bool)> {
    let (Json(ledger), side,signed_prices): (Json<Vec<Report>>, String,bool) = sqlx::query_as(
        "SELECT reports,side,signed_prices FROM synthetic_broker.orders WHERE account=$1 AND id=$2 FOR UPDATE",
    )
    .bind(account.id)
    .bind(id)
    .fetch_one(conn)
    .await?;
    ensure!(ledger[0].account == account, "synthetic tenant mismatch");
    Ok((
        ledger,
        if side == "buy" { Side::Buy } else { Side::Sell },
        signed_prices,
    ))
}

fn next(ledger: &[Report], at: DateTime<Utc>) -> Result<Report> {
    ensure!(ledger.len() < REPORT_LIMIT, "synthetic report capacity");
    let mut report = ledger.last().unwrap().clone();
    report.sequence += 1;
    report.effective_at = at;
    report.fill = None;
    report.trigger_observed = None;
    report.outcome = None;
    Ok(report)
}

fn push_fill(
    ledger: &mut Vec<Report>,
    side: Side,
    quantity: i64,
    price: i64,
    at: DateTime<Utc>,
    signed_prices: bool,
) -> Result<()> {
    let mut report = next(ledger, at)?;
    ensure!(
        !report.status.terminal() && quantity > 0 && quantity <= report.remaining,
        "synthetic fill quantity exceeds the remaining amount"
    );
    if !(price > 0 || signed_prices)
        || !report.terms.price_allowed(side, price)
        || report.terms.instruction.order_type.is_stop() && !report.status.activated()
    {
        bail!("synthetic fill violates limit");
    }
    report.cumulative += quantity;
    report.remaining -= quantity;
    report.status = if report.remaining == 0 {
        Status::Filled
    } else {
        Status::Partial
    };
    report.fill = Some(Fill {
        id: Uuid::new_v4(),
        quantity,
        price,
    });
    ledger.push(report);
    Ok(())
}

async fn save(conn: &mut PgConnection, ledger: &[Report]) -> Result<()> {
    sqlx::query("UPDATE synthetic_broker.orders SET reports=$3 WHERE account=$1 AND id=$2")
        .bind(ledger[0].account.id)
        .bind(ledger[0].order)
        .bind(Json(ledger))
        .execute(conn)
        .await?;
    Ok(())
}
