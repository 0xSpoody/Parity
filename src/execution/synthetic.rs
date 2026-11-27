//! Independent synthetic counterparty. Its pool points to a disposable
//! broker-only database. This module has no Parity execution storage access.
use std::{collections::VecDeque, sync::Mutex, time::Duration};

use anyhow::{Result, bail, ensure};
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, types::Json};
use uuid::Uuid;

use super::{
    Account, Broker, BrokerAction, Capabilities, Dispatch, Disposition, Fill, Lookup, PreSend,
    REPORT_LIMIT, Rejection, Report, Response, Session, Side, Status,
};

#[derive(Clone, Copy, Default)]
pub struct Script {
    pub lose_response: bool,
    pub reject_place: bool,
    pub rate_limit: bool,
    pub before_mutation_fill: Option<(i64, i64)>,
    pub delay: Duration,
}

pub struct SyntheticBroker {
    pool: PgPool,
    searchable: bool,
    control: Mutex<Control>,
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
        }
    }

    pub async fn initialize(conn: &mut PgConnection) -> Result<()> {
        sqlx::raw_sql(
            "CREATE SCHEMA synthetic_broker;
             CREATE TABLE synthetic_broker.orders (
                account uuid NOT NULL, id uuid NOT NULL, side text NOT NULL,
                reports jsonb NOT NULL CHECK (jsonb_array_length(reports) BETWEEN 1 AND 128),
                PRIMARY KEY(account,id)
             );
             CREATE TABLE synthetic_broker.mutations (
                account uuid NOT NULL, command uuid NOT NULL, broker_order uuid NOT NULL,
                FOREIGN KEY (account,broker_order) REFERENCES synthetic_broker.orders
             );
             CREATE INDEX synthetic_correlation ON synthetic_broker.mutations(account,command);
             REVOKE ALL ON SCHEMA synthetic_broker FROM PUBLIC;
             GRANT USAGE ON SCHEMA synthetic_broker TO parity_test_broker;
             GRANT SELECT,INSERT ON ALL TABLES IN SCHEMA synthetic_broker TO parity_test_broker;
             GRANT UPDATE (reports) ON synthetic_broker.orders TO parity_test_broker;",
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
        let mut reports = match request.action {
            BrokerAction::Place { side, terms } => {
                // Deliberately permit duplicate external effects if a client
                // resends. Correlation lookup can therefore detect ambiguity.
                let id = Uuid::new_v4();
                let status = if script.reject_place {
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
                    remaining: if script.reject_place { 0 } else { terms.total },
                    fill: None,
                    outcome: Some((
                        request.command,
                        if script.reject_place {
                            Disposition::Rejected(Rejection::Margin)
                        } else {
                            Disposition::Accepted
                        },
                    )),
                };
                sqlx::query("INSERT INTO synthetic_broker.orders VALUES ($1,$2,$3,$4)")
                    .bind(request.account.id)
                    .bind(id)
                    .bind(match side {
                        Side::Buy => "buy",
                        Side::Sell => "sell",
                    })
                    .bind(Json([&report]))
                    .execute(&mut *tx)
                    .await?;
                vec![report]
            }
            BrokerAction::Amend { broker_order, .. } | BrokerAction::Cancel { broker_order } => {
                let (mut ledger, side) = lock(&mut tx, request.account, broker_order).await?;
                ensure!(
                    ledger.len() <= REPORT_LIMIT - 3,
                    "synthetic report capacity"
                );
                let original = ledger.len();
                if let Some((quantity, price)) = script.before_mutation_fill {
                    push_fill(&mut ledger, side, quantity, price, request.sent_at)?;
                }
                let mut report = next(&ledger, request.sent_at)?;
                let disposition = if report.status.terminal() {
                    Disposition::Rejected(Rejection::AlreadyClosed)
                } else {
                    match request.action {
                        BrokerAction::Amend { terms, .. } if terms.total <= report.cumulative => {
                            Disposition::Rejected(Rejection::InvalidTotal)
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
        let (mut ledger, side) = lock(&mut tx, account, id).await?;
        push_fill(&mut ledger, side, quantity, price, at)?;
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

    async fn venue_transition(
        &self,
        account: Account,
        id: Uuid,
        at: DateTime<Utc>,
        status: Status,
    ) -> Result<Report> {
        let mut tx = self.pool.begin().await?;
        let (mut ledger, _) = lock(&mut tx, account, id).await?;
        let mut report = next(&ledger, at)?;
        ensure!(!report.status.terminal(), "synthetic order is closed");
        if status == Status::Working {
            ensure!(
                report.status == Status::Registered,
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
        Ok(result.map(|Json(reports)| reports))
    }
}

impl Broker for SyntheticBroker {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            day_limit: true,
            amend_total: true,
            cancel: true,
            lookup_by_command: self.searchable,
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
}

async fn lock(conn: &mut PgConnection, account: Account, id: Uuid) -> Result<(Vec<Report>, Side)> {
    let (Json(ledger), side): (Json<Vec<Report>>, String) = sqlx::query_as(
        "SELECT reports,side FROM synthetic_broker.orders WHERE account=$1 AND id=$2 FOR UPDATE",
    )
    .bind(account.id)
    .bind(id)
    .fetch_one(conn)
    .await?;
    ensure!(ledger[0].account == account, "synthetic tenant mismatch");
    Ok((ledger, if side == "buy" { Side::Buy } else { Side::Sell }))
}

fn next(ledger: &[Report], at: DateTime<Utc>) -> Result<Report> {
    ensure!(ledger.len() < REPORT_LIMIT, "synthetic report capacity");
    let mut report = ledger.last().unwrap().clone();
    report.sequence += 1;
    report.effective_at = at;
    report.fill = None;
    report.outcome = None;
    Ok(report)
}

fn push_fill(
    ledger: &mut Vec<Report>,
    side: Side,
    quantity: i64,
    price: i64,
    at: DateTime<Utc>,
) -> Result<()> {
    let mut report = next(ledger, at)?;
    ensure!(
        !report.status.terminal() && quantity > 0 && quantity <= report.remaining,
        "synthetic fill quantity exceeds the remaining amount"
    );
    if price <= 0
        || match side {
            Side::Buy => price > report.terms.limit,
            Side::Sell => price < report.terms.limit,
        }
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
