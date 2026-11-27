use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::types::Json;
use uuid::Uuid;

use super::{
    Account, Broker, CommandState, Denial, Engine, ExecutionStore, Instruction, OrderType,
    Principal, Product, Projection, Receipt, Status, Validity, store::authorize,
    synthetic::SyntheticBroker,
};

#[derive(Serialize)]
pub struct Ticket {
    pub publication: i64,
    pub specification: Uuid,
    pub currency: Uuid,
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub tick: String,
    pub lot: String,
    pub maximum: String,
    pub signed_prices: bool,
    pub orders_enabled: bool,
    pub cancellations_enabled: bool,
    pub choices: Vec<Instruction>,
}

#[derive(Serialize)]
pub struct OrderView {
    pub instrument: Uuid,
    pub listing: Uuid,
    pub currency: Uuid,
    pub quantity_scale: u8,
    pub price_scale: u8,
    pub id: Uuid,
    pub version: i64,
    pub status: Status,
    pub quality: super::Quality,
    pub side: super::Side,
    pub instruction: Instruction,
    pub quantity: String,
    pub filled: String,
    pub lot: String,
    pub tick: String,
    pub signed_prices: bool,
    pub limit: Option<String>,
    pub trigger: Option<String>,
    pub exchange_accepted: bool,
    pub action_pending: bool,
}

#[derive(Serialize)]
pub struct CommandView {
    pub key: Uuid,
    pub receipt: Receipt,
    pub state: &'static str,
    pub disposition: Option<String>,
    pub armed_at: Option<DateTime<Utc>>,
}

impl CommandView {
    pub(crate) fn state(state: CommandState) -> &'static str {
        match state {
            CommandState::Accepted => "accepted",
            CommandState::Armed => "armed",
            CommandState::Unknown => "unknown",
            CommandState::Escalated => "escalated",
            CommandState::Resolved => "resolved",
            CommandState::Denied => "denied",
        }
    }
}

#[derive(Serialize, sqlx::FromRow)]
pub struct AuditEvent {
    pub id: Uuid,
    pub sequence: i64,
    pub version: i16,
    pub kind: String,
    pub recorded_at: DateTime<Utc>,
    pub payload: serde_json::Value,
}

impl ExecutionStore {
    /// Current read grants used at mobile connection and discovery boundaries.
    pub async fn mobile_listings(&self, actor: Principal, account: Account) -> Result<Vec<Uuid>> {
        let listings = sqlx::query_scalar(
            "SELECT listing FROM execution.account_grant
             WHERE tenant=$1 AND account=$2 AND principal=$3 AND may_read AND NOT revoked
             AND expires_at>statement_timestamp() ORDER BY listing LIMIT 2049",
        )
        .bind(account.tenant)
        .bind(account.id)
        .bind(actor.0)
        .fetch_all(&self.pool)
        .await?;
        ensure!((1..=2048).contains(&listings.len()), Denial::Unauthorized);
        Ok(listings)
    }

    pub async fn mobile_orders(
        &self,
        actor: Principal,
        account: Account,
        after: Uuid,
        id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<OrderView>> {
        ensure!((1..=32).contains(&limit), "invalid order page");
        let rows: Vec<(Json<Projection>, Json<super::Binding>, bool)> = sqlx::query_as(
            "SELECT o.projection,o.binding,EXISTS(SELECT FROM execution.command c WHERE c.order_id=o.id
                 AND c.state IN ('accepted','armed','unknown','escalated'))
             FROM execution.orders o JOIN execution.account_grant g USING (tenant,account,listing)
             WHERE o.tenant=$1 AND o.account=$2 AND g.principal=$3 AND NOT g.revoked AND g.may_read
               AND g.expires_at>clock_timestamp() AND o.id>$4 AND ($5::uuid IS NULL OR o.id=$5)
             ORDER BY o.id LIMIT $6",
        ).bind(account.tenant).bind(account.id).bind(actor.0).bind(after).bind(id).bind(limit)
            .fetch_all(&self.pool).await?;
        Ok(rows
            .into_iter()
            .map(|(Json(p), Json(b), pending)| OrderView {
                instrument: b.instrument,
                listing: b.listing,
                currency: b.currency,
                quantity_scale: b.precision.quantity_scale,
                price_scale: b.precision.price_scale,
                id: p.order,
                version: p.version,
                status: p.status,
                quality: p.quality,
                side: p.side,
                instruction: p.working.instruction,
                quantity: p.working.total.to_string(),
                filled: p.filled.to_string(),
                lot: b.lot.to_string(),
                tick: b.precision.tick.to_string(),
                signed_prices: b.asset == Some(super::ExecutionAsset::CommodityFuture),
                limit: p.working.limit.map(|v| v.to_string()),
                trigger: p.working.trigger.map(|v| v.to_string()),
                exchange_accepted: p.venue_order.is_some(),
                action_pending: pending,
            })
            .collect())
    }

    pub async fn mobile_events(
        &self,
        actor: Principal,
        account: Account,
        order: Uuid,
        after: i64,
    ) -> Result<Vec<AuditEvent>> {
        Ok(sqlx::query_as(
            "SELECT e.id,e.sequence,e.version,e.kind,e.recorded_at,e.payload
             FROM execution.outbox e JOIN execution.orders o ON o.id=e.order_id
             JOIN execution.account_grant g USING (tenant,account,listing)
             WHERE o.tenant=$1 AND o.account=$2 AND g.principal=$3 AND NOT g.revoked AND g.may_read
               AND g.expires_at>clock_timestamp() AND o.id=$4 AND e.sequence>$5
             ORDER BY e.sequence LIMIT 24",
        )
        .bind(account.tenant)
        .bind(account.id)
        .bind(actor.0)
        .bind(order)
        .bind(after)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn mobile_commands(
        &self,
        actor: Principal,
        account: Account,
        key: Option<Uuid>,
    ) -> Result<Vec<CommandView>> {
        type Row = (
            Uuid,
            Uuid,
            Uuid,
            DateTime<Utc>,
            CommandState,
            Option<String>,
            Option<DateTime<Utc>>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT c.key,c.id,c.order_id,c.accepted_at,c.state,c.disposition,a.armed_at FROM execution.command c
             JOIN execution.orders o ON o.id=c.order_id
             JOIN execution.account_grant g ON g.tenant=o.tenant AND g.account=o.account AND g.listing=o.listing
             LEFT JOIN execution.dispatch_attempt a ON a.command=c.id
             WHERE o.tenant=$1 AND o.account=$2 AND g.principal=$3 AND NOT g.revoked AND g.may_read
               AND g.expires_at>clock_timestamp() AND ($4::uuid IS NULL OR c.key=$4)
             ORDER BY c.accepted_at DESC,c.id LIMIT 32",
        ).bind(account.tenant).bind(account.id).bind(actor.0).bind(key).fetch_all(&self.pool).await?;
        Ok(rows
            .into_iter()
            .map(
                |(key, command, order, accepted_at, state, disposition, armed_at)| CommandView {
                    key,
                    receipt: Receipt {
                        command,
                        order,
                        accepted_at,
                    },
                    state: CommandView::state(state),
                    disposition,
                    armed_at,
                },
            )
            .collect())
    }
}

impl<B: Broker> Engine<B> {
    pub async fn mobile_ticket(
        &self,
        actor: Principal,
        account: Account,
        instrument: Uuid,
        listing: Uuid,
    ) -> Result<Ticket> {
        let mut db = self.store.pool.acquire().await?;
        authorize(&mut db, actor, account, listing, "read").await?;
        let b = self.store.binding(&mut db, instrument, listing).await?;
        let (enabled, cancel): (bool, bool) = sqlx::query_as(
            "SELECT enabled,cancellations_enabled FROM execution.account WHERE tenant=$1 AND id=$2 AND provider=$3",
        ).bind(account.tenant).bind(account.id).bind(b.provider).fetch_optional(&mut *db).await?.ok_or(Denial::Unauthorized)?;
        let can_place = enabled
            && authorize(&mut db, actor, account, listing, "place")
                .await
                .is_ok();
        let can_cancel = cancel
            && authorize(&mut db, actor, account, listing, "cancel")
                .await
                .is_ok();
        let mut choices = Vec::new();
        let asset = b.asset.ok_or(Denial::Specification)?;
        for product in [
            Product::Delivery,
            Product::Intraday,
            Product::Financing,
            Product::Carry,
        ] {
            for order_type in [
                OrderType::Market,
                OrderType::Limit,
                OrderType::StopLimit,
                OrderType::StopMarket,
            ] {
                for validity in [Validity::Day, Validity::Ioc] {
                    let choice = Instruction {
                        order_type,
                        product,
                        validity,
                    };
                    if self.broker.capabilities().permits(asset, choice) {
                        choices.push(choice);
                    }
                }
            }
        }
        Ok(Ticket {
            publication: b.catalog_version,
            specification: b.specification.unwrap_or(b.listing_terms),
            currency: b.currency,
            price_scale: b.precision.price_scale,
            quantity_scale: b.precision.quantity_scale,
            tick: b.precision.tick.to_string(),
            lot: b.lot.to_string(),
            maximum: b.maximum.to_string(),
            signed_prices: asset == super::ExecutionAsset::CommodityFuture,
            orders_enabled: can_place,
            cancellations_enabled: can_cancel,
            choices,
        })
    }
}

impl Engine<SyntheticBroker> {
    /// Advance only the disposable counterparty. Each report enters the regular reducer.
    pub async fn mobile_counterparty_tick(&self, actor: Principal, account: Account) -> Result<()> {
        let candidates: Vec<(Json<Projection>, Json<super::Binding>)> = sqlx::query_as(
            "SELECT o.projection,o.binding FROM execution.orders o JOIN execution.account_grant g USING (tenant,account,listing)
             WHERE o.tenant=$1 AND o.account=$2 AND g.principal=$3 AND NOT g.revoked AND g.may_read
               AND g.expires_at>clock_timestamp() AND o.projection->>'status' IN ('registered','awaiting_trigger','triggered','working','partial')
             ORDER BY o.id LIMIT 16"
        ).bind(account.tenant).bind(account.id).bind(actor.0).fetch_all(&self.store.pool).await?;
        for (Json(p), Json(b)) in candidates {
            let Some(external) = p.broker_order else {
                continue;
            };
            let Some(reports) = self
                .broker
                .lookup(super::Lookup {
                    account,
                    command: None,
                    broker_order: Some(external),
                })
                .await
            else {
                continue;
            };
            let Some(latest) = reports.last() else {
                continue;
            };
            let now = Utc::now();
            let lag = (now - latest.effective_at).num_milliseconds();
            if latest.sequence != p.broker_sequence {
                continue;
            }
            let price = b.precision.tick * 400;
            let crosses = p.working.limit.is_none_or(|limit| match p.side {
                super::Side::Buy => price <= limit,
                super::Side::Sell => price >= limit,
            });
            let report = match p.status {
                _ if now >= b.session_end => {
                    Some(self.broker.expire(account, external, now).await?)
                }
                Status::Registered | Status::Triggered if lag >= 600 => {
                    Some(self.broker.venue_accept(account, external, now).await?)
                }
                Status::AwaitingTrigger if lag >= 2500 => {
                    self.broker
                        .observe(
                            account,
                            external,
                            p.working.trigger.ok_or(Denial::InvalidTerms)?,
                            now,
                        )
                        .await?
                }
                Status::Working if crosses && lag >= 5_500 => {
                    let quantity = if latest.remaining >= b.lot.saturating_mul(2) {
                        b.lot
                    } else {
                        latest.remaining
                    };
                    Some(
                        self.broker
                            .fill(account, external, quantity, price, now)
                            .await?,
                    )
                }
                Status::Partial if crosses && lag >= 9000 => Some(
                    self.broker
                        .fill(account, external, latest.remaining, price, now)
                        .await?,
                ),
                _ => None,
            };
            if let Some(report) = report {
                self.receive(report).await?;
            }
        }
        Ok(())
    }
}
