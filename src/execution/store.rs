use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use sha2::{Digest, Sha256};
use sqlx::{
    Acquire, PgConnection, PgPool,
    migrate::Migrator,
    types::{BigDecimal, Json},
};
use uuid::Uuid;

use super::{
    Account, Action, Binding, Capabilities, Capability, Command, CommandState, CommandStatus,
    Denial, Principal, Product, Projection, Quality, Receipt, Route, Status, Terms,
};
use crate::runtime::{CatalogStore, Scope};

static MIGRATIONS: Migrator = sqlx::migrate!("./execution-migrations");

/// This uses a new lab connection, deliberately separate from the catalog
/// SQLx history. Bootstrap grants are owned by the isolated harness.
pub async fn migrate_synthetic(conn: &mut PgConnection) -> Result<()> {
    let (database, user, loopback): (String, String, bool) = sqlx::query_as(
        "SELECT current_database()::text, session_user::text, host(inet_server_addr())='127.0.0.1'",
    )
    .fetch_one(&mut *conn)
    .await?;
    ensure!(
        database.starts_with("parity_test_") && user == "parity_test_admin" && loopback,
        "execution migrations require the disposable synthetic cluster"
    );
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS execution_migrations;
         REVOKE ALL ON SCHEMA execution_migrations FROM PUBLIC;
         SET search_path=execution_migrations,pg_catalog",
    )
    .execute(&mut *conn)
    .await?;
    let result = MIGRATIONS.run_direct(conn).await;
    sqlx::query("RESET search_path").execute(conn).await?;
    result?;
    Ok(())
}

pub(crate) const PENDING_LIMIT: i64 = 64;

pub struct ExecutionStore {
    pub(crate) pool: PgPool,
    catalog: Arc<CatalogStore>,
    pub(crate) route: Route,
    busy_armed: AtomicU64,
    busy_pending: AtomicU64,
    busy_outbox: AtomicU64,
    #[cfg(test)]
    queue_behind_active_dispatch: bool,
}

type StoredOrder = (Json<Projection>, Json<Binding>);
type Replay = (Uuid, Uuid, DateTime<Utc>, Vec<u8>);

#[derive(Clone, Copy, Debug, Default)]
pub struct IntakeProfile {
    pub canonicalize: Duration,
    pub acquire: Duration,
    pub begin: Duration,
    pub account_lock: Duration,
    pub authorization: Duration,
    pub idempotency: Duration,
    pub budget: Duration,
    pub resolve: Duration,
    pub financial: Duration,
    pub order: Duration,
    pub command: Duration,
    pub outbox: Duration,
    pub commit: Duration,
}

impl ExecutionStore {
    pub fn new(pool: PgPool, catalog: Arc<CatalogStore>, route: Route) -> Self {
        Self {
            pool,
            catalog,
            route,
            busy_armed: AtomicU64::new(0),
            busy_pending: AtomicU64::new(0),
            busy_outbox: AtomicU64::new(0),
            #[cfg(test)]
            queue_behind_active_dispatch: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn evaluate_queued_admission(&mut self) {
        self.queue_behind_active_dispatch = true;
    }

    pub fn busy_refusals(&self) -> [u64; 3] {
        [&self.busy_armed, &self.busy_pending, &self.busy_outbox].map(|c| c.load(Ordering::Relaxed))
    }

    pub(crate) async fn binding(
        &self,
        conn: &mut PgConnection,
        instrument: Uuid,
        listing: Uuid,
    ) -> Result<Binding> {
        let terms = self.route.terms(&self.catalog, instrument, listing)?;
        let scope = match self.route.scope {
            Scope::Global => Uuid::nil(),
            Scope::Venue(id) | Scope::Segment(id) => id,
        };
        #[derive(sqlx::FromRow)]
        struct Evidence {
            listing_terms: Uuid,
            mapping: Uuid,
            availability: Uuid,
            session: Uuid,
            date: NaiveDate,
            session_end: DateTime<Utc>,
            eligible: bool,
        }
        let evidence: Vec<Evidence> = sqlx::query_as(
            "SELECT t.id listing_terms, m.id mapping, a.id availability,
                    s.id session,d.trading_date date,upper(s.session_during) session_end,
                    (NOT instrument.identity_quarantined(l.instrument_id) AND NOT instrument.listing_identity_superseded(l.id)
                    AND NOT instrument.security_identity_superseded(l.instrument_id)
                    AND instrument.execution_mapping_current(m.id,l.id,$6)
                    AND (EXISTS (SELECT FROM instrument.equity_detail eq WHERE eq.instrument_id=l.instrument_id
                         AND eq.paid_status='fully_paid')
                    OR EXISTS (SELECT FROM instrument.issued_security u JOIN instrument.scheme_profile p
                        ON p.scheme_id=u.scheme_id WHERE u.instrument_id=l.instrument_id AND p.vehicle='etf'
                        AND upper_inf(p.recorded_during) AND p.effective_during @> transaction_timestamp()))) eligible
             FROM instrument.listing l
             JOIN reference.segment g ON g.id=l.segment_id
             JOIN reference.trading_day d ON d.calendar_id=g.calendar_id AND upper_inf(d.recorded_during)
             JOIN reference.trading_session s ON s.day_id=d.id AND s.session_code='regular'
                AND s.session_during @> transaction_timestamp()
             JOIN instrument.listing_terms t ON t.listing_id=l.id AND upper_inf(t.recorded_during)
                AND t.effective_during @> transaction_timestamp()
             JOIN instrument.identifier_assignment m ON m.listing_id=l.id AND m.namespace_id=$3
                AND m.scope_key=$4 AND m.value=$5 AND upper_inf(m.recorded_during)
                AND m.effective_during @> transaction_timestamp()
             JOIN instrument.provider_availability a ON a.listing_id=l.id AND a.capability_id=$6
                AND a.status='available' AND upper_inf(a.recorded_during)
                AND a.effective_during @> transaction_timestamp()
             WHERE l.id=$1 AND l.instrument_id=$2
               AND ops.catalog_version()=$7 LIMIT 2",
        ).bind(listing).bind(instrument).bind(self.route.provider.namespace).bind(scope)
          .bind(&terms.alias).bind(self.route.provider.capability).bind(terms.publication)
          .fetch_all(&mut *conn).await?;
        let [e] = evidence.as_slice() else {
            let current: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
                .fetch_one(conn)
                .await?;
            if current != terms.publication {
                return Err(Denial::StaleCatalog.into());
            }
            return Err(Denial::OutsideSession.into());
        };
        ensure!(e.eligible, Denial::Specification);
        Ok(Binding {
            instrument,
            listing,
            alias: terms.alias,
            currency: terms.currency,
            provider: self.route.provider.provider,
            venue: terms.venue,
            segment: terms.segment,
            listing_terms: e.listing_terms,
            mapping: e.mapping,
            availability: e.availability,
            session: e.session,
            date: e.date,
            session_end: e.session_end,
            catalog_version: terms.publication,
            precision: terms.precision,
            lot: terms.lot,
            maximum: terms.maximum,
            multiplier: terms.multiplier,
            asset: Some(terms.asset),
            settlement_currency: terms.settlement_currency,
            settlement_convention: terms.settlement_convention,
        })
    }

    pub(crate) async fn accept(
        &self,
        actor: Principal,
        command: Command,
        caps: Capabilities,
    ) -> Result<(Receipt, IntakeProfile)> {
        let canonical_start = Instant::now();
        if command.key.is_nil()
            || command.action.terms().is_some_and(|t| !t.supported_scale())
            || matches!(&command.action, Action::ExitPosition { expected_position, .. } if expected_position.scale > 18)
        {
            return Err(Denial::InvalidTerms.into());
        }
        let account = command.account;
        let action = command.action.canonical();
        let canonical = serde_json::to_vec(&(1, &action))?;
        let digest = Sha256::digest(&canonical).to_vec();
        let mut profile = IntakeProfile {
            canonicalize: canonical_start.elapsed(),
            ..IntakeProfile::default()
        };
        let t = Instant::now();
        let mut conn = self.pool.acquire().await?;
        profile.acquire = t.elapsed();
        let t = Instant::now();
        let mut tx = conn.begin().await?;
        profile.begin = t.elapsed();
        let t = Instant::now();
        let (enabled, cancellations_enabled, _) =
            lock_account(&mut tx, account, self.route.provider.provider).await?;
        profile.account_lock = t.elapsed();

        let t = Instant::now();
        let (instrument, listing, side, existing) = match &action {
            Action::Place {
                instrument,
                listing,
                side,
                ..
            }
            | Action::PlaceOrder {
                instrument,
                listing,
                side,
                ..
            }
            | Action::ExitPosition {
                instrument,
                listing,
                side,
                ..
            } => (*instrument, *listing, *side, None),
            _ => {
                let (order, _) = action.target().unwrap();
                let (Json(p), Json(b)) = read_order(&mut tx, account, order, false).await?;
                (b.instrument, b.listing, p.side, Some((p, b)))
            }
        };
        authorize(&mut tx, actor, account, listing, action.kind()).await?;
        profile.authorization = t.elapsed();
        let t = Instant::now();
        let replay: Option<Replay> = sqlx::query_as(
            "SELECT id,order_id,accepted_at,canonical FROM execution.command
             WHERE tenant=$1 AND account=$2 AND key=$3",
        )
        .bind(account.tenant)
        .bind(account.id)
        .bind(command.key)
        .fetch_optional(&mut *tx)
        .await?;
        profile.idempotency = t.elapsed();
        if let Some((id, order, accepted_at, old)) = replay {
            if old != canonical {
                return Err(Denial::Conflict.into());
            }
            let t = Instant::now();
            tx.commit().await?;
            profile.commit = t.elapsed();
            return Ok((
                Receipt {
                    command: id,
                    order,
                    accepted_at,
                },
                profile,
            ));
        }
        let cancel = action.kind() == "cancel";
        if !(if cancel {
            cancellations_enabled
        } else {
            enabled
        }) {
            return Err(Denial::Disabled.into());
        }
        let t = Instant::now();
        let (queued, armed, uncertain, undelivered, accepted_at, origin): (i64, bool, bool, i64, DateTime<Utc>, bool) = sqlx::query_as(
            "SELECT count(*),coalesce(bool_or(state='armed'),false),
             coalesce(bool_or(state IN ('unknown','escalated')),false),
             (SELECT count(*) FROM (
                 SELECT 1 FROM execution.orders o JOIN execution.outbox e ON e.order_id=o.id
                 JOIN execution.outbox_delivery d ON d.event=e.id
                 WHERE o.account=$1 AND d.delivered_at IS NULL LIMIT 544
              ) pending),transaction_timestamp(),execution.mutations_allowed()
             FROM execution.command WHERE account=$1 AND state IN ('accepted','armed','unknown','escalated')",
        ).bind(account.id).fetch_one(&mut *tx).await?;
        if !origin {
            return Err(Denial::RestoreFenced.into());
        }
        if uncertain {
            return Err(Denial::UnknownOutcome.into());
        }
        #[cfg(test)]
        let refuse_armed = armed && !self.queue_behind_active_dispatch;
        #[cfg(not(test))]
        let refuse_armed = armed;
        if refuse_armed || queued >= PENDING_LIMIT {
            let count = if refuse_armed {
                &self.busy_armed
            } else {
                &self.busy_pending
            };
            count.fetch_add(1, Ordering::Relaxed);
            return Err(Denial::Busy.into());
        }
        if undelivered >= if cancel { 544 } else { 512 } {
            self.busy_outbox.fetch_add(1, Ordering::Relaxed);
            return Err(Denial::Busy.into());
        }
        profile.budget = t.elapsed();
        if matches!(action, Action::Amend { .. } | Action::AmendOrder { .. }) && !caps.amend_total
            || cancel && !caps.cancel
            || matches!(action, Action::ExitPosition { .. }) && !caps.position_exit
            || matches!(
                action,
                Action::Place {
                    capability: Capability::Other,
                    ..
                } | Action::PlaceOrder {
                    instruction: super::Instruction {
                        product: Product::Legacy,
                        ..
                    },
                    ..
                } | Action::ExitPosition {
                    product: Product::Legacy,
                    ..
                }
            )
        {
            return Err(Denial::Unsupported.into());
        }
        let t = Instant::now();
        let binding = if cancel {
            existing.as_ref().unwrap().1.clone()
        } else {
            self.binding(&mut tx, instrument, listing).await?
        };
        profile.resolve = t.elapsed();
        let t = Instant::now();
        let instruction = existing
            .as_ref()
            .map_or_else(|| action.instruction(), |(p, _)| p.working.instruction);
        let exit = match action {
            Action::ExitPosition {
                expected_position, ..
            } => Some(expected_position),
            _ => None,
        };
        if !cancel && !caps.permits(binding.asset.ok_or(Denial::Specification)?, instruction) {
            return Err(Denial::Unsupported.into());
        }
        let terms = action
            .terms()
            .map(|terms| binding.check(terms, instruction, side, exit))
            .transpose()?;
        profile.financial = t.elapsed();
        let t = Instant::now();
        let mut projection = if let Some((mut p, original)) = existing {
            if p.version != action.target().unwrap().1 {
                return Err(Denial::StaleOrder.into());
            }
            if !cancel && !original.matches_route(binding.clone()) {
                return Err(Denial::StaleCatalog.into());
            }
            if p.status.terminal() || p.broker_order.is_none() || p.quality != Quality::Verified {
                return Err(Denial::OrderUnavailable.into());
            }
            if terms.is_some_and(|t| t.total <= p.filled) {
                return Err(Denial::InvalidTerms.into());
            }
            if terms.is_some_and(|t| !instruction.prices(side, p.working, t, p.status)) {
                return Err(Denial::Unsupported.into());
            }
            let pending: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM execution.command WHERE order_id=$1 AND state IN ('accepted','armed','unknown','escalated'))",
            ).bind(p.order).fetch_one(&mut *tx).await?;
            if pending {
                return Err(Denial::Busy.into());
            }
            p.version += 1;
            write_projection(&mut tx, &p).await?;
            p
        } else {
            let p = Projection {
                order: Uuid::new_v4(),
                version: 1,
                status: Status::Unreported,
                quality: Quality::Unverified,
                working: terms.unwrap(),
                side,
                filled: 0,
                reported_filled: 0,
                broker_sequence: 0,
                terms_revision: 0,
                broker_order: None,
                venue_order: None,
            };
            sqlx::query(
                "WITH new_order AS (
                    INSERT INTO execution.orders VALUES($1,$2,$3,$4,$5,$6,$7,1) RETURNING id
                 )
                 INSERT INTO execution.terms_revision
                    (order_id,revision,quantity,limit_price,trigger_price,order_type)
                 SELECT id,0,$8,$9,$10,$11 FROM new_order",
            )
            .bind(p.order)
            .bind(account.tenant)
            .bind(account.id)
            .bind(instrument)
            .bind(listing)
            .bind(Json(&binding))
            .bind(Json(&p))
            .bind(exact(p.working.total, binding.precision.quantity_scale))
            .bind(
                p.working
                    .limit
                    .map(|v| exact(v, binding.precision.price_scale)),
            )
            .bind(
                p.working
                    .trigger
                    .map(|v| exact(v, binding.precision.price_scale)),
            )
            .bind(p.working.instruction.order_type.code())
            .execute(&mut *tx)
            .await?;
            p
        };
        profile.order = t.elapsed();
        let id = Uuid::new_v4();
        let t = Instant::now();
        sqlx::query(
            "INSERT INTO execution.command
            (id,tenant,account,order_id,principal,key,action,canonical,digest,normalized,accepted_at,state)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'accepted')",
        ).bind(id).bind(account.tenant).bind(account.id).bind(projection.order)
          .bind(actor.0).bind(command.key).bind(action.kind()).bind(&canonical)
          .bind(digest).bind(terms.map(Json)).bind(accepted_at)
          .execute(&mut *tx).await?;
        profile.command = t.elapsed();
        let t = Instant::now();
        append(
            &mut tx,
            &mut projection,
            Some(id),
            "command_accepted",
            "parity",
            accepted_at,
            false,
        )
        .await?;
        profile.outbox = t.elapsed();
        let t = Instant::now();
        tx.commit().await?;
        profile.commit = t.elapsed();
        Ok((
            Receipt {
                command: id,
                order: projection.order,
                accepted_at,
            },
            profile,
        ))
    }

    pub(crate) fn catalog_current(&self, publication: i64) -> bool {
        self.catalog
            .acquire_fresh(self.route.catalog_age)
            .is_ok_and(|current| current.version().publication == publication)
    }

    pub async fn projection(
        &self,
        actor: Principal,
        account: Account,
        order: Uuid,
    ) -> Result<Projection> {
        self.projection_and_listing(actor, account, order)
            .await
            .map(|(projection, _)| projection)
    }

    pub(crate) async fn authorize_broker_read(
        &self,
        principal: Principal,
        account: Account,
        listing: Uuid,
    ) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        let owned:bool=sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM execution.account WHERE tenant=$1 AND id=$2 AND provider=$3)",
        ).bind(account.tenant).bind(account.id).bind(self.route.provider.provider).fetch_one(&mut *conn).await?;
        if !owned {
            return Err(Denial::Unauthorized.into());
        }
        authorize(&mut conn, principal, account, listing, "read").await
    }

    pub(crate) async fn projection_and_listing(
        &self,
        actor: Principal,
        account: Account,
        order: Uuid,
    ) -> Result<(Projection, Uuid)> {
        let mut conn = self.pool.acquire().await?;
        let (Json(p), Json(b)) = read_order(&mut conn, account, order, false).await?;
        authorize(&mut conn, actor, account, b.listing, "read").await?;
        Ok((p, b.listing))
    }

    pub async fn command_status(
        &self,
        actor: Principal,
        account: Account,
        key: Uuid,
    ) -> Result<CommandStatus> {
        let mut conn = self.pool.acquire().await?;
        type Row = (
            Uuid,
            Uuid,
            DateTime<Utc>,
            CommandState,
            Option<String>,
            Uuid,
        );
        let (command, order, accepted_at, state, disposition, listing): Row = sqlx::query_as(
            "SELECT c.id,c.order_id,c.accepted_at,c.state,c.disposition,o.listing
             FROM execution.command c JOIN execution.orders o ON o.id=c.order_id
             WHERE c.tenant=$1 AND c.account=$2 AND c.key=$3",
        )
        .bind(account.tenant)
        .bind(account.id)
        .bind(key)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(Denial::OrderUnavailable)?;
        authorize(&mut conn, actor, account, listing, "read").await?;
        Ok(CommandStatus {
            receipt: Receipt {
                command,
                order,
                accepted_at,
            },
            state,
            disposition,
        })
    }
}

pub(crate) async fn lock_account(
    conn: &mut PgConnection,
    a: Account,
    provider: Uuid,
) -> Result<(bool, bool, i64)> {
    sqlx::query_as("SELECT enabled,cancellations_enabled,generation FROM execution.account WHERE tenant=$1 AND id=$2 AND provider=$3 FOR UPDATE")
        .bind(a.tenant).bind(a.id).bind(provider).fetch_optional(conn).await?.ok_or_else(|| Denial::Unauthorized.into())
}

pub(crate) async fn authorize(
    conn: &mut PgConnection,
    p: Principal,
    a: Account,
    listing: Uuid,
    action: &str,
) -> Result<()> {
    let allowed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM execution.account_grant WHERE tenant=$1 AND account=$2 AND principal=$3
            AND listing=$4 AND expires_at>clock_timestamp() AND NOT revoked
            AND CASE $5 WHEN 'read' THEN may_read WHEN 'place' THEN may_place
                WHEN 'amend' THEN may_amend WHEN 'cancel' THEN may_cancel ELSE false END)",
    ).bind(a.tenant).bind(a.id).bind(p.0).bind(listing).bind(action).fetch_one(conn).await?;
    if !allowed {
        return Err(Denial::Unauthorized.into());
    }
    Ok(())
}

pub(crate) async fn read_order(
    conn: &mut PgConnection,
    a: Account,
    order: Uuid,
    lock: bool,
) -> Result<StoredOrder> {
    let sql = if lock {
        "SELECT projection,binding FROM execution.orders WHERE id=$1 AND tenant=$2 AND account=$3 FOR UPDATE"
    } else {
        "SELECT projection,binding FROM execution.orders WHERE id=$1 AND tenant=$2 AND account=$3"
    };
    sqlx::query_as(sql)
        .bind(order)
        .bind(a.tenant)
        .bind(a.id)
        .fetch_optional(conn)
        .await?
        .ok_or_else(|| Denial::OrderUnavailable.into())
}

pub(crate) async fn write_projection(conn: &mut PgConnection, p: &Projection) -> Result<()> {
    sqlx::query("UPDATE execution.orders SET projection=$2,sequence=$3 WHERE id=$1")
        .bind(p.order)
        .bind(Json(p))
        .bind(p.version)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) fn exact(value: i64, scale: u8) -> BigDecimal {
    BigDecimal::new(value.into(), i64::from(scale))
}

pub(crate) async fn write_terms(
    conn: &mut PgConnection,
    b: &Binding,
    order: Uuid,
    revision: i64,
    seq: Option<i64>,
    t: Terms,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO execution.terms_revision
        (order_id,revision,broker_sequence,quantity,limit_price,trigger_price,order_type)
        VALUES($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(order)
    .bind(revision)
    .bind(seq)
    .bind(exact(t.total, b.precision.quantity_scale))
    .bind(t.limit.map(|p| exact(p, b.precision.price_scale)))
    .bind(t.trigger.map(|p| exact(p, b.precision.price_scale)))
    .bind(t.instruction.order_type.code())
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) async fn append(
    conn: &mut PgConnection,
    p: &mut Projection,
    command: Option<Uuid>,
    kind: &str,
    authority: &str,
    effective_at: DateTime<Utc>,
    revise: bool,
) -> Result<()> {
    if revise {
        p.version += 1;
        write_projection(conn, p).await?;
    }
    let event = Uuid::new_v4();
    let version: i16 = if p.working.instruction.product == Product::Legacy {
        1
    } else {
        2
    };
    sqlx::query("WITH event AS (
                    INSERT INTO execution.outbox(id,order_id,sequence,version,kind,authority,command,effective_at,payload)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id
                 ) INSERT INTO execution.outbox_delivery(event) SELECT id FROM event")
        .bind(event).bind(p.order).bind(p.version).bind(version).bind(kind).bind(authority).bind(command)
        .bind(effective_at).bind(Json(&*p)).execute(&mut *conn).await?;
    Ok(())
}

pub(crate) const BROKER_TIMEOUT: Duration = Duration::from_secs(2);
