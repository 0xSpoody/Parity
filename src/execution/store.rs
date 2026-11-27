use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use sha2::{Digest, Sha256};
use sqlx::{
    PgConnection, PgPool,
    migrate::Migrator,
    types::{BigDecimal, Json},
};
use uuid::Uuid;

use super::{
    Account, Action, Binding, Capability, Command, CommandState, CommandStatus, Denial, Principal,
    Projection, Quality, Receipt, Route, Status, Terms,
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
}

type StoredOrder = (Json<Projection>, Json<Binding>);
type Replay = (Uuid, Uuid, DateTime<Utc>, Vec<u8>);

impl ExecutionStore {
    pub fn new(pool: PgPool, catalog: Arc<CatalogStore>, route: Route) -> Self {
        Self {
            pool,
            catalog,
            route,
        }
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
            specification: Option<Uuid>,
            denomination: Option<Uuid>,
            session: Uuid,
            date: NaiveDate,
            session_end: DateTime<Utc>,
        }
        let evidence: Vec<Evidence> = sqlx::query_as(
            "SELECT t.id listing_terms, m.id mapping, a.id availability, sp.id specification,
                    dn.id denomination, s.id session,d.trading_date date,upper(s.session_during) session_end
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
             LEFT JOIN instrument.contract_specification sp ON sp.contract_id=l.instrument_id
                AND upper_inf(sp.recorded_during) AND sp.effective_during @> transaction_timestamp()
             LEFT JOIN instrument.listed_derivative_terms dn ON dn.contract_id=l.instrument_id
                AND upper_inf(dn.recorded_during) AND dn.effective_during @> transaction_timestamp()
             WHERE l.id=$1 AND l.instrument_id=$2 AND ops.catalog_version()=$7 LIMIT 2",
        ).bind(listing).bind(instrument).bind(self.route.provider.namespace).bind(scope)
          .bind(&terms.alias).bind(self.route.provider.capability).bind(terms.publication)
          .fetch_all(conn).await?;
        let [e] = evidence.as_slice() else {
            return Err(Denial::OutsideSession.into());
        };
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
            specification: e.specification,
            denomination: e.denomination,
            session: e.session,
            date: e.date,
            session_end: e.session_end,
            catalog_version: terms.publication,
            precision: terms.precision,
            lot: terms.lot,
            maximum: terms.maximum,
            multiplier: terms.multiplier,
        })
    }

    pub(crate) async fn accept(
        &self,
        actor: Principal,
        command: Command,
        supported: bool,
    ) -> Result<(Receipt, Duration)> {
        if command.key.is_nil()
            || command
                .action
                .terms()
                .is_some_and(|t| t.quantity.scale > 18 || t.limit.scale > 18)
        {
            return Err(Denial::InvalidTerms.into());
        }
        let account = command.account;
        let action = command.action.canonical();
        let canonical = serde_json::to_vec(&(1, &action))?;
        let mut tx = self.pool.begin().await?;
        let (enabled, _) = lock_account(&mut tx, account, self.route.provider.provider).await?;

        let (instrument, listing, side, existing) = match &action {
            Action::Place {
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
        let replay: Option<Replay> = sqlx::query_as(
            "SELECT id,order_id,accepted_at,canonical FROM execution.command
             WHERE tenant=$1 AND account=$2 AND key=$3",
        )
        .bind(account.tenant)
        .bind(account.id)
        .bind(command.key)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((id, order, accepted_at, old)) = replay {
            if old != canonical {
                return Err(Denial::Conflict.into());
            }
            tx.commit().await?;
            return Ok((
                Receipt {
                    command: id,
                    order,
                    accepted_at,
                },
                Duration::ZERO,
            ));
        }
        if !enabled {
            return Err(Denial::Disabled.into());
        }
        let (queued, armed, uncertain): (i64, bool, bool) = sqlx::query_as(
            "SELECT count(*),coalesce(bool_or(state='armed'),false),
             coalesce(bool_or(state IN ('unknown','escalated')),false)
             FROM execution.command WHERE account=$1 AND state IN ('accepted','armed','unknown','escalated')",
        ).bind(account.id).fetch_one(&mut *tx).await?;
        if uncertain {
            return Err(Denial::UnknownOutcome.into());
        }
        if armed || queued >= PENDING_LIMIT {
            return Err(Denial::Busy.into());
        }
        let undelivered: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                SELECT 1 FROM execution.orders o JOIN execution.outbox e ON e.order_id=o.id
                JOIN execution.outbox_delivery d ON d.event=e.id
                WHERE o.account=$1 AND d.delivered_at IS NULL LIMIT 512
             ) pending",
        )
        .bind(account.id)
        .fetch_one(&mut *tx)
        .await?;
        if undelivered >= 512 {
            return Err(Denial::Busy.into());
        }
        if !supported
            || matches!(
                action,
                Action::Place {
                    capability: Capability::Other,
                    ..
                }
            )
        {
            return Err(Denial::Unsupported.into());
        }
        let validation_start = Instant::now();
        let binding = self.binding(&mut tx, instrument, listing).await?;
        let terms = action
            .terms()
            .map(|terms| binding.check(terms))
            .transpose()?;
        let validation = validation_start.elapsed();
        let accepted_at: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
        let mut projection = if let Some((mut p, original)) = existing {
            if p.version != action.target().unwrap().1 {
                return Err(Denial::StaleOrder.into());
            }
            if original != binding {
                return Err(Denial::StaleCatalog.into());
            }
            if p.status.terminal() || p.broker_order.is_none() || p.quality != Quality::Verified {
                return Err(Denial::OrderUnavailable.into());
            }
            if terms.is_some_and(|t| t.total <= p.filled) {
                return Err(Denial::InvalidTerms.into());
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
            sqlx::query("INSERT INTO execution.orders VALUES($1,$2,$3,$4,$5,$6,$7,1)")
                .bind(p.order)
                .bind(account.tenant)
                .bind(account.id)
                .bind(instrument)
                .bind(listing)
                .bind(Json(&binding))
                .bind(Json(&p))
                .execute(&mut *tx)
                .await?;
            write_terms(&mut tx, &binding, p.order, 0, None, p.working).await?;
            p
        };
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO execution.command
            (id,tenant,account,order_id,principal,key,action,canonical,digest,normalized,accepted_at,state)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'accepted')",
        ).bind(id).bind(account.tenant).bind(account.id).bind(projection.order)
          .bind(actor.0).bind(command.key).bind(action.kind()).bind(&canonical)
          .bind(Sha256::digest(&canonical).to_vec()).bind(terms.map(Json)).bind(accepted_at)
          .execute(&mut *tx).await?;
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
        tx.commit().await?;
        Ok((
            Receipt {
                command: id,
                order: projection.order,
                accepted_at,
            },
            validation,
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
        let mut conn = self.pool.acquire().await?;
        let (Json(p), Json(b)) = read_order(&mut conn, account, order, false).await?;
        authorize(&mut conn, actor, account, b.listing, "read").await?;
        Ok(p)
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
) -> Result<(bool, i64)> {
    sqlx::query_as("SELECT enabled,generation FROM execution.account WHERE tenant=$1 AND id=$2 AND provider=$3 FOR UPDATE")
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
    sqlx::query("INSERT INTO execution.terms_revision VALUES($1,$2,$3,$4,$5)")
        .bind(order)
        .bind(revision)
        .bind(seq)
        .bind(exact(t.total, b.precision.quantity_scale))
        .bind(exact(t.limit, b.precision.price_scale))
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
    sqlx::query("INSERT INTO execution.outbox(id,order_id,sequence,version,kind,authority,command,effective_at,payload)
                 VALUES ($1,$2,$3,1,$4,$5,$6,$7,$8)")
        .bind(event).bind(p.order).bind(p.version).bind(kind).bind(authority).bind(command)
        .bind(effective_at).bind(Json(&*p)).execute(&mut *conn).await?;
    sqlx::query("INSERT INTO execution.outbox_delivery(event) VALUES($1)")
        .bind(event)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) const BROKER_TIMEOUT: Duration = Duration::from_secs(2);
