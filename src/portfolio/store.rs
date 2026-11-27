use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{
    PgConnection, PgPool, Postgres, Transaction,
    migrate::Migrator,
    types::{BigDecimal, Json},
};
use uuid::Uuid;

use super::{
    Accounting, AccountingEffect, Action, Asset, BrokerFinding, Cash, Event, Fact, Fault,
    FindingKind, Policy, Position, PositionKey, Provenance, Terms,
    amount::{exact, from_sql},
    movement_history, reconcile_holding, reconcile_position, reconstruct,
};
use crate::{
    execution::{Account, AccountReport, ExecutionAsset, Principal, Product, Report, Side},
    market_data::{Decimal, Precision},
};

const REPAIR_LIMIT: i64 = 50_000;
const POSITION_LIMIT: usize = 10_000;
const CASH_LIMIT: usize = 256;
static MIGRATIONS: Migrator = sqlx::migrate!("./portfolio-migrations");

pub async fn migrate_synthetic(conn: &mut PgConnection) -> Result<()> {
    let (database, user, loopback): (String, String, bool) = sqlx::query_as(
        "SELECT current_database()::text, session_user::text, coalesce(host(inet_server_addr())='127.0.0.1',false)",
    ).fetch_one(&mut *conn).await?;
    ensure!(
        database.strip_prefix("parity_test_").is_some_and(
            |suffix| suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ) && user == "parity_test_admin"
            && loopback,
        "portfolio migrations require a fresh disposable loopback cluster"
    );
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS portfolio_migrations;
        REVOKE ALL ON SCHEMA portfolio_migrations FROM PUBLIC;
        SET search_path=portfolio_migrations,pg_catalog",
    )
    .execute(&mut *conn)
    .await?;
    let result = MIGRATIONS.run_direct(conn).await;
    sqlx::query("RESET search_path").execute(conn).await?;
    result?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Scope {
    pub portfolio: Uuid,
    pub account: Account,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub event: Uuid,
    pub sequence: i64,
    pub recorded_at: DateTime<Utc>,
    pub replay: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalEntry {
    pub sequence: i64,
    pub event: Event,
    pub recorded_at: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct Head {
    policy: i16,
    version: i64,
    effective_at: Option<DateTime<Utc>>,
    effective_order: Option<i64>,
    effective_root: Option<Uuid>,
    unsupported: i64,
    next_recorded: DateTime<Utc>,
}

impl Head {
    fn policy(&self) -> Result<Policy> {
        match self.policy {
            1 => Ok(Policy::FifoV1),
            2 => Ok(Policy::WeightedAverageV1),
            _ => Err(Fault::Corrupt.into()),
        }
    }

    fn watermark(&self) -> Option<(DateTime<Utc>, i64, Uuid)> {
        Some((
            self.effective_at?,
            self.effective_order?,
            self.effective_root?,
        ))
    }
}

#[derive(Clone)]
pub struct PortfolioStore {
    pool: PgPool,
}

impl PortfolioStore {
    /// The connection uses the trusted portfolio service role. Principals come from
    /// an authenticated caller, and book/grant provisioning remains administrative.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    async fn lock(
        &self,
        scope: Scope,
        actor: Principal,
        writing: bool,
    ) -> Result<(Transaction<'static, Postgres>, Head)> {
        let mut tx = self.pool.begin().await?;
        let head = Self::lock_book(&mut tx, scope, actor, writing).await?;
        Ok((tx, head))
    }

    async fn lock_book(
        tx: &mut PgConnection,
        scope: Scope,
        actor: Principal,
        writing: bool,
    ) -> Result<Head> {
        let lock = if writing { " FOR UPDATE" } else { " FOR SHARE" };
        let statement = format!(
            "SELECT policy,version,effective_at,effective_order,effective_root,unsupported,
            greatest(clock_timestamp(),recorded_at + interval '1 microsecond') AS next_recorded
            FROM portfolio.book WHERE id=$1 AND tenant=$2 AND account=$3{lock}"
        );
        let head = sqlx::query_as::<_, Head>(&statement)
            .bind(scope.portfolio)
            .bind(scope.account.tenant)
            .bind(scope.account.id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Fault::Scope)?;
        let permitted: bool = sqlx::query_scalar("SELECT portfolio.lock_grant($1,$2,$3)")
            .bind(scope.portfolio)
            .bind(actor.0)
            .bind(writing)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(permitted, Fault::Scope);
        Ok(head)
    }

    pub(super) async fn analytical_journals(
        &self,
        scopes: &[Scope],
        actor: Principal,
    ) -> Result<Vec<super::analytics::CapturedJournal>> {
        use std::collections::HashSet;

        ensure!((1..=32).contains(&scopes.len()), Fault::Scope);
        let mut ordered = scopes.to_vec();
        ordered.sort_unstable_by_key(|scope| scope.portfolio);
        let tenant = ordered[0].account.tenant;
        let mut accounts = HashSet::with_capacity(ordered.len());
        ensure!(
            ordered
                .windows(2)
                .all(|pair| pair[0].portfolio != pair[1].portfolio)
                && ordered.iter().all(
                    |scope| scope.account.tenant == tenant && accounts.insert(scope.account.id)
                ),
            Fault::Scope
        );
        let mut tx = self.pool.begin().await?;
        let mut captures = Vec::with_capacity(ordered.len());
        let mut count = 0_i64;
        for scope in ordered {
            let head = Self::lock_book(&mut tx, scope, actor, false).await?;
            count = count.checked_add(head.version).ok_or(Fault::Overflow)?;
            ensure!(count <= 100_000, Fault::RepairLimit);
            captures.push(super::analytics::CapturedJournal {
                revision: super::analytics::BookRevision {
                    scope,
                    version: head.version,
                },
                policy: head.policy()?,
                entries: complete_journal(&mut tx, scope.portfolio, head.version).await?,
            });
        }
        tx.commit().await?;
        Ok(captures)
    }

    pub(super) async fn check_analytical_publication(
        &self,
        revisions: &[super::analytics::BookRevision],
        actor: Principal,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for revision in revisions {
            Self::lock_book(&mut tx, revision.scope, actor, false).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn append(&self, scope: Scope, actor: Principal, event: &Event) -> Result<Receipt> {
        ensure!(
            !event.provenance.external_id.starts_with("fill:"),
            Fault::Invalid
        );
        let (mut tx, head) = self.lock(scope, actor, true).await?;
        let receipt = append_locked(&mut tx, scope.portfolio, head, event).await?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub async fn import_fill(
        &self,
        scope: Scope,
        actor: Principal,
        order: Uuid,
        fill: Uuid,
    ) -> Result<Receipt> {
        let (mut tx, head) = self.lock(scope, actor, true).await?;
        let event = fill_event(&mut tx, scope, order, fill).await?;
        let receipt = append_locked(&mut tx, scope.portfolio, head, &event).await?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub async fn position(
        &self,
        scope: Scope,
        actor: Principal,
        key: PositionKey,
    ) -> Result<(i64, Option<Position>)> {
        let (mut tx, head) = self.lock(scope, actor, false).await?;
        let value = read_position(&mut tx, scope.portfolio, key).await?;
        tx.commit().await?;
        Ok((head.version, value))
    }

    /// Version fence and fresh account-wide grant check for a derived cache read.
    pub async fn authorized_revision(&self, scope: Scope, actor: Principal) -> Result<i64> {
        let (tx, head) = self.lock(scope, actor, false).await?;
        tx.commit().await?;
        Ok(head.version)
    }

    /// Combined portfolio and market-data authority for an isolated display host.
    /// The host must provision source-read privileges and independently bind the account lease.
    pub async fn authorized_display_revision(
        &self,
        scope: Scope,
        actor: Principal,
        dataset: Uuid,
        source_scope: &str,
    ) -> Result<(i64, u128, u128)> {
        use std::time::Instant;

        let pool_started = Instant::now();
        let mut tx = self.pool.begin().await?;
        let pool_us = pool_started.elapsed().as_micros();
        let query_started = Instant::now();
        let version:Option<i64>=sqlx::query_scalar(
            "WITH b AS MATERIALIZED (
                SELECT id,version FROM portfolio.book WHERE id=$1 AND tenant=$2 AND account=$3 FOR SHARE
             ) SELECT b.version FROM b WHERE portfolio.lock_grant(b.id,$4,false)
             AND (SELECT count(DISTINCT use_code) FROM source.dataset_permission
                WHERE dataset_id=$5 AND scope_code=$6 AND use_code IN ('derive','display') AND decision='allow'
                AND effective_during @> statement_timestamp() AND recorded_during @> statement_timestamp())=2",
        )
        .bind(scope.portfolio).bind(scope.account.tenant).bind(scope.account.id).bind(actor.0)
        .bind(dataset).bind(source_scope).fetch_optional(&mut *tx).await?;
        tx.commit().await?;
        Ok((
            version.ok_or(Fault::Scope)?,
            pool_us,
            query_started.elapsed().as_micros(),
        ))
    }

    /// Bounded recovery of durable fills without a volatile execution cursor.
    /// Import still verifies broker lineage, denormalized values and receipts.
    pub async fn pending_fills(
        &self,
        scope: Scope,
        actor: Principal,
        limit: u16,
    ) -> Result<Vec<(Uuid, Uuid)>> {
        ensure!((1..=32).contains(&limit), Fault::Invalid);
        let (mut tx, _) = self.lock(scope, actor, true).await?;
        let rows = sqlx::query_as(
            "SELECT f.order_id,f.fill_id FROM execution.orders o
             JOIN execution.fill f ON f.order_id=o.id
             WHERE o.account=$1 AND o.tenant=$2
             AND NOT EXISTS(SELECT FROM portfolio.event p WHERE p.book=$3 AND p.id=f.fill_id)
             ORDER BY f.order_id, f.broker_sequence LIMIT $4",
        )
        .bind(scope.account.id)
        .bind(scope.account.tenant)
        .bind(scope.portfolio)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows)
    }

    pub async fn snapshot(&self, scope: Scope, actor: Principal) -> Result<(i64, Accounting)> {
        let (mut tx, head) = self.lock(scope, actor, false).await?;
        let mut book = Accounting::new(head.policy()?);
        book.unsupported_events = head.unsupported.try_into().map_err(|_| Fault::Corrupt)?;
        let positions = sqlx::query_as::<_, (Uuid, Option<Uuid>, i16, Json<Position>)>(
            "SELECT instrument,listing,product,payload FROM portfolio.position WHERE book=$1
             ORDER BY instrument,listing_key,product LIMIT $2",
        )
        .bind(scope.portfolio)
        .bind((POSITION_LIMIT + 1) as i64)
        .fetch_all(&mut *tx)
        .await?;
        ensure!(positions.len() <= POSITION_LIMIT, Fault::RepairLimit);
        for (instrument, listing, product, Json(position)) in positions {
            let key = PositionKey {
                instrument,
                listing,
                book: product.try_into().map_err(|_| Fault::Corrupt)?,
            };
            book.positions.insert(key, position);
        }
        let cash = sqlx::query_as::<_, (Uuid, Json<Cash>)>(
            "SELECT currency,payload FROM portfolio.cash WHERE book=$1 ORDER BY currency LIMIT $2",
        )
        .bind(scope.portfolio)
        .bind((CASH_LIMIT + 1) as i64)
        .fetch_all(&mut *tx)
        .await?;
        ensure!(cash.len() <= CASH_LIMIT, Fault::RepairLimit);
        book.cash.extend(
            cash.into_iter()
                .map(|(currency, Json(cash))| (currency, cash)),
        );
        tx.commit().await?;
        Ok((head.version, book))
    }

    pub async fn history(
        &self,
        scope: Scope,
        actor: Principal,
        after: i64,
        limit: u16,
    ) -> Result<(i64, Vec<JournalEntry>)> {
        ensure!(after >= 0 && (1..=512).contains(&limit), Fault::Invalid);
        let (mut tx, head) = self.lock(scope, actor, false).await?;
        let entries = journal(&mut tx, scope.portfolio, after, i64::from(limit)).await?;
        tx.commit().await?;
        Ok((head.version, entries))
    }

    pub async fn at(
        &self,
        scope: Scope,
        actor: Principal,
        effective: DateTime<Utc>,
        known: DateTime<Utc>,
    ) -> Result<Accounting> {
        let (mut tx, head) = self.lock(scope, actor, false).await?;
        let result = from_journal(
            &mut tx,
            scope.portfolio,
            head.policy()?,
            head.version,
            effective,
            known,
        )
        .await?;
        tx.commit().await?;
        Ok(result)
    }

    pub async fn effects(
        &self,
        scope: Scope,
        actor: Principal,
        effective: DateTime<Utc>,
        known: DateTime<Utc>,
        after: Option<(DateTime<Utc>, u32, Uuid)>,
        limit: u16,
    ) -> Result<Vec<AccountingEffect>> {
        ensure!((1..=512).contains(&limit), Fault::Invalid);
        let (mut tx, head) = self.lock(scope, actor, false).await?;
        let entries = complete_journal(&mut tx, scope.portfolio, head.version).await?;
        let result = movement_history(
            head.policy()?,
            entries.iter().map(|row| (&row.event, row.recorded_at)),
            effective,
            known,
            after,
            limit,
        )?;
        tx.commit().await?;
        Ok(result)
    }

    pub async fn repair(&self, scope: Scope, actor: Principal) -> Result<i64> {
        let (mut tx, head) = self.lock(scope, actor, true).await?;
        let state = from_journal(
            &mut tx,
            scope.portfolio,
            head.policy()?,
            head.version,
            head.next_recorded,
            head.next_recorded,
        )
        .await?;
        rewrite(&mut tx, scope.portfolio, &state).await?;
        sqlx::query("UPDATE portfolio.book SET unsupported=$2 WHERE id=$1")
            .bind(scope.portfolio)
            .bind(i64::try_from(state.unsupported_events).map_err(|_| Fault::Overflow)?)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(head.version)
    }

    pub async fn reconcile(
        &self,
        scope: Scope,
        actor: Principal,
        key: PositionKey,
        report: &AccountReport,
    ) -> Result<BrokerFinding> {
        self.reconcile_report(scope, actor, key, report, FindingKind::Position)
            .await
    }

    pub async fn reconcile_holding(
        &self,
        scope: Scope,
        actor: Principal,
        key: PositionKey,
        report: &AccountReport,
    ) -> Result<BrokerFinding> {
        self.reconcile_report(scope, actor, key, report, FindingKind::Holding)
            .await
    }

    async fn reconcile_report(
        &self,
        scope: Scope,
        actor: Principal,
        key: PositionKey,
        report: &AccountReport,
        kind: FindingKind,
    ) -> Result<BrokerFinding> {
        let (mut tx, head) = self.lock(scope, actor, true).await?;
        let listing = key.listing.ok_or(Fault::Invalid)?;
        ensure!(
            report
                .observed_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1_000)
                && report.observed_at <= head.next_recorded,
            Fault::Invalid
        );
        let provider: Uuid =
            sqlx::query_scalar("SELECT provider FROM execution.account WHERE tenant=$1 AND id=$2")
                .bind(scope.account.tenant)
                .bind(scope.account.id)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(provider == report.provider, Fault::Scope);
        let accounting = from_journal(
            &mut tx,
            scope.portfolio,
            head.policy()?,
            head.version,
            report.observed_at,
            head.next_recorded,
        )
        .await?;
        let position = accounting.positions.get(&key);
        let finding = match kind {
            FindingKind::Position => reconcile_position(scope.account, key, position, report)?,
            FindingKind::Holding => reconcile_holding(scope.account, key, position, report)?,
        };
        let raw = serde_json::to_vec(report)?;
        let contradictory: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM portfolio.reconciliation
            WHERE book=$1 AND provider=$2 AND observed_at=$3 AND listing=$4 AND product=$5
            AND (instrument<>$6 OR raw<>convert_from($7,'UTF8')::jsonb))",
        )
        .bind(scope.portfolio)
        .bind(report.provider)
        .bind(report.observed_at)
        .bind(listing)
        .bind(i16::from(key.book))
        .bind(key.instrument)
        .bind(&raw)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(!contradictory, Fault::Conflict);
        sqlx::query("INSERT INTO portfolio.reconciliation(book,provider,observed_at,instrument,listing,product,checkpoint,raw,finding,finding_kind)
            VALUES($1,$2,$3,$4,$5,$6,$7,convert_from($8,'UTF8')::jsonb,$9,$10) ON CONFLICT DO NOTHING")
            .bind(scope.portfolio).bind(report.provider).bind(report.observed_at).bind(key.instrument).bind(listing)
            .bind(i16::from(key.book)).bind(head.version).bind(&raw).bind(Json(&finding)).bind(kind.code()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(finding)
    }

    pub async fn findings(
        &self,
        scope: Scope,
        actor: Principal,
        key: PositionKey,
        limit: u16,
    ) -> Result<Vec<(i64, BrokerFinding)>> {
        ensure!((1..=512).contains(&limit), Fault::Invalid);
        let (mut tx, _) = self.lock(scope, actor, false).await?;
        let rows = sqlx::query_as::<_, (i64, Json<BrokerFinding>)>(
            "SELECT checkpoint,finding FROM portfolio.reconciliation
            WHERE book=$1 AND listing=$2 AND instrument=$3 AND product=$4
            ORDER BY observed_at DESC,checkpoint DESC,finding_kind,provider LIMIT $5",
        )
        .bind(scope.portfolio)
        .bind(key.listing.ok_or(Fault::Invalid)?)
        .bind(key.instrument)
        .bind(i16::from(key.book))
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|(version, Json(finding))| (version, finding))
            .collect())
    }
}

async fn read_position(
    db: &mut PgConnection,
    id: Uuid,
    key: PositionKey,
) -> Result<Option<Position>> {
    Ok(sqlx::query_scalar::<_, Json<Position>>(
        "SELECT payload FROM portfolio.position
        WHERE book=$1 AND instrument=$2 AND listing_key=$3 AND product=$4",
    )
    .bind(id)
    .bind(key.instrument)
    .bind(key.listing.unwrap_or_default())
    .bind(i16::from(key.book))
    .fetch_optional(db)
    .await?
    .map(|Json(value)| value))
}

async fn put_position(
    db: &mut PgConnection,
    id: Uuid,
    key: PositionKey,
    position: &Position,
) -> Result<()> {
    sqlx::query("INSERT INTO portfolio.position(book,instrument,listing,product,valuation_currency,payload)
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (book,instrument,listing_key,product) DO UPDATE SET payload=excluded.payload")
        .bind(id).bind(key.instrument).bind(key.listing).bind(i16::from(key.book)).bind(position.terms.currency)
        .bind(Json(position)).execute(db).await?;
    Ok(())
}

async fn put_cash(db: &mut PgConnection, id: Uuid, currency: Uuid, cash: &Cash) -> Result<()> {
    sqlx::query(
        "INSERT INTO portfolio.cash(book,currency,payload) VALUES($1,$2,$3)
        ON CONFLICT (book,currency) DO UPDATE SET payload=excluded.payload",
    )
    .bind(id)
    .bind(currency)
    .bind(Json(cash))
    .execute(db)
    .await?;
    Ok(())
}

async fn journal(
    db: &mut PgConnection,
    id: Uuid,
    after: i64,
    limit: i64,
) -> Result<Vec<JournalEntry>> {
    let rows = sqlx::query_as::<_, (i64, Json<Event>, DateTime<Utc>)>(
        "SELECT sequence,payload,recorded_at FROM portfolio.event WHERE book=$1 AND sequence>$2 ORDER BY sequence LIMIT $3",
    ).bind(id).bind(after).bind(limit).fetch_all(db).await?;
    Ok(rows
        .into_iter()
        .map(|(sequence, Json(event), recorded_at)| JournalEntry {
            sequence,
            event,
            recorded_at,
        })
        .collect())
}

async fn from_journal(
    db: &mut PgConnection,
    id: Uuid,
    policy: Policy,
    expected: i64,
    effective: DateTime<Utc>,
    known: DateTime<Utc>,
) -> Result<Accounting> {
    let entries = complete_journal(db, id, expected).await?;
    Ok(reconstruct(
        policy,
        entries.iter().map(|row| (&row.event, row.recorded_at)),
        effective,
        known,
    )?)
}

async fn complete_journal(
    db: &mut PgConnection,
    id: Uuid,
    expected: i64,
) -> Result<Vec<JournalEntry>> {
    let entries = journal(db, id, 0, REPAIR_LIMIT + 1).await?;
    ensure!(entries.len() as i64 <= REPAIR_LIMIT, Fault::RepairLimit);
    ensure!(
        entries.len() as i64 == expected
            && entries
                .iter()
                .enumerate()
                .all(|(i, row)| row.sequence == i as i64 + 1),
        Fault::Corrupt
    );
    Ok(entries)
}

async fn rewrite(db: &mut PgConnection, id: Uuid, state: &Accounting) -> Result<()> {
    ensure!(
        state.positions.len() <= POSITION_LIMIT && state.cash.len() <= CASH_LIMIT,
        Fault::RepairLimit
    );
    sqlx::query("DELETE FROM portfolio.position WHERE book=$1")
        .bind(id)
        .execute(&mut *db)
        .await?;
    sqlx::query("DELETE FROM portfolio.cash WHERE book=$1")
        .bind(id)
        .execute(&mut *db)
        .await?;
    for (key, position) in &state.positions {
        put_position(db, id, *key, position).await?;
    }
    for (currency, cash) in &state.cash {
        put_cash(db, id, *currency, cash).await?;
    }
    Ok(())
}

async fn append_locked(
    db: &mut PgConnection,
    id: Uuid,
    head: Head,
    event: &Event,
) -> Result<Receipt> {
    event.validate()?;
    let matches = sqlx::query_as::<_, (i64, Json<Event>, DateTime<Utc>)>(
        "SELECT sequence,payload,recorded_at FROM portfolio.event WHERE book=$1 AND (id=$2 OR (source=$3 AND external_id=$4))",
    ).bind(id).bind(event.id).bind(event.provenance.source).bind(&event.provenance.external_id).fetch_all(&mut *db).await?;
    if !matches.is_empty() {
        ensure!(
            matches.len() == 1 && &matches[0].1.0 == event,
            Fault::Conflict
        );
        return Ok(Receipt {
            event: event.id,
            sequence: matches[0].0,
            recorded_at: matches[0].2,
            replay: true,
        });
    }
    ensure!(head.version < REPAIR_LIMIT, Fault::RepairLimit);
    ensure!(
        event.effective_at <= head.next_recorded
            && event.provenance.observed_at <= head.next_recorded,
        Fault::Invalid
    );
    if let Some(fact) = event.action.fact() {
        validate_catalog(db, fact, event.effective_at).await?;
    }
    let previous = event.action.previous();
    if let Some(previous) = previous {
        let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM portfolio.event e WHERE e.book=$1 AND e.id=$2
            AND NOT EXISTS(SELECT FROM portfolio.event child WHERE child.book=e.book AND child.previous=e.id))")
            .bind(id).bind(previous).fetch_one(&mut *db).await?;
        ensure!(valid, Fault::Conflict);
    }
    let sequence = head.version.checked_add(1).ok_or(Fault::Overflow)?;
    sqlx::query("INSERT INTO portfolio.event(book,sequence,id,source,external_id,previous,effective_at,recorded_at,payload)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
        .bind(id).bind(sequence).bind(event.id).bind(event.provenance.source).bind(&event.provenance.external_id)
        .bind(previous).bind(event.effective_at).bind(head.next_recorded).bind(Json(event)).execute(&mut *db).await?;
    let order = (event.effective_at, i64::from(event.ordinal), event.id);
    let mut unsupported: u64 = head.unsupported.try_into().map_err(|_| Fault::Corrupt)?;
    if previous.is_some() || head.watermark().is_some_and(|last| last >= order) {
        let state = from_journal(
            db,
            id,
            head.policy()?,
            sequence,
            head.next_recorded,
            head.next_recorded,
        )
        .await?;
        rewrite(db, id, &state).await?;
        unsupported = state.unsupported_events;
    } else {
        let fact = event.action.fact().ok_or(Fault::Corrupt)?;
        let key = fact.key();
        let mut position = if let Some(key) = key {
            read_position(db, id, key).await?
        } else {
            None
        };
        let pending_position = position.is_none();
        let currencies = fact.currencies();
        let mut cash: BTreeMap<_, _> = if currencies.is_empty() {
            BTreeMap::new()
        } else {
            sqlx::query_as::<_, (Uuid, Json<Cash>)>(
                "SELECT currency,payload FROM portfolio.cash WHERE book=$1 AND currency=ANY($2)",
            )
            .bind(id)
            .bind(currencies.as_slice())
            .fetch_all(&mut *db)
            .await?
            .into_iter()
            .map(|(currency, Json(cash))| (currency, cash))
            .collect()
        };
        let prior_cash = cash.len();
        Accounting::new(head.policy()?).apply_local(
            event,
            fact,
            &mut position,
            &mut cash,
            &mut unsupported,
        )?;
        if let Some((key, position)) = key.zip(position) {
            if pending_position {
                let count: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM portfolio.position WHERE book=$1")
                        .bind(id)
                        .fetch_one(&mut *db)
                        .await?;
                ensure!(count < POSITION_LIMIT as i64, Fault::RepairLimit);
            }
            put_position(db, id, key, &position).await?;
        }
        if cash.len() > prior_cash {
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM portfolio.cash WHERE book=$1")
                    .bind(id)
                    .fetch_one(&mut *db)
                    .await?;
            ensure!(
                count + (cash.len() - prior_cash) as i64 <= CASH_LIMIT as i64,
                Fault::RepairLimit
            );
        }
        for (currency, cash) in cash {
            put_cash(db, id, currency, &cash).await?;
        }
    }
    // A revision keeps the root's ordering identity, which may sort after the
    // revision ID. Fence every tie until a strictly greater business key arrives.
    let watermark = if previous.is_some() {
        (order.0, order.1, Uuid::from_u128(u128::MAX))
    } else {
        order
    };
    let (effective, ordinal, root) = head
        .watermark()
        .map_or(watermark, |last| last.max(watermark));
    sqlx::query("UPDATE portfolio.book SET version=$2,effective_at=$3,effective_order=$4,effective_root=$5,recorded_at=$6,unsupported=$7 WHERE id=$1")
        .bind(id).bind(sequence).bind(effective).bind(ordinal).bind(root).bind(head.next_recorded)
        .bind(i64::try_from(unsupported).map_err(|_| Fault::Overflow)?).execute(db).await?;
    Ok(Receipt {
        event: event.id,
        sequence,
        recorded_at: head.next_recorded,
        replay: false,
    })
}

async fn validate_catalog(
    db: &mut PgConnection,
    fact: &Fact,
    effective: DateTime<Utc>,
) -> Result<()> {
    if let Some(key) = fact.key() {
        let kind: String = sqlx::query_scalar("SELECT i.kind FROM instrument.instrument i WHERE i.id=$1 AND
            ($2::uuid IS NULL OR EXISTS(SELECT FROM instrument.listing l WHERE l.id=$2 AND l.instrument_id=i.id))")
            .bind(key.instrument).bind(key.listing).fetch_optional(&mut *db).await?.ok_or(Fault::Invalid)?;
        if let Some(terms) = fact.terms() {
            let matches = matches!(
                (kind.as_str(), terms.asset),
                ("equity", Asset::Equity)
                    | ("fund_unit", Asset::FundNav | Asset::Equity)
                    | ("fixed_income", Asset::Bond)
                    | ("trust_unit", Asset::Trust)
                    | ("future", Asset::Future)
                    | ("option", Asset::Option)
            );
            ensure!(matches, Fault::Conflict);
            validate_currency(db, terms.currency, terms.money_scale).await?;
            if kind == "fund_unit" {
                let (vehicle,specification):(String,Uuid) = sqlx::query_as("SELECT p.vehicle,p.id FROM instrument.issued_security i
                    JOIN instrument.scheme_profile p ON p.scheme_id=i.scheme_id WHERE i.instrument_id=$1
                    AND p.effective_during @> $2::timestamptz AND
                    (($3::uuid IS NULL AND upper_inf(p.recorded_during)) OR p.id=$3)")
                    .bind(key.instrument).bind(effective)
                    .bind((terms.asset==Asset::FundNav).then_some(terms.specification))
                    .fetch_optional(&mut *db).await?.ok_or(Fault::MissingSettlement)?;
                if terms.asset == Asset::FundNav {
                    ensure!(
                        vehicle == "mutual_fund"
                            && key.listing.is_none()
                            && specification == terms.specification
                            && exact(terms.multiplier, 0)? == 1,
                        Fault::Conflict
                    );
                    return Ok(());
                }
                ensure!(vehicle == "etf", Fault::Conflict);
            }
            if terms.asset == Asset::Bond {
                let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.debt_terms
                    WHERE id=$1 AND instrument_id=$2 AND effective_during @> $3::timestamptz AND face_value IS NOT NULL)")
                    .bind(terms.specification).bind(key.instrument).bind(effective).fetch_one(&mut *db).await?;
                ensure!(valid, Fault::MissingSettlement);
                if let Some(listing) = key.listing {
                    let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.listing_terms WHERE listing_id=$1
                        AND quote_currency_id=$2 AND quantity_scale=$3 AND effective_during @> $4::timestamptz AND upper_inf(recorded_during))")
                        .bind(listing).bind(terms.currency).bind(i16::from(terms.quantity_scale)).bind(effective).fetch_one(&mut *db).await?;
                    ensure!(valid, Fault::Conflict);
                }
                return Ok(());
            }
            if matches!(terms.asset, Asset::Future | Asset::Option) {
                ensure!(key.listing.is_some(), Fault::MissingSettlement);
                let (multiplier, settlement, lot, method): (BigDecimal, Option<Uuid>, BigDecimal, String) = sqlx::query_as(
                    "SELECT multiplier,settlement_currency_id,lot_size,settlement_method FROM instrument.contract_specification
                     WHERE id=$1 AND contract_id=$2 AND effective_during @> $3::timestamptz",
                ).bind(terms.specification).bind(key.instrument).bind(effective).fetch_optional(&mut *db).await?.ok_or(Fault::MissingSettlement)?;
                let actual = from_sql(multiplier, terms.multiplier.scale)?;
                ensure!(
                    actual == terms.multiplier && settlement == Some(terms.currency),
                    Fault::Conflict
                );
                if matches!(fact, Fact::CloseContract { .. }) {
                    ensure!(method == "cash", Fault::MissingSettlement);
                }
                if let Fact::Trade { quantity, .. } = fact {
                    let lot = from_sql(lot, terms.quantity_scale)?.coefficient;
                    ensure!(
                        lot > 0 && exact(*quantity, terms.quantity_scale)? % lot == 0,
                        Fault::Conflict
                    );
                }
                let (size, quote): (i16, Uuid) = sqlx::query_as(
                    "SELECT quantity_scale,quote_currency_id FROM instrument.listing_terms WHERE listing_id=$1
                    AND effective_during @> $2::timestamptz AND upper_inf(recorded_during)",
                )
                .bind(key.listing)
                .bind(effective)
                .fetch_optional(&mut *db)
                .await?
                .ok_or(Fault::MissingSettlement)?;
                ensure!(quote == terms.currency, Fault::MissingSettlement);
                ensure!(size == i16::from(terms.quantity_scale), Fault::Conflict);
            } else if let Some(listing) = key.listing {
                let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.listing_terms
                    WHERE id=$1 AND listing_id=$2 AND quote_currency_id=$3 AND quantity_scale=$4 AND effective_during @> $5::timestamptz)")
                    .bind(terms.specification).bind(listing).bind(terms.currency).bind(i16::from(terms.quantity_scale))
                    .bind(effective).fetch_one(&mut *db).await?;
                ensure!(valid, Fault::Conflict);
                ensure!(exact(terms.multiplier, 0)? == 1, Fault::Invalid);
            } else {
                return Err(Fault::Unsupported.into());
            }
        }
    }
    match fact {
        Fact::Cash {
            currency, scale, ..
        }
        | Fact::Income {
            currency, scale, ..
        } => validate_currency(db, *currency, *scale).await?,
        Fact::Fx {
            from,
            to,
            from_scale,
            to_scale,
            ..
        } => {
            validate_currency(db, *from, *from_scale).await?;
            validate_currency(db, *to, *to_scale).await?;
        }
        _ => {}
    }
    Ok(())
}

async fn validate_currency(db: &mut PgConnection, currency: Uuid, scale: u8) -> Result<()> {
    let matches: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM reference.currency WHERE id=$1 AND minor_unit=$2)",
    )
    .bind(currency)
    .bind(i16::from(scale))
    .fetch_one(db)
    .await?;
    ensure!(matches, Fault::Invalid);
    Ok(())
}

#[derive(serde::Deserialize)]
struct Binding {
    instrument: Uuid,
    listing: Uuid,
    provider: Uuid,
    currency: Uuid,
    listing_terms: Uuid,
    date: NaiveDate,
    precision: Precision,
    multiplier: Decimal,
    asset: Option<ExecutionAsset>,
    specification: Option<Uuid>,
    settlement_currency: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
struct StoredFill {
    binding: Json<Binding>,
    report: Json<Report>,
    side: Json<Side>,
    quantity: BigDecimal,
    price: BigDecimal,
    broker_sequence: i64,
    effective_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    minor_unit: Option<i16>,
    broker_order: Uuid,
}

async fn fill_event(db: &mut PgConnection, scope: Scope, order: Uuid, fill: Uuid) -> Result<Event> {
    let row = sqlx::query_as::<_, StoredFill>("SELECT o.binding,e.payload AS report,o.projection->'side' AS side,
        f.quantity,f.price,f.broker_sequence,e.effective_at,e.received_at,c.minor_unit,x.broker_order
        FROM execution.orders o JOIN execution.fill f ON f.order_id=o.id
        JOIN execution.broker_evidence e ON e.order_id=f.order_id AND e.broker_sequence=f.broker_sequence
        JOIN execution.external_order x ON x.order_id=o.id AND x.tenant=o.tenant AND x.account=o.account
        JOIN reference.currency c ON c.id=coalesce((o.binding->>'settlement_currency')::uuid,(o.binding->>'currency')::uuid)
        WHERE o.tenant=$1 AND o.account=$2 AND o.id=$3 AND f.fill_id=$4")
        .bind(scope.account.tenant).bind(scope.account.id).bind(order).bind(fill)
        .fetch_optional(&mut *db).await?.ok_or(Fault::Scope)?;
    let binding = row.binding.0;
    let report = row.report.0;
    let evidence = report.fill.ok_or(Fault::Corrupt)?;
    let quantity = from_sql(row.quantity, binding.precision.quantity_scale)?;
    let price = from_sql(row.price, binding.precision.price_scale)?;
    ensure!(
        report.account == scope.account
            && report.listing == binding.listing
            && report.order == row.broker_order
            && evidence.id == fill
            && row.broker_sequence == report.sequence
            && row.effective_at.timestamp_micros() == report.effective_at.timestamp_micros()
            && i128::from(evidence.quantity) == quantity.coefficient
            && i128::from(evidence.price) == price.coefficient
            && binding.precision.check_quantity(evidence.quantity).is_ok()
            && binding.precision.check_price(evidence.price).is_ok()
            && quantity.coefficient > 0,
        Fault::Corrupt
    );
    let asset = match binding.asset.ok_or(Fault::Unsupported)? {
        ExecutionAsset::Equity | ExecutionAsset::Etf => Asset::Equity,
        ExecutionAsset::Future
        | ExecutionAsset::CommodityFuture
        | ExecutionAsset::CurrencyFuture => Asset::Future,
        ExecutionAsset::Option
        | ExecutionAsset::CommodityOption
        | ExecutionAsset::CurrencyOption => Asset::Option,
    };
    let derivative = matches!(asset, Asset::Future | Asset::Option);
    let currency = if derivative {
        let settlement = binding
            .settlement_currency
            .ok_or(Fault::MissingSettlement)?;
        ensure!(settlement == binding.currency, Fault::MissingSettlement);
        settlement
    } else {
        binding.currency
    };
    let terms = Terms {
        asset,
        specification: if derivative {
            binding.specification.ok_or(Fault::MissingSettlement)?
        } else {
            binding.listing_terms
        },
        currency,
        money_scale: row
            .minor_unit
            .and_then(|scale| u8::try_from(scale).ok())
            .ok_or(Fault::Invalid)?,
        quantity_scale: binding.precision.quantity_scale,
        multiplier: binding.multiplier,
    };
    let product: Product = report.terms.instruction.product;
    let signed = if row.side.0 == Side::Sell {
        -quantity.coefficient
    } else {
        quantity.coefficient
    };
    Ok(Event {
        id: fill,
        version: 1,
        effective_at: row.effective_at,
        ordinal: 0,
        trade_date: Some(binding.date),
        settlement_date: None,
        provenance: Provenance {
            source: binding.provider,
            external_id: format!("fill:{fill}"),
            evidence: format!("execution.broker_evidence/{order}/{}", row.broker_sequence),
            observed_at: row.received_at,
        },
        action: Action::Apply {
            fact: Fact::Trade {
                key: PositionKey {
                    instrument: binding.instrument,
                    listing: Some(binding.listing),
                    book: PositionKey::book(product),
                },
                terms,
                quantity: Decimal::new(signed, quantity.scale),
                price,
                charges: None,
            },
        },
    })
}
