use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

use super::{
    fixture::{Contract, Row},
    publication::{Context as Publication, Identity},
};
use crate::database::BATCH;

const INPUT: &str = "
    SELECT c.*, a.namespace_id, a.value
    FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[])
      AS c(instrument_id,listing_id,evidence_id,exchange_token,provider_token,symbol)
    CROSS JOIN LATERAL (VALUES
        ($7::uuid,c.exchange_token),($8::uuid,c.provider_token),($9::uuid,c.symbol)
    ) a(namespace_id,value)";

const NEW: &str = "
    INSERT INTO instrument.identifier_assignment (
        instrument_id, listing_id, evidence_id, namespace_id, value, scope_kind, target_kind,
        scope_venue_id, scope_segment_id, listing_segment_id, is_primary, effective_during
    )
    SELECT instrument_id,listing_id,evidence_id,namespace_id,value,'segment','listing',
        $11,$12,$12,true,tstzrange($10,NULL,'[)')
    FROM input WHERE value IS NOT NULL";

const RECONCILE: &str = "
    , changes AS MATERIALIZED (
        SELECT p.instrument_id,p.listing_id,p.evidence_id,p.namespace_id,p.value,
               old.id AS old_id,old.evidence_id AS old_evidence,old.value AS old_value,
               old.effective_from,old.effective_until
        FROM input p
        LEFT JOIN LATERAL (
            SELECT h.id,h.value,h.evidence_id,lower(h.effective_during) AS effective_from,
                   upper(h.effective_during) AS effective_until
            FROM instrument.identifier_assignment h
            WHERE h.listing_id=p.listing_id AND h.namespace_id=p.namespace_id AND h.is_primary
              AND upper_inf(h.recorded_during) AND h.effective_during @> $10::timestamptz
            LIMIT 1
        ) old ON true
        WHERE old.value IS DISTINCT FROM p.value
    ), closed AS (
        UPDATE instrument.identifier_assignment h
        SET recorded_during=tstzrange(lower(h.recorded_during),(SELECT ops.publication_recorded_at()),'[)')
        FROM changes c WHERE c.old_id=h.id
        RETURNING h.id
    )
    SELECT c.*,closed.id IS NOT NULL AS closed
    FROM changes c LEFT JOIN closed ON closed.id=c.old_id";

const INSERT: &str = "
    INSERT INTO instrument.identifier_assignment (
        instrument_id,listing_id,evidence_id,namespace_id,value,scope_kind,target_kind,
        scope_venue_id,scope_segment_id,listing_segment_id,is_primary,effective_during
    )
    SELECT i.instrument_id,i.listing_id,i.evidence_id,i.namespace_id,i.value,'segment','listing',
        $8,$9,$9,true,tstzrange(i.effective_from,i.effective_until,'[)')
    FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::text[],
        $6::timestamptz[], $7::timestamptz[])
        AS i(instrument_id,listing_id,evidence_id,namespace_id,value,effective_from,effective_until)";

#[derive(Default)]
struct AliasInput<'a> {
    instrument: Vec<Uuid>,
    listing: Vec<Uuid>,
    evidence: Vec<Uuid>,
    exchange: Vec<Option<&'a str>>,
    provider: Vec<Option<&'a str>>,
    symbol: Vec<Option<&'a str>>,
}

fn inputs<'a>(
    ctx: &Publication,
    rows: &'a [Row<Contract>],
    identities: &[Identity],
    is_new: bool,
) -> AliasInput<'a> {
    let mut input = AliasInput::default();
    for (row, identity) in rows
        .iter()
        .zip(identities)
        .filter(|(_, identity)| identity.new == is_new)
    {
        input.instrument.push(identity.instrument);
        input.listing.push(identity.listing);
        input.evidence.push(ctx.evidence[&row.line]);
        input.exchange.push(row.value.exchange_token.as_deref());
        input.provider.push(row.value.provider_token.as_deref());
        input.symbol.push(row.value.symbol.as_deref());
    }
    input
}

impl AliasInput<'_> {
    fn bind<'a>(
        &'a self,
        sql: &'a str,
        ctx: &Publication,
    ) -> sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments> {
        sqlx::query(sql)
            .bind(&self.instrument)
            .bind(&self.listing)
            .bind(&self.evidence)
            .bind(&self.exchange)
            .bind(&self.provider)
            .bind(&self.symbol)
            .bind(ctx.scope.exchange_namespace)
            .bind(ctx.scope.provider_namespace)
            .bind(ctx.scope.symbol_namespace)
            .bind(ctx.effective_at)
    }
}

#[derive(FromRow)]
pub(super) struct Change {
    instrument_id: Uuid,
    listing_id: Uuid,
    evidence_id: Uuid,
    namespace_id: Uuid,
    value: Option<String>,
    old_id: Option<Uuid>,
    old_evidence: Option<Uuid>,
    old_value: Option<String>,
    effective_from: Option<DateTime<Utc>>,
    effective_until: Option<DateTime<Utc>>,
    closed: bool,
}

pub(super) async fn stage_changes(
    db: &mut PgConnection,
    ctx: &Publication,
    rows: &[Row<Contract>],
    ids: &[Identity],
) -> Result<Vec<Change>> {
    let input = inputs(ctx, rows, ids, false);
    if input.instrument.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("WITH input AS ({INPUT}) {RECONCILE}");
    let changes: Vec<Change> = input
        .bind(&sql, ctx)
        .try_map(|row| Change::from_row(&row))
        .fetch_all(db)
        .await
        .context("reconcile current identifier assignments")?;
    anyhow::ensure!(
        changes
            .iter()
            .all(|change| change.old_id.is_some() == change.closed),
        "identifier closure did not match the planned records"
    );
    Ok(changes)
}

pub(super) async fn insert_new(
    db: &mut PgConnection,
    ctx: &Publication,
    rows: &[Row<Contract>],
    ids: &[Identity],
) -> Result<u64> {
    let input = inputs(ctx, rows, ids, true);
    if input.instrument.is_empty() {
        return Ok(0);
    }
    let sql = format!("WITH input AS ({INPUT}) {NEW}");
    Ok(input
        .bind(&sql, ctx)
        .bind(ctx.scope.venue)
        .bind(ctx.scope.segment)
        .execute(db)
        .await?
        .rows_affected())
}

pub(super) async fn insert_changes(
    db: &mut PgConnection,
    ctx: &Publication,
    changes: &[Change],
) -> Result<u64> {
    let mut inserted = 0;
    for chunk in changes.chunks(BATCH) {
        let capacity = 2 * chunk.len();
        let mut instruments = Vec::with_capacity(capacity);
        let mut listings = Vec::with_capacity(capacity);
        let mut evidence = Vec::with_capacity(capacity);
        let mut namespaces = Vec::with_capacity(capacity);
        let mut values = Vec::with_capacity(capacity);
        let mut lower = Vec::with_capacity(capacity);
        let mut upper = Vec::with_capacity(capacity);
        for change in chunk {
            let prefix = change
                .effective_from
                .filter(|from| *from < ctx.effective_at)
                .zip(change.old_value.as_deref().zip(change.old_evidence))
                .map(|(from, (value, ev))| (value, ev, from, Some(ctx.effective_at)));
            let successor = change.value.as_deref().map(|value| {
                (
                    value,
                    change.evidence_id,
                    ctx.effective_at,
                    change.effective_until,
                )
            });
            for (value, ev, from, until) in prefix.into_iter().chain(successor) {
                instruments.push(change.instrument_id);
                listings.push(change.listing_id);
                evidence.push(ev);
                namespaces.push(change.namespace_id);
                values.push(value);
                lower.push(from);
                upper.push(until);
            }
        }
        if instruments.is_empty() {
            continue;
        }
        inserted += sqlx::query(INSERT)
            .bind(instruments)
            .bind(listings)
            .bind(evidence)
            .bind(namespaces)
            .bind(values)
            .bind(lower)
            .bind(upper)
            .bind(ctx.scope.venue)
            .bind(ctx.scope.segment)
            .execute(&mut *db)
            .await?
            .rows_affected();
    }
    Ok(inserted)
}

pub(super) fn closed_count(changes: &[Change]) -> usize {
    changes.iter().filter(|change| change.closed).count()
}
