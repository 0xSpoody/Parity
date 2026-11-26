use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, PgConnection, types::Json};
use uuid::Uuid;

use crate::{
    catalog::Request,
    database::{BATCH, Scope},
    input::{Claim, Record, Reject},
};

pub(crate) struct Batch<'a> {
    pub records: &'a [Record],
    pub claims: &'a [Claim],
    pub source_evidence: &'a HashMap<u64, Uuid>,
    pub crosswalk_evidence: &'a HashMap<u64, Uuid>,
}

#[derive(Default)]
pub(crate) struct Stats {
    pub new_listings: u64,
    pub changed_symbols: usize,
    pub changed_lifecycle: usize,
    pub resolution: Duration,
    pub listing_writes: Duration,
    pub state_reads: Duration,
    pub history_writes: Duration,
}

#[derive(Serialize)]
struct Equity<'a> {
    line: u64,
    isin: &'a str,
    issuer_key: &'a str,
    legal_name: &'a str,
    display_name: &'a str,
    share_form: &'a str,
    share_class: &'a Option<String>,
    paid_status: &'a str,
    evidence: Uuid,
    issuer_evidence: Uuid,
}

#[derive(Serialize)]
struct Line<'a> {
    line: u64,
    instrument: Uuid,
    line_key: &'a str,
    symbol: &'a str,
    series: &'a str,
    status: &'a str,
    evidence: Uuid,
    new_listing: Option<Uuid>,
}

#[derive(FromRow)]
struct Existing {
    line: i64,
    listing: Option<Uuid>,
    symbol_id: Option<Uuid>,
    symbol: Option<String>,
    series: Option<String>,
    symbol_since: Option<DateTime<Utc>>,
    symbol_end: Option<DateTime<Utc>>,
    symbol_evidence: Option<Uuid>,
    status_id: Option<Uuid>,
    status: Option<String>,
    status_since: Option<DateTime<Utc>>,
    status_end: Option<DateTime<Utc>>,
    status_evidence: Option<Uuid>,
    symbol_taken: bool,
    future_symbol: bool,
    future_status: bool,
}

#[derive(Serialize)]
struct Alias<'a> {
    listing: Uuid,
    instrument: Uuid,
    symbol: &'a str,
    series: &'a str,
    evidence: Uuid,
    effective_start: DateTime<Utc>,
    effective_end: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
struct Lifecycle<'a> {
    listing: Uuid,
    instrument: Uuid,
    status: &'a str,
    evidence: Uuid,
    effective_start: DateTime<Utc>,
    effective_end: Option<DateTime<Utc>>,
}

pub(crate) async fn apply(
    db: &mut PgConnection,
    request: &Request,
    scope: &Scope,
    batch: Batch<'_>,
    rejected: &mut Vec<Reject>,
) -> Result<Stats> {
    let start = Instant::now();
    let ids = resolve_equities(db, request, &batch, rejected).await?;
    if !rejected.is_empty() {
        return Ok(Stats::default());
    }
    let mut stats = Stats {
        resolution: start.elapsed(),
        ..Stats::default()
    };
    let effective = request.effective_at.to_utc();
    for chunk in batch.records.chunks(BATCH) {
        let mut rows: Vec<_> = chunk
            .iter()
            .map(|r| {
                let claim = &batch.claims[r.claim];
                Line {
                    line: r.line,
                    instrument: ids[claim.isin.as_str()],
                    line_key: &claim.line_key,
                    symbol: &claim.symbol,
                    series: &claim.series,
                    status: &r.status,
                    evidence: batch.source_evidence[&r.line],
                    new_listing: None,
                }
            })
            .collect();
        let start = Instant::now();
        let inserted: Vec<(Uuid, Uuid, String)> = sqlx::query_as(
            "INSERT INTO instrument.listing (instrument_id,instrument_kind,segment_id,line_key,evidence_id)
             SELECT r.instrument,'equity',$2,r.line_key,r.evidence
             FROM jsonb_to_recordset($1) AS r(instrument uuid,line_key text,status text,evidence uuid)
             WHERE r.status='active'
             ON CONFLICT (instrument_id,segment_id,line_key) DO NOTHING
             RETURNING id,instrument_id,line_key::text",
        ).bind(Json(&rows)).bind(request.segment).fetch_all(&mut *db).await?;
        stats.new_listings += u64::try_from(inserted.len())?;
        let fresh: HashMap<_, _> = inserted
            .iter()
            .map(|(id, instrument, key)| ((*instrument, key.as_str()), *id))
            .collect();
        for row in &mut rows {
            row.new_listing = fresh.get(&(row.instrument, row.line_key)).copied();
        }
        stats.listing_writes += start.elapsed();
        let start = Instant::now();
        let existing: Vec<Existing> = sqlx::query_as(include_str!("sql/listing_state.sql"))
            .bind(Json(&rows))
            .bind(request.segment)
            .bind(request.symbol_namespace)
            .bind(effective)
            .fetch_all(&mut *db)
            .await?;
        stats.state_reads += start.elapsed();
        ensure!(existing.len() == rows.len(), "ambiguous listing state");
        let changes = Changes::plan(&rows, &existing, effective, rejected)?;
        if !rejected.is_empty() {
            return Ok(Stats::default());
        }
        stats.changed_symbols += changes.changed_symbols;
        stats.changed_lifecycle += changes.changed_lifecycle;
        let start = Instant::now();
        changes.write(db, request, scope).await?;
        stats.history_writes += start.elapsed();
    }
    Ok(stats)
}

async fn resolve_equities<'a>(
    db: &mut PgConnection,
    request: &Request,
    batch: &Batch<'a>,
    rejected: &mut Vec<Reject>,
) -> Result<HashMap<&'a str, Uuid>> {
    let mut seen = HashSet::new();
    let unique: Vec<_> = batch
        .records
        .iter()
        .filter(|record| seen.insert(batch.claims[record.claim].isin.as_str()))
        .collect();
    let mut ids = HashMap::with_capacity(unique.len());
    for chunk in unique.chunks(BATCH) {
        let equities: Vec<_> = chunk
            .iter()
            .map(|record| {
                let claim = &batch.claims[record.claim];
                Equity {
                    line: record.line,
                    isin: &claim.isin,
                    issuer_key: &claim.issuer_key,
                    legal_name: &claim.legal_name,
                    display_name: &record.display_name,
                    share_form: &claim.share_form,
                    share_class: &claim.share_class,
                    paid_status: &claim.paid_status,
                    evidence: batch.source_evidence[&record.line],
                    issuer_evidence: batch.crosswalk_evidence[&claim.line],
                }
            })
            .collect();
        let matches: Vec<(i64, Option<Uuid>)> = sqlx::query_as(
            "SELECT r.line,e.instrument_id
             FROM jsonb_to_recordset($1) AS r(line bigint,isin text,issuer_key text,legal_name text,
               display_name text,share_form text,share_class text,paid_status text,evidence uuid,issuer_evidence uuid)
             CROSS JOIN LATERAL instrument.resolve_equity(r.isin,$2,r.issuer_key,r.legal_name,r.display_name,
               r.share_form,r.share_class::reference.code,r.paid_status,$3,r.evidence,r.issuer_evidence) e
             ORDER BY r.line",
        ).bind(Json(equities)).bind(request.issuer_registry).bind(request.effective_at.to_utc())
            .fetch_all(&mut *db).await?;
        ensure!(matches.len() == chunk.len(), "incomplete equity resolution");
        for (record, (line, id)) in chunk.iter().zip(matches) {
            ensure!(
                record.line == u64::try_from(line)?,
                "misaligned equity resolution"
            );
            if let Some(id) = id {
                ids.insert(batch.claims[record.claim].isin.as_str(), id);
            } else {
                rejected.push(Reject::new(
                    record.line,
                    "conflicting-identity",
                    "issuer or ISIN conflicts with canonical history",
                ));
            }
        }
    }
    Ok(ids)
}

#[derive(Default)]
struct Changes<'a> {
    closed_aliases: Vec<Uuid>,
    aliases: Vec<Alias<'a>>,
    closed_statuses: Vec<Uuid>,
    statuses: Vec<Lifecycle<'a>>,
    changed_symbols: usize,
    changed_lifecycle: usize,
}

impl<'a> Changes<'a> {
    fn plan(
        rows: &'a [Line<'a>],
        states: &'a [Existing],
        at: DateTime<Utc>,
        rejected: &mut Vec<Reject>,
    ) -> Result<Self> {
        let mut changes = Self::default();
        for (row, state) in rows.iter().zip(states) {
            ensure!(
                row.line == u64::try_from(state.line)?,
                "misaligned listing resolution"
            );
            let Some(listing) = state.listing else {
                rejected.push(Reject::new(
                    row.line,
                    "unknown-listing",
                    "status event needs a verified existing listing",
                ));
                continue;
            };
            let alias_matches = state.symbol.as_deref() == Some(row.symbol)
                && state.series.as_deref() == Some(row.series);
            let symbol_changed = if row.status == "delisted" {
                state.symbol_id.is_some()
            } else {
                !alias_matches
            };
            let status_changed = state.status.as_deref() != Some(row.status);
            if row.status != "active"
                && !alias_matches
                && !(row.status == "delisted" && state.symbol_id.is_none() && !status_changed)
            {
                rejected.push(Reject::new(
                    row.line,
                    "status-identity-conflict",
                    "status event does not match the verified listing symbol",
                ));
                continue;
            }
            if (row.status != "delisted" && state.symbol_taken)
                || (symbol_changed && state.future_symbol)
                || (status_changed && state.future_status)
            {
                rejected.push(Reject::new(
                    row.line,
                    "symbol-or-history-conflict",
                    "symbol ownership or published future facts conflict",
                ));
                continue;
            }
            if symbol_changed {
                changes.changed_symbols += 1;
                if let Some(id) = state.symbol_id {
                    changes.closed_aliases.push(id);
                    let since = state.symbol_since.expect("symbol range has a lower bound");
                    if since < at {
                        changes.aliases.push(Alias {
                            listing,
                            instrument: row.instrument,
                            symbol: state.symbol.as_deref().unwrap(),
                            series: state.series.as_deref().unwrap(),
                            evidence: state.symbol_evidence.unwrap(),
                            effective_start: since,
                            effective_end: Some(at),
                        });
                    }
                }
                if row.status != "delisted" {
                    changes.aliases.push(Alias {
                        listing,
                        instrument: row.instrument,
                        symbol: row.symbol,
                        series: row.series,
                        evidence: row.evidence,
                        effective_start: at,
                        effective_end: state.symbol_end,
                    });
                }
            }
            if status_changed {
                changes.changed_lifecycle += 1;
                if let Some(id) = state.status_id {
                    changes.closed_statuses.push(id);
                    let since = state.status_since.expect("status range has a lower bound");
                    if since < at {
                        changes.statuses.push(Lifecycle {
                            listing,
                            instrument: row.instrument,
                            status: state.status.as_deref().unwrap(),
                            evidence: state.status_evidence.unwrap(),
                            effective_start: since,
                            effective_end: Some(at),
                        });
                    }
                }
                changes.statuses.push(Lifecycle {
                    listing,
                    instrument: row.instrument,
                    status: row.status,
                    evidence: row.evidence,
                    effective_start: at,
                    effective_end: state.status_end,
                });
            }
        }
        Ok(changes)
    }

    async fn write(self, db: &mut PgConnection, request: &Request, scope: &Scope) -> Result<()> {
        if !self.closed_aliases.is_empty() {
            sqlx::query("UPDATE instrument.identifier_assignment SET recorded_during =
                tstzrange(lower(recorded_during),ops.publication_recorded_at(),'[)') WHERE id=ANY($1)")
                .bind(&self.closed_aliases).execute(&mut *db).await?;
        }
        if !self.aliases.is_empty() {
            sqlx::query("INSERT INTO instrument.identifier_assignment
                (namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,value,series_code,
                 instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
                SELECT $2,'segment','listing',$3,$4,r.symbol,r.series,r.instrument,r.listing,$4,true,r.evidence,
                    tstzrange(r.effective_start,r.effective_end,'[)')
                FROM jsonb_to_recordset($1) AS r(listing uuid,instrument uuid,symbol text,series text,evidence uuid,
                    effective_start timestamptz,effective_end timestamptz)")
                .bind(Json(self.aliases)).bind(request.symbol_namespace).bind(scope.venue).bind(request.segment)
                .execute(&mut *db).await?;
        }
        if !self.closed_statuses.is_empty() {
            sqlx::query("UPDATE instrument.lifecycle SET recorded_during =
                tstzrange(lower(recorded_during),ops.publication_recorded_at(),'[)') WHERE id=ANY($1)")
                .bind(&self.closed_statuses).execute(&mut *db).await?;
        }
        if !self.statuses.is_empty() {
            sqlx::query("INSERT INTO instrument.lifecycle (instrument_id,listing_id,status,evidence_id,effective_during)
                SELECT r.instrument,r.listing,r.status,r.evidence,tstzrange(r.effective_start,r.effective_end,'[)')
                FROM jsonb_to_recordset($1) AS r(listing uuid,instrument uuid,status text,evidence uuid,
                    effective_start timestamptz,effective_end timestamptz)")
                .bind(Json(self.statuses)).execute(db).await?;
        }
        Ok(())
    }
}
