use std::{io::Read, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

use crate::input::{long_date, valid_isin};

const HEADER: &str = "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;Net Asset Value;Date";
const MAX_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Serialize)]
struct Candidate<'a> {
    line: usize,
    code: &'a str,
    isin: &'a str,
    plan: &'a str,
    variant: &'a str,
    amount: &'a str,
    day: NaiveDate,
}

#[derive(Deserialize, Serialize, sqlx::FromRow)]
pub struct Receipt {
    inserted: i32,
    repeated: i32,
    missing: i32,
    unresolved: i32,
    replayed: bool,
}

/// A current AMFI report supplies valuation dates but no release timestamp.
/// Use the first verified capture as the local revision clock, keeping the
/// source artifact's publication timestamp unset.
pub async fn publish_captured(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &Path,
) -> Result<Option<Receipt>> {
    let capture:Option<(Vec<u8>,DateTime<Utc>,i64,i64)>=sqlx::query_as("SELECT c.sha256,c.acquired_at,c.generation,c.byte_size
        FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING(dataset_id)
        JOIN source.catalog_sync_policy s USING(dataset_id) JOIN source.dataset d ON d.id=c.dataset_id
        JOIN source.provider v ON v.id=d.provider_id
        WHERE c.dataset_id=$1 AND v.code='amfi' AND d.code='fund-nav' AND c.generation=p.generation
          AND p.enabled AND s.enabled AND NOT s.suspended AND c.sha256 IS NOT NULL
          AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>statement_timestamp()
          AND source.catalog_acquisition_allowed(c.dataset_id,p.input_kind)
          AND NOT history_slice.acquired_nav_receipted(c.dataset_id,c.sha256,c.acquired_at)")
        .bind(dataset).fetch_optional(&mut *db).await?;
    let Some((digest, acquired, generation, byte_size)) = capture else {
        return Ok(None);
    };
    let path = archive.join(dataset.to_string()).join(hex::encode(&digest));
    let bytes = read_report(&path).await?;
    ensure!(
        Sha256::digest(&bytes).as_slice() == digest && bytes.len() as i64 == byte_size,
        "archived AMFI report differs from its verified capture"
    );
    let (rows, missing, unresolved, received) =
        parse(std::str::from_utf8(&bytes)?, nav_date(acquired))?;
    let receipt: serde_json::Value = sqlx::query_scalar(
        "SELECT history_slice.publish_captured_nav_report($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(dataset)
    .bind(digest)
    .bind(acquired)
    .bind(generation)
    .bind(byte_size)
    .bind(Json(rows))
    .bind(missing)
    .bind(unresolved)
    .bind(received)
    .fetch_one(db)
    .await?;
    Ok(Some(serde_json::from_value(receipt)?))
}

async fn read_report(path: &Path) -> Result<Vec<u8>> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= MAX_BYTES, "NAV source exceeds 8 MiB");
        Ok(bytes)
    })
    .await?
}

fn nav_date(at: DateTime<Utc>) -> NaiveDate {
    at.with_timezone(&chrono::FixedOffset::east_opt(5 * 3600 + 30 * 60).unwrap())
        .date_naive()
}

fn parse(text: &str, cutoff: NaiveDate) -> Result<(Vec<Candidate<'_>>, i32, i32, i32)> {
    let mut lines = text.lines();
    ensure!(
        lines
            .next()
            .is_some_and(|line| line.trim_start_matches('\u{feff}') == HEADER),
        "unrecognized AMFI NAV header"
    );
    let mut candidates = Vec::new();
    let mut missing = 0;
    let mut unresolved = 0;
    let mut observations = 0;
    for (index, raw) in lines.enumerate() {
        let line = index + 2;
        ensure!(raw.len() <= 8192, "NAV line {line} exceeds bound");
        if !raw.contains(';') {
            ensure!(
                !raw.trim_start().starts_with(|c: char| c.is_ascii_digit()),
                "truncated NAV row {line}"
            );
            continue;
        }
        let fields: Vec<_> = raw.split(';').map(str::trim).collect();
        let [code, primary, reinvest, name, plan, option, amount, day] = fields.as_slice() else {
            anyhow::bail!("invalid NAV field count at line {line}");
        };
        observations += 1;
        ensure!(
            observations <= 50_000,
            "NAV observation count exceeds bound"
        );
        ensure!(
            !name.is_empty()
                && (1..=16).contains(&code.len())
                && code.bytes().all(|b| b.is_ascii_digit()),
            "invalid scheme code or name at NAV line {line}"
        );
        let day = long_date(day)
            .filter(|d| *d <= cutoff)
            .with_context(|| format!("invalid or future NAV date at line {line}"))?;
        if amount.is_empty() || matches!(*amount, "N.A." | "NA" | "0") {
            missing += 1;
            continue;
        }
        let (whole, fraction) = amount.split_once('.').unwrap_or((amount, ""));
        ensure!(
            (1..=20).contains(&whole.len())
                && fraction.len() <= 18
                && (!amount.contains('.') || !fraction.is_empty())
                && whole
                    .bytes()
                    .chain(fraction.bytes())
                    .all(|b| b.is_ascii_digit()),
            "invalid exact NAV at line {line}"
        );
        if whole.bytes().chain(fraction.bytes()).all(|b| b == b'0') {
            missing += 1;
            continue;
        }
        let plan = match *plan {
            "Direct" => "direct",
            "Regular" => "regular",
            _ => {
                unresolved += 1;
                continue;
            }
        };
        let primary_role = match *option {
            "Growth" if reinvest.is_empty() => "growth",
            "IDCW" | "IDCW Payout" | "IDCW Reinvestment" => "payout",
            _ => {
                unresolved += 1;
                continue;
            }
        };
        let mut accepted = false;
        for (isin, variant) in [(*primary, primary_role), (*reinvest, "reinvestment")] {
            if isin.is_empty() {
                continue;
            }
            if !valid_isin(isin) {
                unresolved += 1;
                continue;
            }
            accepted = true;
            candidates.push(Candidate {
                line,
                code,
                isin,
                plan,
                variant,
                amount,
                day,
            });
        }
        if !accepted && primary.is_empty() && reinvest.is_empty() {
            unresolved += 1;
        }
    }
    ensure!(observations > 0, "NAV file has no observations");
    Ok((candidates, missing, unresolved, observations))
}

/// Publish reviewed AMFI bytes against an existing authorized and checksummed artifact.
pub async fn import(
    db: &mut PgConnection,
    scope: &str,
    artifact: Uuid,
    path: &Path,
) -> Result<Receipt> {
    let bytes = read_report(path).await?;
    let digest = Sha256::digest(&bytes);
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (dataset, provider, published_at): (Uuid, Uuid, DateTime<Utc>) = sqlx::query_as(
        "SELECT d.id,d.provider_id,a.source_published_at FROM source.artifact a
         JOIN source.dataset d ON d.id=a.dataset_id AND d.code='fund-nav'
         JOIN source.provider p ON p.id=d.provider_id AND (p.code='amfi' OR
            (p.code='parity-dev-test' AND current_setting('parity.development_fixture',true)='test'))
         WHERE a.id=$1 AND a.sha256=$2 AND a.byte_size=$3 AND a.format_version='amfi-nav-v1'
            AND a.source_published_at <= a.captured_at AND a.captured_at <= statement_timestamp()
         FOR UPDATE OF d",
    ).bind(artifact).bind(digest.as_slice()).bind(bytes.len() as i64)
        .fetch_optional(&mut *tx).await?.context("NAV artifact digest, contract or times are unverified")?;
    let permitted: bool = sqlx::query_scalar("SELECT count(*)=3 FROM (
        SELECT id FROM source.dataset_permission WHERE dataset_id=$1 AND scope_code=$2 AND decision='allow'
          AND use_code IN ('ingest','retain','publish') AND upper_inf(recorded_during)
          AND effective_during @> statement_timestamp() ORDER BY id FOR SHARE
    ) rights").bind(dataset).bind(scope).fetch_one(&mut *tx).await?;
    ensure!(
        permitted,
        "NAV import requires effective ingest, retain and publish rights"
    );
    if let Some(receipt) = sqlx::query_as::<_, Receipt>(
        "SELECT inserted,repeated,missing,unresolved,true replayed
        FROM history_slice.fund_nav_receipt WHERE artifact_id=$1",
    )
    .bind(artifact)
    .fetch_optional(&mut *tx)
    .await?
    {
        tx.commit().await?;
        return Ok(receipt);
    }
    let cutoff = nav_date(published_at);
    let (candidates, missing, invalid, _) = parse(std::str::from_utf8(&bytes)?, cutoff)?;
    let (inserted, repeated, unresolved, conflicts): (i32, i32, i32, i32) =
        sqlx::query_as("SELECT * FROM history_slice.apply_fund_nav_rows($1,$2,$3,$4,$5,false)")
            .bind(Json(candidates))
            .bind(provider)
            .bind(published_at)
            .bind(artifact)
            .bind(dataset)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        conflicts == 0,
        "conflicting NAV values for the same unit, effective date and source publication time"
    );
    let receipt = sqlx::query_as("INSERT INTO history_slice.fund_nav_receipt(artifact_id,inserted,repeated,missing,unresolved)
        VALUES ($1,$2,$3,$4,$5) RETURNING inserted,repeated,missing,unresolved,false replayed")
        .bind(artifact).bind(inserted).bind(repeated).bind(missing).bind(unresolved+invalid).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(receipt)
}
