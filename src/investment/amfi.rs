use std::{collections::HashMap, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

use crate::{
    catalog_acquisition::VerifiedCapture,
    input::{CheckedRead, long_date, valid_isin},
};

const FORMAT: &str = "amfi-schemes-v1";
const HEADER: &str = "AMC,Code,Scheme Name,Scheme Type,Scheme Category,Scheme NAV Name,Scheme Minimum Amount,Launch Date,Closure Date,ISIN Div Payout/ ISIN GrowthISIN Div Reinvestment";

#[derive(Serialize)]
pub(super) struct Unit<'a> {
    pub line: u64,
    pub code: &'a str,
    pub amc: &'a str,
    pub scheme: &'a str,
    pub nav_name: &'a str,
    pub structure: &'static str,
    pub isin: &'a str,
    pub role: &'static str,
}

#[derive(Serialize)]
pub struct Receipt {
    observations: usize,
    units: usize,
    unresolved: usize,
    inserted: i64,
    checked: i64,
    version: i64,
}

struct Report {
    rows: Vec<csv::StringRecord>,
    observations: usize,
    duplicates: usize,
    units: usize,
    invalid_identity_rows: usize,
}

fn parse(bytes: &[u8]) -> Result<Report> {
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(CheckedRead::new(bytes).allow_bare_quotes());
    ensure!(
        reader.headers()?.iter().eq(HEADER.split(',')),
        "unrecognized AMFI scheme export header"
    );
    let mut rows = Vec::new();
    let mut code_keys: HashMap<String, [String; 9]> = HashMap::new();
    let mut observations = 0;
    let mut duplicates = 0;
    let mut invalid_identity_rows = 0;
    let mut units = 0;
    for row in reader.records() {
        let row = row?;
        let line = crate::input::position(&row);
        observations += 1;
        ensure!(
            observations <= 50_000
                && row.iter().all(|field| field.len() <= 1024)
                && [0, 1, 2, 3, 4, 5].into_iter().all(|i| !row[i].is_empty())
                && row[1].len() <= 16
                && row[1].bytes().all(|byte| byte.is_ascii_digit()),
            "invalid AMFI scheme attributes at line {line}"
        );
        ensure!(
            structure(&row[3]).is_some(),
            "unrecognized AMFI scheme structure at line {line}"
        );
        ensure!(
            [7, 8]
                .into_iter()
                .all(|i| row[i].is_empty() || long_date(&row[i]).is_some()),
            "invalid AMFI scheme date at line {line}"
        );
        let key = [0, 2, 3, 4, 5, 6, 7, 8, 9].map(|column| &row[column]);
        if let Some(identity) = code_keys.get(&row[1]) {
            ensure!(
                identity.each_ref().map(String::as_str) == key,
                "conflicting AMFI scheme code at line {line}"
            );
            duplicates += 1;
            continue;
        }
        code_keys.insert(row[1].to_owned(), key.map(str::to_owned));
        ensure!(
            row[9].len() != 24 || row[9].as_bytes()[..12] != row[9].as_bytes()[12..],
            "AMFI payout and reinvestment reuse an ISIN at line {line}"
        );
        if !matches!(row[9].len(), 12 | 24)
            || !row[9].is_ascii()
            || !row[9]
                .as_bytes()
                .as_chunks::<12>()
                .0
                .iter()
                .all(|part| valid_isin(std::str::from_utf8(part).expect("ASCII ISIN")))
        {
            invalid_identity_rows += 1;
            continue;
        }
        units += row[9].len() / 12;
        rows.push(row);
    }
    ensure!(
        !rows.is_empty(),
        "AMFI export has no complete identity observations"
    );
    Ok(Report {
        rows,
        observations,
        duplicates,
        units,
        invalid_identity_rows,
    })
}

fn structure(value: &str) -> Option<&'static str> {
    match value {
        "Open Ended" => Some("open"),
        "Close Ended" => Some("closed"),
        "Interval Fund" => Some("interval"),
        _ => None,
    }
}

pub async fn publish(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &Path,
) -> Result<Option<Receipt>> {
    let Some((authority, floor, generation)) = sqlx::query_as::<_, (Uuid, i64, i64)>(
        "SELECT p.id,s.minimum_full_rows,s.generation FROM source.dataset d
         JOIN source.provider p ON p.id=d.provider_id AND p.code='amfi'
         JOIN source.catalog_sync_policy s ON s.dataset_id=d.id AND s.enabled AND NOT s.suspended
         WHERE d.id=$1 AND d.code='scheme-data'",
    )
    .bind(dataset)
    .fetch_optional(&mut *db)
    .await?
    else {
        return Ok(None);
    };
    let Some(capture) = VerifiedCapture::current(db, dataset).await? else {
        return Ok(None);
    };
    if super::fund_onboarding::receipted(db, &capture, dataset, FORMAT, generation).await? {
        return Ok(None);
    }
    let bytes = capture.read(archive, dataset, 8_388_608).await?;
    let report = tokio::task::spawn_blocking(move || parse(&bytes)).await??;
    ensure!(
        report.rows.len() as i64 >= floor,
        "AMFI scheme capture has fewer usable rows than its reviewed floor"
    );
    let rows = report
        .rows
        .iter()
        .flat_map(|row| {
            let role = if row[9].len() == 24 {
                "payout"
            } else {
                "primary"
            };
            let line = crate::input::position(row);
            let structure = structure(&row[3]).expect("scheme structure already verified");
            let primary = Unit {
                line,
                code: &row[1],
                amc: &row[0],
                scheme: &row[2],
                nav_name: &row[5],
                structure,
                isin: &row[9][..12],
                role,
            };
            let reinvestment = row[9].get(12..24).map(|isin| Unit {
                role: "reinvestment",
                isin,
                ..primary
            });
            std::iter::once(primary).chain(reinvestment)
        })
        .collect::<Vec<_>>();

    let mut tx = db.begin().await?;
    let artifact = capture
        .register_revision(
            &mut tx,
            dataset,
            FORMAT,
            &super::fund_onboarding::revision(&capture, generation),
        )
        .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,$3) RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .bind(FORMAT)
    .fetch_one(&mut *tx)
    .await?;
    let (version, replay): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    if replay {
        tx.rollback().await?;
        return Ok(None);
    }
    let prior:Option<(Uuid,DateTime<Utc>)>=sqlx::query_as(
        "SELECT last_run_id,cursor_value::timestamptz FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code=$2",
    ).bind(dataset).bind(FORMAT).fetch_optional(&mut *tx).await?;
    ensure!(
        prior.is_none_or(|(_, time)| capture.acquired_at >= time),
        "AMFI scheme capture did not advance"
    );
    super::fund_onboarding::amfi(&mut tx, dataset, capture.acquired_at, &rows, artifact).await?;
    let (checked, inserted, conflicts, subjects): (i64, i64, i64, i64) =
        sqlx::query_as(include_str!("amfi_apply.sql"))
            .bind(Json(rows))
            .bind(authority)
            .bind(capture.acquired_at)
            .bind(artifact)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        conflicts == 0,
        "AMFI code overlaps a different permanent unit; review identity before retrying"
    );
    ensure!(
        checked > 0,
        "AMFI scheme capture has no independently verified unit mappings"
    );
    sqlx::query("INSERT INTO ops.fund_reference_capture(run_id,dataset_id,generation,observations,policy_generation) VALUES($1,$2,$3,$4,$5)")
        .bind(run).bind(dataset).bind(capture.generation).bind(report.rows.len() as i64).bind(generation).execute(&mut *tx).await?;
    crate::catalog_report::record(&mut tx,run,serde_json::json!({
        "received":report.observations,"validated":report.rows.len(),"duplicate_rows":report.duplicates,
        "mapped_units":checked,"mappings_added":inserted,
        "quarantined":report.units-(checked as usize)+report.invalid_identity_rows,"conflicts":conflicts,
        "matched_instruments":subjects,"snapshot_kind":"full","snapshot_completeness":"minimum-coverage-met"
    })).await?;
    sqlx::query("SELECT ops.finish_publication($1,$2,$3,$4)")
        .bind(checked)
        .bind(FORMAT)
        .bind(
            capture
                .acquired_at
                .to_rfc3339_opts(SecondsFormat::Micros, true),
        )
        .bind(prior.map(|(run, _)| run))
        .execute(&mut *tx)
        .await?;
    tx.commit()
        .await
        .context("commit AMFI scheme codes and capture receipt")?;
    Ok(Some(Receipt {
        observations: report.observations,
        units: report.units,
        unresolved: report.units - (checked as usize) + report.invalid_identity_rows,
        checked,
        inserted,
        version,
    }))
}

#[cfg(test)]
mod tests {
    use super::{HEADER, parse};

    #[test]
    fn scheme_csv_repeats_do_not_count_as_independent_validated_rows() {
        let row = "Synthetic Parity Issuer,007225,Synthetic New Scheme,Open Ended,Equity,Synthetic New Scheme - Direct Growth,5000,24-Aug-2026,,XS0000000058";
        let input = format!("{HEADER}\n{row}\n{row}\n");
        let report = parse(input.as_bytes()).unwrap();
        assert_eq!(report.rows.len(), 1);
        assert_eq!(report.units, 1);
        assert_eq!(report.observations, 2);
        assert_eq!(report.duplicates, 1);
        let contradictory = format!("{HEADER}\n{row}\n{}\n", row.replace("5000", "9000"));
        assert!(parse(contradictory.as_bytes()).is_err());
    }
}
