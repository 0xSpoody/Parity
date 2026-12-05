use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use crate::{
    catalog_acquisition::VerifiedCapture,
    input::valid_isin,
    market_data::upstox::{cash_identity_matches, cash_segment},
};
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use flate2::bufread::GzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, FromRow, PgConnection};
use uuid::Uuid;

pub(crate) const MAX_COMPRESSED_BYTES: usize = 8_388_608;

pub struct Request {
    pub complete: PathBuf,
    pub suspended: PathBuf,
    pub funds: Option<PathBuf>,
    pub as_of: DateTime<Utc>,
    pub confirmed_removals: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Review {
    edition_at: DateTime<Utc>,
    complete_dataset: Uuid,
    suspended_dataset: Uuid,
    complete_sha256: String,
    suspended_sha256: String,
    evidence: Uuid,
}

pub async fn review_pair(db: &mut PgConnection, dataset: Uuid, review: &Review) -> Result<()> {
    let complete = hex::decode(&review.complete_sha256)?;
    let suspended = hex::decode(&review.suspended_sha256)?;
    ensure!(
        review
            .edition_at
            .timestamp_subsec_nanos()
            .is_multiple_of(1000)
            && complete.len() == 32
            && suspended.len() == 32,
        "invalid time precision or source digest"
    );
    let mut tx = db.begin().await?;
    let available: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM source.lock_catalog_sync_policy($1))")
            .bind(dataset)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        available,
        "register the output dataset publication policy before reviewing a pair"
    );
    let approved = sqlx::query(
        "INSERT INTO source.upstox_pair_review(dataset_id,edition_at,complete_dataset,suspended_dataset,complete_sha256,suspended_sha256,evidence_id)
         SELECT dest.id,$2,c.id,s.id,$5,$6,e.id FROM source.dataset dest
         JOIN source.provider p ON p.id=dest.provider_id AND p.code='upstox'
         JOIN source.dataset c ON c.id=$3 AND c.provider_id=p.id AND c.code='instruments-complete'
         JOIN source.dataset s ON s.id=$4 AND s.provider_id=p.id AND s.code='instruments-suspended'
         JOIN source.evidence e ON e.id=$7 AND e.basis='observed'
         JOIN source.artifact a ON a.id=e.artifact_id AND a.dataset_id NOT IN (dest.id,c.id,s.id)
         WHERE dest.id=$1 AND dest.code='instrument-master' AND $2<=statement_timestamp()
           AND source.lock_catalog_sync_permissions(dest.id,a.dataset_id)
         ON CONFLICT(dataset_id,edition_at) DO NOTHING",
    ).bind(dataset).bind(review.edition_at).bind(review.complete_dataset).bind(review.suspended_dataset)
     .bind(&complete).bind(&suspended).bind(review.evidence).execute(&mut *tx).await?;
    if approved.rows_affected() == 0 {
        let existing:bool=sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM source.upstox_pair_review WHERE dataset_id=$1 AND edition_at=$2
                AND complete_dataset=$3 AND suspended_dataset=$4 AND complete_sha256=$5 AND suspended_sha256=$6
                AND evidence_id=$7)",
        ).bind(dataset).bind(review.edition_at).bind(review.complete_dataset).bind(review.suspended_dataset)
         .bind(&complete).bind(&suspended).bind(review.evidence).fetch_one(&mut *tx).await?;
        ensure!(
            existing,
            "pair review conflicts or lacks independent evidence and publication grants"
        );
    }
    tx.commit().await?;
    Ok(())
}

#[derive(FromRow)]
struct ReviewedPair {
    edition_at: DateTime<Utc>,
    complete_dataset: Uuid,
    complete_sha256: Vec<u8>,
    suspended_dataset: Uuid,
    suspended_sha256: Vec<u8>,
    minimum_rows: i64,
}

struct PairProof {
    pair: ReviewedPair,
    complete: VerifiedCapture,
    suspended: VerifiedCapture,
    candidates: i64,
}

impl PairProof {
    async fn register(&self, db: &mut PgConnection, dataset: Uuid, run: Uuid) -> Result<()> {
        sqlx::query(
            "INSERT INTO ops.upstox_pair_capture(run_id,dataset_id,edition_at,complete_acquired_at,complete_generation,complete_bytes,
             suspended_acquired_at,suspended_generation,suspended_bytes,candidates)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        ).bind(run).bind(dataset).bind(self.pair.edition_at).bind(self.complete.acquired_at).bind(self.complete.generation)
         .bind(self.complete.byte_size).bind(self.suspended.acquired_at).bind(self.suspended.generation)
         .bind(self.suspended.byte_size).bind(self.candidates).execute(db).await?;
        Ok(())
    }
}

pub async fn publish_captured(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &Path,
) -> Result<Option<Report>> {
    let Some(pair) = sqlx::query_as::<_, ReviewedPair>(
        "SELECT r.edition_at,r.complete_dataset,r.complete_sha256,r.suspended_dataset,r.suspended_sha256,
            p.minimum_full_rows AS minimum_rows
         FROM source.upstox_pair_review r JOIN source.catalog_sync_policy p USING(dataset_id)
         WHERE r.dataset_id=$1 AND p.enabled AND NOT p.suspended
           AND ops.catalog_edition_available(r.complete_dataset,r.complete_sha256)
           AND ops.catalog_edition_available(r.suspended_dataset,r.suspended_sha256)
           AND NOT EXISTS(SELECT FROM ops.checkpoint c WHERE c.dataset_id=$1
               AND c.stream_code='upstox-crosswalk' AND c.cursor_value::timestamptz>=r.edition_at)
         ORDER BY r.edition_at DESC LIMIT 1",
    ).bind(dataset).fetch_optional(&mut *db).await? else {
        return Ok(None);
    };
    let Some(complete) =
        VerifiedCapture::reviewed(db, pair.complete_dataset, &pair.complete_sha256).await?
    else {
        return Ok(None);
    };
    let Some(suspended) =
        VerifiedCapture::reviewed(db, pair.suspended_dataset, &pair.suspended_sha256).await?
    else {
        return Ok(None);
    };
    let complete_raw = complete
        .read(archive, pair.complete_dataset, 8_388_608)
        .await?;
    let suspended_raw = suspended
        .read(archive, pair.suspended_dataset, 8_388_608)
        .await?;
    let (rows, mut report) = tokio::task::spawn_blocking(move || {
        Ok::<_, anyhow::Error>(collect(
            parse_bytes(&complete_raw)?,
            parse_bytes(&suspended_raw)?,
            0,
        ))
    })
    .await??;
    let candidates = i64::try_from(
        rows.iter()
            .filter(|candidate| !candidate.suspended || candidate.overlap)
            .count(),
    )?;
    ensure!(
        candidates >= pair.minimum_rows
            && report.duplicate_conflicts == 0
            && report.invalid_cash == 0,
        "reviewed pair fails the cash completeness or consistency gate"
    );
    let edition = Edition {
        as_of: pair.edition_at,
        complete: pair.complete_sha256.as_slice().try_into()?,
        suspended: pair.suspended_sha256.as_slice().try_into()?,
        funds: None,
        removals: None,
    };
    let proof = PairProof {
        pair,
        complete,
        suspended,
        candidates,
    };
    store(db, dataset, &edition, &rows, &mut report, Some(&proof)).await?;
    Ok(Some(report))
}

#[derive(Deserialize, PartialEq, Eq)]
pub(crate) struct Line {
    pub instrument_key: String,
    #[serde(default)]
    pub segment: String,
    #[serde(default)]
    pub exchange: String,
    #[serde(default)]
    pub trading_symbol: String,
    #[serde(default)]
    pub instrument_type: String,
    #[serde(default)]
    pub isin: String,
}

#[derive(Serialize)]
struct Candidate {
    key: String,
    exchange: String,
    symbol: String,
    series: String,
    isin: String,
    suspended: bool,
    overlap: bool,
}

#[derive(Serialize, Default)]
pub struct Report {
    source_rows: usize,
    overlap: usize,
    invalid_cash: usize,
    differentiated_terms_required: usize,
    excluded_source_rows: usize,
    duplicate_conflicts: usize,
    cash_candidates: usize,
    attached: i64,
    retired: i64,
    known: i64,
    quarantined: i64,
    publication: Option<i64>,
    replay: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Removal {
    key: String,
    listing: Uuid,
    source_locator: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfirmedRemovals {
    version: u16,
    removals: Vec<Removal>,
}

fn read_removals(
    path: &PathBuf,
    rows: impl Iterator<Item = impl AsRef<str>>,
) -> Result<(Vec<Removal>, [u8; 32], usize)> {
    let mut bytes = Vec::new();
    File::open(path)?.take(65_537).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 65_536,
        "confirmed removal file exceeds byte limit"
    );
    let input: ConfirmedRemovals = serde_json::from_slice(&bytes)?;
    ensure!(
        input.version == 1 && (1..=100).contains(&input.removals.len()),
        "unsupported version or confirmed removal count"
    );
    let mut keys = BTreeSet::new();
    for removal in &input.removals {
        ensure!(
            removal.key.split_once('|').is_some_and(|(segment, isin)| {
                matches!(segment, "NSE_EQ" | "BSE_EQ") && valid_isin(isin)
            }),
            "invalid confirmed removal key"
        );
        ensure!(
            keys.insert(removal.key.as_str()),
            "duplicate confirmed removal key"
        );
        ensure!(
            removal.source_locator.trim() == removal.source_locator
                && !removal.source_locator.is_empty()
                && removal.source_locator.len() <= 255
                && !removal.source_locator.chars().any(char::is_control),
            "confirmed removal requires a verified source locator"
        );
    }
    ensure!(
        !rows.into_iter().any(|key| keys.contains(key.as_ref())),
        "confirmed removal conflicts with the supplied complete or suspended snapshot"
    );
    Ok((input.removals, Sha256::digest(&bytes).into(), bytes.len()))
}

fn parse(path: &Path) -> Result<(Vec<Line>, [u8; 32], usize)> {
    let bytes = read_instrument_file(path)?;
    Ok((
        parse_bytes(&bytes)?,
        Sha256::digest(&bytes).into(),
        bytes.len(),
    ))
}

pub(crate) fn read_instrument_file(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_COMPRESSED_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= MAX_COMPRESSED_BYTES,
        "instrument file exceeds compressed bound"
    );
    Ok(bytes)
}

pub(crate) fn parse_bytes<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    ensure!(
        bytes.len() <= MAX_COMPRESSED_BYTES,
        "instrument file exceeds compressed bound"
    );
    let mut decoder = GzDecoder::new(bytes).take(134_217_729);
    let mut payload = Vec::new();
    decoder.read_to_end(&mut payload)?;
    ensure!(
        payload.len() <= 134_217_728,
        "instrument file exceeds payload bound"
    );
    ensure!(
        decoder.into_inner().into_inner().is_empty(),
        "unexpected data after instrument gzip member"
    );
    let rows: Vec<T> = serde_json::from_slice(&payload)?;
    ensure!(rows.len() <= 250_000, "instrument file exceeds row bound");
    Ok(rows)
}

fn collect(complete: Vec<Line>, suspended: Vec<Line>, funds: usize) -> (Vec<Candidate>, Report) {
    let mut report = Report {
        source_rows: complete.len() + suspended.len() + funds,
        differentiated_terms_required: funds,
        ..Report::default()
    };
    let mut groups = BTreeMap::new();
    let mut conflict = BTreeSet::new();
    for (listed, is_suspended) in complete
        .into_iter()
        .map(|line| (line, false))
        .chain(suspended.into_iter().map(|line| (line, true)))
    {
        if !cash_segment(&listed.segment, &listed.exchange)
            || matches!(listed.instrument_type.as_str(), "FUT" | "CE" | "PE")
        {
            report.excluded_source_rows += 1;
            continue;
        }
        match groups.entry(listed.instrument_key.clone()) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert((listed, !is_suspended, is_suspended));
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                let (prior, active, inactive) = slot.get_mut();
                if *prior != listed {
                    conflict.insert(listed.instrument_key.clone());
                }
                if is_suspended {
                    *inactive = true;
                } else {
                    *active = true;
                }
            }
        }
    }
    let mut candidates = Vec::new();
    for (key, (line, active, suspended)) in groups {
        report.overlap += usize::from(active && suspended);
        if conflict.contains(&key) {
            report.duplicate_conflicts += 1;
            continue;
        }
        if !cash_identity_matches(&key, &line.segment, &line.isin)
            || !crate::input::code(&line.instrument_type)
            || line.trading_symbol.is_empty()
            || line.trading_symbol.len() > 64
        {
            report.invalid_cash += 1;
            continue;
        }
        candidates.push(Candidate {
            key,
            exchange: line.exchange,
            symbol: line.trading_symbol,
            series: line.instrument_type,
            isin: line.isin,
            suspended,
            overlap: active && suspended,
        });
    }
    report.cash_candidates = candidates.len();
    (candidates, report)
}

pub async fn read_and_publish(
    args: Request,
    mut connection: Option<(&mut PgConnection, Uuid)>,
) -> Result<Report> {
    ensure!(
        args.as_of.timestamp_subsec_nanos().is_multiple_of(1_000),
        "source time requires microsecond precision"
    );
    if let Some((db, dataset)) = &mut connection {
        authorize(db, *dataset).await?;
    }
    let (complete, complete_hash, complete_bytes) = parse(&args.complete)?;
    ensure!(
        connection.is_none() || !complete.is_empty(),
        "empty complete snapshot cannot be published"
    );
    let (suspended, suspended_hash, suspended_bytes) = parse(&args.suspended)?;
    let removals = args
        .confirmed_removals
        .as_ref()
        .map(|path| {
            read_removals(
                path,
                complete
                    .iter()
                    .chain(&suspended)
                    .map(|row| row.instrument_key.as_str()),
            )
        })
        .transpose()?;
    let funds = args.funds.as_deref().map(parse).transpose()?;
    let (rows, mut report) = collect(
        complete,
        suspended,
        funds.as_ref().map_or(0, |(rows, _, _)| rows.len()),
    );
    if let Some((db, dataset)) = connection {
        let edition = Edition {
            as_of: args.as_of,
            complete: complete_hash,
            suspended: suspended_hash,
            funds: funds.as_ref().map(|(_, digest, _)| *digest),
            removals: removals.as_ref(),
        };
        store(db, dataset, &edition, &rows, &mut report, None).await?;
        println!(
            "artifact_input_bytes={}",
            complete_bytes
                + suspended_bytes
                + funds.map_or(0, |(_, _, bytes)| bytes)
                + removals.map_or(0, |(_, _, bytes)| bytes)
        );
    }
    Ok(report)
}

struct Edition<'a> {
    as_of: DateTime<Utc>,
    complete: [u8; 32],
    suspended: [u8; 32],
    funds: Option<[u8; 32]>,
    removals: Option<&'a (Vec<Removal>, [u8; 32], usize)>,
}

async fn store(
    db: &mut PgConnection,
    dataset: Uuid,
    edition: &Edition<'_>,
    rows: &[Candidate],
    report: &mut Report,
    proof: Option<&PairProof>,
) -> Result<()> {
    let source = json_source(
        edition.complete,
        edition.suspended,
        edition.funds,
        edition.as_of,
        edition.removals.map(|(_, digest, _)| *digest),
    )?;
    let fingerprint = Sha256::digest(&source);
    let mut tx = db.begin().await?;
    if proof.is_none() {
        authorize(&mut tx, dataset).await?;
    }
    let previous: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT last_run_id,cursor_value FROM ops.checkpoint
        WHERE dataset_id=$1 AND stream_code='upstox-crosswalk'",
    )
    .bind(dataset)
    .fetch_optional(&mut *tx)
    .await?;
    let revision = edition.as_of.to_rfc3339();
    sqlx::query(
        "INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,source_published_at,captured_at)
         VALUES($1,'upstox-pair-manifest-v1',$2,$3,$4,$5,NULL,clock_timestamp())
         ON CONFLICT(dataset_id,source_revision,format_version,sha256) DO NOTHING",
    ).bind(dataset).bind(fingerprint.as_slice()).bind(&revision)
        .bind(format!("urn:parity:upstox:complete:{}:suspended:{}",hex::encode(edition.complete),hex::encode(edition.suspended)))
        .bind(i64::try_from(source.len())?).execute(&mut *tx).await?;
    let artifact: Uuid = sqlx::query_scalar("SELECT id FROM source.artifact
        WHERE dataset_id=$1 AND sha256=$2 AND source_revision=$3 AND format_version='upstox-pair-manifest-v1'")
        .bind(dataset).bind(fingerprint.as_slice()).bind(&revision).fetch_one(&mut *tx).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
      VALUES($1,$2,'upstox-crosswalk-v1') RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .fetch_one(&mut *tx)
    .await?;
    let (version, replayed): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    report.replay = replayed;
    report.publication = Some(version);
    if !replayed {
        if let Some((_, value)) = &previous {
            let date = DateTime::parse_from_rfc3339(value)?;
            ensure!(
                edition.as_of > date,
                "reference snapshot must be newer than the current checkpoint"
            );
        }
        let matched_instruments: i64;
        (report.known, report.attached, matched_instruments) =
            sqlx::query_as(include_str!("sql/upstox_attach.sql"))
                .bind(dataset)
                .bind(artifact)
                .bind(edition.as_of)
                .bind(sqlx::types::Json(rows))
                .fetch_one(&mut *tx)
                .await?;
        report.quarantined = i64::try_from(rows.len())? - report.known;
        if let Some((removals, _, _)) = edition.removals {
            let (retired, evidence): (i64, i64) =
                sqlx::query_as(include_str!("sql/upstox_retire.sql"))
                    .bind(sqlx::types::Json(removals))
                    .bind(artifact)
                    .bind(edition.as_of)
                    .fetch_one(&mut *tx)
                    .await?;
            ensure!(
                retired == i64::try_from(removals.len())? && evidence == retired,
                "confirmed removal does not match exactly one current provider mapping"
            );
            report.retired = retired;
        }
        if let Some(proof) = proof {
            proof.register(&mut tx, dataset, run).await?;
        } else {
            authorize(&mut tx, dataset).await?;
        }
        crate::catalog_report::record(&mut tx,run,serde_json::json!({
            "received":report.source_rows,"validated":report.cash_candidates,"conflicts":report.duplicate_conflicts,
            "quarantined":report.quarantined,"excluded_rows":report.excluded_source_rows,"invalid_rows":report.invalid_cash,
            "mappings_added":report.attached,"mappings_retired":report.retired,
            "matched_instruments":if report.retired==0 { Some(matched_instruments) } else { None },
            "snapshot_kind":"paired","snapshot_completeness":"reviewed-inputs-matched"
        })).await?;
        sqlx::query("SELECT ops.finish_publication($1,'upstox-crosswalk',$2,$3)")
            .bind(report.known)
            .bind(revision)
            .bind(previous.map(|(run, _)| run))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

fn json_source(
    complete: [u8; 32],
    suspended: [u8; 32],
    funds: Option<[u8; 32]>,
    as_of: DateTime<Utc>,
    removals: Option<[u8; 32]>,
) -> Result<Vec<u8>> {
    let mut manifest = serde_json::json!({
        "complete":hex::encode(complete),"suspended":hex::encode(suspended),
        "funds":funds.map(hex::encode),"as_of":as_of
    });
    if let Some(digest) = removals {
        manifest["confirmed_removals"] = hex::encode(digest).into();
    }
    Ok(serde_json::to_vec(&manifest)?)
}

async fn authorize(db: &mut PgConnection, dataset: Uuid) -> Result<()> {
    let approved:bool=sqlx::query_scalar(
        "SELECT count(*)=3 FROM (SELECT p.id FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
         JOIN source.provider v ON v.id=d.provider_id
         WHERE d.id=$1 AND v.code IN ('upstox','parity-dev-test') AND d.code='instrument-master'
           AND p.use_code IN ('ingest','retain','publish') AND p.scope_code='internal'
           AND p.decision='allow' AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during)
         ORDER BY p.id FOR SHARE OF p) AS grants",
    ).bind(dataset).fetch_one(db).await?;
    ensure!(
        approved,
        "catalogue publication requires current source grants"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn rejects_conflicting_removal_and_gzip_with_trailing_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let proof = directory.path().join("proof.json");
        let key = "NSE_EQ|XS0000000009";
        std::fs::write(
            &proof,
            serde_json::to_vec(&serde_json::json!({"version":1,"removals":[{
                "key":key,"listing":Uuid::from_u128(10),"source_locator":"synthetic notice row 1"
            }]}))
            .unwrap(),
        )
        .unwrap();
        assert!(read_removals(&proof, std::iter::once(key)).is_err());
        assert_eq!(
            read_removals(&proof, std::iter::empty::<&str>())
                .unwrap()
                .0
                .len(),
            1
        );

        let compressed = directory.path().join("instruments.json.gz");
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(b"[]").unwrap();
        let mut valid = gzip.finish().unwrap();
        std::fs::write(&compressed, &valid).unwrap();
        assert!(parse(&compressed).unwrap().0.is_empty());
        valid.extend_from_slice(b"trailing");
        std::fs::write(&compressed, valid).unwrap();
        assert!(parse(&compressed).is_err());
    }
}
