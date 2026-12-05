//! Supervised corrections to equity issuer registry keys. Legal entities and
//! already issued securities keep their permanent identifiers.
use std::collections::BTreeSet;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

use super::{Receipt, correction_evidence};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Correction {
    case_id: Uuid,
    evidence: Uuid,
    effective_at: DateTime<Utc>,
    operation: Operation,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Split { keys: Vec<Key> },
    Merge { keys: Vec<Key> },
    Reassociate { keys: Vec<Key> },
    Reverse { publication: i64 },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Key {
    registry: Uuid,
    value: String,
    original: Uuid,
    target: Uuid,
}

impl Correction {
    fn prepare(&mut self) -> Result<(&'static str, Option<i64>, &[Key])> {
        ensure!(
            !self.case_id.is_nil()
                && self.effective_at <= Utc::now()
                && self
                    .effective_at
                    .timestamp_subsec_nanos()
                    .is_multiple_of(1000),
            "invalid issuer review case or time"
        );
        let (action, keys) = match &mut self.operation {
            Operation::Split { keys } => ("split", keys),
            Operation::Merge { keys } => ("merge", keys),
            Operation::Reassociate { keys } => ("reassociate", keys),
            Operation::Reverse { publication } => {
                ensure!(*publication > 0, "invalid original issuer correction");
                return Ok(("reverse", Some(*publication), &[]));
            }
        };
        keys.sort_unstable_by(|a, b| (a.registry, &a.value).cmp(&(b.registry, &b.value)));
        ensure!(
            (1..=32).contains(&keys.len())
                && keys
                    .windows(2)
                    .all(|p| (p[0].registry, &p[0].value) != (p[1].registry, &p[1].value))
                && keys.iter().all(|key| key.original != key.target
                    && !key.value.is_empty()
                    && key.value.len() <= 255
                    && key.value.trim() == key.value
                    && !key.value.chars().any(char::is_control)),
            "invalid or repeated issuer registry key"
        );
        let originals: BTreeSet<_> = keys.iter().map(|key| key.original).collect();
        let targets: BTreeSet<_> = keys.iter().map(|key| key.target).collect();
        ensure!(
            originals.is_disjoint(&targets)
                && match action {
                    "split" => originals.len() == 1 && targets.len() > 1,
                    "merge" => originals.len() > 1 && targets.len() == 1,
                    _ => keys.len() == 1,
                },
            "issuer correction keys do not describe the requested relationship"
        );
        Ok((action, None, keys))
    }
}

pub async fn publish(db: &mut PgConnection, mut correction: Correction) -> Result<Receipt> {
    let (action, reverses, keys) = correction.prepare()?;
    // Bind the already normalized set so retry receipt validation is independent of input order.
    let key_data = serde_json::to_value(keys)?;
    let count = keys.len();
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset) = correction_evidence(&mut tx, correction.evidence).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'issuer-registry-correction-v1') RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .fetch_one(&mut *tx)
    .await?;
    let (publication_version, replayed): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    if replayed {
        let exact:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.issuer_registry_correction WHERE publication_version=$1 AND manifest=$2)")
            .bind(publication_version).bind(Json(&correction)).fetch_one(&mut *tx).await?;
        ensure!(
            exact,
            "issuer correction differs from the immutable receipt"
        );
    } else {
        let held:Vec<Uuid>=sqlx::query_scalar("SELECT r.instrument_id FROM instrument.identity_review r
            JOIN source.evidence e ON e.id=r.evidence_id WHERE r.case_id=$1 AND r.effective_at<=statement_timestamp()
              AND r.decision='quarantine' AND e.artifact_id<>$2 AND r.publication_version=(
                  SELECT max(publication_version) FROM instrument.identity_review WHERE case_id=$1)")
            .bind(correction.case_id).bind(artifact).fetch_all(&mut *tx).await?;
        ensure!(
            !held.is_empty(),
            "issuer registry correction needs a separate open identity hold"
        );
        let input = if let Some(prior) = reverses {
            let (prior_artifact,prior_keys):(Uuid,serde_json::Value)=sqlx::query_as("SELECT ev.artifact_id,c.manifest#>'{operation,keys}'
                FROM instrument.issuer_registry_correction c JOIN source.evidence ev ON ev.id=c.evidence_id
                WHERE c.publication_version=$1 AND c.case_id=$2 AND c.effective_at<=$3 AND c.reverses IS NULL
                  AND NOT EXISTS(SELECT FROM instrument.issuer_registry_correction r WHERE r.reverses=c.publication_version)")
                .bind(prior).bind(correction.case_id).bind(correction.effective_at).fetch_optional(&mut *tx).await?
                .context("no reversible issuer correction from this case")?;
            ensure!(
                prior_artifact != artifact,
                "issuer reversal requires independent evidence"
            );
            prior_keys
        } else {
            key_data
        };
        let all_held:bool=sqlx::query_scalar("WITH entities AS (
            SELECT original id FROM jsonb_to_recordset($1::jsonb) k(original uuid)
            UNION SELECT target FROM jsonb_to_recordset($1::jsonb) k(target uuid)
        ), affected AS (
            SELECT s.instrument_id FROM instrument.issued_security s JOIN entities e ON e.id=s.issuer_id WHERE s.kind='equity'
        ) SELECT EXISTS(SELECT FROM affected) AND NOT EXISTS(SELECT FROM affected WHERE NOT instrument_id=ANY($2::uuid[]))")
            .bind(Json(&input)).bind(held).fetch_one(&mut *tx).await?;
        ensure!(
            all_held,
            "all equities of the explicitly affected issuers must be held by this case"
        );
        sqlx::query("INSERT INTO instrument.issuer_registry_correction(publication_version,case_id,effective_at,recorded_at,
            action,reverses,evidence_id,manifest) VALUES($1,$2,$3,ops.publication_recorded_at(),$4,$5,$6,$7)")
            .bind(publication_version).bind(correction.case_id).bind(correction.effective_at).bind(action).bind(reverses)
            .bind(correction.evidence).bind(Json(&correction)).execute(&mut *tx).await?;
        if reverses.is_none() {
            let inserted=sqlx::query("INSERT INTO instrument.issuer_registry_edge(publication_version,registry_id,value,original,target)
                SELECT $1,k.registry,k.value,k.original,k.target
                FROM jsonb_to_recordset($2::jsonb) k(registry uuid,value text,original uuid,target uuid)
                JOIN instrument.issuer_identity i ON i.registry_id=k.registry AND i.value=k.value AND i.issuer_id=k.original
                WHERE k.original<>k.target AND EXISTS (SELECT FROM instrument.issuer_identity proven WHERE proven.issuer_id=k.target)
                  AND NOT EXISTS (SELECT FROM instrument.issuer_registry_edge old
                    JOIN instrument.issuer_registry_correction prior USING(publication_version)
                    LEFT JOIN instrument.issuer_registry_correction r ON r.reverses=prior.publication_version
                    WHERE old.registry_id=k.registry AND old.value=k.value AND (r.effective_at IS NULL OR r.effective_at>$3))")
                .bind(publication_version).bind(Json(&input)).bind(correction.effective_at).execute(&mut *tx).await?.rows_affected();
            ensure!(
                inserted == count as u64,
                "issuer keys are unverified or overlap an earlier correction"
            );
        }
        let prior:Option<Uuid>=sqlx::query_scalar("SELECT last_run_id FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code='issuer-registry-correction'")
            .bind(dataset).fetch_optional(&mut *tx).await?;
        let aliases = input
            .as_array()
            .context("issuer registry receipt is inconsistent")?
            .len() as i64;
        let committed: i64 = sqlx::query_scalar(
            "SELECT ops.finish_publication($1,'issuer-registry-correction',$2,$3)",
        )
        .bind(aliases)
        .bind(correction.evidence.to_string())
        .bind(prior)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            publication_version == committed,
            "issuer correction publication changed"
        );
    }
    tx.commit().await?;
    Ok(Receipt {
        publication_version,
        replayed,
    })
}
