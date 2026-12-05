use std::collections::BTreeSet;

use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

use super::{Receipt, correction_evidence};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Correction {
    case: Uuid,
    evidence: Uuid,
    effective_at: DateTime<Utc>,
    operation: Operation,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Split { original: Uuid, targets: Vec<Uuid> },
    Merge { originals: Vec<Uuid>, target: Uuid },
    Issuer { associations: Vec<Issuer> },
    Reverse { publication: i64 },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Issuer {
    instrument: Uuid,
    original: Uuid,
    target: Uuid,
}

pub async fn publish(db: &mut PgConnection, mut correction: Correction) -> Result<Receipt> {
    ensure!(
        !correction.case.is_nil()
            && correction.effective_at <= Utc::now()
            && correction
                .effective_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1000),
        "invalid security correction date or case"
    );
    let mut issues = Vec::new();
    let (kind, reverses, expected) = match &mut correction.operation {
        Operation::Split { original, targets } => {
            targets.sort_unstable();
            ensure!(
                (2..=31).contains(&targets.len()) && targets.windows(2).all(|p| p[0] != p[1]),
                "invalid split targets"
            );
            issues.extend(targets.iter().map(|target| (*original, *target)));
            ("split", None, targets.len())
        }
        Operation::Merge { originals, target } => {
            originals.sort_unstable();
            ensure!(
                (2..=31).contains(&originals.len()) && originals.windows(2).all(|p| p[0] != p[1]),
                "invalid merge members"
            );
            issues.extend(originals.iter().map(|original| (*original, *target)));
            ("merge", None, originals.len())
        }
        Operation::Issuer { associations } => {
            associations.sort_unstable_by_key(|entry| entry.instrument);
            ensure!(
                (1..=32).contains(&associations.len())
                    && associations
                        .windows(2)
                        .all(|p| p[0].instrument != p[1].instrument),
                "invalid issuer association members"
            );
            ("issuer", None, associations.len())
        }
        Operation::Reverse { publication } => {
            ensure!(*publication > 0, "invalid prior publication");
            ("reverse", Some(*publication), 1)
        }
    };
    ensure!(
        issues.iter().all(|(old, new)| old != new),
        "identity correction points to the same security"
    );
    let manifest = Json(&correction);
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset) = correction_evidence(&mut tx, correction.evidence).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'security-correction-v1') RETURNING id",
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
    if replayed {
        let verified: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM instrument.security_identity_correction
            WHERE publication_version=$1 AND manifest=$2)",
        )
        .bind(version)
        .bind(manifest)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            verified,
            "security correction differs from the immutable receipt"
        );
    } else {
        let held:Vec<Uuid>=sqlx::query_scalar("SELECT r.instrument_id FROM instrument.identity_review r
            JOIN source.evidence e ON e.id=r.evidence_id
            WHERE r.case_id=$1 AND r.publication_version=(SELECT max(publication_version) FROM instrument.identity_review WHERE case_id=$1)
              AND r.decision='quarantine' AND r.effective_at<=$2 AND e.artifact_id<>$3")
            .bind(correction.case).bind(correction.effective_at).bind(artifact).fetch_all(&mut *tx).await?;
        ensure!(
            !held.is_empty(),
            "security correction requires an open identity quarantine and separate evidence"
        );
        if let Some(prior) = reverses {
            let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.security_identity_correction c
                JOIN source.evidence e ON e.id=c.evidence_id WHERE c.publication_version=$1 AND c.case_id=$2
                AND c.reverses IS NULL AND c.effective_at<=$3 AND e.artifact_id<>$4)")
                .bind(prior).bind(correction.case).bind(correction.effective_at).bind(artifact).fetch_one(&mut *tx).await?;
            ensure!(
                valid,
                "only an original correction from this held case can be reversed"
            );
        } else {
            let affected = match &correction.operation {
                Operation::Issuer { associations } => associations
                    .iter()
                    .map(|a| a.instrument)
                    .collect::<BTreeSet<_>>(),
                _ => issues.iter().flat_map(|&(a, b)| [a, b]).collect(),
            };
            ensure!(
                !affected.is_empty() && affected.iter().all(|member| held.contains(member)),
                "all correction identities must be held by the same case"
            );
        }
        sqlx::query("INSERT INTO instrument.security_identity_correction(publication_version,case_id,effective_at,recorded_at,
            action,reverses,evidence_id,manifest) VALUES($1,$2,$3,ops.publication_recorded_at(),$4,$5,$6,$7)")
            .bind(version).bind(correction.case).bind(correction.effective_at).bind(kind).bind(reverses)
            .bind(correction.evidence).bind(manifest).execute(&mut *tx).await?;
        let changed = if kind == "issuer" {
            sqlx::query("INSERT INTO instrument.security_issuer_edge(publication_version,instrument_id,original,target)
                SELECT $1,x.instrument,x.original,x.target
                FROM jsonb_to_recordset($2::jsonb#>'{operation,associations}') x(instrument uuid,original uuid,target uuid)
                JOIN instrument.active_investment i ON i.id=x.instrument
                WHERE x.target<>x.original AND EXISTS (SELECT FROM instrument.issuer_identity y WHERE y.issuer_id=x.target)
                  AND instrument.security_issuer_at(x.instrument,$3,statement_timestamp())=x.original
                  AND NOT EXISTS (SELECT FROM instrument.security_issuer_edge e
                      JOIN instrument.security_identity_correction prior USING(publication_version)
                      LEFT JOIN instrument.security_identity_correction reversal ON reversal.reverses=prior.publication_version
                      WHERE e.instrument_id=x.instrument AND (reversal.effective_at IS NULL OR reversal.effective_at>$3))")
                .bind(version).bind(Json(&correction)).bind(correction.effective_at).execute(&mut *tx).await?.rows_affected()
        } else if reverses.is_some() {
            1
        } else {
            let originals: Vec<_> = issues.iter().map(|&(original, _)| original).collect();
            let targets: Vec<_> = issues.iter().map(|&(_, target)| target).collect();
            sqlx::query("INSERT INTO instrument.security_identity_edge(publication_version,original,target)
                SELECT $1,x.original,x.target FROM unnest($2::uuid[],$3::uuid[]) x(original,target)
                JOIN instrument.active_investment i ON i.id=x.original
                JOIN instrument.active_investment j ON j.id=x.target AND j.kind=i.kind
                WHERE NOT EXISTS (SELECT FROM instrument.security_identity_edge e
                    JOIN instrument.security_identity_correction prior USING(publication_version)
                    LEFT JOIN instrument.security_identity_correction reversal ON reversal.reverses=prior.publication_version
                    WHERE (e.original IN (x.original,x.target) OR e.target IN (x.original,x.target))
                      AND (reversal.effective_at IS NULL OR reversal.effective_at>$4))")
                .bind(version).bind(originals).bind(targets).bind(correction.effective_at).execute(&mut *tx).await?.rows_affected()
        };
        ensure!(
            changed == expected as u64,
            "some correction facts are not verified, conflict, or require reversal first"
        );
        let prior:Option<Uuid>=sqlx::query_scalar("SELECT last_run_id FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code='security-correction'")
            .bind(dataset).fetch_optional(&mut *tx).await?;
        let receipt: i64 =
            sqlx::query_scalar("SELECT ops.finish_publication($1,'security-correction',$2,$3)")
                .bind(changed as i64)
                .bind(correction.evidence.to_string())
                .bind(prior)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            version == receipt,
            "security correction publication version changed"
        );
    }
    tx.commit().await?;
    Ok(Receipt {
        publication_version: version,
        replayed,
    })
}
