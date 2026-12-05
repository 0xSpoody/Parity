//! Reviewed corrections to the effective interval of an external listing key.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, postgres::types::PgRange, types::Json};
use uuid::Uuid;

use super::{Receipt, correction_evidence};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Correction {
    case_id: Uuid,
    evidence: Uuid,
    operation: Operation,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Reassign {
        assignment: Uuid,
        listing: Uuid,
        capability: Uuid,
        purpose: Purpose,
        from: DateTime<Utc>,
        until: Option<DateTime<Utc>>,
    },
    Reverse {
        publication: i64,
    },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Purpose {
    MarketData,
    Execution,
}

impl Purpose {
    fn code(self) -> &'static str {
        match self {
            Self::MarketData => "market-data",
            Self::Execution => "execution",
        }
    }
}

#[derive(sqlx::FromRow)]
struct Change {
    assignment: Uuid,
    listing: Uuid,
    purpose: String,
    capability: Uuid,
    effective: PgRange<DateTime<Utc>>,
}

pub async fn publish(db: &mut PgConnection, correction: Correction) -> Result<Receipt> {
    ensure!(!correction.case_id.is_nil(), "invalid provider review case");
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset) = correction_evidence(&mut tx, correction.evidence).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'provider-key-correction-v1') RETURNING id",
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
        let exact: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM instrument.provider_mapping_correction
             WHERE publication_version=$1 AND manifest=$2)",
        )
        .bind(publication_version)
        .bind(Json(&correction))
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            exact,
            "provider correction differs from the immutable receipt"
        );
        tx.commit().await?;
        return Ok(Receipt {
            publication_version,
            replayed,
        });
    }
    let (change, reverses) = match correction.operation {
        Operation::Reassign {
            assignment,
            listing,
            capability,
            purpose,
            from,
            until,
        } => {
            ensure!(from<=Utc::now() && from.timestamp_subsec_nanos().is_multiple_of(1000)
                && until.is_none_or(|t|t>from && t.timestamp_subsec_nanos().is_multiple_of(1000)),"invalid correction interval");
            (
                Change {
                    assignment,
                    listing,
                    capability,
                    purpose: purpose.code().into(),
                    effective: (
                        std::ops::Bound::Included(from),
                        until.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
                    )
                        .into(),
                },
                None,
            )
        }
        Operation::Reverse { publication } => {
            let change = sqlx::query_as("SELECT c.after_assignment assignment,b.listing_id listing,
                 n.reviewed_purpose purpose,n.reviewed_capability capability,c.effective_during::tstzrange effective
                FROM instrument.provider_mapping_correction c JOIN instrument.identifier_assignment b ON b.id=c.before_assignment
                JOIN instrument.identifier_namespace n ON n.id=b.namespace_id JOIN source.evidence e ON e.id=c.evidence_id
                WHERE c.publication_version=$1 AND c.case_id=$2 AND c.reverses IS NULL AND e.artifact_id<>$3
                  AND NOT EXISTS(SELECT FROM instrument.provider_mapping_correction r WHERE r.reverses=c.publication_version)")
                .bind(publication).bind(correction.case_id).bind(artifact).fetch_optional(&mut *tx).await?
                .context("no reversible provider correction from this case")?;
            (change, Some(publication))
        }
    };
    let namespace: Uuid = sqlx::query_scalar("SELECT n.id FROM instrument.identifier_assignment prior
        JOIN instrument.identifier_namespace n ON n.id=prior.namespace_id
        JOIN source.provider_capability cap ON cap.id=$3 AND cap.provider_id=n.authority_id
        JOIN instrument.listing target ON target.id=$2 AND target.segment_id=prior.scope_segment_id
        JOIN instrument.active_investment i ON i.id=target.instrument_id AND i.kind IN ('equity','fund_unit')
        WHERE prior.id=$1 AND prior.listing_id<>target.id AND upper_inf(prior.recorded_during)
          AND prior.effective_during @> $4::tstzrange
          AND n.standard='generic' AND n.scope_kind='segment' AND n.target_kind='listing'
          AND (n.reviewed_purpose IS NULL OR (n.reviewed_purpose=$5 AND n.reviewed_capability=$3))
          AND (n.code<>'upstox-instrument-key' OR EXISTS (
            SELECT FROM instrument.identifier_assignment isin WHERE isin.instrument_id=target.instrument_id
              AND isin.standard='isin' AND isin.value=split_part(prior.value,'|',2)
              AND upper_inf(isin.recorded_during) AND isin.effective_during @> $4::tstzrange))
          AND NOT EXISTS (SELECT FROM unnest(ARRAY[prior.instrument_id,target.instrument_id]) subject(id)
            WHERE NOT EXISTS (SELECT FROM instrument.identity_review h JOIN source.evidence p ON p.id=h.evidence_id
              WHERE h.instrument_id=subject.id AND h.case_id=$6 AND p.artifact_id<>$7 AND h.decision='quarantine'
                AND h.effective_at<=statement_timestamp() AND h.publication_version=(
                    SELECT max(publication_version) FROM instrument.identity_review WHERE case_id=$6)))")
        .bind(change.assignment).bind(change.listing).bind(change.capability).bind(change.effective)
        .bind(&change.purpose).bind(correction.case_id).bind(artifact).fetch_optional(&mut *tx).await?
        .context("stale or conflicting provider mapping, unverified target, route or case")?;
    sqlx::query(
        "UPDATE instrument.identifier_namespace SET reviewed_purpose=$2,reviewed_capability=$3
        WHERE id=$1 AND reviewed_purpose IS NULL",
    )
    .bind(namespace)
    .bind(&change.purpose)
    .bind(change.capability)
    .execute(&mut *tx)
    .await?;

    let before = change.assignment;
    let after: Uuid = sqlx::query_scalar(include_str!("provider_mapping_edit.sql"))
        .bind(before)
        .bind(change.listing)
        .bind(change.effective)
        .bind(correction.evidence)
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO instrument.provider_mapping_correction(publication_version,case_id,evidence_id,
        before_assignment,after_assignment,effective_during,reverses,manifest) VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
        .bind(publication_version).bind(correction.case_id).bind(correction.evidence).bind(before)
        .bind(after).bind(change.effective).bind(reverses).bind(Json(&correction)).execute(&mut *tx).await?;
    let prior: Option<Uuid> = sqlx::query_scalar("SELECT last_run_id FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code='provider-key-correction'")
        .bind(dataset).fetch_optional(&mut *tx).await?;
    let committed: i64 =
        sqlx::query_scalar("SELECT ops.finish_publication(1,'provider-key-correction',$1,$2)")
            .bind(correction.evidence.to_string())
            .bind(prior)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        publication_version == committed,
        "provider correction publication changed"
    );
    tx.commit().await?;
    Ok(Receipt {
        publication_version,
        replayed,
    })
}
