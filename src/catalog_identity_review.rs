use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

pub mod issuer;
pub mod provider;
pub mod security;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Review {
    case_id: Uuid,
    evidence: Uuid,
    affected: Vec<Uuid>,
    decision: String,
    reason: String,
    effective_at: DateTime<Utc>,
}

#[derive(Serialize)]
pub struct Receipt {
    pub publication_version: i64,
    pub replayed: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListingCorrection {
    case_id: Uuid,
    evidence: Uuid,
    effective_at: DateTime<Utc>,
    old_listing: Uuid,
    replacement_listing: Uuid,
}

pub async fn correct_listing(db: &mut PgConnection, request: ListingCorrection) -> Result<Receipt> {
    ensure!(
        request.old_listing != request.replacement_listing
            && request.effective_at <= Utc::now()
            && request
                .effective_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1000),
        "invalid listing correction"
    );
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset) = correction_evidence(&mut tx, request.evidence).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'listing-correction-v1') RETURNING id",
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
            "SELECT EXISTS (SELECT FROM instrument.listing_identity_correction
            WHERE old_listing=$1 AND replacement_listing=$2 AND case_id=$3 AND evidence_id=$4
              AND effective_at=$5 AND publication_version=$6)",
        )
        .bind(request.old_listing)
        .bind(request.replacement_listing)
        .bind(request.case_id)
        .bind(request.evidence)
        .bind(request.effective_at)
        .bind(publication_version)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            exact,
            "listing correction differs from its committed receipt"
        );
    } else {
        let changed = sqlx::query("WITH current_case AS (
            SELECT ARRAY_AGG(r.instrument_id) AS members,r.decision,r.effective_at,p.artifact_id
            FROM instrument.identity_review r JOIN source.evidence p ON p.id=r.evidence_id
            WHERE r.case_id=$3 AND r.publication_version=(
                SELECT max(publication_version) FROM instrument.identity_review WHERE case_id=$3)
            GROUP BY r.decision,r.effective_at,p.artifact_id
        ) INSERT INTO instrument.listing_identity_correction(old_listing,replacement_listing,case_id,evidence_id,
            effective_at,recorded_at,publication_version)
        SELECT old.id,target.id,$3,$4,$5,ops.publication_recorded_at(),$6
        FROM instrument.listing old JOIN instrument.listing target ON target.id=$2 AND target.segment_id=old.segment_id
            JOIN instrument.active_investment p ON p.id=target.instrument_id CROSS JOIN current_case q
        WHERE old.id=$1 AND q.decision='quarantine' AND q.artifact_id<>$7 AND q.effective_at<=$5
            AND old.instrument_id=ANY(q.members) AND target.instrument_id=ANY(q.members)
            AND NOT EXISTS (SELECT FROM instrument.listing_identity_correction c
                WHERE c.old_listing=target.id OR c.replacement_listing=old.id)").bind(request.old_listing)
            .bind(request.replacement_listing).bind(request.case_id).bind(request.evidence).bind(request.effective_at)
            .bind(publication_version).bind(artifact).execute(&mut *tx).await?.rows_affected();
        ensure!(
            changed == 1,
            "listing correction needs both identities held in one case, the same segment, and new evidence without a redirect chain"
        );
        let prior: Option<Uuid> = sqlx::query_scalar(
            "SELECT last_run_id FROM ops.checkpoint
            WHERE dataset_id=$1 AND stream_code='listing-correction'",
        )
        .bind(dataset)
        .fetch_optional(&mut *tx)
        .await?;
        let saved: i64 =
            sqlx::query_scalar("SELECT ops.finish_publication(1,'listing-correction',$1,$2)")
                .bind(request.evidence.to_string())
                .bind(prior)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            saved == publication_version,
            "unexpected listing correction version"
        );
    }
    tx.commit().await?;
    Ok(Receipt {
        publication_version,
        replayed,
    })
}

async fn correction_evidence(db: &mut PgConnection, evidence: Uuid) -> Result<(Uuid, Uuid)> {
    sqlx::query_as(
        "SELECT a.id, d.id FROM source.evidence e
        JOIN source.artifact a ON a.id=e.artifact_id JOIN source.dataset d ON d.id=a.dataset_id
        WHERE e.id=$1 AND e.basis='observed' AND d.code='identity-corrections'
        AND pg_has_role(current_user,'parity_migrator','USAGE') AND a.captured_at<=statement_timestamp()
        AND (SELECT count(*)=3 FROM (SELECT p.id FROM source.dataset_permission p
          WHERE p.dataset_id=d.id AND p.scope_code='internal' AND p.decision='allow'
            AND p.use_code IN ('ingest','retain','publish') AND upper_inf(p.recorded_during)
            AND p.effective_during @> statement_timestamp() ORDER BY p.id FOR SHARE) rights)",
    ).bind(evidence).fetch_optional(db).await?.context("identity review requires licensed observed correction evidence")
}

pub async fn publish(db: &mut PgConnection, mut review: Review) -> Result<Receipt> {
    review.affected.sort_unstable();
    ensure!(
        !review.case_id.is_nil()
            && (1..=32).contains(&review.affected.len())
            && review.affected.windows(2).all(|w| w[0] != w[1])
            && !review.affected.contains(&Uuid::nil())
            && matches!(review.decision.as_str(), "quarantine" | "release")
            && !review.reason.trim().is_empty()
            && review.reason.len() <= 500
            && !review.reason.chars().any(char::is_control)
            && review.effective_at <= Utc::now()
            && review
                .effective_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1000),
        "invalid identity review"
    );
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset) = correction_evidence(&mut tx, review.evidence).await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'identity-review-v1') RETURNING id",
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
        let exact: Option<Vec<Uuid>> = sqlx::query_scalar("SELECT array_agg(instrument_id ORDER BY instrument_id)
           FROM instrument.identity_review WHERE publication_version=$1 AND case_id=$2 AND evidence_id=$3
           AND decision=$4 AND effective_at=$5 AND reason=$6")
            .bind(publication_version).bind(review.case_id).bind(review.evidence).bind(&review.decision)
            .bind(review.effective_at).bind(&review.reason).fetch_one(&mut *tx).await?;
        ensure!(
            exact.as_ref() == Some(&review.affected),
            "replayed identity review differs from the published decision"
        );
    } else {
        let previous: Option<(String,DateTime<Utc>,Uuid,Vec<Uuid>)> = sqlx::query_as("SELECT decision,effective_at,evidence_id,
            array_agg(instrument_id ORDER BY instrument_id) FROM instrument.identity_review WHERE case_id=$1
            GROUP BY publication_version,decision,effective_at,evidence_id ORDER BY publication_version DESC LIMIT 1")
            .bind(review.case_id).fetch_optional(&mut *tx).await?;
        match previous {
            None => ensure!(
                review.decision == "quarantine",
                "identity review must start with a quarantine"
            ),
            Some((decision, effective, evidence, affected)) => ensure!(
                decision != review.decision
                    && evidence != review.evidence
                    && effective <= review.effective_at
                    && affected == review.affected,
                "identity review requires new evidence, a valid transition and the original affected UUIDs"
            ),
        }
        sqlx::query("INSERT INTO instrument.identity_review(case_id,instrument_id,evidence_id,decision,reason,effective_at,recorded_at)
            SELECT $1,id,$2,$3,$4,$5,ops.publication_recorded_at() FROM unnest($6::uuid[]) AS x(id)")
            .bind(review.case_id).bind(review.evidence).bind(&review.decision).bind(&review.reason)
            .bind(review.effective_at).bind(&review.affected).execute(&mut *tx).await?;
        let prior: Option<Uuid> = sqlx::query_scalar(
            "SELECT last_run_id FROM ops.checkpoint
            WHERE dataset_id=$1 AND stream_code='identity-review'",
        )
        .bind(dataset)
        .fetch_optional(&mut *tx)
        .await?;
        let committed: i64 =
            sqlx::query_scalar("SELECT ops.finish_publication($1,'identity-review',$2,$3)")
                .bind(review.affected.len() as i64)
                .bind(review.evidence.to_string())
                .bind(prior)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            committed == publication_version,
            "unexpected identity review publication version"
        );
    }
    tx.commit().await?;
    Ok(Receipt {
        publication_version,
        replayed,
    })
}
