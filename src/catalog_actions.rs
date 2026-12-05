use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub evidence: Uuid,
    pub predecessor: Uuid,
    pub old_isin: String,
    pub kind: String,
    pub effective_at: DateTime<Utc>,
    pub successors: Vec<Successor>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Successor {
    pub instrument: Uuid,
    pub isin: String,
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub version: i64,
    pub edges: i64,
    pub replayed: bool,
}

pub async fn publish(db: &mut PgConnection, action: &Action) -> Result<Receipt> {
    ensure!(
        (1..=32).contains(&action.successors.len()),
        "invalid successor count"
    );
    ensure!(
        action
            .effective_at
            .timestamp_subsec_nanos()
            .is_multiple_of(1_000),
        "source time requires microsecond precision"
    );
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='15s'; SET LOCAL statement_timeout='120s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset): (Uuid, Uuid) =
        sqlx::query_as("SELECT * FROM source.equity_action_artifact($1)")
            .bind(action.evidence)
            .fetch_optional(&mut *tx)
            .await?
            .context("missing approved corporate action evidence")?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'equity-action-v1') RETURNING id",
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
    let successors = Json(&action.successors);
    let edges = if replayed {
        let exact: bool = sqlx::query_scalar("WITH existing AS (
            SELECT successor AS instrument,successor_isin AS isin FROM instrument.equity_corporate_action
            WHERE publication_version=$1 AND action_id=$2 AND predecessor=$3 AND predecessor_isin=$4
              AND kind=$5 AND effective_at=$6
          ), requested AS (SELECT * FROM jsonb_to_recordset($7) AS x(instrument uuid,isin text))
          SELECT (SELECT count(*) FROM existing) > 0 AND NOT EXISTS (
              (SELECT * FROM existing EXCEPT ALL SELECT * FROM requested)
              UNION ALL (SELECT * FROM requested EXCEPT ALL SELECT * FROM existing))")
            .bind(version).bind(action.evidence).bind(action.predecessor).bind(&action.old_isin)
            .bind(&action.kind).bind(action.effective_at).bind(successors).fetch_one(&mut *tx).await?;
        ensure!(
            exact,
            "published corporate action differs from the reviewed submission"
        );
        action.successors.len() as i64
    } else {
        let prior: Option<Uuid> = sqlx::query_scalar(
            "SELECT last_run_id FROM ops.checkpoint
            WHERE dataset_id=$1 AND stream_code='equity-action'",
        )
        .bind(dataset)
        .fetch_optional(&mut *tx)
        .await?;
        let edges: i64 = sqlx::query_scalar(
            "SELECT instrument.record_equity_corporate_action($1,$2,$3,$4,$5,$6)",
        )
        .bind(action.evidence)
        .bind(action.predecessor)
        .bind(&action.old_isin)
        .bind(&action.kind)
        .bind(action.effective_at)
        .bind(successors)
        .fetch_one(&mut *tx)
        .await?;
        let applied: i64 =
            sqlx::query_scalar("SELECT ops.finish_publication($1,'equity-action',$2,$3)")
                .bind(edges)
                .bind(action.evidence.to_string())
                .bind(prior)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            version == applied,
            "unexpected corporate action publication version"
        );
        edges
    };
    tx.commit()
        .await
        .context("commit corporate action and publication receipt")?;
    Ok(Receipt {
        version,
        edges,
        replayed,
    })
}
