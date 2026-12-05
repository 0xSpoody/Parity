use anyhow::Result;
use serde_json::Value;
use sqlx::{PgConnection, types::Json};
use uuid::Uuid;

/// Save adapter measurements inside the same transaction as the run or publication.
pub(crate) async fn record(db: &mut PgConnection, run: Uuid, metrics: Value) -> Result<()> {
    sqlx::query("INSERT INTO ops.catalog_reconciliation_metrics(run_id,metrics) VALUES($1,$2)")
        .bind(run)
        .bind(Json(metrics))
        .execute(db)
        .await?;
    Ok(())
}

pub async fn read(db: &mut PgConnection, dataset: Uuid, limit: i64) -> Result<Value> {
    let mut report: Value = sqlx::query_scalar("SELECT ops.catalog_reconciliation_report($1,$2)")
        .bind(dataset)
        .bind(limit)
        .fetch_one(&mut *db)
        .await?;
    let nav: bool = sqlx::query_scalar(
        "SELECT to_regprocedure('history_slice.catalog_nav_reports(uuid,bigint)') IS NOT NULL",
    )
    .fetch_one(&mut *db)
    .await?;
    if nav {
        report["valuations"] =
            sqlx::query_scalar("SELECT history_slice.catalog_nav_reports($1,$2)")
                .bind(dataset)
                .bind(limit)
                .fetch_one(db)
                .await?;
    }
    Ok(report)
}
