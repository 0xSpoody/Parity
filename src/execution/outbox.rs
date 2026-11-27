use std::time::Duration;

use anyhow::{Result, ensure};
use sqlx::types::Json;
use uuid::Uuid;

use super::{ExecutionStore, Projection};

#[derive(sqlx::FromRow)]
pub struct Delivery {
    pub id: Uuid,
    pub claim: Uuid,
    pub order_id: Uuid,
    pub sequence: i64,
    pub version: i16,
    pub kind: String,
    pub recorded_at: chrono::DateTime<chrono::Utc>,
    pub payload: Json<Projection>,
}

impl ExecutionStore {
    /// Single synthetic destination. The next revision of an order waits for
    /// durable acknowledgement of the current head. The caller may replay.
    pub async fn claim_outbox(&self, limit: i64, lease: Duration) -> Result<Vec<Delivery>> {
        ensure!(
            (1..=64).contains(&limit) && !lease.is_zero() && lease <= Duration::from_secs(60),
            "synthetic outbox limits"
        );
        let ms = i64::try_from(lease.as_millis())?.max(1);
        Ok(sqlx::query_as(
            "WITH ready AS (
                SELECT d.event FROM execution.outbox_delivery d
                JOIN execution.outbox e ON e.id=d.event
                WHERE d.delivered_at IS NULL AND (d.claimed_until IS NULL OR d.claimed_until <= clock_timestamp())
                AND NOT EXISTS (
                    SELECT FROM execution.outbox earlier JOIN execution.outbox_delivery pending ON pending.event=earlier.id
                    WHERE earlier.order_id=e.order_id AND earlier.sequence<e.sequence AND pending.delivered_at IS NULL
                )
                ORDER BY e.recorded_at,e.sequence,e.id LIMIT $1 FOR UPDATE OF d SKIP LOCKED
             ), claimed AS (
                UPDATE execution.outbox_delivery d
                SET claim=gen_random_uuid(),claimed_until=clock_timestamp()+($2 * interval '1 millisecond')
                FROM ready WHERE ready.event=d.event RETURNING d.event,d.claim
             )
             SELECT e.id,c.claim,e.order_id,e.sequence,e.version,e.kind,e.recorded_at,e.payload
             FROM claimed c JOIN execution.outbox e ON e.id=c.event",
        ).bind(limit).bind(ms).fetch_all(&self.pool).await?)
    }

    pub async fn acknowledge_outbox(&self, id: Uuid, claim: Uuid) -> Result<bool> {
        Ok(sqlx::query(
            "UPDATE execution.outbox_delivery SET delivered_at=clock_timestamp()
             WHERE event=$1 AND claim=$2 AND delivered_at IS NULL AND claimed_until>clock_timestamp()",
        ).bind(id).bind(claim).execute(&self.pool).await?.rows_affected() == 1)
    }
}
