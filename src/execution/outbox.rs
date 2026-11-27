use std::time::Duration;

use anyhow::{Result, ensure};
use sqlx::types::Json;
use uuid::Uuid;

use super::{Account, ExecutionStore, Principal, Projection};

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

fn lease_ms(limit: i64, lease: Duration) -> Result<i64> {
    ensure!(
        (1..=64).contains(&limit) && !lease.is_zero() && lease <= Duration::from_secs(60),
        "synthetic outbox limits"
    );
    Ok(i64::try_from(lease.as_millis())?.max(1))
}

impl ExecutionStore {
    /// Trusted internal drain. Account-facing consumers use `claim_subscriber`.
    pub async fn claim_outbox(&self, limit: i64, lease: Duration) -> Result<Vec<Delivery>> {
        let ms = lease_ms(limit, lease)?;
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

    /// Return a bounded batch from an operator-provisioned subscription. A
    /// cursor advances one acknowledged event per order, independently per
    /// subscriber. Empty batches disclose no subscription or grant details.
    pub async fn claim_subscriber(
        &self,
        actor: Principal,
        account: Account,
        subscriber: Uuid,
        limit: i64,
        lease: Duration,
    ) -> Result<Vec<Delivery>> {
        let ms = lease_ms(limit, lease)?;
        Ok(sqlx::query_as(
            "WITH ready AS (
                SELECT e.id,e.order_id FROM execution.subscriber s
                JOIN execution.orders o ON o.tenant=s.tenant AND o.account=s.account
                JOIN execution.account_grant g ON g.tenant=s.tenant AND g.account=s.account
                    AND g.principal=s.principal AND g.listing=o.listing
                LEFT JOIN execution.subscriber_cursor cur ON cur.subscriber=s.id AND cur.order_id=o.id
                JOIN execution.outbox e ON e.order_id=o.id AND e.sequence=coalesce(cur.acknowledged,0)+1
                WHERE s.id=$1 AND s.tenant=$2 AND s.account=$3 AND s.principal=$4
                  AND g.may_read AND NOT g.revoked AND g.expires_at>clock_timestamp()
                  AND (cur.claimed_until IS NULL OR cur.claimed_until<=clock_timestamp())
                ORDER BY e.recorded_at,e.id LIMIT $5
             ), claimed AS (
                INSERT INTO execution.subscriber_cursor AS cur(subscriber,order_id,claim,claimed_until)
                SELECT $1,order_id,gen_random_uuid(),clock_timestamp()+($6 * interval '1 millisecond') FROM ready
                ON CONFLICT (subscriber,order_id) DO UPDATE
                    SET claim=excluded.claim,claimed_until=excluded.claimed_until
                WHERE (cur.claimed_until IS NULL OR cur.claimed_until<=clock_timestamp())
                RETURNING order_id,acknowledged,claim
             )
             SELECT e.id,c.claim,e.order_id,e.sequence,e.version,e.kind,e.recorded_at,e.payload
             FROM claimed c JOIN execution.outbox e ON e.order_id=c.order_id AND e.sequence=c.acknowledged+1
             ORDER BY e.recorded_at,e.id",
        ).bind(subscriber).bind(account.tenant).bind(account.id).bind(actor.0)
            .bind(limit).bind(ms).fetch_all(&self.pool).await?)
    }

    pub async fn acknowledge_subscriber(
        &self,
        actor: Principal,
        account: Account,
        subscriber: Uuid,
        event: Uuid,
        claim: Uuid,
    ) -> Result<bool> {
        Ok(sqlx::query(
            "UPDATE execution.subscriber_cursor cur
             SET acknowledged=e.sequence,claim=NULL,claimed_until=NULL
             FROM execution.subscriber s
             JOIN execution.orders o ON o.tenant=s.tenant AND o.account=s.account
             JOIN execution.account_grant g ON g.tenant=s.tenant AND g.account=s.account
                AND g.principal=s.principal AND g.listing=o.listing
             JOIN execution.outbox e ON e.order_id=o.id
             WHERE s.id=$1 AND s.tenant=$2 AND s.account=$3 AND s.principal=$4
                AND g.may_read AND NOT g.revoked AND g.expires_at>clock_timestamp()
                AND e.id=$5 AND cur.subscriber=s.id AND cur.order_id=e.order_id
                AND e.sequence=cur.acknowledged+1 AND cur.claim=$6 AND cur.claimed_until>clock_timestamp()",
        ).bind(subscriber).bind(account.tenant).bind(account.id).bind(actor.0)
            .bind(event).bind(claim).execute(&self.pool).await?.rows_affected() == 1)
    }
}
