use std::{
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{input, market_data::Source};

use super::{Field, Grant, Key, MAX_SUBSCRIPTIONS};

const REFRESH: Duration = Duration::from_millis(250);
const LEASE: Duration = Duration::from_secs(1);

/// One subscription entitlement covers one provider dataset and local scope.
/// Share the returned grant for connections with the identical allowed keys.
pub struct DatasetGrant;

impl DatasetGrant {
    /// Each component retains its own expiry, scope and permission generation.
    pub fn multiplex(grants: &[Arc<Grant>], lifetime: Duration) -> Result<Arc<Grant>> {
        Grant::combine(grants, lifetime)
    }

    pub async fn open(
        db: PgPool,
        scope: &str,
        keys: &[Key],
        lifetime: Duration,
    ) -> Result<Arc<Grant>> {
        ensure!(
            input::code(scope) && (1..=MAX_SUBSCRIPTIONS).contains(&keys.len()),
            "invalid dataset grant request"
        );
        let source = keys[0].source;
        ensure!(
            keys.iter().all(|key| key.source.provider == source.provider
                && key.source.dataset == source.dataset),
            "dataset entitlement requires homogeneous subscriptions"
        );
        let derived = keys
            .iter()
            .any(|key| matches!(key.field, Field::Candles(_)));
        let (generation, until) = observe(&db, scope, source, derived)
            .await
            .context("no applicable live dataset entitlement")?;
        let grant = Grant::create(keys.iter().copied(), lifetime, Some(until))?;
        tokio::spawn(follow(
            db,
            scope.to_owned(),
            source,
            derived,
            generation,
            Arc::downgrade(&grant),
        ));
        Ok(grant)
    }
}

async fn follow(
    db: PgPool,
    scope: String,
    source: Source,
    derived: bool,
    generation: Vec<Uuid>,
    grant: Weak<Grant>,
) {
    loop {
        tokio::time::sleep(REFRESH).await;
        if grant.strong_count() == 0 {
            return;
        }
        let observation = observe(&db, &scope, source, derived).await;
        let Some(grant) = grant.upgrade() else {
            return;
        };
        if let Ok((seen, until)) = observation
            && seen == generation
            && grant.renew_authority(until)
        {
            continue;
        }
        grant.revoke();
        return;
    }
}

async fn observe(
    db: &PgPool,
    scope: &str,
    source: Source,
    derived: bool,
) -> Result<(Vec<Uuid>, Instant)> {
    let started = Instant::now();
    let query = sqlx::query_as::<_,(Vec<Uuid>,i64)>("SELECT array_agg(p.id ORDER BY p.id),
        floor(extract(epoch FROM least(interval '1 second',min(upper(p.effective_during))-statement_timestamp()))*1000)::bigint
        FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
        WHERE d.id=$1 AND d.provider_id=$2 AND p.scope_code=$3 AND p.decision='allow'
          AND (p.use_code IN ('receive','process','display') OR ($4 AND p.use_code='derive')) AND upper_inf(p.recorded_during)
          AND p.effective_during @> statement_timestamp() HAVING count(*)=CASE WHEN $4 THEN 4 ELSE 3 END")
        .bind(source.dataset).bind(source.provider).bind(scope).bind(derived).fetch_optional(db);
    let (ids, millis) = tokio::time::timeout(REFRESH, query)
        .await??
        .context("live dataset rights unavailable")?;
    let remaining = Duration::from_millis(u64::try_from(millis)?).min(LEASE);
    let until = started + remaining;
    ensure!(
        until > Instant::now(),
        "live dataset rights expired during admission"
    );
    Ok((ids, until))
}
