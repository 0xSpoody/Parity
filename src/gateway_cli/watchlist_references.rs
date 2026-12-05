use std::{io::Read, path::PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    operation: Operation,
}

#[derive(clap::Subcommand)]
enum Operation {
    Audit {
        #[arg(long, requires = "after_listing")]
        after_watchlist: Option<Uuid>,
        #[arg(long, requires = "after_watchlist")]
        after_listing: Option<Uuid>,
    },
    Apply {
        manifest: PathBuf,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Review {
    review: Uuid,
    watchlist: Uuid,
    legacy_listing: Uuid,
    evidence: Uuid,
    observed_at: DateTime<Utc>,
    decision: Decision,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Decision {
    Quarantine {
        reason: String,
    },
    Resolve {
        listing: Uuid,
        instrument: Uuid,
        isin: String,
    },
}

#[derive(sqlx::FromRow)]
struct UnresolvedReference {
    watchlist_id: Uuid,
    listing_id: Uuid,
    review_id: Option<Uuid>,
    reason: Option<String>,
    recorded_at: Option<DateTime<Utc>>,
}

pub async fn run(args: Args) -> Result<()> {
    let url = Zeroizing::new(
        std::env::var("PARITY_DEV_MIGRATION_URL").context("development writer settings missing")?,
    );
    let mut db = PgConnection::connect(&url)
        .await
        .map_err(|_| anyhow::anyhow!("cannot open development review connection"))?;
    parity_db::history::eod::verify_admin(&mut db).await?;
    let result = match args.operation {
        Operation::Audit {
            after_watchlist,
            after_listing,
        } => audit(&mut db, after_watchlist, after_listing).await?,
        Operation::Apply { manifest } => {
            let mut body = Vec::new();
            std::fs::File::open(manifest)?
                .take(16 * 1024 + 1)
                .read_to_end(&mut body)?;
            ensure!(body.len() <= 16 * 1024, "review manifest exceeds 16 KiB");
            apply(&mut db, &serde_json::from_slice(&body)?).await?
        }
    };
    println!("{result}");
    Ok(())
}

async fn audit(
    db: &mut PgConnection,
    watchlist: Option<Uuid>,
    listing: Option<Uuid>,
) -> Result<Value> {
    let mut rows: Vec<UnresolvedReference> = sqlx::query_as(
        "SELECT w.watchlist_id,w.listing_id,r.id AS review_id,
            r.submission#>>'{decision,reason}' AS reason,r.recorded_at
        FROM local_workspace.watchlist_item w LEFT JOIN instrument.listing l ON l.id=w.listing_id
        LEFT JOIN LATERAL (SELECT review.id,review.submission,review.recorded_at
            FROM local_workspace.watchlist_reference_review review
            WHERE review.watchlist_id=w.watchlist_id AND review.legacy_listing_id=w.listing_id
            ORDER BY review.recorded_at DESC,review.id LIMIT 1) r ON true
        WHERE l.id IS NULL AND ($1::uuid IS NULL OR (w.watchlist_id,w.listing_id)>($1,$2::uuid))
        ORDER BY w.watchlist_id,w.listing_id LIMIT 101",
    )
    .bind(watchlist)
    .bind(listing)
    .fetch_all(db)
    .await?;
    let next = if rows.len() == 101 {
        rows.truncate(100);
        rows.last().map(|r| (r.watchlist_id, r.listing_id))
    } else {
        None
    };
    Ok(json!({"unresolved":rows.into_iter().map(|row|json!({
                "watchlist":row.watchlist_id,"legacy_listing":row.listing_id,
                "latest_review":row.review_id,"recorded_at":row.recorded_at,
                "status":if row.reason.is_some() {"quarantined"} else {"needs-evidence"},"reason":row.reason,
                "next_action":"Verify the dated venue listing and permanent ISIN against authorized crosswalk evidence"
            })).collect::<Vec<_>>(),
        "next":next.map(|(watchlist,listing)|json!({"after_watchlist":watchlist,"after_listing":listing}))}))
}

async fn apply(db: &mut PgConnection, request: &Review) -> Result<Value> {
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 93))")
        .bind(request.watchlist)
        .execute(&mut *tx)
        .await?;
    let serialized = serde_json::to_value(request)?;
    let permitted: bool = sqlx::query_scalar("SELECT EXISTS(
        SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
        JOIN source.dataset d ON d.id=a.dataset_id AND d.code='legacy-watchlist-crosswalk'
        CROSS JOIN local_workspace.account ac WHERE e.id=$1 AND e.basis='observed'
            AND a.captured_at>=$2 AND a.captured_at<=statement_timestamp()
            AND (SELECT count(*)=3 FROM (SELECT g.id FROM source.dataset_permission g
                WHERE g.dataset_id=d.id AND g.scope_code=ac.scope_code AND g.decision='allow'
                  AND g.use_code IN ('ingest','retain','publish') AND upper_inf(g.recorded_during)
                  AND g.effective_during @> statement_timestamp() ORDER BY g.id FOR SHARE) rights))")
        .bind(request.evidence).bind(request.observed_at).fetch_one(&mut *tx).await?;
    ensure!(
        permitted,
        "legacy review requires observed, currently permitted crosswalk evidence"
    );
    if let Some((previous, canonical, saved)) = sqlx::query_as::<_, (Value, Option<Uuid>, bool)>(
        "SELECT submission,canonical_listing_id,previously_saved FROM local_workspace.watchlist_reference_review WHERE id=$1",
    ).bind(request.review).fetch_optional(&mut *tx).await? {
        ensure!(previous == serialized, "review replay conflicts with the preserved receipt");
        tx.commit().await?;
        return Ok(receipt(request.review,canonical,saved,true));
    }
    let present: Option<Uuid> = sqlx::query_scalar("SELECT w.watchlist_id FROM local_workspace.watchlist_item w
        WHERE w.watchlist_id=$1 AND w.listing_id=$2 AND NOT EXISTS(SELECT FROM instrument.listing l WHERE l.id=$2)
        FOR UPDATE OF w").bind(request.watchlist).bind(request.legacy_listing).fetch_optional(&mut *tx).await?;
    ensure!(
        present.is_some(),
        "saved legacy membership is absent or already canonical"
    );
    let (canonical, previously_saved) = match &request.decision {
        Decision::Quarantine { reason } => {
            ensure!(
                (1..=240).contains(&reason.trim().chars().count())
                    && !reason.chars().any(char::is_control),
                "invalid quarantine reason"
            );
            (None, false)
        }
        Decision::Resolve {
            listing,
            instrument,
            isin,
        } => {
            ensure!(parity_db::input::valid_isin(isin), "invalid reviewed ISIN");
            sqlx::query("SELECT version FROM ops.publication_head FOR SHARE")
                .execute(&mut *tx)
                .await?;
            let verified: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM instrument.listing l
                JOIN instrument.active_investment active ON active.id=l.instrument_id
                JOIN instrument.identifier_assignment i ON i.instrument_id=l.instrument_id
                WHERE l.id=$1 AND l.instrument_id=$2 AND i.standard='isin' AND i.value=$3
                  AND i.effective_during @> $4 AND upper_inf(i.recorded_during)
                  AND NOT instrument.identity_quarantined(l.instrument_id)
                  AND NOT instrument.listing_identity_superseded(l.id)
                  AND NOT instrument.security_identity_superseded(l.instrument_id))",
            )
            .bind(listing)
            .bind(instrument)
            .bind(isin)
            .bind(request.observed_at)
            .fetch_one(&mut *tx)
            .await?;
            ensure!(
                verified,
                "reviewed target lacks dated canonical ISIN and listing evidence"
            );
            let inserted = sqlx::query(
                "INSERT INTO local_workspace.watchlist_item(watchlist_id,listing_id)
                VALUES($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(request.watchlist)
            .bind(listing)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let removed = sqlx::query("DELETE FROM local_workspace.watchlist_item WHERE watchlist_id=$1 AND listing_id=$2")
                .bind(request.watchlist).bind(request.legacy_listing).execute(&mut *tx).await?.rows_affected();
            ensure!(removed == 1, "legacy membership changed during review");
            (Some(*listing), inserted == 0)
        }
    };
    sqlx::query(
        "INSERT INTO local_workspace.watchlist_reference_review(id,watchlist_id,legacy_listing_id,
        canonical_listing_id,evidence_id,previously_saved,submission) VALUES($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(request.review)
    .bind(request.watchlist)
    .bind(request.legacy_listing)
    .bind(canonical)
    .bind(request.evidence)
    .bind(previously_saved)
    .bind(serialized)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(receipt(request.review, canonical, previously_saved, false))
}

fn receipt(review: Uuid, canonical: Option<Uuid>, previously_saved: bool, replayed: bool) -> Value {
    json!({"review":review,"canonical_listing":canonical,"previously_saved":previously_saved,"replayed":replayed})
}
