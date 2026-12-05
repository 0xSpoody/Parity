use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
pub enum Observation {
    Offer {
        evidence: Uuid,
        issue_key: String,
        issuer: Uuid,
        effective_at: DateTime<Utc>,
        name: String,
        status: String,
        opens_on: Option<NaiveDate>,
        closes_on: Option<NaiveDate>,
        price: Option<PriceBand>,
        lot: Option<i64>,
    },
    Admission {
        evidence: Uuid,
        issue: Uuid,
        listing: Uuid,
        admitted_on: NaiveDate,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceBand {
    currency: Uuid,
    minimum: String,
    maximum: String,
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub issue: Uuid,
    pub version: i64,
    pub replayed: bool,
}

pub async fn publish(db: &mut PgConnection, input: &Observation) -> Result<Receipt> {
    publish_observation(db, input, None).await
}

fn source_of(input: &Observation) -> (Uuid, &'static str) {
    match input {
        Observation::Offer { evidence, .. } => (*evidence, "ipo-offers"),
        Observation::Admission { evidence, .. } => (*evidence, "ipo-admissions"),
    }
}

pub async fn review_capture(
    db: &mut PgConnection,
    dataset: Uuid,
    observation: &Observation,
) -> Result<()> {
    let (evidence, code) = source_of(observation);
    let mut tx = db.begin().await?;
    let added = sqlx::query(
        "INSERT INTO source.ipo_capture_review(dataset_id,artifact_id,evidence_id,observation)
         SELECT d.id,a.id,e.id,$4 FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
         JOIN source.lock_catalog_sync_policy($1) policy ON policy.dataset_id=d.id
         JOIN source.artifact a ON a.dataset_id=d.id JOIN source.evidence e ON e.artifact_id=a.id
         WHERE d.id=$1 AND d.code=$2 AND p.code IN ('nse','bse') AND e.id=$3 AND e.basis='observed'
           AND a.format_version='ipo-reviewed-v1' AND a.source_published_at<=a.captured_at
           AND a.captured_at<=statement_timestamp()
         ON CONFLICT(dataset_id,artifact_id) DO NOTHING",
    )
    .bind(dataset)
    .bind(code)
    .bind(evidence)
    .bind(Json(observation))
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if added == 0 {
        let same: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM source.ipo_capture_review
            WHERE dataset_id=$1 AND evidence_id=$2 AND observation=$3)",
        )
        .bind(dataset)
        .bind(evidence)
        .bind(Json(observation))
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            same,
            "IPO review conflicts or lacks a registered official artifact and policy"
        );
    } else {
        sqlx::query("UPDATE source.catalog_sync_policy SET generation=generation+1,changed_at=clock_timestamp() WHERE dataset_id=$1")
            .bind(dataset).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn publish_captured(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &std::path::Path,
) -> Result<Option<Receipt>> {
    let Some(capture) = crate::catalog_acquisition::VerifiedCapture::current(db, dataset).await?
    else {
        return Ok(None);
    };
    let reviews:Vec<Json<Observation>>=sqlx::query_scalar(
        "SELECT r.observation FROM source.ipo_capture_review r JOIN source.artifact a ON a.id=r.artifact_id
         WHERE r.dataset_id=$1 AND a.sha256=$2 AND a.byte_size=$3
           AND NOT EXISTS(SELECT FROM ops.publication_batch b WHERE b.artifact_id=r.artifact_id)
         LIMIT 2",
    ).bind(dataset).bind(&capture.digest).bind(capture.byte_size).fetch_all(&mut *db).await?;
    if reviews.is_empty() {
        return Ok(None);
    }
    ensure!(reviews.len() == 1, "ambiguous reviewed IPO capture digest");
    let _ = capture.read(archive, dataset, 8 * 1024 * 1024).await?;
    Ok(Some(
        publish_observation(db, &reviews[0].0, Some((dataset, &capture))).await?,
    ))
}

async fn publish_observation(
    db: &mut PgConnection,
    input: &Observation,
    scheduled: Option<(Uuid, &crate::catalog_acquisition::VerifiedCapture)>,
) -> Result<Receipt> {
    let (evidence, contract) = source_of(input);
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact, dataset, authority, venue, published): (Uuid,Uuid,Uuid,String,DateTime<Utc>) = sqlx::query_as(
        "SELECT a.id,d.id,p.id,CASE p.code WHEN 'nse' THEN 'NSE' WHEN 'bse' THEN 'BSE' ELSE 'FIXTURE-XA' END,
          a.source_published_at FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
          JOIN source.dataset d ON d.id=a.dataset_id AND d.code=$2 JOIN source.provider p ON p.id=d.provider_id
          WHERE e.id=$1 AND e.basis='observed' AND a.format_version='ipo-reviewed-v1'
            AND a.source_published_at<=a.captured_at
            AND a.captured_at<=statement_timestamp()
            AND (p.code IN ('nse','bse') OR (p.code='fixture-nse'
              AND current_database() ~ '^parity_test_[0-9a-f]{32}$' AND host(inet_server_addr())='127.0.0.1'))",
    ).bind(evidence).bind(contract).fetch_optional(&mut *tx).await?
        .context("IPO requires permitted, observed exchange evidence with a publication timestamp")?;
    if let Some((output, capture)) = scheduled {
        ensure!(output == dataset, "IPO review belongs to another dataset");
        let approved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM source.ipo_capture_review
            WHERE dataset_id=$1 AND artifact_id=$2 AND observation=$3)
            AND ops.current_catalog_capture($1,$4,$5,$6,$7)",
        )
        .bind(dataset)
        .bind(artifact)
        .bind(Json(input))
        .bind(&capture.digest)
        .bind(capture.byte_size)
        .bind(capture.acquired_at)
        .bind(capture.generation)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            approved,
            "IPO capture permission or reviewed observation changed"
        );
    } else {
        let permitted: bool = sqlx::query_scalar(
            "SELECT pg_has_role(current_user,'parity_migrator','USAGE')
            AND (SELECT count(*)=3 FROM (SELECT g.id FROM source.dataset_permission g
              WHERE g.dataset_id=$1 AND g.scope_code='internal' AND g.decision='allow'
                AND g.use_code IN ('ingest','retain','publish') AND upper_inf(g.recorded_during)
                AND g.effective_during @> statement_timestamp() ORDER BY g.id FOR SHARE) rights)",
        )
        .bind(dataset)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            permitted,
            "IPO requires permitted, observed exchange evidence with a publication timestamp"
        );
    }
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'ipo-reviewed-v1') RETURNING id",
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
    let issue = match input {
        Observation::Offer {
            issue_key,
            issuer,
            effective_at,
            name,
            status,
            opens_on,
            closes_on,
            price,
            lot,
            ..
        } => {
            ensure!(
                crate::input::code(issue_key)
                    && !name.trim().is_empty()
                    && name.chars().count() <= 200
                    && !name.chars().any(char::is_control)
                    && effective_at.timestamp_subsec_nanos().is_multiple_of(1000),
                "invalid IPO offer identity or timestamp"
            );
            let amounts = match price {
                Some(value) => (
                    Some(value.currency),
                    Some(decimal(&value.minimum)?),
                    Some(decimal(&value.maximum)?),
                ),
                None => (None, None, None),
            };
            if !replayed {
                sqlx::query(
                    "INSERT INTO instrument.ipo_issue(authority_id,issue_key,issuer_id,evidence_id)
                    SELECT $1,$2,$3,$4 WHERE instrument.ipo_issuer_has_verified_identity($3)
                    ON CONFLICT(authority_id,issue_key) DO NOTHING",
                )
                .bind(authority)
                .bind(issue_key)
                .bind(issuer)
                .bind(evidence)
                .execute(&mut *tx)
                .await?;
            }
            let id: Uuid = sqlx::query_scalar("SELECT id FROM instrument.ipo_issue WHERE authority_id=$1 AND issue_key=$2 AND issuer_id=$3")
                .bind(authority).bind(issue_key).bind(issuer).fetch_optional(&mut *tx).await?
                .context("IPO issue issuer disagrees with the existing verified identity")?;
            let statement = if replayed {
                "SELECT issue_id FROM instrument.ipo_offer WHERE issue_id=$1 AND effective_at=$2 AND source_published_at=$3
                    AND evidence_id=$4 AND display_name=$5 AND status=$6 AND opens_on IS NOT DISTINCT FROM $7
                    AND closes_on IS NOT DISTINCT FROM $8 AND currency_id IS NOT DISTINCT FROM $9
                    AND min_price IS NOT DISTINCT FROM $10 AND max_price IS NOT DISTINCT FROM $11
                    AND lot IS NOT DISTINCT FROM $12 AND publication_version=$13"
            } else {
                "INSERT INTO instrument.ipo_offer(issue_id,effective_at,source_published_at,evidence_id,display_name,status,
                    opens_on,closes_on,currency_id,min_price,max_price,lot,publication_version,recorded_at)
                    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,ops.publication_recorded_at()) RETURNING issue_id"
            };
            sqlx::query_scalar(statement)
                .bind(id)
                .bind(effective_at)
                .bind(published)
                .bind(evidence)
                .bind(name)
                .bind(status)
                .bind(opens_on)
                .bind(closes_on)
                .bind(amounts.0)
                .bind(amounts.1)
                .bind(amounts.2)
                .bind(lot)
                .bind(version)
                .fetch_optional(&mut *tx)
                .await?
                .context("IPO offer replay differs")?
        }
        Observation::Admission {
            issue,
            listing,
            admitted_on,
            ..
        } => {
            if replayed {
                let exact: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM instrument.ipo_admission
                    WHERE issue_id=$1 AND listing_id=$2 AND admitted_on=$3 AND evidence_id=$4 AND publication_version=$5
                    AND source_published_at=$6)")
                    .bind(issue).bind(listing).bind(admitted_on).bind(evidence).bind(version).bind(published).fetch_one(&mut *tx).await?;
                ensure!(exact, "IPO admission replay differs");
            } else {
                let count = sqlx::query("INSERT INTO instrument.ipo_admission(issue_id,instrument_id,listing_id,admitted_on,
                    evidence_id,publication_version,recorded_at,source_published_at)
                    SELECT j.id,l.instrument_id,l.id,$3,$4,$5,ops.publication_recorded_at(),$7 FROM instrument.ipo_issue j
                    JOIN instrument.listing l ON l.id=$2 AND l.instrument_kind='equity'
                    JOIN instrument.issued_security u ON u.instrument_id=l.instrument_id AND u.issuer_id=j.issuer_id
                    JOIN reference.segment s ON s.id=l.segment_id JOIN reference.venue v ON v.id=s.venue_id AND v.code=$6
                    JOIN reference.trading_calendar c ON c.id=s.calendar_id
                    WHERE j.id=$1 AND $3 <= ($7::timestamptz AT TIME ZONE c.timezone_name)::date
                    AND EXISTS (SELECT FROM instrument.lifecycle f
                        WHERE f.listing_id=l.id AND f.status='active' AND upper_inf(f.recorded_during)
                        AND f.effective_during && tstzrange($3::date::timestamp AT TIME ZONE c.timezone_name,
                            ($3::date+1)::timestamp AT TIME ZONE c.timezone_name,'[)'))
                    AND NOT EXISTS (SELECT FROM instrument.ipo_admission a WHERE a.issue_id=j.id AND a.instrument_id<>l.instrument_id)")
                    .bind(issue).bind(listing).bind(admitted_on).bind(evidence).bind(version).bind(venue).bind(published)
                    .execute(&mut *tx).await?.rows_affected();
                ensure!(
                    count == 1,
                    "IPO admission lacks matching issuer, venue, date or listed security evidence"
                );
            }
            *issue
        }
    };
    if !replayed {
        if let Some((_, capture)) = scheduled {
            sqlx::query("INSERT INTO ops.ipo_capture_publication(run_id,dataset_id,generation,acquired_at) VALUES($1,$2,$3,$4)")
                .bind(run).bind(dataset).bind(capture.generation).bind(capture.acquired_at).execute(&mut *tx).await?;
        }
        let prior: Option<Uuid> = sqlx::query_scalar(
            "SELECT last_run_id FROM ops.checkpoint
            WHERE dataset_id=$1 AND stream_code=$2",
        )
        .bind(dataset)
        .bind(contract)
        .fetch_optional(&mut *tx)
        .await?;
        crate::catalog_report::record(
            &mut tx,
            run,
            serde_json::json!({
                "received":1,"validated":1,"conflicts":0,"quarantined":0,"snapshot_kind":"event",
            "snapshot_completeness":"reviewed-fact","ipo_event":contract,
            "matched_instruments":usize::from(contract=="ipo-admissions")
            }),
        )
        .await?;
        let committed: i64 = sqlx::query_scalar("SELECT ops.finish_publication(1,$1,$2,$3)")
            .bind(contract)
            .bind(evidence.to_string())
            .bind(prior)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(committed == version, "unexpected IPO publication version");
    }
    tx.commit().await?;
    Ok(Receipt {
        issue,
        version,
        replayed,
    })
}

fn decimal(value: &str) -> Result<bigdecimal::BigDecimal> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    ensure!(
        (1..=20).contains(&whole.len())
            && fraction.len() <= 18
            && (!value.contains('.') || !fraction.is_empty())
            && whole
                .bytes()
                .chain(fraction.bytes())
                .all(|digit| digit.is_ascii_digit()),
        "invalid exact IPO price"
    );
    Ok(value.parse()?)
}
