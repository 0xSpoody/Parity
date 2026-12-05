use super::*;

const STREAM: &str = "reviewed-fund-event-v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundEvent {
    review: Review,
    observed_at: DateTime<Utc>,
    supersedes: Option<Uuid>,
}

#[derive(Serialize)]
pub struct Receipt {
    pub subject: Uuid,
    pub version: i64,
    pub replayed: bool,
}

#[derive(sqlx::FromRow)]
struct Target {
    instrument: Uuid,
    scheme: Uuid,
}

pub async fn publish_event(db: &mut PgConnection, event: &FundEvent) -> Result<Receipt> {
    let result = publish(db, event).await;
    if let Err(error) = &result {
        let detail = if error.is::<sqlx::Error>() {
            "database rejected reviewed fund event".to_owned()
        } else {
            error.to_string().chars().take(600).collect()
        };
        sqlx::query("INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,sha256,acquired_at,detail)
            SELECT a.dataset_id,'publication',gen_random_uuid(),'reviewed-event-rejected',a.sha256,a.captured_at,$2
            FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
            JOIN source.dataset d ON d.id=a.dataset_id
            WHERE e.id=$1 AND d.code IN ('scheme-corrections','etf-listing-corrections','etf-listing-notices')")
            .bind(event.review.evidence).bind(detail).execute(db).await
            .context("record rejected reviewed fund event")?;
    }
    result
}

async fn publish(db: &mut PgConnection, event: &FundEvent) -> Result<Receipt> {
    let review = &event.review;
    review.validate()?;
    ensure!(
        event
            .observed_at
            .timestamp_subsec_nanos()
            .is_multiple_of(1000),
        "event observation time requires microsecond precision"
    );
    let (provider, contract, kind) = match &review.source {
        Assertion::MutualFund { .. } => ("amfi", "scheme-corrections", "scheme"),
        Assertion::Etf {
            retirement_notice: true,
            ..
        } => ("nse", "etf-listing-notices", "withdrawal"),
        Assertion::Etf { .. } => ("nse", "etf-listing-corrections", "listing"),
    };
    let mut tx = db.begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'")
        .execute(&mut *tx)
        .await?;
    let (artifact,dataset,published):(Uuid,Uuid,DateTime<Utc>)=sqlx::query_as(
        "SELECT a.id,d.id,a.source_published_at FROM source.evidence e
         JOIN source.artifact a ON a.id=e.artifact_id JOIN source.dataset d ON d.id=a.dataset_id
         JOIN source.provider p ON p.id=d.provider_id
         WHERE e.id=$1 AND e.basis='observed' AND p.code=$2 AND d.code=$3
           AND a.source_published_at<=$4 AND $4<=a.captured_at AND a.captured_at<=statement_timestamp()
           AND $5<=statement_timestamp()",
    ).bind(review.evidence).bind(provider).bind(contract).bind(event.observed_at).bind(review.effective_at)
        .fetch_optional(&mut *tx).await?.context("fund event requires independently observed source and acquisition times")?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,$3) RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .bind(STREAM)
    .fetch_one(&mut *tx)
    .await?;
    let (version, replayed): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    let permitted:bool=sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM source.lock_catalog_sync_policy($1) p WHERE p.enabled AND NOT p.suspended)
         AND (SELECT count(*)=4 FROM (SELECT id FROM source.dataset_permission WHERE dataset_id=$1
             AND scope_code='internal' AND use_code IN ('ingest','retain','publish','display') AND decision='allow'
             AND upper_inf(recorded_during) AND effective_during @> clock_timestamp() ORDER BY id FOR SHARE) grants)",
    ).bind(dataset).fetch_one(&mut *tx).await?;
    ensure!(
        permitted,
        "reviewed fund event requires permitted authoritative evidence"
    );
    if replayed {
        let subject:Uuid=sqlx::query_scalar("SELECT e.subject_id FROM ops.reviewed_fund_event e JOIN ops.publication_batch b USING(run_id)
            WHERE b.publication_version=$1 AND e.assertion=$2")
            .bind(version).bind(Json(event)).fetch_optional(&mut *tx).await?.context("fund event replay conflicts with the original assertion")?;
        tx.rollback().await?;
        return Ok(Receipt {
            subject,
            version,
            replayed,
        });
    }
    let Target { instrument, scheme } = sqlx::query_as(
        "SELECT u.instrument_id AS instrument,u.scheme_id AS scheme
         FROM instrument.lookup_investment_isins(ARRAY[$1]::text[]) b
         JOIN instrument.issued_security u ON u.instrument_id=b.instrument_id
         JOIN instrument.fund_scheme s ON s.id=u.scheme_id
         WHERE u.kind='fund_unit' AND u.issuer_id=$2 AND s.manager_id=$3 AND s.scheme_key=$4
           AND u.issue_key=$5 AND u.plan_code=$6 AND u.option_code=$7 AND u.unit_class_code=$8
           AND NOT instrument.identity_quarantined(u.instrument_id)",
    )
    .bind(&review.isin)
    .bind(review.issuer)
    .bind(review.manager)
    .bind(&review.scheme_key)
    .bind(&review.issue_key)
    .bind(&review.plan)
    .bind(&review.option)
    .bind(&review.class)
    .fetch_optional(&mut *tx)
    .await?
    .context("fund event disagrees with a permanent fund unit identity")?;
    let at = review.effective_at;
    let subject = match &review.source {
        Assertion::MutualFund { code, .. } => {
            let current = sqlx::query_scalar(
                "SELECT evidence_id FROM instrument.scheme_profile WHERE scheme_id=$1
                AND upper_inf(recorded_during) AND lower(effective_during)=$2",
            )
            .bind(scheme)
            .bind(at)
            .fetch_optional(&mut *tx)
            .await?;
            check_predecessor(&mut tx, event, scheme, current, published).await?;
            apply_scheme(&mut tx, review, scheme).await?;
            apply_amfi_code(&mut tx, review, instrument, code).await?;
            scheme
        }
        Assertion::Etf {
            segment,
            namespace,
            line,
            admitted_on,
            retirement_notice,
            ..
        } => {
            let (listing,venue):(Uuid,Uuid)=sqlx::query_as(
                "SELECT l.id,s.venue_id FROM instrument.listing l JOIN reference.segment s ON s.id=l.segment_id
                 JOIN reference.venue v ON v.id=s.venue_id AND v.code='NSE'
                 JOIN reference.trading_calendar cal ON cal.id=s.calendar_id
                 JOIN instrument.identifier_namespace n ON n.id=$4 AND n.standard='symbol_series'
                 JOIN source.provider w ON w.id=n.authority_id AND w.code='nse'
                 WHERE l.instrument_id=$1 AND l.segment_id=$2 AND l.line_key=$3
                   AND ($5::timestamptz AT TIME ZONE cal.timezone_name)::date>=$6
                   AND EXISTS(SELECT FROM instrument.scheme_profile p WHERE p.scheme_id=$7 AND p.vehicle='etf'
                        AND upper_inf(p.recorded_during))
                   AND NOT instrument.listing_identity_superseded(l.id)",
            ).bind(instrument).bind(segment).bind(line).bind(namespace).bind(at).bind(admitted_on).bind(scheme)
              .fetch_optional(&mut *tx).await?.context("fund event requires a matching permanent NSE ETF listing")?;
            let current = sqlx::query_scalar(
                "SELECT evidence_id FROM instrument.lifecycle WHERE listing_id=$1
                AND upper_inf(recorded_during) AND lower(effective_during)=$2",
            )
            .bind(listing)
            .bind(at)
            .fetch_optional(&mut *tx)
            .await?;
            check_predecessor(&mut tx, event, listing, current, published).await?;
            if *retirement_notice {
                retire_reviewed_listing(&mut tx, review).await?;
            } else {
                let scheme_boundary: Option<Uuid> = sqlx::query_scalar(
                    "SELECT evidence_id FROM instrument.scheme_profile WHERE scheme_id=$1
                    AND upper_inf(recorded_during) AND lower(effective_during)=$2",
                )
                .bind(scheme)
                .bind(at)
                .fetch_optional(&mut *tx)
                .await?;
                ensure!(
                    scheme_boundary.is_none() || scheme_boundary == event.supersedes,
                    "ETF correction conflicts with independent scheme evidence at the same instant"
                );
                apply_scheme(&mut tx, review, scheme).await?;
                apply_listing_facts(&mut tx, review, instrument, listing, venue, review.evidence)
                    .await?;
            }
            listing
        }
    };
    sqlx::query("INSERT INTO ops.reviewed_fund_event(run_id,evidence_id,subject_id,scheme_id,subject_kind,effective_at,observed_at,supersedes,assertion)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)").bind(run).bind(review.evidence).bind(subject).bind(scheme).bind(kind).bind(at)
        .bind(event.observed_at).bind(event.supersedes).bind(Json(event)).execute(&mut *tx).await?;
    let prior: Option<Uuid> = sqlx::query_scalar(
        "SELECT last_run_id FROM ops.checkpoint WHERE dataset_id=$1 AND stream_code=$2",
    )
    .bind(dataset)
    .bind(STREAM)
    .fetch_optional(&mut *tx)
    .await?;
    crate::catalog_report::record(
        &mut tx,
        run,
        json!({
            "received":1,"validated":1,"conflicts":0,"quarantined":0,"matched_instruments":1,
            "snapshot_kind":"event","snapshot_completeness":"reviewed-fact"
        }),
    )
    .await?;
    sqlx::query("SELECT ops.finish_publication(1,$1,$2,$3)")
        .bind(STREAM)
        .bind(review.evidence.to_string())
        .bind(prior)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Receipt {
        subject,
        version,
        replayed,
    })
}

async fn apply_amfi_code(
    db: &mut PgConnection,
    review: &Review,
    instrument: Uuid,
    code: &str,
) -> Result<()> {
    use crate::reference::history::History;
    const FUND_CODE: History = History {
        table: "fund_external_code",
        payload: "SELECT * FROM jsonb_to_recordset($1) p(authority_id uuid,external_code text,variant text,instrument_id uuid,evidence_id uuid)",
        matches: "h.authority_id=p.authority_id AND h.external_code=p.external_code AND h.variant=p.variant",
        columns: &["authority_id", "external_code", "variant", "instrument_id"],
        values: &[
            "p.authority_id",
            "p.external_code",
            "p.variant",
            "p.instrument_id",
        ],
        present: "true",
    };
    let variant = match review.option.as_str() {
        "idcw-payout" => "payout",
        "idcw-reinvestment" => "reinvestment",
        _ => "growth",
    };
    let authority: Uuid = sqlx::query_scalar("SELECT id FROM source.provider WHERE code='amfi'")
        .fetch_one(&mut *db)
        .await?;
    let conflict: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM instrument.fund_external_code
        WHERE authority_id=$1 AND external_code=$2 AND variant=$3 AND upper_inf(recorded_during)
          AND effective_during @> $4 AND instrument_id<>$5)",
    )
    .bind(authority)
    .bind(code)
    .bind(variant)
    .bind(review.effective_at)
    .bind(instrument)
    .fetch_one(&mut *db)
    .await?;
    ensure!(
        !conflict,
        "fund event would reassign another unit's active AMFI code"
    );
    FUND_CODE
        .apply_bounded(
            db,
            review.effective_at,
            &[json!({"authority_id":authority,"external_code":code,
        "variant":variant,"instrument_id":instrument,"evidence_id":review.evidence})],
        )
        .await
}

async fn check_predecessor(
    db: &mut PgConnection,
    event: &FundEvent,
    subject: Uuid,
    current: Option<Uuid>,
    published: DateTime<Utc>,
) -> Result<()> {
    let previous:Option<Uuid>=sqlx::query_scalar(
        "SELECT e.evidence_id FROM ops.reviewed_fund_event e JOIN ops.publication_batch b USING(run_id)
         WHERE e.subject_id=$1 AND e.effective_at=$2 ORDER BY b.publication_version DESC LIMIT 1",
    ).bind(subject).bind(event.review.effective_at).fetch_optional(&mut *db).await?;
    ensure!(
        event.supersedes == previous.or(current),
        "fund event conflicts with the current effective assertion"
    );
    if let Some(predecessor) = event.supersedes {
        let valid:bool=sqlx::query_scalar("SELECT EXISTS (SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
            WHERE e.id=$1 AND (a.source_published_at IS NULL OR a.source_published_at<$2))")
            .bind(predecessor).bind(published).fetch_one(db).await?;
        ensure!(
            valid,
            "correction is older than its authoritative predecessor"
        );
    }
    Ok(())
}
