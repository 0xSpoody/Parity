use std::{collections::BTreeMap, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{Connection, PgConnection, types::Json};
use uuid::Uuid;

use crate::{
    catalog_acquisition::VerifiedCapture,
    database,
    input::{CheckedRead, code, long_date, nonempty, position, valid_isin},
};

use super::histories::{LISTING_SYMBOL, REVIEWED_LISTING_STATUS, REVIEWED_LISTING_TERMS, SCHEME};

mod events;
pub use events::{FundEvent, publish_event};

const ETF_FORMAT: &str = "nse-etf-reference-v1";
const ETF_HEADER: &str = "Symbol,Underlying Asset,SecurityName,DateofListing,MarketLot,ISINNumber,FaceValue,ETF Underlying,Underlying Key";

#[derive(Debug)]
pub struct ReviewPermissionDenied(&'static str);

impl std::fmt::Display for ReviewPermissionDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} lacks current publication permission", self.0)
    }
}

impl std::error::Error for ReviewPermissionDenied {}

pub(super) fn revision(capture: &VerifiedCapture, policy_generation: i64) -> String {
    format!(
        "{}.g{policy_generation}",
        capture
            .acquired_at
            .to_rfc3339_opts(SecondsFormat::Micros, true)
    )
}

pub(super) async fn receipted(
    db: &mut PgConnection,
    capture: &VerifiedCapture,
    dataset: Uuid,
    format: &str,
    policy_generation: i64,
) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT EXISTS(SELECT FROM ops.checkpoint c JOIN ops.publication_batch b ON b.run_id=c.last_run_id
        JOIN source.artifact a ON a.id=b.artifact_id WHERE c.dataset_id=$1 AND c.stream_code=$2
           AND a.sha256=$3 AND a.source_revision=$4)")
        .bind(dataset).bind(format).bind(&capture.digest).bind(revision(capture,policy_generation)).fetch_one(db).await?)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Review {
    isin: String,
    effective_at: DateTime<Utc>,
    evidence: Uuid,
    manager: Uuid,
    issuer: Uuid,
    scheme_key: String,
    issue_key: String,
    scheme_name: String,
    unit_name: String,
    plan: String,
    option: String,
    class: String,
    structure: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    term_date: Option<NaiveDate>,
    category: String,
    status: String,
    benchmark: Option<Uuid>,
    role: Option<String>,
    successor: Option<Uuid>,
    source: Assertion,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "vehicle", rename_all = "snake_case", deny_unknown_fields)]
enum Assertion {
    MutualFund {
        amc: String,
        code: String,
        nav_name: String,
    },
    Etf {
        segment: Uuid,
        namespace: Uuid,
        line: String,
        symbol: String,
        series: String,
        admitted_on: NaiveDate,
        lot: u64,
        currency: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settlement: Option<Uuid>,
        tick: String,
        scale: u8,
        listing_status: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        retirement_notice: bool,
    },
}

impl Review {
    fn validate(&self) -> Result<()> {
        ensure!(
            valid_isin(&self.isin)
                && self
                    .effective_at
                    .timestamp_subsec_nanos()
                    .is_multiple_of(1_000)
                && [
                    &self.scheme_key,
                    &self.issue_key,
                    &self.category,
                    &self.class
                ]
                .into_iter()
                .all(|v| code(v))
                && nonempty(&self.scheme_name, 200)
                && nonempty(&self.unit_name, 200)
                && matches!(self.plan.as_str(), "direct" | "regular" | "exchange")
                && matches!(
                    self.option.as_str(),
                    "growth" | "idcw-payout" | "idcw-reinvestment" | "exchange"
                )
                && matches!(self.structure.as_str(), "open" | "closed" | "interval")
                && (self.term_date.is_none() || self.structure == "closed")
                && matches!(
                    self.status.as_str(),
                    "active" | "discontinued" | "merged" | "unknown"
                )
                && (self.status == "merged") == self.successor.is_some()
                && self.benchmark.is_some() == self.role.is_some()
                && self
                    .role
                    .as_deref()
                    .is_none_or(|v| matches!(v, "tracks" | "compares")),
            "invalid reviewed fund identity or lifecycle assertion"
        );
        match &self.source {
            Assertion::MutualFund {
                amc,
                code: scheme_code,
                nav_name,
            } => ensure!(
                nonempty(amc, 200)
                    && nonempty(nav_name, 300)
                    && !scheme_code.is_empty()
                    && scheme_code.len() <= 16
                    && scheme_code.bytes().all(|b| b.is_ascii_digit())
                    && self.plan != "exchange"
                    && self.option != "exchange",
                "invalid reviewed AMFI identity"
            ),
            Assertion::Etf {
                line,
                symbol,
                series,
                lot,
                tick,
                scale,
                listing_status,
                retirement_notice,
                ..
            } => {
                let tick_value =
                    crate::input::decimal(tick).context("invalid exact ETF price tick")?;
                ensure!(
                    code(line)
                        && nonempty(symbol, 64)
                        && matches!(series.as_str(), "EQ" | "BE" | "BZ")
                        && *lot > 0
                        && *lot <= i64::MAX as u64
                        && *scale <= 18
                        && tick_value > 0
                        && matches!(
                            listing_status.as_str(),
                            "active" | "suspended" | "delisted" | "retired"
                        )
                        && (!retirement_notice
                            || matches!(listing_status.as_str(), "delisted" | "retired"))
                        && self.plan == "exchange"
                        && self.option == "exchange",
                    "invalid reviewed NSE ETF listing terms"
                );
            }
        }
        Ok(())
    }

    fn venue(&self) -> &'static str {
        match self.source {
            Assertion::MutualFund { .. } => "mutual_fund",
            Assertion::Etf { .. } => "etf",
        }
    }
}

pub async fn enroll(db: &mut PgConnection, dataset: Uuid, review: &Review) -> Result<()> {
    review.validate()?;
    let mut tx = db.begin().await?;
    let (provider,source_code):(String,String)=sqlx::query_as(
        "SELECT p.code::text,d.code::text FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
         JOIN source.lock_catalog_sync_policy($1) policy ON policy.dataset_id=d.id
         WHERE d.id=$1",
    ).bind(dataset).fetch_one(&mut *tx).await?;
    ensure!(
        matches!(
            (review.venue(), provider.as_str(), source_code.as_str()),
            ("mutual_fund", "amfi", "scheme-data") | ("etf", "nse", "etf-reference")
        ),
        "wrong source for the reviewed fund assertion"
    );
    let verified:bool=sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
         WHERE e.id=$2 AND e.basis='observed' AND a.dataset_id<>$1 AND a.captured_at<=statement_timestamp()
            AND $3 <= statement_timestamp() AND source.lock_catalog_sync_permissions($1,a.dataset_id))
         AND (SELECT count(DISTINCT k.issuer) FROM instrument.issuer_identity i
           CROSS JOIN LATERAL (SELECT instrument.issuer_at_key(i.registry_id,i.value,$3,statement_timestamp()) issuer) k
           WHERE k.issuer=ANY($4::uuid[]))=cardinality($4)",
    ).bind(dataset).bind(review.evidence).bind(review.effective_at)
      .bind(if review.manager==review.issuer {vec![review.manager]} else {vec![review.manager,review.issuer]})
      .fetch_one(&mut *tx).await?;
    ensure!(
        verified,
        "fund onboarding requires independent source rights and dated issuer and AMC identities"
    );
    let assertion = serde_json::to_value(review)?;
    let written=sqlx::query(
        "INSERT INTO source.fund_identity_review(dataset_id,isin,effective_at,evidence_id,assertion)
         VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    ).bind(dataset).bind(&review.isin).bind(review.effective_at).bind(review.evidence).bind(&assertion)
     .execute(&mut *tx).await?.rows_affected();
    if written == 0 {
        let same:bool=sqlx::query_scalar("SELECT assertion=$4 FROM source.fund_identity_review WHERE dataset_id=$1 AND isin=$2 AND effective_at=$3")
            .bind(dataset).bind(&review.isin).bind(review.effective_at).bind(assertion).fetch_one(&mut *tx).await?;
        ensure!(
            same,
            "conflicting review of the same fund and effective instant"
        );
    } else {
        sqlx::query("UPDATE source.catalog_sync_policy SET generation=generation+1,changed_at=clock_timestamp() WHERE dataset_id=$1")
            .bind(dataset).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(super) async fn reviews(
    db: &mut PgConnection,
    dataset: Uuid,
    at: DateTime<Utc>,
) -> Result<Vec<(Json<Review>, bool)>> {
    let reviews: Vec<_> = sqlx::query_as(
        "WITH latest AS MATERIALIZED (
             SELECT DISTINCT ON (r.isin) r.isin,r.assertion,r.evidence_id
             FROM source.fund_identity_review r WHERE r.dataset_id=$1
               AND r.effective_at<=CASE WHEN r.assertion#>>'{source,retirement_notice}'='true'
                   THEN statement_timestamp() ELSE $2 END
             ORDER BY r.isin,r.effective_at DESC LIMIT 50001
         ) SELECT r.assertion,source.lock_catalog_sync_permissions($1,a.dataset_id)
         FROM latest r JOIN source.evidence e ON e.id=r.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
         ORDER BY r.isin",
    ).bind(dataset).bind(at).fetch_all(db).await?;
    ensure!(
        reviews.len() <= 50_000,
        "fund identity review exceeds the supported batch size"
    );
    Ok(reviews)
}

pub(super) async fn amfi(
    db: &mut PgConnection,
    dataset: Uuid,
    at: DateTime<Utc>,
    rows: &[super::amfi::Unit<'_>],
    artifact: Uuid,
) -> Result<()> {
    let keyed: BTreeMap<_, _> = rows.iter().map(|row| ((row.code, row.isin), row)).collect();
    let mut matched = Vec::new();
    for (Json(review), permitted) in reviews(db, dataset, at).await? {
        let Assertion::MutualFund {
            amc,
            code,
            nav_name,
        } = &review.source
        else {
            continue;
        };
        let Some(row) = keyed.get(&(code.as_str(), review.isin.as_str())) else {
            continue;
        };
        if !permitted {
            return Err(ReviewPermissionDenied("AMFI identity review").into());
        }
        let role = match review.option.as_str() {
            "growth" => "primary",
            "idcw-payout" => "payout",
            _ => "reinvestment",
        };
        ensure!(
            row.amc.eq_ignore_ascii_case(amc)
                && row.scheme.eq_ignore_ascii_case(&review.scheme_name)
                && row.nav_name.eq_ignore_ascii_case(nav_name)
                && row.structure == review.structure
                && (row.role == role || role == "payout" && row.role == "primary"),
            "AMFI review conflicts with captured scheme identity at line {}",
            row.line
        );
        let line = row.line;
        matched.push((review, line));
    }
    let evidence = database::row_evidence(
        db,
        artifact,
        "unit:csv:",
        matched.iter().map(|(_, line)| *line),
    )
    .await?;
    for (review, line) in matched {
        apply_unit(db, &review, evidence[&line]).await?;
    }
    Ok(())
}

async fn apply_unit(db: &mut PgConnection, review: &Review, observed: Uuid) -> Result<Uuid> {
    let scheme: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM instrument.fund_scheme WHERE manager_id=$1 AND scheme_key=$2",
    )
    .bind(review.manager)
    .bind(&review.scheme_key)
    .fetch_optional(&mut *db)
    .await?;
    let scheme_id = if let Some(id) = scheme {
        id
    } else {
        sqlx::query_scalar(
            "INSERT INTO instrument.fund_scheme(manager_id,scheme_key,name,evidence_id)
            VALUES($1,$2,$3,$4) RETURNING id",
        )
        .bind(review.manager)
        .bind(&review.scheme_key)
        .bind(&review.scheme_name)
        .bind(review.evidence)
        .fetch_one(&mut *db)
        .await?
    };
    let at = review.effective_at;
    let reviewed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM ops.reviewed_fund_event e
        WHERE e.subject_kind<>'withdrawal' AND e.scheme_id=$1 AND e.effective_at=$2)",
    )
    .bind(scheme_id)
    .bind(at)
    .fetch_one(&mut *db)
    .await?;
    if !reviewed {
        apply_scheme(db, review, scheme_id).await?;
    }
    let bound:Option<(Uuid,bool)>=sqlx::query_as("SELECT b.instrument_id,coalesce(u.kind='fund_unit' AND u.issuer_id=$2
        AND u.issue_key=$3 AND u.scheme_id=$4 AND u.plan_code=$5 AND u.option_code=$6 AND u.unit_class_code=$7,false)
        FROM instrument.lookup_investment_isins(ARRAY[$1]::text[]) b
        LEFT JOIN instrument.issued_security u ON u.instrument_id=b.instrument_id")
        .bind(&review.isin).bind(review.issuer).bind(&review.issue_key).bind(scheme_id)
        .bind(&review.plan).bind(&review.option).bind(&review.class).fetch_optional(&mut *db).await?;
    if let Some((id, agrees)) = bound {
        ensure!(
            agrees,
            "reviewed fund assertion conflicts with a permanent ISIN"
        );
        return Ok(id);
    }
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO instrument.instrument(kind,display_name,evidence_id)
        VALUES('fund_unit',$1,$2) RETURNING id",
    )
    .bind(&review.unit_name)
    .bind(observed)
    .fetch_one(&mut *db)
    .await?;
    sqlx::query("INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,scheme_id,plan_code,option_code,unit_class_code,evidence_id)
        VALUES($1,'fund_unit',$2,$3,$4,$5,$6,$7,$8)")
        .bind(id).bind(review.issuer).bind(&review.issue_key).bind(scheme_id)
        .bind(&review.plan).bind(&review.option).bind(&review.class).bind(review.evidence).execute(&mut *db).await?;
    let assigned=sqlx::query("INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
        SELECT id,'global','security',$1,$2,$3,tstzrange($4,NULL,'[)') FROM instrument.identifier_namespace WHERE standard='isin'")
        .bind(&review.isin).bind(id).bind(observed).bind(at).execute(db).await?;
    ensure!(
        assigned.rows_affected() == 1,
        "canonical ISIN namespace is missing"
    );
    Ok(id)
}

async fn apply_scheme(db: &mut PgConnection, review: &Review, scheme_id: Uuid) -> Result<()> {
    let term_date = match (review.term_date, review.structure.as_str()) {
        (None, "closed") => sqlx::query_scalar(
            "SELECT term_date FROM instrument.scheme_profile
            WHERE scheme_id=$1 AND effective_during @> $2 AND upper_inf(recorded_during)",
        )
        .bind(scheme_id)
        .bind(review.effective_at)
        .fetch_optional(&mut *db)
        .await?
        .flatten(),
        (date, _) => date,
    };
    SCHEME.apply_bounded(db,review.effective_at,&[json!({"scheme_id":scheme_id,"name":review.scheme_name,"vehicle":review.venue(),
        "structure":review.structure,"category":review.category,"benchmark_id":review.benchmark,
        "benchmark_role":review.role,"successor_scheme_id":review.successor,"scheme_status":review.status,"term_date":term_date,
        "evidence_id":review.evidence})]).await
}

#[derive(Serialize)]
pub struct EtfReceipt {
    rows: usize,
    resolved: usize,
    version: i64,
}

fn etfs(bytes: &[u8]) -> Result<BTreeMap<String, csv::StringRecord>> {
    let mut csv = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(CheckedRead::new(bytes));
    ensure!(
        csv.headers()?.iter().eq(ETF_HEADER.split(',')),
        "unrecognized NSE ETF header"
    );
    let mut rows = BTreeMap::new();
    for row in csv.records() {
        let row = row?;
        let line = position(&row);
        ensure!(
            rows.len() < 10_000
                && row.iter().all(|x| nonempty(x, 512))
                && valid_isin(&row[5])
                && etf_date(&row[3]).is_some()
                && row[4].parse::<u64>().is_ok_and(|lot| lot > 0)
                && crate::input::decimal(&row[6]).is_some_and(|v| v > 0)
                && matches!(
                    &row[7],
                    "EQUITY" | "COMMODITY" | "DEBT" | "GLOBAL INDICES" | "Hybrid"
                ),
            "invalid NSE ETF contract at line {line}"
        );
        ensure!(
            rows.insert(row[5].to_owned(), row).is_none(),
            "duplicate NSE ETF ISIN at line {line}"
        );
    }
    Ok(rows)
}

fn etf_date(s: &str) -> Option<NaiveDate> {
    let (prefix, year) = s.rsplit_once('-')?;
    if year.len() != 2 {
        return None;
    }
    // Match the retained exchange CSV's first-listing dates. Indian ETFs
    // started trading in 2002. Earlier or future dates require another edition.
    long_date(&format!("{prefix}-20{year}"))
}

pub async fn publish_etfs(
    db: &mut PgConnection,
    dataset: Uuid,
    archive: &Path,
) -> Result<Option<EtfReceipt>> {
    let policy: Option<(i64, i64, i16)> = sqlx::query_as(
        "SELECT s.minimum_full_rows,s.generation,s.maximum_drop_percent FROM source.catalog_sync_policy s
        JOIN source.dataset d ON d.id=s.dataset_id AND d.code='etf-reference'
        JOIN source.provider p ON p.id=d.provider_id AND p.code='nse'
        WHERE s.dataset_id=$1 AND s.enabled AND NOT s.suspended",
    )
    .bind(dataset)
    .fetch_optional(&mut *db)
    .await?;
    let Some((floor, generation, maximum_drop)) = policy else {
        return Ok(None);
    };
    let Some(capture) = VerifiedCapture::current(db, dataset).await? else {
        return Ok(None);
    };
    if receipted(db, &capture, dataset, ETF_FORMAT, generation).await? {
        return Ok(None);
    }
    let bytes = capture.read(archive, dataset, 2 * 1024 * 1024).await?;
    let rows = tokio::task::spawn_blocking(move || etfs(&bytes)).await??;
    ensure!(
        rows.len() as i64 >= floor,
        "incomplete ETF reference capture"
    );
    let mut tx = db.begin().await?;
    let artifact = capture
        .register_revision(
            &mut tx,
            dataset,
            ETF_FORMAT,
            &revision(&capture, generation),
        )
        .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,$3) RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .bind(ETF_FORMAT)
    .fetch_one(&mut *tx)
    .await?;
    let (version, replay): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(run)
            .fetch_one(&mut *tx)
            .await?;
    if replay {
        tx.rollback().await?;
        return Ok(None);
    }
    let prior: Option<(Uuid, DateTime<Utc>, i64)> = sqlx::query_as(
        "SELECT p.last_run_id,p.cursor_value::timestamptz,c.observations
        FROM ops.checkpoint p JOIN ops.fund_reference_capture c ON c.run_id=p.last_run_id
        WHERE p.dataset_id=$1 AND p.stream_code=$2",
    )
    .bind(dataset)
    .bind(ETF_FORMAT)
    .fetch_optional(&mut *tx)
    .await?;
    ensure!(
        prior.is_none_or(|(_, time, _)| capture.acquired_at >= time),
        "ETF capture did not advance"
    );
    ensure!(
        prior.is_none_or(|(_, _, count)| rows.len() as i128 * 100
            >= i128::from(count) * i128::from(100 - maximum_drop)),
        "ETF capture has a suspicious row-count reduction"
    );
    let mut resolved = 0;
    let mut snapshot_matches = 0;
    for (Json(review), permitted) in reviews(&mut tx, dataset, capture.acquired_at).await? {
        let Assertion::Etf {
            symbol,
            admitted_on,
            lot,
            retirement_notice,
            ..
        } = &review.source
        else {
            continue;
        };
        if *retirement_notice {
            if !permitted {
                return Err(ReviewPermissionDenied("ETF retirement notice").into());
            }
            retire_reviewed_listing(&mut tx, &review).await?;
            resolved += 1;
            continue;
        }
        let Some(row) = rows.get(&review.isin) else {
            continue;
        };
        if !permitted {
            return Err(ReviewPermissionDenied("ETF identity review").into());
        }
        let category = match &row[7] {
            "EQUITY" => "equity",
            "COMMODITY" => "commodity",
            "DEBT" => "debt",
            "GLOBAL INDICES" => "global-indices",
            "Hybrid" => "hybrid",
            _ => unreachable!(),
        };
        ensure!(
            row[0] == *symbol
                && row[2].eq_ignore_ascii_case(&review.unit_name)
                && category == review.category
                && etf_date(&row[3]) == Some(*admitted_on)
                && row[4].parse::<u64>()? == *lot
                && *admitted_on <= capture.acquired_at.date_naive(),
            "ETF row disagrees with the dated listing crosswalk at line {}",
            position(row)
        );
        let evidence =
            database::evidence(&mut tx, artifact, std::iter::once(position(row))).await?;
        let id = apply_unit(&mut tx, &review, evidence[&position(row)]).await?;
        apply_listing(&mut tx, &review, id, evidence[&position(row)]).await?;
        resolved += 1;
        snapshot_matches += 1;
    }
    ensure!(
        resolved > 0,
        "ETF capture has no independently reviewed matching unit"
    );
    sqlx::query("INSERT INTO ops.fund_reference_capture(run_id,dataset_id,generation,observations,policy_generation) VALUES($1,$2,$3,$4,$5)")
        .bind(run).bind(dataset).bind(capture.generation).bind(rows.len() as i64).bind(generation).execute(&mut *tx).await?;
    crate::catalog_report::record(
        &mut tx,
        run,
        json!({
            "received":rows.len(),"validated":rows.len(),"matched_instruments":resolved,
            "quarantined":rows.len()-snapshot_matches,"conflicts":0,
            "snapshot_kind":"full","snapshot_completeness":"validated-coverage"
        }),
    )
    .await?;
    sqlx::query("SELECT ops.finish_publication($1,$2,$3,$4)")
        .bind(resolved as i64)
        .bind(ETF_FORMAT)
        .bind(
            capture
                .acquired_at
                .to_rfc3339_opts(SecondsFormat::Micros, true),
        )
        .bind(prior.map(|(run, _, _)| run))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(EtfReceipt {
        rows: rows.len(),
        resolved,
        version,
    }))
}

async fn retire_reviewed_listing(db: &mut PgConnection, review: &Review) -> Result<()> {
    let Assertion::Etf {
        segment,
        namespace,
        line,
        symbol,
        series,
        listing_status,
        ..
    } = &review.source
    else {
        unreachable!()
    };
    let at = review.effective_at;
    let (instrument, listing): (Uuid, Uuid) = sqlx::query_as(
        "SELECT b.instrument_id,l.id FROM instrument.lookup_investment_isins(ARRAY[$1]::text[]) b
         JOIN instrument.issued_security u ON u.instrument_id=b.instrument_id AND u.kind='fund_unit'
         JOIN instrument.listing l ON l.instrument_id=u.instrument_id AND l.segment_id=$2 AND l.line_key=$3
         JOIN reference.segment s ON s.id=l.segment_id
         JOIN reference.venue v ON v.id=s.venue_id AND v.code='NSE'
         JOIN instrument.scheme_profile sp ON sp.scheme_id=u.scheme_id AND sp.vehicle='etf'
             AND sp.effective_during @> $7 AND upper_inf(sp.recorded_during)
         JOIN instrument.identifier_assignment isin ON isin.instrument_id=u.instrument_id AND isin.standard='isin'
             AND isin.value=$1 AND isin.effective_during @> $7 AND upper_inf(isin.recorded_during)
         JOIN instrument.identifier_assignment i ON i.listing_id=l.id AND i.namespace_id=$4 AND i.is_primary
            AND i.standard='symbol_series' AND i.value=$5 AND i.series_code=$6 AND i.effective_during @> $7
            AND upper_inf(i.recorded_during)
         JOIN instrument.identifier_namespace n ON n.id=i.namespace_id
         JOIN source.evidence e ON e.id=$8 AND e.basis='observed'
         JOIN source.artifact a ON a.id=e.artifact_id AND a.source_published_at<=a.captured_at AND a.captured_at<=statement_timestamp()
         JOIN source.dataset d ON d.id=a.dataset_id AND d.code='etf-listing-notices'
         JOIN source.provider p ON p.id=d.provider_id AND p.code='nse' AND p.id=n.authority_id
         WHERE EXISTS(SELECT FROM instrument.lifecycle s WHERE s.listing_id=l.id
             AND upper_inf(s.recorded_during) AND s.effective_during @> $7
             AND (s.status IN ('active','suspended') OR lower(s.effective_during)=$7))
           AND NOT EXISTS(SELECT FROM instrument.lifecycle s WHERE s.listing_id=l.id
             AND upper_inf(s.recorded_during) AND lower(s.effective_during)>$7)",
    ).bind(&review.isin).bind(segment).bind(line).bind(namespace).bind(symbol).bind(series)
        .bind(at).bind(review.evidence).fetch_optional(&mut *db).await?
        .context("ETF retirement requires an observed NSE notice and an existing dated matching listing")?;
    REVIEWED_LISTING_STATUS
        .apply_bounded(
            db,
            at,
            &[json!({"instrument_id":instrument,"listing_id":listing,
        "status":listing_status,"reason":"confirmed exchange withdrawal","evidence_id":review.evidence})],
        )
        .await?;
    Ok(())
}

async fn apply_listing(
    db: &mut PgConnection,
    review: &Review,
    instrument: Uuid,
    observed: Uuid,
) -> Result<()> {
    let Assertion::Etf {
        segment,
        namespace,
        line,
        admitted_on,
        ..
    } = &review.source
    else {
        unreachable!()
    };
    let (venue, local_day): (Uuid, NaiveDate) = sqlx::query_as(
        "SELECT v.id,($3::timestamptz AT TIME ZONE c.timezone_name)::date
        FROM reference.segment s JOIN reference.venue v ON v.id=s.venue_id AND v.code='NSE'
        JOIN reference.trading_calendar c ON c.id=s.calendar_id
        JOIN instrument.identifier_namespace n ON n.id=$2 AND n.standard='symbol_series'
          AND n.target_kind='listing' AND n.scope_kind='segment'
        JOIN source.provider p ON p.id=n.authority_id AND p.code='nse' WHERE s.id=$1",
    )
    .bind(segment)
    .bind(namespace)
    .bind(review.effective_at)
    .fetch_one(&mut *db)
    .await?;
    ensure!(
        local_day >= *admitted_on,
        "ETF status predates approved admission"
    );
    sqlx::query("INSERT INTO instrument.listing(instrument_id,instrument_kind,segment_id,line_key,evidence_id)
        VALUES($1,'fund_unit',$2,$3,$4) ON CONFLICT(instrument_id,segment_id,line_key) DO NOTHING")
        .bind(instrument).bind(segment).bind(line).bind(observed).execute(&mut *db).await?;
    let listing:Uuid=sqlx::query_scalar("SELECT id FROM instrument.listing WHERE instrument_id=$1 AND segment_id=$2 AND line_key=$3")
        .bind(instrument).bind(segment).bind(line).fetch_one(&mut *db).await?;
    let at = review.effective_at;
    let reviewed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM ops.reviewed_fund_event
        WHERE subject_kind IN ('listing','withdrawal') AND subject_id=$1 AND effective_at=$2)",
    )
    .bind(listing)
    .bind(at)
    .fetch_one(&mut *db)
    .await?;
    if !reviewed {
        apply_listing_facts(db, review, instrument, listing, venue, observed).await?;
    }
    Ok(())
}

async fn apply_listing_facts(
    db: &mut PgConnection,
    review: &Review,
    instrument: Uuid,
    listing: Uuid,
    venue: Uuid,
    observed: Uuid,
) -> Result<()> {
    let Assertion::Etf {
        segment,
        namespace,
        symbol,
        series,
        lot,
        currency,
        settlement,
        tick,
        scale,
        listing_status,
        ..
    } = &review.source
    else {
        unreachable!()
    };
    let at = review.effective_at;
    let settlement = match settlement {
        Some(value) => Some(*value),
        None => sqlx::query_scalar(
            "SELECT settlement_convention_id FROM instrument.listing_terms
            WHERE listing_id=$1 AND effective_during @> $2 AND upper_inf(recorded_during)",
        )
        .bind(listing)
        .bind(at)
        .fetch_optional(&mut *db)
        .await?
        .flatten(),
    };
    let reason:Option<String>=sqlx::query_scalar("SELECT reason FROM instrument.lifecycle
        WHERE listing_id=$1 AND status=$3 AND effective_during @> $2 AND upper_inf(recorded_during)")
        .bind(listing).bind(at).bind(listing_status).fetch_optional(&mut *db).await?.flatten();
    LISTING_SYMBOL.apply_bounded(db,at,&[json!({"namespace_id":namespace,"scope_kind":"segment","target_kind":"listing",
      "scope_venue_id":venue,"scope_segment_id":segment,"value":symbol,"instrument_id":instrument,"listing_id":listing,
      "listing_segment_id":segment,"is_primary":true,"series_code":series,"evidence_id":observed})]).await?;
    REVIEWED_LISTING_TERMS
        .apply_bounded(
            db,
            at,
            &[
                json!({"listing_id":listing,"quote_currency_id":currency,"price_scale":scale,
        "quantity_scale":0,"price_tick":tick,"quantity_step":lot,"settlement_convention_id":settlement,"evidence_id":review.evidence}),
            ],
        )
        .await?;
    REVIEWED_LISTING_STATUS
        .apply_bounded(
            db,
            at,
            &[
                json!({"instrument_id":instrument,"listing_id":listing,"status":listing_status,
        "evidence_id":review.evidence,"reason":reason}),
            ],
        )
        .await?;
    Ok(())
}
