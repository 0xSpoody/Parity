use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{Connection, FromRow, PgConnection, types::Json};
use uuid::Uuid;

use super::fixture::{self, Fixture, Product};
use super::histories::{
    DEBT_STATUS, DEBT_TERMS, FUND_CODE, LISTING_STATUS, LISTING_SYMBOL, LISTING_TERMS, PREFERENCE,
    SCHEME,
};
use crate::{
    database::{self, BATCH},
    reference::history::History,
};

const STREAM: &str = "investment-fixture";

#[derive(Debug, Default, Serialize)]
pub struct Receipt {
    pub outcome: &'static str,
    pub run: Uuid,
    pub version: Option<i64>,
    pub accepted: usize,
    pub input_records: usize,
    pub new_instruments: usize,
    pub existing_instruments: usize,
    pub new_listings: usize,
    pub amended_facts: u64,
    pub rejected: usize,
    pub error: Option<String>,
    pub parse_validate_ms: f64,
    pub resolution_ms: f64,
    pub lock_wait_ms: f64,
    pub lock_held_ms: f64,
    pub elapsed_ms: f64,
}

#[derive(FromRow)]
struct Scope {
    dataset: Uuid,
    provider: Uuid,
    isin_namespace: Uuid,
}

type Checkpoint = (Uuid, String, String, Vec<u8>);

async fn checkpoint(db: &mut PgConnection, dataset: Uuid) -> Result<Option<Checkpoint>> {
    Ok(sqlx::query_as(
        "SELECT c.last_run_id,c.cursor_value,a.source_revision,a.sha256
       FROM ops.checkpoint c JOIN ops.ingestion_run r ON r.id=c.last_run_id
       JOIN source.artifact a ON a.id=r.artifact_id WHERE c.dataset_id=$1 AND c.stream_code=$2",
    )
    .bind(dataset)
    .bind(STREAM)
    .fetch_optional(db)
    .await?)
}

async fn authorize(db: &mut PgConnection, dataset: Uuid) -> Result<()> {
    let permitted: bool = sqlx::query_scalar(
        "SELECT count(*)=3 AND bool_and(decision='allow')
       FROM source.dataset_permission WHERE dataset_id=$1 AND scope_code='internal'
       AND use_code IN ('ingest','retain','publish') AND upper_inf(recorded_during)
       AND effective_during @> statement_timestamp()",
    )
    .bind(dataset)
    .fetch_one(db)
    .await?;
    ensure!(permitted, "fixture source uses must be authorized");
    Ok(())
}

fn ms(at: Instant) -> f64 {
    at.elapsed().as_secs_f64() * 1000.0
}

pub async fn publish(db: &mut PgConnection, path: &Path, archive: &Path) -> Result<Receipt> {
    let started = Instant::now();
    let isolated: bool=sqlx::query_scalar("SELECT current_database() ~ '^parity_test_[0-9a-f]{32}$'
        AND coalesce(inet_client_addr()='127.0.0.1'::inet AND inet_server_addr()='127.0.0.1'::inet,false)")
        .fetch_one(&mut *db).await?;
    ensure!(
        isolated,
        "investment publication requires a disposable loopback test database"
    );
    let scope: Scope=sqlx::query_as("SELECT d.id dataset,p.id provider,n.id isin_namespace
        FROM source.provider p JOIN source.dataset d ON d.provider_id=p.id AND d.code='investment-fixture'
        CROSS JOIN instrument.identifier_namespace n WHERE p.code='investment-fixture' AND n.standard='isin'")
        .fetch_optional(&mut *db).await?.context("fixture registry is unavailable")?;
    authorize(db, scope.dataset).await?;
    let prior = checkpoint(db, scope.dataset).await?;
    let path = path.to_owned();
    let archive = archive.to_owned();
    let (fixture, artifact, parse_validate_ms) = tokio::task::spawn_blocking(move || {
        let archive = archive.canonicalize()?;
        ensure!(
            archive.is_dir(),
            "archive path must be an existing directory"
        );
        let (fixture, mut artifact, timing) = fixture::load(&path, Some(&archive))?;
        Ok::<_, anyhow::Error>((fixture, artifact.archive(&archive)?, timing))
    })
    .await??;
    let artifact_id = database::register_artifact(
        db,
        scope.dataset,
        fixture::FORMAT,
        &fixture.revision,
        None,
        &artifact,
    )
    .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run (dataset_id,artifact_id,importer_version)
        VALUES ($1,$2,$3) RETURNING id",
    )
    .bind(scope.dataset)
    .bind(artifact_id)
    .bind(fixture::FORMAT)
    .fetch_one(&mut *db)
    .await?;
    let mut receipt = Receipt {
        run,
        input_records: fixture.length(),
        parse_validate_ms,
        ..Receipt::default()
    };
    let evidence = async {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM ops.publication_batch WHERE artifact_id=$1)",
        )
        .bind(artifact_id)
        .fetch_one(&mut *db)
        .await?;
        if exists {
            return Ok(HashMap::new());
        }
        database::row_evidence(db, artifact_id, "record:", 1..=fixture.length() as u64).await
    }
    .await;
    let evidence = match evidence {
        Ok(result) => result,
        Err(error) => {
            database::reject_run(db, run, &[], "investment-staging-failed").await?;
            return Err(error);
        }
    };
    let mut tx = db.begin().await?;
    let mut locked = None;
    let result = async {
        sqlx::raw_sql("SET LOCAL lock_timeout='20s'; SET LOCAL statement_timeout='120s'")
            .execute(&mut *tx)
            .await?;
        let waiting = Instant::now();
        let (version, replay): (i64, bool) =
            sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
                .bind(run)
                .fetch_one(&mut *tx)
                .await?;
        locked = Some(Instant::now());
        receipt.lock_wait_ms = ms(waiting);
        authorize(&mut tx, scope.dataset).await?;
        if replay {
            return Ok::<_, anyhow::Error>((version, "replayed"));
        }
        let current = checkpoint(&mut tx, scope.dataset).await?;
        ensure!(prior == current, "stale investment checkpoint");
        let previous = current.as_ref();
        let reused: bool = sqlx::query_scalar(
            "SELECT EXISTS (
            SELECT FROM ops.publication_batch b JOIN source.artifact a ON a.id=b.artifact_id
            WHERE a.dataset_id=$1 AND a.source_revision=$2)",
        )
        .bind(scope.dataset)
        .bind(&fixture.revision)
        .fetch_one(&mut *tx)
        .await?;
        match (&fixture.corrects, previous) {
            (Some(hash), Some((_, time, rev, sha)))
                if time.parse::<DateTime<Utc>>()? == fixture.effective_at
                    && rev == &fixture.revision
                    && hex::encode(sha) == *hash => {}
            (None, Some((_, time, _, _)))
                if !reused && fixture.effective_at > time.parse::<DateTime<Utc>>()? => {}
            (None, None) if !reused => {}
            _ => bail!("conflicting, out-of-order or unverified source revision"),
        }
        apply(&mut tx, &fixture, &scope, &evidence, &mut receipt).await?;
        authorize(&mut tx, scope.dataset).await?;
        let committed: i64 = sqlx::query_scalar("SELECT ops.finish_publication($1,$2,$3,$4)")
            .bind(fixture.length() as i64)
            .bind(STREAM)
            .bind(fixture.effective_at.to_rfc3339())
            .bind(previous.map(|p| p.0))
            .fetch_one(&mut *tx)
            .await?;
        ensure!(committed == version, "unexpected catalog version");
        sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
            .execute(&mut *tx)
            .await?;
        Ok((version, "published"))
    }
    .await;
    match result {
        Ok((version, outcome)) => {
            tx.commit().await?;
            receipt.version = Some(version);
            receipt.outcome = outcome;
            if outcome == "published" {
                receipt.accepted = fixture.length();
            }
            receipt.lock_held_ms = locked.map_or(0.0, ms);
        }
        Err(error) => {
            tx.rollback().await?;
            receipt.lock_held_ms = locked.map_or(0.0, ms);
            let detail = error
                .chain()
                .find_map(|cause| cause.downcast_ref::<sqlx::Error>())
                .and_then(sqlx::Error::as_database_error)
                .and_then(|e| e.code())
                .map_or_else(
                    || format!("{error:#}"),
                    |code| format!("database rejected the batch ({code})"),
                );
            let mut reject = db.begin().await?;
            sqlx::query(
                "INSERT INTO ops.rejected_record (run_id,locator,reason_code,detail)
                VALUES ($1,'batch','investment-conflict',$2)",
            )
            .bind(run)
            .bind(&detail)
            .execute(&mut *reject)
            .await?;
            sqlx::query("SELECT ops.fail_ingestion_run($1)")
                .bind(run)
                .execute(&mut *reject)
                .await?;
            reject.commit().await?;
            receipt.new_instruments = 0;
            receipt.new_listings = 0;
            receipt.amended_facts = 0;
            receipt.rejected = fixture.length();
            receipt.outcome = "rejected";
            receipt.error = Some(detail);
        }
    }
    receipt.elapsed_ms = ms(started);
    Ok(receipt)
}

#[derive(FromRow)]
struct Existing {
    instrument_id: Uuid,
    kind: String,
    issuer_id: Uuid,
    issue_key: String,
    scheme_id: Option<Uuid>,
    plan_code: Option<String>,
    option_code: Option<String>,
    unit_class_code: Option<String>,
    trust_kind: Option<String>,
    debt_form: Option<String>,
    currency: Option<Uuid>,
    maturity: Option<chrono::NaiveDate>,
    share_form: Option<String>,
    active_isin: bool,
    isin: String,
}
#[derive(Serialize)]
struct SecurityRow<'a> {
    id: Uuid,
    kind: &'a str,
    issuer: Uuid,
    key: &'a str,
    name: &'a str,
    isin: &'a str,
    evidence_id: Uuid,
    scheme: Option<Uuid>,
    plan: Option<&'a str>,
    option_code: Option<&'a str>,
    class: Option<&'a str>,
    trust: Option<&'a str>,
    debt_form: Option<&'a str>,
    currency: Option<Uuid>,
    maturity: Option<chrono::NaiveDate>,
    coupon: Option<&'a str>,
    old_rate: Option<&'a str>,
}
const SECURITY_PAYLOAD: &str = "jsonb_to_recordset($1) AS p(id uuid,kind text,issuer uuid,key text,name text,isin text,evidence_id uuid,
    scheme uuid,plan text,option_code text,class text,trust text,debt_form text,currency uuid,maturity date,coupon text,old_rate numeric)";

async fn apply(
    db: &mut PgConnection,
    input: &Fixture,
    scope: &Scope,
    evidence: &HashMap<u64, Uuid>,
    receipt: &mut Receipt,
) -> Result<()> {
    let start = Instant::now();
    let at = input.effective_at;
    let all_isins = input
        .securities
        .iter()
        .map(|r| r.isin.as_str())
        .chain(input.listings.iter().map(|r| r.isin.as_str()))
        .chain(input.codes.iter().map(|r| r.isin.as_str()))
        .chain(input.debt_status.iter().map(|r| r.isin.as_str()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut existing = HashMap::new();
    for chunk in all_isins.chunks(BATCH) {
        for row in sqlx::query_as::<_,Existing>("SELECT s.instrument_id,s.kind,s.issuer_id,s.issue_key::text,s.scheme_id,
             s.plan_code::text,s.option_code::text,s.unit_class_code::text,s.trust_kind::text,s.debt_form::text,
             s.denomination_currency_id currency,s.maturity_date maturity,e.share_form,i.isin,
             EXISTS (SELECT FROM instrument.identifier_assignment a WHERE a.instrument_id=s.instrument_id
               AND a.standard='isin' AND a.value=i.isin AND upper_inf(a.recorded_during) AND a.effective_during @> $2::timestamptz) active_isin
             FROM instrument.lookup_investment_isins($1) i JOIN instrument.issued_security s USING(instrument_id)
             LEFT JOIN instrument.equity_detail e USING(instrument_id)")
            .bind(chunk).bind(at).fetch_all(&mut *db).await? {
            existing.insert(row.isin.clone(),row);
        }
    }
    let issuer_keys = input
        .securities
        .iter()
        .map(|r| r.issuer.as_str())
        .chain(input.schemes.iter().map(|r| r.manager.as_str()))
        .chain(input.securities.iter().filter_map(|r| match &r.product {
            Product::FundUnit { manager, .. } => Some(manager.as_str()),
            _ => None,
        }))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut issuers = HashMap::<String, Uuid>::new();
    for keys in issuer_keys.chunks(BATCH) {
        issuers.extend(
            sqlx::query_as::<_, (String, Uuid)>(
                "SELECT entity_key::text,id FROM instrument.issuer WHERE entity_key=ANY($1)",
            )
            .bind(keys)
            .fetch_all(&mut *db)
            .await?,
        );
    }
    let currencies =
        sqlx::query_as::<_, (String, Uuid)>("SELECT code::text,id FROM reference.currency")
            .fetch_all(&mut *db)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();
    let mut schemes = HashMap::new();
    let manager_ids = issuers.values().copied().collect::<Vec<_>>();
    for ids in manager_ids.chunks(BATCH) {
        for (manager, key, id) in sqlx::query_as::<_, (Uuid, String, Uuid)>(
            "SELECT manager_id,scheme_key::text,id
           FROM instrument.fund_scheme WHERE manager_id=ANY($1)",
        )
        .bind(ids)
        .fetch_all(&mut *db)
        .await?
        {
            schemes.insert((manager, key), id);
        }
    }
    let ev = |index: usize| evidence[&((index + 1) as u64)];
    let mut new_schemes = Vec::new();
    for (index, row) in input.schemes.iter().enumerate() {
        let manager = *issuers
            .get(&row.manager)
            .context("unresolved scheme manager")?;
        schemes.entry((manager,row.key.clone())).or_insert_with(||{
            let id=Uuid::new_v4();
            new_schemes.push(serde_json::json!({"id":id,"manager":manager,"key":row.key,"name":row.name,"evidence_id":ev(index)}));
            id
        });
    }
    let mut identities = existing
        .iter()
        .filter(|(_, r)| r.active_isin)
        .map(|(isin, row)| (isin.as_str(), (row.instrument_id, row.kind.as_str())))
        .collect::<HashMap<_, _>>();
    let mut new_securities = Vec::new();
    let mut debt_terms = Vec::new();
    let mut preference_terms = Vec::new();
    for (index, row) in input.securities.iter().enumerate() {
        let evidence = ev(index + input.schemes.len());
        let issuer = *issuers
            .get(&row.issuer)
            .context("unresolved legal issuer")?;
        let kind = row.product.kind();
        let mut claim = SecurityRow {
            id: Uuid::new_v4(),
            kind,
            issuer,
            key: &row.key,
            name: &row.name,
            isin: &row.isin,
            evidence_id: evidence,
            scheme: None,
            plan: None,
            option_code: None,
            class: None,
            trust: None,
            debt_form: None,
            currency: None,
            maturity: None,
            coupon: None,
            old_rate: None,
        };
        match &row.product {
            Product::FundUnit {
                manager,
                scheme,
                plan,
                option,
                class,
            } => {
                let manager = *issuers.get(manager).context("unresolved fund manager")?;
                claim.scheme = Some(
                    *schemes
                        .get(&(manager, scheme.clone()))
                        .context("unresolved parent scheme")?,
                );
                claim.plan = Some(plan);
                claim.option_code = Some(option);
                claim.class = Some(class);
            }
            Product::TrustUnit { trust_kind } => claim.trust = Some(trust_kind),
            Product::FixedIncome {
                class,
                currency,
                original_maturity,
                terms,
            } => {
                claim.debt_form = Some(class);
                claim.currency = Some(
                    *currencies
                        .get(currency)
                        .context("unresolved denomination currency")?,
                );
                claim.maturity = *original_maturity;
                claim.coupon = Some(match terms.coupon_kind.as_str() {
                    "fixed" => "fixed",
                    "floating" => "floating",
                    "zero" => "zero",
                    _ => "other",
                });
                claim.old_rate = terms.fixed_coupon_rate.as_deref();
            }
            Product::Preference { .. } => {}
        }
        let id = if let Some(bound) = existing.get(&row.isin) {
            ensure!(
                bound.active_isin
                    && bound.kind == kind
                    && bound.issuer_id == issuer
                    && (kind == "equity" || bound.issue_key == row.key)
                    && bound.scheme_id == claim.scheme
                    && bound.plan_code.as_deref() == claim.plan
                    && bound.option_code.as_deref() == claim.option_code
                    && bound.unit_class_code.as_deref() == claim.class
                    && bound.trust_kind.as_deref() == claim.trust
                    && bound.debt_form.as_deref() == claim.debt_form
                    && bound.currency == claim.currency
                    && bound.maturity == claim.maturity
                    && (kind != "equity" || bound.share_form.as_deref() == Some("preference")),
                "permanent identity conflicts with security assertion at record {}",
                index + input.schemes.len() + 1
            );
            receipt.existing_instruments += 1;
            bound.instrument_id
        } else {
            ensure!(
                kind != "equity",
                "preference equity requires the verified equity resolver upstream"
            );
            let id = claim.id;
            new_securities.push(claim);
            id
        };
        identities.insert(&row.isin, (id, kind));
        match &row.product {
            Product::FixedIncome{terms,..} => {
                let mut fact=serde_json::to_value(terms)?;
                fact["instrument_id"]=serde_json::json!(id);
                fact["evidence_id"]=serde_json::json!(evidence);
                debt_terms.push(fact);
            }
            Product::Preference{redeemable,convertible,redemption_date,conversion_date} =>
                preference_terms.push(serde_json::json!({"instrument_id":id,"evidence_id":evidence,"redeemable":redeemable,
                    "convertible":convertible,"redemption_date":redemption_date,"conversion_date":conversion_date})),
            _=>{},
        }
    }
    receipt.resolution_ms = ms(start);
    for rows in new_schemes.chunks(BATCH) {
        sqlx::query("INSERT INTO instrument.fund_scheme(id,manager_id,scheme_key,name,evidence_id)
         SELECT id,manager,key,name,evidence_id FROM jsonb_to_recordset($1) p(id uuid,manager uuid,key text,name text,evidence_id uuid)")
         .bind(Json(rows)).execute(&mut *db).await?;
    }
    for rows in new_securities.chunks(BATCH) {
        for statement in [
            format!("INSERT INTO instrument.instrument (id,kind,display_name,evidence_id) SELECT id,kind,name,evidence_id FROM {SECURITY_PAYLOAD}"),
            format!("INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,evidence_id,
             scheme_id,plan_code,option_code,unit_class_code,trust_kind,debt_form,denomination_currency_id,maturity_date,coupon_kind,fixed_coupon_rate)
             SELECT id,kind,issuer,key,evidence_id,scheme,plan,option_code,class,trust,debt_form,currency,maturity,coupon,old_rate FROM {SECURITY_PAYLOAD}"),
        ] {
            sqlx::query(&statement).bind(Json(rows)).execute(&mut *db).await?;
        }
        sqlx::query(&format!("INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
            SELECT $2,'global','security',isin,id,evidence_id,tstzrange($3,NULL,'[)') FROM {SECURITY_PAYLOAD}"))
            .bind(Json(rows)).bind(scope.isin_namespace).bind(at).execute(&mut *db).await?;
    }
    receipt.new_instruments = new_securities.len();
    let mut scheme_profiles = Vec::new();
    let benchmarks=sqlx::query_as::<_,(String,Uuid)>("SELECT b.benchmark_key::text,b.instrument_id FROM instrument.benchmark b
      JOIN instrument.issuer i ON i.id=b.administrator_id WHERE i.entity_key='reference-fixture-administrator'")
      .fetch_all(&mut *db).await?.into_iter().collect::<HashMap<_,_>>();
    for (index, row) in input.schemes.iter().enumerate() {
        let manager = issuers[&row.manager];
        let id = schemes[&(manager, row.key.clone())];
        let successor = row
            .successor_key
            .as_ref()
            .map(|key| {
                schemes
                    .get(&(manager, key.clone()))
                    .copied()
                    .context("unresolved successor scheme")
            })
            .transpose()?;
        let benchmark = row
            .benchmark_key
            .as_ref()
            .map(|key| benchmarks.get(key).copied().context("unresolved benchmark"))
            .transpose()?;
        let mut payload = serde_json::to_value(row)?;
        payload["scheme_id"] = serde_json::json!(id);
        payload["benchmark_id"] = serde_json::json!(benchmark);
        payload["successor_scheme_id"] = serde_json::json!(successor);
        payload["evidence_id"] = serde_json::json!(ev(index));
        scheme_profiles.push(payload);
    }
    for (history, rows) in [
        (&SCHEME, scheme_profiles),
        (&DEBT_TERMS, debt_terms),
        (&PREFERENCE, preference_terms),
    ] {
        receipt.amended_facts += history_rows(db, at, history, &rows).await?;
    }
    let mut start = input.schemes.len() + input.securities.len();
    let (listings, listing_amendments) =
        write_listings(db, input, &identities, &currencies, &ev, start).await?;
    receipt.new_listings = listings;
    receipt.amended_facts += listing_amendments;
    start += input.listings.len();
    let mut fund_codes = Vec::new();
    for (index, row) in input.codes.iter().enumerate() {
        let (id, kind) = identities
            .get(row.isin.as_str())
            .context("unresolved AMFI code unit")?;
        ensure!(*kind == "fund_unit", "AMFI code requires a fund unit");
        fund_codes.push(
            serde_json::json!({"authority_id":scope.provider,"external_code":row.code,
            "variant":row.variant,"instrument_id":id,"evidence_id":ev(start+index)}),
        );
    }
    for rows in fund_codes.chunks(BATCH) {
        let conflict:bool=sqlx::query_scalar("SELECT EXISTS (
          SELECT FROM jsonb_to_recordset($1) p(authority_id uuid,external_code text,variant text,instrument_id uuid)
          JOIN instrument.fund_external_code c ON c.authority_id=p.authority_id AND c.external_code=p.external_code
            AND c.variant=p.variant AND c.instrument_id<>p.instrument_id
            AND c.effective_during @> $2::timestamptz AND upper_inf(c.recorded_during))")
            .bind(Json(rows)).bind(at).fetch_one(&mut *db).await?;
        ensure!(!conflict, "conflicting authority code and variant");
        FUND_CODE.insert(db, at, &rows).await?;
    }
    start += input.codes.len();
    let mut status = Vec::new();
    for (index, row) in input.debt_status.iter().enumerate() {
        let (id, kind) = identities
            .get(row.isin.as_str())
            .context("unresolved debt status issue")?;
        ensure!(
            *kind == "fixed_income",
            "debt status requires a fixed-income instrument"
        );
        status.push(serde_json::json!({"instrument_id":id,"obligation":row.obligation,"status":row.status,"evidence_id":ev(start+index)}));
    }
    receipt.amended_facts += history_rows(db, at, &DEBT_STATUS, &status).await?;
    Ok(())
}

async fn history_rows(
    db: &mut PgConnection,
    at: DateTime<Utc>,
    history: &History,
    rows: &[serde_json::Value],
) -> Result<u64> {
    let mut closed = 0;
    for rows in rows.chunks(BATCH) {
        closed += history.apply(db, at, &rows).await?;
    }
    Ok(closed)
}
#[derive(FromRow)]
struct Segment {
    code: String,
    segment: Uuid,
    venue: Uuid,
    namespace: Uuid,
}

#[derive(Serialize)]
struct ListingClaim<'a> {
    instrument_id: Uuid,
    kind: &'a str,
    segment: Uuid,
    line: &'a str,
    evidence_id: Uuid,
}

async fn write_listings(
    db: &mut PgConnection,
    input: &Fixture,
    ids: &HashMap<&str, (Uuid, &str)>,
    currencies: &HashMap<String, Uuid>,
    evidence: &impl Fn(usize) -> Uuid,
    offset: usize,
) -> Result<(usize, u64)> {
    if input.listings.is_empty() {
        return Ok((0, 0));
    }
    let segments=sqlx::query_as::<_,Segment>("SELECT v.code||':'||s.code AS code,s.id segment,v.id venue,n.id namespace
        FROM reference.segment s JOIN reference.venue v ON v.id=s.venue_id
        JOIN source.provider p ON p.code=CASE v.code WHEN 'FIXTURE-XA' THEN 'fixture-nse' WHEN 'FIXTURE-XB' THEN 'fixture-bse' END
        JOIN instrument.identifier_namespace n ON n.authority_id=p.id AND n.standard='symbol_series'
        WHERE n.scope_kind='segment' AND n.target_kind='listing'")
        .fetch_all(&mut *db).await?.into_iter().map(|row|(row.code.clone(),row)).collect::<HashMap<_,_>>();
    let mut statuses = Vec::new();
    let mut terms = Vec::new();
    let mut symbols = Vec::new();
    let mut created = 0;
    for (chunk_index, chunk) in input.listings.chunks(BATCH).enumerate() {
        let claims = chunk
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let (instrument_id, kind) = ids
                    .get(row.isin.as_str())
                    .context("unresolved security for listing")?;
                let segment = segments
                    .get(&row.segment)
                    .context("unapproved fixture listing segment")?;
                Ok::<_, anyhow::Error>(ListingClaim {
                    instrument_id: *instrument_id,
                    kind,
                    segment: segment.segment,
                    line: &row.line,
                    evidence_id: evidence(offset + chunk_index * BATCH + index),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        const SHAPE: &str = "jsonb_to_recordset($1) p(instrument_id uuid,kind text,segment uuid,line text,evidence_id uuid)";
        created+=sqlx::query(&format!("INSERT INTO instrument.listing(instrument_id,instrument_kind,segment_id,line_key,evidence_id)
           SELECT instrument_id,kind,segment,line,evidence_id FROM {SHAPE}
           ON CONFLICT (instrument_id,segment_id,line_key) DO NOTHING"))
            .bind(Json(&claims)).execute(&mut *db).await?.rows_affected() as usize;
        let found = sqlx::query_as::<_, (Uuid, Uuid, String, Uuid)>(&format!(
            "SELECT l.instrument_id,l.segment_id,l.line_key::text,l.id
            FROM {SHAPE} JOIN instrument.listing l ON l.instrument_id=p.instrument_id
            AND l.segment_id=p.segment AND l.line_key=p.line"
        ))
        .bind(Json(&claims))
        .fetch_all(&mut *db)
        .await?
        .into_iter()
        .map(|(instrument, segment, line, id)| ((instrument, segment, line), id))
        .collect::<HashMap<_, _>>();
        for (row, claim) in chunk.iter().zip(claims) {
            let segment = &segments[&row.segment];
            let listing = found
                .get(&(claim.instrument_id, claim.segment, row.line.clone()))
                .context("missing listing")?;
            statuses.push(
                serde_json::json!({"instrument_id":claim.instrument_id,"listing_id":listing,
                "status":row.status,"evidence_id":claim.evidence_id}),
            );
            if let Some(t) = &row.terms {
                let currency = currencies
                    .get(&t.currency)
                    .context("unresolved quotation currency")?;
                terms.push(serde_json::json!({"listing_id":listing,"quote_currency_id":currency,"evidence_id":claim.evidence_id,
                    "price_scale":t.price_scale,"quantity_scale":t.quantity_scale,"price_tick":t.tick,"quantity_step":t.step}));
            }
            symbols.push(serde_json::json!({"namespace_id":segment.namespace,"scope_kind":"segment","target_kind":"listing",
                "scope_venue_id":segment.venue,"scope_segment_id":segment.segment,"value":row.symbol,"series_code":row.series,
                "instrument_id":claim.instrument_id,"listing_id":listing,"listing_segment_id":segment.segment,"is_primary":true,
                "evidence_id":claim.evidence_id}));
        }
    }
    let at = input.effective_at;
    let mut amended = history_rows(db, at, &LISTING_TERMS, &terms).await?;
    amended += history_rows(db, at, &LISTING_STATUS, &statuses).await?;
    for rows in symbols.chunks(BATCH) {
        amended += LISTING_SYMBOL.close(db, at, &rows).await?;
    }
    for rows in symbols.chunks(BATCH) {
        LISTING_SYMBOL.insert(db, at, &rows).await?;
    }
    Ok((created, amended))
}
