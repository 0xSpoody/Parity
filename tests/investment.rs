#[allow(
    dead_code,
    reason = "shared equity fixture also serves its own test target"
)]
mod support;

use std::{path::Path, str::FromStr};

use parity_db::{
    catalog::is_isolated_test,
    input::{Source, valid_isin},
    investment::{
        fixture::{Fixture, dry_run},
        publication::{Receipt, publish},
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, migrate::Migrator, postgres::PgConnectOptions};
use support::{check, role, write};

async fn bootstrap(path: &Path) -> (PgConnectOptions, PgConnection, PgConnection, String) {
    let url =
        std::env::var("PARITY_INVESTMENT_TEST_DATABASE_URL").expect("run scripts/test-db.ps1");
    let options = PgConnectOptions::from_str(&url).unwrap();
    assert!(is_isolated_test(&options));
    assert_eq!(options.get_username(), "parity_test_admin");
    let mut admin = role(&options, "parity_test_admin").await;
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut admin)
        .await
        .unwrap();
    let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut baseline = Migrator::new(migrations.clone()).await.unwrap();
    baseline
        .migrations
        .to_mut()
        .retain(|item| item.version <= 11);
    baseline.run_direct(&mut admin).await.unwrap();
    for registry in [
        include_str!("sql/import_registry.sql"),
        include_str!("sql/reference_registry.sql"),
        include_str!("sql/investment_registry.sql"),
    ] {
        sqlx::raw_sql(registry).execute(&mut admin).await.unwrap();
    }
    let mut writer = role(&options, "parity_test_ingest").await;
    let request = support::request(
        &mut admin, path, Source::FixtureNse, "investment-preference", 1,
        "FIXPREF,P1,XS0000000025,Synthetic preference,active\n000ABC,EQ,XS0000000009,Synthetic ordinary,active\n",
    ).await;
    assert_eq!(support::import(&mut writer, &request).await.accepted, 2);
    let preference_issuer = sqlx::query_scalar::<_, String>(
        "
        SELECT issuer.entity_key::text FROM instrument.issuer issuer
        JOIN instrument.issued_security security ON security.issuer_id=issuer.id
        JOIN instrument.isin_identity identity USING(instrument_id)
        WHERE identity.isin='XS0000000025'",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let before = catalog(&mut admin).await;
    let mut investment = Migrator::new(migrations).await.unwrap();
    investment.migrations.to_mut().retain(|m| m.version <= 12);
    investment.run_direct(&mut admin).await.unwrap();
    check(
        &mut admin,
        "populated forward migration, existing identity and 12 SQLx checksums",
        "
        SELECT (SELECT count(*)=12 FROM public._sqlx_migrations WHERE success)
        AND EXISTS(SELECT FROM instrument.isin_identity WHERE isin='XS0000000025')
        AND (SELECT count(*)=0 FROM instrument.debt_terms)",
    )
    .await;
    assert_eq!(catalog(&mut admin).await, before);
    (options, admin, writer, preference_issuer)
}

async fn catalog(db: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(db)
        .await
        .unwrap()
}

fn isin(number: u32) -> String {
    (0..10)
        .map(|digit| format!("XS{number:09}{digit}"))
        .find(|value| valid_isin(value))
        .unwrap()
}

fn scheme(key: &str, name: &str, vehicle: &str, structure: &str) -> Value {
    json!({"key":key,"manager":"fixture-amc","name":name,"vehicle":vehicle,
        "structure":structure,"category":"equity"})
}

fn unit(number: u32, scheme: &str, plan: &str, option: &str) -> Value {
    json!({"key":format!("unit-{number}"),"issuer":"fixture-fund","isin":isin(number),
        "name":format!("Synthetic fund unit {number}"),"product":{"kind":"fund_unit",
        "manager":"fixture-amc","scheme":scheme,"plan":plan,"option":option,"class":"standard"}})
}

fn trust(number: u32, kind: &str) -> Value {
    json!({"key":format!("trust-{number}"),"issuer":format!("fixture-{kind}"),
        "isin":isin(number),"name":format!("Synthetic {kind} {number}"),
        "product":{"kind":"trust_unit","trust_kind":kind}})
}

fn debt(number: u32, class: &str, issuer: &str, maturity: Option<&str>, coupon: &str) -> Value {
    json!({"key":format!("debt-{number}"),"issuer":issuer,"isin":isin(number),
        "name":format!("Synthetic debt {number}"),
        "product":{"kind":"fixed_income","class":class,"currency":"XTS","original_maturity":maturity,
        "terms":{"issue_date":"2026-01-01","maturity_date":maturity,"face_value":"1000.000000000000000001",
            "maturity_kind":if maturity.is_some() {"dated"} else if coupon=="unknown" {"unknown"} else {"perpetual"},
            "coupon_kind":coupon,"fixed_coupon_rate":if coupon=="fixed" {Some("0.073500000000000001")} else {None},
            "floating_reference":if coupon=="floating" {Some("fixture-reference")} else {None},
            "redemption_kind":if class=="sgb" {"gold_linked"} else {"fixed_principal"}}}})
}

fn listing(number: u32, venue: &str, symbol: &str) -> Value {
    json!({"isin":isin(number),"segment":format!("{venue}:cash"),"line":"regular",
        "symbol":symbol,"series":"EQ","status":"active",
        "terms":{"currency":"XTS","price_scale":5,"quantity_scale":7,"tick":"0.00005","step":"0.0000001"}})
}

fn batch(revision: &str, day: u8) -> Value {
    json!({"format":"investment-fixture-v1","fixture":true,"revision":revision,
        "effective_at":format!("2026-08-{day:02}T00:00:00Z")})
}

fn specimen(issuer: &str) -> Value {
    let mut fixture = batch("first", 1);
    let mut etf = scheme("etf", "Synthetic ETF", "etf", "open");
    etf["benchmark_key"] = json!("fixture-total");
    etf["benchmark_role"] = json!("tracks");
    let mut closed = scheme("closed", "Synthetic closed-end", "mutual_fund", "closed");
    closed["term_date"] = json!("2028-09-10");
    fixture["schemes"] = json!([
        etf,
        closed,
        scheme("fund", "Synthetic fund", "mutual_fund", "open")
    ]);
    fixture["securities"] = json!([
        unit(101,"etf","regular","growth"), unit(102,"fund","direct","growth"),
        unit(103,"fund","regular","growth"), unit(104,"fund","direct","payout"),
        unit(105,"fund","direct","reinvestment"), unit(106,"closed","regular","growth"),
        trust(107,"reit"), trust(108,"invit"),
        debt(109,"ncd","fixture-corporate",Some("2028-07-01"),"fixed"),
        debt(110,"corporate_bond","fixture-corporate",None,"floating"),
        debt(111,"tbill","fixture-sovereign",Some("2026-07-01"),"zero"),
        debt(112,"gsec","fixture-sovereign",Some("2030-10-31"),"fixed"),
        debt(113,"sdl","fixture-state",Some("2031-01-01"),"floating"),
        debt(114,"sgb","fixture-sovereign",Some("2032-01-01"),"fixed"),
        debt(115,"sgb","fixture-sovereign",Some("2034-01-01"),"fixed"),
        debt(116,"structured","fixture-corporate",None,"unknown"),
        {"issuer":issuer,"key":"legacy-preference","isin":"XS0000000025","name":"Synthetic preference",
            "product":{"kind":"preference","redeemable":true,"convertible":false,"redemption_date":"2031-06-01"}}
    ]);
    fixture["listings"] = json!([
        listing(101, "FIXTURE-XA", "ETF"),
        listing(101, "FIXTURE-XB", "ETF2"),
        listing(106, "FIXTURE-XA", "CLOSED"),
        listing(107, "FIXTURE-XA", "REIT"),
        listing(107, "FIXTURE-XB", "REIT2"),
        listing(108, "FIXTURE-XA", "INVIT")
    ]);
    fixture["codes"] = json!([
        {"isin":isin(104),"code":"000123","variant":"payout"},
        {"isin":isin(105),"code":"000123","variant":"reinvestment"},
    ]);
    fixture["debt_status"] = json!([
        {"isin":isin(109),"obligation":"principal","status":"outstanding"}
    ]);
    fixture
}

fn artifact(path: &Path, filename: &str, value: &Value) -> std::path::PathBuf {
    let _ = serde_json::from_value::<Fixture>(value.clone()).unwrap();
    write(path, filename, serde_json::to_vec(value).unwrap())
}

async fn submit(db: &mut PgConnection, path: &Path, name: &str, value: &Value) -> Receipt {
    let result = publish(db, &artifact(path, name, value), &path.join("archive"))
        .await
        .unwrap();
    assert_eq!(result.outcome, "published", "{result:?}");
    result
}

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL launcher"]
async fn investment_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let (options, mut admin, mut writer, issuer) = bootstrap(path).await;
    let archive = path.join("archive");
    let mut second = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let first = specimen(&issuer);
    let first_file = artifact(path, "first.json", &first);
    let baseline = catalog(&mut reader).await;
    assert!(dry_run(&first_file).unwrap().records > 20);
    assert_eq!(catalog(&mut reader).await, baseline);
    let (a, b) = tokio::join!(
        publish(&mut writer, &first_file, &archive),
        publish(&mut second, &first_file, &archive)
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert!(
        ([a.outcome, b.outcome] == ["published", "replayed"])
            || ([a.outcome, b.outcome] == ["replayed", "published"]),
        "{a:?} {b:?}"
    );
    assert_eq!(a.version, b.version);
    assert_eq!(catalog(&mut reader).await, baseline + 1);
    check(&mut reader,"ETF across two venues, unlisted direct/regular/growth and split AMFI code", "
       SELECT (SELECT count(*)=2 FROM instrument.listing l JOIN instrument.issued_security s USING(instrument_id)
           WHERE s.issue_key='unit-101')
       AND (SELECT count(*)=2 AND count(DISTINCT plan_code)=2 FROM instrument.issued_security
           WHERE issue_key IN ('unit-102','unit-103'))
       AND (SELECT count(*)=2 AND count(DISTINCT instrument_id)=2 FROM instrument.fund_external_code
           WHERE external_code='000123')
       AND NOT EXISTS (SELECT FROM instrument.listing JOIN instrument.issued_security USING(instrument_id) WHERE issue_key='unit-104')").await;
    check(&mut reader,"listed closed-ended fund, tracked benchmark, trust types and issuers", "
       SELECT EXISTS (SELECT FROM instrument.scheme_profile p JOIN instrument.fund_scheme f ON f.id=p.scheme_id
           JOIN instrument.issued_security s ON s.scheme_id=f.id JOIN instrument.listing l USING(instrument_id)
           WHERE p.structure='closed' AND p.term_date='2028-09-10')
       AND EXISTS (SELECT FROM instrument.scheme_profile WHERE vehicle='etf' AND category='equity' AND benchmark_role='tracks')
       AND (SELECT count(*)=2 AND count(DISTINCT issuer_id)=2 FROM instrument.issued_security WHERE trust_kind IN ('reit','invit'))").await;
    check(&mut reader,"exact debt and listing precision, coupon variants, separate SGB tranches and preference", "
       SELECT EXISTS (SELECT FROM instrument.debt_terms WHERE fixed_coupon_rate=0.073500000000000001
           AND face_value=1000.000000000000000001)
       AND (SELECT count(DISTINCT coupon_kind)=4 FROM instrument.debt_terms)
       AND EXISTS (SELECT FROM instrument.debt_terms WHERE maturity_kind='perpetual' AND coupon_kind='floating')
       AND (SELECT count(*)=2 AND count(DISTINCT d.instrument_id)=2 FROM instrument.debt_terms d JOIN instrument.issued_security s USING(instrument_id)
           WHERE s.debt_form='sgb' AND d.redemption_kind='gold_linked')
       AND EXISTS (SELECT FROM instrument.listing_terms WHERE price_tick=0.00005 AND quantity_step=0.0000001)
       AND (SELECT count(*)=1 FROM instrument.preference_terms JOIN instrument.equity_detail USING(instrument_id) WHERE share_form='preference' AND redeemable)").await;
    check(&mut reader,"current trust and maturity discovery, manager plans and independent provider availability", "
       SELECT (SELECT count(*)=3 FROM instrument.issued_security s JOIN instrument.lifecycle l USING(instrument_id)
           WHERE s.trust_kind IN ('reit','invit') AND l.status='active' AND upper_inf(l.recorded_during)
           AND l.effective_during @> '2026-08-02 00:00+00'::timestamptz)
       AND (SELECT count(*)=3 FROM instrument.fund_scheme WHERE manager_id=md5('fixture-amc')::uuid)
       AND EXISTS (SELECT FROM instrument.debt_terms d JOIN instrument.issued_security i USING(instrument_id)
           WHERE upper_inf(d.recorded_during) AND d.maturity_date BETWEEN '2028-01-01' AND '2030-01-01'
           AND i.issuer_id=md5('fixture-corporate')::uuid AND d.coupon_kind='fixed')
       AND NOT EXISTS(SELECT FROM instrument.provider_availability)").await;
    let original_count: i64 = sqlx::query_scalar("SELECT count(*) FROM instrument.scheme_profile")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    let mut unchanged = first.clone();
    unchanged["revision"] = json!("unchanged");
    unchanged["effective_at"] = json!("2026-08-02T00:00:00Z");
    let receipt = submit(&mut writer, path, "unchanged.json", &unchanged).await;
    assert_eq!(receipt.new_instruments, 0);
    assert_eq!(receipt.existing_instruments, 17);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM instrument.scheme_profile")
            .fetch_one(&mut reader)
            .await
            .unwrap(),
        original_count
    );

    let mut amended = batch("amend", 3);
    let mut merging = scheme(
        "closed",
        "Synthetic closed renamed",
        "mutual_fund",
        "closed",
    );
    merging["successor_key"] = json!("fund");
    merging["scheme_status"] = json!("merged");
    amended["schemes"] = json!([
        scheme("fund", "Synthetic fund renamed", "mutual_fund", "open"),
        merging
    ]);
    amended["securities"] = json!([first["securities"][8]]);
    amended["securities"][0]["product"]["terms"]["maturity_date"] = json!("2029-01-01");
    amended["listings"] = json!([listing(107, "FIXTURE-XA", "REIT-NEW")]);
    amended["debt_status"] = json!([
        {"isin":isin(111),"obligation":"contract","status":"matured"},
        {"isin":isin(109),"obligation":"principal","status":"default"},
        {"isin":isin(111),"obligation":"principal","status":"paid"}
    ]);
    submit(&mut writer, path, "amend.json", &amended).await;
    check(&mut reader,"rename preserves identity, merger target is separate, debt statuses and historical symbols", "
        SELECT (SELECT count(DISTINCT p.scheme_id)=1 AND count(DISTINCT p.name)=2 FROM instrument.scheme_profile p
            JOIN instrument.fund_scheme f ON f.id=p.scheme_id WHERE f.scheme_key='fund')
        AND EXISTS(SELECT FROM instrument.scheme_profile WHERE successor_scheme_id IS NOT NULL AND successor_scheme_id<>scheme_id)
        AND (SELECT count(DISTINCT value)=2 AND count(DISTINCT listing_id)=1 FROM instrument.identifier_assignment WHERE value IN ('REIT','REIT-NEW'))
        AND (SELECT count(DISTINCT status)=3 FROM instrument.debt_status WHERE upper_inf(recorded_during)
             AND effective_during @> '2026-08-04Z'::timestamptz)
        AND EXISTS(SELECT FROM instrument.debt_terms WHERE maturity_date='2028-07-01' AND NOT upper_inf(recorded_during))").await;
    let digest = hex::encode(Sha256::digest(
        std::fs::read(path.join("amend.json")).unwrap(),
    ));
    let mut corrected = amended.clone();
    corrected["corrects"] = json!(digest);
    corrected["securities"][0]["product"]["terms"]["maturity_date"] = json!("2029-02-01");
    corrected["debt_status"][1]["status"] = json!("paid");
    submit(&mut writer, path, "corrected.json", &corrected).await;
    check(&mut reader,"same-effective correction preserves previous recorded facts", "
        SELECT EXISTS(SELECT FROM instrument.debt_terms WHERE maturity_date='2029-01-01' AND NOT upper_inf(recorded_during))
           AND EXISTS(SELECT FROM instrument.debt_terms WHERE maturity_date='2029-02-01' AND upper_inf(recorded_during))
           AND EXISTS(SELECT FROM instrument.debt_status WHERE status='default' AND NOT upper_inf(recorded_during))").await;

    let before = catalog(&mut reader).await;
    let mut conflict = batch("conflict", 4);
    conflict["schemes"] = json!([scheme(
        "rollback",
        "Synthetic rollback",
        "mutual_fund",
        "open"
    )]);
    conflict["codes"] = json!([{"isin":isin(102),"code":"000123","variant":"payout"}]);
    let rejected = publish(
        &mut writer,
        &artifact(path, "conflict.json", &conflict),
        &archive,
    )
    .await
    .unwrap();
    assert_eq!(rejected.outcome, "rejected", "{rejected:?}");
    assert_eq!(catalog(&mut reader).await, before);
    check(&mut admin,"conflict rolls back schema writes, preserves checkpoint and records rejection", "
        SELECT NOT EXISTS(SELECT FROM instrument.fund_scheme WHERE scheme_key='rollback')
        AND EXISTS(SELECT FROM ops.rejected_record WHERE reason_code='investment-conflict')
        AND EXISTS(SELECT FROM ops.checkpoint c JOIN ops.ingestion_run r ON c.last_run_id=r.id
             JOIN source.artifact a ON a.id=r.artifact_id WHERE c.stream_code='investment-fixture' AND a.source_revision='amend')").await;
    for query in [
        "UPDATE instrument.debt_terms SET face_value=1",
        "DELETE FROM instrument.scheme_profile",
        "INSERT INTO instrument.preference_terms (instrument_id,evidence_id) SELECT instrument_id,evidence_id FROM instrument.equity_detail WHERE share_form='ordinary'",
    ] {
        assert!(sqlx::query(query).execute(&mut writer).await.is_err());
    }
    assert!(
        sqlx::query("SELECT instrument.lookup_investment_isins(ARRAY['XS0000000025'])")
            .execute(&mut reader)
            .await
            .is_err()
    );
    assert!(publish(&mut reader, &first_file, &archive).await.is_err());

    let mut cycle = batch("cycle", 4);
    let mut backward = scheme("fund", "Synthetic fund renamed", "mutual_fund", "open");
    backward["scheme_status"] = json!("merged");
    backward["successor_key"] = json!("closed");
    cycle["schemes"] = json!([backward]);
    assert_eq!(
        publish(&mut writer, &artifact(path, "cycle.json", &cycle), &archive)
            .await
            .unwrap()
            .outcome,
        "rejected"
    );
    assert_eq!(catalog(&mut reader).await, before);

    sqlx::raw_sql("
        CREATE FUNCTION instrument.wait_for_investment_fault() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN PERFORM pg_advisory_xact_lock(36719); RETURN NEW; END $$;
        CREATE TRIGGER test_investment_fault BEFORE INSERT ON instrument.scheme_profile
          FOR EACH ROW WHEN (NEW.name='Synthetic interrupt') EXECUTE FUNCTION instrument.wait_for_investment_fault();")
        .execute(&mut admin).await.unwrap();
    let mut blocker = role(&options, "parity_test_admin").await;
    sqlx::query("SELECT pg_advisory_lock(36719)")
        .execute(&mut blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut second)
        .await
        .unwrap();
    let mut interrupted = batch("interrupted", 4);
    interrupted["schemes"] = json!([scheme(
        "interrupt",
        "Synthetic interrupt",
        "mutual_fund",
        "open"
    )]);
    let file = artifact(path, "interrupted.json", &interrupted);
    let terminate = async {
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=$1 AND wait_event='advisory')")
                    .bind(pid).fetch_one(&mut blocker).await.unwrap();
                if blocked {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!(catalog(&mut reader).await, before);
        let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 5000)")
            .bind(pid)
            .fetch_one(&mut blocker)
            .await
            .unwrap();
        assert!(killed);
    };
    let (result, ()) = tokio::join!(publish(&mut second, &file, &archive), terminate);
    assert!(result.is_err());
    assert_eq!(catalog(&mut reader).await, before);
    sqlx::query("DROP TRIGGER test_investment_fault ON instrument.scheme_profile")
        .execute(&mut admin)
        .await
        .unwrap();
    submit(&mut writer, path, "interrupted.json", &interrupted).await;
    check(&mut admin,"interrupted outer transaction can retry using one artifact and one canonical scheme","
        SELECT (SELECT count(*)=1 FROM instrument.fund_scheme WHERE scheme_key='interrupt')
          AND (SELECT count(*)=1 FROM source.artifact WHERE source_revision='interrupted')
          AND (SELECT count(*)=1 FROM ops.ingestion_run r JOIN source.artifact a ON r.artifact_id=a.id
              WHERE a.source_revision='interrupted' AND r.status='succeeded')").await;
    assert_eq!(catalog(&mut reader).await, before + 1);
    sqlx::query("DELETE FROM source.dataset_permission WHERE dataset_id=md5('fixture-investment-dataset')::uuid
        AND use_code='publish'").execute(&mut admin).await.unwrap();
    let blocked_file = artifact(path, "denied.json", &cycle);
    let blocked_archive = path.join("denied-archive");
    std::fs::create_dir(&blocked_archive).unwrap();
    let error = publish(&mut writer, &blocked_file, &blocked_archive)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("authorized"));
    assert_eq!(std::fs::read_dir(&blocked_archive).unwrap().count(), 0);
    assert_eq!(catalog(&mut reader).await, before + 1);
    println!(
        "PASS missing investment publication grant blocks archiving and leaves the catalog unchanged"
    );
    active_scope_upgrade(&mut admin, &mut reader, &mut writer).await;
}

async fn active_scope_upgrade(
    admin: &mut PgConnection,
    reader: &mut PgConnection,
    writer: &mut PgConnection,
) {
    let historical: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT id,kind FROM instrument.instrument WHERE kind IN ('fixed_income','trust_unit') ORDER BY id",
    )
    .fetch_all(&mut *reader)
    .await
    .unwrap();
    assert!(historical.iter().any(|(_, kind)| kind == "fixed_income"));
    assert!(historical.iter().any(|(_, kind)| kind == "trust_unit"));
    let migrated = Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap();
    migrated.run_direct(&mut *admin).await.unwrap();
    let still_recorded: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT id,kind FROM instrument.instrument WHERE kind IN ('fixed_income','trust_unit') ORDER BY id",
    )
    .fetch_all(&mut *reader)
    .await
    .unwrap();
    assert_eq!(historical, still_recorded);
    let runtime = parity_db::runtime::CatalogStore::new(Default::default(), vec![]);
    runtime.refresh(reader).await.unwrap();
    let projected = runtime.current().unwrap();
    for (id, _) in historical {
        assert!(projected.instrument(id).is_none());
    }
    let fund: uuid::Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.issued_security WHERE issue_key='unit-101'",
    )
    .fetch_one(&mut *reader)
    .await
    .unwrap();
    assert_eq!(
        projected.instrument(fund).unwrap().product.as_deref(),
        Some("etf")
    );
    let result = sqlx::query(
        "INSERT INTO instrument.instrument(kind,display_name,evidence_id)
         SELECT $1,'Out-of-scope synthetic issue',evidence_id FROM instrument.instrument LIMIT 1",
    );
    let error = result
        .bind("fixed_income")
        .execute(&mut *writer)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("outside the active investment scope")
    );
    check(reader, "legacy debt and trusts remain attributable but are absent from active projection and new issuance",
        "SELECT NOT EXISTS (SELECT FROM instrument.active_investment WHERE kind IN ('fixed_income','trust_unit'))").await;
}

const CURRENT_QUERY: &str = "
    SELECT a.instrument_id FROM instrument.identifier_assignment a
    WHERE a.namespace_id=(SELECT id FROM instrument.identifier_namespace WHERE standard='isin')
       AND a.scope_key='00000000-0000-0000-0000-000000000000'::uuid
       AND a.value=$1 AND coalesce(a.series_code::text,'') COLLATE \"C\"=''
       AND upper_inf(a.recorded_during) AND a.effective_during @> $2::timestamptz";
const HISTORICAL_QUERY: &str = "
    SELECT a.instrument_id FROM instrument.identifier_assignment a
    WHERE a.namespace_id=(SELECT id FROM instrument.identifier_namespace WHERE standard='isin')
       AND a.scope_key='00000000-0000-0000-0000-000000000000'::uuid
       AND a.value=$1 AND coalesce(a.series_code::text,'') COLLATE \"C\"=''
       AND a.recorded_during @> $3::timestamptz AND a.effective_during @> $2::timestamptz";

fn distribution(mut values: Vec<f64>) -> Value {
    values.sort_by(f64::total_cmp);
    let at = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"samples":values.len(),"p50":at(50),"p95":at(95),"p99":at(99)})
}

async fn storage(db: &mut PgConnection) -> i64 {
    sqlx::query_scalar("
      SELECT sum(pg_total_relation_size('instrument.'||name))::bigint FROM unnest(ARRAY[
        'instrument','issued_security','fund_scheme','listing','listing_terms','identifier_assignment',
        'isin_identity','scheme_profile','fund_external_code','equity_detail','preference_terms',
        'lifecycle','debt_terms','debt_status']) name")
        .fetch_one(db).await.unwrap()
}

async fn scheduled_reader(
    db: &mut PgConnection,
    key: &str,
    samples: usize,
    writer_active: &std::cell::Cell<bool>,
) -> Value {
    use tokio::time::{Duration, Instant, sleep_until};
    let effective: chrono::DateTime<chrono::Utc> = "2026-08-25T00:00:00Z".parse().unwrap();
    let started = Instant::now() + Duration::from_millis(10);
    let mut dispatch = Vec::new();
    let mut schedule = Vec::new();
    let mut end_to_end = Vec::new();
    let mut skipped = 0;
    let mut dispatched_during_writer = 0;
    let mut slot = 0;
    while slot < samples {
        let due = started + Duration::from_millis(20 * slot as u64);
        sleep_until(due).await;
        let sent = Instant::now();
        if writer_active.get() {
            dispatched_during_writer += 1;
        }
        let id: uuid::Uuid = sqlx::query_scalar(CURRENT_QUERY)
            .bind(key)
            .bind(effective)
            .fetch_one(&mut *db)
            .await
            .unwrap();
        assert!(!id.is_nil());
        let completed = Instant::now();
        dispatch.push((completed - sent).as_secs_f64() * 1000.0);
        schedule.push((sent - due).as_secs_f64() * 1000.0);
        end_to_end.push((completed - due).as_secs_f64() * 1000.0);
        slot += 1;
        while slot < samples && started + Duration::from_millis(20 * slot as u64) < completed {
            skipped += 1;
            slot += 1;
        }
    }
    json!({"requested_slots":samples,"cadence_ms":20,"missed_slots":skipped,
        "dispatched_during_writer":dispatched_during_writer,"after_dispatch_ms":distribution(dispatch),
        "scheduling_ms":distribution(schedule),"complete_ms":distribution(end_to_end)})
}

async fn wal_position(db: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint")
        .fetch_one(db)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL release benchmark launcher"]
async fn mixed_workload() {
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let (options, mut admin, mut writer, issuer) = bootstrap(path).await;
    let mut reader = role(&options, "parity_test_app").await;
    let archive = path.join("archive");
    let mut fixture = specimen(&issuer);
    let groups = [
        ("etf", 200),
        ("fund", 260),
        ("closed", 120),
        ("trust", 40),
        ("debt", 380),
    ];
    let mut number = 1000;
    for (group, count) in groups {
        for i in 0..count {
            let security = match group {
                "trust" => trust(number, if i % 2 == 0 { "reit" } else { "invit" }),
                "debt" => debt(
                    number,
                    "corporate_bond",
                    "fixture-corporate",
                    Some("2031-04-10"),
                    if i % 2 == 0 { "fixed" } else { "floating" },
                ),
                _ => {
                    let key = format!("{group}-{number}");
                    fixture["schemes"].as_array_mut().unwrap().push(scheme(
                        &key,
                        &key,
                        if group == "etf" { "etf" } else { "mutual_fund" },
                        if group == "closed" { "closed" } else { "open" },
                    ));
                    if group == "fund" {
                        fixture["codes"].as_array_mut().unwrap().push(json!({
                            "isin":isin(number),"variant":"growth","code":number.to_string()
                        }));
                    }
                    unit(number, &key, "regular", "growth")
                }
            };
            fixture["securities"].as_array_mut().unwrap().push(security);
            if matches!(group, "etf" | "closed" | "trust") {
                fixture["listings"].as_array_mut().unwrap().push(listing(
                    number,
                    "FIXTURE-XA",
                    &format!("FIX-{number}"),
                ));
            }
            number += 1;
        }
    }
    let before = storage(&mut admin).await;
    let wal_before = wal_position(&mut admin).await;
    let first = submit(&mut writer, path, "initial.json", &fixture).await;
    assert_eq!(first.new_instruments, 1016);
    let initial = storage(&mut admin).await;
    let wal_initial = wal_position(&mut admin).await;
    let replay = publish(&mut writer, &path.join("initial.json"), &archive)
        .await
        .unwrap();
    assert_eq!(replay.outcome, "replayed");
    let wal_replayed = wal_position(&mut admin).await;
    fixture["revision"] = json!("unchanged");
    fixture["effective_at"] = json!("2026-08-02T00:00:00Z");
    let unchanged = submit(&mut writer, path, "unchanged.json", &fixture).await;
    let unchanged_storage = storage(&mut admin).await;
    let wal_unchanged = wal_position(&mut admin).await;
    let mut amendment = batch("amend", 3);
    let amended_bonds = fixture["securities"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["product"]["class"] == "corporate_bond")
        .skip(1)
        .take(100)
        .map(|row| {
            let mut row = row.clone();
            row["product"]["terms"]["maturity_date"] = json!("2032-04-10");
            row
        })
        .collect::<Vec<_>>();
    amendment["securities"] = json!(amended_bonds);
    let amended = artifact(path, "amendment.json", &amendment);
    let key = isin(109);
    let writer_active = std::cell::Cell::new(false);
    let _ = scheduled_reader(&mut reader, &key, 5, &writer_active).await;
    let writing = async {
        tokio::time::sleep(std::time::Duration::from_millis(35)).await;
        writer_active.set(true);
        let result = publish(&mut writer, &amended, &archive).await.unwrap();
        writer_active.set(false);
        result
    };
    let (incremental, concurrent) = tokio::join!(
        writing,
        scheduled_reader(&mut reader, &key, 200, &writer_active)
    );
    assert_eq!(incremental.outcome, "published", "{incremental:?}");
    let wal_incremental = wal_position(&mut admin).await;
    let mut current = Vec::new();
    let mut historical = Vec::new();
    let effective: chrono::DateTime<chrono::Utc> = "2026-08-25T00:00:00Z".parse().unwrap();
    let recorded: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    for _ in 0..200 {
        let sent = Instant::now();
        sqlx::query_scalar::<_, uuid::Uuid>(CURRENT_QUERY)
            .bind(&key)
            .bind(effective)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        current.push(sent.elapsed().as_secs_f64() * 1000.0);
        let sent = Instant::now();
        sqlx::query_scalar::<_, uuid::Uuid>(HISTORICAL_QUERY)
            .bind(&key)
            .bind(effective)
            .bind(recorded)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        historical.push(sent.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "INVESTMENT {}",
        json!({"groups":groups,"initial":first,"exact_replay":replay,
        "unchanged":unchanged,"incremental":incremental,"concurrent":concurrent,"current_after_dispatch_ms":distribution(current),
        "historical_after_dispatch_ms":distribution(historical),"table_index_bytes":{
            "initial_delta":initial-before,"unchanged_delta":unchanged_storage-initial,
            "incremental_delta":storage(&mut admin).await-unchanged_storage},"wal_bytes":{
                "initial":wal_initial-wal_before,"exact_replay":wal_replayed-wal_initial,
                "unchanged":wal_unchanged-wal_replayed,"incremental":wal_incremental-wal_unchanged}})
    );
    sqlx::raw_sql(
        "ANALYZE instrument.identifier_assignment; ANALYZE instrument.debt_terms;
        ANALYZE instrument.issued_security; ANALYZE instrument.scheme_profile;",
    )
    .execute(&mut admin)
    .await
    .unwrap();
    let plan: Vec<String> =
        sqlx::query_scalar(&format!("EXPLAIN (ANALYZE,BUFFERS) {HISTORICAL_QUERY}"))
            .bind(&key)
            .bind(effective)
            .bind(recorded)
            .fetch_all(&mut reader)
            .await
            .unwrap();
    println!("HISTORICAL PLAN\n{}", plan.join("\n"));
    let plan: Vec<String> =
        sqlx::query_scalar(&format!("EXPLAIN (ANALYZE,BUFFERS) {CURRENT_QUERY}"))
            .bind(&key)
            .bind(effective)
            .fetch_all(&mut reader)
            .await
            .unwrap();
    println!("CURRENT PLAN\n{}", plan.join("\n"));
    for (name,sql) in [
        ("MATURITY", "SELECT instrument_id FROM instrument.debt_terms
         WHERE upper_inf(recorded_during) AND effective_during @> '2026-08-25Z'::timestamptz
         AND maturity_date BETWEEN '2032-04-01' AND '2032-04-30' LIMIT 50"),
        ("ISSUER", "SELECT instrument_id FROM instrument.issued_security WHERE kind='fixed_income'
         AND issuer_id=md5('fixture-sovereign')::uuid LIMIT 50"),
        ("ETF", "SELECT scheme_id FROM instrument.scheme_profile WHERE vehicle='etf'
         AND upper_inf(recorded_during) AND effective_during @> '2026-08-25Z'::timestamptz LIMIT 50"),
    ] {
        let plan: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN (ANALYZE,BUFFERS) {sql}"))
            .fetch_all(&mut reader).await.unwrap();
        println!("{name} PLAN\n{}",plan.join("\n"));
    }

    for (index, group) in ["etf", "fund", "closed"].into_iter().enumerate() {
        let revision = format!("{group}-delta");
        let prefix = format!("{group}-");
        let mut increment = batch(&revision, 4 + index as u8);
        let updates: Vec<_> = fixture["schemes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["key"].as_str().unwrap().starts_with(&prefix))
            .take(50)
            .map(|row| {
                let mut row = row.clone();
                row["name"] = json!(format!(
                    "Synthetic amended {}",
                    row["key"].as_str().unwrap()
                ));
                row
            })
            .collect();
        increment["schemes"] = json!(updates);
        let receipt = submit(&mut writer, path, &format!("{revision}.json"), &increment).await;
        assert_eq!(receipt.amended_facts, 50);
        println!(
            "INVESTMENT_GROUP {group} {}",
            serde_json::to_string(&receipt).unwrap()
        );
    }
    let mut trust_delta = batch("trust-delta", 7);
    let trust_isins = (1580..1620)
        .map(isin)
        .collect::<std::collections::HashSet<_>>();
    let trust_listings: Vec<_> = fixture["listings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| trust_isins.contains(row["isin"].as_str().unwrap()))
        .map(|row| {
            let mut row = row.clone();
            row["symbol"] = json!(format!("{}-R", row["symbol"].as_str().unwrap()));
            row
        })
        .collect();
    trust_delta["listings"] = json!(trust_listings);
    let receipt = submit(&mut writer, path, "trust-delta.json", &trust_delta).await;
    assert_eq!(receipt.amended_facts, 40);
    println!(
        "INVESTMENT_GROUP trusts {}",
        serde_json::to_string(&receipt).unwrap()
    );
    let mut preference_only = batch("preference-delta", 8);
    let mut preference = fixture["securities"][16].clone();
    preference["product"]["convertible"] = json!(true);
    preference["product"]["conversion_date"] = json!("2030-04-10");
    preference_only["securities"] = json!([preference]);
    let receipt = submit(&mut writer, path, "preference-delta.json", &preference_only).await;
    assert_eq!(receipt.amended_facts, 1);
    println!(
        "INVESTMENT_GROUP preference {}",
        serde_json::to_string(&receipt).unwrap()
    );
}
