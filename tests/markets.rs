#[allow(
    dead_code,
    reason = "shared equity fixture also serves its own test target"
)]
mod support;

use std::{io::Write, path::Path, str::FromStr};

use parity_db::{
    catalog::is_isolated_test,
    reference::{
        fixture,
        markets::Market,
        markets_audit::audit_mcx_list,
        publication::{Receipt, publish_market_fixture},
        queries::LISTED_TERMS_AT,
    },
};
use serde_json::{Value, json};
use sqlx::{PgConnection, migrate::Migrator, postgres::PgConnectOptions, types::BigDecimal};
use support::{check, role, write};
use uuid::Uuid;

const HEADER: &str = "Instrument,Symbol,product Month,Option Type,Strike Price,Start Date,End Date,Tender/Staggered StartDate,Tender/Staggered EndDate\n";

#[test]
fn public_mcx_export_audit_distinguishes_observation_keys_and_segment() {
    let dir = tempfile::tempdir().unwrap();
    let data = format!(
        "{HEADER}{}",
        concat!(
            "OPTFUT,SYNTH,Sept-2027,CE,123.00,01 Sept 2026,12 Sept 2027,10 Sept 2027,12 Sept 2027\n",
            "OPTFUT,SYNTH,Sept-2027,CE,123,01 Sept 2026,11 Aug 2027,10 Aug 2027,11 Aug 2027\n",
            "OPTFUT,SYNTH,Sept-2027,CE,123,01 Sept 2026,11 Aug 2027,10 Aug 2027,11 Aug 2027\n",
            "OPTFUT,SYNTH,Sept-2027,CE,123.0,02 Sept 2026,11 Aug 2027,10 Aug 2027,11 Aug 2027\n",
            "FUTCUR,UNKNOWN,Sept-2027,-,0,01 Sept 2026,11 Aug 2027,-,-\n",
        )
    );
    let file = write(dir.path(), "list.csv", &data);
    let result = audit_mcx_list(&file).unwrap();
    assert_eq!(
        (
            result.records,
            result.valid_rows,
            result.distinct_observation_keys,
            result.duplicate_rows
        ),
        (5, 4, 2, 1)
    );
    assert_eq!(result.findings.len(), 3);
    write(dir.path(), "ContractAvailableForTrading_X.csv", &data);
    write(dir.path(), "ContractAvailableForTrading_X (1).csv", &data);
    let inventory = serde_json::to_value(
        parity_db::reference::markets_audit::inventory_mcx(dir.path()).unwrap(),
    )
    .unwrap();
    assert_eq!(inventory.as_array().unwrap().len(), 2);
    assert!(!inventory[1]["matching_artifact"].is_null());
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(data.as_bytes()).unwrap();
    let mut compressed = gzip.finish().unwrap();
    let file = write(dir.path(), "source.dat", &compressed);
    assert_eq!(audit_mcx_list(&file).unwrap().records, 5);
    compressed.pop();
    std::fs::write(&file, compressed).unwrap();
    assert!(audit_mcx_list(&file).is_err());
    let file = write(
        dir.path(),
        "simulated-com.csv",
        "FinInstrmId,UndrlygFinInstrmId,FinInstrmNm,TckrSymb\n42,123,FUTIDX,TEST\n",
    );
    assert!(audit_mcx_list(&file).is_err());
    let file = write(
        dir.path(),
        "headerless.csv",
        "\nOPTIDX,SYNTH,Dec-2026,PE,1.00,01 Dec 2026,02 Dec 2026,-,-\n",
    );
    assert!(!audit_mcx_list(&file).unwrap().header_present);
    let file = write(dir.path(), "malformed.csv", format!("{HEADER}\"unexpected"));
    assert!(audit_mcx_list(&file).is_err());
}

fn market_terms(
    product: &str,
    unit: &str,
    size: &str,
    quote_unit: &str,
    quote_size: &str,
) -> Value {
    json!({"product":product,"denomination_currency":"INR","quote_currency":"INR","settlement_currency":"INR",
        "quotation_kind":"currency_per_unit","trading_unit":unit,"trading_quantity":size,
        "quotation_unit":quote_unit,"quotation_quantity":quote_size,"settlement_ref":"synthetic-settlement-v1"})
}

fn contract(key: &str, underlying: &str, terms: Value) -> Value {
    json!({"type":"contract","key":key,"series_key":key,"underlying":underlying,"kind":"future",
        "original_expiry_date":"2027-03-31","expiry_date":"2027-03-31","last_trade_at":"2027-03-31T11:30:00Z",
        "lot_size":"1","multiplier":"1","price_tick":"0.0025","price_scale":4,
        "quantity_step":"1","quantity_scale":0,"quantity_freeze":"1000","settlement_method":"cash",
        "status":"active","exchange_token":format!("exchange-{key}"),"provider_token":format!("provider-{key}"),
        "symbol":format!("symbol-{key}"),"market_terms":terms})
}

fn as_option(mut contract: Value, method: &str, outcome: &str) -> Value {
    contract["kind"] = json!("option");
    contract["strike"] = json!("14000.1250");
    contract["original_strike"] = json!("14000.1250");
    contract["option_right"] = json!("call");
    contract["exercise_style"] = json!("european");
    contract["original_expiry_date"] = json!("2027-03-30");
    contract["expiry_date"] = json!("2027-03-30");
    contract["last_trade_at"] = json!("2027-03-30T11:30:00Z");
    contract["settlement_method"] = json!(method);
    contract["market_terms"]["exercise_outcome"] = json!(outcome);
    contract
}

fn physical(mut contract: Value, complete: bool) -> Value {
    contract["settlement_method"] = json!("physical");
    if complete {
        let t = &mut contract["market_terms"];
        t["delivery_unit"] = json!("kg");
        t["delivery_quantity"] = json!("1");
        t["delivery_grade"] = json!("grade-995");
        t["delivery_location"] = json!("fixture-vault");
        t["quality_ref"] = json!("fixture-quality-spec");
        t["delivery_from"] = json!("2027-04-01");
        t["delivery_through"] = json!("2027-04-03");
        t["tender_from"] = json!("2027-03-28");
        t["tender_through"] = json!("2027-03-31");
    }
    contract
}

fn fx(
    key: &str,
    pair: &str,
    denom: &str,
    quote: &str,
    settlement: &str,
    size: &str,
    per: &str,
) -> Value {
    let mut terms = market_terms(key, "currency-unit", size, "currency-unit", per);
    terms["denomination_currency"] = json!(denom);
    terms["quote_currency"] = json!(quote);
    terms["settlement_currency"] = json!(settlement);
    contract(key, pair, terms)
}

fn index(key: &str, option: bool) -> Value {
    let mut terms = market_terms("bull-index", "index-point", "50", "index-point", "1");
    terms["quotation_kind"] = json!("index_points");
    let row = contract(key, "index:fixture-bull-index", terms);
    if option {
        as_option(row, "cash", "cash")
    } else {
        row
    }
}

fn rate(key: &str, product: &str, underlying: &str) -> Value {
    let mut terms = market_terms(product, "currency-unit", "200000", "currency-unit", "100");
    terms["quotation_kind"] = json!("percent_of_par");
    contract(key, underlying, terms)
}

fn artifact(
    path: &Path,
    name: &str,
    market: Market,
    revision: &str,
    day: u8,
    rows: &[Value],
) -> std::path::PathBuf {
    let manifest = json!({"type":"manifest","fixture":true,"format":"parity-reference-fixture-v1","market":market,
        "revision":revision,"effective_at":format!("2026-11-{day:02}T00:00:00Z")});
    let contents = std::iter::once(&manifest)
        .chain(rows)
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    write(path, name, contents)
}

#[test]
fn normalized_market_fixture_rejects_unknown_scope_and_bad_financial_values() {
    let dir = tempfile::tempdir().unwrap();
    let t = market_terms("gold", "kg", "1", "g", "10");
    let example = contract("gold", "asset:fixture-gold", t);
    let good = artifact(
        dir.path(),
        "good.jsonl",
        Market::McxCommodity,
        "first",
        1,
        std::slice::from_ref(&example),
    );
    assert_eq!(fixture::read(&good).unwrap().unique(), 1);
    let wrong = artifact(
        dir.path(),
        "wrong.jsonl",
        Market::NseRates,
        "first",
        1,
        std::slice::from_ref(&example),
    );
    assert!(fixture::read(&wrong).is_err());
    for number in [
        "NaN",
        "Infinity",
        "1e5",
        "-1",
        "0",
        "100000000000000000000",
        "0.0000000000000000001",
    ] {
        let mut row = example.clone();
        row["market_terms"]["quotation_quantity"] = json!(number);
        let invalid = artifact(
            dir.path(),
            "invalid.jsonl",
            Market::McxCommodity,
            "first",
            1,
            &[row],
        );
        assert!(fixture::read(&invalid).is_err(), "{number}");
    }
    let mut maximum = example;
    maximum["market_terms"]["trading_quantity"] = json!("99999999999999999999.999999999999999999");
    let file = artifact(
        dir.path(),
        "maximum.jsonl",
        Market::McxCommodity,
        "first",
        1,
        &[maximum],
    );
    assert!(fixture::read(&file).is_ok());
}

async fn bootstrap() -> (PgConnectOptions, PgConnection, PgConnection) {
    let options = PgConnectOptions::from_str(
        &std::env::var("PARITY_MARKETS_TEST_DATABASE_URL").expect("isolated launcher"),
    )
    .unwrap();
    assert!(is_isolated_test(&options));
    assert_eq!(options.get_username(), "parity_test_admin");
    let mut admin = role(&options, "parity_test_admin").await;
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut admin)
        .await
        .unwrap();
    let migrations = Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap();
    migrations.run_direct(&mut admin).await.unwrap();
    migrations.run_direct(&mut admin).await.unwrap();
    check(&mut admin,"fresh Phase 1F SQLx migrations and precisely 52 domain tables","
       SELECT (SELECT count(*)=13 FROM public._sqlx_migrations WHERE success AND version<=13)
          AND (SELECT count(*)=52 FROM information_schema.tables WHERE table_schema IN ('instrument','reference','source','ops'))").await;
    for sql in [
        include_str!("sql/import_registry.sql"),
        include_str!("sql/reference_registry.sql"),
        include_str!("sql/markets_registry.sql"),
    ] {
        sqlx::raw_sql(sql).execute(&mut admin).await.unwrap();
    }
    let writer = role(&options, "parity_test_ingest").await;
    (options, admin, writer)
}

async fn version(db: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(db)
        .await
        .unwrap()
}

async fn publish(db: &mut PgConnection, path: &Path, market: Market) -> Receipt {
    let receipt = publish_market_fixture(db, path, &path.parent().unwrap().join("archive"), market)
        .await
        .unwrap();
    assert_eq!(receipt.outcome, "published", "{receipt:?}");
    receipt
}

#[tokio::test]
#[ignore = "uses the fresh isolated PostgreSQL launcher"]
async fn listed_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let archive = path.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let (options, mut admin, mut writer) = bootstrap().await;
    let mut reader = role(&options, "parity_test_app").await;
    let mut contender = role(&options, "parity_test_ingest").await;
    let mcx = Market::McxCommodity;
    let gold = physical(
        contract(
            "gold",
            "asset:fixture-gold",
            market_terms("gold", "kg", "1", "g", "10"),
        ),
        true,
    );
    let mut commodities = vec![gold.clone()];
    for (product, quantity) in [
        ("gold-mini", "100"),
        ("gold-ten", "10"),
        ("gold-guinea", "8"),
        ("gold-petal", "1"),
    ] {
        commodities.push(physical(
            contract(
                product,
                "asset:fixture-gold",
                market_terms(product, "g", quantity, "g", "1"),
            ),
            false,
        ));
    }
    for (product, size) in [("crude", "100"), ("crude-mini", "10")] {
        commodities.push(contract(
            product,
            "asset:fixture-wti",
            market_terms(product, "bbl", size, "bbl", "1"),
        ));
    }
    commodities.push(as_option(
        contract(
            "early-sort-option",
            "future:gold",
            market_terms("gold", "kg", "1", "g", "10"),
        ),
        "other",
        "future_position",
    ));
    commodities.extend([index("bull-fut", false), index("bull-opt", true)]);
    let file = artifact(path, "first.jsonl", mcx, "first", 1, &commodities);
    let (a, b) = tokio::join!(
        publish_market_fixture(&mut writer, &file, &archive, mcx),
        publish_market_fixture(&mut contender, &file, &archive, mcx)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(
        (a.outcome == "published" && b.outcome == "replayed")
            || (a.outcome == "replayed" && b.outcome == "published"),
        "{a:?} {b:?}"
    );
    assert_eq!(a.version, b.version);
    check(&mut reader,"distinct gold and crude products reuse their shared economic underlyings","
        SELECT (SELECT count(*)=5 AND count(DISTINCT d.product_id)=5 AND count(DISTINCT d.underlying_id)=1
            FROM instrument.derivative_contract d WHERE d.kind='future' AND d.underlying_id=md5('fixture-gold')::uuid)
        AND (SELECT array_agg(t.trading_quantity::numeric ORDER BY t.trading_quantity)=ARRAY[10,100]::numeric[]
            FROM instrument.derivative_contract d JOIN instrument.listed_derivative_terms t ON t.contract_id=d.instrument_id
            WHERE d.underlying_id=md5('fixture-wti')::uuid)").await;
    check(&mut reader,"option uses the exact future, while BULLDEX-shaped options use a benchmark","
        SELECT EXISTS (SELECT FROM instrument.derivative_contract o JOIN instrument.derivative_contract f ON f.instrument_id=o.underlying_id
          JOIN instrument.listed_derivative_terms t ON t.contract_id=o.instrument_id
          WHERE o.continuity_key='early-sort-option' AND f.continuity_key='gold' AND t.exercise_outcome='future_position')
        AND EXISTS(SELECT FROM instrument.derivative_contract WHERE continuity_key='bull-opt' AND underlying_kind='benchmark')").await;

    let effective: chrono::DateTime<chrono::Utc> = "2026-11-01T00:00:00Z".parse().unwrap();
    let recorded: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    for (key, expected) in [("gold", true), ("gold-mini", false), ("crude", true)] {
        let id: Uuid = sqlx::query_scalar(
            "SELECT instrument_id FROM instrument.derivative_contract WHERE continuity_key=$1",
        )
        .bind(key)
        .fetch_one(&mut reader)
        .await
        .unwrap();
        let result = sqlx::query(LISTED_TERMS_AT)
            .bind(id)
            .bind(effective)
            .bind(recorded)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        use sqlx::Row;
        assert_eq!(result.get::<bool, _>("specification_complete"), expected);
        if key == "gold" {
            let num: BigDecimal = result.get("quote_units_numerator");
            let den: BigDecimal = result.get("quote_units_denominator");
            assert_eq!(num, den * 100);
        }
    }
    let mut nse_gold = gold.clone();
    nse_gold["market_terms"]["trading_quantity"] = json!("0.001000000000000001");
    let nse = artifact(
        path,
        "nse.jsonl",
        Market::NseCommodity,
        "first",
        1,
        &[
            nse_gold,
            contract(
                "power",
                "asset:fixture-power",
                market_terms("power", "mwh", "50", "mwh", "1"),
            ),
        ],
    );
    publish(&mut writer, &nse, Market::NseCommodity).await;
    let currencies = [
        fx("usd-inr", "fx:USD:INR", "USD", "INR", "INR", "1000", "1"),
        fx(
            "jpy-inr",
            "fx:JPY:INR",
            "JPY",
            "INR",
            "INR",
            "100000",
            "100",
        ),
        as_option(
            fx("usd-jpy", "fx:USD:JPY", "USD", "JPY", "INR", "1000", "1"),
            "cash",
            "cash",
        ),
        fx("inr-usd", "fx:INR:USD", "INR", "USD", "INR", "10", "1"),
    ];
    let file = artifact(
        path,
        "fx.jsonl",
        Market::NseCurrency,
        "first",
        1,
        &currencies,
    );
    publish(&mut writer, &file, Market::NseCurrency).await;
    let file = artifact(
        path,
        "rates.jsonl",
        Market::NseRates,
        "first",
        1,
        &[
            rate("government", "government", "debt:XS0000000017"),
            as_option(
                rate("government-option", "government", "debt:XS0000000017"),
                "cash",
                "cash",
            ),
            rate("rates-index", "rates-index", "index:fixture-debt-index"),
        ],
    );
    publish(&mut writer, &file, Market::NseRates).await;
    check(&mut reader,"currency orientation, non-unit quote, distinct settlement and verified government ISIN","
        SELECT (SELECT count(DISTINCT underlying_id)=2 FROM instrument.derivative_contract WHERE continuity_key IN ('usd-inr','inr-usd'))
        AND EXISTS(SELECT FROM instrument.listed_derivative_terms t JOIN instrument.derivative_contract d ON d.instrument_id=t.contract_id
        JOIN instrument.contract_specification s ON s.contract_id=d.instrument_id JOIN instrument.listing_terms l ON l.listing_id=d.listing_id
        WHERE d.continuity_key='usd-jpy' AND t.denomination_currency_id=md5('USD')::uuid
          AND l.quote_currency_id=md5('JPY')::uuid AND s.settlement_currency_id=md5('INR')::uuid)
        AND EXISTS(SELECT FROM instrument.listed_derivative_terms WHERE quotation_quantity=100 AND trading_quantity=100000)
        AND EXISTS(SELECT FROM instrument.derivative_contract d WHERE d.continuity_key='government' AND d.underlying_id=md5('fixture-gsec')::uuid)
        AND (SELECT count(*)=2 AND count(DISTINCT segment_id)=2 FROM instrument.derivative_contract WHERE continuity_key='gold')
        AND (SELECT count(*)=1 FROM instrument.listed_derivative_terms WHERE trading_quantity=0.001000000000000001)").await;

    let unchanged = artifact(path, "unchanged.jsonl", mcx, "unchanged", 2, &commodities);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM instrument.listed_derivative_terms")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    assert_eq!(publish(&mut writer, &unchanged, mcx).await.new_contracts, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM instrument.listed_derivative_terms")
            .fetch_one(&mut reader)
            .await
            .unwrap(),
        count
    );
    let mut gold_change = gold.clone();
    gold_change["market_terms"]["delivery_location"] = json!("fixture-vault-new");
    gold_change["price_tick"] = json!("0.0050");
    gold_change["expiry_date"] = json!("2027-04-01");
    gold_change["last_trade_at"] = json!("2027-04-01T11:30:00Z");
    gold_change["exchange_token"] = json!("exchange-new-gold");
    let mut replacement = contract(
        "gold-next",
        "asset:fixture-gold",
        market_terms("gold", "kg", "1", "g", "10"),
    );
    replacement["original_expiry_date"] = json!("2027-06-30");
    replacement["expiry_date"] = json!("2027-06-30");
    replacement["last_trade_at"] = json!("2027-06-30T11:30:00Z");
    replacement["exchange_token"] = json!("exchange-gold");
    let delta = artifact(
        path,
        "delta.jsonl",
        mcx,
        "amended",
        10,
        &[gold_change.clone(), replacement],
    );
    publish(&mut writer, &delta, mcx).await;
    check(&mut reader,"future-effective delivery terms, expiry amendments and historic token reuse","
        SELECT (SELECT count(DISTINCT instrument_id)=2 FROM instrument.identifier_assignment
                   WHERE value='exchange-gold' AND scope_key=md5('fixture-mcx-commodity')::uuid
                     AND upper_inf(recorded_during))
        AND EXISTS(SELECT FROM instrument.listed_derivative_terms WHERE delivery_location='fixture-vault'
              AND effective_during @> '2026-11-09T00:00:00Z'::timestamptz AND upper_inf(recorded_during))
        AND EXISTS(SELECT FROM instrument.listed_derivative_terms WHERE delivery_location='fixture-vault-new'
              AND effective_during @> '2026-11-10T00:00:00Z'::timestamptz AND upper_inf(recorded_during))
        AND EXISTS(SELECT FROM instrument.derivative_contract d JOIN instrument.contract_specification s ON s.contract_id=d.instrument_id
             WHERE d.continuity_key='gold' AND d.original_expiry_date='2027-03-31' AND s.expiry_date='2027-04-01')").await;

    let before = version(&mut reader).await;
    let mut shorten = gold_change.clone();
    shorten["expiry_date"] = json!("2027-03-29");
    shorten["last_trade_at"] = json!("2027-03-29T11:30:00Z");
    let file = artifact(path, "shorten.jsonl", mcx, "shorten", 11, &[shorten]);
    let receipt = publish_market_fixture(&mut writer, &file, &archive, mcx)
        .await
        .unwrap();
    assert!(
        receipt
            .error
            .as_deref()
            .is_some_and(|error| error.contains("attached option"))
    );
    let mut bad = gold_change.clone();
    bad["market_terms"]["quotation_unit"] = json!("mwh");
    let file = artifact(path, "bad.jsonl", mcx, "bad", 11, &[bad]);
    let receipt = publish_market_fixture(&mut writer, &file, &archive, mcx)
        .await
        .unwrap();
    assert!(
        receipt
            .error
            .as_deref()
            .is_some_and(|s| s.contains("incompatible"))
    );
    let mut wrong = as_option(
        contract(
            "wrong",
            "future:crude",
            market_terms("gold", "kg", "1", "g", "10"),
        ),
        "other",
        "future_position",
    );
    let file = artifact(path, "wrong.jsonl", mcx, "wrong", 11, &[wrong.clone()]);
    assert!(
        publish_market_fixture(&mut writer, &file, &archive, mcx)
            .await
            .unwrap()
            .error
            .is_some()
    );
    wrong["underlying"] = json!("future:gold");
    wrong["exchange_token"] = json!("exchange-new-gold");
    let file = artifact(path, "conflict.jsonl", mcx, "conflict", 11, &[wrong]);
    assert!(
        publish_market_fixture(&mut writer, &file, &archive, mcx)
            .await
            .unwrap()
            .error
            .is_some()
    );
    let file = artifact(
        path,
        "unresolved.jsonl",
        Market::NseRates,
        "unresolved",
        11,
        &[rate("unresolved", "government", "debt:XS0000000025")],
    );
    assert!(
        publish_market_fixture(&mut writer, &file, &archive, Market::NseRates)
            .await
            .unwrap()
            .error
            .is_some()
    );
    assert_eq!(version(&mut reader).await, before);
    check(&mut admin,"conflicts preserve catalog and checkpoint and retain distinct rejection diagnostics","
      SELECT NOT EXISTS(SELECT FROM instrument.derivative_contract WHERE continuity_key IN ('wrong','unresolved'))
      AND (SELECT count(*)=5 FROM ops.rejected_record WHERE reason_code='reference-conflict')
      AND EXISTS(SELECT FROM ops.checkpoint c JOIN ops.ingestion_run r ON c.last_run_id=r.id
           JOIN source.artifact a ON r.artifact_id=a.id WHERE a.source_revision='amended')").await;
    assert!(
        sqlx::query("UPDATE instrument.listed_derivative_terms SET quotation_quantity=1")
            .execute(&mut writer)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM instrument.derivative_product")
            .execute(&mut writer)
            .await
            .is_err()
    );
    assert!(
        publish_market_fixture(&mut reader, &file, &archive, Market::NseRates)
            .await
            .is_err()
    );
    check(
        &mut reader,
        "active chain excludes expired dates without fabricating lifecycle assertions",
        "
        SELECT EXISTS(SELECT FROM instrument.lifecycle WHERE status='active')
        AND NOT EXISTS(SELECT FROM instrument.lifecycle WHERE status='expired')",
    )
    .await;
    let gold_asset: Uuid = sqlx::query_scalar("SELECT md5('fixture-gold')::uuid")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    let after_expiry: chrono::DateTime<chrono::Utc> = "2027-07-01T00:00:00Z".parse().unwrap();
    let chain: Vec<Uuid> = sqlx::query_scalar(parity_db::reference::queries::ACTIVE_CHAIN)
        .bind(gold_asset)
        .bind(after_expiry)
        .bind(None::<chrono::NaiveDate>)
        .bind(None::<String>)
        .fetch_all(&mut reader)
        .await
        .unwrap();
    assert!(chain.is_empty());

    sqlx::raw_sql(
        "
        CREATE FUNCTION instrument.wait_for_market_fault() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN PERFORM pg_advisory_xact_lock(37461); RETURN NEW; END $$;
        CREATE TRIGGER test_market_fault BEFORE INSERT ON instrument.listed_derivative_terms
        FOR EACH ROW WHEN (NEW.settlement_ref='interrupt-fixture')
        EXECUTE FUNCTION instrument.wait_for_market_fault();",
    )
    .execute(&mut admin)
    .await
    .unwrap();
    let mut blocker = role(&options, "parity_test_admin").await;
    sqlx::query("SELECT pg_advisory_lock(37461)")
        .execute(&mut blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut contender)
        .await
        .unwrap();
    let mut interrupted = gold_change.clone();
    interrupted["market_terms"]["settlement_ref"] = json!("interrupt-fixture");
    let crash = artifact(path, "crash.jsonl", mcx, "interrupted", 12, &[interrupted]);
    let terminate = async {
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            loop {
                let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=$1 AND wait_event='advisory')")
                      .bind(pid).fetch_one(&mut blocker).await.unwrap();
                if blocked {break;}
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!(version(&mut reader).await, before);
        let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1,5000)")
            .bind(pid)
            .fetch_one(&mut blocker)
            .await
            .unwrap();
        assert!(killed);
    };
    let (result, ()) = tokio::join!(
        publish_market_fixture(&mut contender, &crash, &archive, mcx),
        terminate
    );
    assert!(result.is_err());
    assert_eq!(version(&mut reader).await, before);
    sqlx::query("DROP TRIGGER test_market_fault ON instrument.listed_derivative_terms")
        .execute(&mut admin)
        .await
        .unwrap();
    let retry = publish(&mut writer, &crash, mcx).await;
    check(&mut admin,"interrupted writer retry reuses one artifact and advances the catalog once","
        SELECT (SELECT count(*)=1 FROM source.artifact WHERE source_revision='interrupted')
           AND EXISTS (SELECT FROM instrument.listed_derivative_terms WHERE settlement_ref='interrupt-fixture')").await;
    assert_eq!(version(&mut reader).await, before + 1);
    let raw = std::fs::read_to_string(&crash).unwrap();
    let (manifest, row) = raw.split_once('\n').unwrap();
    let mut manifest: Value = serde_json::from_str(manifest).unwrap();
    let mut row: Value = serde_json::from_str(row).unwrap();
    manifest["corrects"] = json!(retry.sha256);
    row["market_terms"]["settlement_ref"] = json!("corrected-terms-v2");
    let corrected = write(path, "corrected.jsonl", format!("{manifest}\n{row}"));
    publish(&mut writer, &corrected, mcx).await;
    check(&mut reader,"same-effective correction preserves the recorded prior specification","
        SELECT EXISTS (SELECT FROM instrument.listed_derivative_terms WHERE settlement_ref='interrupt-fixture'
               AND NOT upper_inf(recorded_during))
           AND EXISTS (SELECT FROM instrument.listed_derivative_terms WHERE settlement_ref='corrected-terms-v2'
               AND upper_inf(recorded_during) AND lower(effective_during)='2026-11-12T00:00:00Z'::timestamptz)").await;
    sqlx::query("DELETE FROM source.dataset_permission WHERE dataset_id=md5('fixture-nse-currency')::uuid AND use_code='publish'")
        .execute(&mut admin).await.unwrap();
    let file = artifact(
        path,
        "denied.jsonl",
        Market::NseCurrency,
        "denied",
        11,
        &currencies,
    );
    assert!(
        publish_market_fixture(&mut writer, &file, &archive, Market::NseCurrency)
            .await
            .unwrap_err()
            .to_string()
            .contains("grants")
    );
}

fn distribution(mut samples: Vec<f64>) -> Value {
    samples.sort_by(f64::total_cmp);
    let percentile = |p| samples[(samples.len() * p as usize).div_ceil(100) - 1];
    json!({"samples":samples.len(),"p50":percentile(50),"p95":percentile(95),"p99":percentile(99)})
}

const POINT: &str =
    "SELECT contract_id FROM instrument.listed_derivative_terms WHERE contract_id=$1
    AND effective_during @> $2::timestamptz AND upper_inf(recorded_during)";

async fn sample_reader(
    db: &mut PgConnection,
    id: Uuid,
    effective: chrono::DateTime<chrono::Utc>,
    writing: &std::cell::Cell<bool>,
) -> Value {
    use tokio::time::{Duration, Instant, sleep_until};
    const SLOTS: usize = 200;
    const CADENCE: u64 = 20;
    let mut dispatch = Vec::new();
    let mut schedule = Vec::new();
    let mut complete = Vec::new();
    let mut writer_overlap = 0;
    let mut missed = 0;
    let mut slot = 0;
    let initial = Instant::now() + Duration::from_millis(15);
    while slot < SLOTS {
        let due = initial + Duration::from_millis(CADENCE * slot as u64);
        sleep_until(due).await;
        let sent = Instant::now();
        writer_overlap += usize::from(writing.get());
        let result: Uuid = sqlx::query_scalar(POINT)
            .bind(id)
            .bind(effective)
            .fetch_one(&mut *db)
            .await
            .unwrap();
        assert_eq!(result, id);
        let done = Instant::now();
        dispatch.push((done - sent).as_secs_f64() * 1000.0);
        schedule.push((sent - due).as_secs_f64() * 1000.0);
        complete.push((done - due).as_secs_f64() * 1000.0);
        slot += 1;
        while slot < SLOTS && initial + Duration::from_millis(CADENCE * slot as u64) < done {
            slot += 1;
            missed += 1;
        }
    }
    json!({"requested":SLOTS,"cadence_ms":CADENCE,"missed":missed,"overlap":writer_overlap,
        "dispatch_ms":distribution(dispatch),"delay_ms":distribution(schedule),"complete_ms":distribution(complete)})
}

#[tokio::test]
#[ignore = "uses the isolated release benchmark launcher"]
async fn listed_workload() {
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let archive = path.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let (options, mut admin, mut writer) = bootstrap().await;
    let mut reader = role(&options, "parity_test_app").await;
    let gold_market = Market::McxCommodity;
    let mut mcx = vec![contract(
        "bench-gold-reference",
        "asset:fixture-gold",
        market_terms("gold", "kg", "1", "g", "10"),
    )];
    for i in 0..240 {
        let key = format!("mcx-gold-option-{i:03}");
        let mut row = as_option(
            contract(
                &key,
                "future:bench-gold-reference",
                market_terms("gold", "kg", "1", "g", "10"),
            ),
            "other",
            "future_position",
        );
        row["strike"] = json!((120000 + i * 100).to_string());
        row["original_strike"] = row["strike"].clone();
        mcx.push(row);
    }
    let currency = (0..120)
        .map(|i| {
            let mut row = fx(
                "jpy-inr",
                "fx:JPY:INR",
                "JPY",
                "INR",
                "INR",
                "100000",
                "100",
            );
            let key = format!("fx-{i:03}");
            row["key"] = json!(key);
            row["series_key"] = json!(key);
            for alias in ["exchange_token", "provider_token", "symbol"] {
                row[alias] = json!(key);
            }
            row
        })
        .collect::<Vec<_>>();
    let nse = (0..80)
        .map(|i| {
            contract(
                &format!("power-{i:03}"),
                "asset:fixture-power",
                market_terms("power", "mwh", "50", "mwh", "1"),
            )
        })
        .collect::<Vec<_>>();
    let rates = (0..64)
        .map(|i| {
            let mut row = as_option(
                rate(&format!("rates-{i:03}"), "government", "debt:XS0000000017"),
                "cash",
                "cash",
            );
            row["strike"] = json!(format!("{}.{:02}", 98 + i / 4, (i % 4) * 25));
            row["original_strike"] = row["strike"].clone();
            row
        })
        .collect::<Vec<_>>();
    let mut indices = vec![index("bench-index-future", false)];
    indices.extend((0..100).map(|i| {
        let mut row = index(&format!("index-option-{i:03}"), true);
        row["strike"] = json!((22000 + 100 * i).to_string());
        row["original_strike"] = row["strike"].clone();
        row
    }));
    for (label, market, day, rows) in [
        ("mcx_commodity", gold_market, 1, &mcx),
        ("nse_commodity", Market::NseCommodity, 1, &nse),
        ("nse_currency", Market::NseCurrency, 1, &currency),
        ("nse_rates", Market::NseRates, 1, &rates),
        ("mcx_indices", gold_market, 3, &indices),
    ] {
        let file = artifact(path, &format!("{label}.jsonl"), market, label, day, rows);
        let initial = publish(&mut writer, &file, market).await;
        let replay = publish_market_fixture(&mut writer, &file, &archive, market)
            .await
            .unwrap();
        assert_eq!(replay.outcome, "replayed");
        let unchanged = artifact(
            path,
            &format!("{label}-unchanged.jsonl"),
            market,
            &format!("{label}-unchanged"),
            day + 1,
            rows,
        );
        let receipt = publish(&mut writer, &unchanged, market).await;
        assert_eq!(receipt.new_contracts, 0);
        println!(
            "MARKETS_GROUP {label} {}",
            json!({"unique":rows.len(),"initial":initial,"replay":replay,"unchanged":receipt})
        );
    }
    let amendments = mcx
        .iter()
        .skip(1)
        .take(100)
        .map(|r| {
            let mut row = r.clone();
            row["price_tick"] = json!("0.01");
            row["market_terms"]["settlement_ref"] = json!("synthetic-settlement-v2");
            row
        })
        .collect::<Vec<_>>();
    let file = artifact(
        path,
        "amendment.jsonl",
        gold_market,
        "amendment",
        5,
        &amendments,
    );
    let id:Uuid=sqlx::query_scalar("SELECT instrument_id FROM instrument.derivative_contract WHERE continuity_key='mcx-gold-option-001'")
        .fetch_one(&mut reader).await.unwrap();
    let effective: chrono::DateTime<chrono::Utc> = "2026-11-25T00:00:00Z".parse().unwrap();
    let recorded: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    let writing = std::cell::Cell::new(false);
    let write_delta = async {
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        writing.set(true);
        let result = publish(&mut writer, &file, gold_market).await;
        writing.set(false);
        result
    };
    let (delta, scheduled) = tokio::join!(
        write_delta,
        sample_reader(&mut reader, id, effective, &writing)
    );
    assert_eq!(delta.accepted, 100);
    let mut current = Vec::new();
    let mut historical = Vec::new();
    let mut chains = Vec::new();
    let underlier: Uuid = sqlx::query_scalar(
        "SELECT underlying_id FROM instrument.derivative_contract WHERE instrument_id=$1",
    )
    .bind(id)
    .fetch_one(&mut reader)
    .await
    .unwrap();
    let expiry: chrono::NaiveDate = "2027-03-30".parse().unwrap();
    for _ in 0..150 {
        let time = Instant::now();
        let _: Uuid = sqlx::query_scalar(POINT)
            .bind(id)
            .bind(effective)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        current.push(time.elapsed().as_secs_f64() * 1000.0);
        let time = Instant::now();
        sqlx::query(LISTED_TERMS_AT)
            .bind(id)
            .bind(effective)
            .bind(recorded)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        historical.push(time.elapsed().as_secs_f64() * 1000.0);
        let time = Instant::now();
        let matches: Vec<Uuid> = sqlx::query_scalar(parity_db::reference::queries::ACTIVE_CHAIN)
            .bind(underlier)
            .bind(effective)
            .bind(expiry)
            .bind("call")
            .fetch_all(&mut reader)
            .await
            .unwrap();
        assert_eq!(matches.len(), 240);
        chains.push(time.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "MARKETS_INCREMENTAL {}",
        json!({"write":delta,"scheduled":scheduled,"current":distribution(current),
        "historical":distribution(historical),"chain":distribution(chains)})
    );
    sqlx::raw_sql("ANALYZE instrument.derivative_contract; ANALYZE instrument.listed_derivative_terms;
          ANALYZE instrument.contract_specification; ANALYZE instrument.listing_terms; ANALYZE instrument.lifecycle;")
        .execute(&mut admin).await.unwrap();
    for (label, sql) in [
        ("CURRENT", POINT),
        ("HISTORICAL", LISTED_TERMS_AT),
        ("CHAIN", parity_db::reference::queries::ACTIVE_CHAIN),
    ] {
        let explain = format!("EXPLAIN (ANALYZE, BUFFERS) {sql}");
        let query = sqlx::query_scalar::<_, String>(&explain);
        let lines = match label {
            "CURRENT" => query
                .bind(id)
                .bind(effective)
                .fetch_all(&mut reader)
                .await
                .unwrap(),
            "HISTORICAL" => query
                .bind(id)
                .bind(effective)
                .bind(recorded)
                .fetch_all(&mut reader)
                .await
                .unwrap(),
            _ => query
                .bind(underlier)
                .bind(effective)
                .bind(expiry)
                .bind("call")
                .fetch_all(&mut reader)
                .await
                .unwrap(),
        };
        println!("{label} PLAN\n{}", lines.join("\n"));
    }
}
