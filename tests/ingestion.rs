use std::{path::Path, process::Command};

use parity_db::{
    catalog::{dry_run, prepare, publish},
    input::{Format, Source, valid_isin},
};
use sqlx::PgConnection;

mod acquisition;
mod benchmark;
mod crosswalk;
mod support;
mod synchronization;
use support::{CROSSWALK, HEADER, at, bootstrap, check, import, request, role, write};

const SME_HEADER_V2: &str =
    "SYMBOL,NAME_OF_COMPANY,SERIES,DATE_OF_LISTING,PAID_UP_VALUE,ISIN_NUMBER,FACE_VALUE,\n";

#[test]
fn verifies_sme_v2_with_its_own_dates_and_no_market_lot() {
    let dir = tempfile::tempdir().unwrap();
    let claims = write(dir.path(), "crosswalk.csv", CROSSWALK);
    let file = write(
        dir.path(),
        "sme.csv",
        format!(
            "{SME_HEADER_V2}SMEFIX,Synthetic SME,SM,02-Jan-24,0.012345678901234567,XS0000000017,0.012345678901234567,\n"
        ),
    );
    let report = dry_run(
        Source::Nse,
        Format::NseSmeListV2,
        "fixture",
        at(2),
        &file,
        &claims,
    )
    .unwrap();
    assert_eq!(report.outcome, "validated", "{:?}", report.rejected);
    assert_eq!(report.candidates, 1);
    assert!(
        dry_run(
            Source::Nse,
            Format::NseSmeListV1,
            "fixture",
            at(2),
            &file,
            &claims
        )
        .is_err()
    );
    let audit =
        parity_db::nse_audit::audit(Format::NseSmeListV2, &file, at(2).date_naive(), None).unwrap();
    let audit = serde_json::to_value(audit).unwrap();
    assert_eq!(audit["snapshot"]["missing_market_lot"], 1);
    assert_eq!(audit["snapshot"]["max_significant_decimal_places"], 18);
    assert_eq!(audit["snapshot"]["distinct_structural_symbols"], 1);
    assert_eq!(audit["snapshot"]["distinct_structural_listing_keys"], 1);
    assert_eq!(audit["verified_issuer_mappings"], 0);
}

#[test]
fn snapshot_audit_keeps_future_listings_and_rights_markers_out_of_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let file = write(
        dir.path(),
        "sme.csv",
        format!(
            "{SME_HEADER_V2}LATER,Synthetic SME,SM,03-Jan-24,10,XS0000000017,10,\nRIGHTS-RE1,Synthetic Rights,ST,01-Jan-24,10,XS0000000009,10,\nBADEND,Synthetic SME,ST,01-Jan-24,10,XS0000000025,10,unexpected\n,Synthetic SME,,01-Jan-24,10,,10,\nINVALID,Synthetic SME,SM,01-Jan-24,10,BADISIN,10,\n",
        ),
    );
    let result =
        parity_db::nse_audit::audit(Format::NseSmeListV2, &file, at(2).date_naive(), None).unwrap();
    assert_eq!(
        result
            .issues
            .iter()
            .map(|issue| issue.code)
            .collect::<Vec<_>>(),
        [
            "future-listing",
            "product-type-review",
            "unexpected-sme-field",
            "invalid-isin",
            "invalid-isin"
        ]
    );
    let payload = serde_json::to_value(result).unwrap();
    assert_eq!(payload["snapshot"]["valid_isin_rows"], 3);
    assert_eq!(payload["snapshot"]["missing_isin_rows"], 1);
    assert_eq!(payload["snapshot"]["invalid_nonempty_isin_rows"], 1);
    assert_eq!(payload["snapshot"]["missing_symbol_rows"], 1);
    assert_eq!(payload["snapshot"]["missing_series_rows"], 1);
    assert_eq!(payload["snapshot"]["observed_series"]["ST"], 2);
    assert_eq!(payload["rows_passing_source_checks"], 0);
}

#[test]
fn change_notices_only_corroborate_endpoints_and_keep_conflicts_separate() {
    let dir = tempfile::tempdir().unwrap();
    let equity = write(
        dir.path(),
        "equity.csv",
        include_str!("fixtures/synthetic-nse-equity.csv"),
    );
    let sme = write(
        dir.path(),
        "sme.csv",
        format!("{SME_HEADER_V2}SMEFIX,Synthetic SME,SM,02-Jan-24,10,XS0000000017,10,\n"),
    );
    let symbols = write(
        dir.path(),
        "symbols.csv",
        "NAME OF THE COMPANY,OLD SYMBOL,NEW SYMBOL,EFFECTIVE DATE\nSynthetic SME,PREV,SMEFIX,02-JAN-2024\nSynthetic SME,PREV,SMEFIX,02-JAN-2024\nSynthetic SME,SMEFIX,SMEFIX,02-JAN-2024\n,OLDSYMBOL,NEWSYMBOL,02-JAN-2024\n",
    );
    let compare = Some((equity.as_path(), sme.as_path()));
    let result = parity_db::nse_audit::audit(
        Format::NseSymbolChangesV1,
        &symbols,
        at(2).date_naive(),
        compare,
    )
    .unwrap();
    assert_eq!(result.issues[0].code, "missing-notice-field");
    let payload = serde_json::to_value(result).unwrap();
    assert_eq!(payload["duplicate_rows"], 1);
    assert_eq!(payload["history"]["no_op_rows"], 1);
    assert_eq!(payload["history"]["corroborated_endpoints"], 1);
    assert_eq!(payload["history"]["rows_without_historical_identity"], 1);
    assert_eq!(payload["verified_issuer_mappings"], 0);

    let names = write(
        dir.path(),
        "names.csv",
        "SYMBOL,OLD NAME OF THE COMPANY,NEW NAME OF THE COMPANY,EFFECTIVE DATE\nSMEFIX,One,Synthetic SME,02-JAN-2024\nSMEFIX,Two,Other Name,02-JAN-2024\n",
    );
    let result = parity_db::nse_audit::audit(
        Format::NseNameChangesV1,
        &names,
        at(2).date_naive(),
        compare,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap()["history"]["conflicting_rows"],
        2
    );
    assert!(
        dry_run(
            Source::Nse,
            Format::NseNameChangesV1,
            "fixture",
            at(2),
            &names,
            &sme
        )
        .unwrap_err()
        .to_string()
        .contains("audit-only")
    );
}

#[test]
fn nse_profile_parses_synthetic_cash_and_sme_files() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    for (format, name, rows) in [
        (Format::NseEquityListV1, "synthetic-nse-equity.csv", 3),
        (Format::NseSmeListV1, "synthetic-nse-sme.csv", 1),
    ] {
        let summary = dry_run(
            Source::Nse,
            format,
            "fixture",
            at(2),
            &fixture.join(name),
            &fixture.join("synthetic-crosswalk.csv"),
        )
        .unwrap();
        assert_eq!(summary.outcome, "validated", "{:?}", summary.rejected);
        assert_eq!(summary.source_rows, rows);
        assert_eq!(summary.candidates, rows);
    }
}

#[test]
fn structural_failures_abort_validation() {
    let directory = tempfile::tempdir().unwrap();
    let crosswalk = write(directory.path(), "crosswalk.csv", CROSSWALK);
    for (label, input) in [
        (
            "missing-column",
            b"symbol,series,isin,display_name\n000ABC,EQ,XS0000000009,A\n".as_slice(),
        ),
        (
            "extra-column",
            b"symbol,series,isin,display_name,status,extra\n000ABC,EQ,XS0000000009,A,active,O\n",
        ),
        (
            "invalid-utf8",
            b"symbol,series,isin,display_name,status\n000ABC,EQ,XS0000000009,\xff,active\n",
        ),
        (
            "unterminated-quote",
            b"symbol,series,isin,display_name,status\n000ABC,EQ,XS0000000009,\"Name,active",
        ),
        (
            "bare-quote",
            b"symbol,series,isin,display_name,status\n000ABC,EQ,XS0000000009,Na\"me,active\n",
        ),
        (
            "after-quote",
            b"symbol,series,isin,display_name,status\n000ABC,EQ,XS0000000009,\"A\"B,active\n",
        ),
        (
            "unequal-record",
            b"symbol,series,isin,display_name,status\n000ABC,EQ,XS0000000009,A\n",
        ),
    ] {
        let file = write(directory.path(), "source.csv", input);
        let result = dry_run(
            Source::FixtureNse,
            Format::FixtureEquityV1,
            "fixture",
            at(2),
            &file,
            &crosswalk,
        );
        assert!(result.is_err(), "{label}: {result:?}");
    }
    let file = write(
        directory.path(),
        "source.csv",
        format!("{HEADER}000ABC,EQ,XS0000000009,A,active\n"),
    );
    assert!(
        dry_run(
            Source::Bse,
            Format::VerifiedEquityEventsV1,
            "fixture",
            at(2),
            &file,
            &crosswalk
        )
        .unwrap_err()
        .to_string()
        .contains("BSE adapter blocked")
    );
}

#[test]
fn validation_reports_duplicate_rows_conflicts_and_missing_claims() {
    let directory = tempfile::tempdir().unwrap();
    let crosswalk = write(directory.path(), "crosswalk.csv", CROSSWALK);
    let file = write(
        directory.path(),
        "source.csv",
        format!(
            "{HEADER}000ABC,EQ,XS0000000009,A,active\n000ABC,EQ,XS0000000009,A,active\n000ABC,EQ,XS0000000009,A,suspended\n000ABC,BE,XS0000000009,\"Name \"\"with quotes\"\"\",active\nWRONG,EQ,XS0000000017,B,active\nSMEFIX,SM,XS0000000010,C,active\n"
        ),
    );
    let summary = dry_run(
        Source::FixtureNse,
        Format::FixtureEquityV1,
        "fixture",
        at(2),
        &file,
        &crosswalk,
    )
    .unwrap();
    assert_eq!(summary.source_rows, 6);
    assert_eq!(summary.candidates, 2);
    assert_eq!(summary.duplicate_rows, 1);
    assert_eq!(
        summary.rejected.iter().map(|r| r.code).collect::<Vec<_>>(),
        ["conflicting-record", "unverified-crosswalk", "invalid-isin"]
    );
    let ambiguous = CROSSWALK.replace("RENAMED,EQ,line-a,000ISSUER", "RENAMED,EQ,line-a,WRONG");
    let crosswalk = write(directory.path(), "crosswalk.csv", ambiguous);
    assert!(
        dry_run(
            Source::FixtureNse,
            Format::FixtureEquityV1,
            "fixture",
            at(2),
            &file,
            &crosswalk
        )
        .unwrap_err()
        .to_string()
        .contains("read verified crosswalk")
    );
    for value in [
        "XS0000000009",
        "XS0000000017",
        "US0378331005",
        "IN0020210095",
    ] {
        assert!(valid_isin(value));
        let mut invalid = value.to_owned();
        let last = invalid.pop().unwrap().to_digit(10).unwrap();
        invalid.push(char::from_digit((last + 1) % 10, 10).unwrap());
        assert!(!valid_isin(&invalid));
    }
    for ordinal in 0..128 {
        let body = format!("XS{ordinal:08}Z");
        assert_eq!(
            (0..10)
                .filter(|digit| valid_isin(&format!("{body}{digit}")))
                .count(),
            1
        );
    }
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 against a disposable cluster"]
async fn publication_pipeline() {
    let (options, mut admin) = bootstrap().await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut other = role(&options, "parity_test_ingest").await;
    let mut app = role(&options, "parity_test_app").await;
    let directory = tempfile::tempdir().unwrap();
    let dir = directory.path();

    let first = request(&mut writer, dir, Source::FixtureNse, "rev-01", 2,
        "000ABC,EQ,XS0000000009,A,active\n000ABC,BE,XS0000000009,A,active\n000ABC,EQ,XS0000000009,A,active\nSMEFIX,SM,XS0000000017,SME,active\nFIXPREF,P1,XS0000000025,Pref,active\nFIXPAID,E1,XS0000000033,Partly,active\n").await;
    let dry = Command::new(env!("CARGO_BIN_EXE_parity-ingest"))
        .args([
            "--source",
            "fixture-nse",
            "--format",
            "fixture-equity-v1",
            "--revision",
            "rev-01",
            "--effective-at",
            &at(2).to_rfc3339(),
            "--file",
        ])
        .arg(&first.file)
        .arg("--crosswalk")
        .arg(&first.crosswalk)
        .env("PARITY_INGEST_DATABASE_URL", "deliberately-invalid")
        .output()
        .unwrap();
    assert!(
        dry.status.success(),
        "{}",
        String::from_utf8_lossy(&dry.stdout)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&dry.stdout).unwrap()["outcome"],
        "validated"
    );
    check(
        &mut writer,
        "CLI default dry-run leaves database and artifact registry untouched",
        "SELECT ops.catalog_version()=0 AND NOT EXISTS (SELECT FROM source.artifact)",
    )
    .await;

    sqlx::query(
        "UPDATE source.dataset_permission SET recorded_during =
        tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE dataset_id=md5('fixture-crosswalk')::uuid AND use_code='publish'",
    )
    .execute(&mut admin)
    .await
    .unwrap();
    assert!(
        prepare(&mut writer, &first)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("grants for both datasets")
    );
    sqlx::query("INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        VALUES (md5('fixture-crosswalk')::uuid,'publish','internal','allow','synthetic-only','[2000-01-01 00:00+00,)')")
        .execute(&mut admin).await.unwrap();
    assert!(prepare(&mut app, &first).await.is_err());
    check(
        &mut writer,
        "missing license and read-only login cannot register or publish",
        "SELECT ops.catalog_version()=0 AND NOT EXISTS (SELECT FROM ops.ingestion_run)",
    )
    .await;

    let a = prepare(&mut writer, &first).await.unwrap();
    let b = prepare(&mut other, &first).await.unwrap();
    let (a, b) = tokio::join!(publish(&mut writer, a), publish(&mut other, b));
    let (a, b) = (a.unwrap(), b.unwrap());
    let initial = if a.outcome == "published" {
        assert_eq!(b.outcome, "replayed");
        a
    } else {
        assert_eq!(a.outcome, "replayed");
        b
    };
    assert_eq!(initial.outcome, "published", "{:?}", initial.failure);
    assert_eq!(initial.accepted, 5);
    assert_eq!(initial.duplicate_rows, 1);
    check(&mut writer, "competing importers publish once and preserve same-symbol series, SME and equity forms",
        "SELECT ops.catalog_version()=1 AND (SELECT count(*) FROM ops.publication_batch)=1
            AND (SELECT count(*) FROM instrument.issued_security)=4
            AND (SELECT count(*) FROM instrument.identifier_assignment WHERE value='000ABC')=2
            AND (SELECT count(*) FROM instrument.equity_detail WHERE share_form='preference' OR paid_status='partly_paid')=2").await;

    let cross = request(
        &mut writer,
        dir,
        Source::FixtureBse,
        "cross-01",
        2,
        "000022,A,XS0000000009,Other Venue,active\n",
    )
    .await;
    let bse = Command::new(env!("CARGO_BIN_EXE_parity-ingest"))
        .args([
            "--publish",
            "--source",
            "fixture-bse",
            "--format",
            "fixture-equity-v1",
            "--revision",
            "cross-01",
            "--effective-at",
            &at(2).to_rfc3339(),
            "--dataset",
            "equities",
            "--crosswalk-dataset",
            "verified",
            "--segment",
            &cross.segment.to_string(),
            "--symbol-namespace",
            &cross.symbol_namespace.to_string(),
            "--issuer-registry",
            &cross.issuer_registry.to_string(),
            "--archive",
        ])
        .arg(&cross.archive)
        .arg("--file")
        .arg(&cross.file)
        .arg("--crosswalk")
        .arg(&cross.crosswalk)
        .env(
            "PARITY_INGEST_DATABASE_URL",
            std::env::var("PARITY_IMPORT_TEST_DATABASE_URL")
                .unwrap()
                .replacen("parity_test_admin:", "parity_test_ingest:", 1),
        )
        .output()
        .unwrap();
    assert!(
        bse.status.success(),
        "{} {}",
        String::from_utf8_lossy(&bse.stdout),
        String::from_utf8_lossy(&bse.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bse.stdout).unwrap()["outcome"],
        "published"
    );
    check(&mut writer, "synthetic cross-venue resolution reuses the same permanent security ID",
        "SELECT count(*)=3 AND count(DISTINCT segment_id)=2 FROM instrument.listing
         WHERE instrument_id=(SELECT instrument_id FROM instrument.identifier_assignment WHERE value='XS0000000009')").await;

    let renamed = request(
        &mut writer,
        dir,
        Source::FixtureNse,
        "rev-02",
        3,
        "RENAMED,EQ,XS0000000009,Same Equity,active\n",
    )
    .await;
    let rename = import(&mut writer, &renamed).await;
    assert_eq!(rename.outcome, "published", "{:?}", rename.failure);
    assert_eq!(rename.changed_symbols, 1);
    assert_eq!(rename.changed_lifecycle, 0);
    check(&mut writer, "rename preserves stable listing and both time axes, missing lines stay active",
        "SELECT EXISTS (SELECT FROM instrument.identifier_assignment x JOIN instrument.identifier_assignment y
            ON x.listing_id=y.listing_id WHERE x.value='000ABC' AND x.series_code='EQ' AND y.value='RENAMED'
            AND upper(x.effective_during)=lower(y.effective_during) AND upper_inf(x.recorded_during))
          AND (SELECT count(*) FROM instrument.lifecycle WHERE status='active' AND upper_inf(recorded_during))=6").await;

    let mut correction = request(
        &mut writer,
        dir,
        Source::FixtureNse,
        "rev-02",
        3,
        "FINAL,EQ,XS0000000009,Same Equity,active\n",
    )
    .await;
    let conflict = import(&mut writer, &correction).await;
    assert_eq!(conflict.outcome, "rejected");
    correction.corrects = Some(hex::decode(&rename.sha256).unwrap().try_into().unwrap());
    let corrected = import(&mut writer, &correction).await;
    assert_eq!(corrected.outcome, "published", "{:?}", corrected.failure);
    check(&mut writer, "corrected source revision replaces same-effective symbol and retains prior recorded version",
        "SELECT EXISTS (SELECT FROM instrument.identifier_assignment WHERE value='RENAMED' AND NOT upper_inf(recorded_during))
         AND EXISTS (SELECT FROM instrument.identifier_assignment WHERE value='FINAL' AND upper_inf(recorded_during))").await;
    let mut altered_context = request(
        &mut writer,
        dir,
        Source::FixtureNse,
        "rev-02",
        4,
        "FINAL,EQ,XS0000000009,Same Equity,active\n",
    )
    .await;
    let rejected_context = import(&mut writer, &altered_context).await;
    assert_eq!(rejected_context.outcome, "rejected");
    assert!(
        rejected_context
            .failure
            .unwrap()
            .contains("different interpretation")
    );
    altered_context.effective_at = at(3);
    altered_context.crosswalk = write(dir, "altered-crosswalk.csv", format!("{CROSSWALK}\n"));
    assert_eq!(
        import(&mut writer, &altered_context).await.outcome,
        "rejected"
    );

    let unchanged = request(
        &mut writer,
        dir,
        Source::FixtureNse,
        "rev-03",
        4,
        "FINAL,EQ,XS0000000009,Same Equity,active\n",
    )
    .await;
    let unchanged = import(&mut writer, &unchanged).await;
    assert_eq!(unchanged.outcome, "published", "{:?}", unchanged.failure);
    assert_eq!(
        (
            unchanged.new_listings,
            unchanged.changed_symbols,
            unchanged.changed_lifecycle
        ),
        (0, 0, 0)
    );

    invalid_and_interrupt(&options, &mut admin, &mut writer, &mut other, dir).await;
}

async fn invalid_and_interrupt(
    options: &sqlx::postgres::PgConnectOptions,
    admin: &mut PgConnection,
    writer: &mut PgConnection,
    other: &mut PgConnection,
    dir: &Path,
) {
    let mut changed_issuer = request(
        writer,
        dir,
        Source::FixtureNse,
        "bad-issuer",
        5,
        "FINAL,EQ,XS0000000009,Conflicting issuer,active\n",
    )
    .await;
    changed_issuer.crosswalk = write(
        dir,
        "bad-issuer-crosswalk.csv",
        CROSSWALK.replace("000ISSUER", "WRONG-ISSUER"),
    );
    let ambiguous = import(writer, &changed_issuer).await;
    assert_eq!(ambiguous.outcome, "rejected");
    assert_eq!(ambiguous.rejected[0].code, "conflicting-identity");
    check(writer, "verified input conflicting with the canonical issuer is quarantined without a receipt",
        "SELECT ops.catalog_version()=5 AND EXISTS (SELECT FROM ops.rejected_record WHERE reason_code='conflicting-identity')").await;
    let bad = request(writer, dir, Source::FixtureNse, "bad", 5,
        "000LATER,EQ,XS0000000116,Would Be Valid,active\nFINAL,EQ,XS0000000108,Conflicting,active\n").await;
    let rejected = import(writer, &bad).await;
    assert_eq!(rejected.outcome, "rejected");
    assert_eq!(rejected.rejected[0].code, "symbol-or-history-conflict");
    check(writer,"catalog conflict rolls back earlier valid rows and retains rejection without a checkpoint advance",
        "SELECT ops.catalog_version()=5 AND NOT EXISTS (SELECT FROM instrument.identifier_assignment WHERE value='XS0000000116')
            AND EXISTS (SELECT FROM ops.rejected_record WHERE reason_code='symbol-or-history-conflict')").await;

    let suspend = request(
        writer,
        dir,
        Source::FixtureNse,
        "rev-04",
        6,
        "FINAL,EQ,XS0000000009,Same Equity,suspended\n",
    )
    .await;
    let delist = request(
        writer,
        dir,
        Source::FixtureNse,
        "rev-05",
        7,
        "FINAL,EQ,XS0000000009,Same Equity,delisted\n",
    )
    .await;
    let stale = prepare(other, &delist).await.unwrap();
    assert_eq!(import(writer, &suspend).await.outcome, "published");
    let stale = publish(other, stale).await.unwrap();
    assert_eq!(stale.outcome, "rejected");
    assert!(stale.failure.unwrap().contains("stale checkpoint"));
    assert_eq!(import(writer, &delist).await.outcome, "published");
    check(writer,"explicit suspension and delisting preserve historical statuses and close the effective alias",
        "SELECT EXISTS (SELECT FROM instrument.lifecycle WHERE status='suspended' AND upper_inf(recorded_during))
         AND EXISTS (SELECT FROM instrument.lifecycle WHERE status='delisted' AND upper_inf(recorded_during))
         AND NOT EXISTS (SELECT FROM instrument.identifier_assignment WHERE value='FINAL' AND upper_inf(recorded_during)
                         AND upper_inf(effective_during))").await;

    let interrupted = request(
        writer,
        dir,
        Source::FixtureNse,
        "rev-06",
        8,
        "000LATER,EQ,XS0000000116,Later,active\n",
    )
    .await;
    let mut victim = role(options, "parity_test_ingest").await;
    let staged = prepare(&mut victim, &interrupted).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut victim)
        .await
        .unwrap();
    sqlx::query("BEGIN").execute(&mut victim).await.unwrap();
    sqlx::query("SELECT * FROM ops.begin_publication($1)")
        .bind(staged.run_id())
        .execute(&mut victim)
        .await
        .unwrap();
    sqlx::query("RESET ROLE")
        .execute(&mut *admin)
        .await
        .unwrap();
    let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1,5000)")
        .bind(pid)
        .fetch_one(&mut *admin)
        .await
        .unwrap();
    assert!(killed);
    check(writer,"terminating publisher after reservation leaves catalog and receipt unchanged",
        "SELECT ops.catalog_version()=7 AND NOT EXISTS (SELECT FROM instrument.identifier_assignment WHERE value='XS0000000116')").await;
    sqlx::query("SELECT ops.fail_ingestion_run($1)")
        .bind(staged.run_id())
        .execute(&mut *writer)
        .await
        .unwrap();
    let published = import(writer, &interrupted).await;
    assert_eq!(published.outcome, "published", "{:?}", published.failure);
    assert_eq!(published.publication_version, Some(8));
}
