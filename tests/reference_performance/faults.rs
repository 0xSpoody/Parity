use std::{
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use uuid::Uuid;

use super::{check, file, index, manifest, publish, role};

async fn stage(admin: &mut PgConnection, label: &str) -> Uuid {
    sqlx::query_scalar(
        "WITH input AS (
            INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
            VALUES (md5('reference-fixture-dataset')::uuid,'fault-fixture',
                decode(md5($1)||md5($1),'hex'),$1,'fixture:fault',0,clock_timestamp()) RETURNING id,dataset_id)
         INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
         SELECT dataset_id,id,'fault-fixture' FROM input RETURNING id",
    ).bind(label).fetch_one(admin).await.unwrap()
}

async fn begin(db: &mut PgConnection, run: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT ops.begin_publication($1)")
        .bind(run)
        .execute(db)
        .await?;
    Ok(())
}

fn assert_state(error: &sqlx::Error, state: &str) {
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some(state),
        "{error}"
    );
}

async fn terminal(db: &mut PgConnection, run: Uuid) {
    sqlx::query("SELECT ops.fail_ingestion_run($1)")
        .bind(run)
        .execute(db)
        .await
        .unwrap();
}

pub async fn exercise(
    options: &PgConnectOptions,
    admin: &mut PgConnection,
    reader: &mut PgConnection,
    path: &Path,
) {
    let mut writer = role(options, "parity_test_ingest").await;
    let initial: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    let timeout = stage(admin, "fault-lock").await;
    let mut barrier = admin.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM ops.publication_head FOR UPDATE")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let mut publish = writer.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout='50ms'")
        .execute(&mut *publish)
        .await
        .unwrap();
    assert_state(&begin(&mut publish, timeout).await.unwrap_err(), "55P03");
    publish.rollback().await.unwrap();
    barrier.rollback().await.unwrap();
    terminal(&mut writer, timeout).await;

    let timeout = stage(admin, "fault-statement").await;
    let mut publish = writer.begin().await.unwrap();
    begin(&mut publish, timeout).await.unwrap();
    sqlx::query("SET LOCAL statement_timeout='50ms'")
        .execute(&mut *publish)
        .await
        .unwrap();
    let failure = sqlx::query("SELECT pg_sleep(0.25)")
        .execute(&mut *publish)
        .await
        .unwrap_err();
    assert_state(&failure, "57014");
    publish.rollback().await.unwrap();
    terminal(&mut writer, timeout).await;

    let duplicate = stage(admin, "fault-duplicate-primary").await;
    let mut publish = writer.begin().await.unwrap();
    begin(&mut publish, duplicate).await.unwrap();
    let failure = sqlx::query(
        "INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,
            scope_segment_id,value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
         SELECT namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,'another-primary',
            instrument_id,listing_id,listing_segment_id,true,evidence_id,effective_during
         FROM instrument.identifier_assignment WHERE value='et-2' AND upper_inf(recorded_during) LIMIT 1",
    ).execute(&mut *publish).await.unwrap_err();
    assert_state(&failure, "23P01");
    publish.rollback().await.unwrap();
    terminal(&mut writer, duplicate).await;

    let died = stage(admin, "fault-disconnect").await;
    let mut publish = writer.begin().await.unwrap();
    begin(&mut publish, died).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *publish)
        .await
        .unwrap();
    let row: Uuid = sqlx::query_scalar(
        "INSERT INTO instrument.instrument(kind,display_name,evidence_id)
         VALUES ('commodity','uncommitted failure fixture',md5('reference-fixture-evidence')::uuid) RETURNING id",
    ).fetch_one(&mut *publish).await.unwrap();
    let visible: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM instrument.instrument WHERE id=$1)")
            .bind(row)
            .fetch_one(&mut *reader)
            .await
            .unwrap();
    assert!(!visible);
    sqlx::query("RESET ROLE")
        .execute(&mut *admin)
        .await
        .unwrap();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1,5000)")
        .bind(pid)
        .fetch_one(&mut *admin)
        .await
        .unwrap();
    assert!(terminated);
    let disconnected = sqlx::query("SELECT 1").execute(&mut *publish).await;
    assert!(disconnected.is_err());
    drop(publish);
    drop(writer);
    let mut writer = role(options, "parity_test_ingest").await;
    terminal(&mut writer, died).await;
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut *admin)
        .await
        .unwrap();

    let mut rival = role(options, "parity_test_ingest").await;
    let first = "SELECT pg_advisory_xact_lock(9001)";
    let second = "SELECT pg_advisory_xact_lock(9002)";
    let mut a = writer.begin().await.unwrap();
    let mut b = rival.begin().await.unwrap();
    sqlx::query(first).execute(&mut *a).await.unwrap();
    sqlx::query(second).execute(&mut *b).await.unwrap();
    let (one, two) = tokio::join!(
        async {
            let result = sqlx::query(second).execute(&mut *a).await;
            a.rollback().await.unwrap();
            result
        },
        async {
            let result = sqlx::query(first).execute(&mut *b).await;
            b.rollback().await.unwrap();
            result
        }
    );
    assert!(one.is_ok() ^ two.is_ok());
    assert_state(&one.err().or_else(|| two.err()).unwrap(), "40P01");

    let visible: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM instrument.instrument WHERE id=$1)")
            .bind(row)
            .fetch_one(&mut *reader)
            .await
            .unwrap();
    assert!(!visible);
    check(admin,"Phase 1D-P timeout, deadlock and terminated transaction preserve the catalog",
        &format!("SELECT ops.catalog_version()={initial} AND
                   (SELECT count(*) FROM ops.ingestion_run r JOIN source.artifact a ON a.id=r.artifact_id
                      WHERE a.format_version='fault-fixture' AND r.status='failed')=4")).await;

    let winning_run = stage(admin, "fault-winning").await;
    let stale_run = stage(admin, "fault-stale").await;
    let mut stale = rival.begin().await.unwrap();
    sqlx::query("SELECT ops.catalog_version()")
        .execute(&mut *stale)
        .await
        .unwrap();
    let mut winning = writer.begin().await.unwrap();
    begin(&mut winning, winning_run).await.unwrap();
    let commit = "SELECT ops.finish_publication(0,'fault-order','initial',NULL)";
    let (_, error) = tokio::join!(
        async {
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            sqlx::query(commit).execute(&mut *winning).await.unwrap();
            winning.commit().await.unwrap();
        },
        async {
            begin(&mut stale, stale_run).await.unwrap();
            let error = sqlx::query(commit).execute(&mut *stale).await.unwrap_err();
            stale.rollback().await.unwrap();
            error
        }
    );
    assert_state(&error, "40001");
    terminal(&mut rival, stale_run).await;
    check(admin,"Phase 1D-P stale writer cannot overwrite the winning checkpoint",
        &format!("SELECT ops.catalog_version()={} AND EXISTS (
           SELECT FROM ops.checkpoint WHERE stream_code='fault-order' AND last_run_id='{winning_run}')",
           initial+1)).await;
    interrupted_cli(options, admin, reader, path).await;
}

async fn interrupted_cli(
    options: &PgConnectOptions,
    admin: &mut PgConnection,
    reader: &mut PgConnection,
    path: &Path,
) {
    let data = file(
        path,
        "cli-interruption.jsonl",
        manifest("cli-interruption", 14, None),
        [index(99, "v1")],
    );
    let archive = path.join("archive");
    let url = std::env::var("PARITY_REFERENCE_TEST_DATABASE_URL")
        .unwrap()
        .replace("parity_test_admin", "parity_test_ingest");
    let mut barrier = admin.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM ops.publication_head FOR UPDATE")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_parity-reference"))
        .env("PARITY_REFERENCE_DATABASE_URL", url)
        .args(["publish-fixture", "--file"])
        .arg(&data)
        .arg("--archive")
        .arg(&archive)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let observed =
        async {
            let until = Instant::now() + Duration::from_secs(5);
            loop {
                let run: Option<Uuid> = sqlx::query_scalar(
                "SELECT r.id FROM ops.ingestion_run r JOIN source.artifact a ON a.id=r.artifact_id
                 JOIN source.evidence e ON e.artifact_id=a.id
                 WHERE a.source_revision='cli-interruption' AND r.status='running'",
            ).fetch_optional(&mut *barrier).await.unwrap();
                if run.is_some() || Instant::now() >= until {
                    return run;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        .await;
    child.kill().unwrap();
    let stopped = child.wait().unwrap();
    assert!(!stopped.success());
    let run = observed.expect("CLI finished evidence staging before interruption");
    barrier.rollback().await.unwrap();
    let visible: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM instrument.benchmark WHERE benchmark_key='index-99')",
    )
    .fetch_one(&mut *reader)
    .await
    .unwrap();
    assert!(!visible);
    let mut writer = role(options, "parity_test_ingest").await;
    terminal(&mut writer, run).await;
    let receipt = publish(&mut writer, &data, path).await;
    assert_eq!(receipt.outcome, "published");
    check(admin,"Phase 1D-P interrupted CLI retries with one artifact, evidence row and published index",
        "SELECT (SELECT count(*) FROM instrument.benchmark WHERE benchmark_key='index-99')=1
            AND (SELECT count(*) FROM source.artifact a JOIN source.evidence e ON e.artifact_id=a.id
                   WHERE a.source_revision='cli-interruption')=1
            AND (SELECT count(*) FROM ops.publication_batch b JOIN source.artifact a ON a.id=b.artifact_id
                   WHERE a.source_revision='cli-interruption')=1").await;
}
