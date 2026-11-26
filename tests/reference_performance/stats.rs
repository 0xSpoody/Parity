use std::{
    fs::File,
    io::{self, BufReader, Read, Write},
    path::Path,
    time::Instant,
};

use flate2::{Compression, bufread::MultiGzDecoder, write::GzEncoder};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

pub fn enabled() -> bool {
    std::env::var_os("PARITY_REFERENCE_PROFILE").is_some_and(|value| value == "1")
}

pub async fn setup(db: &mut PgConnection) {
    if !enabled() {
        return;
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    let settings: Value = sqlx::query_scalar(
        "SELECT jsonb_object_agg(name, setting || coalesce(' ' || unit, '')) FROM pg_settings
         WHERE name IN ('shared_buffers','work_mem','maintenance_work_mem','effective_cache_size',
             'max_wal_size','min_wal_size','checkpoint_timeout','checkpoint_completion_target',
             'autovacuum','autovacuum_naptime','autovacuum_vacuum_scale_factor','autovacuum_analyze_scale_factor',
             'default_statistics_target','max_connections','fsync','synchronous_commit','full_page_writes',
             'wal_compression','wal_sync_method','track_functions','track_io_timing','track_wal_io_timing',
             'plan_cache_mode')",
    ).fetch_one(&mut *db).await.unwrap();
    println!("REFERENCE_ENVIRONMENT {settings}");
    sqlx::raw_sql("SELECT parity_perf.pg_stat_statements_reset(); SELECT pg_stat_reset(); SET ROLE parity_migrator")
        .execute(db).await.unwrap();
}

pub async fn flush(db: &mut PgConnection) {
    if enabled() {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(db)
            .await
            .unwrap();
    }
}

pub async fn collect(db: &mut PgConnection, phase: &str) {
    if !enabled() {
        return;
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    let statements: Vec<Value> = sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM (
            SELECT r.rolname, query, calls, plans, round(total_exec_time::numeric,2) AS exec_ms,
                round(total_plan_time::numeric,2) AS plan_ms, rows, shared_blks_hit, shared_blks_read,
                shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written,
                round(shared_blk_read_time::numeric,2) AS read_ms, wal_records, wal_fpi, wal_bytes
            FROM parity_perf.pg_stat_statements p JOIN pg_roles r ON r.oid=p.userid
            WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
               AND r.rolname IN ('parity_test_ingest','parity_test_app')
            ORDER BY r.rolname, total_exec_time DESC
        ) s",
    ).fetch_all(&mut *db).await.unwrap();
    for statement in statements {
        println!("REFERENCE_SQL {phase} {statement}");
    }
    let functions: Vec<Value> = sqlx::query_scalar(
        "SELECT to_jsonb(f)-'funcid' FROM pg_stat_user_functions f
         WHERE schemaname IN ('instrument','ops','reference') AND calls>0 ORDER BY total_time DESC",
    )
    .fetch_all(&mut *db)
    .await
    .unwrap();
    for function in functions {
        println!("REFERENCE_FUNCTION {phase} {function}");
    }
    let sizes: Value = sqlx::query_scalar(
        "SELECT jsonb_build_object('database_bytes',pg_database_size(current_database()),
          'wal_lsn',pg_current_wal_insert_lsn()::text,'tables',jsonb_agg(to_jsonb(s) ORDER BY total_bytes DESC))
         FROM (
             SELECT relname,pg_table_size(relid) AS table_bytes,pg_indexes_size(relid) AS index_bytes,
                 pg_total_relation_size(relid) AS total_bytes,n_live_tup,n_dead_tup,
                 n_tup_ins,n_tup_upd,n_tup_del
             FROM pg_stat_user_tables WHERE schemaname IN ('instrument','ops','source')
         ) s",
    ).fetch_one(&mut *db).await.unwrap();
    println!("REFERENCE_STORAGE {phase} {sizes}");
    let io: Vec<Value> = sqlx::query_scalar(
        "SELECT to_jsonb(io) FROM pg_stat_io io WHERE backend_type IN ('client backend','checkpointer')
                                                 AND object IN ('relation','wal')",
    ).fetch_all(&mut *db).await.unwrap();
    for row in io {
        println!("REFERENCE_IO {phase} {row}");
    }
    sqlx::raw_sql("SELECT parity_perf.pg_stat_statements_reset(); SELECT pg_stat_reset(); SET ROLE parity_migrator")
        .execute(db).await.unwrap();
}

pub fn source_stages(file: &Path) {
    if !enabled() {
        return;
    }
    let mut gzip = GzEncoder::new(tempfile::NamedTempFile::new().unwrap(), Compression::fast());
    io::copy(&mut File::open(file).unwrap(), &mut gzip).unwrap();
    gzip.flush().unwrap();
    let gzip = gzip.finish().unwrap();
    let raw_parse = parity_db::reference::fixture::read(file).unwrap();
    let compressed_parse = parity_db::reference::fixture::read(gzip.path()).unwrap();
    assert_eq!(raw_parse.unique(), compressed_parse.unique());
    for run in 1..=3 {
        let mut input = BufReader::with_capacity(64 * 1024, File::open(file).unwrap());
        let mut data = [0; 64 * 1024];
        let clock = Instant::now();
        let raw_bytes = io::copy(&mut input, &mut io::sink()).unwrap();
        let read_ms = clock.elapsed().as_secs_f64() * 1000.0;
        let mut input = BufReader::with_capacity(64 * 1024, File::open(file).unwrap());
        let clock = Instant::now();
        let mut sha = Sha256::new();
        loop {
            let count = input.read(&mut data).unwrap();
            if count == 0 {
                break;
            }
            sha.update(&data[..count]);
        }
        let digest: [u8; 32] = sha.finalize().into();
        let read_hash_ms = clock.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(digest, raw_parse.artifact.sha256);
        let mut inflate = MultiGzDecoder::new(BufReader::new(gzip.reopen().unwrap()));
        let clock = Instant::now();
        assert_eq!(io::copy(&mut inflate, &mut io::sink()).unwrap(), raw_bytes);
        let read_inflate_ms = clock.elapsed().as_secs_f64() * 1000.0;
        println!(
            "REFERENCE_SOURCE_STAGES {}",
            json!({
                "run":run,"raw_bytes":raw_bytes,"compressed_bytes":gzip.as_file().metadata().unwrap().len(),
                "warm_read_ms":read_ms,"warm_read_and_sha256_ms":read_hash_ms,"warm_read_and_inflate_ms":read_inflate_ms,
                "raw_pipeline_ms":raw_parse.elapsed_ms,"gzip_pipeline_ms":compressed_parse.elapsed_ms,
            })
        );
    }
}

pub async fn cold_catalog(db: &mut PgConnection) -> bool {
    if !enabled() {
        return false;
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    sqlx::query("CHECKPOINT").execute(&mut *db).await.unwrap();
    let result: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(eviction)) FROM pg_class c
           JOIN pg_namespace n ON c.relnamespace=n.oid
           CROSS JOIN LATERAL parity_perf.pg_buffercache_evict_relation(c.oid) eviction
         WHERE n.nspname IN ('instrument','reference') AND c.relkind IN ('r','i')",
    )
    .fetch_one(&mut *db)
    .await
    .unwrap();
    println!("REFERENCE_EVICTION {result}");
    sqlx::query("SET ROLE parity_migrator")
        .execute(db)
        .await
        .unwrap();
    true
}

pub async fn plan_counts(db: &mut PgConnection) {
    if enabled() {
        let plans: Value = sqlx::query_scalar(
            "SELECT coalesce(jsonb_agg(jsonb_build_object('generic',generic_plans,'custom',custom_plans)),'[]'::jsonb)
             FROM pg_prepared_statements WHERE statement LIKE '%AS expiry%'
                 OR (statement LIKE '%ORDER BY spec.expiry_date%' AND statement LIKE 'SELECT d.instrument_id%')"
        ).fetch_one(db).await.unwrap();
        println!("REFERENCE_PREPARED_CHAIN {plans}");
    }
}
