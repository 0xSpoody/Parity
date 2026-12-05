use std::{
    cell::Cell,
    fs::File,
    io::{BufWriter, Write},
    process::Command,
    time::{Duration, Instant},
};

use parity_db::{
    catalog::{prepare, publish},
    input::{Source, valid_isin},
};
use serde_json::json;
use sqlx::PgConnection;

use super::support::{HEADER, bootstrap, import, request, role};

const LOOKUP: &str = "SELECT listing_id FROM instrument.identifier_assignment
    WHERE namespace_id=md5('fixture-xa-symbol')::uuid AND scope_key=md5('fixture-xa-cash')::uuid
      AND value='000ABC' AND (coalesce(series_code::text,'') COLLATE \"C\")='EQ'
      AND effective_during @> '2024-01-03 03:45:00+00'::timestamptz AND upper_inf(recorded_during)";

pub(super) fn isin(number: usize) -> String {
    let mut value = format!("XS{number:09}0");
    for digit in b'0'..=b'9' {
        value.pop();
        value.push(char::from(digit));
        if valid_isin(&value) {
            return value;
        }
    }
    unreachable!("checksum always has one solution");
}

pub(super) fn percentile(samples: &mut [f64], p: usize) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[(samples.len() * p).div_ceil(100).saturating_sub(1)]
}

pub(super) fn peak_working_set() -> Option<u64> {
    let command = format!("(Get-Process -Id {}).PeakWorkingSet64", std::process::id());
    let output = Command::new("powershell.exe")
        .args(["-NoProfile", "-Command", &command])
        .output()
        .ok()?;
    String::from_utf8(output.stdout).ok()?.trim().parse().ok()
}

async fn database_bytes(db: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT pg_database_size(current_database())")
        .fetch_one(db)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 -BenchmarkRows 10000, 100000 or 1000000"]
async fn synthetic_benchmark() {
    let rows: usize = std::env::var("PARITY_BENCHMARK_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    let unique = match rows {
        10_000 => 10_000,
        100_000 => 25_000,
        1_000_000 => 50_000,
        _ => panic!("invalid size"),
    };
    let (options, mut admin) = bootstrap().await;
    let mut ingest = role(&options, "parity_test_ingest").await;
    let mut app = role(&options, "parity_test_app").await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let baseline = request(
        &mut ingest,
        path,
        Source::FixtureNse,
        "seed",
        2,
        "000ABC,EQ,XS0000000009,Seed,active\n",
    )
    .await;
    assert_eq!(import(&mut ingest, &baseline).await.outcome, "published");
    let work = request(&mut ingest, path, Source::FixtureNse, "work", 3, "").await;
    {
        let mut data = BufWriter::new(File::create(&work.file).unwrap());
        let mut crosswalk = BufWriter::new(File::create(&work.crosswalk).unwrap());
        write!(data, "{HEADER}").unwrap();
        writeln!(
            crosswalk,
            "isin,symbol,series,line_key,issuer_key,legal_name,share_form,share_class,paid_status"
        )
        .unwrap();
        let keys: Vec<_> = (1000..1000 + unique).map(isin).collect();
        for (i, key) in keys.iter().enumerate() {
            let issuer = i / 4;
            writeln!(crosswalk,"{key},S{i:08},EQ,line,ISS{issuer},Synthetic Issuer {issuer},ordinary,C{},fully_paid",i % 4).unwrap();
        }
        for i in 0..rows {
            let index = i % unique;
            writeln!(
                data,
                "S{index:08},EQ,{},Synthetic Security {index},active",
                keys[index]
            )
            .unwrap();
        }
        data.flush().unwrap();
        crosswalk.flush().unwrap();
    }

    let bytes_before = database_bytes(&mut admin).await;
    let started = Instant::now();
    let staged = prepare(&mut ingest, &work).await.unwrap();
    let complete = Cell::new(false);
    let (result, mut latencies) = tokio::join!(
        async {
            let result = publish(&mut ingest, staged).await;
            complete.set(true);
            result.unwrap()
        },
        async {
            let mut samples = Vec::new();
            while !complete.get() {
                let start = Instant::now();
                let result = sqlx::query_scalar::<_, uuid::Uuid>(LOOKUP)
                    .fetch_one(&mut app)
                    .await
                    .unwrap();
                std::hint::black_box(result);
                samples.push(start.elapsed().as_secs_f64() * 1000.0);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            samples
        }
    );
    let elapsed = started.elapsed();
    assert_eq!(result.outcome, "published", "{:?}", result.failure);
    assert_eq!(result.accepted, unique);
    assert_eq!(result.source_rows, rows);
    let growth = database_bytes(&mut admin).await - bytes_before;
    let explain = format!("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) {LOOKUP}");
    let plan: Vec<String> = sqlx::query_scalar(&explain)
        .fetch_all(&mut app)
        .await
        .unwrap();
    println!("BENCH_PLAN {}", plan.join("\n"));
    let identity: Vec<String> = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
         SELECT i.instrument_id, l.id
         FROM instrument.isin_identity i
         JOIN instrument.issued_security s ON s.instrument_id=i.instrument_id
         JOIN instrument.issuer_identity k ON k.issuer_id=s.issuer_id
         JOIN instrument.listing l ON l.instrument_id=i.instrument_id
         WHERE i.isin='XS0000000009' AND k.registry_id=md5('fixture-corporates')::uuid
            AND k.value='000ISSUER' AND l.segment_id=md5('fixture-xa-cash')::uuid AND l.line_key='line-a'",
    ).fetch_all(&mut admin).await.unwrap();
    println!("IDENTITY_PLAN {}", identity.join("\n"));
    let replay_start = Instant::now();
    let replay = import(&mut ingest, &work).await;
    let replay_ms = replay_start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(replay.outcome, "replayed", "{:?}", replay.failure);
    assert_eq!(replay.publication_version, result.publication_version);
    println!(
        "BENCH_RESULT {}",
        json!({
            "source_rows":rows,"accepted_unique":unique,"duplicate_rows":result.duplicate_rows,
            "parse_ms":result.parse_ms,"validation_ms":result.validation_ms,"prepare_ms":result.prepare_ms,
            "elapsed_ms":elapsed.as_secs_f64()*1000.0,"publication_ms":result.publication_ms,
            "begin_ms":result.publication_begin_ms,"lock_held_ms":result.lock_held_ms,
            "parse_rows_per_second":rows as f64 / (result.parse_ms/1000.0),
            "validation_rows_per_second":rows as f64 / (result.validation_ms/1000.0),
            "overall_source_rows_per_second":rows as f64 / elapsed.as_secs_f64(),
            "overall_published_rows_per_second":unique as f64 / elapsed.as_secs_f64(),
            "lookup_samples":latencies.len(),"p50_ms":percentile(&mut latencies,50),
            "p95_ms":percentile(&mut latencies,95),"p99_ms":percentile(&mut latencies,99),
            "database_growth_bytes":growth,"peak_working_set_bytes":peak_working_set(),
            "replay_elapsed_ms":replay_ms,"replay_publication_ms":replay.publication_ms,
            "evidence_ms":result.evidence_ms,"resolution_ms":result.resolution_ms,
            "listing_writes_ms":result.listing_writes_ms,"state_reads_ms":result.state_reads_ms,
            "history_writes_ms":result.history_writes_ms,"finish_ms":result.finish_ms
        })
    );
}
