mod database;
mod model;

use std::{
    fs::OpenOptions,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use database::{Database, Engine, Session, Table};
use model::{Row, candle, hash, source};
use serde_json::{Value, json};

#[derive(Parser)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Shape {
    Chart,
    Replay,
    Trades,
    Quotes,
    Depth,
    Index,
    OpenInterest,
    SessionVolume,
}

impl Shape {
    fn predicate(self) -> &'static str {
        match self {
            Self::Chart | Self::Replay => "1=1",
            Self::Trades => "kind=1",
            Self::Quotes => "kind=2",
            Self::Depth => "kind IN (3,4)",
            Self::Index => "kind=5",
            Self::OpenInterest => "kind=6",
            Self::SessionVolume => "kind=7",
        }
    }

    fn matches_kind(self, kind: i64) -> bool {
        match self {
            Self::Chart | Self::Replay => true,
            Self::Trades => kind == 1,
            Self::Quotes => kind == 2,
            Self::Depth => matches!(kind, 3 | 4),
            Self::Index => kind == 5,
            Self::OpenInterest => kind == 6,
            Self::SessionVolume => kind == 7,
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Database-free deterministic corpus and independent hashes.
    Dataset {
        directory: PathBuf,
        #[arg(long, default_value_t = 10000)]
        observations: u64,
        #[arg(long, default_value_t = 14000)]
        candles: u64,
        #[arg(long)]
        digest_only: bool,
    },
    /// Create fresh tables on the isolated candidate only.
    Init {
        #[arg(value_enum)]
        engine: Engine,
    },
    /// Probe a new edition of an existing January 2005 fixture candle after maintenance.
    AmendProbe {
        #[arg(value_enum)]
        engine: Engine,
    },
    /// Reconcile all surviving candle revisions after the lab drops one old partition.
    VerifyRetention {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        candles: u64,
        #[arg(long)]
        from_us: i64,
        #[arg(long)]
        until_us: i64,
    },
    /// Apply a fixed prefix and a deliberate duplicate, late and correction fixture.
    Load {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long, default_value_t = 10000)]
        observations: u64,
        #[arg(long, default_value_t = 14000)]
        candles: u64,
        #[arg(long, default_value_t = 1000)]
        batch: u64,
        #[arg(long, default_value_t = 10000)]
        rate: u64,
    },
    /// Append or replay a contiguous synthetic observation prefix by stable identity.
    Append {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        start: u64,
        #[arg(long)]
        rows: u64,
        #[arg(long, default_value_t = 1000)]
        batch: u64,
        #[arg(long, default_value_t = 10000)]
        rate: u64,
        #[arg(long, default_value_t = 1000000)]
        checkpoint_every: u64,
    },
    /// Count query-visible fixture observations for a recovery receipt.
    Count {
        #[arg(value_enum)]
        engine: Engine,
    },
    /// Verify which observations survived a fault before reissuing the batch.
    VerifyObservationRange {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        start: u64,
        #[arg(long)]
        rows: u64,
    },
    /// Write on an isolated engine, then discard the application receipt to exercise replay.
    DiscardReceipt {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        start: u64,
        /// Discard the server response through an isolated loopback proxy.
        #[arg(long)]
        via_port: Option<u16>,
    },
    /// Reconcile a loaded or restored dataset including its complete revision history.
    Verify {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long, default_value_t = 10000)]
        observations: u64,
        #[arg(long, default_value_t = 14000)]
        candles: u64,
    },
    /// Prove that the bounded fixture chart returns the same exact page.
    VerifyChartWindow {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        candles: u64,
        #[arg(long, default_value_t = 1)]
        series: i64,
    },
    /// Replay the latest candle's editions and exercise all logical read paths with merges stopped.
    ProbeUnmergedReads {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long)]
        observations: u64,
        #[arg(long)]
        candles: u64,
    },
    /// Time bounded chart queries. Use on an already verified dataset.
    Read {
        #[arg(value_enum)]
        engine: Engine,
        #[arg(long, default_value_t = 100)]
        samples: usize,
        #[arg(long, default_value_t = 1)]
        readers: usize,
        #[arg(long, default_value_t = 1000)]
        count: usize,
        #[arg(long, default_value_t = 0)]
        series: i64,
        #[arg(long, value_enum, default_value = "chart")]
        shape: Shape,
        #[arg(long, default_value_t = 10000)]
        observation_prefix: u64,
        #[arg(long, requires = "until_us")]
        from_us: Option<i64>,
        #[arg(long, requires = "from_us")]
        until_us: Option<i64>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Arguments::parse().command {
        Command::Dataset {
            directory,
            observations,
            candles,
            digest_only,
        } => {
            limits(observations, candles)?;
            std::fs::create_dir_all(&directory)?;
            let observations_hash = dataset(
                (!digest_only)
                    .then(|| directory.join("observations.jsonl"))
                    .as_deref(),
                (0..observations).map(source),
            )?;
            let candles_hash = dataset(
                (!digest_only)
                    .then(|| directory.join("candles.jsonl"))
                    .as_deref(),
                candle_history(0..candles),
            )?;
            println!(
                "{}",
                json!({"fixture_version":1,"observations":observations,"candles":candles,
                "observation_sha256":observations_hash,"candle_and_revision_sha256":candles_hash})
            );
        }
        Command::Init { engine } => {
            let db = Database::new(engine)?;
            let mut conn = db.session().await?;
            let version = conn
                .scalar(match engine {
                    Engine::Clickhouse => "SELECT version()",
                    Engine::Timescale => "SHOW server_version",
                    Engine::Quest => "SELECT build()",
                })
                .await?;
            println!(
                "{}",
                json!({"engine":format!("{engine:?}"),"server":version})
            );
            conn.schema().await?;
        }
        Command::AmendProbe { engine } => {
            let mut conn = Database::new(engine)?.session().await?;
            let started = Instant::now();
            let table = Table::Candles;
            let new = candle(14, 4);
            let relation = conn.relation(table);
            let filter = format!(
                "WHERE ts = {} AND id = {} ORDER BY rev",
                conn.time(new.ts),
                new.id
            );
            let expected = [candle(14, 1), candle(14, 2), candle(14, 3)];
            reconcile(&expected, &conn.records(&relation, &filter).await?)?;
            let send = Instant::now();
            conn.insert(table, &[new.clone(), candle(14, 2)]).await?;
            let ack = send.elapsed();
            let mut amended = expected.to_vec();
            amended.push(new);
            loop {
                let rows = conn.records(&relation, &filter).await?;
                if rows.len() == amended.len() {
                    reconcile(&amended, &rows)?;
                    break;
                }
                ensure!(
                    started.elapsed() < Duration::from_secs(20),
                    "new candle revision did not become visible"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            println!(
                "{}",
                json!({"stage":"compressed_partition_revision","verified":true,
                "ack_us":ack.as_micros(),"visibility_and_verification_us":send.elapsed().as_micros(),"revisions":amended.len()})
            );
        }
        Command::VerifyRetention {
            engine,
            candles,
            from_us,
            until_us,
        } => {
            limits(128, candles)?;
            let removed = from_us..until_us;
            ensure!(
                removed.contains(&candle(14, 4).ts),
                "retention fixture must include the amended candle"
            );
            let mut conn = Database::new(engine)?.session().await?;
            let relation = conn.relation(Table::Candles);
            let before = candles + candles.div_ceil(14) * 2 + 1;
            let after = candle_history(0..candles)
                .filter(|row| !removed.contains(&row.ts))
                .count() as u64;
            ensure!(
                after > 0 && after < before,
                "invalid scoped retention fixture"
            );
            wait_for_count_bounded(&mut conn, &relation, after, before).await?;
            let mut digest = Vec::new();
            for from in (0..candles).step_by(10000) {
                let to = (from + 10000).min(candles);
                let expected: Vec<_> = candle_history(from..to)
                    .filter(|row| !removed.contains(&row.ts))
                    .collect();
                let actual = conn
                    .records(
                        &relation,
                        &format!("WHERE id > {from} AND id <= {to} ORDER BY id,rev"),
                    )
                    .await?;
                reconcile(&expected, &actual)?;
                digest.push(hash(actual));
            }
            println!(
                "{}",
                json!({"stage":"retention","verified":true,"rows_before":before,"rows_after":after,
                    "removed":before-after,"from_us":from_us,"until_us":until_us,"chunk_sha256":digest})
            );
        }
        Command::Load {
            engine,
            observations,
            candles,
            batch,
            rate,
        } => {
            limits(observations, candles)?;
            ensure!(
                (100..=10000).contains(&batch) && (1000..=500000).contains(&rate),
                "invalid batch or offer"
            );
            let db = Database::new(engine)?;
            let mut conn = db.session().await?;
            load(
                &mut conn,
                Table::Observations,
                observations,
                batch,
                rate,
                |n| {
                    // Swap the first and last windows. Drive the backfill path even for small runs.
                    let late = (observations / 10).min(10000);
                    let index = if n < late {
                        observations - late + n
                    } else if n >= observations - late {
                        n - (observations - late)
                    } else {
                        n
                    };
                    source(index)
                },
            )
            .await?;
            load(&mut conn, Table::Candles, candles, batch, rate, |n| {
                candle(n, 1)
            })
            .await?;
            let fixes: Vec<_> = revisions(candles).collect();
            for chunk in fixes.chunks(batch as usize) {
                conn.insert(Table::Candles, chunk).await?;
            }
            let inputs: Vec<_> = (0..observations.min(128)).map(source).collect();
            let (mut left, mut right) = (db.session().await?, db.session().await?);
            let begin = Instant::now();
            let (a, b) = tokio::try_join!(
                left.insert(Table::Observations, &inputs),
                right.insert(Table::Observations, &inputs),
            )?;
            conn.insert(Table::Candles, &[candle(0, 1), candle(0, 3)])
                .await?;
            println!(
                "{}",
                json!({"stage":"concurrent_replay","revision_inputs":fixes.len(),
                "duplicate_submissions":inputs.len()*2+2,"write_response_rows":a+b,"elapsed_us":begin.elapsed().as_micros()})
            );
        }
        Command::Verify {
            engine,
            observations,
            candles,
        } => {
            limits(observations, candles)?;
            verify(
                &mut Database::new(engine)?.session().await?,
                observations,
                candles,
            )
            .await?;
        }
        Command::Append {
            engine,
            start,
            rows,
            batch,
            rate,
            checkpoint_every,
        } => {
            ensure!(
                rows > 0
                    && start
                        .checked_add(rows)
                        .is_some_and(|end| end <= 100_000_000)
                    && (100..=10000).contains(&batch)
                    && (1000..=500000).contains(&rate)
                    && checkpoint_every >= batch,
                "invalid append bounds"
            );
            let mut conn = Database::new(engine)?.session().await?;
            write_batches(
                &mut conn,
                Table::Observations,
                rows,
                batch,
                rate,
                checkpoint_every,
                |n| source(start + n),
            )
            .await?;
        }
        Command::Count { engine } => {
            let mut conn = Database::new(engine)?.session().await?;
            let raw = conn.relation(Table::Observations);
            let query = format!("SELECT {} FROM {raw}", conn.as_string("count(*)"));
            let count = conn.scalar(&query).await?.parse::<u64>()?;
            println!("{}", json!({"observation_count":count}));
        }
        Command::VerifyObservationRange {
            engine,
            start,
            rows,
        } => {
            ensure!(
                (1..=10000).contains(&rows) && start <= 100_000_000 - rows,
                "invalid recovery fixture range"
            );
            let mut conn = Database::new(engine)?.session().await?;
            let relation = conn.relation(Table::Observations);
            let end = start + rows;
            let earliest = conn.time(model::observed_time(start));
            let latest = conn.time(model::observed_time(end - 1));
            let actual = conn
                .records(
                    &relation,
                    &format!(
                        "WHERE id > {start} AND id <= {end} AND ts >= {earliest} AND ts <= {latest} ORDER BY id,rev"
                    ),
                )
                .await?;
            let expected: Vec<_> = (start..end).map(source).collect();
            reconcile(&expected, &actual)?;
            println!(
                "{}",
                json!({"stage":"recovered_observation_prefix","verified":true,
                    "first_index":start,"rows":rows,"sha256":hash(actual)})
            );
        }
        Command::DiscardReceipt {
            engine,
            start,
            via_port,
        } => {
            ensure!(start < 99_999_900, "invalid fault fixture bounds");
            let mut database = Database::new(engine)?;
            if let Some(port) = via_port {
                database = database.with_receipt_proxy(port)?;
            }
            let mut conn = database.session().await?;
            let batch: Vec<_> = (start..start + 100).map(source).collect();
            let result = conn.insert(Table::Observations, &batch).await;
            if via_port.is_some() {
                let Err(error) = result else {
                    anyhow::bail!("proxy let the write receipt reach the client");
                };
                eprintln!("lost database receipt: {error:#}");
            } else {
                result?;
            }
            std::process::exit(75);
        }
        Command::VerifyChartWindow {
            engine,
            candles,
            series,
        } => {
            limits(128, candles)?;
            let mut conn = Database::new(engine)?.session().await?;
            verify_chart_window(&mut conn, candles, series).await?;
        }
        Command::ProbeUnmergedReads {
            engine,
            observations,
            candles,
        } => {
            limits(observations, candles)?;
            ensure!(matches!(engine, Engine::Clickhouse), "requires ClickHouse");
            let mut conn = Database::new(engine)?.session().await?;
            let index = ((candles.min(42000) - 1) / 14) * 14;
            let mut editions: Vec<_> = candle_history(std::iter::once(index)).collect();
            let inserted = conn.insert(Table::Candles, &editions).await?;
            editions.sort_by_key(|row| row.rev);
            let relation = conn.relation(Table::Candles);
            let actual = conn
                .records(&relation, &format!("WHERE id={} ORDER BY rev", index + 1))
                .await?;
            reconcile(&editions, &actual)?;
            verify_query_paths(&mut conn, observations, candles).await?;
            println!(
                "{}",
                json!({"stage":"unmerged_read_paths","verified":true,
                "candle_editions_replayed":inserted,"candle_id":index+1})
            );
        }
        Command::Read {
            engine,
            samples,
            readers,
            count,
            series,
            shape,
            observation_prefix,
            from_us,
            until_us,
        } => {
            ensure!(
                (1..=5000).contains(&samples)
                    && (1..=100).contains(&readers)
                    && (1..=100000).contains(&count)
                    && (0..=if matches!(shape, Shape::Chart) {
                        14
                    } else {
                        4095
                    })
                        .contains(&series)
                    && (128..=100_000_000).contains(&observation_prefix),
                "invalid read pressure"
            );
            let window = from_us.zip(until_us);
            ensure!(
                window.is_none_or(|(from, until)| {
                    matches!(shape, Shape::Chart)
                        && from < until
                        && chrono::DateTime::from_timestamp_micros(from).is_some()
                        && chrono::DateTime::from_timestamp_micros(until).is_some()
                }),
                "invalid chart window"
            );
            read(
                Database::new(engine)?,
                samples,
                readers,
                ReadQuery {
                    count,
                    series,
                    shape,
                    prefix: observation_prefix,
                    window,
                },
            )
            .await?;
        }
    }
    Ok(())
}

fn limits(observations: u64, candles: u64) -> Result<()> {
    ensure!(
        (128..=100_000_000).contains(&observations) && (140..=1_000_000).contains(&candles),
        "dataset size out of bounds"
    );
    Ok(())
}

fn revisions(count: u64) -> impl Iterator<Item = Row> {
    (0..count)
        .step_by(14)
        .flat_map(|n| [candle(n, 3), candle(n, 2)])
}

fn candle_history(range: impl Iterator<Item = u64>) -> impl Iterator<Item = Row> {
    range.flat_map(|n| {
        let extra = n.is_multiple_of(14).then(|| [candle(n, 2), candle(n, 3)]);
        std::iter::once(candle(n, 1)).chain(extra.into_iter().flatten())
    })
}

fn dataset(path: Option<&Path>, rows: impl Iterator<Item = Row>) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    let mut out = path
        .map(|p| OpenOptions::new().write(true).create_new(true).open(p))
        .transpose()?
        .map(BufWriter::new);
    for row in rows {
        let bytes = serde_json::to_vec(&row)?;
        digest.update(&bytes);
        digest.update(b"\n");
        if let Some(out) = &mut out {
            out.write_all(&bytes)?;
            out.write_all(b"\n")?;
        }
    }
    if let Some(out) = &mut out {
        out.flush()?;
    }
    Ok(format!("{:x}", digest.finalize()))
}

async fn load(
    conn: &mut Session,
    table: Table,
    total: u64,
    batch: u64,
    rate: u64,
    make: impl Fn(u64) -> Row,
) -> Result<()> {
    let measurement = write_batches(conn, table, total, batch, rate, 1_000_000, make).await?;
    let visible = wait_for_count(conn, &conn.relation(table), total).await?;
    println!(
        "{}",
        json!({"stage":"visible","table":table.name(),"rows":visible,
        "additional_seconds_after_ack":measurement.elapsed().as_secs_f64()})
    );
    Ok(())
}

async fn write_batches(
    conn: &mut Session,
    table: Table,
    total: u64,
    batch: u64,
    rate: u64,
    checkpoint_every: u64,
    make: impl Fn(u64) -> Row,
) -> Result<Instant> {
    let start = tokio::time::Instant::now();
    let mut accepted = 0;
    let mut latencies = Vec::new();
    let mut scheduled = Vec::new();
    let mut dispatch_lag = Vec::new();
    let mut encode = Vec::new();
    let mut serialized = Vec::new();
    let mut late = 0;
    for from in (0..total).step_by(batch as usize) {
        let to = (from + batch).min(total);
        let generated = Instant::now();
        let rows: Vec<_> = (from..to).map(&make).collect();
        encode.push(generated.elapsed().as_micros());
        let due = start + Duration::from_nanos(to * 1_000_000_000 / rate);
        tokio::time::sleep_until(due).await;
        let dispatched = Instant::now();
        let lag = dispatched.saturating_duration_since(due.into());
        late += usize::from(lag > Duration::from_millis(5));
        dispatch_lag.push(lag.as_micros());
        accepted += conn
            .insert(table, &rows)
            .await
            .with_context(|| format!("{} write batch {from}..{to}", table.name()))?;
        latencies.push(dispatched.elapsed().as_micros());
        serialized.push(conn.serialization_us);
        scheduled.push(due.elapsed().as_micros());
        if from / checkpoint_every < to / checkpoint_every {
            println!(
                "{}",
                json!({"checkpoint":table.name(),"acknowledged_inputs":to,"elapsed_s":start.elapsed().as_secs_f64()})
            );
        }
    }
    let write_elapsed = start.elapsed().as_secs_f64();
    let acknowledged = Instant::now();
    println!(
        "{}",
        json!({"stage":"load","table":table.name(),"batch_rows":batch,"offered_rate":rate,
        "offered":total,"acknowledged_inputs":total,"write_response_rows":accepted,
        "acknowledged_inputs_per_second":total as f64/write_elapsed,"elapsed_s":write_elapsed,
        "late_dispatches_over_5ms":late,
        "generation_us":quantiles(encode),"serialization_us":quantiles(serialized),"after_dispatch_us":quantiles(latencies),
        "dispatch_lag_us":quantiles(dispatch_lag),
        "scheduled_to_ack_us":quantiles(scheduled)})
    );
    Ok(acknowledged)
}

async fn wait_for_count(conn: &mut Session, relation: &str, expected: u64) -> Result<u64> {
    wait_for_count_bounded(conn, relation, expected, expected).await
}

async fn wait_for_count_bounded(
    conn: &mut Session,
    relation: &str,
    expected: u64,
    upper_bound: u64,
) -> Result<u64> {
    let sql = format!("SELECT {} FROM {relation}", conn.as_string("count(*)"));
    let started = Instant::now();
    loop {
        let visible: u64 = conn.scalar(&sql).await?.parse()?;
        if visible == expected {
            return Ok(visible);
        }
        ensure!(
            visible <= upper_bound && started.elapsed() < Duration::from_secs(30),
            "unexpected visible rows in {relation}: {visible} expected {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn chart(
    conn: &mut Session,
    series: i64,
    before: Option<(i64, i64)>,
    count: usize,
    window: Option<(i64, i64)>,
) -> Result<Vec<Row>> {
    let relation = conn.relation(Table::Candles);
    let before = before
        .map(|(ts, id)| {
            let ts = conn.time(ts);
            format!("AND (ts < {ts} OR (ts = {ts} AND id < {id}))")
        })
        .unwrap_or_default();
    let bounds = window
        .map(|(from, until)| {
            format!(
                "AND ts >= {} AND ts < {}",
                conn.time(from),
                conn.time(until)
            )
        })
        .unwrap_or_default();
    let subquery = format!(
        "(SELECT ts,id,rev,series,kind,ticks,units,detail,
        row_number() OVER (PARTITION BY ts,id ORDER BY rev DESC) AS rank FROM {relation}
        WHERE series = {series} {before} {bounds}) AS history_page"
    );
    conn.records(
        &subquery,
        &format!("WHERE rank = 1 AND kind = 1 ORDER BY ts DESC,id DESC LIMIT {count}"),
    )
    .await
}

async fn raw_page(
    conn: &mut Session,
    series: i64,
    count: usize,
    shape: Shape,
    prefix: u64,
) -> Result<Vec<Row>> {
    let relation = conn.relation(Table::Observations);
    let from = conn.time(model::observed_time(0));
    let until = conn.time(model::observed_time(prefix - 1) + 1);
    conn.records(&relation,&format!(
        "WHERE series = {series} AND ts >= {from} AND ts < {until} AND {} ORDER BY ts DESC,id DESC LIMIT {count}",
        shape.predicate()
    )).await
}

async fn verify(conn: &mut Session, observations: u64, candles: u64) -> Result<()> {
    let started = Instant::now();
    let expected_revs = candles.div_ceil(14) * 2;
    for (table, count, expected) in [
        (Table::Observations, observations, observations),
        (Table::Candles, candles, candles + expected_revs),
    ] {
        let relation = conn.relation(table);
        wait_for_count(conn, &relation, expected).await?;
        let mut digest = Vec::new();
        for from in (0..count).step_by(10000) {
            let to = (from + 10000).min(count);
            let expected = match table {
                Table::Observations => (from..to).map(source).collect::<Vec<_>>(),
                Table::Candles => candle_history(from..to).collect(),
            };
            let time_bounds = if matches!(table, Table::Observations) {
                let lo = conn.time(model::observed_time(from));
                let hi = conn.time(model::observed_time(to - 1));
                format!("AND ts >= {lo} AND ts <= {hi}")
            } else {
                String::new()
            };
            let actual = conn
                .records(
                    &relation,
                    &format!("WHERE id > {from} AND id <= {to} {time_bounds} ORDER BY id,rev"),
                )
                .await?;
            reconcile(&expected, &actual)?;
            digest.push(hash(actual));
        }
        println!(
            "{}",
            json!({"stage":"row_oracle","table":table.name(),"expected_rows":expected,
            "chunk_sha256":digest,"elapsed_s":started.elapsed().as_secs_f64()})
        );
    }
    verify_query_paths(conn, observations, candles).await?;
    Ok(())
}

async fn verify_chart_window(conn: &mut Session, candles: u64, series: i64) -> Result<()> {
    let lane: Vec<_> = match series {
        1 => candle_history((1..candles.min(42000)).step_by(14)).collect(),
        14 => candle_history(candles.saturating_sub(1500).max(42000)..candles).collect(),
        _ => anyhow::bail!("chart probe supports fixture series 1 and 14"),
    };
    let expected = model::latest(&lane, series, (i64::MAX, i64::MAX), 1000);
    ensure!(
        expected.len() == 1000,
        "chart fixture needs a complete 1,000-row page"
    );
    let day = 86_400_000_000;
    let from = expected.last().unwrap().ts.div_euclid(day) * day;
    let until = (expected[0].ts.div_euclid(day) + 1) * day;
    for window in [None, Some((from, until))] {
        reconcile(&expected, &chart(conn, series, None, 1000, window).await?)?;
    }
    println!(
        "{}",
        json!({"stage":"chart_window_oracle","verified":true,
        "rows":expected.len(),"series":series,"from_us":from,"until_us":until,"sha256":hash(expected)})
    );
    Ok(())
}

async fn verify_query_paths(conn: &mut Session, observations: u64, candles: u64) -> Result<()> {
    let started = Instant::now();
    let lanes = if candles > 42000 { 15 } else { 14 };
    for series in 0..lanes {
        let lane = if series == 14 {
            candle_history(candles.saturating_sub(256).max(42000)..candles).collect::<Vec<_>>()
        } else {
            let end = candles
                .min(42000)
                .saturating_sub(series as u64)
                .div_ceil(14);
            candle_history((end.saturating_sub(256)..end).map(|step| step * 14 + series as u64))
                .collect()
        };
        let expected = model::latest(&lane, series, (i64::MAX, i64::MAX), 200);
        let first = chart(conn, series, None, 100, None).await?;
        reconcile(&expected[..expected.len().min(100)], &first)?;
        if let Some(last) = first.last() {
            let prior = chart(conn, series, Some((last.ts, last.id)), 100, None).await?;
            reconcile(&expected[first.len()..], &prior)?;
        }
    }
    let obs = conn.relation(Table::Observations);
    let expected: i128 = (0..observations)
        .map(source)
        .filter(|r| r.series == 0 && r.kind == 1)
        .map(|r| r.units.unwrap().parse::<i128>().unwrap())
        .sum();
    let aggregate = conn
        .scalar(&format!(
            "SELECT {} FROM {obs} WHERE series=0 AND kind=1",
            conn.as_string("coalesce(sum(units),0)")
        ))
        .await?;
    ensure!(
        aggregate.parse::<i128>()? == expected,
        "aggregate differed from reference"
    );
    for shape in [
        Shape::Replay,
        Shape::Trades,
        Shape::Quotes,
        Shape::Depth,
        Shape::Index,
        Shape::OpenInterest,
        Shape::SessionVolume,
    ] {
        let expected = (0..observations)
            .rev()
            .map(source)
            .filter(|r| r.series == 0 && shape.matches_kind(r.kind))
            .take(100)
            .collect::<Vec<_>>();
        reconcile(
            &expected,
            &raw_page(conn, 0, 100, shape, observations).await?,
        )?;
    }
    println!(
        "{}",
        json!({"stage":"query_oracle","chart_lanes":lanes,"pages_per_lane":2,"trade_units_series_zero":aggregate,
        "verified":true,"raw_shapes":7,"elapsed_s":started.elapsed().as_secs_f64()})
    );
    Ok(())
}

fn reconcile(expected: &[Row], actual: &[Row]) -> Result<()> {
    ensure!(
        expected.len() == actual.len(),
        "expected {} rows, received {}",
        expected.len(),
        actual.len()
    );
    if let Some((a, b)) = expected.iter().zip(actual).find(|(a, b)| a != b) {
        anyhow::bail!(
            "oracle differed at ({},{}): expected {a:?}, observed {b:?}",
            a.id,
            a.rev
        );
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct ReadQuery {
    count: usize,
    series: i64,
    shape: Shape,
    prefix: u64,
    window: Option<(i64, i64)>,
}

async fn read(db: Database, samples: usize, readers: usize, query: ReadQuery) -> Result<()> {
    let ReadQuery {
        count,
        series,
        shape,
        prefix,
        window,
    } = query;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..readers {
        let mut conn = db.session().await?;
        tasks.spawn(async move {
            let start = tokio::time::Instant::now();
            let mut results = Vec::with_capacity(samples);
            for step in 0..samples {
                let due = start + Duration::from_millis(step as u64 * 50);
                tokio::time::sleep_until(due).await;
                let dispatch = Instant::now();
                let lag = dispatch.saturating_duration_since(due.into()).as_micros();
                let result = if matches!(shape, Shape::Chart) {
                    chart(&mut conn, series, None, count, window).await
                } else {
                    raw_page(&mut conn, series, count, shape, prefix).await
                };
                let actual = dispatch.elapsed().as_micros();
                let scheduled = due.elapsed().as_micros();
                match result {
                    Ok(rows) if !rows.is_empty() => {
                        results.push((actual, scheduled, rows.len(), lag))
                    }
                    Ok(_) => eprintln!("empty chart sample {step}"),
                    Err(error) => eprintln!("failed chart sample {step}: {error:#}"),
                }
            }
            results
        });
    }
    let mut data = Vec::new();
    while let Some(result) = tasks.join_next().await {
        data.extend(result.context("reader task")?);
    }
    println!(
        "{}",
        json!({"stage":"read","shape":format!("{shape:?}"),"requested":count,"series":series,"readers":readers,"attempts":samples*readers,
        "completed":data.len(),"failed":samples*readers-data.len(),"delivered_rows":data.iter().map(|p|p.2).sum::<usize>(),
        "after_dispatch_us":quantiles(data.iter().map(|p|p.0).collect()),
        "dispatch_lag_us":quantiles(data.iter().map(|p|p.3).collect()),"window_us":window,
        "scheduled_us":quantiles(data.iter().map(|p|p.1).collect())})
    );
    ensure!(data.len() == samples * readers, "failed chart requests");
    Ok(())
}

fn quantiles(mut values: Vec<u128>) -> Value {
    values.sort_unstable();
    let at = |n| {
        values
            .len()
            .checked_mul(n)
            .and_then(|i| i.div_ceil(1000).checked_sub(1))
            .map(|i| values[i])
    };
    json!({"n":values.len(),"p50":at(500),"p95":at(950),"p99":at(990),
        "p99_9":if values.len()>=1000 {at(999)} else {None},"max":values.last()})
}
