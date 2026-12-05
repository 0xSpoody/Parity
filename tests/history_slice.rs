use std::{
    collections::BTreeMap,
    io::Write as _,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use chrono::{DateTime, TimeDelta, Utc};
use parity_db::{
    analytics::{Ohlc, Phase},
    history::{
        Capture, DrainOptions, Evidence, Frame, GapReason, History, Journal, ObservationId,
        Payload, Quality, SegmentOptions, Spool, Trade, stream_capture, synthetic::Fixture,
    },
    market_data::synthetic::{Config, Synthetic},
};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use uuid::Uuid;

fn time() -> DateTime<Utc> {
    DateTime::from_timestamp(1_769_904_000, 0).unwrap()
}

fn fixture() -> Fixture {
    Fixture::new(
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        time(),
        time() + TimeDelta::seconds(3),
    )
    .unwrap()
}

fn sample_trade(epoch: Uuid, sequence: u64, exchange: DateTime<Utc>) -> Trade {
    Trade {
        id: ObservationId::SourceSequence {
            scope: epoch,
            sequence,
        },
        exchange,
        provider: None,
        received: exchange,
        trading_date: exchange.date_naive(),
        price: 20_000,
        quantity: 7,
    }
}

fn stream_to_disk(capture: &Capture, trade: Trade, count: usize) {
    for _ in 0..count {
        capture.offer(Frame::data(Some(trade), vec![]));
    }
}

#[test]
#[ignore = "subprocess fixture used by isolated_vertical_slice"]
fn history_capture_crash_child() {
    let path =
        std::path::PathBuf::from(std::env::var_os("PARITY_HISTORY_SLICE_CRASH_FIXTURE").unwrap());
    let mut epoch = fixture().epoch;
    epoch.series.specification = Uuid::new_v4();
    let capture = parity_db::history::capture(&path, epoch.clone(), 128, 8192).unwrap();
    let trade = sample_trade(epoch.epoch, 1, epoch.from);
    assert!(capture.offer(Frame::data(Some(trade), vec![])));
    let deadline = Instant::now() + Duration::from_secs(8);
    while capture.durable_through() < 1 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    std::fs::write(path.with_extension("ready"), b"1").unwrap();
    std::thread::sleep(Duration::from_secs(15));
    panic!("parent did not terminate capture fixture");
}

fn kill_after_durable_prefix(path: &std::path::Path) -> anyhow::Result<()> {
    kill_at_marker(path, "history_capture_crash_child", None)
}

fn kill_at_marker(path: &std::path::Path, test: &str, phase: Option<&str>) -> anyhow::Result<()> {
    let mut command = Command::new(std::env::current_exe()?);
    if let Some(phase) = phase {
        command.env("PARITY_HISTORY_SEGMENT_PHASE", phase);
    }
    let mut child = command
        .args(["--ignored", "--exact", test])
        .env("PARITY_HISTORY_SLICE_CRASH_FIXTURE", path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let marker = path.with_extension("ready");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.exists() && Instant::now() < deadline {
        if child.try_wait()?.is_some() {
            anyhow::bail!("capture fixture exited before its durable acknowledgement");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill()?;
    assert!(!child.wait()?.success());
    assert_eq!(std::fs::read(marker)?, b"1");
    Ok(())
}

#[test]
#[ignore = "subprocess fixture used by isolated_continuous_history"]
fn history_segment_crash_child() {
    let path =
        std::path::PathBuf::from(std::env::var_os("PARITY_HISTORY_SLICE_CRASH_FIXTURE").unwrap());
    let phase = std::env::var("PARITY_HISTORY_SEGMENT_PHASE").unwrap();
    let terminal = phase == "terminal_pending";
    let fixture = continuous_fixture();
    let marker = path.with_extension("ready");
    let (_, capture) = stream_capture(
        &path,
        fixture.epoch.clone(),
        8,
        SegmentOptions {
            group_frames: 1,
            ..SegmentOptions::default()
        },
        move |event| {
            if (terminal
                && event["terminal"] == true
                && event["journal_phase"] == "synced_unpublished")
                || event["journal_phase"] == phase
                || (phase == "published" && event.get("journal_publish").is_some())
            {
                std::fs::write(&marker, b"1").unwrap();
                std::thread::sleep(Duration::from_secs(15));
            }
        },
    )
    .unwrap();
    assert!(capture.offer(Frame::data(
        Some(sample_trade(fixture.epoch.epoch, 1, fixture.epoch.from)),
        vec![]
    )));
    if terminal {
        capture.finish(true).unwrap();
        panic!("parent did not terminate pending terminal control");
    }
    std::thread::sleep(Duration::from_secs(15));
    panic!("parent did not terminate segmented capture fixture");
}

#[test]
fn journal_corruption_and_unclean_end_fail_or_account_explicitly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unfinished");
    let fixture = fixture();
    drop(Journal::create(&path, fixture.epoch.clone(), 4096).unwrap());
    let mut reopened = Journal::open(&path).unwrap();
    reopened.recover().unwrap();
    let terminal = reopened.read_batch().unwrap();
    assert_eq!(
        terminal,
        [(1, Frame::close(Some(GapReason::ProducerStopped)))]
    );
    drop(reopened);

    let corrupt = dir.path().join("corrupt");
    let capture = fixture.capture(&corrupt, 128, 8192).unwrap();
    stream_to_disk(&capture, sample_trade(fixture.epoch.epoch, 1, time()), 1);
    assert_eq!(capture.finish(true).unwrap(), 2);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&corrupt)
        .unwrap();
    file.write_all(&[6, 1]).unwrap();
    drop(file);
    assert!(
        Journal::open(&corrupt)
            .unwrap()
            .recover()
            .unwrap_err()
            .to_string()
            .contains("torn")
    );

    let bytes = std::fs::read(&corrupt).unwrap();
    let flip = dir.path().join("bad-digest");
    let mut bytes = bytes[..bytes.len() - 2].to_vec();
    let index = bytes.len() - 3;
    bytes[index] ^= 1;
    std::fs::write(&flip, bytes).unwrap();
    assert!(
        Journal::open(&flip)
            .unwrap()
            .recover()
            .unwrap_err()
            .to_string()
            .contains("checksum")
    );
}

#[test]
fn spool_capacity_preserves_prefix_and_live_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("small");
    let mut capture_fixture = fixture();
    let capture = capture_fixture.capture(&path, 8192, 2048).unwrap();
    let observed = capture_fixture.run(3000, 1000, Some(&capture)).unwrap();
    let baseline = fixture().run(3000, 1000, None).unwrap();
    assert_eq!(observed.applied_trades, baseline.applied_trades);
    assert_eq!(observed.live_digest, baseline.live_digest);
    let through = capture.finish(true).unwrap();
    assert!(through > 1 && through < observed.applied_trades as i64);
    let mut journal = Journal::open(&path).unwrap();
    let frames = journal.read_batch().unwrap();
    assert_eq!(
        frames.last().unwrap(),
        &(through, Frame::close(Some(GapReason::SpoolFull)))
    );
    assert!(std::fs::metadata(&path).unwrap().len() <= 2048);
}

#[test]
fn capture_rejects_an_unbounded_frame_before_enqueue() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounded");
    let fixture = fixture();
    let capture = fixture.capture(&path, 2, 8192).unwrap();
    let oversized = Vec::with_capacity(1024);
    assert!(!capture.offer(Frame::data(
        Some(sample_trade(fixture.epoch.epoch, 1, time())),
        oversized
    )));
    assert_eq!(capture.finish(true).unwrap(), 1);
    assert_eq!(
        Journal::open(&path).unwrap().read_batch().unwrap(),
        [(1, Frame::close(Some(GapReason::SourceDiscontinuity)))]
    );
}

fn oracle(epoch: Uuid, start: DateTime<Utc>) -> Vec<Trade> {
    let fixture = Synthetic::new(
        Config {
            instruments: 1,
            events: 3000,
            rate: 1000,
            trade_share: 100,
            depth_every: 0,
            ..Config::default()
        },
        start.date_naive(),
        Some(start),
    )
    .unwrap();
    // Parse the generated wire evidence independently of Scratch, the engine and Bridge.
    fixture
        .filter(|record| record.bytes()[0] == 3)
        .map(|record| {
            let bytes = record.bytes();
            let int = |at| i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
            let exchange = DateTime::from_timestamp_micros(int(17)).unwrap();
            Trade {
                id: ObservationId::SourceSequence {
                    scope: epoch,
                    sequence: int(5) as u64,
                },
                exchange,
                provider: None,
                received: start + TimeDelta::from_std(record.due).unwrap(),
                trading_date: start.date_naive(),
                price: int(31),
                quantity: int(39),
            }
        })
        .collect()
}

async fn verify_legacy_quote(options: &PgConnectOptions, db: &mut History) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("current");
    let mut fixture = fixture();
    let capture = fixture.capture(&path, 128, 64 * 1024)?;
    fixture.mixed(
        12,
        100,
        Evidence {
            currency: None,
            multiplier: None,
            permission: Uuid::new_v4(),
            quality: Quality::Observed,
        },
        Some(&capture),
    )?;
    capture.finish(true)?;
    let quote = Journal::open(&path)?
        .read_batch()?
        .into_iter()
        .map(|(_, frame)| frame)
        .find(|frame| {
            matches!(
                frame.observation.as_deref().map(|r| &r.payload),
                Some(Payload::QuoteSnapshot { .. })
            )
        })
        .expect("mixed fixture has a cash quote");
    let mut epoch = fixture.epoch;
    epoch.series.specification = Uuid::new_v4();
    let mut legacy = serde_json::to_value(&quote)?;
    legacy["observation"]["payload"]["interest"] = serde_json::Value::Null;
    let digest = Sha256::digest(serde_json::to_vec(&legacy)?);
    let path = dir.path().join("acknowledged-legacy");
    drop(Journal::create(&path, epoch.clone(), 8192)?);
    let record = serde_json::to_vec(&serde_json::json!({"position": 1, "frame": legacy}))?;
    let mut spool = std::fs::OpenOptions::new().append(true).open(&path)?;
    spool.write_all(&(u32::try_from(record.len())?).to_le_bytes())?;
    spool.write_all(&Sha256::digest(&record))?;
    spool.write_all(&record)?;
    spool.sync_all()?;
    drop(spool);

    db.persist(&epoch, &[(1, quote.clone())]).await?;
    let mut inspect = PgConnection::connect_with(options).await?;
    sqlx::query(
        "UPDATE history_slice.receipt SET body=$1,digest=$2 WHERE stream=$3 AND position=1",
    )
    .bind(&legacy)
    .bind(&digest[..])
    .bind(epoch.stream)
    .execute(&mut inspect)
    .await?;
    sqlx::query("UPDATE history_slice.observation_identity SET body=$1 WHERE stream=$2")
        .bind(&legacy["observation"])
        .bind(epoch.stream)
        .execute(&mut inspect)
        .await?;
    let frames = Journal::open(&path)?.read_batch()?;
    assert_eq!(db.persist(&epoch, &frames).await?.through, 1);
    assert_eq!(db.persist(&epoch, &[(2, quote.clone())]).await?.through, 2);
    db.reuse_staging().await?;
    assert_eq!(db.persist(&epoch, &[(3, quote.clone())]).await?.through, 3);

    let mut altered = quote;
    let record = altered.observation.as_deref_mut().unwrap();
    let Payload::QuoteSnapshot { volume, .. } = &mut record.payload else {
        unreachable!()
    };
    *volume = Some(volume.unwrap_or(0) + record.precision.step);
    let failure = db.persist(&epoch, &[(4, altered)]).await.unwrap_err();
    assert!(failure.to_string().contains("same observation identity"));
    assert_eq!(db.confirmed(&epoch).await?.unwrap().through, 3);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM history_slice.observation_identity WHERE stream=$1",
    )
    .bind(epoch.stream)
    .fetch_one(&mut inspect)
    .await?;
    assert_eq!(count, 1);
    println!(
        "PASS legacy cash quote journal and acknowledged receipt replay without changing the immutable observation identity"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "uses the fresh disposable TimescaleDB launcher"]
async fn isolated_vertical_slice() -> anyhow::Result<()> {
    let options: sqlx::postgres::PgConnectOptions =
        std::env::var("PARITY_HISTORY_SLICE_URL")?.parse()?;
    let mut db = History::connect(options.clone()).await?;
    db.migrate().await?;
    verify_legacy_quote(&options, &mut db).await?;
    let dir = tempfile::tempdir()?;
    let interrupted = dir.path().join("interrupted");
    kill_after_durable_prefix(&interrupted)?;
    let killed = Journal::open(&interrupted)?.epoch().clone();
    let recovered = db.replay(&interrupted).await?;
    assert!(recovered.sealed);
    assert_eq!(recovered.through, 2);
    assert_eq!(recovered.gap, Some(GapReason::ProducerStopped));
    assert_eq!(
        db.observations(killed.stream, killed.from, killed.until, 20)
            .await?,
        [sample_trade(killed.epoch, 1, killed.from)]
    );
    assert_eq!(db.replay(&interrupted).await?, recovered);
    let path = dir.path().join("first");
    let mut fixture = fixture();
    let expected = oracle(fixture.epoch.epoch, fixture.epoch.from);
    let capture = fixture.capture(&path, 8192, 16 * 1024 * 1024)?;
    let measured = fixture.run(3000, 1000, Some(&capture))?;
    let through = capture.finish(true)?;
    assert_eq!(measured.applied_trades, expected.len() as u64);
    let mut journal = Journal::open(&path)?;
    let first = journal.read_batch()?;
    let prefix = db.persist(&fixture.epoch, &first).await?;
    assert_eq!(prefix.through, 128);
    assert!(!prefix.sealed);
    // Restart the storage client while preserving the spool and committed prefix.
    drop(journal);
    drop(db);
    let mut db = History::connect(options).await?;
    db.reuse_staging().await?;
    let progress = db.replay(&path).await?;
    assert_eq!(progress.through, through);
    assert!(progress.sealed && progress.gap.is_none());
    assert_eq!(db.replay(&path).await?, progress);
    let read = db
        .observations(
            fixture.epoch.stream,
            fixture.epoch.from,
            fixture.epoch.until,
            10_000,
        )
        .await?;
    assert_eq!(read, expected);
    assert!(
        read.windows(2).any(|p| p[0].price == p[1].price
            && p[0].quantity == p[1].quantity
            && p[0].id != p[1].id)
    );

    let editions = db
        .editions(
            fixture.epoch.stream,
            fixture.epoch.from,
            fixture.epoch.until,
            200,
        )
        .await?;
    let latest: BTreeMap<_, _> = editions
        .iter()
        .map(|row| (row.revision.key.start, row.revision.value.unwrap()))
        .collect();
    let mut buckets = BTreeMap::<_, Vec<Trade>>::new();
    for trade in expected {
        buckets
            .entry(DateTime::from_timestamp(trade.exchange.timestamp(), 0).unwrap())
            .or_default()
            .push(trade);
    }
    assert_eq!(latest.len(), buckets.len());
    for (key, bucket) in buckets {
        let seen = latest[&key];
        let versions: Vec<_> = editions
            .iter()
            .filter(|row| row.revision.key.start == key)
            .collect();
        assert_eq!(versions.len(), 2);
        assert!(versions[0].edition < versions[1].edition);
        assert_eq!(
            versions[0].revision.value.unwrap().phase,
            Phase::Provisional
        );
        assert_eq!(versions[0].revision.value.unwrap().prices, seen.prices);
        assert_eq!(versions[0].revision.value.unwrap().volume, seen.volume);
        assert_eq!(seen.phase, Phase::Final);
        assert_eq!(
            seen.prices,
            Ohlc {
                open: bucket.first().unwrap().price,
                high: bucket.iter().map(|t| t.price).max().unwrap(),
                low: bucket.iter().map(|t| t.price).min().unwrap(),
                close: bucket.last().unwrap().price,
            }
        );
        assert_eq!(
            seen.volume.confirmed,
            Some(bucket.iter().map(|t| i128::from(t.quantity)).sum())
        );
        assert_eq!(seen.trade_count, Some(bucket.len() as u64));
    }

    let mut new = Fixture::new(
        fixture.epoch.stream,
        Uuid::new_v4(),
        Some(fixture.epoch.epoch),
        fixture.epoch.until,
        fixture.epoch.until + TimeDelta::seconds(3),
    )?;
    assert_ne!(
        new.epoch.catalog_generation,
        fixture.epoch.catalog_generation
    );
    let next_path = dir.path().join("next");
    let capture = new.capture(&next_path, 8192, 16 * 1024 * 1024)?;
    new.run(3000, 1000, Some(&capture))?;
    capture.finish(true)?;
    db.replay(&next_path).await?;
    let next = db
        .editions(new.epoch.stream, new.epoch.from, new.epoch.until, 200)
        .await?;
    assert!(next.first().unwrap().edition > editions.last().unwrap().edition);
    assert_eq!(db.replay(&path).await?, progress);
    let retired = db
        .persist(&fixture.epoch, &[(through + 1, Frame::close(None))])
        .await
        .unwrap_err();
    assert!(retired.to_string().contains("retired"));
    assert_eq!(
        db.editions(
            fixture.epoch.stream,
            fixture.epoch.from,
            fixture.epoch.until,
            200
        )
        .await?,
        editions
    );

    let mut bad = new.epoch.clone();
    bad.epoch = Uuid::new_v4();
    bad.predecessor = Some(new.epoch.epoch);
    assert!(
        db.persist(&bad, &[(1, Frame::close(None))])
            .await
            .unwrap_err()
            .to_string()
            .contains("overlaps")
    );

    let mut epoch = fixture::fresh_epoch();
    epoch.series.specification = Uuid::new_v4();
    epoch.until += TimeDelta::days(15);
    let t = sample_trade(epoch.epoch, 12, epoch.from);
    let equal = Trade {
        id: ObservationId::Capture {
            epoch: epoch.epoch,
            ordinal: 7,
        },
        ..t
    };
    let consecutive = |trades: &[Trade]| {
        trades
            .iter()
            .enumerate()
            .map(|(i, t)| (i as i64 + 1, Frame::data(Some(*t), vec![])))
            .collect::<Vec<_>>()
    };
    let initial = consecutive(&[t, equal]);
    assert_eq!(db.persist(&epoch, &initial).await?.through, 2);
    assert_eq!(
        db.persist(&epoch, &[(3, Frame::data(Some(t), vec![]))])
            .await?
            .through,
        3
    );
    let conflict = Trade {
        price: t.price + 1,
        ..t
    };
    let across_chunk = Trade {
        exchange: t.exchange + TimeDelta::days(9),
        ..t
    };
    let valid = sample_trade(epoch.epoch, 15, epoch.from + TimeDelta::days(8));
    for changed in [conflict, across_chunk] {
        assert!(
            db.persist(
                &epoch,
                &[
                    (4, Frame::data(Some(valid), vec![])),
                    (5, Frame::data(Some(changed), vec![])),
                ]
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("different time or body")
        );
        assert_eq!(db.persist(&epoch, &initial).await?.through, 3);
        assert_eq!(
            db.observations(epoch.stream, epoch.from, epoch.until, 100)
                .await?
                .len(),
            2
        );
    }
    assert!(
        db.persist(&epoch, &[(2, Frame::data(Some(t), vec![]))])
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt conflict")
    );
    let explicit = db
        .persist(
            &epoch,
            &[(4, Frame::close(Some(GapReason::SourceDiscontinuity)))],
        )
        .await?;
    assert_eq!(explicit.gap, Some(GapReason::SourceDiscontinuity));
    assert!(explicit.sealed);

    let mut nanos = crate::fixture().epoch;
    nanos.series.specification = Uuid::new_v4();
    let time = nanos.from + TimeDelta::nanoseconds(901);
    let trade = sample_trade(nanos.epoch, 1, time);
    db.persist(
        &nanos,
        &[
            (1, Frame::data(Some(trade), vec![])),
            (2, Frame::close(None)),
        ],
    )
    .await?;
    assert_eq!(
        db.observations(
            nanos.stream,
            nanos.from,
            nanos.from + TimeDelta::microseconds(1),
            10
        )
        .await?,
        [trade]
    );
    Ok(())
}

mod fixture {
    pub(super) fn fresh_epoch() -> parity_db::history::Epoch {
        super::fixture().epoch
    }
}

fn continuous_fixture() -> Fixture {
    let mut fixture = fixture();
    // An independently scoped synthetic series for each spool in the same disposable database.
    fixture.epoch.series.specification = Uuid::new_v4();
    fixture
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "uses the fresh disposable TimescaleDB launcher"]
async fn isolated_continuous_history() -> anyhow::Result<()> {
    let option: sqlx::postgres::PgConnectOptions =
        std::env::var("PARITY_HISTORY_SLICE_URL")?.parse()?;
    let mut db = History::connect(option.clone()).await?;
    db.migrate().await?;
    let path = tempfile::tempdir()?;
    // Construct the normal fixture without modifying the series coming from analytics.
    let mut fixture = fixture();
    let spool_path = path.path().join("continuous");
    let (spool, capture) = stream_capture(
        &spool_path,
        fixture.epoch.clone(),
        8192,
        SegmentOptions {
            max_segments: 64,
            age_ms: 80,
            ..SegmentOptions::default()
        },
        |_| {},
    )?;
    let expected = oracle(fixture.epoch.epoch, fixture.epoch.from);
    let manifest = fixture.epoch.clone();
    let reader = spool
        .clone()
        .spawn_drain(option.clone(), DrainOptions::default(), |_| {})?;
    let producer = tokio::task::spawn_blocking(move || {
        let result = fixture.run_paced(3000, 1000, Some(&capture));
        let through = capture.finish(result.is_ok())?;
        Ok::<_, anyhow::Error>((result?, through))
    });
    let mut observed_before_seal = false;
    for _ in 0..60 {
        if db
            .confirmed(&manifest)
            .await?
            .is_some_and(|p| p.through > 0 && !p.sealed)
        {
            observed_before_seal = !producer.is_finished();
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let (sample, synced) = producer.await??;
    let result = reader.join().expect("history reader")?;
    assert!(
        observed_before_seal,
        "drainer did not make progress with producer still running"
    );
    assert!(result.sealed && result.gap.is_none() && result.reclaimed_segments > 1);
    assert_eq!(result.through, synced);
    assert_eq!(result.verified_trade_frames, sample.applied_trades);
    let saved = db
        .observations(manifest.stream, manifest.from, manifest.until, 4000)
        .await?;
    assert_eq!(saved, expected);
    let revisions = db
        .editions(manifest.stream, manifest.from, manifest.until, 20)
        .await?;
    assert_eq!(revisions.len(), 6);
    assert_eq!(result.verified_editions, revisions.len() as u64);
    let (pairs, remainder) = revisions.as_chunks::<2>();
    assert!(remainder.is_empty());
    for [provisional, finalised] in pairs {
        assert_eq!(
            provisional.revision.value.unwrap().phase,
            Phase::Provisional
        );
        assert_eq!(finalised.revision.value.unwrap().phase, Phase::Final);
        assert!(finalised.edition > provisional.edition);
    }
    assert_eq!(
        Spool::open(&spool_path)?
            .drain(option.clone(), DrainOptions::default(), |_| {})
            .await?
            .through,
        synced
    );

    // Stop the drainer after syncing the local database witness and before removing its segment.
    let other = continuous_fixture();
    let with_mark = path.path().join("marked");
    let (spool, capture) = stream_capture(
        &with_mark,
        other.epoch.clone(),
        8,
        SegmentOptions::default(),
        |_| {},
    )?;
    let trade = sample_trade(other.epoch.epoch, 17, other.epoch.from);
    assert!(capture.offer(Frame::data(Some(trade), vec![])));
    assert_eq!(capture.finish(true)?, 2);
    let interrupted = spool.spawn_drain(option.clone(), DrainOptions::default(), |event| {
        assert!(
            event.get("reclaim_marked").is_none(),
            "reclamation interruption"
        );
    })?;
    assert!(interrupted.join().is_err());
    let already = db.confirmed(&other.epoch).await?.unwrap();
    assert_eq!(already.through, 1);
    let recovered = Spool::open(&with_mark)?
        .drain(option.clone(), DrainOptions::default(), |_| {})
        .await?;
    assert_eq!(recovered.through, 2);
    assert_eq!(recovered.verified_trade_frames, 1);
    assert_eq!(
        db.observations(other.epoch.stream, other.epoch.from, other.epoch.until, 20)
            .await?,
        [trade]
    );

    let capped = continuous_fixture();
    let path_capped = path.path().join("capped");
    let (spool, capture) = stream_capture(
        &path_capped,
        capped.epoch.clone(),
        256,
        SegmentOptions {
            max_segments: 1,
            group_frames: 1,
            ..SegmentOptions::default()
        },
        |_| {},
    )?;
    for sequence in 1..=5 {
        capture.offer(Frame::data(
            Some(sample_trade(
                capped.epoch.epoch,
                sequence,
                capped.epoch.from,
            )),
            vec![],
        ));
    }
    assert_eq!(capture.finish(true)?, 2);
    let recovered = spool.drain(option, DrainOptions::default(), |_| {}).await?;
    assert_eq!(recovered.gap, Some(GapReason::SpoolFull));
    assert_eq!(recovered.verified_trade_frames, 1);

    for (phase, expected) in [
        ("before_sync", 0),
        ("synced_unpublished", 0),
        ("published", 1),
        ("terminal_pending", 1),
    ] {
        let spool_path = path.path().join(phase);
        kill_at_marker(&spool_path, "history_segment_crash_child", Some(phase))?;
        let spool = Spool::open(&spool_path)?;
        let recovered = spool
            .drain(
                std::env::var("PARITY_HISTORY_SLICE_URL")?.parse()?,
                DrainOptions::default(),
                |_| {},
            )
            .await?;
        assert_eq!(recovered.gap, Some(GapReason::ProducerStopped));
        assert_eq!(recovered.verified_trade_frames, expected);
        assert_eq!(
            spool_path.join("producer.abandoned").exists(),
            expected == 0
        );
    }

    let corrupt = continuous_fixture();
    let corrupt_path = path.path().join("corrupt-segment");
    let (spool, capture) = stream_capture(
        &corrupt_path,
        corrupt.epoch.clone(),
        8,
        SegmentOptions::default(),
        |_| {},
    )?;
    assert!(capture.offer(Frame::data(
        Some(sample_trade(corrupt.epoch.epoch, 1, corrupt.epoch.from)),
        vec![]
    )));
    capture.finish(true)?;
    let segment = std::fs::read_dir(&corrupt_path)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("0000000000000000001-")
        })
        .unwrap();
    let mut bytes = std::fs::read(&segment)?;
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&segment, bytes)?;
    let error = spool
        .drain(
            std::env::var("PARITY_HISTORY_SLICE_URL")?.parse()?,
            DrainOptions::default(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("checksum"));
    assert!(segment.exists());
    assert!(db.confirmed(&corrupt.epoch).await?.is_none());

    let fault = continuous_fixture();
    let fault_path = path.path().join("backend-terminated");
    let (spool, capture) = stream_capture(
        &fault_path,
        fault.epoch.clone(),
        8,
        SegmentOptions::default(),
        |_| {},
    )?;
    let trade = sample_trade(fault.epoch.epoch, 1, fault.epoch.from);
    assert!(capture.offer(Frame::data(Some(trade), vec![])));
    capture.finish(true)?;
    let config: sqlx::postgres::PgConnectOptions =
        std::env::var("PARITY_HISTORY_SLICE_URL")?.parse()?;
    let mut controller = sqlx::PgConnection::connect_with(&config).await?;
    let mut lock = controller.begin().await?;
    sqlx::query("LOCK TABLE history_slice.receipt IN SHARE MODE")
        .execute(&mut *lock)
        .await?;
    let drainer = spool.spawn_drain(
        config.application_name("parity_history_transaction_fault"),
        DrainOptions::default(),
        |_| {},
    )?;
    let mut killed = false;
    for _ in 0..60 {
        sqlx::query("SELECT pg_stat_clear_snapshot()")
            .execute(&mut *lock)
            .await?;
        let blocked: Option<i32> = sqlx::query_scalar(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database()
            AND application_name='parity_history_transaction_fault' AND wait_event_type='Lock'
            AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
            AND strpos(query,'INSERT INTO history_slice.receipt') > 0",
        )
        .fetch_optional(&mut *lock)
        .await?;
        if let Some(pid) = blocked {
            killed = sqlx::query_scalar("SELECT pg_terminate_backend($1, 1000)")
                .bind(pid)
                .fetch_one(&mut *lock)
                .await?;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        killed,
        "did not intercept a database transaction during receipt creation"
    );
    assert!(db.confirmed(&fault.epoch).await?.is_none());
    assert!(
        db.observations(fault.epoch.stream, fault.epoch.from, fault.epoch.until, 5)
            .await?
            .is_empty()
    );
    lock.rollback().await?;
    let recovered = drainer.join().expect("transaction retry worker")?;
    assert!(recovered.retries >= 1);
    assert_eq!(recovered.verified_trade_frames, 1);
    assert_eq!(
        db.observations(fault.epoch.stream, fault.epoch.from, fault.epoch.until, 5)
            .await?,
        [trade]
    );
    Ok(())
}
