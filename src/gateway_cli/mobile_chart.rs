//! Derived-only chart traffic for the disposable mobile lab.
use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use chrono::{DateTime, Days, TimeDelta, Utc};
use parity_db::{analytics as a, gateway as g, history as h, market_data as m};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use tokio::sync::{RwLock, mpsc};
use uuid::Uuid;

use h::{GrantUse::*, HistoricalReader};

const WINDOW: usize = 560;
const FRAMES: [a::Timeframe; 7] = [
    a::Timeframe::Seconds(60),
    a::Timeframe::Seconds(300),
    a::Timeframe::Seconds(900),
    a::Timeframe::Seconds(3600),
    a::Timeframe::Daily,
    a::Timeframe::Weekly,
    a::Timeframe::Monthly,
];

struct Stream {
    slot: usize,
    id: a::SeriesId,
    epoch: h::Epoch,
    binding: m::Binding,
}

pub(super) struct Api {
    streams: Arc<[Stream]>,
    reader: RwLock<Arc<h::HistoryService>>,
    authority: Arc<h::HistoryService>,
    access: Arc<h::Access>,
    store_options: PgConnectOptions,
    authority_options: PgConnectOptions,
    cursor_key: [u8; 32],
}

impl Api {
    pub fn routes(
        &self,
    ) -> impl Iterator<Item = (m::Binding, g::Field, Option<a::SeriesKey>)> + '_ {
        self.streams.iter().flat_map(|row| {
            FRAMES.map(|frame| {
                (
                    row.binding,
                    g::Field::Candles(frame),
                    Some(row.epoch.series),
                )
            })
        })
    }

    pub async fn verify_display(&self) -> Result<(), h::HistoryError> {
        self.authority
            .authorize(&self.access, self.streams[0].epoch.series, Display)
            .await?;
        Ok(())
    }

    async fn reopen(&self, previous: &Arc<h::HistoryService>) {
        let Ok(mut reader) = self.reader.try_write() else {
            return;
        };
        if !Arc::ptr_eq(&reader, previous) {
            return;
        }
        let (store, authority, key) = (
            self.store_options.clone(),
            self.authority_options.clone(),
            self.cursor_key,
        );
        let runtime = tokio::runtime::Handle::current();
        let result = tokio::task::spawn_blocking(move || {
            runtime.block_on(async move {
                let service = h::HistoryService::connect(store, authority, key).await?;
                service.ready().await?;
                Ok::<_, h::HistoryError>(service)
            })
        })
        .await;
        if let Ok(Ok(service)) = result {
            *reader = Arc::new(service);
            println!("MOBILE_CHART_HISTORY reader reconnected");
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Request {
    listing: Uuid,
    frame: Option<u8>,
    cursor: Option<String>,
    limit: Option<u16>,
}

#[derive(Serialize)]
struct Row {
    start: DateTime<Utc>,
    edition: String,
    revision: String,
    candle: Option<Candle>,
}

#[derive(Serialize)]
struct Candle {
    end: DateTime<Utc>,
    trading_date: chrono::NaiveDate,
    session: Option<u32>,
    clipped: bool,
    calendar_complete: bool,
    #[serde(flatten)]
    prices: PriceStrings,
    volume: Option<String>,
    volume_complete: bool,
    phase: a::Phase,
    quality: a::Quality,
}

#[derive(Serialize)]
struct PriceStrings {
    open: String,
    high: String,
    low: String,
    close: String,
}

fn row(item: h::StoredEdition) -> Row {
    let edition = item.revision;
    Row {
        start: edition.key.start,
        edition: item.edition.to_string(),
        revision: edition.revision.to_string(),
        candle: edition.value.map(|c| Candle {
            end: c.interval.end,
            trading_date: c.interval.trading_date,
            session: c.interval.session,
            clipped: c.interval.clipped,
            calendar_complete: c.interval.calendar_complete,
            prices: PriceStrings {
                open: c.prices.open.to_string(),
                high: c.prices.high.to_string(),
                low: c.prices.low.to_string(),
                close: c.prices.close.to_string(),
            },
            volume: c.volume.confirmed.map(|q| q.to_string()),
            volume_complete: c.volume.complete,
            phase: c.phase,
            quality: c.quality,
        }),
    }
}

pub(super) async fn read(
    State(state): State<Arc<super::Mobile>>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(req): Query<Request>,
) -> Response {
    let super::RequestScope {
        id: request_id,
        scope,
    } = match state.request(&headers).await {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let answer = |status, data| super::answer(status, request_id, data);
    let error = |status, kind| answer(status, serde_json::json!({"error":kind}));
    if !state
        .market(scope)
        .await
        .is_ok_and(|listings| listings.is_none_or(|ids| ids.binary_search(&req.listing).is_ok()))
    {
        return error(StatusCode::FORBIDDEN, "history_denied");
    }
    if !state.current() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "stale_catalog");
    }
    let Some(api) = &state.charts else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "history_unavailable");
    };
    let Some(stream) = api
        .streams
        .iter()
        .find(|r| r.binding.instrument == id && r.binding.listing == Some(req.listing))
    else {
        return error(StatusCode::NOT_FOUND, "chart_unavailable");
    };
    let frame = req
        .frame
        .and_then(|i| i.checked_sub(1))
        .and_then(|i| a::Timeframe::STANDARD.get(i as usize))
        .copied()
        .unwrap_or(FRAMES[0]);
    if !FRAMES.contains(&frame) || req.frame.is_some_and(|f| !(1..=15).contains(&f)) {
        return error(StatusCode::BAD_REQUEST, "invalid_timeframe");
    }
    let epoch = &stream.epoch;
    let account_access;
    let access = if let Some(scope) = scope {
        let Ok(scoped) = h::Access::new(
            scope.account.id,
            "mobile-charts".into(),
            vec![epoch.series].into(),
            vec![QueryDerived, Display].into(),
        ) else {
            return error(StatusCode::FORBIDDEN, "history_denied");
        };
        account_access = scoped;
        &account_access
    } else {
        &*api.access
    };
    let request = h::ReadRequest {
        version: 1,
        series: epoch.series,
        shape: h::Shape::Editions(frame),
        from: epoch.from,
        until: epoch.until,
        limit: req.limit.unwrap_or(120).clamp(1, 160),
    };
    let reader = match api.reader.try_read() {
        Ok(reader) => reader.clone(),
        Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, "history_unavailable"),
    };
    let result = async {
        let grant = reader.authorize(access, epoch.series, Display).await?;
        let page = reader.read(access, request, req.cursor.as_deref()).await?;
        let gaps = if req.cursor.is_none() {
            reader
                .read(
                    access,
                    h::ReadRequest {
                        shape: h::Shape::QualityGaps,
                        limit: 24,
                        ..request
                    },
                    None,
                )
                .await?
                .items
        } else {
            vec![]
        };
        if reader.authorize(access, epoch.series, Display).await? != grant {
            return Err(h::HistoryError::Denied);
        }
        Ok((page, gaps))
    }
    .await;
    match result {
        Ok((page, gaps)) => {
            if let Some(scope) = scope {
                let current = state
                    .request(&headers)
                    .await
                    .ok()
                    .and_then(|call| call.scope);
                if current != Some(scope)
                    || !state.market(Some(scope)).await.is_ok_and(|listings| {
                        listings.is_some_and(|ids| ids.binary_search(&req.listing).is_ok())
                    })
                {
                    return error(StatusCode::FORBIDDEN, "history_denied");
                }
            }
            let rows: Vec<_> = page
                .items
                .into_iter()
                .filter_map(|i| {
                    if let h::Item::Candle(c) = i {
                        Some(row(c))
                    } else {
                        None
                    }
                })
                .collect();
            let gaps: Vec<_> = gaps
                .into_iter()
                .filter_map(|i| {
                    if let h::Item::QualityGap(g) = i {
                        Some(g)
                    } else {
                        None
                    }
                })
                .collect();
            let codes: Vec<_> = FRAMES
                .iter()
                .map(|f| 1 + a::Timeframe::STANDARD.iter().position(|c| c == f).unwrap())
                .collect();
            answer(
                StatusCode::OK,
                serde_json::json!({"rows":rows,"gaps":gaps,"cursor":page.next,
                "generation":epoch.catalog_generation,"series":epoch.series,"timezone":"Etc/UTC","frames":codes,"retained_from":page.retained_from}),
            )
        }
        Err(h::HistoryError::Denied) => error(StatusCode::FORBIDDEN, "history_denied"),
        Err(h::HistoryError::Cursor) => error(StatusCode::CONFLICT, "history_cursor"),
        Err(reason) => {
            eprintln!("MOBILE_CHART_HISTORY read failed: {reason}");
            if reason == h::HistoryError::Storage {
                api.reopen(&reader).await;
            }
            error(StatusCode::SERVICE_UNAVAILABLE, "history_unavailable")
        }
    }
}

pub(super) struct Producer {
    analytics: a::Analytics,
    streams: Arc<[Stream]>,
    notifications: std::sync::mpsc::Receiver<a::Notice>,
    delivery: a::Delivery,
    writer: mpsc::Sender<(usize, h::Frame)>,
    advanced: DateTime<Utc>,
}

fn options(env: &str) -> Result<PgConnectOptions> {
    PgConnectOptions::from_str(&std::env::var(env)?)
        .map_err(|_| anyhow::anyhow!("bad disposable history options"))
}

type WriterTask = tokio::task::JoinHandle<Result<()>>;

pub(super) async fn prepare(
    market: &m::synthetic::Session,
    bindings: &[m::Binding],
    selected: &[(Uuid, Uuid)],
) -> Result<(Option<Api>, Option<Producer>, Option<WriterTask>)> {
    if std::env::var_os("PARITY_MOBILE_HISTORY_URL").is_none() {
        return Ok((None, None, None));
    }
    let store = options("PARITY_MOBILE_HISTORY_URL")?;
    let authority = options("PARITY_MOBILE_HISTORY_AUTHORITY")?;
    // History::connect checks server edition, durability, database prefix and loopback.
    let mut writer = h::History::connect(store.clone()).await?;
    let _ = h::History::connect(authority.clone()).await?;
    writer.migrate().await?;
    writer.reuse_staging().await?;
    let mut grants = PgConnection::connect_with(&authority).await?;
    sqlx::raw_sql(include_str!("../../migrations/0001_reference_source.sql"))
        .execute(&mut grants)
        .await?;
    let source = m::synthetic::SOURCE;
    sqlx::query("INSERT INTO source.provider(id,code,name) VALUES ($1,'par2','Synthetic')")
        .bind(source.provider)
        .execute(&mut grants)
        .await?;
    sqlx::query("INSERT INTO source.dataset(id,provider_id,code,description) VALUES ($1,$2,'mobile-charts','Synthetic chart fixture')")
        .bind(source.dataset).bind(source.provider).execute(&mut grants).await?;
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT $1,code,'mobile-charts','allow','local-fixture',tstzrange(statement_timestamp()-interval '1 day',NULL,'[)')
        FROM unnest(ARRAY['receive','process','retain','derive','query-derived','display']) code")
        .bind(source.dataset).execute(&mut grants).await?;
    drop(grants);
    let now = Utc::now();
    let today = now.date_naive();
    let first = today - Days::new(28);
    let last = today + Days::new(1);
    let midnight = |day: chrono::NaiveDate| day.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let sessions: Vec<_> = (0..30)
        .map(|i| {
            let date = first + Days::new(i);
            a::Session {
                id: i as u32 + 1,
                volume_session: i as u32 + 1,
                date,
                kind: a::SessionKind::Regular,
                open: midnight(date),
                close: midnight(date + Days::new(1)),
            }
        })
        .collect();
    let calendar = Arc::new(a::Calendar::new(
        Uuid::from_u128(0x70617269747963616c),
        1,
        "Etc/UTC",
        first,
        last,
        &sessions,
    )?);
    let mut analytics = a::Analytics::new(a::Limits {
        series: 2,
        frames: 7,
        candles: 768,
        samples: 8192,
        correction_window: TimeDelta::minutes(3),
        ..Default::default()
    })?;
    let (notifications, delivery) = analytics.publication(2048)?;
    let mut streams = Vec::new();
    for (slot, &binding) in bindings.iter().enumerate() {
        let Some((_, specification)) = selected
            .iter()
            .find(|(listing, _)| binding.listing == Some(*listing))
        else {
            continue;
        };
        let config = a::SeriesConfig {
            binding,
            connection: market.engine.connection(),
            calendar: calendar.clone(),
            session_kind: a::SessionKind::Regular,
            specification: *specification,
            method: a::Method::Trades,
            clock: a::Clock::Exchange,
            complete_trades: true,
            minimum_seconds: 60,
            frames: FRAMES.to_vec(),
        };
        let epoch = h::Epoch {
            stream: Uuid::new_v4(),
            epoch: Uuid::new_v4(),
            predecessor: None,
            series: config.identity(),
            catalog_generation: binding.catalog_generation,
            catalog_version: binding.catalog_version,
            from: midnight(first),
            until: midnight(last + Days::new(1)),
            backfill: None,
        };
        let id = analytics.register(config)?;
        analytics.coverage(id, epoch.from)?;
        streams.push(Stream {
            slot,
            id,
            epoch,
            binding,
        });
    }
    ensure!(streams.len() == 2, "expected two chart fixture listings");
    let streams: Arc<[Stream]> = streams.into();
    let mut key = [0; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut key)
        .map_err(|_| anyhow::anyhow!("cannot initialize fixture cursor key"))?;
    let store_options = store.clone().application_name("parity-mobile-chart-query");
    let history =
        Arc::new(h::HistoryService::connect(store_options.clone(), authority.clone(), key).await?);
    history.ready().await?;
    let access = Arc::new(h::Access::new(
        Uuid::new_v4(),
        "mobile-charts".into(),
        streams.iter().map(|s| s.epoch.series).collect(),
        vec![Receive, Process, Retain, Derive, QueryDerived, Display].into(),
    )?);
    for s in streams.iter() {
        history
            .admit_capture(&access, s.epoch.series, false, true)
            .await?;
    }
    let minute = DateTime::from_timestamp((now.timestamp() / 60 - 1) * 60, 0).unwrap();
    let recent = minute - TimeDelta::minutes(WINDOW as i64);
    let mut seeds: Vec<_> = (1..28)
        .map(|i| midnight(first + Days::new(i)) + TimeDelta::hours(4))
        .filter(|at| *at < recent)
        .collect();
    seeds.extend((0..WINDOW).map(|i| recent + TimeDelta::minutes(i as i64)));
    let mut batches = vec![Vec::new(); streams.len()];
    let mut positions = vec![0; streams.len()];
    for (i, &at) in seeds.iter().enumerate() {
        analytics.advance(at)?;
        let missing = at == minute - TimeDelta::minutes(36);
        for (index, s) in streams.iter().enumerate() {
            if missing {
                let gap = a::Gap {
                    from: at,
                    until: at + TimeDelta::minutes(1),
                    kind: a::GapKind::InputLoss,
                };
                analytics.gap(s.id, gap)?;
                let mut frame = h::Frame::data(None, Vec::new());
                frame.quality_gap = Some(gap);
                positions[index] += 1;
                batches[index].push((positions[index], frame));
                continue;
            }
            let tick = s.binding.precision.tick;
            let step = s.binding.precision.step;
            let base = (1930 + (i as i64 / 9) + (i as i64 % 85 - 42).abs()) * tick;
            let close = base + ((i % 9) as i64 - 4) * tick;
            let single = at == minute - TimeDelta::minutes(22);
            let count = if single { 1 } else { 4 };
            let mut first_trade = None;
            for (j, price) in [base, base + 5 * tick, base - 5 * tick, close]
                .into_iter()
                .take(count)
                .enumerate()
            {
                let t = at + TimeDelta::seconds(1 + j as i64 * 10);
                let input = a::Input {
                    id: a::EventId {
                        connection: market.engine.connection(),
                        number: (1_u64 << 50) + i as u64 * 4 + j as u64,
                    },
                    times: m::Times {
                        exchange: Some(t),
                        provider: None,
                        received_utc: t,
                        received: Instant::now(),
                        normalized: Instant::now(),
                    },
                    trading_date: t.date_naive(),
                    value: a::Value::Trade {
                        price,
                        quantity: (3 + j as i64) * step,
                    },
                };
                analytics.apply(s.id, s.binding, input)?;
                if j == 0 {
                    first_trade = Some(input);
                }
            }
            if single || at == minute - TimeDelta::minutes(21) {
                // All streams need their trades inserted before the global watermark advances.
                corrections(&mut batches, &mut positions, &streams, &notifications)?;
                let old = first_trade.context("missing seeded trade")?;
                let replacement = (!single).then_some(a::Input {
                    value: a::Value::Trade {
                        price: base,
                        quantity: 8 * step,
                    },
                    ..old
                });
                analytics.correct(s.id, old.id, replacement)?;
            }
        }
        corrections(&mut batches, &mut positions, &streams, &notifications)?;
        for (index, batch) in batches.iter_mut().enumerate() {
            if batch.len() >= 96 {
                writer.persist(&streams[index].epoch, batch).await?;
                batch.clear();
            }
        }
    }
    analytics.advance(minute)?;
    corrections(&mut batches, &mut positions, &streams, &notifications)?;
    for (i, batch) in batches.iter().enumerate() {
        if !batch.is_empty() {
            writer.persist(&streams[i].epoch, batch).await?;
        }
    }
    let mut stats = PgConnection::connect_with(&store).await?;
    sqlx::query("ANALYZE history_slice.candle")
        .execute(&mut stats)
        .await?;
    stats.close().await?;
    println!(
        "MOBILE_CHART_HISTORY seeded_frames={positions:?} streams={}",
        streams.len()
    );
    let (tx, mut rx) = mpsc::channel::<(usize, h::Frame)>(512);
    let writer_streams = streams.clone();
    let writer_history = history.clone();
    let writer_access = access.clone();
    let runtime = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        runtime.block_on(async move {
            let mut batches = vec![Vec::new(); writer_streams.len()];
            loop {
                let first = timeout_tick(&mut rx).await;
                let closed = matches!(first, Ok(None));
                if let Ok(Some((i, frame))) = first {
                    positions[i] += 1;
                    batches[i].push((positions[i], frame));
                }
                for _ in 0..95 {
                    let Ok((i, frame)) = rx.try_recv() else {
                        break;
                    };
                    positions[i] += 1;
                    batches[i].push((positions[i], frame));
                }
                for (i, b) in batches.iter_mut().enumerate() {
                    if !b.is_empty() {
                        for attempt in 0..3 {
                            match writer_history
                                .persist(&writer_access, &mut writer, &writer_streams[i].epoch, b)
                                .await
                            {
                                Ok(_) => break,
                                Err(h::HistoryError::Busy) if attempt < 2 => {
                                    tokio::time::sleep(Duration::from_millis(25)).await
                                }
                                Err(reason) => {
                                    return Err(reason).context("persisting live chart history");
                                }
                            }
                        }
                        b.clear();
                    }
                }
                if closed {
                    break;
                }
            }
            println!("MOBILE_CHART_HISTORY durable_positions={positions:?}");
            Ok(())
        })
    });
    Ok((
        Some(Api {
            streams: streams.clone(),
            reader: RwLock::new(history.clone()),
            authority: history,
            access,
            store_options,
            authority_options: authority,
            cursor_key: key,
        }),
        Some(Producer {
            analytics,
            streams,
            notifications,
            delivery,
            writer: tx,
            advanced: minute,
        }),
        Some(task),
    ))
}

async fn timeout_tick(
    rx: &mut mpsc::Receiver<(usize, h::Frame)>,
) -> Result<Option<(usize, h::Frame)>, tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(1), rx.recv()).await
}

fn revision(notice: a::Notice) -> Option<a::HistoricalRevision> {
    match notice {
        a::Notice::Completed(key, value) => Some(a::HistoricalRevision {
            key,
            revision: value.revision,
            value: Some(value),
        }),
        a::Notice::Corrected(key, value, revision)
            if value.is_none_or(|c| c.phase != a::Phase::Active) =>
        {
            Some(a::HistoricalRevision {
                key,
                revision,
                value,
            })
        }
        _ => None,
    }
}

fn corrections(
    batches: &mut [Vec<(i64, h::Frame)>],
    positions: &mut [i64],
    streams: &[Stream],
    notifications: &std::sync::mpsc::Receiver<a::Notice>,
) -> Result<()> {
    for rev in notifications.try_iter().filter_map(revision) {
        let i = streams
            .iter()
            .position(|s| s.epoch.series == rev.key.series)
            .context("invalid chart notice")?;
        positions[i] += 1;
        batches[i].push((positions[i], h::Frame::data(None, vec![rev])));
    }
    Ok(())
}

pub(super) struct Consumer<D> {
    market: g::MarketConsumer,
    producer: Option<Producer>,
    bridge: a::Bridge<D>,
    updates: std::sync::mpsc::Receiver<a::Update>,
}

impl Consumer<fn(a::Update) -> bool> {
    pub fn new(
        market: g::MarketConsumer,
        producer: Option<Producer>,
        session: &m::synthetic::Session,
    ) -> Result<Consumer<impl FnMut(a::Update) -> bool + use<>>> {
        let (tx, updates) = std::sync::mpsc::sync_channel(64);
        let mut bridge = a::Bridge::new(2, move |update| tx.try_send(update).is_ok())?;
        if let Some(chart) = &producer {
            for stream in chart.streams.iter() {
                bridge.route(
                    session
                        .subscription(stream.slot)
                        .context("missing live chart lease")?,
                    stream.id,
                    a::Method::Trades,
                )?;
            }
        }
        Ok(Consumer {
            market,
            producer,
            bridge,
            updates,
        })
    }
}

impl<D: FnMut(a::Update) -> bool> Consumer<D> {
    pub fn start(&mut self, origin: DateTime<Utc>) -> Result<()> {
        if let Some(p) = &mut self.producer
            && origin > p.advanced
        {
            for stream in p.streams.iter() {
                p.analytics.gap(
                    stream.id,
                    a::Gap {
                        from: p.advanced,
                        until: origin,
                        kind: a::GapKind::Unavailable,
                    },
                )?;
            }
        }
        self.publish(origin)
    }

    pub fn publish(&mut self, at: DateTime<Utc>) -> Result<()> {
        let Some(p) = &mut self.producer else {
            return Ok(());
        };
        for update in self.updates.try_iter() {
            update.apply(&mut p.analytics)?;
        }
        if (at - p.advanced) >= TimeDelta::seconds(1) {
            p.analytics.advance(at)?;
            p.advanced = at;
        }
        ensure!(
            !p.delivery.needs_snapshot(),
            "chart notification continuity"
        );
        for notice in p.notifications.try_iter() {
            let (series, frame) = match notice {
                a::Notice::Active(k, _)
                | a::Notice::Completed(k, _)
                | a::Notice::Corrected(k, _, _) => (k.series, Some(k.frame)),
                a::Notice::Gap(series, _) | a::Notice::Reset(series) | a::Notice::Stale(series) => {
                    (series, None)
                }
            };
            let i = p
                .streams
                .iter()
                .position(|r| r.epoch.series == series)
                .context("unexpected live series")?;
            let durable = if let Some(rev) = revision(notice) {
                Some(h::Frame::data(None, vec![rev]))
            } else if let a::Notice::Gap(_, gap) = notice {
                let mut frame = h::Frame::data(None, vec![]);
                frame.quality_gap = Some(gap);
                Some(frame)
            } else {
                None
            };
            if let Some(durable) = durable {
                p.writer
                    .try_send((i, durable))
                    .map_err(|_| anyhow::anyhow!("chart history queue unavailable"))?;
            }
            let frames = frame
                .as_ref()
                .map_or(FRAMES.as_slice(), std::slice::from_ref);
            for &frame in frames {
                ensure!(
                    self.market.sink.submit(
                        g::Update::Candle {
                            generation: p.streams[i].binding.catalog_generation,
                            notice,
                            frame
                        },
                        Some(Instant::now())
                    ),
                    "chart gateway ingress exhausted"
                );
            }
        }
        Ok(())
    }
}

impl<D: FnMut(a::Update) -> bool> m::Consumer for Consumer<D> {
    fn consume(&mut self, b: m::Binding, event: &m::Event<'_>, at: Instant) -> bool {
        self.bridge.consume(b, event, at) & self.market.consume(b, event, at)
    }
}
