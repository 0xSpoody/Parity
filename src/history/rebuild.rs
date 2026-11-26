//! Bounded synthetic reconstruction using a separate instance of the candle engine.
use std::collections::HashMap;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use chrono::TimeDelta;
use sqlx::{Connection, PgConnection, types::Json};

use crate::{
    analytics::{
        Analytics, Candle, CandleKey, EventId, HistoricalRevision, Input, Limits, Method,
        SeriesConfig, Value,
    },
    market_data::{Level, Times},
};

use super::{
    Access, Epoch, Frame, GrantUse, History, HistoryService, ObservationRecord, Payload, Progress,
    Trade,
};

const MAX_TRADES: i64 = 50_000;
const MAX_EDITIONS: i64 = 511;

#[derive(Debug)]
pub enum Rebuild {
    Applied(Progress),
    Unchanged,
    Incomplete(&'static str),
}

impl HistoryService {
    /// Rebuild one fully retained, sealed synthetic window with its original calendar.
    pub async fn rebuild_trades(
        &self,
        access: &Access,
        writer: &mut History,
        epoch: &Epoch,
        config: SeriesConfig,
    ) -> Result<Rebuild> {
        epoch.validate()?;
        ensure!(
            epoch.backfill.is_some()
                && epoch.series.method == Method::Trades
                && config.identity() == epoch.series
                && config.complete_trades
                && config.binding.catalog_generation == epoch.catalog_generation
                && config.binding.catalog_version == epoch.catalog_version
                && epoch.until - epoch.from <= TimeDelta::days(31),
            "rebuild requires the exact closed synthetic series and calendar"
        );
        self.authorize(access, epoch.series, GrantUse::QueryRaw)
            .await?;
        self.authorize(access, epoch.series, GrantUse::QueryDerived)
            .await?;
        self.admit_capture(access, epoch.series, false, true)
            .await?;
        let mut tx = writer.0.begin().await?;
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let input = load_rebuild(&mut tx, epoch, &config).await;
        tx.rollback().await?;
        let Some((frontier, trades, prior)) = input? else {
            return Ok(Rebuild::Incomplete(
                "sealed trade coverage, entitlement provenance, or retained inputs are incomplete",
            ));
        };
        let mut projected = project(epoch, config, trades)?;
        let mut frames = Vec::new();
        for (key, (id, old)) in prior {
            let latest = projected.remove(&key);
            if latest.is_none() && old.is_none() {
                continue;
            }
            if let (Some(mut new), Some(old)) = (latest, old) {
                new.revision = old.revision;
                new.quality.corrected = old.quality.corrected;
                if new == old {
                    continue;
                }
            }
            add_revision(&mut frames, key, latest, frontier, Some(id));
        }
        for (key, candle) in projected {
            add_revision(&mut frames, key, Some(candle), frontier, None);
        }
        ensure!(
            frames.len() <= MAX_EDITIONS as usize,
            "candle reconstruction exceeds atomic edition budget"
        );
        if frames.is_empty() {
            return Ok(Rebuild::Unchanged);
        }
        // Iteration order must remain reproducible across fresh reconstruction processes.
        frames.sort_unstable_by_key(|frame| {
            let key = frame.editions[0].key;
            (key.start, super::frame_code(key.frame))
        });
        frames.push(Frame::close(None));
        let batch: Vec<_> = frames
            .into_iter()
            .enumerate()
            .map(|(i, frame)| (i as i64 + 1, frame))
            .collect();
        self.authorize(access, epoch.series, GrantUse::QueryRaw)
            .await?;
        Ok(Rebuild::Applied(
            self.persist(access, writer, epoch, &batch).await?,
        ))
    }
}

type ReplayRows = Vec<(i16, String, Option<String>)>;
type Prior = HashMap<CandleKey, (i64, Option<Candle>)>;

async fn load_rebuild(
    db: &mut PgConnection,
    epoch: &Epoch,
    config: &SeriesConfig,
) -> Result<Option<(i64, ReplayRows, Prior)>> {
    super::lifecycle::admit(db, false).await?;
    let snapshot: Option<(i64, bool)> = sqlx::query_as(
        "SELECT s.visible,
          EXISTS (SELECT 1 FROM history_slice.epoch e WHERE e.stream=s.id AND e.sealed
            AND e.gap_reason IS NULL AND NOT (e.manifest ? 'backfill')
            AND e.from_at <= $2 AND e.until_at >= $3)
          AND NOT EXISTS (SELECT 1 FROM history_slice.retained_from f
            WHERE f.stream=s.id AND f.kind='trade' AND f.earliest>$2)
          AND NOT EXISTS (SELECT 1 FROM history_slice.quality_gap q
            WHERE q.stream=s.id AND q.from_at<$3 AND q.until_at>$2)
         FROM history_slice.stream s WHERE s.id=$1 AND s.series=$4",
    )
    .bind(epoch.stream)
    .bind(epoch.from)
    .bind(epoch.until)
    .bind(Json(epoch.series))
    .fetch_optional(&mut *db)
    .await?;
    let Some((frontier, true)) = snapshot else {
        return Ok(None);
    };
    for &frame in &config.frames {
        let intervals = config.calendar.intervals(
            config.session_kind,
            epoch.from,
            epoch.until,
            frame,
            MAX_EDITIONS as usize,
        )?;
        if intervals
            .iter()
            .any(|i| i.start < epoch.from || i.end > epoch.until || !i.calendar_complete)
        {
            return Ok(None);
        }
    }
    let trades:ReplayRows = sqlx::query_as(
        "SELECT f.version,i.body::text,a.payload FROM history_slice.observation f
         JOIN history_slice.observation_identity i USING(stream,identity,effective)
         LEFT JOIN LATERAL (
           SELECT (j.body->'payload')::text payload FROM history_slice.trade_amendment a
           JOIN history_slice.observation_identity j ON j.stream=a.stream AND j.identity=a.identity
           WHERE a.stream=f.stream AND a.original=f.identity ORDER BY a.visible DESC,a.position DESC LIMIT 1
         ) a ON true
         WHERE f.stream=$1 AND f.effective >= $2 AND f.effective < $3 AND f.kind='trade'
         ORDER BY f.effective,f.submicro,f.visible,f.identity LIMIT $4",
    ).bind(epoch.stream).bind(epoch.from).bind(epoch.until).bind(MAX_TRADES+1).fetch_all(&mut *db).await?;
    ensure!(
        trades.len() <= MAX_TRADES as usize,
        "bounded reconstruction trade limit reached"
    );
    let codes: Vec<_> = config
        .frames
        .iter()
        .map(|&frame| super::frame_code(frame))
        .collect();
    let latest: Vec<(i64, Json<HistoricalRevision>)> = sqlx::query_as(
        "SELECT DISTINCT ON (start_at,frame_code) edition,value FROM history_slice.candle
         WHERE stream=$1 AND start_at >= $2 AND start_at < $3 AND frame_code=ANY($4)
         ORDER BY start_at,frame_code,edition DESC LIMIT $5",
    )
    .bind(epoch.stream)
    .bind(epoch.from)
    .bind(epoch.until)
    .bind(&codes)
    .bind(MAX_EDITIONS + 1)
    .fetch_all(&mut *db)
    .await?;
    ensure!(
        latest.len() <= MAX_EDITIONS as usize,
        "bounded reconstruction edition limit reached"
    );
    Ok(Some((
        frontier,
        trades,
        latest
            .into_iter()
            .map(|(id, Json(rev))| (rev.key, (id, rev.value)))
            .collect(),
    )))
}

fn project(
    epoch: &Epoch,
    config: SeriesConfig,
    rows: ReplayRows,
) -> Result<HashMap<CandleKey, Candle>> {
    let binding = config.binding;
    let connection = config.connection;
    let frames = config.frames.clone();
    let mut engine = Analytics::new(Limits {
        series: 1,
        frames: frames.len(),
        candles: MAX_EDITIONS as usize,
        samples: MAX_TRADES as usize,
        ..Limits::default()
    })?;
    let series = engine.register(config)?;
    engine.coverage(series, epoch.from)?;
    let clock = Instant::now();
    for (n, (version, original, latest)) in rows.into_iter().enumerate() {
        let (exchange, provider, received, date, mut level) = if version == 0 {
            let Trade {
                exchange,
                provider,
                received,
                trading_date,
                price,
                quantity,
                ..
            } = serde_json::from_str(&original)?;
            (
                Some(exchange),
                provider,
                received,
                trading_date,
                Level { price, quantity },
            )
        } else {
            let original: ObservationRecord = serde_json::from_str(&original)?;
            let Payload::Trade { price, quantity } = original.payload else {
                anyhow::bail!("invalid immutable trade row");
            };
            ensure!(
                original.precision == binding.precision,
                "rebuild terms changed"
            );
            (
                original.exchange,
                original.provider,
                original.received,
                original.trading_date,
                Level { price, quantity },
            )
        };
        if let Some(latest) = latest {
            let Payload::TradeAmendment { replacement, .. } = serde_json::from_str(&latest)? else {
                anyhow::bail!("invalid immutable amendment row");
            };
            let Some(replacement) = replacement else {
                continue;
            };
            level = replacement;
        }
        engine
            .apply(
                series,
                binding,
                Input {
                    id: EventId {
                        connection,
                        number: n as u64 + 1,
                    },
                    times: Times {
                        exchange,
                        provider,
                        received_utc: received,
                        received: clock,
                        normalized: clock,
                    },
                    trading_date: date,
                    value: Value::Trade {
                        price: level.price,
                        quantity: level.quantity,
                    },
                },
            )
            .context("reconstructing an admitted trade in the original session")?;
    }
    engine.advance(epoch.until + TimeDelta::minutes(10))?;
    let reader = engine.reader();
    let mut result = HashMap::new();
    for frame in frames {
        for candle in reader
            .latest_n(series, frame, MAX_EDITIONS as usize)?
            .candles
        {
            result.insert(
                CandleKey {
                    series: epoch.series,
                    frame,
                    start: candle.interval.start,
                },
                candle,
            );
        }
    }
    Ok(result)
}

fn add_revision(
    out: &mut Vec<Frame>,
    key: CandleKey,
    value: Option<Candle>,
    frontier: i64,
    prior: Option<i64>,
) {
    let value = value.map(|mut c| {
        c.revision = 1;
        c.quality.corrected = true;
        c
    });
    let mut frame = Frame::data(
        None,
        vec![HistoricalRevision {
            key,
            revision: 1,
            value,
        }],
    );
    frame.rebuild_at = Some(frontier);
    frame.supersedes = prior;
    out.push(frame);
}
