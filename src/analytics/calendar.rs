use std::sync::Arc;

use chrono::{DateTime, Datelike, NaiveDate, Utc, Weekday};
use uuid::Uuid;

use super::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Timeframe {
    Seconds(u32),
    Daily,
    Weekly,
    Monthly,
    Yearly,
}

impl Timeframe {
    pub const STANDARD: [Self; 15] = [
        Self::Seconds(1),
        Self::Seconds(5),
        Self::Seconds(15),
        Self::Seconds(30),
        Self::Seconds(60),
        Self::Seconds(180),
        Self::Seconds(300),
        Self::Seconds(900),
        Self::Seconds(1800),
        Self::Seconds(3600),
        Self::Seconds(7200),
        Self::Seconds(14400),
        Self::Daily,
        Self::Weekly,
        Self::Monthly,
    ];
    pub(crate) fn supported(self) -> bool {
        Self::STANDARD.contains(&self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum SessionKind {
    Regular,
    PreOpen,
    Auction,
    Special,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Session {
    pub id: u32,
    /// Windows separated by a break can share a volume reset group.
    pub volume_session: u32,
    pub date: NaiveDate,
    pub kind: SessionKind,
    pub open: DateTime<Utc>,
    pub close: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Interval {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub trading_date: NaiveDate,
    /// Present for intraday intervals, where a break always splits candles.
    pub session: Option<u32>,
    /// An intraday candle clipped by the end of a session window.
    pub clipped: bool,
    pub calendar_complete: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub session: Session,
    day: Interval,
    week: Interval,
    month: Interval,
}

pub struct Calendar {
    pub id: Uuid,
    pub revision: u32,
    /// The schedule producer resolves this zone into authoritative UTC windows.
    pub timezone: Arc<str>,
    pub first_date: NaiveDate,
    pub last_date: NaiveDate,
    by_kind: [Vec<Window>; 4],
}

impl Calendar {
    pub fn new(
        id: Uuid,
        revision: u32,
        timezone: &str,
        first_date: NaiveDate,
        last_date: NaiveDate,
        sessions: &[Session],
    ) -> Result<Self> {
        if id.is_nil()
            || revision == 0
            || last_date < first_date
            || sessions.is_empty()
            || sessions.len() > 12_000
            || timezone.is_empty()
            || timezone.len() > 80
        {
            return Err(Error::Calendar);
        }
        let mut sorted = sessions.to_vec();
        sorted.sort_unstable_by_key(|s| s.open);
        let mut ids = std::collections::HashSet::with_capacity(sorted.len());
        for (i, s) in sorted.iter().enumerate() {
            if s.id == 0
                || s.volume_session == 0
                || !ids.insert(s.id)
                || s.date < first_date
                || s.date > last_date
                || s.open >= s.close
                || s.close - s.open > chrono::TimeDelta::hours(48)
                || i > 0 && (sorted[i - 1].close > s.open || sorted[i - 1].date > s.date)
            {
                return Err(Error::Calendar);
            }
        }
        let mut by_kind: [Vec<Window>; 4] = std::array::from_fn(|_| Vec::new());
        for session in sorted {
            let interval = Interval {
                start: session.open,
                end: session.close,
                trading_date: session.date,
                session: None,
                clipped: false,
                calendar_complete: true,
            };
            by_kind[session.kind as usize].push(Window {
                session,
                day: interval,
                week: interval,
                month: interval,
            });
        }
        for windows in &mut by_kind {
            for frame in [Timeframe::Daily, Timeframe::Weekly, Timeframe::Monthly] {
                let mut start = 0;
                while start < windows.len() {
                    let first = windows[start].session;
                    let (period_start, period_end) = dates(first.date, frame)?;
                    let mut end = start + 1;
                    while end < windows.len() && windows[end].session.date <= period_end {
                        end += 1;
                    }
                    let interval = Interval {
                        start: first.open,
                        end: windows[end - 1].session.close,
                        trading_date: first.date,
                        session: None,
                        clipped: false,
                        calendar_complete: first_date <= period_start && last_date >= period_end,
                    };
                    for window in &mut windows[start..end] {
                        match frame {
                            Timeframe::Daily => window.day = interval,
                            Timeframe::Weekly => window.week = interval,
                            Timeframe::Monthly => window.month = interval,
                            Timeframe::Seconds(_) | Timeframe::Yearly => unreachable!(),
                        }
                    }
                    start = end;
                }
            }
        }
        Ok(Self {
            id,
            revision,
            timezone: timezone.into(),
            first_date,
            last_date,
            by_kind,
        })
    }

    pub(crate) fn window(&self, kind: SessionKind, time: DateTime<Utc>) -> Option<Window> {
        let windows = &self.by_kind[kind as usize];
        let position = windows.partition_point(|entry| entry.session.open <= time);
        position
            .checked_sub(1)
            .map(|index| windows[index])
            .filter(|entry| time < entry.session.close)
    }

    pub fn interval(
        &self,
        kind: SessionKind,
        time: DateTime<Utc>,
        frame: Timeframe,
    ) -> Option<Interval> {
        self.window(kind, time)?.interval(time, frame)
    }

    /// Includes breaks and holidays in the closed-market result.
    pub fn is_open(&self, kind: SessionKind, at: DateTime<Utc>) -> bool {
        self.window(kind, at).is_some()
    }

    pub fn intervals(
        &self,
        kind: SessionKind,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        frame: Timeframe,
        limit: usize,
    ) -> Result<Vec<Interval>> {
        if from >= to || limit == 0 || limit > 4096 || !frame.supported() {
            return Err(Error::Limit);
        }
        let mut intervals = Vec::new();
        for window in self.by_kind[kind as usize]
            .iter()
            .filter(|w| w.session.close > from && w.session.open < to)
        {
            let mut cursor = from.max(window.session.open);
            while cursor < to.min(window.session.close) {
                let interval = window.interval(cursor, frame).ok_or(Error::Calendar)?;
                if intervals.last() != Some(&interval) {
                    if intervals.len() == limit {
                        return Err(Error::Limit);
                    }
                    intervals.push(interval);
                }
                cursor = interval.end;
            }
        }
        Ok(intervals)
    }
}

impl Window {
    pub(crate) fn interval(self, at: DateTime<Utc>, frame: Timeframe) -> Option<Interval> {
        Some(match frame {
            Timeframe::Seconds(seconds) if frame.supported() => {
                let width = chrono::TimeDelta::seconds(i64::from(seconds));
                let offset = (at - self.session.open).num_seconds() / i64::from(seconds)
                    * i64::from(seconds);
                let start = self
                    .session
                    .open
                    .checked_add_signed(chrono::TimeDelta::seconds(offset))?;
                let nominal = start.checked_add_signed(width)?;
                Interval {
                    start,
                    end: nominal.min(self.session.close),
                    trading_date: self.session.date,
                    session: Some(self.session.id),
                    clipped: nominal > self.session.close,
                    calendar_complete: true,
                }
            }
            Timeframe::Daily => self.day,
            Timeframe::Weekly => self.week,
            Timeframe::Monthly => self.month,
            _ => return None,
        })
    }
}

fn dates(date: NaiveDate, frame: Timeframe) -> Result<(NaiveDate, NaiveDate)> {
    let (first, last) = match frame {
        Timeframe::Daily => (Some(date), Some(date)),
        Timeframe::Weekly => {
            let days = u64::from(date.weekday().days_since(Weekday::Mon));
            (
                date.checked_sub_days(chrono::Days::new(days)),
                date.checked_add_days(chrono::Days::new(6 - days)),
            )
        }
        Timeframe::Monthly => {
            let first = date.with_day(1);
            (
                first,
                first
                    .and_then(|d| d.checked_add_months(chrono::Months::new(1)))
                    .and_then(|d| d.pred_opt()),
            )
        }
        Timeframe::Seconds(_) | Timeframe::Yearly => unreachable!(),
    };
    first.zip(last).ok_or(Error::Calendar)
}
