use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use csv::StringRecord;
use serde::Serialize;

use crate::input::{self, Format, Reject};

#[derive(Serialize)]
pub struct Report {
    pub outcome: &'static str,
    format: &'static str,
    audit_date: NaiveDate,
    sha256: String,
    bytes: i64,
    source_rows: usize,
    duplicate_rows: usize,
    structurally_valid_rows: usize,
    rows_passing_source_checks: usize,
    verified_issuer_mappings: usize,
    snapshot: Option<SnapshotSummary>,
    history: Option<HistorySummary>,
    pub issues: Vec<Reject>,
    elapsed_ms: f64,
}

#[derive(Default, Serialize)]
struct SnapshotSummary {
    valid_isin_rows: usize,
    distinct_valid_isins: usize,
    missing_isin_rows: usize,
    invalid_nonempty_isin_rows: usize,
    missing_symbol_rows: usize,
    missing_series_rows: usize,
    distinct_structural_symbols: usize,
    distinct_structural_listing_keys: usize,
    observed_series: BTreeMap<String, usize>,
    series: BTreeMap<String, usize>,
    missing_market_lot: usize,
    max_significant_decimal_places: usize,
    rows_requiring_crosswalk: usize,
}

#[derive(Default, Serialize)]
struct HistorySummary {
    no_op_rows: usize,
    conflicting_rows: usize,
    compared_snapshots: bool,
    corroborated_endpoints: usize,
    missing_current_endpoint: usize,
    ambiguous_current_endpoint: usize,
    inconsistent_current_endpoint: usize,
    rows_without_historical_identity: usize,
}

pub fn audit(
    format: Format,
    file: &Path,
    cutoff: NaiveDate,
    current_boards: Option<(&Path, &Path)>,
) -> Result<Report> {
    ensure!(
        format.exchange_snapshot() || format.history(),
        "select an NSE snapshot or history profile"
    );
    ensure!(
        current_boards.is_none() || format.history(),
        "snapshot comparisons are for history profiles"
    );
    let started = Instant::now();
    let mut reader = input::source_csv(file, format)?;
    let mut report = Report {
        outcome: "audited",
        format: format.code(),
        audit_date: cutoff,
        sha256: String::new(),
        bytes: 0,
        source_rows: 0,
        duplicate_rows: 0,
        structurally_valid_rows: 0,
        rows_passing_source_checks: 0,
        verified_issuer_mappings: 0,
        snapshot: None,
        history: None,
        issues: Vec::new(),
        elapsed_ms: 0.0,
    };
    let mut rows = StringRecord::new();
    if format.exchange_snapshot() {
        let mut summary = SnapshotSummary::default();
        let mut seen = HashSet::new();
        let mut keys: HashMap<_, (u64, bool)> = HashMap::new();
        let mut isins = HashSet::new();
        while reader
            .read_record(&mut rows)
            .context("decode NSE snapshot")?
        {
            report.source_rows += 1;
            let isin_index = if format == Format::NseSmeListV2 { 5 } else { 6 };
            let isin = &rows[isin_index];
            if isin.is_empty() {
                summary.missing_isin_rows += 1;
            } else if input::valid_isin(isin) {
                summary.valid_isin_rows += 1;
                isins.insert(isin.to_owned());
            } else {
                summary.invalid_nonempty_isin_rows += 1;
            }
            summary.missing_symbol_rows += usize::from(rows[0].is_empty());
            summary.missing_series_rows += usize::from(rows[2].is_empty());
            *summary.observed_series.entry(rows[2].into()).or_default() += 1;
            if format == Format::NseSmeListV2 || rows[5].is_empty() {
                summary.missing_market_lot += 1;
            }
            let record = match input::snapshot(&rows, format) {
                Ok(record) => record,
                Err(issue) => {
                    report.issues.push(issue);
                    continue;
                }
            };
            report.structurally_valid_rows += 1;
            *summary.series.entry(record.series.into()).or_default() += 1;
            summary.max_significant_decimal_places = summary
                .max_significant_decimal_places
                .max(record.decimal_places);
            if !seen.insert(rows.iter().map(str::to_owned).collect::<Vec<_>>()) {
                report.duplicate_rows += 1;
                continue;
            }
            let key = (record.symbol.to_owned(), record.series.to_owned());
            if let Some((previous, counted)) = keys.get_mut(&key) {
                if *counted {
                    report.rows_passing_source_checks -= 1;
                    *counted = false;
                }
                report.issues.push(Reject::new(record.line,"conflicting-listing",
                    format!("different records claim the same symbol and series on lines {previous} and {}",record.line)));
                continue;
            }
            if let Err(issue) = record.check_cutoff(cutoff) {
                report.issues.push(issue);
                keys.insert(key, (record.line, false));
                continue;
            }
            keys.insert(key, (record.line, true));
            report.rows_passing_source_checks += 1;
        }
        summary.distinct_valid_isins = isins.len();
        summary.distinct_structural_symbols = keys
            .keys()
            .map(|(symbol, _)| symbol)
            .collect::<HashSet<_>>()
            .len();
        summary.distinct_structural_listing_keys = keys.len();
        // Every otherwise usable row needs verified issue classification and an issuer/line key.
        summary.rows_requiring_crosswalk = report.rows_passing_source_checks;
        report.snapshot = Some(summary);
    } else {
        let current = current_boards
            .map(|(equity, sme)| load_endpoints(equity, sme, cutoff))
            .transpose()?;
        let mut notices = Vec::new();
        let mut seen = HashSet::new();
        let mut summary = HistorySummary {
            compared_snapshots: current.is_some(),
            ..Default::default()
        };
        while reader
            .read_record(&mut rows)
            .context("decode NSE change notices")?
        {
            report.source_rows += 1;
            let line = input::position(&rows);
            if (0..3).any(|i| !input::nonempty(&rows[i], 500)) {
                report.issues.push(Reject::new(
                    line,
                    "missing-notice-field",
                    "required company label, symbol, or changed value is missing or invalid",
                ));
                continue;
            }
            let Some(date) = input::long_date(&rows[3]) else {
                report.issues.push(Reject::new(
                    line,
                    "invalid-notice-date",
                    "expected DD-MON-YYYY",
                ));
                continue;
            };
            report.structurally_valid_rows += 1;
            if !seen.insert(rows.iter().map(str::to_owned).collect::<Vec<_>>()) {
                report.duplicate_rows += 1;
                continue;
            }
            if date > cutoff {
                report.issues.push(Reject::new(
                    line,
                    "future-notice",
                    format!("change takes effect on {date}"),
                ));
                continue;
            }
            if rows[1] == rows[2] {
                summary.no_op_rows += 1;
                continue;
            }
            notices.push(Notice {
                line,
                date,
                name_or_symbol: rows[0].into(),
                before: rows[1].into(),
                after: rows[2].into(),
            });
        }
        let symbols = format == Format::NseSymbolChangesV1;
        let conflicts = notice_conflicts(&notices, symbols);
        summary.conflicting_rows = conflicts.len();
        for notice in &notices {
            if conflicts.contains(&notice.line) {
                report.issues.push(Reject::new(
                    notice.line,
                    "conflicting-notice",
                    "multiple distinct changes share a symbol and effective date",
                ));
                continue;
            }
            report.rows_passing_source_checks += 1;
            if let Some(current) = &current {
                check_endpoint(current, notice, symbols, &mut summary);
            }
        }
        // Change files have no ISIN, series, registry key, or historically verified listing key.
        summary.rows_without_historical_identity = report.rows_passing_source_checks;
        report.history = Some(summary);
    }
    ensure!(
        report.source_rows > 0,
        "NSE source file contains no data rows"
    );
    let artifact = input::artifact(reader);
    report.sha256 = hex::encode(artifact.sha256);
    report.bytes = artifact.bytes;
    report.issues.sort_by_key(|issue| issue.line);
    if !report.issues.is_empty() {
        report.outcome = "rejected";
    }
    report.elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    Ok(report)
}

struct Notice {
    line: u64,
    date: NaiveDate,
    name_or_symbol: String,
    before: String,
    after: String,
}

fn notice_conflicts(notices: &[Notice], symbols: bool) -> BTreeSet<u64> {
    let mut outgoing: HashMap<_, Vec<_>> = HashMap::new();
    let mut incoming: HashMap<_, Vec<_>> = HashMap::new();
    for notice in notices {
        let anchor = if symbols {
            &notice.before
        } else {
            &notice.name_or_symbol
        };
        outgoing
            .entry((anchor, notice.date))
            .or_default()
            .push(notice.line);
        if symbols {
            incoming
                .entry((&notice.after, notice.date))
                .or_default()
                .push(notice.line);
        }
    }
    outgoing
        .into_values()
        .chain(incoming.into_values())
        .filter(|lines| lines.len() > 1)
        .flatten()
        .collect()
}

struct Endpoint {
    name: String,
    date: NaiveDate,
}

type Endpoints = HashMap<String, Vec<Endpoint>>;

fn load_endpoints(equity: &Path, sme: &Path, cutoff: NaiveDate) -> Result<Endpoints> {
    let mut current: Endpoints = HashMap::new();
    for (path, format) in [
        (equity, Format::NseEquityListV1),
        (sme, Format::NseSmeListV2),
    ] {
        let mut source = input::source_csv(path, format)?;
        let mut row = StringRecord::new();
        while source.read_record(&mut row)? {
            if let Ok(record) = input::snapshot(&row, format)
                && record.check_cutoff(cutoff).is_ok()
            {
                current
                    .entry(record.symbol.into())
                    .or_default()
                    .push(Endpoint {
                        name: record.name.into(),
                        date: record.date,
                    });
            }
        }
    }
    Ok(current)
}

fn check_endpoint(
    current: &Endpoints,
    notice: &Notice,
    symbols: bool,
    summary: &mut HistorySummary,
) {
    let (symbol, name) = if symbols {
        (&notice.after, &notice.name_or_symbol)
    } else {
        (&notice.name_or_symbol, &notice.after)
    };
    match current.get(symbol).map(Vec::as_slice) {
        None => summary.missing_current_endpoint += 1,
        Some([endpoint]) => {
            if symbols && current.contains_key(&notice.before) {
                summary.ambiguous_current_endpoint += 1;
            } else if endpoint.date <= notice.date && endpoint.name.eq_ignore_ascii_case(name) {
                summary.corroborated_endpoints += 1;
            } else {
                summary.inconsistent_current_endpoint += 1;
            }
        }
        Some(_) => summary.ambiguous_current_endpoint += 1,
    }
}
