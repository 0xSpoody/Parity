use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::types::BigDecimal;

use super::stream::Input;
use crate::input::CheckedRead;

const COLUMNS: [&str; 7] = [
    "Instrument",
    "Symbol",
    "product Month",
    "Option Type",
    "Strike Price",
    "Start Date",
    "End Date",
];
const TENDER: [&str; 2] = ["Tender/Staggered StartDate", "Tender/Staggered EndDate"];
const EXERCISE: [&str; 2] = [
    "Tender/Exercise Period StartDate",
    "Tender/Exercise Period EndDate",
];

#[derive(Serialize, Default)]
pub struct Finding {
    count: usize,
    sample_lines: Vec<u64>,
}

#[derive(Serialize)]
pub struct ListingAudit {
    pub sha256: String,
    pub bytes: i64,
    pub columns: Vec<String>,
    pub header_present: bool,
    pub records: usize,
    pub valid_rows: usize,
    pub distinct_observation_keys: usize,
    pub duplicate_rows: usize,
    pub distinct_symbols: usize,
    pub instrument_types: BTreeMap<String, usize>,
    pub missing: BTreeMap<String, usize>,
    pub findings: BTreeMap<&'static str, Finding>,
    pub min_start: Option<NaiveDate>,
    pub max_end: Option<NaiveDate>,
    pub parse_ms: f64,
    pub validation_ms: f64,
    pub elapsed_ms: f64,
}

#[derive(Serialize)]
pub struct ListingFile {
    file: PathBuf,
    matching_artifact: Option<PathBuf>,
    report: ListingAudit,
}

pub fn inventory_mcx(directory: &Path) -> Result<Vec<ListingFile>> {
    let mut files = Vec::new();
    for item in std::fs::read_dir(directory)? {
        let item = item?;
        if item.file_type()?.is_file()
            && item.file_name().to_str().is_some_and(|name| {
                name.starts_with("ContractAvailableForTrading") && name.ends_with(".csv")
            })
        {
            ensure!(files.len() < 128, "too many MCX exports");
            files.push(item.path());
        }
    }
    files.sort();
    let mut hashes = HashMap::new();
    files
        .into_iter()
        .map(|path| {
            let report = audit_mcx_list(&path)?;
            let file = PathBuf::from(path.file_name().context("missing export filename")?);
            let matching_artifact = hashes.get(&report.sha256).cloned();
            hashes
                .entry(report.sha256.clone())
                .or_insert_with(|| file.clone());
            Ok(ListingFile {
                file,
                matching_artifact,
                report,
            })
        })
        .collect()
}

fn finding(report: &mut ListingAudit, reason: &'static str, line: u64) {
    let diagnostic = report.findings.entry(reason).or_default();
    diagnostic.count += 1;
    if diagnostic.sample_lines.len() < 12 {
        diagnostic.sample_lines.push(line);
    }
}

fn day(value: &str) -> Option<NaiveDate> {
    let fixed;
    let text = if value.contains(" Sept ") {
        fixed = value.replace(" Sept ", " Sep ");
        &fixed
    } else {
        value
    };
    NaiveDate::parse_from_str(text, "%d %b %Y").ok()
}

fn product_month(value: &str) -> bool {
    let normalized = value
        .strip_prefix("Sept-")
        .map(|year| format!("Sep-{year}"));
    let value = normalized.as_deref().unwrap_or(value);
    NaiveDate::parse_from_str(&format!("01-{value}"), "%d-%b-%Y").is_ok()
}

fn digest(fields: impl Iterator<Item = impl AsRef<[u8]>>) -> [u8; 32] {
    let mut md = Sha256::new();
    for f in fields {
        let bytes = f.as_ref();
        md.update(bytes.len().to_le_bytes());
        md.update(bytes);
    }
    md.finalize().into()
}

pub fn audit_mcx_list(file: &Path) -> Result<ListingAudit> {
    let started = Instant::now();
    let mut csv = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .trim(csv::Trim::All)
        .from_reader(CheckedRead::new(Input::open(file, None)?));
    let mut data = csv::StringRecord::new();
    ensure!(csv.read_record(&mut data)?, "empty MCX export");
    let header_present = data.get(0) == Some("Instrument");
    let trailing = if header_present {
        ensure!(
            data.len() == 9 && data.iter().take(7).eq(COLUMNS),
            "unverified MCX listing header"
        );
        if data.iter().skip(7).eq(TENDER) {
            TENDER
        } else {
            ensure!(
                data.iter().skip(7).eq(EXERCISE),
                "unverified MCX period columns"
            );
            EXERCISE
        }
    } else {
        // The verified OPTIDX export omits the header and starts with a blank line.
        ensure!(
            data.len() == 9 && data.get(0) == Some("OPTIDX"),
            "unknown or wrong-segment MCX listing format"
        );
        ["[unlabelled period start]", "[unlabelled period end]"]
    };
    let mut report = ListingAudit {
        sha256: String::new(),
        bytes: 0,
        columns: COLUMNS
            .into_iter()
            .chain(trailing)
            .map(str::to_owned)
            .collect(),
        header_present,
        records: 0,
        valid_rows: 0,
        distinct_observation_keys: 0,
        duplicate_rows: 0,
        distinct_symbols: 0,
        instrument_types: BTreeMap::new(),
        missing: BTreeMap::new(),
        findings: BTreeMap::new(),
        min_start: None,
        max_end: None,
        parse_ms: 0.0,
        validation_ms: 0.0,
        elapsed_ms: 0.0,
    };
    let mut all_rows = HashSet::new();
    let mut keys = HashMap::new();
    let mut coarse_keys = HashMap::new();
    let mut collisions = HashSet::new();
    let mut symbols = HashSet::new();
    let mut validation = Duration::ZERO;
    let mut pending = !header_present;
    while pending || csv.read_record(&mut data)? {
        pending = false;
        let before = Instant::now();
        let line = data.position().context("missing CSV locator")?.line();
        report.records += 1;
        ensure!(
            report.records <= 300_000,
            "MCX listing record limit exceeded"
        );
        if data.len() != 9 {
            finding(&mut report, "column-count", line);
            validation += before.elapsed();
            continue;
        }
        for (column, field) in report.columns.iter().zip(data.iter()) {
            if matches!(field, "" | "-") {
                *report.missing.entry(column.clone()).or_default() += 1;
            }
        }
        let kind = &data[0];
        let is_option = matches!(kind, "OPTFUT" | "OPTIDX");
        if !matches!(kind, "FUTCOM" | "FUTIDX" | "OPTFUT" | "OPTIDX") {
            finding(&mut report, "unknown-instrument-type", line);
            validation += before.elapsed();
            continue;
        }
        ensure!(
            header_present || kind == "OPTIDX",
            "mixed or unexpected headerless MCX categories"
        );
        *report.instrument_types.entry(kind.to_owned()).or_default() += 1;
        let row_hash = digest(data.iter());
        if !all_rows.insert(row_hash) {
            report.duplicate_rows += 1;
        }
        let expiration = day(&data[6]);
        let listing_start = day(&data[5]);
        let dates = listing_start.zip(expiration);
        let period = day(&data[7]).zip(day(&data[8]));
        let blank_period = matches!(&data[7], "" | "-") && matches!(&data[8], "" | "-");
        let strike = data[4].parse::<BigDecimal>().ok().filter(|_| {
            let (whole, fraction) = data[4].split_once('.').unwrap_or((&data[4], ""));
            (1..=20).contains(&whole.len())
                && fraction.len() <= 18
                && whole
                    .bytes()
                    .chain(fraction.bytes())
                    .all(|b| b.is_ascii_digit())
        });
        if data[1].is_empty()
            || data[1].len() > 64
            || !data[1]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || !product_month(&data[2])
            || dates.is_none_or(|(start, end)| start > end)
            || !blank_period && period.is_none_or(|(start, end)| start > end)
            || (is_option
                && (!matches!(&data[3], "CE" | "PE")
                    || strike.as_ref().is_none_or(|n| n <= &BigDecimal::from(0))))
            || (!is_option
                && (&data[3] != "-" || strike.as_ref().is_none_or(|n| n != &BigDecimal::from(0))))
        {
            finding(&mut report, "invalid-listing-observation", line);
            validation += before.elapsed();
            continue;
        }
        report.valid_rows += 1;
        let (start, end) = dates.expect("validated dates");
        report.min_start = Some(report.min_start.map_or(start, |old| old.min(start)));
        report.max_end = Some(report.max_end.map_or(end, |old| old.max(end)));
        symbols.insert(data[1].to_owned());
        let strike = strike
            .expect("validated strike")
            .normalized()
            .to_plain_string();
        let coarse = digest(data.iter().take(4).chain([strike.as_str()]));
        if coarse_keys
            .insert(coarse, end)
            .is_some_and(|old| old != end)
            && collisions.insert(coarse)
        {
            finding(
                &mut report,
                "product-month-key-spans-multiple-end-dates",
                line,
            );
        }
        let end_text = end.to_string();
        let key = digest(
            data.iter()
                .take(4)
                .chain([strike.as_str(), end_text.as_str()]),
        );
        if keys
            .insert(key, row_hash)
            .is_some_and(|old| old != row_hash)
        {
            finding(&mut report, "differing-rows-same-observation-key", line);
        }
        validation += before.elapsed();
    }
    ensure!(
        report.records > 0 && !report.instrument_types.is_empty(),
        "no recognized MCX listing records"
    );
    let artifact = csv.into_inner().into_inner().artifact();
    report.sha256 = hex::encode(artifact.sha256);
    report.bytes = artifact.bytes;
    report.distinct_observation_keys = keys.len();
    report.distinct_symbols = symbols.len();
    report.elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    report.validation_ms = validation.as_secs_f64() * 1000.0;
    report.parse_ms = (report.elapsed_ms - report.validation_ms).max(0.0);
    Ok(report)
}
