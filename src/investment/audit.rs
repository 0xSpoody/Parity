use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::File,
    io::{self, BufRead, BufReader, Read, Seek},
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use calamine::{DataRef, Reader, Xlsx};
use chrono::NaiveDate;
use clap::ValueEnum;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::types::BigDecimal;

use crate::input::{CheckedRead, valid_isin};

const MAX_RAW: u64 = 64 * 1024 * 1024;
const MAX_EXPANDED: u64 = 256 * 1024 * 1024;
const MAX_ROWS: usize = 300_000;
const MAX_COLUMNS: usize = 128;
const MAX_TEXT_ROW: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    NseEtf,
    NseReit,
    NseInvit,
    NseClosedFund,
    NsePreference,
    NseWarrant,
    NseIdr,
    NseDebt,
    NseDebtListings,
    NseRedeemed,
    NseDefault,
    NseReconciliation,
    NseSgb,
    AmfiSchemes,
    AmfiNav,
}

impl Profile {
    pub fn discover(path: &Path) -> Option<Self> {
        let name = path.file_name()?.to_str()?.to_ascii_lowercase();
        Some(match name.as_str() {
            "eq_etfseclist.csv" => Self::NseEtf,
            "reits_l.csv" => Self::NseReit,
            "invits_l.csv" => Self::NseInvit,
            "mf_close-end.csv" => Self::NseClosedFund,
            "pref.csv" => Self::NsePreference,
            "warrant.csv" => Self::NseWarrant,
            "idr_w9.csv" => Self::NseIdr,
            "debt.csv" => Self::NseDebt,
            "new_debt_listing.xlsx" => Self::NseDebtListings,
            "reedemed isins.xlsx" | "redeemed isins.xlsx" => Self::NseRedeemed,
            "redmn_def_web.csv" => Self::NseDefault,
            "soverigngoldbonds.xlsx" => Self::NseSgb,
            "navall.txt" => Self::AmfiNav,
            name if name.starts_with("isin_reconciliation_") && name.ends_with(".xlsx") => {
                Self::NseReconciliation
            }
            name if name.starts_with("schemedata") && name.ends_with(".csv") => Self::AmfiSchemes,
            _ => return None,
        })
    }

    fn workbook(self) -> bool {
        matches!(
            self,
            Self::NseDebtListings | Self::NseRedeemed | Self::NseReconciliation | Self::NseSgb
        )
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Finding {
    pub count: usize,
    pub sample_rows: Vec<u64>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub profile: Profile,
    pub format: &'static str,
    pub authority: &'static str,
    pub sha256: String,
    pub bytes: u64,
    pub workbook_sheets: Vec<String>,
    pub fields: Vec<String>,
    pub rows: usize,
    pub invalid_rows: usize,
    pub duplicate_rows: usize,
    pub valid_isin_values: usize,
    pub distinct_isins: usize,
    pub findings: BTreeMap<&'static str, Finding>,
    pub field_missing: BTreeMap<String, usize>,
    pub source_labels: BTreeMap<String, usize>,
    pub observed_dates: BTreeMap<NaiveDate, usize>,
    pub samples_ms: Timing,
}

#[derive(Debug, Default, Serialize)]
pub struct Timing {
    pub hash_ms: f64,
    pub parse_validate_ms: f64,
    pub validation_ms: f64,
    pub parse_and_io_ms: f64,
    pub elapsed_ms: f64,
}

#[derive(Default)]
struct Scan {
    previous: HashSet<[u8; 32]>,
    isins: HashSet<String>,
    identity: HashMap<String, [u8; 32]>,
    // Identifier sets for reconciliation across datasets. Values are kept in process.
    code_isins: HashMap<String, Vec<String>>,
    validation: Duration,
}

pub fn audit(profile: Profile, path: &Path) -> Result<Report> {
    read(profile, path).map(|(report, _)| report)
}

#[derive(Serialize)]
pub struct Comparison {
    pub nav_rows_with_code: usize,
    pub common_codes: usize,
    pub common_codes_with_isin_disagreement: usize,
    pub etf_isins: usize,
    pub etf_in_nav: usize,
    pub etf_in_scheme_data: usize,
    pub closed_isins: usize,
    pub closed_in_nav: usize,
    pub closed_in_scheme_data: usize,
    pub listing_default_overlap: usize,
    pub listing_redeemed_overlap: usize,
    pub new_debt_in_cash_list: usize,
    pub new_debt_default_overlap: usize,
    pub new_debt_redeemed_overlap: usize,
    pub reconciliation_in_cash_list: usize,
    pub reconciliation_in_new_debt: usize,
    pub redeemed_default_overlap: usize,
}

pub fn compare(paths: [&Path; 9]) -> Result<Comparison> {
    let profiles = [
        Profile::AmfiNav,
        Profile::AmfiSchemes,
        Profile::NseEtf,
        Profile::NseClosedFund,
        Profile::NseDebt,
        Profile::NseRedeemed,
        Profile::NseDefault,
        Profile::NseDebtListings,
        Profile::NseReconciliation,
    ];
    let mut scans = profiles
        .into_iter()
        .zip(paths)
        .map(|(p, file)| read(p, file).map(|(_, scan)| scan));
    let [
        nav,
        schemes,
        etf,
        closed,
        debt,
        redeemed,
        default,
        new_debt,
        reconciliation,
    ]: [Scan; 9] = scans
        .by_ref()
        .collect::<Result<Vec<_>>>()?
        .try_into()
        .ok()
        .context("expected nine inventory inputs")?;
    let common_codes = nav
        .code_isins
        .keys()
        .filter(|code| schemes.code_isins.contains_key(*code))
        .count();
    let disagreement = nav
        .code_isins
        .iter()
        .filter(|(code, isins)| {
            schemes
                .code_isins
                .get(*code)
                .is_some_and(|other| other != *isins)
        })
        .count();
    Ok(Comparison {
        nav_rows_with_code: nav.code_isins.len(),
        common_codes,
        common_codes_with_isin_disagreement: disagreement,
        etf_isins: etf.isins.len(),
        etf_in_nav: etf.isins.intersection(&nav.isins).count(),
        etf_in_scheme_data: etf.isins.intersection(&schemes.isins).count(),
        closed_isins: closed.isins.len(),
        closed_in_nav: closed.isins.intersection(&nav.isins).count(),
        closed_in_scheme_data: closed.isins.intersection(&schemes.isins).count(),
        listing_default_overlap: debt.isins.intersection(&default.isins).count(),
        listing_redeemed_overlap: debt.isins.intersection(&redeemed.isins).count(),
        new_debt_in_cash_list: new_debt.isins.intersection(&debt.isins).count(),
        new_debt_default_overlap: new_debt.isins.intersection(&default.isins).count(),
        new_debt_redeemed_overlap: new_debt.isins.intersection(&redeemed.isins).count(),
        reconciliation_in_cash_list: reconciliation.isins.intersection(&debt.isins).count(),
        reconciliation_in_new_debt: reconciliation.isins.intersection(&new_debt.isins).count(),
        redeemed_default_overlap: redeemed.isins.intersection(&default.isins).count(),
    })
}

fn read(profile: Profile, path: &Path) -> Result<(Report, Scan)> {
    let started = Instant::now();
    let mut file = BufReader::new(File::open(path)?);
    let signature = file.fill_buf()?;
    let utf8_bom = signature.starts_with(&[0xef, 0xbb, 0xbf]);
    ensure!(
        profile.workbook() == signature.starts_with(b"PK\x03\x04"),
        "unexpected file signature"
    );
    let mut hash = Sha256::new();
    let bytes = io::copy(&mut (&mut file).take(MAX_RAW + 1), &mut hash)?;
    ensure!(
        (1..=MAX_RAW).contains(&bytes),
        "file exceeds input byte limit or is empty"
    );
    file.rewind()?;
    let mut report = Report {
        profile,
        format: if profile.workbook() {
            "xlsx"
        } else if utf8_bom {
            "utf8-bom-delimited"
        } else {
            "utf8-delimited"
        },
        authority: if matches!(profile, Profile::AmfiNav | Profile::AmfiSchemes) {
            "AMFI"
        } else {
            "NSE"
        },
        sha256: hex::encode(hash.finalize()),
        bytes,
        workbook_sheets: Vec::new(),
        fields: Vec::new(),
        rows: 0,
        invalid_rows: 0,
        duplicate_rows: 0,
        valid_isin_values: 0,
        distinct_isins: 0,
        findings: BTreeMap::new(),
        field_missing: BTreeMap::new(),
        source_labels: BTreeMap::new(),
        observed_dates: BTreeMap::new(),
        samples_ms: Timing {
            hash_ms: ms(started),
            ..Timing::default()
        },
    };
    let parse = Instant::now();
    let mut scan = Scan::default();
    if profile.workbook() {
        spreadsheet(file, &mut report, &mut scan)?;
    } else if matches!(profile, Profile::AmfiNav) {
        nav(file, &mut report, &mut scan)?;
    } else {
        delimited(file, &mut report, &mut scan)?;
    }
    report.distinct_isins = scan.isins.len();
    report.samples_ms.parse_validate_ms = ms(parse);
    report.samples_ms.validation_ms = scan.validation.as_secs_f64() * 1000.0;
    report.samples_ms.parse_and_io_ms =
        (report.samples_ms.parse_validate_ms - report.samples_ms.validation_ms).max(0.0);
    report.samples_ms.elapsed_ms = ms(started);
    Ok((report, scan))
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

impl Report {
    fn finding(&mut self, reason: &'static str, line: u64) {
        let found = self.findings.entry(reason).or_default();
        found.count += 1;
        if found.sample_rows.len() < 12 {
            found.sample_rows.push(line);
        }
    }
}

fn header(fields: &[String], report: &mut Report) -> Result<()> {
    ensure!(fields.len() <= MAX_COLUMNS, "too many source columns");
    let fields = fields
        .iter()
        .map(|field| field.trim().to_owned())
        .collect::<Vec<_>>();
    let required = match report.profile {
        Profile::AmfiNav => &[
            "Scheme Code",
            "ISIN Div Payout/ ISIN Growth",
            "ISIN Div Reinvestment",
            "Plan",
            "Option",
            "Net Asset Value",
            "Date",
        ][..],
        Profile::AmfiSchemes => &[
            "AMC",
            "Code",
            "Scheme Name",
            "Scheme Type",
            "Scheme Category",
            "ISIN Div Payout/ ISIN GrowthISIN Div Reinvestment",
        ],
        Profile::NseEtf => &[
            "Symbol",
            "ISINNumber",
            "MarketLot",
            "DateofListing",
            "ETF Underlying",
            "Underlying Key",
        ],
        Profile::NseReit | Profile::NseInvit | Profile::NseClosedFund | Profile::NseIdr => &[
            "SYMBOL",
            "SERIES",
            "DATE OF LISTING",
            "MARKET LOT",
            "ISIN NUMBER",
        ],
        Profile::NsePreference => &[
            "SYMBOL",
            "SERIES",
            "DIVIDEND %",
            "REDEMPTION DATE",
            "CONVERSION DATE",
        ],
        Profile::NseWarrant => &["SYMBOL", "SERIES", "MARKET LOT", "DATE OF LISTING"],
        Profile::NseDebt => &[
            "SYMBOL",
            "SERIES",
            "FACE VALUE",
            "IP RATE",
            "REDEMPTION DATE",
        ],
        Profile::NseDefault => &["ISIN", "Description", "Maturity Date"],
        Profile::NseDebtListings => &[
            "ISIN_CODE",
            "COMP_NAME",
            "ISSUE_TYPE",
            "COUPON_RATE",
            "MAT_DT",
            "LIST_STATUS",
        ],
        Profile::NseRedeemed => &[
            "ISIN Code",
            "Issuer Name",
            "Suspension Date",
            "Maturity Date",
            "Trading Status",
        ],
        Profile::NseReconciliation => &[
            "ISIN No.",
            "Name of the issuer",
            "Issuance Date",
            "Date of Maturity",
            "Payment Frequency",
        ],
        Profile::NseSgb => &[
            "ISIN",
            "Tranche",
            "Issue Date",
            "Issue price/unit",
            "Units outstanding (in grams)",
        ],
    };
    ensure!(
        required
            .iter()
            .all(|required| fields.iter().any(|field| field == required)),
        "unverified source header"
    );
    let trailing_isin = matches!(
        report.profile,
        Profile::NseDebt | Profile::NsePreference | Profile::NseWarrant
    );
    report.fields = fields;
    if trailing_isin {
        report.fields.push("[unlabelled trailing ISIN]".into());
    }
    Ok(())
}

fn delimited(file: impl Read, report: &mut Report, scan: &mut Scan) -> Result<()> {
    let input = CheckedRead::new(file.take(MAX_RAW + 1));
    // In this AMFI export, quotations inside unquoted scheme names are literal text.
    let input = if report.profile == Profile::AmfiSchemes {
        input.allow_bare_quotes()
    } else {
        input
    };
    let mut csv = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .flexible(true)
        .from_reader(input);
    let fields = csv.headers()?.iter().map(str::to_owned).collect::<Vec<_>>();
    header(&fields, report)?;
    let mut record = csv::StringRecord::new();
    while csv.read_record(&mut record)? {
        if record.iter().all(str::is_empty) {
            report.finding("empty-record", crate::input::position(&record));
            continue;
        }
        if matches!(
            report.profile,
            Profile::NseReit | Profile::NseInvit | Profile::NseIdr
        ) && record.get(0).is_some_and(|value| {
            value.starts_with("Note :") || value.starts_with("Note:") || value.starts_with('*')
        }) && record.iter().skip(1).all(str::is_empty)
        {
            report.finding("source-footnote", crate::input::position(&record));
            continue;
        }
        let values = record.iter().map(str::to_owned).collect::<Vec<_>>();
        observe(&values, crate::input::position(&record), report, scan)?;
    }
    Ok(())
}

fn nav(mut file: impl BufRead, report: &mut Report, scan: &mut Scan) -> Result<()> {
    let mut line = String::new();
    let mut row = 0;
    while (&mut file)
        .take((MAX_TEXT_ROW + 1) as u64)
        .read_line(&mut line)?
        > 0
    {
        row += 1;
        ensure!(line.len() <= MAX_TEXT_ROW, "overlong NAV line {row}");
        let text = line.trim().trim_start_matches('\u{feff}');
        if row == 1 {
            header(
                &text.split(';').map(str::to_owned).collect::<Vec<_>>(),
                report,
            )?;
        } else if text.contains(';') {
            let values = text
                .split(';')
                .map(|s| s.trim().to_owned())
                .collect::<Vec<_>>();
            observe(&values, row, report, scan)?;
        } else if !text.is_empty() {
            let label = if text.starts_with("Open Ended Schemes") {
                "Open Ended"
            } else if text.starts_with("Close Ended Schemes") {
                "Close Ended"
            } else if text.starts_with("Interval Fund") || text.starts_with("Interval Schemes") {
                "Interval"
            } else {
                "Fund-house or heading line"
            };
            *report.source_labels.entry(label.into()).or_default() += 1;
        }
        line.clear();
    }
    ensure!(row > 0, "empty fund NAV input");
    Ok(())
}

fn spreadsheet(mut file: BufReader<File>, report: &mut Report, scan: &mut Scan) -> Result<()> {
    // Verify decompressed lengths and CRC using a bounded stream before the workbook reader
    // loads shared strings. Use the same open file for both reads.
    let mut archive = zip::ZipArchive::new(&mut file)?;
    ensure!(archive.len() <= 128, "too many workbook archive entries");
    let mut remaining = MAX_EXPANDED;
    let mut names = HashSet::new();
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name()?.into_owned();
        ensure!(
            names.insert(name.clone()) && entry.enclosed_name().is_some(),
            "invalid workbook entry"
        );
        ensure!(
            !name.to_ascii_lowercase().contains("vbaproject"),
            "macro-enabled workbook"
        );
        let component_limit = if name.starts_with("xl/worksheets/") {
            remaining
        } else {
            remaining.min(32 * 1024 * 1024)
        };
        ensure!(
            entry.size() <= component_limit,
            "workbook expanded size exceeds limit"
        );
        let actual = io::copy(&mut (&mut entry).take(component_limit + 1), &mut io::sink())?;
        ensure!(
            actual <= component_limit && actual == entry.size(),
            "invalid workbook expanded size"
        );
        remaining -= actual;
    }
    drop(archive);
    file.rewind()?;
    let mut workbook = Xlsx::new(file)?;
    report.workbook_sheets = workbook.sheet_names();
    ensure!(
        report.workbook_sheets.len() == 1,
        "unverified workbook sheet inventory"
    );
    let sheet = &report.workbook_sheets[0].clone();
    let mut cells = workbook.worksheet_cells_reader(sheet)?;
    let mut row = None;
    let mut values = Vec::with_capacity(32);
    let mut formulas = 0;
    let mut coerced = 0;
    while let Some(cell) = cells.next_cell_with_formula_metadata()? {
        let (number, column) = cell.pos;
        let column = column as usize;
        ensure!(
            column < MAX_COLUMNS && number < 1_048_576,
            "workbook cell exceeds supported range"
        );
        if row != Some(number) {
            if let Some(old) = row {
                workbook_row(&mut values, old, formulas, coerced, report, scan)?;
            }
            row = Some(number);
            values.clear();
            formulas = 0;
            coerced = 0;
        }
        ensure!(
            column >= values.len(),
            "duplicate or unordered workbook cell"
        );
        values.resize(column + 1, String::new());
        let key = report
            .fields
            .get(column)
            .map(|field| field.to_ascii_lowercase());
        if cell.formula.is_some() {
            formulas += 1;
            values[column] = "[formula cached value excluded]".into();
            continue;
        }
        values[column] = match cell.value {
            DataRef::Empty => String::new(),
            DataRef::String(s) => s.trim().to_owned(),
            DataRef::SharedString(s) => s.trim().to_owned(),
            DataRef::DateTime(date) => date
                .as_datetime()
                .context("unsupported workbook date serial")?
                .date()
                .to_string(),
            DataRef::Float(_) | DataRef::Int(_)
                if key.as_ref().is_some_and(|key| key.contains("isin")) =>
            {
                coerced += 1;
                "[numeric identifier excluded]".into()
            }
            DataRef::Error(_) => "[spreadsheet error excluded]".into(),
            value => calamine::Data::from(value).to_string(),
        };
        ensure!(
            values[column].len() <= MAX_TEXT_ROW,
            "workbook cell string exceeds limit"
        );
    }
    if let Some(row) = row {
        workbook_row(&mut values, row, formulas, coerced, report, scan)?;
    }
    ensure!(!report.fields.is_empty(), "could not find workbook header");
    Ok(())
}

fn workbook_row(
    values: &mut Vec<String>,
    row: u32,
    formulas: usize,
    coerced: usize,
    report: &mut Report,
    scan: &mut Scan,
) -> Result<()> {
    let line = u64::from(row) + 1;
    if values.iter().all(String::is_empty) {
        return Ok(());
    }
    if report.fields.is_empty() {
        if values.iter().any(|v| {
            let v = v.to_ascii_lowercase();
            matches!(
                v.as_str(),
                "isin_code" | "isin code" | "isin" | "isin no." | "isin number"
            )
        }) {
            while values.last().is_some_and(String::is_empty) {
                values.pop();
            }
            header(values, report)?;
        } else {
            ensure!(line < 14, "could not locate workbook header");
            report.finding("workbook-preamble", line);
        }
        return Ok(());
    }
    while values.len() > report.fields.len() && values.last().is_some_and(String::is_empty) {
        values.pop();
    }
    if report.profile == Profile::NseSgb && values.iter().any(|v| v.eq_ignore_ascii_case("total")) {
        report.finding("workbook-total", line);
        return Ok(());
    }
    values.resize(values.len().max(report.fields.len()), String::new());
    for _ in 0..formulas {
        report.finding("formula-cell", line);
    }
    for _ in 0..coerced {
        report.finding("numeric-identifier-cell", line);
    }
    observe(values, line, report, scan)
}

fn missing(value: &str) -> bool {
    matches!(value, "" | "-" | "NA" | "N/A" | "NULL" | "Nil" | "NA.")
}

fn observe(values: &[String], row: u64, report: &mut Report, scan: &mut Scan) -> Result<()> {
    let started = Instant::now();
    report.rows += 1;
    ensure!(
        report.rows <= MAX_ROWS && values.len() <= MAX_COLUMNS,
        "source row or column limit exceeded"
    );
    if values.len() != report.fields.len() {
        report.invalid_rows += 1;
        report.finding("column-count", row);
        scan.validation += started.elapsed();
        return Ok(());
    }
    let mut hash = Sha256::new();
    for value in values {
        hash.update(value.len().to_le_bytes());
        hash.update(value.as_bytes());
    }
    let digest = hash.finalize().into();
    if !scan.previous.insert(digest) {
        report.duplicate_rows += 1;
    }
    let fields = &report.fields;
    let mut reasons = Vec::new();
    let mut ids = Vec::new();
    let mut identifier_key = None;
    let mut series = "";
    let mut symbol = "";
    for (field, value) in fields.iter().zip(values) {
        let field_lower = field.to_ascii_lowercase();
        if field_lower.contains("isin") && !field_lower.contains("description") && !missing(value) {
            let paired = matches!(report.profile, Profile::AmfiSchemes)
                && value.len() == 24
                && value.is_ascii();
            if paired {
                reasons.push("paired-isin-observation");
            }
            let candidates = if paired {
                vec![&value[..12], &value[12..]]
            } else {
                vec![value.as_str()]
            };
            for candidate in candidates {
                if valid_isin(candidate) {
                    report.valid_isin_values += 1;
                    scan.isins.insert(candidate.to_owned());
                    ids.push(candidate.to_owned());
                } else {
                    reasons.push("invalid-isin");
                }
            }
        }
        if missing(value) {
            *report.field_missing.entry(field.clone()).or_default() += 1;
            continue;
        }
        match field_lower.as_str() {
            "symbol" => symbol = value,
            "series" => {
                series = value;
                if value.len() <= 16 {
                    *report
                        .source_labels
                        .entry(format!("SERIES={value}"))
                        .or_default() += 1;
                }
            }
            "scheme code" | "code"
                if matches!(report.profile, Profile::AmfiNav | Profile::AmfiSchemes) =>
            {
                if value.bytes().all(|b| b.is_ascii_digit()) && value.len() <= 12 {
                    identifier_key = Some(value.to_owned());
                } else {
                    reasons.push("invalid-scheme-code");
                }
            }
            "scheme type" | "scheme category" | "etf underlying" | "mode_issue" | "issue_type"
            | "list_status" | "plan" | "option" | "type of bond" | "type of instrument"
            | "coupon frequency" => {
                if value.len() <= 100 && report.source_labels.len() < 1_024 {
                    *report
                        .source_labels
                        .entry(format!("{field}={value}"))
                        .or_default() += 1;
                }
            }
            "net asset value" | "market lot" | "marketlot" | "mkt lot" | "facevalue"
            | "face value" | "paid up value"
                if !report.profile.workbook() =>
            {
                if report.profile == Profile::AmfiNav
                    && field_lower == "net asset value"
                    && value.bytes().any(|b| b == b'0')
                    && value.bytes().all(|b| b == b'0' || b == b'.')
                    && value.parse::<BigDecimal>().is_ok()
                {
                    reasons.push("reported-zero-nav");
                } else if !positive(value) {
                    reasons.push("invalid-positive-decimal");
                }
            }
            "date" if matches!(report.profile, Profile::AmfiNav) => {
                if let Some(date) = date(value) {
                    *report.observed_dates.entry(date).or_default() += 1;
                } else {
                    reasons.push("invalid-observation-date");
                }
            }
            "date of listing" | "dateoflisting" | "launch date" | "closure date"
            | "maturity date" | "redemption date"
                if !report.profile.workbook() && date(value).is_none() =>
            {
                reasons.push("invalid-source-date")
            }
            _ => (),
        }
    }
    if ids.is_empty() {
        reasons.push("no-checksummed-isin");
    }
    if values.iter().any(|v| v == "[spreadsheet error excluded]") {
        reasons.push("spreadsheet-error-cell");
    }
    if !symbol.is_empty() && !matches!(report.profile, Profile::NseDebt | Profile::NsePreference) {
        identifier_key = Some(format!("{symbol}/{series}"));
    }
    if let Some(key) = identifier_key {
        if matches!(report.profile, Profile::AmfiNav | Profile::AmfiSchemes) {
            ids.sort_unstable();
            ids.dedup();
            let existing = scan.code_isins.entry(key.clone()).or_default();
            existing.extend(ids.iter().cloned());
            existing.sort_unstable();
            existing.dedup();
        }
        let mut key_hash = Sha256::new();
        for id in &ids {
            key_hash.update(id.as_bytes());
        }
        let key_hash = key_hash.finalize().into();
        if scan
            .identity
            .insert(key, key_hash)
            .is_some_and(|old| old != key_hash)
        {
            reasons.push("conflicting-identifier");
        }
    } else if let [isin] = ids.as_slice()
        && scan
            .identity
            .insert(isin.clone(), digest)
            .is_some_and(|old| old != digest)
    {
        reasons.push("differing-rows-same-isin");
    }
    if reasons.iter().any(|code| {
        matches!(
            *code,
            "invalid-isin"
                | "invalid-scheme-code"
                | "invalid-positive-decimal"
                | "invalid-observation-date"
                | "invalid-source-date"
                | "spreadsheet-error-cell"
        )
    }) {
        report.invalid_rows += 1;
    }
    for reason in reasons {
        report.finding(reason, row);
    }
    scan.validation += started.elapsed();
    Ok(())
}

fn date(value: &str) -> Option<NaiveDate> {
    [
        "%d-%b-%Y",
        "%d-%b-%y",
        "%d-%m-%Y",
        "%Y-%m-%d",
        "%B %d, %Y",
        "%d/%m/%Y",
    ]
    .into_iter()
    .find_map(|format| NaiveDate::parse_from_str(value, format).ok())
}

fn positive(value: &str) -> bool {
    let (integer, fraction) = value.split_once('.').unwrap_or((value, ""));
    !integer.is_empty()
        && integer.len() <= 20
        && fraction.len() <= 18
        && integer
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        && value.parse::<BigDecimal>().is_ok_and(|n| n > 0)
}
