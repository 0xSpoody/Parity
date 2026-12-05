use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, Read, Write},
    path::Path,
    str::FromStr,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use clap::ValueEnum;
use csv::{Reader, StringRecord, Trim};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::types::BigDecimal;
use tempfile::NamedTempFile;

const NSE_HEADER: &[&str] = &[
    "SYMBOL",
    "NAME OF COMPANY",
    "SERIES",
    "DATE OF LISTING",
    "PAID UP VALUE",
    "MARKET LOT",
    "ISIN NUMBER",
    "FACE VALUE",
];
const NSE_SME_HEADER: &[&str] = &[
    "SYMBOL",
    "NAME_OF_COMPANY",
    "SERIES",
    "DATE_OF_LISTING",
    "PAID_UP_VALUE",
    "ISIN_NUMBER",
    "FACE_VALUE",
    "",
];
const NAME_CHANGE_HEADER: &[&str] = &[
    "SYMBOL",
    "OLD NAME OF THE COMPANY",
    "NEW NAME OF THE COMPANY",
    "EFFECTIVE DATE",
];
const SYMBOL_CHANGE_HEADER: &[&str] = &[
    "NAME OF THE COMPANY",
    "OLD SYMBOL",
    "NEW SYMBOL",
    "EFFECTIVE DATE",
];
const EVENT_HEADER: &[&str] = &["symbol", "series", "isin", "display_name", "status"];
pub(crate) const CROSSWALK_HEADER: &[&str] = &[
    "isin",
    "symbol",
    "series",
    "line_key",
    "issuer_key",
    "legal_name",
    "share_form",
    "share_class",
    "paid_status",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum Source {
    Nse,
    Bse,
    FixtureNse,
    FixtureBse,
}

impl Source {
    pub fn code(self) -> &'static str {
        match self {
            Self::Nse => "nse",
            Self::Bse => "bse",
            Self::FixtureNse => "fixture-nse",
            Self::FixtureBse => "fixture-bse",
        }
    }

    pub fn fixture(self) -> bool {
        matches!(self, Self::FixtureNse | Self::FixtureBse)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum Format {
    NseEquityListV1,
    NseSmeListV1,
    NseSmeListV2,
    BseCashScripV1,
    NseNameChangesV1,
    NseSymbolChangesV1,
    VerifiedEquityEventsV1,
    FixtureEquityV1,
}

impl Format {
    pub fn code(self) -> &'static str {
        match self {
            Self::NseEquityListV1 => "nse-equity-list-v1",
            Self::NseSmeListV1 => "nse-sme-list-v1",
            Self::NseSmeListV2 => "nse-sme-list-v2",
            Self::BseCashScripV1 => "bse-cash-scrip-v1",
            Self::NseNameChangesV1 => "nse-name-changes-v1",
            Self::NseSymbolChangesV1 => "nse-symbol-changes-v1",
            Self::VerifiedEquityEventsV1 => "verified-equity-events-v1",
            Self::FixtureEquityV1 => "fixture-equity-v1",
        }
    }

    pub fn validate_source(self, source: Source) -> Result<()> {
        ensure!(
            (source == Source::Bse) == (self == Self::BseCashScripV1),
            "BSE adapter blocked for this source and format pairing. Use the reviewed positional cash scrip profile"
        );
        ensure!(
            source.fixture() == (self == Self::FixtureEquityV1),
            "fixture sources require fixture-equity-v1"
        );
        Ok(())
    }

    pub(crate) fn exchange_snapshot(self) -> bool {
        matches!(
            self,
            Self::NseEquityListV1 | Self::NseSmeListV1 | Self::NseSmeListV2 | Self::BseCashScripV1
        )
    }

    pub fn history(self) -> bool {
        matches!(self, Self::NseNameChangesV1 | Self::NseSymbolChangesV1)
    }

    pub(crate) fn header(self) -> &'static [&'static str] {
        match self {
            Self::NseEquityListV1 | Self::NseSmeListV1 => NSE_HEADER,
            Self::NseSmeListV2 => NSE_SME_HEADER,
            Self::BseCashScripV1 => &[],
            Self::NseNameChangesV1 => NAME_CHANGE_HEADER,
            Self::NseSymbolChangesV1 => SYMBOL_CHANGE_HEADER,
            Self::VerifiedEquityEventsV1 | Self::FixtureEquityV1 => EVENT_HEADER,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Reject {
    pub line: u64,
    pub code: &'static str,
    pub detail: String,
}

impl Reject {
    pub fn new(line: u64, code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            line,
            code,
            detail: detail.into(),
        }
    }
}

#[derive(Debug)]
pub struct Artifact {
    pub sha256: [u8; 32],
    pub bytes: i64,
    pub(crate) archive: Option<NamedTempFile>,
}

impl Artifact {
    pub(crate) fn archive(&mut self, directory: &Path) -> Result<Archived> {
        let mut temp = self
            .archive
            .take()
            .context("publishing requires an archived input")?;
        temp.flush()?;
        temp.as_file().sync_all()?;
        let path = directory.join(hex::encode(self.sha256));
        if let Err(error) = temp.persist_noclobber(&path) {
            if error.error.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(error.error.into());
            }
            let (digest, bytes) = digest_file(&path)?;
            ensure!(
                digest == self.sha256 && bytes == self.bytes,
                "artifact archive checksum mismatch"
            );
        }
        Ok(Archived {
            sha256: self.sha256,
            bytes: self.bytes,
            path: path
                .into_os_string()
                .into_string()
                .map_err(|_| anyhow::anyhow!("archive path is not Unicode"))?,
        })
    }
}

pub(crate) struct Archived {
    pub sha256: [u8; 32],
    pub bytes: i64,
    pub path: String,
}

fn digest_file(path: &Path) -> Result<([u8; 32], i64)> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let bytes = std::io::copy(&mut file, &mut hash)?.try_into()?;
    Ok((hash.finalize().into(), bytes))
}

// csv accepts some forms of broken quoting. Check the byte-level contract while hashing the
// original bytes, before handing them to its streaming decoder.
pub(crate) struct CheckedRead<R = BufReader<File>> {
    file: R,
    hash: Option<Sha256>,
    bytes: i64,
    byte_limit: Option<i64>,
    archive: Option<NamedTempFile>,
    state: Quote,
    line: u64,
    line_bytes: usize,
    after_cr: bool,
    bare_quotes: bool,
}

#[derive(PartialEq)]
enum Quote {
    Start,
    Bare,
    Quoted,
    Closed,
}

impl<R> CheckedRead<R> {
    pub(crate) fn new(file: R) -> Self {
        Self {
            file,
            archive: None,
            hash: None,
            bytes: 0,
            byte_limit: None,
            state: Quote::Start,
            line: 1,
            line_bytes: 0,
            after_cr: false,
            bare_quotes: false,
        }
    }

    pub(crate) fn into_inner(self) -> R {
        self.file
    }

    pub(crate) fn allow_bare_quotes(mut self) -> Self {
        self.bare_quotes = true;
        self
    }
}

impl<R: Read> Read for CheckedRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let count = self.file.read(buf)?;
        if self
            .byte_limit
            .is_some_and(|limit| self.bytes + count as i64 > limit)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CSV exceeds synchronization byte limit",
            ));
        }
        let invalid = |line| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("malformed CSV at line {line}"),
            )
        };
        if count == 0 && (self.state == Quote::Quoted || self.after_cr) {
            return Err(invalid(self.line));
        }
        // Only the decoder handles an optional UTF-8 BOM. Skip it in the lexical state machine.
        let mut scan = &buf[..count];
        if self.bytes == 0 && scan.starts_with(b"\xef\xbb\xbf") {
            scan = &scan[3..];
        }
        for &byte in scan {
            self.line_bytes += 1;
            if self.line_bytes > 16 * 1024 || byte == 0 || (self.after_cr && byte != b'\n') {
                return Err(invalid(self.line));
            }
            self.after_cr = byte == b'\r';
            self.state = match (&self.state, byte) {
                (Quote::Quoted, b'\n' | b'\r') => return Err(invalid(self.line)),
                (Quote::Quoted, b'"') => Quote::Closed,
                (Quote::Quoted, _) => Quote::Quoted,
                (Quote::Closed, b'"') | (Quote::Start, b'"') => Quote::Quoted,
                (_, b',') => Quote::Start,
                (_, b'\r') => Quote::Start,
                (_, b'\n') => {
                    self.line += 1;
                    self.line_bytes = 0;
                    Quote::Start
                }
                (Quote::Closed, _) => return Err(invalid(self.line)),
                (Quote::Bare, b'"') if !self.bare_quotes => return Err(invalid(self.line)),
                _ => Quote::Bare,
            };
        }
        if let Some(hash) = self.hash.as_mut() {
            hash.update(&buf[..count]);
        }
        self.bytes += count as i64;
        if let Some(archive) = self.archive.as_mut() {
            archive.write_all(&buf[..count])?;
        }
        Ok(count)
    }
}

pub(crate) fn csv(
    path: &Path,
    archive: Option<&Path>,
    header: &[&str],
    byte_limit: Option<i64>,
) -> Result<Reader<CheckedRead>> {
    let mut csv = checked_csv(path, archive, byte_limit, true, Trim::All)?;
    ensure!(
        csv.headers()?.iter().eq(header.iter().copied()),
        "unexpected CSV header for {}",
        path.display()
    );
    Ok(csv)
}

fn checked_csv(
    path: &Path,
    archive: Option<&Path>,
    byte_limit: Option<i64>,
    headers: bool,
    trim: Trim,
) -> Result<Reader<CheckedRead>> {
    let mut input = CheckedRead::new(BufReader::with_capacity(
        128 * 1024,
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    ));
    input.hash = Some(Sha256::new());
    input.byte_limit = byte_limit;
    input.archive = archive.map(NamedTempFile::new_in).transpose()?;
    Ok(csv::ReaderBuilder::new()
        .has_headers(headers)
        .trim(trim)
        .buffer_capacity(128 * 1024)
        .from_reader(input))
}

pub(crate) fn bse_csv(
    path: &Path,
    archive: Option<&Path>,
    byte_limit: Option<i64>,
) -> Result<Reader<CheckedRead>> {
    let limit = crate::bse_audit::MAX_BYTES as i64;
    // The optional audit header is hashed with its original decoded spacing.
    checked_csv(
        path,
        archive,
        Some(byte_limit.unwrap_or(limit).min(limit)),
        false,
        Trim::None,
    )
}

pub(crate) fn source_csv(path: &Path, format: Format) -> Result<Reader<CheckedRead>> {
    csv(path, None, format.header(), None)
}

pub(crate) fn artifact(csv: Reader<CheckedRead>) -> Artifact {
    let input = csv.into_inner();
    Artifact {
        sha256: input
            .hash
            .expect("cash CSV parser hashes input")
            .finalize()
            .into(),
        bytes: input.bytes,
        archive: input.archive,
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Claim {
    pub line: u64,
    pub isin: String,
    pub symbol: String,
    pub series: String,
    pub line_key: String,
    pub issuer_key: String,
    pub legal_name: String,
    pub share_form: String,
    pub share_class: Option<String>,
    pub paid_status: String,
}

impl Claim {
    fn issue_matches(&self, other: &Self) -> bool {
        self.issuer_key == other.issuer_key
            && self.legal_name == other.legal_name
            && self.share_form == other.share_form
            && self.share_class == other.share_class
            && self.paid_status == other.paid_status
    }
}

#[derive(Debug)]
pub struct Record {
    pub line: u64,
    pub display_name: String,
    pub status: String,
    pub claim: usize,
    raw_terms: String,
}

#[derive(Debug)]
pub struct Input {
    pub source: Artifact,
    pub crosswalk: Artifact,
    pub claims: Vec<Claim>,
    pub records: Vec<Record>,
    pub source_rows: usize,
    pub duplicate_rows: usize,
    pub rejects: Vec<Reject>,
    pub parse_time: Duration,
    pub validation_time: Duration,
}

impl Input {
    /// Stable content identity for a successfully normalized cash edition.
    /// File names, row positions and transport metadata are retained separately.
    pub(crate) fn normalized_sha256(&self) -> Result<Option<String>> {
        use sha2::{Digest, Sha256};

        if !self.rejects.is_empty() {
            return Ok(None);
        }
        let mut rows = self
            .records
            .iter()
            .map(|record| {
                let claim = &self.claims[record.claim];
                (claim, record)
            })
            .collect::<Vec<_>>();
        rows.sort_unstable_by_key(|&(claim, _)| (&claim.symbol, &claim.series));
        let mut hash = Sha256::new();
        hash.update(b"parity-cash-edition-v1\n");
        for (claim, observation) in rows {
            hash.update(serde_json::to_vec(&(
                &claim.isin,
                &claim.symbol,
                &claim.series,
                &claim.line_key,
                &claim.issuer_key,
                &claim.legal_name,
                &claim.share_form,
                &claim.share_class,
                &claim.paid_status,
                &observation.display_name,
                &observation.status,
                &observation.raw_terms,
            ))?);
            hash.update(b"\n");
        }
        Ok(Some(hex::encode(hash.finalize())))
    }
}

#[cfg(test)]
#[test]
fn cash_fingerprint_ignores_row_order_and_tracks_effective_values() {
    let claim = |symbol: &str| Claim {
        line: 1,
        isin: "INE002A01018".into(),
        symbol: symbol.into(),
        series: "EQ".into(),
        line_key: symbol.into(),
        issuer_key: "fixture".into(),
        legal_name: "Fixture Ltd".into(),
        share_form: "ordinary".into(),
        share_class: None,
        paid_status: "fully_paid".into(),
    };
    let artifact = || Artifact {
        sha256: [0; 32],
        bytes: 0,
        archive: None,
    };
    let mut input = Input {
        source: artifact(),
        crosswalk: artifact(),
        claims: vec![claim("ACME"), claim("BETA")],
        records: (0..2)
            .map(|claim| Record {
                line: claim as u64 + 2,
                display_name: "Fixture".into(),
                status: "active".into(),
                claim,
                raw_terms: "10".into(),
            })
            .collect(),
        source_rows: 2,
        duplicate_rows: 0,
        rejects: Vec::new(),
        parse_time: Duration::ZERO,
        validation_time: Duration::ZERO,
    };
    let original = input.normalized_sha256().unwrap();
    assert!(original.is_some());
    input.records.reverse();
    input.records[0].line = 20;
    assert_eq!(input.normalized_sha256().unwrap(), original);
    input.records[0].raw_terms = "100".into();
    assert_ne!(input.normalized_sha256().unwrap(), original);
}

pub fn valid_isin(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 12
        || !bytes[..2].iter().all(u8::is_ascii_uppercase)
        || !bytes[11].is_ascii_digit()
    {
        return false;
    }
    let mut sum = 0;
    let mut double = false;
    for &byte in bytes.iter().rev() {
        let number = match byte {
            b'0'..=b'9' => u16::from(byte - b'0'),
            b'A'..=b'Z' => u16::from(byte - b'A' + 10),
            _ => return false,
        };
        let digit = (number % 10) * if double { 2 } else { 1 };
        sum += digit / 10 + digit % 10;
        double = !double;
        if number >= 10 {
            let digit = (number / 10) * if double { 2 } else { 1 };
            sum += digit / 10 + digit % 10;
            double = !double;
        }
    }
    sum.is_multiple_of(10)
}

pub fn code(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 80
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

pub(crate) fn decimal(value: &str) -> Option<BigDecimal> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || whole.trim_start_matches('0').len() > 20
        || fraction.trim_end_matches('0').len() > 18
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        || value.len() > 64
    {
        return None;
    }
    BigDecimal::from_str(value).ok()
}

pub(crate) fn nonempty(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
}

pub(crate) fn position(row: &StringRecord) -> u64 {
    row.position()
        .expect("CSV reader sets record positions")
        .line()
}

type ClaimLookup = HashMap<String, Vec<usize>>;

fn read_claims(
    path: &Path,
    archive: Option<&Path>,
    byte_limit: Option<i64>,
) -> Result<(Artifact, Vec<Claim>, ClaimLookup)> {
    let mut reader = csv(path, archive, CROSSWALK_HEADER, byte_limit)?;
    let mut row = StringRecord::new();
    let mut claims: Vec<Claim> = Vec::new();
    let mut lookup: ClaimLookup = HashMap::new();
    while reader.read_record(&mut row)? {
        let fields: Vec<&str> = row.iter().collect();
        let line = position(&row);
        ensure!(
            valid_isin(fields[0])
                && nonempty(fields[1], 255)
                && code(fields[2])
                && code(fields[3])
                && nonempty(fields[4], 255)
                && nonempty(fields[5], 500)
                && matches!(fields[6], "ordinary" | "preference")
                && (fields[7].is_empty() || code(fields[7]))
                && matches!(fields[8], "fully_paid" | "partly_paid" | "unknown"),
            "invalid crosswalk at line {line}"
        );
        let claim = Claim {
            line,
            isin: fields[0].into(),
            symbol: fields[1].into(),
            series: fields[2].into(),
            line_key: fields[3].into(),
            issuer_key: fields[4].into(),
            legal_name: fields[5].into(),
            share_form: fields[6].into(),
            share_class: (!fields[7].is_empty()).then(|| fields[7].into()),
            paid_status: fields[8].into(),
        };
        let indices = lookup.entry(claim.isin.clone()).or_default();
        if let Some(previous) = indices.first() {
            ensure!(
                claims[*previous].issue_matches(&claim),
                "ambiguous issuer or issue crosswalk at line {line}"
            );
        }
        ensure!(
            !indices
                .iter()
                .any(|&i| claims[i].symbol == claim.symbol && claims[i].series == claim.series),
            "duplicate crosswalk key at line {line}"
        );
        indices.push(claims.len());
        claims.push(claim);
    }
    ensure!(!claims.is_empty(), "empty verified crosswalk");
    Ok((artifact(reader), claims, lookup))
}

pub fn load(
    file: &Path,
    crosswalk: &Path,
    format: Format,
    market_date: NaiveDate,
    archive: Option<&Path>,
) -> Result<Input> {
    load_with_limit(file, crosswalk, format, market_date, archive, None)
}

pub(crate) fn load_with_limit(
    file: &Path,
    crosswalk: &Path,
    format: Format,
    market_date: NaiveDate,
    archive: Option<&Path>,
    byte_limit: Option<i64>,
) -> Result<Input> {
    ensure!(!format.history(), "NSE notices are audit-only");
    let before_claims = Instant::now();
    let (crosswalk, claims, lookup) =
        read_claims(crosswalk, archive, byte_limit).context("read verified crosswalk")?;
    let mut parse_time = Duration::ZERO;
    let mut validation_time = before_claims.elapsed();
    let bse = format == Format::BseCashScripV1;
    let mut reader = if bse {
        bse_csv(file, archive, byte_limit)?
    } else {
        csv(file, archive, format.header(), byte_limit)?
    };
    let mut row = StringRecord::new();
    let mut records: Vec<Record> = Vec::new();
    let mut rejects = Vec::new();
    let mut seen_claims = vec![None; claims.len()];
    let mut symbol_keys: HashMap<(&str, &str), usize> = HashMap::new();
    let mut line_keys: HashMap<(&str, &str), usize> = HashMap::new();
    let mut scrips = HashMap::new();
    let mut source_rows = 0;
    let mut duplicate_rows = 0;
    loop {
        let start = Instant::now();
        let more = reader.read_record(&mut row).context("decode source CSV")?;
        parse_time += start.elapsed();
        if !more {
            break;
        }
        let start = Instant::now();
        source_rows += 1;
        let normalized = if bse {
            ensure!(
                source_rows <= crate::bse_audit::MAX_ROWS && row.len() == crate::bse_audit::COLUMNS,
                "BSE cash file exceeds row bound or has an unsupported record width"
            );
            if matches!(row[7].trim(), "DB" | "GS" | "MF") {
                validation_time += start.elapsed();
                continue;
            }
            normalize_bse(&row, &claims, &lookup).and_then(|(scrip, record)| {
                let observed = scrips.entry(scrip).or_insert(record.claim);
                if *observed != record.claim {
                    return Err(Reject::new(
                        record.line,
                        "conflicting-scrip-code",
                        "one scrip code claims different reviewed listing lines",
                    ));
                }
                Ok(record)
            })
        } else {
            normalize(&row, format, market_date, &claims, &lookup)
        };
        match normalized {
            Err(reject) => rejects.push(reject),
            Ok(record) => {
                let claim = &claims[record.claim];
                if let Some(index) = seen_claims[record.claim] {
                    let previous: &Record = &records[index];
                    if previous.display_name == record.display_name
                        && previous.status == record.status
                        && previous.raw_terms == record.raw_terms
                    {
                        duplicate_rows += 1;
                    } else {
                        rejects.push(Reject::new(
                            record.line,
                            "conflicting-record",
                            "repeated row has different assertions",
                        ));
                    }
                } else if symbol_keys.contains_key(&(claim.symbol.as_str(), claim.series.as_str()))
                    || line_keys.contains_key(&(claim.isin.as_str(), claim.line_key.as_str()))
                {
                    rejects.push(Reject::new(
                        record.line,
                        "conflicting-record",
                        "multiple rows claim a symbol or stable line",
                    ));
                } else {
                    let index = records.len();
                    seen_claims[record.claim] = Some(index);
                    symbol_keys.insert((&claim.symbol, &claim.series), index);
                    line_keys.insert((&claim.isin, &claim.line_key), index);
                    records.push(record);
                }
            }
        }
        validation_time += start.elapsed();
    }
    ensure!(source_rows > 0, "source file contains no data rows");
    Ok(Input {
        source: artifact(reader),
        crosswalk,
        claims,
        records,
        source_rows,
        duplicate_rows,
        rejects,
        parse_time,
        validation_time,
    })
}

fn normalize_bse(
    row: &StringRecord,
    claims: &[Claim],
    lookup: &ClaimLookup,
) -> std::result::Result<(i64, Record), Reject> {
    use crate::bse_audit::{self, Status};
    let line = position(row);
    let reject = |code, detail| Reject::new(line, code, detail);
    if row[7].trim() != "EQ" {
        return Err(reject(
            "unsupported-bse-type",
            "only independently scoped cash-equity observations can be normalized",
        ));
    }
    let (scrip, equity) =
        bse_audit::equity(row).map_err(|reason| reject("invalid-bse-row", reason))?;
    let status = match equity.status {
        Status::Active => "active",
        Status::Suspended => "suspended",
        Status::Inactive => {
            return Err(reject(
                "unresolved-bse-inactive",
                "inactive scrip requires independent lifecycle evidence",
            ));
        }
    };
    let claim = lookup
        .get(equity.isin.as_str())
        .and_then(|ids| {
            ids.iter()
                .copied()
                .find(|&id| claims[id].symbol == equity.symbol && claims[id].series == equity.group)
        })
        .ok_or_else(|| {
            reject(
                "unverified-crosswalk",
                "no verified issuer and line match for this BSE ISIN, symbol and group",
            )
        })?;
    let raw_terms = format!(
        "{scrip}|{}|{}|{}",
        equity.market_lot,
        equity.face_paise,
        equity.tick.normalized()
    );
    Ok((
        scrip,
        Record {
            line,
            display_name: equity.name,
            status: status.into(),
            claim,
            raw_terms,
        },
    ))
}

fn normalize(
    row: &StringRecord,
    format: Format,
    market_date: NaiveDate,
    claims: &[Claim],
    lookup: &ClaimLookup,
) -> std::result::Result<Record, Reject> {
    let line = position(row);
    let reject = |code, reason| Reject::new(line, code, reason);
    let snapshot = if format.exchange_snapshot() {
        let snapshot = snapshot(row, format)?;
        snapshot.check_cutoff(market_date)?;
        Some(snapshot)
    } else {
        None
    };
    let (symbol, series, isin, name, status) = if let Some(snapshot) = &snapshot {
        (
            snapshot.symbol,
            snapshot.series,
            snapshot.isin,
            snapshot.name,
            "active",
        )
    } else {
        (&row[0], &row[1], &row[2], &row[3], &row[4])
    };
    if !valid_isin(isin) {
        return Err(reject("invalid-isin", "ISIN format or checksum is invalid"));
    }
    if !nonempty(symbol, 255)
        || !code(series)
        || !nonempty(name, 500)
        || !matches!(status, "active" | "suspended" | "delisted")
    {
        return Err(reject(
            "invalid-listing",
            "invalid required listing field or status",
        ));
    }
    let claim = lookup
        .get(isin)
        .and_then(|ids| {
            ids.iter()
                .copied()
                .find(|&id| claims[id].symbol == symbol && claims[id].series == series)
        })
        .ok_or_else(|| {
            reject(
                "unverified-crosswalk",
                "no verified issuer and line match for this ISIN, symbol and series",
            )
        })?;
    let raw_terms = if let Some(snapshot) = snapshot {
        let paid_status = claims[claim].paid_status.as_str();
        if (paid_status == "fully_paid" && snapshot.paid != snapshot.face)
            || (paid_status == "partly_paid" && snapshot.paid >= snapshot.face)
        {
            return Err(reject(
                "invalid-terms",
                "paid-up value conflicts with the verified paid status",
            ));
        }
        format!(
            "{}|{}|{:?}|{}",
            snapshot.date,
            snapshot.paid.normalized(),
            snapshot.lot,
            snapshot.face.normalized()
        )
    } else {
        String::new()
    };
    Ok(Record {
        line,
        display_name: name.into(),
        status: status.into(),
        claim,
        raw_terms,
    })
}

pub(crate) struct Snapshot<'a> {
    pub line: u64,
    pub symbol: &'a str,
    pub name: &'a str,
    pub series: &'a str,
    pub isin: &'a str,
    pub date: NaiveDate,
    pub paid: BigDecimal,
    pub face: BigDecimal,
    pub lot: Option<u64>,
    pub decimal_places: usize,
}

impl Snapshot<'_> {
    pub(crate) fn check_cutoff(&self, cutoff: NaiveDate) -> std::result::Result<(), Reject> {
        if self.date > cutoff {
            return Err(Reject::new(
                self.line,
                "future-listing",
                format!(
                    "listing date {} is after audit or publication date {cutoff}",
                    self.date
                ),
            ));
        }
        if self
            .symbol
            .rsplit_once("-RE")
            .is_some_and(|(root, suffix)| {
                !root.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
            })
        {
            return Err(Reject::new(
                self.line,
                "product-type-review",
                "possible rights-entitlement symbol requires authoritative product classification",
            ));
        }
        Ok(())
    }
}

pub(crate) fn long_date(value: &str) -> Option<NaiveDate> {
    let (_, year) = value.rsplit_once('-')?;
    (year.len() == 4)
        .then(|| NaiveDate::parse_from_str(value, "%d-%b-%Y").ok())
        .flatten()
}

fn sme_date(value: &str) -> Option<NaiveDate> {
    let (day_month, year) = value.rsplit_once('-')?;
    if year.len() != 2 || !year.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // The observed SME profile represents years within the 2000s.
    long_date(&format!("{day_month}-20{year}"))
}

pub(crate) fn snapshot(
    row: &StringRecord,
    format: Format,
) -> std::result::Result<Snapshot<'_>, Reject> {
    let line = position(row);
    let reject = |code, detail| Reject::new(line, code, detail);
    let (sme, layout_v2) = (
        format != Format::NseEquityListV1,
        format == Format::NseSmeListV2,
    );
    let (isin, face) = if layout_v2 {
        (&row[5], &row[6])
    } else {
        (&row[6], &row[7])
    };
    let (symbol, name, series, paid) = (&row[0], &row[1], &row[2], &row[4]);
    if !valid_isin(isin) {
        return Err(reject("invalid-isin", "ISIN format or checksum is invalid"));
    }
    if !nonempty(symbol, 255) || !nonempty(name, 500) {
        return Err(reject(
            "invalid-listing",
            "missing or invalid symbol or company name",
        ));
    }
    let main_series = |s: &str| {
        matches!(s, "EQ" | "BE" | "BZ")
            || matches!(
                s.as_bytes(),
                [
                    b'E' | b'X' | b'P' | b'O' | b'Q' | b'F',
                    b'1'..=b'9' | b'A'..=b'Z',
                ]
            )
    };
    if (sme && !matches!(series, "SM" | "ST" | "SZ")) || (!sme && !main_series(series)) {
        return Err(reject(
            "unverified-series",
            "series outside the supported snapshot profile",
        ));
    }
    if layout_v2 && !row[7].is_empty() {
        return Err(reject(
            "unexpected-sme-field",
            "SME trailing field must be empty",
        ));
    }
    let date = if layout_v2 {
        sme_date(&row[3])
    } else {
        long_date(&row[3])
    }
    .ok_or_else(|| {
        reject(
            "invalid-listing-date",
            "listing date does not match the file profile",
        )
    })?;
    let lot = if layout_v2 {
        None
    } else {
        Some(
            row[5]
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    reject(
                        "invalid-market-lot",
                        "market lot must be a positive integer",
                    )
                })?,
        )
    };
    let (Some(paid_value), Some(face_value)) = (decimal(paid), decimal(face)) else {
        return Err(reject(
            "invalid-terms",
            "paid-up and face values must fit the exact decimal profile",
        ));
    };
    if face_value <= 0 || paid_value > face_value {
        return Err(reject(
            "invalid-terms",
            "face value must be positive and at least the paid-up value",
        ));
    }
    let decimal_places = [paid, face]
        .into_iter()
        .filter_map(|s| s.split_once('.'))
        .map(|(_, fraction)| fraction.trim_end_matches('0').len())
        .max()
        .unwrap_or(0);
    Ok(Snapshot {
        line,
        symbol,
        name,
        series,
        isin,
        date,
        paid: paid_value,
        face: face_value,
        lot,
        decimal_places,
    })
}
