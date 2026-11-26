use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use clap::ValueEnum;
use csv::{StringRecord, Trim};
use serde::Serialize;

use super::stream::Input;
use crate::input::{CheckedRead, valid_isin};

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    NseFoMii,
    NseFoLots,
    NseFoFreeze,
    NseIndexNames,
    NseIndexMembers,
}

#[derive(Serialize)]
pub struct Finding {
    count: usize,
    sample_lines: Vec<u64>,
}

#[derive(Serialize)]
pub struct Audit {
    pub profile: Profile,
    pub sha256: String,
    pub bytes: i64,
    pub rows: usize,
    pub counts: BTreeMap<String, usize>,
    pub findings: BTreeMap<&'static str, Finding>,
    pub elapsed_ms: f64,
}

impl Audit {
    fn count(&mut self, label: String) {
        *self.counts.entry(label).or_default() += 1;
    }

    fn finding(&mut self, name: &'static str, line: u64) {
        let entry = self.findings.entry(name).or_insert_with(|| Finding {
            count: 0,
            sample_lines: Vec::new(),
        });
        entry.count += 1;
        if entry.sample_lines.len() < 10 {
            entry.sample_lines.push(line);
        }
    }
}

const NAMES: &str = "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,Points Change,Change(%),Volume,Turnover (Rs. Cr.),P/E,P/B,Div Yield";
const MEMBERS: &str = "Company Name,Industry,Symbol,Series,ISIN Code";
const FREEZE: &str = "S.No.,SYMBOL,VOL_FRZ_QTY";
const MII_COLUMNS: [&str; 18] = [
    "FinInstrmId",
    "UndrlygFinInstrmId",
    "FinInstrmNm",
    "TckrSymb",
    "XpryDt",
    "StrkPric",
    "OptnTp",
    "NewBrdLotQty",
    "BidIntrvl",
    "SttlmMtd",
    "DelFlg",
    "TradgStsNrmlMkt",
    "OptnExrcStyle",
    "Mltplr",
    "OrgnlXpryDt",
    "Ccy",
    "ISIN",
    "SgmtId",
];

pub fn run(profile: Profile, file: &Path) -> Result<Audit> {
    let started = Instant::now();
    let mut csv = csv::ReaderBuilder::new()
        .trim(Trim::All)
        .from_reader(CheckedRead::new(Input::open(file, None)?));
    let header = csv.headers()?.clone();
    let mii: Vec<_> = if matches!(profile, Profile::NseFoMii) {
        MII_COLUMNS
            .iter()
            .map(|name| {
                header
                    .iter()
                    .position(|field| field == *name)
                    .with_context(|| format!("missing {name}"))
            })
            .collect::<Result<_>>()?
    } else {
        Vec::new()
    };
    let header_ok = match profile {
        Profile::NseFoMii => header
            .iter()
            .eq(include_str!("nse-mii-header.csv").trim().split(',')),
        Profile::NseFoFreeze => header.iter().eq(FREEZE.split(',')),
        Profile::NseIndexNames => header.iter().eq(NAMES.split(',')),
        Profile::NseIndexMembers => header.iter().eq(MEMBERS.split(',')),
        Profile::NseFoLots => {
            header.len() > 2
                && header.iter().take(2).eq(["UNDERLYING", "SYMBOL"])
                && header
                    .iter()
                    .skip(2)
                    .all(|s| NaiveDate::parse_from_str(&format!("01-{s}"), "%d-%b-%y").is_ok())
                && header.iter().collect::<HashSet<_>>().len() == header.len()
        }
    };
    ensure!(header_ok, "unexpected header for {profile:?}");

    let mut report = Audit {
        profile,
        sha256: String::new(),
        bytes: 0,
        rows: 0,
        counts: BTreeMap::new(),
        findings: BTreeMap::new(),
        elapsed_ms: 0.0,
    };
    let mut seen = HashSet::new();
    let mut member_symbols = HashMap::new();
    let mut native_symbols = HashMap::<String, String>::new();
    let mut native_underlyings = HashSet::<String>::new();
    let mut row = StringRecord::new();
    while csv.read_record(&mut row)? {
        let line = row.position().context("missing CSV row position")?.line();
        report.rows += 1;
        let mut track = |key: String, report: &mut Audit| {
            if !seen.insert(key) {
                report.finding("duplicate-key", line);
            }
        };
        match profile {
            Profile::NseFoMii => {
                let [
                    id,
                    underlying,
                    kind,
                    symbol,
                    expiry,
                    strike,
                    right,
                    lot,
                    tick,
                    settlement,
                    deleted,
                    status,
                    exercise,
                    multiplier,
                    original,
                    currency,
                    isin,
                    segment,
                ] = std::array::from_fn(|i| &row[mii[i]]);
                track(id.to_owned(), &mut report);
                report.count(format!("status:{status}"));
                if deleted == "Y" {
                    report.count("deletion-marked".into());
                    continue;
                }
                report.count(format!("product:{kind}"));
                if deleted != "N" || !["FUTIDX", "FUTSTK", "OPTIDX", "OPTSTK"].contains(&kind) {
                    report.finding("unrecognized-product-or-deletion-flag", line);
                    continue;
                }
                if id.parse::<u64>().ok().filter(|id| *id > 0).is_none()
                    || underlying
                        .parse::<u64>()
                        .ok()
                        .filter(|id| *id > 0)
                        .is_none()
                    || symbol.is_empty()
                {
                    report.finding("missing-or-invalid-native-identifier", line);
                } else {
                    if let Some(prior) = native_symbols.get(symbol) {
                        if prior != underlying {
                            report.finding("conflicting-native-underlying", line);
                        }
                    } else {
                        native_symbols.insert(symbol.to_owned(), underlying.to_owned());
                    }
                    if !native_underlyings.contains(underlying) {
                        native_underlyings.insert(underlying.to_owned());
                    }
                }
                if expiry.parse::<i64>().is_err()
                    || (!original.is_empty() && original.parse::<i64>().is_err())
                {
                    report.finding("invalid-raw-expiry", line);
                }
                if !positive_integer(lot) || !positive_decimal(tick) {
                    report.finding("invalid-lot-or-tick", line);
                }
                let valid_product = if kind.starts_with("OPT") {
                    ["CE", "PE"].contains(&right)
                        && positive_decimal(strike)
                        && !exercise.is_empty()
                } else {
                    right == "XX" && strike == "-1"
                };
                if !valid_product {
                    report.finding("inconsistent-product-fields", line);
                }
                for (field, value) in [
                    ("missing-original-expiry", original),
                    ("missing-multiplier", multiplier),
                    ("missing-settlement", settlement),
                    ("missing-currency", currency),
                    ("missing-isin", isin),
                    ("missing-segment", segment),
                ] {
                    if value.is_empty() {
                        report.finding(field, line);
                    }
                }
                if !isin.is_empty() && !valid_isin(isin) {
                    report.finding("invalid-isin", line);
                }
            }
            Profile::NseFoLots => {
                if &row[0] == "Derivatives on Individual Securities"
                    && &row[1] == "Symbol"
                    && row
                        .iter()
                        .skip(2)
                        .take_while(|s| !s.is_empty())
                        .eq(header.iter().skip(2).take(3))
                    && row.iter().skip(5).all(str::is_empty)
                {
                    report.count("section-header".into());
                    continue;
                }
                track(row[1].to_owned(), &mut report);
                if row[0].is_empty() || row[1].is_empty() {
                    report.finding("missing-underlying-label", line);
                }
                for cell in row.iter().skip(2) {
                    if cell.is_empty() || cell == "-" {
                        report.count("unspecified-month-lot".into());
                    } else if !positive_integer(cell) {
                        report.finding("invalid-month-lot", line);
                    } else {
                        report.count("positive-month-lot".into());
                    }
                }
            }
            Profile::NseFoFreeze => {
                track(row[1].to_owned(), &mut report);
                if row[1].is_empty() || !positive_integer(&row[0]) || !positive_integer(&row[2]) {
                    report.finding("invalid-freeze-record", line);
                }
            }
            Profile::NseIndexNames => {
                report.count(format!("observed-index-date:{}", &row[1]));
                track(format!("{}:{}", &row[1], &row[0]), &mut report);
                if row[0].is_empty() || NaiveDate::parse_from_str(&row[1], "%d-%m-%Y").is_err() {
                    report.finding("invalid-index-name-or-date", line);
                }
            }
            Profile::NseIndexMembers => {
                track(row[4].to_owned(), &mut report);
                if !valid_isin(&row[4]) {
                    report.finding("invalid-isin", line);
                }
                if row.iter().take(4).any(str::is_empty) {
                    report.finding("missing-member-attributes", line);
                }
                report.count(format!("series:{}", &row[3]));
                let symbol = (row[2].to_owned(), row[3].to_owned());
                if let Some(prior) = member_symbols.insert(symbol, row[4].to_owned())
                    && prior != row[4]
                {
                    report.finding("conflicting-member-symbol", line);
                }
            }
        }
    }
    if matches!(profile, Profile::NseFoMii) {
        report
            .counts
            .insert("distinct-underlying-symbols".into(), native_symbols.len());
        report.counts.insert(
            "distinct-underlying-tokens".into(),
            native_underlyings.len(),
        );
    }
    let artifact = csv.into_inner().into_inner().artifact();
    report.sha256 = hex::encode(artifact.sha256);
    report.bytes = artifact.bytes;
    report.elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    Ok(report)
}

fn positive_integer(value: &str) -> bool {
    matches!(value.parse::<i64>(), Ok(value) if value > 0)
}

fn positive_decimal(value: &str) -> bool {
    // The native audit checks fixed decimal text and preserves its original units.
    if value.len() > 39 {
        return false;
    }
    let mut point = false;
    let mut nonzero = false;
    for byte in value.bytes() {
        match byte {
            b'0' => (),
            b'1'..=b'9' => nonzero = true,
            b'.' if !point => point = true,
            _ => return false,
        }
    }
    nonzero
}

#[cfg(test)]
mod tests {
    use super::positive_decimal;

    #[test]
    fn native_fixed_decimal_checks_match_exact_parsing() {
        for value in [
            "",
            ".",
            "0",
            "000",
            "0.000",
            "001.",
            ".001",
            "1.0.2",
            "12345678901234567890.000000000000000001",
            "1e-3",
            "-0.1",
            "+1",
            "1 ",
            "1234567890123456789012345678901234567890",
        ] {
            let expected = value.len() <= 39
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || byte == b'.')
                && value
                    .parse::<sqlx::types::BigDecimal>()
                    .is_ok_and(|number| number > 0);
            assert_eq!(positive_decimal(value), expected, "{value}");
        }
    }
}
