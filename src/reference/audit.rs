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
pub(super) const MEMBERS: &str = "Company Name,Industry,Symbol,Series,ISIN Code";
pub fn run(profile: Profile, file: &Path) -> Result<Audit> {
    let started = Instant::now();
    let mut csv = csv::ReaderBuilder::new()
        .trim(Trim::All)
        .from_reader(CheckedRead::new(Input::open(file, None)?));
    let header = csv.headers()?.clone();
    let header_ok = match profile {
        Profile::NseIndexNames => header.iter().eq(NAMES.split(',')),
        Profile::NseIndexMembers => header.iter().eq(MEMBERS.split(',')),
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
    let artifact = csv.into_inner().into_inner().artifact();
    report.sha256 = hex::encode(artifact.sha256);
    report.bytes = artifact.bytes;
    report.elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    Ok(report)
}
