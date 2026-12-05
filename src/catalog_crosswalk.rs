//! Join venue snapshots to separately verified issue and listing assertions.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use csv::StringRecord;
use serde::Serialize;
use tempfile::NamedTempFile;

use crate::input::{self, Artifact, Format, Reject};

const ISSUE: &[&str] = &[
    "isin",
    "issuer_key",
    "legal_name",
    "share_form",
    "share_class",
    "paid_status",
];
const LISTING: &[&str] = &["isin", "symbol", "series", "line_key"];
const CROSSWALK: &[&str] = input::CROSSWALK_HEADER;
const MAX_BYTES: i64 = 32 * 1024 * 1024;

#[derive(Serialize)]
pub struct Report {
    pub source_sha256: String,
    pub issue_authority_sha256: String,
    pub listing_authority_sha256: String,
    pub crosswalk_sha256: Option<String>,
    pub source_rows: usize,
    pub matched_rows: usize,
    pub unique_issues: usize,
    pub rejected: Vec<Reject>,
}

#[derive(Clone, PartialEq, Eq)]
struct Issue {
    issuer: String,
    name: String,
    form: String,
    class: String,
    paid: String,
}

type ListingAssertions = BTreeMap<(String, String, String), String>;

pub fn reconcile(
    source: &Path,
    format: Format,
    cutoff: NaiveDate,
    issues: &Path,
    listings: &Path,
    output: &Path,
) -> Result<Report> {
    ensure!(
        matches!(
            format,
            Format::NseEquityListV1 | Format::NseSmeListV1 | Format::NseSmeListV2
        ),
        "crosswalk reconciliation requires a supported venue snapshot"
    );
    let (issues_artifact, issues) = read_issues(issues)?;
    let (lines_artifact, lines) = read_listings(listings)?;
    let mut reader = input::csv(source, None, format.header(), Some(MAX_BYTES))?;
    let mut source_rows = 0;
    let mut matched = BTreeMap::new();
    let mut unique = BTreeSet::new();
    let mut rejected = Vec::new();
    let mut row = StringRecord::new();
    while reader.read_record(&mut row)? {
        source_rows += 1;
        let snapshot = match input::snapshot(&row, format).and_then(|snapshot| {
            snapshot.check_cutoff(cutoff)?;
            Ok(snapshot)
        }) {
            Ok(snapshot) => snapshot,
            Err(reject) => {
                rejected.push(reject);
                continue;
            }
        };
        let Some(issue) = issues.get(snapshot.isin) else {
            rejected.push(Reject::new(
                snapshot.line,
                "missing-issue-authority",
                "no exact verified ISIN in the issue assertions",
            ));
            continue;
        };
        let key = (
            snapshot.isin.to_owned(),
            snapshot.symbol.to_owned(),
            snapshot.series.to_owned(),
        );
        let Some(line) = lines.get(&key) else {
            rejected.push(Reject::new(
                snapshot.line,
                "missing-listing-authority",
                "no exact ISIN, symbol and series in the venue assertions",
            ));
            continue;
        };
        let terms_agree = match issue.paid.as_str() {
            "fully_paid" => snapshot.paid == snapshot.face,
            "partly_paid" => snapshot.paid < snapshot.face,
            _ => false,
        };
        if !terms_agree {
            rejected.push(Reject::new(
                snapshot.line,
                "issue-terms-conflict",
                "snapshot paid-up value disagrees with the authoritative paid status",
            ));
            continue;
        }
        unique.insert(key.0.clone());
        let previous = matched
            .entry(key)
            .or_insert_with(|| (line, issue, row.clone()));
        if previous.2 != row {
            rejected.push(Reject::new(
                snapshot.line,
                "conflicting-venue-row",
                "the same exact listing key has inconsistent source rows",
            ));
        }
    }
    let source = input::artifact(reader);
    ensure!(source_rows > 0, "empty venue snapshot");
    let crosswalk_sha256 = if rejected.is_empty() {
        let mut target = NamedTempFile::new_in(
            output
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        {
            let mut writer = csv::Writer::from_writer(target.as_file_mut());
            writer.write_record(CROSSWALK)?;
            for ((isin, symbol, series), (line, issue, _)) in &matched {
                writer.write_record([
                    isin,
                    symbol,
                    series,
                    *line,
                    &issue.issuer,
                    &issue.name,
                    &issue.form,
                    &issue.class,
                    &issue.paid,
                ])?;
            }
            writer.flush()?;
        }
        target.as_file().sync_all()?;
        let mut csv = input::csv(target.path(), None, CROSSWALK, Some(MAX_BYTES))?;
        while csv.read_record(&mut row)? {}
        let digest = hex::encode(input::artifact(csv).sha256);
        target
            .persist_noclobber(output)
            .context("create new crosswalk at the requested path")?;
        Some(digest)
    } else {
        None
    };
    Ok(Report {
        source_sha256: hex::encode(source.sha256),
        issue_authority_sha256: hex::encode(issues_artifact.sha256),
        listing_authority_sha256: hex::encode(lines_artifact.sha256),
        crosswalk_sha256,
        source_rows,
        matched_rows: matched.len(),
        unique_issues: unique.len(),
        rejected,
    })
}

fn read_issues(path: &Path) -> Result<(Artifact, BTreeMap<String, Issue>)> {
    let mut reader = input::csv(path, None, ISSUE, Some(MAX_BYTES))?;
    let mut issues = BTreeMap::new();
    let mut issuer_names = BTreeMap::new();
    let mut row = StringRecord::new();
    while reader.read_record(&mut row)? {
        let line = input::position(&row);
        ensure!(
            input::valid_isin(&row[0])
                && input::nonempty(&row[1], 255)
                && input::nonempty(&row[2], 500)
                && matches!(&row[3], "ordinary" | "preference")
                && (row[4].is_empty() || input::code(&row[4]))
                && matches!(&row[5], "fully_paid" | "partly_paid"),
            "invalid issue assertion at line {line}"
        );
        let issue = Issue {
            issuer: row[1].into(),
            name: row[2].into(),
            form: row[3].into(),
            class: row[4].into(),
            paid: row[5].into(),
        };
        let legal_name = issuer_names
            .entry(issue.issuer.clone())
            .or_insert_with(|| issue.name.clone());
        ensure!(
            *legal_name == issue.name,
            "conflicting legal names for issuer key at line {line}"
        );
        let recorded = issues
            .entry(row[0].to_owned())
            .or_insert_with(|| issue.clone());
        ensure!(
            *recorded == issue,
            "conflicting issue assertions at line {line}"
        );
    }
    Ok((input::artifact(reader), issues))
}

fn read_listings(path: &Path) -> Result<(Artifact, ListingAssertions)> {
    let mut reader = input::csv(path, None, LISTING, Some(MAX_BYTES))?;
    let mut lines = BTreeMap::new();
    let mut stable = BTreeMap::new();
    let mut symbols = BTreeMap::new();
    let mut row = StringRecord::new();
    while reader.read_record(&mut row)? {
        let line = input::position(&row);
        ensure!(
            input::valid_isin(&row[0])
                && input::nonempty(&row[1], 255)
                && input::code(&row[2])
                && input::code(&row[3]),
            "invalid listing assertion at line {line}"
        );
        let symbol = (row[1].to_owned(), row[2].to_owned());
        let instrument = symbols
            .entry(symbol.clone())
            .or_insert_with(|| row[0].to_owned());
        ensure!(
            *instrument == row[0],
            "conflicting venue symbol and series at line {line}"
        );
        let recorded = stable
            .entry((row[0].to_owned(), row[3].to_owned()))
            .or_insert_with(|| symbol.clone());
        ensure!(
            *recorded == symbol,
            "conflicting stable line in the venue assertions at line {line}"
        );
        let line_key = lines
            .entry((row[0].to_owned(), symbol.0, symbol.1))
            .or_insert_with(|| row[3].to_owned());
        ensure!(
            *line_key == row[3],
            "conflicting listing assertions at line {line}"
        );
    }
    Ok((input::artifact(reader), lines))
}
