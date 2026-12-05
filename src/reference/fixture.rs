use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::{BufRead, BufReader, Read},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::BigDecimal;

use super::stream::Input;
use crate::input::{Artifact, code, valid_isin};

pub const FORMAT: &str = "parity-reference-fixture-v1";
const MAX_LINE: u64 = 32 * 1024;
const MAX_RECORDS: u64 = 250_000;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub format: String,
    pub fixture: bool,
    pub revision: String,
    pub effective_at: DateTime<Utc>,
    pub corrects: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Index {
    pub key: String,
    pub name: String,
    pub category: String,
    pub methodology_revision: String,
    pub methodology_ref: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub benchmark: String,
    pub member: String,
    pub present: bool,
    pub weight: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record {
    Manifest(Manifest),
    Index(Index),
    Member(Member),
}

#[derive(Debug, Serialize)]
pub struct Row<T> {
    pub line: u64,
    #[serde(flatten)]
    pub value: T,
}

pub struct Batch {
    pub manifest: Manifest,
    pub indexes: Vec<Row<Index>>,
    pub members: Vec<Row<Member>>,
    pub artifact: Artifact,
    pub duplicates: usize,
    pub elapsed_ms: f64,
}

impl Batch {
    pub fn unique(&self) -> usize {
        self.indexes.len() + self.members.len()
    }
}

pub fn read(file: &Path) -> Result<Batch> {
    load(file, None)
}

pub(super) fn load(file: &Path, archive: Option<&Path>) -> Result<Batch> {
    let started = Instant::now();
    let mut input = BufReader::with_capacity(64 * 1024, Input::open(file, archive)?);
    let mut buffer = Vec::new();
    let mut line = 0;
    let mut manifest = None;
    let mut indexes = BTreeMap::new();
    let mut members = BTreeMap::new();
    let mut duplicates = 0;
    while (&mut input)
        .take(MAX_LINE + 1)
        .read_until(b'\n', &mut buffer)?
        != 0
    {
        line += 1;
        ensure!(
            line <= MAX_RECORDS + 1 && buffer.len() as u64 <= MAX_LINE,
            "fixture limit exceeded at line {line}"
        );
        let record: Record = serde_json::from_slice(&buffer)
            .with_context(|| format!("invalid JSONL record at line {line}"))?;
        buffer.clear();
        (|| -> Result<()> {
            ensure!(
                line > 1 || matches!(record, Record::Manifest(_)),
                "first record must be a manifest"
            );
            let duplicate = match record {
                Record::Manifest(value) => {
                    ensure!(
                        line == 1
                            && value.fixture
                            && value.format == FORMAT
                            && code(&value.revision)
                            && microseconds(value.effective_at)
                            && value.corrects.as_ref().is_none_or(|hash| {
                                hash.len() == 64
                                    && hash
                                        .bytes()
                                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                            }),
                        "invalid fixture manifest"
                    );
                    manifest = Some(value);
                    false
                }
                Record::Index(value) => {
                    ensure!(
                        code(&value.key)
                            && valid_label(&value.name)
                            && code(&value.category)
                            && code(&value.methodology_revision)
                            && valid_label(&value.methodology_ref),
                        "invalid index identity or methodology"
                    );
                    insert(&mut indexes, value.key.clone(), value, line)?
                }
                Record::Member(mut value) => {
                    ensure!(
                        code(&value.benchmark) && valid_member(&value.member),
                        "invalid constituent identity"
                    );
                    ensure!(
                        value.present || value.weight.is_none(),
                        "an absent constituent cannot carry a weight"
                    );
                    if let Some(weight) = value.weight.as_mut() {
                        exact(weight, 18)?;
                    }
                    insert(
                        &mut members,
                        (value.benchmark.clone(), value.member.clone()),
                        value,
                        line,
                    )?
                }
            };
            duplicates += usize::from(duplicate);
            Ok(())
        })()
        .with_context(|| format!("fixture line {line}"))?;
    }
    let manifest = manifest.context("missing fixture manifest")?;
    ensure!(
        !indexes.is_empty() || !members.is_empty(),
        "fixture contains no records"
    );
    Ok(Batch {
        manifest,
        indexes: indexes.into_values().collect(),
        members: members.into_values().collect(),
        artifact: input.into_inner().artifact(),
        duplicates,
        elapsed_ms: started.elapsed().as_secs_f64() * 1_000.0,
    })
}

fn insert<K: Ord, T: PartialEq>(
    rows: &mut BTreeMap<K, Row<T>>,
    key: K,
    value: T,
    line: u64,
) -> Result<bool> {
    match rows.entry(key) {
        Entry::Vacant(entry) => {
            entry.insert(Row { line, value });
            Ok(false)
        }
        Entry::Occupied(entry) => {
            ensure!(
                entry.get().value == value,
                "conflicting record with line {}",
                entry.get().line
            );
            Ok(true)
        }
    }
}

pub(super) fn valid_member(value: &str) -> bool {
    value.strip_prefix("isin:").is_some_and(valid_isin)
        || value.strip_prefix("index:").is_some_and(code)
}

fn microseconds(at: DateTime<Utc>) -> bool {
    at.timestamp_subsec_nanos().is_multiple_of(1_000)
}

pub(super) fn valid_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

pub(super) fn exact(value: &mut String, scale: i16) -> Result<BigDecimal> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    ensure!(
        !integer.is_empty()
            && integer.len() <= 20
            && fraction.len() <= 18
            && integer
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit()),
        "invalid decimal"
    );
    ensure!(
        (0..=18).contains(&scale) && fraction.trim_end_matches('0').len() <= scale as usize,
        "decimal exceeds declared scale"
    );
    let decimal = value.parse::<BigDecimal>()?.normalized();
    *value = decimal.to_plain_string();
    Ok(decimal)
}
