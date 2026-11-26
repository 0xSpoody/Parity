use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::{BufRead, BufReader, Read},
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::BigDecimal;

use super::markets::{Market, MarketTerms};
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
    pub market: Option<Market>,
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Contract {
    pub key: String,
    pub series_key: String,
    pub underlying: String,
    pub kind: String,
    pub original_expiry_date: NaiveDate,
    pub original_strike: Option<String>,
    pub option_right: Option<String>,
    pub expiry_date: NaiveDate,
    pub last_trade_at: Option<DateTime<Utc>>,
    pub strike: Option<String>,
    pub exercise_style: Option<String>,
    pub lot_size: String,
    pub multiplier: String,
    pub price_tick: String,
    pub price_scale: i16,
    pub quantity_step: String,
    pub quantity_scale: i16,
    pub quantity_freeze: String,
    pub settlement_method: String,
    pub status: String,
    pub reason: Option<String>,
    pub exchange_token: Option<String>,
    pub provider_token: Option<String>,
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_terms: Option<MarketTerms>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record {
    Manifest(Manifest),
    Index(Index),
    Member(Member),
    Contract(Box<Contract>),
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
    pub contracts: Vec<Row<Contract>>,
    pub artifact: Artifact,
    pub duplicates: usize,
    pub elapsed_ms: f64,
}

impl Batch {
    pub fn unique(&self) -> usize {
        self.indexes.len() + self.members.len() + self.contracts.len()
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
    let mut contracts = BTreeMap::new();
    let mut aliases = BTreeMap::new();
    let mut originals = BTreeMap::new();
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
                        code(&value.benchmark) && valid_underlying(&value.member),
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
                Record::Contract(value) => {
                    let mut value = *value;
                    value.validate()?;
                    insert(&mut contracts, value.key.clone(), value, line)?
                }
            };
            duplicates += usize::from(duplicate);
            Ok(())
        })()
        .with_context(|| format!("fixture line {line}"))?;
    }
    let manifest = manifest.context("missing fixture manifest")?;
    ensure!(
        !indexes.is_empty() || !members.is_empty() || !contracts.is_empty(),
        "fixture contains no records"
    );
    ensure!(
        manifest.market.is_none() || indexes.is_empty() && members.is_empty(),
        "listed derivatives require registered benchmark identities"
    );
    for row in contracts.values_mut() {
        match (manifest.market, &mut row.value.market_terms) {
            (Some(market), Some(terms)) => terms
                .validate(
                    market,
                    &row.value.kind,
                    &row.value.underlying,
                    &row.value.settlement_method,
                )
                .with_context(|| format!("fixture line {}", row.line))?,
            (None, None) => ensure!(
                valid_underlying(&row.value.underlying),
                "unverified equity or index underlying"
            ),
            _ => {
                anyhow::bail!("listed derivative terms require the manifest market and vice versa")
            }
        }
    }
    // Snapshot-scope conflicts are detectable before taking a publication lock.
    for Row { line, value } in contracts.values() {
        for (kind, alias) in [
            ("exchange-token", &value.exchange_token),
            ("provider-token", &value.provider_token),
            ("symbol", &value.symbol),
        ] {
            if let Some(alias) = alias {
                ensure!(
                    aliases.insert((kind, alias), *line).is_none(),
                    "line {line}: conflicting {kind}"
                );
            }
        }
        ensure!(
            originals
                .insert(
                    (
                        &value.underlying,
                        &value.kind,
                        value.original_expiry_date,
                        &value.option_right,
                        &value.original_strike,
                        &value.series_key
                    ),
                    *line
                )
                .is_none(),
            "line {line}: ambiguous original contract identity"
        );
    }
    let mut contracts = contracts.into_values().collect::<Vec<_>>();
    if manifest.market.is_some() {
        // A futures option can reference a new future in the same artifact.
        contracts.sort_by_key(|row| row.value.kind == "option");
    }
    Ok(Batch {
        manifest,
        indexes: indexes.into_values().collect(),
        members: members.into_values().collect(),
        contracts,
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

pub(super) fn valid_underlying(value: &str) -> bool {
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

impl Contract {
    fn validate(&mut self) -> Result<()> {
        ensure!(
            code(&self.key) && code(&self.series_key) && valid_label(&self.underlying),
            "invalid stable key or underlying ID"
        );
        ensure!(
            self.last_trade_at.is_none_or(microseconds),
            "last trade time exceeds microsecond precision"
        );
        let option = self.kind == "option";
        ensure!(option || self.kind == "future", "invalid contract kind");
        if option {
            ensure!(
                matches!(self.option_right.as_deref(), Some("call" | "put"))
                    && self.exercise_style.as_deref().is_some_and(code),
                "option requires a right and exercise style"
            );
            let original = self
                .original_strike
                .as_mut()
                .context("missing original strike")?;
            let strike = self.strike.as_mut().context("missing operative strike")?;
            ensure!(
                exact(original, 18)? > 0 && exact(strike, self.price_scale)? > 0,
                "invalid strikes"
            );
        } else {
            ensure!(
                self.option_right.is_none()
                    && self.exercise_style.is_none()
                    && self.original_strike.is_none()
                    && self.strike.is_none(),
                "future contains option terms"
            );
        }
        ensure!(
            exact(&mut self.lot_size, self.quantity_scale)? > 0
                && exact(&mut self.multiplier, 18)? > 0
                && exact(&mut self.price_tick, self.price_scale)? > 0
                && exact(&mut self.quantity_step, self.quantity_scale)? > 0
                && exact(&mut self.quantity_freeze, self.quantity_scale)? > 0,
            "invalid size, price increment or quantity freeze"
        );
        ensure!(
            matches!(
                self.settlement_method.as_str(),
                "cash" | "physical" | "other"
            ),
            "invalid settlement method"
        );
        ensure!(
            matches!(
                self.status.as_str(),
                "planned" | "active" | "suspended" | "expired" | "delisted" | "retired"
            ) && self.reason.as_deref().is_none_or(valid_label),
            "invalid lifecycle"
        );
        let closed = matches!(self.status.as_str(), "expired" | "delisted" | "retired");
        for alias in [&self.exchange_token, &self.provider_token, &self.symbol] {
            ensure!(
                alias.as_deref().is_none_or(valid_label) && (alias.is_none() == closed),
                "explicit current aliases required for open contracts; closed contracts must release aliases"
            );
        }
        Ok(())
    }
}
