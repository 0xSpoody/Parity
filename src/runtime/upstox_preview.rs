//! In-memory discovery from Upstox observations, isolated from canonical publication.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{input::valid_isin, upstox_catalog};

use super::{
    AssetClass, Catalog, Limits, MarketFilter, Scope, SearchRequest, SnapshotVersion,
    load::{AliasRow, InstrumentRow, ListingRow, NamespaceRow, Projection},
};

const ROOT: &str = "https://assets.upstox.com/market-quote/instruments/exchange/";
const FILES: [&str; 3] = [
    "complete.json.gz",
    "suspended-instrument.json.gz",
    "mf-instruments.json.gz",
];
const PROVIDER: Uuid = Uuid::from_u128(0x7a941d3f_bf99_8ed7_9bf1_09afa161073a);
const ISIN: Uuid = Uuid::from_u128(0x76bf9174_2579_8a13_968c_ee77ef6cd91d);
const SYMBOL: Uuid = Uuid::from_u128(0x84cd0bdb_867e_80a4_99fd_8a44a7ee8197);
const CASH_KEY: Uuid = Uuid::from_u128(0x09c4aa69_85ba_84fb_9f7b_8330d5f9be4b);
const INDEX_KEY: Uuid = Uuid::from_u128(0xee12e06b_c475_83c8_aba2_c64e9543d1eb);

fn provisional_id(domain: &str, key: &str) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(PROVIDER.as_bytes());
    hash.update(domain.as_bytes());
    hash.update([0]);
    hash.update(key.as_bytes());
    let mut bytes: [u8; 16] = hash.finalize()[..16].try_into().unwrap();
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

#[derive(Deserialize, PartialEq, Eq)]
struct Row {
    #[serde(flatten)]
    identity: upstox_catalog::Line,
    #[serde(default)]
    name: String,
    #[serde(default)]
    plan: String,
    #[serde(default)]
    scheme_type: String,
}

impl std::ops::Deref for Row {
    type Target = upstox_catalog::Line;

    fn deref(&self) -> &Self::Target {
        &self.identity
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edition {
    observed_at: DateTime<Utc>,
    complete: LocalFile,
    suspended: LocalFile,
    funds: LocalFile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalFile {
    path: std::path::PathBuf,
    sha256: String,
}

#[derive(Serialize)]
struct Artifact {
    source: String,
    sha256: String,
    bytes: usize,
    rows: usize,
    retrieved_at: DateTime<Utc>,
    download_ms: Option<f64>,
    last_modified: Option<String>,
}

struct Capture {
    bytes: Vec<u8>,
    artifact: Artifact,
}

impl Capture {
    fn new(file: &str, bytes: Vec<u8>, retrieved_at: DateTime<Utc>) -> Self {
        Self {
            artifact: Artifact {
                source: format!("{ROOT}{file}"),
                sha256: hex::encode(Sha256::digest(&bytes)),
                bytes: bytes.len(),
                rows: 0,
                retrieved_at,
                download_ms: None,
                last_modified: None,
            },
            bytes,
        }
    }

    fn decode(mut self) -> Result<(Vec<Row>, Artifact)> {
        let rows = upstox_catalog::parse_bytes::<Row>(&self.bytes)
            .with_context(|| format!("decode {}", self.artifact.source))?;
        ensure!(!rows.is_empty(), "Upstox instrument file is empty");
        self.artifact.rows = rows.len();
        Ok((rows, self.artifact))
    }
}

#[derive(Default)]
pub struct Preview {
    current: Option<Generation>,
}

struct Generation {
    catalogue: Catalog,
    observed_at: DateTime<Utc>,
    artifacts: [Artifact; 3],
    evidence: BTreeMap<Uuid, Vec<Observation>>,
    counters: BTreeMap<&'static str, usize>,
    decode_ms: f64,
    projection_ms: f64,
    build_ms: f64,
}

#[derive(Serialize)]
struct Observation {
    artifact: usize,
    row: usize,
    provider_key: String,
    exchange: Option<String>,
    provider_class: Option<String>,
    symbol: Option<String>,
    plan: Option<String>,
    listing: Option<Uuid>,
    also_reported_suspended: bool,
}

fn milliseconds(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

impl Preview {
    /// One documented download per file. No credentials, archive or database connection.
    pub async fn download(&mut self) -> Result<()> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .https_only(true)
            .user_agent(concat!("Parity/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(25))
            .build()?;
        let mut captures = Vec::new();
        for file in FILES {
            let started = Instant::now();
            let mut response = client
                .get(format!("{ROOT}{file}"))
                .header(reqwest::header::ACCEPT, "application/gzip")
                .send()
                .await?;
            ensure!(
                response.status() == reqwest::StatusCode::OK,
                "Upstox {file} returned {}",
                response.status()
            );
            let last_modified = response
                .headers()
                .get(reqwest::header::LAST_MODIFIED)
                .and_then(|header| header.to_str().ok())
                .map(str::to_owned);
            let bound = upstox_catalog::MAX_COMPRESSED_BYTES;
            ensure!(
                response
                    .content_length()
                    .is_none_or(|length| length <= bound as u64),
                "Upstox file is oversized"
            );
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                ensure!(
                    chunk.len() <= bound - bytes.len(),
                    "Upstox file is oversized"
                );
                bytes.extend_from_slice(&chunk);
            }
            let mut capture = Capture::new(file, bytes, Utc::now());
            capture.artifact.last_modified = last_modified;
            capture.artifact.download_ms = Some(milliseconds(started));
            captures.push(capture);
        }
        self.install(
            captures
                .try_into()
                .ok()
                .context("incomplete Upstox files")?,
            Utc::now(),
        )?;
        Ok(())
    }

    /// A manifest points to three immutable, operator-supplied files. Replace it atomically.
    pub fn local(&mut self, path: &Path) -> Result<bool> {
        let edition: Edition = crate::history::eod::read_manifest(path)?;
        ensure!(
            edition.observed_at <= Utc::now(),
            "Upstox observation is in the future"
        );
        let directory = path
            .parent()
            .context("edition manifest must have a parent")?;
        let files = [edition.complete, edition.suspended, edition.funds];
        if let Some(current) = &self.current {
            ensure!(
                edition.observed_at >= current.observed_at,
                "older Upstox observation"
            );
            if files
                .iter()
                .zip(&current.artifacts)
                .all(|(file, prior)| file.sha256 == prior.sha256)
            {
                return Ok(false);
            }
        }
        let mut captures = Vec::new();
        for (file, input) in FILES.into_iter().zip(files) {
            let bytes = upstox_catalog::read_instrument_file(&directory.join(input.path))?;
            let capture = Capture::new(file, bytes, edition.observed_at);
            ensure!(
                capture.artifact.sha256 == input.sha256,
                "Upstox {file} SHA-256 mismatch"
            );
            captures.push(capture);
        }
        self.install(
            captures
                .try_into()
                .ok()
                .context("incomplete Upstox files")?,
            edition.observed_at,
        )
    }

    fn install(&mut self, captures: [Capture; 3], observed_at: DateTime<Utc>) -> Result<bool> {
        let version = match &self.current {
            Some(current)
                if captures
                    .iter()
                    .zip(&current.artifacts)
                    .all(|(new, old)| new.artifact.sha256 == old.sha256) =>
            {
                return Ok(false);
            }
            Some(current) => {
                ensure!(
                    observed_at > current.observed_at,
                    "changed Upstox bytes require a newer observation"
                );
                current.catalogue.version().publication + 1
            }
            None => 1,
        };
        let started = Instant::now();
        let [complete, suspended, funds] = captures;
        let (complete, complete_artifact) = complete.decode()?;
        let (suspended, suspended_artifact) = suspended.decode()?;
        let (funds, fund_artifact) = funds.decode()?;
        let decode_ms = milliseconds(started);
        let started = Instant::now();
        let mut builder = Builder::default();
        builder.add(complete, suspended, funds);
        let projection_ms = milliseconds(started);
        let started = Instant::now();
        let catalogue = Catalog::build(
            SnapshotVersion {
                publication: version,
                effective_at: observed_at,
                next_transition: None,
                observed: Instant::now(),
            },
            builder.projection,
            &[],
            Limits::default(),
        )?;
        let build_ms = milliseconds(started);
        self.current = Some(Generation {
            catalogue,
            observed_at,
            artifacts: [complete_artifact, suspended_artifact, fund_artifact],
            evidence: builder.evidence,
            counters: builder.counters,
            decode_ms,
            projection_ms,
            build_ms,
        });
        Ok(true)
    }

    pub fn report(&self) -> Result<Value> {
        let generation = self
            .current
            .as_ref()
            .context("load an Upstox edition first")?;
        let catalogue = &generation.catalogue;
        Ok(json!({
            "scope":"upstox-provisional-owner-preview", "observed_at":generation.observed_at,
            "generation":catalogue.version().publication, "authoritative_publications":0,
            "instruments":catalogue.instrument_count(), "listings":catalogue.listing_count(),
            "identifiers":catalogue.identifier_count(), "artifacts":generation.artifacts,
            "counts":generation.counters, "catalogue_estimated_bytes":catalogue.footprint().estimated_bytes(),
            "decode_ms":generation.decode_ms, "projection_ms":generation.projection_ms, "build_ms":generation.build_ms,
        }))
    }

    pub fn search(
        &self,
        query: &str,
        asset_class: Option<AssetClass>,
        samples: usize,
        show_rows: bool,
    ) -> Result<Value> {
        ensure!(
            (1..=2_000).contains(&samples),
            "search sample count outside the supported range"
        );
        let generation = self
            .current
            .as_ref()
            .context("load an Upstox edition first")?;
        let request = SearchRequest {
            query,
            asset_class,
            market: MarketFilter::default(),
            limit: 12,
            after: None,
        };
        let catalogue = &generation.catalogue;
        let page = catalogue.search(request)?;
        let mut micros = Vec::with_capacity(samples);
        for _ in 0..samples {
            let started = Instant::now();
            std::hint::black_box(catalogue.search(request)?);
            micros.push(started.elapsed().as_secs_f64() * 1_000_000.0);
        }
        micros.sort_unstable_by(f64::total_cmp);
        let percentile = |p: usize| micros[(micros.len() * p).div_ceil(100) - 1];
        let rows = show_rows.then(|| page.hits.iter().map(|hit| json!({
            "instrument":hit.instrument.id,"name":hit.instrument.name.as_ref(),
            "class":hit.instrument.product.as_deref(),"observations":generation.evidence[&hit.instrument.id],
        })).collect::<Vec<_>>());
        Ok(
            json!({"query":query,"matches_on_page":page.hits.len(),"has_next":page.next.is_some(),
            "candidate_limit_reached":page.candidate_limit_reached,"samples":samples,"p50_us":percentile(50),
            "p95_us":percentile(95),"p99_us":percentile(99),"rows":rows}),
        )
    }

    pub fn verify(&self) -> Result<Value> {
        use super::Resolution::Found;
        let generation = self
            .current
            .as_ref()
            .context("load an Upstox edition first")?;
        let mut verified = 0;
        for (instrument, observations) in &generation.evidence {
            for row in observations {
                let target = match row.listing {
                    Some(_) => generation.catalogue.identifier(
                        CASH_KEY,
                        Scope::Global,
                        &row.provider_key,
                        None,
                    ),
                    None if row.exchange.is_some() => generation.catalogue.identifier(
                        INDEX_KEY,
                        Scope::Global,
                        &row.provider_key,
                        None,
                    ),
                    None => generation.catalogue.isin(&row.provider_key),
                };
                let Found(target) = target else {
                    anyhow::bail!("provisional key failed to resolve")
                };
                ensure!(
                    target.instrument.id == *instrument
                        && target.listing.map(|row| row.id) == row.listing,
                    "provisional key attribution differs from the source observation"
                );
                if let (Some(listing), Some(exchange), Some(symbol), Some(series)) = (
                    target.listing,
                    row.exchange.as_deref(),
                    row.symbol.as_deref(),
                    row.provider_class.as_deref(),
                ) {
                    let venue = provisional_id("venue", exchange);
                    let scoped = generation.catalogue.symbol(
                        symbol,
                        Some(series),
                        MarketFilter {
                            venue: Some(venue),
                            segment: None,
                        },
                    );
                    ensure!(
                        listing.venue_id == venue
                            && matches!(scoped, Found(found)
                        if found.instrument.id == *instrument && found.listing.is_some_and(|other| other.id == listing.id)),
                        "scoped symbol differs from the Upstox observation"
                    );
                }
                verified += 1;
            }
        }
        Ok(json!({"verified_provisional_keys":verified,"execution_routes":0}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    fn compressed(rows: Value) -> Vec<u8> {
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        gzip.write_all(&serde_json::to_vec(&rows).unwrap()).unwrap();
        gzip.finish().unwrap()
    }

    fn write_edition(dir: &Path, observed_at: &str, bse_name: &str) -> std::path::PathBuf {
        const CASH: &str = "INE000000013";
        const FUND: &str = "INF000000010";
        let nse = json!({"instrument_key":format!("NSE_EQ|{CASH}"), "isin":CASH,"segment":"NSE_EQ",
            "exchange":"NSE","instrument_type":"EQ","name":"Fixture Holdings","trading_symbol":"FIXTURE"});
        let bse = json!({"instrument_key":format!("BSE_EQ|{CASH}"), "isin":CASH,"segment":"BSE_EQ",
            "exchange":"BSE","instrument_type":"A","name":bse_name,"trading_symbol":"FIXHOLD"});
        let index = json!({"instrument_key":"NSE_INDEX|Fixture Index","segment":"NSE_INDEX",
            "exchange":"NSE","instrument_type":"INDEX","name":"Fixture Index","trading_symbol":"FIXINDEX"});
        let debt = json!({"instrument_key":"BSE_EQ|DEBT","segment":"BSE_EQ","exchange":"BSE","instrument_type":"F"});
        let derivative = json!({"instrument_key":"NSE_FO|123","segment":"NSE_FO","exchange":"NSE","instrument_type":"FUT"});
        let etf = json!({"instrument_key":format!("NSE_EQ|{FUND}"),"segment":"NSE_EQ","exchange":"NSE",
            "instrument_type":"EQ","isin":FUND,"name":"Fixture Fund","trading_symbol":"FIXETF"});
        let fund = json!({"instrument_key":FUND,"name":"Fixture Fund","plan":"DIRECT","scheme_type":"DEBT"});
        let mut manifest = json!({"observed_at":observed_at});
        for (((file, field), rows), index) in FILES
            .into_iter()
            .zip(["complete", "suspended", "funds"])
            .zip([
                json!([nse.clone(), bse, index, debt, derivative, etf]),
                json!([nse]),
                json!([fund]),
            ])
            .zip(0..)
        {
            let bytes = compressed(rows);
            let filename = format!("{index}-{file}");
            std::fs::write(dir.join(&filename), &bytes).unwrap();
            manifest[field] =
                json!({"path":filename,"sha256": hex::encode(Sha256::digest(&bytes))});
        }
        let path = dir.join("edition.json");
        std::fs::write(&path, manifest.to_string()).unwrap();
        path
    }

    #[test]
    fn preview_keeps_dual_listings_filters_assets_and_replaces_only_valid_editions() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = write_edition(dir.path(), "2026-01-01T00:00:00Z", "Fixture Holdings BSE");
        let mut preview = Preview::default();
        assert!(preview.local(&manifest).unwrap());
        let initial = preview.report().unwrap();
        assert_eq!(initial["instruments"], 3);
        assert_eq!(initial["listings"], 2);
        assert_eq!(initial["counts"]["cross_exchange_isins"], 1);
        assert_eq!(
            initial["counts"]["displayed_cash_keys_also_reported_suspended"],
            1
        );
        assert_eq!(
            initial["counts"]["listed_fund_units_requiring_classification"],
            1
        );
        assert_eq!(preview.verify().unwrap()["verified_provisional_keys"], 4);
        assert_eq!(
            preview
                .search(
                    "NSE_INDEX|Fixture Index",
                    Some(AssetClass::Benchmark),
                    1,
                    false
                )
                .unwrap()["matches_on_page"],
            1
        );
        let lookup = || ("FIXHOLD", Some(AssetClass::Equity), 1, true);
        let (q, asset, samples, show) = lookup();
        let hit = preview.search(q, asset, samples, show).unwrap();
        let listed = hit["rows"][0]["observations"].as_array().unwrap();
        assert_eq!(listed.len(), 2);
        assert_ne!(listed[0]["listing"], listed[1]["listing"]);
        assert_eq!(
            preview.search(q, Some(AssetClass::Fund), 1, false).unwrap()["matches_on_page"],
            0
        );
        assert_eq!(
            preview
                .search("Fixture Fund", Some(AssetClass::Fund), 1, false)
                .unwrap()["matches_on_page"],
            1
        );
        assert!(preview.search(q, asset, 0, false).is_err());
        assert!(!preview.local(&manifest).unwrap());
        write_edition(dir.path(), "2026-01-02T00:00:00Z", "Updated BSE Name");
        let valid = std::fs::read(&manifest).unwrap();
        let mut mismatch: Value = serde_json::from_slice(&valid).unwrap();
        mismatch["complete"]["sha256"] = json!("bad digest");
        std::fs::write(&manifest, mismatch.to_string()).unwrap();
        assert!(preview.local(&manifest).is_err());
        assert_eq!(preview.report().unwrap()["generation"], 1);
        std::fs::write(&manifest, valid).unwrap();
        assert!(preview.local(&manifest).unwrap());
        assert_eq!(preview.report().unwrap()["generation"], 2);
        let revised = preview.search(q, asset, samples, show).unwrap();
        assert_eq!(
            revised["rows"][0]["instrument"],
            hit["rows"][0]["instrument"]
        );
        assert_eq!(
            revised["rows"][0]["observations"],
            hit["rows"][0]["observations"]
        );
        write_edition(dir.path(), "2026-01-01T00:00:00Z", "Stale Name");
        assert!(preview.local(&manifest).is_err());
        assert_eq!(preview.report().unwrap()["generation"], 2);
    }
}

#[derive(Default)]
struct Builder {
    projection: Projection,
    evidence: BTreeMap<Uuid, Vec<Observation>>,
    counters: BTreeMap<&'static str, usize>,
    instruments: BTreeSet<Uuid>,
}

fn visible(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
}

fn cash_class(row: &Row) -> Option<&'static str> {
    match (
        row.segment.as_str(),
        row.exchange.as_str(),
        row.instrument_type.as_str(),
    ) {
        ("NSE_EQ", "NSE", "EQ" | "BE" | "BZ")
        | ("BSE_EQ", "BSE", "A" | "B" | "X" | "XT" | "T" | "Z") => Some("equity"),
        ("NSE_EQ", "NSE", "SM" | "ST" | "SZ") | ("BSE_EQ", "BSE", "M" | "MT" | "MS" | "TS") => {
            Some("sme")
        }
        _ => None,
    }
}

struct ObservedRow {
    ordinal: usize,
    row: Row,
    repeats: usize,
    conflicting: bool,
}

fn group_rows(rows: Vec<Row>) -> BTreeMap<String, ObservedRow> {
    let mut grouped = BTreeMap::new();
    for (offset, row) in rows.into_iter().enumerate() {
        use std::collections::btree_map::Entry;
        match grouped.entry(row.instrument_key.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(ObservedRow {
                    ordinal: offset + 1,
                    row,
                    repeats: 0,
                    conflicting: false,
                });
            }
            Entry::Occupied(mut slot) => {
                let prior = slot.get_mut();
                prior.repeats += usize::from(prior.row == row);
                prior.conflicting |= prior.row != row;
            }
        }
    }
    grouped
}

impl Builder {
    fn add(&mut self, complete: Vec<Row>, suspended: Vec<Row>, funds: Vec<Row>) {
        for (id, scope, target, standard) in [
            (ISIN, "global", "security", "isin"),
            (SYMBOL, "venue", "listing", "symbol_series"),
            (CASH_KEY, "global", "listing", "generic"),
            (INDEX_KEY, "global", "instrument", "generic"),
        ] {
            self.projection.namespaces.push(NamespaceRow {
                id,
                provider: PROVIDER,
                scope_kind: scope.into(),
                target_kind: target.into(),
                standard: standard.into(),
                reviewed_purpose: None,
                reviewed_capability: None,
            });
        }
        // Preserve disqualifying observations before grouping the venue keys.
        let nse_non_cash: BTreeSet<_> = complete
            .iter()
            .filter(|row| {
                row.segment == "NSE_EQ" && matches!(row.instrument_type.as_str(), "IV" | "RR")
            })
            .map(|row| row.isin.clone())
            .collect();
        let complete = group_rows(complete);
        let funds = group_rows(funds);
        self.counters.insert(
            "repeated_projected_fields",
            complete
                .values()
                .chain(funds.values())
                .filter(|entry| !entry.conflicting)
                .map(|entry| entry.repeats)
                .sum(),
        );
        let mut suspended_by_key = BTreeMap::<_, Vec<Row>>::new();
        for row in suspended {
            suspended_by_key
                .entry(row.instrument_key.clone())
                .or_default()
                .push(row);
        }
        self.counters.insert(
            "suspended_only_keys",
            suspended_by_key
                .keys()
                .filter(|key| !complete.contains_key(*key))
                .count(),
        );
        self.counters.insert(
            "complete_suspended_overlap_keys",
            suspended_by_key
                .keys()
                .filter(|key| complete.contains_key(*key))
                .count(),
        );

        let mut cash = Vec::new();
        let mut symbols = BTreeMap::new();
        for ObservedRow {
            ordinal,
            row,
            conflicting,
            ..
        } in complete.values()
        {
            if *conflicting {
                self.count("conflicting_complete_keys");
            } else if matches!(
                (row.segment.as_str(), row.exchange.as_str()),
                ("NSE_INDEX", "NSE") | ("BSE_INDEX", "BSE")
            ) {
                if row.instrument_type == "INDEX"
                    && visible(&row.name)
                    && visible(&row.trading_symbol)
                    && row
                        .instrument_key
                        .split_once('|')
                        .is_some_and(|(segment, suffix)| {
                            segment == row.segment
                                && (suffix == row.name
                                    || suffix.eq_ignore_ascii_case(&row.trading_symbol))
                        })
                {
                    if !row
                        .instrument_key
                        .ends_with(&format!("|{}", row.trading_symbol))
                    {
                        self.count("index_key_differs_from_display_symbol");
                    }
                    let id = provisional_id("index", &row.instrument_key);
                    self.instrument(id, "benchmark", "reference-index", &row.name, None);
                    self.alias(INDEX_KEY, &row.instrument_key, id, None);
                    self.observe(id, 0, *ordinal, row, None, false);
                    self.count(if row.exchange == "NSE" {
                        "nse_indexes"
                    } else {
                        "bse_indexes"
                    });
                } else {
                    self.count("invalid_index_rows");
                }
            } else if matches!(row.segment.as_str(), "NSE_EQ" | "BSE_EQ") {
                if row.isin.starts_with("INF") {
                    self.count("listed_fund_units_requiring_classification");
                    continue;
                }
                let Some(class) = cash_class(row) else {
                    self.count("excluded_cash_type");
                    continue;
                };
                if !row.isin.starts_with("INE")
                    || !crate::market_data::upstox::cash_identity_matches(
                        &row.instrument_key,
                        &row.segment,
                        &row.isin,
                    )
                    || !visible(&row.name)
                    || !visible(&row.trading_symbol)
                {
                    self.count("invalid_or_out_of_scope_cash_identity");
                    continue;
                }
                if row.exchange == "BSE" && nse_non_cash.contains(row.isin.as_str()) {
                    self.count("cross_venue_classification_conflicts");
                    continue;
                }
                *symbols
                    .entry((&row.exchange, &row.trading_symbol, &row.instrument_type))
                    .or_insert(0) += 1;
                cash.push((*ordinal, row, class));
            } else {
                self.count("excluded_complete_keys");
            }
        }
        cash.sort_unstable_by_key(|(_, row, _)| (row.exchange != "NSE", &row.instrument_key));
        for (ordinal, row, class) in cash {
            if symbols[&(&row.exchange, &row.trading_symbol, &row.instrument_type)] != 1 {
                self.count("ambiguous_venue_symbols");
                continue;
            }
            let suspended = suspended_by_key.get(&row.instrument_key);
            if let Some(suspended) = suspended {
                self.count("displayed_cash_keys_also_reported_suspended");
                if suspended.iter().any(|other| {
                    other.instrument_type != row.instrument_type
                        || other.trading_symbol != row.trading_symbol
                }) {
                    self.count("suspended_identity_differences");
                }
                if suspended.iter().any(|other| {
                    other.instrument_type == row.instrument_type
                        && other.trading_symbol == row.trading_symbol
                }) {
                    self.count("suspended_matching_symbol_and_series");
                }
            }
            let id = provisional_id("security", &row.isin);
            if let Some(prior) = self
                .evidence
                .get(&id)
                .and_then(|observations| observations.first())
            {
                let prior_name = &complete[&prior.provider_key].row.name;
                let names_differ = !prior_name.eq_ignore_ascii_case(&row.name);
                self.count("cross_exchange_isins");
                if names_differ {
                    self.count("cross_exchange_name_differences");
                }
            }
            if self.instrument(id, "equity", class, &row.name, None) {
                self.alias(ISIN, &row.isin, id, None);
            }
            let venue = provisional_id("venue", &row.exchange);
            let segment = provisional_id("segment", &row.segment);
            let listing = provisional_id("listing", &row.instrument_key);
            self.projection.listings.push(ListingRow {
                id: listing,
                instrument: id,
                venue,
                segment,
                status: None,
                currency: None,
                tick: None,
                step: None,
                price_scale: None,
                quantity_scale: None,
                settlement_convention: None,
            });
            self.alias(CASH_KEY, &row.instrument_key, id, Some(listing));
            self.projection.aliases.push(AliasRow {
                namespace: SYMBOL,
                venue: Some(venue),
                segment: None,
                value: row.trading_symbol.clone(),
                series: Some(row.instrument_type.clone()),
                instrument: id,
                listing: Some(listing),
                lower: None,
                upper: None,
            });
            self.observe(id, 0, ordinal, row, Some(listing), suspended.is_some());
            self.count(match (row.exchange.as_str(), class) {
                ("NSE", "sme") => "nse_sme_listings",
                ("BSE", "sme") => "bse_sme_listings",
                ("NSE", _) => "nse_cash_equity_listings",
                _ => "bse_cash_equity_listings",
            });
        }
        for ObservedRow {
            ordinal,
            row,
            conflicting,
            ..
        } in funds.values()
        {
            if *conflicting {
                self.count("conflicting_fund_keys");
            } else if row.instrument_key.starts_with("INF")
                && valid_isin(&row.instrument_key)
                && matches!(row.plan.as_str(), "DIRECT" | "NORMAL" | "REGULAR")
                && visible(&row.name)
                && visible(&row.scheme_type)
            {
                let id = provisional_id("security", &row.instrument_key);
                self.instrument(
                    id,
                    "fund_unit",
                    "mutual-fund-unit",
                    &row.name,
                    Some(row.scheme_type.clone()),
                );
                self.alias(ISIN, &row.instrument_key, id, None);
                self.observe(id, 2, *ordinal, row, None, false);
                self.count(if row.plan == "DIRECT" {
                    "direct_fund_units"
                } else {
                    "regular_fund_units"
                });
            } else {
                self.count("invalid_or_unclassified_fund_rows");
            }
        }
    }

    fn instrument(
        &mut self,
        id: Uuid,
        kind: &str,
        class: &str,
        name: &str,
        category: Option<String>,
    ) -> bool {
        if !self.instruments.insert(id) {
            return false;
        }
        self.projection.instruments.push(InstrumentRow {
            id,
            kind: kind.into(),
            name: name.into(),
            issuer: None,
            scheme: None,
            product: Some(class.into()),
            category,
        });
        true
    }

    fn alias(&mut self, namespace: Uuid, value: &str, instrument: Uuid, listing: Option<Uuid>) {
        self.projection.aliases.push(AliasRow {
            namespace,
            value: value.into(),
            instrument,
            listing,
            venue: None,
            segment: None,
            series: None,
            lower: None,
            upper: None,
        });
    }

    fn observe(
        &mut self,
        id: Uuid,
        artifact: usize,
        ordinal: usize,
        row: &Row,
        listing: Option<Uuid>,
        overlap: bool,
    ) {
        self.evidence.entry(id).or_default().push(Observation {
            artifact,
            row: ordinal,
            provider_key: row.instrument_key.clone(),
            exchange: (!row.exchange.is_empty()).then(|| row.exchange.clone()),
            provider_class: (!row.instrument_type.is_empty()).then(|| row.instrument_type.clone()),
            symbol: (!row.trading_symbol.is_empty()).then(|| row.trading_symbol.clone()),
            plan: (!row.plan.is_empty()).then(|| row.plan.clone()),
            listing,
            also_reported_suspended: overlap,
        });
    }

    fn count(&mut self, key: &'static str) {
        *self.counters.entry(key).or_default() += 1;
    }
}
