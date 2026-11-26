use std::{collections::HashSet, io::Read, path::Path, time::Instant};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::BigDecimal;

use crate::{
    input::{Artifact, code, valid_isin},
    reference::stream::Input,
};

pub(crate) const FORMAT: &str = "investment-fixture-v1";
const MAX_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fixture {
    pub format: String,
    pub fixture: bool,
    pub revision: String,
    pub effective_at: DateTime<Utc>,
    pub corrects: Option<String>,
    #[serde(default)]
    pub schemes: Vec<Scheme>,
    #[serde(default)]
    pub securities: Vec<Security>,
    #[serde(default)]
    pub listings: Vec<Listing>,
    #[serde(default)]
    pub codes: Vec<FundCode>,
    #[serde(default)]
    pub debt_status: Vec<DebtStatus>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheme {
    pub manager: String,
    pub key: String,
    pub name: String,
    pub vehicle: String,
    pub structure: String,
    pub category: String,
    pub term_date: Option<NaiveDate>,
    pub successor_key: Option<String>,
    pub scheme_status: Option<String>,
    pub benchmark_key: Option<String>,
    pub benchmark_role: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Security {
    pub issuer: String,
    pub key: String,
    pub isin: String,
    pub name: String,
    pub product: Product,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Product {
    FundUnit {
        manager: String,
        scheme: String,
        plan: String,
        option: String,
        class: String,
    },
    TrustUnit {
        trust_kind: String,
    },
    FixedIncome {
        class: String,
        currency: String,
        original_maturity: Option<NaiveDate>,
        terms: DebtTerms,
    },
    Preference {
        redeemable: Option<bool>,
        convertible: Option<bool>,
        redemption_date: Option<NaiveDate>,
        conversion_date: Option<NaiveDate>,
    },
}

impl Product {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::FundUnit { .. } => "fund_unit",
            Self::TrustUnit { .. } => "trust_unit",
            Self::FixedIncome { .. } => "fixed_income",
            Self::Preference { .. } => "equity",
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DebtTerms {
    pub issue_date: Option<NaiveDate>,
    pub maturity_date: Option<NaiveDate>,
    pub maturity_kind: String,
    pub face_value: Option<String>,
    pub coupon_kind: String,
    pub fixed_coupon_rate: Option<String>,
    pub floating_reference: Option<String>,
    pub coupon_description: Option<String>,
    pub coupon_frequency: Option<String>,
    pub redemption_kind: Option<String>,
    pub secured: Option<bool>,
    pub seniority: Option<String>,
    pub callable: Option<bool>,
    pub puttable: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listing {
    pub isin: String,
    pub segment: String,
    pub line: String,
    pub symbol: String,
    pub series: String,
    pub status: String,
    pub terms: Option<ListingTerms>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListingTerms {
    pub currency: String,
    pub price_scale: i16,
    pub quantity_scale: i16,
    pub tick: String,
    pub step: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundCode {
    pub code: String,
    pub variant: String,
    pub isin: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DebtStatus {
    pub isin: String,
    pub obligation: String,
    pub status: String,
}

fn label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 320
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

fn exact(value: &str, scale: i16) -> bool {
    let (integer, fraction) = value.split_once('.').unwrap_or((value, ""));
    (0..=18).contains(&scale)
        && (1..=20).contains(&integer.len())
        && fraction.len() <= 18
        && fraction.trim_end_matches('0').len() <= scale as usize
        && integer
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        && value.parse::<BigDecimal>().is_ok_and(|number| number > 0)
}

impl DebtTerms {
    fn validate(&self) -> Result<()> {
        ensure!(
            matches!(
                self.maturity_kind.as_str(),
                "dated" | "perpetual" | "unknown"
            ) && (self.maturity_kind == "dated") == self.maturity_date.is_some()
                && self
                    .issue_date
                    .zip(self.maturity_date)
                    .is_none_or(|(issue, maturity)| issue < maturity),
            "invalid maturity"
        );
        ensure!(
            matches!(
                self.coupon_kind.as_str(),
                "fixed" | "floating" | "zero" | "structured" | "unknown"
            ) && (self.coupon_kind == "fixed") == self.fixed_coupon_rate.is_some()
                && self
                    .fixed_coupon_rate
                    .as_deref()
                    .is_none_or(|v| exact(v, 18))
                && self.face_value.as_deref().is_none_or(|v| exact(v, 18))
                && (self.coupon_kind == "floating" || self.floating_reference.is_none())
                && (self.coupon_kind != "zero" || self.coupon_frequency.is_none()),
            "invalid coupon or face value"
        );
        ensure!(
            self.floating_reference.as_deref().is_none_or(code)
                && self.coupon_frequency.as_deref().is_none_or(code)
                && self.seniority.as_deref().is_none_or(code)
                && self.coupon_description.as_deref().is_none_or(label)
                && self
                    .redemption_kind
                    .as_deref()
                    .is_none_or(|s| matches!(s, "fixed_principal" | "gold_linked" | "other")),
            "invalid debt terms"
        );
        Ok(())
    }
}

impl Fixture {
    pub(crate) fn length(&self) -> usize {
        self.schemes.len()
            + self.securities.len()
            + self.listings.len()
            + self.codes.len()
            + self.debt_status.len()
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.fixture
                && self.format == FORMAT
                && code(&self.revision)
                && self
                    .effective_at
                    .timestamp_subsec_nanos()
                    .is_multiple_of(1000)
                && self.corrects.as_ref().is_none_or(|v| v.len() == 64
                    && v.bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))
                && (1..=50_000).contains(&self.length()),
            "invalid fixture policy, revision, effective time, or size"
        );
        let mut schemes = HashSet::new();
        for row in &self.schemes {
            ensure!(
                code(&row.manager)
                    && code(&row.key)
                    && label(&row.name)
                    && code(&row.category)
                    && matches!(row.vehicle.as_str(), "etf" | "mutual_fund")
                    && matches!(
                        row.structure.as_str(),
                        "open" | "closed" | "interval" | "unknown"
                    )
                    && row
                        .successor_key
                        .as_deref()
                        .is_none_or(|key| code(key) && key != row.key)
                    && row.benchmark_key.as_deref().is_none_or(code)
                    && row
                        .benchmark_role
                        .as_deref()
                        .is_none_or(|role| matches!(role, "tracks" | "compares"))
                    && row.benchmark_key.is_some() == row.benchmark_role.is_some()
                    && row.scheme_status.as_deref().is_none_or(|state| matches!(
                        state,
                        "active" | "discontinued" | "merged" | "unknown"
                    ))
                    && row.successor_key.is_some()
                        == (row.scheme_status.as_deref() == Some("merged"))
                    && (row.term_date.is_none()
                        || matches!(row.structure.as_str(), "closed" | "unknown"))
                    && schemes.insert((&row.manager, &row.key)),
                "invalid or duplicate scheme"
            );
        }
        let mut keys = HashSet::new();
        let mut isins = HashSet::new();
        for (index, row) in self.securities.iter().enumerate() {
            ensure!(
                code(&row.issuer)
                    && code(&row.key)
                    && valid_isin(&row.isin)
                    && label(&row.name)
                    && keys.insert((&row.issuer, &row.key))
                    && isins.insert(&row.isin),
                "invalid or conflicting security at securities[{index}]"
            );
            match &row.product {
                Product::FundUnit {
                    manager,
                    scheme,
                    plan,
                    option,
                    class,
                } => {
                    ensure!(
                        [manager, scheme, plan, option, class]
                            .iter()
                            .all(|value| code(value)),
                        "unresolved fund structural key"
                    );
                }
                Product::TrustUnit { trust_kind } => ensure!(
                    matches!(trust_kind.as_str(), "reit" | "invit"),
                    "invalid trust type"
                ),
                Product::FixedIncome {
                    class,
                    currency,
                    original_maturity,
                    terms,
                } => {
                    ensure!(
                        matches!(
                            class.as_str(),
                            "corporate_bond"
                                | "ncd"
                                | "gsec"
                                | "tbill"
                                | "sdl"
                                | "sgb"
                                | "structured"
                                | "commercial_paper"
                        ) && code(currency)
                            && (class != "sgb"
                                || terms.redemption_kind.as_deref() == Some("gold_linked"))
                            && (class != "tbill"
                                || terms.coupon_kind == "zero" && terms.maturity_kind == "dated")
                            && original_maturity
                                .zip(terms.issue_date)
                                .is_none_or(|(maturity, issue)| maturity > issue),
                        "invalid debt class, currency, or original maturity"
                    );
                    terms.validate()?;
                }
                Product::Preference {
                    redeemable,
                    convertible,
                    redemption_date,
                    conversion_date,
                } => {
                    ensure!(
                        redemption_date.is_none() || *redeemable == Some(true),
                        "unverified redemption feature"
                    );
                    ensure!(
                        conversion_date.is_none() || *convertible == Some(true),
                        "unverified conversion feature"
                    );
                }
            }
        }
        let mut listings = HashSet::new();
        let mut symbols = HashSet::new();
        for row in &self.listings {
            ensure!(
                valid_isin(&row.isin)
                    && code(&row.segment)
                    && code(&row.line)
                    && label(&row.symbol)
                    && row.symbol.len() <= 255
                    && code(&row.series)
                    && matches!(
                        row.status.as_str(),
                        "planned" | "active" | "suspended" | "expired" | "delisted" | "retired"
                    )
                    && listings.insert((&row.isin, &row.segment, &row.line))
                    && symbols.insert((&row.segment, &row.symbol, &row.series)),
                "invalid or conflicting listing"
            );
            if let Some(terms) = &row.terms {
                ensure!(
                    code(&terms.currency)
                        && exact(&terms.tick, terms.price_scale)
                        && exact(&terms.step, terms.quantity_scale),
                    "invalid listing terms or precision"
                );
            }
        }
        let mut codes = HashSet::new();
        for row in &self.codes {
            ensure!(
                valid_isin(&row.isin)
                    && code(&row.code)
                    && matches!(
                        row.variant.as_str(),
                        "growth" | "payout" | "reinvestment" | "other"
                    )
                    && codes.insert((&row.code, &row.variant)),
                "invalid or conflicting fund code"
            );
        }
        let mut debt = HashSet::new();
        for row in &self.debt_status {
            ensure!(
                valid_isin(&row.isin)
                    && debt.insert((&row.isin, &row.obligation))
                    && match row.obligation.as_str() {
                        "contract" =>
                            matches!(row.status.as_str(), "outstanding" | "matured" | "unknown"),
                        "principal" | "coupon" => matches!(
                            row.status.as_str(),
                            "outstanding" | "paid" | "default" | "unknown"
                        ),
                        _ => false,
                    },
                "invalid or conflicting debt lifecycle evidence"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
pub struct DryRun {
    pub sha256: String,
    pub bytes: i64,
    pub records: usize,
    pub parse_validate_ms: f64,
}

pub fn dry_run(path: &Path) -> Result<DryRun> {
    let (fixture, artifact, time) = load(path, None)?;
    Ok(DryRun {
        sha256: hex::encode(artifact.sha256),
        bytes: artifact.bytes,
        records: fixture.length(),
        parse_validate_ms: time,
    })
}

pub(crate) fn load(path: &Path, archive: Option<&Path>) -> Result<(Fixture, Artifact, f64)> {
    let start = Instant::now();
    let mut input = Input::open(path, archive)?;
    let mut bytes = Vec::new();
    (&mut input).take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_BYTES,
        "fixture exceeds decoded size limit"
    );
    let fixture: Fixture =
        serde_json::from_slice(&bytes).context("invalid investment fixture JSON")?;
    fixture.validate()?;
    Ok((
        fixture,
        input.artifact(),
        start.elapsed().as_secs_f64() * 1000.0,
    ))
}
