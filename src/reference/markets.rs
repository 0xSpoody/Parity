use std::collections::{BTreeSet, HashMap};

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgConnection, types::BigDecimal};
use uuid::Uuid;

use super::{
    fixture::{Batch, exact, valid_label},
    history::History,
    publication::{Context as PublishContext, Identity},
};
use crate::{
    database::BATCH,
    input::{code, valid_isin},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Market {
    McxCommodity,
    NseCommodity,
    NseCurrency,
    NseRates,
}

impl Market {
    pub(super) fn scope(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::McxCommodity => ("FIXTURE-MCX", "commodities", "fixture-mcx-commodity"),
            Self::NseCommodity => (
                "FIXTURE-NSE-MARKETS",
                "commodities",
                "fixture-nse-commodity",
            ),
            Self::NseCurrency => ("FIXTURE-NSE-MARKETS", "currency", "fixture-nse-currency"),
            Self::NseRates => ("FIXTURE-NSE-MARKETS", "rates", "fixture-nse-rates"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketTerms {
    pub product: String,
    pub denomination_currency: String,
    pub quote_currency: String,
    pub settlement_currency: Option<String>,
    pub quotation_kind: String,
    pub trading_unit: String,
    pub trading_quantity: String,
    pub quotation_unit: String,
    pub quotation_quantity: String,
    pub delivery_unit: Option<String>,
    pub delivery_quantity: Option<String>,
    pub delivery_grade: Option<String>,
    pub delivery_location: Option<String>,
    pub quality_ref: Option<String>,
    pub delivery_from: Option<NaiveDate>,
    pub delivery_through: Option<NaiveDate>,
    pub tender_from: Option<NaiveDate>,
    pub tender_through: Option<NaiveDate>,
    pub settlement_ref: Option<String>,
    pub exercise_outcome: Option<String>,
}

impl MarketTerms {
    pub(super) fn validate(
        &mut self,
        market: Market,
        kind: &str,
        underlying: &str,
        settlement: &str,
    ) -> Result<()> {
        let reference = match market {
            Market::McxCommodity | Market::NseCommodity => {
                underlying.strip_prefix("asset:").is_some_and(code)
                    || underlying.strip_prefix("index:").is_some_and(code)
                    || (kind == "option" && underlying.strip_prefix("future:").is_some_and(code))
            }
            Market::NseCurrency => underlying
                .strip_prefix("fx:")
                .and_then(|pair| pair.split_once(':'))
                .is_some_and(|(base, quote)| currency(base) && currency(quote) && base != quote),
            Market::NseRates => {
                underlying.strip_prefix("debt:").is_some_and(valid_isin)
                    || kind == "future" && underlying.strip_prefix("index:").is_some_and(code)
            }
        };
        ensure!(reference, "invalid underlying for the declared market");
        ensure!(
            code(&self.product)
                && currency(&self.denomination_currency)
                && currency(&self.quote_currency)
                && self.settlement_currency.as_deref().is_none_or(currency)
                && (settlement != "cash" || self.settlement_currency.is_some())
                && matches!(
                    self.quotation_kind.as_str(),
                    "currency_per_unit" | "index_points" | "percent_of_par"
                )
                && code(&self.trading_unit)
                && code(&self.quotation_unit)
                && exact(&mut self.trading_quantity, 18)? > 0
                && exact(&mut self.quotation_quantity, 18)? > 0,
            "invalid contract denomination, currency, quotation or size"
        );
        ensure!(
            self.delivery_from.is_some() == self.delivery_through.is_some()
                && self.delivery_from <= self.delivery_through
                && self.tender_from.is_some() == self.tender_through.is_some()
                && self.tender_from <= self.tender_through
                && self.delivery_unit.is_some() == self.delivery_quantity.is_some()
                && self.delivery_unit.as_deref().is_none_or(code)
                && self.delivery_grade.as_deref().is_none_or(code)
                && self.delivery_location.as_deref().is_none_or(code)
                && self.quality_ref.as_deref().is_none_or(valid_label)
                && self.settlement_ref.as_deref().is_none_or(valid_label),
            "invalid delivery or settlement reference"
        );
        if let Some(quantity) = &mut self.delivery_quantity {
            ensure!(exact(quantity, 18)? > 0, "invalid delivery quantity");
        }
        ensure!(
            settlement == "physical"
                || self.delivery_from.is_none()
                    && self.tender_from.is_none()
                    && self.delivery_unit.is_none()
                    && self.delivery_grade.is_none()
                    && self.delivery_location.is_none()
                    && self.quality_ref.is_none(),
            "delivery facts require physical settlement"
        );
        ensure!(
            self.exercise_outcome
                .as_deref()
                .is_none_or(|outcome| kind == "option"
                    && match outcome {
                        "cash" => settlement == "cash",
                        "deliverable" => settlement == "physical",
                        "future_position" =>
                            settlement == "other" && underlying.starts_with("future:"),
                        _ => false,
                    }),
            "invalid exercise outcome"
        );
        Ok(())
    }
}

fn currency(value: &str) -> bool {
    value.len() == 3 && value.bytes().all(|b| b.is_ascii_uppercase())
}

#[derive(FromRow)]
struct Product {
    product_key: String,
    id: Uuid,
    underlying_id: Uuid,
    kind: String,
    key: Option<String>,
    expiry_ceiling: Option<NaiveDate>,
}

#[derive(FromRow)]
struct Existing {
    key: String,
    instrument: Uuid,
    listing: Uuid,
    product: Option<Uuid>,
    kind: String,
    underlying: Uuid,
    original_expiry: NaiveDate,
    option_right: Option<String>,
    original_strike: Option<BigDecimal>,
    series_key: String,
    expiry: Option<NaiveDate>,
}

pub(super) struct MarketIdentity {
    pub product: Uuid,
    pub denomination: Uuid,
    pub quote: Uuid,
    pub settlement: Option<Uuid>,
    pub dimension: String,
}

pub(super) async fn resolve(
    db: &mut PgConnection,
    ctx: &PublishContext,
    batch: &Batch,
) -> Result<Vec<Identity>> {
    let market = batch.manifest.market.context("missing market scope")?;
    let terms = batch.contracts.iter().map(|r| {
        r.value
            .market_terms
            .as_ref()
            .expect("validated market terms")
    });
    let products = terms
        .clone()
        .map(|t| t.product.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let units = terms
        .clone()
        .flat_map(|t| {
            [
                Some(t.trading_unit.as_str()),
                Some(t.quotation_unit.as_str()),
                t.delivery_unit.as_deref(),
            ]
            .into_iter()
            .flatten()
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let currencies = terms
        .flat_map(|t| {
            [
                Some(t.denomination_currency.as_str()),
                Some(t.quote_currency.as_str()),
                t.settlement_currency.as_deref(),
            ]
            .into_iter()
            .flatten()
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut registry = HashMap::new();
    for chunk in products.chunks(BATCH) {
        let rows=sqlx::query_as::<_,Product>("SELECT p.product_key::text,p.id,p.economic_underlying_id AS underlying_id,p.economic_kind AS kind,
          CASE p.economic_kind
              WHEN 'commodity' THEN 'asset:'||asset.commodity_code
              WHEN 'currency_pair' THEN 'fx:'||base.code||':'||quote.code
              WHEN 'benchmark' THEN 'index:'||b.benchmark_key
              WHEN 'fixed_income' THEN 'debt:'||isin.value
          END AS key, sec.maturity_date AS expiry_ceiling
          FROM instrument.derivative_product p
          LEFT JOIN instrument.reference_asset asset ON asset.instrument_id=p.economic_underlying_id
          LEFT JOIN reference.currency base ON base.id=asset.base_currency_id
          LEFT JOIN reference.currency quote ON quote.id=asset.quote_currency_id
          LEFT JOIN instrument.benchmark b ON b.instrument_id=p.economic_underlying_id
          LEFT JOIN instrument.issued_security sec ON sec.instrument_id=p.economic_underlying_id
          LEFT JOIN instrument.identifier_assignment isin ON p.economic_kind='fixed_income' AND sec.debt_form IN ('gsec','sdl','tbill')
              AND isin.instrument_id=p.economic_underlying_id AND isin.standard='isin'
              AND upper_inf(isin.recorded_during) AND isin.effective_during @> $3::timestamptz
          WHERE p.segment_id=$1 AND p.product_key=ANY($2)")
          .bind(ctx.scope.segment).bind(chunk).bind(ctx.effective_at).fetch_all(&mut *db).await?;
        registry.extend(rows.into_iter().map(|r| (r.product_key.clone(), r)));
    }
    let mut unit_map = HashMap::new();
    for chunk in units.chunks(BATCH) {
        unit_map.extend(sqlx::query_as::<_,(String,String)>("SELECT code::text,dimension::text FROM reference.measurement_unit WHERE code=ANY($1)")
            .bind(chunk).fetch_all(&mut *db).await?);
    }
    let mut currency_map = HashMap::new();
    for chunk in currencies.chunks(BATCH) {
        currency_map.extend(
            sqlx::query_as::<_, (String, Uuid)>(
                "SELECT code::text,id FROM reference.currency WHERE code=ANY($1)",
            )
            .bind(chunk)
            .fetch_all(&mut *db)
            .await?,
        );
    }
    let keys = batch
        .contracts
        .iter()
        .flat_map(|r| {
            [
                Some(r.value.key.as_str()),
                r.value.underlying.strip_prefix("future:"),
            ]
            .into_iter()
            .flatten()
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut existing = HashMap::new();
    for chunk in keys.chunks(BATCH) {
        let rows=sqlx::query_as::<_,Existing>("SELECT d.continuity_key::text key,d.instrument_id instrument,d.listing_id listing,
            d.product_id product,d.kind,d.underlying_id underlying,d.original_expiry_date original_expiry,d.option_right,
            d.original_strike::numeric,d.series_key::text,s.expiry_date expiry
            FROM instrument.derivative_contract d LEFT JOIN instrument.contract_specification s
              ON s.contract_id=d.instrument_id AND upper_inf(s.recorded_during) AND s.effective_during @> $3::timestamptz
            WHERE d.segment_id=$1 AND d.continuity_key=ANY($2)")
            .bind(ctx.scope.segment).bind(chunk).bind(ctx.effective_at).fetch_all(&mut *db).await?;
        existing.extend(rows.into_iter().map(|r| (r.key.clone(), r)));
    }
    let mut futures = HashMap::new();
    let mut identities = Vec::with_capacity(batch.contracts.len());
    for row in &batch.contracts {
        let c = &row.value;
        let t = c.market_terms.as_ref().expect("validated market terms");
        let result = (|| -> Result<Identity> {
            let product = registry
                .get(&t.product)
                .context("unresolved exchange product")?;
            let dimension = unit_map
                .get(&t.trading_unit)
                .context("unresolved trading unit")?;
            ensure!(
                unit_map.get(&t.quotation_unit) == Some(dimension)
                    && t.delivery_unit
                        .as_ref()
                        .is_none_or(|unit| unit_map.get(unit) == Some(dimension)),
                "incompatible or unresolved denomination units"
            );
            let denomination = *currency_map
                .get(&t.denomination_currency)
                .context("unresolved denomination currency")?;
            let quote = *currency_map
                .get(&t.quote_currency)
                .context("unresolved quotation currency")?;
            let settlement = t
                .settlement_currency
                .as_ref()
                .map(|ccy| {
                    currency_map
                        .get(ccy)
                        .copied()
                        .context("unresolved settlement currency")
                })
                .transpose()?;
            if market == Market::NseCurrency {
                let pair = product
                    .key
                    .as_deref()
                    .and_then(|key| key.strip_prefix("fx:"))
                    .and_then(|key| key.split_once(':'));
                ensure!(
                    pair == Some((t.denomination_currency.as_str(), t.quote_currency.as_str())),
                    "currency pair must match denomination and quote orientation"
                );
            }
            ensure!(
                product
                    .expiry_ceiling
                    .is_none_or(|date| c.expiry_date <= date),
                "derivative outlives the referenced debt security"
            );
            let (underlying, underlying_kind) = if let Some(future) =
                c.underlying.strip_prefix("future:")
            {
                ensure!(
                    product.kind == "commodity",
                    "option on future requires a registered commodity product"
                );
                let reference = futures.get(future).copied().or_else(|| {
                    existing
                        .get(future)
                        .filter(|f| f.kind == "future")
                        .and_then(|f| Some((f.instrument, f.underlying, f.expiry?)))
                });
                let (id, economic, expiry) = reference.context("unresolved underlying future")?;
                ensure!(
                    economic == product.underlying_id && c.expiry_date <= expiry,
                    "option and future product or expiry conflict"
                );
                (id, "future")
            } else {
                ensure!(
                    product.key.as_deref() == Some(c.underlying.as_str()),
                    "underlying conflicts with the registered product"
                );
                let kind = match product.kind.as_str() {
                    "commodity" => "commodity",
                    "currency_pair" => "currency_pair",
                    "benchmark" => "benchmark",
                    "fixed_income" => "fixed_income",
                    _ => anyhow::bail!("unsupported underlying kind"),
                };
                (product.underlying_id, kind)
            };
            let (instrument, listing, new) = if let Some(old) = existing.get(&c.key) {
                let strike = c
                    .original_strike
                    .as_deref()
                    .map(str::parse::<BigDecimal>)
                    .transpose()?;
                ensure!(
                    old.product == Some(product.id)
                        && old.underlying == underlying
                        && old.kind == c.kind
                        && old.original_expiry == c.original_expiry_date
                        && old.option_right == c.option_right
                        && old.original_strike == strike
                        && old.series_key == c.series_key,
                    "continuity key conflicts with original listed contract identity"
                );
                (old.instrument, old.listing, false)
            } else {
                (Uuid::new_v4(), Uuid::new_v4(), true)
            };
            if c.kind == "future" {
                futures.insert(c.key.as_str(), (instrument, underlying, c.expiry_date));
            }
            Ok(Identity {
                instrument,
                listing,
                new,
                underlying,
                underlying_kind,
                market: Some(MarketIdentity {
                    product: product.id,
                    denomination,
                    quote,
                    settlement,
                    dimension: dimension.clone(),
                }),
            })
        })();
        identities.push(result.with_context(|| format!("listed fixture line {}", row.line))?);
    }
    Ok(identities)
}

pub(super) const LISTED_TERMS: History = History {
    table: "listed_derivative_terms",
    payload: "SELECT f.contract_id,f.denomination_currency_id,f.dimension,f.evidence_id,t.*
        FROM jsonb_to_recordset($1) f(contract_id uuid,denomination_currency_id uuid,dimension text,evidence_id uuid,terms jsonb)
        CROSS JOIN LATERAL jsonb_to_record(f.terms) t(quotation_kind text,trading_unit text,trading_quantity numeric,quotation_unit text,
            quotation_quantity numeric,delivery_unit text,delivery_quantity numeric,delivery_grade text,delivery_location text,quality_ref text,
            delivery_from date,delivery_through date,tender_from date,tender_through date,settlement_ref text,exercise_outcome text)",
    matches: "h.contract_id=p.contract_id",
    columns: &["contract_id","denomination_currency_id","dimension","quotation_kind","trading_unit","trading_quantity","quotation_unit",
        "quotation_quantity","delivery_unit","delivery_quantity","delivery_grade","delivery_location","quality_ref","delivery_from",
        "delivery_through","tender_from","tender_through","settlement_ref","exercise_outcome"],
    values: &["p.contract_id","p.denomination_currency_id","p.dimension","p.quotation_kind","p.trading_unit","p.trading_quantity","p.quotation_unit",
        "p.quotation_quantity","p.delivery_unit","p.delivery_quantity","p.delivery_grade","p.delivery_location","p.quality_ref","p.delivery_from",
        "p.delivery_through","p.tender_from","p.tender_through","p.settlement_ref","p.exercise_outcome"],
    present: "true",
};

pub(super) async fn validate_future_links(
    db: &mut PgConnection,
    ctx: &PublishContext,
    contracts: &[Identity],
) -> Result<()> {
    let ids = contracts.iter().map(|r| r.instrument).collect::<Vec<_>>();
    for chunk in ids.chunks(BATCH) {
        let invalid: bool = sqlx::query_scalar("
            WITH changed AS (SELECT unnest($1::uuid[]) id),
            options AS (
                SELECT d.instrument_id,d.underlying_id FROM changed c
                  JOIN instrument.derivative_contract d ON d.underlying_id=c.id AND d.underlying_kind='future'
                UNION
                SELECT d.instrument_id,d.underlying_id FROM changed c
                  JOIN instrument.derivative_contract d ON d.instrument_id=c.id AND d.underlying_kind='future'
            )
            SELECT EXISTS (
                SELECT FROM options o JOIN instrument.contract_specification s ON s.contract_id=o.instrument_id
                 AND upper_inf(s.recorded_during) AND s.effective_during @> $2::timestamptz
                LEFT JOIN instrument.contract_specification f ON f.contract_id=o.underlying_id
                 AND upper_inf(f.recorded_during) AND f.effective_during @> $2::timestamptz
                WHERE f.contract_id IS NULL OR s.expiry_date>f.expiry_date
                  OR s.last_trade_at>f.last_trade_at
            )")
            .bind(chunk).bind(ctx.effective_at).fetch_one(&mut *db).await?;
        ensure!(
            !invalid,
            "operative future terms conflict with an attached option"
        );
    }
    Ok(())
}
