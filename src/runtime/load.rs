use std::{future::poll_fn, time::Instant};

use anyhow::{Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{Connection, FromRow, PgConnection, types::BigDecimal};
use uuid::Uuid;

use super::{Denomination, Limits, SnapshotVersion};

#[derive(Default)]
pub(super) struct Projection {
    pub instruments: Vec<InstrumentRow>,
    pub listings: Vec<ListingRow>,
    pub namespaces: Vec<NamespaceRow>,
    pub aliases: Vec<AliasRow>,
    pub funds: Vec<FundRow>,
    pub contracts: Vec<ContractRow>,
    pub denominations: Vec<DenominationRow>,
    pub classifications: Vec<ClassificationRow>,
    pub capabilities: Vec<CapabilityRow>,
    pub availability: Vec<AvailabilityRow>,
}

#[derive(FromRow)]
pub(super) struct InstrumentRow {
    pub id: Uuid,
    pub kind: String,
    pub name: String,
    pub issuer: Option<String>,
    pub scheme: Option<String>,
    pub product: Option<String>,
    pub category: Option<String>,
}

#[derive(FromRow)]
pub(super) struct ListingRow {
    pub id: Uuid,
    pub instrument: Uuid,
    pub venue: Uuid,
    pub segment: Uuid,
    pub status: Option<String>,
    pub currency: Option<Uuid>,
    pub tick: Option<BigDecimal>,
    pub step: Option<BigDecimal>,
    pub price_scale: Option<i16>,
    pub quantity_scale: Option<i16>,
    pub settlement_convention: Option<Uuid>,
}

#[derive(FromRow)]
pub(super) struct NamespaceRow {
    pub id: Uuid,
    pub provider: Uuid,
    pub scope_kind: String,
    pub target_kind: String,
    pub standard: String,
    pub code: String,
}

#[derive(FromRow)]
pub(super) struct AliasRow {
    pub namespace: Uuid,
    pub venue: Option<Uuid>,
    pub segment: Option<Uuid>,
    pub value: String,
    pub series: Option<String>,
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub lower: Option<DateTime<Utc>>,
    pub upper: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
pub(super) struct FundRow {
    pub authority: Uuid,
    pub code: String,
    pub variant: String,
    pub instrument: Uuid,
}

#[derive(FromRow)]
pub(super) struct ContractRow {
    pub instrument: Uuid,
    pub listing: Uuid,
    pub underlying: Uuid,
    pub right: Option<String>,
    pub expiry: Option<NaiveDate>,
    pub last_trade_at: Option<DateTime<Utc>>,
    pub strike: Option<BigDecimal>,
    pub exercise_style: Option<String>,
    pub lot_size: Option<BigDecimal>,
    pub multiplier: Option<BigDecimal>,
    pub quantity_freeze: Option<BigDecimal>,
    pub settlement_method: Option<String>,
    pub settlement_currency: Option<Uuid>,
    pub expired: bool,
    pub expires_at: Option<DateTime<Utc>>,
    pub requires_denomination: bool,
}

#[derive(FromRow)]
pub(super) struct DenominationRow {
    pub contract_id: Uuid,
    #[sqlx(flatten)]
    pub terms: Denomination,
}

#[derive(FromRow)]
pub(super) struct ClassificationRow {
    pub instrument: Uuid,
    pub scheme: Uuid,
    pub code: String,
    pub label: String,
}

#[derive(FromRow)]
pub(super) struct CapabilityRow {
    pub id: Uuid,
    pub provider_id: Uuid,
}

#[derive(FromRow)]
pub(super) struct AvailabilityRow {
    pub capability: Uuid,
    pub instrument: Uuid,
    pub listing: Option<Uuid>,
    pub status: String,
    pub lower: Option<DateTime<Utc>>,
    pub upper: Option<DateTime<Utc>>,
}

const INSTRUMENTS: &str = "
SELECT i.id,i.kind,left(i.display_name,4097) name,left(issuer.legal_name,4097) issuer,
  left(coalesce(sp.name,scheme.name),4097) scheme,
  coalesce(p.product_key,security.debt_form,security.trust_kind,sp.vehicle,
    a.commodity_code,benchmark.benchmark_key)::text product,
  coalesce(sp.category,method.category,equity.share_form)::text category
FROM instrument.instrument i
LEFT JOIN instrument.issued_security security ON security.instrument_id=i.id
LEFT JOIN instrument.equity_detail equity ON equity.instrument_id=i.id
LEFT JOIN instrument.issuer issuer ON issuer.id=security.issuer_id
LEFT JOIN instrument.fund_scheme scheme ON scheme.id=security.scheme_id
LEFT JOIN instrument.scheme_profile sp ON sp.scheme_id=scheme.id
   AND upper_inf(sp.recorded_during) AND sp.effective_during @> $1::timestamptz
LEFT JOIN instrument.benchmark benchmark ON benchmark.instrument_id=i.id
LEFT JOIN instrument.benchmark_methodology method ON method.benchmark_id=i.id
   AND upper_inf(method.recorded_during) AND method.effective_during @> $1::timestamptz
LEFT JOIN instrument.reference_asset a ON a.instrument_id=i.id
LEFT JOIN instrument.derivative_contract d ON d.instrument_id=i.id
LEFT JOIN instrument.derivative_product p ON p.id=d.product_id
ORDER BY i.id LIMIT $2";

const LISTINGS: &str = "
SELECT l.id,l.instrument_id instrument,s.venue_id venue,s.id segment,state.status,
  t.quote_currency_id currency,t.price_tick::numeric tick,t.quantity_step::numeric step,
  t.price_scale,t.quantity_scale,t.settlement_convention_id settlement_convention
FROM instrument.listing l JOIN reference.segment s ON s.id=l.segment_id
LEFT JOIN instrument.lifecycle state ON state.listing_id=l.id
  AND upper_inf(state.recorded_during) AND state.effective_during @> $1::timestamptz
LEFT JOIN instrument.listing_terms t ON t.listing_id=l.id
  AND upper_inf(t.recorded_during) AND t.effective_during @> $1::timestamptz
LIMIT $2";

const ALIASES: &str = "
SELECT namespace_id namespace,scope_venue_id venue,scope_segment_id segment,value,
  series_code::text series,instrument_id instrument,listing_id listing,
  lower(effective_during) lower,upper(effective_during) upper
FROM instrument.identifier_assignment
WHERE upper_inf(recorded_during) AND effective_during @> $1::timestamptz LIMIT $2";

const FUNDS: &str = "
SELECT authority_id authority,external_code::text code,variant,instrument_id instrument
FROM instrument.fund_external_code
WHERE upper_inf(recorded_during) AND effective_during @> $1::timestamptz LIMIT $2";

const CONTRACTS: &str = "
SELECT d.instrument_id instrument,d.listing_id listing,d.underlying_id underlying,d.option_right right,
  v.expiry_date expiry,v.last_trade_at,v.strike::numeric,left(v.exercise_style,4097) exercise_style,
  v.lot_size::numeric,v.multiplier::numeric,v.quantity_freeze::numeric,
  v.settlement_method,v.settlement_currency_id settlement_currency,
  coalesce(v.expiry_date < ($1::timestamptz AT TIME ZONE c.timezone_name)::date OR v.last_trade_at <= $1,false) expired,
  least(v.last_trade_at,(v.expiry_date+1)::timestamp AT TIME ZONE c.timezone_name) expires_at,
  d.product_id IS NOT NULL requires_denomination
FROM instrument.derivative_contract d
JOIN reference.segment s ON s.id=d.segment_id
JOIN reference.trading_calendar c ON c.id=s.calendar_id
LEFT JOIN instrument.contract_specification v ON v.contract_id=d.instrument_id
  AND upper_inf(v.recorded_during) AND v.effective_during @> $1::timestamptz
LIMIT $2";

const DENOMINATIONS: &str = "
SELECT contract_id,denomination_currency_id currency_id,quotation_kind,trading_unit::text,
  trading_quantity::numeric,quotation_unit::text,quotation_quantity::numeric,delivery_unit::text,
  delivery_quantity::numeric,delivery_grade::text,delivery_location::text,left(quality_ref,4097) quality_ref,
  delivery_from,delivery_through,tender_from,tender_through,left(settlement_ref,4097) settlement_ref,exercise_outcome
FROM instrument.listed_derivative_terms
WHERE upper_inf(recorded_during) AND effective_during @> $1::timestamptz LIMIT $2";

const CLASSIFICATIONS: &str = "
SELECT a.instrument_id instrument,a.scheme_id scheme,a.node_code::text code,left(n.label,4097) label
FROM instrument.classification_assignment a JOIN reference.classification_node n
   ON n.scheme_id=a.scheme_id AND n.code=a.node_code
WHERE upper_inf(a.recorded_during) AND a.effective_during @> $1::timestamptz LIMIT $2";

const AVAILABILITY: &str = "
SELECT capability_id capability,instrument_id instrument,listing_id listing,status,
lower(effective_during) lower,upper(effective_during) upper
FROM instrument.provider_availability
WHERE upper_inf(recorded_during) AND effective_during @> $1::timestamptz LIMIT $2";

// Include starts and ends of every projected effective history. These can
// change the current catalog even when the publication version is unchanged.
const TRANSITIONS: &str = "
WITH ranges AS (
 SELECT effective_during FROM instrument.identifier_assignment WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.lifecycle WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.listing_terms WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.contract_specification WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.listed_derivative_terms WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.scheme_profile WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.fund_external_code WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.classification_assignment WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.benchmark_methodology WHERE upper_inf(recorded_during)
 UNION ALL SELECT effective_during FROM instrument.provider_availability WHERE upper_inf(recorded_during)
)
SELECT min(CASE WHEN lower(effective_during)>$1 THEN lower(effective_during)
                WHEN upper(effective_during)>$1 THEN upper(effective_during) END)
FROM ranges";

async fn rows<T>(
    db: &mut PgConnection,
    query: &str,
    at: DateTime<Utc>,
    max: u32,
    text_budget: &mut usize,
    text_size: impl Fn(&T) -> usize,
) -> Result<Vec<T>>
where
    T: for<'row> FromRow<'row, sqlx::postgres::PgRow> + Send + Unpin,
{
    let mut stream = sqlx::query_as(query)
        .bind(at)
        .bind(i64::from(max) + 1)
        .fetch(db);
    let mut rows = Vec::new();
    while let Some(value) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        ensure!(
            rows.len() < max as usize,
            "catalog projection row budget exceeded"
        );
        let row = value?;
        *text_budget = text_budget
            .checked_sub(text_size(&row))
            .ok_or_else(|| anyhow::anyhow!("catalog projection text budget exceeded"))?;
        rows.push(row);
    }
    Ok(rows)
}

fn length(value: Option<&str>) -> usize {
    value.map_or(0, str::len)
}

pub(super) async fn read(
    db: &mut PgConnection,
    limits: Limits,
) -> Result<(SnapshotVersion, Projection)> {
    let observed = Instant::now();
    let mut tx = db.begin().await?;
    for statement in [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        "SET LOCAL statement_timeout='60s'",
        "SET LOCAL lock_timeout='5s'",
    ] {
        sqlx::query(statement).execute(&mut *tx).await?;
    }
    let (publication, effective_at): (i64, DateTime<Utc>) =
        sqlx::query_as("SELECT ops.catalog_version(),transaction_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
    let mut next_transition: Option<DateTime<Utc>> = sqlx::query_scalar(TRANSITIONS)
        .bind(effective_at)
        .fetch_one(&mut *tx)
        .await?;
    let mut text_budget = limits.string_bytes;
    let instruments = rows(
        &mut tx,
        INSTRUMENTS,
        effective_at,
        limits.instruments,
        &mut text_budget,
        |r: &InstrumentRow| {
            r.name.len()
                + length(r.issuer.as_deref())
                + length(r.scheme.as_deref())
                + length(r.product.as_deref())
                + length(r.category.as_deref())
        },
    )
    .await?;
    let listings = rows(
        &mut tx,
        LISTINGS,
        effective_at,
        limits.listings,
        &mut text_budget,
        |r: &ListingRow| length(r.status.as_deref()),
    )
    .await?;
    let contracts: Vec<ContractRow> = rows(
        &mut tx,
        CONTRACTS,
        effective_at,
        limits.instruments,
        &mut text_budget,
        |r: &ContractRow| {
            length(r.right.as_deref())
                + length(r.exercise_style.as_deref())
                + length(r.settlement_method.as_deref())
        },
    )
    .await?;
    for expiry in contracts
        .iter()
        .filter_map(|x| x.expires_at)
        .filter(|t| *t > effective_at)
    {
        next_transition = Some(next_transition.map_or(expiry, |transition| transition.min(expiry)));
    }
    let namespaces:Vec<NamespaceRow>=sqlx::query_as(
        "SELECT id,authority_id provider,scope_kind,target_kind,standard,code::text FROM instrument.identifier_namespace LIMIT 4097")
        .fetch_all(&mut *tx).await?;
    let capabilities: Vec<CapabilityRow> =
        sqlx::query_as("SELECT id,provider_id FROM instrument.runtime_capabilities() LIMIT 4097")
            .fetch_all(&mut *tx)
            .await?;
    ensure!(
        namespaces.len() <= 4096 && capabilities.len() <= 4096,
        "catalog registry row budget exceeded"
    );
    let data = Projection {
        instruments,
        listings,
        namespaces,
        capabilities,
        contracts,
        aliases: rows(
            &mut tx,
            ALIASES,
            effective_at,
            limits.identifiers,
            &mut text_budget,
            |r: &AliasRow| r.value.len() + length(r.series.as_deref()),
        )
        .await?,
        funds: rows(
            &mut tx,
            FUNDS,
            effective_at,
            limits.identifiers,
            &mut text_budget,
            |r: &FundRow| r.code.len() + r.variant.len(),
        )
        .await?,
        denominations: rows(
            &mut tx,
            DENOMINATIONS,
            effective_at,
            limits.instruments,
            &mut text_budget,
            |r: &DenominationRow| {
                let t = &r.terms;
                t.quotation_kind.len()
                    + t.trading_unit.len()
                    + t.quotation_unit.len()
                    + length(t.delivery_unit.as_deref())
                    + length(t.delivery_grade.as_deref())
                    + length(t.delivery_location.as_deref())
                    + length(t.quality_ref.as_deref())
                    + length(t.settlement_ref.as_deref())
                    + length(t.exercise_outcome.as_deref())
            },
        )
        .await?,
        classifications: rows(
            &mut tx,
            CLASSIFICATIONS,
            effective_at,
            limits.identifiers,
            &mut text_budget,
            |r: &ClassificationRow| r.code.len() + r.label.len(),
        )
        .await?,
        availability: rows(
            &mut tx,
            AVAILABILITY,
            effective_at,
            limits.identifiers,
            &mut text_budget,
            |r: &AvailabilityRow| r.status.len(),
        )
        .await?,
    };
    tx.commit().await?;
    Ok((
        SnapshotVersion {
            publication,
            effective_at,
            next_transition,
            observed,
        },
        data,
    ))
}
