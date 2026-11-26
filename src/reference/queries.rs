/// Bind underlying UUID, effective instant, optional operative expiry and optional right.
/// Temporal exclusions permit at most one matching version per contract or listing.
/// Correlated lookups keep the contract and listing keys in each probe.
pub const ACTIVE_CHAIN: &str = "
SELECT d.instrument_id,d.listing_id,spec.expiry_date,spec.strike,d.option_right,
       spec.lot_size,spec.multiplier,spec.quantity_freeze,spec.exercise_style,spec.settlement_method,
       spec.last_trade_at,terms.price_tick,terms.quantity_step,terms.quote_currency_id,
       terms.price_scale,terms.quantity_scale
FROM instrument.derivative_contract d
JOIN reference.segment segment ON segment.id=d.segment_id
JOIN reference.trading_calendar calendar ON calendar.id=segment.calendar_id
JOIN LATERAL (
    SELECT s.expiry_date,s.strike,s.lot_size,s.multiplier,s.quantity_freeze,s.exercise_style,
           s.settlement_method,s.last_trade_at
    FROM instrument.contract_specification s
    WHERE s.contract_id=d.instrument_id AND upper_inf(s.recorded_during)
        AND s.effective_during @> $2::timestamptz AND s.quantity_freeze IS NOT NULL
        AND ($3::date IS NULL OR s.expiry_date=$3)
    LIMIT 1
) spec ON true
JOIN LATERAL (
    SELECT t.price_tick,t.quantity_step,t.quote_currency_id,t.price_scale,t.quantity_scale
    FROM instrument.listing_terms t
    WHERE t.listing_id=d.listing_id AND upper_inf(t.recorded_during)
        AND t.effective_during @> $2::timestamptz
    LIMIT 1
) terms ON true
JOIN LATERAL (
    SELECT 1 FROM instrument.lifecycle state
    WHERE state.instrument_id=d.instrument_id AND state.listing_key=d.listing_id
      AND upper_inf(state.recorded_during) AND state.effective_during @> $2::timestamptz
      AND state.status='active'
    LIMIT 1
) active ON true
WHERE d.underlying_id=$1
  AND spec.expiry_date >= ($2 AT TIME ZONE calendar.timezone_name)::date
  AND (spec.last_trade_at IS NULL OR spec.last_trade_at >= $2)
  AND ($4::text IS NULL OR d.option_right=$4)
ORDER BY spec.expiry_date,spec.strike,d.option_right,d.instrument_id";

/// Bind contract UUID, effective instant and recorded instant.
pub const SPECIFICATION_AT: &str = "
SELECT quantity_freeze,lot_size,strike,expiry_date,last_trade_at,exercise_style,multiplier,
       settlement_method,settlement_currency_id
FROM instrument.contract_specification
WHERE contract_id=$1 AND effective_during @> $2::timestamptz AND recorded_during @> $3::timestamptz";

/// Bind underlying UUID, effective instant and recorded instant.
pub const EXPIRED_AT: &str = "
SELECT d.instrument_id,d.original_expiry_date,d.original_strike,spec.expiry_date,spec.strike,d.option_right
FROM instrument.derivative_contract d
JOIN LATERAL (
    SELECT 1 FROM instrument.lifecycle state
    WHERE state.instrument_id=d.instrument_id AND state.listing_key=d.listing_id
      AND state.effective_during @> $2::timestamptz AND state.recorded_during @> $3::timestamptz
      AND state.status='expired'
    LIMIT 1
) expired ON true
LEFT JOIN LATERAL (
    SELECT s.expiry_date,s.strike FROM instrument.contract_specification s
    WHERE s.contract_id=d.instrument_id AND s.effective_during @> $2::timestamptz
      AND s.recorded_during @> $3::timestamptz
    LIMIT 1
) spec ON true
WHERE d.underlying_id=$1
ORDER BY d.instrument_id";

/// Bind namespace UUID, segment UUID, identifier value, effective instant and recorded instant.
pub const IDENTIFIER_AT: &str = "
SELECT instrument_id, listing_id
FROM instrument.identifier_assignment
WHERE namespace_id=$1 AND scope_key=$2 AND value=$3
    AND effective_during @> $4::timestamptz AND recorded_during @> $5::timestamptz";

/// Bind benchmark UUID, effective instant and recorded instant.
pub const CONSTITUENTS_AT: &str = "
SELECT member_id,weight
FROM instrument.index_constituent
WHERE benchmark_id=$1 AND effective_during @> $2::timestamptz AND recorded_during @> $3::timestamptz
ORDER BY member_id";

/// Bind contract UUID, effective instant and recorded instant. Quoted price times
/// the returned numerator over denominator is the unit conversion for one lot.
/// The completeness flag covers specification fields only.
pub const LISTED_TERMS_AT: &str = "
SELECT d.instrument_id,p.product_key::text,p.economic_underlying_id,t.quotation_kind,
       t.trading_quantity * trade.scale_to_basis AS quote_units_numerator,
       t.quotation_quantity * quote.scale_to_basis AS quote_units_denominator,
       t.denomination_currency_id,l.quote_currency_id,s.settlement_currency_id,t.exercise_outcome,
       (s.last_trade_at IS NOT NULL AND s.quantity_freeze IS NOT NULL AND t.settlement_ref IS NOT NULL
        AND (d.kind<>'option' OR t.exercise_outcome IS NOT NULL)
        AND CASE s.settlement_method
            WHEN 'cash' THEN s.settlement_currency_id IS NOT NULL
            WHEN 'physical' THEN t.delivery_unit IS NOT NULL AND t.delivery_grade IS NOT NULL
                AND t.delivery_location IS NOT NULL AND t.quality_ref IS NOT NULL AND t.delivery_from IS NOT NULL
            ELSE t.exercise_outcome IS NOT DISTINCT FROM 'future_position'
        END) AS specification_complete
FROM instrument.derivative_contract d
JOIN instrument.derivative_product p ON p.id=d.product_id
JOIN instrument.listed_derivative_terms t ON t.contract_id=d.instrument_id
JOIN reference.measurement_unit trade ON trade.code=t.trading_unit
JOIN reference.measurement_unit quote ON quote.code=t.quotation_unit
JOIN instrument.contract_specification s ON s.contract_id=d.instrument_id
JOIN instrument.listing_terms l ON l.listing_id=d.listing_id
WHERE d.instrument_id=$1 AND t.effective_during @> $2::timestamptz AND t.recorded_during @> $3::timestamptz
  AND s.effective_during @> $2::timestamptz AND s.recorded_during @> $3::timestamptz
  AND l.effective_during @> $2::timestamptz AND l.recorded_during @> $3::timestamptz";
