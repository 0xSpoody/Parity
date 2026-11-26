CREATE SCHEMA instrument;

CREATE TABLE instrument.issuer (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    entity_key reference.code NOT NULL UNIQUE,
    legal_name text NOT NULL CHECK (btrim(legal_name) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence
);

CREATE TABLE instrument.instrument (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    kind text NOT NULL CHECK (kind IN (
        'equity', 'fixed_income', 'fund_unit', 'trust_unit',
        'benchmark', 'future', 'option', 'commodity', 'currency_pair'
    )),
    display_name text NOT NULL CHECK (btrim(display_name) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    security_detail uuid GENERATED ALWAYS AS (
        CASE WHEN kind IN ('equity', 'fixed_income', 'fund_unit', 'trust_unit') THEN id END
    ) STORED,
    benchmark_detail uuid GENERATED ALWAYS AS (CASE WHEN kind = 'benchmark' THEN id END) STORED,
    derivative_detail uuid GENERATED ALWAYS AS (CASE WHEN kind IN ('future', 'option') THEN id END) STORED,
    reference_detail uuid GENERATED ALWAYS AS (CASE WHEN kind IN ('commodity', 'currency_pair') THEN id END) STORED,
    UNIQUE (id, kind)
);

CREATE TABLE instrument.fund_scheme (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    manager_id uuid NOT NULL REFERENCES instrument.issuer,
    scheme_key reference.code NOT NULL,
    name text NOT NULL CHECK (btrim(name) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    UNIQUE (manager_id, scheme_key)
);

CREATE TABLE instrument.issued_security (
    instrument_id uuid PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('equity', 'fixed_income', 'fund_unit', 'trust_unit')),
    issuer_id uuid NOT NULL REFERENCES instrument.issuer,
    issue_key reference.code NOT NULL,
    denomination_currency_id uuid REFERENCES reference.currency,
    scheme_id uuid REFERENCES instrument.fund_scheme,
    plan_code reference.code,
    option_code reference.code,
    unit_class_code reference.code,
    debt_form reference.code,
    maturity_date date CHECK (isfinite(maturity_date)),
    coupon_kind text CHECK (coupon_kind IN ('fixed', 'floating', 'zero', 'other')),
    fixed_coupon_rate reference.exact_value,
    trust_kind reference.code,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (instrument_id, kind) REFERENCES instrument.instrument (id, kind),
    UNIQUE (issuer_id, issue_key),
    UNIQUE (scheme_id, plan_code, option_code, unit_class_code),
    CHECK (CASE WHEN kind = 'fund_unit'
        THEN scheme_id IS NOT NULL AND plan_code IS NOT NULL AND option_code IS NOT NULL AND unit_class_code IS NOT NULL
        ELSE num_nonnulls(scheme_id, plan_code, option_code, unit_class_code) = 0 END),
    CHECK (CASE WHEN kind = 'fixed_income'
        THEN debt_form IS NOT NULL AND coupon_kind IS NOT NULL AND denomination_currency_id IS NOT NULL
             AND ((coupon_kind = 'fixed') = (fixed_coupon_rate IS NOT NULL))
        ELSE num_nonnulls(debt_form, maturity_date, coupon_kind, fixed_coupon_rate) = 0 END),
    CHECK ((kind = 'trust_unit') = (trust_kind IS NOT NULL))
);

CREATE TABLE instrument.benchmark (
    instrument_id uuid PRIMARY KEY,
    kind text GENERATED ALWAYS AS ('benchmark') STORED,
    administrator_id uuid NOT NULL REFERENCES instrument.issuer,
    benchmark_key reference.code NOT NULL,
    methodology_ref text CHECK (btrim(methodology_ref) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (instrument_id, kind) REFERENCES instrument.instrument (id, kind),
    UNIQUE (administrator_id, benchmark_key)
);

CREATE TABLE instrument.reference_asset (
    instrument_id uuid PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('commodity', 'currency_pair')),
    commodity_code reference.code UNIQUE,
    commodity_unit reference.code,
    base_currency_id uuid REFERENCES reference.currency,
    quote_currency_id uuid REFERENCES reference.currency,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (instrument_id, kind) REFERENCES instrument.instrument (id, kind),
    UNIQUE (base_currency_id, quote_currency_id),
    CHECK (CASE WHEN kind = 'commodity'
        THEN commodity_code IS NOT NULL AND commodity_unit IS NOT NULL
             AND num_nonnulls(base_currency_id, quote_currency_id) = 0
        ELSE base_currency_id IS NOT NULL AND quote_currency_id IS NOT NULL
             AND base_currency_id <> quote_currency_id
             AND num_nonnulls(commodity_code, commodity_unit) = 0 END)
);

CREATE TABLE instrument.listing (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid() CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    instrument_id uuid NOT NULL,
    instrument_kind text NOT NULL,
    segment_id uuid NOT NULL REFERENCES reference.segment,
    line_key reference.code NOT NULL DEFAULT 'primary',
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    derivative_instrument_id uuid GENERATED ALWAYS AS (
        CASE WHEN instrument_kind IN ('future', 'option') THEN instrument_id END
    ) STORED,
    FOREIGN KEY (instrument_id, instrument_kind) REFERENCES instrument.instrument (id, kind),
    UNIQUE (instrument_id, segment_id, line_key),
    UNIQUE (id, instrument_id),
    UNIQUE (id, instrument_id, segment_id)
);

CREATE TABLE instrument.derivative_contract (
    instrument_id uuid PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('future', 'option')),
    listing_id uuid NOT NULL,
    segment_id uuid NOT NULL,
    underlying_id uuid NOT NULL,
    underlying_kind text NOT NULL,
    original_expiry_date date NOT NULL CHECK (isfinite(original_expiry_date)),
    option_right text CHECK (option_right IN ('call', 'put')),
    original_strike reference.exact_value,
    series_key reference.code NOT NULL DEFAULT 'standard',
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (instrument_id, kind) REFERENCES instrument.instrument (id, kind),
    FOREIGN KEY (listing_id, instrument_id, segment_id) REFERENCES instrument.listing (id, instrument_id, segment_id),
    FOREIGN KEY (underlying_id, underlying_kind) REFERENCES instrument.instrument (id, kind),
    UNIQUE (instrument_id, kind),
    UNIQUE (instrument_id, listing_id),
    UNIQUE NULLS NOT DISTINCT (
        segment_id, underlying_id, kind, original_expiry_date, option_right, original_strike, series_key
    ),
    CHECK (underlying_id <> instrument_id),
    CHECK (underlying_kind IN ('equity', 'benchmark', 'fixed_income', 'commodity', 'currency_pair')
        OR (kind = 'option' AND underlying_kind = 'future')),
    CHECK (CASE WHEN kind = 'option'
        THEN option_right IS NOT NULL AND original_strike IS NOT NULL
        ELSE num_nonnulls(option_right, original_strike) = 0 END)
);

-- The parent requires exactly its own subtype at commit. The child tables enforce the reverse direction.
ALTER TABLE instrument.instrument
    ADD FOREIGN KEY (security_detail) REFERENCES instrument.issued_security DEFERRABLE INITIALLY DEFERRED,
    ADD FOREIGN KEY (benchmark_detail) REFERENCES instrument.benchmark DEFERRABLE INITIALLY DEFERRED,
    ADD FOREIGN KEY (derivative_detail) REFERENCES instrument.derivative_contract DEFERRABLE INITIALLY DEFERRED,
    ADD FOREIGN KEY (reference_detail) REFERENCES instrument.reference_asset DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE instrument.listing
    ADD FOREIGN KEY (derivative_instrument_id, id) REFERENCES instrument.derivative_contract (instrument_id, listing_id)
    DEFERRABLE INITIALLY DEFERRED;
