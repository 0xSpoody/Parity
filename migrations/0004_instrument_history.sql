CREATE TABLE instrument.listing_terms (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    listing_id uuid NOT NULL REFERENCES instrument.listing,
    quote_currency_id uuid NOT NULL REFERENCES reference.currency,
    settlement_convention_id uuid REFERENCES reference.settlement_convention,
    price_scale smallint NOT NULL CHECK (price_scale BETWEEN 0 AND 18),
    quantity_scale smallint NOT NULL CHECK (quantity_scale BETWEEN 0 AND 18),
    price_tick reference.exact_value NOT NULL CHECK (price_tick > 0 AND min_scale(price_tick) <= price_scale),
    quantity_step reference.exact_value NOT NULL CHECK (quantity_step > 0 AND min_scale(quantity_step) <= quantity_scale),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    EXCLUDE USING gist (listing_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.contract_specification (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    contract_id uuid NOT NULL,
    kind text NOT NULL,
    expiry_date date NOT NULL CHECK (isfinite(expiry_date)),
    last_trade_at timestamptz CHECK (isfinite(last_trade_at)),
    strike reference.exact_value,
    exercise_style reference.code,
    lot_size reference.exact_value NOT NULL CHECK (lot_size > 0),
    multiplier reference.exact_value NOT NULL CHECK (multiplier > 0),
    settlement_method text NOT NULL CHECK (settlement_method IN ('cash', 'physical', 'other')),
    settlement_currency_id uuid REFERENCES reference.currency,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    FOREIGN KEY (contract_id, kind) REFERENCES instrument.derivative_contract (instrument_id, kind),
    CHECK (CASE WHEN kind = 'option'
        THEN strike IS NOT NULL AND exercise_style IS NOT NULL
        ELSE num_nonnulls(strike, exercise_style) = 0 END),
    CHECK (settlement_method <> 'cash' OR settlement_currency_id IS NOT NULL),
    EXCLUDE USING gist (contract_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.index_constituent (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    benchmark_id uuid NOT NULL REFERENCES instrument.benchmark,
    member_id uuid NOT NULL REFERENCES instrument.instrument,
    weight reference.exact_value,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    CHECK (benchmark_id <> member_id),
    EXCLUDE USING gist (benchmark_id WITH =, member_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.classification_assignment (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    scheme_id uuid NOT NULL,
    node_code reference.code NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    FOREIGN KEY (scheme_id, node_code) REFERENCES reference.classification_node,
    EXCLUDE USING gist (instrument_id WITH =, scheme_id WITH =, node_code WITH =,
        effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.lifecycle (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    listing_id uuid,
    listing_key uuid GENERATED ALWAYS AS (coalesce(listing_id, '00000000-0000-0000-0000-000000000000')) STORED,
    status text NOT NULL CHECK (status IN ('planned', 'active', 'suspended', 'expired', 'delisted', 'retired')),
    reason text CHECK (btrim(reason) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    FOREIGN KEY (listing_id, instrument_id) REFERENCES instrument.listing (id, instrument_id),
    EXCLUDE USING gist (instrument_id WITH =, listing_key WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.identifier_namespace (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    authority_id uuid NOT NULL REFERENCES source.provider,
    code reference.code NOT NULL,
    scope_kind text NOT NULL CHECK (scope_kind IN ('global', 'venue', 'segment')),
    target_kind text NOT NULL CHECK (target_kind IN ('security', 'instrument', 'listing')),
    definition text NOT NULL CHECK (btrim(definition) <> ''),
    UNIQUE (authority_id, code),
    UNIQUE (id, scope_kind, target_kind)
);

CREATE TABLE instrument.identifier_assignment (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    namespace_id uuid NOT NULL,
    scope_kind text NOT NULL,
    target_kind text NOT NULL,
    scope_venue_id uuid REFERENCES reference.venue,
    scope_segment_id uuid,
    scope_key uuid GENERATED ALWAYS AS (
        coalesce(scope_segment_id, scope_venue_id, '00000000-0000-0000-0000-000000000000')
    ) STORED,
    value text COLLATE "C" NOT NULL CHECK (octet_length(value) BETWEEN 1 AND 255 AND btrim(value) = value),
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    security_id uuid GENERATED ALWAYS AS (CASE WHEN target_kind = 'security' THEN instrument_id END) STORED
        REFERENCES instrument.issued_security,
    listing_id uuid,
    listing_segment_id uuid,
    is_primary boolean NOT NULL DEFAULT false,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    FOREIGN KEY (namespace_id, scope_kind, target_kind)
        REFERENCES instrument.identifier_namespace (id, scope_kind, target_kind),
    FOREIGN KEY (scope_segment_id, scope_venue_id) REFERENCES reference.segment (id, venue_id),
    FOREIGN KEY (listing_id, instrument_id, listing_segment_id)
        REFERENCES instrument.listing (id, instrument_id, segment_id),
    FOREIGN KEY (listing_segment_id, scope_venue_id) REFERENCES reference.segment (id, venue_id),
    CHECK (CASE scope_kind
        WHEN 'global' THEN num_nonnulls(scope_venue_id, scope_segment_id) = 0
        WHEN 'venue' THEN scope_venue_id IS NOT NULL AND scope_segment_id IS NULL
        WHEN 'segment' THEN scope_venue_id IS NOT NULL AND scope_segment_id IS NOT NULL
        ELSE false END),
    CHECK (CASE WHEN target_kind = 'listing'
        THEN listing_id IS NOT NULL AND listing_segment_id IS NOT NULL
        ELSE num_nonnulls(listing_id, listing_segment_id) = 0 END),
    CHECK (listing_id IS NULL OR scope_segment_id IS NULL OR listing_segment_id = scope_segment_id),
    CHECK (NOT is_primary OR listing_id IS NOT NULL),
    EXCLUDE USING gist (namespace_id WITH =, scope_key WITH =, value WITH =,
        effective_during WITH &&, recorded_during WITH &&),
    EXCLUDE USING gist (namespace_id WITH =, listing_id WITH =, effective_during WITH &&, recorded_during WITH &&)
        WHERE (is_primary)
);

CREATE TABLE instrument.provider_availability (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    capability_id uuid NOT NULL REFERENCES source.provider_capability,
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    listing_id uuid,
    listing_key uuid GENERATED ALWAYS AS (coalesce(listing_id, '00000000-0000-0000-0000-000000000000')) STORED,
    status text NOT NULL CHECK (status IN ('available', 'unavailable', 'unknown')),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    FOREIGN KEY (listing_id, instrument_id) REFERENCES instrument.listing (id, instrument_id),
    EXCLUDE USING gist (capability_id WITH =, instrument_id WITH =, listing_key WITH =,
        effective_during WITH &&, recorded_during WITH &&)
);
