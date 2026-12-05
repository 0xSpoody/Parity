-- Bounded private Market search over canonical, source-entitled facts.
CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;

CREATE INDEX local_market_instrument_name_trgm_idx
    ON instrument.instrument USING gin (upper(display_name) public.gin_trgm_ops);

CREATE INDEX local_market_listing_symbol_trgm_idx
    ON instrument.identifier_assignment USING gin (upper(value) public.gin_trgm_ops)
    WHERE standard='symbol_series' AND is_primary AND upper_inf(recorded_during);

