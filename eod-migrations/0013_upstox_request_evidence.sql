CREATE TABLE history_slice.upstox_daily_request_review (
    artifact_id uuid PRIMARY KEY REFERENCES source.artifact,
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    instrument_key text NOT NULL CHECK (instrument_key ~ '^(NSE_EQ|BSE_EQ)[|][A-Z0-9]{12}$'),
    from_date date NOT NULL CHECK (isfinite(from_date)),
    through_date date NOT NULL CHECK (isfinite(through_date) AND from_date<=through_date),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    reviewed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reviewed_by name NOT NULL DEFAULT session_user
);

GRANT SELECT ON history_slice.upstox_daily_request_review TO parity_dev_data;
