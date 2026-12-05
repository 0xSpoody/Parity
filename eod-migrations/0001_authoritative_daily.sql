-- Authorized end-of-day inputs share the historical database and canonical catalogue.
-- Keep previously shipped capture migrations and their synthetic replay contracts intact.
CREATE EXTENSION IF NOT EXISTS timescaledb VERSION '2.32.1' SCHEMA public;
CREATE SCHEMA IF NOT EXISTS history_slice;
REVOKE ALL ON SCHEMA history_slice FROM PUBLIC;

CREATE TABLE history_slice.eod_route (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    listing_id uuid NOT NULL,
    instrument_id uuid NOT NULL,
    isin text NOT NULL,
    exchange text NOT NULL CHECK (exchange IN ('NSE','BSE')),
    symbol text COLLATE "C" NOT NULL CHECK (symbol ~ '^[A-Z0-9&._-]{1,64}$'),
    series reference.code NOT NULL,
    valid_during daterange NOT NULL CHECK (NOT isempty(valid_during) AND NOT lower_inf(valid_during)),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (listing_id,instrument_id) REFERENCES instrument.listing (id,instrument_id),
    FOREIGN KEY (isin,instrument_id) REFERENCES instrument.isin_identity (isin,instrument_id),
    EXCLUDE USING gist (dataset_id WITH =, listing_id WITH =, valid_during WITH &&),
    EXCLUDE USING gist (dataset_id WITH =, exchange WITH =, symbol WITH =, series WITH =, valid_during WITH &&)
);

CREATE TABLE history_slice.eod_bar (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    trading_date date NOT NULL,
    edition bigint GENERATED ALWAYS AS IDENTITY,
    predecessor bigint,
    open reference.exact_value NOT NULL,
    high reference.exact_value NOT NULL,
    low reference.exact_value NOT NULL,
    close reference.exact_value NOT NULL,
    volume bigint NOT NULL CHECK (volume >= 0),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (route_id,trading_date,edition),
    CHECK (low > 0 AND low <= least(open,close) AND high >= greatest(open,close))
);

SELECT public.create_hypertable('history_slice.eod_bar',public.by_range('trading_date',INTERVAL '90 days'),
    create_default_indexes=>false);

CREATE TABLE history_slice.eod_receipt (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    trading_date date NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    edition bigint NOT NULL,
    PRIMARY KEY (route_id,trading_date,evidence_id),
    FOREIGN KEY (route_id,trading_date,edition) REFERENCES history_slice.eod_bar
);

-- A negative coverage result is for the exact route and date. It expires without
-- rewriting history, since an exchange file can arrive late or be corrected.
CREATE TABLE history_slice.eod_checked (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    trading_date date NOT NULL,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (route_id,trading_date)
);

CREATE TABLE history_slice.eod_research (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    kind text NOT NULL CHECK (kind IN ('adjusted-close','delivery','corporate-action','symbol-history')),
    trading_date date NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    edition bigint GENERATED ALWAYS AS IDENTITY,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object' AND octet_length(payload::text)<=16384),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (route_id,kind,trading_date,ordinal,edition)
);

GRANT USAGE ON SCHEMA history_slice,source,reference,instrument TO parity_dev_data;
GRANT SELECT ON history_slice.eod_route, history_slice.eod_bar, history_slice.eod_receipt, history_slice.eod_checked,
    history_slice.eod_research, source.provider, source.dataset, source.dataset_permission,
    source.artifact, source.evidence, instrument.isin_identity TO parity_dev_data;
GRANT INSERT ON history_slice.eod_bar,history_slice.eod_receipt,history_slice.eod_research,source.artifact,source.evidence TO parity_dev_data;
GRANT INSERT, UPDATE ON history_slice.eod_checked TO parity_dev_data;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA history_slice TO parity_dev_data;
