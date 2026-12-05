CREATE TABLE history_slice.upstox_benchmark_route (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL REFERENCES instrument.benchmark,
    calendar_id uuid NOT NULL REFERENCES reference.trading_calendar,
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    mapping_id uuid NOT NULL REFERENCES instrument.identifier_assignment,
    price_scale smallint NOT NULL CHECK (price_scale BETWEEN 0 AND 18),
    valid_during daterange NOT NULL CHECK (NOT isempty(valid_during) AND NOT lower_inf(valid_during) AND NOT upper_inf(valid_during)),
    EXCLUDE USING gist (instrument_id WITH =, dataset_id WITH =, valid_during WITH &&)
);

CREATE TABLE history_slice.upstox_benchmark_daily (
    route_id uuid NOT NULL REFERENCES history_slice.upstox_benchmark_route,
    trading_date date NOT NULL,
    open reference.exact_value NOT NULL,
    high reference.exact_value NOT NULL,
    low reference.exact_value NOT NULL,
    close reference.exact_value NOT NULL,
    source_volume bigint CHECK (source_volume > 0),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    PRIMARY KEY (route_id,trading_date),
    CHECK (low > 0 AND low <= least(open,close) AND high >= greatest(open,close))
);

SELECT public.create_hypertable('history_slice.upstox_benchmark_daily',
    public.by_range('trading_date',INTERVAL '90 days'),create_default_indexes=>false);
GRANT SELECT ON history_slice.upstox_benchmark_route,history_slice.upstox_benchmark_daily TO parity_dev_data;
GRANT INSERT ON history_slice.upstox_benchmark_daily TO parity_dev_data;
