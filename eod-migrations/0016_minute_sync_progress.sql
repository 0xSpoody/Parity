CREATE TABLE history_slice.minute_sync_progress (
    route_id uuid NOT NULL REFERENCES history_slice.minute_route,
    trading_date date NOT NULL,
    attempts integer NOT NULL DEFAULT 1 CHECK (attempts > 0),
    retry_after timestamptz NOT NULL,
    PRIMARY KEY (route_id,trading_date)
);
GRANT SELECT,INSERT,UPDATE ON history_slice.minute_sync_progress TO parity_dev_data;
