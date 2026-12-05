-- Keep provider minute history independent from daily history and live observations.
-- The reviewed cash route supplies the canonical listing, exchange and calendar.
CREATE TABLE history_slice.minute_route (
    route_id uuid PRIMARY KEY REFERENCES history_slice.eod_route,
    dataset_id uuid NOT NULL REFERENCES source.dataset
);

CREATE TABLE history_slice.minute_capture (
    route_id uuid NOT NULL REFERENCES history_slice.minute_route,
    first_date date NOT NULL,
    last_date date NOT NULL,
    response_id uuid NOT NULL REFERENCES source.artifact,
    request_id uuid NOT NULL REFERENCES source.artifact,
    observed_at timestamptz NOT NULL,
    rows_seen integer NOT NULL CHECK (rows_seen >= 0),
    rows_missing integer NOT NULL CHECK (rows_missing >= 0),
    PRIMARY KEY (route_id,first_date,last_date,response_id),
    CHECK (last_date-first_date BETWEEN 0 AND 6)
);
CREATE INDEX minute_capture_window ON history_slice.minute_capture(route_id,last_date DESC,observed_at DESC);

CREATE TABLE history_slice.minute_bar (
    route_id uuid NOT NULL REFERENCES history_slice.minute_route,
    start_at timestamptz NOT NULL,
    session_id uuid NOT NULL REFERENCES reference.trading_session,
    edition bigint GENERATED ALWAYS AS IDENTITY,
    predecessor bigint,
    open bigint NOT NULL,
    high bigint NOT NULL,
    low bigint NOT NULL,
    close bigint NOT NULL,
    volume bigint NOT NULL CHECK (volume >= 0),
    price_scale smallint NOT NULL CHECK (price_scale BETWEEN 0 AND 18),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    observed_at timestamptz NOT NULL,
    PRIMARY KEY (route_id,start_at,edition),
    CHECK (low > 0 AND low <= least(open,close) AND high >= greatest(open,close)),
    CHECK (predecessor IS NULL OR predecessor < edition)
);
SELECT public.create_hypertable('history_slice.minute_bar',public.by_range('start_at',INTERVAL '7 days'),
    create_default_indexes=>false);

CREATE FUNCTION history_slice.lock_upstox_minute_permissions(dataset uuid, scope text)
RETURNS uuid LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM 1 FROM ops.publication_head FOR SHARE;
    RETURN (SELECT (array_agg(id) FILTER (WHERE use_code='persist-raw'))[1] FROM (
        SELECT p.id,p.use_code FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
        JOIN source.provider v ON v.id=d.provider_id
        WHERE p.dataset_id=dataset AND p.scope_code=scope AND p.decision='allow'
          AND d.code='historical-minute-v3' AND v.code='upstox'
          AND p.effective_during @> clock_timestamp() AND upper_inf(p.recorded_during)
          AND p.use_code IN ('receive','process','persist-raw','retain')
        ORDER BY p.id FOR SHARE OF p
    ) granted HAVING count(*)=4);
END;
$$;
REVOKE ALL ON FUNCTION history_slice.lock_upstox_minute_permissions(uuid,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.lock_upstox_minute_permissions(uuid,text) TO parity_dev_data;
GRANT SELECT ON history_slice.minute_route,history_slice.minute_capture,history_slice.minute_bar TO parity_dev_data;
GRANT INSERT ON history_slice.minute_capture,history_slice.minute_bar TO parity_dev_data;
GRANT USAGE ON SEQUENCE history_slice.minute_bar_edition_seq TO parity_dev_data;
