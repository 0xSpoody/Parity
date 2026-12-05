CREATE TABLE history_slice.upstox_request_quota (
    singleton boolean PRIMARY KEY CHECK (singleton),
    admitted timestamptz[] NOT NULL DEFAULT '{}',
    historical timestamptz[] NOT NULL DEFAULT '{}',
    blocked_until timestamptz NOT NULL DEFAULT '-infinity'
);
INSERT INTO history_slice.upstox_request_quota(singleton) VALUES (true);

-- Reserve one attempted request or return its wait in milliseconds. All
-- gateway and history workers for the isolated owner share these windows.
-- Keep capacity for session recovery even while dated history is catching up.
CREATE FUNCTION history_slice.reserve_upstox_request(background boolean, cooldown_seconds integer)
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
    quota history_slice.upstox_request_quota%ROWTYPE;
    at_time timestamptz;
    next_time timestamptz;
    oldest timestamptz;
    rule record;
BEGIN
    IF background IS NULL OR cooldown_seconds IS NULL OR cooldown_seconds NOT BETWEEN 0 AND 86400 THEN
        RAISE EXCEPTION 'Invalid Upstox quota operation';
    END IF;
    SELECT * INTO STRICT quota FROM history_slice.upstox_request_quota WHERE singleton FOR UPDATE;
    at_time := clock_timestamp();
    IF cooldown_seconds > 0 THEN
        UPDATE history_slice.upstox_request_quota
        SET blocked_until=greatest(blocked_until,at_time+make_interval(secs=>cooldown_seconds)) WHERE singleton;
        RETURN 0;
    END IF;
    next_time := greatest(at_time,quota.blocked_until);
    FOR rule IN SELECT * FROM (VALUES
        (false,interval '1 second',50),(false,interval '1 minute',500),(false,interval '30 minutes',2000),
        (true,interval '1 second',20),(true,interval '1 minute',300),(true,interval '30 minutes',1400)
    ) AS limits(history_only,span,allowed) WHERE NOT history_only OR background LOOP
        SELECT event_at INTO oldest FROM unnest(CASE WHEN rule.history_only THEN quota.historical ELSE quota.admitted END) event_at
         WHERE event_at > at_time-rule.span ORDER BY event_at DESC OFFSET rule.allowed-1 LIMIT 1;
        IF FOUND THEN next_time := greatest(next_time,oldest+rule.span); END IF;
    END LOOP;
    IF next_time > at_time THEN
        RETURN ceil(extract(epoch FROM next_time-at_time)*1000)::bigint;
    END IF;
    UPDATE history_slice.upstox_request_quota
      SET admitted=ARRAY(SELECT a FROM unnest(quota.admitted) a WHERE a>at_time-interval '30 minutes') || at_time,
          historical=ARRAY(SELECT a FROM unnest(quota.historical) a WHERE a>at_time-interval '30 minutes')
              || CASE WHEN background THEN ARRAY[at_time] ELSE '{}'::timestamptz[] END
      WHERE singleton;
    RETURN 0;
END $$;
REVOKE ALL ON FUNCTION history_slice.reserve_upstox_request(boolean,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.reserve_upstox_request(boolean,integer) TO parity_dev_data;

CREATE TABLE history_slice.upstox_daily_retry (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    trading_date date NOT NULL,
    retry_after timestamptz NOT NULL,
    PRIMARY KEY (route_id,trading_date)
);
GRANT SELECT,INSERT,UPDATE ON history_slice.upstox_daily_retry TO parity_dev_data;
