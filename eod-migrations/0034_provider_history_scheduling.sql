CREATE TABLE history_slice.provider_projection_lease (
    window_id uuid NOT NULL REFERENCES history_slice.provider_history_capture,
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    token uuid NOT NULL,
    available_at timestamptz NOT NULL,
    PRIMARY KEY (window_id,route_id)
);

CREATE OR REPLACE FUNCTION history_slice.claim_due_provider_history(requested integer)
RETURNS TABLE (window_id uuid, lease_token uuid, series_id uuid, instrument_key text, frame text,
               first_date date, last_date date, attempt integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE candidate uuid;
DECLARE taken integer;
DECLARE remaining integer := requested;
DECLARE contributing uuid[] := ARRAY[]::uuid[];
BEGIN
    IF requested IS NULL OR requested NOT BETWEEN 1 AND 4 THEN RAISE EXCEPTION 'Invalid acquisition bound'; END IF;
    FOR candidate IN
        SELECT rank.series_id FROM (
            SELECT oldest.*,row_number() OVER (PARTITION BY oldest.instrument_key ORDER BY oldest.due,oldest.series_id) AS turn
            FROM (
                SELECT w.series_id,s.instrument_key,min(w.retry_at) AS due
                FROM history_slice.provider_history_window w
                JOIN history_slice.provider_series s ON s.id=w.series_id AND s.withdrawn_at IS NULL
                WHERE (w.status IN ('queued','retry') AND w.retry_at<=statement_timestamp())
                   OR (w.status='running' AND w.lease_until<=statement_timestamp())
                GROUP BY w.series_id,s.instrument_key
            ) oldest
        ) rank ORDER BY rank.turn,rank.due,rank.series_id
    LOOP
        IF history_slice.provider_series_permission(candidate) IS NOT NULL THEN
            RETURN QUERY SELECT * FROM history_slice.claim_provider_history(candidate,1);
            GET DIAGNOSTICS taken=ROW_COUNT;
            IF taken>0 THEN
                remaining := remaining-1;
                contributing := array_append(contributing,candidate);
            END IF;
            IF remaining=0 THEN RETURN; END IF;
        END IF;
    END LOOP;
    FOREACH candidate IN ARRAY contributing LOOP
        RETURN QUERY SELECT * FROM history_slice.claim_provider_history(candidate,remaining);
        GET DIAGNOSTICS taken=ROW_COUNT;
        remaining := remaining-taken;
        EXIT WHEN remaining=0;
    END LOOP;
END $$;

CREATE FUNCTION history_slice.claim_provider_projections(owner_scope text, requested integer)
RETURNS TABLE (window_id uuid, route_id uuid, instrument_id uuid, token uuid)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    WITH pending AS MATERIALIZED (
        SELECT p.window_id,p.route_id,p.ordinality
        FROM history_slice.pending_provider_projections(owner_scope,requested) WITH ORDINALITY p
    ), claimed AS (
        INSERT INTO history_slice.provider_projection_lease AS l(window_id,route_id,token,available_at)
        SELECT p.window_id,p.route_id,gen_random_uuid(),clock_timestamp()+interval '5 minutes'
        FROM pending p ORDER BY p.window_id,p.route_id
        ON CONFLICT (window_id,route_id) DO UPDATE SET token=excluded.token,available_at=excluded.available_at
            WHERE l.available_at<=statement_timestamp()
        RETURNING l.window_id,l.route_id,l.token
    ) SELECT c.window_id,c.route_id,r.instrument_id,c.token FROM claimed c
      JOIN pending p USING(window_id,route_id)
      JOIN history_slice.eod_route r ON r.id=c.route_id ORDER BY p.ordinality;
$$;

CREATE FUNCTION history_slice.finish_provider_projection_lease(capture_window uuid,chart_route uuid,
    claim_token uuid,retry boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF retry THEN
        UPDATE history_slice.provider_projection_lease l SET available_at=clock_timestamp()+interval '30 seconds'
        WHERE l.window_id=capture_window AND l.route_id=chart_route AND l.token=claim_token;
    ELSE
        DELETE FROM history_slice.provider_projection_lease l
        WHERE l.window_id=capture_window AND l.route_id=chart_route AND l.token=claim_token;
    END IF;
END $$;

REVOKE ALL ON FUNCTION history_slice.claim_provider_projections(text,integer),
    history_slice.finish_provider_projection_lease(uuid,uuid,uuid,boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.claim_provider_projections(text,integer),
    history_slice.finish_provider_projection_lease(uuid,uuid,uuid,boolean) TO parity_dev_data;

-- Only durable changes that can make work available emit hints. An empty
-- payload keeps private data out of the channel. PostgreSQL coalesces these
-- hints within the transaction and delivers them only after commit.
CREATE FUNCTION history_slice.notify_provider_history_ready() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    PERFORM pg_notify('parity_provider_history_ready','');
    RETURN NULL;
END;
$$;

CREATE TRIGGER notify_provider_window_enrolled AFTER INSERT ON history_slice.provider_history_window
    FOR EACH ROW EXECUTE FUNCTION history_slice.notify_provider_history_ready();

CREATE TRIGGER notify_provider_window_captured AFTER UPDATE OF status ON history_slice.provider_history_window
    FOR EACH ROW WHEN (NEW.status='captured' AND OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION history_slice.notify_provider_history_ready();

CREATE TRIGGER notify_provider_chart_review AFTER INSERT OR UPDATE ON history_slice.provider_chart_binding
    FOR EACH STATEMENT EXECUTE FUNCTION history_slice.notify_provider_history_ready();

REVOKE ALL ON FUNCTION history_slice.notify_provider_history_ready() FROM PUBLIC;
