-- Keep a prepared observed route out of the active charts until the complete
-- bounded capture cohort has an outcome for each relevant window.
ALTER TABLE history_slice.provider_chart_observation ADD COLUMN released_at timestamptz;

CREATE OR REPLACE FUNCTION history_slice.keep_provider_chart_observation() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.released_at IS NULL AND NEW.released_at IS NOT NULL
       AND (NEW.route_id, NEW.reference_route, NEW.capture_during)
           IS NOT DISTINCT FROM (OLD.route_id, OLD.reference_route, OLD.capture_during) THEN
        RETURN NEW;
    END IF;
    IF EXISTS (SELECT FROM history_slice.provider_history_projection p
               WHERE p.route_id=OLD.route_id AND p.outcome='published') THEN
        RAISE EXCEPTION 'Published provider chart cohort is immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION history_slice.release_provider_chart(chart_route uuid) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog AS $$
DECLARE released timestamptz;
BEGIN
    SELECT o.released_at INTO STRICT released FROM history_slice.provider_chart_observation o
    WHERE o.route_id=chart_route FOR UPDATE;
    IF released IS NOT NULL THEN RETURN false; END IF;
    IF NOT EXISTS (SELECT FROM history_slice.provider_history_projection p
        WHERE p.route_id=chart_route AND p.outcome='published') OR EXISTS (
        SELECT FROM history_slice.provider_chart_observation o
        JOIN history_slice.eod_route r ON r.id=o.route_id
        JOIN history_slice.provider_chart_binding b ON b.route_id=r.id
        JOIN history_slice.provider_history_window w ON w.series_id=b.series_id AND w.status='captured'
          AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
        JOIN history_slice.provider_history_capture c ON c.window_id=w.id AND o.capture_during @> c.observed_at
        WHERE o.route_id=chart_route AND NOT EXISTS (
            SELECT FROM history_slice.provider_history_projection p WHERE p.window_id=w.id
                AND p.route_id=r.id AND p.review_evidence_id=b.review_evidence_id)
    ) THEN RAISE EXCEPTION 'Provider chart cohort has no published data or still has unprocessed windows'; END IF;
    UPDATE history_slice.provider_chart_observation SET released_at=clock_timestamp() WHERE route_id=chart_route;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION history_slice.provider_chart_identity_current(chart_route uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT NOT EXISTS (
        SELECT FROM history_slice.provider_chart_observation o
        JOIN history_slice.eod_route r ON r.id=o.route_id
        WHERE o.route_id=chart_route AND (o.released_at IS NULL OR NOT history_slice.provider_observed_route(r.id,
            r.exchange||'_EQ|'||r.isin,lower(r.valid_during),upper(r.valid_during)-1,
            upper(o.capture_during)-interval '1 microsecond'))
    );
$$;

REVOKE ALL ON FUNCTION history_slice.release_provider_chart(uuid) FROM PUBLIC;
