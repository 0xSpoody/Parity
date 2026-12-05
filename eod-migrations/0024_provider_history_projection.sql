-- Capture remains independent. Only a compatible, reviewed chart binding
-- can select a slice for promotion into the existing primary history tables.
CREATE TABLE history_slice.provider_history_projection (
    window_id uuid NOT NULL REFERENCES history_slice.provider_history_capture,
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    review_evidence_id uuid NOT NULL REFERENCES source.evidence,
    first_date date NOT NULL,
    last_date date NOT NULL CHECK (last_date>=first_date),
    outcome text NOT NULL CHECK (outcome IN ('published','empty','quarantined')),
    reason reference.code,
    source_rows integer NOT NULL CHECK (source_rows>=0),
    inserted_rows integer NOT NULL CHECK (inserted_rows BETWEEN 0 AND source_rows),
    missing_minutes integer NOT NULL CHECK (missing_minutes>=0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(window_id,route_id,review_evidence_id),
    CHECK ((outcome='quarantined') = (reason IS NOT NULL)),
    CHECK (outcome='published' OR inserted_rows=0)
);

CREATE FUNCTION history_slice.provider_projection_slice(capture_window uuid, chart_route uuid, owner_scope text)
RETURNS TABLE (window_id uuid, route_id uuid, series_id uuid, artifact_id uuid, review_evidence_id uuid,
    instrument_key text, frame text, capture_first date, capture_last date, first_date date, last_date date,
    requested_at timestamptz, observed_at timestamptz, digest bytea, byte_size bigint, rows integer,
    permission_id uuid)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE found_slice record;
DECLARE write_permission uuid;
BEGIN
    SELECT w.id AS window_key,r.id AS route_key,s.id AS series_key,c.artifact_id AS response_key,
        b.review_evidence_id AS review_key,s.instrument_key AS broker_key,s.frame AS unit,
        w.first_date AS requested_first,w.last_date AS requested_last,
        greatest(w.first_date,lower(r.valid_during)) AS slice_first,
        least(w.last_date,upper(r.valid_during)-1) AS slice_last,
        c.requested_at AS requested,c.observed_at AS observed,a.sha256 AS hash,
        a.byte_size AS bytes,c.rows AS records,s.dataset_id AS dataset_key
    INTO found_slice
    FROM history_slice.provider_history_capture c
    JOIN history_slice.provider_history_window w ON w.id=c.window_id AND w.series_id=c.series_id
    JOIN history_slice.provider_series s ON s.id=c.series_id
    JOIN history_slice.provider_chart_binding b ON b.route_id=chart_route AND b.series_id=s.id AND b.frame=s.frame
    JOIN history_slice.eod_route r ON r.id=b.route_id
    LEFT JOIN history_slice.minute_route m ON m.route_id=r.id
    JOIN source.artifact a ON a.id=c.artifact_id AND a.dataset_id=s.dataset_id
    JOIN instrument.listing l ON l.id=r.listing_id AND l.instrument_id=r.instrument_id
    JOIN instrument.active_investment i ON i.id=l.instrument_id
    JOIN source.evidence listing_proof ON listing_proof.id=l.evidence_id
    JOIN source.artifact listing_artifact ON listing_artifact.id=listing_proof.artifact_id
    WHERE w.id=capture_window AND w.status='captured' AND s.scope_code=owner_scope
      AND a.format_version='upstox-provider-envelope' AND a.captured_at=c.observed_at
      AND s.basis<>'unspecified' AND s.basis_revision IS NOT NULL AND s.withdrawn_at IS NULL
      AND s.instrument_key=r.exchange||'_EQ|'||r.isin
      AND s.valid_during @> r.valid_during AND s.valid_during @> daterange(w.first_date,w.last_date,'[]')
      AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
      AND NOT instrument.identity_quarantined(r.instrument_id)
      AND s.dataset_id=CASE WHEN s.frame='1m' THEN m.dataset_id ELSE r.dataset_id END
      AND EXISTS(SELECT FROM source.dataset_permission p WHERE p.dataset_id=listing_artifact.dataset_id
          AND p.scope_code=owner_scope AND p.use_code='display' AND p.decision='allow'
          AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp() FOR SHARE OF p)
    FOR SHARE OF b,r;

    IF NOT FOUND THEN RETURN; END IF;
    write_permission := history_slice.provider_series_permission(found_slice.series_key);
    IF write_permission IS NULL OR 2<>(SELECT count(*) FROM (
        SELECT p.id FROM source.dataset_permission p WHERE p.dataset_id=found_slice.dataset_key
            AND p.scope_code=owner_scope AND p.use_code IN ('query-raw','display') AND p.decision='allow'
            AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp()
        ORDER BY p.id FOR SHARE OF p
    ) rights) THEN RETURN; END IF;

    RETURN QUERY SELECT found_slice.window_key,found_slice.route_key,found_slice.series_key,
        found_slice.response_key,found_slice.review_key,found_slice.broker_key,found_slice.unit,
        found_slice.requested_first,found_slice.requested_last,found_slice.slice_first,found_slice.slice_last,
        found_slice.requested,found_slice.observed,found_slice.hash,found_slice.bytes,found_slice.records,
        write_permission;
END $$;

CREATE FUNCTION history_slice.pending_provider_projections(owner_scope text, requested integer)
RETURNS TABLE (window_id uuid,route_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT w.id,b.route_id
    FROM history_slice.provider_chart_binding b
    JOIN history_slice.provider_series s ON s.id=b.series_id AND s.scope_code=owner_scope AND s.withdrawn_at IS NULL
    JOIN local_workspace.account o ON o.singleton AND o.scope_code=s.scope_code
    JOIN history_slice.eod_route r ON r.id=b.route_id
    JOIN history_slice.provider_history_window w ON w.series_id=b.series_id AND w.status='captured'
        AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
    WHERE NOT EXISTS(SELECT FROM history_slice.provider_history_projection p
        WHERE p.window_id=w.id AND p.route_id=b.route_id AND p.review_evidence_id=b.review_evidence_id)
      AND 2=(SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id
        AND p.scope_code=s.scope_code AND p.use_code IN ('query-raw','display') AND p.decision='allow'
        AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp())
    ORDER BY w.first_date,w.id,b.route_id
    LIMIT least(greatest(coalesce(requested,0),0),16)
$$;

REVOKE ALL ON FUNCTION history_slice.provider_projection_slice(uuid,uuid,text),
    history_slice.pending_provider_projections(text,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.provider_projection_slice(uuid,uuid,text),
    history_slice.pending_provider_projections(text,integer) TO parity_dev_data;
GRANT SELECT,INSERT ON history_slice.provider_history_projection TO parity_dev_data;
