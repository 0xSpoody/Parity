-- Later restatement captures stay private until explicitly qualified.
CREATE OR REPLACE FUNCTION history_slice.pending_provider_projections(owner_scope text, requested integer)
RETURNS TABLE (window_id uuid,route_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT w.id,b.route_id
    FROM history_slice.provider_chart_binding b
    JOIN history_slice.provider_series s ON s.id=b.series_id AND s.scope_code=owner_scope AND s.withdrawn_at IS NULL
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=s.scope_code
    JOIN history_slice.eod_route r ON r.id=b.route_id
    JOIN history_slice.provider_history_window w ON w.series_id=b.series_id AND w.status='captured'
        AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
    JOIN history_slice.provider_history_capture c ON c.window_id=w.id
    LEFT JOIN history_slice.provider_chart_observation o ON o.route_id=r.id
    WHERE (o.route_id IS NULL OR o.capture_during @> c.observed_at)
      AND NOT EXISTS(SELECT FROM history_slice.provider_history_projection p
        WHERE p.window_id=w.id AND p.route_id=b.route_id AND p.review_evidence_id=b.review_evidence_id)
      AND 2=(SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id
        AND p.scope_code=s.scope_code AND p.use_code IN ('query-raw','display') AND p.decision='allow'
        AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp())
    ORDER BY w.first_date,w.id,b.route_id
    LIMIT least(greatest(coalesce(requested,0),0),16)
$$;
