-- Read-only owner diagnostic for evidence that remains outside canonical charts.
CREATE FUNCTION history_slice.audit_provider_history(owner_scope text, broker_key text)
RETURNS TABLE (window_id uuid, series uuid, frame text, basis text, first_date date, last_date date,
    requested timestamptz, observed timestamptz, digest bytea, bytes bigint, rows integer,
    reviewed_dates bigint, mapped_dates bigint, terms_dates bigint, published_rows bigint)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    RETURN QUERY
    SELECT w.id,s.id,s.frame,s.basis,w.first_date,w.last_date,c.requested_at,c.observed_at,h.sha256,h.byte_size,c.rows,
        refs.cal,refs.mapping,refs.terms,
        (SELECT coalesce(sum(p.source_rows),0) FROM history_slice.provider_history_projection p
         WHERE p.window_id=w.id AND p.outcome='published')
    FROM history_slice.provider_series s
    JOIN local_workspace.account a ON a.singleton AND a.scope_code=s.scope_code
    JOIN source.dataset dataset ON dataset.id=s.dataset_id
    JOIN history_slice.provider_history_window w ON w.series_id=s.id AND w.status='captured'
    JOIN history_slice.provider_history_capture c ON c.window_id=w.id
    JOIN source.artifact h ON h.id=c.artifact_id AND h.dataset_id=s.dataset_id
    LEFT JOIN LATERAL (
        SELECT (array_agg(candidate.listing_id))[1] AS listing_id,(array_agg(candidate.segment_id))[1] AS segment_id,
            (array_agg(candidate.calendar_id))[1] AS calendar_id,min(candidate.timezone_name) AS timezone_name
        FROM (SELECT DISTINCT r.listing_id,l.segment_id,seg.calendar_id,cal.timezone_name
        FROM history_slice.eod_route r JOIN instrument.listing l ON l.id=r.listing_id
        JOIN reference.segment seg ON seg.id=l.segment_id
        JOIN reference.trading_calendar cal ON cal.id=seg.calendar_id
        JOIN source.dataset d ON d.id=r.dataset_id AND d.provider_id=dataset.provider_id
        WHERE r.exchange||'_EQ|'||r.isin=s.instrument_key AND NOT instrument.identity_quarantined(r.instrument_id)
        LIMIT 2) candidate HAVING count(*)=1
    ) l ON true
    CROSS JOIN LATERAL (
        SELECT count(*) FILTER (WHERE EXISTS (
                   SELECT FROM reference.trading_day d WHERE d.calendar_id=l.calendar_id
                   AND d.trading_date=days.day::date AND upper_inf(d.recorded_during))) AS cal,
               count(*) FILTER (WHERE EXISTS (
                   SELECT FROM instrument.identifier_assignment i
                   JOIN instrument.identifier_namespace n ON n.id=i.namespace_id
                   WHERE i.listing_id=l.listing_id AND i.scope_segment_id=l.segment_id
                   AND i.value=s.instrument_key AND n.authority_id=dataset.provider_id
                   AND n.reviewed_purpose='market-data' AND upper_inf(i.recorded_during)
                   AND i.effective_during @> (days.day AT TIME ZONE l.timezone_name))) AS mapping,
               count(*) FILTER (WHERE EXISTS (
                   SELECT FROM instrument.listing_terms t WHERE t.listing_id=l.listing_id
                   AND upper_inf(t.recorded_during) AND t.effective_during @> (days.day AT TIME ZONE l.timezone_name))) AS terms
        FROM generate_series(w.first_date::timestamp,w.last_date::timestamp,interval '1 day') days(day)
    ) refs
    WHERE s.scope_code=owner_scope AND s.instrument_key=broker_key AND s.withdrawn_at IS NULL
      AND 2=(SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id
          AND p.scope_code=s.scope_code AND p.use_code IN ('retain','process') AND p.decision='allow'
          AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp())
    ORDER BY s.frame,w.first_date,w.id;
END $$;
REVOKE ALL ON FUNCTION history_slice.audit_provider_history(text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.audit_provider_history(text,text) TO parity_dev_data;
