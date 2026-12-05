-- Stage the newest missing request windows for an independently reviewed
-- series. Existing captured, queued and waiting receipts keep their place.
CREATE FUNCTION history_slice.enqueue_recent_provider_history(series uuid, candidates jsonb, max_windows integer,
    generation integer) RETURNS TABLE (window_id uuid, first_date date, last_date date)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE candidate record;
BEGIN
    IF max_windows IS NULL OR max_windows NOT BETWEEN 1 AND 12 OR candidates IS NULL OR
       jsonb_array_length(candidates) NOT BETWEEN 1 AND 120 THEN
        RAISE EXCEPTION 'Invalid progressive provider plan bound' USING ERRCODE='22023';
    END IF;
    IF history_slice.provider_series_permission(series) IS NULL THEN
        RAISE EXCEPTION 'Provider series or acquisition rights unavailable' USING ERRCODE='42501';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(series::text,4812307));
    FOR candidate IN
        SELECT DISTINCT r.first_day,r.last_day
        FROM jsonb_to_recordset(candidates) r(first_day date,last_day date)
        WHERE NOT EXISTS (SELECT FROM history_slice.provider_history_window w WHERE w.series_id=series
            AND w.first_date=r.first_day AND w.last_date=r.last_day AND w.edition=generation)
        ORDER BY r.last_day DESC,r.first_day DESC LIMIT max_windows
    LOOP
        window_id := history_slice.enqueue_provider_history(series,candidate.first_day,candidate.last_day,generation);
        first_date := candidate.first_day;
        last_date := candidate.last_day;
        RETURN NEXT;
    END LOOP;
END $$;

REVOKE ALL ON FUNCTION history_slice.enqueue_recent_provider_history(uuid,jsonb,integer,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.enqueue_recent_provider_history(uuid,jsonb,integer,integer) TO parity_dev_data;
