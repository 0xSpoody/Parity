CREATE FUNCTION history_slice.reviewed_auction_archive(route uuid, first_day date, last_day date)
RETURNS TABLE (open_at timestamptz, close_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT lower(s.session_during),upper(s.session_during)
    FROM history_slice.minute_route m JOIN history_slice.eod_route r ON r.id=m.route_id
    JOIN instrument.listing l ON l.id=r.listing_id
    JOIN reference.segment seg ON seg.id=l.segment_id
    JOIN reference.trading_day d ON d.calendar_id=seg.calendar_id AND upper_inf(d.recorded_during)
    JOIN reference.trading_session s ON s.day_id=d.id AND s.session_code='closing-auction'
    JOIN reference.listing_session_eligibility e ON e.listing_id=l.id AND e.session_code=s.session_code
        AND e.effective_during @> d.trading_date AND upper_inf(e.recorded_during) AND e.eligible
    JOIN reference.session_feed_treatment f ON f.dataset_id=m.dataset_id AND f.segment_id=seg.id
        AND f.session_code=s.session_code AND f.effective_during @> d.trading_date
        AND upper_inf(f.recorded_during) AND f.archive_contains_separate_session
    WHERE m.route_id=route AND r.valid_during @> d.trading_date
        AND d.trading_date BETWEEN first_day AND last_day
        AND NOT EXISTS (SELECT FROM reference.trading_session competing
            WHERE competing.day_id=d.id AND competing.session_code='regular'
              AND competing.session_during && s.session_during)
    ORDER BY lower(s.session_during);
$$;
REVOKE ALL ON FUNCTION history_slice.reviewed_auction_archive(uuid,date,date) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.reviewed_auction_archive(uuid,date,date) TO parity_dev_data;
