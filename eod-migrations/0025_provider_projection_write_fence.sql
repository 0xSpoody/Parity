-- A legacy writer may still be running during rollout. Once a route has a
-- typed basis for this frame, ordinary source artifacts cannot enter it.
CREATE FUNCTION history_slice.guard_provider_projection_observation()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE bound_series uuid;
DECLARE trading_day date;
BEGIN
    SELECT b.series_id INTO bound_series FROM history_slice.provider_chart_binding b
    WHERE b.route_id=NEW.route_id AND b.frame=TG_ARGV[0];
    IF NOT FOUND THEN RETURN NEW; END IF;

    IF TG_ARGV[0]='1m' THEN
        trading_day := (NEW.start_at AT TIME ZONE 'Asia/Kolkata')::date;
    ELSE
        trading_day := NEW.trading_date;
    END IF;
    IF NOT EXISTS (
        SELECT FROM source.evidence evidence
        JOIN history_slice.provider_history_capture c ON c.artifact_id=evidence.artifact_id
        JOIN history_slice.provider_history_window w ON w.id=c.window_id AND w.series_id=c.series_id
        JOIN history_slice.provider_series s ON s.id=c.series_id
        JOIN source.dataset_permission p ON p.id=NEW.permission_id AND p.dataset_id=s.dataset_id
            AND p.scope_code=s.scope_code AND p.use_code='persist-raw' AND p.decision='allow'
            AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp()
        WHERE evidence.id=NEW.evidence_id AND c.series_id=bound_series AND w.status='captured'
            AND trading_day BETWEEN w.first_date AND w.last_date
            AND s.valid_during @> trading_day AND s.withdrawn_at IS NULL
    ) THEN
        RAISE EXCEPTION 'Chart basis requires observations from the bound provider series' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION history_slice.guard_provider_projection_observation() FROM PUBLIC;
CREATE TRIGGER provider_projection_daily_basis BEFORE INSERT ON history_slice.eod_bar
FOR EACH ROW EXECUTE FUNCTION history_slice.guard_provider_projection_observation('1d');
CREATE TRIGGER provider_projection_minute_basis BEFORE INSERT ON history_slice.minute_bar
FOR EACH ROW EXECUTE FUNCTION history_slice.guard_provider_projection_observation('1m');
