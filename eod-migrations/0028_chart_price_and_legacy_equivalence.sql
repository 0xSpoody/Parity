-- Chart precision records the exact display unit of reviewed adjusted prices.
-- It supplies no order tick or execution eligibility.
ALTER TABLE history_slice.provider_chart_binding
    ADD COLUMN chart_price_scale smallint CHECK (chart_price_scale BETWEEN 0 AND 18);

CREATE TABLE history_slice.provider_chart_legacy_equivalence (
    historical_route uuid NOT NULL,
    frame text NOT NULL,
    legacy_route uuid NOT NULL REFERENCES history_slice.eod_route,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    PRIMARY KEY (historical_route,frame,legacy_route),
    FOREIGN KEY (historical_route,frame) REFERENCES history_slice.provider_chart_binding,
    CHECK (historical_route<>legacy_route)
);

CREATE FUNCTION history_slice.provider_chart_scale(chart_route uuid, unit text)
RETURNS smallint LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT b.chart_price_scale FROM history_slice.provider_chart_binding b
    WHERE b.route_id=chart_route AND (unit IS NULL OR b.frame=unit)
    ORDER BY b.chart_price_scale DESC NULLS LAST LIMIT 1
$$;

CREATE FUNCTION history_slice.check_provider_chart_legacy_equivalence()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM history_slice.provider_chart_binding b
        JOIN history_slice.eod_route historical ON historical.id=b.route_id
        JOIN history_slice.eod_route legacy ON legacy.id=NEW.legacy_route
        LEFT JOIN history_slice.minute_route historical_minute ON historical_minute.route_id=historical.id
        LEFT JOIN history_slice.minute_route legacy_minute ON legacy_minute.route_id=legacy.id
        WHERE b.route_id=NEW.historical_route AND b.frame=NEW.frame
        AND historical.listing_id=legacy.listing_id AND historical.instrument_id=legacy.instrument_id
        AND historical.exchange=legacy.exchange AND historical.isin=legacy.isin
        AND (CASE WHEN NEW.frame='1m' THEN historical_minute.dataset_id=legacy_minute.dataset_id
                  ELSE historical.dataset_id=legacy.dataset_id END)
        AND upper(historical.valid_during)<=lower(legacy.valid_during)
        AND NOT EXISTS (SELECT FROM history_slice.provider_chart_binding x
                       WHERE x.route_id=legacy.id AND x.frame=NEW.frame)
    ) THEN RAISE EXCEPTION 'Historical and legacy chart routes do not identify the same source series'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_chart_legacy_equivalence BEFORE INSERT OR UPDATE
ON history_slice.provider_chart_legacy_equivalence FOR EACH ROW
EXECUTE FUNCTION history_slice.check_provider_chart_legacy_equivalence();

CREATE OR REPLACE FUNCTION history_slice.provider_chart_compatible(
    anchor_id uuid, anchor_frame text, candidate_id uuid, candidate_frame text, owner_scope text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT CASE
        WHEN a.series_id IS NULL AND b.series_id IS NULL THEN true
        WHEN sa.withdrawn_at IS NOT NULL OR sb.withdrawn_at IS NOT NULL THEN false
        WHEN a.series_id IS NULL OR b.series_id IS NULL THEN
            coalesce(sa.scope_code,sb.scope_code)=owner_scope AND anchor_frame=candidate_frame
            AND EXISTS (SELECT FROM history_slice.provider_chart_legacy_equivalence e
                WHERE e.historical_route=coalesce(a.route_id,b.route_id)
                AND e.legacy_route=CASE WHEN a.series_id IS NULL THEN anchor_id ELSE candidate_id END
                AND e.frame=anchor_frame)
        ELSE coalesce(sa.scope_code=owner_scope AND sb.scope_code=owner_scope
            AND sa.instrument_key=sb.instrument_key
            AND coalesce(a.qualification_basis,sa.basis)=coalesce(b.qualification_basis,sb.basis)
            AND coalesce(a.qualification_revision,sa.basis_revision)=coalesce(b.qualification_revision,sb.basis_revision),false)
        END
    FROM (VALUES (anchor_id,candidate_id)) pair(anchor,candidate)
    LEFT JOIN history_slice.provider_chart_binding a ON a.route_id=pair.anchor AND a.frame=anchor_frame
    LEFT JOIN history_slice.provider_chart_binding b ON b.route_id=pair.candidate AND b.frame=candidate_frame
    LEFT JOIN history_slice.provider_series sa ON sa.id=a.series_id
    LEFT JOIN history_slice.provider_series sb ON sb.id=b.series_id
$$;
REVOKE ALL ON FUNCTION history_slice.provider_chart_scale(uuid,text),
    history_slice.check_provider_chart_legacy_equivalence() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.provider_chart_scale(uuid,text) TO parity_dev_data;
