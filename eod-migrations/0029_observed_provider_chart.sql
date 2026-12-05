-- Private chart association is not a historical identifier assignment. The reference
-- route supplies the canonical line; the bounded capture cohort supplies its own basis.
CREATE TABLE history_slice.provider_chart_observation (
    route_id uuid PRIMARY KEY REFERENCES history_slice.eod_route,
    reference_route uuid NOT NULL REFERENCES history_slice.eod_route,
    capture_during tstzrange NOT NULL CHECK (NOT isempty(capture_during)
        AND NOT lower_inf(capture_during) AND NOT upper_inf(capture_during)
        AND isfinite(lower(capture_during)) AND isfinite(upper(capture_during))),
    CHECK (route_id<>reference_route)
);

CREATE FUNCTION history_slice.provider_observed_route(chart_route uuid, broker_key text,
    first_date date, last_date date, observed_at timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS (
        SELECT FROM history_slice.provider_chart_observation o
        JOIN history_slice.eod_route r ON r.id=o.route_id
        JOIN history_slice.eod_route a ON a.id=o.reference_route AND a.listing_id=r.listing_id
            AND a.instrument_id=r.instrument_id AND a.isin=r.isin AND a.exchange=r.exchange
            AND a.dataset_id=r.dataset_id
        JOIN source.dataset s ON s.id=r.dataset_id
        JOIN instrument.listing l ON l.id=r.listing_id
        JOIN reference.segment seg ON seg.id=l.segment_id
        JOIN reference.trading_calendar cal ON cal.id=seg.calendar_id
        WHERE o.route_id=chart_route AND r.exchange||'_EQ|'||r.isin=broker_key
          AND r.valid_during @> daterange(first_date,last_date,'[]')
          AND o.capture_during @> observed_at
          AND NOT instrument.identity_quarantined(r.instrument_id)
          AND NOT instrument.listing_identity_superseded(r.listing_id)
          AND EXISTS (SELECT FROM instrument.identifier_assignment m
              JOIN instrument.identifier_namespace n ON n.id=m.namespace_id
              WHERE n.authority_id=s.provider_id AND n.reviewed_purpose='market-data'
                AND m.value=broker_key AND m.listing_id=r.listing_id AND m.instrument_id=r.instrument_id
                AND m.scope_segment_id=seg.id AND upper_inf(m.recorded_during)
                AND m.effective_during @> observed_at)
          AND NOT EXISTS (SELECT FROM instrument.identifier_assignment m
              JOIN instrument.identifier_namespace n ON n.id=m.namespace_id
              WHERE n.authority_id=s.provider_id AND n.reviewed_purpose='market-data'
                AND m.value=broker_key AND upper_inf(m.recorded_during)
                AND (m.listing_id,m.instrument_id) IS DISTINCT FROM (r.listing_id,r.instrument_id)
                AND m.effective_during && tstzrange(first_date::timestamp AT TIME ZONE cal.timezone_name,
                    (last_date+1)::timestamp AT TIME ZONE cal.timezone_name,'[)'))
          AND NOT EXISTS (SELECT FROM instrument.lifecycle lifecycle
              WHERE lifecycle.instrument_id=r.instrument_id
                AND (lifecycle.listing_id=r.listing_id OR lifecycle.listing_id IS NULL)
                AND upper_inf(lifecycle.recorded_during)
                AND lifecycle.status IN ('planned','expired','delisted','retired')
                AND lifecycle.effective_during && tstzrange(first_date::timestamp AT TIME ZONE cal.timezone_name,
                    (last_date+1)::timestamp AT TIME ZONE cal.timezone_name,'[)'))
    );
$$;

-- Route enrollment is administrative. A live correction or withdrawal still fences
-- reads and writes. New observations outside this cohort require a new comparison.
CREATE FUNCTION history_slice.keep_provider_chart_observation() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT FROM history_slice.provider_history_projection p
               WHERE p.route_id=OLD.route_id AND p.outcome='published') THEN
        RAISE EXCEPTION 'Published provider chart cohort is immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER keep_provider_chart_observation BEFORE UPDATE OR DELETE
ON history_slice.provider_chart_observation FOR EACH ROW
EXECUTE FUNCTION history_slice.keep_provider_chart_observation();

REVOKE ALL ON history_slice.provider_chart_observation FROM PUBLIC;
REVOKE ALL ON FUNCTION history_slice.provider_observed_route(uuid,text,date,date,timestamptz),
    history_slice.keep_provider_chart_observation() FROM PUBLIC;
GRANT SELECT ON history_slice.provider_chart_observation TO parity_dev_data;
GRANT EXECUTE ON FUNCTION history_slice.provider_observed_route(uuid,text,date,date,timestamptz) TO parity_dev_data;

CREATE FUNCTION history_slice.provider_chart_identity_current(chart_route uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT NOT EXISTS (
        SELECT FROM history_slice.provider_chart_observation o
        JOIN history_slice.eod_route r ON r.id=o.route_id
        WHERE o.route_id=chart_route AND NOT history_slice.provider_observed_route(r.id,
            r.exchange||'_EQ|'||r.isin,lower(r.valid_during),upper(r.valid_during)-1,
            upper(o.capture_during)-interval '1 microsecond')
    );
$$;
REVOKE ALL ON FUNCTION history_slice.provider_chart_identity_current(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION history_slice.provider_chart_compatible(
    anchor_id uuid, anchor_frame text, candidate_id uuid, candidate_frame text, owner_scope text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT CASE
        WHEN NOT history_slice.provider_chart_identity_current(anchor_id)
          OR NOT history_slice.provider_chart_identity_current(candidate_id) THEN false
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
