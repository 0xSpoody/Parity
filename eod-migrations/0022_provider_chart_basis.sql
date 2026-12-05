-- Reviewers can bind individual published routes to an explicit provider series.
-- Untyped routes remain the legacy cohort during shadow qualification.
CREATE TABLE history_slice.provider_chart_binding (
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    frame text NOT NULL CHECK (frame IN ('1m','1d')),
    series_id uuid NOT NULL REFERENCES history_slice.provider_series,
    review_evidence_id uuid NOT NULL REFERENCES source.evidence,
    PRIMARY KEY (route_id,frame)
);

CREATE FUNCTION history_slice.check_provider_chart_binding() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM history_slice.provider_series s
        JOIN history_slice.eod_route r ON r.id=NEW.route_id
        LEFT JOIN history_slice.minute_route m ON m.route_id=r.id
        WHERE s.id=NEW.series_id AND s.frame=NEW.frame AND s.withdrawn_at IS NULL
          AND s.basis<>'unspecified' AND s.basis_revision IS NOT NULL
          AND s.dataset_id=CASE WHEN NEW.frame='1m' THEN m.dataset_id ELSE r.dataset_id END
          AND s.instrument_key=r.exchange||'_EQ|'||r.isin AND s.valid_during @> r.valid_during
    ) THEN
        RAISE EXCEPTION 'Provider basis review does not match the canonical chart route';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER provider_chart_binding_review
BEFORE INSERT OR UPDATE ON history_slice.provider_chart_binding FOR EACH ROW
EXECUTE FUNCTION history_slice.check_provider_chart_binding();

CREATE FUNCTION history_slice.provider_chart_compatible(
    anchor_id uuid, anchor_frame text, candidate_id uuid, candidate_frame text, owner_scope text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT CASE WHEN a.series_id IS NULL AND b.series_id IS NULL THEN true
        WHEN sa.withdrawn_at IS NOT NULL OR sb.withdrawn_at IS NOT NULL THEN false
        ELSE coalesce(sa.scope_code=owner_scope AND sb.scope_code=owner_scope
            AND sa.instrument_key=sb.instrument_key
            AND sa.basis=sb.basis AND sa.basis_revision=sb.basis_revision,false) END
    FROM (VALUES (anchor_id,candidate_id)) pair(anchor,candidate)
    LEFT JOIN history_slice.provider_chart_binding a ON a.route_id=pair.anchor AND a.frame=anchor_frame
    LEFT JOIN history_slice.provider_chart_binding b ON b.route_id=pair.candidate AND b.frame=candidate_frame
    LEFT JOIN history_slice.provider_series sa ON sa.id=a.series_id
    LEFT JOIN history_slice.provider_series sb ON sb.id=b.series_id;
$$;

REVOKE ALL ON FUNCTION history_slice.check_provider_chart_binding(),
    history_slice.provider_chart_compatible(uuid,text,uuid,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.provider_chart_compatible(uuid,text,uuid,text,text) TO parity_dev_data;
