-- A reviewed chart slice can qualify a narrower adjustment revision than the
-- private request span. Older captures keep their original admission metadata.
ALTER TABLE history_slice.provider_chart_binding
    ADD COLUMN qualification_basis text CHECK (qualification_basis IN ('adjusted-ex-dividends','as-reported')),
    ADD COLUMN qualification_revision text CHECK (length(qualification_revision) BETWEEN 1 AND 128
        AND qualification_revision !~ '[[:cntrl:]]'),
    ADD CHECK ((qualification_basis IS NULL)=(qualification_revision IS NULL));

CREATE OR REPLACE FUNCTION history_slice.check_provider_chart_binding() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF EXISTS (SELECT FROM history_slice.provider_history_projection p WHERE p.route_id=OLD.route_id
            AND p.review_evidence_id=OLD.review_evidence_id AND p.outcome='published') THEN
            RAISE EXCEPTION 'Withdraw a published chart series without deleting its basis';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' AND NEW IS DISTINCT FROM OLD AND EXISTS (
        SELECT FROM history_slice.provider_history_projection p WHERE p.route_id=OLD.route_id
            AND p.review_evidence_id=OLD.review_evidence_id AND p.outcome='published'
    ) THEN
        RAISE EXCEPTION 'Published chart basis is immutable';
    END IF;
    IF NOT EXISTS (
        SELECT FROM history_slice.provider_series s
        JOIN history_slice.eod_route r ON r.id=NEW.route_id
        LEFT JOIN history_slice.minute_route m ON m.route_id=r.id
        WHERE s.id=NEW.series_id AND s.frame=NEW.frame AND s.withdrawn_at IS NULL
          AND coalesce(NEW.qualification_basis,s.basis)<>'unspecified'
          AND coalesce(NEW.qualification_revision,s.basis_revision) IS NOT NULL
          AND (NEW.qualification_basis IS NULL OR s.basis IN ('unspecified',NEW.qualification_basis))
          AND (NEW.qualification_revision IS NULL OR s.basis_revision IS NULL
               OR s.basis_revision=NEW.qualification_revision)
          AND s.dataset_id=CASE WHEN NEW.frame='1m' THEN m.dataset_id ELSE r.dataset_id END
          AND s.instrument_key=r.exchange||'_EQ|'||r.isin AND s.valid_during @> r.valid_during
    ) THEN
        RAISE EXCEPTION 'Provider basis review does not match the canonical chart route';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER preserve_published_provider_chart_basis
BEFORE DELETE ON history_slice.provider_chart_binding FOR EACH ROW
EXECUTE FUNCTION history_slice.check_provider_chart_binding();

CREATE OR REPLACE FUNCTION history_slice.provider_chart_compatible(
    anchor_id uuid, anchor_frame text, candidate_id uuid, candidate_frame text, owner_scope text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT CASE WHEN a.series_id IS NULL AND b.series_id IS NULL THEN true
        WHEN sa.withdrawn_at IS NOT NULL OR sb.withdrawn_at IS NOT NULL THEN false
        ELSE coalesce(sa.scope_code=owner_scope AND sb.scope_code=owner_scope
            AND sa.instrument_key=sb.instrument_key
            AND coalesce(a.qualification_basis,sa.basis)=coalesce(b.qualification_basis,sb.basis)
            AND coalesce(a.qualification_revision,sa.basis_revision)=coalesce(b.qualification_revision,sb.basis_revision),false) END
    FROM (VALUES (anchor_id,candidate_id)) pair(anchor,candidate)
    LEFT JOIN history_slice.provider_chart_binding a ON a.route_id=pair.anchor AND a.frame=anchor_frame
    LEFT JOIN history_slice.provider_chart_binding b ON b.route_id=pair.candidate AND b.frame=candidate_frame
    LEFT JOIN history_slice.provider_series sa ON sa.id=a.series_id
    LEFT JOIN history_slice.provider_series sb ON sb.id=b.series_id;
$$;

CREATE OR REPLACE FUNCTION history_slice.provider_projection_slice(capture_window uuid, chart_route uuid, owner_scope text)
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
      AND coalesce(b.qualification_basis,s.basis)<>'unspecified'
      AND coalesce(b.qualification_revision,s.basis_revision) IS NOT NULL AND s.withdrawn_at IS NULL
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
