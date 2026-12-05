-- A reviewed source event opens a private recapture of the affected provider
-- series. The local request editions carry no claim about provider revisions.
CREATE TABLE history_slice.provider_history_restatement (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    scope_code reference.code NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    event_kind text NOT NULL CHECK (event_kind IN ('split','bonus','demerger','provider-correction')),
    effective_date date NOT NULL CHECK (isfinite(effective_date)),
    reviewed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(instrument_id,scope_code,evidence_id)
);

ALTER TABLE history_slice.provider_history_window ADD COLUMN restatement_id uuid
    REFERENCES history_slice.provider_history_restatement;

CREATE INDEX provider_history_restatement_windows ON history_slice.provider_history_window(restatement_id)
    WHERE restatement_id IS NOT NULL;

CREATE TABLE history_slice.provider_restatement_comparison (
    window_id uuid PRIMARY KEY REFERENCES history_slice.provider_history_capture,
    baseline uuid NOT NULL REFERENCES history_slice.provider_history_capture,
    unchanged integer NOT NULL CHECK (unchanged>=0),
    changed integer NOT NULL CHECK (changed>=0),
    baseline_only integer NOT NULL CHECK (baseline_only>=0),
    candidate_only integer NOT NULL CHECK (candidate_only>=0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (window_id<>baseline)
);

CREATE FUNCTION history_slice.pending_restatement_comparisons(owner_scope text, requested integer)
RETURNS TABLE (baseline uuid, candidate uuid, instrument_key text)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT old.window_id,new.id,s.instrument_key FROM history_slice.provider_history_window new
    JOIN history_slice.provider_history_restatement event ON event.id=new.restatement_id AND event.scope_code=owner_scope
    JOIN history_slice.provider_series s ON s.id=new.series_id AND s.scope_code=event.scope_code
    JOIN history_slice.provider_history_capture observed ON observed.window_id=new.id
    JOIN LATERAL (
        SELECT p.window_id FROM history_slice.provider_history_projection p
        JOIN history_slice.eod_route r ON r.id=p.route_id AND r.instrument_id=event.instrument_id
        JOIN history_slice.provider_history_window w ON w.id=p.window_id AND w.series_id=new.series_id
          AND w.first_date=new.first_date AND w.last_date=new.last_date AND w.restatement_id IS NULL
        JOIN history_slice.provider_history_capture c ON c.window_id=w.id AND c.observed_at<observed.observed_at
        WHERE p.outcome IN ('published','empty') AND p.first_date<=event.effective_date
        ORDER BY p.recorded_at,p.window_id LIMIT 1
    ) old ON true
    WHERE new.status='captured' AND s.withdrawn_at IS NULL
      AND NOT EXISTS (SELECT FROM history_slice.provider_restatement_comparison done WHERE done.window_id=new.id)
      AND EXISTS (SELECT FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id AND p.scope_code=event.scope_code
        AND p.use_code='query-raw' AND p.decision='allow' AND upper_inf(p.recorded_during)
        AND p.effective_during @> statement_timestamp())
    ORDER BY new.queued_at,new.id LIMIT least(greatest(requested,0),16)
$$;

CREATE FUNCTION history_slice.record_restatement_comparison(owner_scope text, candidate uuid, baseline uuid,
    unchanged integer, changed integer, baseline_only integer, candidate_only integer) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM history_slice.provider_history_window n
        JOIN history_slice.provider_history_capture c ON c.window_id=n.id
        JOIN history_slice.provider_history_window b ON b.id=baseline AND b.series_id=n.series_id
            AND b.first_date=n.first_date AND b.last_date=n.last_date AND b.restatement_id IS NULL
        JOIN history_slice.provider_history_capture a ON a.window_id=b.id AND a.observed_at<c.observed_at
        JOIN history_slice.provider_history_restatement event ON event.id=n.restatement_id AND event.scope_code=owner_scope
        JOIN history_slice.provider_series s ON s.id=n.series_id AND s.scope_code=event.scope_code AND s.withdrawn_at IS NULL
        JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=event.scope_code
        WHERE n.id=candidate AND n.status='captured' AND a.rows=(unchanged::bigint+changed+baseline_only)
          AND c.rows=(unchanged::bigint+changed+candidate_only)
          AND 3=(SELECT count(*) FROM (
            SELECT p.id FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id AND p.scope_code=event.scope_code
              AND p.use_code IN ('process','retain','query-raw') AND p.decision='allow' AND upper_inf(p.recorded_during)
              AND p.effective_during @> clock_timestamp() ORDER BY p.id FOR SHARE OF p
          ) rights)
          AND EXISTS (SELECT FROM history_slice.provider_history_projection q JOIN history_slice.eod_route r ON r.id=q.route_id
            WHERE q.window_id=b.id AND r.instrument_id=event.instrument_id AND q.outcome IN ('published','empty')
              AND q.first_date<=event.effective_date)
        FOR SHARE OF s,owner
    ) THEN RETURN false; END IF;
    INSERT INTO history_slice.provider_restatement_comparison
        (window_id,baseline,unchanged,changed,baseline_only,candidate_only)
    VALUES (candidate,baseline,unchanged,changed,baseline_only,candidate_only)
    ON CONFLICT (window_id) DO NOTHING;
    RETURN true;
END $$;

CREATE FUNCTION history_slice.provider_comparison_capture(owner_scope text, broker_key text, captures uuid[])
RETURNS TABLE (window_id uuid, series uuid, frame text, basis text, first_date date, last_date date,
    requested timestamptz, observed timestamptz, digest bytea, bytes bigint, rows integer)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT w.id,s.id,s.frame,s.basis,w.first_date,w.last_date,c.requested_at,c.observed_at,a.sha256,a.byte_size,c.rows
    FROM history_slice.provider_history_window w
    JOIN history_slice.provider_history_capture c ON c.window_id=w.id
    JOIN history_slice.provider_series s ON s.id=w.series_id AND s.scope_code=owner_scope AND s.instrument_key=broker_key
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=s.scope_code
    JOIN source.artifact a ON a.id=c.artifact_id AND a.dataset_id=s.dataset_id
    WHERE cardinality(captures) BETWEEN 1 AND 2 AND w.id=ANY(captures) AND w.status='captured' AND s.withdrawn_at IS NULL
      AND 3=(SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id
          AND p.scope_code=s.scope_code AND p.use_code IN ('retain','process','query-raw') AND p.decision='allow'
          AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp())
$$;

REVOKE ALL ON TABLE history_slice.provider_restatement_comparison FROM PUBLIC;
REVOKE ALL ON FUNCTION history_slice.pending_restatement_comparisons(text,integer),
    history_slice.record_restatement_comparison(text,uuid,uuid,integer,integer,integer,integer),
    history_slice.provider_comparison_capture(text,text,uuid[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.pending_restatement_comparisons(text,integer),
    history_slice.record_restatement_comparison(text,uuid,uuid,integer,integer,integer,integer),
    history_slice.provider_comparison_capture(text,text,uuid[]) TO parity_dev_data;

-- Existing publishers, including pre-upgrade executables, must be unable to
-- consume restatement windows through the ordinary append-only projection.
ALTER FUNCTION history_slice.provider_projection_slice(uuid,uuid,text)
    RENAME TO append_provider_projection_slice;
REVOKE ALL ON FUNCTION history_slice.append_provider_projection_slice(uuid,uuid,text) FROM parity_dev_data;

CREATE FUNCTION history_slice.provider_projection_slice(capture_window uuid, chart_route uuid, owner_scope text)
RETURNS TABLE (window_id uuid, route_id uuid, series_id uuid, artifact_id uuid, review_evidence_id uuid,
    instrument_key text, frame text, capture_first date, capture_last date, first_date date, last_date date,
    requested_at timestamptz, observed_at timestamptz, digest bytea, byte_size bigint, rows integer,
    permission_id uuid)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT FROM history_slice.provider_history_window w WHERE w.id=capture_window
        AND w.restatement_id IS NULL) THEN
        RETURN QUERY SELECT * FROM history_slice.append_provider_projection_slice(capture_window,chart_route,owner_scope);
    END IF;
END $$;

REVOKE ALL ON FUNCTION history_slice.provider_projection_slice(uuid,uuid,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.provider_projection_slice(uuid,uuid,text) TO parity_dev_data;

CREATE OR REPLACE FUNCTION history_slice.guard_provider_projection_observation() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE bound_series uuid;
DECLARE trading_day date;
BEGIN
    SELECT b.series_id INTO bound_series FROM history_slice.provider_chart_binding b
    WHERE b.route_id=NEW.route_id AND b.frame=TG_ARGV[0];
    IF NOT FOUND THEN
        IF EXISTS (SELECT FROM source.evidence e
            JOIN history_slice.provider_history_capture c ON c.artifact_id=e.artifact_id
            JOIN history_slice.provider_history_window w ON w.id=c.window_id AND w.restatement_id IS NOT NULL
            WHERE e.id=NEW.evidence_id) THEN
            RAISE EXCEPTION 'Private restatement capture requires separate chart generation approval' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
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
            AND w.restatement_id IS NULL AND trading_day BETWEEN w.first_date AND w.last_date
            AND s.valid_during @> trading_day AND s.withdrawn_at IS NULL
    ) THEN
        RAISE EXCEPTION 'Chart basis requires append observations from the bound provider series' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION history_slice.stage_provider_restatement(subject uuid, owner_scope text, effective_date date,
    event_kind text, event_evidence uuid) RETURNS uuid
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog AS $$
DECLARE
    review uuid;
    prior history_slice.provider_history_restatement;
    request record;
    enrolled integer := 0;
    attempt integer;
    window_key uuid;
    authorized_series uuid;
BEGIN
    IF NOT coalesce(isfinite(effective_date),false)
        OR effective_date>(clock_timestamp() AT TIME ZONE 'Asia/Kolkata')::date
        OR NOT EXISTS (SELECT FROM local_workspace.account WHERE singleton AND scope_code=owner_scope)
        OR NOT EXISTS (SELECT FROM instrument.active_investment WHERE id=subject)
        OR instrument.identity_quarantined(subject) THEN
        RAISE EXCEPTION 'Restatement subject, scope or effective date unavailable' USING ERRCODE='23514';
    END IF;

    IF 2<>(SELECT count(*) FROM (
        SELECT p.id FROM source.evidence e
        JOIN source.artifact a ON a.id=e.artifact_id AND a.captured_at<=statement_timestamp()
        JOIN source.dataset_permission p ON p.dataset_id=a.dataset_id AND p.scope_code=owner_scope
        WHERE e.id=event_evidence AND p.decision='allow' AND p.use_code IN ('process','retain')
          AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp()
        ORDER BY p.id FOR SHARE OF p
    ) rights) THEN
        RAISE EXCEPTION 'Restatement evidence or review rights unavailable' USING ERRCODE='42501';
    END IF;

    INSERT INTO history_slice.provider_history_restatement AS review_event
        (instrument_id,scope_code,evidence_id,event_kind,effective_date)
    VALUES (subject,owner_scope,event_evidence,event_kind,effective_date)
    ON CONFLICT (instrument_id,scope_code,evidence_id) DO NOTHING RETURNING review_event.id INTO review;
    IF review IS NULL THEN
        SELECT r.* INTO STRICT prior FROM history_slice.provider_history_restatement r
        WHERE r.instrument_id=subject AND r.scope_code=owner_scope AND r.evidence_id=event_evidence;
        IF (prior.event_kind,prior.effective_date) IS DISTINCT FROM (event_kind,effective_date) THEN
            RAISE EXCEPTION 'Restatement evidence already has a different review' USING ERRCODE='23514';
        END IF;
        RETURN prior.id;
    END IF;

    FOR request IN
        SELECT DISTINCT w.series_id,w.first_date,w.last_date
        FROM history_slice.eod_route r
        JOIN history_slice.provider_chart_binding b ON b.route_id=r.id
        JOIN history_slice.provider_series s ON s.id=b.series_id AND s.scope_code=owner_scope
        JOIN history_slice.provider_history_projection p ON p.route_id=r.id
            AND p.review_evidence_id=b.review_evidence_id AND p.outcome IN ('published','empty')
        JOIN history_slice.provider_history_window w ON w.id=p.window_id AND w.series_id=s.id
        WHERE r.instrument_id=subject AND p.first_date<=effective_date
          AND w.restatement_id IS NULL AND NOT instrument.listing_identity_superseded(r.listing_id)
        ORDER BY w.series_id,w.first_date,w.last_date
    LOOP
        IF authorized_series IS DISTINCT FROM request.series_id THEN
            IF history_slice.provider_series_permission(request.series_id) IS NULL THEN
                RAISE EXCEPTION 'Restatement series rights unavailable' USING ERRCODE='42501';
            END IF;
            authorized_series := request.series_id;
        END IF;
        -- The unique window key arbitrates concurrent acquisitions. A plan
        -- never repurposes another job or a durable receipt.
        FOR attempt IN 1..4 LOOP
            INSERT INTO history_slice.provider_history_window(series_id,first_date,last_date,edition,restatement_id)
            SELECT request.series_id,request.first_date,request.last_date,coalesce(max(w.edition),0)+1,review
            FROM history_slice.provider_history_window w WHERE w.series_id=request.series_id
                AND w.first_date=request.first_date AND w.last_date=request.last_date
            ON CONFLICT (series_id,first_date,last_date,edition) DO NOTHING RETURNING id INTO window_key;
            EXIT WHEN window_key IS NOT NULL;
        END LOOP;
        IF window_key IS NULL THEN
            RAISE EXCEPTION 'Concurrent provider editions changed the replacement plan' USING ERRCODE='40001';
        END IF;
        enrolled := enrolled+1;
    END LOOP;
    IF enrolled=0 THEN
        RAISE EXCEPTION 'Restatement has no previously published provider windows' USING ERRCODE='23514';
    END IF;
    RETURN review;
END $$;

REVOKE ALL ON TABLE history_slice.provider_history_restatement FROM PUBLIC;
REVOKE ALL ON FUNCTION history_slice.stage_provider_restatement(uuid,text,date,text,uuid) FROM PUBLIC;

-- Refresh the ordinary candidate filter with the restatement exclusion.
CREATE OR REPLACE FUNCTION history_slice.pending_provider_projections(owner_scope text, requested integer)
RETURNS TABLE (window_id uuid,route_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT candidate.window_id,candidate.route_id FROM (
        SELECT w.id AS window_id,b.route_id,w.first_date,
            row_number() OVER (PARTITION BY r.instrument_id ORDER BY w.first_date,w.id,b.route_id) AS turn
        FROM history_slice.provider_chart_binding b
        JOIN history_slice.provider_series s ON s.id=b.series_id AND s.scope_code=owner_scope AND s.withdrawn_at IS NULL
        JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=s.scope_code
        JOIN history_slice.eod_route r ON r.id=b.route_id
        JOIN history_slice.provider_history_window w ON w.series_id=b.series_id AND w.status='captured'
            AND w.restatement_id IS NULL AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
        JOIN history_slice.provider_history_capture c ON c.window_id=w.id
        LEFT JOIN history_slice.provider_chart_observation o ON o.route_id=r.id
        WHERE (o.route_id IS NULL OR o.capture_during @> c.observed_at)
          AND NOT EXISTS(SELECT FROM history_slice.provider_history_projection p
            WHERE p.window_id=w.id AND p.route_id=b.route_id AND p.review_evidence_id=b.review_evidence_id)
          AND NOT EXISTS(SELECT FROM history_slice.provider_projection_lease l
            WHERE l.window_id=w.id AND l.route_id=b.route_id AND l.available_at>statement_timestamp())
          AND 2=(SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=s.dataset_id
            AND p.scope_code=s.scope_code AND p.use_code IN ('query-raw','display') AND p.decision='allow'
            AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp())
    ) candidate
    ORDER BY candidate.turn,candidate.first_date,candidate.window_id,candidate.route_id
    LIMIT least(greatest(coalesce(requested,0),0),16)
$$;
