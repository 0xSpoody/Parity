-- A release keeps the same canonical routes and appends predecessor-linked
-- editions. The release UUID fences both historical cursors and live prefixes.
CREATE TABLE history_slice.provider_restatement_release (
    review_id uuid PRIMARY KEY REFERENCES history_slice.provider_history_restatement,
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    predecessor uuid REFERENCES history_slice.provider_restatement_release,
    reference_version bigint NOT NULL,
    writer xid8 NOT NULL,
    affected_until date NOT NULL,
    released_at timestamptz,
    minute_rows bigint,
    daily_rows bigint,
    CHECK ((released_at IS NULL AND minute_rows IS NULL AND daily_rows IS NULL) OR
        (released_at IS NOT NULL AND minute_rows>=0 AND daily_rows>=0 AND minute_rows+daily_rows>0))
);
CREATE INDEX provider_restatement_head ON history_slice.provider_restatement_release
    (instrument_id,released_at DESC,review_id DESC) WHERE released_at IS NOT NULL;

CREATE TABLE history_slice.provider_restatement_slice (
    review_id uuid NOT NULL REFERENCES history_slice.provider_restatement_release,
    route_id uuid NOT NULL REFERENCES history_slice.eod_route,
    window_id uuid NOT NULL REFERENCES history_slice.provider_history_capture,
    frame text NOT NULL CHECK (frame IN ('1m','1d')),
    effective_days daterange NOT NULL CHECK (NOT isempty(effective_days)),
    PRIMARY KEY (review_id,route_id,window_id)
);

CREATE TABLE history_slice.provider_restatement_retry (
    review_id uuid PRIMARY KEY REFERENCES history_slice.provider_history_restatement,
    retry_at timestamptz NOT NULL
);

CREATE FUNCTION history_slice.defer_provider_restatement(requested uuid, owner_scope text) RETURNS void
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    INSERT INTO history_slice.provider_restatement_retry
    SELECT e.id,clock_timestamp()+interval '5 minutes' FROM history_slice.provider_history_restatement e
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=e.scope_code
    WHERE e.id=requested AND e.scope_code=owner_scope
      AND NOT EXISTS (SELECT FROM history_slice.provider_restatement_release r WHERE r.review_id=e.id)
    ON CONFLICT (review_id) DO UPDATE SET retry_at=excluded.retry_at
$$;

CREATE FUNCTION history_slice.history_revision(subject uuid) RETURNS uuid
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT review_id FROM history_slice.provider_restatement_release
    WHERE instrument_id=subject AND released_at IS NOT NULL ORDER BY released_at DESC,review_id DESC LIMIT 1
$$;

CREATE FUNCTION history_slice.ready_provider_restatements(owner_scope text, selected uuid DEFAULT NULL)
RETURNS SETOF uuid LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT e.id FROM history_slice.provider_history_restatement e
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=e.scope_code
    WHERE e.scope_code=owner_scope AND (selected IS NULL OR selected=e.id)
      AND NOT EXISTS (SELECT FROM history_slice.provider_restatement_release r WHERE r.review_id=e.id)
      AND (selected IS NOT NULL OR NOT EXISTS (SELECT FROM history_slice.provider_restatement_retry retry
          WHERE retry.review_id=e.id AND retry.retry_at>statement_timestamp()))
      AND EXISTS (SELECT FROM history_slice.provider_history_window w WHERE w.restatement_id=e.id)
      AND NOT EXISTS (SELECT FROM history_slice.provider_history_window w
          LEFT JOIN history_slice.provider_restatement_comparison c ON c.window_id=w.id
          WHERE w.restatement_id=e.id AND (w.status<>'captured' OR c.window_id IS NULL
              OR c.baseline_only<>0 OR c.candidate_only<>0))
    ORDER BY e.reviewed_at,e.id LIMIT 4
$$;

CREATE FUNCTION history_slice.begin_provider_restatement(requested uuid, owner_scope text) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE event history_slice.provider_history_restatement;
DECLARE previous uuid;
DECLARE affected_end date;
DECLARE candidate record;
DECLARE calendar_timezone text;
BEGIN
    SELECT e.* INTO STRICT event FROM history_slice.provider_history_restatement e
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=e.scope_code
    WHERE e.id=requested AND e.scope_code=owner_scope;
    PERFORM pg_advisory_xact_lock(hashtextextended(event.instrument_id::text,5613409));
    IF EXISTS (SELECT FROM history_slice.provider_restatement_release WHERE review_id=requested AND released_at IS NOT NULL) THEN
        RETURN false;
    END IF;
    previous := history_slice.history_revision(event.instrument_id);
    IF NOT EXISTS (SELECT FROM history_slice.ready_provider_restatements(owner_scope,requested))
       OR instrument.identity_quarantined(event.instrument_id)
       OR EXISTS (SELECT FROM history_slice.provider_restatement_release r
           JOIN history_slice.provider_history_restatement prior ON prior.id=r.review_id
           WHERE r.review_id=previous AND (prior.reviewed_at,prior.id)>=(event.reviewed_at,event.id)) THEN
        RAISE EXCEPTION 'Restatement is incomplete or conflicts with the current history revision' USING ERRCODE='23514';
    END IF;
    -- An action changes history before its effective trading date. A provider
    -- correction review may include its specified completed date.
    affected_end := event.effective_date + CASE WHEN event.event_kind='provider-correction' THEN 1 ELSE 0 END;
    IF affected_end>(clock_timestamp() AT TIME ZONE 'Asia/Kolkata')::date THEN
        RAISE EXCEPTION 'Restatement overlaps current live observations' USING ERRCODE='23514';
    END IF;
    IF 2<>(SELECT count(*) FROM (
        SELECT p.id FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
        JOIN source.dataset_permission p ON p.dataset_id=a.dataset_id AND p.scope_code=owner_scope
        WHERE e.id=event.evidence_id AND p.use_code IN ('process','retain') AND p.decision='allow'
          AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp()
        ORDER BY p.id FOR SHARE OF p
    ) rights) THEN RAISE EXCEPTION 'Restatement review rights unavailable' USING ERRCODE='42501'; END IF;

    -- Historical sync and projection both use this route lock. Include legacy
    -- routes in the coverage check so an uncovered visible series fails closed.
    FOR candidate IN
        SELECT r.id,cal.timezone_name FROM history_slice.eod_route r
        JOIN source.dataset d ON d.id=r.dataset_id JOIN source.provider p ON p.id=d.provider_id AND p.code='upstox'
        JOIN instrument.listing l ON l.id=r.listing_id JOIN reference.segment s ON s.id=l.segment_id
        JOIN reference.trading_calendar cal ON cal.id=s.calendar_id
        WHERE r.instrument_id=event.instrument_id AND lower(r.valid_during)<affected_end ORDER BY r.id
    LOOP
        calendar_timezone := candidate.timezone_name;
        IF calendar_timezone<>'Asia/Kolkata' THEN
            RAISE EXCEPTION 'Restatement calendar does not match the approved provider timezone' USING ERRCODE='23514';
        END IF;
        PERFORM pg_advisory_xact_lock(hashtextextended(candidate.id::text,7382857));
    END LOOP;

    INSERT INTO history_slice.provider_restatement_release
    VALUES (requested,event.instrument_id,previous,ops.catalog_version(),pg_current_xact_id(),affected_end,NULL,NULL,NULL);
    INSERT INTO history_slice.provider_restatement_slice(review_id,route_id,window_id,frame,effective_days)
    SELECT requested,b.route_id,w.id,b.frame,
        (r.valid_during * daterange(w.first_date,w.last_date,'[]')) * daterange(NULL,affected_end,'[)')
    FROM history_slice.provider_history_window w
    JOIN history_slice.provider_restatement_comparison c ON c.window_id=w.id
    JOIN history_slice.provider_chart_binding b ON b.series_id=w.series_id
    JOIN history_slice.eod_route r ON r.id=b.route_id AND r.instrument_id=event.instrument_id
    JOIN history_slice.provider_history_projection p ON p.route_id=r.id AND p.window_id=c.baseline
        AND p.review_evidence_id=b.review_evidence_id AND p.outcome IN ('published','empty')
    WHERE w.restatement_id=requested AND r.valid_during && daterange(w.first_date,w.last_date,'[]')
      AND greatest(w.first_date,lower(r.valid_during))<affected_end;
    IF NOT FOUND OR EXISTS (
        SELECT FROM history_slice.provider_restatement_slice a JOIN history_slice.provider_restatement_slice b
          ON b.review_id=a.review_id AND b.route_id=a.route_id AND b.frame=a.frame AND b.window_id>a.window_id
          AND b.effective_days && a.effective_days WHERE a.review_id=requested
    ) THEN RAISE EXCEPTION 'Restatement must have a disjoint reviewed chart cohort' USING ERRCODE='23514'; END IF;
    RETURN true;
END $$;

CREATE FUNCTION history_slice.provider_restatement_targets(requested uuid, owner_scope text)
RETURNS TABLE (window_id uuid, route_id uuid, series_id uuid, artifact_id uuid, review_evidence_id uuid,
    instrument_key text, frame text, capture_first date, capture_last date, first_date date, last_date date,
    requested_at timestamptz, observed_at timestamptz, digest bytea, byte_size bigint, rows integer,
    permission_id uuid)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT proof.window_id,proof.route_id,proof.series_id,proof.artifact_id,proof.review_evidence_id,
        proof.instrument_key,proof.frame,proof.capture_first,proof.capture_last,lower(slice.effective_days),
        upper(slice.effective_days)-1,proof.requested_at,proof.observed_at,proof.digest,proof.byte_size,proof.rows,
        proof.permission_id
    FROM history_slice.provider_restatement_slice slice
    JOIN history_slice.provider_restatement_release r ON r.review_id=slice.review_id
    CROSS JOIN LATERAL history_slice.append_provider_projection_slice(slice.window_id,slice.route_id,owner_scope) proof
    WHERE slice.review_id=requested AND r.writer=pg_current_xact_id_if_assigned() AND r.released_at IS NULL
    ORDER BY slice.route_id,slice.frame,lower(slice.effective_days)
$$;

-- Rows are eligible only from a review's frozen targets while its exact
-- transaction owns the release. Ordinary writes cannot use these captures.
CREATE FUNCTION history_slice.restatement_write_allowed(target_route uuid,target_frame text,target_day date,
    target_evidence uuid,target_permission uuid) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS (SELECT FROM source.evidence evidence
        JOIN history_slice.provider_history_capture c ON c.artifact_id=evidence.artifact_id
        JOIN history_slice.provider_restatement_slice slice ON slice.window_id=c.window_id
        JOIN history_slice.provider_restatement_release r ON r.review_id=slice.review_id
        JOIN history_slice.provider_series s ON s.id=c.series_id AND s.withdrawn_at IS NULL
        JOIN source.dataset_permission p ON p.id=target_permission AND p.dataset_id=s.dataset_id
            AND p.scope_code=s.scope_code AND p.use_code='persist-raw' AND p.decision='allow'
            AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp()
        WHERE evidence.id=target_evidence AND slice.route_id=target_route AND slice.frame=target_frame
          AND slice.effective_days @> target_day AND r.writer=pg_current_xact_id_if_assigned() AND r.released_at IS NULL)
$$;

CREATE FUNCTION history_slice.restatement_observed_route(capture_window uuid,chart_route uuid,broker_key text,
    first_day date,last_day date,captured_at timestamptz) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS (SELECT FROM history_slice.provider_restatement_slice slice
        JOIN history_slice.provider_restatement_release release ON release.review_id=slice.review_id
        JOIN history_slice.provider_restatement_comparison comp ON comp.window_id=slice.window_id
        JOIN history_slice.provider_history_capture prior ON prior.window_id=comp.baseline
        JOIN history_slice.eod_route r ON r.id=slice.route_id
        JOIN source.dataset d ON d.id=r.dataset_id
        JOIN instrument.listing l ON l.id=r.listing_id
        WHERE slice.window_id=capture_window AND slice.route_id=chart_route
          AND release.writer=pg_current_xact_id_if_assigned() AND release.released_at IS NULL
          AND slice.effective_days @> daterange(first_day,last_day,'[]')
          AND history_slice.provider_observed_route(chart_route,broker_key,first_day,last_day,prior.observed_at)
          AND EXISTS (SELECT FROM instrument.identifier_assignment a JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
            WHERE n.authority_id=d.provider_id AND n.reviewed_purpose='market-data' AND a.value=broker_key
              AND a.listing_id=r.listing_id AND a.instrument_id=r.instrument_id AND a.scope_segment_id=l.segment_id
              AND upper_inf(a.recorded_during) AND a.effective_during @> captured_at))
$$;

CREATE OR REPLACE FUNCTION history_slice.guard_provider_projection_observation() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE bound_series uuid;
DECLARE trading_day date;
BEGIN
    IF TG_ARGV[0]='1m' THEN trading_day := (NEW.start_at AT TIME ZONE 'Asia/Kolkata')::date;
    ELSE trading_day := NEW.trading_date; END IF;
    IF NEW.predecessor IS NOT NULL AND history_slice.restatement_write_allowed(
        NEW.route_id,TG_ARGV[0],trading_day,NEW.evidence_id,NEW.permission_id) THEN RETURN NEW; END IF;

    IF EXISTS (SELECT FROM history_slice.provider_restatement_release release
        JOIN history_slice.eod_route r ON r.instrument_id=release.instrument_id AND r.id=NEW.route_id
        JOIN source.dataset d ON d.id=r.dataset_id JOIN source.provider p ON p.id=d.provider_id AND p.code='upstox'
        WHERE release.released_at IS NOT NULL AND trading_day<release.affected_until) THEN
        RAISE EXCEPTION 'Previously restated history requires compatible revision evidence' USING ERRCODE='23514';
    END IF;

    SELECT b.series_id INTO bound_series FROM history_slice.provider_chart_binding b
    WHERE b.route_id=NEW.route_id AND b.frame=TG_ARGV[0];
    IF NOT FOUND THEN
        IF EXISTS (SELECT FROM source.evidence e JOIN history_slice.provider_history_capture c ON c.artifact_id=e.artifact_id
            JOIN history_slice.provider_history_window w ON w.id=c.window_id AND w.restatement_id IS NOT NULL
            WHERE e.id=NEW.evidence_id) THEN
            RAISE EXCEPTION 'Private restatement capture requires separate chart generation approval' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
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
    ) THEN RAISE EXCEPTION 'Chart basis requires observations from the bound provider series' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION history_slice.finish_provider_restatement(requested uuid, owner_scope text, expected_slices integer)
RETURNS TABLE (minute_rows bigint, daily_rows bigint)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE release history_slice.provider_restatement_release;
DECLARE route uuid;
DECLARE missing bigint;
DECLARE minute_count bigint := 0;
DECLARE daily_count bigint := 0;
DECLARE added bigint;
BEGIN
    SELECT * INTO STRICT release FROM history_slice.provider_restatement_release r
    WHERE r.review_id=requested AND r.writer=pg_current_xact_id_if_assigned() AND r.released_at IS NULL;
    IF expected_slices<>(SELECT count(*) FROM history_slice.provider_restatement_slice s WHERE s.review_id=requested)
        OR expected_slices<>(SELECT count(*) FROM history_slice.provider_restatement_targets(requested,owner_scope)) THEN
        RAISE EXCEPTION 'Restatement lost chart authorization or a target' USING ERRCODE='42501';
    END IF;
    FOR route IN SELECT r.id FROM history_slice.eod_route r
        JOIN source.dataset d ON d.id=r.dataset_id JOIN source.provider p ON p.id=d.provider_id AND p.code='upstox'
        WHERE r.instrument_id=release.instrument_id AND lower(r.valid_during)<release.affected_until ORDER BY r.id
    LOOP
        SELECT count(*) FILTER (WHERE w.restatement_id IS DISTINCT FROM requested),count(*) INTO missing,added
        FROM (SELECT DISTINCT ON (b.start_at) b.evidence_id FROM history_slice.minute_bar b
              JOIN reference.trading_session t ON t.id=b.session_id AND t.session_code='regular'
              WHERE b.route_id=route AND b.start_at<release.affected_until::timestamp AT TIME ZONE 'Asia/Kolkata'
              ORDER BY b.start_at,b.edition DESC) latest
        JOIN source.evidence e ON e.id=latest.evidence_id
        LEFT JOIN history_slice.provider_history_capture c ON c.artifact_id=e.artifact_id
        LEFT JOIN history_slice.provider_history_window w ON w.id=c.window_id;
        IF missing>0 THEN RAISE EXCEPTION 'Restatement does not cover current regular minute history' USING ERRCODE='23514'; END IF;
        minute_count := minute_count+added;

        SELECT count(*) FILTER (WHERE w.restatement_id IS DISTINCT FROM requested),count(*) INTO missing,added
        FROM (SELECT DISTINCT ON (b.trading_date) b.evidence_id FROM history_slice.eod_bar b
              WHERE b.route_id=route AND b.trading_date<release.affected_until ORDER BY b.trading_date,b.edition DESC) latest
        JOIN source.evidence e ON e.id=latest.evidence_id
        LEFT JOIN history_slice.provider_history_capture c ON c.artifact_id=e.artifact_id
        LEFT JOIN history_slice.provider_history_window w ON w.id=c.window_id;
        IF missing>0 THEN RAISE EXCEPTION 'Restatement does not cover current independent daily history' USING ERRCODE='23514'; END IF;
        daily_count := daily_count+added;
    END LOOP;
    PERFORM history_slice.fence_projection_reference(release.reference_version);
    UPDATE history_slice.provider_restatement_release SET released_at=clock_timestamp(),minute_rows=minute_count,daily_rows=daily_count
    WHERE review_id=requested;
    DELETE FROM history_slice.provider_restatement_retry WHERE review_id=requested;
    RETURN QUERY SELECT minute_count,daily_count;
END $$;

CREATE FUNCTION history_slice.require_finished_restatement() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM history_slice.provider_restatement_release WHERE review_id=NEW.review_id AND released_at IS NOT NULL) THEN
        RAISE EXCEPTION 'Unfinished historical restatement cannot commit' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER require_finished_restatement AFTER INSERT ON history_slice.provider_restatement_release
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION history_slice.require_finished_restatement();

REVOKE ALL ON history_slice.provider_restatement_release,history_slice.provider_restatement_slice,
    history_slice.provider_restatement_retry FROM PUBLIC;
REVOKE ALL ON FUNCTION history_slice.history_revision(uuid),history_slice.ready_provider_restatements(text,uuid),
    history_slice.begin_provider_restatement(uuid,text),history_slice.provider_restatement_targets(uuid,text),
    history_slice.finish_provider_restatement(uuid,text,integer),history_slice.restatement_write_allowed(uuid,text,date,uuid,uuid),
    history_slice.restatement_observed_route(uuid,uuid,text,date,date,timestamptz),
    history_slice.defer_provider_restatement(uuid,text),
    history_slice.require_finished_restatement() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.history_revision(uuid),history_slice.ready_provider_restatements(text,uuid),
    history_slice.begin_provider_restatement(uuid,text),history_slice.provider_restatement_targets(uuid,text),
    history_slice.finish_provider_restatement(uuid,text,integer),
    history_slice.defer_provider_restatement(uuid,text),
    history_slice.restatement_observed_route(uuid,uuid,text,date,date,timestamptz) TO parity_dev_data;
