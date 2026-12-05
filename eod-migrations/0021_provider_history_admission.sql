-- Provider-series admission precedes canonical mapping and chart publication.
CREATE TABLE history_slice.provider_identity_observation (
    evidence_id uuid PRIMARY KEY REFERENCES source.evidence,
    instrument_key text NOT NULL CHECK (instrument_key ~ '^(NSE_EQ|BSE_EQ)[|][A-Z0-9]{12}$'
        AND instrument.is_valid_isin(split_part(instrument_key,'|',2))),
    asset_class text NOT NULL CHECK (asset_class IN ('equity','sme','etf')),
    CHECK (substring(split_part(instrument_key,'|',2),1,3)=
        CASE WHEN asset_class='etf' THEN 'INF' ELSE 'INE' END),
    UNIQUE (evidence_id,instrument_key)
);

CREATE TABLE history_slice.provider_series (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    scope_code reference.code NOT NULL,
    instrument_key text NOT NULL CHECK (instrument_key ~ '^(NSE_EQ|BSE_EQ)[|][A-Z0-9]{12}$'),
    frame text NOT NULL CHECK (frame IN ('1m','1d')),
    valid_during daterange NOT NULL CHECK (NOT isempty(valid_during) AND NOT lower_inf(valid_during)
        AND NOT upper_inf(valid_during) AND isfinite(lower(valid_during)) AND isfinite(upper(valid_during))),
    basis text NOT NULL CHECK (basis IN ('adjusted-ex-dividends','as-reported','unspecified')),
    basis_revision text CHECK (length(basis_revision) BETWEEN 1 AND 128 AND basis_revision !~ '[[:cntrl:]]'),
    identity_evidence_id uuid NOT NULL,
    basis_evidence_id uuid REFERENCES source.evidence,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    withdrawn_at timestamptz CHECK (withdrawn_at >= approved_at),
    CHECK (basis='unspecified' OR basis_evidence_id IS NOT NULL),
    CHECK (basis<>'unspecified' OR basis_revision IS NULL),
    FOREIGN KEY (identity_evidence_id,instrument_key)
        REFERENCES history_slice.provider_identity_observation(evidence_id,instrument_key),
    EXCLUDE USING gist (dataset_id WITH =, scope_code WITH =, instrument_key WITH =, frame WITH =,
        valid_during WITH &&) WHERE (withdrawn_at IS NULL)
);

CREATE TABLE history_slice.provider_history_window (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    series_id uuid NOT NULL REFERENCES history_slice.provider_series,
    first_date date NOT NULL CHECK (isfinite(first_date)),
    last_date date NOT NULL CHECK (isfinite(last_date) AND first_date<=last_date),
    edition integer NOT NULL CHECK (edition > 0),
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','running','retry','quarantined','captured')),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    retry_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease uuid,
    lease_until timestamptz,
    outcome reference.code,
    UNIQUE (series_id,first_date,last_date,edition),
    UNIQUE (id,series_id),
    CHECK ((status='running') = (lease IS NOT NULL AND lease_until IS NOT NULL)),
    CHECK ((lease IS NULL) = (lease_until IS NULL))
);
CREATE INDEX provider_history_window_due ON history_slice.provider_history_window(series_id,retry_at,first_date,id)
WHERE status IN ('queued','retry');
CREATE INDEX provider_history_window_recovery ON history_slice.provider_history_window(series_id,lease_until)
WHERE status='running';

CREATE TABLE history_slice.provider_history_capture (
    window_id uuid PRIMARY KEY,
    series_id uuid NOT NULL,
    FOREIGN KEY (window_id,series_id) REFERENCES history_slice.provider_history_window(id,series_id),
    artifact_id uuid NOT NULL UNIQUE REFERENCES source.artifact,
    permission_id uuid NOT NULL REFERENCES source.dataset_permission,
    requested_at timestamptz NOT NULL,
    observed_at timestamptz NOT NULL CHECK (observed_at>=requested_at),
    rows integer NOT NULL CHECK (rows BETWEEN 1 AND 44640),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Only the review administrator can enroll a series. The data role uses the
-- existing owner scope and source-grant functions for enqueue, fetch and commit.
CREATE FUNCTION history_slice.provider_series_permission(series uuid)
RETURNS uuid LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE candidate record;
BEGIN
    SELECT s.* INTO candidate FROM history_slice.provider_series s
    JOIN local_workspace.account owner ON owner.singleton AND owner.scope_code=s.scope_code
    JOIN source.dataset d ON d.id=s.dataset_id
    JOIN source.provider p ON p.id=d.provider_id AND p.code='upstox'
    JOIN source.evidence e ON e.id=s.identity_evidence_id AND e.basis='observed'
    JOIN source.artifact a ON a.id=e.artifact_id AND a.captured_at<=clock_timestamp()
    JOIN source.dataset origin ON origin.id=a.dataset_id AND origin.provider_id=p.id
        AND origin.code IN ('instrument-search-v2','instruments-complete')
    WHERE s.id=series AND s.withdrawn_at IS NULL AND s.approved_at<=clock_timestamp()
      AND instrument.is_valid_isin(split_part(s.instrument_key,'|',2))
      AND d.code=CASE WHEN s.frame='1m' THEN 'historical-minute-v3' ELSE 'historical-daily-v3' END
      AND 2=(SELECT count(*) FROM (
            SELECT permission.id FROM source.dataset_permission permission
            WHERE permission.dataset_id=origin.id AND permission.scope_code=s.scope_code
              AND permission.use_code IN ('process','retain') AND permission.decision='allow'
              AND upper_inf(permission.recorded_during) AND permission.effective_during @> clock_timestamp()
            ORDER BY permission.id FOR SHARE) active_evidence_grants)
    FOR SHARE OF s,owner;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF candidate.frame='1m' THEN
        RETURN history_slice.lock_upstox_minute_permissions(candidate.dataset_id,candidate.scope_code);
    END IF;
    RETURN history_slice.lock_upstox_daily_permissions(candidate.dataset_id,candidate.scope_code);
END $$;

CREATE FUNCTION history_slice.provider_series_frame(series uuid)
RETURNS text LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF history_slice.provider_series_permission(series) IS NULL THEN
        RAISE EXCEPTION 'Provider series or acquisition rights unavailable' USING ERRCODE='42501';
    END IF;
    RETURN (SELECT s.frame FROM history_slice.provider_series s WHERE s.id=series);
END $$;

CREATE FUNCTION history_slice.provider_history_claim_current(window_key uuid, token uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE series uuid;
BEGIN
    SELECT w.series_id INTO series FROM history_slice.provider_history_window w
    WHERE w.id=window_key AND w.status='running' AND w.lease=token AND w.lease_until>clock_timestamp();
    RETURN FOUND AND history_slice.provider_series_permission(series) IS NOT NULL;
END $$;

CREATE FUNCTION history_slice.enqueue_provider_history(series uuid, first_day date, last_day date, generation integer)
RETURNS uuid LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE candidate history_slice.provider_series%ROWTYPE;
DECLARE job uuid;
BEGIN
    IF history_slice.provider_series_permission(series) IS NULL THEN
        RAISE EXCEPTION 'Provider series or acquisition rights unavailable' USING ERRCODE='42501';
    END IF;
    SELECT * INTO STRICT candidate FROM history_slice.provider_series WHERE id=series;
    IF first_day IS NULL OR last_day IS NULL OR generation IS NULL OR generation<1
       OR NOT isfinite(first_day) OR NOT isfinite(last_day)
       OR first_day>last_day OR last_day>=(clock_timestamp() AT TIME ZONE 'Asia/Kolkata')::date
       OR NOT candidate.valid_during @> daterange(first_day,last_day,'[]')
       OR (candidate.frame='1m' AND (first_day<DATE '2022-01-01' OR last_day>=first_day+interval '1 month'))
       OR (candidate.frame='1d' AND (first_day<DATE '2000-01-01' OR last_day>=first_day+interval '10 years')) THEN
        RAISE EXCEPTION 'Historical window exceeds reviewed provider applicability';
    END IF;
    INSERT INTO history_slice.provider_history_window(series_id,first_date,last_date,edition)
      VALUES(series,first_day,last_day,generation)
      ON CONFLICT DO NOTHING RETURNING id INTO job;
    RETURN coalesce(job,(SELECT id FROM history_slice.provider_history_window
        WHERE series_id=series AND first_date=first_day AND last_date=last_day AND edition=generation));
END $$;

CREATE FUNCTION history_slice.claim_provider_history(series uuid, requested integer)
RETURNS TABLE (window_id uuid, lease_token uuid, series_id uuid, instrument_key text, frame text,
               first_date date, last_date date, attempt integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF requested IS NULL OR requested NOT BETWEEN 1 AND 4 THEN RAISE EXCEPTION 'Invalid acquisition bound'; END IF;
    IF history_slice.provider_series_permission(series) IS NULL THEN
        RAISE EXCEPTION 'Provider series or acquisition rights unavailable' USING ERRCODE='42501';
    END IF;
    RETURN QUERY WITH due AS (
        SELECT w.id FROM history_slice.provider_history_window w
        WHERE w.series_id=series AND ((w.status IN ('queued','retry') AND w.retry_at<=clock_timestamp()) OR
              (w.status='running' AND w.lease_until<=clock_timestamp()))
        ORDER BY w.retry_at,w.first_date,w.id LIMIT requested FOR UPDATE SKIP LOCKED
    ), claimed AS (
        UPDATE history_slice.provider_history_window w SET status='running',lease=gen_random_uuid(),
            lease_until=clock_timestamp()+interval '2 minutes',attempt=least(w.attempt::bigint+1,2147483647)::integer
        FROM due WHERE w.id=due.id RETURNING w.*
    )
    SELECT c.id,c.lease,c.series_id,s.instrument_key,s.frame,c.first_date,c.last_date,c.attempt
    FROM claimed c JOIN history_slice.provider_series s ON s.id=c.series_id;
END $$;

CREATE FUNCTION history_slice.claim_due_provider_history(requested integer)
RETURNS TABLE (window_id uuid, lease_token uuid, series_id uuid, instrument_key text, frame text,
               first_date date, last_date date, attempt integer)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE candidate uuid;
DECLARE taken integer;
DECLARE remaining integer := requested;
BEGIN
    IF requested IS NULL OR requested NOT BETWEEN 1 AND 4 THEN RAISE EXCEPTION 'Invalid acquisition bound'; END IF;
    FOR candidate IN
        SELECT w.series_id FROM history_slice.provider_history_window w
        JOIN history_slice.provider_series s ON s.id=w.series_id AND s.withdrawn_at IS NULL
        WHERE (w.status IN ('queued','retry') AND w.retry_at<=statement_timestamp())
            OR (w.status='running' AND w.lease_until<=statement_timestamp())
        GROUP BY w.series_id ORDER BY min(w.retry_at),w.series_id
    LOOP
        IF history_slice.provider_series_permission(candidate) IS NOT NULL THEN
            RETURN QUERY SELECT * FROM history_slice.claim_provider_history(candidate,remaining);
            GET DIAGNOSTICS taken=ROW_COUNT;
            remaining := remaining-taken;
            EXIT WHEN remaining=0;
        END IF;
    END LOOP;
END $$;

CREATE FUNCTION history_slice.finish_provider_history(window_key uuid, token uuid, result reference.code,
    delay_seconds integer, requested timestamptz, observed timestamptz, digest bytea,
    uri text, bytes bigint, records integer)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE job history_slice.provider_history_window%ROWTYPE;
DECLARE series history_slice.provider_series%ROWTYPE;
DECLARE permission uuid;
DECLARE artifact uuid;
BEGIN
    SELECT * INTO job FROM history_slice.provider_history_window WHERE id=window_key;
    IF NOT FOUND THEN RETURN false; END IF;
    IF result='captured' THEN
        permission := history_slice.provider_series_permission(job.series_id);
        IF permission IS NULL THEN RAISE EXCEPTION 'Provider acquisition rights changed' USING ERRCODE='42501'; END IF;
    END IF;
    SELECT * INTO job FROM history_slice.provider_history_window
        WHERE id=window_key AND status='running' AND lease=token AND lease_until>clock_timestamp() FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF result='captured' THEN
        SELECT * INTO STRICT series FROM history_slice.provider_series WHERE id=job.series_id;
        IF records IS NULL OR records NOT BETWEEN 1 AND (CASE WHEN series.frame='1m' THEN 44640 ELSE 3660 END)
           OR digest IS NULL OR length(digest)<>32 OR bytes IS NULL
           OR bytes NOT BETWEEN 1 AND (CASE WHEN series.frame='1m' THEN 8388608 ELSE 2097152 END)
           OR uri IS NULL OR uri NOT LIKE 'file:%' OR length(uri)>2048 OR requested IS NULL OR observed IS NULL
           OR requested<job.queued_at OR observed<requested OR observed>clock_timestamp() THEN
            RAISE EXCEPTION 'Invalid authenticated provider capture receipt';
        END IF;
        INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
          VALUES(series.dataset_id,'upstox-provider-envelope',digest,job.id::text,uri,bytes,observed)
          RETURNING id INTO artifact;
        INSERT INTO history_slice.provider_history_capture(window_id,series_id,artifact_id,permission_id,requested_at,observed_at,rows)
          VALUES(job.id,series.id,artifact,permission,requested,observed,records);
        UPDATE history_slice.provider_history_window SET status='captured',outcome=result,lease=NULL,lease_until=NULL WHERE id=job.id;
    ELSIF result IN ('empty','throttled','transport','unavailable','access','quota','interrupted','invalid-response','invalid-window') THEN
        IF delay_seconds IS NULL OR delay_seconds NOT BETWEEN 1 AND 86400 THEN RAISE EXCEPTION 'Invalid retry delay'; END IF;
        UPDATE history_slice.provider_history_window
          SET status=CASE WHEN result IN ('invalid-response','invalid-window') THEN 'quarantined' ELSE 'retry' END,
              outcome=result,retry_at=clock_timestamp()+make_interval(secs=>delay_seconds),lease=NULL,lease_until=NULL
          WHERE id=job.id;
    ELSE RAISE EXCEPTION 'Invalid acquisition outcome';
    END IF;
    RETURN true;
END $$;

REVOKE ALL ON FUNCTION history_slice.provider_series_permission(uuid),history_slice.provider_series_frame(uuid),
 history_slice.provider_history_claim_current(uuid,uuid),
 history_slice.claim_due_provider_history(integer),
 history_slice.enqueue_provider_history(uuid,date,date,integer),history_slice.claim_provider_history(uuid,integer),
 history_slice.finish_provider_history(uuid,uuid,reference.code,integer,timestamptz,timestamptz,bytea,text,bigint,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.provider_series_frame(uuid),history_slice.provider_history_claim_current(uuid,uuid),
 history_slice.claim_due_provider_history(integer),
 history_slice.enqueue_provider_history(uuid,date,date,integer),history_slice.claim_provider_history(uuid,integer),
 history_slice.finish_provider_history(uuid,uuid,reference.code,integer,timestamptz,timestamptz,bytea,text,bigint,integer) TO parity_dev_data;
