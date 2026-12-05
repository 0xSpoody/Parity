-- Apply the same permanent ISIN, plan and unit matching to reviewed and scheduled NAV reports.
CREATE FUNCTION history_slice.apply_fund_nav_rows(jsonb,uuid,timestamptz,uuid,uuid,boolean)
RETURNS TABLE(inserted integer,repeated integer,unresolved integer,conflicts integer)
LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
WITH input AS MATERIALIZED (
    SELECT x.*, (x.day::timestamp AT TIME ZONE 'Asia/Kolkata') AS effective
    FROM jsonb_to_recordset($1) x(line int,code text,isin text,plan text,variant text,amount numeric,day date)
), matched AS MATERIALIZED (
    SELECT i.line,i.variant,i.day,i.amount,u.instrument_id
    FROM input i
    JOIN instrument.fund_external_code f ON f.authority_id=$2 AND f.external_code=i.code AND f.variant=i.variant
      AND upper_inf(f.recorded_during) AND f.effective_during @> i.effective
    JOIN instrument.issued_security u ON u.instrument_id=f.instrument_id AND u.plan_code=i.plan
    JOIN instrument.scheme_profile sp ON sp.scheme_id=u.scheme_id AND sp.vehicle='mutual_fund'
      AND upper_inf(sp.recorded_during) AND sp.effective_during @> i.effective
    WHERE EXISTS (SELECT FROM instrument.identifier_assignment a
        WHERE a.instrument_id=u.instrument_id AND a.standard='isin' AND a.value=i.isin
          AND upper_inf(a.recorded_during) AND a.effective_during @> i.effective)
), grouped AS MATERIALIZED (
    SELECT instrument_id, day, min(amount) AS amount, min(line) AS line, count(DISTINCT amount) AS variants
    FROM matched GROUP BY instrument_id,day
), checked AS MATERIALIZED (
    SELECT g.*, n.nav AS existing,n.published_at AS prior_time FROM grouped g LEFT JOIN LATERAL (
        SELECT p.nav,p.published_at FROM history_slice.fund_nav p
        WHERE p.dataset_id=$5 AND p.instrument_id=g.instrument_id AND p.nav_date=g.day
          AND (p.published_at=$3 OR ($6 AND p.published_at<$3))
        ORDER BY p.published_at DESC LIMIT 1
    ) n ON true
), conflicts AS (
    SELECT count(*)::int AS total FROM checked WHERE variants<>1 OR (prior_time=$3 AND existing<>amount)
), evidence AS (
    INSERT INTO source.evidence(artifact_id,locator,basis)
    SELECT DISTINCT $4,'line:'||line,'observed' FROM checked
    WHERE (existing IS NULL OR ($6 AND existing<>amount)) AND (SELECT total FROM conflicts)=0
    RETURNING id,locator
), stored AS (
    INSERT INTO history_slice.fund_nav(dataset_id,instrument_id,nav_date,published_at,nav,evidence_id,recorded_at)
    SELECT $5,c.instrument_id,c.day,$3,c.amount,e.id,statement_timestamp()
    FROM checked c JOIN evidence e ON e.locator='line:'||c.line WHERE c.existing IS NULL OR ($6 AND c.existing<>c.amount)
    RETURNING 1
)
SELECT (SELECT count(*) FROM stored)::int,
       ((SELECT count(*) FROM matched)-(SELECT count(*) FROM stored))::int,
       ((SELECT count(*) FROM input)-(SELECT count(*) FROM matched))::int,
       (SELECT total FROM conflicts)
$$;
REVOKE ALL ON FUNCTION history_slice.apply_fund_nav_rows(jsonb,uuid,timestamptz,uuid,uuid,boolean) FROM PUBLIC;

CREATE FUNCTION history_slice.acquired_nav_receipted(dataset uuid,digest bytea,captured timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM source.artifact a JOIN history_slice.fund_nav_receipt r ON r.artifact_id=a.id
        WHERE a.dataset_id=dataset AND a.sha256=digest AND a.captured_at=captured
          AND a.format_version='amfi-nav-acquired-v1');
$$;
REVOKE ALL ON FUNCTION history_slice.acquired_nav_receipted(uuid,bytea,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.acquired_nav_receipted(uuid,bytea,timestamptz) TO parity_ingest;

CREATE FUNCTION history_slice.publish_captured_nav(dataset uuid,digest bytea,captured timestamptz,capture_generation bigint,
        bytes bigint,candidates jsonb,missing_rows integer,invalid_rows integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    acquisition text;
    authority uuid;
    proof uuid;
    results record;
    saved history_slice.fund_nav_receipt;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(dataset::text, 105));
    IF NOT EXISTS(SELECT FROM source.lock_catalog_sync_policy(dataset) p WHERE p.enabled AND NOT p.suspended) THEN
        RAISE EXCEPTION 'AMFI NAV publication is disabled or suspended' USING ERRCODE='23514';
    END IF;
    SELECT p.input_kind,d.provider_id INTO acquisition,authority
    FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING(dataset_id)
    JOIN source.dataset d ON d.id=c.dataset_id JOIN source.provider s ON s.id=d.provider_id
    WHERE c.dataset_id=dataset AND s.code='amfi' AND d.code='fund-nav'
      AND c.sha256=digest AND c.acquired_at=captured AND c.byte_size=bytes
      AND c.generation=capture_generation AND p.generation=c.generation AND p.enabled
      AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>clock_timestamp()
    FOR SHARE OF c;
    IF NOT FOUND OR NOT source.catalog_acquisition_allowed(dataset,acquisition) OR
       (SELECT count(*)<>4 FROM (
            SELECT p.id FROM source.dataset_permission p WHERE p.dataset_id=dataset AND p.scope_code='internal'
              AND p.use_code IN ('ingest','retain','publish','display') AND p.decision='allow'
              AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp()
            ORDER BY p.id FOR SHARE
       ) rights) THEN
        RAISE EXCEPTION 'AMFI NAV capture is superseded, stale or lacks permission' USING ERRCODE='23514';
    END IF;
    IF bytes NOT BETWEEN 1 AND 8388608 OR octet_length(digest)<>32 OR missing_rows<0 OR invalid_rows<0
       OR jsonb_array_length(candidates)>100000 THEN
        RAISE EXCEPTION 'invalid AMFI capture or observation bounds' USING ERRCODE='23514';
    END IF;
    INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,source_published_at,captured_at)
    VALUES (dataset,'amfi-nav-acquired-v1',digest,to_char(captured AT TIME ZONE 'UTC','YYYYMMDD"T"HH24MISS.US'),
        'urn:parity:catalog-capture:'||dataset||':'||encode(digest,'hex'),bytes,NULL,captured)
    ON CONFLICT(dataset_id,source_revision,format_version,sha256) DO NOTHING RETURNING id INTO proof;
    IF proof IS NULL THEN
        SELECT r.* INTO STRICT saved FROM history_slice.fund_nav_receipt r JOIN source.artifact a ON a.id=r.artifact_id
        WHERE a.dataset_id=dataset AND a.format_version='amfi-nav-acquired-v1' AND a.captured_at=captured AND a.sha256=digest;
        RETURN to_jsonb(saved)||jsonb_build_object('replayed',true);
    END IF;
    SELECT * INTO results FROM history_slice.apply_fund_nav_rows(candidates,authority,captured,proof,dataset,true);
    IF results.conflicts<>0 THEN
        RAISE EXCEPTION 'conflicting AMFI NAV values within the same capture' USING ERRCODE='23514';
    END IF;
    INSERT INTO history_slice.fund_nav_receipt(artifact_id,inserted,repeated,missing,unresolved)
    VALUES(proof,results.inserted,results.repeated,missing_rows,invalid_rows+results.unresolved)
    RETURNING * INTO saved;
    RETURN to_jsonb(saved)||jsonb_build_object('replayed',false);
END;
$$;
REVOKE ALL ON FUNCTION history_slice.publish_captured_nav(uuid,bytea,timestamptz,bigint,bigint,jsonb,integer,integer) FROM PUBLIC;
GRANT USAGE ON SCHEMA history_slice TO parity_ingest;
GRANT EXECUTE ON FUNCTION history_slice.publish_captured_nav(uuid,bytea,timestamptz,bigint,bigint,jsonb,integer,integer) TO parity_ingest;
