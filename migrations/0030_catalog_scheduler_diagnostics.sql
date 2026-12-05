CREATE TABLE ops.catalog_scheduler_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    stage text NOT NULL CHECK (stage IN ('acquisition','publication')),
    attempt uuid NOT NULL,
    outcome reference.code NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retry_at timestamptz,
    sha256 bytea CHECK (octet_length(sha256)=32),
    UNIQUE (stage,attempt,outcome)
);
CREATE INDEX catalog_scheduler_event_lookup ON ops.catalog_scheduler_event(dataset_id,id DESC);
GRANT SELECT ON ops.catalog_scheduler_event TO parity_ingest;

CREATE FUNCTION ops.log_catalog_acquisition()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF OLD.lease IS DISTINCT FROM NEW.lease THEN
        IF OLD.lease IS NOT NULL THEN
            INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,retry_at,sha256)
            VALUES (OLD.dataset_id,'acquisition',OLD.lease,
                CASE WHEN NEW.generation<>OLD.generation THEN 'superseded'
                     WHEN NEW.lease IS NOT NULL THEN 'interrupted'
                     WHEN NEW.last_failure IS NOT NULL THEN NEW.last_failure
                     WHEN NEW.sha256=OLD.sha256 THEN 'unchanged' ELSE 'acquired' END,
                NEW.next_attempt_at,NEW.sha256);
        END IF;
        IF NEW.lease IS NOT NULL THEN
            INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,retry_at)
            VALUES (NEW.dataset_id,'acquisition',NEW.lease,'started',NEW.lease_expires_at);
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
REVOKE ALL ON FUNCTION ops.log_catalog_acquisition() FROM PUBLIC;
CREATE TRIGGER log_catalog_acquisition AFTER UPDATE ON ops.catalog_acquisition_checkpoint
    FOR EACH ROW EXECUTE FUNCTION ops.log_catalog_acquisition();

CREATE TABLE ops.catalog_reference_progress (
    dataset_id uuid PRIMARY KEY REFERENCES source.catalog_sync_policy,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    attempt uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('running','waiting','published','temporary','permission','quarantined')),
    retry_at timestamptz,
    consecutive_failures integer NOT NULL CHECK (consecutive_failures BETWEEN 0 AND 8),
    last_published_at timestamptz,
    CHECK ((state IN ('published','quarantined'))=(retry_at IS NULL))
);
GRANT SELECT ON ops.catalog_reference_progress TO parity_ingest;

-- Keep a fingerprint stable across unchanged transport verifications. Rights,
-- reviewed pair membership, acquisition handles and policy edits each fence it.
CREATE FUNCTION ops.claim_catalog_reference(output uuid, paired boolean)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    candidate bytea;
    token uuid;
    previous ops.catalog_reference_progress;
    scope uuid[];
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(output::text,130));
    SELECT CASE WHEN paired THEN ARRAY[output,r.complete_dataset,r.suspended_dataset,a.dataset_id] ELSE ARRAY[output] END
    INTO scope
    FROM source.catalog_sync_policy s
    LEFT JOIN LATERAL (SELECT * FROM source.upstox_pair_review x WHERE x.dataset_id=output ORDER BY x.edition_at DESC LIMIT 1) r ON paired
    LEFT JOIN source.evidence e ON e.id=r.evidence_id LEFT JOIN source.artifact a ON a.id=e.artifact_id
    WHERE s.dataset_id=output AND s.enabled AND NOT s.suspended AND (NOT paired OR r.edition_at IS NOT NULL);
    IF NOT FOUND THEN RETURN NULL; END IF;

    SELECT sha256(convert_to(jsonb_build_array(
       (SELECT jsonb_agg(jsonb_build_array(p.dataset_id,p.generation,p.enabled,p.suspended) ORDER BY p.dataset_id)
          FROM source.catalog_sync_policy p WHERE p.dataset_id=ANY(scope)),
       (SELECT jsonb_agg(jsonb_build_array(c.dataset_id,c.sha256,c.acquired_at,c.generation,p.enabled,
            c.generation=p.generation AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>statement_timestamp())
            ORDER BY c.dataset_id)
          FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING(dataset_id)
          WHERE c.dataset_id=ANY(scope)),
       (SELECT jsonb_agg(g.id ORDER BY g.id) FROM source.dataset_permission g WHERE g.dataset_id=ANY(scope)
          AND g.scope_code='internal' AND upper_inf(g.recorded_during) AND g.effective_during @> statement_timestamp()),
       (SELECT max(r.edition_at) FROM source.upstox_pair_review r WHERE paired AND r.dataset_id=output)
    )::text,'UTF8')) INTO candidate
    WHERE EXISTS (SELECT FROM ops.catalog_acquisition_checkpoint c WHERE c.dataset_id=ANY(scope) AND c.sha256 IS NOT NULL);
    IF NOT FOUND THEN RETURN NULL; END IF;

    SELECT * INTO previous FROM ops.catalog_reference_progress WHERE dataset_id=output FOR UPDATE;
    IF FOUND AND ((previous.state='running' AND previous.retry_at>clock_timestamp())
        OR (previous.fingerprint=candidate AND
            (previous.retry_at IS NULL OR previous.retry_at>clock_timestamp()))) THEN
        RETURN NULL;
    END IF;
    IF previous.state='running' THEN
        INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome)
        VALUES (output,'publication',previous.attempt,'interrupted');
    END IF;
    token := gen_random_uuid();
    INSERT INTO ops.catalog_reference_progress(dataset_id,fingerprint,attempt,state,retry_at,consecutive_failures)
    VALUES (output,candidate,token,'running',clock_timestamp()+interval '2 minutes',0)
    ON CONFLICT(dataset_id) DO UPDATE SET fingerprint=excluded.fingerprint,attempt=token,
        state='running',retry_at=excluded.retry_at,consecutive_failures=CASE WHEN previous.fingerprint=candidate
            THEN previous.consecutive_failures ELSE 0 END;
    INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,retry_at)
    VALUES (output,'publication',token,'started',clock_timestamp()+interval '2 minutes');
    RETURN token;
END;
$$;

CREATE FUNCTION ops.finish_catalog_reference(output uuid, token uuid, result text, reason reference.code)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    next_at timestamptz;
BEGIN
    IF result NOT IN ('waiting','published','temporary','permission','quarantined')
       OR NOT ((reason IS NULL)=(result IN ('waiting','published'))) THEN
        RAISE EXCEPTION 'invalid reference publication outcome';
    END IF;
    UPDATE ops.catalog_reference_progress SET state=result,
        retry_at=CASE result WHEN 'temporary' THEN clock_timestamp()+make_interval(secs=>least(1800,30<<consecutive_failures))
            WHEN 'waiting' THEN clock_timestamp()+interval '30 seconds'
            WHEN 'permission' THEN clock_timestamp()+interval '5 minutes' END,
        consecutive_failures=CASE WHEN result='temporary' THEN least(8,consecutive_failures+1) ELSE 0 END,
        last_published_at=CASE WHEN result='published' THEN clock_timestamp() ELSE last_published_at END
    WHERE dataset_id=output AND attempt=token AND state='running' RETURNING retry_at INTO next_at;
    IF FOUND THEN
        INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,retry_at)
        VALUES (output,'publication',token,coalesce(reason,result),next_at);
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION ops.claim_catalog_reference(uuid,boolean),ops.finish_catalog_reference(uuid,uuid,text,reference.code) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.claim_catalog_reference(uuid,boolean),ops.finish_catalog_reference(uuid,uuid,text,reference.code) TO parity_ingest;

CREATE FUNCTION ops.retry_catalog_reference(output uuid)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    token uuid;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(output::text,130));
    UPDATE ops.catalog_reference_progress SET state='waiting',retry_at=clock_timestamp(),consecutive_failures=0
    WHERE dataset_id=output AND state IN ('temporary','permission','quarantined','waiting')
    RETURNING attempt INTO token;
    IF FOUND THEN
        INSERT INTO ops.catalog_scheduler_event(dataset_id,stage,attempt,outcome,retry_at)
        VALUES(output,'publication',token,'operator-retry',clock_timestamp()) ON CONFLICT DO NOTHING;
        RETURN true;
    END IF;
    RETURN false;
END;
$$;
REVOKE ALL ON FUNCTION ops.retry_catalog_reference(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.retry_catalog_reference(uuid) TO parity_migrator;
