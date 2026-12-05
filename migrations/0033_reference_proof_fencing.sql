ALTER TABLE ops.index_membership_capture
    ADD COLUMN enrollment_evidence_id uuid REFERENCES source.evidence;

-- Preserve the permission and proof used by each index revision. Old receipts
-- keep an unknown proof because their original enrollment may have changed.
CREATE FUNCTION ops.stamp_index_enrollment_evidence()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    SELECT f.evidence_id INTO NEW.enrollment_evidence_id
    FROM source.index_membership_feed f JOIN source.evidence e ON e.id=f.evidence_id
    JOIN source.artifact a ON a.id=e.artifact_id JOIN source.dataset_permission p ON p.dataset_id=a.dataset_id
    WHERE f.dataset_id=NEW.dataset_id AND a.dataset_id<>f.dataset_id AND e.basis='observed'
      AND p.scope_code='internal' AND p.use_code='publish' AND p.decision='allow'
      AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp()
    FOR SHARE OF f,p;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'index membership enrollment lacks current publication permission' USING ERRCODE='42501';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION ops.stamp_index_enrollment_evidence() FROM PUBLIC;
CREATE TRIGGER stamp_index_enrollment_evidence BEFORE INSERT ON ops.index_membership_capture
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_index_enrollment_evidence();

CREATE OR REPLACE FUNCTION ops.claim_catalog_reference(output uuid, paired boolean)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    candidate bytea;
    token uuid;
    previous ops.catalog_reference_progress;
    scope uuid[];
    rights_scope uuid[];
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(output::text,130));
    SELECT CASE WHEN paired THEN ARRAY[output,r.complete_dataset,r.suspended_dataset,a.dataset_id] ELSE ARRAY[output] END
    INTO scope
    FROM source.catalog_sync_policy s
    LEFT JOIN LATERAL (SELECT * FROM source.upstox_pair_review x WHERE x.dataset_id=output ORDER BY x.edition_at DESC LIMIT 1) r ON paired
    LEFT JOIN source.evidence e ON e.id=r.evidence_id LEFT JOIN source.artifact a ON a.id=e.artifact_id
    WHERE s.dataset_id=output AND s.enabled AND NOT s.suspended AND (NOT paired OR r.edition_at IS NOT NULL);
    IF NOT FOUND THEN RETURN NULL; END IF;

    rights_scope := ARRAY(
        SELECT unnest(scope)
        UNION
        SELECT a.dataset_id FROM source.index_membership_feed f
        JOIN source.evidence e ON e.id=f.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
        WHERE f.dataset_id=output
        UNION
        SELECT a.dataset_id FROM source.fund_identity_review f
        JOIN source.evidence e ON e.id=f.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
        WHERE f.dataset_id=output AND f.effective_at<=statement_timestamp()
    );

    SELECT sha256(convert_to(jsonb_build_array(
       (SELECT jsonb_agg(jsonb_build_array(p.dataset_id,p.generation,p.enabled,p.suspended) ORDER BY p.dataset_id)
          FROM source.catalog_sync_policy p WHERE p.dataset_id=ANY(scope)),
       (SELECT jsonb_agg(jsonb_build_array(c.dataset_id,c.sha256,c.acquired_at,c.generation,p.enabled,
            c.generation=p.generation AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>statement_timestamp())
            ORDER BY c.dataset_id)
          FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING(dataset_id)
          WHERE c.dataset_id=ANY(scope)),
       (SELECT jsonb_agg(g.id ORDER BY g.id) FROM source.dataset_permission g WHERE g.dataset_id=ANY(rights_scope)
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

CREATE OR REPLACE FUNCTION ops.guard_catalog_sync_batch()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    dataset uuid;
    policy source.catalog_sync_policy;
BEGIN
    SELECT dataset_id INTO STRICT dataset FROM ops.ingestion_run WHERE id=NEW.run_id;
    SELECT * INTO policy FROM source.lock_catalog_sync_policy(dataset);
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF policy.enabled AND NOT policy.suspended AND (
        EXISTS (
            SELECT FROM ops.index_membership_capture c JOIN source.index_membership_feed f USING(dataset_id)
            JOIN source.artifact a ON a.id=NEW.artifact_id AND a.dataset_id=f.dataset_id
            JOIN source.dataset d ON d.id=f.dataset_id
            JOIN source.provider p ON p.id=d.provider_id AND p.code='nse-indices'
            JOIN source.evidence e ON e.id=f.evidence_id AND e.id=c.enrollment_evidence_id
            JOIN source.artifact proof ON proof.id=e.artifact_id
            JOIN source.dataset_permission grant_row ON grant_row.dataset_id=proof.dataset_id
              AND grant_row.scope_code='internal' AND grant_row.use_code='publish' AND grant_row.decision='allow'
              AND upper_inf(grant_row.recorded_during) AND grant_row.effective_during @> clock_timestamp()
            WHERE c.run_id=NEW.run_id AND f.dataset_id=dataset AND a.format_version='nse-index-members-v1'
              AND NEW.accepted_count=f.expected_members AND NEW.accepted_count>=policy.minimum_full_rows
              AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,a.captured_at,c.generation)
            FOR SHARE OF f,grant_row
        ) OR (
            EXISTS (SELECT FROM source.artifact a WHERE a.id=NEW.artifact_id AND a.format_version='upstox-pair-manifest-v1')
            AND ops.lock_upstox_pair(NEW.run_id,dataset,policy.minimum_full_rows)
        ) OR ops.lock_fund_reference_capture(NEW.run_id,NEW.artifact_id,dataset,policy.minimum_full_rows)
    ) THEN
        RETURN NEW;
    END IF;
    IF NOT policy.enabled OR policy.suspended OR NOT EXISTS (
        SELECT FROM ops.catalog_sync_attempt a
        JOIN source.artifact f ON f.id=NEW.artifact_id AND f.dataset_id=a.dataset_id
        JOIN ops.equity_import_manifest m ON m.run_id=a.run_id
        JOIN source.artifact c ON c.id=m.crosswalk_artifact_id
        WHERE a.run_id=NEW.run_id AND a.dataset_id=dataset AND a.status='running'
          AND a.policy_generation=policy.generation AND a.snapshot_kind<>'partial'
          AND a.candidate_rows=NEW.accepted_count AND a.effective_at=m.effective_at
          AND a.source_revision=f.source_revision AND a.format_version=f.format_version
          AND a.expected_sha256=f.sha256 AND a.expected_crosswalk_sha256=c.sha256
          AND source.lock_catalog_sync_permissions(dataset,c.dataset_id)
    ) THEN
        RAISE EXCEPTION 'managed dataset publication requires a current validated attempt' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
