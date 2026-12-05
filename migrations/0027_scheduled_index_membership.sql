CREATE TABLE source.index_membership_feed (
    dataset_id uuid PRIMARY KEY REFERENCES source.dataset,
    benchmark_id uuid NOT NULL UNIQUE REFERENCES instrument.benchmark,
    segment_id uuid NOT NULL REFERENCES reference.segment,
    expected_members integer NOT NULL CHECK (expected_members BETWEEN 1 AND 1000),
    evidence_id uuid NOT NULL REFERENCES source.evidence
);
GRANT SELECT ON source.index_membership_feed TO parity_ingest;

CREATE TABLE ops.index_membership_capture (
    run_id uuid PRIMARY KEY REFERENCES ops.ingestion_run,
    dataset_id uuid NOT NULL REFERENCES source.index_membership_feed,
    generation bigint NOT NULL CHECK (generation > 0),
    UNIQUE (run_id, dataset_id),
    FOREIGN KEY (run_id,dataset_id) REFERENCES ops.ingestion_run(id,dataset_id)
);
GRANT INSERT ON ops.index_membership_capture TO parity_ingest;

-- Recheck the worker's observed generation, permissions and exact bytes at commit.
CREATE FUNCTION ops.current_catalog_capture(dataset uuid,digest bytea,bytes bigint,captured timestamptz,expected_generation bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    input_kind text;
BEGIN
    SELECT policy.input_kind INTO input_kind
    FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy policy USING(dataset_id)
    WHERE c.dataset_id=dataset AND policy.enabled AND c.generation=policy.generation
      AND c.generation=expected_generation AND c.sha256=digest AND c.byte_size=bytes AND c.acquired_at=captured
      AND c.last_verified_at+make_interval(secs=>policy.freshness_seconds)>clock_timestamp()
    FOR SHARE OF c;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    RETURN source.catalog_acquisition_allowed(dataset,input_kind) AND (
        SELECT count(*)=4 AND coalesce(bool_and(decision='allow'),false) FROM (
            SELECT decision FROM source.dataset_permission
            WHERE dataset_id=dataset AND scope_code='internal' AND use_code IN ('ingest','retain','publish','display')
              AND upper_inf(recorded_during) AND effective_during @> clock_timestamp()
            ORDER BY id FOR SHARE
        ) rights
    );
END;
$$;
REVOKE ALL ON FUNCTION ops.current_catalog_capture(uuid,bytea,bigint,timestamptz,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.current_catalog_capture(uuid,bytea,bigint,timestamptz,bigint) TO parity_ingest;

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
    IF policy.enabled AND NOT policy.suspended AND EXISTS (
        SELECT FROM ops.index_membership_capture c JOIN source.index_membership_feed f USING(dataset_id)
        JOIN source.artifact a ON a.id=NEW.artifact_id AND a.dataset_id=f.dataset_id
        JOIN source.dataset d ON d.id=f.dataset_id
        JOIN source.provider p ON p.id=d.provider_id AND p.code='nse-indices'
        WHERE c.run_id=NEW.run_id AND f.dataset_id=dataset AND a.format_version='nse-index-members-v1'
          AND NEW.accepted_count=f.expected_members AND NEW.accepted_count>=policy.minimum_full_rows
          AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,a.captured_at,c.generation)
        FOR SHARE OF f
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
