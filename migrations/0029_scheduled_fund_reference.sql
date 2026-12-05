CREATE TABLE ops.fund_reference_capture (
    run_id uuid PRIMARY KEY,
    dataset_id uuid NOT NULL REFERENCES source.catalog_sync_policy,
    generation bigint NOT NULL CHECK (generation>0),
    observations bigint NOT NULL CHECK (observations>0),
    FOREIGN KEY (run_id,dataset_id) REFERENCES ops.ingestion_run(id,dataset_id)
);
GRANT INSERT ON ops.fund_reference_capture TO parity_ingest;

CREATE FUNCTION ops.lock_fund_reference_capture(run uuid, artifact uuid, dataset uuid, minimum_rows bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM ops.fund_reference_capture c JOIN source.artifact a ON a.id=artifact AND a.dataset_id=c.dataset_id
        JOIN source.dataset d ON d.id=c.dataset_id JOIN source.provider p ON p.id=d.provider_id
        WHERE c.run_id=run AND c.dataset_id=dataset AND c.observations>=minimum_rows
          AND p.code='amfi' AND d.code='scheme-data' AND a.format_version='amfi-schemes-v1'
          AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,a.captured_at,c.generation)
    );
$$;
REVOKE ALL ON FUNCTION ops.lock_fund_reference_capture(uuid,uuid,uuid,bigint) FROM PUBLIC;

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
            WHERE c.run_id=NEW.run_id AND f.dataset_id=dataset AND a.format_version='nse-index-members-v1'
              AND NEW.accepted_count=f.expected_members AND NEW.accepted_count>=policy.minimum_full_rows
              AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,a.captured_at,c.generation)
            FOR SHARE OF f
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
