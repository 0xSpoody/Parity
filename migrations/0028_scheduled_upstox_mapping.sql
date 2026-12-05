CREATE TABLE source.upstox_pair_review (
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    edition_at timestamptz NOT NULL CHECK (isfinite(edition_at)),
    complete_dataset uuid NOT NULL REFERENCES source.dataset,
    suspended_dataset uuid NOT NULL REFERENCES source.dataset,
    complete_sha256 bytea NOT NULL CHECK (octet_length(complete_sha256)=32),
    suspended_sha256 bytea NOT NULL CHECK (octet_length(suspended_sha256)=32),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_id,edition_at),
    CHECK (num_nonnulls(dataset_id,complete_dataset,suspended_dataset)=3
       AND dataset_id<>complete_dataset AND dataset_id<>suspended_dataset AND complete_dataset<>suspended_dataset)
);
GRANT SELECT ON source.upstox_pair_review TO parity_ingest;

CREATE TABLE ops.upstox_pair_capture (
    run_id uuid PRIMARY KEY,
    dataset_id uuid NOT NULL,
    edition_at timestamptz NOT NULL,
    complete_acquired_at timestamptz NOT NULL,
    complete_generation bigint NOT NULL CHECK (complete_generation>0),
    complete_bytes bigint NOT NULL CHECK (complete_bytes BETWEEN 1 AND 8388608),
    suspended_acquired_at timestamptz NOT NULL,
    suspended_generation bigint NOT NULL CHECK (suspended_generation>0),
    suspended_bytes bigint NOT NULL CHECK (suspended_bytes BETWEEN 1 AND 8388608),
    candidates bigint NOT NULL CHECK (candidates>0),
    FOREIGN KEY (run_id,dataset_id) REFERENCES ops.ingestion_run(id,dataset_id),
    FOREIGN KEY (dataset_id,edition_at) REFERENCES source.upstox_pair_review(dataset_id,edition_at)
);
GRANT INSERT ON ops.upstox_pair_capture TO parity_ingest;

CREATE FUNCTION ops.lock_upstox_pair(run uuid, dataset uuid, minimum_rows bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM ops.upstox_pair_capture c JOIN source.upstox_pair_review r USING(dataset_id,edition_at)
        JOIN source.evidence e ON e.id=r.evidence_id AND e.basis='observed'
        JOIN source.artifact proof ON proof.id=e.artifact_id AND proof.dataset_id NOT IN (dataset,r.complete_dataset,r.suspended_dataset)
        JOIN source.dataset tail ON tail.id=r.dataset_id AND tail.code='instrument-master'
        JOIN source.provider p ON p.id=tail.provider_id AND p.code='upstox'
        JOIN source.dataset full_capture ON full_capture.id=r.complete_dataset
            AND full_capture.provider_id=p.id AND full_capture.code='instruments-complete'
        JOIN source.dataset suspended ON suspended.id=r.suspended_dataset
            AND suspended.provider_id=p.id AND suspended.code='instruments-suspended'
        WHERE c.run_id=run AND r.dataset_id=dataset AND c.candidates>=minimum_rows
          AND r.edition_at<=statement_timestamp()
          AND NOT EXISTS (SELECT FROM source.upstox_pair_review newer WHERE newer.dataset_id=dataset AND newer.edition_at>r.edition_at)
          AND ops.current_catalog_capture(r.complete_dataset,r.complete_sha256,c.complete_bytes,
              c.complete_acquired_at,c.complete_generation)
          AND ops.current_catalog_capture(r.suspended_dataset,r.suspended_sha256,c.suspended_bytes,
              c.suspended_acquired_at,c.suspended_generation)
          AND source.lock_catalog_sync_permissions(dataset,proof.dataset_id)
        FOR SHARE OF r
    );
$$;
REVOKE ALL ON FUNCTION ops.lock_upstox_pair(uuid,uuid,bigint) FROM PUBLIC;

-- Preserve the managed equity and native index checks; the pair is a third
-- publication contract with independent evidence and current captures.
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
        )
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
