CREATE TABLE ops.reviewed_fund_event (
    run_id uuid PRIMARY KEY REFERENCES ops.ingestion_run,
    evidence_id uuid NOT NULL UNIQUE REFERENCES source.evidence,
    subject_id uuid NOT NULL,
    scheme_id uuid NOT NULL REFERENCES instrument.fund_scheme,
    subject_kind text NOT NULL CHECK (subject_kind IN ('scheme','listing','withdrawal')),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    observed_at timestamptz NOT NULL CHECK (isfinite(observed_at)),
    supersedes uuid REFERENCES source.evidence,
    assertion jsonb NOT NULL CHECK (jsonb_typeof(assertion)='object'),
    CHECK (supersedes IS DISTINCT FROM evidence_id)
);
CREATE INDEX reviewed_fund_event_timeline
    ON ops.reviewed_fund_event (subject_id,effective_at);
CREATE INDEX reviewed_fund_event_scheme ON ops.reviewed_fund_event (scheme_id,effective_at);
GRANT SELECT ON ops.reviewed_fund_event TO parity_ingest;

CREATE FUNCTION ops.lock_reviewed_fund_event(run uuid, artifact uuid, dataset uuid)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM ops.reviewed_fund_event r JOIN source.evidence e ON e.id=r.evidence_id AND e.basis='observed'
        JOIN source.artifact a ON a.id=e.artifact_id AND a.id=artifact AND a.dataset_id=dataset
        JOIN source.dataset d ON d.id=a.dataset_id JOIN source.provider v ON v.id=d.provider_id
        WHERE r.run_id=run AND a.source_published_at<=r.observed_at AND r.observed_at<=a.captured_at
          AND a.captured_at<=clock_timestamp() AND r.effective_at<=clock_timestamp()
          AND (v.code,d.code,r.subject_kind) IN (
              ('amfi','scheme-corrections','scheme'),('nse','etf-listing-corrections','listing'),
              ('nse','etf-listing-notices','withdrawal'))
    ) AND (SELECT count(*)=4 FROM (
        SELECT p.id FROM source.dataset_permission p WHERE p.dataset_id=dataset AND p.scope_code='internal'
          AND p.use_code IN ('ingest','retain','publish','display') AND p.decision='allow'
          AND upper_inf(p.recorded_during) AND p.effective_during @> clock_timestamp()
        ORDER BY p.id FOR SHARE
    ) grants);
$$;
REVOKE ALL ON FUNCTION ops.lock_reviewed_fund_event(uuid,uuid,uuid) FROM PUBLIC;

-- This guard also applies to a notice dataset without a transport checkpoint.
CREATE FUNCTION ops.guard_reviewed_fund_event_publication()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    policy source.catalog_sync_policy;
    dataset uuid;
BEGIN
    SELECT a.dataset_id INTO dataset FROM source.artifact a JOIN source.dataset d ON d.id=a.dataset_id
    WHERE a.id=NEW.artifact_id AND d.code IN ('scheme-corrections','etf-listing-corrections','etf-listing-notices');
    IF FOUND THEN
        SELECT * INTO policy FROM source.lock_catalog_sync_policy(dataset);
        IF NOT FOUND OR NOT policy.enabled OR policy.suspended OR NEW.accepted_count<>1
           OR NOT ops.lock_reviewed_fund_event(NEW.run_id,NEW.artifact_id,dataset) THEN
            RAISE EXCEPTION 'reviewed fund event requires permitted authoritative evidence' USING ERRCODE='42501';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION ops.guard_reviewed_fund_event_publication() FROM PUBLIC;
CREATE TRIGGER guard_reviewed_fund_event_publication BEFORE INSERT ON ops.publication_batch
    FOR EACH ROW EXECUTE FUNCTION ops.guard_reviewed_fund_event_publication();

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
        ) OR ops.lock_reviewed_fund_event(NEW.run_id,NEW.artifact_id,dataset)
          OR ops.lock_fund_reference_capture(NEW.run_id,NEW.artifact_id,dataset,policy.minimum_full_rows)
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
