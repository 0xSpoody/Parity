CREATE TABLE source.catalog_sync_policy (
    dataset_id uuid PRIMARY KEY REFERENCES source.dataset,
    enabled boolean NOT NULL,
    suspended boolean NOT NULL,
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    minimum_full_rows bigint NOT NULL CHECK (minimum_full_rows > 0),
    maximum_drop_percent smallint NOT NULL CHECK (maximum_drop_percent BETWEEN 0 AND 25),
    maximum_inactive_rows bigint NOT NULL CHECK (maximum_inactive_rows BETWEEN 0 AND 1000),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ops.catalog_sync_attempt (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.catalog_sync_policy,
    policy_generation bigint NOT NULL CHECK (policy_generation > 0),
    source_revision reference.code NOT NULL,
    format_version reference.code NOT NULL,
    snapshot_kind text NOT NULL CHECK (snapshot_kind IN ('full','partial','incremental','event')),
    expected_sha256 bytea NOT NULL CHECK (octet_length(expected_sha256) = 32),
    expected_crosswalk_sha256 bytea NOT NULL CHECK (octet_length(expected_crosswalk_sha256) = 32),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    observed_at timestamptz NOT NULL CHECK (isfinite(observed_at)),
    acquired_at timestamptz NOT NULL CHECK (isfinite(acquired_at) AND acquired_at >= observed_at),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running' CHECK (status IN ('running','published','replayed','rejected')),
    run_id uuid UNIQUE,
    publication_version bigint REFERENCES ops.publication_batch (publication_version),
    candidate_rows bigint CHECK (candidate_rows >= 0),
    failure text CHECK (length(failure) BETWEEN 1 AND 1000),
    FOREIGN KEY (run_id, dataset_id) REFERENCES ops.ingestion_run (id, dataset_id),
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CHECK ((status IN ('published','replayed')) = (publication_version IS NOT NULL)),
    CHECK (status NOT IN ('published','replayed') OR (candidate_rows IS NOT NULL AND run_id IS NOT NULL)),
    CHECK ((status = 'rejected') = (failure IS NOT NULL))
);

CREATE INDEX catalog_sync_attempt_dataset_status
    ON ops.catalog_sync_attempt (dataset_id, recorded_at DESC);
CREATE INDEX catalog_sync_attempt_last_full
    ON ops.catalog_sync_attempt (dataset_id, publication_version DESC)
    WHERE status = 'published' AND snapshot_kind = 'full';

CREATE FUNCTION source.lock_catalog_sync_policy(requested_dataset uuid)
RETURNS SETOF source.catalog_sync_policy LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
    SELECT * FROM source.catalog_sync_policy WHERE dataset_id = requested_dataset FOR UPDATE;
$$;

CREATE FUNCTION source.lock_catalog_sync_permissions(first_dataset uuid, second_dataset uuid)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT count(*) = 8 AND coalesce(bool_and(decision = 'allow'), false)
    FROM (
        SELECT decision FROM source.dataset_permission
        WHERE dataset_id IN (first_dataset, second_dataset)
          AND use_code IN ('ingest','retain','publish','display') AND scope_code = 'internal'
          AND upper_inf(recorded_during) AND effective_during @> statement_timestamp()
        ORDER BY id FOR SHARE
    ) grants;
$$;

CREATE FUNCTION ops.guard_catalog_sync_batch()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    dataset uuid;
    policy source.catalog_sync_policy;
BEGIN
    SELECT dataset_id INTO STRICT dataset FROM ops.ingestion_run WHERE id = NEW.run_id;
    SELECT * INTO policy FROM source.lock_catalog_sync_policy(dataset);
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF NOT policy.enabled OR policy.suspended OR NOT EXISTS (
        SELECT FROM ops.catalog_sync_attempt a
        JOIN source.artifact f ON f.id = NEW.artifact_id AND f.dataset_id = a.dataset_id
        JOIN ops.equity_import_manifest m ON m.run_id = a.run_id
        JOIN source.artifact c ON c.id = m.crosswalk_artifact_id
        WHERE a.run_id = NEW.run_id AND a.dataset_id = dataset AND a.status = 'running'
          AND a.policy_generation = policy.generation AND a.snapshot_kind <> 'partial'
          AND a.candidate_rows = NEW.accepted_count AND a.effective_at = m.effective_at
          AND a.source_revision = f.source_revision AND a.format_version = f.format_version
          AND a.expected_sha256 = f.sha256 AND a.expected_crosswalk_sha256 = c.sha256
          AND source.lock_catalog_sync_permissions(dataset, c.dataset_id)
    ) THEN
        RAISE EXCEPTION 'managed dataset publication requires a current validated attempt'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_catalog_sync_batch BEFORE INSERT ON ops.publication_batch
    FOR EACH ROW EXECUTE FUNCTION ops.guard_catalog_sync_batch();

REVOKE ALL ON FUNCTION ops.guard_catalog_sync_batch() FROM PUBLIC;
REVOKE ALL ON FUNCTION source.lock_catalog_sync_policy(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION source.lock_catalog_sync_policy(uuid) TO parity_ingest;
REVOKE ALL ON FUNCTION source.lock_catalog_sync_permissions(uuid,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION source.lock_catalog_sync_permissions(uuid,uuid) TO parity_ingest;
GRANT SELECT ON source.catalog_sync_policy TO parity_ingest;
GRANT SELECT, INSERT ON ops.catalog_sync_attempt TO parity_ingest;
GRANT UPDATE (finished_at,status,run_id,publication_version,candidate_rows,failure)
    ON ops.catalog_sync_attempt TO parity_ingest;

-- Use verified registry naming for managed equities. Each venue keeps
-- its own symbol, source assertions and evidence.
CREATE OR REPLACE FUNCTION instrument.resolve_equity(
    requested_isin text, requested_registry uuid, issuer_key text, legal_name text, display_name text,
    share_form text, share_class reference.code, paid_status text, effective_at timestamptz,
    assertion_evidence uuid, issuer_evidence uuid
)
RETURNS TABLE (instrument_id uuid, outcome text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    publication ops.publication_head := ops.current_publication();
    locator text;
    issuer_at_key uuid;
    equity_at_isin uuid;
    assignment_matches boolean;
    isin_namespace uuid;
    rejection text;
    managed boolean;
    manifest_crosswalk uuid;
    later_assignment instrument.identifier_assignment;
BEGIN
    SELECT e.locator, a.id IS NOT NULL, m.crosswalk_artifact_id
    INTO locator, managed, manifest_crosswalk
    FROM source.evidence e
    JOIN ops.ingestion_run r ON r.artifact_id = e.artifact_id
    LEFT JOIN ops.catalog_sync_attempt a ON a.run_id = r.id AND a.status = 'running'
    LEFT JOIN ops.equity_import_manifest m ON m.run_id = r.id
    WHERE r.id = publication.active_run_id AND e.id = assertion_evidence;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'equity assertion needs evidence from the run artifact' USING ERRCODE = '23514';
    END IF;

    IF NOT coalesce(instrument.is_valid_isin(requested_isin), false) THEN
        rejection := 'invalid-isin';
    ELSIF requested_registry IS NULL OR NOT EXISTS (SELECT FROM instrument.issuer_registry WHERE id = requested_registry)
        OR issuer_key IS NULL OR octet_length(issuer_key) NOT BETWEEN 1 AND 255 OR btrim(issuer_key) <> issuer_key
        OR NOT EXISTS (SELECT FROM source.evidence WHERE id = issuer_evidence
            AND (NOT managed OR artifact_id = manifest_crosswalk)) THEN
        rejection := 'unverified-issuer';
    ELSIF share_form IS NULL OR share_form NOT IN ('ordinary', 'preference')
        OR paid_status IS NULL OR paid_status NOT IN ('fully_paid', 'partly_paid', 'unknown')
        OR nullif(btrim(legal_name), '') IS NULL OR nullif(btrim(display_name), '') IS NULL
        OR NOT coalesce(isfinite(effective_at), false) THEN
        rejection := 'incomplete-equity';
    ELSE
        SELECT i.issuer_id INTO issuer_at_key FROM instrument.issuer_identity i
        WHERE i.registry_id = requested_registry AND i.value = issuer_key;
        SELECT i.instrument_id INTO equity_at_isin FROM instrument.isin_identity i WHERE i.isin = requested_isin;
        IF equity_at_isin IS NOT NULL THEN
            SELECT EXISTS (
                SELECT FROM instrument.issued_security s JOIN instrument.equity_detail e USING (instrument_id)
                JOIN instrument.identifier_assignment a USING (instrument_id)
                WHERE s.instrument_id = equity_at_isin AND s.issuer_id = issuer_at_key
                  AND a.standard = 'isin' AND a.value = requested_isin AND upper_inf(a.recorded_during)
                  AND a.effective_during @> effective_at
                  AND e.share_form = resolve_equity.share_form
                  AND e.share_class IS NOT DISTINCT FROM resolve_equity.share_class
                  AND e.paid_status = resolve_equity.paid_status
            ) INTO assignment_matches;
            IF assignment_matches THEN
                RETURN QUERY SELECT equity_at_isin, 'matched'::text;
                RETURN;
            END IF;
            -- An earlier verified observation from an independent feed may precede
            -- the first known date of this permanent ISIN. Extend only a single open
            -- assignment with exactly matching issuer and issue attributes.
            IF managed THEN
                SELECT a.* INTO later_assignment
                FROM instrument.identifier_assignment a
                JOIN instrument.issued_security s USING (instrument_id)
                JOIN instrument.equity_detail e USING (instrument_id)
                WHERE s.instrument_id = equity_at_isin AND s.issuer_id = issuer_at_key
                  AND a.standard = 'isin' AND a.value = requested_isin
                  AND upper_inf(a.recorded_during) AND upper_inf(a.effective_during)
                  AND lower(a.effective_during) > effective_at
                  AND e.share_form = resolve_equity.share_form
                  AND e.share_class IS NOT DISTINCT FROM resolve_equity.share_class
                  AND e.paid_status = resolve_equity.paid_status
                  AND NOT EXISTS (
                      SELECT FROM instrument.identifier_assignment prior
                      WHERE prior.namespace_id = a.namespace_id AND prior.value = a.value
                        AND prior.id <> a.id AND upper_inf(prior.recorded_during)
                  );
                IF FOUND THEN
                    UPDATE instrument.identifier_assignment
                    SET recorded_during = tstzrange(lower(recorded_during), publication.recorded_at, '[)')
                    WHERE id = later_assignment.id;
                    INSERT INTO instrument.identifier_assignment
                        (namespace_id, scope_kind, target_kind, value, instrument_id, effective_during, evidence_id)
                    VALUES (later_assignment.namespace_id, 'global', 'security', requested_isin, equity_at_isin,
                        tstzrange(effective_at, NULL, '[)'), assertion_evidence);
                    RETURN QUERY SELECT equity_at_isin, 'matched'::text;
                    RETURN;
                END IF;
            END IF;
            rejection := 'conflicting-identity';
        END IF;
    END IF;

    IF rejection IS NOT NULL THEN
        INSERT INTO ops.rejected_record (run_id, locator, reason_code, detail)
        VALUES (publication.active_run_id, locator, rejection, 'Canonical equity resolution requires review')
        ON CONFLICT DO NOTHING;
        RETURN QUERY SELECT NULL::uuid, 'quarantined'::text;
        RETURN;
    END IF;

    SELECT id INTO STRICT isin_namespace FROM instrument.identifier_namespace WHERE standard = 'isin';
    IF issuer_at_key IS NULL THEN
        issuer_at_key := gen_random_uuid();
        INSERT INTO instrument.issuer (id, entity_key, legal_name, evidence_id)
        VALUES (issuer_at_key, 'entity-' || issuer_at_key, legal_name, issuer_evidence);
        INSERT INTO instrument.issuer_identity (registry_id, value, issuer_id, evidence_id)
        VALUES (requested_registry, issuer_key, issuer_at_key, issuer_evidence);
    END IF;
    equity_at_isin := gen_random_uuid();
    INSERT INTO instrument.instrument (id, kind, display_name, evidence_id)
    VALUES (equity_at_isin, 'equity',
        CASE WHEN managed THEN legal_name ELSE display_name END,
        CASE WHEN managed THEN issuer_evidence ELSE assertion_evidence END);
    INSERT INTO instrument.issued_security (instrument_id, kind, issuer_id, issue_key, evidence_id)
    VALUES (equity_at_isin, 'equity', issuer_at_key, 'issue-' || equity_at_isin, assertion_evidence);
    INSERT INTO instrument.equity_detail (instrument_id, share_form, share_class, paid_status, evidence_id)
    VALUES (equity_at_isin, share_form, share_class, paid_status, assertion_evidence);
    INSERT INTO instrument.identifier_assignment
        (namespace_id, scope_kind, target_kind, value, instrument_id, effective_during, evidence_id)
    VALUES (isin_namespace, 'global', 'security', requested_isin, equity_at_isin,
        tstzrange(effective_at, NULL, '[)'), assertion_evidence);
    RETURN QUERY SELECT equity_at_isin, 'created'::text;
END;
$$;
