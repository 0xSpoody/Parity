CREATE TABLE instrument.security_identity_correction (
    publication_version bigint PRIMARY KEY REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    case_id uuid NOT NULL,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    recorded_at timestamptz NOT NULL,
    action text NOT NULL CHECK (action IN ('split','merge','issuer','reverse')),
    reverses bigint UNIQUE REFERENCES instrument.security_identity_correction,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    actor name NOT NULL DEFAULT session_user,
    manifest jsonb NOT NULL CHECK (jsonb_typeof(manifest)='object'),
    CHECK ((action='reverse')=(reverses IS NOT NULL)),
    CHECK (reverses IS NULL OR reverses<publication_version)
);

CREATE INDEX security_identity_correction_case ON instrument.security_identity_correction(case_id);

CREATE TABLE instrument.security_identity_edge (
    publication_version bigint NOT NULL REFERENCES instrument.security_identity_correction,
    original uuid NOT NULL REFERENCES instrument.issued_security(instrument_id),
    target uuid NOT NULL REFERENCES instrument.issued_security(instrument_id),
    PRIMARY KEY(publication_version,original,target),
    CHECK (original<>target)
);
CREATE INDEX security_identity_edge_original ON instrument.security_identity_edge(original,publication_version);
CREATE INDEX security_identity_edge_target ON instrument.security_identity_edge(target,publication_version);

CREATE TABLE instrument.security_issuer_edge (
    publication_version bigint NOT NULL REFERENCES instrument.security_identity_correction,
    instrument_id uuid NOT NULL REFERENCES instrument.issued_security,
    original uuid NOT NULL REFERENCES instrument.issuer,
    target uuid NOT NULL REFERENCES instrument.issuer,
    PRIMARY KEY(publication_version,instrument_id),
    CHECK (original<>target)
);
CREATE INDEX security_issuer_edge_instrument ON instrument.security_issuer_edge(instrument_id,publication_version);

CREATE TRIGGER stamp_security_identity_correction BEFORE INSERT ON instrument.security_identity_correction
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE FUNCTION instrument.active_security_identity_corrections(at_time timestamptz,known_at timestamptz)
RETURNS SETOF bigint LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT c.publication_version FROM instrument.security_identity_correction c
    WHERE c.reverses IS NULL AND c.effective_at<=at_time AND c.recorded_at<=known_at
      AND NOT EXISTS (SELECT FROM instrument.security_identity_correction r
        WHERE r.reverses=c.publication_version AND r.effective_at<=at_time AND r.recorded_at<=known_at);
$$;

CREATE FUNCTION instrument.security_issuer_at(subject uuid,at_time timestamptz,known_at timestamptz)
RETURNS uuid LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT coalesce((SELECT e.target FROM instrument.security_issuer_edge e
        JOIN instrument.security_identity_correction c USING(publication_version)
        JOIN instrument.active_security_identity_corrections(at_time,known_at) v(publication_version) USING(publication_version)
        WHERE e.instrument_id=subject ORDER BY c.effective_at DESC,c.publication_version DESC LIMIT 1),u.issuer_id)
    FROM instrument.issued_security u WHERE u.instrument_id=subject;
$$;

CREATE FUNCTION instrument.security_identity_superseded(subject uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (SELECT FROM instrument.security_identity_edge e
        JOIN instrument.active_security_identity_corrections(statement_timestamp(),statement_timestamp()) v(publication_version)
        USING(publication_version) WHERE e.original=subject);
$$;

CREATE FUNCTION instrument.security_issuer_corrections_at(at_time timestamptz,known_at timestamptz)
RETURNS TABLE(instrument_id uuid,target uuid) LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT DISTINCT ON (e.instrument_id) e.instrument_id,e.target FROM instrument.security_issuer_edge e
    JOIN instrument.security_identity_correction c USING(publication_version)
    JOIN instrument.active_security_identity_corrections(at_time,known_at) v(publication_version) USING(publication_version)
    ORDER BY e.instrument_id,c.effective_at DESC,c.publication_version DESC;
$$;

REVOKE ALL ON FUNCTION instrument.active_security_identity_corrections(timestamptz,timestamptz),
    instrument.security_issuer_at(uuid,timestamptz,timestamptz), instrument.security_identity_superseded(uuid),
    instrument.security_issuer_corrections_at(timestamptz,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.security_issuer_at(uuid,timestamptz,timestamptz),
    instrument.security_identity_superseded(uuid), instrument.security_issuer_corrections_at(timestamptz,timestamptz) TO parity_app;

CREATE OR REPLACE FUNCTION instrument.check_identity_clearance()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.decision='release' AND EXISTS (
        SELECT FROM (
            SELECT case_id,effective_at,evidence_id FROM instrument.listing_identity_correction
            UNION ALL SELECT case_id,effective_at,evidence_id FROM instrument.security_identity_correction
        ) c
        JOIN source.evidence e ON e.id=c.evidence_id
        JOIN source.evidence v ON v.id=NEW.evidence_id
        WHERE c.case_id=NEW.case_id AND (e.artifact_id=v.artifact_id OR NEW.effective_at<c.effective_at)
    ) THEN
        RAISE EXCEPTION 'identity correction requires independent clearance evidence and an effective release at or after the correction' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- Reconcile the issuer known to this publication on the assertion's effective date.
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
                WHERE s.instrument_id = equity_at_isin
                  AND instrument.security_issuer_at(s.instrument_id,effective_at,publication.recorded_at) = issuer_at_key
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
                WHERE s.instrument_id = equity_at_isin
                  AND instrument.security_issuer_at(s.instrument_id,effective_at,publication.recorded_at) = issuer_at_key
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
