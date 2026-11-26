CREATE FUNCTION instrument.is_valid_isin(value text)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog AS $$
DECLARE
    digits text := '';
    character_code integer;
    digit integer;
    total integer := 0;
    double_digit boolean := false;
BEGIN
    IF octet_length(value) <> 12 OR value COLLATE "C" !~ '^[A-Z]{2}[A-Z0-9]{9}[0-9]$' THEN
        RETURN false;
    END IF;
    FOR position IN 1..12 LOOP
        character_code := ascii(substr(value, position, 1));
        digits := digits || CASE WHEN character_code >= 65 THEN (character_code - 55)::text
            ELSE substr(value, position, 1) END;
    END LOOP;
    FOR position IN REVERSE length(digits)..1 LOOP
        digit := ascii(substr(digits, position, 1)) - 48;
        IF double_digit THEN
            digit := digit * 2;
        END IF;
        total := total + digit / 10 + digit % 10;
        double_digit := NOT double_digit;
    END LOOP;
    RETURN total % 10 = 0;
END;
$$;

ALTER TABLE instrument.identifier_namespace
    ADD COLUMN standard text NOT NULL DEFAULT 'generic';
UPDATE instrument.identifier_namespace SET standard = 'isin' WHERE lower(code) = 'isin';
ALTER TABLE instrument.identifier_namespace
    ADD CHECK (standard IN ('generic', 'isin', 'symbol_series')),
    ADD CHECK ((lower(code) = 'isin') = (standard = 'isin')),
    ADD CHECK (standard <> 'isin' OR (scope_kind = 'global' AND target_kind = 'security')),
    ADD CHECK (standard <> 'symbol_series' OR (scope_kind = 'segment' AND target_kind = 'listing')),
    ADD UNIQUE (id, standard);
CREATE UNIQUE INDEX identifier_namespace_one_isin_idx ON instrument.identifier_namespace (standard) WHERE standard = 'isin';

ALTER TABLE instrument.identifier_assignment
    ADD COLUMN standard text NOT NULL DEFAULT 'generic',
    ADD COLUMN series_code reference.code;
UPDATE instrument.identifier_assignment a SET standard = n.standard
FROM instrument.identifier_namespace n WHERE n.id = a.namespace_id AND n.standard = 'isin';

CREATE TABLE instrument.isin_identity (
    isin text COLLATE "C" PRIMARY KEY CHECK (instrument.is_valid_isin(isin)),
    instrument_id uuid NOT NULL REFERENCES instrument.issued_security
);

-- A bad legacy checksum or recycled ISIN aborts this migration. Preserve the source data for review.
INSERT INTO instrument.isin_identity (isin, instrument_id)
SELECT DISTINCT value, instrument_id FROM instrument.identifier_assignment WHERE standard = 'isin';

ALTER TABLE instrument.isin_identity ADD UNIQUE (isin, instrument_id);
ALTER TABLE instrument.identifier_assignment
    ADD COLUMN isin_value text COLLATE "C" GENERATED ALWAYS AS (
        CASE WHEN standard = 'isin' THEN value END
    ) STORED,
    ADD FOREIGN KEY (namespace_id, standard) REFERENCES instrument.identifier_namespace (id, standard),
    ADD FOREIGN KEY (isin_value, instrument_id) REFERENCES instrument.isin_identity (isin, instrument_id),
    ADD CHECK ((standard = 'symbol_series') = (series_code IS NOT NULL)),
    ADD CONSTRAINT identifier_assignment_one_isin_at_a_time
        EXCLUDE USING gist (instrument_id WITH =, effective_during WITH &&, recorded_during WITH &&)
        WHERE (standard = 'isin');

DO $$
DECLARE
    old_constraint name;
BEGIN
    SELECT conname INTO STRICT old_constraint FROM pg_constraint
    WHERE conrelid = 'instrument.identifier_assignment'::regclass AND contype = 'x'
      AND pg_get_constraintdef(oid) LIKE '%scope_key WITH =%';
    EXECUTE format('ALTER TABLE instrument.identifier_assignment DROP CONSTRAINT %I', old_constraint);
END
$$;

ALTER TABLE instrument.identifier_assignment ADD CONSTRAINT identifier_assignment_scoped_value_excl
    EXCLUDE USING gist (namespace_id WITH =, scope_key WITH =, value WITH =,
        (coalesce(series_code::text, '') COLLATE "C") WITH =, effective_during WITH &&, recorded_during WITH &&);

CREATE FUNCTION instrument.bind_identifier()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    SELECT standard INTO NEW.standard FROM instrument.identifier_namespace WHERE id = NEW.namespace_id;
    IF NEW.standard = 'isin' THEN
        IF NOT instrument.is_valid_isin(NEW.value) THEN
            RAISE EXCEPTION 'invalid ISIN format or checksum' USING ERRCODE = '23514';
        END IF;
        INSERT INTO instrument.isin_identity (isin, instrument_id) VALUES (NEW.value, NEW.instrument_id)
        ON CONFLICT (isin) DO NOTHING;
        IF NOT EXISTS (SELECT FROM instrument.isin_identity
            WHERE isin = NEW.value AND instrument_id = NEW.instrument_id) THEN
            RAISE EXCEPTION 'ISIN already belongs to a different permanent instrument' USING ERRCODE = '23505';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER bind_identifier BEFORE INSERT ON instrument.identifier_assignment
    FOR EACH ROW EXECUTE FUNCTION instrument.bind_identifier();

CREATE TABLE instrument.issuer_registry (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    authority_id uuid NOT NULL REFERENCES source.provider,
    code reference.code NOT NULL,
    jurisdiction text COLLATE "C" NOT NULL UNIQUE CHECK (jurisdiction ~ '^[A-Z]{2}$'),
    UNIQUE (authority_id, code)
);

CREATE TABLE instrument.issuer_identity (
    registry_id uuid NOT NULL REFERENCES instrument.issuer_registry,
    value text COLLATE "C" NOT NULL CHECK (octet_length(value) BETWEEN 1 AND 255 AND btrim(value) = value),
    issuer_id uuid NOT NULL REFERENCES instrument.issuer,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch (publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (registry_id, value),
    UNIQUE (issuer_id, registry_id)
);

CREATE TABLE instrument.equity_detail (
    instrument_id uuid PRIMARY KEY,
    kind text GENERATED ALWAYS AS ('equity') STORED,
    share_form text NOT NULL CHECK (share_form IN ('ordinary', 'preference')),
    share_class reference.code,
    paid_status text NOT NULL CHECK (paid_status IN ('fully_paid', 'partly_paid', 'unknown')),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch (publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (instrument_id, kind) REFERENCES instrument.instrument (id, kind),
    FOREIGN KEY (instrument_id) REFERENCES instrument.issued_security
);

CREATE TRIGGER stamp_catalog_write BEFORE INSERT ON instrument.issuer_identity
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();
CREATE TRIGGER stamp_catalog_write BEFORE INSERT ON instrument.equity_detail
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE FUNCTION instrument.require_equity_identity()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM instrument.issuer_identity WHERE issuer_id = NEW.issuer_id)
        OR NOT EXISTS (SELECT FROM instrument.equity_detail WHERE instrument_id = NEW.instrument_id)
        OR NOT EXISTS (SELECT FROM instrument.identifier_assignment
            WHERE instrument_id = NEW.instrument_id AND standard = 'isin' AND upper_inf(recorded_during))
    THEN
        RAISE EXCEPTION 'equity needs a verified issuer key, ISIN assignment and equity detail'
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER require_equity_identity AFTER INSERT ON instrument.issued_security
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.kind = 'equity') EXECUTE FUNCTION instrument.require_equity_identity();

-- Call with normalized identifiers and independently verified issuer evidence supplied by the importer.
CREATE FUNCTION instrument.resolve_equity(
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
BEGIN
    SELECT e.locator INTO locator FROM source.evidence e
    JOIN ops.ingestion_run r ON r.artifact_id = e.artifact_id
    WHERE r.id = publication.active_run_id AND e.id = assertion_evidence;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'equity assertion needs evidence from the run artifact' USING ERRCODE = '23514';
    END IF;

    IF NOT coalesce(instrument.is_valid_isin(requested_isin), false) THEN
        rejection := 'invalid-isin';
    ELSIF requested_registry IS NULL OR NOT EXISTS (SELECT FROM instrument.issuer_registry WHERE id = requested_registry)
        OR issuer_key IS NULL OR octet_length(issuer_key) NOT BETWEEN 1 AND 255 OR btrim(issuer_key) <> issuer_key
        OR NOT EXISTS (SELECT FROM source.evidence WHERE id = issuer_evidence) THEN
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
    VALUES (equity_at_isin, 'equity', display_name, assertion_evidence);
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

REVOKE EXECUTE ON FUNCTION instrument.is_valid_isin(text), instrument.bind_identifier(),
    instrument.require_equity_identity(),
    instrument.resolve_equity(text, uuid, text, text, text, text, reference.code, text, timestamptz, uuid, uuid)
    FROM PUBLIC;
GRANT SELECT ON instrument.equity_detail TO parity_app, parity_ingest;
GRANT SELECT ON instrument.issuer_registry TO parity_ingest;
GRANT EXECUTE ON FUNCTION instrument.is_valid_isin(text),
    instrument.resolve_equity(text, uuid, text, text, text, text, reference.code, text, timestamptz, uuid, uuid)
    TO parity_ingest;
