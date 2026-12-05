ALTER TABLE instrument.identifier_namespace
    ADD COLUMN reviewed_purpose text CHECK (reviewed_purpose IN ('market-data','execution')),
    ADD COLUMN reviewed_capability uuid REFERENCES source.provider_capability,
    ADD CONSTRAINT reviewed_provider_namespace CHECK (
        (reviewed_purpose IS NULL AND reviewed_capability IS NULL) OR
        (reviewed_purpose IS NOT NULL AND reviewed_capability IS NOT NULL AND standard='generic'
            AND scope_kind='segment' AND target_kind='listing')
    );

CREATE TABLE instrument.provider_mapping_correction (
    publication_version bigint PRIMARY KEY REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    case_id uuid NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    before_assignment uuid NOT NULL REFERENCES instrument.identifier_assignment,
    after_assignment uuid NOT NULL UNIQUE REFERENCES instrument.identifier_assignment,
    effective_during reference.time_range NOT NULL,
    reverses bigint UNIQUE REFERENCES instrument.provider_mapping_correction,
    actor name NOT NULL DEFAULT session_user,
    manifest jsonb NOT NULL CHECK (jsonb_typeof(manifest)='object'),
    CHECK (before_assignment<>after_assignment),
    CHECK (reverses IS NULL OR reverses<publication_version)
);
CREATE INDEX provider_mapping_correction_case ON instrument.provider_mapping_correction(case_id);

CREATE TRIGGER stamp_provider_mapping_correction BEFORE INSERT ON instrument.provider_mapping_correction
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

-- Scope registration is permanent once corrections can participate in routing.
CREATE FUNCTION instrument.guard_reviewed_provider_namespace()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.reviewed_purpose IS NOT NULL AND
        (NEW.reviewed_purpose,NEW.reviewed_capability,NEW.authority_id)
            IS DISTINCT FROM (OLD.reviewed_purpose,OLD.reviewed_capability,OLD.authority_id) THEN
        RAISE EXCEPTION 'reviewed provider namespace routing is immutable' USING ERRCODE='23514';
    END IF;
    IF NEW.reviewed_capability IS NOT NULL AND NOT EXISTS (
        SELECT FROM source.provider_capability c WHERE c.id=NEW.reviewed_capability AND c.provider_id=NEW.authority_id
    ) THEN
        RAISE EXCEPTION 'reviewed provider capability must belong to the namespace authority' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_reviewed_provider_namespace BEFORE INSERT OR UPDATE OF reviewed_purpose,reviewed_capability,authority_id
    ON instrument.identifier_namespace FOR EACH ROW EXECUTE FUNCTION instrument.guard_reviewed_provider_namespace();

CREATE FUNCTION instrument.execution_mapping_current(assignment uuid, listing uuid, capability uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (SELECT FROM instrument.identifier_assignment a
        JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
        WHERE a.id=assignment AND a.listing_id=listing AND upper_inf(a.recorded_during)
          AND a.effective_during @> statement_timestamp()
          AND (n.reviewed_purpose IS NULL OR (n.reviewed_purpose='execution' AND n.reviewed_capability=capability)));
$$;
REVOKE ALL ON FUNCTION instrument.execution_mapping_current(uuid,uuid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION instrument.check_identity_clearance()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.decision='release' AND EXISTS (
        SELECT FROM (
            SELECT case_id,effective_at,evidence_id FROM instrument.listing_identity_correction
            UNION ALL SELECT case_id,effective_at,evidence_id FROM instrument.security_identity_correction
            UNION ALL SELECT case_id,lower(effective_during),evidence_id FROM instrument.provider_mapping_correction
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
