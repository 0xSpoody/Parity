CREATE TABLE instrument.listing_identity_correction (
    old_listing uuid PRIMARY KEY REFERENCES instrument.listing,
    replacement_listing uuid NOT NULL REFERENCES instrument.listing,
    case_id uuid NOT NULL,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    recorded_at timestamptz NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    actor name NOT NULL DEFAULT session_user,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    CHECK (old_listing <> replacement_listing)
);

CREATE INDEX listing_identity_replacement ON instrument.listing_identity_correction(replacement_listing);
CREATE TRIGGER stamp_listing_identity_correction BEFORE INSERT ON instrument.listing_identity_correction
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE FUNCTION instrument.listing_identity_superseded(subject uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (SELECT FROM instrument.listing_identity_correction
        WHERE old_listing=subject AND effective_at<=statement_timestamp());
$$;
REVOKE ALL ON FUNCTION instrument.listing_identity_superseded(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.listing_identity_superseded(uuid) TO parity_app;

CREATE FUNCTION instrument.check_identity_clearance()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.decision='release' AND EXISTS (
        SELECT FROM instrument.listing_identity_correction c
        JOIN source.evidence e ON e.id=c.evidence_id
        JOIN source.evidence v ON v.id=NEW.evidence_id
        WHERE c.case_id=NEW.case_id AND (e.artifact_id=v.artifact_id OR NEW.effective_at<c.effective_at)
    ) THEN
        RAISE EXCEPTION 'listing correction requires independent clearance evidence and a later effective release' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION instrument.check_identity_clearance() FROM PUBLIC;
CREATE TRIGGER check_listing_identity_clearance BEFORE INSERT ON instrument.identity_review
    FOR EACH ROW EXECUTE FUNCTION instrument.check_identity_clearance();
