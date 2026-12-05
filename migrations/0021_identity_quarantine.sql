-- Identity disputes retain both the affected UUIDs and the evidence for each decision.
CREATE TABLE instrument.identity_review (
    case_id uuid NOT NULL,
    instrument_id uuid NOT NULL REFERENCES instrument.instrument,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    decision text NOT NULL CHECK (decision IN ('quarantine','release')),
    reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 500),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    actor name NOT NULL DEFAULT session_user,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (case_id,publication_version,instrument_id)
);

CREATE INDEX identity_review_execution_idx
    ON instrument.identity_review(instrument_id,case_id,publication_version DESC);

CREATE TRIGGER stamp_identity_review BEFORE INSERT ON instrument.identity_review
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE FUNCTION instrument.identity_quarantined(subject uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM (
            SELECT DISTINCT ON (r.case_id) r.decision FROM instrument.identity_review r
            WHERE r.instrument_id=subject AND r.effective_at<=statement_timestamp()
            ORDER BY r.case_id,r.publication_version DESC
        ) latest WHERE latest.decision='quarantine'
    );
$$;

REVOKE ALL ON FUNCTION instrument.identity_quarantined(uuid) FROM PUBLIC;
