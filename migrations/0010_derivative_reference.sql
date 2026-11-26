-- Existing facts remain intact. A legacy contract may have no verified continuity key or freeze.
ALTER TABLE instrument.derivative_contract ADD COLUMN continuity_key reference.code;
CREATE UNIQUE INDEX derivative_continuity_uidx
    ON instrument.derivative_contract (segment_id, continuity_key) WHERE continuity_key IS NOT NULL;

ALTER TABLE instrument.contract_specification
    ADD COLUMN quantity_freeze reference.exact_value CHECK (quantity_freeze > 0);

CREATE TABLE instrument.benchmark_methodology (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    benchmark_id uuid NOT NULL REFERENCES instrument.benchmark,
    category reference.code NOT NULL,
    revision reference.code NOT NULL,
    methodology_ref text NOT NULL CHECK (btrim(methodology_ref) <> ''),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    closed_by_publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    EXCLUDE USING gist (benchmark_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);
CREATE TRIGGER stamp_catalog_write BEFORE INSERT OR UPDATE OF recorded_during ON instrument.benchmark_methodology
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write('history');
GRANT SELECT ON instrument.benchmark_methodology TO parity_app, parity_ingest;
GRANT INSERT, UPDATE (recorded_during) ON instrument.benchmark_methodology TO parity_ingest;

-- Operative contract chains can order amended expiries independently of original expiry.
CREATE INDEX contract_specification_operative_idx ON instrument.contract_specification (contract_id, expiry_date)
    WHERE upper_inf(recorded_during);
