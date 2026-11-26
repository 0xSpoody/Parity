-- The same recording rule applies to time-versioned facts in all three owning schemas.
DO $$
DECLARE
    history_table regclass;
BEGIN
    FOREACH history_table IN ARRAY ARRAY[
        'reference.trading_day'::regclass,
        'source.dataset_permission'::regclass,
        'instrument.listing_terms'::regclass,
        'instrument.contract_specification'::regclass,
        'instrument.index_constituent'::regclass,
        'instrument.classification_assignment'::regclass,
        'instrument.lifecycle'::regclass,
        'instrument.identifier_assignment'::regclass,
        'instrument.provider_availability'::regclass
    ] LOOP
        EXECUTE format('CREATE TRIGGER guard_recorded_range BEFORE INSERT OR UPDATE OF recorded_during ON %s
            FOR EACH ROW EXECUTE FUNCTION reference.guard_recorded_range()', history_table);
    END LOOP;
END
$$;

-- Sessions belong to a day revision published in the same transaction.
CREATE FUNCTION reference.guard_session_revision()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM reference.trading_day
        WHERE id = NEW.day_id AND allows_sessions
          AND lower(recorded_during) = transaction_timestamp() AND upper_inf(recorded_during)
    ) THEN
        RAISE EXCEPTION 'sessions require an open day revision created in this transaction' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_session_revision BEFORE INSERT ON reference.trading_session
    FOR EACH ROW EXECUTE FUNCTION reference.guard_session_revision();

CREATE INDEX listing_segment_idx ON instrument.listing (segment_id, instrument_id);
CREATE INDEX derivative_chain_idx ON instrument.derivative_contract (underlying_id, original_expiry_date, segment_id);
CREATE INDEX identifier_target_idx ON instrument.identifier_assignment (instrument_id, namespace_id);
CREATE INDEX ingestion_run_dataset_time_idx ON ops.ingestion_run (dataset_id, started_at DESC);
CREATE INDEX quality_issue_run_idx ON ops.quality_issue (run_id);
CREATE INDEX reconciliation_run_idx ON ops.reconciliation (run_id);

GRANT USAGE ON SCHEMA reference, instrument TO parity_app, parity_ingest;
GRANT USAGE ON SCHEMA source, ops TO parity_ingest;
GRANT SELECT ON ALL TABLES IN SCHEMA reference, instrument TO parity_app;
GRANT SELECT ON ALL TABLES IN SCHEMA reference, instrument, source, ops TO parity_ingest;

GRANT INSERT ON reference.trading_day, reference.trading_session TO parity_ingest;
GRANT INSERT ON instrument.issuer, instrument.instrument, instrument.fund_scheme,
    instrument.issued_security, instrument.benchmark, instrument.reference_asset, instrument.listing,
    instrument.derivative_contract, instrument.listing_terms, instrument.contract_specification,
    instrument.index_constituent, instrument.classification_assignment, instrument.lifecycle,
    instrument.identifier_assignment, instrument.provider_availability TO parity_ingest;
GRANT UPDATE (recorded_during) ON reference.trading_day, instrument.listing_terms,
    instrument.contract_specification, instrument.index_constituent, instrument.classification_assignment,
    instrument.lifecycle, instrument.identifier_assignment, instrument.provider_availability TO parity_ingest;
GRANT INSERT (id, dataset_id, format_version, sha256, source_revision, storage_uri, byte_size,
    source_published_at, captured_at) ON source.artifact TO parity_ingest;
GRANT INSERT ON source.evidence TO parity_ingest;
GRANT INSERT ON ops.ingestion_run, ops.checkpoint, ops.rejected_record, ops.quality_issue,
    ops.publication_batch, ops.reconciliation TO parity_ingest;
GRANT UPDATE (artifact_id, status, finished_at) ON ops.ingestion_run TO parity_ingest;
GRANT UPDATE (last_run_id, cursor_value, updated_at) ON ops.checkpoint TO parity_ingest;

REVOKE EXECUTE ON FUNCTION reference.guard_recorded_range(), reference.guard_session_revision() FROM PUBLIC;
