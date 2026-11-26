-- Legacy receipts and checkpoints retain their keys, with no trusted publication version.
ALTER TABLE ops.ingestion_run
    DROP CONSTRAINT ingestion_run_status_check,
    ADD CONSTRAINT ingestion_run_status_check CHECK (status IN ('running', 'succeeded', 'failed', 'replayed')),
    ADD UNIQUE (id, artifact_id);

ALTER TABLE ops.publication_batch
    ADD COLUMN publication_version bigint UNIQUE CHECK (publication_version > 0),
    ADD COLUMN artifact_id uuid,
    ADD FOREIGN KEY (run_id, artifact_id) REFERENCES ops.ingestion_run (id, artifact_id),
    ADD UNIQUE (publication_version, run_id),
    ADD CHECK ((publication_version IS NULL) = (artifact_id IS NULL));

CREATE UNIQUE INDEX publication_batch_artifact_uidx ON ops.publication_batch (artifact_id)
    WHERE artifact_id IS NOT NULL;

ALTER TABLE ops.ingestion_run
    ADD COLUMN replay_of_version bigint REFERENCES ops.publication_batch (publication_version),
    ADD CHECK ((status = 'replayed') = (replay_of_version IS NOT NULL));

ALTER TABLE ops.checkpoint
    ADD COLUMN publication_version bigint,
    ADD FOREIGN KEY (publication_version, last_run_id)
        REFERENCES ops.publication_batch (publication_version, run_id);

-- The single row serializes writes to the shared, cross-venue catalog.
CREATE TABLE ops.publication_head (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL CHECK (version >= 0),
    recorded_at timestamptz NOT NULL CHECK (isfinite(recorded_at)),
    transaction_id xid8,
    active_run_id uuid REFERENCES ops.ingestion_run
);

INSERT INTO ops.publication_head (version, recorded_at) VALUES (0, clock_timestamp());

CREATE FUNCTION ops.current_publication()
RETURNS ops.publication_head LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    publication ops.publication_head;
BEGIN
    SELECT * INTO STRICT publication FROM ops.publication_head;
    IF publication.active_run_id IS NULL
        OR publication.transaction_id IS DISTINCT FROM pg_current_xact_id_if_assigned() THEN
        RAISE EXCEPTION 'catalog writes require an active publication in this transaction' USING ERRCODE = '23514';
    END IF;
    RETURN publication;
END;
$$;

CREATE FUNCTION ops.publication_recorded_at()
RETURNS timestamptz LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT (ops.current_publication()).recorded_at;
$$;

CREATE FUNCTION ops.catalog_version()
RETURNS bigint LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT CASE WHEN active_run_id IS NULL THEN version ELSE version - 1 END FROM ops.publication_head;
$$;

CREATE FUNCTION ops.guard_ingestion_run()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status IS DISTINCT FROM 'running' OR NEW.finished_at IS NOT NULL OR NEW.replay_of_version IS NOT NULL THEN
            RAISE EXCEPTION 'an ingestion run must start in running state' USING ERRCODE = '23514';
        END IF;
        NEW.started_at := clock_timestamp();
    ELSE
        IF OLD.status <> 'running'
            OR (OLD.artifact_id IS NOT NULL AND NEW.artifact_id IS DISTINCT FROM OLD.artifact_id) THEN
            RAISE EXCEPTION 'completed runs and attached artifacts are immutable' USING ERRCODE = '23514';
        END IF;
        IF NEW.status <> 'running' THEN
            NEW.finished_at := greatest(OLD.started_at, clock_timestamp());
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_ingestion_run BEFORE INSERT OR UPDATE ON ops.ingestion_run
    FOR EACH ROW EXECUTE FUNCTION ops.guard_ingestion_run();

CREATE FUNCTION ops.begin_publication(requested_run uuid)
RETURNS TABLE (version bigint, is_replay boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    head ops.publication_head;
    request ops.ingestion_run;
    previous_version bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED isolation' USING ERRCODE = '23514';
    END IF;
    IF EXISTS (SELECT FROM ops.publication_head WHERE transaction_id = pg_current_xact_id_if_assigned()) THEN
        RAISE EXCEPTION 'one publication per transaction is allowed' USING ERRCODE = '23514';
    END IF;
    SELECT * INTO request FROM ops.ingestion_run WHERE id = requested_run FOR UPDATE;
    IF NOT FOUND OR request.status <> 'running' OR request.artifact_id IS NULL THEN
        RAISE EXCEPTION 'publication requires a running ingestion with an attached artifact' USING ERRCODE = '23514';
    END IF;
    SELECT * INTO STRICT head FROM ops.publication_head FOR UPDATE;
    SELECT b.publication_version INTO previous_version FROM ops.publication_batch b
    WHERE b.artifact_id = request.artifact_id;
    IF FOUND THEN
        UPDATE ops.ingestion_run SET status = 'replayed', replay_of_version = previous_version WHERE id = requested_run;
        RETURN QUERY SELECT previous_version, true;
        RETURN;
    END IF;

    UPDATE ops.publication_head
    SET version = head.version + 1,
        recorded_at = greatest(clock_timestamp(), head.recorded_at + INTERVAL '1 microsecond'),
        transaction_id = pg_current_xact_id(),
        active_run_id = requested_run;
    RETURN QUERY SELECT head.version + 1, false;
END;
$$;

CREATE FUNCTION ops.finish_publication(
    accepted_count bigint, stream reference.code, cursor_value text, previous_run uuid
)
RETURNS bigint LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    publication ops.publication_head := ops.current_publication();
    request ops.ingestion_run;
    checkpoint_run uuid;
BEGIN
    IF accepted_count IS NULL OR accepted_count < 0 OR stream IS NULL OR nullif(btrim(cursor_value), '') IS NULL THEN
        RAISE EXCEPTION 'publication requires a nonnegative count, stream and cursor' USING ERRCODE = '23514';
    END IF;
    SELECT * INTO STRICT request FROM ops.ingestion_run
    WHERE id = publication.active_run_id AND status = 'running' AND artifact_id IS NOT NULL;

    SELECT c.last_run_id INTO checkpoint_run
    FROM ops.checkpoint c WHERE c.dataset_id = request.dataset_id AND c.stream_code = stream;
    IF checkpoint_run IS DISTINCT FROM previous_run THEN
        RAISE EXCEPTION 'checkpoint advanced since this input was prepared' USING ERRCODE = '40001';
    END IF;

    INSERT INTO ops.publication_batch (run_id, batch_key, published_at, accepted_count, publication_version, artifact_id)
    VALUES (request.id, 'catalog', publication.recorded_at, accepted_count, publication.version, request.artifact_id);
    UPDATE ops.ingestion_run SET status = 'succeeded' WHERE id = request.id;
    INSERT INTO ops.checkpoint AS c (dataset_id, stream_code, last_run_id, cursor_value, updated_at, publication_version)
    VALUES (request.dataset_id, stream, request.id, cursor_value, publication.recorded_at, publication.version)
    ON CONFLICT (dataset_id, stream_code) DO UPDATE SET
        last_run_id = excluded.last_run_id, cursor_value = excluded.cursor_value,
        updated_at = excluded.updated_at, publication_version = excluded.publication_version;
    UPDATE ops.publication_head SET active_run_id = NULL;
    PERFORM pg_notify('parity_catalog', publication.version::text);
    RETURN publication.version;
END;
$$;

CREATE FUNCTION ops.fail_ingestion_run(requested_run uuid)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM ops.publication_head
        WHERE active_run_id IS NOT NULL AND transaction_id = pg_current_xact_id_if_assigned()) THEN
        RAISE EXCEPTION 'roll back the active publication before marking a run failed' USING ERRCODE = '23514';
    END IF;
    UPDATE ops.ingestion_run SET status = 'failed' WHERE id = requested_run AND status = 'running';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'only a running ingestion can fail' USING ERRCODE = '23514';
    END IF;
END;
$$;

CREATE FUNCTION ops.guard_rejected_record()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM ops.publication_head WHERE transaction_id = pg_current_xact_id_if_assigned()
        AND active_run_id IS NOT NULL AND active_run_id <> NEW.run_id) THEN
        RAISE EXCEPTION 'a publication may reject records only from its own run' USING ERRCODE = '23514';
    END IF;
    PERFORM 1 FROM ops.ingestion_run WHERE id = NEW.run_id AND status = 'running' FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'only a running ingestion can reject input records' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_rejected_record BEFORE INSERT ON ops.rejected_record
    FOR EACH ROW EXECUTE FUNCTION ops.guard_rejected_record();

CREATE FUNCTION ops.require_finished_publication()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM ops.publication_head WHERE active_run_id IS NOT NULL) THEN
        RAISE EXCEPTION 'finish the publication before committing' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER require_finished_publication AFTER UPDATE ON ops.publication_head
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ops.require_finished_publication();

CREATE FUNCTION ops.stamp_catalog_write()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    publication ops.publication_head := ops.current_publication();
    history boolean := TG_NARGS = 1;
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.publication_version := publication.version;
        IF history THEN
            NEW.recorded_during := tstzrange(publication.recorded_at, NULL, '[)');
            NEW.closed_by_publication_version := NULL;
        END IF;
    ELSIF history THEN
        IF NOT upper_inf(OLD.recorded_during)
            OR publication.recorded_at <= lower(OLD.recorded_during)
            OR NEW.recorded_during IS DISTINCT FROM tstzrange(lower(OLD.recorded_during), publication.recorded_at, '[)')
        THEN
            RAISE EXCEPTION 'only a current recorded range can be closed at this publication time' USING ERRCODE = '23514';
        END IF;
        NEW.closed_by_publication_version := publication.version;
    END IF;
    RETURN NEW;
END;
$$;

DO $$
DECLARE
    catalog_table regclass;
    latest_recorded timestamptz;
BEGIN
    FOREACH catalog_table IN ARRAY ARRAY[
        'instrument.issuer'::regclass, 'instrument.instrument'::regclass, 'instrument.fund_scheme'::regclass,
        'instrument.issued_security'::regclass, 'instrument.benchmark'::regclass, 'instrument.reference_asset'::regclass,
        'instrument.listing'::regclass, 'instrument.derivative_contract'::regclass, 'reference.trading_session'::regclass
    ] LOOP
        EXECUTE format('ALTER TABLE %s ADD COLUMN publication_version bigint REFERENCES
            ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED', catalog_table);
        EXECUTE format('CREATE TRIGGER stamp_catalog_write BEFORE INSERT ON %s
            FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write()', catalog_table);
    END LOOP;
    FOREACH catalog_table IN ARRAY ARRAY[
        'reference.trading_day'::regclass, 'instrument.listing_terms'::regclass,
        'instrument.contract_specification'::regclass, 'instrument.index_constituent'::regclass,
        'instrument.classification_assignment'::regclass, 'instrument.lifecycle'::regclass,
        'instrument.identifier_assignment'::regclass, 'instrument.provider_availability'::regclass
    ] LOOP
        EXECUTE format('SELECT max(greatest(lower(recorded_during), upper(recorded_during))) FROM %s', catalog_table)
            INTO latest_recorded;
        UPDATE ops.publication_head SET recorded_at = greatest(recorded_at, latest_recorded);
        EXECUTE format('ALTER TABLE %s ALTER COLUMN recorded_during DROP DEFAULT,
            ADD COLUMN publication_version bigint REFERENCES ops.publication_batch (publication_version)
                DEFERRABLE INITIALLY DEFERRED,
            ADD COLUMN closed_by_publication_version bigint REFERENCES ops.publication_batch (publication_version)
                DEFERRABLE INITIALLY DEFERRED', catalog_table);
        EXECUTE format('DROP TRIGGER guard_recorded_range ON %s', catalog_table);
        EXECUTE format('CREATE TRIGGER stamp_catalog_write BEFORE INSERT OR UPDATE OF recorded_during ON %s
            FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write(''history'')', catalog_table);
    END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION reference.guard_session_revision()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM reference.trading_day WHERE id = NEW.day_id AND allows_sessions AND upper_inf(recorded_during)
          AND publication_version = (ops.current_publication()).version
    ) THEN
        RAISE EXCEPTION 'sessions require an open day revision created in this publication' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

REVOKE UPDATE (status, finished_at) ON ops.ingestion_run FROM parity_ingest;
REVOKE INSERT ON ops.checkpoint, ops.publication_batch FROM parity_ingest;
REVOKE UPDATE (last_run_id, cursor_value, updated_at) ON ops.checkpoint FROM parity_ingest;
GRANT USAGE ON SCHEMA ops TO parity_app;
REVOKE EXECUTE ON FUNCTION ops.current_publication(), ops.publication_recorded_at(), ops.catalog_version(),
    ops.guard_ingestion_run(), ops.begin_publication(uuid),
    ops.finish_publication(bigint, reference.code, text, uuid), ops.fail_ingestion_run(uuid),
    ops.guard_rejected_record(), ops.require_finished_publication(), ops.stamp_catalog_write() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.catalog_version() TO parity_app, parity_ingest;
GRANT EXECUTE ON FUNCTION ops.publication_recorded_at(), ops.begin_publication(uuid),
    ops.finish_publication(bigint, reference.code, text, uuid), ops.fail_ingestion_run(uuid) TO parity_ingest;
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
