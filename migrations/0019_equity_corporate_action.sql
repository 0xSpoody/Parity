-- Retain corporate actions as evidence-backed relationships. These rows are not aliases.
CREATE TABLE instrument.equity_corporate_action (
    action_id uuid NOT NULL REFERENCES source.evidence,
    predecessor uuid NOT NULL REFERENCES instrument.equity_detail (instrument_id),
    predecessor_isin text COLLATE "C" NOT NULL,
    successor uuid NOT NULL REFERENCES instrument.equity_detail (instrument_id),
    successor_isin text COLLATE "C" NOT NULL,
    kind text NOT NULL CHECK (kind IN ('split','merger','demerger')),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    publication_version bigint NOT NULL REFERENCES ops.publication_batch (publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (predecessor_isin, predecessor) REFERENCES instrument.isin_identity (isin,instrument_id),
    FOREIGN KEY (successor_isin, successor) REFERENCES instrument.isin_identity (isin,instrument_id),
    PRIMARY KEY (action_id, successor),
    CHECK (predecessor_isin <> successor_isin),
    CHECK (kind = 'split' OR predecessor <> successor)
);

CREATE INDEX equity_corporate_action_predecessor ON instrument.equity_corporate_action (predecessor, effective_at);
CREATE INDEX equity_corporate_action_successor ON instrument.equity_corporate_action (successor, effective_at);

CREATE TRIGGER stamp_equity_corporate_action BEFORE INSERT ON instrument.equity_corporate_action
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE FUNCTION source.equity_action_artifact(evidence uuid)
RETURNS TABLE (artifact uuid, dataset uuid) LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
    SELECT a.id, d.id FROM source.evidence e
    JOIN source.artifact a ON a.id=e.artifact_id
    JOIN source.dataset d ON d.id=a.dataset_id AND d.code='corporate-actions'
    JOIN source.provider p ON p.id=d.provider_id
    WHERE e.id=evidence AND e.basis='observed' AND (p.code IN ('nse','bse') OR (
        p.code IN ('fixture-nse','fixture-bse') AND current_database() ~ '^parity_test_[0-9a-f]{32}$'
        AND inet_client_addr()='127.0.0.1'::inet AND inet_server_addr()='127.0.0.1'::inet))
    AND (SELECT count(*)=3 AND coalesce(bool_and(g.decision='allow'), false)
    FROM (
        SELECT permission.decision FROM source.dataset_permission permission
        WHERE permission.dataset_id=d.id AND permission.scope_code='internal'
          AND permission.use_code IN ('ingest','retain','publish')
          AND upper_inf(permission.recorded_during) AND permission.effective_during @> statement_timestamp()
        ORDER BY permission.id FOR SHARE OF permission
    ) g);
$$;

-- One reviewed artifact is one event. A split requires an explicit continuity decision.
-- The events record lineage without redirecting historical UUIDs or altering positions.
CREATE FUNCTION instrument.record_equity_corporate_action(
    evidence uuid, predecessor_id uuid, old_isin text, action_kind text,
    event_at timestamptz, successors jsonb
) RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    active_run uuid := (ops.current_publication()).active_run_id;
    old_assignment instrument.identifier_assignment;
    edge record;
    number_of_successors integer;
BEGIN
    IF NOT EXISTS (SELECT FROM source.equity_action_artifact(evidence) a
        JOIN ops.ingestion_run r ON r.artifact_id=a.artifact AND r.dataset_id=a.dataset
        WHERE r.id=active_run) THEN
        RAISE EXCEPTION 'corporate action requires approved exchange evidence from the publication artifact' USING ERRCODE='23514';
    END IF;
    number_of_successors := jsonb_array_length(successors);
    IF action_kind IS NULL OR action_kind NOT IN ('split','merger','demerger')
        OR NOT coalesce(isfinite(event_at), false) OR NOT coalesce(instrument.is_valid_isin(old_isin), false)
        OR number_of_successors IS NULL OR number_of_successors > 32
        OR (action_kind = 'demerger' AND number_of_successors < 2)
        OR (action_kind <> 'demerger' AND number_of_successors <> 1) THEN
        RAISE EXCEPTION 'invalid corporate action shape' USING ERRCODE='23514';
    END IF;

    SELECT * INTO STRICT old_assignment FROM instrument.identifier_assignment a
    WHERE a.standard='isin' AND a.instrument_id=predecessor_id AND a.value=old_isin
        AND upper_inf(a.recorded_during) AND a.effective_during @> (event_at - interval '1 microsecond');
    IF NOT EXISTS (SELECT FROM instrument.equity_detail d WHERE d.instrument_id=predecessor_id) THEN
        RAISE EXCEPTION 'corporate action predecessor is not a verified equity' USING ERRCODE='23514';
    END IF;
    IF EXISTS (SELECT FROM instrument.equity_corporate_action a
        WHERE a.predecessor=predecessor_id AND a.predecessor_isin=old_isin AND a.effective_at=event_at) THEN
        RAISE EXCEPTION 'corporate action already recorded or needs reviewed correction' USING ERRCODE='23514';
    END IF;

    FOR edge IN SELECT * FROM jsonb_to_recordset(successors) AS x(instrument uuid, isin text) LOOP
        IF NOT coalesce(instrument.is_valid_isin(edge.isin), false) OR edge.isin=old_isin OR edge.instrument IS NULL THEN
            RAISE EXCEPTION 'invalid corporate action successor identity' USING ERRCODE='23514';
        END IF;
        IF action_kind='split' AND edge.instrument=predecessor_id THEN
            -- Never overwrite an existing ISIN owner or an already recorded future boundary.
            IF NOT upper_inf(old_assignment.effective_during)
                OR EXISTS (SELECT FROM instrument.isin_identity i WHERE i.isin=edge.isin) THEN
                RAISE EXCEPTION 'split continuity conflicts with existing ISIN history' USING ERRCODE='23514';
            END IF;
            IF EXISTS (SELECT FROM instrument.identifier_assignment a
                WHERE a.instrument_id=predecessor_id AND a.listing_id IS NOT NULL AND a.standard<>'symbol_series'
                  AND upper_inf(a.recorded_during) AND a.effective_during && tstzrange(event_at,NULL,'[)'))
                OR EXISTS (SELECT FROM instrument.provider_availability p
                WHERE p.instrument_id=predecessor_id AND p.status='available' AND upper_inf(p.recorded_during)
                  AND p.effective_during && tstzrange(event_at,NULL,'[)')) THEN
                RAISE EXCEPTION 'resolve active provider identifiers and availability before changing the ISIN' USING ERRCODE='23514';
            END IF;
            UPDATE instrument.identifier_assignment SET recorded_during=tstzrange(
                lower(old_assignment.recorded_during),ops.publication_recorded_at(),'[)') WHERE id=old_assignment.id;
            INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
            VALUES (old_assignment.namespace_id,'global','security',old_isin,predecessor_id,old_assignment.evidence_id,
                    tstzrange(lower(old_assignment.effective_during),event_at,'[)')),
                   (old_assignment.namespace_id,'global','security',edge.isin,predecessor_id,evidence,tstzrange(event_at,NULL,'[)'));
        ELSIF edge.instrument=predecessor_id OR NOT EXISTS (
            SELECT FROM instrument.identifier_assignment a WHERE a.standard='isin'
                AND a.instrument_id=edge.instrument AND a.value=edge.isin AND upper_inf(a.recorded_during)
                AND a.effective_during @> event_at
        ) THEN
            RAISE EXCEPTION 'successor requires a distinct verified security and effective ISIN' USING ERRCODE='23514';
        END IF;
        INSERT INTO instrument.equity_corporate_action(action_id,predecessor,predecessor_isin,successor,successor_isin,kind,effective_at)
        VALUES (evidence,predecessor_id,old_isin,edge.instrument,edge.isin,action_kind,event_at);
    END LOOP;
    RETURN number_of_successors;
END;
$$;

REVOKE ALL ON FUNCTION instrument.record_equity_corporate_action(uuid, uuid, text, text, timestamptz, jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION source.equity_action_artifact(uuid) FROM PUBLIC;
