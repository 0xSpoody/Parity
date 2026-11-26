-- Pin the second input and interpretation even when no new canonical fact uses its evidence.
CREATE TABLE ops.equity_import_manifest (
    run_id uuid PRIMARY KEY REFERENCES ops.ingestion_run,
    crosswalk_artifact_id uuid NOT NULL REFERENCES source.artifact,
    segment_id uuid NOT NULL REFERENCES reference.segment,
    symbol_namespace_id uuid NOT NULL REFERENCES instrument.identifier_namespace,
    issuer_registry_id uuid NOT NULL REFERENCES instrument.issuer_registry,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at))
);

CREATE FUNCTION ops.guard_equity_import_manifest()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM 1 FROM ops.ingestion_run r
    JOIN source.dataset input ON input.id = r.dataset_id
    JOIN instrument.identifier_namespace ns ON ns.id = NEW.symbol_namespace_id
        AND ns.authority_id = input.provider_id AND ns.standard = 'symbol_series'
    JOIN source.artifact ca ON ca.id = NEW.crosswalk_artifact_id
        AND ca.dataset_id <> r.dataset_id AND ca.format_version = 'verified-crosswalk-v1'
    JOIN source.dataset crosswalk ON crosswalk.id = ca.dataset_id
    JOIN instrument.issuer_registry reg ON reg.id = NEW.issuer_registry_id AND reg.authority_id = crosswalk.provider_id
    WHERE r.id = NEW.run_id AND r.status = 'running' AND r.artifact_id IS NOT NULL
    FOR SHARE OF r;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'equity manifest requires a running source and an approved registry crosswalk'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_equity_import_manifest BEFORE INSERT ON ops.equity_import_manifest
    FOR EACH ROW EXECUTE FUNCTION ops.guard_equity_import_manifest();

REVOKE EXECUTE ON FUNCTION ops.guard_equity_import_manifest() FROM PUBLIC;
GRANT SELECT, INSERT ON ops.equity_import_manifest TO parity_ingest;
