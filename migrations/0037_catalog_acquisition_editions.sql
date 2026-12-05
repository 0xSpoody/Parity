-- A verified artifact can remain eligible after transport advances its pointer.
-- Acquisition timestamps describe observation, not a source business date.
CREATE TABLE ops.catalog_acquisition_edition (
    dataset_id uuid NOT NULL REFERENCES source.catalog_acquisition_policy,
    generation bigint NOT NULL CHECK (generation>0),
    acquired_at timestamptz NOT NULL CHECK (isfinite(acquired_at)),
    sha256 bytea NOT NULL CHECK (octet_length(sha256)=32),
    byte_size bigint NOT NULL CHECK (byte_size BETWEEN 1 AND 134217728),
    PRIMARY KEY (dataset_id,generation,acquired_at,sha256),
    UNIQUE (dataset_id,generation,acquired_at)
);
CREATE INDEX catalog_acquisition_edition_digest
    ON ops.catalog_acquisition_edition(dataset_id,generation,sha256,acquired_at DESC);

INSERT INTO ops.catalog_acquisition_edition(dataset_id,generation,acquired_at,sha256,byte_size)
SELECT dataset_id,generation,acquired_at,sha256,byte_size
FROM ops.catalog_acquisition_checkpoint WHERE sha256 IS NOT NULL;

CREATE FUNCTION ops.record_catalog_acquisition_edition() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF NEW.sha256 IS NOT NULL AND (
        TG_OP='INSERT' OR (NEW.generation,NEW.acquired_at,NEW.sha256)
            IS DISTINCT FROM (OLD.generation,OLD.acquired_at,OLD.sha256)
    ) THEN
        INSERT INTO ops.catalog_acquisition_edition(dataset_id,generation,acquired_at,sha256,byte_size)
        VALUES(NEW.dataset_id,NEW.generation,NEW.acquired_at,NEW.sha256,NEW.byte_size);
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION ops.record_catalog_acquisition_edition() FROM PUBLIC;
CREATE TRIGGER catalog_acquisition_edition
AFTER INSERT OR UPDATE OF generation,acquired_at,sha256 ON ops.catalog_acquisition_checkpoint
FOR EACH ROW EXECUTE FUNCTION ops.record_catalog_acquisition_edition();

GRANT SELECT ON ops.catalog_acquisition_edition TO parity_ingest;

CREATE FUNCTION ops.reviewed_catalog_capture(
    dataset uuid, digest bytea, bytes bigint, acquired timestamptz, edition_generation bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS (
        SELECT FROM ops.catalog_acquisition_edition c
        JOIN source.catalog_acquisition_policy p USING(dataset_id)
        JOIN source.catalog_sync_policy s USING(dataset_id)
        WHERE c.dataset_id=dataset AND c.sha256=digest AND c.byte_size=bytes
          AND c.acquired_at=acquired AND c.generation=edition_generation AND c.generation=p.generation
          AND p.enabled AND s.enabled AND NOT s.suspended
          AND source.catalog_acquisition_allowed(c.dataset_id,p.input_kind)
          AND (SELECT count(*)=4 AND coalesce(bool_and(decision='allow'),false) FROM (
              SELECT decision FROM source.dataset_permission
              WHERE dataset_id=dataset AND scope_code='internal'
                AND use_code IN ('ingest','retain','publish','display')
                AND upper_inf(recorded_during) AND effective_during @> clock_timestamp()
              ORDER BY id FOR SHARE
          ) rights)
        FOR SHARE OF p,s
    );
$$;
REVOKE ALL ON FUNCTION ops.reviewed_catalog_capture(uuid,bytea,bigint,timestamptz,bigint) FROM PUBLIC;

CREATE FUNCTION ops.catalog_edition_available(dataset uuid, digest bytea)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS (
        SELECT FROM ops.catalog_acquisition_edition c
        JOIN source.catalog_acquisition_policy p USING(dataset_id)
        JOIN source.catalog_sync_policy s USING(dataset_id)
        WHERE c.dataset_id=dataset AND c.sha256=digest AND c.generation=p.generation
          AND p.enabled AND s.enabled AND NOT s.suspended
          AND source.catalog_acquisition_allowed(c.dataset_id,p.input_kind)
    );
$$;
REVOKE ALL ON FUNCTION ops.catalog_edition_available(uuid,bytea) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.catalog_edition_available(uuid,bytea) TO parity_ingest;

-- Preserve the newer-edition fence, independent evidence and output rights.
CREATE OR REPLACE FUNCTION ops.lock_upstox_pair(run uuid, dataset uuid, minimum_rows bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM ops.upstox_pair_capture c JOIN source.upstox_pair_review r USING(dataset_id,edition_at)
        JOIN source.evidence e ON e.id=r.evidence_id AND e.basis='observed'
        JOIN source.artifact proof ON proof.id=e.artifact_id AND proof.dataset_id NOT IN (dataset,r.complete_dataset,r.suspended_dataset)
        JOIN source.dataset tail ON tail.id=r.dataset_id AND tail.code='instrument-master'
        JOIN source.provider p ON p.id=tail.provider_id AND p.code='upstox'
        JOIN source.dataset full_capture ON full_capture.id=r.complete_dataset
            AND full_capture.provider_id=p.id AND full_capture.code='instruments-complete'
        JOIN source.dataset suspended ON suspended.id=r.suspended_dataset
            AND suspended.provider_id=p.id AND suspended.code='instruments-suspended'
        WHERE c.run_id=run AND r.dataset_id=dataset AND c.candidates>=minimum_rows
          AND r.edition_at<=statement_timestamp()
          AND NOT EXISTS (SELECT FROM ops.checkpoint applied
               WHERE applied.dataset_id=dataset AND applied.stream_code='upstox-crosswalk'
                 AND applied.cursor_value::timestamptz>=r.edition_at)
          AND NOT EXISTS (SELECT FROM source.upstox_pair_review newer
               WHERE newer.dataset_id=dataset AND newer.edition_at>r.edition_at
                 AND ops.catalog_edition_available(newer.complete_dataset,newer.complete_sha256)
                 AND ops.catalog_edition_available(newer.suspended_dataset,newer.suspended_sha256))
          AND ops.reviewed_catalog_capture(r.complete_dataset,r.complete_sha256,c.complete_bytes,
              c.complete_acquired_at,c.complete_generation)
          AND ops.reviewed_catalog_capture(r.suspended_dataset,r.suspended_sha256,c.suspended_bytes,
              c.suspended_acquired_at,c.suspended_generation)
          AND source.lock_catalog_sync_permissions(dataset,proof.dataset_id)
        FOR SHARE OF r
    );
$$;
