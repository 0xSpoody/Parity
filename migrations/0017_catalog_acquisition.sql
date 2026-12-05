CREATE TABLE source.catalog_acquisition_policy (
    dataset_id uuid PRIMARY KEY REFERENCES source.dataset,
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    enabled boolean NOT NULL,
    input_kind text NOT NULL CHECK (input_kind IN ('file','https','fixture')),
    location text NOT NULL CHECK (length(location) BETWEEN 1 AND 2048),
    poll_seconds integer NOT NULL CHECK (poll_seconds BETWEEN 30 AND 86400),
    freshness_seconds integer NOT NULL CHECK (freshness_seconds BETWEEN 30 AND 604800),
    maximum_bytes bigint NOT NULL CHECK (maximum_bytes BETWEEN 1 AND 134217728)
);

CREATE TABLE ops.catalog_acquisition_checkpoint (
    dataset_id uuid PRIMARY KEY REFERENCES source.catalog_acquisition_policy,
    generation bigint NOT NULL CHECK (generation > 0),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease uuid,
    lease_expires_at timestamptz,
    last_attempt_at timestamptz,
    last_verified_at timestamptz,
    acquired_at timestamptz,
    sha256 bytea CHECK (octet_length(sha256) = 32),
    byte_size bigint CHECK (byte_size BETWEEN 1 AND 134217728),
    etag text CHECK (length(etag) BETWEEN 1 AND 1024),
    last_modified text CHECK (length(last_modified) BETWEEN 1 AND 1024),
    failure_streak integer NOT NULL DEFAULT 0 CHECK (failure_streak BETWEEN 0 AND 16),
    last_failure text CHECK (length(last_failure) BETWEEN 1 AND 80),
    CHECK ((lease IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((sha256 IS NULL) = (byte_size IS NULL)),
    CHECK ((sha256 IS NULL) = (last_verified_at IS NULL)),
    CHECK ((sha256 IS NULL) = (acquired_at IS NULL)),
    CHECK ((last_failure IS NULL) = (failure_streak = 0))
);

CREATE INDEX catalog_acquisition_due ON ops.catalog_acquisition_checkpoint (next_attempt_at, dataset_id);

CREATE FUNCTION source.catalog_acquisition_allowed(dataset uuid, mode text)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT count(*) = 2 AND coalesce(bool_and(decision = 'allow'), false)
    FROM (
        SELECT decision FROM source.dataset_permission
        WHERE dataset_id = dataset AND scope_code = 'internal'
          AND use_code IN ('retain', CASE WHEN mode = 'file' THEN 'ingest' ELSE 'acquire' END)
          AND upper_inf(recorded_during) AND effective_during @> statement_timestamp()
        ORDER BY id FOR SHARE
    ) grants;
$$;

REVOKE ALL ON FUNCTION source.catalog_acquisition_allowed(uuid,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION source.catalog_acquisition_allowed(uuid,text) TO parity_ingest;
GRANT SELECT ON source.catalog_acquisition_policy TO parity_ingest;
GRANT SELECT ON ops.catalog_acquisition_checkpoint TO parity_ingest;
GRANT UPDATE (next_attempt_at,lease,lease_expires_at,last_attempt_at,last_verified_at,
    acquired_at,sha256,byte_size,etag,last_modified,failure_streak,last_failure)
    ON ops.catalog_acquisition_checkpoint TO parity_ingest;
