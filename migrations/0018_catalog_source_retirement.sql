-- Keep source identities, permissions, evidence and captures for historical references.
UPDATE ops.catalog_acquisition_checkpoint c
SET generation = c.generation + 1, lease = NULL, lease_expires_at = NULL
FROM source.dataset d JOIN source.provider p ON p.id = d.provider_id
WHERE c.dataset_id = d.id AND lower(p.code::text) IN ('dhan', 'dhanhq');

UPDATE source.catalog_acquisition_policy a
SET enabled = false, generation = a.generation + 1
FROM source.dataset d JOIN source.provider p ON p.id = d.provider_id
WHERE a.dataset_id = d.id AND lower(p.code::text) IN ('dhan', 'dhanhq');

CREATE OR REPLACE FUNCTION source.catalog_acquisition_allowed(dataset uuid, mode text)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT count(*) = 2 AND coalesce(bool_and(decision = 'allow'), false)
    FROM (
        SELECT r.decision FROM source.dataset_permission r
        JOIN source.dataset d ON d.id = r.dataset_id
        JOIN source.provider p ON p.id = d.provider_id
        WHERE r.dataset_id = dataset AND r.scope_code = 'internal'
          AND lower(p.code::text) NOT IN ('dhan', 'dhanhq')
          AND r.use_code IN ('retain', CASE WHEN mode = 'file' THEN 'ingest' ELSE 'acquire' END)
          AND upper_inf(r.recorded_during) AND r.effective_during @> statement_timestamp()
        ORDER BY r.id FOR SHARE OF r
    ) grants;
$$;

CREATE FUNCTION source.reject_retired_catalog_acquisition()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.enabled AND EXISTS (
        SELECT FROM source.dataset d JOIN source.provider p ON p.id = d.provider_id
        WHERE d.id = NEW.dataset_id AND lower(p.code::text) IN ('dhan', 'dhanhq')
    ) THEN
        RAISE EXCEPTION 'retired provider cannot be enabled for acquisition' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reject_retired_catalog_acquisition
    BEFORE INSERT OR UPDATE OF enabled, dataset_id ON source.catalog_acquisition_policy
    FOR EACH ROW EXECUTE FUNCTION source.reject_retired_catalog_acquisition();
