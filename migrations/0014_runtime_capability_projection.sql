-- Runtime adapters need the owner of a capability, without access to source
-- registries, evidence, artifact locations or permission decisions.
CREATE FUNCTION instrument.runtime_capabilities()
RETURNS TABLE (id uuid, provider_id uuid, code text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT c.id,c.provider_id,c.code::text FROM source.provider_capability c;
$$;
REVOKE ALL ON FUNCTION instrument.runtime_capabilities() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.runtime_capabilities() TO parity_app;
