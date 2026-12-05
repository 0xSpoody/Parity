-- Read the effective rights and publication from the same statement snapshot as the catalogue.
CREATE FUNCTION local_workspace.market_generation(scope text)
RETURNS uuid LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT md5(jsonb_build_array(scope,ops.catalog_version(),coalesce((
        SELECT jsonb_agg(p.id ORDER BY p.id) FROM source.dataset_permission p
        WHERE p.scope_code=scope AND p.decision='allow'
          AND p.use_code IN ('display','retain','query-raw','query-derived','derive')
          AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during)
    ),'[]'::jsonb))::text)::uuid;
$$;

REVOKE ALL ON FUNCTION local_workspace.market_generation(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION local_workspace.market_generation(text) TO parity_dev_data;

CREATE FUNCTION local_workspace.market_name(scope text, subject uuid)
RETURNS text LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT i.display_name FROM instrument.instrument i
    JOIN source.evidence e ON e.id=i.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
    WHERE i.id=subject AND EXISTS (
        SELECT FROM source.dataset_permission p WHERE p.dataset_id=a.dataset_id
        AND p.scope_code=scope AND p.use_code='display' AND p.decision='allow'
        AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp()
    );
$$;

REVOKE ALL ON FUNCTION local_workspace.market_name(text,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION local_workspace.market_name(text,uuid) TO parity_dev_data;
