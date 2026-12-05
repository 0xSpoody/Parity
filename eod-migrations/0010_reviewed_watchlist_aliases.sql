CREATE FUNCTION local_workspace.reviewed_watchlist_aliases(subject uuid, members uuid[])
RETURNS TABLE (legacy uuid, canonical uuid)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT r.legacy_listing_id,r.canonical_listing_id
    FROM local_workspace.watchlist_reference_review r
    JOIN local_workspace.watchlist_item i
      ON i.watchlist_id=r.watchlist_id AND i.listing_id=r.canonical_listing_id
    JOIN source.evidence e ON e.id=r.evidence_id
    JOIN source.artifact a ON a.id=e.artifact_id
    CROSS JOIN local_workspace.account ac
    WHERE cardinality(members) BETWEEN 1 AND 100 AND r.watchlist_id=subject
      AND r.canonical_listing_id IS NOT NULL AND r.canonical_listing_id=ANY(members)
      AND EXISTS (SELECT FROM source.dataset_permission d WHERE d.dataset_id=a.dataset_id
        AND d.scope_code=ac.scope_code AND d.use_code='display' AND d.decision='allow'
        AND upper_inf(d.recorded_during) AND d.effective_during @> statement_timestamp())
    ORDER BY r.legacy_listing_id LIMIT 100;
$$;

REVOKE ALL ON FUNCTION local_workspace.reviewed_watchlist_aliases(uuid,uuid[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION local_workspace.reviewed_watchlist_aliases(uuid,uuid[]) TO parity_dev_data;
