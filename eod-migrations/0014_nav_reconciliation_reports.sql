ALTER TABLE history_slice.fund_nav_receipt ADD COLUMN records_received integer CHECK (records_received>=0);

CREATE FUNCTION history_slice.catalog_nav_reports(dataset uuid, page_size bigint)
RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT coalesce(jsonb_agg(jsonb_build_object(
        'capture',a.id,'digest',encode(a.sha256,'hex'),'source_revision',a.source_revision,
        'source_published_at',a.source_published_at,'acquired_at',a.captured_at,'publication_at',r.recorded_at,
        'canonical_revision',NULL,'snapshot_kind','valuations','snapshot_completeness','verified-valuations',
        'records_received',r.records_received,'records_validated',r.inserted+r.repeated,
        'records_accepted',r.inserted,'repeated',r.repeated,'missing',r.missing,'quarantined',r.unresolved,
        'conflicts',0,'permission_status','verified-at-publication',
        'instruments',jsonb_build_object('created',0,'updated',0,'unchanged',NULL,'mapping_changes',0,'lifecycle_changes',0)
    ) ORDER BY r.recorded_at DESC,a.id),'[]'::jsonb)
    FROM (SELECT r.* FROM history_slice.fund_nav_receipt r JOIN source.artifact a ON a.id=r.artifact_id
        WHERE a.dataset_id=dataset AND a.format_version='amfi-nav-acquired-v1'
        ORDER BY r.recorded_at DESC,a.id LIMIT greatest(1,least(page_size,25))) r
    JOIN source.artifact a ON a.id=r.artifact_id;
$$;

CREATE FUNCTION history_slice.publish_captured_nav_report(dataset uuid,digest bytea,captured timestamptz,
    generation bigint, bytes bigint,candidates jsonb,missing integer,invalid integer,received integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE receipt jsonb;
BEGIN
    IF received IS NULL OR received NOT BETWEEN missing AND 50000 THEN
        RAISE EXCEPTION 'invalid NAV source count' USING ERRCODE='23514';
    END IF;
    receipt := history_slice.publish_captured_nav(dataset,digest,captured,generation,bytes,candidates,missing,invalid);
    IF (receipt->>'replayed')::boolean IS FALSE THEN
        UPDATE history_slice.fund_nav_receipt SET records_received=received WHERE artifact_id=(receipt->>'artifact_id')::uuid;
    END IF;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION history_slice.catalog_nav_reports(uuid,bigint),
    history_slice.publish_captured_nav_report(uuid,bytea,timestamptz,bigint,bigint,jsonb,integer,integer,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.catalog_nav_reports(uuid,bigint),
    history_slice.publish_captured_nav_report(uuid,bytea,timestamptz,bigint,bigint,jsonb,integer,integer,integer) TO parity_ingest;
