CREATE FUNCTION history_slice.lock_upstox_daily_permissions(dataset uuid, scope text)
RETURNS uuid LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM 1 FROM ops.publication_head FOR SHARE;
    RETURN (SELECT (array_agg(id) FILTER (WHERE use_code='persist-raw'))[1] FROM (
        SELECT p.id,p.use_code FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
        JOIN source.provider v ON v.id=d.provider_id
        WHERE p.dataset_id=dataset AND p.scope_code=scope AND p.decision='allow'
          AND d.code='historical-daily-v3' AND v.code='upstox'
          AND p.effective_during @> clock_timestamp() AND upper_inf(p.recorded_during)
          AND p.use_code IN ('receive','process','persist-raw','retain')
        ORDER BY p.id FOR SHARE OF p
    ) granted HAVING count(*)=4);
END;
$$;
REVOKE ALL ON FUNCTION history_slice.lock_upstox_daily_permissions(uuid,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.lock_upstox_daily_permissions(uuid,text) TO parity_dev_data;
GRANT EXECUTE ON FUNCTION instrument.identity_quarantined(uuid) TO parity_dev_data;
