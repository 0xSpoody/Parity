WITH permitted AS (
    SELECT dataset_id FROM source.dataset_permission
    WHERE dataset_id=$3 AND scope_code=$1 AND decision='allow'
      AND use_code IN ('retain','query-raw','display') AND upper_inf(recorded_during)
      AND effective_during @> statement_timestamp()
    GROUP BY dataset_id HAVING count(*)=3
), visible AS (
    SELECT i.id FROM instrument.active_investment i
    JOIN source.evidence e ON e.id=i.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
    WHERE i.id=$2 AND i.kind='fund_unit' AND EXISTS (
        SELECT FROM source.dataset_permission p WHERE p.dataset_id=a.dataset_id
          AND p.scope_code=$1 AND p.decision='allow' AND p.use_code='display'
          AND upper_inf(p.recorded_during) AND p.effective_during @> statement_timestamp()
    )
), editions AS (
    SELECT DISTINCT ON (n.nav_date) n.nav_date,n.nav::text AS nav,n.published_at,n.recorded_at,n.evidence_id,
        a.source_published_at,a.captured_at AS acquired_at
    FROM history_slice.fund_nav n JOIN permitted p USING(dataset_id) JOIN visible v ON v.id=n.instrument_id
    JOIN source.evidence e ON e.id=n.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
    WHERE n.nav_date BETWEEN $4 AND $5 AND n.recorded_at <= coalesce($6,statement_timestamp())
    ORDER BY n.nav_date,n.published_at DESC
)
SELECT CASE WHEN EXISTS(SELECT FROM permitted) AND EXISTS(SELECT FROM visible) THEN
    coalesce((SELECT jsonb_agg(to_jsonb(editions) ORDER BY nav_date) FROM editions),'[]'::jsonb) END
