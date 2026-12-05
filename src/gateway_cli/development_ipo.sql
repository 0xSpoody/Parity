WITH permitted AS MATERIALIZED (
    SELECT dataset_id FROM source.dataset_permission
    WHERE scope_code=$1 AND decision='allow' AND use_code IN ('retain','display')
      AND upper_inf(recorded_during) AND effective_during @> statement_timestamp()
    GROUP BY dataset_id HAVING count(*)=2
), offers AS (
    SELECT i.id,i.issue_key,i.issuer_id,p.code AS venue,o.*,c.code AS currency
    FROM instrument.ipo_issue i JOIN source.provider p ON p.id=i.authority_id
    CROSS JOIN LATERAL (
        SELECT * FROM instrument.ipo_offer r WHERE r.issue_id=i.id
          AND r.effective_at <= coalesce($2,statement_timestamp())
          AND r.recorded_at <= coalesce($3,statement_timestamp())
        ORDER BY r.effective_at DESC,r.source_published_at DESC LIMIT 1
    ) o
    JOIN source.evidence e ON e.id=o.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
    JOIN permitted ON permitted.dataset_id=a.dataset_id
    LEFT JOIN reference.currency c ON c.id=o.currency_id
    WHERE ($4::uuid IS NULL OR i.id=$4) AND ($5::uuid IS NULL OR i.id>$5)
      AND ($6='' OR o.display_name ILIKE $6 OR i.issue_key ILIKE $6)
    ORDER BY i.id LIMIT 31
)
SELECT local_workspace.market_generation($1),ARRAY(
    SELECT jsonb_build_object('issue',o.id,'key',o.issue_key,'issuer',o.issuer_id,'exchange',upper(o.venue),
      'name',o.display_name,'status',o.status,'opens_on',o.opens_on,'closes_on',o.closes_on,
      'currency',o.currency,'minimum',o.min_price::text,'maximum',o.max_price::text,'lot',o.lot,
      'effective_at',o.effective_at,'source_published_at',o.source_published_at,'recorded_at',o.recorded_at,
      'publication',o.publication_version,'admissions',CASE WHEN $4::uuid IS NOT NULL THEN (
          SELECT coalesce(jsonb_agg(jsonb_build_object('instrument',r.instrument_id,'listing',r.listing_id,
            'admitted_on',r.admitted_on) ORDER BY r.listing_id),'[]'::jsonb)
          FROM (
              SELECT DISTINCT ON (ad.listing_id) ad.* FROM instrument.ipo_admission ad
              WHERE ad.issue_id=o.id AND ad.recorded_at <= coalesce($3,statement_timestamp())
              ORDER BY ad.listing_id,ad.source_published_at DESC
          ) r
          JOIN source.evidence e ON e.id=r.evidence_id JOIN source.artifact a ON a.id=e.artifact_id
          JOIN permitted p ON p.dataset_id=a.dataset_id
          JOIN instrument.listing l ON l.id=r.listing_id
          JOIN source.evidence le ON le.id=l.evidence_id JOIN source.artifact la ON la.id=le.artifact_id
          JOIN permitted lp ON lp.dataset_id=la.dataset_id
          JOIN reference.segment s ON s.id=l.segment_id JOIN reference.trading_calendar cal ON cal.id=s.calendar_id
          WHERE r.admitted_on <= (coalesce($2,statement_timestamp()) AT TIME ZONE cal.timezone_name)::date
      ) END)
    FROM offers o ORDER BY o.id
)
