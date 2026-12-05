-- The display grants for reference facts and price history are independent.
WITH display_evidence AS NOT MATERIALIZED (
    SELECT e.id FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
    WHERE EXISTS (
        SELECT FROM source.dataset_permission p WHERE p.dataset_id=a.dataset_id
          AND p.scope_code=$1 AND p.use_code='display' AND p.decision='allow'
          AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during)
    )
), search_ids AS (
    SELECT i.id FROM instrument.active_investment i WHERE upper(i.display_name) LIKE $10
    UNION
    SELECT a.instrument_id FROM instrument.identifier_assignment a
    WHERE a.standard='symbol_series' AND a.is_primary AND upper_inf(a.recorded_during)
      AND a.effective_during @> statement_timestamp() AND upper(a.value) LIKE $10
    UNION
    SELECT ii.instrument_id FROM instrument.isin_identity ii WHERE ii.isin=$2
), matching AS (
    SELECT l.id AS listing_id,i.id AS instrument_id,i.display_name,i.kind,v.code::text AS exchange,
           s.venue_id,s.code AS segment,s.id AS segment_id,s.calendar_id,cal.timezone_name,
           sym.value AS symbol,sym.series_code AS series,isin.value AS isin,
           CASE
              WHEN $2='' THEN 0
              WHEN upper(sym.value)=$2 OR isin.value=$2 THEN 0
              WHEN starts_with(upper(sym.value),$2) THEN 1
              WHEN starts_with(upper(i.display_name),$2) THEN 2
              ELSE 3
           END AS rank
    FROM instrument.listing l
    JOIN display_evidence listing_source ON listing_source.id=l.evidence_id
    JOIN instrument.active_investment i ON i.id=l.instrument_id
    JOIN display_evidence instrument_source ON instrument_source.id=i.evidence_id
    JOIN reference.segment s ON s.id=l.segment_id
    JOIN reference.venue v ON v.id=s.venue_id
    JOIN reference.trading_calendar cal ON cal.id=s.calendar_id
    JOIN LATERAL (
        SELECT a.value,a.series_code FROM instrument.identifier_assignment a
        JOIN display_evidence symbol_source ON symbol_source.id=a.evidence_id
        WHERE a.listing_id=l.id AND a.standard='symbol_series' AND a.is_primary
          AND a.effective_during @> statement_timestamp() AND upper_inf(a.recorded_during)
        ORDER BY a.id LIMIT 1
    ) sym ON true
    LEFT JOIN LATERAL (
        SELECT a.value FROM instrument.identifier_assignment a
        JOIN display_evidence isin_source ON isin_source.id=a.evidence_id
        WHERE a.instrument_id=i.id AND a.standard='isin'
          AND a.effective_during @> statement_timestamp() AND upper_inf(a.recorded_during)
    ) isin ON true
    WHERE $11::uuid IS NULL AND ($3::uuid IS NULL OR l.id=$3)
      AND ($5::uuid[] IS NULL OR l.id=ANY($5))
      AND ($7::text IS NULL OR v.code::text=$7 OR s.venue_id::text=$7)
      AND ($8::text IS NULL OR replace(i.kind,'_','')=$8
        OR ($8 IN ('etf','mutualfund') AND EXISTS (
            SELECT FROM instrument.issued_security u
            JOIN instrument.scheme_profile sp ON sp.scheme_id=u.scheme_id
              AND sp.vehicle=CASE $8 WHEN 'etf' THEN 'etf' ELSE 'mutual_fund' END
            JOIN display_evidence ud ON ud.id=sp.evidence_id
            WHERE u.instrument_id=i.id AND sp.effective_during @> statement_timestamp()
              AND upper_inf(sp.recorded_during)
        )))
      AND ($3 IS NOT NULL OR $5 IS NOT NULL OR (
          NOT EXISTS (SELECT FROM instrument.lifecycle lf WHERE lf.listing_id=l.id
             AND lf.status IN ('expired','delisted','retired') AND lf.effective_during @> statement_timestamp()
             AND upper_inf(lf.recorded_during))
      ))
      AND ($9::uuid IS NULL OR s.id=$9)
      AND ($2='' OR i.id IN (SELECT id FROM search_ids))
      AND ($2='' OR upper(sym.value) LIKE $10 OR upper(i.display_name) LIKE $10 OR isin.value=$2)
    UNION ALL
    SELECT NULL,i.id,i.display_name,i.kind,NULL,NULL,NULL,NULL,NULL,NULL,
           coalesce(b.benchmark_key::text,f.code,i.display_name),NULL,isin.value,
           CASE
              WHEN $2='' OR upper(b.benchmark_key::text)=$2 OR f.code=$2 OR isin.value=$2 THEN 0
              WHEN starts_with(upper(i.display_name),$2) OR starts_with(upper(sp.name),$2) THEN 2
              ELSE 3
           END
    FROM instrument.active_investment i
    JOIN display_evidence instrument_source ON instrument_source.id=i.evidence_id
    LEFT JOIN instrument.benchmark b ON b.instrument_id=i.id
      AND EXISTS (SELECT FROM display_evidence e WHERE e.id=b.evidence_id)
    LEFT JOIN instrument.issued_security u ON u.instrument_id=i.id
      AND EXISTS (SELECT FROM display_evidence e WHERE e.id=u.evidence_id)
    LEFT JOIN instrument.scheme_profile sp ON sp.scheme_id=u.scheme_id AND sp.vehicle='mutual_fund'
      AND upper_inf(sp.recorded_during) AND sp.effective_during @> statement_timestamp()
      AND EXISTS (SELECT FROM display_evidence e WHERE e.id=sp.evidence_id)
    LEFT JOIN LATERAL (
        SELECT a.value FROM instrument.identifier_assignment a
        JOIN display_evidence e ON e.id=a.evidence_id
        WHERE a.instrument_id=i.id AND a.standard='isin' AND upper_inf(a.recorded_during)
          AND a.effective_during @> statement_timestamp()
        ORDER BY a.value LIMIT 1
    ) isin ON true
    LEFT JOIN LATERAL (
        SELECT code.external_code::text AS code FROM instrument.fund_external_code code
        JOIN display_evidence e ON e.id=code.evidence_id
        WHERE code.instrument_id=i.id AND upper_inf(code.recorded_during)
          AND code.effective_during @> statement_timestamp()
        ORDER BY (code.external_code::text=$2) DESC,code.external_code LIMIT 1
    ) f ON true
    WHERE $3 IS NULL AND $5 IS NULL AND $7 IS NULL AND $9 IS NULL
      AND ($11 IS NULL OR i.id=$11)
      AND ((b.instrument_id IS NOT NULL AND ($8 IS NULL OR $8='benchmark'))
        OR (sp.scheme_id IS NOT NULL AND ($8 IS NULL OR $8 IN ('mutualfund','fundunit'))))
      AND NOT EXISTS (SELECT FROM instrument.listing l WHERE l.instrument_id=i.id)
      AND ($11 IS NOT NULL OR NOT EXISTS (
          SELECT FROM instrument.lifecycle lf WHERE lf.instrument_id=i.id AND lf.listing_id IS NULL
            AND lf.status IN ('expired','delisted','retired') AND lf.effective_during @> statement_timestamp()
            AND upper_inf(lf.recorded_during)))
      AND ($2='' OR upper(i.display_name) LIKE $10 OR upper(sp.name) LIKE $10
        OR upper(b.benchmark_key::text) LIKE $10 OR f.code=$2 OR isin.value=$2
        OR EXISTS (SELECT FROM instrument.identifier_assignment a
            JOIN display_evidence e ON e.id=a.evidence_id
            WHERE b.instrument_id=a.instrument_id AND a.listing_id IS NULL
              AND upper(a.value) LIKE $10 AND upper_inf(a.recorded_during)
              AND a.effective_during @> statement_timestamp()))
), page AS (
    SELECT * FROM matching
    WHERE $4::uuid IS NULL OR (rank, listing_id IS NULL, coalesce(listing_id,instrument_id)) > (
        SELECT rank, listing_id IS NULL, coalesce(listing_id,instrument_id) FROM matching
        WHERE (listing_id=$4 AND NOT $12::bool) OR (listing_id IS NULL AND instrument_id=$4 AND $12::bool))
    ORDER BY rank,listing_id IS NULL,coalesce(listing_id,instrument_id) LIMIT $6
)
SELECT coalesce(page.listing_id,page.instrument_id),jsonb_build_object(
   'instrument',page.instrument_id,'listing',page.listing_id,'name',page.display_name,'symbol',page.symbol,
   'kind',replace(page.kind,'_',''),'class',replace(page.kind,'_',''),
   'venue',page.exchange,'venue_id',page.venue_id,'segment',page.segment,'segment_id',page.segment_id,
   'series',page.series,'isin',page.isin,'timezone',page.timezone_name,'currency',curr.code,
   'status',coalesce(stat.status,'unknown'),'reference_only',page.listing_id IS NULL OR page.kind='benchmark','live',false,
   'fund',fund.detail,'index_products',products.related,
   'scales',CASE WHEN terms.id IS NOT NULL THEN jsonb_build_array(terms.price_scale,terms.quantity_scale) END,
   'tick',terms.price_tick::text,'step',terms.quantity_step::text,
   'eod',CASE WHEN price.trading_date IS NOT NULL THEN jsonb_build_object(
      'source',price.source,'trading_date',price.trading_date,
      'open',price.open::text,'high',price.high::text,'low',price.low::text,
      'close',price.close::text,'volume',price.volume::text,'previous_close',prior.close::text,
      'previous_date',prior.trading_date,
      'comparable',coalesce(factors.comparable,false)
   ) END)
FROM page
LEFT JOIN instrument.listing_terms terms ON terms.listing_id=page.listing_id AND upper_inf(terms.recorded_during)
   AND terms.effective_during @> statement_timestamp()
   AND EXISTS (SELECT FROM display_evidence e WHERE e.id=terms.evidence_id)
LEFT JOIN reference.currency curr ON curr.id=terms.quote_currency_id
LEFT JOIN instrument.lifecycle stat ON stat.instrument_id=page.instrument_id
   AND stat.listing_id IS NOT DISTINCT FROM page.listing_id AND upper_inf(stat.recorded_during)
   AND stat.effective_during @> statement_timestamp()
   AND EXISTS (SELECT FROM display_evidence e WHERE e.id=stat.evidence_id)
LEFT JOIN LATERAL (
    SELECT jsonb_build_object('scheme',scheme.id,'name',sp.name,'manager',manager.legal_name,
        'vehicle',sp.vehicle,'status',sp.scheme_status,'plan',u.plan_code,'option',u.option_code,
        'unit_class',u.unit_class_code,'latest_nav',nav.valuation) AS detail
    FROM instrument.issued_security u
    JOIN display_evidence us ON us.id=u.evidence_id
    JOIN instrument.fund_scheme scheme ON scheme.id=u.scheme_id
    JOIN display_evidence ss ON ss.id=scheme.evidence_id
    JOIN instrument.scheme_profile sp ON sp.scheme_id=scheme.id
      AND upper_inf(sp.recorded_during) AND sp.effective_during @> statement_timestamp()
    JOIN display_evidence ps ON ps.id=sp.evidence_id
    LEFT JOIN instrument.issuer manager ON manager.id=scheme.manager_id
      AND EXISTS (SELECT FROM display_evidence e WHERE e.id=manager.evidence_id)
    LEFT JOIN LATERAL (
        SELECT jsonb_build_object('date',n.nav_date,'value',n.nav::text,'source',p.name) AS valuation
        FROM source.provider p JOIN source.dataset d ON d.provider_id=p.id AND d.code='fund-nav'
        JOIN history_slice.fund_nav n ON n.dataset_id=d.id AND n.instrument_id=u.instrument_id
        WHERE $11 IS NOT NULL AND sp.vehicle='mutual_fund' AND p.code='amfi'
          AND 3=(SELECT count(*) FROM source.dataset_permission g WHERE g.dataset_id=d.id
              AND g.scope_code=$1 AND g.use_code IN ('retain','display','query-raw') AND g.decision='allow'
              AND g.effective_during @> statement_timestamp() AND upper_inf(g.recorded_during))
        ORDER BY n.nav_date DESC,n.published_at DESC LIMIT 1
    ) nav ON true
    WHERE ($3 IS NOT NULL OR $11 IS NOT NULL) AND page.kind='fund_unit' AND u.instrument_id=page.instrument_id
) fund ON true
LEFT JOIN LATERAL (
    SELECT jsonb_agg(to_jsonb(p) ORDER BY p.role,p.name,p.scheme) AS related FROM (
        SELECT s.id AS scheme,sp.name,sp.vehicle,sp.benchmark_role AS role
        FROM instrument.scheme_profile sp
        JOIN display_evidence ps ON ps.id=sp.evidence_id
        JOIN instrument.fund_scheme s ON s.id=sp.scheme_id
        JOIN display_evidence ss ON ss.id=s.evidence_id
        WHERE ($3 IS NOT NULL OR $11 IS NOT NULL) AND page.kind='benchmark'
          AND sp.benchmark_id=page.instrument_id AND sp.scheme_status='active'
          AND upper_inf(sp.recorded_during) AND sp.effective_during @> statement_timestamp()
        ORDER BY sp.benchmark_role,sp.name,s.id LIMIT 32
    ) p
) products ON true
LEFT JOIN LATERAL (
    SELECT r.id AS route_id,r.dataset_id,r.valid_during,p.name AS source,last.*
    FROM history_slice.eod_route r
    JOIN source.dataset d ON d.id=r.dataset_id JOIN source.provider p ON p.id=d.provider_id
    JOIN LATERAL (
        SELECT b.trading_date,b.open,b.high,b.low,b.close,b.volume FROM history_slice.eod_bar b
        WHERE b.route_id=r.id AND r.valid_during @> b.trading_date
          AND b.trading_date <= (statement_timestamp() AT TIME ZONE page.timezone_name)::date
        ORDER BY b.trading_date DESC,b.edition DESC LIMIT 1
    ) last ON true
    WHERE r.listing_id=page.listing_id AND r.instrument_id=page.instrument_id
      AND r.exchange=page.exchange AND r.isin=page.isin
      AND 2=(SELECT count(DISTINCT g.use_code) FROM source.dataset_permission g WHERE g.dataset_id=r.dataset_id
          AND g.scope_code=$1 AND g.use_code IN ('display','query-raw') AND g.decision='allow'
          AND g.effective_during @> statement_timestamp() AND upper_inf(g.recorded_during))
    ORDER BY last.trading_date DESC,r.id LIMIT 1
) price ON true
LEFT JOIN LATERAL (
    SELECT b.trading_date,b.close FROM history_slice.eod_bar b
    WHERE b.route_id=price.route_id AND price.valid_during @> b.trading_date AND b.trading_date=(
        SELECT day.trading_date FROM reference.trading_day day WHERE day.calendar_id=page.calendar_id
          AND day.trading_date<price.trading_date AND day.allows_sessions AND upper_inf(day.recorded_during)
        ORDER BY day.trading_date DESC LIMIT 1
    )
    ORDER BY b.edition DESC LIMIT 1
) prior ON true
LEFT JOIN LATERAL (
    SELECT count(*)=2 AND count(DISTINCT f.factor)=1 AS comparable
    FROM (
        SELECT DISTINCT ON (r.trading_date) (r.payload->>'factor')::numeric AS factor
        FROM history_slice.eod_research r WHERE r.route_id=price.route_id AND r.kind='adjusted-close'
          AND r.ordinal=0 AND r.trading_date IN (price.trading_date,prior.trading_date)
        ORDER BY r.trading_date,r.edition DESC
    ) f
    WHERE f.factor>0 AND prior.trading_date IS NOT NULL
      AND price.trading_date-prior.trading_date+1=(SELECT count(*) FROM reference.trading_day day
          WHERE day.calendar_id=page.calendar_id AND upper_inf(day.recorded_during)
            AND day.trading_date BETWEEN prior.trading_date AND price.trading_date)
      AND EXISTS (
        SELECT FROM source.dataset_permission g WHERE g.dataset_id=price.dataset_id
          AND g.scope_code=$1 AND g.use_code='query-derived' AND g.decision='allow'
          AND g.effective_during @> statement_timestamp() AND upper_inf(g.recorded_during)
    )
) factors ON true
ORDER BY page.rank,page.listing_id IS NULL,coalesce(page.listing_id,page.instrument_id)
