WITH staging_upstox AS (
    SELECT * FROM jsonb_to_recordset($4) AS x(key text,exchange text,symbol text,
        series text,isin text,suspended bool,overlap bool)
),
candidates AS (
    SELECT x.key,l.id listing_id,l.instrument_id, l.segment_id,s.venue_id,n.id namespace_id,
        count(*) OVER(PARTITION BY x.key) matches
    FROM staging_upstox x JOIN instrument.identifier_assignment isin ON isin.standard='isin' AND isin.value=x.isin
        AND upper_inf(isin.recorded_during) AND isin.effective_during @> $3
    JOIN instrument.listing l ON l.instrument_id=isin.instrument_id
    JOIN instrument.active_investment i ON i.id=l.instrument_id AND i.kind IN ('equity','fund_unit')
    JOIN reference.segment s ON s.id=l.segment_id JOIN reference.venue v ON v.id=s.venue_id AND v.code=x.exchange
    JOIN reference.trading_calendar c ON c.id=s.calendar_id
    JOIN instrument.identifier_assignment sym ON sym.listing_id=l.id AND sym.standard='symbol_series'
        AND sym.value=x.symbol AND sym.series_code=x.series AND sym.effective_during @> $3
        AND upper_inf(sym.recorded_during)
    JOIN source.dataset d ON d.id=$1 JOIN instrument.identifier_namespace n ON n.authority_id=d.provider_id
        AND n.code='upstox-instrument-key' AND n.standard='generic' AND n.scope_kind='segment' AND n.target_kind='listing'
    WHERE (NOT x.suspended OR EXISTS(
        SELECT FROM instrument.lifecycle state JOIN source.evidence ev ON ev.id=state.evidence_id
        JOIN source.artifact dated ON dated.id=ev.artifact_id AND dated.dataset_id<>$1
        WHERE state.listing_id=l.id AND upper_inf(state.recorded_during)
             AND state.effective_during @> $3 AND state.status IN ('active','suspended','expired','delisted')
             AND (dated.source_published_at AT TIME ZONE c.timezone_name)::date=($3::timestamptz AT TIME ZONE c.timezone_name)::date
    )) AND NOT EXISTS (SELECT FROM instrument.identifier_assignment old WHERE old.namespace_id=n.id
        AND old.value=x.key AND upper_inf(old.recorded_during) AND old.effective_during && tstzrange($3,NULL,'[)')
        AND (old.listing_id<>l.id OR old.scope_segment_id<>l.segment_id))
),
next_upstox AS MATERIALIZED (
    SELECT key,listing_id,instrument_id,segment_id,venue_id,namespace_id,$2::uuid artifact_id
    FROM candidates WHERE matches=1
), new_keys AS (
    SELECT b.* FROM next_upstox b
    WHERE NOT EXISTS(
        SELECT FROM instrument.identifier_assignment a WHERE a.namespace_id=b.namespace_id
          AND a.scope_segment_id=b.segment_id AND a.value=b.key AND a.listing_id=b.listing_id
          AND upper_inf(a.recorded_during) AND a.effective_during && tstzrange($3,NULL,'[)')
    )
), evidence AS (
    INSERT INTO source.evidence(artifact_id,locator,basis)
    SELECT artifact_id,key,'observed' FROM new_keys RETURNING id,locator
), attached AS (
    INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,
        scope_segment_id,value,instrument_id,listing_id,listing_segment_id,evidence_id,effective_during,recorded_during)
    SELECT b.namespace_id,'segment','listing',b.venue_id,b.segment_id,b.key,b.instrument_id,b.listing_id,b.segment_id,
        e.id,tstzrange($3,NULL,'[)'),tstzrange(ops.publication_recorded_at(),NULL,'[)')
    FROM new_keys b JOIN evidence e ON e.locator=b.key
    RETURNING 1
)
SELECT (SELECT count(*) FROM next_upstox), (SELECT count(*) FROM attached),
       (SELECT count(DISTINCT instrument_id) FROM next_upstox)
