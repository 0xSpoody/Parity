SELECT r.line, coalesce(r.new_listing,l.id) AS listing,
       a.id AS symbol_id, a.value AS symbol, a.series_code::text AS series,
       lower(a.effective_during) AS symbol_since, upper(a.effective_during) AS symbol_end,
       a.evidence_id AS symbol_evidence,
       s.id AS status_id, s.status, lower(s.effective_during) AS status_since,
       upper(s.effective_during) AS status_end, s.evidence_id AS status_evidence,
       EXISTS (
           SELECT FROM instrument.identifier_assignment x
           WHERE x.namespace_id=$3 AND x.scope_key=$2 AND x.value=r.symbol COLLATE "C"
             AND (coalesce(x.series_code::text, '') COLLATE "C") = r.series
             AND x.listing_id IS DISTINCT FROM coalesce(r.new_listing,l.id) AND upper_inf(x.recorded_during)
             AND x.effective_during && tstzrange($4,NULL,'[)')
       ) AS symbol_taken,
       CASE WHEN r.new_listing IS NULL THEN EXISTS (
           SELECT FROM instrument.identifier_assignment x
           WHERE x.namespace_id=$3 AND x.listing_id=l.id AND x.is_primary AND upper_inf(x.recorded_during)
             AND x.effective_during && tstzrange($4,NULL,'()') AND lower(x.effective_during)>$4
       ) ELSE false END AS future_symbol,
       CASE WHEN r.new_listing IS NULL THEN EXISTS (
           SELECT FROM instrument.lifecycle x
           WHERE x.instrument_id=r.instrument AND x.listing_key=l.id AND upper_inf(x.recorded_during)
             AND x.effective_during && tstzrange($4,NULL,'()') AND lower(x.effective_during)>$4
       ) ELSE false END AS future_status
FROM jsonb_to_recordset($1) AS r(line bigint,instrument uuid,line_key text,symbol text,series text,new_listing uuid)
LEFT JOIN LATERAL (
    SELECT id FROM instrument.listing
    WHERE r.new_listing IS NULL AND instrument_id=r.instrument AND segment_id=$2 AND line_key=r.line_key
    LIMIT 1
) l ON true
LEFT JOIN LATERAL (
    SELECT id,value,series_code,effective_during,evidence_id FROM instrument.identifier_assignment
    WHERE namespace_id=$3 AND listing_id=l.id AND is_primary
      AND upper_inf(recorded_during) AND effective_during @> $4::timestamptz
    LIMIT 1
) a ON true
LEFT JOIN LATERAL (
    SELECT id,status,effective_during,evidence_id FROM instrument.lifecycle
    WHERE instrument_id=r.instrument AND listing_key=l.id
      AND upper_inf(recorded_during) AND effective_during @> $4::timestamptz
    LIMIT 1
) s ON true
ORDER BY r.line;
