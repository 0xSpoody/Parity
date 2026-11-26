INSERT INTO instrument.listing (id, instrument_id, instrument_kind, segment_id, line_key, evidence_id)
SELECT md5(l.key)::uuid, a.instrument_id, 'equity', md5(l.segment)::uuid, l.line, md5('ev-terms')::uuid
FROM instrument.identifier_assignment a CROSS JOIN (VALUES
    ('dual-eq', 'a-cash', 'line-1'), ('dual-be', 'a-cash', 'line-2'), ('dual-other', 'b-cash', 'line-3')
) AS l(key, segment, line)
WHERE a.standard = 'isin' AND a.value = 'XS0000000108';

INSERT INTO instrument.identifier_assignment
    (namespace_id, scope_kind, target_kind, scope_venue_id, scope_segment_id, value, series_code,
        instrument_id, listing_id, listing_segment_id, is_primary, evidence_id, effective_during)
SELECT md5('symbol-series')::uuid, 'segment', 'listing', md5('venue-a')::uuid, l.segment_id, 'DUAL',
    CASE WHEN l.id = md5('dual-eq')::uuid THEN 'EQ' ELSE 'BE' END,
    l.instrument_id, l.id, l.segment_id, true, md5('ev-terms')::uuid, '[2024-01-01 00:00+00,)'
FROM instrument.listing l WHERE l.segment_id = md5('a-cash')::uuid;

INSERT INTO instrument.identifier_assignment
    (namespace_id, scope_kind, target_kind, scope_venue_id, value, instrument_id,
        listing_id, listing_segment_id, evidence_id, effective_during)
SELECT md5('scrip-code')::uuid, 'venue', 'listing', md5('venue-b')::uuid, '00111', l.instrument_id,
    l.id, l.segment_id, md5('ev-terms')::uuid, '[2024-01-01 00:00+00,)'
FROM instrument.listing l WHERE l.id = md5('dual-other')::uuid;
