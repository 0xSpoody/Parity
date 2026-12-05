WITH closed AS (
    UPDATE instrument.identifier_assignment a
    SET recorded_during=tstzrange(lower(recorded_during),ops.publication_recorded_at(),'[)')
    WHERE a.id=$1 AND upper_inf(a.recorded_during)
    RETURNING a.*
), retained AS (
    INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
        value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
    SELECT a.namespace_id,a.scope_kind,a.target_kind,a.scope_venue_id,a.scope_segment_id,
        a.value,a.instrument_id,a.listing_id,a.listing_segment_id,a.is_primary,a.evidence_id,part.interval
    FROM closed a CROSS JOIN LATERAL unnest(tstzmultirange(a.effective_during)-tstzmultirange($3::tstzrange)) part(interval)
)
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT a.namespace_id,a.scope_kind,a.target_kind,a.scope_venue_id,a.scope_segment_id,
    a.value,l.instrument_id,l.id,l.segment_id,a.is_primary,$4,$3
FROM closed a JOIN instrument.listing l ON l.id=$2
RETURNING id
