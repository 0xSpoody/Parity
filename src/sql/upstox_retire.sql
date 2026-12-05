WITH requested AS (
    SELECT key, listing, source_locator
    FROM jsonb_to_recordset($1) AS x(key text, listing uuid, source_locator text)
), matched AS (
    SELECT a.*, x.source_locator
    FROM requested x
    JOIN source.artifact proof ON proof.id=$2
    JOIN source.dataset d ON d.id=proof.dataset_id
    JOIN instrument.identifier_namespace n ON n.authority_id=d.provider_id
        AND n.code='upstox-instrument-key' AND n.standard='generic'
        AND n.scope_kind='segment' AND n.target_kind='listing'
    JOIN instrument.identifier_assignment a ON a.namespace_id=n.id AND a.value=x.key AND a.listing_id=x.listing
    JOIN source.evidence e ON e.id=a.evidence_id
    JOIN source.artifact original ON original.id=e.artifact_id AND original.dataset_id=proof.dataset_id
    WHERE upper_inf(a.recorded_during) AND upper_inf(a.effective_during)
      AND lower(a.effective_during)<$3 AND a.effective_during @> $3
      AND NOT EXISTS (
          SELECT FROM instrument.identifier_assignment other
          WHERE other.namespace_id=a.namespace_id AND other.scope_key=a.scope_key AND other.value=a.value
            AND other.id<>a.id AND upper_inf(other.recorded_during)
            AND other.effective_during && tstzrange($3,NULL,'[)')
      )
), closed AS (
    UPDATE instrument.identifier_assignment a
    SET recorded_during=tstzrange(lower(a.recorded_during),ops.publication_recorded_at(),'[)')
    FROM matched m
    WHERE a.id=m.id
    RETURNING a.id
), history AS (
    INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,
        scope_segment_id,value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
    SELECT m.namespace_id,m.scope_kind,m.target_kind,m.scope_venue_id,m.scope_segment_id,m.value,m.instrument_id,
        m.listing_id,m.listing_segment_id,m.is_primary,m.evidence_id,tstzrange(lower(m.effective_during),$3,'[)')
    FROM matched m JOIN closed c USING (id)
    RETURNING value
), evidence AS (
    INSERT INTO source.evidence(artifact_id,locator,basis)
    SELECT $2,'confirmed-removal:' || m.value || ':' || m.source_locator,'observed'
    FROM matched m JOIN closed c USING (id)
    RETURNING id
)
SELECT (SELECT count(*) FROM history), (SELECT count(*) FROM evidence)
