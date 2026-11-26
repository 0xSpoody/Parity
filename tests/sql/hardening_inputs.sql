INSERT INTO source.artifact (id, dataset_id, format_version, sha256, source_revision, storage_uri, byte_size, captured_at)
SELECT md5('artifact-' || name)::uuid, md5('contracts')::uuid, 'v1',
       decode(md5(name) || md5(name), 'hex'), 'revision-' || name, 'fixture://' || name, 32, '2024-01-01 00:00+00'
FROM unnest(ARRAY['newer', 'older', 'terms', 'failed', 'graph', 'calendar', 'inflight']) AS names(name);

INSERT INTO source.evidence (id, artifact_id, locator, basis)
SELECT md5('ev-' || name)::uuid, md5('artifact-' || name)::uuid, 'row:1', 'observed'
FROM unnest(ARRAY['newer', 'older', 'terms', 'failed', 'graph', 'calendar', 'inflight']) AS names(name);

INSERT INTO ops.ingestion_run (id, dataset_id, artifact_id, importer_version)
SELECT md5('run-' || name)::uuid, md5('contracts')::uuid,
    md5('artifact-' || CASE name WHEN 'replay' THEN 'newer' WHEN 'inflight-copy' THEN 'inflight' ELSE name END)::uuid,
    'fixture-v1'
FROM unnest(ARRAY['newer', 'older', 'terms', 'failed', 'graph', 'calendar', 'replay', 'inflight', 'inflight-copy']) AS names(name);
