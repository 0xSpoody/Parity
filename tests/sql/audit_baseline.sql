INSERT INTO instrument.identifier_assignment
    (namespace_id, scope_kind, target_kind, value, instrument_id, evidence_id, effective_during)
VALUES
    (md5('isin')::uuid, 'global', 'security', 'INVALID-ISIN', md5('equity-a')::uuid,
        md5('observed')::uuid, '[2001-01-01 00:00+00,2002-01-01 00:00+00)'),
    (md5('isin')::uuid, 'global', 'security', 'INVALID-ISIN', md5('equity-b')::uuid,
        md5('observed')::uuid, '[2002-01-01 00:00+00,)');

INSERT INTO instrument.instrument (id, kind, display_name, evidence_id)
VALUES (md5('index-b')::uuid, 'benchmark', 'Fixture benchmark B', md5('observed')::uuid);
INSERT INTO instrument.benchmark (instrument_id, administrator_id, benchmark_key, evidence_id)
VALUES (md5('index-b')::uuid, md5('issuer-a')::uuid, 'benchmark-b', md5('observed')::uuid);
INSERT INTO instrument.index_constituent (benchmark_id, member_id, evidence_id, effective_during)
VALUES
    (md5('index-a')::uuid, md5('index-b')::uuid, md5('observed')::uuid, '[2024-01-01 00:00+00,)'),
    (md5('index-b')::uuid, md5('index-a')::uuid, md5('observed')::uuid, '[2024-01-01 00:00+00,)');

INSERT INTO ops.ingestion_run (id, dataset_id, importer_version, status, finished_at)
VALUES (md5('failed-run')::uuid, md5('contracts')::uuid, 'baseline-test', 'failed', transaction_timestamp());
INSERT INTO ops.publication_batch (run_id, batch_key, accepted_count)
VALUES (md5('failed-run')::uuid, 'bad-batch', 1);
