INSERT INTO instrument.instrument (id, kind, display_name, evidence_id)
SELECT md5(key)::uuid, 'benchmark', key, md5('ev-graph')::uuid
FROM unnest(ARRAY['graph-a', 'graph-b', 'graph-c']) AS keys(key);

INSERT INTO instrument.benchmark (instrument_id, administrator_id, benchmark_key, evidence_id)
SELECT md5(key)::uuid, i.id, key, md5('ev-graph')::uuid
FROM instrument.issuer i CROSS JOIN unnest(ARRAY['graph-a', 'graph-b', 'graph-c']) AS keys(key);

INSERT INTO instrument.index_constituent (benchmark_id, member_id, evidence_id, effective_during)
VALUES
    (md5('graph-a')::uuid, md5('graph-b')::uuid, md5('ev-graph')::uuid, '[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
    (md5('graph-b')::uuid, md5('graph-a')::uuid, md5('ev-graph')::uuid, '[2024-02-01 00:00+00,)');

INSERT INTO reference.trading_day (id, calendar_id, trading_date, disposition, evidence_id)
VALUES (md5('run-graph-day')::uuid, md5('cal-b')::uuid, '2024-11-02', 'closed', md5('ev-graph')::uuid);
