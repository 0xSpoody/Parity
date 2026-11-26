BEGIN;
SELECT ops.begin_publication(md5('run-calendar')::uuid);

UPDATE reference.trading_day SET recorded_during =
    tstzrange(lower(recorded_during), ops.publication_recorded_at(), '[)')
WHERE id = md5('run-graph-day')::uuid;

INSERT INTO reference.trading_day (id, calendar_id, trading_date, disposition, evidence_id)
VALUES (md5('run-calendar-day')::uuid, md5('cal-b')::uuid, '2024-11-02', 'special', md5('ev-calendar')::uuid);

INSERT INTO reference.trading_session (day_id, session_code, session_during, evidence_id)
VALUES (
    md5('run-calendar-day')::uuid, 'overnight', '[2024-11-03 02:00+00,2024-11-03 07:00+00)', md5('ev-calendar')::uuid
);

SELECT ops.finish_publication(1, 'daily', 'revision-calendar', md5('run-graph')::uuid);
COMMIT;
