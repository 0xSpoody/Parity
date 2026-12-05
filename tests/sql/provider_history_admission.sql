\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF current_database()<>'parity_development' OR session_user<>'parity_dev_admin'
       OR NOT EXISTS (SELECT FROM source.provider WHERE code='parity-dev-test') THEN
        RAISE EXCEPTION 'isolated development fixture required';
    END IF;
END $$;
CREATE TEMP TABLE pilot_ids(name text PRIMARY KEY, id uuid NOT NULL);
GRANT SELECT ON pilot_ids TO parity_dev_data;
INSERT INTO pilot_ids VALUES
    ('provider',gen_random_uuid()),('history',gen_random_uuid()),('origin',gen_random_uuid()),
    ('artifact',gen_random_uuid()),('evidence',gen_random_uuid()),('series',gen_random_uuid());
CREATE FUNCTION pg_temp.ident(key text) RETURNS uuid
LANGUAGE sql STABLE AS $$SELECT id FROM pg_temp.pilot_ids WHERE name=key$$;

INSERT INTO source.provider(id,code,name)
VALUES (pg_temp.ident('provider'),'upstox','Synthetic capture fixture')
ON CONFLICT(code) DO UPDATE SET name=source.provider.name;
UPDATE pilot_ids SET id=(SELECT id FROM source.provider WHERE code='upstox') WHERE name='provider';
INSERT INTO source.dataset(id,provider_id,code,description)
VALUES (pg_temp.ident('history'),pg_temp.ident('provider'),'historical-daily-v3','Synthetic daily history'),
       (pg_temp.ident('origin'),pg_temp.ident('provider'),'instrument-search-v2','Synthetic exact broker key')
ON CONFLICT(provider_id,code) DO UPDATE SET description=source.dataset.description;
UPDATE pilot_ids SET id=(SELECT id FROM source.dataset WHERE provider_id=pg_temp.ident('provider')
  AND code=CASE name WHEN 'history' THEN 'historical-daily-v3' ELSE 'instrument-search-v2' END)
WHERE name IN ('history','origin');
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES(pg_temp.ident('artifact'),pg_temp.ident('origin'),'fixture',decode(repeat('ac',32),'hex'),
  'provider-history-test','fixture:key',14,clock_timestamp());
INSERT INTO source.evidence(id,artifact_id,locator,basis)
VALUES (pg_temp.ident('evidence'),pg_temp.ident('artifact'),'data[0]','observed');
INSERT INTO history_slice.provider_identity_observation VALUES(pg_temp.ident('evidence'),'NSE_EQ|INE002A01018','equity');
INSERT INTO history_slice.provider_series(id,dataset_id,scope_code,instrument_key,frame,valid_during,basis,identity_evidence_id)
SELECT pg_temp.ident('series'),pg_temp.ident('history'),scope_code,'NSE_EQ|INE002A01018','1d',
    '[2000-01-01,2020-01-01)','unspecified',pg_temp.ident('evidence') FROM local_workspace.account WHERE singleton;
INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT pg_temp.ident('history'),u,scope_code,CASE WHEN u='display' THEN 'deny' ELSE 'allow' END,
    'Synthetic provider-only retention',tstzrange(transaction_timestamp(),NULL,'[)')
FROM local_workspace.account CROSS JOIN unnest(ARRAY['receive','process','retain','persist-raw','display']) u
WHERE singleton AND NOT EXISTS (SELECT FROM source.dataset_permission p
  WHERE p.dataset_id=pg_temp.ident('history') AND p.use_code=u AND p.scope_code=local_workspace.account.scope_code);
INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT pg_temp.ident('origin'),u,scope_code,'allow','Synthetic key observation',tstzrange(transaction_timestamp(),NULL,'[)')
FROM local_workspace.account CROSS JOIN unnest(ARRAY['process','retain']) u
WHERE singleton;
DO $$ BEGIN
    IF history_slice.provider_series_frame(pg_temp.ident('series'))<>'1d'
       OR history_slice.provider_series_frame(pg_temp.ident('series')) IS NULL THEN
        RAISE EXCEPTION 'authorized admission failed';
    END IF;
END $$;

SET LOCAL ROLE parity_dev_data;
SELECT history_slice.enqueue_provider_history(pg_temp.ident('series'),'2000-01-01','2009-12-31',1);
SELECT history_slice.enqueue_provider_history(pg_temp.ident('series'),'2010-01-01','2019-12-31',1);
DO $$
DECLARE first_job record;
DECLARE other_job record;
DECLARE replay uuid;
BEGIN
    SELECT * INTO STRICT first_job FROM history_slice.claim_due_provider_history(1);
    SELECT * INTO STRICT other_job FROM history_slice.claim_due_provider_history(1);
    IF first_job.window_id=other_job.window_id THEN RAISE EXCEPTION 'lease overlap'; END IF;
    IF NOT history_slice.provider_history_claim_current(other_job.window_id,other_job.lease_token)
       OR history_slice.provider_history_claim_current(other_job.window_id,gen_random_uuid()) THEN
        RAISE EXCEPTION 'lease validation failed';
    END IF;
    IF NOT history_slice.finish_provider_history(first_job.window_id,first_job.lease_token,'transport',600,
          NULL,NULL,NULL,NULL,NULL,NULL) THEN RAISE EXCEPTION 'retry failed'; END IF;
    IF NOT history_slice.finish_provider_history(other_job.window_id,other_job.lease_token,'captured',1,
          clock_timestamp(),clock_timestamp(),decode(repeat('cf',32),'hex'),'file:///fixture.pvh',100,10) THEN
        RAISE EXCEPTION 'capture failed';
    END IF;
    replay := history_slice.enqueue_provider_history(pg_temp.ident('series'),other_job.first_date,other_job.last_date,1);
    IF replay<>other_job.window_id OR EXISTS(SELECT FROM history_slice.claim_due_provider_history(4))
       OR history_slice.finish_provider_history(other_job.window_id,other_job.lease_token,'captured',1,
          clock_timestamp(),clock_timestamp(),decode(repeat('cf',32),'hex'),'file:///fixture.pvh',100,10) THEN
        RAISE EXCEPTION 'durable terminal state failed';
    END IF;
    BEGIN
        PERFORM history_slice.enqueue_provider_history(pg_temp.ident('series'),'2000-01-01','2010-01-01',1);
        RAISE EXCEPTION 'oversized window accepted' USING ERRCODE='P4444';
    EXCEPTION WHEN raise_exception THEN NULL;
    END;
END $$;
RESET ROLE;
DO $$ BEGIN
    IF (SELECT count(*) FROM history_slice.provider_history_capture WHERE series_id=pg_temp.ident('series'))<>1
       OR NOT EXISTS (SELECT FROM history_slice.provider_history_window
         WHERE series_id=pg_temp.ident('series') AND status='retry' AND outcome='transport') THEN
        RAISE EXCEPTION 'private receipt and isolated retry required';
    END IF;
END $$;
UPDATE history_slice.provider_history_window SET retry_at=clock_timestamp() WHERE outcome='transport' AND series_id=pg_temp.ident('series');
RESET ROLE;
SELECT window_id,lease_token FROM history_slice.claim_provider_history(pg_temp.ident('series'),1) \gset
UPDATE history_slice.provider_history_window SET lease_until=clock_timestamp()-interval '1 second' WHERE id=:'window_id';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM history_slice.claim_provider_history(pg_temp.ident('series'),1) WHERE attempt=3) THEN
        RAISE EXCEPTION 'expired lease recovery failed';
    END IF;
END $$;
DO $$
DECLARE exhausted record;
BEGIN
    SELECT id,lease INTO STRICT exhausted FROM history_slice.provider_history_window
    WHERE series_id=pg_temp.ident('series') AND attempt=3;
    IF NOT history_slice.finish_provider_history(exhausted.id,exhausted.lease,'empty',900,
        NULL,NULL,NULL,NULL,NULL,NULL) THEN
        RAISE EXCEPTION 'empty response did not settle the active lease';
    END IF;
    IF NOT EXISTS (SELECT FROM history_slice.provider_history_window
        WHERE id=exhausted.id AND status='quarantined' AND outcome='empty' AND lease IS NULL) THEN
        RAISE EXCEPTION 'empty response budget did not preserve a recoverable terminal outcome';
    END IF;
END $$;
UPDATE history_slice.provider_series SET withdrawn_at=clock_timestamp() WHERE id=pg_temp.ident('series');
DO $$ BEGIN
    IF EXISTS(SELECT FROM history_slice.claim_due_provider_history(4)) THEN
        RAISE EXCEPTION 'withdrawn admission exposed a future lease';
    END IF;
END $$;
ROLLBACK;
SELECT 'PASS provider admission, bounded leases, private receipt, retry, replay, recovery and withdrawal';
