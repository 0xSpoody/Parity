-- Synthetic-only identities and permissions.
INSERT INTO source.provider (id,code,name)
VALUES (md5('investment-fixture')::uuid,'investment-fixture','Synthetic investment data');
INSERT INTO source.dataset (id,provider_id,code,description)
VALUES (md5('fixture-investment-dataset')::uuid,md5('investment-fixture')::uuid,
        'investment-fixture','Synthetic investment reference revisions');
INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT md5('fixture-investment-dataset')::uuid,use_code,'internal','allow','synthetic-only','[2000-01-01 00:00+00,)'
FROM unnest(ARRAY['ingest','retain','publish']) AS p(use_code);

INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('fixture-investment-registry')::uuid,md5('reference-fixture-dataset')::uuid,
        'bootstrap',decode(repeat('01',32),'hex'),'investment-registry','fixture:investment-registry',0,transaction_timestamp());
INSERT INTO source.evidence (id,artifact_id,locator,basis)
VALUES (md5('fixture-investment-evidence')::uuid,md5('fixture-investment-registry')::uuid,'registry','observed');
BEGIN;
INSERT INTO ops.ingestion_run (id,dataset_id,artifact_id,importer_version)
VALUES (md5('fixture-investment-bootstrap')::uuid,md5('reference-fixture-dataset')::uuid,
        md5('fixture-investment-registry')::uuid,'bootstrap');
SELECT ops.begin_publication(md5('fixture-investment-bootstrap')::uuid);
INSERT INTO instrument.issuer (id,entity_key,legal_name,evidence_id)
SELECT md5(code)::uuid,code,'Synthetic '||code,md5('fixture-investment-evidence')::uuid
FROM unnest(ARRAY['fixture-amc','fixture-fund','fixture-reit','fixture-invit','fixture-corporate','fixture-sovereign','fixture-state']) AS p(code);
INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
VALUES (md5('fixture-total-index')::uuid,'benchmark','Synthetic total index',md5('fixture-investment-evidence')::uuid);
INSERT INTO instrument.benchmark (instrument_id,administrator_id,benchmark_key,evidence_id)
VALUES (md5('fixture-total-index')::uuid,md5('reference-fixture-administrator')::uuid,
        'fixture-total',md5('fixture-investment-evidence')::uuid);
SELECT ops.finish_publication(8,'fixture-investment-registry','bootstrap',NULL);
COMMIT;
