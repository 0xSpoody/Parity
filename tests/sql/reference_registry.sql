INSERT INTO source.provider (id,code,name)
VALUES (md5('reference-fixture')::uuid,'reference-fixture','Synthetic index and derivative data');

INSERT INTO source.dataset (id,provider_id,code,description)
VALUES (md5('reference-fixture-dataset')::uuid,md5('reference-fixture')::uuid,'reference-fixture','Synthetic revisions');

INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT md5('reference-fixture-dataset')::uuid,use_code,'internal','allow','synthetic-only','[2000-01-01 00:00+00,)'
FROM unnest(ARRAY['ingest','retain','publish']) AS p(use_code);

INSERT INTO reference.currency (id,code,name,minor_unit)
VALUES (md5('fixture-xts')::uuid,'XTS','Test currency',2);

INSERT INTO reference.venue (id,code,name)
VALUES (md5('reference-fixture-venue')::uuid,'FIXTURE-REF','Synthetic reference venue');

INSERT INTO reference.segment (id,venue_id,calendar_id,code,name)
VALUES (md5('reference-fixture-segment')::uuid,md5('reference-fixture-venue')::uuid,
        md5('fixture-calendar')::uuid,'derivatives','Synthetic derivatives');

INSERT INTO instrument.identifier_namespace (id,authority_id,code,scope_kind,target_kind,definition)
SELECT md5(code)::uuid,md5('reference-fixture')::uuid,code,'segment','listing','Synthetic reference namespace'
FROM unnest(ARRAY['exchange-token','provider-token','contract-symbol']) AS n(code);

INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('reference-fixture-bootstrap')::uuid,md5('reference-fixture-dataset')::uuid,
        'bootstrap',decode(repeat('00',32),'hex'),'bootstrap','fixture:registry',0,transaction_timestamp());
INSERT INTO source.evidence (id,artifact_id,locator,basis)
VALUES (md5('reference-fixture-evidence')::uuid,md5('reference-fixture-bootstrap')::uuid,'registry','observed');

BEGIN;
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES (md5('reference-fixture-bootstrap-run')::uuid,md5('reference-fixture-dataset')::uuid,
    md5('reference-fixture-bootstrap')::uuid,'bootstrap');
SELECT ops.begin_publication(md5('reference-fixture-bootstrap-run')::uuid);
INSERT INTO instrument.issuer (id,entity_key,legal_name,evidence_id)
VALUES (md5('reference-fixture-administrator')::uuid,'reference-fixture-administrator',
    'Synthetic benchmark administrator',md5('reference-fixture-evidence')::uuid);
SELECT ops.finish_publication(1,'fixture-registry','bootstrap',NULL);
COMMIT;
