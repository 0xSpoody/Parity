BEGIN;
INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('reference-incomplete')::uuid,md5('reference-fixture-dataset')::uuid,
        'bootstrap',decode(repeat('11',32),'hex'),'legacy-incomplete','fixture:incomplete',0,transaction_timestamp());
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES (md5('reference-incomplete-run')::uuid,md5('reference-fixture-dataset')::uuid,
    md5('reference-incomplete')::uuid,'bootstrap');
SELECT ops.begin_publication(md5('reference-incomplete-run')::uuid);
INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
VALUES (md5('incomplete-contract')::uuid,'future','Incomplete',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
VALUES (md5('incomplete-listing')::uuid,md5('incomplete-contract')::uuid,'future',
        md5('reference-fixture-segment')::uuid, md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.derivative_contract(instrument_id,kind,listing_id,segment_id,
        underlying_id,underlying_kind,original_expiry_date,series_key,evidence_id)
SELECT md5('incomplete-contract')::uuid,'future',md5('incomplete-listing')::uuid,
    md5('reference-fixture-segment')::uuid,instrument_id,'benchmark','2026-12-05','incomplete',
    md5('reference-fixture-evidence')::uuid FROM instrument.benchmark WHERE benchmark_key='index-0';
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
VALUES (md5('incomplete-contract')::uuid,md5('incomplete-listing')::uuid,'active',
        md5('reference-fixture-evidence')::uuid,'[2026-01-01 00:00+00,)');
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,
        price_tick,quantity_step,evidence_id,effective_during)
VALUES (md5('incomplete-listing')::uuid,md5('fixture-xts')::uuid,2,0,0.05,1,
        md5('reference-fixture-evidence')::uuid,'[2026-01-01 00:00+00,)');
SELECT ops.finish_publication(1,'legacy-fixture','legacy-incomplete',NULL);
COMMIT;
