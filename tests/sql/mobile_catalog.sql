-- Add two distinct cash listings for the synthetic equity shared by this fixture.
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES(md5('mobile-catalog-artifact')::uuid,md5('reference-fixture-dataset')::uuid,
       'synthetic',decode(repeat('41',32),'hex'),'mobile-fixture','fixture:mobile-catalog',0,clock_timestamp());
BEGIN;
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES(md5('mobile-catalog-run')::uuid,md5('reference-fixture-dataset')::uuid,
       md5('mobile-catalog-artifact')::uuid,'mobile-fixture');
SELECT ops.begin_publication(md5('mobile-catalog-run')::uuid);
CREATE TEMP TABLE mobile_cash ON COMMIT DROP AS
SELECT md5('mobile-listing-'||venue)::uuid id,md5('fixture-'||venue)::uuid venue,
       md5('fixture-'||venue||'-cash')::uuid segment,md5('fixture-'||venue||'-symbol')::uuid namespace,
       md5('exec-instrument-equity')::uuid instrument,md5('reference-fixture-evidence')::uuid evidence
FROM (VALUES ('xa'),('xb')) AS x(venue);
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT id,instrument,'equity',segment,evidence FROM mobile_cash;
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
SELECT id,md5('fixture-xts')::uuid,2,0,0.25,1,evidence,'[2000-01-01,)' FROM mobile_cash;
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
SELECT instrument,id,'active',evidence,'[2000-01-01,)' FROM mobile_cash;
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,series_code,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT namespace,'segment','listing',venue,segment,'SYN-EQ','EQ',instrument,id,segment,true,evidence,'[2000-01-01,)' FROM mobile_cash;
SELECT ops.finish_publication(2,'mobile-cash-listings','initial',NULL);
COMMIT;
