-- An equity listing with nontrivial tick and lot increments.
INSERT INTO source.provider_capability VALUES (
    md5('execution-synthetic-capability')::uuid,md5('reference-fixture')::uuid,'synthetic_executable','Synthetic execution');
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('execution-catalog-artifact')::uuid,md5('reference-fixture-dataset')::uuid,
        'synthetic',decode(repeat('77',32),'hex'),'execution-fixture','fixture:execution-catalog',0,clock_timestamp());

BEGIN;
INSERT INTO ops.ingestion_run (id,dataset_id,artifact_id,importer_version)
VALUES (md5('execution-catalog-run')::uuid,md5('reference-fixture-dataset')::uuid,
        md5('execution-catalog-artifact')::uuid,'execution-fixture');
SELECT ops.begin_publication(md5('execution-catalog-run')::uuid);

INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
VALUES (md5('execution-instrument')::uuid,'equity','Synthetic execution equity',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,evidence_id)
VALUES (md5('execution-instrument')::uuid,'equity',md5('reference-fixture-administrator')::uuid,
        'synthetic-execution-equity',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.equity_detail(instrument_id,share_form,share_class,paid_status,evidence_id)
VALUES (md5('execution-instrument')::uuid,'ordinary','a','fully_paid',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.issuer_identity(issuer_id,registry_id,value,evidence_id)
VALUES (md5('reference-fixture-administrator')::uuid,md5('fixture-corporates')::uuid,
        'EXEC4321',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
SELECT md5('fixture-isin')::uuid,'global','security','XS000000007'||n,md5('execution-instrument')::uuid,
       md5('reference-fixture-evidence')::uuid,'[2000-01-01,)'
FROM generate_series(0,9) n WHERE instrument.is_valid_isin('XS000000007'||n);
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
VALUES (md5('execution-listing')::uuid,md5('execution-instrument')::uuid,'equity',
        md5('reference-fixture-segment')::uuid,md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,
    quantity_step,evidence_id,effective_during)
VALUES (md5('execution-listing')::uuid,md5('fixture-xts')::uuid,2,0,0.25,5,
        md5('reference-fixture-evidence')::uuid,'[2000-01-01 00:00+00,)');
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
VALUES (md5('execution-instrument')::uuid,md5('execution-listing')::uuid,'active',
        md5('reference-fixture-evidence')::uuid,'[2000-01-01 00:00+00,)');
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
VALUES (md5('provider-token')::uuid,'segment','listing',md5('reference-fixture-venue')::uuid,
        md5('reference-fixture-segment')::uuid,'SIMULATED-EQUITY',md5('execution-instrument')::uuid,
        md5('execution-listing')::uuid,md5('reference-fixture-segment')::uuid,true,
        md5('reference-fixture-evidence')::uuid,'[2000-01-01 00:00+00,)');
INSERT INTO instrument.provider_availability(capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
VALUES (md5('execution-synthetic-capability')::uuid,md5('execution-instrument')::uuid,md5('execution-listing')::uuid,
        'available',md5('reference-fixture-evidence')::uuid,'[2000-01-01 00:00+00,)');

INSERT INTO reference.trading_day(id,calendar_id,trading_date,disposition,evidence_id)
VALUES (md5('execution-day')::uuid,md5('fixture-calendar')::uuid,
        (now() AT TIME ZONE 'Asia/Kolkata')::date,'special',md5('reference-fixture-evidence')::uuid);
INSERT INTO reference.trading_session(day_id,session_code,session_during,evidence_id)
VALUES (md5('execution-day')::uuid,'regular',tstzrange(now()-interval '1 minute',now()+interval '15 minutes','[)'),
        md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
VALUES (md5('execution-underlier')::uuid,'benchmark','Synthetic reference index',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.benchmark(instrument_id,administrator_id,benchmark_key,evidence_id)
VALUES (md5('execution-underlier')::uuid,md5('reference-fixture-administrator')::uuid,'synthetic-execution-index',
        md5('reference-fixture-evidence')::uuid);
SELECT ops.finish_publication(2,'synthetic-execution','initial',NULL);
COMMIT;

GRANT USAGE ON SCHEMA reference,instrument,ops TO parity_execution;
GRANT EXECUTE ON FUNCTION ops.catalog_version() TO parity_execution;
GRANT SELECT ON reference.segment,reference.trading_day,reference.trading_session,
    instrument.listing,instrument.listing_terms,instrument.identifier_assignment,instrument.provider_availability TO parity_execution;
