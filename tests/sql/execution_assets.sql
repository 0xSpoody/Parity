-- Synthetic listings, two currencies and explicitly dated sessions.
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('execution-assets-artifact')::uuid,md5('reference-fixture-dataset')::uuid,
    'synthetic',decode(repeat('4b',32),'hex'),'execution-assets','fixture:execution-assets',0,clock_timestamp());
INSERT INTO reference.currency(id,code,name,minor_unit)
VALUES (md5('exec-xyq')::uuid,'XYQ','Synthetic second quote currency',3);

BEGIN;
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES (md5('execution-assets-run')::uuid,md5('reference-fixture-dataset')::uuid,
    md5('execution-assets-artifact')::uuid,'execution-fixture');
SELECT ops.begin_publication(md5('execution-assets-run')::uuid);

CREATE TEMP TABLE exec_seed ON COMMIT DROP AS
SELECT *,md5('exec-instrument-'||name)::uuid instrument_id,md5('exec-listing-'||name)::uuid listing_id,
    md5('reference-fixture-segment')::uuid segment,md5('reference-fixture-evidence')::uuid evidence
FROM (VALUES ('equity','equity',1),('etf','fund_unit',NULL),('fund','fund_unit',NULL),
    ('foreign-equity','equity',2),('inactive','equity',3),('expired','equity',4),
    ('unmapped','equity',5),('partly-paid','equity',6)) seed(name,kind,isin_serial);

INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
SELECT instrument_id,kind,'Synthetic '||name,evidence FROM exec_seed;
INSERT INTO instrument.issuer (id,entity_key,legal_name,evidence_id)
VALUES (md5('exec-stock-issuer')::uuid,'exec-stock-issuer','Synthetic stock issuer',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.issuer_identity(issuer_id,registry_id,value,evidence_id)
VALUES (md5('exec-stock-issuer')::uuid,md5('fixture-corporates')::uuid,'EXEC1234',md5('reference-fixture-evidence')::uuid);
INSERT INTO instrument.fund_scheme(id,manager_id,scheme_key,name,evidence_id)
SELECT md5('exec-scheme-'||name)::uuid,md5('reference-fixture-administrator')::uuid,
       'exec-'||name,'Synthetic '||name,evidence FROM exec_seed WHERE kind='fund_unit';
INSERT INTO instrument.scheme_profile(scheme_id,name,vehicle,structure,category,scheme_status,evidence_id,effective_during)
SELECT md5('exec-scheme-'||name)::uuid,'Synthetic '||name,
    CASE WHEN name='etf' THEN 'etf' ELSE 'mutual_fund' END,'open','synthetic','active',evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind='fund_unit';
INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,scheme_id,plan_code,option_code,unit_class_code,evidence_id)
SELECT instrument_id,kind,
    CASE WHEN kind='equity' THEN md5('exec-stock-issuer')::uuid ELSE md5('reference-fixture-administrator')::uuid END,
    'exec-'||name,CASE WHEN kind='fund_unit' THEN md5('exec-scheme-'||name)::uuid END,
    CASE WHEN kind='fund_unit' THEN 'direct' END,CASE WHEN kind='fund_unit' THEN 'growth' END,
    CASE WHEN kind='fund_unit' THEN 'standard' END,evidence FROM exec_seed WHERE kind IN ('equity','fund_unit');
INSERT INTO instrument.equity_detail(instrument_id,share_form,share_class,paid_status,evidence_id)
SELECT instrument_id,'ordinary','a',CASE WHEN name='partly-paid' THEN 'partly_paid' ELSE 'fully_paid' END,evidence
FROM exec_seed WHERE kind='equity';
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
SELECT md5('fixture-isin')::uuid,'global','security',
    (SELECT 'XS00000000'||isin_serial||n FROM generate_series(0,9) n WHERE instrument.is_valid_isin('XS00000000'||isin_serial||n)),
    instrument_id,evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind='equity';

INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT listing_id,instrument_id,kind,segment,evidence FROM exec_seed;
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
SELECT listing_id, CASE WHEN name='foreign-equity' THEN md5('exec-xyq')::uuid ELSE md5('fixture-xts')::uuid END,
    CASE WHEN name='foreign-equity' THEN 3 ELSE 2 END,CASE WHEN name='foreign-equity' THEN 1 ELSE 0 END,
    CASE WHEN name='foreign-equity' THEN 0.005 ELSE 0.25 END,CASE WHEN name='foreign-equity' THEN 0.5 ELSE 1 END,
    evidence,'[2000-01-01,)' FROM exec_seed;
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
SELECT instrument_id,listing_id,CASE name WHEN 'inactive' THEN 'suspended' WHEN 'expired' THEN 'expired' ELSE 'active' END,evidence,'[2000-01-01,)'
FROM exec_seed;
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT md5('provider-token')::uuid,'segment','listing',md5('reference-fixture-venue')::uuid,segment,
    'SYN-'||name,instrument_id,listing_id,segment,true,evidence,'[2000-01-01,)'
FROM exec_seed WHERE name<>'unmapped';
INSERT INTO instrument.provider_availability(capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
SELECT md5('execution-synthetic-capability')::uuid,instrument_id,listing_id,'available',evidence,'[2000-01-01,)'
FROM exec_seed;
SELECT ops.finish_publication((SELECT count(*) FROM exec_seed),'synthetic-execution-assets','initial',NULL);
COMMIT;
