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
FROM (VALUES ('equity','equity',NULL,NULL),('etf','fund_unit',NULL,NULL),
    ('fund','fund_unit',NULL,NULL),('commodity','commodity',NULL,NULL),
    ('currency','currency_pair',NULL,NULL),
    ('stock-future','future','equity','equity'),('stock-option','option','equity','equity'),
    ('commodity-future','future','commodity','commodity'),('commodity-option','option','commodity','commodity'),
    ('currency-future','future','currency','currency_pair'),('currency-option','option','currency','currency_pair'),
    ('inactive','future','equity','equity'),('expired','future','equity','equity'),
    ('unmapped','future','equity','equity')) seed(name,kind,underlier,underlying_kind);

INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
SELECT instrument_id,kind,'Synthetic '||name,evidence FROM exec_seed;
INSERT INTO instrument.reference_asset(instrument_id,kind,commodity_code,commodity_unit,base_currency_id,quote_currency_id,evidence_id)
SELECT instrument_id,kind,
    CASE WHEN kind='commodity' THEN 'lab-barrel' END,CASE WHEN kind='commodity' THEN 'barrel' END,
    CASE WHEN kind='currency_pair' THEN md5('fixture-xts')::uuid END,
    CASE WHEN kind='currency_pair' THEN md5('exec-xyq')::uuid END,evidence
FROM exec_seed WHERE kind IN ('commodity','currency_pair');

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
    CASE WHEN name='equity' THEN md5('exec-stock-issuer')::uuid ELSE md5('reference-fixture-administrator')::uuid END,
    'exec-'||name,CASE WHEN kind='fund_unit' THEN md5('exec-scheme-'||name)::uuid END,
    CASE WHEN kind='fund_unit' THEN 'direct' END,CASE WHEN kind='fund_unit' THEN 'growth' END,
    CASE WHEN kind='fund_unit' THEN 'standard' END,evidence FROM exec_seed WHERE kind IN ('equity','fund_unit');
INSERT INTO instrument.equity_detail(instrument_id,share_form,share_class,paid_status,evidence_id)
SELECT instrument_id,'ordinary','a','fully_paid',evidence FROM exec_seed WHERE name='equity';
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
SELECT md5('fixture-isin')::uuid,'global','security',
    (SELECT 'XS000000001'||n FROM generate_series(0,9) n WHERE instrument.is_valid_isin('XS000000001'||n)),
    instrument_id,evidence,'[2000-01-01,)'
FROM exec_seed WHERE name='equity';

INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT listing_id,instrument_id,kind,segment,evidence FROM exec_seed WHERE kind NOT IN ('commodity','currency_pair');
INSERT INTO instrument.derivative_contract(instrument_id,kind,listing_id,segment_id,underlying_id,underlying_kind,
    original_expiry_date,option_right,original_strike,series_key,evidence_id,continuity_key)
SELECT instrument_id,kind,listing_id,segment,md5('exec-instrument-'||underlier)::uuid,underlying_kind,
    CASE WHEN name='expired' THEN current_date-1 ELSE current_date+20 END,
    CASE WHEN kind='option' THEN 'call' END,CASE WHEN kind='option' THEN 100.25 END,
    name,evidence,name FROM exec_seed WHERE kind IN ('future','option');
INSERT INTO instrument.contract_specification(contract_id,kind,expiry_date,last_trade_at,strike,exercise_style,
    lot_size,multiplier,quantity_freeze,settlement_method,settlement_currency_id,evidence_id,effective_during)
SELECT instrument_id,kind,CASE WHEN name='expired' THEN current_date-1 ELSE current_date+20 END,
    CASE WHEN name='expired' THEN now()-interval '1 hour' ELSE now()+interval '20 days' END,
    CASE WHEN kind='option' THEN 100.25 END,CASE WHEN kind='option' THEN 'european' END,
    CASE WHEN underlier='currency' THEN 0.5 ELSE 5 END, 25,1000,'cash',
    CASE WHEN underlier='currency' THEN md5('exec-xyq')::uuid ELSE md5('fixture-xts')::uuid END,evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind IN ('future','option');
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
SELECT listing_id, CASE WHEN underlier='currency' THEN md5('exec-xyq')::uuid ELSE md5('fixture-xts')::uuid END,
    CASE WHEN underlier='currency' THEN 3 ELSE 2 END,CASE WHEN underlier='currency' THEN 1 ELSE 0 END,
    CASE WHEN underlier='currency' THEN 0.005 ELSE 0.25 END,CASE WHEN underlier='currency' THEN 0.1 ELSE 1 END,
    evidence,'[2000-01-01,)' FROM exec_seed WHERE kind NOT IN ('commodity','currency_pair');
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
SELECT instrument_id,listing_id,CASE WHEN name='inactive' THEN 'suspended' ELSE 'active' END,evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind NOT IN ('commodity','currency_pair');
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT md5('provider-token')::uuid,'segment','listing',md5('reference-fixture-venue')::uuid,segment,
    'SYN-'||name,instrument_id,listing_id,segment,true,evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind NOT IN ('commodity','currency_pair') AND name<>'unmapped';
INSERT INTO instrument.provider_availability(capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
SELECT md5('execution-synthetic-capability')::uuid,instrument_id,listing_id,'available',evidence,'[2000-01-01,)'
FROM exec_seed WHERE kind NOT IN ('commodity','currency_pair');
SELECT ops.finish_publication((SELECT count(*) FROM exec_seed),'synthetic-execution-assets','initial',NULL);
COMMIT;
