-- All economic instruments, products, permissions and terms below are synthetic.
INSERT INTO source.dataset (id,provider_id,code,description)
SELECT md5(code)::uuid,md5('reference-fixture')::uuid,code,'Synthetic listed derivative scope'
FROM unnest(ARRAY['fixture-mcx-commodity','fixture-nse-commodity','fixture-nse-currency','fixture-nse-rates']) s(code);
INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT md5(dataset)::uuid,use_code,'internal','allow','synthetic-only','[2000-01-01 00:00+00,)'
FROM unnest(ARRAY['fixture-mcx-commodity','fixture-nse-commodity','fixture-nse-currency','fixture-nse-rates']) s(dataset)
CROSS JOIN unnest(ARRAY['ingest','retain','publish']) p(use_code);

INSERT INTO reference.currency (id,code,name,minor_unit)
SELECT md5(code)::uuid,code,code,CASE WHEN code='JPY' THEN 0 ELSE 2 END
FROM unnest(ARRAY['USD','JPY','INR','EUR']) c(code);
INSERT INTO reference.venue (id,code,name)
VALUES (md5('fixture-mcx')::uuid,'FIXTURE-MCX','Synthetic commodity venue'),
       (md5('fixture-nse-markets')::uuid,'FIXTURE-NSE-MARKETS','Synthetic multiple markets venue');
INSERT INTO reference.segment (id,venue_id,calendar_id,code,name)
SELECT md5(key)::uuid,md5(venue)::uuid,md5('fixture-calendar')::uuid,segment,segment FROM (VALUES
    ('fixture-mcx-commodity','fixture-mcx','commodities'),
    ('fixture-nse-commodity','fixture-nse-markets','commodities'),
    ('fixture-nse-currency','fixture-nse-markets','currency'),
    ('fixture-nse-rates','fixture-nse-markets','rates')) s(key,venue,segment);

INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('fixture-markets-registry')::uuid,md5('reference-fixture-dataset')::uuid,'bootstrap',
    decode(repeat('02',32),'hex'),'markets-registry','fixture:markets-registry',0,transaction_timestamp());
INSERT INTO source.evidence (id,artifact_id,locator,basis)
VALUES (md5('fixture-markets-evidence')::uuid,md5('fixture-markets-registry')::uuid,'registry','observed');
BEGIN;
INSERT INTO ops.ingestion_run (id,dataset_id,artifact_id,importer_version)
VALUES (md5('fixture-markets-bootstrap')::uuid,md5('reference-fixture-dataset')::uuid,
    md5('fixture-markets-registry')::uuid,'bootstrap');
SELECT ops.begin_publication(md5('fixture-markets-bootstrap')::uuid);

INSERT INTO reference.measurement_unit (code,dimension,scale_to_basis,evidence_id)
SELECT code,dimension,factor,md5('fixture-markets-evidence')::uuid FROM (VALUES
    ('g','mass',1::numeric),('kg','mass',1000),('tonne','mass',1000000),
    ('bbl','volume',1),('mwh','energy',1),('currency-unit','currency_unit',1),('index-point','index_point',1)
) u(code,dimension,factor);
INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
SELECT md5(key)::uuid,kind,'Synthetic '||key,md5('fixture-markets-evidence')::uuid FROM (VALUES
    ('fixture-gold','commodity'),('fixture-wti','commodity'),('fixture-power','commodity'),
    ('fixture-bull-index','benchmark'),('fixture-debt-index','benchmark'),
    ('fixture-usd-inr','currency_pair'),('fixture-jpy-inr','currency_pair'),
    ('fixture-usd-jpy','currency_pair'),('fixture-inr-usd','currency_pair'),
    ('fixture-gsec','fixed_income')
) x(key,kind);
INSERT INTO instrument.reference_asset(instrument_id,kind,commodity_code,commodity_unit,evidence_id)
SELECT md5(key)::uuid,'commodity',key,unit,md5('fixture-markets-evidence')::uuid FROM (VALUES
    ('fixture-gold','g'),('fixture-wti','bbl'),('fixture-power','mwh')) u(key,unit);
INSERT INTO instrument.reference_asset(instrument_id,kind,base_currency_id,quote_currency_id,evidence_id)
SELECT md5(key)::uuid,'currency_pair',md5(base)::uuid,md5(quote)::uuid,md5('fixture-markets-evidence')::uuid FROM (VALUES
    ('fixture-usd-inr','USD','INR'),('fixture-jpy-inr','JPY','INR'),('fixture-usd-jpy','USD','JPY'),('fixture-inr-usd','INR','USD')) p(key,base,quote);
INSERT INTO instrument.benchmark (instrument_id,administrator_id,benchmark_key,evidence_id)
SELECT md5(key)::uuid,md5('reference-fixture-administrator')::uuid,key,md5('fixture-markets-evidence')::uuid
FROM unnest(ARRAY['fixture-bull-index','fixture-debt-index']) b(key);
INSERT INTO instrument.issuer(id,entity_key,legal_name,evidence_id)
VALUES(md5('fixture-rates-issuer')::uuid,'fixture-rates-issuer','Synthetic government issuer',md5('fixture-markets-evidence')::uuid);
INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,debt_form,denomination_currency_id,maturity_date,coupon_kind,
    fixed_coupon_rate,evidence_id)
VALUES(md5('fixture-gsec')::uuid,'fixed_income',md5('fixture-rates-issuer')::uuid,'fixture-gsec','gsec',md5('INR')::uuid,
    '2035-12-05','fixed',0.075,md5('fixture-markets-evidence')::uuid);
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
VALUES(md5('fixture-isin')::uuid,'global','security','XS0000000017',md5('fixture-gsec')::uuid,
    md5('fixture-markets-evidence')::uuid,'[2020-01-01 00:00+00,)');

INSERT INTO instrument.derivative_product(segment_id,product_key,economic_underlying_id,economic_kind,evidence_id)
SELECT md5(segment)::uuid,product,md5(underlying)::uuid,kind,md5('fixture-markets-evidence')::uuid FROM (VALUES
    ('fixture-mcx-commodity','gold','fixture-gold','commodity'),
    ('fixture-mcx-commodity','gold-mini','fixture-gold','commodity'),
    ('fixture-mcx-commodity','gold-ten','fixture-gold','commodity'),
    ('fixture-mcx-commodity','gold-guinea','fixture-gold','commodity'),
    ('fixture-mcx-commodity','gold-petal','fixture-gold','commodity'),
    ('fixture-mcx-commodity','crude','fixture-wti','commodity'),
    ('fixture-mcx-commodity','crude-mini','fixture-wti','commodity'),
    ('fixture-mcx-commodity','bull-index','fixture-bull-index','benchmark'),
    ('fixture-nse-commodity','gold','fixture-gold','commodity'),
    ('fixture-nse-commodity','power','fixture-power','commodity'),
    ('fixture-nse-currency','usd-inr','fixture-usd-inr','currency_pair'),
    ('fixture-nse-currency','jpy-inr','fixture-jpy-inr','currency_pair'),
    ('fixture-nse-currency','usd-jpy','fixture-usd-jpy','currency_pair'),
    ('fixture-nse-currency','inr-usd','fixture-inr-usd','currency_pair'),
    ('fixture-nse-rates','government','fixture-gsec','fixed_income'),
    ('fixture-nse-rates','rates-index','fixture-debt-index','benchmark')
) p(segment,product,underlying,kind);
SELECT ops.finish_publication(1,'fixture-markets-registry','bootstrap',NULL);
COMMIT;
