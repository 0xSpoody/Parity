\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF current_database() <> 'parity_development' OR session_user <> 'parity_dev_admin'
       OR current_setting('parity.development_fixture',true) IS DISTINCT FROM 'test' THEN
        RAISE EXCEPTION 'isolated development oracle only';
    END IF;
END $$;

INSERT INTO source.provider(id,code,name) VALUES(md5('devfixture-source')::uuid,'parity-dev-test','Synthetic development oracle');
INSERT INTO source.dataset(id,provider_id,code,description) VALUES
    (md5('devfixture-catalog')::uuid,md5('devfixture-source')::uuid,'canonical-fixture','Generated catalogue'),
    (md5('devfixture-bars')::uuid,md5('devfixture-source')::uuid,'eod-fixture','Generated daily data'),
    (md5('devfixture-upstox')::uuid,md5('devfixture-source')::uuid,'instrument-master','Generated broker-format files');
INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at,source_published_at)
SELECT md5(tag)::uuid,md5(dataset)::uuid,'synthetic-v1',sha256(convert_to(tag,'UTF8')),tag,'test:'||tag,1,now(),TIMESTAMPTZ '2026-08-31 12:00Z'
FROM (VALUES('devfixture-catalog-source','devfixture-catalog'),('devfixture-history-first','devfixture-bars'),
    ('devfixture-history-corrected','devfixture-bars')) AS v(tag,dataset);
INSERT INTO source.evidence(id,artifact_id,locator,basis) VALUES
    (md5('devfixture-authority')::uuid,md5('devfixture-catalog-source')::uuid,'synthetic catalogue','observed'),
    (md5('devfixture-bars-input')::uuid,md5('devfixture-history-first')::uuid,'OHLCV','observed'),
    (md5('devfixture-bars-correction')::uuid,md5('devfixture-history-corrected')::uuid,'OHLCV correction','observed');
INSERT INTO ops.ingestion_run (id,dataset_id,artifact_id,importer_version)
    VALUES(md5('devfixture-run')::uuid,md5('devfixture-catalog')::uuid,md5('devfixture-catalog-source')::uuid,'development-test');
SELECT * FROM ops.begin_publication(md5('devfixture-run')::uuid);

INSERT INTO reference.currency(id,code,name,minor_unit) VALUES(md5('devfixture-INR')::uuid,'INR','Indian rupee',2);
INSERT INTO reference.venue(id,code,name) VALUES(md5('devfixture-nse')::uuid,'NSE','NSE fixture'),
    (md5('devfixture-bse')::uuid,'BSE','BSE fixture');
INSERT INTO reference.trading_calendar(id,code,timezone_name)
    VALUES(md5('devfixture-calendar')::uuid,'devfixture-cash','Asia/Kolkata'),
          (md5('devfixture-bse-calendar')::uuid,'devfixture-bse-cash','Asia/Kolkata');
INSERT INTO reference.segment(id,venue_id,calendar_id,code,name) VALUES
    (md5('devfixture-nse-eq')::uuid,md5('devfixture-nse')::uuid,md5('devfixture-calendar')::uuid,'NSE_EQ','Equity fixture'),
    (md5('devfixture-bse-eq')::uuid,md5('devfixture-bse')::uuid,md5('devfixture-bse-calendar')::uuid,'BSE_EQ','Equity fixture');
INSERT INTO instrument.issuer (id,entity_key,legal_name,evidence_id)
    VALUES(md5('devfixture-issuer')::uuid,'dev-fixture-issuer','Synthetic Parity Issuer',md5('devfixture-authority')::uuid);
INSERT INTO instrument.issuer_registry(id,authority_id,code,jurisdiction)
    VALUES(md5('devfixture-registry')::uuid,md5('devfixture-source')::uuid,'synthetic-registry','XT');
INSERT INTO instrument.issuer_identity (registry_id,value,issuer_id,evidence_id)
    VALUES(md5('devfixture-registry')::uuid,'synthetic-issuer',md5('devfixture-issuer')::uuid,md5('devfixture-authority')::uuid);
INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
    VALUES(md5('devfixture-instrument')::uuid,'equity','Parity Synthetic Research Equity',md5('devfixture-authority')::uuid);
INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,evidence_id)
    VALUES(md5('devfixture-instrument')::uuid,'equity',md5('devfixture-issuer')::uuid,'synthetic-common',md5('devfixture-authority')::uuid);
INSERT INTO instrument.equity_detail(instrument_id,share_form,paid_status,evidence_id)
    VALUES(md5('devfixture-instrument')::uuid,'ordinary','fully_paid',md5('devfixture-authority')::uuid);
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT md5('devfixture-'||venue||'-listing')::uuid,md5('devfixture-instrument')::uuid,'equity',
    md5('devfixture-'||venue||'-eq')::uuid,md5('devfixture-authority')::uuid FROM (VALUES('nse'),('bse')) v(venue);
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,
    evidence_id,effective_during)
SELECT id,md5('devfixture-INR')::uuid,2,0,0.01,1,md5('devfixture-authority')::uuid,'[2026-01-01 UTC,)' FROM instrument.listing;
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
SELECT instrument_id,id,CASE WHEN segment_id=md5('devfixture-nse-eq')::uuid THEN 'active' ELSE 'suspended' END,
    md5('devfixture-authority')::uuid,'[2026-01-01 UTC,)' FROM instrument.listing;
INSERT INTO instrument.identifier_namespace (id,authority_id,code,scope_kind,target_kind,definition,standard)
VALUES (md5('devfixture-isin')::uuid,md5('devfixture-source')::uuid,'ISIN','global','security','Synthetic ISIN','isin'),
       (md5('devfixture-symbol')::uuid,md5('devfixture-source')::uuid,'test-symbol','segment','listing','Synthetic ticker','symbol_series'),
       (md5('devfixture-upstox-key')::uuid,md5('devfixture-source')::uuid,'upstox-instrument-key','segment','listing','Synthetic provider key','generic');
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,standard,instrument_id,
    evidence_id,effective_during)
VALUES(md5('devfixture-isin')::uuid,'global','security','INE999A01015','isin',md5('devfixture-instrument')::uuid,
    md5('devfixture-authority')::uuid,'[2026-01-01 UTC,)');
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,standard,series_code,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT md5('devfixture-symbol')::uuid,'segment','listing',s.venue_id,s.id,'DEV-EQUITY','symbol_series','EQ',
    l.instrument_id,l.id,s.id,true,md5('devfixture-authority')::uuid,'[2026-01-01 UTC,)'
FROM instrument.listing l JOIN reference.segment s ON s.id=l.segment_id;
INSERT INTO reference.trading_day(calendar_id,trading_date,disposition,evidence_id)
SELECT md5('devfixture-calendar')::uuid,day::date,CASE WHEN extract(isodow FROM day)<6 THEN 'open' ELSE 'closed' END,
    md5('devfixture-authority')::uuid FROM generate_series('2026-03-01'::date,'2026-08-31'::date,interval '1 day') day;
INSERT INTO reference.trading_day(calendar_id,trading_date,disposition,evidence_id)
SELECT md5('devfixture-bse-calendar')::uuid,day::date,CASE WHEN extract(isodow FROM day)<6 THEN 'open' ELSE 'closed' END,
    md5('devfixture-authority')::uuid FROM generate_series('2026-08-27'::date,'2026-08-31'::date,interval '1 day') day;
INSERT INTO history_slice.eod_route(id,dataset_id,listing_id,instrument_id,isin,exchange,symbol,series,valid_during,evidence_id)
SELECT md5('devfixture-'||lower(exchange)||'-route')::uuid,md5('devfixture-bars')::uuid,
    md5('devfixture-'||lower(exchange)||'-listing')::uuid,md5('devfixture-instrument')::uuid,
    'INE999A01015',exchange,'DEV-EQUITY','EQ',
    daterange(CASE WHEN exchange='NSE' THEN DATE '2026-03-01' ELSE DATE '2026-08-27' END,NULL,'[)'),
    md5('devfixture-authority')::uuid
FROM(VALUES('NSE'),('BSE')) AS v(exchange);
INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT md5('devfixture-upstox')::uuid,u,'internal','allow','Synthetic test input','[2026-01-01 UTC,)'
FROM unnest(ARRAY['ingest','retain','publish']) u;
SELECT ops.finish_publication(2,'synthetic-dev','2026-08-31',NULL);
COMMIT;
