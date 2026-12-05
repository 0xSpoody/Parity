\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF current_database() <> 'parity_development' OR session_user <> 'parity_dev_admin'
       OR current_setting('parity.development_fixture',true) IS DISTINCT FROM 'test' THEN
        RAISE EXCEPTION 'isolated development oracle only';
    END IF;
END $$;

INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES (md5('devfixture-products-source')::uuid,md5('devfixture-catalog')::uuid,
    'synthetic-v1',sha256('devfixture-products'::bytea),'products','test:products',19,now());
INSERT INTO source.evidence(id,artifact_id,locator,basis)
VALUES (md5('devfixture-products-evidence')::uuid,md5('devfixture-products-source')::uuid,'synthetic products','observed');
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES (md5('devfixture-products-run')::uuid,md5('devfixture-catalog')::uuid,
    md5('devfixture-products-source')::uuid,'development-test');
SELECT ops.begin_publication(md5('devfixture-products-run')::uuid);

CREATE TEMP TABLE oracle_units ON COMMIT DROP AS
SELECT id,kind,name,scheme,plan,option,isin,md5('devfixture-'||id)::uuid AS unit,
    md5('devfixture-products-evidence')::uuid AS evidence
FROM (VALUES
    ('test-index','benchmark','Synthetic Index 50',NULL,NULL,NULL,NULL),
    ('test-etf','fund_unit','Synthetic Gold Tracker ETF','tracker-etf','regular','growth','XS0000000017'),
    ('test-direct','fund_unit','Synthetic Index Fund Direct Growth','tracker-fund','direct','growth','XS0000000025'),
    ('test-regular','fund_unit','Synthetic Index Fund Regular Payout','tracker-fund','regular','idcw-payout','XS0000000033'),
    ('test-compare','fund_unit','Synthetic Active Fund','comparison','direct','growth','XS0000000116')
) AS input(id,kind,name,scheme,plan,option,isin);
INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
SELECT unit,kind,name,evidence FROM oracle_units;
INSERT INTO instrument.benchmark(instrument_id,administrator_id,benchmark_key,evidence_id)
SELECT unit,md5('devfixture-issuer')::uuid,'synthetic-index-50',evidence FROM oracle_units WHERE kind='benchmark';
INSERT INTO instrument.fund_scheme(id,manager_id,scheme_key,name,evidence_id)
SELECT md5('devfixture-'||key)::uuid,md5('devfixture-issuer')::uuid,key,name,md5('devfixture-products-evidence')::uuid
FROM (VALUES ('tracker-etf','Synthetic Gold Tracker'),('tracker-fund','Synthetic Index Fund'),
             ('comparison','Synthetic Active Fund')) AS schemes(key,name);
INSERT INTO instrument.scheme_profile(scheme_id,name,vehicle,structure,category,benchmark_id,benchmark_role,
    scheme_status,evidence_id,effective_during)
SELECT id,name,CASE WHEN scheme_key='tracker-etf' THEN 'etf' ELSE 'mutual_fund' END,'open',
    CASE WHEN scheme_key='tracker-etf' THEN 'commodity' ELSE 'equity' END,
    md5('devfixture-test-index')::uuid,CASE WHEN scheme_key='comparison' THEN 'compares' ELSE 'tracks' END,
    'active',evidence_id,'[2026-01-01 UTC,)'
FROM instrument.fund_scheme WHERE scheme_key IN ('tracker-etf','tracker-fund','comparison');
INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,scheme_id,plan_code,option_code,unit_class_code,evidence_id)
SELECT unit,kind,md5('devfixture-issuer')::uuid,id,md5('devfixture-'||scheme)::uuid,plan,option,'standard',evidence
FROM oracle_units WHERE kind='fund_unit';
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
SELECT md5('devfixture-isin')::uuid,'global','security',isin,unit,evidence,'[2026-01-01 UTC,)'
FROM oracle_units WHERE isin IS NOT NULL;
INSERT INTO instrument.fund_external_code(authority_id,external_code,variant,instrument_id,evidence_id,effective_during)
SELECT md5('devfixture-source')::uuid,'004242','growth',unit,evidence,'[2026-01-01 UTC,)'
FROM oracle_units WHERE id='test-direct';
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT md5('devfixture-test-etf-listing')::uuid,unit,kind,md5('devfixture-nse-eq')::uuid,evidence
FROM oracle_units WHERE id='test-etf';
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,standard,series_code,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT md5('devfixture-symbol')::uuid,'segment','listing',md5('devfixture-nse')::uuid,md5('devfixture-nse-eq')::uuid,
    'SYN-GOLD','symbol_series','EQ',unit,md5('devfixture-test-etf-listing')::uuid,md5('devfixture-nse-eq')::uuid,true,
    evidence,'[2026-01-01 UTC,)' FROM oracle_units WHERE id='test-etf';
SELECT ops.finish_publication(5,'synthetic-products','2026-01-01',NULL);
COMMIT;
