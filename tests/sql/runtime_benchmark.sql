-- Explicitly synthetic catalog benchmark. Canonical constraints and durability stay enabled.
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES(md5('runtime-bench-artifact')::uuid,md5('reference-fixture-dataset')::uuid,'synthetic',
       decode(repeat('55',32),'hex'),'runtime-benchmark','fixture:runtime-benchmark',0,statement_timestamp());
INSERT INTO source.evidence(id,artifact_id,locator,basis)
VALUES(md5('runtime-bench-evidence')::uuid,md5('runtime-bench-artifact')::uuid,'synthetic','observed');
BEGIN;
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES(md5('runtime-bench-run')::uuid,md5('reference-fixture-dataset')::uuid,md5('runtime-bench-artifact')::uuid,'bench');
SELECT ops.begin_publication(md5('runtime-bench-run')::uuid);

CREATE TEMP TABLE runtime_seed ON COMMIT DROP AS
SELECT n,md5('runtime-i-'||n)::uuid AS instrument,md5('runtime-l-'||n)::uuid AS listing,
       CASE WHEN n%20<11 THEN 'equity' WHEN n%20<14 THEN 'fund_unit'
            WHEN n%20=14 THEN 'benchmark' ELSE 'equity' END kind,
       md5('runtime-bench-evidence')::uuid AS evidence
FROM generate_series(1,current_setting('parity.runtime_bench_rows')::integer) n;

INSERT INTO instrument.fund_scheme(id,manager_id,scheme_key,name,evidence_id)
VALUES (md5('runtime-fund')::uuid,md5('fixture-amc')::uuid,'bench-fund','Synthetic benchmark fund',md5('runtime-bench-evidence')::uuid);
INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
SELECT instrument,kind,'Synthetic '||kind||' '||n,evidence FROM runtime_seed;

INSERT INTO instrument.issued_security(instrument_id,kind,issuer_id,issue_key,scheme_id,plan_code,option_code,
       unit_class_code,evidence_id)
SELECT instrument,kind,
       CASE kind WHEN 'equity' THEN (SELECT issuer_id FROM instrument.issuer_identity LIMIT 1)
                 ELSE md5('fixture-fund')::uuid END,
       'runtime-'||n,
       CASE WHEN kind='fund_unit' THEN md5('runtime-fund')::uuid END,
       CASE WHEN kind='fund_unit' THEN 'direct' END,
       CASE WHEN kind='fund_unit' THEN 'growth' END,
       CASE WHEN kind='fund_unit' THEN 'class-'||n END,evidence
FROM runtime_seed WHERE kind IN ('equity','fund_unit');

INSERT INTO instrument.equity_detail(instrument_id,share_form,share_class,paid_status,evidence_id)
SELECT instrument,'ordinary','a','fully_paid',evidence FROM runtime_seed WHERE kind='equity';
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
SELECT md5('fixture-isin')::uuid,'global','security',candidate.isin,s.instrument,s.evidence,'[2000-01-01 00:00+00,)'
FROM runtime_seed s CROSS JOIN LATERAL (
    SELECT 'XS'||lpad((s.n+1000)::text,9,'0')||i AS isin FROM generate_series(0,9) i
    WHERE instrument.is_valid_isin('XS'||lpad((s.n+1000)::text,9,'0')||i) LIMIT 1
) candidate WHERE s.kind='equity';

INSERT INTO instrument.benchmark(instrument_id,administrator_id,benchmark_key,evidence_id)
SELECT instrument,md5('reference-fixture-administrator')::uuid,'runtime-index-'||n,evidence
FROM runtime_seed WHERE kind='benchmark';
INSERT INTO instrument.listing(id,instrument_id,instrument_kind,segment_id,evidence_id)
SELECT listing,instrument,kind,md5('reference-fixture-segment')::uuid,evidence
FROM runtime_seed WHERE kind NOT IN ('benchmark','fund_unit');
INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
SELECT listing,md5('fixture-xts')::uuid,4,0,0.0025,1,evidence,'[2000-01-01 00:00+00,)'
FROM runtime_seed WHERE kind NOT IN ('benchmark','fund_unit');
INSERT INTO instrument.lifecycle(instrument_id,listing_id,status,evidence_id,effective_during)
SELECT instrument,listing,'active',evidence,'[2000-01-01 00:00+00,)'
FROM runtime_seed WHERE kind NOT IN ('benchmark','fund_unit');
INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
    value,instrument_id,listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
SELECT md5(ns)::uuid,'segment','listing',md5('reference-fixture-venue')::uuid,md5('reference-fixture-segment')::uuid,
    'TOKEN'||n,instrument,listing,md5('reference-fixture-segment')::uuid,true,evidence,'[2000-01-01 00:00+00,)'
FROM runtime_seed CROSS JOIN unnest(ARRAY['provider-token','exchange-token']) ns
WHERE kind NOT IN ('benchmark','fund_unit');
SELECT ops.finish_publication((SELECT count(*) FROM runtime_seed),'runtime-bench','initial',NULL);
COMMIT;
