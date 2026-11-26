-- All names, identifiers, grants and files in this fixture are synthetic.
INSERT INTO source.provider (id,code,name)
SELECT md5(code)::uuid,code,code FROM unnest(ARRAY['fixture-nse','fixture-bse','fixture-registry']) AS p(code);

INSERT INTO source.dataset (id,provider_id,code,description)
VALUES (md5('fixture-nse-dataset')::uuid,md5('fixture-nse')::uuid,'equities','Synthetic equity source A'),
       (md5('fixture-bse-dataset')::uuid,md5('fixture-bse')::uuid,'equities','Synthetic equity source B'),
       (md5('fixture-crosswalk')::uuid,md5('fixture-registry')::uuid,'verified','Synthetic crosswalk');

INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
SELECT d.id, purpose, 'internal','allow','synthetic-only','[2000-01-01 00:00+00,)'
FROM source.dataset d CROSS JOIN unnest(ARRAY['ingest','retain','publish']) AS p(purpose);

INSERT INTO reference.venue (id,code,name)
VALUES (md5('fixture-xa')::uuid,'FIXTURE-XA','Synthetic XA'),(md5('fixture-xb')::uuid,'FIXTURE-XB','Synthetic XB');

INSERT INTO reference.trading_calendar (id,code,timezone_name)
VALUES (md5('fixture-calendar')::uuid,'synthetic','Asia/Kolkata');

INSERT INTO reference.segment (id,venue_id,calendar_id,code,name)
VALUES (md5('fixture-xa-cash')::uuid,md5('fixture-xa')::uuid,md5('fixture-calendar')::uuid,'cash','Synthetic cash A'),
       (md5('fixture-xb-cash')::uuid,md5('fixture-xb')::uuid,md5('fixture-calendar')::uuid,'cash','Synthetic cash B');

INSERT INTO instrument.issuer_registry (id,authority_id,code,jurisdiction)
VALUES (md5('fixture-corporates')::uuid,md5('fixture-registry')::uuid,'fixture-registry','XA');

INSERT INTO instrument.identifier_namespace (id,authority_id,code,scope_kind,target_kind,standard,definition)
VALUES (md5('fixture-isin')::uuid,md5('fixture-registry')::uuid,'isin','global','security','isin','Synthetic fixture ISINs'),
       (md5('fixture-xa-symbol')::uuid,md5('fixture-nse')::uuid,'symbol-series','segment','listing','symbol_series','Synthetic symbol-series A'),
       (md5('fixture-xb-symbol')::uuid,md5('fixture-bse')::uuid,'symbol-series','segment','listing','symbol_series','Synthetic symbol-series B');
