\set ON_ERROR_STOP on
BEGIN;
DO $$ BEGIN
    IF current_database()<>'parity_development' OR session_user<>'parity_dev_admin'
       OR NOT EXISTS (SELECT FROM source.provider WHERE code='parity-dev-test') THEN
        RAISE EXCEPTION 'isolated development fixture required';
    END IF;
END $$;
INSERT INTO history_slice.provider_identity_observation
VALUES(md5('devfixture-authority')::uuid,'NSE_EQ|INE999A01015','equity');
INSERT INTO history_slice.provider_series(id,dataset_id,scope_code,instrument_key,frame,valid_during,basis,basis_revision,
                                          identity_evidence_id,basis_evidence_id)
SELECT md5('basis-'||version)::uuid,md5('devfixture-bars')::uuid,scope_code,'NSE_EQ|INE999A01015','1d',
    range::daterange,'adjusted-ex-dividends',revision,md5('devfixture-authority')::uuid,md5('devfixture-authority')::uuid
FROM local_workspace.account CROSS JOIN (VALUES
    ('0','[2023-01-01,2024-01-01)','verified-1'),('1','[2024-01-01,2025-01-01)','verified-1'),
    ('2','[2025-01-01,2026-01-01)','verified-2')) spec(version,range,revision)
WHERE singleton;
INSERT INTO history_slice.eod_route(id,dataset_id,listing_id,instrument_id,isin,exchange,symbol,series,valid_during,evidence_id)
SELECT md5('route-'||right(basis_revision,1)||lower(valid_during)::text)::uuid,dataset_id,
    md5('devfixture-nse-listing')::uuid,md5('devfixture-instrument')::uuid,'INE999A01015','NSE','DEV-EQUITY','EQ',
    valid_during,identity_evidence_id FROM history_slice.provider_series
WHERE id IN (md5('basis-0')::uuid,md5('basis-1')::uuid,md5('basis-2')::uuid);
INSERT INTO history_slice.provider_chart_binding
SELECT r.id,s.frame,s.id,s.identity_evidence_id FROM history_slice.provider_series s
JOIN history_slice.eod_route r ON r.id=md5('route-'||right(s.basis_revision,1)||lower(s.valid_during)::text)::uuid;
DO $$
DECLARE anchor uuid := md5('route-12024-01-01')::uuid;
DECLARE same_basis uuid := md5('route-12023-01-01')::uuid;
DECLARE different_basis uuid := md5('route-22025-01-01')::uuid;
DECLARE legacy uuid := md5('devfixture-nse-route')::uuid;
DECLARE owner text := (SELECT scope_code FROM local_workspace.account WHERE singleton);
BEGIN
    IF NOT history_slice.provider_chart_compatible(anchor,'1d',same_basis,'1d',owner)
       OR history_slice.provider_chart_compatible(anchor,'1d',different_basis,'1d',owner)
       OR history_slice.provider_chart_compatible(anchor,'1d',legacy,'1d',owner)
       OR history_slice.provider_chart_compatible(anchor,'1d',anchor,'1m',owner)
       OR history_slice.provider_chart_compatible(anchor,'1d',same_basis,'1d','internal') THEN
        RAISE EXCEPTION 'invalid financial compatibility result';
    END IF;
    UPDATE history_slice.provider_series SET withdrawn_at=clock_timestamp() WHERE id=md5('basis-0')::uuid;
    IF history_slice.provider_chart_compatible(anchor,'1d',same_basis,'1d',owner) THEN
        RAISE EXCEPTION 'withdrawn basis remained compatible';
    END IF;
END $$;

INSERT INTO history_slice.minute_route
VALUES(md5('devfixture-nse-route')::uuid,md5('devfixture-bars')::uuid),
      (md5('devfixture-bse-route')::uuid,md5('devfixture-bars')::uuid);
INSERT INTO reference.listing_session_eligibility(listing_id,session_code,eligible,effective_during,evidence_id)
VALUES (md5('devfixture-nse-listing')::uuid,'closing-auction',true,'[2026-08-27,2026-09-02)',md5('devfixture-authority')::uuid),
       (md5('devfixture-bse-listing')::uuid,'closing-auction',false,'[2026-08-27,2026-09-02)',md5('devfixture-authority')::uuid);
INSERT INTO reference.session_feed_treatment(dataset_id,segment_id,session_code,effective_during,
                                              archive_contains_separate_session,evidence_id)
SELECT md5('devfixture-bars')::uuid,md5('devfixture-'||venue||'-eq')::uuid,'closing-auction',
    '[2026-08-27,2026-09-02)',true,md5('devfixture-authority')::uuid
FROM (VALUES('nse'),('bse')) v(venue);
INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
VALUES(md5('devfixture-auction-artifact')::uuid,md5('devfixture-catalog')::uuid,'synthetic-v1',
    sha256(convert_to('fixture auction','UTF8')),'fixture-auction','test:fixture-auction',15,clock_timestamp());
INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
VALUES (md5('devfixture-auction-run')::uuid,md5('devfixture-catalog')::uuid,
        md5('devfixture-auction-artifact')::uuid,'development-auction-test');
SELECT * FROM ops.begin_publication(md5('devfixture-auction-run')::uuid);
INSERT INTO reference.trading_day(id,calendar_id,trading_date,disposition,evidence_id)
VALUES(md5('devfixture-auction-day')::uuid,md5('devfixture-calendar')::uuid,'2026-09-01','open',md5('devfixture-authority')::uuid),
      (md5('devfixture-auction-bse-day')::uuid,md5('devfixture-bse-calendar')::uuid,'2026-09-01','open',md5('devfixture-authority')::uuid);
INSERT INTO reference.trading_session(day_id,session_code,session_during,evidence_id)
SELECT day_id,session_code,session_during::tstzrange,md5('devfixture-authority')::uuid
FROM (VALUES(md5('devfixture-auction-day')::uuid),(md5('devfixture-auction-bse-day')::uuid)) d(day_id)
CROSS JOIN (VALUES ('regular','[2026-09-01 03:45:00+00,2026-09-01 09:45:00+00)'),
                   ('closing-auction','[2026-09-01 09:45:00+00,2026-09-01 10:05:00+00)')) s(session_code,session_during);
SELECT ops.finish_publication(1,'auction-fixture','2026-09-01',NULL);
DO $$ BEGIN
    IF (SELECT count(*) FROM history_slice.reviewed_auction_archive(md5('devfixture-nse-route')::uuid,
           '2026-08-27','2026-09-01'))<>1
       OR EXISTS(SELECT FROM history_slice.reviewed_auction_archive(md5('devfixture-bse-route')::uuid,
           '2026-08-27','2026-09-01')) THEN
        RAISE EXCEPTION 'unreviewed auction or missing exact auction';
    END IF;
END $$;
DO $$
DECLARE current_version bigint := ops.catalog_version();
BEGIN
    PERFORM history_slice.fence_projection_reference(current_version);
    BEGIN
        PERFORM history_slice.fence_projection_reference(current_version-1);
        RAISE EXCEPTION 'a stale chart reference generation passed the publication fence';
    EXCEPTION WHEN serialization_failure THEN
        NULL;
    END;
END $$;
ROLLBACK;
SELECT 'PASS provider chart basis, reference generation fence and listing-specific auction classification';
