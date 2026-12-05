CREATE TABLE ops.catalog_reconciliation_metrics (
    run_id uuid PRIMARY KEY REFERENCES ops.ingestion_run,
    metrics jsonb NOT NULL CHECK (jsonb_typeof(metrics)='object')
);
GRANT INSERT ON ops.catalog_reconciliation_metrics TO parity_ingest;

ALTER TABLE ops.catalog_scheduler_event ADD COLUMN detail text CHECK (length(detail)<=600);
ALTER TABLE ops.catalog_scheduler_event ADD COLUMN acquired_at timestamptz;
ALTER TABLE ops.catalog_scheduler_event ADD COLUMN capture_generation bigint;

CREATE FUNCTION ops.stamp_catalog_publication_candidate()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.stage='publication' AND NEW.outcome='started' AND NEW.sha256 IS NULL THEN
        SELECT c.sha256,c.acquired_at,c.generation INTO NEW.sha256,NEW.acquired_at,NEW.capture_generation
        FROM ops.catalog_acquisition_checkpoint c WHERE c.dataset_id=NEW.dataset_id;
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION ops.stamp_catalog_publication_candidate() FROM PUBLIC;
CREATE TRIGGER stamp_catalog_publication_candidate BEFORE INSERT ON ops.catalog_scheduler_event
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_publication_candidate();

CREATE FUNCTION ops.finish_catalog_reference_report(dataset uuid, token uuid, result text, reason reference.code, diagnostic text)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM ops.finish_catalog_reference(dataset,token,result,reason);
    IF diagnostic IS NOT NULL THEN
        UPDATE ops.catalog_scheduler_event e SET detail=left(diagnostic,600),sha256=s.sha256,
            acquired_at=s.acquired_at,capture_generation=s.capture_generation
        FROM ops.catalog_scheduler_event s WHERE s.stage='publication' AND s.attempt=token AND s.outcome='started'
            AND e.dataset_id=dataset AND e.stage='publication' AND e.attempt=token AND e.outcome=reason AND e.detail IS NULL;
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION ops.finish_catalog_reference_report(uuid,uuid,text,reference.code,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.finish_catalog_reference_report(uuid,uuid,text,reference.code,text) TO parity_ingest;

CREATE FUNCTION ops.catalog_change_counts(revision bigint, matched bigint)
RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    WITH created AS (SELECT id FROM instrument.instrument WHERE publication_version=revision),
    changed AS (
        SELECT instrument_id AS id FROM instrument.listing WHERE publication_version=revision
        UNION SELECT instrument_id FROM instrument.lifecycle WHERE publication_version=revision
            OR closed_by_publication_version=revision
        UNION SELECT instrument_id FROM instrument.identifier_assignment WHERE publication_version=revision
            OR closed_by_publication_version=revision
        UNION SELECT l.instrument_id FROM instrument.listing_terms t JOIN instrument.listing l ON l.id=t.listing_id
            WHERE t.publication_version=revision OR t.closed_by_publication_version=revision
        UNION SELECT u.instrument_id FROM instrument.scheme_profile p JOIN instrument.issued_security u USING(scheme_id)
            WHERE p.publication_version=revision OR p.closed_by_publication_version=revision
        UNION SELECT instrument_id FROM instrument.fund_external_code WHERE publication_version=revision
            OR closed_by_publication_version=revision
        UNION SELECT benchmark_id FROM instrument.index_constituent WHERE publication_version=revision
            OR closed_by_publication_version=revision
        UNION SELECT instrument_id FROM instrument.ipo_admission WHERE publication_version=revision
    ) SELECT jsonb_build_object(
        'created', (SELECT count(*) FROM created),
        'updated', (SELECT count(*) FROM (SELECT id FROM changed EXCEPT SELECT id FROM created) updates),
        'unchanged', CASE WHEN matched>=(SELECT count(*) FROM (SELECT id FROM created UNION SELECT id FROM changed) identities)
                         THEN matched-(SELECT count(*) FROM (SELECT id FROM created UNION SELECT id FROM changed) identities) END,
        'lifecycle_changes',(SELECT count(DISTINCT (instrument_id,listing_key)) FROM instrument.lifecycle
            WHERE publication_version=revision OR closed_by_publication_version=revision),
        'mapping_changes',(SELECT count(DISTINCT (namespace_id,instrument_id,listing_id)) FROM instrument.identifier_assignment
            WHERE (publication_version=revision OR closed_by_publication_version=revision) AND standard<>'isin')
          +(SELECT count(DISTINCT (authority_id,external_code,variant)) FROM instrument.fund_external_code
              WHERE publication_version=revision OR closed_by_publication_version=revision)
    );
$$;
REVOKE ALL ON FUNCTION ops.catalog_change_counts(bigint,bigint) FROM PUBLIC;

CREATE FUNCTION ops.catalog_reconciliation_report(dataset uuid, page_size bigint)
RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    WITH deliveries AS MATERIALIZED (
        SELECT r.id,r.started_at,r.finished_at,r.status,r.replay_of_version,r.artifact_id,
               b.published_at,b.publication_version,b.accepted_count,m.metrics,
               t.id attempt,t.effective_at,t.observed_at,t.acquired_at,t.snapshot_kind,t.failure,t.candidate_rows
        FROM ops.ingestion_run r LEFT JOIN ops.publication_batch b ON b.run_id=r.id
        LEFT JOIN ops.catalog_reconciliation_metrics m ON m.run_id=r.id
        LEFT JOIN ops.catalog_sync_attempt t ON t.run_id=r.id
        WHERE r.dataset_id=dataset ORDER BY r.started_at DESC,r.id LIMIT greatest(1,least(page_size,25))
    ) SELECT jsonb_build_object('version',1,'dataset_id',d.id,'source',p.code,'dataset',d.code,
        'permission_status',jsonb_build_object('scope','internal','current_grants',coalesce((
            SELECT jsonb_agg(g.use_code ORDER BY g.use_code) FROM source.dataset_permission g
            WHERE g.dataset_id=d.id AND g.scope_code='internal' AND g.decision='allow'
              AND upper_inf(g.recorded_during) AND g.effective_during @> statement_timestamp()),'[]'::jsonb)),
        'transport',(SELECT to_jsonb(c)-'lease'-'etag'-'sha256' || jsonb_build_object('digest',encode(c.sha256,'hex'))
            FROM ops.catalog_acquisition_checkpoint c WHERE c.dataset_id=d.id),
        'reports',coalesce((SELECT jsonb_agg(jsonb_build_object(
            'run',r.id,'attempt',r.attempt,'status',r.status,'capture',r.artifact_id,'digest',encode(a.sha256,'hex'),
            'source_revision',a.source_revision,'source_published_at',a.source_published_at,
            'observed_at',coalesce(r.observed_at,event.observed_at),'effective_at',coalesce(r.effective_at,event.effective_at),
            'acquired_at',coalesce(r.acquired_at,greatest(pair.complete_acquired_at,pair.suspended_acquired_at),a.captured_at),
            'publication_at',r.published_at,'finished_at',r.finished_at,
            'canonical_revision',coalesce(r.publication_version,r.replay_of_version),
            'permission_status',CASE WHEN r.status='succeeded' THEN 'verified-at-publication' END,
            'snapshot_kind',coalesce(r.snapshot_kind,r.metrics->>'snapshot_kind'),
            'snapshot_completeness',CASE WHEN r.status='succeeded' THEN r.metrics->>'snapshot_completeness'
                WHEN r.status='failed' THEN 'rejected' END,
            'records_received',(r.metrics->>'received')::bigint,
            'records_validated',coalesce((r.metrics->>'validated')::bigint,r.candidate_rows,r.accepted_count),
            'records_accepted',r.accepted_count,'conflicts',(r.metrics->>'conflicts')::bigint,
            'quarantined',(r.metrics->>'quarantined')::bigint,'rejected',(SELECT count(*) FROM ops.rejected_record x WHERE x.run_id=r.id),
            'rejection_reasons',coalesce((SELECT jsonb_object_agg(reason_code,n) FROM (
                SELECT reason_code,count(*) n FROM ops.rejected_record x WHERE x.run_id=r.id GROUP BY reason_code) reasons),'{}'::jsonb),
            'rejected_records',coalesce((SELECT jsonb_agg(to_jsonb(x) ORDER BY x.locator,x.reason_code) FROM (
                SELECT locator,reason_code,detail FROM ops.rejected_record x WHERE x.run_id=r.id
                ORDER BY locator,reason_code LIMIT 100) x),'[]'::jsonb),
            'failure',r.failure,'adapter_metrics',r.metrics,
            'instruments',CASE WHEN r.publication_version IS NOT NULL THEN ops.catalog_change_counts(
                r.publication_version,(r.metrics->>'matched_instruments')::bigint) END,
            'capture_components',CASE WHEN pair.run_id IS NOT NULL THEN jsonb_build_array(
                jsonb_build_object('dataset',pr.complete_dataset,'digest',encode(pr.complete_sha256,'hex'),'acquired_at',pair.complete_acquired_at),
                jsonb_build_object('dataset',pr.suspended_dataset,'digest',encode(pr.suspended_sha256,'hex'),'acquired_at',pair.suspended_acquired_at)) END
        ) ORDER BY r.started_at DESC,r.id) FROM deliveries r LEFT JOIN source.artifact a ON a.id=r.artifact_id
          LEFT JOIN ops.reviewed_fund_event event ON event.run_id=r.id LEFT JOIN ops.upstox_pair_capture pair ON pair.run_id=r.id
          LEFT JOIN source.upstox_pair_review pr ON pr.dataset_id=pair.dataset_id AND pr.edition_at=pair.edition_at),'[]'::jsonb),
        'retry', (SELECT to_jsonb(s)-'fingerprint' FROM ops.catalog_reference_progress s WHERE s.dataset_id=d.id),
        'recent_outcomes',coalesce((SELECT jsonb_agg(to_jsonb(e)-'sha256' || jsonb_build_object('digest',encode(e.sha256,'hex')) ORDER BY e.id DESC)
           FROM (SELECT * FROM ops.catalog_scheduler_event WHERE dataset_id=d.id ORDER BY id DESC LIMIT greatest(1,least(page_size,25))) e),'[]'::jsonb),
        'unprepared_attempts',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.recorded_at DESC) FROM (
           SELECT id,status,failure,observed_at,acquired_at,recorded_at,snapshot_kind,source_revision,encode(expected_sha256,'hex') digest
           FROM ops.catalog_sync_attempt WHERE dataset_id=d.id AND run_id IS NULL
           ORDER BY recorded_at DESC LIMIT greatest(1,least(page_size,25))) t),'[]'::jsonb))
    FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id WHERE d.id=dataset;
$$;
REVOKE ALL ON FUNCTION ops.catalog_reconciliation_report(uuid,bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.catalog_reconciliation_report(uuid,bigint) TO parity_ingest;
