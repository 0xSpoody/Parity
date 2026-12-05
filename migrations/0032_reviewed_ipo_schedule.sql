CREATE TABLE source.ipo_capture_review (
    dataset_id uuid NOT NULL REFERENCES source.catalog_sync_policy,
    artifact_id uuid NOT NULL REFERENCES source.artifact,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    observation jsonb NOT NULL CHECK (jsonb_typeof(observation)='object'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(dataset_id,artifact_id),
    FOREIGN KEY(artifact_id,dataset_id) REFERENCES source.artifact(id,dataset_id)
);
GRANT SELECT ON source.ipo_capture_review TO parity_ingest;
GRANT SELECT, INSERT ON instrument.ipo_issue,instrument.ipo_offer,instrument.ipo_admission TO parity_ingest;

CREATE FUNCTION instrument.ipo_issuer_has_verified_identity(issuer uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM instrument.issuer_identity i WHERE i.issuer_id=issuer);
$$;
REVOKE ALL ON FUNCTION instrument.ipo_issuer_has_verified_identity(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.ipo_issuer_has_verified_identity(uuid) TO parity_ingest;

CREATE TABLE ops.ipo_capture_publication (
    run_id uuid PRIMARY KEY,
    dataset_id uuid NOT NULL REFERENCES source.catalog_sync_policy,
    generation bigint NOT NULL CHECK (generation>0),
    acquired_at timestamptz NOT NULL,
    FOREIGN KEY(run_id,dataset_id) REFERENCES ops.ingestion_run(id,dataset_id)
);
GRANT INSERT ON ops.ipo_capture_publication TO parity_ingest;

CREATE OR REPLACE FUNCTION ops.lock_fund_reference_capture(run uuid, artifact uuid, dataset uuid, minimum_rows bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM ops.fund_reference_capture c JOIN source.artifact a ON a.id=artifact AND a.dataset_id=c.dataset_id
        JOIN source.dataset d ON d.id=c.dataset_id JOIN source.provider p ON p.id=d.provider_id
        JOIN source.catalog_sync_policy s ON s.dataset_id=c.dataset_id AND s.generation=c.policy_generation
        WHERE c.run_id=run AND c.dataset_id=dataset AND c.observations>=minimum_rows
          AND ((p.code='amfi' AND d.code='scheme-data' AND a.format_version='amfi-schemes-v1')
            OR (p.code='nse' AND d.code='etf-reference' AND a.format_version='nse-etf-reference-v1'))
          AND (d.code<>'etf-reference' OR NOT EXISTS (
              SELECT FROM ops.checkpoint cp JOIN ops.fund_reference_capture prior ON prior.run_id=cp.last_run_id
              WHERE cp.dataset_id=dataset AND cp.stream_code='nse-etf-reference-v1'
                AND c.observations::numeric*100 < prior.observations::numeric*(100-s.maximum_drop_percent)
          ))
          AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,a.captured_at,c.generation)
    ) OR EXISTS (
        SELECT FROM ops.ipo_capture_publication c
        JOIN source.ipo_capture_review r ON r.dataset_id=c.dataset_id AND r.artifact_id=artifact
        JOIN source.artifact a ON a.id=r.artifact_id AND a.format_version='ipo-reviewed-v1'
        JOIN source.dataset d ON d.id=r.dataset_id
        JOIN source.provider p ON p.id=d.provider_id AND p.code IN ('nse','bse')
        WHERE c.run_id=run AND c.dataset_id=dataset AND minimum_rows=1
          AND d.code IN ('ipo-offers','ipo-admissions') AND a.source_published_at<=c.acquired_at
          AND ops.current_catalog_capture(dataset,a.sha256,a.byte_size,c.acquired_at,c.generation)
        FOR SHARE OF r
    );
$$;
