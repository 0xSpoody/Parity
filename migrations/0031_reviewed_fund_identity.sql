CREATE TABLE source.fund_identity_review (
    dataset_id uuid NOT NULL REFERENCES source.catalog_sync_policy,
    isin text NOT NULL CHECK (instrument.is_valid_isin(isin)),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    assertion jsonb NOT NULL CHECK (jsonb_typeof(assertion)='object'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dataset_id,isin,effective_at)
);
GRANT SELECT ON source.fund_identity_review TO parity_ingest;

ALTER TABLE ops.fund_reference_capture ADD COLUMN policy_generation bigint CHECK (policy_generation>0);
GRANT SELECT ON ops.fund_reference_capture TO parity_ingest;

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
    );
$$;
