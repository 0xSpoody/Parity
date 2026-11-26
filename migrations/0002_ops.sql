CREATE SCHEMA ops;

CREATE TABLE ops.ingestion_run (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    artifact_id uuid,
    importer_version reference.code NOT NULL,
    started_at timestamptz NOT NULL DEFAULT transaction_timestamp() CHECK (isfinite(started_at)),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'failed')),
    FOREIGN KEY (artifact_id, dataset_id) REFERENCES source.artifact (id, dataset_id),
    UNIQUE (id, dataset_id),
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CHECK (finished_at IS NULL OR (isfinite(finished_at) AND finished_at >= started_at))
);

CREATE TABLE ops.checkpoint (
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    stream_code reference.code NOT NULL,
    last_run_id uuid NOT NULL,
    cursor_value text NOT NULL CHECK (btrim(cursor_value) <> ''),
    updated_at timestamptz NOT NULL DEFAULT transaction_timestamp() CHECK (isfinite(updated_at)),
    PRIMARY KEY (dataset_id, stream_code),
    FOREIGN KEY (last_run_id, dataset_id) REFERENCES ops.ingestion_run (id, dataset_id)
);

CREATE TABLE ops.rejected_record (
    run_id uuid NOT NULL REFERENCES ops.ingestion_run,
    locator text COLLATE "C" NOT NULL CHECK (length(locator) BETWEEN 1 AND 500 AND btrim(locator) = locator),
    reason_code reference.code NOT NULL,
    detail text NOT NULL CHECK (btrim(detail) <> ''),
    PRIMARY KEY (run_id, locator, reason_code)
);

CREATE TABLE ops.quality_issue (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL REFERENCES ops.ingestion_run,
    evidence_id uuid REFERENCES source.evidence,
    issue_code reference.code NOT NULL,
    severity text NOT NULL CHECK (severity IN ('warning', 'error')),
    detail text NOT NULL CHECK (btrim(detail) <> ''),
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp()
);

CREATE TABLE ops.publication_batch (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL REFERENCES ops.ingestion_run,
    batch_key reference.code NOT NULL,
    published_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    accepted_count bigint NOT NULL CHECK (accepted_count >= 0),
    UNIQUE (run_id, batch_key),
    UNIQUE (id, run_id)
);

CREATE TABLE ops.reconciliation (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL REFERENCES ops.ingestion_run,
    batch_id uuid,
    check_code reference.code NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('matched', 'mismatch', 'unavailable')),
    detail text NOT NULL CHECK (btrim(detail) <> ''),
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    FOREIGN KEY (batch_id, run_id) REFERENCES ops.publication_batch (id, run_id)
);
