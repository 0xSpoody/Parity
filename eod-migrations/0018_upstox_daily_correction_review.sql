CREATE TABLE history_slice.upstox_daily_correction_review (
    artifact_id uuid PRIMARY KEY REFERENCES history_slice.upstox_daily_request_review,
    predecessors jsonb NOT NULL CHECK (jsonb_typeof(predecessors)='object' AND predecessors<>'{}'::jsonb),
    reviewed_at timestamptz NOT NULL DEFAULT statement_timestamp()
);

GRANT SELECT ON history_slice.upstox_daily_correction_review TO parity_dev_data;
