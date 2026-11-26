CREATE EXTENSION IF NOT EXISTS timescaledb VERSION '2.32.1';
CREATE SCHEMA history_slice;

CREATE TABLE history_slice.stream (
    id uuid PRIMARY KEY,
    series jsonb NOT NULL UNIQUE,
    current_epoch uuid,
    last_edition bigint NOT NULL DEFAULT 0 CHECK (last_edition >= 0)
);

CREATE TABLE history_slice.epoch (
    stream uuid NOT NULL REFERENCES history_slice.stream,
    id uuid NOT NULL,
    manifest jsonb NOT NULL,
    from_at timestamptz NOT NULL,
    until_at timestamptz NOT NULL CHECK (until_at > from_at),
    through bigint NOT NULL DEFAULT 0 CHECK (through >= 0),
    sealed boolean NOT NULL DEFAULT false,
    gap_reason text,
    PRIMARY KEY (stream, id),
    CHECK (gap_reason IS NULL OR sealed)
);

CREATE TABLE history_slice.receipt (
    stream uuid NOT NULL,
    epoch uuid NOT NULL,
    position bigint NOT NULL CHECK (position > 0),
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    body jsonb NOT NULL,
    PRIMARY KEY (stream, epoch, position),
    FOREIGN KEY (stream, epoch) REFERENCES history_slice.epoch
);

CREATE TABLE history_slice.conflict (
    stream uuid NOT NULL,
    epoch uuid NOT NULL,
    first_position bigint NOT NULL,
    attempted_digest bytea NOT NULL CHECK (octet_length(attempted_digest) = 32),
    reason text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream, epoch, first_position, attempted_digest, reason)
);

-- Unique across Timescale time chunks. Body comparison distinguishes conflict from replay.
CREATE TABLE history_slice.observation_identity (
    stream uuid NOT NULL REFERENCES history_slice.stream,
    identity jsonb NOT NULL,
    effective timestamptz NOT NULL,
    body jsonb NOT NULL,
    PRIMARY KEY (stream, identity)
);

CREATE TABLE history_slice.observation (
    stream uuid NOT NULL,
    identity jsonb NOT NULL,
    effective timestamptz NOT NULL,
    price bigint NOT NULL,
    quantity bigint NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (stream, effective, identity)
);
SELECT create_hypertable('history_slice.observation', by_range('effective', INTERVAL '7 days'),
                         create_default_indexes => false);

CREATE TABLE history_slice.candle (
    stream uuid NOT NULL,
    epoch uuid NOT NULL,
    start_at timestamptz NOT NULL,
    edition bigint NOT NULL CHECK (edition > 0),
    value jsonb NOT NULL,
    PRIMARY KEY (stream, start_at, edition)
);
SELECT create_hypertable('history_slice.candle', by_range('start_at', INTERVAL '90 days'),
                         create_default_indexes => false);
