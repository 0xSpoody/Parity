-- Original trades and correcting observations have separate stable identities.
CREATE TABLE history_slice.trade_amendment (
    stream uuid NOT NULL,
    original jsonb NOT NULL,
    identity jsonb NOT NULL,
    epoch uuid NOT NULL,
    position bigint NOT NULL CHECK (position > 0),
    visible bigint NOT NULL CHECK (visible > 0),
    PRIMARY KEY (stream, identity),
    FOREIGN KEY (stream, original) REFERENCES history_slice.observation_identity,
    FOREIGN KEY (stream, identity) REFERENCES history_slice.observation_identity,
    FOREIGN KEY (stream, epoch, position) REFERENCES history_slice.receipt
);
CREATE INDEX trade_amendment_order ON history_slice.trade_amendment
    (stream, original, visible DESC, position DESC);

CREATE TABLE history_slice.retained_from (
    stream uuid NOT NULL REFERENCES history_slice.stream,
    kind text NOT NULL,
    earliest timestamptz NOT NULL,
    PRIMARY KEY (stream, kind)
);
CREATE TABLE history_slice.retention_hold (
    stream uuid NOT NULL REFERENCES history_slice.stream,
    id uuid NOT NULL,
    kind text NOT NULL,
    protected tstzrange NOT NULL CHECK (NOT isempty(protected)),
    PRIMARY KEY (stream, id)
);
CREATE TABLE history_slice.retention_receipt (
    stream uuid NOT NULL REFERENCES history_slice.stream,
    id uuid NOT NULL,
    kind text NOT NULL,
    cutoff timestamptz NOT NULL,
    removed bigint NOT NULL CHECK (removed >= 0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream, id)
);
