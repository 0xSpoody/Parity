ALTER TABLE history_slice.stream
    ADD COLUMN visible bigint NOT NULL DEFAULT 0 CHECK (visible >= 0),
    ADD COLUMN retention_version bigint NOT NULL DEFAULT 0 CHECK (retention_version >= 0);
ALTER TABLE history_slice.epoch
    ADD COLUMN visible bigint NOT NULL DEFAULT 0 CHECK (visible >= 0);
ALTER TABLE history_slice.receipt
    ADD COLUMN recorded_at timestamptz,
    ALTER COLUMN recorded_at SET DEFAULT clock_timestamp();

ALTER TABLE history_slice.observation
    ALTER COLUMN price DROP NOT NULL,
    ALTER COLUMN quantity DROP NOT NULL,
    ADD COLUMN kind text NOT NULL DEFAULT 'trade',
    ADD COLUMN version smallint NOT NULL DEFAULT 0 CHECK (version IN (0, 1)),
    ADD COLUMN submicro smallint NOT NULL DEFAULT 0 CHECK (submicro BETWEEN 0 AND 999),
    ADD COLUMN visible bigint NOT NULL DEFAULT 0 CHECK (visible >= 0),
    ADD CONSTRAINT observation_financial_fields CHECK (
        (kind = 'trade' AND price IS NOT NULL AND quantity IS NOT NULL)
        OR (kind <> 'trade' AND price IS NULL AND quantity IS NULL)
    );

UPDATE history_slice.observation o SET submicro=coalesce(
    substring(i.body->>'exchange' FROM '[.][0-9]{6}([0-9]{3})Z$')::smallint, 0)
FROM history_slice.observation_identity i
WHERE i.stream=o.stream AND i.identity=o.identity AND i.effective=o.effective
  AND i.body->>'exchange' ~ '[.][0-9]{9}Z$';
CREATE INDEX history_observation_page ON history_slice.observation
    (stream, effective DESC, submicro DESC, identity DESC);

ALTER TABLE history_slice.candle
    ADD COLUMN visible bigint NOT NULL DEFAULT 0 CHECK (visible >= 0),
    ADD COLUMN frame_code smallint GENERATED ALWAYS AS (
        CASE value->'key'->'frame'
            WHEN '"Daily"'::jsonb THEN -1
            WHEN '"Weekly"'::jsonb THEN -2
            WHEN '"Monthly"'::jsonb THEN -3
            ELSE (value->'key'->'frame'->>'Seconds')::smallint
        END
    ) STORED NOT NULL,
    ADD COLUMN tombstone boolean GENERATED ALWAYS AS (
        value->'value' = 'null'::jsonb
    ) STORED NOT NULL;
CREATE INDEX history_candle_page ON history_slice.candle (stream,frame_code,start_at DESC,edition DESC);

CREATE TABLE history_slice.gap_repair (
    stream uuid NOT NULL,
    gap_epoch uuid NOT NULL,
    repair_epoch uuid NOT NULL,
    position bigint NOT NULL,
    evidence uuid NOT NULL,
    visible bigint NOT NULL CHECK (visible > 0),
    PRIMARY KEY (stream, gap_epoch),
    FOREIGN KEY (stream, gap_epoch) REFERENCES history_slice.epoch,
    FOREIGN KEY (stream, repair_epoch, position) REFERENCES history_slice.receipt
);

CREATE TABLE history_slice.quality_gap (
    stream uuid NOT NULL,
    epoch uuid NOT NULL,
    position bigint NOT NULL,
    from_at timestamptz NOT NULL,
    until_at timestamptz NOT NULL CHECK (until_at >= from_at),
    visible bigint NOT NULL CHECK (visible > 0),
    PRIMARY KEY (stream, epoch, position),
    FOREIGN KEY (stream, epoch, position) REFERENCES history_slice.receipt
);
CREATE INDEX history_quality_page ON history_slice.quality_gap (stream, from_at DESC, epoch DESC, position DESC);

CREATE INDEX history_live_coverage ON history_slice.epoch (stream, until_at DESC)
    WHERE NOT (manifest ? 'backfill');
