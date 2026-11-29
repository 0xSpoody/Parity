CREATE SCHEMA artwork;
REVOKE ALL ON SCHEMA artwork FROM PUBLIC;
GRANT USAGE ON SCHEMA artwork TO parity_asset_writer;
GRANT USAGE ON SCHEMA instrument TO parity_asset_writer;

CREATE TABLE artwork.original (
    hash text COLLATE "C" PRIMARY KEY CHECK (hash ~ '^[0-9a-f]{64}$'),
    format text NOT NULL CHECK (format IN ('svg','png','jpg','jpeg','webp')),
    width integer NOT NULL CHECK (width BETWEEN 28 AND 2048),
    height integer NOT NULL CHECK (height BETWEEN 28 AND 2048),
    bytes integer NOT NULL CHECK (bytes BETWEEN 1 AND 1048576)
);

CREATE TABLE artwork.rendition (
    hash text COLLATE "C" PRIMARY KEY CHECK (hash ~ '^[0-9a-f]{64}$'),
    version integer NOT NULL CHECK (version > 0)
);

CREATE TABLE artwork.review (
    request text COLLATE "C" PRIMARY KEY CHECK (request ~ '^[0-9a-f]{64}$'),
    provider text NOT NULL CHECK (length(provider) BETWEEN 1 AND 80),
    source_url text NOT NULL CHECK (length(source_url) BETWEEN 1 AND 1024),
    evidence jsonb NOT NULL,
    instrument_id uuid REFERENCES instrument.instrument ON DELETE RESTRICT,
    issuer_id uuid REFERENCES instrument.issuer ON DELETE RESTRICT,
    variant text NOT NULL CHECK (variant IN ('default','light','dark')),
    original_hash text REFERENCES artwork.original ON DELETE RESTRICT,
    rendition_hash text REFERENCES artwork.rendition ON DELETE RESTRICT,
    decision text NOT NULL CHECK (decision IN ('approved','quarantined','withdrawn')),
    reason text NOT NULL,
    etag text,
    modified text,
    retrieved_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    CHECK (num_nonnulls(instrument_id,issuer_id) <= 1),
    CHECK (decision <> 'approved' OR
        (num_nonnulls(instrument_id,issuer_id) = 1 AND original_hash IS NOT NULL AND rendition_hash IS NOT NULL))
);

CREATE INDEX artwork_review_instrument ON artwork.review (instrument_id,variant) WHERE decision='approved';
CREATE INDEX artwork_review_issuer ON artwork.review (issuer_id,variant) WHERE decision='approved';
CREATE INDEX artwork_review_original ON artwork.review (original_hash);
CREATE INDEX artwork_review_rendition ON artwork.review (rendition_hash);

GRANT SELECT, INSERT ON artwork.original, artwork.rendition TO parity_asset_writer;
GRANT SELECT, INSERT, UPDATE ON artwork.review TO parity_asset_writer;
GRANT SELECT ON instrument.instrument, instrument.issuer, instrument.issuer_identity,
    instrument.isin_identity, instrument.identifier_assignment, instrument.issued_security,
    instrument.fund_scheme, instrument.derivative_contract TO parity_asset_writer;
