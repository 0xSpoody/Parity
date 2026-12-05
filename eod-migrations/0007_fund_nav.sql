-- NAV is a published valuation of an unlisted fund unit. Each edition retains its provenance.
CREATE TABLE history_slice.fund_nav (
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    instrument_id uuid NOT NULL,
    instrument_kind text GENERATED ALWAYS AS ('fund_unit') STORED,
    nav_date date NOT NULL CHECK (isfinite(nav_date)),
    published_at timestamptz NOT NULL CHECK (isfinite(published_at)),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    nav reference.exact_value NOT NULL CHECK (nav > 0),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (instrument_id,instrument_kind) REFERENCES instrument.issued_security(instrument_id,kind),
    PRIMARY KEY (instrument_id,dataset_id,nav_date,published_at)
);

CREATE TABLE history_slice.fund_nav_receipt (
    artifact_id uuid PRIMARY KEY REFERENCES source.artifact,
    inserted integer NOT NULL CHECK (inserted >= 0),
    repeated integer NOT NULL CHECK (repeated >= 0),
    missing integer NOT NULL CHECK (missing >= 0),
    unresolved integer NOT NULL CHECK (unresolved >= 0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

GRANT SELECT ON history_slice.fund_nav TO parity_dev_data;
