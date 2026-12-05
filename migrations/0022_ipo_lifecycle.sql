CREATE TABLE instrument.ipo_issue (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    authority_id uuid NOT NULL REFERENCES source.provider,
    issue_key reference.code NOT NULL,
    issuer_id uuid NOT NULL REFERENCES instrument.issuer,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    UNIQUE(authority_id,issue_key)
);

-- The latest source assertion for an effective instant supersedes that instant only.
CREATE TABLE instrument.ipo_offer (
    issue_id uuid NOT NULL REFERENCES instrument.ipo_issue,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    source_published_at timestamptz NOT NULL CHECK (isfinite(source_published_at)),
    recorded_at timestamptz NOT NULL,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    display_name text NOT NULL CHECK (length(btrim(display_name)) BETWEEN 1 AND 200),
    status text NOT NULL CHECK (status IN ('announced','open','closed','postponed','cancelled','withdrawn','completed')),
    opens_on date CHECK (isfinite(opens_on)),
    closes_on date CHECK (isfinite(closes_on)),
    currency_id uuid REFERENCES reference.currency,
    min_price reference.exact_value CHECK (min_price>0),
    max_price reference.exact_value CHECK (max_price>=min_price),
    lot bigint CHECK (lot>0),
    PRIMARY KEY(issue_id,effective_at,source_published_at),
    CHECK (opens_on<=closes_on),
    CHECK (num_nonnulls(currency_id,min_price,max_price) IN (0,3)),
    CHECK (status<>'open' OR num_nonnulls(opens_on,closes_on,currency_id,lot)=4)
);

CREATE TABLE instrument.ipo_admission (
    issue_id uuid NOT NULL REFERENCES instrument.ipo_issue,
    instrument_id uuid NOT NULL REFERENCES instrument.equity_detail(instrument_id),
    listing_id uuid NOT NULL,
    admitted_on date NOT NULL CHECK (isfinite(admitted_on)),
    source_published_at timestamptz NOT NULL CHECK (isfinite(source_published_at)),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    recorded_at timestamptz NOT NULL,
    publication_version bigint NOT NULL REFERENCES ops.publication_batch(publication_version)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (listing_id,instrument_id) REFERENCES instrument.listing(id,instrument_id),
    PRIMARY KEY(issue_id,listing_id,source_published_at)
);

CREATE TRIGGER stamp_ipo_issue BEFORE INSERT ON instrument.ipo_issue
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();
CREATE TRIGGER stamp_ipo_offer BEFORE INSERT ON instrument.ipo_offer
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();
CREATE TRIGGER stamp_ipo_admission BEFORE INSERT ON instrument.ipo_admission
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

GRANT SELECT ON instrument.ipo_issue,instrument.ipo_offer,instrument.ipo_admission TO parity_app;
