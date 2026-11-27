ALTER TABLE portfolio.reconciliation
    ADD COLUMN finding_kind smallint NOT NULL DEFAULT 0 CHECK (finding_kind IN (0,1)),
    DROP CONSTRAINT reconciliation_pkey,
    ADD PRIMARY KEY (book,provider,observed_at,listing,product,checkpoint,finding_kind);

GRANT SELECT ON instrument.issued_security,instrument.scheme_profile,instrument.debt_terms TO parity_portfolio;
