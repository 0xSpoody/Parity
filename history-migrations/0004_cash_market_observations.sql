-- Reject old records rather than rewriting acknowledged observation identities.
-- A populated store with retired facts needs an explicit archival decision.
ALTER TABLE history_slice.observation
    ADD CONSTRAINT observation_market_scope CHECK (kind <> 'open_interest');
ALTER TABLE history_slice.observation_identity
    ADD CONSTRAINT observation_identity_market_scope CHECK (
        body #>> '{payload,kind}' IS DISTINCT FROM 'open_interest'
    );
ALTER TABLE history_slice.retained_from
    ADD CONSTRAINT retained_market_scope CHECK (kind <> 'open_interest');
ALTER TABLE history_slice.retention_hold
    ADD CONSTRAINT retention_hold_market_scope CHECK (kind <> 'open_interest');
ALTER TABLE history_slice.retention_receipt
    ADD CONSTRAINT retention_receipt_market_scope CHECK (kind <> 'open_interest');
