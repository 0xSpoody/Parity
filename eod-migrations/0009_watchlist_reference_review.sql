-- Fence new writes while an operator reviews any imported legacy memberships.
ALTER TABLE local_workspace.watchlist_item ADD CONSTRAINT watchlist_item_canonical_listing
    FOREIGN KEY (listing_id) REFERENCES instrument.listing(id) NOT VALID;

CREATE TABLE local_workspace.watchlist_reference_review (
    id uuid PRIMARY KEY,
    watchlist_id uuid NOT NULL,
    legacy_listing_id uuid NOT NULL,
    canonical_listing_id uuid REFERENCES instrument.listing(id),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    actor name NOT NULL DEFAULT session_user,
    previously_saved boolean NOT NULL,
    submission jsonb NOT NULL CHECK (jsonb_typeof(submission)='object'),
    CHECK (canonical_listing_id IS DISTINCT FROM legacy_listing_id),
    CHECK (canonical_listing_id IS NOT NULL OR NOT previously_saved)
);

CREATE UNIQUE INDEX watchlist_reference_resolved
    ON local_workspace.watchlist_reference_review(watchlist_id,legacy_listing_id)
    WHERE canonical_listing_id IS NOT NULL;

REVOKE ALL ON local_workspace.watchlist_reference_review FROM PUBLIC, parity_dev_data;
