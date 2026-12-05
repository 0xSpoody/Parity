-- Venue calendars describe published intervals. A dated listing fact resolves
-- membership in a session without copying one exchange calendar per listing.
CREATE TABLE reference.listing_session_eligibility (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    listing_id uuid NOT NULL REFERENCES instrument.listing,
    session_code reference.code NOT NULL CHECK (session_code='closing-auction'),
    eligible boolean NOT NULL,
    effective_during daterange NOT NULL CHECK (NOT isempty(effective_during)
        AND NOT lower_inf(effective_during) AND isfinite(lower(effective_during))),
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(),NULL,'[)'),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    EXCLUDE USING gist(listing_id WITH =,session_code WITH =,effective_during WITH &&,recorded_during WITH &&)
);

-- Optional eligibility rule for a particular feed. Evidence and an exact
-- dataset are required even when another provider uses the same venue.
CREATE TABLE reference.session_feed_treatment (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    segment_id uuid NOT NULL REFERENCES reference.segment,
    session_code reference.code NOT NULL CHECK (session_code='closing-auction'),
    effective_during daterange NOT NULL CHECK (NOT isempty(effective_during)
        AND NOT lower_inf(effective_during) AND isfinite(lower(effective_during))),
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(),NULL,'[)'),
    archive_contains_separate_session boolean NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    EXCLUDE USING gist(dataset_id WITH =,segment_id WITH =,session_code WITH =,
        effective_during WITH &&,recorded_during WITH &&)
);
