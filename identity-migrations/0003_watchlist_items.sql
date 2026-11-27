CREATE TABLE identity.watchlist_item (
    user_id uuid NOT NULL,
    watchlist_id uuid NOT NULL,
    listing_id uuid NOT NULL,
    PRIMARY KEY (user_id,watchlist_id,listing_id),
    FOREIGN KEY (user_id,watchlist_id) REFERENCES identity.watchlist(user_id,id) ON DELETE CASCADE
);
GRANT SELECT, INSERT, DELETE ON identity.watchlist_item TO parity_identity;
