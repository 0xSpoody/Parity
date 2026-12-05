CREATE SCHEMA local_workspace;
REVOKE ALL ON SCHEMA local_workspace FROM PUBLIC;

-- The singleton is persisted configuration for local financial data. Its UUID
-- does not appear in requests and it cannot be used as a credential.
CREATE TABLE local_workspace.account (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    scope_code reference.code NOT NULL,
    principal uuid NOT NULL
);
CREATE TABLE local_workspace.watchlist (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE CHECK (btrim(name) <> '' AND length(name) <= 80),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE local_workspace.watchlist_item (
    watchlist_id uuid NOT NULL REFERENCES local_workspace.watchlist ON DELETE CASCADE,
    listing_id uuid NOT NULL,
    PRIMARY KEY (watchlist_id,listing_id)
);

DO $retire$
DECLARE
    candidates uuid[];
    previous_owner uuid;
    previous_principal uuid;
BEGIN
    IF to_regnamespace('identity') IS NOT NULL THEN
        SELECT array_agg(u.id ORDER BY u.id) INTO candidates FROM identity.users u
        WHERE EXISTS (SELECT FROM identity.watchlist w WHERE w.user_id=u.id)
           OR EXISTS (SELECT FROM identity.financial_principal p WHERE p.user_id=u.id)
           OR EXISTS (SELECT FROM source.dataset_permission g WHERE
                      g.scope_code = 'personal.' || replace(u.id::text,'-',''));
        IF cardinality(candidates) > 1 THEN
            RAISE EXCEPTION 'Multiple legacy owners have saved state or source permissions. Resolve ownership before retiring the login schema.';
        END IF;
        previous_owner := candidates[1];
        IF previous_owner IS NOT NULL THEN
            SELECT principal_id INTO previous_principal FROM identity.financial_principal
            WHERE user_id=previous_owner;
            INSERT INTO local_workspace.watchlist(id,name)
                SELECT id,name FROM identity.watchlist WHERE user_id=previous_owner;
            INSERT INTO local_workspace.watchlist_item(watchlist_id,listing_id)
                SELECT watchlist_id,listing_id FROM identity.watchlist_item WHERE user_id=previous_owner;
        END IF;

        -- No cascading schema drop. An unexpected external dependency aborts
        -- the entire upgrade rather than deleting non-login state.
        DROP FUNCTION IF EXISTS identity.prune_ephemeral(integer),identity.lock_financial_principal(uuid);
        DROP TABLE identity.watchlist_item,identity.watchlist,identity.financial_principal,
            identity.refresh,identity.session,identity.recovery,identity.challenge,identity.mfa,
            identity.external_identity,identity.password,identity.email,identity.audit,
            identity.email_outbox,identity.users;
        DROP SCHEMA identity;
    END IF;

    INSERT INTO local_workspace.account(scope_code,principal)
    VALUES(coalesce('personal.' || replace(previous_owner::text,'-',''),'local-development'),
           coalesce(previous_principal,gen_random_uuid()));
END
$retire$;

-- Retain the previous migration checksum ledger. Retire obsolete cluster
-- logins without dropping roles or grants belonging to other databases.
DO $roles$
BEGIN
    IF EXISTS(SELECT FROM pg_roles WHERE rolname='parity_dev_identity') THEN
        ALTER ROLE parity_dev_identity NOLOGIN PASSWORD NULL;
        REVOKE CONNECT ON DATABASE parity_development FROM parity_dev_identity;
    END IF;
    IF EXISTS(SELECT FROM pg_roles WHERE rolname='parity_dev_mail') THEN
        ALTER ROLE parity_dev_mail NOLOGIN PASSWORD NULL;
        REVOKE CONNECT ON DATABASE parity_development FROM parity_dev_mail;
    END IF;
END
$roles$;

GRANT USAGE ON SCHEMA local_workspace TO parity_dev_data;
GRANT SELECT ON local_workspace.account TO parity_dev_data;
GRANT SELECT,INSERT,DELETE ON local_workspace.watchlist,local_workspace.watchlist_item TO parity_dev_data;

CREATE VIEW local_workspace.orders AS
SELECT o.id,o.account,o.listing,o.instrument,i.display_name,o.projection,o.sequence
FROM execution.orders o JOIN local_workspace.account a ON a.singleton
JOIN instrument.instrument i ON i.id=o.instrument
WHERE EXISTS (SELECT FROM execution.account_grant g
    WHERE g.account=o.account AND g.tenant=o.tenant AND g.principal=a.principal
    AND g.listing=o.listing AND g.may_read AND NOT g.revoked AND g.expires_at>statement_timestamp());

CREATE VIEW local_workspace.books AS
SELECT b.id,b.account,b.version FROM portfolio.book b
JOIN local_workspace.account a ON a.singleton
JOIN portfolio.grant g ON g.book=b.id AND g.principal=a.principal
WHERE NOT g.revoked AND g.expires_at>statement_timestamp();

CREATE VIEW local_workspace.holdings AS
SELECT p.book,p.instrument,p.listing,p.listing_key,p.product,i.display_name,p.payload
FROM portfolio.position p JOIN local_workspace.books b ON b.id=p.book
JOIN instrument.instrument i ON i.id=p.instrument;

GRANT SELECT ON local_workspace.orders,local_workspace.books,local_workspace.holdings TO parity_dev_data;
