CREATE SCHEMA identity;
REVOKE ALL ON SCHEMA identity FROM PUBLIC;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='parity_identity') THEN
        CREATE ROLE parity_identity NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='parity_identity_delivery') THEN
        CREATE ROLE parity_identity_delivery NOLOGIN;
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO parity_identity, parity_identity_delivery', current_database());
END $$;
GRANT USAGE ON SCHEMA identity TO parity_identity, parity_identity_delivery;

CREATE TABLE identity.users (
    id uuid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    credential_revision bigint NOT NULL DEFAULT 0 CHECK (credential_revision >= 0),
    otp_window timestamptz NOT NULL DEFAULT now(),
    otp_attempts smallint NOT NULL DEFAULT 0 CHECK (otp_attempts BETWEEN 0 AND 12)
);
CREATE TABLE identity.email (
    address text PRIMARY KEY CHECK (length(address) BETWEEN 3 AND 254),
    user_id uuid NOT NULL UNIQUE REFERENCES identity.users(id),
    verified_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE identity.password (
    user_id uuid PRIMARY KEY REFERENCES identity.users(id),
    phc text NOT NULL CHECK (length(phc) <= 512)
);
CREATE TABLE identity.external_identity (
    issuer text NOT NULL,
    subject text NOT NULL CHECK (length(subject) BETWEEN 1 AND 255),
    user_id uuid NOT NULL REFERENCES identity.users(id),
    PRIMARY KEY (issuer, subject),
    UNIQUE (user_id, issuer)
);
CREATE TABLE identity.mfa (
    user_id uuid PRIMARY KEY REFERENCES identity.users(id),
    sealed bytea NOT NULL,
    accepted_step bigint NOT NULL CHECK (accepted_step >= 0)
);
CREATE TABLE identity.challenge (
    token bytea PRIMARY KEY CHECK (octet_length(token) = 32),
    operation text NOT NULL CHECK (operation IN ('register','reset','primary','enroll','recover','google')),
    user_id uuid REFERENCES identity.users(id),
    address text,
    context uuid,
    credential_revision bigint,
    sealed bytea,
    attempts smallint NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 5),
    expires_at timestamptz NOT NULL
);
CREATE INDEX challenge_expiry ON identity.challenge(expires_at);
CREATE TABLE identity.recovery (
    user_id uuid NOT NULL REFERENCES identity.users(id),
    token bytea NOT NULL CHECK (octet_length(token) = 32),
    PRIMARY KEY (user_id, token)
);
CREATE TABLE identity.session (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES identity.users(id),
    device text NOT NULL CHECK (length(device) BETWEEN 1 AND 80),
    created_at timestamptz NOT NULL DEFAULT now(),
    last_active timestamptz NOT NULL DEFAULT now(),
    absolute_expiry timestamptz NOT NULL,
    idle_expiry timestamptz NOT NULL,
    access_expiry timestamptz NOT NULL,
    access_digest bytea NOT NULL UNIQUE CHECK (octet_length(access_digest) = 32),
    revoked_at timestamptz
);
CREATE INDEX session_owner ON identity.session(user_id, created_at);
CREATE TABLE identity.refresh (
    digest bytea PRIMARY KEY CHECK (octet_length(digest) = 32),
    session_id uuid NOT NULL REFERENCES identity.session(id) ON DELETE CASCADE,
    rotated_at timestamptz
);
CREATE UNIQUE INDEX refresh_current ON identity.refresh(session_id) WHERE rotated_at IS NULL;
CREATE INDEX refresh_family ON identity.refresh(session_id);

CREATE TABLE identity.audit (
    id uuid PRIMARY KEY,
    user_id uuid REFERENCES identity.users(id),
    event text NOT NULL CHECK (length(event) BETWEEN 1 AND 64),
    recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE identity.email_outbox (
    id uuid PRIMARY KEY,
    address text NOT NULL,
    event text NOT NULL,
    sealed bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    delivered_at timestamptz
);
CREATE INDEX email_pending ON identity.email_outbox(created_at, id) WHERE delivered_at IS NULL;

-- Provisioning owns these links. The identity process can only read them.
CREATE TABLE identity.financial_principal (
    user_id uuid PRIMARY KEY REFERENCES identity.users(id),
    principal_id uuid NOT NULL UNIQUE
);

CREATE TABLE identity.watchlist (
    user_id uuid NOT NULL REFERENCES identity.users(id),
    id uuid NOT NULL,
    name text NOT NULL CHECK (length(name) BETWEEN 1 AND 80),
    PRIMARY KEY (user_id,id),
    UNIQUE (user_id,name)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON identity.challenge, identity.recovery, identity.refresh TO parity_identity;
GRANT SELECT, INSERT, UPDATE ON identity.users, identity.password, identity.mfa, identity.session TO parity_identity;
GRANT SELECT, INSERT ON identity.email TO parity_identity;
GRANT SELECT, INSERT, DELETE ON identity.external_identity TO parity_identity;
GRANT SELECT ON identity.financial_principal TO parity_identity;
GRANT SELECT, INSERT, DELETE ON identity.watchlist TO parity_identity;
GRANT INSERT ON identity.audit, identity.email_outbox TO parity_identity;
GRANT SELECT, UPDATE(delivered_at, sealed) ON identity.email_outbox TO parity_identity_delivery;
