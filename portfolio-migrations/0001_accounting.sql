CREATE SCHEMA portfolio;
REVOKE ALL ON SCHEMA portfolio FROM PUBLIC;

DO $role$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname='parity_portfolio') THEN
        CREATE ROLE parity_portfolio NOLOGIN;
    END IF;
END
$role$;

CREATE TABLE portfolio.book (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    policy smallint NOT NULL CHECK (policy IN (1,2)),
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
    effective_at timestamptz,
    effective_order bigint,
    effective_root uuid,
    recorded_at timestamptz,
    unsupported bigint NOT NULL DEFAULT 0 CHECK (unsupported >= 0),
    FOREIGN KEY (tenant,account) REFERENCES execution.account,
    CHECK (num_nonnulls(effective_at,effective_order,effective_root) IN (0,3)),
    CHECK ((version=0) = (recorded_at IS NULL)),
    CHECK (recorded_at IS NULL OR isfinite(recorded_at)),
    CHECK (effective_at IS NULL OR isfinite(effective_at))
);

-- An account-wide portfolio grant is independently provisioned by an administrator.
-- A listing grant, active order session, or market-data scope cannot imply this grant.
CREATE TABLE portfolio.grant (
    book uuid NOT NULL REFERENCES portfolio.book,
    principal uuid NOT NULL,
    may_append boolean NOT NULL DEFAULT false,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    revoked boolean NOT NULL DEFAULT false,
    PRIMARY KEY (book,principal)
);

CREATE TABLE portfolio.event (
    book uuid NOT NULL REFERENCES portfolio.book,
    sequence bigint NOT NULL CHECK (sequence > 0),
    id uuid NOT NULL,
    source uuid NOT NULL REFERENCES source.provider,
    external_id text NOT NULL CHECK (octet_length(external_id) BETWEEN 1 AND 200),
    previous uuid,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    recorded_at timestamptz NOT NULL CHECK (isfinite(recorded_at)),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object' AND octet_length(payload::text) <= 16384),
    PRIMARY KEY (book,sequence),
    UNIQUE (book,id),
    UNIQUE (book,source,external_id),
    UNIQUE (book,previous),
    FOREIGN KEY (book,previous) REFERENCES portfolio.event(book,id),
    CHECK (previous IS DISTINCT FROM id)
);

CREATE TABLE portfolio.position (
    book uuid NOT NULL REFERENCES portfolio.book,
    instrument uuid NOT NULL REFERENCES instrument.instrument,
    listing uuid,
    listing_key uuid GENERATED ALWAYS AS (coalesce(listing,'00000000-0000-0000-0000-000000000000'::uuid)) STORED,
    product smallint NOT NULL CHECK (product BETWEEN 0 AND 4),
    valuation_currency uuid NOT NULL REFERENCES reference.currency,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object'),
    PRIMARY KEY (book,instrument,listing_key,product),
    FOREIGN KEY (listing,instrument) REFERENCES instrument.listing(id,instrument_id)
);

CREATE TABLE portfolio.cash (
    book uuid NOT NULL REFERENCES portfolio.book,
    currency uuid NOT NULL REFERENCES reference.currency,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object'),
    PRIMARY KEY (book,currency)
);

CREATE TABLE portfolio.reconciliation (
    book uuid NOT NULL REFERENCES portfolio.book,
    provider uuid NOT NULL REFERENCES source.provider,
    observed_at timestamptz NOT NULL CHECK (isfinite(observed_at)),
    instrument uuid NOT NULL REFERENCES instrument.instrument,
    listing uuid NOT NULL,
    product smallint NOT NULL CHECK (product BETWEEN 0 AND 4),
    checkpoint bigint NOT NULL CHECK (checkpoint >= 0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    raw jsonb NOT NULL CHECK (jsonb_typeof(raw)='object' AND octet_length(raw::text) <= 65536),
    finding jsonb NOT NULL CHECK (jsonb_typeof(finding)='object'),
    PRIMARY KEY (book,provider,observed_at,listing,product,checkpoint),
    FOREIGN KEY (listing,instrument) REFERENCES instrument.listing(id,instrument_id)
);

GRANT USAGE ON SCHEMA portfolio,execution,instrument,reference TO parity_portfolio;
GRANT SELECT ON execution.account,execution.orders,execution.fill,execution.broker_evidence,execution.external_order,
    instrument.instrument,instrument.listing,instrument.listing_terms,instrument.contract_specification,
    reference.currency TO parity_portfolio;
GRANT SELECT ON ALL TABLES IN SCHEMA portfolio TO parity_portfolio;
GRANT INSERT ON portfolio.event,portfolio.position,portfolio.cash,portfolio.reconciliation TO parity_portfolio;
GRANT UPDATE (version,effective_at,effective_order,effective_root,recorded_at,unsupported) ON portfolio.book TO parity_portfolio;
GRANT UPDATE (payload) ON portfolio.position,portfolio.cash TO parity_portfolio;
GRANT DELETE ON portfolio.position,portfolio.cash TO parity_portfolio;
-- SELECT ... FOR SHARE takes UPDATE privilege on one column. The role cannot change
-- grant disbursement through ordinary DML. Lock grant rows via the scoped SQL function.
CREATE FUNCTION portfolio.lock_grant(target uuid, actor uuid, writing boolean)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,portfolio AS $$
    SELECT EXISTS (SELECT FROM portfolio.grant g WHERE g.book=target AND g.principal=actor
        AND NOT g.revoked AND g.expires_at>clock_timestamp() AND (NOT writing OR g.may_append) FOR SHARE)
$$;
REVOKE ALL ON FUNCTION portfolio.lock_grant(uuid,uuid,boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION portfolio.lock_grant(uuid,uuid,boolean) TO parity_portfolio;
