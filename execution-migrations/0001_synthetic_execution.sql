CREATE SCHEMA execution;
REVOKE ALL ON SCHEMA execution FROM PUBLIC;

CREATE TABLE execution.account (
    tenant uuid NOT NULL,
    id uuid NOT NULL,
    provider uuid NOT NULL REFERENCES source.provider,
    enabled boolean NOT NULL DEFAULT true,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    PRIMARY KEY (tenant,id),
    UNIQUE (id)
);

CREATE TABLE execution.account_grant (
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    principal uuid NOT NULL,
    listing uuid NOT NULL REFERENCES instrument.listing,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    revoked boolean NOT NULL DEFAULT false,
    may_read boolean NOT NULL DEFAULT true,
    may_place boolean NOT NULL DEFAULT true,
    may_amend boolean NOT NULL DEFAULT true,
    may_cancel boolean NOT NULL DEFAULT true,
    PRIMARY KEY (tenant,account,principal,listing),
    FOREIGN KEY (tenant,account) REFERENCES execution.account
);

CREATE TABLE execution.orders (
    id uuid PRIMARY KEY,
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    instrument uuid NOT NULL,
    listing uuid NOT NULL,
    binding jsonb NOT NULL CHECK (jsonb_typeof(binding)='object'),
    projection jsonb NOT NULL CHECK (jsonb_typeof(projection)='object'),
    sequence bigint NOT NULL CHECK (sequence > 0),
    UNIQUE (tenant,account,id),
    FOREIGN KEY (tenant,account) REFERENCES execution.account,
    FOREIGN KEY (listing,instrument) REFERENCES instrument.listing (id,instrument_id)
);

CREATE TABLE execution.command (
    id uuid PRIMARY KEY,
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    order_id uuid NOT NULL,
    principal uuid NOT NULL,
    key uuid NOT NULL,
    action text NOT NULL CHECK (action IN ('place','amend','cancel')),
    canonical bytea NOT NULL CHECK (octet_length(canonical) BETWEEN 1 AND 4096),
    digest bytea NOT NULL CHECK (octet_length(digest)=32),
    normalized jsonb,
    accepted_at timestamptz NOT NULL CHECK (isfinite(accepted_at)),
    state text NOT NULL CHECK (state IN ('accepted','armed','unknown','escalated','resolved','denied')),
    disposition text CHECK (length(disposition) BETWEEN 1 AND 80),
    UNIQUE (tenant,account,key),
    UNIQUE (tenant,account,id),
    FOREIGN KEY (tenant,account,order_id) REFERENCES execution.orders (tenant,account,id),
    CHECK ((normalized IS NULL) = (action='cancel'))
);
CREATE UNIQUE INDEX execution_open_mutation ON execution.command (order_id)
    WHERE state IN ('accepted','armed','unknown','escalated');
CREATE INDEX execution_command_pending ON execution.command (accepted_at,id) WHERE state='accepted';
CREATE INDEX execution_command_uncertain ON execution.command (account) WHERE state IN ('armed','unknown','escalated');

CREATE TABLE execution.dispatch_attempt (
    command uuid PRIMARY KEY,
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    fence uuid NOT NULL UNIQUE,
    generation bigint NOT NULL CHECK (generation>=0),
    armed_at timestamptz NOT NULL CHECK (isfinite(armed_at)),
    request_sha256 bytea NOT NULL CHECK (octet_length(request_sha256)=32),
    FOREIGN KEY (tenant,account,command) REFERENCES execution.command (tenant,account,id)
);

CREATE TABLE execution.external_order (
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    order_id uuid NOT NULL,
    broker_order uuid NOT NULL,
    UNIQUE (account,broker_order),
    UNIQUE (order_id),
    FOREIGN KEY (tenant,account,order_id) REFERENCES execution.orders (tenant,account,id)
);

CREATE TABLE execution.broker_evidence (
    order_id uuid NOT NULL REFERENCES execution.orders,
    broker_sequence bigint NOT NULL CHECK (broker_sequence>0),
    payload jsonb NOT NULL CHECK (octet_length(payload::text) <= 4096),
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (order_id,broker_sequence)
);

CREATE TABLE execution.fill (
    order_id uuid NOT NULL,
    fill_id uuid NOT NULL,
    broker_sequence bigint NOT NULL,
    quantity reference.exact_value NOT NULL CHECK (quantity>0),
    price reference.exact_value NOT NULL CHECK (price>0),
    PRIMARY KEY (order_id,fill_id),
    FOREIGN KEY (order_id,broker_sequence) REFERENCES execution.broker_evidence
);

CREATE TABLE execution.terms_revision (
    order_id uuid NOT NULL REFERENCES execution.orders,
    revision bigint NOT NULL CHECK (revision>=0),
    broker_sequence bigint,
    quantity reference.exact_value NOT NULL CHECK (quantity>0),
    limit_price reference.exact_value NOT NULL CHECK (limit_price>0),
    PRIMARY KEY (order_id,revision),
    FOREIGN KEY (order_id,broker_sequence) REFERENCES execution.broker_evidence,
    CHECK ((revision=0) = (broker_sequence IS NULL))
);

CREATE TABLE execution.reconciliation (
    id uuid PRIMARY KEY,
    command uuid NOT NULL REFERENCES execution.command,
    attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    result text NOT NULL CHECK (result IN ('observed','inconclusive','limit'))
);
CREATE INDEX execution_reconciliation_command ON execution.reconciliation (command,attempted_at);

CREATE TABLE execution.report_recovery (
    order_id uuid NOT NULL REFERENCES execution.orders,
    frontier bigint NOT NULL CHECK (frontier>=0),
    attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempt smallint NOT NULL CHECK (attempt BETWEEN 1 AND 3),
    PRIMARY KEY (order_id,frontier,attempt)
);

CREATE TABLE execution.unattributed_report (
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    broker_order uuid NOT NULL,
    sequence bigint NOT NULL CHECK (sequence BETWEEN 1 AND 128),
    payload jsonb NOT NULL CHECK (octet_length(payload::text) <= 4096),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (account,broker_order,sequence),
    FOREIGN KEY (tenant,account) REFERENCES execution.account
);

CREATE TABLE execution.audit (
    id uuid PRIMARY KEY,
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    kind text NOT NULL CHECK (length(kind) BETWEEN 1 AND 80),
    evidence jsonb CHECK (octet_length(evidence::text) <= 4096),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant,account) REFERENCES execution.account
);

CREATE TABLE execution.outbox (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES execution.orders,
    sequence bigint NOT NULL CHECK (sequence>0),
    version smallint NOT NULL CHECK (version>0),
    kind text NOT NULL,
    authority text NOT NULL CHECK (authority IN ('parity','synthetic_broker')),
    command uuid REFERENCES execution.command,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload jsonb NOT NULL,
    UNIQUE (order_id,sequence)
);

CREATE TABLE execution.outbox_delivery (
    event uuid PRIMARY KEY REFERENCES execution.outbox,
    claim uuid,
    claimed_until timestamptz,
    delivered_at timestamptz,
    CHECK ((claim IS NULL) = (claimed_until IS NULL))
);

CREATE INDEX execution_outbox_undelivered ON execution.outbox_delivery (event)
    WHERE delivered_at IS NULL;

GRANT USAGE ON SCHEMA execution TO parity_execution;
GRANT SELECT ON ALL TABLES IN SCHEMA execution TO parity_execution;
GRANT INSERT ON execution.orders,execution.command,execution.dispatch_attempt,
    execution.external_order,execution.broker_evidence,execution.fill,execution.terms_revision,
    execution.reconciliation,execution.report_recovery,execution.unattributed_report,
    execution.audit,execution.outbox,execution.outbox_delivery TO parity_execution;
GRANT UPDATE (sequence,projection) ON execution.orders TO parity_execution;
GRANT UPDATE (state,disposition) ON execution.command TO parity_execution;
GRANT UPDATE (claim,claimed_until,delivered_at) ON execution.outbox_delivery TO parity_execution;
GRANT UPDATE (enabled,generation) ON execution.account TO parity_execution;
