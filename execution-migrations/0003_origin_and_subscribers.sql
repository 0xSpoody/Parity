CREATE TABLE execution.mutation_origin (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    system_identifier bigint NOT NULL,
    database_oid oid NOT NULL
);

-- Installation never authorizes mutations. A new isolated fixture binds its
-- origin at bootstrap. A logical restore inherits the original binding, if
-- present. The application role can check the binding but cannot create it.
CREATE FUNCTION execution.mutations_allowed() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog
AS $$
    SELECT EXISTS (
        SELECT FROM execution.mutation_origin o
        JOIN pg_catalog.pg_database d ON d.oid=o.database_oid
        JOIN pg_catalog.pg_control_system() s ON s.system_identifier=o.system_identifier
        WHERE d.datname=pg_catalog.current_database()
    )
$$;
REVOKE ALL ON FUNCTION execution.mutations_allowed() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION execution.mutations_allowed() TO parity_execution;

CREATE TABLE execution.subscriber (
    id uuid PRIMARY KEY,
    tenant uuid NOT NULL,
    account uuid NOT NULL,
    principal uuid NOT NULL,
    FOREIGN KEY (tenant,account) REFERENCES execution.account
);

CREATE TABLE execution.subscriber_cursor (
    subscriber uuid NOT NULL REFERENCES execution.subscriber,
    order_id uuid NOT NULL REFERENCES execution.orders,
    acknowledged bigint NOT NULL DEFAULT 0 CHECK (acknowledged>=0),
    claim uuid,
    claimed_until timestamptz,
    PRIMARY KEY (subscriber,order_id),
    CHECK ((claim IS NULL)=(claimed_until IS NULL))
);

CREATE INDEX execution_orders_account ON execution.orders (tenant,account,id);
GRANT SELECT ON execution.subscriber,execution.subscriber_cursor TO parity_execution;
GRANT INSERT ON execution.subscriber_cursor TO parity_execution;
GRANT UPDATE (acknowledged,claim,claimed_until) ON execution.subscriber_cursor TO parity_execution;
