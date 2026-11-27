ALTER TABLE execution.terms_revision
    ALTER COLUMN limit_price DROP NOT NULL,
    DROP CONSTRAINT terms_revision_limit_price_check,
    ADD COLUMN trigger_price reference.exact_value,
    ADD COLUMN order_type text NOT NULL DEFAULT 'limit',
    ADD CONSTRAINT execution_order_price_shape CHECK (
        (order_type='market' AND limit_price IS NULL AND trigger_price IS NULL)
        OR (order_type='limit' AND limit_price IS NOT NULL AND trigger_price IS NULL)
        OR (order_type='stop_limit' AND limit_price IS NOT NULL AND trigger_price IS NOT NULL)
        OR (order_type='stop_market' AND limit_price IS NULL AND trigger_price IS NOT NULL)
    );

-- The adapter validates signed-price eligibility and price increments
-- against the pinned binding before accepting either kind of fact.
ALTER TABLE execution.fill DROP CONSTRAINT fill_price_check;

ALTER TABLE execution.account ADD COLUMN cancellations_enabled boolean NOT NULL DEFAULT true;
GRANT UPDATE (cancellations_enabled) ON execution.account TO parity_execution;

CREATE INDEX execution_command_account_open ON execution.command (account,accepted_at,id)
    WHERE state IN ('accepted','armed','unknown','escalated');
