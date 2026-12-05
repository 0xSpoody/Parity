ALTER TABLE portfolio.position
    DROP CONSTRAINT position_product_check,
    ADD CONSTRAINT position_product_check CHECK (product BETWEEN 0 AND 3),
    ADD CONSTRAINT position_investment_asset
    CHECK (payload->'terms'->>'asset' IN ('equity', 'fund_nav', 'bond', 'trust'));
ALTER TABLE portfolio.reconciliation
    DROP CONSTRAINT reconciliation_product_check,
    ADD CONSTRAINT reconciliation_product_check CHECK (product BETWEEN 0 AND 3);
ALTER TABLE portfolio.event
    ADD CONSTRAINT event_investment_asset CHECK (
        NOT jsonb_path_exists(payload, '$.action.*.fact.*.terms.asset ?
            (@ != "equity" && @ != "fund_nav" && @ != "bond" && @ != "trust")')
    ),
    ADD CONSTRAINT event_investment_kind CHECK (
        NOT jsonb_path_exists(payload, '$.action.*.fact.variation')
    );
