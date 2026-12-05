ALTER TABLE execution.fill
    ADD CONSTRAINT fill_price_positive CHECK (price > 0);
ALTER TABLE execution.terms_revision
    ADD CONSTRAINT order_terms_positive_prices CHECK (limit_price > 0 AND trigger_price > 0);
ALTER TABLE execution.orders
    ADD CONSTRAINT order_investment_binding
    CHECK (binding->>'asset' IS NULL OR binding->>'asset' IN ('equity', 'etf'));
