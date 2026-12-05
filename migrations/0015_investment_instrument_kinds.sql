-- Refuse new unsupported identities while giving installed databases time to
-- inventory existing identities before the integrated retirement migration.
ALTER TABLE instrument.instrument
    ADD CONSTRAINT investment_instrument_kind
    CHECK (kind IN ('equity', 'fixed_income', 'fund_unit', 'trust_unit', 'benchmark'))
    NOT VALID;
