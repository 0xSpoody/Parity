-- The earlier portfolio and artwork migrations grant access to some of these
-- relations. Run this migration after those original grants have been applied.
LOCK TABLE instrument.instrument, instrument.listing, instrument.contract_specification,
    instrument.listed_derivative_terms, instrument.derivative_contract,
    instrument.derivative_product, instrument.reference_asset, reference.measurement_unit
    IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT FROM instrument.instrument WHERE kind NOT IN
            ('equity','fixed_income','fund_unit','trust_unit','benchmark'))
        OR EXISTS (SELECT FROM instrument.derivative_contract)
        OR EXISTS (SELECT FROM instrument.contract_specification)
        OR EXISTS (SELECT FROM instrument.listed_derivative_terms)
        OR EXISTS (SELECT FROM instrument.derivative_product)
        OR EXISTS (SELECT FROM instrument.reference_asset)
        OR EXISTS (SELECT FROM reference.measurement_unit)
    THEN
        RAISE EXCEPTION 'retired catalogue facts exist; inventory and archive them before retirement';
    END IF;
END;
$$;

ALTER TABLE instrument.instrument
    VALIDATE CONSTRAINT investment_instrument_kind;
ALTER TABLE instrument.instrument
    DROP CONSTRAINT instrument_kind_check,
    DROP CONSTRAINT instrument_derivative_detail_fkey,
    DROP CONSTRAINT instrument_reference_detail_fkey,
    DROP COLUMN derivative_detail,
    DROP COLUMN reference_detail;
ALTER TABLE instrument.listing
    DROP CONSTRAINT listing_derivative_instrument_id_id_fkey,
    DROP COLUMN derivative_instrument_id;

DROP TRIGGER check_listed_derivative_terms ON instrument.listed_derivative_terms;
DROP TRIGGER check_derivative_product_underlying ON instrument.derivative_contract;
DROP FUNCTION instrument.check_listed_derivative_terms();
DROP FUNCTION instrument.check_derivative_product_underlying();
DROP TABLE instrument.listed_derivative_terms;
DROP TABLE instrument.contract_specification;
DROP TABLE instrument.derivative_contract;
DROP TABLE instrument.derivative_product;
DROP TABLE instrument.reference_asset;
DROP TABLE reference.measurement_unit;
