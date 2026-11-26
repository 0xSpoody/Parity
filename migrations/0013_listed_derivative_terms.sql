-- Factors are exact and relative to a registry-defined dimension basis.
CREATE TABLE reference.measurement_unit (
    code reference.code PRIMARY KEY,
    dimension reference.code NOT NULL,
    scale_to_basis reference.exact_value NOT NULL CHECK (scale_to_basis > 0),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    UNIQUE (code,dimension)
);
CREATE TRIGGER stamp_catalog_write BEFORE INSERT ON reference.measurement_unit
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

CREATE TABLE instrument.derivative_product (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    segment_id uuid NOT NULL REFERENCES reference.segment,
    product_key reference.code NOT NULL,
    economic_underlying_id uuid NOT NULL,
    economic_kind text NOT NULL CHECK (economic_kind IN ('commodity','currency_pair','benchmark','fixed_income')),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (economic_underlying_id,economic_kind) REFERENCES instrument.instrument (id,kind),
    UNIQUE (segment_id,product_key),
    UNIQUE (id,segment_id)
);
CREATE TRIGGER stamp_catalog_write BEFORE INSERT ON instrument.derivative_product
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write();

ALTER TABLE instrument.derivative_contract ADD COLUMN product_id uuid,
    ADD FOREIGN KEY (product_id,segment_id) REFERENCES instrument.derivative_product (id,segment_id);
CREATE INDEX derivative_contract_product_idx ON instrument.derivative_contract (product_id,original_expiry_date)
    WHERE product_id IS NOT NULL;

CREATE FUNCTION instrument.check_derivative_product_underlying()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM instrument.derivative_product p
        WHERE p.id=NEW.product_id AND p.segment_id=NEW.segment_id
        AND (p.economic_underlying_id=NEW.underlying_id OR (
            NEW.kind='option' AND NEW.underlying_kind='future' AND EXISTS (
                SELECT FROM instrument.derivative_contract f JOIN instrument.derivative_product fp ON fp.id=f.product_id
                WHERE f.instrument_id=NEW.underlying_id AND f.segment_id=NEW.segment_id
                AND fp.economic_underlying_id=p.economic_underlying_id
                AND f.original_expiry_date>=NEW.original_expiry_date
            )
        ))
    ) THEN
        RAISE EXCEPTION 'derivative underlying conflicts with the listed product' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER check_derivative_product_underlying BEFORE INSERT ON instrument.derivative_contract
FOR EACH ROW WHEN (NEW.product_id IS NOT NULL) EXECUTE FUNCTION instrument.check_derivative_product_underlying();
REVOKE EXECUTE ON FUNCTION instrument.check_derivative_product_underlying() FROM PUBLIC;

CREATE TABLE instrument.listed_derivative_terms (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    contract_id uuid NOT NULL REFERENCES instrument.derivative_contract,
    denomination_currency_id uuid NOT NULL REFERENCES reference.currency,
    quotation_kind text NOT NULL CHECK (quotation_kind IN ('currency_per_unit','index_points','percent_of_par')),
    dimension reference.code NOT NULL,
    trading_unit reference.code NOT NULL,
    trading_quantity reference.exact_value NOT NULL CHECK (trading_quantity > 0),
    quotation_unit reference.code NOT NULL,
    quotation_quantity reference.exact_value NOT NULL CHECK (quotation_quantity > 0),
    delivery_unit reference.code,
    delivery_quantity reference.exact_value CHECK (delivery_quantity > 0),
    delivery_grade reference.code,
    delivery_location reference.code,
    quality_ref text CHECK (btrim(quality_ref) <> ''),
    delivery_from date CHECK (isfinite(delivery_from)),
    delivery_through date CHECK (isfinite(delivery_through)),
    tender_from date CHECK (isfinite(tender_from)),
    tender_through date CHECK (isfinite(tender_through)),
    settlement_ref text CHECK (btrim(settlement_ref) <> ''),
    exercise_outcome text CHECK (exercise_outcome IN ('cash','deliverable','future_position')),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    closed_by_publication_version bigint REFERENCES ops.publication_batch (publication_version) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (trading_unit,dimension) REFERENCES reference.measurement_unit (code,dimension),
    FOREIGN KEY (quotation_unit,dimension) REFERENCES reference.measurement_unit (code,dimension),
    FOREIGN KEY (delivery_unit,dimension) REFERENCES reference.measurement_unit (code,dimension),
    CHECK ((delivery_unit IS NULL) = (delivery_quantity IS NULL)),
    CHECK ((delivery_from IS NULL) = (delivery_through IS NULL) AND delivery_from <= delivery_through),
    CHECK ((tender_from IS NULL) = (tender_through IS NULL) AND tender_from <= tender_through),
    CHECK (CASE quotation_kind WHEN 'index_points' THEN dimension='index_point'
           WHEN 'percent_of_par' THEN dimension='currency_unit' ELSE dimension<>'index_point' END),
    EXCLUDE USING gist (contract_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);
CREATE TRIGGER stamp_catalog_write BEFORE INSERT OR UPDATE OF recorded_during ON instrument.listed_derivative_terms
    FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write('history');

CREATE FUNCTION instrument.check_listed_derivative_terms()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM instrument.derivative_contract d
        JOIN instrument.derivative_product p ON p.id=d.product_id
        JOIN instrument.contract_specification s ON s.contract_id=d.instrument_id
          AND upper_inf(s.recorded_during) AND s.effective_during @> lower(NEW.effective_during)
        LEFT JOIN instrument.reference_asset asset ON asset.instrument_id=p.economic_underlying_id
        LEFT JOIN reference.measurement_unit basis ON basis.code=asset.commodity_unit
        WHERE d.instrument_id=NEW.contract_id
          AND (NEW.exercise_outcome IS NULL OR d.kind='option')
          AND (NEW.exercise_outcome IS DISTINCT FROM 'future_position' OR d.underlying_kind='future')
          AND (NEW.quotation_kind<>'percent_of_par' OR p.economic_kind IN ('fixed_income','benchmark'))
          AND (p.economic_kind<>'currency_pair' OR
                NEW.dimension='currency_unit' AND NEW.denomination_currency_id=asset.base_currency_id)
          AND (basis.dimension IS NULL OR basis.dimension=NEW.dimension)
          AND (s.settlement_method='physical' OR num_nonnulls(NEW.delivery_unit,NEW.delivery_grade,
                NEW.delivery_location,NEW.quality_ref,NEW.delivery_from,NEW.tender_from)=0)
          AND (NEW.exercise_outcome IS NULL OR CASE NEW.exercise_outcome
                WHEN 'cash' THEN s.settlement_method='cash'
                WHEN 'deliverable' THEN s.settlement_method='physical'
                ELSE s.settlement_method='other' END)
    ) THEN
        RAISE EXCEPTION 'listed terms conflict with the derivative identity' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER check_listed_derivative_terms BEFORE INSERT ON instrument.listed_derivative_terms
FOR EACH ROW EXECUTE FUNCTION instrument.check_listed_derivative_terms();
REVOKE EXECUTE ON FUNCTION instrument.check_listed_derivative_terms() FROM PUBLIC;

GRANT SELECT ON reference.measurement_unit,instrument.derivative_product,instrument.listed_derivative_terms
TO parity_ingest,parity_app;
GRANT INSERT,UPDATE (recorded_during) ON instrument.listed_derivative_terms TO parity_ingest;
