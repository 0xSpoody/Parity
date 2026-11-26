-- Phase 1E uses the same permanent instrument, issuer, scheme and ISIN identities.
CREATE TABLE instrument.scheme_profile (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    scheme_id uuid NOT NULL REFERENCES instrument.fund_scheme,
    name text NOT NULL CHECK (btrim(name) <> ''),
    vehicle text NOT NULL CHECK (vehicle IN ('etf','mutual_fund')),
    structure text NOT NULL CHECK (structure IN ('open','closed','interval','unknown')),
    category reference.code NOT NULL,
    term_date date CHECK (isfinite(term_date)),
    benchmark_id uuid REFERENCES instrument.benchmark,
    benchmark_role text CHECK (benchmark_role IN ('tracks','compares')),
    successor_scheme_id uuid REFERENCES instrument.fund_scheme,
    scheme_status text CHECK (scheme_status IN ('active','discontinued','merged','unknown')),
    CHECK ((benchmark_id IS NULL) = (benchmark_role IS NULL)),
    CHECK (successor_scheme_id <> scheme_id),
    CHECK ((successor_scheme_id IS NOT NULL) = (scheme_status IS NOT DISTINCT FROM 'merged')),
    CHECK (term_date IS NULL OR structure IN ('closed','unknown')),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    EXCLUDE USING gist (scheme_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

ALTER TABLE instrument.issued_security ADD UNIQUE (instrument_id,kind);

-- A scheme publication code can describe two classes. Its role is part of the key.
CREATE TABLE instrument.fund_external_code (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    authority_id uuid NOT NULL REFERENCES source.provider,
    external_code reference.code NOT NULL,
    variant text NOT NULL CHECK (variant IN ('growth','payout','reinvestment','other')),
    instrument_id uuid NOT NULL,
    kind text GENERATED ALWAYS AS ('fund_unit') STORED,
    FOREIGN KEY (instrument_id,kind) REFERENCES instrument.issued_security (instrument_id,kind),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    EXCLUDE USING gist (external_code WITH =, authority_id WITH =, variant WITH =,
        effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.debt_terms (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL,
    kind text GENERATED ALWAYS AS ('fixed_income') STORED,
    FOREIGN KEY (instrument_id,kind) REFERENCES instrument.issued_security (instrument_id,kind),
    issue_date date CHECK (isfinite(issue_date)),
    maturity_date date CHECK (isfinite(maturity_date)),
    maturity_kind text NOT NULL CHECK (maturity_kind IN ('dated','perpetual','unknown')),
    face_value reference.exact_value CHECK (face_value > 0),
    coupon_kind text NOT NULL CHECK (coupon_kind IN ('fixed','floating','zero','structured','unknown')),
    fixed_coupon_rate reference.exact_value CHECK (fixed_coupon_rate > 0),
    floating_reference reference.code,
    coupon_description text CHECK (btrim(coupon_description) <> ''),
    coupon_frequency reference.code,
    redemption_kind text CHECK (redemption_kind IN ('fixed_principal','gold_linked','other')),
    secured boolean,
    seniority reference.code,
    callable boolean,
    puttable boolean,
    CHECK ((maturity_kind = 'dated') = (maturity_date IS NOT NULL)),
    CHECK (maturity_date > issue_date),
    CHECK ((coupon_kind = 'fixed') = (fixed_coupon_rate IS NOT NULL)),
    CHECK (coupon_kind = 'floating' OR floating_reference IS NULL),
    CHECK (coupon_kind <> 'zero' OR coupon_frequency IS NULL),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    EXCLUDE USING gist (instrument_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

-- Listing activity remains in instrument.lifecycle. A default is a payment fact.
CREATE TABLE instrument.debt_status (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL,
    kind text GENERATED ALWAYS AS ('fixed_income') STORED,
    FOREIGN KEY (instrument_id,kind) REFERENCES instrument.issued_security (instrument_id,kind),
    obligation text NOT NULL CHECK (obligation IN ('contract','principal','coupon')),
    status text NOT NULL,
    CHECK (CASE obligation
        WHEN 'contract' THEN status IN ('outstanding','matured','unknown')
        ELSE status IN ('outstanding','paid','default','unknown') END),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    EXCLUDE USING gist (instrument_id WITH =, obligation WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE instrument.preference_terms (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id uuid NOT NULL REFERENCES instrument.equity_detail,
    redeemable boolean,
    convertible boolean,
    redemption_date date CHECK (isfinite(redemption_date)),
    conversion_date date CHECK (isfinite(conversion_date)),
    CHECK (redemption_date IS NULL OR redeemable IS TRUE),
    CHECK (conversion_date IS NULL OR convertible IS TRUE),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL,
    EXCLUDE USING gist (instrument_id WITH =, effective_during WITH &&, recorded_during WITH &&)
);

CREATE FUNCTION instrument.check_preference_terms()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM instrument.equity_detail WHERE instrument_id=NEW.instrument_id AND share_form='preference') THEN
        RAISE EXCEPTION 'preference terms require preference equity' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER check_preference_terms BEFORE INSERT ON instrument.preference_terms
FOR EACH ROW EXECUTE FUNCTION instrument.check_preference_terms();

CREATE FUNCTION instrument.check_debt_terms_form()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE form text;
BEGIN
    SELECT debt_form INTO form FROM instrument.issued_security WHERE instrument_id=NEW.instrument_id;
    IF (form='sgb' AND NEW.redemption_kind IS DISTINCT FROM 'gold_linked')
        OR (form='tbill' AND (NEW.coupon_kind<>'zero' OR NEW.maturity_kind<>'dated')) THEN
        RAISE EXCEPTION 'debt terms conflict with the issued form' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER check_debt_terms_form BEFORE INSERT ON instrument.debt_terms
FOR EACH ROW EXECUTE FUNCTION instrument.check_debt_terms_form();

CREATE FUNCTION instrument.check_scheme_successor()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (
        WITH RECURSIVE chain (next_id,effective,recorded,path) AS (
            SELECT NEW.successor_scheme_id,NEW.effective_during::tstzrange,
                NEW.recorded_during::tstzrange,ARRAY[NEW.scheme_id]
            UNION ALL
            SELECT p.successor_scheme_id,c.effective * p.effective_during,
                c.recorded * p.recorded_during,c.path||c.next_id
            FROM chain c JOIN instrument.scheme_profile p ON p.scheme_id=c.next_id
            WHERE p.successor_scheme_id IS NOT NULL AND NOT c.next_id=ANY(c.path)
                AND c.effective && p.effective_during AND c.recorded && p.recorded_during
        )
        SELECT FROM chain WHERE next_id=NEW.scheme_id
    ) THEN
        RAISE EXCEPTION 'overlapping scheme successor cycle' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER check_scheme_successor AFTER INSERT ON instrument.scheme_profile
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.successor_scheme_id IS NOT NULL)
EXECUTE FUNCTION instrument.check_scheme_successor();

REVOKE EXECUTE ON FUNCTION instrument.check_preference_terms(), instrument.check_debt_terms_form(),
    instrument.check_scheme_successor() FROM PUBLIC;

-- Expose permanent bindings without granting writes or exposing the issuer registry.
CREATE FUNCTION instrument.lookup_investment_isins(keys text[])
RETURNS TABLE (isin text,instrument_id uuid)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT i.isin,i.instrument_id FROM instrument.isin_identity i WHERE i.isin=ANY(keys);
$$;
REVOKE ALL ON FUNCTION instrument.lookup_investment_isins(text[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.lookup_investment_isins(text[]) TO parity_ingest;

DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['scheme_profile','fund_external_code','debt_terms','debt_status','preference_terms'] LOOP
        EXECUTE format('ALTER TABLE instrument.%I
            ADD COLUMN publication_version bigint REFERENCES ops.publication_batch(publication_version) DEFERRABLE INITIALLY DEFERRED,
            ADD COLUMN closed_by_publication_version bigint REFERENCES ops.publication_batch(publication_version) DEFERRABLE INITIALLY DEFERRED', name);
        EXECUTE format('CREATE TRIGGER stamp_catalog_write BEFORE INSERT OR UPDATE OF recorded_during ON instrument.%I
            FOR EACH ROW EXECUTE FUNCTION ops.stamp_catalog_write(''history'')', name);
        EXECUTE format('GRANT SELECT ON instrument.%I TO parity_app,parity_ingest', name);
        EXECUTE format('GRANT INSERT, UPDATE (recorded_during) ON instrument.%I TO parity_ingest',name);
    END LOOP;
END
$$;

CREATE INDEX issued_security_fixed_income_issuer_idx ON instrument.issued_security (issuer_id,instrument_id)
    WHERE kind='fixed_income';
CREATE INDEX debt_terms_current_maturity_idx ON instrument.debt_terms (maturity_date,instrument_id)
    WHERE upper_inf(recorded_during) AND maturity_date IS NOT NULL;
