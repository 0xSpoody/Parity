-- Existing financial records keep their original identity and foreign keys.
CREATE VIEW instrument.active_investment WITH (security_invoker = true) AS
SELECT id,kind,display_name,evidence_id FROM instrument.instrument
WHERE kind IN ('equity','fund_unit','benchmark');

GRANT SELECT ON instrument.active_investment TO parity_app, parity_ingest;

CREATE FUNCTION instrument.reject_out_of_scope_issue()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.kind IN ('fixed_income','trust_unit') THEN
        RAISE EXCEPTION 'new instrument is outside the active investment scope' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reject_out_of_scope_issue BEFORE INSERT ON instrument.instrument
    FOR EACH ROW EXECUTE FUNCTION instrument.reject_out_of_scope_issue();

CREATE FUNCTION source.retired_investment_location(location text)
RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT location IN (
        'https://nsearchives.nseindia.com/content/equities/INVITS_L.csv',
        'https://nsearchives.nseindia.com/content/equities/REITS_L.csv',
        'https://nsearchives.nseindia.com/content/equities/DEBT.csv',
        'https://assets.upstox.com/market-quote/instruments/exchange/MTF.json.gz'
    );
$$;

UPDATE ops.catalog_acquisition_checkpoint c
SET generation = c.generation + 1, lease = NULL, lease_expires_at = NULL
FROM source.catalog_acquisition_policy a
WHERE c.dataset_id = a.dataset_id AND a.enabled AND source.retired_investment_location(a.location);

UPDATE source.catalog_acquisition_policy
SET enabled = false, generation = generation + 1
WHERE enabled AND source.retired_investment_location(location);

CREATE FUNCTION source.reject_retired_investment_acquisition()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.enabled AND source.retired_investment_location(NEW.location) THEN
        RAISE EXCEPTION 'retired investment acquisition endpoint' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reject_retired_investment_acquisition
    BEFORE INSERT OR UPDATE OF enabled, location ON source.catalog_acquisition_policy
    FOR EACH ROW EXECUTE FUNCTION source.reject_retired_investment_acquisition();
