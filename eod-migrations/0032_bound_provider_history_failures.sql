-- Permanent empty or unavailable windows must become reviewable. Keep the
-- provider outcome and its attempted edition so a repair cannot erase evidence.
CREATE FUNCTION history_slice.bound_provider_history_failures() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF NEW.status='retry' AND (
        (NEW.outcome IN ('empty','unavailable','access') AND NEW.attempt>=3)
        OR (NEW.outcome IN ('transport','interrupted') AND NEW.attempt>=6)
    ) THEN
        NEW.status := 'quarantined';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION history_slice.bound_provider_history_failures() FROM PUBLIC;
CREATE TRIGGER bound_provider_history_failures BEFORE UPDATE OF status
ON history_slice.provider_history_window FOR EACH ROW
EXECUTE FUNCTION history_slice.bound_provider_history_failures();
