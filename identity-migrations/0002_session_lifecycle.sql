-- Runtime uses an explicit bounded maintenance function. It cannot erase live replay markers.
CREATE FUNCTION identity.prune_ephemeral(batch_size integer) RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    removed integer;
    total integer := 0;
BEGIN
    IF batch_size IS NULL OR batch_size NOT BETWEEN 1 AND 500 THEN
        RAISE EXCEPTION 'invalid maintenance batch';
    END IF;
    DELETE FROM identity.challenge
        WHERE token IN (SELECT token FROM identity.challenge WHERE expires_at <= statement_timestamp()
            ORDER BY expires_at LIMIT batch_size FOR UPDATE SKIP LOCKED);
    GET DIAGNOSTICS total = ROW_COUNT;
    DELETE FROM identity.email_outbox
        WHERE id IN (SELECT id FROM identity.email_outbox WHERE expires_at <= statement_timestamp()
            ORDER BY expires_at LIMIT batch_size FOR UPDATE SKIP LOCKED);
    GET DIAGNOSTICS removed = ROW_COUNT;
    total := total + removed;
    DELETE FROM identity.session
        WHERE id IN (SELECT id FROM identity.session WHERE absolute_expiry <= statement_timestamp()
            ORDER BY absolute_expiry LIMIT batch_size FOR UPDATE SKIP LOCKED);
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN total + removed;
END
$$;
REVOKE ALL ON FUNCTION identity.prune_ephemeral(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION identity.prune_ephemeral(integer) TO parity_identity;

-- Refresh history is append/rotate-only until its owning family expires.
REVOKE DELETE ON identity.refresh FROM parity_identity;

CREATE FUNCTION identity.lock_financial_principal(owner_id uuid) RETURNS uuid
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT principal_id FROM identity.financial_principal WHERE user_id=owner_id FOR SHARE
$$;
REVOKE ALL ON FUNCTION identity.lock_financial_principal(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION identity.lock_financial_principal(uuid) TO parity_identity;
