-- Validate against the reference generation used to resolve this slice. A
-- shared lock keeps the asserted generation current through the receipt commit.
CREATE FUNCTION history_slice.fence_projection_reference(expected_version bigint)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE current_version bigint;
BEGIN
    SELECT version INTO STRICT current_version FROM ops.publication_head
    WHERE singleton FOR SHARE;
    IF current_version IS DISTINCT FROM expected_version THEN
        RAISE EXCEPTION 'Chart reference generation changed during projection' USING ERRCODE='40001';
    END IF;
END $$;

REVOKE ALL ON FUNCTION history_slice.fence_projection_reference(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION history_slice.fence_projection_reference(bigint) TO parity_dev_data;
