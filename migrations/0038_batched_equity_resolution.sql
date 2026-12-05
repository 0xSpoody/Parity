CREATE TYPE instrument.equity_resolution_candidate AS (
    line bigint,
    isin text,
    issuer_key text,
    legal_name text,
    display_name text,
    share_form text,
    share_class reference.code,
    paid_status text,
    evidence uuid,
    issuer_evidence uuid,
    issuer_id uuid,
    instrument_id uuid
);

CREATE FUNCTION instrument.resolve_equity_batch(records jsonb, registry uuid, effective_at timestamptz)
RETURNS TABLE (line bigint, instrument_id uuid)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    publication ops.publication_head := ops.current_publication();
    managed boolean;
    run_artifact uuid;
    crosswalk uuid;
    isin_namespace uuid;
    candidates instrument.equity_resolution_candidate[];
    matched instrument.equity_resolution_candidate[];
BEGIN
    IF records IS NULL OR jsonb_array_length(records)>2000 THEN
        RAISE EXCEPTION 'Equity resolution batch exceeds its row bound' USING ERRCODE='22023';
    END IF;

    SELECT r.artifact_id,a.id IS NOT NULL,m.crosswalk_artifact_id
    INTO STRICT run_artifact,managed,crosswalk
    FROM ops.ingestion_run r
    LEFT JOIN ops.catalog_sync_attempt a ON a.run_id=r.id AND a.status='running'
    LEFT JOIN ops.equity_import_manifest m ON m.run_id=r.id
    WHERE r.id=publication.active_run_id;

    WITH input AS MATERIALIZED (
        SELECT * FROM jsonb_to_recordset(records) AS r(line bigint,isin text,issuer_key text,legal_name text,
            display_name text,share_form text,share_class reference.code,paid_status text,evidence uuid,issuer_evidence uuid)
    ), unique_isins AS (
        SELECT r.isin COLLATE "C" AS isin FROM input r GROUP BY r.isin COLLATE "C" HAVING count(*)=1
    ), validated AS MATERIALIZED (
        SELECT r.*,i.instrument_id,
            coalesce(isfinite(effective_at),false) AND registry_exists.present
            AND coalesce(octet_length(r.issuer_key) BETWEEN 1 AND 255 AND btrim(r.issuer_key)=r.issuer_key,false)
            AND u.isin IS NOT NULL AND e.id IS NOT NULL AND proof.id IS NOT NULL
            AND coalesce(instrument.is_valid_isin(r.isin),false)
            AND coalesce(r.share_form IN ('ordinary','preference'),false)
            AND coalesce(r.paid_status IN ('fully_paid','partly_paid','unknown'),false)
            AND nullif(btrim(r.display_name),'') IS NOT NULL AND nullif(btrim(r.legal_name),'') IS NOT NULL AS valid
        FROM input r
        CROSS JOIN (SELECT EXISTS (SELECT FROM instrument.issuer_registry WHERE id=registry) AS present) registry_exists
        LEFT JOIN unique_isins u ON u.isin=r.isin
        LEFT JOIN instrument.isin_identity i ON i.isin=r.isin
        LEFT JOIN source.evidence e ON e.id=r.evidence AND e.artifact_id=run_artifact
        LEFT JOIN source.evidence proof ON proof.id=r.issuer_evidence AND (NOT managed OR proof.artifact_id=crosswalk)
    ), eligible AS (
        -- Leave an entire issuer key to the ordered resolver if any of its rows
        -- needs the temporal, validation or quarantine path.
        SELECT r.issuer_key COLLATE "C" AS issuer_key
        FROM validated r
        GROUP BY r.issuer_key COLLATE "C"
        HAVING bool_and(r.valid AND r.instrument_id IS NULL)
    ), keys AS (
        SELECT DISTINCT r.issuer_key COLLATE "C" AS issuer_key FROM validated r WHERE r.valid
    ), issuers AS MATERIALIZED (
        SELECT k.issuer_key,instrument.issuer_at_key(registry,k.issuer_key,effective_at,publication.recorded_at) AS issuer_id
        FROM keys k
    ), new_issuers AS MATERIALIZED (
        SELECT k.issuer_key,coalesce(i.issuer_id,gen_random_uuid()) AS issuer_id
        FROM eligible k JOIN issuers i USING (issuer_key)
    ), unchanged AS (
        SELECT r.*,i.issuer_id FROM validated r
        JOIN issuers i ON i.issuer_key=r.issuer_key
        JOIN instrument.issued_security s ON s.instrument_id=r.instrument_id
        JOIN instrument.equity_detail q ON q.instrument_id=s.instrument_id AND q.share_form=r.share_form
            AND q.share_class IS NOT DISTINCT FROM r.share_class AND q.paid_status=r.paid_status
        LEFT JOIN instrument.security_issuer_corrections_at(effective_at,publication.recorded_at) c
            ON c.instrument_id=s.instrument_id
        WHERE r.valid AND i.issuer_id=coalesce(c.target,s.issuer_id)
          AND EXISTS (SELECT FROM instrument.identifier_assignment a
              WHERE a.instrument_id=r.instrument_id AND a.standard='isin' AND a.value=r.isin COLLATE "C"
                AND upper_inf(a.recorded_during) AND a.effective_during @> effective_at)
    )
    SELECT ARRAY(SELECT ROW(r.line,r.isin,r.issuer_key,r.legal_name,r.display_name,r.share_form,r.share_class,
        r.paid_status,r.evidence,r.issuer_evidence,i.issuer_id,gen_random_uuid())::instrument.equity_resolution_candidate
        FROM input r JOIN new_issuers i ON i.issuer_key=r.issuer_key),
        ARRAY(SELECT ROW(r.line,r.isin,r.issuer_key,r.legal_name,r.display_name,r.share_form,r.share_class,
        r.paid_status,r.evidence,r.issuer_evidence,r.issuer_id,r.instrument_id)::instrument.equity_resolution_candidate
        FROM unchanged r)
    INTO candidates,matched;

    IF cardinality(candidates)>0 THEN
        SELECT id INTO STRICT isin_namespace FROM instrument.identifier_namespace WHERE standard='isin';
        INSERT INTO instrument.issuer (id,entity_key,legal_name,evidence_id)
        SELECT DISTINCT ON (c.issuer_id) c.issuer_id,'entity-'||c.issuer_id,c.legal_name,c.issuer_evidence
        FROM unnest(candidates) c WHERE NOT EXISTS (SELECT FROM instrument.issuer i WHERE i.id=c.issuer_id)
        ORDER BY c.issuer_id,c.line;

        INSERT INTO instrument.issuer_identity (registry_id,value,issuer_id,evidence_id)
        SELECT DISTINCT ON (c.issuer_id) registry,c.issuer_key,c.issuer_id,c.issuer_evidence
        FROM unnest(candidates) c
        WHERE NOT EXISTS (SELECT FROM instrument.issuer_identity i WHERE i.registry_id=registry AND i.value=c.issuer_key)
        ORDER BY c.issuer_id,c.line;

        INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
        SELECT c.instrument_id,'equity',CASE WHEN managed THEN c.legal_name ELSE c.display_name END,
            CASE WHEN managed THEN c.issuer_evidence ELSE c.evidence END
        FROM unnest(candidates) c;

        INSERT INTO instrument.issued_security (instrument_id,kind,issuer_id,issue_key,evidence_id)
        SELECT c.instrument_id,'equity',c.issuer_id,'issue-'||c.instrument_id,c.evidence FROM unnest(candidates) c;

        INSERT INTO instrument.equity_detail (instrument_id,share_form,share_class,paid_status,evidence_id)
        SELECT c.instrument_id,c.share_form,c.share_class,c.paid_status,c.evidence FROM unnest(candidates) c;

        INSERT INTO instrument.identifier_assignment (namespace_id,scope_kind,target_kind,value,instrument_id,
            effective_during,evidence_id)
        SELECT isin_namespace,'global','security',c.isin,c.instrument_id,tstzrange(effective_at,NULL,'[)'),c.evidence
        FROM unnest(candidates) c;

        RETURN QUERY SELECT c.line,c.instrument_id FROM unnest(candidates) c;
    END IF;

    RETURN QUERY SELECT c.line,c.instrument_id FROM unnest(matched) c;
    RETURN QUERY
        SELECT r.line, resolved.instrument_id
        FROM (SELECT * FROM jsonb_to_recordset(records) AS input(line bigint,isin text,issuer_key text,
            legal_name text,display_name text,share_form text,share_class reference.code,paid_status text,
            evidence uuid,issuer_evidence uuid)
            WHERE NOT EXISTS (SELECT FROM unnest(candidates || matched) c WHERE c.isin=input.isin COLLATE "C")
            ORDER BY input.line) r
        CROSS JOIN LATERAL instrument.resolve_equity(r.isin,registry,r.issuer_key,r.legal_name,r.display_name,
            r.share_form,r.share_class,r.paid_status,effective_at,r.evidence,r.issuer_evidence) resolved;
END;
$$;

REVOKE ALL ON FUNCTION instrument.resolve_equity_batch(jsonb,uuid,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION instrument.resolve_equity_batch(jsonb,uuid,timestamptz) TO parity_ingest;
