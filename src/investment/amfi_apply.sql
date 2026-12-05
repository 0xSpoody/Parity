WITH input AS (
    SELECT * FROM jsonb_to_recordset($1) AS j(line bigint,code text,amc text,scheme text,
        structure text,isin text,role text)
), eligible AS MATERIALIZED (
    SELECT DISTINCT j.line,j.code,j.role,u.instrument_id,
        CASE u.option_code WHEN 'idcw-payout' THEN 'payout'
            WHEN 'idcw-reinvestment' THEN 'reinvestment' ELSE u.option_code END AS variant
    FROM input j
    JOIN instrument.identifier_assignment a ON a.value=j.isin AND a.standard='isin'
      AND upper_inf(a.recorded_during) AND a.effective_during @> $3
    JOIN instrument.issued_security u ON u.instrument_id=a.instrument_id AND u.kind='fund_unit'
    JOIN instrument.fund_scheme s ON s.id=u.scheme_id
    JOIN instrument.issuer m ON m.id=s.manager_id AND lower(m.legal_name)=lower(j.amc)
    JOIN instrument.scheme_profile p ON p.scheme_id=s.id AND p.vehicle='mutual_fund'
      AND p.structure=j.structure AND lower(p.name)=lower(j.scheme)
      AND upper_inf(p.recorded_during) AND p.effective_during @> $3
    WHERE (j.role='primary' AND u.option_code IN ('growth','idcw-payout'))
       OR (j.role='payout' AND u.option_code='idcw-payout')
       OR (j.role='reinvestment' AND u.option_code='idcw-reinvestment')
), ambiguous AS (
    SELECT line,role FROM eligible GROUP BY line,role HAVING count(*)>1
), intended AS MATERIALIZED (
    SELECT code,variant,instrument_id,min(line) AS line FROM eligible
    GROUP BY code,variant,instrument_id
), conflicts AS (
    SELECT code FROM intended GROUP BY code,variant HAVING count(*)>1
    UNION ALL
    SELECT n.code FROM intended n JOIN instrument.fund_external_code f
        ON f.authority_id=$2 AND f.external_code=n.code AND f.variant=n.variant
        AND upper_inf(f.recorded_during) AND f.effective_during && tstzrange($3,NULL,'[)')
    WHERE f.instrument_id<>n.instrument_id
), additions AS (
    SELECT n.* FROM intended n
    WHERE NOT EXISTS(SELECT FROM ambiguous) AND NOT EXISTS(SELECT FROM conflicts)
      AND NOT EXISTS(SELECT FROM instrument.fund_external_code f
        WHERE f.authority_id=$2 AND f.external_code=n.code AND f.variant=n.variant
          AND upper_inf(f.recorded_during) AND f.effective_during && tstzrange($3,NULL,'[)')
          AND f.instrument_id=n.instrument_id)
), evidence AS (
    INSERT INTO source.evidence(artifact_id,locator,basis)
    SELECT DISTINCT $4,'csv:'||line,'observed' FROM additions RETURNING id,locator
), inserted AS (
    INSERT INTO instrument.fund_external_code(authority_id,external_code,variant,instrument_id,evidence_id,effective_during)
    SELECT $2,n.code,n.variant,n.instrument_id,e.id,tstzrange($3,NULL,'[)')
    FROM additions n JOIN evidence e ON e.locator='csv:'||n.line
    RETURNING 1
)
SELECT (SELECT count(*) FROM eligible), (SELECT count(*) FROM inserted),
    (SELECT count(*) FROM conflicts)+(SELECT count(*) FROM ambiguous),
    (SELECT count(DISTINCT instrument_id) FROM eligible)
