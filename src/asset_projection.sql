WITH RECURSIVE
    lineage AS (
        SELECT id AS target,id AS subject,0 AS distance FROM instrument.instrument
        UNION ALL
        SELECT l.target,d.underlying_id,l.distance+1
        FROM lineage l JOIN instrument.derivative_contract d ON d.instrument_id=l.subject
        WHERE l.distance<2
    ),
    approved AS (
        SELECT instrument_id,issuer_id,variant,rendition_hash FROM artwork.review
        WHERE decision='approved' AND evidence->>'rights'='public_immutable'
    ),
    candidates AS (
        SELECT l.target,l.distance*2 AS priority,a.variant,a.rendition_hash
        FROM lineage l JOIN approved a ON a.instrument_id=l.subject
        UNION ALL
        SELECT l.target,l.distance*2+1,a.variant,a.rendition_hash
        FROM lineage l JOIN instrument.issued_security s ON s.instrument_id=l.subject
        LEFT JOIN instrument.fund_scheme f ON f.id=s.scheme_id
        JOIN approved a ON a.issuer_id=coalesce(f.manager_id,s.issuer_id)
    ),
    preferred AS (
        SELECT *,dense_rank() OVER (PARTITION BY target,variant ORDER BY priority) AS rank FROM candidates
    )
SELECT target,variant,count(DISTINCT rendition_hash),min(rendition_hash)
FROM preferred WHERE rank=1 GROUP BY target,variant LIMIT 250001
