WITH approved AS (
        SELECT instrument_id,issuer_id,variant,rendition_hash FROM artwork.review
        WHERE decision='approved' AND evidence->>'rights'='public_immutable'
    ),
    candidates AS (
        SELECT a.instrument_id AS target,0 AS priority,a.variant,a.rendition_hash
        FROM approved a WHERE a.instrument_id IS NOT NULL
        UNION ALL
        SELECT s.instrument_id,1,a.variant,a.rendition_hash
        FROM instrument.issued_security s
        LEFT JOIN instrument.fund_scheme f ON f.id=s.scheme_id
        JOIN approved a ON a.issuer_id=coalesce(f.manager_id,s.issuer_id)
    ),
    preferred AS (
        SELECT *,dense_rank() OVER (PARTITION BY target,variant ORDER BY priority) AS rank FROM candidates
    )
SELECT target,variant,count(DISTINCT rendition_hash),min(rendition_hash)
FROM preferred WHERE rank=1 GROUP BY target,variant LIMIT 250001
