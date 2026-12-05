/// Bind namespace UUID, segment UUID, identifier value, effective instant and recorded instant.
pub const IDENTIFIER_AT: &str = "
SELECT instrument_id, listing_id
FROM instrument.identifier_assignment
WHERE namespace_id=$1 AND scope_key=$2 AND value=$3
    AND effective_during @> $4::timestamptz AND recorded_during @> $5::timestamptz";

/// Bind benchmark UUID, effective instant and recorded instant.
pub const CONSTITUENTS_AT: &str = "
SELECT member_id,weight
FROM instrument.index_constituent
WHERE benchmark_id=$1 AND effective_during @> $2::timestamptz AND recorded_during @> $3::timestamptz
ORDER BY member_id";
