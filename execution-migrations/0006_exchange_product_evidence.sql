-- Order intake independently verifies paid-up equity or an effective ETF classification.
GRANT SELECT (instrument_id,paid_status) ON instrument.equity_detail TO parity_execution;
GRANT SELECT (instrument_id,scheme_id) ON instrument.issued_security TO parity_execution;
GRANT SELECT (scheme_id,vehicle,recorded_during,effective_during) ON instrument.scheme_profile TO parity_execution;
