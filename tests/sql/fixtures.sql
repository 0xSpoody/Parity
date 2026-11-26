INSERT INTO source.artifact (id, dataset_id, format_version, sha256, source_revision, storage_uri,
    byte_size, source_published_at, captured_at)
VALUES (md5('artifact')::uuid, md5('contracts')::uuid, 'v1', decode(repeat('ab', 32), 'hex'),
    '2024-01-02', 'fixture://contracts', 512, '2024-01-02 08:00+00', '2024-01-02 08:01+00');

INSERT INTO source.evidence (id, artifact_id, locator, basis, method_ref)
VALUES
    (md5('observed')::uuid, md5('artifact')::uuid, 'row:1', 'observed', NULL),
    (md5('derived')::uuid, md5('artifact')::uuid, 'row:1', 'derived', 'parse-v1');

INSERT INTO instrument.issuer (id, entity_key, legal_name, evidence_id)
VALUES (md5('issuer-a')::uuid, 'entity-a', 'Synthetic Holdings', md5('observed')::uuid),
       (md5('issuer-b')::uuid, 'entity-b', 'Synthetic Holdings', md5('observed')::uuid);

INSERT INTO instrument.fund_scheme (id, manager_id, scheme_key, name, evidence_id)
VALUES (md5('scheme-a')::uuid, md5('issuer-a')::uuid, 'scheme-a', 'Synthetic Fund', md5('observed')::uuid);

INSERT INTO instrument.instrument (id, kind, display_name, evidence_id)
SELECT md5(key)::uuid, kind, key, md5('observed')::uuid FROM (VALUES
    ('equity-a', 'equity'), ('equity-b', 'equity'), ('index-a', 'benchmark'), ('fx-pair', 'currency_pair'),
    ('commodity-a', 'commodity'), ('trust-a', 'trust_unit'), ('debt-a', 'fixed_income'),
    ('future-jan', 'future'), ('future-feb', 'future'), ('option-feb', 'option'), ('commodity-future', 'future'),
    ('commodity-option', 'option'), ('fund-direct', 'fund_unit'), ('fund-regular', 'fund_unit'),
    ('fund-payout', 'fund_unit'), ('fund-reinvest', 'fund_unit')
) AS assets(key, kind);

INSERT INTO instrument.issued_security (instrument_id, kind, issuer_id, issue_key, evidence_id)
VALUES (md5('equity-a')::uuid, 'equity', md5('issuer-a')::uuid, 'common', md5('observed')::uuid),
       (md5('equity-b')::uuid, 'equity', md5('issuer-b')::uuid, 'common', md5('observed')::uuid);

INSERT INTO instrument.issued_security (instrument_id, kind, issuer_id, issue_key, trust_kind, evidence_id)
VALUES (md5('trust-a')::uuid, 'trust_unit', md5('issuer-b')::uuid, 'trust', 'real-estate', md5('observed')::uuid);

INSERT INTO instrument.issued_security (instrument_id, kind, issuer_id, issue_key, debt_form, maturity_date,
    coupon_kind, fixed_coupon_rate, denomination_currency_id, evidence_id)
VALUES (md5('debt-a')::uuid, 'fixed_income', md5('issuer-b')::uuid, 'debt', 'bond', '2040-01-01',
    'fixed', 0.04375, md5('cur-b')::uuid, md5('observed')::uuid);

INSERT INTO instrument.issued_security (instrument_id, kind, issuer_id, issue_key, scheme_id, plan_code,
    option_code, unit_class_code, evidence_id)
SELECT md5(key)::uuid, 'fund_unit', md5('issuer-a')::uuid, key, md5('scheme-a')::uuid,
    plan, fund_option, unit_class, md5('observed')::uuid FROM (VALUES
    ('fund-direct', 'direct', 'growth', 'base'),
    ('fund-regular', 'regular', 'growth', 'base'),
    ('fund-payout', 'direct', 'distribution', 'payout'),
    ('fund-reinvest', 'direct', 'distribution', 'reinvest')
) AS fund(key, plan, fund_option, unit_class);

INSERT INTO instrument.benchmark (instrument_id, administrator_id, benchmark_key, evidence_id)
VALUES (md5('index-a')::uuid, md5('issuer-b')::uuid, 'benchmark-a', md5('observed')::uuid);

INSERT INTO instrument.reference_asset (instrument_id, kind, base_currency_id, quote_currency_id, evidence_id)
VALUES (md5('fx-pair')::uuid, 'currency_pair', md5('cur-a')::uuid, md5('cur-b')::uuid, md5('observed')::uuid);

INSERT INTO instrument.reference_asset (instrument_id, kind, commodity_code, commodity_unit, evidence_id)
VALUES (md5('commodity-a')::uuid, 'commodity', 'synthetic-grade-a', 'kg', md5('observed')::uuid);

INSERT INTO instrument.listing (id, instrument_id, instrument_kind, segment_id, evidence_id)
SELECT md5(listing)::uuid, md5(asset)::uuid, kind, md5(segment)::uuid, md5('observed')::uuid FROM (VALUES
    ('listing-a', 'equity-a', 'equity', 'a-cash'), ('listing-b', 'equity-a', 'equity', 'b-cash'),
    ('listing-equity-b', 'equity-b', 'equity', 'a-cash'),
    ('listing-jan', 'future-jan', 'future', 'a-fo'), ('listing-feb', 'future-feb', 'future', 'a-fo'),
    ('listing-option', 'option-feb', 'option', 'a-fo'),
    ('listing-commodity-future', 'commodity-future', 'future', 'a-fo'),
    ('listing-commodity-option', 'commodity-option', 'option', 'a-fo')
) AS listings(listing, asset, kind, segment);

INSERT INTO instrument.derivative_contract (instrument_id, kind, listing_id, segment_id, underlying_id,
    underlying_kind, original_expiry_date, option_right, original_strike, evidence_id)
SELECT md5(contract)::uuid, kind, md5(listing)::uuid, md5('a-fo')::uuid, md5(underlying)::uuid,
    underlying_kind, expiry::date, option_right, strike, md5('observed')::uuid FROM (VALUES
    ('future-jan', 'future', 'listing-jan', 'index-a', 'benchmark', '2024-01-31', NULL, NULL),
    ('future-feb', 'future', 'listing-feb', 'index-a', 'benchmark', '2024-02-29', NULL, NULL),
    ('option-feb', 'option', 'listing-option', 'index-a', 'benchmark', '2024-02-29', 'call', 1250.125),
    ('commodity-future', 'future', 'listing-commodity-future', 'commodity-a', 'commodity', '2024-03-15', NULL, NULL),
    ('commodity-option', 'option', 'listing-commodity-option', 'commodity-future', 'future', '2024-03-01', 'put', -2.50)
) AS contracts(contract, kind, listing, underlying, underlying_kind, expiry, option_right, strike);

INSERT INTO instrument.listing_terms (listing_id, quote_currency_id, price_scale, quantity_scale, price_tick,
    quantity_step, evidence_id, effective_during)
VALUES
    (md5('listing-a')::uuid, md5('cur-a')::uuid, 2, 0, 0.05, 1, md5('observed')::uuid, '[2024-01-01 00:00+00,)'),
    (md5('listing-b')::uuid, md5('cur-b')::uuid, 4, 3, 0.0005, 0.001, md5('observed')::uuid, '[2024-01-01 00:00+00,)');

INSERT INTO instrument.contract_specification (contract_id, kind, expiry_date, strike, exercise_style, lot_size,
    multiplier, settlement_method, settlement_currency_id, evidence_id, effective_during)
VALUES
    (md5('future-jan')::uuid, 'future', '2024-01-31', NULL, NULL, 25, 1, 'cash', md5('cur-a')::uuid,
        md5('observed')::uuid, '[2024-01-01 00:00+00,)'),
    (md5('option-feb')::uuid, 'option', '2024-02-29', 1250.125, 'european', 25, 1, 'cash', md5('cur-a')::uuid,
        md5('observed')::uuid, '[2024-01-01 00:00+00,)');

INSERT INTO instrument.identifier_assignment (id, namespace_id, scope_kind, target_kind, scope_venue_id,
    scope_segment_id, value, instrument_id, listing_id, listing_segment_id, is_primary, evidence_id, effective_during)
SELECT md5(key)::uuid, md5(namespace)::uuid, scope, 'listing', md5(venue)::uuid, md5(scope_segment)::uuid,
    value, md5(asset)::uuid, md5(listing)::uuid, md5(listing_segment)::uuid, is_primary, md5('observed')::uuid, valid::tstzrange
FROM (VALUES
    ('symbol-before', 'symbol-a', 'segment', 'venue-a', 'a-cash', 'OLD', 'equity-a', 'listing-a', 'a-cash', true,
        '[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
    ('symbol-after', 'symbol-a', 'segment', 'venue-a', 'a-cash', 'NEW', 'equity-a', 'listing-a', 'a-cash', true,
        '[2024-02-01 00:00+00,)'),
    ('symbol-other', 'symbol-b', 'venue', 'venue-b', NULL, 'NEW', 'equity-a', 'listing-b', 'b-cash', true,
        '[2024-01-01 00:00+00,)'),
    ('exchange-reuse-1', 'exchange-token', 'segment', 'venue-a', 'a-fo', '0007', 'future-jan', 'listing-jan', 'a-fo', false,
        '[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
    ('exchange-reuse-2', 'exchange-token', 'segment', 'venue-a', 'a-fo', '0007', 'future-feb', 'listing-feb', 'a-fo', false,
        '[2024-02-01 00:00+00,)'),
    ('exchange-other-segment', 'exchange-token', 'segment', 'venue-a', 'a-cash', '0007', 'equity-a', 'listing-a', 'a-cash', false,
        '[2024-01-01 00:00+00,)'),
    ('provider-reuse-1', 'broker-token', 'global', NULL, NULL, '0007', 'future-jan', 'listing-jan', 'a-fo', false,
        '[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
    ('provider-reuse-2', 'broker-token', 'global', NULL, NULL, '0007', 'future-feb', 'listing-feb', 'a-fo', false,
        '[2024-02-01 00:00+00,)')
) AS identifiers(key, namespace, scope, venue, scope_segment, value, asset, listing, listing_segment, is_primary, valid);

INSERT INTO instrument.identifier_assignment (namespace_id, scope_kind, target_kind, value, instrument_id,
    evidence_id, effective_during)
SELECT md5(namespace)::uuid, 'global', target_kind, value, md5(asset)::uuid, md5('observed')::uuid,
    '[2024-01-01 00:00+00,)' FROM (VALUES
    ('isin', 'security', 'XS0000000009', 'equity-a'),
    ('isin', 'security', 'XS0000000017', 'fund-direct'),
    ('isin', 'security', 'XS0000000025', 'fund-payout'),
    ('isin', 'security', 'XS0000000033', 'fund-reinvest'),
    ('nav-code', 'instrument', '99901', 'fund-direct')
) AS identifiers(namespace, target_kind, value, asset);

INSERT INTO instrument.lifecycle (instrument_id, listing_id, status, evidence_id, effective_during)
SELECT md5(asset)::uuid, md5(listing)::uuid, status, md5('observed')::uuid, valid::tstzrange FROM (VALUES
    ('future-jan', NULL, 'active', '[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
    ('future-jan', NULL, 'expired', '[2024-02-01 00:00+00,)'),
    ('equity-a', 'listing-a', 'suspended', '[2024-02-02 00:00+00,2024-02-05 00:00+00)'),
    ('equity-a', 'listing-b', 'active', '[2024-01-01 00:00+00,)'),
    ('equity-a', 'listing-a', 'delisted', '[2024-03-01 00:00+00,)')
) AS statuses(asset, listing, status, valid);

INSERT INTO instrument.index_constituent (benchmark_id, member_id, weight, evidence_id, effective_during)
VALUES (md5('index-a')::uuid, md5('equity-a')::uuid, 0.35, md5('derived')::uuid, '[2024-01-01 00:00+00,)');

INSERT INTO instrument.provider_availability (capability_id, instrument_id, listing_id, status, evidence_id, effective_during)
VALUES (md5('a-quotes')::uuid, md5('equity-a')::uuid, md5('listing-a')::uuid, 'available',
    md5('observed')::uuid, '[2024-01-01 00:00+00,)');

INSERT INTO reference.trading_day (id, calendar_id, trading_date, disposition, evidence_id)
VALUES (md5('special-day')::uuid, md5('cal-b')::uuid, '2024-11-02', 'special', md5('observed')::uuid),
       (md5('closed-day')::uuid, md5('cal-b')::uuid, '2024-11-04', 'closed', md5('observed')::uuid);

INSERT INTO reference.trading_session (day_id, session_code, session_during, evidence_id)
VALUES (md5('special-day')::uuid, 'overnight', '[2024-11-03 02:00+00,2024-11-03 07:00+00)', md5('observed')::uuid);

INSERT INTO ops.ingestion_run (id, dataset_id, artifact_id, importer_version)
VALUES (md5('run')::uuid, md5('contracts')::uuid, md5('artifact')::uuid, 'test-v1');

INSERT INTO ops.checkpoint (dataset_id, stream_code, last_run_id, cursor_value)
VALUES (md5('contracts')::uuid, 'daily', md5('run')::uuid, '2024-01-02');

INSERT INTO ops.publication_batch (id, run_id, batch_key, accepted_count)
VALUES (md5('batch')::uuid, md5('run')::uuid, 'daily-1', 16);

INSERT INTO ops.reconciliation (run_id, batch_id, check_code, outcome, detail)
VALUES (md5('run')::uuid, md5('batch')::uuid, 'count', 'matched', 'Fixture accepted count matched');
