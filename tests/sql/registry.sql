INSERT INTO source.provider (id, code, name)
SELECT md5(code)::uuid, code, name FROM (VALUES
    ('venue-a-source', 'Synthetic Venue A'),
    ('venue-b-source', 'Synthetic Venue B'),
    ('broker-a', 'Synthetic Broker A'),
    ('registry-a', 'Synthetic Registry'),
    ('fund-a-source', 'Synthetic Fund Registry')
) AS providers(code, name);

INSERT INTO source.dataset (id, provider_id, code, description)
VALUES
    (md5('contracts')::uuid, md5('venue-a-source')::uuid, 'contracts', 'Synthetic reference data'),
    (md5('other-dataset')::uuid, md5('venue-b-source')::uuid, 'symbols', 'Synthetic comparison data');

INSERT INTO source.provider_capability (id, provider_id, code, description)
VALUES (md5('a-quotes')::uuid, md5('broker-a')::uuid, 'quotes', 'Synthetic quote eligibility');

INSERT INTO reference.currency (id, code, name, minor_unit)
VALUES (md5('cur-a')::uuid, 'XAA', 'Synthetic A', 2), (md5('cur-b')::uuid, 'XBB', 'Synthetic B', 3);

INSERT INTO reference.venue (id, code, name)
VALUES (md5('venue-a')::uuid, 'XA', 'Venue A'), (md5('venue-b')::uuid, 'XB', 'Venue B');

INSERT INTO reference.trading_calendar (id, code, timezone_name)
VALUES (md5('cal-a')::uuid, 'a-local', 'Asia/Kolkata'), (md5('cal-b')::uuid, 'b-local', 'America/New_York');

INSERT INTO reference.segment (id, venue_id, calendar_id, code, name)
VALUES
    (md5('a-cash')::uuid, md5('venue-a')::uuid, md5('cal-a')::uuid, 'cash', 'Venue A cash'),
    (md5('a-fo')::uuid, md5('venue-a')::uuid, md5('cal-a')::uuid, 'fo', 'Venue A derivatives'),
    (md5('b-cash')::uuid, md5('venue-b')::uuid, md5('cal-b')::uuid, 'cash', 'Venue B cash');

INSERT INTO instrument.identifier_namespace (id, authority_id, code, scope_kind, target_kind, definition)
VALUES
    (md5('isin')::uuid, md5('registry-a')::uuid, 'isin', 'global', 'security', 'Synthetic ISIN namespace'),
    (md5('symbol-a')::uuid, md5('venue-a-source')::uuid, 'symbol', 'segment', 'listing', 'Venue A segment symbol'),
    (md5('symbol-b')::uuid, md5('venue-b-source')::uuid, 'symbol', 'venue', 'listing', 'Venue B venue symbol'),
    (md5('exchange-token')::uuid, md5('venue-a-source')::uuid, 'token', 'segment', 'listing', 'Venue A segment token'),
    (md5('broker-token')::uuid, md5('broker-a')::uuid, 'token', 'global', 'listing', 'Broker A token'),
    (md5('nav-code')::uuid, md5('fund-a-source')::uuid, 'nav-code', 'global', 'instrument', 'Fund registry NAV code');
