INSERT INTO instrument.identifier_namespace (id, authority_id, code, scope_kind, target_kind, standard, definition)
VALUES
    (md5('isin')::uuid, md5('registry-a')::uuid, 'isin', 'global', 'security', 'isin', 'Synthetic global ISIN authority'),
    (md5('symbol-series')::uuid, md5('venue-a-source')::uuid, 'symbol-series', 'segment', 'listing',
          'symbol_series', 'Synthetic composite symbol and series'),
    (md5('scrip-code')::uuid, md5('venue-b-source')::uuid, 'scrip-code', 'venue', 'listing',
          'generic', 'Synthetic scrip code scoped to venue');

INSERT INTO instrument.issuer_registry (id, authority_id, code, jurisdiction)
VALUES (md5('legal-registry')::uuid, md5('registry-a')::uuid, 'verified-legal-key', 'XA');
