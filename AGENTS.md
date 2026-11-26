# Parity repository guidance

- Keep Phase 1A changes within the four foundation schemas. Check the [roadmap](docs/ROADMAP.md) before extending scope.
- Read the [domain model](docs/DOMAIN_MODEL.md) before editing identifiers, validities, or subtypes. Pair schema changes with the relevant documentation and integration checks.
- Keep migrations forward-only and append new versions after a migration has been shared. Preserve original migration bytes so SQLx checksums remain stable.
- Use exact decimals, explicit time zones and trading dates, stable internal IDs, and restricted foreign keys. Record evidence for sourced facts.
- Keep provider parsing, license review, and identity resolution outside the canonical domain. Use deterministic synthetic data for tests.
- Run database changes only against a fresh isolated test database unless the user explicitly names another target. Follow [testing](docs/TESTING.md).
