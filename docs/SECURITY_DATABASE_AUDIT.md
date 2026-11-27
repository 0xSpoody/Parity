# Final security integration and database audit

## Review scope

Baseline `5eb093e`. The review uses disposable PostgreSQL 18.7 and TimescaleDB 2.32.1 on IPv4 loopback, independently provisioned user-to-financial-principal mappings, and synthetic catalog, market and execution records. The identity mobile host has a separate entry point. Its protected routes use opaque bearer sessions and refuse the fixture credential and slot-login protocol. Market, Trade and Portfolio remain the three native destinations.

## Database inventory

The inventory includes relation and column definitions, constraints and foreign key targets, index definitions and validity flags, routines and execution ACLs, schema and table ACLs, triggers, default ACLs and role memberships. Counts below describe the fresh audited DDL profile. The `public` namespace is included in the schema totals. PostgreSQL system catalogs and SQLx migration bookkeeping relations are outside the table totals.

| Database or schema | Schemas | Tables | Indexes | Foreign keys |
| --- | ---: | ---: | ---: | ---: |
| Transactional total | 8 | 90 | 193 | 221 |
| `reference` | 1 | 10 | 21 | 17 |
| `source` | 1 | 6 | 13 | 5 |
| `instrument` | 1 | 28 | 77 | 131 |
| `ops` | 1 | 8 | 18 | 19 |
| `execution` | 1 | 18 | 31 | 22 |
| `portfolio` | 1 | 6 | 9 | 15 |
| `identity` | 1 | 14 | 24 | 12 |
| Historical total including TimescaleDB | 8 | 38 | 63 | 34 |
| `history_slice` alone | 1 | 13 | 19 | 12 |
| Synthetic broker database | 2 | 4 | 5 | 1 |

The historical database also has 20 extension views and eight extension sequences. Its TimescaleDB-managed chunk counts vary with ingest. The audit installed 26 migration files, comprising 14 catalog, four execution, two portfolio, three identity and three historical. The broker fixture installs its four tables from its own bootstrap. Nine non-system roles appear across the fresh audit cluster, including bootstrap administrators and group roles. The role graph is cluster-wide and the grants are database-specific. All inventoried constraints were validated, all indexes were ready and valid, and no Parity application table in the audit profile granted access to PUBLIC. No Parity SECURITY DEFINER routine retained PUBLIC EXECUTE. [Inventory](../target/security-integration/inventory-04e365b3d5b14389aa9e9ec388292f0d/inventory.json) · [Audit harness](../scripts/audit-database.py)

## Confirmed findings and changes

| Severity | Finding and disposition |
| --- | --- |
| High | The isolated identity pilot had no way to authorize the mobile financial HTTP and WebSocket routes. The integrated host resolves an authenticated user to the independently provisioned financial principal and trusted account. Existing per-domain grants still govern orders, fills, broker reports and portfolio reads or writes. A caller cannot select an actor or another account in a request. |
| High | A long-lived private subscription could not use the identity lease. Market WebSockets now pin a bounded listing grant and recheck the bearer, mapping, source and listings. A grant-set change closes the connection. Portfolio NDJSON checks identity, execution, book and source authority before a batch and again before delivery. Resume epochs are account-bound. |
| High | The identity runtime role could delete refresh predecessors, and refresh used the transaction-start timestamp after acquiring a user lock. The additive migration removes direct DELETE privilege, preserves active-family predecessors and exposes a bounded expiry-only maintenance routine. Refresh expiration is checked after the lock using statement time. |
| Medium | Identity watchlists held names only. Membership now uses a composite owner/list foreign key with cascading deletion and a bounded per-list write path. Enumeration and mutations use the authenticated owner. Listings require current market rights when added or emitted. The cross-database listing ID is validated in the host rather than stored as a cross-database foreign key. |
| Medium | Market “after” cursors and history chart cursors needed a caller scope. Search cursors bind the issuing principal. Historical access binds the financial account and preserves the independent Timescale source authority, display and query-derived permission checks. |
| Medium | An admitted synthetic mutation could race session revocation. It now holds an identity user and principal share lock through command admission. Domain record mutability and idempotency remain owned by the execution transaction. Revocation does not cancel an already admitted order. [PostgreSQL locking semantics](https://www.postgresql.org/docs/18/explicit-locking.html) |
| Low | The account-order btree duplicated the index required by the unique account-order constraint. With 5,000 orders across 50 synthetic accounts, the same bounded page produced 32 rows and hit 34 shared blocks using the remaining unique index. Execution migration `0004` removes the standalone duplicate. [Before and after query plans](../target/security-integration/inventory-c951316ab1b14321a0b821f8a666bb1e/query-plans.json) |
| Medium | Appending SQLx migrations could leave a cached binary unaware of the new file. Cargo now watches each migration directory. [SQLx migration compilation](https://docs.rs/sqlx/0.8.6/sqlx/macro.migrate.html) |

The catalog probe loaded 5,000 users and 10,000 synthetic sessions. PostgreSQL chose `session_access_digest_key` for session validation, primary-key scans on both sides of refresh lookup, and `challenge_expiry` for bounded challenge maintenance. Their single server execution samples were 0.459 ms, 0.130 ms and 0.123 ms. These are query-plan checks on a local candidate profile. [Observed plans](../target/security-integration/inventory-0491aaa5b87449c19420807030235ac7/query-plans.json)

The fixed 64-hash and seven-archive inventories remain the preservation authority. Existing protected migrations, including identity `0001`, retain their bytes. [Integrity](../target/security-integration/integrity.json)

## Focused verification

- The identity PostgreSQL regression passed registration, TOTP replay fencing, password reset with MFA preserved, one-use recovery, concurrent Google linking, refresh rotation and family revocation. It used a local outbox and signed Google fixtures. [Identity regression](../target/security-integration/identity-regression.log)
- All 167 labeled PostgreSQL catalog checks passed, including existing temporal and publication invariants. The execution regression verified 33 orders, zero duplicate external mutations, atomic command and report rollback, publisher recovery, and an 18-table logical restore. [Catalog regression](../target/security-integration/catalog-reviewed.log) · [Execution regression](../target/security-integration/execution-serial.log)
- The durable portfolio regression passed exact fill lineage, reconciliation, correction and reversal replay, restart from the committed checkpoint, analytical source withdrawal and cross-account denial. [Portfolio regression](../target/security-integration/portfolio-closeout.log)
- The integrated TLS regression verified exact 25-unit holdings, the second account's empty portfolio, an exact five-unit synthetic currency-option fill, scoped orders and broker reports, owner-bound watchlists, portfolio analytics and authorized historical chart access. It rejected a fixture credential, an unmapped user, a client-supplied account and the other user's order, fill, watchlist and stream epoch. [Integrated TLS regression](../target/security-integration/financial-android-closeout.log)
- The authorized WebSocket delivered a Protobuf snapshot. Withdrawing the account grants closed the socket within the test's three-second deadline. The combined withdrawal, reconnect denial and protected HTTP checks took 2,480 ms. Portfolio logout terminated an active NDJSON stream. Refresh-token reuse revoked the rotated credential and closed its active socket. Forced access expiry also closed a private socket. These are local pass/fail checks. The optional hybrid build independently negotiated both `X25519MLKEM768` and `X25519`. [Integrated TLS regression](../target/security-integration/financial-android-closeout.log) · [TLS negotiation](../target/security-integration/hybrid-tls.log)
- Rust reported 90 default tests and passed formatting, warning-denied Clippy, and debug and release builds. Android assembled the debug and release APKs, passed lint and ran 12 JVM tests. On the Android API 37 emulator, cold launch required a screen credential. Native PIN unlocked the app, the encrypted vault survived re-instantiation, and server-backed restoration rotated the session and invalidated the old access token. Logout cleared the vault and a second account verified its own identity. [Rust suite](../target/security-integration/rust-tests.log) · [Clippy](../target/security-integration/clippy-reviewed-closeout.log) · [Android build and lint](../target/security-integration/android-reviewed.log) · [Cold launch](../target/security-integration/android-cold-reviewed.log) · [Server-backed Android restoration](../target/security-integration/financial-android-closeout.log)

The initial integrated attempts are preserved. One hit a Windows executable lock. Two had incorrect test assumptions about the execution grant for the selected symbol and the use of a scaled quantity on the fill wire. The fixture now uses an isolated binary copy, and the check uses a granted listing and validates the exact quantity with the ticket's scale. Parallel database runs hit restart or stop deadlines. Serial runs kept the same deadlines. The portfolio test now stops its restarted cluster before returning, so an inherited Windows capture handle cannot block launcher cleanup. [Windows lock](../target/security-integration/financial-tls.log) · [Grant fixture](../target/security-integration/financial-android-final.log) · [Quantity fixture](../target/security-integration/financial-android-reviewed.log) · [Execution shutdown](../target/security-integration/execution-reviewed.log) · [Portfolio restart](../target/security-integration/portfolio-reviewed.log)

## External configuration and open production gates

The proof uses the existing loopback certificate configuration and a separate restricted identity runtime role. A trusted operator provisions each permanent financial principal and existing grant. Android uses its existing TLS implementation and secure native unlock. Live Google and mail require the previously documented OAuth client IDs, signing certificate configuration, mail provider and sender domain. [Configuration](IDENTITY_SECURITY.md) · [Android native credential and Keystore](https://developer.android.com/identity/sign-in/biometric-auth)

The integrated host still uses disposable synthetic catalog and broker provisioning. A deployment needs independent production account and source provisioning, least-privilege historical reader/writer/migration roles, retained audit and financial history policies, off-host recovery, and an independent security review. Full native trading controls and live portfolio presentation still belong to the existing fixture UI. The identity shell can read authorized routes with its real session. Physical biometric and device fault qualification, multi-process throttling, large-account grant coverage and earlier financial performance and recovery gates remain open. A future KYC, verified contact or brokerage enrollment can reference `identity.users.id` without changing email, external subject or financial account identifiers.

## Continuation

Persistent logs and the machine-readable continuation checkpoint are under `target/security-integration`. The historical runtime is covered by its prior integration evidence, this audit's fresh TimescaleDB installation and the integrated, account-scoped historical chart retrieval. The next decision is owner review before external integration. [Checkpoint](../target/security-integration/checkpoint.json) · [Prior historical verification](PHASE_3_FINAL.md)

```powershell
$pg = 'target/phase-3r/pg187-lab/pgsql/bin'
$env:AWS_LC_SYS_PREBUILT_NASM = '1'
python scripts/audit-database.py --pg-bin $pg
cargo build --locked --release --bin parity-gateway --features identity-hybrid-tls
cargo test --locked --release --test security_integration --no-run
./scripts/run-mobile-fixture.ps1 -PgBin $pg -Execution -Charts -VerifyIdentity -Seconds 210 `
  -Certificate target/identity-security/tls/server.crt -PrivateKey target/identity-security/tls/server.key `
  -IdentityCa target/identity-security/tls/ca.crt
```

Add `-IdentityEmulator emulator-5554` with the identity APK and instrumentation installed to include native server session restoration. The launcher requires an emulator with no configured screen credential. It restores that setting after the test and passes synthetic tokens through the instrumented app's private storage, which the test clears.
