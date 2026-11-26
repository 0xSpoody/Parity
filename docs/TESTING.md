# Database verification

## Windows prerequisites

- PostgreSQL 18 server tools including `initdb`, `pg_ctl`, `psql` and the bundled `btree_gist` extension. Install through the [official PostgreSQL Windows downloads page](https://www.postgresql.org/download/windows/) if needed.
- Stable Rust and Cargo with the Windows C/C++ linker. Verification used Rust and Cargo 1.99.1, SQLx 0.8.6 and PostgreSQL 18.6.

Run from the repository root in PowerShell. Set `-PgBin` if PostgreSQL is installed in a different directory.

```powershell
& 'C:\Program Files\PostgreSQL\18\bin\postgres.exe' --version
cargo fmt --all -- --check
.\scripts\test-db.ps1
# Use the cached Cargo dependencies when available.
.\scripts\test-db.ps1 -Offline
```

The launcher creates a fresh SCRAM-authenticated loopback cluster with a random port and test password. A normal run creates seven isolated databases. A benchmark run uses one database for its workload. The launcher bootstraps the three group roles and two disposable runtime logins, runs the tests, stops the cluster, and removes its temporary directory. The Rust suite checks that each target uses the expected local test account and a `parity_test_<32 hex digits>` database.

One suite runs the original 52 checks on migrations 0001–0005, reproduces original gaps, and upgrades that populated database through 0008. It deliberately verifies that a bad legacy ISIN aborts the identity migration transaction and leaves evidence intact. After removing that synthetic bad record, it verifies successful forward migration. The second suite pins all eight Phase 1A migrations on an empty database. Both paths rerun SQLx to check recognized migrations and preserved checksums.

The importer suite uses a third fresh database with all nine migrations. It runs parser fixtures, the CLI and the publication code with actual SCRAM runtime logins. Two writer connections exercise competing work, replay and stale checkpoints. A separate administrative connection terminates a synthetic publisher after reservation so rollback and recovery can be verified.

The reference suite uses a fourth database with the current migrations and exercises synthetic index and derivative publication through the CLI and runtime roles. The populated upgrade suite checks migration 0010 after the original Phase 1B checks. [Reference ingestion verification](PHASE_1D.md)

Phase 1D-P adds fresh and populated upgrade checks for migration 0011, duplicate primary identifier rejection, lock and statement timeout recovery, writer connection termination, deadlock and stale checkpoint handling. The optional reference matrix, PostgreSQL profiling and logical backup commands are documented in the performance report. [Phase 1D-P commands](PHASE_1D_P.md)

The final Instrument Master pass exercises an identifier handoff across publication batches and checks its effective and recorded histories. The reference profiling mode runs identifier transport and index probes in its disposable cluster. The matrix measures scheduled latency during replay, unchanged snapshots and incremental revisions. [Performance report](PHASE_1D_P.md)

The investment suite uses a fifth database. It migrates a synthetic cash catalog through 0012 and tests replay, temporal corrections, conflicts, subtype distinctions, competing writers and recovery after backend termination. Run `./scripts/test-db.ps1 -Offline -InvestmentBenchmark` to measure the mixed release fixture. [Phase 1E verification](PHASE_1E.md)

## Phase 1A verification record

On 24 November 2026 the offline launcher applied and rechecked all five migrations on PostgreSQL 18.6. The integration suite passed all 52 checks, and the launcher stopped and removed the test cluster. The catalog inventory matched the 37 domain tables documented in [Database foundation](DATABASE.md). The Rust formatting check passed.

The hardening run on PostgreSQL 18.6 passed both Rust integration tests and all 116 labeled checks, including the 52 original checks. The fresh and populated upgrade paths verified eight successful migrations and 42 domain tables. The isolated cluster shut down and the launcher removed it. The initial five migration files retained their SHA-256 hashes. Rust formatting and `cargo clippy --locked --offline --all-targets -- -D warnings` passed.

## Phase 1B verification record

PostgreSQL 18.6 passed 127 labeled checks, including all 116 Phase 1A checks and the populated upgrade through migration 0009. All three parser tests and the end-to-end importer test passed. The CLI was exercised in default dry-run and explicit publish modes. SQLx exact decimal boundary and round-trip checks remained part of the Phase 1A suite. Rust formatting, Clippy with warnings denied, and debug and release builds passed. All three optimized release workloads completed, including a million source rows with 50,000 unique published listings. [Benchmark measurements](BENCHMARKS.md)

## Apply to a dedicated development database

Provision a fresh database and per-role login credentials outside source control. Run the bootstrap as the database administrator with PostgreSQL's absolute `psql` path if it is absent from `PATH`.

```powershell
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p <dev-port> -U <administrator> -d <parity-dev-db> -f bootstrap/roles.sql
cargo install sqlx-cli --version 0.8.6 --locked --no-default-features --features postgres,rustls
sqlx migrate run --source migrations
```

Replace the angle-bracket placeholders before running. Supply `DATABASE_URL` via your secret manager or development shell. The URL must select a dedicated migration login with membership in `parity_migrator` and set `options=-c%20role%3Dparity_migrator` in its query string so the group owns the created objects. If the URL already has options, incorporate the role into that parameter. Verify `current_user = 'parity_migrator'` before applying migrations to a new development environment. Configure TLS and credentials according to that environment. Tests use the SQLx migrator library and set the role explicitly.

## Test coverage boundary

This suite checks database integrity, targeted concurrency schedules and permissions against synthetic facts. It logs representative SQL shapes and index selections as fixture query plans. Performance over representative market volumes, provider format compatibility, entitlement enforcement, recovery from backup and application authorization are later verification work.

## Phase 1F listed derivatives

The normal launcher uses a sixth isolated database to verify the latest migration, product families, exact conversions, permissions, temporal amendments, rollback and interrupted-writer recovery. Run `./scripts/test-db.ps1 -Offline -MarketsBenchmark` for the release workload. [Phase 1F tests](PHASE_1F.md#verification-and-recovery)

## Phase 1G runtime catalog

The supervised synthetic release uses the seventh isolated database. Run `cargo test --locked --offline --lib runtime::tests` for in-process checks and `./scripts/test-db.ps1 -Offline -RuntimeDatabaseRows 10000` for the PostgreSQL projection benchmark. The library benchmark accepts 10000, 100000 or 250000 in `PARITY_RUNTIME_BENCHMARK_ROWS`. [Measurements and verification](PHASE_1G.md#performance)

## Phase 2A market-data engine

Run `cargo test --locked --offline --test market_data` for exact values, event semantics, depth, recovery, backpressure, concurrent readers and deterministic replay. `cargo test --locked --offline --lib runtime::tests` includes ambiguous and expired provider keys. The ordinary isolated database launcher also verifies market bindings before and after a scheduled runtime catalog transition. The release-mode catalog and market-data commands run offline. [Commands, workload and results](PHASE_2A.md#running-the-fixtures)

## Phase 2B Kite Connect adapter

For synthetic protocol fixtures, loopback benchmarks and the 30-minute endurance command, see [Phase 2B offline verification](PHASE_2B.md#running-offline-verification).

## Phase 2C candles

Run `cargo test --locked --offline --test analytics` for the deterministic oracle, PAR2 replay, calendar, revision and reader tests. The separate `scripts/measure-candles.ps1` commands report benchmark and memory evidence. [Phase 2C release measurements](PHASE_2C.md#release-measurements)

## Phase 2E distribution

Run `cargo test --locked --offline --test gateway` for scoped TLS delivery, ordering, saturation, revocation and restart. The standalone messaging experiment verifies bounded cancellation and ordering outside the application dependency graph. Use the staged Windows and Linux commands for continuous synthetic catalog replacement, subscription churn and source recovery. [Regression checks](PHASE_2E.md#regression-verification) [Staged endurance](PHASE_2E.md#reproduction)
