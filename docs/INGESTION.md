# Equity ingestion

`parity-ingest` reads local files. It validates cash-equity and SME reference assertions and publishes through the existing catalog transaction. The default is an offline dry run. A dry run validates file structure, checksums, financial fields, duplicate rows and any supplied crosswalk. It never connects to PostgreSQL or archives bytes. NSE source-only audits can omit the crosswalk. Database ownership conflicts and dataset permissions are checked when publication is requested. [Local format audit and examples](PHASE_1C.md)

## Source profiles

| Source and format | Input and limits |
| --- | --- |
| `nse` with `nse-equity-list-v1` | Main-board CSV with `SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE`. The local snapshot uses four-digit years and header padding. [NSE trading lists](https://betanseapi.nseindia.com/static/market-data/securities-available-for-trading) |
| `nse` with `nse-sme-list-v2` | Local SME layout with underscored headers, two-digit years, missing market lot, and an empty unnamed final column. Supports `SM`, `ST`, and `SZ`. The earlier `nse-sme-list-v1` profile still recognizes the Phase 1B fixture layout. [NSE series legend](https://betanseapi.nseindia.com/static/market-data/legend-of-series) |
| `nse` with `nse-name-changes-v1` or `nse-symbol-changes-v1` | Database-free audit of the local NSE notices. Optional `--compare-equity` and `--compare-sme` compare against both board snapshots. The files carry no verified historical issuer or listing keys. |
| `nse` with `verified-equity-events-v1` | Parity's normalized, operator-reviewed event CSV, with `symbol,series,isin,display_name,status`. The format carries an explicit `active`, `suspended` or `delisted` assertion. Applicable source notices and conversion evidence must be retained by the operator. This is a Parity interchange format. |
| `bse` | Blocked. The official specification distinguishes scrip code, symbol, settlement group and ISIN. Authorized representative cash-equity and SME files are needed to validate layout, identifier lifetime and continuity. [BSE master specification](https://www.bseindia.com/markets/MarketInfo/DownloadAttach.aspx?attachedId=e99e2ca5-95d7-4173-83da-7774412bbb2d&id=20220531-44) |
| `fixture-nse` or `fixture-bse` with `fixture-equity-v1` | Same field layout as the Parity event format. Fixture-only sources are separately configured and publish only to disposable loopback databases named `parity_test_<32 hex digits>`. The synthetic BSE path exercises cross-venue identity and makes no assertion about a BSE file layout. |

The decoder accepts UTF-8 with an optional BOM and LF or CRLF records. It requires the specified column order, allows surrounding field whitespace and escaped quotes, and rejects malformed quoting, embedded newlines, fields with unsupported values and records over 16 KiB. Identifier case and leading zeros survive. Use `DD-MON-YYYY` for main-board dates and `DD-MON-YY` for the SME v2 date. Listings after the market-local effective date and symbols that need rights-entitlement review are rejected. Missing rows never imply suspension or delisting. Paid-up and face values use exact decimals. A supplied market lot must be a positive integer. The importer leaves listing terms unset because a trading list lacks the complete authoritative pricing and precision terms needed to create them.

## Verified crosswalk

Supply a separately approved CSV with this header.

```csv
isin,symbol,series,line_key,issuer_key,legal_name,share_form,share_class,paid_status
```

- Match the source tuple exactly after trimming. The publisher-specific symbol and series locate a record. The approved `line_key` anchors a listing within its security and segment across a reviewed symbol change. An independent legal registry supplies `issuer_key` and `legal_name`. Registry key verification and alias continuity must precede the import.
- `share_form` is `ordinary` or `preference`. Class codes are optional. `paid_status` is `fully_paid`, `partly_paid`, or `unknown`. Source labels never establish a legal match. Distinct securities require their own valid ISINs.
- Archive the authoritative source for every claim. For Parity event CSVs, use reviewed normalized inputs with source notices retained alongside the dataset. A format with native token or scrip fields needs authorized samples before extending the adapter.

## Running the CLI

Build `cargo build --locked --release --bin parity-ingest`. The offline synthetic NSE-format command runs from the repository root.

```powershell
.\target\release\parity-ingest.exe --source nse --format nse-equity-list-v1 `
  --file tests/fixtures/synthetic-nse-equity.csv --crosswalk tests/fixtures/synthetic-crosswalk.csv `
  --revision synthetic-01 --effective-at 2024-01-02T09:15:00+05:30 --dry-run
```

Provision a dedicated development database with all nine migrations. A migrator must configure a provider, its dataset, the intended segment and its series-qualified namespace, plus an issuer registry and the approved crosswalk dataset owned by that registry's authority. Set `PARITY_INGEST_DATABASE_URL` with a dedicated ingestion login using a secure environment, and configure TLS certificate verification as appropriate. Install active internal `ingest`, `retain` and `publish` grants for both datasets only after verifying data rights. An audit must reference the governing terms. Use a private pre-existing archive directory. Store backups and apply the authorized retention policy to it and the database.

The following command uses a disposable fixture database and operator-supplied values. Set the five PowerShell variables for the file paths and registry configuration, plus `$archive` for the retained input directory.

```powershell
.\target\release\parity-ingest.exe --publish --source fixture-nse --format fixture-equity-v1 `
  --file $sourceFile --crosswalk $crosswalkFile --dataset equities --crosswalk-dataset verified `
  --revision sample-01 --effective-at 2024-01-02T09:15:00+05:30 `
  --segment $segment --symbol-namespace $symbolNamespace --issuer-registry $issuerRegistry --archive $archive
```

Optional `--source-published-at` records the official source timestamp. Provide offset-aware, microsecond-resolution values for source and effective times. For publication, the exchange-local date is calculated from the segment's PostgreSQL calendar. Leave source publication time unset when only the date is known.

The CLI writes a JSON summary to standard output. The summary includes checksums, counts, mutation totals, timings, and rejection line numbers and reasons. The `fixture_profile` field reports whether the selected source is restricted to fixture databases. The examples under `tests/fixtures` are synthetic, including the files used to test NSE-format parsing. Exit code 0 means validated, published or replayed. Code 2 identifies a rejected import or argument error. Code 1 identifies a fatal processing error. Validated candidates and exact duplicates are reported separately from accepted published rows. Database rejections and run failure are persisted after rollback. Fatal structural or authorization errors can occur before a run exists.

## Atomic publication and revisions

The importer hashes original bytes while streaming them into private temporary files. Approved inputs are retained at SHA-256-addressed paths, and an existing digest path is verified before reuse. Each run pins the exact source artifact, second input, segment, namespace, registry and effective instant. Evidence uses stable CSV line locators. One source artifact plus one crosswalk is the Phase 1B ingestion unit. Commit retries use a fresh run after inspecting its predecessor and receipt.

A source artifact already committed with the same interpretation replays its receipt and leaves the checkpoint unchanged. A different crosswalk or effective time on the same artifact is rejected. A changed revision must advance the effective instant. To correct the latest published revision at its original instant, supply `--corrects <original-source-sha256>`. Corrections to a superseded revision require a reviewed rebase. The dataset stream is pinned to one segment, symbol namespace, issuer registry and format.

The importer validates before locking, rechecks authorization and checkpoint state after acquiring the catalog lock, resolves identities against current data, and commits fact changes and receipts through the existing protocol. An unresolved record fails the entire publication. A repeat exact row is counted and collapsed. An unchanged newer snapshot can advance the checkpoint without inserting symbol or lifecycle versions. Explicit delisting closes the current effective alias only for the verified listing. Symbol swaps, out-of-order future conflicts, and retroactive corrections that cross later facts require review.

Use `ops.ingestion_run` and the receipt to recover from a connection loss around commit. A clearly abandoned run can be failed after confirming its original worker has stopped and its receipt is absent. Retry with the fresh database state. The implementation handles one foreground worker per invocation. It leaves scheduling, a supervised lease, remote artifact storage and retention automation to later operational work.

## Investment profiles

Use `parity-ingest investment inventory`, `audit` or `compare` for database-free validation of local NSE and AMFI investment files. `check-fixture` validates normalized synthetic claims. `publish-fixture` accepts only the synthetic stream on an isolated loopback test database. [Phase 1E workflow](PHASE_1E.md#workflow-and-diagnostics)

## Listed derivative profiles

`parity-reference audit-mcx-list` and `inventory-mcx` validate public MCX listing exports without a database. The same reference executable publishes labeled synthetic market fixtures with `publish-fixture --market` and a matching manifest scope, grants and test database. [Phase 1F workflow](PHASE_1F.md#operational-workflow)
