# Phase 1C NSE source verification

The audit ran against the four files supplied under `local-data/nse/`, using 25 November 2026 as the market-local cutoff date. The cutoff interprets dated rows and does not assert a timestamp for publication of the source files. The official NSE page lists these four artifact types. The source files remain local and their bytes were preserved. [NSE securities and change notices](https://betanseapi.nseindia.com/static/market-data/securities-available-for-trading)

## Snapshot results

| File | Source rows | Valid ISIN checksums | Passed source checks | Series |
| --- | ---: | ---: | ---: | --- |
| `EQUITY_L.csv` | 2,632 | 2,632 | 2,631 | EQ 2,420, BE 180, BZ 32 |
| `SME_EQUITY_L.csv` | 583 | 583 | 582 | SM 479, ST 103, SZ 1 |

- Main-board headers use spaces, including padding before several header names. The existing header trim handles this layout. All 2,632 lots are positive integers.
- The actual SME artifact uses underscored headers, no market-lot column, two-digit years, and an unnamed trailing field that is empty in all 583 rows. The new `nse-sme-list-v2` profile recognizes this layout, interprets its listing dates in 2000–2099, and preserves the missing lot. A nonempty trailing value is rejected. The original profile remains available for the earlier format.
- Both files' paid-up and face values parsed exactly. Every observed pair was equal with zero significant fractional digits. A synthetic test covers 18 fractional digits. No price, lot or precision default is taken from another board.
- Main-board line 1658 has a 26 November listing date for the one symbol and ISIN present on both boards, `OLIL`. The main-board row is future-dated for this audit. The matching ISIN establishes an observed overlap. The exchange's in-principle migration letter and the two rows do not establish the old listing's retirement timestamp. [NSE in-principle migration letter](https://nsearchives.nseindia.com/corporate/ONECLICK_16112026134734_16112026.pdf)
- SME line 2 is flagged for product review. The issuer's NSE-hosted filing identifies that row's separate ISIN as a rights entitlement. The parser flags symbols ending in `-RE` or `-RE` followed by digits as a conservative review rule. The issuer crosswalk must still establish product type for other rows. Series on their own can cover different products. [Rights entitlement filing](https://nsearchives.nseindia.com/corporate/INDIANEMULSIFIERS_12112026152300_RI_Pre_Issue_Newspaper_AD.pdf) · [NSE series legend](https://betanseapi.nseindia.com/static/market-data/legend-of-series)

Neither snapshot supplies authoritative issuer keys, verified listing-line keys, or definitive issue classification. The audit verified zero supplied issuer mappings for publication. The 3,213 rows that passed source checks still need an approved crosswalk. Names, ticker strings, and valid ISIN check digits do not establish those missing relationships.

## Historical notices

| File | Rows | Duplicates | No-op rows | Conflicting rows | Incomplete rows | Current endpoint corroborated |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `namechange.csv` | 2,346 | 251 | 1 | 18 | 0 | 504 |
| `symbolchange.csv` | 1,085 | 0 | 11 | 0 | 1 | 406 |

The 18 conflicting rows form nine same-symbol, same-date groups with distinct name changes. Symbol line 1086 lacks the required company label. The two files lack ISIN, series and historical listing or issuer keys and include notices outside ordinary cash equity. An unchanged symbol or unchanged name is counted separately and does not become a catalog mutation.

The comparison checks the stated new value against one unique current snapshot symbol and the matching company name, ignoring ASCII case. It also checks that the current listing date is no later than the notice and, for symbol changes, that the old symbol is absent from the eligible snapshots. This corroborates current endpoints. Of the otherwise usable name changes, 67 had a different current label or listing date and 1,505 had no current endpoint. The corresponding symbol counts were 19 and 648. A later rename, relisting, reuse, or snapshot absence can explain these observations. Resolving such cases requires point-in-time evidence.

One combined change was independently verified. NSE circular 77446 matches symbol notice line 929 and company-name notice line 2080 for the 20 November change from `SHUKRAPHAR` to `SHUKRAMED`. The issuer filing supplies the same equity ISIN shown in the current listing and also provides its legal identifier. This establishes one documented case and was not imported as a dataset-wide crosswalk. [NSE circular 77446](https://nsearchives.nseindia.com/content/circulars/CML77446.pdf) · [Issuer filing](https://nsearchives.nseindia.com/corporate/SHUKRA_16112026190531_Reg_30_change_of_name_shukra_sw.pdf)

The two notice profiles are audit-only. A source-effective exchange name change can differ from the legal registry date. Canonical name history and historical symbol publication require verified evidence for that earlier date and target. No schema defect was confirmed by these files.

## Actual workload

Seven release-mode CLI runs were made per file on the local Windows workstation. The in-process median measures validation, checksum and comparisons where selected. The CLI median includes startup, JSON output and process-observation overhead. Rows per second use the primary file's count divided by the in-process median. Each history run also rereads both snapshots. Peak working set is the largest sampled Windows process high-water mark across the seven runs.

| File | Median audit ms | Median CLI ms | Primary rows/s | Peak working set MiB |
| --- | ---: | ---: | ---: | ---: |
| `EQUITY_L.csv` | 12.049 | 33.601 | 218,441 | 9.66 |
| `SME_EQUITY_L.csv` | 2.957 | 24.644 | 197,159 | 8.62 |
| `namechange.csv` | 17.839 | 38.497 | 131,512 | 10.47 |
| `symbolchange.csv` | 13.694 | 33.270 | 79,229 | 9.68 |

Real publication throughput, lock hold and concurrent catalog lookup latency are unmeasured because real publication was gated. PostgreSQL 18.6 passed the existing 127 checks and the three new parser tests. The isolated synthetic publication test passed initial publication, unchanged replay, same-revision correction, conflicting-row rollback and recovery after termination. No additional stress workload was run.

## Reproduce the database-free checks

```powershell
cargo build --locked --offline --release --bin parity-ingest
$cutoff = '2026-11-25T00:00:00+05:30'
$base = @('--source','nse','--revision','local-format-check','--effective-at',$cutoff,'--dry-run')
$compare = @('--compare-equity','local-data/nse/EQUITY_L.csv','--compare-sme','local-data/nse/SME_EQUITY_L.csv')
.\target\release\parity-ingest.exe @base --format nse-equity-list-v1 --file local-data/nse/EQUITY_L.csv
.\target\release\parity-ingest.exe @base --format nse-sme-list-v2 --file local-data/nse/SME_EQUITY_L.csv
.\target\release\parity-ingest.exe @base @compare --format nse-name-changes-v1 --file local-data/nse/namechange.csv
.\target\release\parity-ingest.exe @base @compare --format nse-symbol-changes-v1 --file local-data/nse/symbolchange.csv
```

These four files return exit code 2 because each has at least one row flagged by its policy. Each completed audit emits a JSON report with the SHA-256 and line-level diagnostics. The audit mode works with an invalid database URL and does not create an archive.

| File | SHA-256 |
| --- | --- |
| `EQUITY_L.csv` | `aa4b5c46bcd791b52e61d9da17e1ce9b25be1b5c902d111ee31207cfdd39f9d2` |
| `SME_EQUITY_L.csv` | `4333c0feee4e9159cfed42a7e01e186296a6ed89bab33b47891090e06d997588` |
| `namechange.csv` | `b25a3ebb8cfb0772f8027c9b27bc37c304e93ce2010d29aee34f0acb0213b98f` |
| `symbolchange.csv` | `6989d499b6a7900c8db9558b32e992a18a08907d6a30493c011a5c1c7de1483a` |

## Readiness and blockers

Real NSE publication remains gated on documented data-use permission for both the exchange and issuer datasets, a verified issuer and listing crosswalk, a supervised database target, and reviewed treatment of the exceptions. No such approved inputs or target were available in this workspace. One documented issuer case does not resolve the other rows or establish usage rights. BSE remains blocked on representative authorized files. [NSE data-use policy](https://betanseapi.nseindia.com/static/market-data/nse-data-policy)

The pipeline is ready for further source-format validation. Multi-asset production ingestion remains gated on verified per-asset type and identity, licensed representative samples, and supervised equity publication with lookup and lock measurements. Treat the rights entitlement and the mixed-asset notices as evidence that a cash-equity series is insufficient to classify a security. All nine migrations remain byte-for-byte unchanged.
