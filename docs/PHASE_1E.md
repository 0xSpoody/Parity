# Phase 1E investment instrument master

Parity audited 16 local files across 15 source profiles on 25 November 2026. It extended the canonical catalog with versioned fund, debt and preference-share facts and verified publication with synthetic issuers, venues and permissions. Native inputs were processed offline. The source-use registry has no verified grants or issuer and product crosswalks for supervised publication of these files. BSE onboarding remains gated on authorized representative files.

| Product | Canonical model | Native format verified | Synthetic publication | Real publication | Production execution |
| --- | --- | --- | --- | --- | --- | --- |
| ETFs | Fund unit, parent scheme, category, optional tracked or comparison benchmark, venue lines | NSE ETF CSV and both AMFI exports | One issue across presentations and two venues, tracked benchmark and listing terms | Unverified | Unverified |
| Open-ended and other mutual funds | Scheme manager, legal fund issuer, plan, option, class and authority code variant | AMFI scheme CSV and NAV text | Direct, regular, growth, IDCW payout and reinvestment, and unlisted unit | Unverified | Unverified |
| Listed closed-ended funds | Same unit model with optional term and independent listing | NSE closed-end CSV and AMFI joins | Plan, option, listing and distinct scheme continuation or merger | Unverified | Unverified |
| REITs and InvITs | Distinct trust kinds, issuer, one security per issue and independent venue lines | Two NSE trust CSVs | Separate issuers, cross-venue REIT and historical symbol | Unverified | Unverified |
| Corporate bonds and NCDs | Debt form, denomination, exact operative terms and obligation status | NSE debt CSV and debt listing, reconciliation, redeemed and default sources | Fixed, floating, perpetual and unknown terms, amendments and corrections | Unverified | Unverified |
| G-secs, T-bills and SDLs | Separate debt forms including dated zero-coupon bills | Government-related labels observed. Completeness and classification require official issue-level data | Dated fixed-rate sovereign, zero-coupon bill and state issuer | Unverified | Unverified |
| Sovereign Gold Bonds | Separate tranches with legal issuer, coupon and gold-linked redemption | NSE XLSX with dated outstanding snapshot | Two independent tranches and gold-linked terms | Unverified | Unverified |
| Preference shares | Existing preference equity identity with versioned redeemability and convertibility | NSE preference CSV | Verified synthetic equity resolver supplies identity. Ordinary equity stays separate | Unverified | Unverified |
| Warrants and IDRs | Product-specific identity details pending authoritative evidence | Separate NSE CSV profiles | Parser coverage | Unverified | Unverified |

## Source authority and interpretation

- NSE is the observed distributor of the exchange files. Listing CSVs describe individual source universes. Use the segment and series together and obtain historical circulars for changes. REIT and InvIT market lots are identified as those at listing. The trust issuer needs its own verified legal identity, independently of sponsors, managers and trustees. [NSE securities downloads](https://betanseapi.nseindia.com/static/market-data/securities-available-for-trading) · [NSE series legend](https://www.nseindia.in/static/market-data/legend-of-series)
- Both NAV paths contain the same AMFI bytes. A code can identify payout/growth and reinvestment separately. The scheme export has one concatenated field. A 24-character ASCII value is split into two 12-character candidates and each checksum is checked. That result supplies no authoritative role assignment. The NAV export separates the fields and optionally supplies plan and option. Preserve source category and structure until authorized scheme facts establish normalization. Missing and zero NAV observations provide no lifecycle evidence. NAV prices remain outside the catalog. [AMFI NAV report](https://www.amfiindia.com/net-asset-value/nav-download)
- Coupon and maturity require issue-level evidence. The cash debt CSV's `IP RATE`, workbook coupon labels and embedded-option flags each have separate semantics. Zero, blank or free text cannot establish a contractual coupon type. The default file reports maturity dates without a default event date. Treat payment, maturity, suspension and listing as independent facts. The reconciliation workbook is scoped to its report period. Official auction and ISIN references are still needed for verified G-sec, T-bill and SDL coverage. [RBI government securities primer](https://www.rbi.org.in/commonperson/English/Scripts/FAQs.aspx?Id=711) · [SEBI corporate debt materials](https://www.sebi.gov.in/curation/corporate_bonds.html) · [NSDL debt resources](https://nsdl.com/resources/data/detailed-list-debt-instruments)
- The SGB workbook describes a snapshot as of 30 September 2024. It provides tranche, ISIN, issue date and subscription, redemption and outstanding information. Formula cells are detected and their cached results excluded. Issue-specific terms are needed for coupon and final redemption. Gold-linked redemption, fixed coupon, subscription and exchange admission are independent facts. [RBI SGB notification](https://www.rbi.org.in/commonman/Upload/English/Notification/PDFs/NOTI234EN23022017.PDF)
- Four preference rows describe one ISIN with differing dated observations. Conversion, allotment and dividend terms remain unverified. NSE corroborates the W1 warrant as a separately issued Capital Market security admitted on 15 February 2010. Its exercise terms, underlying link and subsequent status still need evidence. Standard Chartered corroborates the IDR ratio of ten receipts per US$0.50 ordinary share, identifies its Mumbai branch as domestic depository and confirms delisting on 22 July 2020. The issuer identifies the underlying ordinary share as `GB0004082847`. The receipt has its own ISIN and lifecycle. Both profiles remain audit-only pending permission and an approved canonical representation for those issue relationships. [NSE warrant admission](https://nsearchives.nseindia.com/content/press/11022010.htm) · [IDR terms and termination notice](https://www.sc.com/en/uploads/sites/66/content/docs/Letter-to-IDR-holders-_-Termination.pdf) · [Delisting completion](https://www.sc.com/en/press-release/completion-of-delisting-of-indian-depository-receipts/) · [Issuer share identifiers](https://www.sc.com/en/investors/shareholder-information/)
- Before native publication, register explicit ingest, retention and internal publication grants for the exact source and scope. Resolve legal issuers, schemes and issues, verify effective-time authority, and select a supervised named target. Redistribution and brokerage permissions require their own scopes. [NSE data usage policy](https://betanseapi.nseindia.com/static/market-data/nse-data-policy)

## Local source inventory

Paths are relative to `local-data/`. CSV and semicolon text were UTF-8 in this snapshot. Counts exclude empty and identified footnote or total rows. Distinct counts use valid ISINs. Invalid counts cover malformed essential values or row shape. A row without an ISIN can be structurally valid and still needs identity review. Neither the import date nor filesystem timestamps establish historical effective times.

| Source | Authority and format | Bytes | Records | Distinct ISINs | Duplicates | Invalid | SHA-256 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `nse/debt/DEBT.csv` | NSE CSV | 568,324 | 6,210 | 6,209 | 0 | 1 | `94e1ce79a0198fea11d416441c79c62666a44d71dd87d4049c2c1b7de2cbba2d` |
| `nse/debt/ISIN_Reconciliation_Apr_2026_Sep_2026_20261028123849.xlsx` | NSE XLSX | 33,336 | 255 | 255 | 0 | 0 | `af426645fccc68f0e3bea0b0b13c70a7a09e5943c4770da6d14592b3dc2e2440` |
| `nse/debt/New_debt_listing.xlsx` | NSE XLSX | 22,591,291 | 1,834 | 1,642 | 13 | 13 | `bf3ff4f32f88d46dd3346742c46cc41c009dd9c637f6b5346d28a671add879b0` |
| `nse/debt/Redmn_Def_Web.csv` | NSE CSV | 33,484 | 413 | 413 | 0 | 0 | `9b9ba04b8881d1d5288f124bb92fca68eb2f1438311e6cc48323765fe6676e00` |
| `nse/debt/Reedemed ISINs.xlsx` | NSE XLSX | 1,523,358 | 14,283 | 13,750 | 0 | 7 | `7e318046168f0d7bbc6b538085ee918d6f0bd742f4139ebf1ee76fc9aa62044f` |
| `nse/debt/SOVERIGNGOLDBONDS.xlsx` | NSE XLSX | 19,554 | 67 | 67 | 0 | 0 | `696c138536574ff40fe848cd28edff87c6ea3cec04e8d1bf98b1753399f84a90` |
| `nse/derivatives/NAVAll.txt` | AMFI semicolon text | 1,533,466 | 14,481 | 18,288 | 0 | 10 | `5cc418ee08611ddd0c616dd62ce3cf1fc2e193eb71a1537ac93c80e474ed9420` |
| `nse/etfs/eq_etfseclist.csv` | NSE CSV | 38,635 | 362 | 362 | 0 | 0 | `c2b95e5789b90776d9a25346c35f3fe20d5957279cf913bcea0cc47737c3c7e4` |
| `nse/nav/NAVAll.txt` | AMFI semicolon text | 1,533,466 | 14,481 | 18,288 | 0 | 10 | `5cc418ee08611ddd0c616dd62ce3cf1fc2e193eb71a1537ac93c80e474ed9420` |
| `nse/other/IDR_W9.csv` | NSE CSV | 256 | 1 | 1 | 0 | 0 | `e72dba179962b839b2290c5ec397f22c2fde6e5a67e742a4b8ad4fbd6699d527` |
| `nse/other/PREF.csv` | NSE CSV | 609 | 4 | 1 | 0 | 0 | `04a82e7bd7a489254d61ed73ddb0442416add62901e6b92430fa723303023f66` |
| `nse/other/WARRANT.csv` | NSE CSV | 135 | 1 | 1 | 0 | 0 | `dc1a74ce9f459a755cfedf421566b797526eee6930e4f88b64c27df205bc3106` |
| `nse/other/mf_close-end.csv` | NSE CSV | 12,830 | 117 | 117 | 0 | 0 | `6539cfac40e696803657e255e31bd2e0d193abfae22db55a941363f679b776c4` |
| `nse/schemes/SchemeData2511261921SS.csv` | AMFI CSV | 4,134,388 | 16,546 | 19,162 | 0 | 44 | `5f90286536dd33be8c4d168a7e0cdfe44df5bad765133b40a0cdd1f3089b063d` |
| `nse/trusts/INVITS_L.csv` | NSE CSV | 613 | 5 | 5 | 0 | 0 | `22f1e18c38d9892ac76a34d0ce0a330a6a29421e03c5ff6221416847f9af04db` |
| `nse/trusts/REITS_L.csv` | NSE CSV | 482 | 3 | 3 | 0 | 0 | `3bffef48718ebb805033f96f057433770be72baab7f653f1cd8297c40d4d0ca8` |

The workbook sheets are `Sheet1` (reconciliation), `Sheet` (new debt listings), `Reedemed ISINs` and `SGB OS data as on Sep 30, 2024`. The reconciliation filename indicates April–September 2026 and carries an October 28, 2026 timestamp-like suffix. It does not establish publication time. NAV observation dates span 2 October 2008 to 25 November 2026. Source publication or retrieval timestamp remains unverified for the other extracts. The two NAV paths are counted separately in the file inventory and once in comparisons.

### Field and quality findings

- **DEBT.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `FACE VALUE`, `PAID UP VALUE`, `MKT LOT`, `IP RATE`, `DATE OF LISTING`, `DATE OF ALLOTMENT`, `REDEMPTION DATE`, `REDEMPTION AMT`, `CONVERSION DATE`, `CONVERSION AMT`, `INTEREST PAYMENT DT`, `[unlabelled trailing ISIN]`. Missing counts are CONVERSION AMT 6,210, CONVERSION DATE 6,210, DATE OF ALLOTMENT 6,210, INTEREST PAYMENT DT 6,210, IP RATE 209, REDEMPTION AMT 6,210, SERIES 17. Findings are invalid-isin 1, no-checksummed-isin 1.
- **ISIN_Reconciliation_Apr_2026_Sep_2026_20261028123849.xlsx** fields are `Name of the issuer`, `ISIN No.`, `Issuance Date`, `Date of Maturity`, `Coupon Rate`, `Payment Frequency`, `Embedded option if any`, `Amount issued (in Crores)*`, `Amount Outstanding*`, `Remarks`. Missing counts are Embedded option if any 148, Remarks 253.
- **New_debt_listing.xlsx** fields are `ISIN_CODE`, `COMP_NAME`, `ISSUE_DESC`, `ISSUE_TYPE`, `Issue Size  (In Cr)`, `LIST_DT`, `ISSUE_PRICE`, `ALLOT_DT`, `COUPON_RATE`, `CREDIT_RATING`, `MODE_ISSUE`, `MAT_DT`, `LIST_STATUS`. Missing counts are ALLOT_DT 29, COUPON_RATE 1,151, CREDIT_RATING 904, ISSUE_PRICE 492, LIST_STATUS 13, MAT_DT 10, MODE_ISSUE 1,694. Findings are column-count 13, differing-rows-same-isin 166.
- **Redmn_Def_Web.csv** fields are `ISIN`, `Description`, `Maturity Date`.
- **Reedemed ISINs.xlsx** fields are `Sr.No.`, `Issuer Name`, `ISIN Code`, `Issue Size`, `Total Number of bonds`, `Issue`, `Coupon Rate`, `Allotment Date`, `Admission Date`, `Suspension Date`, `Maturity Date`, `Trading Status`, `First Interest Payment Date`, `Interest Start Date`, `Interest End Date`, `Next IP Date`, `Duration In Months`, `Coupon Frequency`. Missing counts are Admission Date 189, Allotment Date 2, Coupon Frequency 2,893, Coupon Rate 2,831, Duration In Months 2,996, First Interest Payment Date 3,096, Interest End Date 3,031, Interest Start Date 3,040, Issue Size 3, Maturity Date 209, Next IP Date 3,032, Suspension Date 11,603, Total Number of bonds 4,827. Findings are differing-rows-same-isin 526, invalid-isin 7, no-checksummed-isin 7.
- **SOVERIGNGOLDBONDS.xlsx** fields are `[empty header]`, `S No`, `Tranche`, `ISIN`, `Issue Date`, `Issue price/unit`, `Number of units subscribed (in grams)`, `Final Redemption Price/Unit`, `Number of units redeemed (including premature redemption)/cancelled (in grams)`, `Units outstanding (in grams)`. Missing counts are [empty header] 67, Final Redemption Price/Unit 43, Number of units redeemed (including premature redemption)/cancelled (in grams) 11. Findings are formula-cell 119, workbook-preamble 1, workbook-total 1.
- **eq_etfseclist.csv** fields are `Symbol`, `Underlying Asset`, `SecurityName`, `DateofListing`, `MarketLot`, `ISINNumber`, `FaceValue`, `ETF Underlying`, `Underlying Key`.
- **NAVAll.txt** fields are `Scheme Code`, `ISIN Div Payout/ ISIN Growth`, `ISIN Div Reinvestment`, `Scheme Name`, `Plan`, `Option`, `Net Asset Value`, `Date`. Missing counts are ISIN Div Payout/ ISIN Growth 801, ISIN Div Reinvestment 9,858, Option 5,716, Plan 5,712. Findings are invalid-isin 10, no-checksummed-isin 166, reported-zero-nav 241.
- **IDR_W9.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `DATE OF LISTING`, `PAID UP VALUE`, `MARKET LOT`, `ISIN NUMBER`, `FACE VALUE*`. Missing counts are FACE VALUE* 1, PAID UP VALUE 1. Findings are empty-record 2, source-footnote 1.
- **PREF.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `SECURITY NAME`, `FACE VALUE`, `PAID UP VALUE`, `MKT LOT`, `DIVIDEND %`, `DATE OF LISTING`, `DATE OF ALLOTMENT`, `REDEMPTION DATE`, `REDEMPTION AMT`, `CONVERSION DATE`, `CONVERSION AMT`, `[unlabelled trailing ISIN]`. Missing counts are CONVERSION AMT 4, CONVERSION DATE 4, DATE OF ALLOTMENT 4, DIVIDEND % 4. Findings are differing-rows-same-isin 3.
- **WARRANT.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `DATE OF LISTING`, `MARKET LOT`, `[unlabelled trailing ISIN]`.
- **mf_close-end.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `DATE OF LISTING`, `PAID UP VALUE`, `MARKET LOT`, `ISIN NUMBER`, `FACE VALUE`. Missing counts are DATE OF LISTING 1.
- **SchemeData2511261921SS.csv** fields are `AMC`, `Code`, `Scheme Name`, `Scheme Type`, `Scheme Category`, `Scheme NAV Name`, `Scheme Minimum Amount`, `Launch Date`, `Closure Date`, `ISIN Div Payout/ ISIN GrowthISIN Div Reinvestment`. Missing counts are Closure Date 12,657, ISIN Div Payout/ ISIN GrowthISIN Div Reinvestment 1,398, Launch Date 21, Scheme Minimum Amount 23. Findings are invalid-isin 44, no-checksummed-isin 1,442, paired-isin-observation 4,066.
- **INVITS_L.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `DATE OF LISTING`, `PAID UP VALUE`, `MARKET LOT`, `ISIN NUMBER`, `FACE VALUE`. Findings are empty-record 1, source-footnote 1.
- **REITS_L.csv** fields are `SYMBOL`, `NAME OF COMPANY`, `SERIES`, `DATE OF LISTING`, `PAID UP VALUE`, `MARKET LOT`, `ISIN NUMBER`, `FACE VALUE`. Findings are empty-record 1, source-footnote 1.

NSE ETF coverage intersects each AMFI export on **361 of 362** ISINs. For 117 closed-end ISINs, 97 intersect NAV and 98 intersect the scheme export. All 14,481 NAV codes occur in the scheme export, with **39** differing valid ISIN sets. The matches corroborate individual identifiers. Missing issuer or scheme relationships remain unresolved.

The new debt listing workbook shares 317 ISINs with the cash debt CSV, 26 with the redeemed workbook and 0 with the default file. The reconciliation workbook shares 245 with the cash list and 0 with the new listing workbook. The redeemed and default sources share 22 ISINs. The cash debt CSV has no overlap with either. This shows that the sources describe different scopes or dates and that source precedence needs issue-level review. Differing rows for one ISIN can represent separate snapshots, series or unresolved changes.

Thirteen new-debt rows carried values beyond the verified header and were excluded from identifier comparisons. Empty styled rows throughout the 1,048,576-row Excel range contributed no records. All 35 supplied source files, including the 19 earlier-phase inputs, retained their SHA-256 digests.

## Identity and history

A fund scheme key is scoped to its manager. Each issued unit has its own issuer and immutable scheme, plan, option and class. Reconcile across sources and venues with a verified issue key and permanent global ISIN binding. Incompatible subtype or issuer evidence quarantines the batch. A competing ISIN cannot silently create the same issuer and issue key. Each listing has a permanent instrument, segment and line key, with temporal symbol/series, terms and status. Referencing an existing issue requires an effective ISIN assignment.

`scheme_profile` keeps effective and recorded names, vehicle, structure, category, status, optional term and benchmark relationship (`tracks` or `compares`). Continuation uses the existing scheme ID. A merger names a distinct successor, with overlapping cycles rejected. This fixture resolves successors within one manager. `fund_external_code` addresses a unit by authority, code and variant. PostgreSQL protects against temporal overlap and the importer rejects competing current claims. A verified reassignment workflow remains future work.

`debt_terms` stores operative issue and maturity dates, exact face value and coupon, redemption style and selected creditor attributes. Normalized contract rates are fractions so `0.0735` denotes 7.35%. Dated, perpetual and unknown maturities are explicit. T-bills require dated zero-coupon terms and SGB redemption must be gold-linked. The immutable debt form, currency and original maturity remain in issue identity. `debt_status` tracks maturity and principal or coupon payment independently. `preference_terms` applies only to preference equity. Cash-flow schedules, day-count conventions, conversion ratios and floating spreads need authoritative source data. Existing provider capability relations remain independent. Operation eligibility needs verified identity, operative terms, provider and venue capabilities, plus relevant data access and other permissions.

Migration `0012_investment_reference.sql` adds the five history tables, typed foreign keys, effective and recorded exclusions, publication stamps, exact-decimal and subtype checks, the ingest-only permanent ISIN lookup and selective maturity and issuer indexes. Application reads are permitted. Ingestion can insert within publication or close a recorded range. Canonical identities and fact values remain immutable to runtime roles. [Database inventory](DATABASE.md) · [Publication protocol](PUBLICATION.md)

## Workflow and diagnostics

```powershell
cargo build --locked --offline --release
target/release/parity-ingest.exe investment inventory --directory local-data
target/release/parity-ingest.exe investment audit --file local-data/nse/debt/New_debt_listing.xlsx
target/release/parity-ingest.exe investment compare --directory local-data
target/release/parity-ingest.exe investment check-fixture --file tests/fixtures/synthetic-investment.json
target/release/parity-ingest.exe investment publish-fixture --file path/to/synthetic.json --archive path/to/test-archive
./scripts/test-db.ps1 -Offline
./scripts/test-db.ps1 -Offline -InvestmentBenchmark
./scripts/test-db.ps1 -Offline -InvestmentBenchmark -InvestmentBackupCheck
```

Inventory discovers 15 profiles and emits per-file SHA-256, field and sheet inventories, missing counts, observation dates, source labels, timing, duplicate and invalid counts, distinct ISINs and bounded finding locators. `audit` also accepts `--profile`. `compare` intersects valid ISIN sets and rejects differing duplicate NAV reports. Directory inventory reports per-file failures in JSON. These commands and `check-fixture` are database-free. `investment-fixture-v1` requires `fixture: true`. Publication requires `PARITY_INVESTMENT_DATABASE_URL`, a disposable loopback `parity_test_<32 hex digits>` database, the synthetic fixture registry, an existing archive directory and all required source-use permissions. The earlier equity and derivative commands keep their interfaces.

`src/investment/audit.rs` performs source-format verification, `fixture.rs` validates normalized batches and decimal strings, `publication.rs` reuses artifact registry, evidence, permanent identifiers, publication locks and checkpoint compare-and-set, and `histories.rs` reuses set-based history reconciliation. Exact replay returns the existing receipt version. A new revision with unchanged facts still advances the checkpoint, archives evidence and records a receipt. Semantic conflicts provide a batch reason after rollback. Backend termination can leave a preflight run marked running for reconciliation, while the catalog transaction rolls back and the retry reuses the artifact.

Delimited inputs use UTF-8 and support a BOM. XLSX uses Calamine 0.38 (MIT) and Zip 9.8.2 (MIT OR Apache-2.0). CRC and bounded archive verification precede a streamed worksheet pass. Limits are 64 MiB raw, 256 MiB expanded, 128 entries, 32 MiB per non-worksheet component, 300,000 nonblank observations, 128 columns, and 16 KiB workbook cell or NAV line. The native workbook profiles require the verified one-sheet shape. Numeric ISIN cells, spreadsheet errors and formulas are diagnostic. Numbers decoded from XLSX do not become exact operative financial values. No formulas, macros or conversion processes run. A second decode pass verifies archive bounds and CRC. [Calamine changes](https://docs.rs/crate/calamine/latest/source/Changelog.md)

## Performance and query plans

Runs used Windows, AMD Ryzen 7 8845HS with 16 logical CPUs and 15.3 GiB usable RAM, Cargo 1.99.1 and PostgreSQL 18.6. The synthetic release benchmark used an isolated loopback cluster with default shared-buffer and durability settings and explicit UTC. No storage-engine or durability settings changed.

### Native offline audit

Each file was audited three times in a new release process with warm filesystem caches. Timings below are medians except working set, which is the largest Windows peak observed among the three runs. Row validation includes canonical-free checks, counts and deduplication. Parser and I/O time is the remaining scan interval and includes the workbook archive preflight. Rows per second uses wall time inside the process from opening through completed validation, including hashing. Process startup and JSON output sit outside that interval. Small-file timings are dominated by fixed overhead and have too few samples for tail percentiles.

| Source | Parse and I/O ms | Validate ms | Total ms | Rows/s | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| `debt/DEBT.csv` | 13.71 | 26.38 | 41.00 | 151,473 | 9.19 |
| `debt/ISIN_Reconciliation_Apr_2026_Sep_2026_20261028123849.xlsx` | 4.10 | 0.65 | 4.96 | 51,362 | 9.09 |
| `debt/New_debt_listing.xlsx` | 2945.08 | 6.50 | 2984.98 | 614 | 9.18 |
| `debt/Redmn_Def_Web.csv` | 0.66 | 0.70 | 1.61 | 256,825 | 8.64 |
| `debt/Reedemed ISINs.xlsx` | 211.90 | 54.01 | 267.96 | 53,303 | 12.42 |
| `debt/SOVERIGNGOLDBONDS.xlsx` | 2.49 | 0.19 | 2.98 | 22,482 | 9.05 |
| `derivatives/NAVAll.txt` | 19.09 | 62.62 | 83.84 | 172,720 | 17.04 |
| `etfs/eq_etfseclist.csv` | 1.08 | 1.30 | 2.67 | 135,738 | 8.70 |
| `nav/NAVAll.txt` | 18.96 | 74.65 | 96.54 | 150,006 | 17.06 |
| `other/IDR_W9.csv` | 0.14 | 0.08 | 0.46 | 2,179 | 8.68 |
| `other/PREF.csv` | 0.13 | 0.11 | 0.47 | 8,538 | 8.67 |
| `other/WARRANT.csv` | 0.12 | 0.07 | 0.39 | 2,556 | 8.66 |
| `other/mf_close-end.csv` | 0.49 | 0.56 | 1.30 | 90,090 | 8.68 |
| `schemes/SchemeData2511261921SS.csv` | 49.50 | 82.88 | 138.77 | 119,237 | 16.97 |
| `trusts/INVITS_L.csv` | 0.14 | 0.11 | 0.50 | 10,028 | 8.67 |
| `trusts/REITS_L.csv` | 0.14 | 0.11 | 0.50 | 5,964 | 8.67 |

### Synthetic release publication

One writer and one reader used independent PostgreSQL connections. The mixed fixture starts with 200 ETFs, 260 unlisted fund units, 120 listed closed-end units, 40 trust units and 380 debt issues, plus 17 specimen issues. One existing preference share is reused. The 1,017 issue claims generate 2,229 total normalized assertions including schemes, listings, codes and debt status. Each publication row below is one completed measurement. The lock interval includes the commit round trip. Lock wait includes the acquisition query. Resolution is the timed initial issuer, scheme and permanent-ISIN resolution inside the transaction. Listing matching and history writes are later in the lock interval.

| Workload | Assertions | Parse and validate ms | Resolution ms | Lock wait ms | Lock held ms | End to end ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed initial | 2,229 | 43.33 | 16.57 | 0.91 | 909.02 | 1039.29 |
| Mixed exact replay | 2,229 | 7.24 | 0.00 | 0.81 | 0.79 | 17.75 |
| Mixed new artifact with unchanged facts | 2,229 | 31.71 | 12.07 | 0.89 | 156.56 | 253.03 |
| Fixed-income maturity amendments | 100 | 1.95 | 4.06 | 0.78 | 37.95 | 70.24 |
| ETF scheme name amendments | 50 | 0.74 | 1.08 | 0.57 | 24.72 | 40.57 |
| Mutual fund scheme name amendments | 50 | 1.16 | 1.22 | 0.65 | 23.01 | 31.48 |
| Closed-end scheme name amendments | 50 | 1.31 | 1.27 | 0.45 | 23.78 | 32.91 |
| REIT and InvIT listing symbol amendments | 40 | 15.68 | 18.74 | 0.44 | 61.69 | 86.21 |
| Preference conversion amendment | 1 | 12.05 | 2.61 | 0.36 | 9.59 | 28.51 |

Initial publication allocated 1,016 new issues and 366 listings, at 2,145 assertions/s end to end. The debt batch closed 100 prior terms at 1,424 assertions/s. The unchanged release reconciled 1,017 existing issues and closed zero facts. Selected canonical heaps and indexes grew by 3,186,688 bytes on initial publication, 0 bytes on the unchanged release and 131,072 bytes on the debt amendment.
WAL insert position advanced 5,951,192 bytes on initial publication, 936 on exact replay, 910,040 on the new unchanged release and 269,088 on the amendment. WAL includes source, evidence and receipt writes and may include background activity. This measures generated WAL and relation allocation. The Windows peak working set for the mixed test process, including fixture generation and the SQLx client, was 21.08 MiB. Host-level storage writes were not sampled.

### Lookup latency and plans

| Client measure | Samples | P50 ms | P95 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: |
| Current ISIN, after dispatch | 200 | 0.100 | 0.264 | 0.311 |
| Bitemporal ISIN, after dispatch | 200 | 0.100 | 0.357 | 0.597 |
| Scheduled reader, after dispatch | 200 | 0.648 | 0.914 | 1.104 |
| Scheduled reader, dispatch delay | 200 | 8.819 | 15.720 | 16.577 |
| Scheduled reader, complete | 200 | 9.369 | 16.326 | 17.087 |

After-dispatch time spans SQLx call to decoded result on loopback. Dispatch delay is actual dispatch minus scheduled due time. Complete latency is due time through decoded result. At a 20 ms cadence, 200 requests were scheduled and 0 missed. 4 dispatched while the writer future was active. The scheduled percentiles include the full observation window. The overlap sample is too small for a writer-only tail estimate. An exploratory 5 ms schedule missed 132 of 200 slots on this Windows host, which motivated the separate 20 ms workload.

Server `EXPLAIN (ANALYZE, BUFFERS)` executed the current ISIN lookup in 0.060 ms and the bitemporal lookup in 0.085 ms. Both used the existing scoped identifier GiST index. The historical query included recorded containment in the index condition. The current query filtered for an open recorded range. The bounded maturity query used the new partial B-tree in a bitmap scan and executed in 0.098 ms. The issuer query used the new issuer index in 0.169 ms. The bounded ETF query used a sequential scan over the small scheme relation in 0.128 ms. These plans are single server executions after `ANALYZE`, excluding planning and client delay. The benchmark does not assign isolated costs to individual GiST, trigger or FK operations. The prior derivative profile remains the measurement for those costs.

## Regression and recovery

Formatting, Clippy with warnings denied, locked offline debug and release compilation, and the ordinary Cargo test suite passed. The PostgreSQL 18.6 launcher passed 149 labeled checks, including the original 138. It confirmed the cross-batch identifier handoff. It also exercised four new parser tests and the investment publication pipeline. The original eleven migrations and all 35 original source artifacts retained their saved SHA-256 hashes. Fresh SQLx migration and populated upgrade both succeeded.

The logical backup was 884,965 bytes. The dump took 691 ms and restore took 1998 ms. Fingerprints matched for the five new tables, permanent ISIN bindings, checkpoints and catalog version.

Concurrent identical artifacts produced one publication and one replay at the same version. Amendments preserved prior recorded names, symbols and debt terms. The publisher rejected conflicting fund-code ownership and a cycle in scheme successors while preserving the checkpoint and catalog version. A deliberately terminated backend left no visible canonical writes. Retrying published once, with one archived artifact. Runtime role and missing publication-grant checks blocked unauthorized use.

## Readiness and next scope

The synthetic catalog and offline audit provide an engineering baseline for Phase 1F. Obtain independently verified grants and issuer, scheme, issue and benchmark crosswalks for a small supervised cohort, then verify a correction and retry. Start with ETF and fund-unit reconciliation and one corporate or sovereign debt subset. Resolve the AMFI disagreements, validate coverage for G-secs, T-bills and SDLs, and obtain authoritative warrant and IDR terms. Execution and customer-facing use require separate verification.

The writer serializes financial catalog publication. Temporal exclusions, foreign keys and PostgreSQL durability remain enabled. Full native AMFI or debt publication and concurrent multi-reader load remain unmeasured. Cross-manager mergers and externally verified code reassignment remain unsupported. Revisit COPY staging and indexes when measured authorized batches warrant it. Existing derivative results remain relevant: the new full snapshot with unchanged facts held the writer lock for **504 seconds** and exact replay for **0.81 ms**. A 100-contract update took **0.98 s**, a 1,000-contract amendment held the lock for **1.64 s**, and provider lookup P99 was **5.70 ms** after dispatch and **16.80 ms** scheduled end to end. [Prior performance](PHASE_1D_P.md) · [Market-data storage boundary](MARKET_DATA_STORAGE.md)
