# Instrument logos

## Catalogue and rights

The reviewed starting point is `d837ea7`. Asset ingestion lives in the optional `asset-import` build and has its own CLI, database role and SQLx migration ledger. The gateway loads a versioned public manifest and serves pre-encoded files. It has no asset database credentials or provider access. A missing or invalid manifest disables artwork while the mobile API starts normally. Protected search, instrument and watchlist responses include optional `logos` references. The existing mobile API also accepts up to 64 instrument UUIDs in a single authenticated logo lookup.

| Matching evidence | Resolution |
| --- | --- |
| Existing issuer registry key and expected issuer UUID | Covers instruments issued by that entity. Multiple securities and venue listings share the same rendition. The stable key survives spelling and name changes. |
| Canonical ISIN and expected instrument UUID | Gives one issue specific artwork. It can override issuer artwork for an ETF or another distinct security. |
| Identifier namespace, listing UUID, exchange value and business-effective instant | Requires an exact currently recorded match to the expected instrument. Symbol namespaces are excluded. |
| Existing instrument evidence and UUID for a benchmark, commodity or currency pair | Gives a directly reviewed index or reference asset its own mark. |

Derivative contracts inherit through existing underlyings. Fund units can inherit the scheme manager's reviewed issuer artwork. Direct instrument art wins over issuer art at the same depth, separately for the default, light and dark variants. Conflicting renditions at the highest available priority are omitted. Canonical financial data stays in the Instrument Master.

`public_immutable` is an operator attestation for public redistribution, retention and derivative rendering at an immutable URL, backed by a reviewed per-item rights reference. Items with conditional, unclear, internal-only or time-limited rights remain quarantined. Source URLs and originals are restricted to the importer and storage operator. No original SVG enters the web router. Cache-controlled public content cannot be reliably recalled from a device or cache after download. Use this delivery tier only when the usage basis supports that property.

### Reviewed sources and coverage

The community repository at `c4f5722c6993fe033ce92214a699d42644be8a31` stores a `metadata.json` next to each artwork collection. Its top-level JSON includes `generated_at`, `source`, `counts` and `logos`. Company rows include an exchange, ticker, ISIN, aliases and file pointer. Brand rows add the artwork origin, file-specific licence and author. Rows can share files, so logical records and file counts differ. [Community dataset tree](https://github.com/dharunashokkumar/api.dharun.dev/tree/c4f5722c6993fe033ce92214a699d42644be8a31/data) · [Source declarations](https://github.com/dharunashokkumar/api.dharun.dev/blob/c4f5722c6993fe033ce92214a699d42644be8a31/data/sources.json)

| Community collection | Metadata rows inspected | Artwork files present in Git | Parity disposition |
| --- | ---: | ---: | --- |
| `data/logos` | 5,599 | 5,354 SVG | TradingView provenance. Excluded from publication. |
| `data/stock-logos` | 8,799 | 8,473 SVG | TradingView provenance. Excluded from publication. |
| `data/brand-logos` | 294 | 234 SVG or PNG | Commons, site icons and pinned files require item-specific review. |
| `data/asset-logos` | 1,586 | 978 SVG | Mixed provenance. TradingView, separate CC0 crypto icons and repository-drawn graphics require separate classification. |

The repository's AGPL software licence leaves third-party marks subject to their own rights. Begin with an official brand kit or corporate site that permits this use. Commons requires file-specific licence and trademark review, including any notice, attribution and adaptation conditions. Logo.dev offers a Community plan with commercial attribution requirements. Review the account terms and trademark basis before any retrieval or mirroring. Parity imported no community or Logo.dev artwork. [Community trademark notice](https://github.com/dharunashokkumar/api.dharun.dev/tree/c4f5722c6993fe033ce92214a699d42644be8a31#trademark-notice) · [Commons reuse](https://commons.wikimedia.org/wiki/Commons:Reusing_content_outside_Wikimedia) · [Logo.dev terms](https://www.logo.dev/legal/terms)

Real published coverage is zero for the NIFTY 500, remaining NSE, BSE-exclusive, SME, REITs, InvITs, funds, ETFs, indices, commodities and currencies. A verified per-item rights and identity inventory remains the entry condition for loading those groups. Synthetic fixture counts are reported separately.

## Operations

Build `parity-assets` with `cargo build --locked --release --features asset-import --bin parity-assets`. Set `PARITY_ASSET_MIGRATION_URL` only for `parity-assets migrate` on the chosen catalog database. Provision a restricted login with `parity_asset_writer` membership and database `CONNECT`. Supply its URL at runtime as `PARITY_ASSET_DATABASE_URL`. Keep role credentials and reviewed files outside Git. The store must have a single operator and separate read-only gateway access. Keep a disk quota and back up metadata, originals and renditions from a consistent operator checkpoint.

```text
parity-assets import --root <store> --files <approved-local-root> --input <reviews.jsonl>
parity-assets publish --root <store>
parity-assets verify --root <store>
parity-assets rebuild --root <store>
parity-assets withdraw --root <store> <request-digest>
parity-assets reclaim --root <store>
```

Each JSONL review requires `provider`, `source_url`, `target`, `variant`, `proof`, `reviewer`, `rights`, `rights_reference` and `identity_reference`. The `proof.kind` values are `issuer_registry` with `registry` and `value`, `isin` with `value`, `exchange_id` with `namespace`, `listing`, `value` and `effective`, or `catalog_evidence` with `evidence`. Set `file` to a safe relative path for a reviewed local original. For HTTPS retrieval omit `file` and configure each exact origin with `--allow-origin provider=host`. Blank, unapproved or ambiguous reviews yield no public artwork. The import command reports per-decision counts. Rerun it to resume. Use `--refresh` for intentional revalidation and conditional HTTP requests. Apply `publish` after import or withdrawal, then restart the mobile HTTPS gateway with `PARITY_ASSET_ROOT` pointed at the store to activate the same generation for catalog references and immutable image paths.

The asset writer syncs immutable BLAKE3-addressed content before recording its receipt. Publication verifies bundle hashes and atomically replaces the manifest. A failed publication keeps the previous file. Recover missing or damaged WebP renditions offline using `rebuild` and the saved, verified originals. Restore damaged originals from backup. `reclaim --apply` removes never-registered objects under the writer lock. Objects registered in the metadata ledger remain retention roots even after withdrawal, because existing readers can hold older manifests. Revisit retention before a large archive accumulates.

HTTPS acquisition uses reqwest 0.13.5, existing Rustls, public-only DNS resolution, exact origins, disabled proxies and redirects, limits of two concurrent requests and four starts per second per configured provider and origin, eight-second request deadlines and three jittered attempts. Source inputs are limited to 1 MiB. Raster decoding accepts static PNG, JPEG and WebP under a 2,048-pixel dimension and 2.5-million-pixel area bound. SVG uses usvg/resvg 0.50.0 with external resource resolution disabled, a static element subset, a 128 KiB XML cap and bounded depth and node count. An isolated child process is killed on timeout. SVGs that require fonts, linked assets or complex CSS need a reviewed conversion from the source. Raster originals must support the largest render without upscaling. Lossless WebP delivery uses 64, 128 and 256 px canvases with consistent padding. [reqwest](https://docs.rs/reqwest/0.13.5/reqwest/) · [resvg](https://docs.rs/resvg/0.50.0/resvg/) · [image](https://docs.rs/image/0.25.10/image/) · [BLAKE3](https://docs.rs/blake3/1.8.8/blake3/)

Android uses Coil Core and the existing OkHttp stack with 12 MiB of memory cache and 32 MiB of disk cache. Content URL and pixel size form stable keys. Per-key coordination and bounded prefetch keep artwork work separate from quote flow. Rows reserve their logo area and display local initials or a neutral mark immediately. The tested build uses Coil 3.4.0, Kotlin stdlib 2.3.10 and Okio 3.16.4 with the existing compiler. The latest reviewed Coil release was 3.6.3. Its newer toolchain remains a separate compatibility check. [Coil networking](https://coil-kt.github.io/coil/network/) · [Coil releases](https://github.com/coil-kt/coil/releases)

## Release verification

The workload uses Windows loopback on a Ryzen 7 8845HS, PostgreSQL 18.7 and four asset jobs. Each stage adds new rows to the existing reviewed catalogue, then replays the complete source manifest. Roughly every tenth synthetic instrument shares a previous file. Encoded byte counts exclude disk allocation and PostgreSQL metadata. Preparation included source-file writes and database seed publication outside the timed import. The software transform probe processed 32 SVGs at 21.8 bundles/s serially, including worker startup and output writes. Peak working set of an individual probe worker was 9.6 MiB. The sampled importer and child aggregate reached 37.4 MiB in a 20-second window. That sample is separate from the per-process lifetime peaks. [Release matrix](../target/asset-infra/matrix-release.log) · [Working-set sample](../target/asset-infra/import-aggregate-sample.json)

| Synthetic review rows | New rows | Import | Full replay | Publish | Public bundles | WebP bytes | Importer peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1,000 | 46.76 s | 0.70 s | 0.92 s | 901 | 6,214,366 | 12.1 |
| 5,000 | 4,000 | 191.69 s | 9.15 s | 7.86 s | 4,501 | 31,808,266 | 14.2 |
| 10,000, shared-artwork run | 10,000 | 70.74 s | 5.45 s | 0.69 s | 901 | 6,214,366 | 17.4 |

The 10,000-entry run started from a fresh database and reused a pool of 1,000 source positions. It published 10,009 instrument mappings including the fixture mappings and verified every import record on replay. At 141.4 new rows/s, the 901 bundles serve all mappings in this deliberately high-reuse run. The 5,000-entry run used 4,501 bundles for 5,009 instrument mappings and retained 762,667 bytes of original files and a 591,143-byte manifest. The 10,000-entry run had a 1,181,143-byte manifest and 152,665 bytes of original files. [Completed 10,000-entry run](../target/asset-infra/registry-10000.log)

On a matched 128-row import, one job took 9.99 s and four jobs took 10.92 s. Both produced the same 117 unique bundles and encoded size. Use `--jobs 1` for small local batches on this host. Four jobs is a measured large-batch configuration. These single trials leave optimum concurrency for provider downloads and dedicated hosts open. [One job](../target/asset-infra/concurrency-1.log) · [Four jobs](../target/asset-infra/concurrency-4.log)

The HTTPS gateway loaded 5,009 instrument mappings. The fixture exposed 15 catalog rows. The timing starts when the client dispatches and ends after it reads the full response. The cold arm opens fresh TCP and TLS connections, with an already exercised filesystem. The warm arms reuse connections. The eight-client run completed all 800 requests. Initial IPv6-first client attempts exhausted the fixture lifetime and are excluded from the IPv4 comparison. [HTTPS evidence](../target/asset-infra/delivery-reviewed.json)

| Loopback HTTPS arm | Samples | P50 | P95 | P99 | Completions/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold connection, 64 px WebP | 100 | 7.02 ms | 31.28 ms | 47.94 ms | 70 |
| Warm connection, 64 px WebP | 100 | 1.41 ms | 2.35 ms | 6.48 ms | 645 |
| Four concurrent connections | 400 | 1.54 ms | 2.66 ms | 5.65 ms | 2,067 |
| Eight concurrent connections | 800 | 2.73 ms | 5.04 ms | 7.00 ms | 2,588 |
| Three IDs in one authenticated metadata request | 100 | 0.52 ms | 0.71 ms | 27.87 ms | 1,245 batches |
| Same three IDs queried serially | 100 | 1.89 ms | 2.39 ms | 23.15 ms | 472 groups |

The batched lookup reduced median latency and request count. Both short arms had tail outliers, and the batched P99 exceeded the serial baseline's P99. Shared Windows I/O and launch timing were active elsewhere on the host. These samples establish local fixture behavior and leave storage-cold, dedicated-host, CDN and production concurrent-catalog qualification open.

The asset smoke test passed the separate migration replay, writer ACL, issuer and derivative inheritance, exact ISIN and exchange-key matching, themed artwork, quarantine, conflict omission, withdrawal, integrity failure, offline rebuild and orphan reclamation. The previous manifest remained byte-identical after an attempted publication with a corrupt bundle. Rust formatting, warning-denied Clippy, 22 library tests, three importer tests and release builds passed. All 64 original SHA-256 hashes matched. The fresh run of the 167-check catalog suite stopped during debug linking with Windows `LNK1180` for insufficient disk space. The unchanged catalog suite's previous passing evidence remains in the security baseline. [Smoke checks](../target/asset-infra/proof-variants.log) · [Rust tests](../target/asset-infra/rust-tests.log) · [Clippy](../target/asset-infra/clippy-owner.log) · [Release compilation](../target/asset-infra/release-verified.log) · [Protected hashes](../target/asset-infra/integrity.json) · [Catalog retry](../target/asset-infra/catalog-regression.log) · [Previous database evidence](SECURITY_DATABASE_AUDIT.md)

Locked Android debug, release and instrumentation builds, Android lint and 14 JVM tests passed. The emulator's Android system process crashed during package operations. A subsequent cold boot was refused by the emulator's disk-space preflight. Automatic review declined the broader deletion of reproducible build intermediates. Only a file generated by the failed debug link was removed. Cache-hit, scroll-download and physical-device measurements remain open. With the APKs installed and a fixture started with `PARITY_ASSET_ROOT`, pass `--emulator emulator-5554` to `scripts/test-logo-delivery.py` to exercise concurrent fetch deduplication and memory and disk cache hits. [Android build](../target/asset-infra/android-closeout.log) · [Emulator failure](../target/asset-infra/emulator-system.log) · [Cold boot](../target/asset-infra/emulator-cold-boot.log)

The original 10,000-entry stage stopped when PostgreSQL could no longer extend its data files. The partial rendition set and database errors are retained. The previous 5,009-instrument manifest remained active. No result from the interrupted stage is counted as a successful benchmark. [Interrupted imports](../target/asset-infra/6413d34417e344b88a622939d1f5a3f9/10000-import.stderr)

Raw build, source and measurement logs and the continuation checkpoint are under `target/asset-infra`. [Checkpoint](../target/asset-infra/checkpoint.json)
