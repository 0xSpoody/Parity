# Database foundation

Phase 1A targets PostgreSQL 18. SQLx applies forward-only, checksum-tracked migrations in transactions. The only created schemas are `reference`, `source`, `ops` and `instrument`. SQLx's bookkeeping table lives in the existing `public` schema. `btree_gist` supplies GiST equality operators for mixed scalar and time-range exclusions. SQLx, PostgreSQL and Tokio are the only technologies required by the foundation and its verification harness. [PostgreSQL version policy](https://www.postgresql.org/support/versioning/), [PostgreSQL range constraints](https://www.postgresql.org/docs/18/rangetypes.html)

## Migration and table inventory

| Migration | Change |
| --- | --- |
| `0001_reference_source.sql` | Reference and source schemas, `btree_gist`, exact value, code and time-range domains, provider configuration and evidence. |
| `0002_ops.sql` | Operational records and same-dataset checks. |
| `0003_instrument_identity.sql` | Identity and subtype relations, listing and derivative relationships and deferred subtype requirements. |
| `0004_instrument_history.sql` | Versioned trading terms, lifecycle, index composition, classification, identifiers and provider availability. |
| `0005_recording_indexes_access.sql` | History recording triggers, six query indexes, and database roles' object grants. |
| `0006_catalog_publication.sql` | Serialized publish, receipt attribution, run state, checkpoint compare-and-set and cache version. |
| `0007_equity_identity.sql` | ISIN validation and permanent binding, registry-backed issuer identity, series-qualified lookup and equity detail. |
| `0008_hierarchy_integrity.sql` | Classification and overlapping benchmark cycle protection with legacy preflight checks. |
| `0009_equity_import_manifest.sql` | Pins the additional crosswalk artifact and the interpretation metadata for each Phase 1B import attempt. |
| `0010_derivative_reference.sql` | Adds contract continuity keys, operative quantity freeze and bitemporal benchmark methodologies. |
| `0011_identifier_exclusion_order.sql` | Reorders two identifier exclusion indexes to lead with the identifier value or listing ID. The existing temporal predicates and scoped uniqueness rules remain in force. Rebuild in a maintenance window. |
| `0012_investment_reference.sql` | Adds scheme profiles, fund code variants, operative debt terms, debt payment and maturity status, and preference terms. Reuses existing security keys and bitemporal publication. |
| `0013_listed_derivative_terms.sql` | Adds exact measurement units, segment-scoped derivative products and bitemporal quotation, delivery and settlement reference terms. Existing derivative rows can have no product assignment. |
| `0014_runtime_capability_projection.sql` | Allows the app role to validate provider capability ownership through a restricted read function. |

The 52 domain tables are listed below. The administrator runs `bootstrap/roles.sql` separately to create database roles and restrict access before applying migrations.

### Reference

| Table | Responsibility |
| --- | --- |
| `currency` | Permanent currency keys and optional minor-unit metadata. |
| `measurement_unit` | Evidence-backed unit code, dimension and exact conversion factor to its dimension basis. |
| `venue` | Internal venue identity and display name. |
| `trading_calendar` | Explicit named market or settlement timezone. |
| `segment` | Venue-scoped segment, linked to its market calendar. |
| `trading_day` | Local trading date, active or closed disposition and recorded schedule revisions. |
| `trading_session` | Named bounded market intervals attached to an open or special day revision. |
| `settlement_convention` | Immutable version of settlement day basis, lag, and relevant calendar. |
| `classification_scheme` | Classification authority, scheme and release identity. |
| `classification_node` | Release-scoped classification tree nodes and parent references. |

### Source

| Table | Responsibility |
| --- | --- |
| `provider` | Authority or distributor identity, independent of current capabilities. |
| `dataset` | Logical input feed, unique per distributing provider. |
| `artifact` | Immutable artifact metadata, SHA-256 and format version with source and capture times. |
| `evidence` | Artifact record locator, observation basis and derivation method where applicable. |
| `dataset_permission` | Time-versioned decision and terms reference for use and scope. |
| `provider_capability` | Provider-scoped capability key referenced by instrument availability. |

### Operations

| Table | Responsibility |
| --- | --- |
| `ingestion_run` | Dataset, optional input artifact, importer version and execution outcome. |
| `checkpoint` | Durable cursor for one dataset stream pointing to a run of the same dataset. |
| `rejected_record` | Source locator and reason per run. |
| `quality_issue` | Validation issue, severity and optional evidence. |
| `publication_batch` | Durable receipt with an accepted count, source artifact and publication version. Earlier receipts have null trusted publication attribution. |
| `publication_head` | Singleton coordination row and latest catalog version. |
| `equity_import_manifest` | Immutable run-to-crosswalk and scope binding, including effective time. The run already references the primary source artifact. |
| `reconciliation` | Check result for a run or one of that run's publication batches. |

### Instrument

| Table | Responsibility |
| --- | --- |
| `issuer` | Permanent legal entity identity, separate from the entity's display name. |
| `issuer_registry` | Approved primary issuer identifier registry per jurisdiction. |
| `issuer_identity` | Immutable binding from the registry's normalized issuer key to the canonical issuer. |
| `instrument` | Canonical instrument UUID and permanent kind. |
| `fund_scheme` | Scheme identity within a fund manager's namespace. |
| `scheme_profile` | Scheme name, category, structure, lifecycle, term, benchmark role and successor on both time axes. |
| `issued_security` | Same-ID security detail with equity, fixed income, fund unit or trust unit shape. |
| `equity_detail` | Sourced share form, class and paid status of a cash equity issue. |
| `preference_terms` | Redeemability, convertibility and optional dates for verified preference equity. |
| `fund_external_code` | Authority, code and payout, growth or reinvestment variant linked to a fund unit. |
| `debt_terms` | Operative maturity, coupon, face value and redemption terms for a fixed-income issue. |
| `debt_status` | Contract maturity and principal or coupon payment status tracked independently. |
| `benchmark` | Same-ID benchmark detail with scoped administrator and methodology reference. |
| `benchmark_methodology` | Category and methodology revisions with evidence and both time axes. |
| `reference_asset` | Same-ID commodity grade or ordered currency pair. |
| `listing` | Single instrument trading line inside a venue segment. |
| `derivative_contract` | Same-ID exchange contract identity, typed underlying and original contract terms. |
| `derivative_product` | Segment-scoped permanent exchange family and typed economic underlying. |
| `listed_derivative_terms` | Effective and recorded denomination, quotation, delivery, settlement reference and exercise outcome. |
| `listing_terms` | Versioned currency, scales, increments and settlement timing reference. |
| `contract_specification` | Versioned operative expiry, strike, exercise, lot, multiplier and settlement details. |
| `index_constituent` | Versioned benchmark membership and optional weight. |
| `classification_assignment` | Versioned instrument assignment to a release-scoped node. |
| `lifecycle` | Instrument or listing as-of status. |
| `identifier_namespace` | Authority, identifier target and required market scope. |
| `identifier_assignment` | Effective and recorded mapping to a canonical target, including series-qualified symbols and tokens. |
| `isin_identity` | Permanent, format- and checksum-validated binding from one ISIN to a single issued security. |
| `provider_availability` | Time-versioned capability support for an instrument or trading line. |

## Integrity and indexes

Primary keys establish immutable identities for runtime roles. Typed composite foreign keys check child and parent kinds, listing segment membership, artifact and run dataset ownership, and the matching run for a publication batch. Deferred reverse foreign keys require every canonical instrument's one valid subtype at commit. A circular, deferred listing reference restricts venue-specific contracts to their defining listing. No historical foreign key cascades on deletion.

Use `UNIQUE` for internal business keys such as issuer and issue, fund scheme plus plan/option/class, namespace authority and code, and original derivative economics plus contract series. Use `NULLS NOT DISTINCT` for keys in which absent values describe ordinary futures or observed evidence. Decimal domains reject out-of-range or excessive precision rather than rounding. Checks enforce optional fields by subtype and verify meaningful positive increments.

GiST exclusions protect both effective and recorded dimension overlap for identifier ownership, primary symbols, listing terms, derivative specifications, authority permissions, lifecycle, instrument classification, benchmark membership, and provider availability. Each security has at most one ISIN assignment at an effective and recorded instant. A trading date has one day revision at a recorded instant. Sessions of the same code within one revision cannot overlap. New catalog versions use the ordered publication instant, with explicit receipt stamps on insert and on temporal close. Sessions publish with their day revision. Legacy ranges are preserved. [Publication protocol](PUBLICATION.md)

| Explicit query index | Intended access |
| --- | --- |
| `listing_segment_idx` | Browse or reconcile a venue segment's instrument inventory. |
| `derivative_chain_idx` | Retrieve original expiry series by underlying, across or within venues. |
| `derivative_contract_product_idx` | Find contracts by registered product family and original expiry. |
| `identifier_target_idx` | Retrieve an instrument's identifier history by namespace. |
| `ingestion_run_dataset_time_idx` | List recent runs for an input dataset. |
| `quality_issue_run_idx` | Inspect issues for an ingestion run. |
| `reconciliation_run_idx` | Inspect reconciliation records for a run. |
| `issued_security_fixed_income_issuer_idx` | Filter fixed-income issues by issuer. |
| `debt_terms_current_maturity_idx` | Find currently recorded terms by non-null maturity date, applying the effective filter as well. |

Primary keys and unique or exclusion constraints create their own indexes. The new receipt's partial unique artifact index enforces idempotency, and the ISIN namespace index enforces one canonical namespace. Check foreign-key coverage according to actual direction and access patterns. Benchmark with data cardinality, write rates and query mixes from the first ingestion slice before adding further partial indexes, partitioning or coverage.

## Hardening index review

- The Phase 1A PostgreSQL catalog inventory checked all 125 foreign keys. Of those, 33 have a valid, non-partial B-tree or GiST index covering all child columns as leading keys. This criterion describes child-side lookup coverage. Every foreign key still has an indexed parent key. The Phase 1B manifest lookup uses its run primary key, and its registry and artifact parents are retained.
- The primary-key indexes cover parent lookups during insert. Key child paths such as listing-to-instrument, issue-to-issuer, node-to-scheme, evidence-to-artifact and batch/diagnostic-to-run are covered by constraint indexes or explicit query indexes. In particular, `listing(instrument_id,segment_id,line_key)`, `issued_security(issuer_id,issue_key)`, `classification_node(scheme_id,code)` and the leading artifact and run keys support those paths.
- Some child-side foreign keys deliberately have no leading index, including many evidence references, some registry/settlement references and the audit receipt stamps on catalog facts. These parents are retained and runtime deletion or rekeying is barred. Revisit child indexes if evidence fan-out, recovery deletes, bulk audit lookups or locked maintenance emerge from measured plans.
- The fixture `EXPLAIN` used `identifier_assignment_scoped_value_excl` for namespace, scope key, value, qualifier and effective containment. `upper_inf(recorded_during)` was a filter. As-of queries can also provide recorded containment. Use bound values and match `coalesce(series_code::text, '') COLLATE "C"` for the qualifier expression.
- Use `derivative_chain_idx` to find candidates by underlying and join the effective and recorded specification for the operative expiry. The fixture plan used the chain index and temporal specification GiST index, then sorted by operative expiry. Original expiry serves identity matching. Representative data is needed to decide whether another index on active specifications or expiry is warranted.

## Access and recovery

`parity_migrator` owns schemas and manages registries and permissions. `parity_ingest` prepares artifacts, evidence and runs and can insert or close canonical facts inside the guarded publish transaction. It advances checkpoints and finishes runs through definer functions. `parity_app` reads the internal catalog and the cache version. Its role has no read grant on operations or source tables. Separate NOLOGIN group roles are granted to dedicated deployment or runtime logins created outside source control. Grant no cross-role memberships. Use a dedicated database with public connect, temporary-object privileges and public schema access revoked. New migrator-owned functions have PUBLIC execution revoked by default. Privileged functions qualify data objects, use a fixed search path with `pg_temp` last, and have explicit grants. Access SQLx history as the owner or administrator. [PostgreSQL security-definer guidance](https://www.postgresql.org/docs/18/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY)

Runtime roles cannot delete identities or rewrite historical fact fields. The migration owner can alter objects. Restrict its operational use and verify backup and restore before operational commitments. Quiesce all catalog writers before upgrading an existing database. Resolve invalid legacy ISINs, reused bindings, reverse-cardinality conflicts or hierarchy cycles with retained evidence before retrying a migration that rejects them. Phase 1B still owns source completeness, lease/retry rules and correction coverage.
