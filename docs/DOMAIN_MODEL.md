# Parity domain model

## Identity and relationships

An issuer is a legal entity that can issue securities, manage a fund scheme, or administer a benchmark. Similar or identical display names are allowed. A canonical instrument uses one permanent Parity UUID and one immutable subtype. The equity, fund unit, fixed-income, and trust-unit kinds require an issued-security record with the same UUID. A benchmark, derivative, commodity reference, or currency pair has a corresponding typed record and no issued-security record.

New equity issues require a verified issuer registry binding, an ISIN assignment and equity detail for their share form, optional class and paid status. The issuance and its listing keep separate identities.

A listing represents one identified trading line of an instrument in a venue segment. A single security can have multiple listings with separate symbols, trading terms and lifecycle. Distinct lines within one segment use a stable line key. A listed contract represents one exchange-defined derivative. Its defining listing belongs to the same instrument and segment. Instrument IDs, listing IDs, trading symbols, and exchange or provider tokens serve different purposes. Market series will identify their economic subject and trading line where applicable.

A derivative stores an underlying instrument, its segment and defining listing, original local expiry, and an explicit series discriminator. Options require a right and exact original strike. Futures may reference an equity, benchmark, commodity, currency pair, or fixed-income security. Options may also reference a future. This bounds the supported underlying chains and supports commodity options on futures. Contract revisions preserve operative expiry, strike, exercise style, multiplier, lot, pricing and settlement information as known over time.

A derivative can store a verified segment-scoped continuity key independently of mutable identifier assignments. The contract specification records effective quantity freeze, with unknown values preserved on earlier facts. A benchmark's methodology revisions preserve category, version and evidence independently of its administrator-scoped identity. [Reference ingestion](PHASE_1D.md)

A fund scheme is a grouping with a managing legal entity. A fund unit is an issued instrument distinguished by scheme, plan, option and a stable unit-class code. The unit-class code separates payout and reinvestment if the actual identifiers refer to separate classes. When a source documents multiple identifiers for the same legal unit, assign aliases to that unit instead. NAV source identifiers and security ISINs have separate namespaces. No listing is required for a fund unit. A tradeable ETF uses the same unit model and one or more listings.

An identifier namespace states its owning authority, target shape, scope and standard. It can be globally unique within the authority and namespace, venue-scoped, or segment-scoped. The canonical ISIN namespace targets an issued security and each ISIN is bound permanently to one issue. Trading symbols, exchange tokens, and broker instrument keys normally target their listing. A qualified symbol namespace can distinguish same-symbol lines by series. A provider may report a value owned by another authority. The mapping's evidence preserves that distinction. Time-bound identifiers such as tokens may be reused according to their namespace after their prior effective interval closes.

The current lifecycle vocabulary covers planned, active, suspended, expired, delisted, and retired. Instrument and listing statuses are independent. Classification releases bind assignments to immutable versioned nodes. Benchmark composition is an effective-dated set of instrument references with optional weights. Membership can change without changing index or constituent identities.

## Entity-relationship diagram

```mermaid
erDiagram
    ISSUER ||--o{ ISSUED_SECURITY : issues
    ISSUER ||--o{ ISSUER_IDENTITY : has_verified_key
    ISSUER_REGISTRY ||--o{ ISSUER_IDENTITY : scopes
    ISSUED_SECURITY ||--o| EQUITY_DETAIL : describes_equity
    ISSUED_SECURITY ||--o{ ISIN_IDENTITY : owns_binding
    ISSUER ||--o{ FUND_SCHEME : manages
    ISSUER ||--o{ BENCHMARK : administers
    INSTRUMENT ||--o| ISSUED_SECURITY : specializes
    INSTRUMENT ||--o| DERIVATIVE_CONTRACT : specializes
    INSTRUMENT ||--o| BENCHMARK : specializes
    INSTRUMENT ||--o| REFERENCE_ASSET : specializes
    FUND_SCHEME o|--o{ ISSUED_SECURITY : groups_fund_units
    INSTRUMENT ||--o{ LISTING : trades_on
    VENUE ||--o{ SEGMENT : partitions
    SEGMENT ||--o{ LISTING : admits
    TRADING_CALENDAR ||--o{ SEGMENT : schedules
    TRADING_CALENDAR ||--o{ TRADING_DAY : dates
    TRADING_DAY ||--o{ TRADING_SESSION : schedules
    CURRENCY ||--o{ LISTING_TERMS : quotes
    SETTLEMENT_CONVENTION o|--o{ LISTING_TERMS : governs
    LISTING ||--o{ LISTING_TERMS : versions
    LISTING ||--o| DERIVATIVE_CONTRACT : defines
    INSTRUMENT ||--o{ DERIVATIVE_CONTRACT : underlies
    DERIVATIVE_CONTRACT ||--o{ CONTRACT_SPECIFICATION : versions
    BENCHMARK ||--o{ INDEX_CONSTITUENT : contains
    INSTRUMENT ||--o{ INDEX_CONSTITUENT : composes
    CLASSIFICATION_SCHEME ||--o{ CLASSIFICATION_NODE : defines
    CLASSIFICATION_NODE ||--o{ CLASSIFICATION_ASSIGNMENT : categorizes
    INSTRUMENT ||--o{ CLASSIFICATION_ASSIGNMENT : receives
    INSTRUMENT ||--o{ LIFECYCLE : has
    LISTING o|--o{ LIFECYCLE : scopes
    PROVIDER ||--o{ IDENTIFIER_NAMESPACE : owns
    IDENTIFIER_NAMESPACE ||--o{ IDENTIFIER_ASSIGNMENT : scopes
    INSTRUMENT ||--o{ IDENTIFIER_ASSIGNMENT : identifies
    LISTING o|--o{ IDENTIFIER_ASSIGNMENT : scopes
    PROVIDER ||--o{ PROVIDER_CAPABILITY : defines
    PROVIDER_CAPABILITY ||--o{ PROVIDER_AVAILABILITY : scopes
    INSTRUMENT ||--o{ PROVIDER_AVAILABILITY : supports
    LISTING o|--o{ PROVIDER_AVAILABILITY : scopes
    PROVIDER ||--o{ DATASET : distributes
    DATASET ||--o{ DATASET_PERMISSION : governs
    DATASET ||--o{ ARTIFACT : versions
    ARTIFACT ||--o{ EVIDENCE : locates
    DATASET ||--o{ INGESTION_RUN : processes
    ARTIFACT o|--o{ INGESTION_RUN : inputs
    DATASET ||--o{ CHECKPOINT : tracks
    INGESTION_RUN ||--o{ REJECTED_RECORD : rejects
    INGESTION_RUN ||--o{ QUALITY_ISSUE : flags
    INGESTION_RUN ||--o{ PUBLICATION_BATCH : publishes
    ARTIFACT ||--o| PUBLICATION_BATCH : identifies_new_publication
    INGESTION_RUN ||--o{ RECONCILIATION : verifies
```

Exactly one of the four subtype edges is required for each instrument. The diagram groups evidence edges for readability. Sourced instrument and subtype facts, listings, histories, calendar days and sessions link to one primary source evidence row. Operational reconciliation can additionally link to a matching publication batch. Market observations and executions are deliberately outside the diagram.

## Time, provenance and retention

Effective time answers when a fact applies in the market. Recorded time answers when Parity accepted a particular assertion. The source artifact's optional publication instant answers when the publisher released the input. Capture time records acquisition. Market-local trading and expiry dates remain dates, with a segment's named calendar supplying the timezone. Sessions store actual instants and can cross midnight or daylight-saving transitions.

Temporal fact ranges use inclusive lower and exclusive upper bounds. Effective time can be backdated. New catalog facts start their recorded ranges at the logical instant assigned to a serialized publication. Correcting a fact closes the current recorded range and inserts replacement rows atomically. Preserve unaffected effective slices when splitting a range. A query for what was known at a point filters both ranges. Use the publication version for committed cache snapshots. A listing admission or status and an external assignment are separate facts, so a mapping alone does not prove tradability. [Publication protocol](PUBLICATION.md)

## Model consolidation

- Equity, fund, debt, and trust issue forms share the typed issued-security table. These issue forms have small, mutually exclusive field sets. Independent debt schedule and corporate action information would justify separate relations later.
- One identifier assignment table handles historical trading symbols, security IDs, and provider mappings with typed targets and scopes. The primary flag distinguishes a canonical display symbol from an alias within one namespace.
- No separate issuer-name identity, universal tradable wrapper, or fund-plan instrument is required. A future rename history is an issuer fact. Distinct scheme plan and option codes are recorded on the investable unit.
- Lifecycle and availability use the same target shape, each with its own facts. Contract identity holds original economic terms and specification history holds operative terms. Listing terms hold venue quotation and quantity increments.
- A trading-day row is a schedule revision. Its sessions attach directly to it. A single source artifact per ingestion run and a primary evidence row per sourced assertion cover the initial scope. Multi-artifact manifests and many-to-many evidence can be added when a real input requires them.

## Investment detail

Fund scheme, legal fund issuer and issued unit have independent keys. An issued unit has a verified scheme, plan, option and class. Scheme lifecycle, term, name, category, benchmark role and successor are recorded on both time axes. External codes include authority and an explicit growth, payout or reinvestment variant. Trust units retain their legal issuer. Operative debt terms and maturity or payment events have independent histories. Preference shares remain equity. [Phase 1E identity and history](PHASE_1E.md#identity-and-history)

## Listed derivative products and denominations

A segment-scoped product family refers to a commodity reference, ordered currency pair, benchmark or fixed-income instrument. Each listed contract retains the defining listing, original terms and optional continuity key. An option on a future points to that exact contract. Quote quantities and trading quantities use evidence-backed unit factors in the same dimension. Delivery and settlement references are bitemporal. [Phase 1F identity and terms](PHASE_1F.md#identity-denomination-and-settlement)

## Runtime and permanent identities

Permanent Parity UUIDs identify instruments and listings in storage and integration contracts. A generation-scoped dense runtime ID only resolves within an acquired runtime generation. Current exact resolution and approximate search are separate APIs. Effective and recorded history remains authoritative in PostgreSQL. [Phase 1G identity rules](PHASE_1G.md#identity-exact-resolution-and-search)
