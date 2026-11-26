# Instrument master rules

## Identity resolution

1. Identify the source's namespace and exact scope. Normalize a key only as specified by that namespace. Retain significant leading zeros, series suffixes and case when the publisher distinguishes them.
2. Resolve the key using both effective and recorded time. For a listing, also verify that its segment and instrument match the source record. Apply typed subtype rules before allocating an identity.
3. Group confirmed cross-venue issues using authoritative security identifiers and legal issue terms. Never merge on issuer name, trading symbol, or a broker token. Create a new issue for a different share class or legally distinct security.
4. Interpret derivative contract identity using venue and segment, authoritative exchange descriptors and original economic terms. Record a separate amendment to operative terms where the authority treats the contract as continuing. Escalate ambiguous substitutions or resurrections for review.
5. Use the fund scheme, plan, option and unit class to resolve a fund record. Compare issuer documents with relevant ISINs. Keep code aliases when they refer to the same unit. Use an exchange listing for ETFs where the exchange has admitted the units.
6. For a source disagreement or ambiguous crosswalk, retain the evidence, record a quality issue and skip publishing the disputed canonical fact until it is reconciled. An absent item in a partial snapshot does not establish expiry or delisting.

Parity assigns internal entity, issue, listing-line, benchmark and series keys once. The equity resolver accepts normalized ISINs, approved legal registry keys, and verified evidence. It resolves the issuer by its registry key, then looks up the ISIN independently. The two must identify the same legal issue, including share form, class and paid status. A missing issuer key, invalid ISIN or contradictory match goes to the run's rejected records with its source locator and a stable reason. Normalize according to issuer registry rules and attach evidence for the issuer-to-issue crosswalk. Compare names for reporting only.

Each ISIN is permanently bound to one security UUID. At most one ISIN can be assigned to a security at an effective and recorded instant. A proven successor ISIN for the same legal security needs an approved non-overlapping assignment. A distinct share class or legal issue keeps its own UUID. Correcting an erroneous permanent binding requires reviewed data repair with retained evidence. A single approved legal issuer registry per jurisdiction is sufficient for the first import. Complex corporate re-registration or multiple competing authorities require an explicit crosswalk. Existing unanchored equities are preserved. Review their evidence and install verified issuer and equity details through a controlled migration or owner-led publication before using the resolver for those rows.

Store an exchange's symbol and series in a qualified namespace when both identify a line. Preserve the token or scrip code in its own namespace. Confirm continuity across series or group changes before reusing a listing ID. Two active series can have the same symbol within one segment.

## Historical lookups

Compare both `effective_during @> :market_at` and `recorded_during @> :known_at`. For the present recorded view use `upper_inf(recorded_during)`. A listing's primary symbol is primary within a namespace. An application or adapter must choose the appropriate namespace. A retired assignment can resolve for a past instant even when it provides no current routing or publication entitlement.

Issue status, listing status, provider availability, and licensing are independent facts. A known instrument has a valid catalog identity and may be incomplete, suspended, expired, or delisted. Execution readiness requires active issue and listing states, applicable session and listing terms, and for derivatives the current specification and operative expiry or last-trade instant. It also requires an authorized execution route, supported quantity and risk policy, and current entitlements. Missing or conflicting eligibility data must prevent routing. Phase 1A has no execution routes.

Preserve identities and evidence through corrections. Close only current recorded versions, split effective spans where necessary, and insert replacements in the same [publication transaction](PUBLICATION.md). Retry an exclusion conflict only after reading fresh state and repeating identity resolution. A lookup by original contract expiry is appropriate for matching original identities. A query for operative expiry reads effective contract specifications.

## Descriptive changes

Issuer legal names and instrument display names on the identity rows preserve the original sourced assertion. A new spelling, shortened label, or official rename does not create a new identity. Phase 1B should retain changed names in the raw evidence and report material changes for review. Once a consumer needs current or point-in-time names, add separate bitemporal name revisions keyed by the permanent UUID with source evidence and publication attribution. Seed them from verified historical inputs where available. Apply a correction by closing the current recorded row and publishing a successor. Other mutable descriptive fields should get history only when a real source and use case require it.

## Financial representations

Currency minor units are metadata. Listing quote and quantity scales are independently versioned. Prices, rates, strikes, increments, lot sizes, multipliers and weights use bounded exact decimal values. Fixed coupon rates are fractions, for example `0.04375` represents 4.375%. Constituent weights are fractions where reported, including signed weights if a documented methodology uses them. Use SQLx `BigDecimal` at the Rust boundary. Bind and decode PostgreSQL `numeric` around the exact-value domain. Round only according to an explicit business rule.

Contract settlement method and optional settlement currency describe the contract. A listing can reference an immutable timing convention with a day basis, lag and calendar. Phase 1A records those facts. It leaves calculation of actual settlement dates, instrument-specific schedules, adjustments, tiered ticks, and regulatory cutoffs to later phases.

## Fund, trust and debt identities

A fund scheme, fund unit and exchange listing have independent identities. Resolve a manager-scoped scheme key, verified issuer and issue key, global ISIN binding and listing line according to their respective scopes. Fund codes require a variant when payout or reinvestment describes separate securities. Maturity, payment and trading status are independent. [Phase 1E identity and history](PHASE_1E.md#identity-and-history)
