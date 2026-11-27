# Parity Android presentation rewrite

The redesign starts at the reviewed synthetic trading checkpoint `55fd20bfcf375f0a7600b72eb433e1c0878e35d7`. The prior release APK, its SHA-256, and the original Samsung evidence remain in `target/phase-5-premium/` and `target/phase-5-assignment-3/`. The new presentation runs through the same catalog, market feed, candle engine, authorization, execution and replay interfaces. The only new resources are native typefaces and their license notices.

## Design system

| Decision | Implementation |
| --- | --- |
| Color | Carbon uses the requested neutral canvas, surfaces, main text and financial colors. Porcelain uses warm papers with darker financial tones. Secondary text, financial direction, selected ink and controls all use shared tokens. Thin structural rules use a separate low-contrast divider from control outlines. |
| Type | Geist variable at 400, 500 and 600 for interface labels and body text. Space Grotesk variable at 400/500 for the wordmark and editorial headings. IBM Plex Mono Regular for numeric readouts, tick and lot, exact order and fill values and chart axes. Axis size scales within the chart gutter. Full OHLCV and ticket fields follow Android text scaling. Values stay exact and alignment uses tabular figures or monospace. |
| Layout | 4 dp unit, 20 dp page edges, restrained 4 dp corners, 48 dp controls and minimum 64 dp lazy instrument rows. Stable row identities isolate quote updates and compact edit controls only appear in reorder mode. Wide windows gain a side rail. The instrument screen splits depth and specifications when enough space remains. |
| Selection and status | The selected surface uses an underline or a neutral fill. Financial state has text as well as tone. Rising candles use a hollow body where the pixel width permits it. Direction and exact values remain available in the inspection readout. |
| Motion | Workspace transitions are immediate. Chart input updates directly and fling integrates elapsed frame time. Reduced-motion settings bypass optional chart inertia while platform sheet transitions follow Android animation settings. Review uses a subtle platform haptic. |
| Composition | `DesignSystem.kt` provides the semantic palette, type and controls. Market and watchlists reuse the same instrument rows. Search and action menus have explicit semantics and short, deterministic choices. Review, details, amendment, cancellation and other scoped actions use one reusable native sheet. The chart base and trading marks remain separate passes. |

The three fonts total 441,312 bytes before Android packaging. They are unchanged TrueType files from the pinned Google Fonts distribution revision recorded in `android/src/main/assets/typefaces/sources.json`. The associated SIL OFL notices are packaged. The glyph audit verified digits, rupee, US dollar, euro, pound, yen, a true minus, ASCII minus, decimal punctuation, and sampled Latin accents in every typeface. Other scripts use Android fallback where required. App labels are English. In exact entry, supported locale decimal digits and decimal separators normalize to the ASCII protocol representation. Grouping and excess precision are rejected. [Geist upstream](https://github.com/vercel/geist-font) [Space Grotesk upstream](https://github.com/floriankarsten/space-grotesk) [IBM Plex upstream](https://github.com/IBM/plex)

The darkest and lightest combinations were checked against text and control contrast thresholds. Carbon's functional outline was brightened after its first contrast check. Positive, negative, caution, primary and secondary text meet 4.5:1 across all three surfaces in the token test. Functional border tokens meet 3:1. System navigation, meaningful touch targets and color-independent cues are checked separately on device. [Text contrast criteria](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html) [Non-text contrast criteria](https://www.w3.org/WAI/WCAG22/Understanding/non-text-contrast.html)

## Workspaces and financial boundaries

- Market opens the authoritative filtered catalog and shows exact current, stale or unavailable quotes. Watchlists retain permanent listing keys, user order and scroll state.
- Trade opens the orders workspace or the current instrument chart. The chart supports timeframe selection, candles, line and area, volume, SMA, EMA, opening reference, pan, zoom, crosshair, pagination, and fullscreen. It shows gap, correction and stale states and existing order and fill evidence. Accessibility actions step through plotted candles.
- Tickets disclose the supported order type, product, validity and exact parameters. Review displays the normalized terms and broker observations separately from any indicative value. Final submission, version fences, account-scoped history, command identity and replay remain in the existing trading session.
- Capital presents the broker's funds, margin, positions and holdings for the selected account and listing, then hands guarded exits to the same review. It uses authoritative currency matching where available and retains the currency ID otherwise. Entry cost basis and margin requirement remain unavailable when the source does not provide them.
- Global search opens the same authorized listing routes. Commands can navigate and reconnect. They have no direct financial mutation path. Research has no primary destination in this build. The design system's tables, chart layer boundaries, readouts and split instrument workspace form the basis for later actual breadth, atlas, exposure, attribution and correlation data.
- Settings persists only appearance preferences and supports explicit fixture logout and restart. All protected source artifacts, market and execution protocols, database migration bytes, approved ADRs and earlier release gates remain in scope for the integrity comparison.

## Persistent checkpoint

| Status | Evidence or next action |
| --- | --- |
| Original checkpoint and release APK captured | `55fd20b`, `baseline-55fd20b.apk`. Original release performance preserved. |
| Core redesign implemented | Central themes and typography, workspace navigation, scoped Capital, order review, redesigned chart controls and financial projections. |
| First native release screenshot pass | `emulator-first/` verified discovery, palette, instrument, ticket and review, full chart, order detail, amendment, exact partial/final fills and Capital. Its first watchlist driver overfilled the intended ten rows. Raw evidence is retained. |
| Targeted visual iteration | The first instrument screenshot exposed mid-symbol wrapping. Long titles now use a compact display heading and listing rows put venue before the truncatable description. |
| Final verification | Finish `build-final.log`, the revised watchlist driver, final screenshot pass and instrumentation. Continue the Samsung measurements if USB device enumeration returns. Record fallback runs separately. |
