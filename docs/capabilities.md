# Capabilities and status

Each capability is labelled **Stable** (fixture-backed contract and mature error semantics), **Beta** (works, actively changing), or **Experimental** (heuristic output; don't build on the shape). The evidence behind each label is in [the July 2026 audit](audit-2026-07.md).

- **Beta** — Ownership-form parsing (Forms 3/4/5): non-derivative and derivative
  transactions *and* holdings, all reporting owners on joint filings, footnotes, the
  `aff10b5One` Rule 10b5-1 flag, and acquisition/disposition direction taken from the
  filing's own `transactionAcquiredDisposedCode`.
- **Beta** — Form 13F-HR institutional holdings for a manager CIK, plus quarter-over-quarter
  changes. Values are normalized to whole US dollars using the filing-date-dependent Form
  13F unit transition; raw reported value/unit/scale and FIGI remain available. A security
  reported across several `otherManager` rows is rolled up to one position.
- **Beta** — Raw filing/document access backed by an immutable, download-once local store.
- **Beta** — SEC ticker → CIK resolution, sibling share classes, former names, mutual-fund
  series/class mappings, and submissions/company facts retrieval.
- **Beta** — Filing discovery by form type (`4`, `4/A`, `10-K`, `10-Q`, `8-K`, `144`, etc.).
- **Beta** — Point-in-time SEC revenue, basic EPS, and diluted EPS series with provenance,
  concept stitching, revenue-only derived Q4, and quarterly/annual/TTM views. Interim
  TTM diluted EPS uses weighted-average diluted shares rather than adding per-share facts.
- **Beta** — Historical trailing P/E from split-adjusted caller prices and then-known TTM
  diluted EPS, including amendment, split-basis, staleness, and filing provenance.
- **Beta** — Bounded Company Concept and cross-issuer XBRL Frames queries with validated
  paths and daily local caching.
- **Beta** — Provider-neutral read-only agent tool contracts and lazy pandas adapters.
- **Beta** — Form 144 planned-sale records; Form 8-K item-code events.
- **Beta** — Optional file cache and SQLite persistence helpers.
- **Experimental** — Insider signal payloads (`events`, `daily_aggregates`, `clusters`,
  `llm_digest`) and protected insider chart payloads with cached daily OHLC candles.
- **Experimental** — `get_financial_summary` / `get_financial_trend`, and 10-K supply-chain
  relationship extraction.
