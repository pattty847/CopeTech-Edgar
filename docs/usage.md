# Usage

Calls through `EdgarClient`, by task. Setup is in the [README](../README.md).

## Insider signal payload (Form 4)

```python
import asyncio
from copetech_sec import EdgarClient


async def main():
    async with EdgarClient() as client:
        payload = await client.ownership.signals(
            ticker="AAPL",
            days_back=180,
            filing_limit=20,
        )

        print(payload["symbol"])
        print(payload["window"])
        print("events:", len(payload["events"]))
        print("daily aggregates:", len(payload["daily_aggregates"]))
        print("llm digest keys:", sorted(payload["llm_digest"].keys()))


asyncio.run(main())
```

Expected top-level payload shape:

```json
{
  "symbol": "AAPL",
  "window": {"days_back": 180, "filing_limit": 20},
  "as_of": "...UTC timestamp...",
  "events": [...],
  "daily_aggregates": [...],
  "llm_digest": {
    "summary": {...},
    "key_events": [...],
    "anomalies": [...],
    "caveats": [...]
  }
}
```

## Other common calls

```python
# Recent parsed Form 4 transactions for display
transactions = await client.ownership.transactions("MSFT", days_back=90)

# First-class Forms 3/4/5 transactions and holdings
ownership = await client.ownership.entries(
    "MSFT",
    forms=["3", "3/A", "4", "4/A", "5", "5/A"],
)

# Filing metadata by form
filings_10k = await client.filings.annual("MSFT")

# Complete filing history with source and cursor metadata
filings_page = await client.filings.query(
    "MSFT",
    "10-K",
    days_back=3650,
    limit=50,
)

# Latest institutional holdings for one manager CIK, e.g. SIG
holdings = await client.institutions.latest_holdings("0001446194", row_limit=25)

# Company facts summary
financials = await client.financials.summary("MSFT")

# Canonical revenue history with filing-date availability and SEC provenance
revenue = await client.financials.series(
    "NVDA",
    metric="revenue",
    frequency="quarterly",  # quarterly | annual | ttm
    alignment="availability",
)

# Aggregate debt wins over current/noncurrent components; missing debt stays unknown.
net_debt = await client.financials.series(
    "SOFI",
    metric="net_debt",
    frequency="annual",
    alignment="availability",
)

# Historical trailing P/E on a split-adjusted price timeline
pe = await client.financials.valuation(
    "NVDA",
    price_observations=split_adjusted_prices,
    split_events=split_history,
)

# One bounded issuer/concept query instead of the full Company Facts payload
assets = await client.financials.concept(
    "MSFT",
    taxonomy="us-gaap",
    concept="Assets",
)

# One SEC calendar frame across issuers
frame = await client.financials.frame(
    taxonomy="us-gaap",
    concept="Assets",
    unit="USD",
    period="CY2025Q4I",
)

# Mutual-fund class resolution keeps SEC series and class identifiers
fund_class = await client.companies.funds.get("LACAX")
```

See [Financial series](financial-series.md) for the data contract,
point-in-time semantics, source tradeoffs, and metric roadmap.
See [Fundamentals validation](fundamentals-validation.md) for measured test
coverage and the remaining work toward broad, independently verified histories.


## Repository layout

- `src/copetech_sec/client.py` / `resources/` – namespaced `EdgarClient` public API.
- `src/copetech_sec/sec_api.py` – deprecated `SECDataFetcher` compatibility facade.
- `src/copetech_sec/ownership/` – ownership parsing, normalization, signals, and acquisition.
- `src/copetech_sec/form4_processor.py` – Form 4 compatibility facade and aggregate shaping.
- `src/copetech_sec/document_handler.py` – SEC archive document discovery/download.
- `src/copetech_sec/http_client.py` – async SEC HTTP client (rate limiting + retries).
- `src/copetech_sec/financial_processor.py` – company facts normalization and summary shaping.
- `src/copetech_sec/financial_metrics.py` / `financial_series.py` – metric registry and
  canonical point-in-time series normalization.
- `src/copetech_sec/financial_series_store.py` / `financial_series_service.py` –
  accession-keyed persistence and the acquisition/query boundary.
- `src/copetech_sec/cache_manager.py` / `sql_cache_manager.py` – filesystem/SQLite persistence.
- `tests/test_form4_signals.py` – unit tests for signal event and aggregation logic.
