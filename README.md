# CopeTech-Edgar

A Python library that fetches SEC EDGAR filings and parses them into plain records: insider transactions from Forms 3, 4 and 5, institutional holdings from 13F, and revenue and EPS series that record when each number became public. It was extracted from [Sentinel](https://github.com/pattty847/Sentinel) so other projects can use it.

One row from an Apple Form 4 (accession `0001140361-26-025622`), with most fields left out:

```json
{
  "ticker": "AAPL",
  "document_type": "4",
  "transaction_date": "2026-06-15",
  "transaction_code": "F",
  "is_disposition": true,
  "shares": 16238.0,
  "price_per_share": 296.42,
  "value": 4813267.96,
  "shares_owned_after": 83762.0,
  "rule_10b5_1_plan": false,
  "footnotes": [
    "Shares withheld by Apple to satisfy tax withholding requirements on vesting of RSUs. No shares were sold."
  ]
}
```

A $4.8M disposition that the code and the footnote show was tax withholding, not a sale.

## Install

Python 3.12+.

```bash
git clone https://github.com/pattty847/CopeTech-Edgar.git
cd CopeTech-Edgar
uv pip install -e .
```

The core install is an async HTTP client and a SQLite cache helper. Extras add the rest:

```bash
uv pip install -e '.[dataframes]'   # pandas helpers
uv pip install -e '.[service]'      # the FastAPI demo service
uv pip install -e '.[dev]'          # test suite
```

## Try it

The row above comes from a filing recorded in this repository, so this needs no network:

```python
from pathlib import Path
from copetech_sec.ownership import OwnershipXmlParser

xml = Path("tests/fixtures/sec/ownership/apple-2026-rsu-settlement.xml").read_text()
for row in OwnershipXmlParser().parse(xml):
    print(row["transaction_code"], row["shares"], row["footnotes"])
```

For live data, the SEC asks every client to identify itself:

```bash
export SEC_API_USER_AGENT="Your Name your-email@example.com"
```

```python
import asyncio
from copetech_sec import EdgarClient


async def main():
    async with EdgarClient() as client:
        transactions = await client.ownership.transactions("MSFT", days_back=90)
        holdings = await client.institutions.latest_holdings("0001446194", row_limit=25)
        revenue = await client.financials.series(
            "NVDA", metric="revenue", frequency="quarterly", alignment="availability"
        )


asyncio.run(main())
```

More calls are in [docs/usage.md](docs/usage.md).

## What works

Nothing here is labelled stable yet. Most of it is beta: it works and its shape may still change.

- **Forms 3, 4 and 5:** transactions and holdings, every reporting owner on a joint filing, footnotes, the Rule 10b5-1 flag, and direction taken from the filing's own code.
- **Form 13F:** a manager's holdings and the changes between quarters, with values normalised to whole US dollars.
- **Filings:** ticker to CIK, discovery by form type, and a local store that downloads each document once.
- **Financials:** revenue and EPS series with the filing each value came from, and trailing P/E from the EPS that was public on each date.
- **Form 144** planned sales and **Form 8-K** item events.
- **Experimental:** insider signal scores, `get_financial_summary`, `get_financial_trend` and supply-chain extraction.

The full list is in [docs/capabilities.md](docs/capabilities.md).

## Known limits

- `get_financial_summary` and `get_financial_trend` can return duplicated and mislabelled periods. Use the financial series calls.
- Insider signal scores are heuristics for triage, not investment advice.
- The library is async. Use `EdgarClient` as an async context manager so its HTTP session is closed.
- `SECDataFetcher` is a deprecated facade kept through `0.2.x` so older code keeps working.

## More

- [Usage](docs/usage.md) and the [tutorial](docs/edgar-parser-tutorial.md)
- [Financial series](docs/financial-series.md): the data contract and point-in-time rules
- [HTTP API](docs/http-api.md): the small FastAPI demo service
- [Architecture](docs/edgar-parser-architecture.md), [limitations](docs/edgar-parser-limitations.md), and the [July 2026 audit](docs/audit-2026-07.md)

## License

[MIT](LICENSE)
