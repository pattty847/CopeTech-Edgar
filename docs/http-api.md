# HTTP API

The repo also exposes a small FastAPI service for cloud demos.

```bash
cp .env.example .env
docker compose up --build
```

Local endpoints:

- `GET /health`
- `GET /config`
- `GET /api/sec/company/{ticker}`
- `GET /api/sec/transactions/{ticker}?days_back=180&filing_limit=25`
- `GET /sec/insiders?symbol=AAPL`
- `GET /api/sec/insiders?symbol=AAPL`
- `GET /api/sec/chart?symbol=AAPL&days_back=180&filing_limit=40`
- `GET /api/sec/13f/{cik}?row_limit=5000`
- `GET /api/sec/13f/{cik}/changes?days_back=1095&top_n=25`
- `GET /api/sec/debug/13f/sig?row_limit=25`
- `GET /api/sec/insider-signals/{ticker}?days_back=180&filing_limit=40&anchor_type=filing_date`
- `GET /api/sec/insider-signals/{ticker}/clusters?window_days=14&min_unique_insiders=3`
- `GET /api/sec/events/{ticker}?days_back=180&filing_limit=50&categories=exec_change,financial_results`
- `GET /api/sec/planned-sales/{ticker}?days_back=90&filing_limit=25`
- `GET /api/sec/financials/{ticker}/trend?periods=8`

Note: `anchor_type` is accepted and validated but not yet honoured — events are always
anchored on `filing_date`. `get_financial_series` has no HTTP endpoint yet.

Protected demo endpoints require:

- `x-backend-secret`: private proxy secret from `BACKEND_API_SECRET`
- `x-demo-key`: friend/demo invite key from `DEMO_ACCESS_KEYS`, used for rate-limit accounting

Required SEC setting:

- `SEC_API_USER_AGENT` should identify the app and contact email for SEC requests.

Example deployment settings:

- `AWS_REGION=us-east-1`
- `S3_BUCKET=<artifact-bucket>`
- `DYNAMODB_RATE_LIMITS_TABLE=<rate-limit-table>`
- `DYNAMODB_DEMO_JOBS_TABLE=<demo-jobs-table>`
- `DYNAMODB_SEC_CACHE_INDEX_TABLE=<sec-cache-table>`
- `DYNAMODB_RATE_LIMITS_PK=ip`
- `DYNAMODB_DEMO_JOBS_PK=job_id`
- `DYNAMODB_SEC_CACHE_INDEX_PK=cache_key`
- `BACKEND_API_SECRET=<long random secret for the Vercel proxy>`
- `DEMO_ACCESS_KEYS=<comma-separated friend invite keys>`
- `CORS_ALLOW_ORIGINS=https://<frontend-host>,http://localhost:5173`
- `MARKET_CACHE_TTL_SECONDS=21600`

The service never hardcodes AWS credentials. On EC2, attach an instance profile/IAM role with scoped DynamoDB and S3 permissions. For local testing, use your normal AWS CLI profile if you want DynamoDB writes to work.

Rate limits are keyed by `demo_key + IP + YYYY-MM-DD`. The demo key is hashed before it is written to DynamoDB.

The current AWS tables use these partition keys:

- `DYNAMODB_RATE_LIMITS_PK`
- `DYNAMODB_DEMO_JOBS_PK`
- `DYNAMODB_SEC_CACHE_INDEX_PK`

If DynamoDB is unavailable locally, rate limiting falls back to in-memory counters so the API can still run.

## EC2 shape

Suggested first deployment on the Ubuntu EC2 box:

```bash
git clone <repo-url>
cd CopeTech-Edgar
cp .env.example .env
docker compose up -d --build
```

Put Caddy or nginx in front of the container for public HTTPS, then point `api.lolcopeharder.com` at the EC2 instance.

See [`README_DEPLOY.md`](../README_DEPLOY.md) for exact EC2 commands.
