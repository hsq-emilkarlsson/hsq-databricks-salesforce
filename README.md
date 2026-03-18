# HSQ Databricks — Salesforce Commerce Cloud Bronze Ingestion

Production-grade ingestion framework that extracts B2C e-commerce orders
from **Salesforce Commerce Cloud (SFCC/Demandware)** and lands raw data into
the **Bronze layer** on Databricks Unity Catalog.

---

## Architecture Decision Note

The project `.md` context files reveal this is **Salesforce Commerce Cloud**
(not Salesforce CRM). The data model is:

| What was requested | What the data actually is |
|---|---|
| Contacts / Leads / Campaigns / Opportunities | **B2C e-commerce Orders** across 16 Husqvarna storefronts |

The ingestion framework is built for the real data: SFCC Orders via the
Checkout Orders SCAPI endpoint.

---

## Project Structure

```
.
├── config/
│   └── config.py              # Parses .env, Connect.md, import.md, select.md
├── sfcc/
│   ├── auth.py                # OAuth2 client_credentials token management
│   ├── client.py              # SFCC API client + offset/limit pagination
│   └── extractor.py           # Full + incremental extraction orchestration
├── databricks/
│   └── deploy.py              # Databricks REST API deployment + secrets
├── notebooks/
│   └── bronze_b2c_orders_ingest.py   # Self-contained Databricks notebook
├── Connect.md                 # SFCC auth pattern (source of truth)
├── import.md                  # SFCC API endpoint pattern
├── select.md                  # Site list (16 Husqvarna B2C storefronts)
├── .env                       # Local credentials (never commit)
└── requirements.txt
```

---

## Bronze Layer Design

| Property | Value |
|---|---|
| Catalog | `marketing_insight_prod` |
| Schema | `salesmanagement` |
| Bronze table | `bronze_b2c_orders` |
| State table | `sfcc_ingestion_state` |
| Format | Delta |
| Partition | `site_id` |
| Dedup key | `(order_no, site_id)` |
| Write mode | MERGE (idempotent) |

All raw SFCC JSON is preserved in `raw_payload`. Key scalar fields are
extracted for direct SQL queryability. Silver/Gold layers consume from here.

---

## Sites Ingested (from select.md)

| Site ID | Market | Status |
|---|---|---|
| husqvarna_uk | United Kingdom | Online |
| husqvarna_de | Germany | Online |
| husqvarna_at | Austria | Online |
| husqvarna_au | Australia | Online |
| husqvarna_nz | New Zealand | Online |
| husqvarna_fr | France | Online |
| husqvarna_nl | Netherlands | Online |
| husqvarna_be | Belgium | Online |
| husqvarna_se | Sweden | Online |
| husqvarna_dk | Denmark | Online |
| husqvarna_fi | Finland | Online |
| husqvarna_no | Norway | Online |
| husqvarna_ch | Switzerland | Online |
| husqvarna_jp | Japan | Online |
| husqvarna_pl | Poland | Maintenance (skipped) |
| husqvarna_lu | Luxembourg | Maintenance (skipped) |

---

## Incremental Strategy

```
First run  →  full load from 2000-01-01 (all history)
Next runs  →  watermark from sfcc_ingestion_state WHERE status='success'
            →  applied with -10 min overlap for clock-skew safety
            →  MERGE on (order_no, site_id) — no duplicate writes
```

State is persisted per `site_id` so a single failed site does not block others.
Failed sites retain their previous watermark and are retried from the same point
on the next run.

---

## Setup

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Verify .env

The `.env` is pre-populated from the project context files. Confirm all vars:

```bash
cat .env
```

Required variables:

```
DATABRICKS_HOST
DATABRICKS_TOKEN
SFCC_CLIENT_ID
SFCC_CLIENT_SECRET
SFCC_SHORTCODE
SFCC_ORG_ID
SFCC_TOKEN_URL
SFCC_SCOPE
```

---

## Deploy to Databricks

### Deploy notebooks + secrets only

```bash
python -m databricks.deploy
```

This will:
1. Create `/Workspace/Users/emil.karlsson@husqvarnagroup.com/salesmanagement/salesforce`
2. Upload `bronze_b2c_orders_ingest` notebook (overwrite-safe)
3. Create secret scope `sfcc-b2c` and push all SFCC credentials

### Deploy + create scheduled job

```bash
python -m databricks.deploy --jobs
```

Creates a daily job at **06:00 UTC** using a new ephemeral cluster.
To use an existing cluster:

```bash
python -m databricks.deploy --jobs --cluster-id <cluster_id>
```

---

## Running the Notebook

### Initial full load (manual)

Open the notebook in Databricks and set:

| Widget | Value |
|---|---|
| `load_type` | `full` |
| `sites` | `all_active` |
| `full_load_from` | `2000-01-01T00:00:00.000Z` |

### Daily incremental (automatic via job)

The job runs with `load_type=auto`. Each site checks its watermark:
- Watermark exists → incremental from `(last_watermark - 10min)`
- No watermark → full load

---

## Pagination

SFCC API uses `limit` + `offset`. The client loops until `offset >= total`:

```
Page 1: limit=200, offset=0    → total=45000
Page 2: limit=200, offset=200
...
Page 225: limit=200, offset=44800  → done
```

Batches of 5000 records are accumulated before each Spark MERGE write,
bounding memory usage regardless of dataset size.

---

## API Resilience

| Scenario | Behaviour |
|---|---|
| HTTP 429 (rate limit) | Sleep `Retry-After` seconds, then retry |
| HTTP 401 (token expired) | Invalidate cache, re-fetch token, retry |
| HTTP 5xx (server error) | Exponential backoff (2s → 120s), 5 attempts |
| Connection error | Exponential backoff, 5 attempts |
| Token expiry | Auto-refresh 120s before expiry (thread-safe) |
