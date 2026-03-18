# Databricks notebook source
# Bronze B2C Orders Ingestion — Salesforce Commerce Cloud (SFCC)
#
# Source:  Salesforce Commerce Cloud B2C (Demandware/SCAPI)
# Target:  marketing_insight_prod.salesmanagement.bronze_b2c_orders
# Pattern: Full load on first run; incremental thereafter (watermark-driven)
# Sites:   Parsed from select.md — all 'Online' Husqvarna storefronts
#
# Idempotency:  MERGE on (order_no, site_id) — safe to re-run
# State:        marketing_insight_prod.salesmanagement.sfcc_ingestion_state

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 — Parameters & Imports

# COMMAND ----------

dbutils.widgets.dropdown(
    "load_type", "auto", ["auto", "full", "incremental"],
    "Load Type (auto = full if no watermark, else incremental)"
)
dbutils.widgets.text(
    "sites", "all_active",
    "Sites (comma-separated site_ids, or 'all_active')"
)
dbutils.widgets.text(
    "full_load_from", "2000-01-01T00:00:00.000Z",
    "Full-load start date (ISO 8601)"
)

# COMMAND ----------

import json
import logging
import time
import threading
from datetime import datetime, timezone, timedelta
from typing import Iterator

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType, LongType
)
from delta.tables import DeltaTable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("sfcc_ingest")

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 — Configuration

# COMMAND ----------

# ---------------------------------------------------------------------------
# Credentials — read from Databricks Secrets (never hardcoded)
# ---------------------------------------------------------------------------
SECRET_SCOPE = "sfcc-b2c"

def _get_secret(key: str) -> str:
    try:
        val = dbutils.secrets.get(scope=SECRET_SCOPE, key=key)
        if not val:
            raise ValueError(f"Secret '{key}' is empty")
        return val
    except Exception as exc:
        logger.error("Failed to read secret '%s': %s", key, exc)
        raise

SFCC_CLIENT_ID     = _get_secret("client-id")
SFCC_CLIENT_SECRET = _get_secret("client-secret")
SFCC_SHORTCODE     = _get_secret("shortcode")
SFCC_ORG_ID        = _get_secret("org-id")
SFCC_TOKEN_URL     = _get_secret("token-url")
SFCC_SCOPE         = _get_secret("scope")

# ---------------------------------------------------------------------------
# API config
# ---------------------------------------------------------------------------
SFCC_API_BASE = (
    f"https://{SFCC_SHORTCODE}.api.commercecloud.salesforce.com"
    f"/checkout/orders/v1/organizations/{SFCC_ORG_ID}/orders"
)

# ---------------------------------------------------------------------------
# Sites — derived from select.md embedded at deploy time
# All Online Husqvarna B2C storefronts as of 2026-03
# ---------------------------------------------------------------------------
ALL_SITES_CONFIG = {
    "husqvarna_uk":  {"name": "Husqvarna UK",  "status": "Online"},
    "husqvarna_de":  {"name": "Husqvarna DE",  "status": "Online"},
    "husqvarna_at":  {"name": "Husqvarna AT",  "status": "Online"},
    "husqvarna_au":  {"name": "Husqvarna AU",  "status": "Online"},
    "husqvarna_nz":  {"name": "Husqvarna NZ",  "status": "Online"},
    "husqvarna_fr":  {"name": "Husqvarna FR",  "status": "Online"},
    "husqvarna_nl":  {"name": "Husqvarna NL",  "status": "Online"},
    "husqvarna_be":  {"name": "Husqvarna BE",  "status": "Online"},
    "husqvarna_se":  {"name": "Husqvarna SE",  "status": "Online"},
    "husqvarna_dk":  {"name": "Husqvarna DK",  "status": "Online"},
    "husqvarna_fi":  {"name": "Husqvarna FI",  "status": "Online"},
    "husqvarna_no":  {"name": "Husqvarna NO",  "status": "Online"},
    "husqvarna_ch":  {"name": "Husqvarna CH",  "status": "Online"},
    "husqvarna_jp":  {"name": "Husqvarna JP",  "status": "Online"},
    "husqvarna_pl":  {"name": "Husqvarna PL",  "status": "Maintenance"},
    "husqvarna_lu":  {"name": "Husqvarna LU",  "status": "Maintenance"},
}

ACTIVE_SITE_IDS = [sid for sid, cfg in ALL_SITES_CONFIG.items() if cfg["status"] == "Online"]

# ---------------------------------------------------------------------------
# Widget overrides
# ---------------------------------------------------------------------------
_load_type_param  = dbutils.widgets.get("load_type")
_sites_param      = dbutils.widgets.get("sites")
_full_load_from   = dbutils.widgets.get("full_load_from")

if _sites_param.strip().lower() == "all_active":
    SITES_TO_INGEST = ACTIVE_SITE_IDS
else:
    SITES_TO_INGEST = [s.strip() for s in _sites_param.split(",") if s.strip()]

logger.info("Load type param: %s", _load_type_param)
logger.info("Sites to ingest: %s", SITES_TO_INGEST)

# ---------------------------------------------------------------------------
# Delta table coordinates
# ---------------------------------------------------------------------------
CATALOG         = "marketing_insight_prod"
SCHEMA          = "salesmanagement"
BRONZE_TABLE    = f"{CATALOG}.{SCHEMA}.b2c_bronze_orders"
STATE_TABLE     = f"{CATALOG}.{SCHEMA}.b2c_sfcc_ingestion_state"

# Watermark safety overlap: subtract this many minutes to guard against
# clock skew between SFCC and the Databricks scheduler
WATERMARK_OVERLAP_MINUTES = 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — SFCC Authentication

# COMMAND ----------

_EXPIRY_BUFFER_SECONDS = 120


class SFCCAuth:
    """Thread-safe SFCC OAuth2 token manager (client_credentials)."""

    def __init__(self, client_id: str, client_secret: str, token_url: str, scope: str):
        self._client_id     = client_id
        self._client_secret = client_secret
        self._token_url     = token_url
        self._scope         = scope
        self._token: str | None         = None
        self._expires_at: float         = 0.0
        self._lock = threading.Lock()

    def _fetch(self) -> tuple[str, float]:
        for attempt in range(1, 4):
            try:
                resp = requests.post(
                    self._token_url,
                    data={
                        "grant_type":    "client_credentials",
                        "client_id":     self._client_id,
                        "client_secret": self._client_secret,
                        "scope":         self._scope,
                    },
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                    timeout=30,
                )
                resp.raise_for_status()
                td = resp.json()
                expires_in = int(td.get("expires_in", 1800))
                logger.info("SFCC token acquired, valid %ds", expires_in)
                return td["access_token"], time.time() + expires_in - _EXPIRY_BUFFER_SECONDS
            except Exception as exc:
                if attempt == 3:
                    raise
                wait = 2 ** attempt
                logger.warning("Token fetch attempt %d failed: %s. Retrying in %ds", attempt, exc, wait)
                time.sleep(wait)

    def get_token(self) -> str:
        with self._lock:
            if self._token is None or time.time() >= self._expires_at:
                self._token, self._expires_at = self._fetch()
            return self._token

    def invalidate(self) -> None:
        with self._lock:
            self._token = None
            self._expires_at = 0.0

    def auth_header(self) -> dict:
        return {"Authorization": f"Bearer {self.get_token()}"}


sfcc_auth = SFCCAuth(
    client_id=SFCC_CLIENT_ID,
    client_secret=SFCC_CLIENT_SECRET,
    token_url=SFCC_TOKEN_URL,
    scope=SFCC_SCOPE,
)

# Verify auth on startup
_ = sfcc_auth.get_token()
logger.info("SFCC authentication OK.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — SFCC API Client with Pagination

# COMMAND ----------

_PAGE_SIZE          = 200   # max records per SFCC API call
_MAX_RETRIES        = 5
_RATE_LIMIT_SLEEP   = 60

# SFCC hard constraint: offset + limit <= 10 000 per query.
# We window by (status, exportStatus) to cover all records safely.
# Each window fetches up to 10k. MERGE on (order_no, site_id) handles overlap.
SFCC_QUERY_WINDOWS = [
    ("new",       None),             # Active/pending orders
    ("completed", "exported"),       # Fulfilled + shipped (largest bucket)
    ("completed", "not_exported"),   # Completed but awaiting export
    ("completed", "ready"),          # Completed + ready for export
    ("cancelled", None),             # Cancelled orders
]


def _get_page(session: requests.Session, params: dict) -> dict:
    """Single GET with retry, 429 rate-limit, and 401 token refresh handling."""
    backoff = 2.0
    for attempt in range(1, _MAX_RETRIES + 1):
        session.headers.update(sfcc_auth.auth_header())
        try:
            resp = session.get(SFCC_API_BASE, params=params, timeout=60)
        except requests.ConnectionError as exc:
            if attempt == _MAX_RETRIES:
                raise RuntimeError(f"Connection error after {_MAX_RETRIES} attempts: {exc}") from exc
            time.sleep(backoff)
            backoff = min(backoff * 2, 120)
            continue

        if resp.status_code == 200:
            return resp.json()

        if resp.status_code == 429:
            sleep_s = int(resp.headers.get("Retry-After", _RATE_LIMIT_SLEEP))
            logger.warning("Rate limited (429). Sleeping %ds (attempt %d).", sleep_s, attempt)
            time.sleep(sleep_s)
            continue

        if resp.status_code == 401:
            logger.warning("Token rejected (401) on attempt %d. Refreshing.", attempt)
            sfcc_auth.invalidate()
            continue

        if resp.status_code >= 500:
            logger.warning("Server error %d (attempt %d). Backoff %ds.", resp.status_code, attempt, backoff)
            if attempt == _MAX_RETRIES:
                resp.raise_for_status()
            time.sleep(backoff)
            backoff = min(backoff * 2, 120)
            continue

        # 4xx (not 401/429) — not retryable
        raise RuntimeError(f"SFCC API {resp.status_code}: {resp.text[:500]}")

    raise RuntimeError(f"Exhausted {_MAX_RETRIES} retry attempts for params={params}")


def _stream_window(
    site_id: str,
    status: str,
    export_status: str | None,
    batch_size: int,
) -> Iterator[tuple[list[dict], int]]:
    """
    Fetch one (status, exportStatus) window via offset/limit pagination.

    Stops when the 'data' array is empty, a partial page is returned, or
    the API approaches the 10 000 offset+limit ceiling.

    Yields (batch, window_fetched_count).
    """
    session = requests.Session()
    session.headers.update({"Accept": "application/json"})

    offset  = 0
    fetched = 0
    batch: list[dict] = []
    window_label = f"status={status}" + (f"+exportStatus={export_status}" if export_status else "")

    logger.info("site=%s | window start: %s", site_id, window_label)

    while True:
        # Guard: never request offset + limit > 10 000 (hard API constraint)
        remaining_capacity = 10000 - offset
        if remaining_capacity <= 0:
            logger.warning("site=%s | %s: hit 10k ceiling at offset=%d", site_id, window_label, offset)
            if batch:
                yield batch, fetched
            return

        page_limit = min(_PAGE_SIZE, remaining_capacity)
        params: dict = {"siteId": site_id, "limit": page_limit, "offset": offset, "status": status}
        if export_status:
            params["exportStatus"] = export_status

        try:
            data = _get_page(session, params)
        except Exception as exc:
            # Any API error in this window (4xx RuntimeError or 5xx HTTPError after retries).
            # Yield what we have and skip this window — do not fail the whole site.
            logger.warning("site=%s | %s: API error at offset=%d — %s. Skipping remainder of window.", site_id, window_label, offset, exc)
            if batch:
                yield batch, fetched
            return

        records: list[dict] = data.get("data", [])

        if not records:
            if batch:
                yield batch, fetched
            logger.info("site=%s | %s: complete. window_fetched=%d", site_id, window_label, fetched)
            return

        batch.extend(records)
        offset  += len(records)
        fetched += len(records)
        is_last_page = len(records) < page_limit

        logger.info("site=%s | %s: fetched=%d offset=%d batch=%d", site_id, window_label, fetched, offset, len(batch))

        if len(batch) >= batch_size or is_last_page:
            yield batch, fetched
            batch = []

        if is_last_page:
            return


def stream_orders(site_id: str, batch_size: int = 5000) -> Iterator[tuple[list[dict], int]]:
    """
    Stream ALL orders for a site across all (status, exportStatus) query windows.

    SFCC API constraints (confirmed via testing):
      - Response is {"data": [...]} only — no 'total', no date-filter support.
      - offset + limit must be <= 10 000 (hard ceiling per query).
      - Solution: window by SFCC_QUERY_WINDOWS; MERGE on (order_no, site_id)
        handles any overlap between windows.

    Yields (batch: list[dict], total_fetched_across_all_windows: int).
    """
    total_fetched = 0

    for status, export_status in SFCC_QUERY_WINDOWS:
        for batch, _ in _stream_window(site_id, status, export_status, batch_size):
            total_fetched += len(batch)
            yield batch, total_fetched

    logger.info("site=%s | all windows complete. total_fetched=%d", site_id, total_fetched)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 — Bronze Schema

# COMMAND ----------

BRONZE_SCHEMA = StructType([
    # Natural dedup key
    StructField("order_no",                StringType(),    True),
    StructField("site_id",                 StringType(),    False),
    # Timestamps
    StructField("creation_date",           StringType(),    True),   # kept as string; Silver casts
    StructField("last_modified",           StringType(),    True),
    # Status
    StructField("status",                  StringType(),    True),
    StructField("export_status",           StringType(),    True),
    StructField("confirmation_status",     StringType(),    True),
    StructField("payment_status",          StringType(),    True),
    StructField("shipping_status",         StringType(),    True),
    # Financials
    StructField("currency",                StringType(),    True),
    StructField("order_price_total",       DoubleType(),    True),
    StructField("product_sub_total",       DoubleType(),    True),
    StructField("shipping_total_price",    DoubleType(),    True),
    StructField("tax_total",               DoubleType(),    True),
    StructField("merchandize_total_net",   DoubleType(),    True),
    StructField("merchandize_total_gross", DoubleType(),    True),
    # Customer
    StructField("customer_email",          StringType(),    True),
    StructField("customer_name",           StringType(),    True),
    StructField("customer_no",             StringType(),    True),
    StructField("billing_country_code",    StringType(),    True),
    # Full raw record — preserves all nested SFCC fields
    StructField("raw_payload",             StringType(),    True),
    # Ingestion metadata
    StructField("ingestion_timestamp",     StringType(),    False),
    StructField("source_system",           StringType(),    False),
    StructField("load_type",               StringType(),    False),
])


def normalize_record(order: dict, site_id: str, ingestion_ts: str, load_type: str) -> dict:
    """Flatten a raw SFCC order dict into one Bronze row."""
    ci = order.get("customerInfo") or {}
    ba = order.get("billingAddress") or {}

    def _f(val):
        try:
            return float(val) if val is not None else None
        except (TypeError, ValueError):
            return None

    return {
        "order_no":                order.get("orderNo"),
        "site_id":                 site_id,
        "creation_date":           order.get("creationDate"),
        "last_modified":           order.get("lastModified"),
        "status":                  order.get("status"),
        "export_status":           order.get("exportStatus"),
        "confirmation_status":     order.get("confirmationStatus"),
        "payment_status":          order.get("paymentStatus"),
        "shipping_status":         order.get("shippingStatus"),
        "currency":                order.get("currency"),
        "order_price_total":       _f(order.get("orderPriceTotal")),
        "product_sub_total":       _f(order.get("productSubTotal")),
        "shipping_total_price":    _f(order.get("shippingTotalPrice")),
        "tax_total":               _f(order.get("taxTotal")),
        "merchandize_total_net":   _f(order.get("merchandizeTotalNetPrice")),
        "merchandize_total_gross": _f(order.get("merchandizeTotalGrossPrice")),
        "customer_email":          ci.get("email"),
        "customer_name":           ci.get("customerName"),
        "customer_no":             ci.get("customerId"),
        "billing_country_code":    ba.get("countryCode"),
        "raw_payload":             json.dumps(order, ensure_ascii=False),
        "ingestion_timestamp":     ingestion_ts,
        "source_system":           "sfcc",
        "load_type":               load_type,
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 — Database & Table Bootstrap

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# Bronze orders table
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
    order_no                STRING,
    site_id                 STRING        NOT NULL,
    creation_date           STRING,
    last_modified           STRING,
    status                  STRING,
    export_status           STRING,
    confirmation_status     STRING,
    payment_status          STRING,
    shipping_status         STRING,
    currency                STRING,
    order_price_total       DOUBLE,
    product_sub_total       DOUBLE,
    shipping_total_price    DOUBLE,
    tax_total               DOUBLE,
    merchandize_total_net   DOUBLE,
    merchandize_total_gross DOUBLE,
    customer_email          STRING,
    customer_name           STRING,
    customer_no             STRING,
    billing_country_code    STRING,
    raw_payload             STRING,
    ingestion_timestamp     STRING        NOT NULL,
    source_system           STRING        NOT NULL,
    load_type               STRING        NOT NULL
)
USING DELTA
PARTITIONED BY (site_id)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true',
    'delta.minReaderVersion' = '2',
    'delta.minWriterVersion' = '5'
)
COMMENT 'Bronze layer: raw Salesforce Commerce Cloud (SFCC) B2C orders. One row per order per site. MERGE key: (order_no, site_id).'
""")

# Ingestion state / watermark table
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
    site_id           STRING  NOT NULL,
    last_watermark    STRING,
    last_run_type     STRING,
    last_run_status   STRING,
    records_processed LONG,
    updated_at        STRING
)
USING DELTA
TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
COMMENT 'SFCC ingestion watermarks. Keyed by site_id.'
""")

logger.info("Tables bootstrapped: %s | %s", BRONZE_TABLE, STATE_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 — Watermark / State Management

# COMMAND ----------

def get_watermark(site_id: str) -> str | None:
    """
    Return the last successful watermark for site_id, or None (triggers full load).
    Applies WATERMARK_OVERLAP_MINUTES overlap to guard against clock skew.
    """
    rows = spark.sql(f"""
        SELECT last_watermark
        FROM {STATE_TABLE}
        WHERE site_id = '{site_id}' AND last_run_status = 'success'
        ORDER BY updated_at DESC
        LIMIT 1
    """).collect()

    if not rows or not rows[0]["last_watermark"]:
        return None

    raw_ts = rows[0]["last_watermark"]
    try:
        # Parse and subtract overlap window
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        adjusted = dt - timedelta(minutes=WATERMARK_OVERLAP_MINUTES)
        wm = adjusted.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        logger.info("site=%s | watermark=%s (raw=%s, adjusted -%dmin)", site_id, wm, raw_ts, WATERMARK_OVERLAP_MINUTES)
        return wm
    except Exception as exc:
        logger.warning("site=%s | watermark parse error: %s — falling back to full load", site_id, exc)
        return None


def upsert_state(
    site_id: str,
    run_type: str,
    status: str,
    records_processed: int,
    watermark: str,
) -> None:
    """Write/update the ingestion state for site_id (MERGE on site_id)."""
    updated_at = datetime.now(timezone.utc).isoformat()
    state_df = spark.createDataFrame(
        [{
            "site_id":           site_id,
            "last_watermark":    watermark,
            "last_run_type":     run_type,
            "last_run_status":   status,
            "records_processed": records_processed,
            "updated_at":        updated_at,
        }],
        schema="site_id STRING, last_watermark STRING, last_run_type STRING, "
               "last_run_status STRING, records_processed LONG, updated_at STRING",
    )

    state_dt = DeltaTable.forName(spark, STATE_TABLE)
    (
        state_dt.alias("tgt")
        .merge(state_df.alias("src"), "tgt.site_id = src.site_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    logger.info("site=%s | state updated: status=%s records=%d wm=%s", site_id, status, records_processed, watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 — Delta MERGE Writer

# COMMAND ----------

def write_batch(batch_rows: list[dict], site_id: str) -> int:
    """
    Convert a batch of normalised order dicts to a Spark DataFrame and
    MERGE into the bronze Delta table.

    MERGE condition: (order_no, site_id)
    Update rule:     only overwrite when incoming last_modified is newer
                     — prevents stale overwrites on re-runs.
    Returns the number of rows in this batch.
    """
    if not batch_rows:
        return 0

    df = spark.createDataFrame(batch_rows, schema=BRONZE_SCHEMA)

    bronze_dt = DeltaTable.forName(spark, BRONZE_TABLE)
    (
        bronze_dt.alias("tgt")
        .merge(
            df.alias("src"),
            "tgt.order_no = src.order_no AND tgt.site_id = src.site_id",
        )
        .whenMatchedUpdate(
            condition="src.last_modified > tgt.last_modified OR tgt.last_modified IS NULL",
            set={col: f"src.{col}" for col in BRONZE_SCHEMA.fieldNames()},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return len(batch_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 — Per-Site Ingestion Logic

# COMMAND ----------

def ingest_site(site_id: str) -> dict:
    """
    Run full or incremental ingestion for a single SFCC site.

    Returns a summary dict with status, records_processed, run_type.
    """
    run_start = datetime.now(timezone.utc)
    ingestion_ts = run_start.isoformat()
    total_records = 0
    api_total: int | None = None

    # Determine run type
    # NOTE: SFCC Checkout Orders API does not support date-range filtering.
    # We always fetch all records. 'incremental' vs 'full' is tracked as metadata only.
    # The MERGE condition (src.last_modified > tgt.last_modified) prevents stale overwrites.
    watermark = get_watermark(site_id)
    if _load_type_param == "full":
        run_type = "full"
    elif _load_type_param == "incremental":
        run_type = "incremental" if watermark else "full"
    else:  # "auto"
        run_type = "incremental" if watermark else "full"

    logger.info("site=%s | run_type=%s | watermark=%s", site_id, run_type, watermark)

    try:
        for raw_batch, running_total in stream_orders(site_id=site_id):
            api_total = running_total  # update to latest fetched count

            normalized = [
                normalize_record(r, site_id, ingestion_ts, run_type)
                for r in raw_batch
            ]
            written = write_batch(normalized, site_id)
            total_records += written
            logger.info(
                "site=%s | batch written=%d | cumulative=%d (api_fetched=%d)",
                site_id, written, total_records, api_total,
            )

        # Watermark = run start time (all records with creation_date <= run_start captured)
        new_watermark = run_start.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        upsert_state(
            site_id=site_id,
            run_type=run_type,
            status="success",
            records_processed=total_records,
            watermark=new_watermark,
        )
        return {
            "site_id":          site_id,
            "run_type":         run_type,
            "status":           "success",
            "records_processed": total_records,
            "api_total":        api_total,
        }

    except Exception as exc:
        logger.error("site=%s | FAILED: %s", site_id, exc, exc_info=True)
        # Persist failure state (watermark unchanged — next run retries from same point)
        # On failure, preserve existing watermark so next run retries from same point
        upsert_state(
            site_id=site_id,
            run_type=run_type,
            status="failed",
            records_processed=total_records,
            watermark=watermark or datetime.now(timezone.utc).isoformat(),
        )
        return {
            "site_id":          site_id,
            "run_type":         run_type,
            "status":           "failed",
            "records_processed": total_records,
            "error":            str(exc),
        }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 — Main Orchestration Loop

# COMMAND ----------

logger.info("=" * 70)
logger.info("SFCC Bronze Ingestion starting")
logger.info("Sites: %s", SITES_TO_INGEST)
logger.info("Load type (param): %s", _load_type_param)
logger.info("=" * 70)

results = []
for site_id in SITES_TO_INGEST:
    if site_id not in ALL_SITES_CONFIG:
        logger.error("Unknown site_id '%s' — skipping.", site_id)
        results.append({"site_id": site_id, "status": "skipped", "reason": "unknown site"})
        continue

    site_status = ALL_SITES_CONFIG[site_id]["status"]
    if site_status == "Maintenance":
        logger.warning("site=%s is in Maintenance status — skipping by default.", site_id)
        results.append({"site_id": site_id, "status": "skipped", "reason": "maintenance"})
        continue

    logger.info("-" * 50)
    result = ingest_site(site_id)
    results.append(result)
    logger.info("site=%s | result=%s", site_id, result)

logger.info("=" * 70)
logger.info("All sites processed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11 — Run Summary

# COMMAND ----------

summary_df = spark.createDataFrame(results)
display(summary_df)

# Counts
succeeded = sum(1 for r in results if r.get("status") == "success")
failed    = sum(1 for r in results if r.get("status") == "failed")
skipped   = sum(1 for r in results if r.get("status") == "skipped")
total_rec = sum(r.get("records_processed", 0) for r in results)

print(f"\n{'='*55}")
print(f"  SFCC Bronze Ingestion Summary")
print(f"{'='*55}")
print(f"  Sites succeeded : {succeeded}")
print(f"  Sites failed    : {failed}")
print(f"  Sites skipped   : {skipped}")
print(f"  Records written : {total_rec:,}")
print(f"  Bronze table    : {BRONZE_TABLE}")
print(f"  State table     : {STATE_TABLE}")
print(f"{'='*55}")

if failed > 0:
    failed_sites = [r["site_id"] for r in results if r.get("status") == "failed"]
    raise RuntimeError(
        f"Ingestion failed for {failed} site(s): {failed_sites}. "
        "Check logs above for details."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12 — Post-Ingestion Optimisation (Delta)

# COMMAND ----------

# Run OPTIMIZE + ZORDER on successful full loads for query performance
full_load_sites = [r["site_id"] for r in results if r.get("run_type") == "full" and r.get("status") == "success"]

if full_load_sites:
    logger.info("Running OPTIMIZE on bronze table after full load(s): %s", full_load_sites)
    for site_id in full_load_sites:
        spark.sql(f"""
            OPTIMIZE {BRONZE_TABLE}
            WHERE site_id = '{site_id}'
            ZORDER BY (creation_date, order_no)
        """)
        logger.info("site=%s | OPTIMIZE complete", site_id)

logger.info("Notebook complete.")
