"""
High-level extraction orchestration.

Decides full vs incremental load, normalises raw SFCC order records into a
canonical Bronze schema, and yields memory-safe batches for Spark ingestion.
"""
import json
import logging
from datetime import datetime, timezone
from typing import Iterator

from sfcc.client import SFCCClient

logger = logging.getLogger(__name__)

# Start date for a full historical load (covers all Husqvarna Commerce history)
FULL_LOAD_FROM = "2000-01-01T00:00:00.000Z"


def normalize_order(
    order: dict,
    site_id: str,
    ingestion_ts: str,
    load_type: str,
) -> dict:
    """
    Flatten an SFCC order record into a canonical Bronze row.

    Key design decisions:
    - All scalar top-level fields are extracted and type-coerced for queryability.
    - raw_payload stores the complete original JSON so no data is lost.
    - Nested objects (shipments, productItems, etc.) live in raw_payload only;
      Silver/Gold layers will explode them as needed.
    - order_no + site_id form the natural dedup key for MERGE operations.
    """
    customer_info = order.get("customerInfo") or {}
    billing = order.get("billingAddress") or {}

    def _safe_float(val) -> float | None:
        try:
            return float(val) if val is not None else None
        except (TypeError, ValueError):
            return None

    return {
        # --- Natural key ---
        "order_no":               order.get("orderNo"),
        "site_id":                site_id,
        # --- Timestamps ---
        "creation_date":          order.get("creationDate"),
        "last_modified":          order.get("lastModified"),
        # --- Status flags ---
        "status":                 order.get("status"),
        "export_status":          order.get("exportStatus"),
        "confirmation_status":    order.get("confirmationStatus"),
        "payment_status":         order.get("paymentStatus"),
        "shipping_status":        order.get("shippingStatus"),
        # --- Financials ---
        "currency":               order.get("currency"),
        "order_price_total":      _safe_float(order.get("orderPriceTotal")),
        "product_sub_total":      _safe_float(order.get("productSubTotal")),
        "shipping_total_price":   _safe_float(order.get("shippingTotalPrice")),
        "tax_total":              _safe_float(order.get("taxTotal")),
        "merchandize_total_net":  _safe_float(order.get("merchandizeTotalNetPrice")),
        "merchandize_total_gross": _safe_float(order.get("merchandizeTotalGrossPrice")),
        # --- Customer ---
        "customer_email":         customer_info.get("email"),
        "customer_name":          customer_info.get("customerName"),
        "customer_no":            customer_info.get("customerId"),
        "billing_country_code":   billing.get("countryCode"),
        # --- Raw payload (full record) ---
        "raw_payload":            json.dumps(order, ensure_ascii=False),
        # --- Ingestion metadata ---
        "ingestion_timestamp":    ingestion_ts,
        "source_system":          "sfcc",
        "load_type":              load_type,
    }


class OrderExtractor:
    """
    Orchestrates full and incremental order extractions for a single site.

    Yields normalized record batches and the API-reported total count so callers
    can track progress and write Spark DataFrames in bounded chunks.
    """

    def __init__(self, client: SFCCClient):
        self._client = client

    def full_load(self, site_id: str) -> Iterator[tuple[list[dict], int]]:
        """
        Yield all historical orders for site_id.

        Yields:
            (normalized_batch: list[dict], total_count: int)
        """
        ingestion_ts = datetime.now(timezone.utc).isoformat()
        logger.info("Site %s: starting FULL load from %s", site_id, FULL_LOAD_FROM)

        for raw_batch, total in self._client.stream_orders(
            site_id=site_id,
            from_date=FULL_LOAD_FROM,
        ):
            normalized = [
                normalize_order(r, site_id, ingestion_ts, "full")
                for r in raw_batch
            ]
            yield normalized, total

    def incremental_load(
        self, site_id: str, watermark: str
    ) -> Iterator[tuple[list[dict], int]]:
        """
        Yield orders created/modified since the watermark timestamp.

        The watermark must be an ISO 8601 string (e.g. '2024-03-01T06:00:00.000Z').
        A small overlap window is recommended at the call site (subtract ~5 min)
        to guard against clock skew between SFCC and the scheduler.

        Yields:
            (normalized_batch: list[dict], total_count: int)
        """
        ingestion_ts = datetime.now(timezone.utc).isoformat()
        logger.info("Site %s: starting INCREMENTAL load from watermark=%s", site_id, watermark)

        for raw_batch, total in self._client.stream_orders(
            site_id=site_id,
            from_date=watermark,
        ):
            normalized = [
                normalize_order(r, site_id, ingestion_ts, "incremental")
                for r in raw_batch
            ]
            yield normalized, total
