"""
SFCC Orders REST API client.

Handles all HTTP concerns: pagination, retries, 429 rate-limit backoff,
and 401 token refresh.  Yields data in memory-safe streaming batches.

API Reference:
  GET /checkout/orders/v1/organizations/{org_id}/orders
  Params: siteId, limit, offset, from (ISO date), to (ISO date)
  Response: { total: int, count: int, offset: int, data: [...] }
"""
import logging
import time
from typing import Iterator

import requests
from sfcc.auth import SFCCAuth

logger = logging.getLogger(__name__)

_API_PAGE_SIZE = 200        # max records per SFCC API call
_RATE_LIMIT_DEFAULT_SLEEP = 60  # seconds to sleep on 429 when no Retry-After header
_MAX_RETRY_ATTEMPTS = 5


class SFCCAPIError(Exception):
    """Raised when the SFCC API returns a non-retryable error."""


class SFCCClient:
    """
    Low-level SFCC Orders API client.

    Thread-safe: reuses a requests.Session, but token refresh is coordinated
    by the shared SFCCAuth instance.
    """

    def __init__(self, auth: SFCCAuth, base_url: str):
        self._auth = auth
        self._base_url = base_url
        self._session = requests.Session()
        self._session.headers.update({"Accept": "application/json"})

    def _get_page(self, params: dict) -> dict:
        """
        Execute a single GET request with full retry / rate-limit handling.

        Handles:
          - 429: sleep Retry-After seconds, then retry
          - 401: force token refresh, then retry
          - 5xx: exponential backoff retries
          - Other 4xx: raise immediately (not retryable)
        """
        backoff = 2.0
        for attempt in range(1, _MAX_RETRY_ATTEMPTS + 1):
            self._session.headers.update(self._auth.get_auth_header())
            try:
                resp = self._session.get(self._base_url, params=params, timeout=60)
            except requests.ConnectionError as exc:
                logger.warning("Connection error (attempt %d/%d): %s", attempt, _MAX_RETRY_ATTEMPTS, exc)
                if attempt == _MAX_RETRY_ATTEMPTS:
                    raise
                time.sleep(backoff)
                backoff = min(backoff * 2, 120)
                continue

            if resp.status_code == 200:
                return resp.json()

            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", _RATE_LIMIT_DEFAULT_SLEEP))
                logger.warning(
                    "Rate limited (429) on attempt %d. Sleeping %ds.", attempt, retry_after
                )
                time.sleep(retry_after)
                continue

            if resp.status_code == 401:
                logger.warning("Token rejected (401) on attempt %d, forcing refresh.", attempt)
                self._auth.invalidate()
                continue

            if resp.status_code >= 500:
                logger.warning(
                    "Server error %d on attempt %d. Backing off %ds.",
                    resp.status_code, attempt, backoff,
                )
                if attempt == _MAX_RETRY_ATTEMPTS:
                    resp.raise_for_status()
                time.sleep(backoff)
                backoff = min(backoff * 2, 120)
                continue

            # 4xx (not 401/429): not retryable
            raise SFCCAPIError(
                f"SFCC API error {resp.status_code}: {resp.text[:500]}"
            )

        raise SFCCAPIError(f"Exhausted {_MAX_RETRY_ATTEMPTS} attempts for params={params}")

    def stream_orders(
        self,
        site_id: str,
        batch_size: int = 5000,
        from_date: str | None = None,
        to_date: str | None = None,
    ) -> Iterator[tuple[list[dict], int]]:
        """
        Stream all orders for a site, yielding memory-bounded batches.

        Paginates transparently using offset/limit until all records are fetched.

        Args:
            site_id:    SFCC site ID (e.g. 'husqvarna_se')
            batch_size: Records to accumulate before yielding (default 5 000)
            from_date:  ISO 8601 lower bound on order creation date (inclusive)
            to_date:    ISO 8601 upper bound (defaults to server-side 'now')

        Yields:
            (batch: list[dict], total_count: int)
            total_count is stable after the first yield.
        """
        offset = 0
        total: int | None = None
        fetched = 0
        batch: list[dict] = []

        logger.info(
            "Starting order stream: site=%s from=%s to=%s",
            site_id, from_date, to_date,
        )

        while total is None or offset < total:
            params: dict = {
                "siteId": site_id,
                "limit": _API_PAGE_SIZE,
                "offset": offset,
            }
            if from_date:
                params["from"] = from_date
            if to_date:
                params["to"] = to_date

            data = self._get_page(params)

            if total is None:
                total = int(data.get("total", 0))
                logger.info("Site %s: API reports total=%d records", site_id, total)
                if total == 0:
                    logger.info("Site %s: nothing to fetch.", site_id)
                    return

            records: list[dict] = data.get("data", [])
            if not records:
                # Guard: API returned an empty page before reaching total
                logger.warning(
                    "Site %s: empty page at offset=%d (total=%d). Stopping early.",
                    site_id, offset, total,
                )
                break

            batch.extend(records)
            offset += len(records)
            fetched += len(records)

            logger.debug(
                "Site %s: offset=%d fetched=%d/%d (%.1f%%)",
                site_id, offset, fetched, total, 100 * fetched / total,
            )

            if len(batch) >= batch_size or offset >= total:
                yield batch, total
                batch = []

        logger.info("Site %s: stream complete. Fetched %d records.", site_id, fetched)
