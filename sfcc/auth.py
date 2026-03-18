"""
SFCC OAuth2 token management.

Uses client_credentials grant against the Demandware SSO endpoint.
Token is cached in memory and automatically refreshed 2 minutes before expiry.
Thread-safe via threading.Lock.
"""
import logging
import time
import threading
from dataclasses import dataclass

import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

logger = logging.getLogger(__name__)

_EXPIRY_BUFFER_SECONDS = 120  # refresh window before actual expiry


@dataclass
class _TokenCache:
    access_token: str
    expires_at: float  # Unix timestamp


class SFCCAuth:
    """
    Thread-safe SFCC OAuth2 token manager.

    Usage:
        auth = SFCCAuth(client_id, client_secret, token_url, scope)
        headers = auth.get_auth_header()
    """

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        token_url: str,
        scope: str,
    ):
        self._client_id = client_id
        self._client_secret = client_secret
        self._token_url = token_url
        self._scope = scope
        self._cache: _TokenCache | None = None
        self._lock = threading.Lock()

    @retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=2, max=60),
        retry=retry_if_exception_type(requests.RequestException),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )
    def _fetch_token(self) -> _TokenCache:
        logger.info("Fetching new SFCC access token from %s", self._token_url)
        resp = requests.post(
            self._token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
                "scope": self._scope,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=30,
        )
        resp.raise_for_status()
        token_data = resp.json()
        expires_in = int(token_data.get("expires_in", 1800))
        cache = _TokenCache(
            access_token=token_data["access_token"],
            expires_at=time.time() + expires_in - _EXPIRY_BUFFER_SECONDS,
        )
        logger.info("SFCC token acquired, valid for ~%ds", expires_in)
        return cache

    def get_token(self) -> str:
        """Return a valid access token, refreshing if necessary."""
        with self._lock:
            if self._cache is None or time.time() >= self._cache.expires_at:
                self._cache = self._fetch_token()
            return self._cache.access_token

    def invalidate(self) -> None:
        """Force token invalidation (e.g. on 401 response)."""
        with self._lock:
            self._cache = None

    def get_auth_header(self) -> dict:
        """Return the Authorization header dict for use in requests."""
        return {"Authorization": f"Bearer {self.get_token()}"}
