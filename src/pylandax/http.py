from __future__ import annotations

import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

import requests

from .exceptions import LandaxAuthError, LandaxConnectionError, LandaxError

API_VERSION = "v32"
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
MAX_RETRY_WAIT = 60.0


class Http:
    """Authenticated transport behind `Client`: login, token refresh and retries."""

    def __init__(
        self,
        url: str,
        username: str,
        password: str,
        client_id: str,
        client_secret: str,
        *,
        timeout: float = 120,
        max_retries: int = 5,
        session: requests.Session | None = None,
    ) -> None:
        if "://" not in url:
            url = "https://" + url
        self.base_url = url.rstrip("/") + "/"
        self.api_url = f"{self.base_url}api/{API_VERSION}/"
        self.timeout = timeout
        self.max_retries = max_retries
        self.session = session or requests.Session()
        self._host = urlsplit(self.base_url).netloc
        self._credentials = {
            "client_id": client_id,
            "client_secret": client_secret,
            "username": username,
            "password": password,
        }
        self._token: str | None = None
        self._token_expires = 0.0

    def close(self) -> None:
        self.session.close()

    def authenticate(self) -> None:
        # Getting a token changes nothing server-side, so it retries like a read.
        response = self._send(
            "POST",
            self.base_url + "authenticate/token?grant_type=password",
            {"json": self._credentials, "timeout": self.timeout},
            idempotent=True,
        )
        if response.status_code in (400, 401, 403):
            raise LandaxAuthError(
                f"Authentication failed with {response.status_code}: {response.text[:500]}",
                status_code=response.status_code,
                response=response,
            )
        if not response.ok:
            raise LandaxError.from_response(response)
        token = self.json(response)
        if "access_token" not in token:
            raise LandaxAuthError(
                "Authentication response has no access_token", response=response
            )
        self._token = token["access_token"]
        # Refresh a few minutes early so long uploads don't hit an expired token.
        self._token_expires = time.monotonic() + token.get("expires_in", 3600) - 300

    def request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        """Send an authenticated request. `path` is relative to the API root or an absolute Landax URL."""
        url = path if "://" in path else self.api_url + path.lstrip("/")
        if urlsplit(url).netloc != self._host:
            raise LandaxError(f"refusing to send credentials to {urlsplit(url).netloc}")
        kwargs.setdefault("timeout", self.timeout)
        if self._token is None or time.monotonic() > self._token_expires:
            self.authenticate()
        idempotent = method.upper() in IDEMPOTENT_METHODS
        response = self._send(method, url, self._with_token(kwargs), idempotent)
        if response.status_code == 401:
            self.authenticate()
            response = self._send(method, url, self._with_token(kwargs), idempotent)
        if not response.ok:
            raise LandaxError.from_response(response)
        return response

    @staticmethod
    def json(response: requests.Response) -> Any:
        try:
            return response.json()
        except ValueError:
            raise LandaxError(
                f"{urlsplit(response.url).path} returned {response.status_code} without JSON: {response.text[:200]}",
                status_code=response.status_code,
                response=response,
            ) from None

    def _with_token(self, kwargs: dict) -> dict:
        headers = {
            **kwargs.get("headers", {}),
            "Authorization": f"Bearer {self._token}",
        }
        return {**kwargs, "headers": headers}

    def _send(
        self, method: str, url: str, kwargs: dict, idempotent: bool
    ) -> requests.Response:
        # A POST that failed server-side may still have created the record.
        attempt = 0
        while True:
            try:
                response = self.session.request(method, url, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as e:
                if not idempotent or attempt >= self.max_retries:
                    raise LandaxConnectionError(
                        f"{method} {urlsplit(url).path} failed: {e}"
                    ) from e
                time.sleep(min(2**attempt, MAX_RETRY_WAIT))
                attempt += 1
                continue
            retry = response.status_code == 429 or (
                idempotent and response.status_code >= 500
            )
            if not retry or attempt >= self.max_retries:
                return response
            time.sleep(_retry_wait(response, attempt))
            attempt += 1


def _retry_wait(response: requests.Response, attempt: int) -> float:
    header = response.headers.get("Retry-After")
    wait = float(2**attempt)
    if header:
        try:
            wait = float(header)
        except ValueError:
            try:
                wait = (
                    parsedate_to_datetime(header) - datetime.now(UTC)
                ).total_seconds()
            except TypeError, ValueError:
                pass
    return min(max(wait, 0.0), MAX_RETRY_WAIT)
