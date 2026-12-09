from __future__ import annotations

import time
from typing import Any

import requests

from .exceptions import LandaxAuthError, LandaxError

API_VERSION = "v32"
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})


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
        self._credentials = {
            "client_id": client_id,
            "client_secret": client_secret,
            "username": username,
            "password": password,
        }
        self._token: str | None = None
        self._token_expires = 0.0

    def authenticate(self) -> None:
        response = self.session.post(
            self.base_url + "authenticate/token?grant_type=password",
            json=self._credentials,
            timeout=self.timeout,
        )
        if not response.ok or "access_token" not in response.text:
            raise LandaxAuthError(
                f"Authentication failed with {response.status_code}: {response.text[:500]}",
                status_code=response.status_code,
                response=response,
            )
        token = response.json()
        self._token = token["access_token"]
        # Refresh a few minutes early so long uploads don't hit an expired token.
        self._token_expires = time.monotonic() + token.get("expires_in", 3600) - 300

    def request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        """Send an authenticated request. `path` is relative to the API root or an absolute URL."""
        url = path if path.startswith("http") else self.api_url + path.lstrip("/")
        kwargs.setdefault("timeout", self.timeout)
        if self._token is None or time.monotonic() > self._token_expires:
            self.authenticate()
        response = self._send(method, url, kwargs)
        if response.status_code == 401:
            self.authenticate()
            response = self._send(method, url, kwargs)
        if not response.ok:
            raise LandaxError.from_response(response)
        return response

    def _send(self, method: str, url: str, kwargs: dict) -> requests.Response:
        headers = {
            **kwargs.get("headers", {}),
            "Authorization": f"Bearer {self._token}",
        }
        # A POST that failed server-side may still have created the record.
        idempotent = method.upper() in IDEMPOTENT_METHODS
        attempt = 0
        while True:
            try:
                response = self.session.request(
                    method, url, **{**kwargs, "headers": headers}
                )
            except requests.ConnectionError, requests.Timeout:
                if not idempotent or attempt >= self.max_retries:
                    raise
                time.sleep(2**attempt)
                attempt += 1
                continue
            retry = response.status_code == 429 or (
                idempotent and response.status_code >= 500
            )
            if not retry or attempt >= self.max_retries:
                return response
            time.sleep(float(response.headers.get("Retry-After") or 2**attempt))
            attempt += 1
