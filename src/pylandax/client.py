from __future__ import annotations

import os
import time
from typing import Any

import requests

from ._resources import Resources
from .exceptions import LandaxAuthError, LandaxError

API_VERSION = "v32"


class Client(Resources):
    """Landax API client. Each resource is an attribute, e.g. `client.incidents`."""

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
        self._init_resources()

    @classmethod
    def from_env(cls, prefix: str = "LANDAX_", **kwargs: Any) -> Client:
        """Build a client from LANDAX_URL, LANDAX_USERNAME, LANDAX_PASSWORD, LANDAX_CLIENT_ID and LANDAX_CLIENT_SECRET."""
        names = ["url", "username", "password", "client_id", "client_secret"]
        missing = [
            prefix + n.upper() for n in names if not os.getenv(prefix + n.upper())
        ]
        if missing:
            raise LandaxError(f"Missing environment variables: {', '.join(missing)}")
        return cls(**{n: os.environ[prefix + n.upper()] for n in names}, **kwargs)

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
        attempt = 0
        while True:
            response = self.session.request(
                method, url, **{**kwargs, "headers": headers}
            )
            if response.status_code != 429 or attempt >= self.max_retries:
                return response
            time.sleep(float(response.headers.get("Retry-After") or 2**attempt))
            attempt += 1
