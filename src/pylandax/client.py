from __future__ import annotations

import os
from typing import Any

import requests

from ._resources import Resources
from .exceptions import LandaxError
from .http import API_VERSION, Http

__all__ = ["API_VERSION", "Client"]


class Client(Resources):
    """Landax API client. Each resource is an attribute, e.g. `client.incidents`; raw requests go through `client.http`."""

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
        self.http = Http(
            url,
            username,
            password,
            client_id,
            client_secret,
            timeout=timeout,
            max_retries=max_retries,
            session=session,
        )
        self._init_resources()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self.http.close()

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
