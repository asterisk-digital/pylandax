from __future__ import annotations

from urllib.parse import urlsplit

import requests


class LandaxError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        request_id: str | None = None,
        response: requests.Response | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.request_id = request_id
        self.response = response

    @classmethod
    def from_response(cls, response: requests.Response) -> LandaxError:
        code = request_id = None
        message = response.text[:500]
        try:
            error = response.json()["error"]
            code = error.get("code")
            message = error.get("message", message)
            request_id = error.get("innererror", {}).get("context", {}).get("requestId")
        except ValueError, KeyError, TypeError, AttributeError:
            pass
        kind = cls
        if response.status_code in (401, 403):
            kind = LandaxAuthError
        elif response.status_code == 404 and code == "NOT_FOUND":
            # A 404 page from a proxy or IIS doesn't mean the record is missing.
            kind = LandaxNotFoundError
        method = response.request.method if response.request else "?"
        return kind(
            f"{method} {urlsplit(response.url).path} returned {response.status_code}: {message}",
            status_code=response.status_code,
            code=code,
            request_id=request_id,
            response=response,
        )


class LandaxAuthError(LandaxError):
    pass


class LandaxNotFoundError(LandaxError):
    pass


class LandaxConnectionError(LandaxError):
    """Landax couldn't be reached, or the connection dropped or timed out."""


class LandaxValidationError(LandaxError):
    """A record from Landax doesn't fit the model or projection it was read into."""
