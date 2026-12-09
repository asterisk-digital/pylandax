from __future__ import annotations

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
        except (ValueError, KeyError, TypeError, AttributeError):
            pass
        kind = {401: LandaxAuthError, 403: LandaxAuthError, 404: LandaxNotFoundError}
        return kind.get(response.status_code, cls)(
            f"{response.request.method} {response.url} returned {response.status_code}: {message}",
            status_code=response.status_code,
            code=code,
            request_id=request_id,
            response=response,
        )


class LandaxAuthError(LandaxError):
    pass


class LandaxNotFoundError(LandaxError):
    pass
