# /// script
# requires-python = ">=3.13"
# dependencies = ["requests==2.33.1"]
# ///
"""Download the Landax REST and OData API docs for the given versions into docs/."""

import argparse
import os
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_URL = "https://euroskilt.landax.no"


def token(base: str) -> str:
    response = requests.post(
        f"{base}/authenticate/token?grant_type=password",
        json={
            "client_id": os.environ["LANDAX_CLIENT_ID"],
            "client_secret": os.environ["LANDAX_CLIENT_SECRET"],
            "username": os.environ["LANDAX_USERNAME"],
            "password": os.environ["LANDAX_PASSWORD"],
        },
        timeout=60,
    )
    response.raise_for_status()
    return response.json()["access_token"]


def fetch_structure(base: str, version: str) -> bytes:
    url = f"{base}/odata/{version}"
    # Without an HTML Accept header Landax returns the OData service document instead.
    accept = {"Accept": "text/html"}
    response = requests.get(
        url,
        headers={"Authorization": f"Bearer {token(base)}", **accept},
        timeout=600,
    )
    # The page advertises Basic auth, so fall back to it if the token is refused.
    if response.status_code == 401:
        response = requests.get(
            url,
            headers=accept,
            auth=(os.environ["LANDAX_USERNAME"], os.environ["LANDAX_PASSWORD"]),
            timeout=600,
        )
    response.raise_for_status()
    content_type = response.headers.get("Content-Type", "")
    if "html" not in content_type:
        raise requests.HTTPError(f"expected HTML from {url}, got {content_type}")
    return response.content


def save(path: Path, content: bytes) -> None:
    path.write_bytes(content)
    print(f"{path.relative_to(ROOT)} ({len(content) / 1e6:.1f} MB)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="*", default=["v32"])
    args = parser.parse_args()

    base = os.getenv("LANDAX_URL", DEFAULT_URL).rstrip("/")
    out = ROOT / "docs"
    failed = False

    for version in args.versions:
        public = {
            f"rest_openapi_{version}.json": f"{base}/api/{version}/openapi.json",
            f"rest_metadata_{version}.xml": f"{base}/api/{version}/$metadata",
            f"odata_metadata_{version}.xml": f"{base}/odata/{version}/$metadata",
        }
        for name, url in public.items():
            response = requests.get(url, timeout=300)
            if response.status_code == 404:
                print(f"skip {name}: {url} returned 404", file=sys.stderr)
                continue
            response.raise_for_status()
            save(out / name, response.content)

        try:
            save(out / f"rest_structure_{version}.html", fetch_structure(base, version))
        except (KeyError, requests.HTTPError) as e:
            print(f"rest_structure_{version}.html failed: {e!r}", file=sys.stderr)
            failed = True

    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
