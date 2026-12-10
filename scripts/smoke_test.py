"""Read a page from every resource with live credentials and validate it against the generated models. Read-only."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests
from pydantic import ValidationError

import pylandax


class ReadOnlySession(requests.Session):
    def request(self, method, url, *args, **kwargs):
        if method.upper() != "GET" and not url.endswith(
            "authenticate/token?grant_type=password"
        ):
            raise RuntimeError(f"smoke test is read-only, refusing {method} {url}")
        return super().request(method, url, *args, **kwargs)


def check(resource: pylandax.Resource, top: int) -> tuple[str, int, list[str]]:
    try:
        rows = resource.list(top=top)
    except pylandax.LandaxValidationError as e:
        cause = e.__cause__
        assert isinstance(cause, ValidationError)
        return (
            resource.path,
            0,
            [
                f"{'.'.join(map(str, err['loc']))}: {err['type']} {str(err.get('input'))[:60]!r}"
                for err in cause.errors()
            ],
        )
    except pylandax.LandaxError as e:
        return resource.path, 0, [f"request: {e.code or e.status_code}"]
    return resource.path, len(rows), []


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--top", type=int, default=25)
    parser.add_argument(
        "resources",
        nargs="*",
        help="Resource attributes, e.g. incidents (default: all)",
    )
    args = parser.parse_args()

    client = pylandax.Client.from_env(session=ReadOnlySession())
    resources = [
        r
        for name, r in vars(client).items()
        if isinstance(r, pylandax.Resource)
        and (not args.resources or name in args.resources)
    ]
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda r: check(r, args.top), resources))

    failed = [(path, errors) for path, _, errors in results if errors]
    for path, errors in failed:
        print(
            f"{path}: {errors[0]}"
            + (f" (+{len(errors) - 1} more)" if len(errors) > 1 else "")
        )
    kinds = Counter(
        e.split(": ")[0] if e.startswith("request") else "validation"
        for _, errs in failed
        for e in errs[:1]
    )
    rows = sum(n for _, n, _ in results)
    print(
        f"\n{len(resources)} resources, {rows} rows validated, {len(failed)} failed {dict(kinds)}"
    )


if __name__ == "__main__":
    main()
