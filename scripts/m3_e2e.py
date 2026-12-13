"""Private oracle replay; public output contains only fixed enums and counts.

Mock fixtures describe clients but cannot attest a deployment. A live run also
needs a private m3.live/1 oracle bundle and credentials in the environment.
"""

import argparse
import asyncio
import ipaddress
import json
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlencode, urlsplit

PROFILES = ("stock", "batch")
NATIVE_ENDPOINTS = ("/api/song", "/api/album", "/api/artist")
SUBSONIC_GROUPS = ("search", "search2", "search3")
SUBSONIC_PATHS = ("/rest/{group}", "/rest/{group}.view")
HTTP_METHODS = ("GET", "POST")
FORMATS = ("xml", "json")
MATRIX_SIZE = 27
ROLES = ("UA", "UB", "UAB", "U0")
SCENARIOS = tuple(range(1, 8))
MAX_BODY = 4 * 1024 * 1024
IDENTITY_HEADERS = frozenset({"authorization", "cookie", "x-nd-authorization",
                              "x-api-key", "proxy-authorization", "remote-user",
                              "x-remote-user", "x-forwarded-user", "x-auth-request-user"})


@dataclass(frozen=True)
class Case:
    protocol: str
    group: str
    path: str
    method: str
    format: str


def matrix_cases(profile):
    if profile not in PROFILES:
        raise ValueError("Invalid profile")
    native = tuple(Case("native", path.rsplit("/", 1)[1], path, "GET", "json")
                   for path in NATIVE_ENDPOINTS)
    return native + tuple(Case("subsonic", group, path.format(group=group), method, fmt)
                          for group in SUBSONIC_GROUPS for path in SUBSONIC_PATHS
                          for method in HTTP_METHODS for fmt in FORMATS)


def strict_json(value):
    def pairs(items):
        result = {}
        for key, item in items:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = item
        return result
    return json.loads(value, object_pairs_hook=pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("Nonfinite")))


def ordered_fields(value):
    if not isinstance(value, list) or any(
            not isinstance(pair, list) or len(pair) != 2
            or any(not isinstance(v, str) for v in pair) for pair in value):
        raise ValueError("Ordered field pairs required")
    return [tuple(pair) for pair in value]


def load_clients(path):
    value = strict_json(Path(path).read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("schema") != "m3.clients/1":
        raise ValueError("Invalid clients evidence")
    return value


def write_report(path, report):
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    # Reports contain neither identity-derived fingerprints nor supplied text.
    output.write_text(json.dumps(report, ensure_ascii=True, allow_nan=False, indent=2) + "\n",
                      encoding="utf-8")


def test_origin(value):
    url = urlsplit(value)
    if (not url.hostname or url.username or url.password or url.query or url.fragment
            or url.path not in {"", "/"}):
        raise ValueError("Invalid test origin")
    try:
        local = ipaddress.ip_address(url.hostname).is_loopback
    except ValueError:
        local = url.hostname == "localhost"
    if url.scheme != "https" and not (url.scheme == "http" and local):
        raise ValueError("TLS required")
    return value.rstrip("/")


def canonical(body, fmt):
    """Compare the whole recursive field tree, not just IDs or HTTP status."""
    if fmt == "json":
        value = strict_json(body) if isinstance(body, (bytes, str)) else body
        # Reject non-finite JSON values on both sides of the comparison.
        return json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False)
    from defusedxml import ElementTree

    root = ElementTree.fromstring(body)

    def node(element):
        return (element.tag, tuple(sorted(element.attrib.items())),
                element.text if element.text and element.text.strip() else "",
                element.tail if element.tail and element.tail.strip() else "",
                tuple(node(child) for child in element))

    return node(root)


def prepare(row, profile, credentials):
    index = row["case"]
    if type(index) is not int or not 0 <= index < MATRIX_SIZE:
        raise ValueError("Invalid case")
    case = matrix_cases(profile)[index]
    if row["role"] not in ROLES or row["scenario"] not in SCENARIOS:
        raise ValueError("Invalid coverage")
    request = row["request"]
    params = ordered_fields(request.get("params", []))
    form = ordered_fields(request.get("form", []))
    auth = credentials[row["run_id"]][str(row["scenario"])][row["role"]][case.protocol]
    injection = row["injection"]
    if (injection["run_id"] != row["run_id"] or injection["scenario"] != row["scenario"]
            or injection["applied"] is not True or not injection["observation_id"]):
        raise ValueError("Missing injection linkage")
    keys = {"u", "t", "s", "p", "jwt", "token", "apiKey"}
    # The private bundle supplies query/filter/oracle data; credentials come
    # only from controlled environment configuration, never from captures.
    if any(key in keys for key, _ in params + form):
        raise ValueError("Captured credentials forbidden")
    fields = ordered_fields(auth.get("params", []))
    if case.protocol == "subsonic":
        if any(key == "f" for key, _ in params + form):
            raise ValueError("Format is selected by the matrix")
        fields.append(("f", case.format))
    headers = dict(request.get("headers", {}))
    if any(key.lower() in IDENTITY_HEADERS | {"host"} for key in headers):
        raise ValueError("Captured identity headers forbidden")
    headers.update(auth.get("headers", {}))
    if case.method == "POST":
        form.extend(fields)
    else:
        params.extend(fields)
    return case, params, form, headers


async def replay_one(row, profile, origin, credentials, *, deadline=None):
    import httpx

    case, params, form, headers = prepare(row, profile, credentials)
    timeout = 5.0 if deadline is None else max(.001, deadline)
    # A client per request deliberately prevents response cookies or refresh
    # headers leaking into another role, including concurrent matrix requests.
    async with (httpx.AsyncClient(timeout=timeout, follow_redirects=False, trust_env=False) as client,
                client.stream(case.method, origin + case.path, params=params,
                              content=urlencode(form).encode() if form else None,
                              headers={**headers, **({"content-type":
                                  "application/x-www-form-urlencoded"} if form else {})}) as response):
        body = bytearray()
        async for chunk in response.aiter_bytes():
            body.extend(chunk)
            if len(body) > MAX_BODY:
                raise ValueError("Response cap")
        expected = row["expected"]
        same = (response.status_code == expected["status"]
                and canonical(bytes(body), case.format) == canonical(expected["body"], case.format))
        required_headers = expected["headers"]
        if "content-type" not in {k.lower() for k in required_headers}:
            raise ValueError("Missing content type oracle")
        if case.protocol == "native" and "x-total-count" not in {
                k.lower() for k in required_headers}:
            raise ValueError("Missing total oracle")
        identity = IDENTITY_HEADERS | {"set-cookie"}
        supplied = {k.lower() for k in required_headers}
        if any(key in response.headers and key not in supplied for key in identity):
            same = False
        for key, value in required_headers.items():
            if key.lower() not in identity | {"x-total-count", "content-type"}:
                raise ValueError("Invalid oracle header")
            values = response.headers.get_list(key)
            same = same and values == (value if isinstance(value, list) else [value])
        return same


async def replay(rows, profile, origin, credentials):
    slots = asyncio.Semaphore(4)

    async def one(row):
        async with slots:
            try:
                return await replay_one(row, profile, origin, credentials)
            except Exception:  # noqa: BLE001 -- no response, URL or exception text in report
                return False

    return await asyncio.gather(*(one(row) for row in rows))


def hardware_clients(clients):
    rows = clients.get("clients", ())
    return (clients.get("source") == "hardware" and clients.get("sanitized") is True
            and len({row.get("name") for row in rows}) >= 2
            and all(row.get("source") == "hardware" and row.get("version")
                    and row.get("platform") and row.get("kind") == "third_party_subsonic"
                    and row.get("requests") and row.get("responses") for row in rows))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="stock")
    parser.add_argument("--fixtures", type=Path, default=Path("tests/fixtures/m3"))
    parser.add_argument("--output", type=Path, default=Path("m3-e2e.json"))
    parser.add_argument("--evidence", type=Path, help="Private m3.live/1 oracle bundle")
    args = parser.parse_args(argv)
    failures, checked, passed = [], 0, 0
    batch_available = False
    try:
        clients = load_clients(args.fixtures / "clients.json")
        if not hardware_clients(clients):
            failures.append("hardware_client_evidence_missing")
        bundle = strict_json(args.evidence.read_text()) if args.evidence else {}
        batch_available = (bundle.get("source") == "hardware" and
                           bundle.get("batch_deployed") is True)
        if args.profile == "batch" and not batch_available:
            failures.append("batch_deployment_missing")
        if (bundle.get("schema") != "m3.live/1" or bundle.get("source") != "hardware"
                or bundle.get("profile") != args.profile or bundle.get("legacy_verified") is not True):
            failures.append("live_oracle_evidence_missing")
        else:
            rows = bundle["cases"]
            if not bundle["run_id"] or any(r["run_id"] != bundle["run_id"] for r in rows):
                raise ValueError("Run linkage missing")
            coverage = {(r["case"], r["role"], r["scenario"]) for r in rows}
            required = {(i, role, scenario) for i in range(MATRIX_SIZE)
                        for role in ROLES for scenario in SCENARIOS}
            if coverage != required or len(rows) != len(required):
                failures.append("matrix_coverage_incomplete")
            if not failures:
                origin = test_origin(os.environ["M3_E2E_ORIGIN"])
                credentials = strict_json(os.environ["M3_E2E_CREDENTIALS_JSON"])
                results = asyncio.run(replay(rows, args.profile, origin, credentials))
                checked, passed = len(results), sum(results)
                if not all(results):
                    failures.append("oracle_mismatch_or_transport_failure")
    except Exception:  # noqa: BLE001 -- input errors must not echo private fixture values
        failures.append("evidence_or_environment_invalid")
    report = {"schema": "m3.e2e/1", "profile": args.profile, "passed": not failures,
              "failure_reasons": failures, "batch_available": batch_available,
              "matrix_size": MATRIX_SIZE, "checked": checked, "matched": passed}
    write_report(args.output, report)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
