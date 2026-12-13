"""Helpers shared by the locked M4 T-19 bench acceptance tests.

The bench suite never touches a network, a real Navidrome instance, a private
snapshot or a million-song corpus: every case drives the frozen command surface
with small parameters and then checks the public report contract. Anything that
would need production credentials, a private path or a real 1,800 s measurement
must fail closed instead of being simulated into a pass.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]

FORBIDDEN_KEYS = frozenset({
    "password", "passwd", "passphrase", "secret", "token", "credential",
    "credentials", "api_key", "apikey", "salt", "private_key", "session_key",
    "password_hash", "passwd_hash",
})
CREDENTIAL_VALUE = re.compile(
    r"\b(?:sk-[A-Za-z0-9]{8,}|ghp_[A-Za-z0-9]{8,}|AKIA[A-Z0-9]{8,}"
    r"|Bearer\s+[A-Za-z0-9._-]{8,})"
)
PRIVATE_PATH = re.compile(
    r"(?<![\w.-])/(?:root|home|tmp|var|proc|etc|opt|srv|mnt|media)(?:/|\b)"
)


def require_script(relative):
    """A test must not pass merely because the script it drives is missing."""
    path = REPO / relative
    assert path.is_file(), f"{relative} is not implemented yet"
    return path


def run_script(relative, *args, timeout=240):
    """Run a repository script by path, as the release docs quote it."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTEST_ADDOPTS"] = "-p no:cacheprovider"
    return subprocess.run(
        [sys.executable, str(REPO / relative), *[str(arg) for arg in args]],
        check=False, cwd=REPO, env=env, capture_output=True, text=True, timeout=timeout,
    )


def read_jsonl(path):
    text = Path(path).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def write_json(path, value):
    Path(path).write_text(
        json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True),
        encoding="utf-8",
    )


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def sha256_file(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def all_keys(value):
    if isinstance(value, dict):
        for key, item in value.items():
            yield str(key).lower()
            yield from all_keys(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from all_keys(item)


def all_strings(value):
    if isinstance(value, dict):
        for key, item in value.items():
            yield str(key)
            yield from all_strings(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from all_strings(item)
    elif isinstance(value, str):
        yield value
    else:
        yield str(value)


def assert_public(payload):
    """No credential-shaped field, token value or private path in public output."""
    if isinstance(payload, str):
        text, keys = payload, frozenset()
    else:
        text = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        keys = frozenset(all_keys(payload))
    leaked_keys = sorted(keys & FORBIDDEN_KEYS)
    assert not leaked_keys, f"public payload carries credential fields: {leaked_keys}"
    leaked_tokens = sorted({match.group(0) for match in CREDENTIAL_VALUE.finditer(text)})
    assert not leaked_tokens, f"public payload leaks credential values: {len(leaked_tokens)}"
    leaked_paths = sorted({match.group(0) for match in PRIVATE_PATH.finditer(text)})
    assert not leaked_paths, f"public payload leaks private paths: {len(leaked_paths)}"


def formal_load_report(**overrides):
    """A complete formal report; each test mutates exactly one proof field."""
    report = {
        "stage": "formal",
        "window_seconds": 1800,
        "measured_seconds": 1800,
        "offered": 180000,
        "achieved": 179400,
        "dropped": 0,
        "timeouts": 12,
        "errors": 8,
        "latency_ms": {"p50": 41.0, "p95": 180.0, "p99": 420.0},
        "throughput": {"offered_qps": 100.0, "achieved_qps": 99.7},
        "source_amplification": 1.9,
        "queue_len": 3,
        "cpu_percent": 62.0,
        "pss_mb": 3100.0,
        "disk_peak_mb": 21000.0,
        "wal_mb": 128.0,
        "unauthorized_assertions": 0,
        "slow_samples_dropped": 0,
        "percentiles_from_all_samples": True,
        "telemetry": {"source": "coordinator", "samples": 1800, "real": True},
    }
    report.update(overrides)
    return report
