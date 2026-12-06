"""Public route matching and container health checks preserve privacy/locality."""

import json
import re
import urllib.request
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(("filename", "pattern"), [
    ("deploy/nginx.conf.example", r"^\s*location ~ (\^.*\$)"),
    ("deploy/Caddyfile.example", r"^\s*@search path_regexp search (\^.*\$)"),
    ("README.md", r"^location ~ (\^.*\$)"),
    ("README.md", r"^\s*@search path_regexp search (\^.*\$)"),
])
def test_public_routes_include_search_and_liveness_but_not_library_counts(filename, pattern):
    text = (ROOT / filename).read_text()
    match = re.search(pattern, text, re.MULTILINE)
    assert match is not None
    route = re.compile(match[1])
    for path in ("/rest/search", "/rest/search2", "/rest/search3.view", "/api/song",
                 "/api/artist", "/api/album", "/healthz"):
        assert route.fullmatch(path)
        assert route.fullmatch(path + "/")
    for path in ("/readyz", "/readyz/", "/rest/stream", "/api/song/extra", "/healthz-extra"):
        assert not route.fullmatch(path)


def docker_commands():
    return [json.loads(line.strip().removeprefix("CMD "))
            for line in (ROOT / "Dockerfile").read_text().splitlines()
            if line.strip().startswith("CMD ")]


def test_docker_healthcheck_bypasses_all_proxy_environment_settings(monkeypatch):
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    monkeypatch.setenv("NO_PROXY", "")
    monkeypatch.setenv("no_proxy", "")
    monkeypatch.setattr(urllib.request, "_opener", None)
    response = Mock()
    requests = []

    def unexpected_proxies():
        pytest.fail("Healthcheck must not inspect environment proxies")

    def open_request(opener, url, *, timeout):
        assert not any(isinstance(handler, urllib.request.ProxyHandler) and handler.proxies
                       for handler in opener.handlers)
        requests.append((url, timeout))
        return response

    monkeypatch.setattr(urllib.request, "getproxies", unexpected_proxies)
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", open_request)
    command = next(command for command in docker_commands() if command[0] == "python")
    assert command[1] == "-c"
    exec(command[2], {})  # noqa: S102 -- exercise the repository-owned healthcheck command
    assert requests == [("http://127.0.0.1:4534/healthz", 2)]
    response.close.assert_called_once_with()


def test_container_shutdown_budget_and_dependency_cache_layers():
    text = (ROOT / "Dockerfile").read_text()
    runtime = next(command for command in docker_commands() if command[0] == "uvicorn")
    assert runtime[runtime.index("--timeout-graceful-shutdown") + 1] == "10"
    assert text.index("RUN python -m pip install .") < text.index("COPY app ./app")
    assert text.count("COPY app ./app") == 1
    assert "    stop_grace_period: 15s" in (ROOT / "docker-compose.yml").read_text()
    assert "    stop_grace_period: 15s" in (ROOT / "README.md").read_text()
