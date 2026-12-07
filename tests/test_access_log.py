"""Uvicorn access logging keeps request context without URL credentials."""

import io
import logging
from urllib.parse import quote

import pytest
from uvicorn.logging import AccessFormatter

from app.access_log import AccessLogRedactionFilter, install_access_log_redaction
from app.config import Settings
from app.proxy import create_app


@pytest.mark.parametrize("key", [
    "t", "s", "p", "password", "token", "u", "username", "access_token",
    "refresh_token", "api_key", "apikey", "authorization", "auth", "salt",
    "secret", "key", "jwt", "PASSWORD", "%74", "%70assword",
])
def test_uvicorn_formatter_redacts_query_credentials(key):
    secret = quote("private+/=密码", safe="")
    path = f"/rest/search3.view?query=zjl&{key}={secret}&songCount=20&{key}=second-secret"
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                               '%s - "%s %s HTTP/%s" %d',
                               ("127.0.0.1:12345", "GET", path, "1.1", 200), None)
    assert AccessLogRedactionFilter().filter(record)
    rendered = AccessFormatter(
        '%(client_addr)s - "%(request_line)s" %(status_code)s', use_colors=False,
    ).format(record)
    assert secret not in rendered
    assert "second-secret" not in rendered
    assert rendered.count("[REDACTED]") == 2
    assert "query=zjl" in rendered
    assert "songCount=20" in rendered
    assert "127.0.0.1:12345" in rendered
    assert 'GET /rest/search3.view?' in rendered
    assert 'HTTP/1.1" 200 OK' in rendered


@pytest.mark.parametrize("path", [
    "/healthz", "/readyz/", "/rest/search3.view?query=k%E6%AD%8C&f=json",
    "/rest/search3.view?query=password%3Dpublic%26t%3Dpublic&songCount=20",
    "/rest/search3.view?not_token=public&password_hint=public",
])
def test_noncredential_request_paths_are_unchanged(path):
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                               '%s - "%s %s HTTP/%s" %d',
                               ("localhost", "POST", path, "1.1", 200), None)
    before = record.getMessage()
    assert AccessLogRedactionFilter().filter(record)
    assert record.getMessage() == before


def test_blank_repeated_encoded_and_malformed_values():
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                               "/rest/search3.view?t=&t=secret%26s%3Dhidden&p=%ZZ&query=zjl", (), None)
    AccessLogRedactionFilter().filter(record)
    assert record.getMessage() == (
        "/rest/search3.view?t=[REDACTED]&t=[REDACTED]&p=[REDACTED]&query=zjl"
    )


def test_mapping_log_arguments_are_redacted():
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                               '%(path)s %(status)d',
                               {"path": "/api/song?token=private&title=public", "status": 200}, None)
    AccessLogRedactionFilter().filter(record)
    assert record.getMessage() == "/api/song?token=[REDACTED]&title=public 200"


def test_application_installs_one_filter_and_redacts_emitted_records(tmp_path):
    logger = logging.getLogger("uvicorn.access")
    original_filters = list(logger.filters)
    original_level = logger.level
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.setFormatter(AccessFormatter(
        '%(client_addr)s - "%(request_line)s" %(status_code)s', use_colors=False,
    ))
    try:
        for filter_ in original_filters:
            if isinstance(filter_, AccessLogRedactionFilter):
                logger.removeFilter(filter_)
        create_app(Settings(index_db_path=str(tmp_path / "index.db")))
        install_access_log_redaction()
        assert sum(isinstance(filter_, AccessLogRedactionFilter)
                   for filter_ in logger.filters) == 1
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.info('%s - "%s %s HTTP/%s" %d', "localhost", "GET",
                    "/rest/search3.view?query=zjl&t=private-token&s=private-salt&p=private-password",
                    "1.1", 200)
        assert "[REDACTED]" in output.getvalue()
        assert "private-" not in output.getvalue()
        assert "query=zjl" in output.getvalue()
        assert "200 OK" in output.getvalue()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(original_level)
        for filter_ in list(logger.filters):
            logger.removeFilter(filter_)
        for filter_ in original_filters:
            logger.addFilter(filter_)
