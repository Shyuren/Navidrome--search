"""Empty environment assignments use defaults without weakening validation."""

from dataclasses import fields

import pytest

from app.config import Settings


@pytest.mark.parametrize("value", [None, "", " \t\n　"])
def test_missing_or_blank_environment_values_use_all_defaults(monkeypatch, value):
    for field in fields(Settings):
        name = field.name.upper()
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    assert Settings.from_env() == Settings()


@pytest.mark.parametrize(("name", "value"), [
    ("INDEX_REFRESH_SECONDS", "not-a-number"), ("INDEX_REFRESH_SECONDS", "0"),
    ("INDEX_REFRESH_SECONDS", "nan"), ("REQUEST_TIMEOUT_SECONDS", "inf"),
    ("MAX_SEARCH_RESULTS", "-1"), ("MAX_QUERY_VARIANTS", "0"),
    ("MAX_CONCURRENT_SEARCHES", "invalid"), ("INDEX_DB_PATH", ":memory:"),
    ("NAVIDROME_URL", "http://user:password@upstream"),
])
def test_nonblank_invalid_environment_values_still_fail(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        Settings.from_env()


def test_meaningful_credential_whitespace_is_preserved(monkeypatch):
    monkeypatch.setenv("NAVIDROME_PASSWORD", " password with spaces ")
    assert Settings.from_env().navidrome_password == " password with spaces "
