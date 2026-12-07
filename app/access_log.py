"""Remove URL query credentials before Uvicorn formats access records."""

import logging
import re
from urllib.parse import unquote_plus

_SENSITIVE_QUERY_KEYS = frozenset({
    "u", "username", "t", "s", "p", "password", "token", "access_token",
    "refresh_token", "api_key", "apikey", "authorization", "auth", "salt",
    "secret", "key", "jwt",
})
_QUERY_PARAMETER = re.compile(r"([?&])([^=&#\s]+)=([^&#\s]*)")


def _redact_query(value: str) -> str:
    def replace(match: re.Match) -> str:
        if unquote_plus(match[2]).casefold() in _SENSITIVE_QUERY_KEYS:
            return f"{match[1]}{match[2]}=[REDACTED]"
        return match[0]

    return _QUERY_PARAMETER.sub(replace, value)


class AccessLogRedactionFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        # Keep Uvicorn's five argument fields: AccessFormatter unpacks them to
        # derive request_line, client_addr and status_code after filters run.
        if isinstance(record.msg, str):
            record.msg = _redact_query(record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(_redact_query(arg) if isinstance(arg, str) else arg
                                for arg in record.args)
        elif isinstance(record.args, dict):
            record.args = {key: _redact_query(value) if isinstance(value, str) else value
                           for key, value in record.args.items()}
        return True


def install_access_log_redaction() -> None:
    logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(filter_, AccessLogRedactionFilter) for filter_ in logger.filters):
        logger.addFilter(AccessLogRedactionFilter())
