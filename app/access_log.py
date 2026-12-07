"""Remove URL query credentials before Uvicorn formats access records."""

import json
import logging
import re
from urllib.parse import quote, quote_plus, unquote_plus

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


# Redact both header text and repr-style (bytes/string) header collections.
_HEADER = re.compile(
    r"(?i)(\b(?:authorization|proxy-authorization|x-nd-authorization|cookie|set-cookie|"
    r"x-api-key|api[_-]?key|password|access_token|refresh_token|token|secret|u|t|s|p)\b"
    r"['\"]?\s*[:=,]\s*(?:b)?)(?:'[^']*'|\"[^\"]*\"|\[REDACTED\]|[^\r\n,;}]+)"
)
_USERINFO = re.compile(r"(https?://)[^\s/@]+@", re.IGNORECASE)
_KNOWN_SECRETS = set()


def redact(value):
    value = _redact_query(value)
    value = _USERINFO.sub(r"\1[REDACTED]@", value)
    value = _HEADER.sub(r"\1[REDACTED]", value)
    for secret in sorted(_KNOWN_SECRETS, key=len, reverse=True):
        value = value.replace(secret, "[REDACTED]")
    return value


class RedactingFormatter(logging.Formatter):
    """Sanitize the final output, including exception chains and object arguments."""

    def __init__(self, formatter):
        super().__init__()
        self.formatter = formatter or logging.Formatter()

    def format(self, record):
        import copy

        record = copy.copy(record)
        record.exc_text = None
        return redact(self.formatter.format(record))


def install_log_redaction(*secrets):
    for value in secrets:
        if value:
            _KNOWN_SECRETS.update((value, quote(value, safe=""), quote_plus(value),
                                   repr(value)[1:-1], json.dumps(value)[1:-1]))
    install_access_log_redaction()
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
    if logging.lastResort and not isinstance(logging.lastResort.formatter, RedactingFormatter):
        logging.lastResort.setFormatter(RedactingFormatter(logging.lastResort.formatter))
    loggers = [logging.getLogger(), *(logger for logger in
               logging.Logger.manager.loggerDict.values() if isinstance(logger, logging.Logger))]
    for logger in loggers:
        if logger.name.startswith("httpcore."):
            logger.setLevel(logging.WARNING)
        for handler in logger.handlers:
            if not isinstance(handler.formatter, RedactingFormatter):
                handler.setFormatter(RedactingFormatter(handler.formatter))
