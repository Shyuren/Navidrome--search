"""全链路日志脱敏：在日志落盘前抹掉 URL 认证参数、请求头凭据和已知密钥。

Subsonic 客户端常把用户名/盐/token 放在 query string 里，httpx 异常和 Uvicorn 访问日志
都会直接打印 URL；本模块统一安装 Filter 与 Formatter 包装器，防止凭据和搜索词外泄。
"""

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
    """在 Uvicorn AccessFormatter 拼接请求行前，先脱敏 query 中的认证参数。"""

    def filter(self, record: logging.LogRecord) -> bool:
        # 必须保留 Uvicorn 约定的 5 元组 args，否则后续 AccessFormatter 解包拼日志行会报错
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


# 同时匹配普通 HTTP 头文本和 Python dict/bytes repr 形态的认证字段
_HEADER = re.compile(
    r"(?i)(\b(?:authorization|proxy-authorization|x-nd-authorization|cookie|set-cookie|"
    r"x-api-key|api[_-]?key|password|access_token|refresh_token|token|secret|u|t|s|p)\b"
    r"['\"]?\s*[:=,]\s*(?:b)?)(?:'[^']*'|\"[^\"]*\"|\[REDACTED\]|[^\r\n,;}]+)"
)
_USERINFO = re.compile(r"(https?://)[^\s/@]+@", re.IGNORECASE)
_KNOWN_SECRETS = set()


def redact(value):
    """按固定顺序替换 query 参数、URL userinfo、敏感头和已注册密钥（长密钥优先防部分残留）。"""
    value = _redact_query(value)
    value = _USERINFO.sub(r"\1[REDACTED]@", value)
    value = _HEADER.sub(r"\1[REDACTED]", value)
    for secret in sorted(_KNOWN_SECRETS, key=len, reverse=True):
        value = value.replace(secret, "[REDACTED]")
    return value


class RedactingFormatter(logging.Formatter):
    """兜底脱敏最终日志文本（含异常链与对象参数），避免只靠 Filter 漏掉堆栈里的密钥。"""

    def __init__(self, formatter):
        super().__init__()
        self.formatter = formatter or logging.Formatter()

    def format(self, record):
        import copy

        record = copy.copy(record)
        record.exc_text = None
        return redact(self.formatter.format(record))


def install_log_redaction(*secrets):
    """注册已知密钥（含 URL 编码与转义形态），压低 httpx/httpcore 日志并包住所有现有 handler。"""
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


_M3_PATHS = frozenset({"/healthz", "/healthz/", "/readyz", "/readyz/", "/metrics",
                       "/api/song", "/api/album", "/api/artist"} | {
    f"/rest/{operation}{suffix}" for operation in ("search", "search2", "search3")
    for suffix in ("", ".view")})


class M3PathOnlyFilter(logging.Filter):
    """M3 严格隐私模式访问日志过滤：剥离客户端 IP、查询参数与自定义路径，仅保留白名单路由骨架。"""

    def filter(self, record):
        args = record.args
        if not isinstance(args, tuple) or len(args) != 5:
            # 直接丢弃非标准 5 元组访问日志（含已预格式化的 URL），宁可漏记也不泄露用户查询
            return False
        _, method, target, version, status = args
        path = target.split("?", 1)[0] if isinstance(target, str) else ""
        if path not in _M3_PATHS:
            path = "/other"
        method = method if method in {"GET", "POST", "HEAD", "PUT", "DELETE",
                                      "PATCH", "OPTIONS", "TRACE"} else "OTHER"
        version = version if version in {"1.0", "1.1", "2", "2.0", "3"} else "1.1"
        status = status if type(status) is int and 100 <= status <= 599 else 500
        record.msg = '%s - "%s %s HTTP/%s" %d'
        record.args = ("[REDACTED]", method, path, version, status)
        record.exc_info = record.exc_text = record.stack_info = None
        # 清掉附加 extra 字段，防止自定义 formatter 绕过 args 直接输出原始请求属性
        for key in tuple(record.__dict__):
            if key not in logging.LogRecord("", 0, "", 0, "", (), None).__dict__:
                del record.__dict__[key]
        return True


def install_m3_access_log_redaction():
    install_access_log_redaction()
    logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(f, M3PathOnlyFilter) for f in logger.filters):
        logger.addFilter(M3PathOnlyFilter())
