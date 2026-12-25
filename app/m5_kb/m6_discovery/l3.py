"""L3 pluggable cheap-AI fallback adapter (disabled by default)."""

from __future__ import annotations

# L3 廉价 AI 兜底适配器（默认关闭）：仅在 L1/L2 均未解出且属于疑似 OST 或外文作品语境时触发。
# 出网前必须再过一次 outbound_name_reason，且仅发送单个已清洗公开名，禁用代理环境与重定向。
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from typing import Any, Callable

import httpx

from app.m5_kb.m6_contract import (
    L3_RESPONSE_SCHEMA,
    L3Config,
    L3ResponseError,
    load_l3_config,
    parse_l3_response,
)

from .l1 import L1Result
from .l2 import ProviderError, strict_json_loads
from .privacy import outbound_name_reason

L3_PROMPT_VERSION = "m6-l3-prompt-v1"
L3_APPROVED_ENV = "M6_AI_APPROVED_ENDPOINTS"

SYSTEM_PROMPT = (
    "Return exactly one UTF-8 JSON object with keys decision, name, confidence. "
    "decision is 'candidate' or 'reject'. For candidate, name is a short public "
    "work title (max 96 chars) and confidence is at least 0.95. For reject, name "
    "is empty and confidence is 0. No markdown fences, comments or extra keys."
)


def schema_version() -> str:
    """Prompt/schema version included in L3 cache keys."""
    encoded = (
        SYSTEM_PROMPT
        + "|"
        + L3_PROMPT_VERSION
        + "|"
        + repr(L3_RESPONSE_SCHEMA)
    ).encode("utf-8")
    return sha256(encoded).hexdigest()[:16]


def resolve_l3_config(
    *,
    config: L3Config | None = None,
    environ: Mapping[str, str] | None = None,
    approved_endpoints=(),
) -> L3Config:
    if config is not None:
        return config
    env = os.environ if environ is None else environ
    approved = tuple(approved_endpoints)
    if not approved:
        raw = env.get(L3_APPROVED_ENV, "")
        if isinstance(raw, str) and raw.strip():
            approved = tuple(part.strip() for part in raw.split(",") if part.strip())
    return load_l3_config(env, approved_endpoints=approved)


@dataclass(frozen=True)
class L3Outcome:
    decision: str
    name: str = ""
    confidence: float | int = 0
    reason: str = ""

    @property
    def disabled(self) -> bool:
        return self.decision == "disabled"

    @property
    def candidate(self) -> bool:
        return self.decision == "candidate"

    def to_dict(self) -> dict:
        return {
            "decision": self.decision,
            "name": self.name,
            "confidence": self.confidence,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "L3Outcome":
        return cls(
            decision=str(data.get("decision", "invalid")),
            name=str(data.get("name", "")),
            confidence=data.get("confidence", 0),
            reason=str(data.get("reason", "")),
        )


def l3_eligible(l1: L1Result) -> bool:
    """Gate L3 to unresolved suspected-OST or work-context foreign titles."""
    if not l1.ok:
        return False
    if l1.requires_proven:
        # L1 明确要求硬证明（如系列合辑/易混淆项）的专辑禁止交给 AI 猜测
        return False
    if l1.ost_like:
        return True
    return bool(l1.root_key and l1.has_foreign_name and l1.work_context)


class L3Adapter:
    """OpenAI-compatible adapter that only ever sends one cleaned public name."""

    def __init__(
        self,
        config: L3Config,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.config = config
        self._transport = transport
        self._timeout = float(timeout)
        self._clock = clock
        self._sleep = sleep
        self._client: httpx.Client | None = None

    @property
    def enabled(self) -> bool:
        return bool(
            self.config.enabled
            and self.config.base_url.startswith("https://")
            and self.config.api_key
            and self.config.model
        )

    @property
    def model(self) -> str:
        return self.config.model if self.enabled else ""

    def _http(self) -> httpx.Client:
        if self._client is None:
            self._client = httpx.Client(
                transport=self._transport,
                timeout=httpx.Timeout(self._timeout),
                follow_redirects=False,
                trust_env=False,
            )
        return self._client

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    def propose(self, public_name: str) -> L3Outcome:
        if not self.enabled:
            return L3Outcome(decision="disabled", reason="disabled")
        if outbound_name_reason(public_name) is not None:
            return L3Outcome(decision="invalid", reason="public_name")
        url = self.config.base_url.rstrip("/") + "/chat/completions"
        payload = {
            "model": self.config.model,
            "temperature": 0,
            "max_tokens": 128,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": public_name},
            ],
        }
        headers = {
            "Authorization": f"Bearer {self.config.api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        try:
            response = self._http().post(url, json=payload, headers=headers)
        except httpx.HTTPError:
            raise ProviderError("l3_network") from None
        status = response.status_code
        if 300 <= status < 400:
            # 禁止自动跟随重定向，避免认证头或端点跳离 M6_AI_APPROVED_ENDPOINTS 白名单
            raise ProviderError("l3_redirect")
        if status == 429:
            raise ProviderError("l3_http_429")
        if status >= 400:
            raise ProviderError("l3_http")
        try:
            envelope = strict_json_loads(response.content)
        except ValueError:
            return L3Outcome(decision="invalid", reason="envelope")
        try:
            choices = envelope["choices"]
            content = choices[0]["message"]["content"]
            if not isinstance(content, str):
                raise TypeError
        except (KeyError, IndexError, TypeError):
            return L3Outcome(decision="invalid", reason="envelope")
        try:
            parsed = parse_l3_response(content)
        except L3ResponseError as exc:
            return L3Outcome(decision="invalid", reason=exc.reason)
        return L3Outcome(
            decision=parsed["decision"],
            name=parsed["name"],
            confidence=parsed["confidence"],
        )
