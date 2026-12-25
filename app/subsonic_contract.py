"""Immutable, request-local boundary for optional Subsonic services."""
# Subsonic 增强链路各阶段之间传递的不可变值对象。
# AuthContext 与含凭据/原始体的字段均禁 repr，payload/proof/groups/filters 递归冻结，防越界改写或日志泄露。
from dataclasses import dataclass, field
from types import MappingProxyType


def frozen(value):
    if isinstance(value, dict):
        return MappingProxyType({k: frozen(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(frozen(v) for v in value)
    return value


@dataclass(frozen=True)
class Meta:
    status: str = "ok"
    version: str = "1.16.1"
    type: str | None = None
    server_version: str | None = None
    open_subsonic: bool | None = None
    namespace: str = "http://subsonic.org/restapi"


@dataclass(frozen=True)
class Wire:
    status: int
    headers: tuple
    body: bytes
    decode_budget: object = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class Page:
    offset: int = 0
    count: int = 20


@dataclass(frozen=True, repr=False)
class AuthContext:
    user: str | None = None
    token: str | None = None
    salt: str | None = None
    password: str | None = None
    client: str | None = None
    version: str | None = None
    format: str | None = None
    player: str | None = None
    headers: tuple = ()
    auth_method: str = "caller"

    def __repr__(self):
        return "AuthContext(<redacted>)"


@dataclass(frozen=True)
class Scope:
    allowed: frozenset
    target: frozenset
    explicit: bool
    envelope: Meta


@dataclass(frozen=True)
class Request:
    op: str
    method: str
    path: str
    format: str
    query: str | None = None
    params: tuple = field(default=(), repr=False)
    form: tuple = field(default=(), repr=False)
    body: bytes = field(default=b"", repr=False)
    groups: object = field(default_factory=dict)
    filters: object = field(default_factory=dict)
    requested_ids: tuple = ()
    auth: AuthContext = field(default_factory=AuthContext, repr=False)
    scope: Scope | None = None
    meta: Meta = field(default_factory=Meta)
    decode_budget: object = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        for key in ("groups", "filters"):
            object.__setattr__(self, key, frozen(getattr(self, key)))


@dataclass(frozen=True)
class Bypass:
    method: str
    path: str
    params: tuple = field(default=(), repr=False)
    body: bytes = field(default=b"", repr=False)


@dataclass(frozen=True)
class Error:
    reason: str = "Invalid request"
    status: int = 400


@dataclass(frozen=True)
class UpstreamRequest:
    method: str
    path: str
    params: tuple = field(repr=False)
    headers: tuple = field(repr=False)
    body: bytes = field(default=b"", repr=False)


@dataclass(frozen=True)
class Candidate:
    kind: str
    id: str
    album_id: str | None = None
    library_ids: tuple = ()
    rank: int = 0
    confidence: float = 0


@dataclass(frozen=True)
class Verified:
    kind: str
    id: str
    payload: object
    proof: object

    def __post_init__(self):
        object.__setattr__(self, "payload", frozen(self.payload))
        object.__setattr__(self, "proof", frozen(self.proof))


@dataclass(frozen=True)
class Result:
    groups: object
    complete: bool = True
    reason: str = "complete"

    def __post_init__(self):
        object.__setattr__(self, "groups", frozen(self.groups))


@dataclass(frozen=True)
class Services:
    recall: object = None
    hydrate: object = None
    enqueue: object = None
    observe: object = None
    clock: object = None
    settings: object = None
