"""公开元数据名称的隐私与控制字符分类隔离层（V/C/S/D/P 五态裁决）。

在元数据写入公开索引或输出给客户端之前，逐条核验标题/歌手/专辑名：
V=原生安全，C=经审批净化已知控制字节，S=经审批脱敏含凭据形态标题，
D/P=未获审批的异常或私密条目，直接隐藏不入公开索引。
"""

import re
from copy import deepcopy
from dataclasses import replace

BREAKS = {"inner10x3": "\x10" * 3, "inner8d-space": "\x8d ",
          "inner92": "\x92", "space-90": " \x90"}
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
PRIVATE_TITLE = re.compile(r"[^:=]+ (?:token|password):[^\s:=;&]+", re.I)


def safe(value):
    from app.m4_edge.wire import has_credentials

    return (isinstance(value, str) and bool(value.strip()) and not CONTROL.search(value)
            and len(value.encode()) <= 4096 and not has_credentials(value))


def evidence(source):
    return deepcopy(getattr(source, "verified_names", []))


def match(records, owner, library, kind, ident):
    from .docs import ProjectionRefused

    found = [item for item in records if type(item.get("library")) is int and
             (item.get("source_key"), item["library"], item.get("kind"), item.get("id"),
              item.get("instance")) == (owner, library, kind, ident, ident)]
    if len(found) > 1:
        raise ProjectionRefused("duplicate")
    return found[0] if found else {}


def classify(raw, kind, approval):
    """按五态策略判定名称可见性，返回 (状态码, 公开展示名或 None, 附加别名列表)。"""
    from app.m4_edge.wire import has_credentials

    from .docs import ProjectionRefused, _public_name

    if not isinstance(raw, str) or not raw.strip() or len(raw.encode()) > 4096:
        raise ProjectionRefused("name")
    shape = approval.get("shape")
    if has_credentials(raw):
        if kind != "song" or CONTROL.search(raw) or not PRIVATE_TITLE.fullmatch(raw):
            raise ProjectionRefused("name")
        display, aliases = approval.get("display"), approval.get("aliases")
        if (shape == "private" and safe(display) and isinstance(aliases, list)
                and all(map(safe, aliases))):
            return "S", display, aliases
        return "P", None, []
    name = _public_name(raw)
    if safe(name):
        return "V", name, []
    if kind == "song" and raw.startswith("\x92") and safe(raw[1:]) and not raw[1].isspace():
        return ("C", raw[1:], []) if shape == "lead92" else ("D", None, [])
    for tag, marker in BREAKS.items():
        left, sep, right = raw.partition(marker)
        if not sep or kind != ("album" if tag == "space-90" else "song"):
            continue
        if (safe(left) and safe(right) and not left[-1].isspace() and not right[0].isspace()
                and safe(left + right) and safe(left + " " + right)):
            if shape == tag:
                return "C", left + " " + right, [left + right]
            return "D", None, []
    raise ProjectionRefused("name")


class Projection:
    """在单次全量构建中维护各实体的隔离态、已隐藏键集合与审批别名表，过滤掉指向隐藏实体的边。"""
    def __init__(self, owner, records):
        self.owner = owner
        self.records = records
        self.states = {}
        self.aliases = {}
        self.hidden = set()

    def record(self, kind, row):
        from .docs import ProjectionRefused

        ident = getattr(row, kind + "_id")
        key = row.library_id, kind, ident
        field = "title" if kind == "song" else "name"
        state, name, aliases = classify(getattr(row, field), kind,
                                        match(self.records, self.owner, *key))
        if self.states.setdefault(key, state) != state:
            raise ProjectionRefused("duplicate")
        if not name:
            self.hidden.add(key)
            return None
        if aliases:
            self.aliases[key] = aliases
        changes = {field: name}
        if kind == "song":
            if state == "S":
                changes.update(version_tags=(), genres=())
            if not safe(row.album):
                changes["album"] = ""
        if kind != "artist" and not safe(row.artist):
            changes["artist"] = ""
        if kind == "artist" and not safe(row.sort_name):
            changes["sort_name"] = None
        return replace(row, **changes)

    def batch(self, batch):
        fields = {kind + "s": tuple(public for row in getattr(batch, kind + "s")
                                   if (public := self.record(kind, row)) is not None)
                  for kind in ("song", "album", "artist")}
        return replace(batch, **fields, artist_edges=tuple(
            edge for edge in batch.artist_edges
            if (edge.library_id, edge.entity_kind, edge.entity_id) not in self.hidden))
