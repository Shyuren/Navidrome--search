"""受影响专辑增量队列：支持同键合并、删除取消与构建后 CAS 过期重建判定。

消费来自轮询器的各类事件（CandidatePlan / StagedDelta / AlbumSeed / AlbumEvent），
同一专辑的多次更新原地合并；一旦删除或取消授权立即撤单并推进 deletion_version，
构建结束时通过 recheck/complete 比对 member_digest 与 source_rev 识别中途漂移。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field, replace
from types import MappingProxyType

from app.m5_kb.m6_contract import AlbumSeed, CandidatePlan, StagedDelta

from .models import AlbumEvent, AlbumState, RolloutError, album_key


@dataclass(frozen=True)
class QueuedTask:
    key: str
    seed: AlbumSeed | None = None
    member_digest: str = ""
    authorized: bool = True
    source_rev: str = ""
    attempts: int = 0
    stale_rebuilds: int = 0
    stale_reason: str = ""
    last_error: str = ""
    plan: CandidatePlan | None = None
    checkpoint: tuple | None = None
    digests: MappingProxyType = field(default_factory=lambda: MappingProxyType({}))
    generation: str = ""


@dataclass
class _Task:
    key: str
    seed: AlbumSeed | None = None
    member_digest: str = ""
    authorized: bool = True
    source_rev: str = ""
    attempts: int = 0
    stale_rebuilds: int = 0
    stale_reason: str = ""
    last_error: str = ""
    plan: CandidatePlan | None = None
    checkpoint: tuple | None = None
    digests: dict = None
    generation: str = ""

    def __post_init__(self):
        if self.digests is None:
            self.digests = {}

    def snapshot(self) -> QueuedTask:
        return QueuedTask(
            self.key,
            self.seed,
            self.member_digest,
            self.authorized,
            self.source_rev,
            self.attempts,
            self.stale_rebuilds,
            self.stale_reason,
            self.last_error,
            self.plan,
            self.checkpoint,
            MappingProxyType(dict(self.digests)),
            self.generation,
        )


def _event_deletions(events) -> list[str]:
    deleted = []
    for event in events or ():
        if isinstance(event, AlbumEvent):
            if event.deleted:
                deleted.append(event.album_key)
            continue
        if isinstance(event, str):
            continue
        if isinstance(event, dict):
            op = str(
                event.get(
                    "op",
                    event.get(
                        "action",
                        event.get("event", event.get("type", event.get("kind", ""))),
                    ),
                )
            ).lower()
            if op == "delete" or event.get("deleted") is True:
                key = event.get("album_key")
                if key is None:
                    raw_key = event.get("key")
                    if isinstance(raw_key, dict):
                        if raw_key.get("kind") == "album":
                            key = raw_key.get("id")
                    elif isinstance(raw_key, str):
                        key = raw_key
                if key is None:
                    album = event.get("album")
                    if isinstance(album, dict):
                        key = album.get("album_key", album.get("id"))
                if key is not None:
                    deleted.append(str(key))
    return deleted


def _extract(item):
    affected = []
    events = []
    deletions = []
    plan = None
    checkpoint = None
    digests = {}
    generation = ""
    if item is None:
        return affected, events, deletions, plan, checkpoint, digests, generation
    if isinstance(item, CandidatePlan):
        plan = item
        affected.extend(item.affected_albums)
        checkpoint = item.checkpoint
        digests = dict(item.digests)
        generation = item.generation
    elif isinstance(item, StagedDelta):
        affected.extend(item.affected_albums)
        events = list(item.events)
        checkpoint = item.checkpoint
        digests = {"delta": item.digest} if item.digest else {}
        generation = item.generation
    elif isinstance(item, str):
        affected.append(item)
    elif isinstance(item, AlbumSeed):
        affected.append(album_key(item))
        events = [item]
    elif isinstance(item, AlbumEvent):
        if item.deleted:
            deletions.append(item.album_key)
        else:
            affected.append(item.album_key)
            events = [item]
    elif isinstance(item, dict):
        raw = item.get("affected_albums", item.get("albums", ()))
        affected.extend(raw)
        events = list(item.get("events", ())) + list(events)
        deletions.extend(item.get("deletions", ()) or ())
        if item.get("deleted") is True and item.get("album_key"):
            deletions.append(item["album_key"])
        checkpoint = item.get("checkpoint")
        digests = dict(item.get("digests", {}) or {})
        generation = str(item.get("generation", ""))
        raw_plan = item.get("plan")
        if isinstance(raw_plan, CandidatePlan):
            plan = raw_plan
    else:
        try:
            iterable = list(item)
        except TypeError:
            raise RolloutError("consume_item") from None
        for entry in iterable:
            if isinstance(entry, AlbumEvent):
                if entry.deleted:
                    deletions.append(entry.album_key)
                else:
                    affected.append(entry.album_key)
                events.append(entry)
            elif isinstance(entry, AlbumSeed):
                affected.append(album_key(entry))
                events.append(entry)
            else:
                affected.append(str(entry))
    deletions.extend(_event_deletions(events))
    return affected, events, deletions, plan, checkpoint, digests, generation


class RolloutQueue:
    """线程安全的内存受影响专辑任务队列，维护待处理键与删除墓碑版本号。"""

    def __init__(self):
        self._lock = threading.RLock()
        self._tasks: dict[str, _Task] = {}
        self._deleted: set[str] = set()
        self._deletion_version = 0
        self._stale_rebuilds = 0

    def __len__(self):
        with self._lock:
            return len(self._tasks)

    def pending_keys(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._tasks)

    def pending(self) -> tuple[str, ...]:
        return self.pending_keys()

    def task(self, key: str) -> QueuedTask | None:
        with self._lock:
            value = self._tasks.get(key)
            return value.snapshot() if value is not None else None

    def __contains__(self, key: str) -> bool:
        with self._lock:
            return key in self._tasks

    @property
    def deleted_keys(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._deleted)

    @property
    def deletion_version(self) -> int:
        with self._lock:
            return self._deletion_version

    @property
    def stale_rebuilds(self) -> int:
        with self._lock:
            return self._stale_rebuilds

    def consume(
        self,
        item=None,
        *,
        events=(),
        deletions=(),
        seeds=(),
    ) -> tuple[str, ...]:
        affected, extracted_events, deleted, plan, checkpoint, digests, generation = (
            _extract(item)
        )
        all_events = list(extracted_events) + list(events)
        deleted.extend(_event_deletions(all_events))
        deleted.extend(str(key) for key in (deletions or ()) if key)
        with self._lock:
            seed_by_key = {}
            for entry in [*all_events, *seeds]:
                if isinstance(entry, AlbumSeed):
                    key = album_key(entry)
                    seed_by_key[key] = entry
                    if key not in affected:
                        affected.append(key)
                elif isinstance(entry, AlbumEvent) and not entry.deleted:
                    seed_by_key[entry.album_key] = entry.seed
            for key in affected:
                key = str(key)
                existing = self._tasks.get(key)
                seed = seed_by_key.get(key)
                if existing is None:
                    event = next(
                        (
                            entry
                            for entry in all_events
                            if isinstance(entry, AlbumEvent)
                            and entry.album_key == key
                        ),
                        None,
                    )
                    if seed is None and event is not None:
                        seed = event.seed
                    self._tasks[key] = _Task(
                        key,
                        seed=seed,
                        member_digest=event.member_digest if event else "",
                        authorized=event.authorized if event else True,
                        source_rev=event.source_rev if event else "",
                        plan=plan,
                        checkpoint=checkpoint,
                        digests=dict(digests),
                        generation=generation,
                    )
                else:
                    event = next(
                        (
                            entry
                            for entry in all_events
                            if isinstance(entry, AlbumEvent)
                            and entry.album_key == key
                            and not entry.deleted
                        ),
                        None,
                    )
                    if event is not None:
                        if event.member_digest:
                            if (
                                existing.member_digest
                                and existing.member_digest != event.member_digest
                            ):
                                existing.stale_reason = "queued_member_digest_changed"
                                existing.stale_rebuilds += 1
                                self._stale_rebuilds += 1
                            existing.member_digest = event.member_digest
                        if event.source_rev:
                            if (
                                existing.source_rev
                                and existing.source_rev != event.source_rev
                            ):
                                existing.stale_reason = "queued_source_rev_changed"
                                existing.stale_rebuilds += 1
                                self._stale_rebuilds += 1
                            existing.source_rev = event.source_rev
                        existing.authorized = event.authorized
                    if seed is not None:
                        existing.seed = seed
                    if plan is not None:
                        existing.plan = plan
                    if checkpoint is not None:
                        existing.checkpoint = checkpoint
                    if digests:
                        existing.digests.update(digests)
                    if generation:
                        existing.generation = generation
                self._deleted.discard(key)
            for key in deleted:
                self.cancel(key, deletion=True, reason="event_deleted")
            return tuple(self._tasks)

    def cancel(self, key: str, *, deletion: bool = False, reason: str = "") -> bool:
        with self._lock:
            task = self._tasks.pop(str(key), None)
            if deletion:
                self._deleted.add(str(key))
                self._deletion_version += 1
            if task is not None and reason:
                task.last_error = reason
            return task is not None

    def drop(self, key: str, reason: str = "") -> bool:
        return self.cancel(key, deletion=False, reason=reason)

    def refresh(self, key: str, state: AlbumState, *, seed: AlbumSeed | None = None) -> str:
        key = str(key)
        with self._lock:
            task = self._tasks.get(key)
            if task is None:
                return "missing"
            if state.deleted:
                self.cancel(key, deletion=True, reason="deleted")
                return "cancelled"
            if not state.authorized:
                self.cancel(key, deletion=False, reason="unauthorized")
                return "cancelled"
            if seed is not None:
                task.seed = seed
            elif state.seed is not None:
                task.seed = state.seed
            task.member_digest = state.member_digest
            task.authorized = True
            task.source_rev = state.source_rev
            task.stale_reason = ""
            return "refreshed"

    def mark_stale(self, key: str, reason: str = "stale_evidence") -> bool:
        with self._lock:
            task = self._tasks.get(key)
            if task is None:
                return False
            task.stale_reason = reason
            task.stale_rebuilds += 1
            self._stale_rebuilds += 1
            return True

    def record_attempt(self, key: str) -> int:
        with self._lock:
            task = self._tasks.get(key)
            if task is None:
                return 0
            task.attempts += 1
            return task.attempts

    def record_error(self, key: str, reason: str) -> None:
        with self._lock:
            task = self._tasks.get(key)
            if task is not None:
                task.last_error = reason

    def recheck(
        self,
        key: str,
        *,
        member_digest: str = "",
        authorized: bool = True,
        deleted: bool = False,
        source_rev: str = "",
        seed: AlbumSeed | None = None,
    ) -> str:
        """构建完成前的 CAS 复核：若期间被删/去权则取消，若成员或源版本漂移则标 stale 触发重建。"""
        key = str(key)
        with self._lock:
            task = self._tasks.get(key)
            if task is None:
                return "missing"
            if deleted:
                self.cancel(key, deletion=True, reason="deleted_at_completion")
                return "cancelled"
            if not authorized:
                self.cancel(key, deletion=False, reason="unauthorized_at_completion")
                return "cancelled"
            changed = bool(task.member_digest) and task.member_digest != member_digest
            if task.source_rev and source_rev and task.source_rev != source_rev:
                changed = True
            if seed is not None:
                task.seed = seed
            if not changed:
                if not task.member_digest:
                    task.member_digest = member_digest
                if not task.source_rev and source_rev:
                    task.source_rev = source_rev
                task.authorized = authorized
            if changed:
                task.member_digest = member_digest
                if source_rev:
                    task.source_rev = source_rev
                task.stale_reason = "member_digest_changed"
                task.stale_rebuilds += 1
                self._stale_rebuilds += 1
                return "stale"
            return "complete"

    def complete(
        self,
        key: str,
        *,
        member_digest: str = "",
        authorized: bool = True,
        deleted: bool = False,
        source_rev: str = "",
        seed: AlbumSeed | None = None,
    ) -> str:
        with self._lock:
            status = self.recheck(
                key,
                member_digest=member_digest,
                authorized=authorized,
                deleted=deleted,
                source_rev=source_rev,
                seed=seed,
            )
            if status == "complete":
                self._tasks.pop(str(key), None)
                return "completed"
            return status

    def state(self, key: str) -> dict | None:
        with self._lock:
            task = self._tasks.get(key)
            if task is None:
                return None
            return {
                "key": task.key,
                "member_digest": task.member_digest,
                "authorized": task.authorized,
                "attempts": task.attempts,
                "stale_rebuilds": task.stale_rebuilds,
                "stale_reason": task.stale_reason,
                "last_error": task.last_error,
            }

    def clone_task(self, key: str) -> QueuedTask | None:
        return self.task(key)

    def replace_seed(self, key: str, seed: AlbumSeed) -> None:
        with self._lock:
            task = self._tasks.get(str(key))
            if task is not None:
                task.seed = replace(
                    seed,
                    member_digest=seed.member_digest or task.member_digest,
                )
