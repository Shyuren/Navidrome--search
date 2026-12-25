"""作品知识库运行时：负责多代次（slot）热切换、请求票据排空、文档增强与回滚围栏。

作为 Python 侧注入到 T20/Edge 与同步链路的桥接层：每次请求通过 begin_request 拿票据，
切代（activate_generation / rollback_generation / disable）时递增 epoch 并等待旧票据排空，
确保单次请求内查 KB、读 bindings 和回源水合都锚定在同一个不可变快照上。
"""

import os
import threading
import time
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from app.m4_sync import docs

MAX_BYTES = 8 * 1024 * 1024


class Refused(ValueError):
    pass


def base_doc(row):
    return {key: row[key] for key in docs.PROPERTY_ORDER}


@dataclass(frozen=True)
class Frame:
    """预编码好的单帧报文；重试时直接复用原始 raw 字节（含固定 rid），防止二次编码产生差异。"""

    body: dict
    raw: bytes


def frames(items, envelope, *, field="rows", max_rows=None, isolate=None):
    """按完整编码后的 8 MiB 信封边界切分 batch/delta 帧；单条超限时绝不静默丢弃事件。"""
    limit = 512 if field == "events" else 2048
    max_rows = limit if max_rows is None else max_rows
    if field not in {"rows", "events"} or not 1 <= max_rows <= limit:
        raise Refused("rows")
    block = []
    block_bytes = 2
    part = 0

    def frame(rows):
        body = dict(envelope)
        body[field] = rows
        if field == "rows":
            body["part"] = envelope.get("part", 0) + part
            body["sha256"] = docs.part_sha256(rows)
        else:
            body["from"] = rows[0]["seq"]
        return Frame(body, docs.encode(body))

    previous = None
    for item in items:
        if field == "rows":
            item = docs.canonical_doc(item)
            docs.validate(item)
        else:
            from app.m4_edge.wire import DEFS, validate

            validate(item, DEFS["Event"])
            if previous is not None and item["seq"] != previous + 1:
                raise Refused("sequence")
            previous = item["seq"]
        size = len(docs.encode(item))
        # 空信封已包含固定长度的 batch sha256 和空数组，只有十进制 part/from 位数会随分片递增微调，
        # 因此对当前候选帧现算信封开销，确保整帧字节数严格不超过 MAX_BYTES
        overhead = len(frame([] if field == "rows" else [item]).raw)
        if field == "events":
            overhead -= size
        candidate_bytes = overhead + block_bytes - 2 + size + bool(block)
        if block and (len(block) == max_rows or candidate_bytes > MAX_BYTES):
            yield frame(block)
            part += 1
            block = []
            block_bytes = 2
        if len(frame([item]).raw) > MAX_BYTES:
            if isolate is None or field == "events":
                raise Refused("oversize")
            isolate(item)
            continue
        block.append(item)
        block_bytes += size + (len(block) > 1)
    if block:
        yield frame(block)


@dataclass(frozen=True)
class Ticket:
    number: int
    epoch: int
    entry: str
    enhanced: bool
    generation: str = ""


@dataclass(frozen=True)
class CutTiming:
    command: float
    last_old_response: float
    first_safe_response: float

    @property
    def seconds(self):
        return max(self.last_old_response, self.first_safe_response) - self.command


@dataclass(frozen=True)
class SwitchTiming:
    command: float
    completed: float
    drained_old: int = 0

    @property
    def seconds(self):
        return max(0.0, self.completed - self.command)


@dataclass(frozen=True)
class GenerationSpec:
    """Runtime 消费的不可变灰度代次描述：绑定代次/修订号、KB 版本、bindings 摘要与删除围栏。"""

    generation: str
    revision: int | str
    seq: int
    kb_version: str
    bindings_digest: str
    dictionary_digest: str
    snapshot_dir: str
    bindings_path: str
    deletion_fence: int = 0
    epoch: str = ""
    source_instance: str = ""

    def tuple(self):
        return (
            self.generation,
            self.revision,
            self.seq,
            self.kb_version,
            self.bindings_digest,
            self.dictionary_digest,
        )


@dataclass
class _Slot:
    spec: GenerationSpec
    kb: object
    bindings: object
    identity: dict
    stat: tuple


class Runtime:
    """管理单/多代次 KB 与 bindings 的生命周期、请求票据排空、文档 enrich 与受控回滚。"""

    def __init__(self, settings, *, clock=time.monotonic):
        self.settings = settings
        self.clock = clock
        self.enabled = settings.work_kb_enabled
        self.kb_version = settings.work_kb_version if self.enabled else None
        self.kb = self.bindings = None
        self.epoch = 0
        self._condition = threading.Condition(threading.RLock())
        self._tickets = {}
        self._next = 0
        self._last = clock()
        self._completed = {}
        self._manifests = {}
        self._pinned_bindings = None
        self._sqlite = False
        self._retired = False
        self._slots = {}
        self._active_generation = None
        self._active_spec = None
        self._rollback_generation = None
        self._switching = False
        self._fail_closed = False
        self.truncated = 0
        if not self.enabled:
            return
        from .bindings import Bindings
        from .build import open_kb

        try:
            self.kb = open_kb(settings.work_kb_snapshot_dir)
            version = self.kb.execute("SELECT value FROM meta WHERE key='kb_version'").fetchone()[0]
            if version != self.kb_version:
                raise Refused("kb_version")
            self.bindings = Bindings(settings.work_kb_bindings, self.kb, readonly=True)
            if self.bindings.db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Refused("bindings")
        except BaseException:
            self._unload()
            raise

    def select_entry(self, original, *, generation=None):
        with self._condition:
            if self._fail_closed:
                raise Refused("fail_closed")
            if self._sqlite:
                return "sqlite"
            if generation is not None and generation not in self._slots:
                raise Refused("generation")
            if self.enabled or self._active_generation is not None:
                return self.settings.work_kb_enhanced_socket or "enhanced"
            return (self.settings.work_kb_base_socket or original) if self._retired else original

    def begin_request(self, original="", *, generation=None, entry=None):
        with self._condition:
            while self._switching and not self._fail_closed:
                self._condition.wait()
            if self._fail_closed:
                raise Refused("fail_closed")
            chosen = generation if generation is not None else self._active_generation
            if chosen is not None and chosen not in self._slots:
                raise Refused("generation")
            if entry is None:
                entry = self.select_entry(original, generation=chosen)
            self._next += 1
            ticket = Ticket(
                self._next,
                self.epoch,
                entry,
                self.enabled or chosen is not None,
                chosen or "",
            )
            self._tickets[ticket.number] = ticket
            return ticket

    def finish_request(self, ticket):
        with self._condition:
            if self._tickets.get(ticket.number) != ticket:
                raise Refused("ticket")
            del self._tickets[ticket.number]
            self._last = self.clock()
            self._completed[ticket.epoch] = self._last
            valid = ticket.epoch == self.epoch and not self._fail_closed
            self._condition.notify_all()
            return valid

    def work_ids_for_query(self, query, *, ticket):
        """在与本次请求绑定完全相同的不可变 KB 快照上展开作品/系列查询，拒绝跨 epoch 迟到请求。"""
        from .m6_album import expand_work_query

        with self._condition:
            if self._fail_closed or ticket.epoch != self.epoch:
                raise Refused("late_epoch")
            slot = self._slots.get(ticket.generation)
            if slot is None:
                raise Refused("generation")
            return expand_work_query(slot.kb, query)

    def enrich(self, rows, *, ticket=None):
        with self._condition:
            if self._fail_closed:
                raise Refused("fail_closed")
            if ticket is not None and ticket.epoch != self.epoch:
                raise Refused("late_epoch")
            slot = None
            if ticket is not None and ticket.generation:
                slot = self._slots.get(ticket.generation)
                if slot is None:
                    raise Refused("generation")
            elif self._active_generation is not None:
                slot = self._slots.get(self._active_generation)
                if slot is None:
                    raise Refused("generation")
            if slot is None:
                if not self.enabled:
                    return rows
                return self._enrich_legacy(rows)
            return self._enrich_slot(slot, rows)

    def _enrich_legacy(self, rows):
        from app.m4_edge.wire import DEFS, validate

        bases = [base_doc(row) for row in rows]
        songs = [row for row in bases if row["key"]["kind"] == "song"]
        db = self.bindings.db
        db.execute("BEGIN")
        try:
            # SQLite 的 BEGIN 是延迟开启快照的：先做一次读查询真正拿到读快照，
            # 再核对 bindings_digest 并持有到整批投影完成，挡住 rollback-journal 并发写入（WAL 会被 identity 拒掉）
            db.execute("SELECT 1 FROM binding LIMIT 1").fetchall()
            if (self._pinned_bindings is not None
                    and self.identity()["bindings_digest"] != self._pinned_bindings):
                raise Refused("bindings_changed")
            projections = iter(self.bindings.lookup(
                self.bindings.key(self.settings.work_kb_source_instance, row) for row in songs
            ))
            result = []
            for row in bases:
                if row["key"]["kind"] == "song":
                    projection = next(projections)
                    self.truncated += projection.truncated
                    row = row | projection.wire()
                validate(row, DEFS["Doc"])
                result.append(docs.canonical_doc(row))
            return result
        finally:
            db.rollback()

    def _enrich_slot(self, slot, rows):
        from app.m4_edge.wire import DEFS, validate

        self._check_slot(slot)
        if (self._pinned_bindings is not None
                and slot.spec.bindings_digest != self._pinned_bindings):
            raise Refused("bindings_changed")
        bases = [base_doc(row) for row in rows]
        songs = [row for row in bases if row["key"]["kind"] == "song"]
        db = slot.bindings.db
        db.execute("BEGIN")
        try:
            db.execute("SELECT 1 FROM binding LIMIT 1").fetchall()
            projections = iter(slot.bindings.lookup(
                slot.bindings.key(slot.identity["source_instance"], row) for row in songs
            ))
            result = []
            for row in bases:
                if row["key"]["kind"] == "song":
                    projection = next(projections)
                    self.truncated += projection.truncated
                    row = row | projection.wire()
                validate(row, DEFS["Doc"])
                result.append(docs.canonical_doc(row))
            return result
        finally:
            db.rollback()

    def manifest(self, *, generation, base, source_digest):
        """在 begin 之前冻结本轮增强清单；私有文件路径绝不进入发往 Rust 的线协议报文。"""
        with self._condition:
            if not self.enabled:
                return None
            from .sources.cache import digest

            identity = self.identity()
            value = {"gen": generation, "base": base, "source_digest": source_digest,
                     "kb_version": self.kb_version, "bindings": identity["bindings_digest"],
                     "format": 1, "dictionary": identity["dictionary_digest"]}
            value |= {"checksum": digest(value)}
            prior = self._manifests.setdefault(generation, value)
            if prior != value:
                raise Refused("manifest_changed")
            return dict(prior)

    def identity(self):
        """生成与 Rust WorkKbConfig / BindingLookup 完全一致的不可变身份摘要（拒绝存在非空 WAL）。"""
        with self._condition:
            if not self.enabled:
                return None
            slot = self._active_slot()
            if slot is not None:
                self._check_slot(slot)
                return dict(slot.identity)
            path = Path(self.settings.work_kb_bindings)
            before = path.stat()
            raw = path.read_bytes()
            after = path.stat()
            if (before.st_ino, before.st_size, before.st_mtime_ns) != (
                    after.st_ino, after.st_size, after.st_mtime_ns):
                raise Refused("bindings_changed")
            # Rust 侧以只读单文件消费 bindings.db，绝不放行带未合并 WAL 的文件
            wal = Path(str(path) + "-wal")
            if wal.exists() and wal.stat().st_size:
                raise Refused("bindings_wal")
            meta = dict(self.kb.execute("SELECT * FROM meta"))
            return {"version": self.kb_version,
                    "source_instance": self.settings.work_kb_source_instance,
                    "bindings_digest": sha256(raw).hexdigest(),
                    "dictionary_digest": meta["norm_version"], "format": 1}

    def _active_slot(self):
        if self._active_generation is None:
            return None
        return self._slots.get(self._active_generation)

    def _check_slot(self, slot):
        path = Path(slot.spec.bindings_path)
        try:
            stat = path.stat()
        except OSError:
            raise Refused("bindings_changed") from None
        if (stat.st_ino, stat.st_size, stat.st_mtime_ns) != slot.stat:
            raise Refused("bindings_changed")
        wal = Path(str(path) + "-wal")
        if wal.exists() and wal.stat().st_size:
            raise Refused("bindings_wal")

    def _load_slot(self, spec):
        if not isinstance(spec, GenerationSpec):
            raise Refused("generation_spec")
        if (not isinstance(spec.generation, str) or not spec.generation
                or type(spec.seq) is not int or spec.seq < 0
                or type(spec.deletion_fence) is not int or spec.deletion_fence < 0
                or not isinstance(spec.kb_version, str) or not spec.kb_version
                or not isinstance(spec.bindings_digest, str)
                or len(spec.bindings_digest) != 64
                or not isinstance(spec.dictionary_digest, str)
                or not spec.dictionary_digest):
            raise Refused("generation_spec")
        path = Path(spec.bindings_path)
        snapshot = Path(spec.snapshot_dir)
        if not path.is_absolute() or not snapshot.is_absolute():
            raise Refused("generation_spec")
        from .bindings import Bindings
        from .build import open_kb

        kb = None
        bindings = None
        try:
            before = path.stat()
            raw = path.read_bytes()
            after = path.stat()
            if (before.st_ino, before.st_size, before.st_mtime_ns) != (
                    after.st_ino, after.st_size, after.st_mtime_ns):
                raise Refused("bindings_changed")
            wal = Path(str(path) + "-wal")
            if wal.exists() and wal.stat().st_size:
                raise Refused("bindings_wal")
            if sha256(raw).hexdigest() != spec.bindings_digest:
                raise Refused("bindings_digest")
            kb = open_kb(snapshot)
            version = kb.execute("SELECT value FROM meta WHERE key='kb_version'").fetchone()[0]
            if version != spec.kb_version:
                raise Refused("kb_version")
            meta = dict(kb.execute("SELECT * FROM meta"))
            if meta.get("norm_version") != spec.dictionary_digest:
                raise Refused("dictionary_digest")
            bindings = Bindings(path, kb, readonly=True)
            if bindings.db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Refused("bindings")
            identity = {
                "version": spec.kb_version,
                "source_instance": spec.source_instance or self.settings.work_kb_source_instance,
                "bindings_digest": spec.bindings_digest,
                "dictionary_digest": spec.dictionary_digest,
                "format": 1,
            }
            return _Slot(
                spec,
                kb,
                bindings,
                identity,
                (before.st_ino, before.st_size, before.st_mtime_ns),
            )
        except BaseException:
            if bindings is not None:
                bindings.close()
            if kb is not None:
                kb.close()
            raise

    def stage_generation(self, spec):
        """预加载并校验候选代次到独立 slot，不干扰当前在线代次，且禁止候选复用在线 bindings 文件。"""
        slot = self._load_slot(spec)
        with self._condition:
            if self._fail_closed:
                slot.bindings.close()
                slot.kb.close()
                raise Refused("fail_closed")
            existing = self._slots.get(spec.generation)
            if existing is not None:
                slot.bindings.close()
                slot.kb.close()
                if existing.spec != spec:
                    raise Refused("generation_conflict")
                return existing.spec
            active = self._active_slot()
            if active is not None and Path(spec.bindings_path).samefile(active.spec.bindings_path):
                slot.bindings.close()
                slot.kb.close()
                raise Refused("active_bindings")
            self._slots[spec.generation] = slot
            return spec

    def adopt_generation(self, spec):
        """启动时为尚未激活的 Runtime 直接挂载一个已校验的基线代次。"""
        slot = self._load_slot(spec)
        with self._condition:
            if self._active_generation is not None:
                slot.bindings.close()
                slot.kb.close()
                raise Refused("already_active")
            old_kb, old_bindings = self.kb, self.bindings
            self._slots[spec.generation] = slot
            self._active_generation = spec.generation
            self._active_spec = spec
            self.kb = slot.kb
            self.bindings = slot.bindings
            self.kb_version = spec.kb_version
            self.enabled = True
            self._sqlite = False
            self._retired = False
            if old_bindings is not None and old_bindings is not slot.bindings:
                old_bindings.close()
            if old_kb is not None and old_kb is not slot.kb:
                old_kb.close()
            return slot.spec

    def discard_generation(self, generation):
        with self._condition:
            if generation == self._active_generation or generation == self._rollback_generation:
                raise Refused("generation_in_use")
            if any(ticket.generation == generation for ticket in self._tickets.values()):
                raise Refused("generation_in_use")
            slot = self._slots.pop(generation, None)
            if slot is None:
                return
            slot.bindings.close()
            slot.kb.close()

    def active_generation(self):
        with self._condition:
            return self._active_generation

    def has_generation(self, generation):
        with self._condition:
            return generation in self._slots

    def rollback_generation(self, generation=None, *, safe_probe=None, timeout=3):
        """切回已保留的上一代验证槽位：先查删除围栏不回退且水位一致，切后跑探针并排空旧 epoch 票据。"""
        command = self.clock()
        deadline = command + min(timeout, 3)
        with self._condition:
            if self._fail_closed:
                raise Refused("fail_closed")
            if generation is None:
                generation = self._rollback_generation
            if generation is None or generation == self._active_generation:
                raise Refused("rollback_not_ready")
            target = self._slots.get(generation)
            current = self._active_slot()
            if target is None:
                raise Refused("rollback_not_ready")
            current_fence = current.spec.deletion_fence if current is not None else 0
            if target.spec.deletion_fence < current_fence:
                raise Refused("deletion_fence_regression")
            if current and (target.spec.seq, target.spec.epoch, target.spec.source_instance) != (
                    current.spec.seq, current.spec.epoch, current.spec.source_instance):
                raise Refused("watermark_mismatch")
            self._check_slot(target)
            if self._switching:
                raise Refused("switching")
            self._switching = True
            try:
                old_epoch = self.epoch
                self.epoch += 1
                self._active_generation = generation
                self._active_spec = target.spec
                self._rollback_generation = None
                self.kb = target.kb
                self.bindings = target.bindings
                self.kb_version = target.spec.kb_version
                self.enabled = True
                self._sqlite = False
                self._retired = False
                self._completed[self.epoch] = self.clock()
            finally:
                self._switching = False
                self._condition.notify_all()
        ticket = self.begin_request(entry=self.select_entry("", generation=generation),
                                    generation=generation)
        try:
            if safe_probe is not None:
                safe_probe(ticket, deadline)
        finally:
            accepted = self.finish_request(ticket)
        first = self.clock()
        if not accepted:
            raise Refused("late_epoch")
        with self._condition:
            while any(t.epoch < self.epoch for t in self._tickets.values()):
                remaining = deadline - self.clock()
                if remaining <= 0:
                    raise Refused("drain_timeout")
                self._condition.wait(min(remaining, 0.05))
            last = max(
                (at for epoch, at in self._completed.items() if epoch <= old_epoch),
                default=self._last,
            )
            timing = CutTiming(command, max(command, last), first)
            if timing.seconds > min(timeout, 3):
                raise Refused("rollback_timeout")
            return timing

    def activate_generation(self, generation, *, rollback_ready=True, timeout=3):
        """串行短切：先排空旧 epoch 在途票据再切换活跃代次，并把旧代次留作回滚槽位。"""
        command = self.clock()
        deadline = command + min(timeout, 3)
        drained = 0
        with self._condition:
            if self._fail_closed:
                raise Refused("fail_closed")
            target = self._slots.get(generation)
            if target is None:
                raise Refused("unknown_generation")
            if not (rollback_ready() if callable(rollback_ready) else rollback_ready):
                raise Refused("rollback_not_ready")
            current = self._active_slot()
            if (current is not None
                    and target.spec.deletion_fence < current.spec.deletion_fence):
                raise Refused("deletion_fence_regression")
            if any(t.generation == generation and t.epoch != self.epoch
                   for t in self._tickets.values()):
                raise Refused("generation_epoch")
            if self._switching:
                raise Refused("switching")
            self._switching = True
            try:
                old_epoch = self.epoch
                while any(t.epoch == old_epoch for t in self._tickets.values()):
                    remaining = deadline - self.clock()
                    if remaining <= 0:
                        raise Refused("drain_timeout")
                    self._condition.wait(min(remaining, 0.05))
                self._check_slot(target)
                if self.clock() > deadline:
                    raise Refused("drain_timeout")
                drained = sum(1 for epoch in self._completed if epoch == old_epoch)
                old_generation = self._active_generation
                self.epoch += 1
                self._active_generation = generation
                self._active_spec = target.spec
                if old_generation and old_generation != generation:
                    self._rollback_generation = old_generation
                self.kb = target.kb
                self.bindings = target.bindings
                self.kb_version = target.spec.kb_version
                self.enabled = True
                self._sqlite = False
                self._retired = False
                self._completed[self.epoch] = self.clock()
                completed = self.clock()
            finally:
                self._switching = False
                self._condition.notify_all()
        return SwitchTiming(command, completed, drained)

    def fail_closed(self):
        """无可用回滚副本时进入 fail-closed，递增 epoch 并拒绝一切后续读取。"""
        with self._condition:
            self._fail_closed = True
            self._retired = self.enabled or self._retired
            self.enabled = False
            self.kb_version = None
            self._active_generation = None
            self.epoch += 1
            self._condition.notify_all()

    def freeze_manifest(self, path, **fields):
        """在 Coordinator.begin 前把私有事务清单以 O_EXCL + fsync 持久化并钉住 bindings 摘要。"""
        with self._condition:
            value = self.manifest(**fields)
            if value is None:
                return None
            path = Path(path)
            raw = docs.encode(value)
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                if path.is_symlink() or path.read_bytes() != raw:
                    raise Refused("manifest_changed") from None
            else:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            self._pinned_bindings = value["bindings"]
            return value

    def apply_shadow(self, writer, delta, expected_generation, *, mapping, seq, first_seq=None):
        from app.m4_sync.shadow import apply

        return apply(writer, delta, expected_generation, mapping=mapping,
                     seq=seq, first_seq=first_seq)

    def _retire(self, *, sqlite=False):
        self._retired = self.enabled or self._retired or self._active_generation is not None
        self.enabled = False
        self.kb_version = None
        self._sqlite = sqlite
        self._active_generation = None
        self._active_spec = None
        self._rollback_generation = None
        self.epoch += 1

    def _drain(self, deadline):
        while any(ticket.epoch != self.epoch for ticket in self._tickets.values()):
            remaining = deadline - self.clock()
            if remaining <= 0:
                raise Refused("drain_timeout")
            self._condition.wait(min(remaining, 0.05))
        return max((at for epoch, at in self._completed.items() if epoch < self.epoch),
                   default=self._last)

    def disable(self, *, timeout=3):
        with self._condition:
            self._retire()
            last = self._drain(self.clock() + min(timeout, 3))
            self._unload()
            return last

    def rollback(self, sidecar, replica, *, mapping, safe_response, timeout=3):
        """经 shadow.rollback_ready 核验后回退到 SQLite，由 safe_response 产出首个授权响应并排空旧票据。"""
        from app.m4_sync.shadow import rollback_ready

        command = self.clock()
        deadline = command + min(timeout, 3)
        with self._condition:
            if not rollback_ready(sidecar, replica, mapping=mapping):
                raise Refused("rollback_not_ready")
            self._retire(sqlite=True)
        ticket = self.begin_request()
        try:
            safe_response(ticket, deadline)
        finally:
            accepted = self.finish_request(ticket)
        first = self.clock()
        if not accepted:
            raise Refused("late_epoch")
        with self._condition:
            last = self._drain(deadline)
            self._unload()
        timing = CutTiming(command, max(command, last), first)
        if timing.seconds > min(timeout, 3):
            raise Refused("rollback_timeout")
        return timing

    def _unload(self):
        closed = set()
        for slot in list(self._slots.values()):
            if id(slot.bindings) not in closed:
                slot.bindings.close()
                closed.add(id(slot.bindings))
            if id(slot.kb) not in closed:
                slot.kb.close()
                closed.add(id(slot.kb))
        self._slots.clear()
        if self.bindings is not None and id(self.bindings) not in closed:
            self.bindings.close()
            closed.add(id(self.bindings))
        self.bindings = None
        if self.kb is not None and id(self.kb) not in closed:
            self.kb.close()
            closed.add(id(self.kb))
        self.kb = None

    def close(self):
        self.disable()
