"""Explicit T20 injection seams, epoch fencing and verified M4 rollback."""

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
    """Reuse raw verbatim for retries, including the fixed request id."""

    body: dict
    raw: bytes


def frames(items, envelope, *, field="rows", max_rows=None, isolate=None):
    """Split on full encoded envelopes; never silently drop an oversized event."""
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
        # Empty envelope includes [] and a fixed length batch hash. Only the
        # decimal part/from can change; calculate it for this prospective frame.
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


@dataclass(frozen=True)
class CutTiming:
    command: float
    last_old_response: float
    first_safe_response: float

    @property
    def seconds(self):
        return max(self.last_old_response, self.first_safe_response) - self.command


class Runtime:
    """Inject enrich/select_entry/kb_version into T20; hold tickets through replies."""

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

    def select_entry(self, original):
        with self._condition:
            if self._sqlite:
                return "sqlite"
            if self.enabled:
                return self.settings.work_kb_enhanced_socket
            return (self.settings.work_kb_base_socket or original) if self._retired else original

    def begin_request(self, original=""):
        with self._condition:
            self._next += 1
            ticket = Ticket(self._next, self.epoch, self.select_entry(original), self.enabled)
            self._tickets[ticket.number] = ticket
            return ticket

    def finish_request(self, ticket):
        with self._condition:
            if self._tickets.get(ticket.number) != ticket:
                raise Refused("ticket")
            del self._tickets[ticket.number]
            self._last = self.clock()
            self._completed[ticket.epoch] = self._last
            valid = ticket.epoch == self.epoch
            self._condition.notify_all()
            return valid

    def enrich(self, rows):
        with self._condition:
            if not self.enabled:
                return rows
            from app.m4_edge.wire import DEFS, validate

            bases = [base_doc(row) for row in rows]
            songs = [row for row in bases if row["key"]["kind"] == "song"]
            db = self.bindings.db
            db.execute("BEGIN")
            try:
                # BEGIN alone is deferred: acquire the read snapshot before
                # certifying its bytes, and keep it until projection completes.
                # This fences rollback-journal writers; identity rejects WAL.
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

    def manifest(self, *, generation, base, source_digest):
        """Freeze before begin; private paths never enter the wire Begin."""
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
        """Same immutable identity consumed by Rust WorkKbConfig/BindingLookup."""
        with self._condition:
            if not self.enabled:
                return None
            path = Path(self.settings.work_kb_bindings)
            before = path.stat()
            raw = path.read_bytes()
            after = path.stat()
            if (before.st_ino, before.st_size, before.st_mtime_ns) != (
                    after.st_ino, after.st_size, after.st_mtime_ns):
                raise Refused("bindings_changed")
            # Rust consumes a standalone immutable DB; never certify an unchecked WAL.
            wal = Path(str(path) + "-wal")
            if wal.exists() and wal.stat().st_size:
                raise Refused("bindings_wal")
            meta = dict(self.kb.execute("SELECT * FROM meta"))
            return {"version": self.kb_version,
                    "source_instance": self.settings.work_kb_source_instance,
                    "bindings_digest": sha256(raw).hexdigest(),
                    "dictionary_digest": meta["norm_version"], "format": 1}

    def freeze_manifest(self, path, **fields):
        """Durably pin a private transaction manifest before Coordinator.begin."""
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
        self._retired = self.enabled or self._retired
        self.enabled = False
        self.kb_version = None
        self._sqlite = sqlite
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
        """safe_response(ticket, deadline) completes the first authorized SQLite reply."""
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
        if self.bindings is not None:
            self.bindings.close()
            self.bindings = None
        if self.kb is not None:
            self.kb.close()
            self.kb = None

    def close(self):
        self.disable()
