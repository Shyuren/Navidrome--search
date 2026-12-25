"""控制面的双端目录一致性核验器：在放行路由切换或响应提交前校验本地与 sidecar 身份。

负责把 SQLite 代次、Rust sidecar 活跃代次、journal 发布回执和删除墓碑 epoch 串在一起比对，
避免两个后端出现代次分叉或删除滞后时仍对外宣称就绪。
"""

import json
import sqlite3
import threading
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from app.m4_edge.schema import SCHEMA
from app.m4_edge.wire import Pool
from app.m4_sync.admin import hex64, wire_seq
from app.m4_sync.coordinator import Coordinator
from app.m4_sync.docs import chain_digest, unsigned
from app.m4_sync.wal import DeletionKeeper
from app.search_backend import create_search_backend
from app.sqlite_backend import _DATABASE, _file_identity, _readonly

from . import ControlUnavailable


class Catalog:
    def __init__(self, root, settings):
        self.root = Path(root)
        self.sqlite = create_search_backend(replace(settings, search_backend="sqlite"))
        self.scope = self.sqlite._scope()
        self.keeper = DeletionKeeper(
            self.scope.directory,
            index_identity=self.scope.index_identity,
            source_key=self.scope.source_token,
        )
        self.query = Pool(settings.search_sidecar_socket)
        self.sync = None
        self.last = None
        self.deletion_epoch = None
        self.guard = threading.RLock()
        self.sequence = 0
        self.shadow_required = settings.m3_delta_enabled
        self.warm = None

    def bind(self, *, bootstrap=False):
        directory = self.root / "journal"
        if bootstrap:
            directory.mkdir(mode=0o700)
        self.sync = Coordinator.for_source(
            Path(self.query.path).with_name("admin.sock"),
            directory,
            self.sqlite.source_identity,
            index_identity=self.scope.index_identity,
            uid=self.query.uid,
            query_path=self.query.path,
            bootstrap=bootstrap,
        )
        return self.sync

    def check(self, identity, refs, expected_epoch):
        if identity != [self.scope.index_identity, self.scope.source_token]:
            raise ControlUnavailable
        return self.keeper.check(refs, expected_epoch)

    def local(self):
        """校验本地 SQLite 活跃代次已验证且文件 inode 未漂移，首次见到新代次时做一次只读探活。"""
        pointer = self.scope.pointer()
        gen = pointer["active"]
        if (
            not gen
            or gen in self.sqlite._disabled_generations(self.scope)
            or not self.scope.manifest(gen).verified
        ):
            raise ControlUnavailable
        path = self.scope.directory / gen / _DATABASE
        current = (gen, pointer["revision"], _file_identity(path))
        if self.warm != current:
            if self.warm and self.warm[:2] == current[:2]:
                raise ControlUnavailable
            with closing(_readonly(path, self.scope, gen)) as db:
                db.execute("SELECT 1 FROM catalog_entity LIMIT 1").fetchone()
            if _file_identity(path) != current[2]:
                raise ControlUnavailable
            self.warm = current
        return gen, pointer["revision"], self.keeper.check([])["epoch"]

    def check_pending(self, sync, pending):
        """恢复挂起的 publish 前，确认 sidecar、本地 SQLite、rollback.json 与影子映射四方完全对齐。"""
        from app.m4_sync.shadow import ShadowMapping, recover

        gen, _, _, raw = pending
        loaded = sync.log.manifest(gen)
        if not loaded:
            raise ControlUnavailable
        manifest, chain = loaded
        intent = json.loads(raw)
        ready = self.query.call("readyz")
        if (not ready["ready"] or ready["gen"] != gen or ready["schema"] != SCHEMA
                or ready["seq"] != intent["through"] or ready["seq"] != wire_seq(sync.log.through)
                or manifest["tx"] != intent["tx"] or manifest["generation"] != gen
                or chain != intent["digest"] or chain != chain_digest(sync._hashes(gen))):
            raise ControlUnavailable
        lease = self.query.call("acquire", gen=gen)
        try:
            if (lease["gen"], lease["seq"]) != (gen, ready["seq"]):
                raise ControlUnavailable
            local_gen, revision, epoch = self.local()
            path = self.root / "rollback.json"
            if path.is_symlink() or not path.is_file():
                raise ControlUnavailable
            pair = json.loads(path.read_bytes())
            scan = manifest["scan"]
            owner = self.sqlite.source_identity.source_key
            if epoch != sync.log.store.epoch or owner != manifest["source_key"]:
                raise ControlUnavailable
            for name, generation, rev in (("sidecar", gen, lease["rev"]),
                                          ("sqlite", local_gen, revision)):
                expected = dict(generation=generation, revision=rev, seq=ready["seq"],
                                deletion_epoch=epoch, source_key=owner, digest=scan)
                if any(pair[name][key] != value for key, value in expected.items()):
                    raise ControlUnavailable
            if hasattr(self.sqlite, "delta_checkpoint"):
                mapping_path = self.root / "shadow-map.json"
                if not mapping_path.is_file() or mapping_path.is_symlink():
                    raise ControlUnavailable
                mapping = ShadowMapping(mapping_path)
                checkpoint = recover(self.sqlite, mapping=mapping)
                local = local_gen, revision
                anchor = dict(tx=intent["tx"], gen=gen, through=ready["seq"], digest=chain, scan=scan)
                if (mapping.logical(*local) != ready["seq"] or mapping.physical(ready["seq"]) != local
                        or (checkpoint["generation"], checkpoint["revision"]) != local
                        or checkpoint["proof"]["intent"] != anchor or checkpoint["proof"]["scan"] != scan):
                    raise ControlUnavailable
        finally:
            self.query.call("release", lease=lease["lease"])

    def remote(self):
        """校验 Rust sidecar 的 readyz、最新 publish 回执、哈希链与读租约序列号是否与本地日志一致。"""
        sync = self.sync or self.bind()
        if not sync.ready:
            pending = sync.log.pending()
            if pending and pending[1] == "publish" and self.shadow_required:
                try:
                    self.check_pending(sync, pending)
                except (OSError, KeyError, TypeError, ValueError, RuntimeError, sqlite3.Error) as exc:
                    raise ControlUnavailable from exc
            sync.recover()
            if not sync.ready:
                raise ControlUnavailable
        ready = self.query.call("readyz")
        gen = ready["gen"]
        if not ready["ready"] or ready["schema"] != SCHEMA or not gen:
            raise ControlUnavailable
        receipts = sync.log.receipts(gen, "publish", latest=True)
        if not receipts:
            raise ControlUnavailable
        intent, reply = receipts[0]
        tip = sync.log.store.run(
            lambda db, e: db.execute(
                "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
            ).fetchone()
        )
        if tip != (gen,):
            raise ControlUnavailable
        if self.last is None or self.last[0] != gen:
            status = sync.admin.call("status", {"tx": intent["tx"]})
            if (
                status["state"] != "published"
                or status["digest"] != intent["digest"]
                or status["digest"] != chain_digest(sync._hashes(gen))
                or reply["gen"] != gen
            ):
                raise ControlUnavailable
        if ready["seq"] != wire_seq(sync.log.through):
            raise ControlUnavailable
        lease = self.query.call("acquire", gen=gen)
        try:
            if (
                lease["gen"] != gen
                or lease["seq"] != ready["seq"]
                or not sync.log.versioned(gen)
                or sync._build(gen).physical != lease["rev"]
                or sync.log.binding(gen)[2] != lease["seq"]
            ):
                raise ControlUnavailable
            self.deletion_epoch = sync.log.store.epoch
            self.last = (gen, lease["rev"], lease["seq"], self.deletion_epoch)
            return gen, lease["rev"], lease["seq"], ready["lag_ms"]
        finally:
            self.query.call("release", lease=lease["lease"])

    def observe(self, backend):
        with self.guard:
            if backend == "sqlite":
                gen, rev, self.deletion_epoch = self.local()
                return gen, rev, self.sequence, 0
            # 一旦检测到影子 SQLite 代次存在，此后始终强制双端删除 epoch 对齐，防止退化成单边校验
            if self.shadow_required or self.warm or self.scope.pointer()["active"]:
                self.shadow_required = True
                _, _, local_epoch = self.local()
                result = self.remote()
                if self.deletion_epoch != local_epoch:
                    raise ControlUnavailable
                return result
            return self.remote()

    def validate(self, backend, stamp, refs):
        with self.guard:
            if backend == "sqlite":
                if self.local() != (stamp[0], stamp[1], stamp[3]):
                    raise ControlUnavailable
            elif (
                (
                    not self.sync.ready
                    or self.last != tuple(stamp)
                    or self.sync.log.store.epoch != stamp[3]
                    or wire_seq(self.sync.log.through) != stamp[2]
                )
                or self.shadow_required
                and not self.keeper.check(refs, stamp[3])["valid"]
            ):
                raise ControlUnavailable

    def proven(self):
        """回切 SQLite 的硬门禁：要求校验器产出的 rollback.json 精确匹配双端代次、序列号、摘要与删除 epoch。"""
        try:
            with self.guard:
                proof = self.root / "rollback.json"
                if proof.is_symlink() or not proof.is_file():
                    return False
                data = json.loads(proof.read_bytes())
                a, b = data["sidecar"], data["sqlite"]
                sync = self.sync or self.bind()
                gen, rev, epoch = self.local()
                tip = sync.log.store.run(
                    lambda db, e: db.execute(
                        "SELECT gen FROM writes WHERE op='publish' AND reply IS NOT NULL ORDER BY id DESC LIMIT 1"
                    ).fetchone()
                )
                if (
                    not sync.ready
                    or tip != (a["generation"],)
                    or not sync.log.versioned(a["generation"])
                    or sync._build(a["generation"]).physical != a["revision"]
                    or not all(
                        unsigned(item[k]) for item in (a, b) for k in ("seq", "deletion_epoch")
                    )
                    or not unsigned(a["revision"])
                    or a["seq"] != wire_seq(sync.log.through)
                    or (
                        self.last and self.last != (a["generation"], a["revision"], a["seq"], epoch)
                    )
                    or (b["generation"], b["revision"]) != (gen, rev)
                    or not hex64(a["digest"])
                    or a["source_key"] != self.sqlite.source_identity.source_key
                    or epoch != sync.log.store.epoch
                    or a["deletion_epoch"] != epoch
                    or any(a[k] != b[k] for k in ("source_key", "seq", "digest", "deletion_epoch"))
                ):
                    return False
                self.sequence = a["seq"]
                return True
        except (sqlite3.Error, OSError, KeyError, ValueError, RuntimeError, TypeError):
            return False

    def close(self):
        self.query.close()
        self.keeper.close()
        if self.sync:
            self.sync.log.store.close()
