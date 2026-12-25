"""带前后快照一致性证明的全量目录构建与原子发布器。

协调数据源（本地只读 DB 或 Navidrome API）与 SearchBackend 的构建会话：
先取构建前 proof，再按批写入并维持哈希链，支持进程重启按 stage_id 断点续建；
只有遍历结束、复核前后 proof 一致且实体去重计数与来源完全吻合时，才原子发布新代次。
"""

import asyncio
import hashlib
import json
import time
from dataclasses import asdict, replace

from app.catalog_delta import alias_fingerprint, canonical_source_url
from app.navidrome_db_source import NavidromeDbSyncSource
from app.search_backend import create_search_backend
from app.sqlite_backend import validate_checkpoint
from app.sync_sources import CatalogDigest, NavidromeApiSyncSource, SyncBatch, batch_digest


class CatalogBuildError(RuntimeError):
    """数据源未能证明一次完整且在构建期间未漂移的目录快照。"""


class CatalogBuilder:
    """全量目录构建编排器，负责来源探测、续传衔接、隔离过滤与发布前核验。"""
    def __init__(self, settings, *, client=None, source=None):
        self.settings = settings
        self.source_kind = "db" if settings.navidrome_db_path else "api"
        self.source = source or (
            NavidromeDbSyncSource(settings.navidrome_db_path, batch_size=settings.sync_page_size)
            if self.source_kind == "db" else NavidromeApiSyncSource(
                settings.navidrome_url, settings.navidrome_user, settings.navidrome_password,
                client=client, page_size=settings.sync_page_size,
            )
        )
        self.backend = create_search_backend(settings)
        self.backend._delta_alias_path = settings.custom_aliases_path
        if isinstance(self.source, (NavidromeApiSyncSource, NavidromeDbSyncSource)):
            self.source._delta_backend = self.backend
        if isinstance(self.source, NavidromeDbSyncSource):
            self.source._delta_url = canonical_source_url(settings.navidrome_url)
        self._identity = self._capabilities = None
        self.checkpoint = None

    async def probe_identity(self):
        if isinstance(self.source, NavidromeDbSyncSource):
            with self.backend.read_lease(allow_disabled=True) as lease:
                self._identity, self._capabilities = await self.source.probe_identity(
                    previous=lease.connection)
        else:
            self._identity, self._capabilities = await self.source.probe_identity()
        if isinstance(self.source, NavidromeApiSyncSource):
            await self.source.refresh_proof()
            self._identity = self.source._identity
        return self._identity

    def source_proof(self):
        return self.source.source_proof()

    async def build(self, checkpoint=None):
        from app.m4_sync.isolation import Projection, evidence

        session = None
        try:
            validate_checkpoint(checkpoint or {})
            if self._identity is None or isinstance(self.source, NavidromeDbSyncSource):
                await self.probe_identity()
            before = self.source_proof()
            projection = Projection(self._identity.source_key, evidence(self.source))
            totals = before.get("authoritative_counts", {})
            if isinstance(self.source, NavidromeApiSyncSource) and (
                set(totals) != {"song", "album", "artist"} or any(v is None for v in totals.values())
            ):
                raise CatalogBuildError("API coverage is unproven: authoritative totals are missing")
            if before.get("source_key") != self._identity.source_key:
                raise CatalogBuildError("Source proof does not match the probed identity")
            proof_hash = hashlib.sha256(json.dumps(before, sort_keys=True).encode()).hexdigest()
            if checkpoint and (checkpoint.get("proof", before) != before or
                               checkpoint.get("proof_hash", proof_hash) != proof_hash):
                raise CatalogBuildError("Checkpoint belongs to a different source snapshot")
            # 后端目录由配置指纹绑定，上游实例身份记在 ingest proof 里；绝不把探测账号或凭据落盘
            if checkpoint and checkpoint.get("stage_id"):
                session, staged_proof, cursor = self.backend.resume_generation(checkpoint["stage_id"])
                if staged_proof != before:
                    raise CatalogBuildError("Registered stage belongs to a changed source snapshot")
            else:
                session = self.backend.begin_generation(self.backend.source_identity)
                session.prepare(before)
                cursor = {"kind": "song", "sort": "id", "chain": CatalogDigest().hexdigest(),
                          "stage_id": session._generation_id, "complete": False}
                session.apply_batch(SyncBatch(checkpoint=cursor))
            self.checkpoint = {**cursor, "proof_hash": proof_hash}
            complete = cursor.get("complete", False)
            iterate = getattr(self.source, "iter_catalog_batches", self.source.iter_full_batches)
            authorized = set(before["libraries"])
            ingestion = CatalogDigest(cursor.get("chain"))
            if complete:
                iterator = _empty_batches()
            elif isinstance(self.source, NavidromeApiSyncSource):
                iterator = iterate(cursor, expected_totals=totals)
            else:
                iterator = iterate(cursor)
            async for batch in iterator:
                if complete:
                    raise CatalogBuildError("Source produced data after its completion marker")
                batch_digest(batch, ingestion)
                if hasattr(session, "set_projection"):
                    batch = projection.batch(batch)
                    session.set_projection(projection)
                next_cursor = {**batch.checkpoint, "chain": ingestion.hexdigest(),
                               "stage_id": session._generation_id, "complete": batch.complete}
                # 把未出现在本次授权 libraries 里的 library_id 置空，防越权曲库数据混进索引
                batch = replace(batch, **{
                    kind: tuple(replace(record, library_id=(
                        record.library_id if record.library_id in authorized else None))
                        for record in getattr(batch, kind))
                    for kind in ("songs", "albums", "artists")
                }, artist_edges=tuple(replace(edge, library_id=(
                    edge.library_id if edge.library_id in authorized else None))
                    for edge in batch.artist_edges), checkpoint=next_cursor)
                session.apply_batch(batch)
                self.checkpoint = {**next_cursor, "proof_hash": proof_hash}
                complete = batch.complete
            if not complete:
                raise CatalogBuildError("Source traversal did not complete")
            if isinstance(self.source, NavidromeApiSyncSource):
                if ingestion.hexdigest() != before["scan"]:
                    raise CatalogBuildError("Ingested IDs, projections or relations differ from source proof")
                await self.source.refresh_proof(reprobe_libraries=True)
            after = self.source_proof()
            if before != after or projection.records != evidence(self.source):
                raise CatalogBuildError("Source changed during catalog construction")
            aliases = None
            if isinstance(self.source, (NavidromeApiSyncSource, NavidromeDbSyncSource)):
                aliases = alias_fingerprint(self.settings.custom_aliases_path)
            session.reconcile(self.settings.custom_aliases_path)
            manifest = session.verify()
            actual = dict(zip(("song", "album", "artist"), (
                manifest.song_count, manifest.album_count, manifest.artist_count), strict=True))
            expected = dict(before.get("counts", {}))
            for kind, ident in {(kind, ident) for _, kind, ident in projection.hidden}:
                expected[kind] -= 1
            if actual != expected:
                raise CatalogBuildError("Distinct catalog counts differ from the source proof")
            final_checkpoint = None
            if aliases is not None:
                if aliases != alias_fingerprint(self.settings.custom_aliases_path):
                    raise CatalogBuildError("Alias dictionary changed during catalog construction")
                final_checkpoint = {
                    "updated_at": before.get("updated_at", self.checkpoint.get("updated_at", "")),
                    "last_full_inventory_at": int(time.time()),
                    "aliases": aliases,
                }
            session.record_proof(before, self.source_kind, asdict(self._capabilities),
                                 delta_checkpoint=final_checkpoint)
            return self.backend.publish_generation(session)
        except BaseException as exc:
            if session is not None:
                # 失败时只释放 stage 租约而保留已提交边界，方便进程重启后从断点续建；
                # 释放后当前调用方不能再往这个 stage 写入
                session.release()
            if not isinstance(exc, Exception):
                raise
            if isinstance(exc, CatalogBuildError):
                raise
            error = CatalogBuildError("Catalog construction failed")
            error.checkpoint = self.checkpoint
            raise error from exc


async def _empty_batches():
    if False:
        yield


def create_builder(settings, *, client=None, source=None):
    return CatalogBuilder(settings, client=client, source=source)


async def build_catalog(settings, *, client=None, source=None, checkpoint=None):
    return await create_builder(settings, client=client, source=source).build(checkpoint)


def main():
    from app.config import Settings

    manifest = asyncio.run(build_catalog(Settings.from_env()))
    print(json.dumps(manifest.to_dict(), sort_keys=True))


if __name__ == "__main__":
    main()
