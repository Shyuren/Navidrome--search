"""Locked M4 T-16 incremental contract and hard-delete protection.

Frozen contract
---------------
``app.m4_sync.incremental`` keeps the M3 incremental semantics while feeding the
coordinator:

* ``OVERLAP_SECONDS`` is 2: re-reading the overlap window is deduplicated by
  projection content, and ``changed(previous, records, edges)`` returns only
  genuinely new or changed records (identical duplicates collapse).
* ``approved_deletions(delta, current)`` authorizes hard deletes only for a
  complete delta whose inventory is complete, stable and matches the current
  proof (``app.catalog_delta.confirmed_inventory``). A timeout, a partial 404,
  a permission change, an over-limit closure or an incomplete scan returns no
  tombstones at all; those conditions must never become a global hard delete.
"""

import httpx
import pytest

from app.catalog_delta import Delta, projection_signatures, scan_delta
from app.catalog_models import EntityRef, SongProjection
from app.sync_sources import NavidromeApiSyncSource, SyncBatch


def incremental_module():
    import importlib

    return importlib.import_module("app.m4_sync.incremental")


class StubApiSource(NavidromeApiSyncSource):
    """API source double: raise one transport error or yield one batch."""

    def __init__(self, outcome):
        super().__init__("http://nav.example", "user", "secret")
        self.outcome = outcome

    def delta_identity(self):
        from app.catalog_models import SourceIdentity

        return SourceIdentity("src"), {"source_key": "src", "libraries": [1]}

    def iter_delta_batches(self, checkpoint, deadline, *, clock, sleep):
        outcome = self.outcome

        async def stream():
            if isinstance(outcome, BaseException):
                raise outcome
            yield outcome

        return stream()


async def scan(source, *, max_closure=10_000):
    return await scan_delta(source, {}, 1_000.0, clock=lambda: 0.0,
                            sleep=_never, max_closure=max_closure)


async def _never(_seconds):
    return None


def http_error(status):
    request = httpx.Request("GET", "http://nav.example/api/song")
    return httpx.HTTPStatusError(
        "request failed", request=request, response=httpx.Response(status, request=request))


@pytest.mark.parametrize(
    ("outcome", "reason"),
    [
        (httpx.ReadTimeout("metadata timeout"), "ReadTimeout"),
        (http_error(404), "HTTPStatusError"),
        (http_error(403), "forbidden"),
    ],
)
async def test_unconfirmed_scans_never_authorize_hard_deletes(outcome, reason):
    incremental = incremental_module()
    delta = await scan(StubApiSource(outcome))
    assert delta.complete is False
    assert delta.watermark["full_rebuild_required"] is True
    assert delta.watermark["reason"] == reason
    assert delta.tombstones == ()
    assert incremental.approved_deletions(delta, {"proof": {}}) == ()
    if reason == "forbidden":
        assert delta.watermark.get("disabled") is True


async def test_over_limit_closure_turns_into_a_full_rebuild():
    incremental = incremental_module()
    batch = SyncBatch(songs=(SongProjection("s1", "夜曲", library_id=1),
                             SongProjection("s2", "稻香", library_id=1),
                             SongProjection("s3", "晴天", library_id=1)))
    delta = await scan(StubApiSource(batch), max_closure=2)
    assert delta.complete is False
    assert delta.watermark["reason"] == "closure_limit"
    assert delta.watermark["full_rebuild_required"] is True
    assert incremental.approved_deletions(delta, {"proof": {}}) == ()


def current_proof():
    return {"proof": {"source_key": "src", "libraries": [1], "scan": "a" * 64}}


def inventory(*, complete=True, stable=True, source_key="src", libraries=(1,)):
    before = {"source_key": source_key, "libraries": list(libraries), "scan": "a" * 64,
              "counts": {"song": 0, "album": 0, "artist": 0}}
    return {"complete": complete, "stable": stable, "libraries": list(libraries),
            "source_key": source_key, "before": before, "after": dict(before),
            "ids": {"song": [], "album": [], "artist": []}}


def complete_delta(watermark):
    return Delta(None, "g1", (1,), "api", (), (),
                 (EntityRef("song", "gone"), EntityRef("artist", "gone")),
                 watermark, "", True)


def test_complete_delta_without_a_confirmed_inventory_deletes_nothing():
    incremental = incremental_module()
    for watermark in (
        {"inventory": inventory(complete=False)},
        {"inventory": inventory(stable=False)},
        {"inventory": inventory(source_key="other")},
        {"inventory": inventory(libraries=(2,))},
        {"full_rebuild_required": True, "reason": "manifest_libraries"},
    ):
        assert incremental.approved_deletions(complete_delta(watermark),
                                              current_proof()) == ()


def test_confirmed_inventory_authorizes_only_its_sorted_tombstones():
    incremental = incremental_module()
    assert incremental.OVERLAP_SECONDS == 2
    approved = incremental.approved_deletions(
        complete_delta({"inventory": inventory()}), current_proof())
    assert approved == (EntityRef("artist", "gone"), EntityRef("song", "gone"))


def test_changed_records_dedupe_the_overlap_by_content():
    incremental = incremental_module()
    song = SongProjection("s1", "夜曲", library_id=1)
    previous = tuple(projection_signatures([song], []))
    assert incremental.changed(previous, [song, song], []) == ()

    renamed = SongProjection("s1", "稻香", library_id=1)
    assert incremental.changed(previous, [song, renamed], []) == (renamed,)

    added = SongProjection("s2", "晴天", library_id=1)
    assert incremental.changed(previous, [song, added], []) == (added,)
