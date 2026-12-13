"""Locked M4 T-16 owner binding: source triple in, opaque fingerprint out.

Frozen contract
---------------
The owner fingerprint sent on ``/v1/begin`` is derived only from the persisted
source triple (``source_key``, Navidrome URL, Navidrome user) plus the random
``instance_key``. It is 64 lowercase hex and never contains the URL, the
account name or a filesystem path, because the importer must not receive them.

``owner.OwnerStore`` persists that binding. Rebinding the same triple and
instance is stable across processes and returns the same owner. A changed
triple raises ``OwnerChanged`` with ``rebuild_required`` true, keeps the old
binding on disk, and never continues publishing onto the previous catalog.
"""

import importlib
import re

import pytest
from sync_world import HEX64

URL = "http://nav.example:4533"
USER = "sync-user"


def owner_module():
    return importlib.import_module("app.m4_sync.owner")


def identity(source_key="key-1", url=URL, user=USER):
    from app.catalog_models import SourceIdentity

    return SourceIdentity(source_key, url, user)


def test_owner_is_opaque_and_bound_to_the_source_triple():
    owner = owner_module()
    value = owner.owner_fingerprint(identity(), "instance-a")
    assert isinstance(value, str) and HEX64.fullmatch(value)
    assert owner.owner_fingerprint(identity(), "instance-a") == value
    assert owner.owner_fingerprint(identity(url=URL + "/other"), "instance-a") != value
    assert owner.owner_fingerprint(identity(user=USER + "-2"), "instance-a") != value
    assert owner.owner_fingerprint(identity(source_key="key-2"), "instance-a") != value
    assert owner.owner_fingerprint(identity(), "instance-b") != value

    for forbidden in (URL, USER, "/", "nav.example"):
        assert forbidden not in value


def test_owner_binding_survives_reopen(tmp_path):
    owner = owner_module()
    path = tmp_path / "owner.json"
    first = owner.OwnerStore(path).bind(identity(), "instance-a")
    assert HEX64.fullmatch(first.owner)
    assert first.instance_key == "instance-a"
    reopened = owner.OwnerStore(path).read()
    assert reopened == first
    assert owner.OwnerStore(path).bind(identity(), "instance-a") == first


def test_changed_source_triple_refuses_to_continue_and_needs_a_full_build(tmp_path):
    owner = owner_module()
    path = tmp_path / "owner.json"
    store = owner.OwnerStore(path)
    before = store.bind(identity(), "instance-a")

    with pytest.raises(owner.OwnerChanged) as caught:
        store.bind(identity(user=USER + "-changed"), "instance-a")
    assert caught.value.rebuild_required is True
    assert owner.OwnerStore(path).read() == before
    assert store.read() == before


def test_same_triple_with_a_new_instance_never_reuses_the_old_owner(tmp_path):
    owner = owner_module()
    path = tmp_path / "owner.json"
    store = owner.OwnerStore(path)
    first = store.bind(identity(), "instance-a")
    second = store.bind(identity(), "instance-a")
    assert first == second
    try:
        third = store.bind(identity(), "instance-c")
    except owner.OwnerChanged as error:
        assert error.rebuild_required is True
    else:
        assert re.fullmatch(r"[0-9a-f]{64}", third.owner)
        assert third.owner != first.owner
