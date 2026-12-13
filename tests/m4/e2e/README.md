# M4 T-18 · locked end-to-end acceptance tests

`tests/m4/e2e/` is the T-18 red-light contract: real Rust binary, real Linux
UDS, one coordinator and the deployment assets.  It is pure Python and the
locked command never builds Rust.  Until T-18 lands, every test fails for the
expected missing piece (`app.m4_control`, `search-sidecar serve` or
`deploy/m4/**`); there must be no syntax, fixture or `TypeError` failures.

## Running

```sh
/tmp/opencode/navidrome-venv/bin/ruff check --no-cache tests/m4/e2e/
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. PYTEST_ADDOPTS='-p no:cacheprovider' \
  /tmp/opencode/navidrome-venv/bin/pytest --collect-only -q tests/m4/e2e/
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. PYTEST_ADDOPTS='-p no:cacheprovider' \
  /tmp/opencode/navidrome-venv/bin/pytest -q tests/m4/e2e/
```

The real-binary tests look for the executable at `$SEARCH_SIDECAR_BIN`, then
`$CARGO_TARGET_DIR/{debug,release}/search-sidecar`, then
`rust/search-sidecar/target/{debug,release}/search-sidecar`.  Build it in a
frozen, locked step (`bash scripts/m4/verify.sh`) outside this suite.

## Frozen sidecar CLI and environment

```
search-sidecar serve
SEARCH_SIDECAR_DATA_DIR     private generation directory
SEARCH_SIDECAR_QUERY_SOCK   query socket path (created 0660)
SEARCH_SIDECAR_ADMIN_SOCK   admin socket path (created 0660)
SEARCH_SIDECAR_OWNER        the 64 lowercase hex owner persisted in the data directory
SEARCH_SIDECAR_SCHEMA       the 64 lowercase hex schema hash
SEARCH_SIDECAR_QUERY_UIDS   comma separated UIDs allowed on the query socket
SEARCH_SIDECAR_ADMIN_UIDS   comma separated UIDs allowed on the admin socket

search-sidecar probe --sock PATH
```

`query.sock` and `admin.sock` are mode 0660; every `begin` must carry the owner
persisted in the data directory; `/readyz` never names an
unpublished generation; `/metrics` keeps the label set to method/kind/outcome/
lane.  Query envelopes carry `budget_ms <= 100`; admin envelopes `<= 5000`.
`publish.digest` is `sha256(b"".join(bytes.fromhex(part_sha)))`; a delta targets
the active generation at its current `rev` with `from == durable seq + 1`.

## Frozen coordinator surface (`app.m4_control`)

Constants: `BROADCAST_INTERVAL_S=0.5`, `READY_STALE_S=2.0`, `ACK_TIMEOUT_S=2.0`,
`SWITCH_BUDGET_S=3.0`, `AI_QUEUE_CAPACITY=16`, `AI_WINDOW_LIMIT=10`,
`AI_WINDOW_SECONDS=60.0`, `AI_COOLDOWN_S=60.0`.

```python
Control(state_dir, *, config_path=None, clock=time.monotonic, rollback_ready=False)
Control.epoch / backend / enhancement / snapshot()
Control.join(worker_id, *, auto_ack=True) -> Worker
Control.tick() -> broadcast | None
Control.switch(backend, *, reason="manual", wait=2.0) -> dict
Control.reload_config() -> dict          # the SIGHUP target
Control.install_signal_handlers()
Control.lease_count() / write_lock(*, wait=True) / deletions() / close(*, clean=True)
Control.ai_gate() -> AiGate

AiGate.available() -> bool              # coordinator alive, not cooling
AiGate.cooling() -> bool
AiGate.stats() -> {"queued": int, "in_flight": int, "window": int,
                   "cooldown_ms": int, "denied": int}

Worker.snapshot() -> {epoch, backend, generation, watermark, lag_ms, healthy}
Worker.ready() / ack(epoch=None) / commit(*, wait=True) / lease(gen=None)
Worker.cancel() / close() / closed
Lease.gen / rev / seq / active / release()

Deletions(directory, *, connect=sqlite3.connect, epoch=0)
Deletions.check(refs, *, expected_epoch=None) -> bool
DeletionUnavailable; ControlUnavailable; EpochConflict
```

`app.m3_alias_worker.create_worker(..., gate=AiGate)` keeps the M3 queue and
provider boundary and adds a global 16-slot FIFO, one in-flight call, a rolling
60 s / 10 attempt window (failed attempts included) and a 60 s cooldown after a
clock regression or an unclean restart.  A gated worker skips silently when the
coordinator is gone, the gate is cooling or the FIFO is full; a full rolling
window pauses the queue instead of dropping it.  Without a gate the worker keeps
its legacy single-process behaviour.

## Deployment assets audited

`rust/search-sidecar/Dockerfile`, `deploy/m4/compose.yaml` and
`deploy/m4/systemd/nd-search-{coordinator,sidecar,edge}.service` plus
`nd-search-importer.service` (oneshot).  The sidecar has `network_mode: none`,
a read-only root, dropped capabilities, `RestrictAddressFamilies=AF_UNIX`,
`ProtectSystem=strict` and minimal `ReadWritePaths`; only the edge publishes the
business port.
