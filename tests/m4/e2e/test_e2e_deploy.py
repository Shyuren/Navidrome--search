"""Locked T-18 E2E: static safety audit of the deployment assets.

Nothing is built or started here: the frozen files are audited as text so a
reviewer can see the exact container and unit boundaries.  Expected T-18 state::

    rust/search-sidecar/Dockerfile      fixed rust:1.90.0-bookworm builder,
                                        slim non-root debian:bookworm-slim
                                        runtime, cargo build --locked
    deploy/m4/compose.yaml              edge/coordinator/sidecar/importer, the
                                        sidecar has network_mode: none, a
                                        read-only root and dropped capabilities
    deploy/m4/systemd/nd-search-*.service
                                        coordinator, sidecar and edge units plus
                                        an importer oneshot; the Rust unit is
                                        limited to AF_UNIX with a strict
                                        ProtectSystem and minimal writes
"""

import re

from e2e_support import repo_root

SERVICES = ("edge", "coordinator", "sidecar", "importer")


def read_asset(relative):
    path = repo_root() / relative
    assert path.is_file(), f"T-18 missing deployment asset: {relative}"
    return path.read_text(encoding="utf-8")


def service_block(text, name):
    lines = text.splitlines()
    start = next((index for index, line in enumerate(lines)
                  if re.match(rf"^  {re.escape(name)}:\s*$", line)), None)
    assert start is not None, f"compose service {name!r} is missing"
    end = len(lines)
    for index in range(start + 1, len(lines)):
        if re.match(r"^  [A-Za-z0-9_.-]+:\s*$", lines[index]):
            end = index
            break
    return "\n".join(lines[start:end])


def test_dockerfile_pins_the_toolchain_and_runs_unprivileged():
    text = read_asset("rust/search-sidecar/Dockerfile")
    assert ":latest" not in text
    assert re.search(
        r"^FROM\s+rust:1\.90\.0-bookworm(@sha256:[0-9a-f]{64})?(\s+AS\s+\w+)?\s*$",
        text, re.MULTILINE | re.IGNORECASE), "builder must pin rust 1.90.0"
    assert re.search(
        r"^FROM\s+debian:bookworm-slim(@sha256:[0-9a-f]{64})?(\s+AS\s+\w+)?\s*$",
        text, re.MULTILINE | re.IGNORECASE), "runtime must be slim Debian"
    assert "--locked" in text and "cargo build" in text, "Cargo.lock must be enforced"
    user = re.search(r"^USER\s+(\S+)\s*$", text, re.MULTILINE)
    assert user, "the runtime stage must drop root"
    assert user.group(1) not in {"root", "0", "0:0"}, user.group(1)
    assert "COPY --from=" in text or "COPY --chown=" in text


def test_compose_isolates_the_sidecar_and_limits_writes():
    text = read_asset("deploy/m4/compose.yaml")
    for name in SERVICES:
        service_block(text, name)
        assert "image:" in service_block(text, name), name

    sidecar = service_block(text, "sidecar")
    assert re.search(r"^\s+network_mode:\s*[\"']?none[\"']?\s*$", sidecar, re.MULTILINE), \
        "the sidecar must have no network at all"
    assert re.search(r"^\s+read_only:\s*true\s*$", sidecar, re.MULTILINE)
    assert re.search(r"cap_drop:\s*\n\s+-\s*ALL", sidecar), "cap_drop ALL is required"
    assert "no-new-privileges:true" in sidecar.replace(" ", "")
    assert "probe" in sidecar, "the health check uses the built-in probe"
    assert "ports:" not in sidecar, "the sidecar must never publish a port"

    edge = service_block(text, "edge")
    assert "ports:" in edge, "only the edge publishes the business port"
    assert "ports:" not in service_block(text, "coordinator")
    assert "ports:" not in service_block(text, "importer")

    importer = service_block(text, "importer")
    assert ":ro" in importer, "the source directory is mounted read-only only on the importer"
    volumes = edge + sidecar + service_block(text, "coordinator")
    assert "/run/nd-search" in volumes, "the private UDS directory is shared"
    assert "cap_drop" in sidecar


def test_systemd_units_enforce_the_least_privilege_boundary():
    base = "deploy/m4/systemd/"
    coordinator = read_asset(base + "nd-search-coordinator.service")
    sidecar = read_asset(base + "nd-search-sidecar.service")
    edge = read_asset(base + "nd-search-edge.service")
    importer = read_asset(base + "nd-search-importer.service")

    for name, text in (("coordinator", coordinator), ("sidecar", sidecar), ("edge", edge)):
        assert "[Service]" in text, name
        assert re.search(r"^ExecStart=\S+", text, re.MULTILINE), name
        assert "Restart=on-failure" in text, name
        assert "NoNewPrivileges=yes" in text, name
        assert re.search(r"^User=(?!root)", text, re.MULTILINE), name

    assert "RestrictAddressFamilies=AF_UNIX" in sidecar, \
        "the Rust unit must not open TCP sockets"
    assert "ProtectSystem=strict" in sidecar and "ProtectSystem=strict" in coordinator
    assert "PrivateTmp=yes" in sidecar
    write_paths = re.search(r"^ReadWritePaths=(.+)$", sidecar, re.MULTILINE)
    assert write_paths, "ReadWritePaths must be explicit"
    allowed = {token for token in write_paths.group(1).split()}
    assert "/" not in allowed and "/root" not in allowed and "/home" not in allowed

    assert "Type=oneshot" in importer, "the importer is a one-shot job"
    assert "Restart=no" in importer or "RemainAfterExit=yes" in importer
    assert "ProtectSystem=strict" in edge
    assert "NoNewPrivileges=yes" in importer
