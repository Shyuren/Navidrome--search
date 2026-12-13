#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "$*" in
    "") set -- ;;
    --fast) set -- tests/m4/contract ;;
    *) exit 2 ;;
esac
(
    cd rust/search-sidecar
    cargo fmt --all -- --check
    cargo clippy --locked --all-targets -- -D warnings
    cargo test --locked --all-targets
    cargo build --locked --bins
)
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. PYTEST_ADDOPTS='-p no:cacheprovider' \
    /tmp/opencode/navidrome-venv/bin/python -m pytest "$@"
