"""Single locked verification entry; bytecode goes to an external temp directory."""

import py_compile
import sys
import tempfile
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def main():
    started = time.monotonic()
    result = pytest.main([str(ROOT / "scripts" / "m5"), "-q", "-p", "no:cacheprovider"])
    paths = sorted((ROOT / "app").rglob("*.py")) + sorted((ROOT / "scripts" / "m5").glob("*.py"))
    with tempfile.TemporaryDirectory() as tmp:
        for number, path in enumerate(paths):
            py_compile.compile(str(path), cfile=str(Path(tmp) / f"{number}.pyc"), doraise=True)
    print(f"py_compile: {len(paths)} files OK; checks: {time.monotonic() - started:.3f}s")
    return int(result)


if __name__ == "__main__":
    raise SystemExit(main())
