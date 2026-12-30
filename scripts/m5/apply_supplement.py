"""Apply a tiny local supplement, prepare an index, or compare sealed bindings.

python -B scripts/m5/apply_supplement.py apply --help
python -B scripts/m5/apply_supplement.py index-library --help
python -B scripts/m5/apply_supplement.py diff --help
"""

import argparse
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.m5_kb.build import offline
from app.m5_kb.delta import emit_delta_bundle
from app.m5_kb.local_library import index_library
from app.m5_kb.sources.cache import canonical
from app.m5_kb.supplement import apply_supplement


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    apply = commands.add_parser("apply", help="apply a YAML/JSON patch into a fresh directory")
    for key in ("kb", "bindings", "library-data", "patch", "output"):
        apply.add_argument("--" + key, type=Path, required=True)
    apply.add_argument("--max-affected", type=int, default=5000)
    index = commands.add_parser("index-library", help="one-time local index for fast repeated patches")
    index.add_argument("--source", type=Path, required=True)
    index.add_argument("--output", type=Path, required=True)
    diff = commands.add_parser("diff", help="compare sealed binding snapshots")
    for key in ("diff-from", "bindings", "emit-delta-bundle"):
        diff.add_argument("--" + key, type=Path, required=True)
    diff.add_argument("--kb-version", required=True)
    for command in (apply, diff):
        command.add_argument("--source-instance", required=True)
        command.add_argument("--library", required=True)
    args = parser.parse_args(argv)
    with offline():
        if args.command == "apply":
            result = apply_supplement(args.kb, args.bindings, args.library_data, args.patch,
                                      args.output, source_instance=args.source_instance,
                                      library=args.library, max_affected=args.max_affected)
        elif args.command == "index-library":
            result = dict(indexed=index_library(args.source, args.output))
        else:
            result = emit_delta_bundle(args.diff_from, args.bindings, args.emit_delta_bundle,
                                       source_instance=args.source_instance, library=args.library,
                                       kb_version=args.kb_version)
    print(canonical(result).decode())
    return result


if __name__ == "__main__":
    main()
