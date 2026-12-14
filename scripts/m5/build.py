"""Offline public build or local JSONL binding update."""

import argparse
import json
import sys
from contextlib import closing
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from app.m5_kb.bindings import Bindings
from app.m5_kb.build import build, offline, open_kb
from app.m5_kb.match import Song


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    public = commands.add_parser("kb")
    public.add_argument("cache", type=Path)
    public.add_argument("root", type=Path)
    public.add_argument(
        "--overrides", type=Path, default=Path(__file__).with_name("curated_overrides.yaml")
    )
    private = commands.add_parser("bind")
    private.add_argument("root", type=Path)
    private.add_argument("bindings", type=Path)
    private.add_argument("instance")
    private.add_argument("jsonl", type=Path)
    private.add_argument("--incremental", action="store_true")
    args = parser.parse_args()
    if args.command == "kb":
        print(build(args.cache, args.root, args.overrides))
        return

    def rows():
        with args.jsonl.open(encoding="utf8") as stream:
            for line in stream:
                row = json.loads(line)
                yield row["doc"], Song(**row["song"])

    with closing(open_kb(args.root)) as kb, closing(Bindings(args.bindings, kb)) as db:
        db.update(args.instance, rows(), replace_all=not args.incremental)
        db.record_coverage(args.instance)


if __name__ == "__main__":
    with offline():
        main()
