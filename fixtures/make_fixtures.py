"""Generate a deterministic demo source tree.

Usage::

    python3 fixtures/make_fixtures.py --root /tmp/rq-demo

Layout: ``<root>/source/<shard>/v<version>/*.jsonl``.  Each JSONL record is
``{"id": "...", "text": "..."}``.
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fixtures.harness import generate_source  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", required=True)
    p.add_argument("--shards", default="shard-a,shard-b,shard-c,shard-d")
    p.add_argument("--versions", default="0,1,2,3")
    p.add_argument("--docs", type=int, default=200)
    p.add_argument("--seed", type=int, default=7)
    args = p.parse_args(argv)

    root = os.path.abspath(args.root)
    shards = [s.strip() for s in args.shards.split(",") if s.strip()]
    versions = [int(v) for v in args.versions.split(",") if v.strip()]
    source = os.path.join(root, "source")
    tree = generate_source(source, shards, versions, docs_per_version=args.docs, seed=args.seed)
    n_files = sum(len(v) for v in tree.values())
    print(f"source root: {source}")
    print(f"shards: {shards}")
    print(f"versions per shard: {versions}")
    print(f"wrote {n_files} version dirs, {args.docs} docs each")
    for sub in ("state", "published", "staging"):
        os.makedirs(os.path.join(root, sub), exist_ok=True)
    print(f"state dir: {os.path.join(root, 'state')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
