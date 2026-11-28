"""Command line entry points.

    python -m refresh_queue serve   --db ... --published ... --staging ... --port 0
    python -m refresh_queue worker  --url ... --source ... --staging ...
    python -m refresh_queue submit  --url ... --shard ... --version ...
    python -m refresh_queue query   --url ... --shard ...
    python -m refresh_queue stats   --url ...
"""

from __future__ import annotations

import argparse
import json
import sys


def _cmd_serve(args) -> int:
    from .server import serve

    serve(
        db_path=args.db,
        published_dir=args.published,
        staging_dir=args.staging,
        host=args.host,
        port=args.port,
        max_live_shards=args.capacity,
        lease_ttl_ms=args.lease_ttl_ms,
        ready_file=args.ready_file,
    )
    return 0


def _cmd_worker(args) -> int:
    from .worker import Worker, WorkerConfig

    cfg = WorkerConfig(
        url=args.url,
        source_root=args.source,
        staging_root=args.staging,
        **({"worker_id": args.worker_id} if args.worker_id else {}),
        chunk_size=args.chunk_size,
        job_limit=args.jobs,
        idle_timeout_s=args.idle_timeout,
        pause_dir=args.pause_dir,
        build_delay_ms=args.build_delay_ms,
        drain=args.drain,
        report_file=args.report_file,
        commit_retry_s=args.commit_retry_s,
    )
    report = Worker(cfg).run()
    if args.json:
        print(json.dumps(report.as_dict(), indent=2))
    else:
        print(
            f"{report.worker_id}: published={len(report.published)} "
            f"rejected={report.rejected_commits} lost={report.released_lost}"
        )
    return 0


def _cmd_submit(args) -> int:
    from .client import ClientError, QueueClient

    client = QueueClient(args.url)
    try:
        out = client.submit(args.request_id, args.shard, args.version)
    except ClientError as e:
        print(json.dumps({"error": e.payload}, indent=2))
        return 2
    print(json.dumps(out, indent=2))
    return 0


def _cmd_query(args) -> int:
    from .client import ClientError, QueueClient

    client = QueueClient(args.url)
    try:
        info = client.shard(args.shard)
    except ClientError as e:
        print(json.dumps({"error": e.payload}, indent=2))
        return 2
    if args.download:
        from .index_builder import IndexReader

        meta = client.download_index(args.shard, args.download)
        reader = IndexReader(args.download)
        print(
            json.dumps(
                {
                    "version": meta["version"],
                    "sha256": meta["sha256"],
                    "size": meta["size"],
                    "postings": reader.count,
                },
                indent=2,
            )
        )
    else:
        print(json.dumps(info, indent=2))
    return 0


def _cmd_stats(args) -> int:
    from .client import QueueClient

    print(json.dumps(QueueClient(args.url).stats(), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="refresh_queue")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the queue server")
    s.add_argument("--db", required=True)
    s.add_argument("--published", required=True)
    s.add_argument("--staging", required=True)
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=0)
    s.add_argument("--capacity", type=int, default=4)
    s.add_argument("--lease-ttl-ms", type=int, default=5000)
    s.add_argument("--ready-file", default=None)
    s.set_defaults(func=_cmd_serve)

    w = sub.add_parser("worker", help="run a worker process")
    w.add_argument("--url", required=True)
    w.add_argument("--source", required=True)
    w.add_argument("--staging", required=True)
    w.add_argument("--worker-id", default=None)
    w.add_argument("--chunk-size", type=int, default=4096)
    w.add_argument("--jobs", type=int, default=None)
    w.add_argument("--idle-timeout", type=float, default=30.0)
    w.add_argument("--pause-dir", default=None)
    w.add_argument("--build-delay-ms", type=float, default=0.0)
    w.add_argument("--drain", action="store_true",
                   help="exit as soon as a claim finds no work")
    w.add_argument("--report-file", default=None,
                   help="atomically write a JSON report after every publication")
    w.add_argument("--commit-retry-s", type=float, default=20.0,
                   help="how long to resend a commit whose response was lost")
    w.add_argument("--json", action="store_true")
    w.set_defaults(func=_cmd_worker)

    q = sub.add_parser("submit", help="submit a refresh request")
    q.add_argument("--url", required=True)
    q.add_argument("--request-id", default=None)
    q.add_argument("--shard", required=True)
    q.add_argument("--version", type=int, required=True)
    q.set_defaults(func=_cmd_submit, request_id=None)

    g = sub.add_parser("query", help="query the published index")
    g.add_argument("--url", required=True)
    g.add_argument("--shard", required=True)
    g.add_argument("--download", default=None)
    g.set_defaults(func=_cmd_query)

    st = sub.add_parser("stats", help="queue statistics")
    st.add_argument("--url", required=True)
    st.set_defaults(func=_cmd_stats)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "submit" and not args.request_id:
        import uuid

        args.request_id = f"req-{uuid.uuid4().hex[:12]}"
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
