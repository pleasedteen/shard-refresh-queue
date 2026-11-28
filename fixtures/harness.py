"""Fixture generator and test harness for the refresh queue.

Everything here is deterministic given a seed so the multi-process test is
reproducible:

* ``generate_source`` writes ``<root>/<shard>/v<version>/*.jsonl`` documents.
* ``expected_index`` computes the exact postings a version should yield using a
  simple in-memory dict; the test compares that against the published file.
* ``QueueHarness`` starts a queue server, drives workers, and asserts invariants.
"""

from __future__ import annotations

import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from typing import Iterable

from refresh_queue.index_builder import IndexReader, tokenize

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _child_env() -> dict:
    env = dict(os.environ)
    env["PYTHONUNBUFFERED"] = "1"
    # Make ``-m refresh_queue`` resolvable regardless of the caller's cwd.
    env["PYTHONPATH"] = PROJECT_ROOT + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    return env


WORDS = [
    "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta",
    "iota", "kappa", "lambda", "mu", "nu", "xi", "omicron", "pi", "rho",
    "sigma", "tau", "upsilon", "phi", "chi", "psi", "omega", "index",
    "shard", "queue", "lease", "version", "publish", "refresh", "build",
]


def _docs_for(seed: int, shard: str, version: int, n_docs: int) -> list[dict]:
    rng = random.Random(f"{seed}:{shard}:{version}")
    docs = []
    for i in range(n_docs):
        n_words = rng.randint(6, 24)
        text = " ".join(rng.choice(WORDS) for _ in range(n_words))
        docs.append({"id": f"{shard}-{version}-{i:04d}", "text": text})
    return docs


def generate_source(
    root: str,
    shards: Iterable[str],
    versions: Iterable[int],
    docs_per_version: int = 40,
    seed: int = 7,
) -> dict[str, dict[int, str]]:
    """Write source JSONL files; returns {shard: {version: doc_dir}}."""
    out: dict[str, dict[int, str]] = {}
    for shard in shards:
        out[shard] = {}
        for version in versions:
            vdir = os.path.join(root, shard, f"v{version}")
            os.makedirs(vdir, exist_ok=True)
            docs = _docs_for(seed, shard, version, docs_per_version)
            path = os.path.join(vdir, "docs.jsonl")
            with open(path, "w", encoding="utf-8") as f:
                for d in docs:
                    f.write(json.dumps(d, separators=(",", ":")) + "\n")
            out[shard][version] = vdir
    return out


def expected_postings(source_root: str, shard: str, version: int) -> list[tuple[str, str, int]]:
    """Reference (term, doc_id, freq) list computed in memory."""
    vdir = os.path.join(source_root, shard, f"v{version}")
    postings: list[tuple[str, str, int]] = []
    for name in sorted(os.listdir(vdir)):
        if not name.endswith(".jsonl"):
            continue
        with open(os.path.join(vdir, name), "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                counts: dict[str, int] = {}
                for term in tokenize(rec.get("text", "")):
                    counts[term] = counts.get(term, 0) + 1
                for term, n in counts.items():
                    postings.append((term, str(rec["id"]), n))
    postings.sort(key=lambda p: (p[0], p[1]))
    return postings


def index_postings(path: str) -> list[tuple[str, str, int]]:
    reader = IndexReader(path)
    return reader.all_postings()


# ----------------------------------------------------------------------
# Process harness
# ----------------------------------------------------------------------
@dataclass
class HarnessPaths:
    root: str

    @property
    def db(self) -> str:
        return os.path.join(self.root, "state", "queue.db")

    @property
    def published(self) -> str:
        return os.path.join(self.root, "published")

    @property
    def staging(self) -> str:
        return os.path.join(self.root, "staging")

    @property
    def source(self) -> str:
        return os.path.join(self.root, "source")

    @property
    def ready(self) -> str:
        return os.path.join(self.root, "ready.json")

    def ensure(self) -> None:
        for p in (os.path.dirname(self.db), self.published, self.staging, self.source):
            os.makedirs(p, exist_ok=True)


class QueueProcess:
    """A queue server subprocess with a ready-file handshake."""

    def __init__(
        self,
        paths: HarnessPaths,
        capacity: int = 4,
        lease_ttl_ms: int = 2000,
        log_path: str | None = None,
        port: int = 0,
    ):
        self.paths = paths
        self.capacity = capacity
        self.lease_ttl_ms = lease_ttl_ms
        self.log_path = log_path or os.path.join(paths.root, "server.log")
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.url: str | None = None

    def start(self) -> str:
        if os.path.exists(self.paths.ready):
            os.unlink(self.paths.ready)
        env = _child_env()
        self.log = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            [
                sys.executable, "-m", "refresh_queue", "serve",
                "--db", self.paths.db,
                "--published", self.paths.published,
                "--staging", self.paths.staging,
                "--port", str(self.port),
                "--capacity", str(self.capacity),
                "--lease-ttl-ms", str(self.lease_ttl_ms),
                "--ready-file", self.paths.ready,
            ],
            stdout=self.log,
            stderr=self.log,
            env=env,
        )
        deadline = time.time() + 20
        while time.time() < deadline:
            if os.path.exists(self.paths.ready):
                with open(self.paths.ready, "r", encoding="utf-8") as f:
                    self.url = json.load(f)["url"]
                return self.url
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"queue server exited early: rc={self.proc.returncode}\n" + self.tail_log()
                )
            time.sleep(0.02)
        raise RuntimeError("queue server did not become ready\n" + self.tail_log())

    def tail_log(self, n: int = 40) -> str:
        try:
            with open(self.log_path, "r", encoding="utf-8", errors="replace") as f:
                return "".join(f.readlines()[-n:])
        except OSError:
            return "<no log>"

    def kill(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=10)
        if self.proc and self.proc.poll() is None:  # pragma: no cover
            self.proc.kill()

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        try:
            self.log.close()
        except Exception:
            pass


def start_worker(
    url: str,
    paths: HarnessPaths,
    source_root: str,
    worker_id: str,
    chunk_size: int = 512,
    jobs: int | None = None,
    idle_timeout: float = 30.0,
    pause_dir: str | None = None,
    report_path: str | None = None,
    build_delay_ms: float = 0.0,
    drain: bool = True,
    job_limit: int | None = None,
    url_file: str | None = None,
) -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "refresh_queue", "worker",
        "--url", url,
        "--source", source_root,
        "--staging", paths.staging,
        "--worker-id", worker_id,
        "--chunk-size", str(chunk_size),
        "--idle-timeout", str(idle_timeout),
        "--json",
    ]
    # Default to the queue's ready file so workers follow a restarted queue
    # even when it comes back on a different ephemeral port.
    url_file = url_file if url_file is not None else paths.ready
    if url_file:
        cmd += ["--url-file", url_file]
    if drain:
        cmd.append("--drain")
    if job_limit is not None:
        cmd += ["--jobs", str(job_limit)]
    if report_path:
        cmd += ["--report-file", report_path]
    if build_delay_ms:
        cmd += ["--build-delay-ms", str(build_delay_ms)]
    if jobs is not None:
        cmd += ["--jobs", str(jobs)]
    if pause_dir:
        cmd += ["--pause-dir", pause_dir]
    # The authoritative result is the atomically written --report-file; stdout
    # is only used for the human-readable summary, so send it to the log.
    out = subprocess.DEVNULL
    env = _child_env()
    errlog = open(
        os.path.join(paths.root, f"{worker_id}.stderr.log"), "ab"
    )
    return subprocess.Popen(cmd, stdout=out, stderr=errlog, env=env)
