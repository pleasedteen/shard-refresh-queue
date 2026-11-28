"""End-to-end checks for duplicate commits, resent commits and kill recovery.

Run with a single command (re-runnable, fresh temp dir each time)::

    python3 tests/test_commit_idempotency.py

Each scenario starts real queue-server (and worker) subprocesses against
fixture-generated source data and asserts the commit semantics of the queue:

1. duplicate commits of one lease — several artifacts committed at the same
   time: only the first takes effect, later requests confirm the recorded
   result and never overwrite or delete the published index.
2. lost commit response — the original commit is resent and its outcome is
   confirmed, even after the queue was restarted and a newer version was
   published for the same shard; a commit made while the target rose still
   publishes the version pinned at claim time and the shard catches up after.
3. worker resend across a SIGKILLed queue — the worker's commit is in flight
   when the queue is killed; after a same-address restart the worker resends
   the original commit and its publication is confirmed.
4. SIGKILL before a commit takes effect — after the restart the old index is
   still fully downloadable, the still-valid lease retries with the original
   artifact, and other shards can be claimed and renewed while the commit is
   being prepared.
5. an unsuccessful, expired commit stays rejected (410), also when resent.

Output is a readable per-check report with timings; the process exits
non-zero on any failure or if the 80 s budget is exceeded.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import traceback
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from fixtures.harness import (  # noqa: E402
    HarnessPaths,
    QueueProcess,
    expected_postings,
    generate_source,
    index_postings,
    start_worker,
)
from refresh_queue.client import ClientError, QueueClient  # noqa: E402
from refresh_queue.index_builder import build_index  # noqa: E402
from refresh_queue.store import file_sha256  # noqa: E402

GLOBAL_BUDGET_S = 75.0
START = time.monotonic()


def remaining() -> float:
    return GLOBAL_BUDGET_S - (time.monotonic() - START)


def wait_until(pred, timeout: float, interval: float = 0.02, desc: str = "condition"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(interval)
    raise TimeoutError(f"timed out after {timeout}s waiting for {desc}")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def hold_write_lock(db_path: str) -> sqlite3.Connection:
    """Take the SQLite write lock from this process (release with COMMIT).

    While held, every queue write transaction (commit/claim/renew) blocks,
    which deterministically simulates a commit whose response never arrives.
    """
    conn = sqlite3.connect(db_path, isolation_level=None, timeout=30)
    conn.execute("BEGIN IMMEDIATE")
    return conn


@dataclass
class Report:
    checks: list[tuple[str, bool, str]] = field(default_factory=list)

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(ok), detail))
        return ok

    def eq(self, name: str, got, want) -> bool:
        return self.check(name, got == want, f"got={got!r} want={want!r}")

    @property
    def ok(self) -> bool:
        return all(c[1] for c in self.checks)


def get_bytes(url: str, path: str) -> tuple[bytes, dict]:
    import urllib.request

    with urllib.request.urlopen(url + path, timeout=20) as resp:
        return resp.read(), dict(resp.headers)


# ======================================================================
# Scenarios
# ======================================================================
def scenario_duplicate_commits(root: str) -> Report:
    """Concurrent duplicate commits of one lease: exactly one takes effect."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["dup"], [1], docs_per_version=60)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=5000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-dup", "dup", 1)
        lease = c.claim("w-dup")
        token = lease["token"]
        # Two different artifacts built for the same lease: identical postings
        # but different block layouts, hence different bytes.
        s1 = os.path.join(paths.staging, f"{token[:8]}-dup-one.part")
        s2 = os.path.join(paths.staging, f"{token[:8]}-dup-two.part")
        build_index(paths.source, "dup", 1, s1, chunk_size=16)
        build_index(paths.source, "dup", 1, s2, chunk_size=64)
        r.check("the two artifacts really differ", file_sha256(s1) != file_sha256(s2))

        results: list[dict] = []
        barrier = threading.Barrier(2)

        def commit(path: str) -> None:
            barrier.wait()
            results.append(c.commit(token, path))

        threads = [threading.Thread(target=commit, args=(p,)) for p in (s1, s2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        r.eq("both duplicate commits get the same recorded result",
             results[0] == results[1] and results[0], results[0])
        r.eq("the one effective commit published", results[0]["status"], "published")
        info = c.shard("dup")
        r.check("published index file still exists", os.path.isfile(info["path"]),
                info["path"])
        r.eq("published index not overwritten or deleted",
             file_sha256(info["path"]), info["sha256"])
        r.eq("published index is complete", index_postings(info["path"]),
             expected_postings(paths.source, "dup", 1))

        # Resending the original commit (its artifact is already moved away)
        # confirms the recorded outcome and leaves the index untouched.
        again = c.commit(token, s1)
        r.eq("resent commit confirms original result", again, results[0])
        r.eq("index intact after resend", file_sha256(info["path"]), info["sha256"])
        data, headers = get_bytes(url, "/v1/shards/dup/index")
        r.eq("full download after duplicate commits",
             hashlib.sha256(data).hexdigest(), info["sha256"])
        r.eq("download carries published version", headers.get("X-Published-Version"), "1")
    finally:
        srv.stop()
    return r


def scenario_lost_response(root: str) -> Report:
    """Lost commit response: resend confirms, across restart and newer version."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["s"], [1, 2], docs_per_version=40)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=20000)
    servers = [srv]
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r1", "s", 1)
        lease = c.claim("w1")
        token = lease["token"]
        r.eq("lease pins the claim-time version", lease["version"], 1)
        c.submit("r2", "s", 2)  # target rises while the build runs
        staged = os.path.join(paths.staging, f"{token[:8]}-s-v1-w1.part")
        build_index(paths.source, "s", 1, staged, chunk_size=16)

        # The server's commit blocks on the write lock we hold; the client
        # times out, so the commit's response is lost.
        lock = hold_write_lock(paths.db)
        outcome: dict = {}

        def first_attempt() -> None:
            try:
                outcome["res"] = QueueClient(url, timeout=1.0).commit(token, staged)
            except Exception as e:  # noqa: BLE001 - any transport failure counts
                outcome["err"] = e

        t = threading.Thread(target=first_attempt)
        t.start()
        t.join(timeout=15)
        r.check("first commit response is lost (client timeout)",
                "err" in outcome, f"outcome={outcome!r}")
        lock.execute("COMMIT")  # release: the server's commit now completes
        lock.close()
        wait_until(lambda: c.shard_state("s")["published_version"] == 1, 10,
                   desc="blocked commit lands")
        r.eq("lost commit still took effect at the pinned version",
             c.shard("s")["version"], 1)

        # Resend the original commit: the original outcome is confirmed.
        res = c.commit(token, staged)
        r.eq("resend confirms original result",
             (res["status"], res["version"], res["published_version"],
              res["accepted_version"]),
             ("behind", 1, 1, 2))

        # The shard catches up to the raised target with a new lease.
        lease2 = c.claim("w2")
        staged2 = os.path.join(paths.staging, f"{lease2['token'][:8]}-s-v2-w2.part")
        build_index(paths.source, "s", 2, staged2, chunk_size=16)
        res2 = c.commit(lease2["token"], staged2)
        r.eq("shard catches up to the raised target",
             (res2["status"], c.shard("s")["version"]), ("published", 2))
        sha_v2 = c.shard("s")["sha256"]

        # The original commit is still confirmed and the newer index untouched.
        res3 = c.commit(token, staged)
        r.eq("resend after newer version confirms original result",
             (res3["status"], res3["version"], res3["published_version"]),
             ("behind", 1, 1))
        r.eq("newer index not touched by the resend", c.shard("s")["sha256"], sha_v2)

        # SIGKILL the queue: the recorded outcome survives the restart.
        srv.kill()
        time.sleep(0.1)
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                            log_path=os.path.join(root, "server2.log"))
        servers.append(srv2)
        url2 = srv2.start()
        c2 = QueueClient(url2)
        res4 = c2.commit(token, staged)
        r.eq("resend after queue restart confirms original result",
             (res4["status"], res4["version"], res4["published_version"]),
             ("behind", 1, 1))
        r.eq("newer index intact across restart", c2.shard("s")["sha256"], sha_v2)
        data, _ = get_bytes(url2, "/v1/shards/s/index")
        r.eq("newer index fully downloadable after restart",
             hashlib.sha256(data).hexdigest(), sha_v2)
    finally:
        for s in servers:
            s.stop()
    return r


def scenario_worker_resend_after_kill(root: str) -> Report:
    """A worker resends its in-flight commit after the queue is SIGKILLed."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["w"], [1], docs_per_version=40)
    port = free_port()
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=15000, port=port)
    servers = [srv]
    url = srv.start()
    c = QueueClient(url)
    proc = None
    try:
        c.submit("r-w", "w", 1)
        rep = os.path.join(root, "worker.json")
        proc = start_worker(url, paths, paths.source, "resend", chunk_size=16,
                            report_path=rep, build_delay_ms=50.0,
                            drain=True, job_limit=1, commit_retry_s=25.0)
        wait_until(lambda: c.shard_state("w")["lease"] is not None, 10,
                   desc="worker lease granted")

        # Block the worker's commit inside the server, then SIGKILL the queue
        # while the commit is in flight; the response is lost.
        lock = hold_write_lock(paths.db)
        time.sleep(3.0)  # build (~2s) finishes; the commit blocks on the lock
        srv.kill()
        lock.execute("COMMIT")
        lock.close()
        time.sleep(0.1)

        # Restart on the same address: the worker resends the original commit.
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=15000, port=port,
                            log_path=os.path.join(root, "server2.log"))
        servers.append(srv2)
        url2 = srv2.start()
        r.eq("queue restarted on the same address", url2, url)
        proc.wait(timeout=30)
        r.eq("worker exited cleanly after resending", proc.returncode, 0)
        with open(rep, "r", encoding="utf-8") as f:
            published = json.load(f)["published"]
        r.eq("worker confirmed its commit after the resend",
             [(p["shard_id"], p["version"], p["status"]) for p in published],
             [("w", 1, "published")])
        c2 = QueueClient(url2)
        r.eq("shard published after the resend", c2.shard("w")["version"], 1)
        r.eq("index complete after the resend",
             index_postings(c2.shard("w")["path"]),
             expected_postings(paths.source, "w", 1))
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        for s in servers:
            s.stop()
    return r


def scenario_kill_before_commit(root: str) -> Report:
    """SIGKILL before a commit takes effect: old index intact, lease retries."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["k", "j"], [1, 2], docs_per_version=40)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=15000)
    servers = [srv]
    url = srv.start()
    c = QueueClient(url)
    try:
        # Publish k v1 normally.
        c.submit("r-k1", "k", 1)
        lease = c.claim("prep")
        staged1 = os.path.join(paths.staging, f"{lease['token'][:8]}-k-v1.part")
        build_index(paths.source, "k", 1, staged1, chunk_size=16)
        r.eq("k v1 published before the kill",
             c.commit(lease["token"], staged1)["status"], "published")
        sha_v1 = c.shard("k")["sha256"]

        # Prepare a v2 commit: lease held, artifact staged, commit not sent.
        c.submit("r-k2", "k", 2)
        lease2 = c.claim("prep")
        staged2 = os.path.join(paths.staging, f"{lease2['token'][:8]}-k-v2.part")
        build_index(paths.source, "k", 2, staged2, chunk_size=16)

        # While the commit is being prepared, other shards can still be
        # claimed and renewed.
        c.submit("r-j1", "j", 1)
        probe = c.claim("probe")
        r.check("other shard claimed during commit preparation",
                probe is not None and probe["shard_id"] == "j")
        renewed = c.renew(probe["token"])
        r.check("other shard renewed during commit preparation",
                renewed["expires_ms"] > probe["expires_ms"])
        c.release(probe["token"])

        # SIGKILL the queue before the commit takes effect.
        srv.kill()
        time.sleep(0.1)
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=15000,
                            log_path=os.path.join(root, "server2.log"))
        servers.append(srv2)
        url2 = srv2.start()
        c2 = QueueClient(url2)

        # The old index is still fully downloadable.
        data, headers = get_bytes(url2, "/v1/shards/k/index")
        r.eq("old index still served after restart",
             headers.get("X-Published-Version"), "1")
        r.eq("old index checksum intact", hashlib.sha256(data).hexdigest(), sha_v1)
        tmp = os.path.join(root, "k-old.idx")
        with open(tmp, "wb") as f:
            f.write(data)
        r.eq("old index postings complete", index_postings(tmp),
             expected_postings(paths.source, "k", 1))

        # The lease is still valid: retry with the original artifact.
        res = c2.commit(lease2["token"], staged2)
        r.eq("retry with the original artifact publishes",
             (res["status"], res["version"]), ("published", 2))
        r.eq("k now at v2", c2.shard("k")["version"], 2)
        r.eq("v2 index complete", index_postings(c2.shard("k")["path"]),
             expected_postings(paths.source, "k", 2))
    finally:
        for s in servers:
            s.stop()
    return r


def scenario_expired_commit_rejected(root: str) -> Report:
    """An unsuccessful, expired commit stays rejected, also when resent."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["e"], [1], docs_per_version=40)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=800)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-e", "e", 1)
        lease = c.claim("slow")
        staged = os.path.join(paths.staging, f"{lease['token'][:8]}-e-v1.part")
        build_index(paths.source, "e", 1, staged, chunk_size=16)
        time.sleep(1.1)  # the lease expires without a successful commit
        try:
            c.commit(lease["token"], staged)
            rejected = False
        except ClientError as err:
            rejected = err.status == 410
        r.check("expired unsuccessful commit rejected (410)", rejected)
        try:
            c.commit(lease["token"], staged)
            resent_rejected = False
        except ClientError as err:
            resent_rejected = err.status == 410
        r.check("resent expired commit still rejected (410)", resent_rejected)
        r.eq("nothing was published", c.shard_state("e")["published_version"], -1)
        # A takeover still publishes the shard afterwards.
        start_worker(url, paths, paths.source, "taker", chunk_size=32).wait(timeout=30)
        r.eq("shard published after takeover", c.shard("e")["version"], 1)
    finally:
        srv.stop()
    return r


# ======================================================================
# Runner
# ======================================================================
SCENARIOS = [
    ("duplicate commits of one lease: only one takes effect", scenario_duplicate_commits),
    ("lost commit response: resend confirms across restart/newer version",
     scenario_lost_response),
    ("worker resends in-flight commit after queue SIGKILL", scenario_worker_resend_after_kill),
    ("SIGKILL before commit: old index intact, lease retries", scenario_kill_before_commit),
    ("unsuccessful expired commit stays rejected", scenario_expired_commit_rejected),
]


def main() -> int:
    failures = 0
    ran = 0
    print("=" * 78)
    print("Refresh queue — commit idempotency / resend / kill-recovery tests")
    print("=" * 78)
    for title, fn in SCENARIOS:
        if remaining() <= 5:
            print(f"\n[SKIP] {title} (global time budget exhausted)")
            failures += 1
            continue
        root = tempfile.mkdtemp(prefix="rq-commit-e2e-")
        t0 = time.monotonic()
        print(f"\n▶ {title}")
        try:
            rep = fn(root)
            dt = time.monotonic() - t0
            for name, ok, detail in rep.checks:
                mark = "  ✓" if ok else "  ✗"
                extra = f"  [{detail}]" if (detail and not ok) else ""
                print(f"{mark} {name}{extra}")
            if rep.ok:
                print(f"  → PASS ({dt:.2f}s)")
            else:
                failures += 1
                print(f"  → FAIL ({dt:.2f}s)")
        except Exception:
            failures += 1
            print(f"  → FAIL ({time.monotonic() - t0:.2f}s) with exception:")
            for line in traceback.format_exc().splitlines()[-12:]:
                print("    " + line)
        finally:
            ran += 1
            if os.environ.get("RQ_KEEP_TMP"):
                print(f"  (kept {root})")
            else:
                shutil.rmtree(root, ignore_errors=True)

    total = time.monotonic() - START
    print("\n" + "-" * 78)
    print(f"{ran} scenarios, {failures} failing, total {total:.2f}s "
          f"(budget {GLOBAL_BUDGET_S:.0f}s)")
    if failures == 0 and total <= 80:
        print("RESULT: PASS")
        return 0
    print("RESULT: FAIL")
    return 1


if __name__ == "__main__":
    sys.exit(main())
