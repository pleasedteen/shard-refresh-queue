"""End-to-end multi-process test suite for the refresh queue.

Run with a single command (re-runnable, fresh temp dir each time)::

    python3 tests/test_multiprocess.py

Each scenario starts real queue-server and worker subprocesses and asserts the
behaviour required of the queue.  Output is a readable per-check report with
timings; the process exits non-zero on any failure.  A global 75 s watchdog
keeps the whole run inside the 80 s budget.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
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
from refresh_queue.index_builder import IndexReader, build_index  # noqa: E402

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


def fetch(url: str, path: str):
    from refresh_queue.client import QueueClient as C

    return C(url)._request("GET", path)


def get_bytes(url: str, path: str) -> tuple[bytes, dict]:
    import urllib.request

    with urllib.request.urlopen(url + path, timeout=20) as resp:
        return resp.read(), dict(resp.headers)


def worker_reports(paths: list[str]) -> list[dict]:
    out = []
    for p in paths:
        try:
            with open(p, "r", encoding="utf-8") as f:
                out.append(json.load(f))
        except (OSError, json.JSONDecodeError):
            pass
    return out


# ======================================================================
# Scenarios
# ======================================================================
def scenario_admission(root: str) -> Report:
    """Duplicate/re-ordered notifications and capacity accounting."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b", "c", "d"], list(range(0, 8)), docs_per_version=10)
    srv = QueueProcess(paths, capacity=2, lease_ttl_ms=5000)
    url = srv.start()
    c = QueueClient(url)
    try:
        # 1. replay of the same request id is idempotent
        a1 = c.submit("req-1", "a", 3)
        a2 = c.submit("req-1", "a", 3)
        r.eq("replay keeps status", a2["status"], a1["status"])
        r.eq("replay does not duplicate work", c.stats()["requests"], 1)

        # 2. out-of-order (stale) notification never lowers the target
        c.submit("req-2", "a", 1)
        r.eq("stale v1 does not lower target", c.shard_state("a")["accepted_version"], 3)
        c.submit("req-3", "a", 5)
        c.submit("req-4", "a", 4)
        r.eq("target follows highest accepted", c.shard_state("a")["accepted_version"], 5)

        # 3. capacity: 2 unfulfilled shards max; claimed shards count
        c.submit("req-5", "b", 1)
        try:
            c.submit("req-6", "c", 1)
            rejected = False
        except ClientError as e:
            rejected = e.status == 429
        r.check("new shard rejected when full", rejected, "expected HTTP 429")
        r.eq("raising tracked shard's target needs no new slot", c.submit("req-7", "a", 6)["accepted_version"], 6)
        r.eq("raising other tracked shard allowed", c.submit("req-8", "b", 2)["accepted_version"], 2)

        # 4. drain with a worker, then a covered request is satisfied
        rep = os.path.join(root, "w1.json")
        w = start_worker(url, paths, paths.source, "adm", chunk_size=64, report_path=rep)
        w.wait(timeout=30)
        r.eq("a published at highest accepted", c.shard("a")["version"], 6)
        r.eq("b published at highest accepted", c.shard("b")["version"], 2)
        r.eq("published index is complete", index_postings(c.shard("a")["path"]),
             expected_postings(paths.source, "a", 6))
        s = c.submit("req-9", "a", 4)
        r.eq("covered request is satisfied", (s["status"], s["satisfied_by"]), ("satisfied", 6))

        # 5. at-target shards release slots; capacity is unmet shards
        r.eq("slot freed after publish (c)", c.submit("req-10", "c", 1)["status"], "accepted")
        # Raising an at-target shard puts it back in the queue: slot 2 of 2.
        r.eq("at-target shard can re-enter queue", c.submit("req-12", "a", 7)["status"], "accepted")
        try:
            c.submit("req-11", "d", 1)
            rejected = False
        except ClientError as e:
            rejected = e.status == 429
        r.check("full again: new shard rejected", rejected, "expected HTTP 429")
        r.eq("capacity accounting", c.stats()["active_slots"], 2)
        # Replayed notification for a covered version is still answered.
        r.eq("covered request still satisfied when full",
             c.submit("req-13", "b", 2)["status"], "satisfied")
    finally:
        srv.stop()
    return r


def scenario_concurrent_workers(root: str) -> Report:
    """Many independent workers, versions arriving mid-rebuild."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    shards = ["s0", "s1", "s2", "s3", "s4"]
    generate_source(paths.source, shards, [1, 2, 3], docs_per_version=50)
    srv = QueueProcess(paths, capacity=8, lease_ttl_ms=3000)
    url = srv.start()
    c = QueueClient(url)
    procs, reports = [], []
    try:
        for sh in shards:
            c.submit(f"init-{sh}", sh, 1)

        # A second wave of versions arrives while the first rebuilds run.
        def late_wave():
            time.sleep(0.35)
            for i, sh in enumerate(shards):
                c.submit(f"wave2-{sh}", sh, 2 + (i % 2))  # versions 2 or 3

        t = threading.Thread(target=late_wave)
        t.start()
        for i in range(5):
            rep = os.path.join(root, f"w{i}.json")
            reports.append(rep)
            procs.append(
                start_worker(
                    url, paths, paths.source, f"cw{i}",
                    chunk_size=16, report_path=rep, build_delay_ms=2.0,
                    idle_timeout=15.0, drain=False,
                )
            )
        t.join()
        # Give workers time to drain the second wave; stop them gracefully.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            st = c.stats()
            if st["behind"] == 0 and st["live_leases"] == 0 and all(p.poll() is None for p in procs):
                break
            time.sleep(0.1)
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=10)
            except Exception:
                p.kill()

        # final straggler pass in case a worker stopped with work queued
        if c.stats()["behind"]:
            start_worker(url, paths, paths.source, "sweep", chunk_size=32,
                         report_path=os.path.join(root, "wsweep.json")).wait(timeout=30)

        st = c.stats()
        r.eq("all shards at target", st["behind"], 0)
        final_versions = {sh: max(1, 2 + (i % 2)) for i, sh in enumerate(shards)}
        for sh in shards:
            info = c.shard(sh)
            r.eq(f"{sh} published final version", info["version"], final_versions[sh])
            r.eq(f"{sh} complete index", index_postings(info["path"]),
                 expected_postings(paths.source, sh, final_versions[sh]))

        reps = worker_reports(reports)
        published = sorted(
            (p for rep in reps for p in rep.get("published", [])),
            key=lambda p: (p.get("completed_ms", 0), p["shard_id"]),
        )
        r.check("no worker ever published a version above its accepted target",
                all(p["version"] <= final_versions[p["shard_id"]] for p in published),
                f"{len(published)} publications")
        # Per-shard published versions must be strictly increasing (monotonic).
        monotonic = True
        for sh in shards:
            vs = [p["published_version"] for p in published if p["shard_id"] == sh]
            if vs != sorted(vs):
                monotonic = False
        r.check("publication order is monotonic per shard", monotonic)
        workers_used = {p["worker"] for p in published}
        r.check("work spread across multiple processes", len(workers_used) >= 2,
                f"workers={sorted(workers_used)}")
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
        srv.stop()
    return r


def scenario_lease_expiry(root: str) -> Report:
    """A killed worker's lease expires; takeover works; late commit rejected."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b"], [1], docs_per_version=80)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=900)
    url = srv.start()
    c = QueueClient(url)
    procs = []
    try:
        c.submit("r-a", "a", 1)
        # Worker holds a lease while building slowly (> ttl), then is SIGKILLed.
        rep = os.path.join(root, "killed.json")
        w = start_worker(url, paths, paths.source, "killme", chunk_size=8,
                         report_path=rep, build_delay_ms=40.0, idle_timeout=30.0,
                         drain=False)
        procs.append(w)
        wait_until(lambda: c.stats()["live_leases"] == 1, 10, desc="lease held")
        w.kill()
        w.wait(timeout=10)
        r.check("killed worker published nothing", not os.path.exists(rep) or
                not json.load(open(rep)).get("published"))

        # Wait for the lease to expire, then a new process takes over.
        wait_until(lambda: c.stats()["live_leases"] == 0, 5, desc="lease expiry")
        rep2 = os.path.join(root, "takeover.json")
        start_worker(url, paths, paths.source, "taker", chunk_size=32,
                     report_path=rep2).wait(timeout=30)
        r.eq("takeover published the shard", c.shard_state("a")["published_version"], 1)
        r.eq("takeover index complete", index_postings(c.shard("a")["path"]),
             expected_postings(paths.source, "a", 1))

        # An expired lease's commit must be rejected even if it arrives later.
        c.submit("r-b", "b", 1)
        lease = c.claim("slowpoke")
        r.check("second worker got a lease", lease is not None)
        staged = os.path.join(paths.staging, f"{lease['token'][:8]}-b-v1-slow.part")
        build_index(paths.source, "b", 1, staged, chunk_size=16)
        time.sleep(1.2)
        try:
            c.commit(lease["token"], staged)
            rejected = False
        except ClientError as e:
            rejected = e.status == 410
        r.check("expired commit rejected with 410", rejected)
        r.eq("rejected commit did not publish", c.shard_state("b")["published_version"], -1)
        # Takeover finishes b.
        start_worker(url, paths, paths.source, "taker2", chunk_size=32).wait(timeout=30)
        r.eq("b published after takeover", c.shard("b")["version"], 1)
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
        srv.stop()
    return r


def scenario_pause_isolation(root: str) -> Report:
    """One worker paused mid-write must not block claims or others' renewals."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["x", "y"], [1], docs_per_version=60)
    pause_dir = os.path.join(root, "pauses")
    os.makedirs(pause_dir, exist_ok=True)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=2000)
    url = srv.start()
    c = QueueClient(url)
    procs = []
    try:
        c.submit("r-x", "x", 1)
        open(os.path.join(pause_dir, "x.pause"), "w").close()
        repx = os.path.join(root, "paused.json")
        px = start_worker(url, paths, paths.source, "paused", chunk_size=8,
                          report_path=repx, pause_dir=pause_dir,
                          build_delay_ms=1.0, idle_timeout=20.0, drain=False)
        procs.append(px)
        wait_until(lambda: c.shard_state("x")["lease"] is not None, 10, desc="x leased")
        e1 = c.shard_state("x")["lease"]["expires_ms"]

        # While x is paused, another process claims another shard and commits,
        # and the paused worker keeps renewing its own lease.
        c.submit("r-y", "y", 1)
        repy = os.path.join(root, "other.json")
        py = start_worker(url, paths, paths.source, "other", chunk_size=32,
                          report_path=repy, build_delay_ms=0.0)
        procs.append(py)
        py.wait(timeout=20)
        r.eq("other shard published while x is paused", c.shard("y")["version"], 1)
        wait_until(lambda: (c.shard_state("x")["lease"] or {}).get("expires_ms", 0) > e1,
                   5, desc="paused worker's renewal")
        e2 = c.shard_state("x")["lease"]["expires_ms"]
        r.check("paused worker keeps renewing its lease", e2 > e1, f"{e1} -> {e2}")
        r.eq("paused shard not published yet", c.shard_state("x")["published_version"], -1)

        os.unlink(os.path.join(pause_dir, "x.pause"))
        wait_until(lambda: c.shard_state("x")["published_version"] == 1, 20, desc="x resumes")
        r.eq("resumed worker published x", c.shard("x")["version"], 1)
        r.eq("paused worker's report attributes x",
             [p["shard_id"] for p in json.load(open(repx))["published"]], ["x"])
        r.eq("x index complete", index_postings(c.shard("x")["path"]),
             expected_postings(paths.source, "x", 1))
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
        srv.stop()
    return r


def scenario_crash_restart(root: str) -> Report:
    """SIGKILL the queue process: recover targets, publications and leases."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b", "c", "d"], [1], docs_per_version=40)
    srv = QueueProcess(paths, capacity=6, lease_ttl_ms=20000)
    url = srv.start()
    c = QueueClient(url)
    try:
        # Publish a and d normally.
        for sh in ("a", "d"):
            c.submit(f"r-{sh}", sh, 1)
        start_worker(url, paths, paths.source, "pre", chunk_size=32,
                     job_limit=None).wait(timeout=30)
        r.eq("a published before crash", c.shard("a")["version"], 1)
        r.eq("d published before crash", c.shard("d")["version"], 1)
        a_sha = c.shard("a")["sha256"]

        # b: an accepted target with a live lease whose work is staged but not
        # yet committed (worker "in flight" at crash time).
        c.submit("r-b", "b", 1)
        lease_b = c.claim("inflight")
        staged_b = os.path.join(paths.staging, f"{lease_b['token'][:8]}-b-v1-inflight.part")
        build_index(paths.source, "b", 1, staged_b, chunk_size=16)
        # c: an accepted target with no lease.
        c.submit("r-c", "c", 1)

        before = c.stats()
        r.eq("crash-time shards behind", before["behind"], 2)

        srv.kill()  # SIGKILL: no graceful shutdown, no cleanup
        time.sleep(0.1)

        srv2 = QueueProcess(paths, capacity=6, lease_ttl_ms=20000,
                            log_path=os.path.join(root, "server2.log"))
        url2 = srv2.start()
        c2 = QueueClient(url2)
        try:
            st = c2.stats()
            r.eq("accepted targets restored", st["shards"], 4)
            r.eq("published indexes restored", (c2.shard("a")["version"], c2.shard("a")["sha256"]),
                 (1, a_sha))
            r.eq("unexpired lease restored", c2.shard_state("b")["lease"]["worker_id"], "inflight")

            # Restart dispatches only shards still behind AND claimable (c).
            got = []
            _probe_token = None
            for name in ("w1", "w2", "w3"):
                l = c2.claim(name)
                got.append(None if l is None else l["shard_id"])
                if l is not None:
                    _probe_token = l["token"]
            r.eq("only unfinished, unleased shard dispatched", got, ["c", None, None])
            # Release the probe lease so the real worker can take c.
            c2.release(_probe_token)

            # The crash survivor completes its in-flight lease after restart.
            c2.renew(lease_b["token"])
            res = c2.commit(lease_b["token"], staged_b)
            r.eq("in-flight lease commits after restart", res["status"], "published")
            r.eq("b index complete after recovery", index_postings(c2.shard("b")["path"]),
                 expected_postings(paths.source, "b", 1))

            # ...and c is still owing an update and gets published.
            start_worker(url2, paths, paths.source, "post", chunk_size=32).wait(timeout=30)
            r.eq("pending shard rebuilt after restart", c2.shard_state("c")["published_version"], 1)
            r.eq("all targets reached after restart", c2.stats()["behind"], 0)
        finally:
            srv2.stop()
        srv = srv2  # avoid double-stop in finally
    finally:
        srv.stop()
    return r


def scenario_large_index(root: str) -> Report:
    """Big index is written block-wise, bounded buffer, served completely."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["big"], [1], docs_per_version=1500)
    srv = QueueProcess(paths, capacity=2, lease_ttl_ms=4000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-big", "big", 1)
        rep = os.path.join(root, "bigw.json")
        start_worker(url, paths, paths.source, "bigw", chunk_size=8,
                     report_path=rep).wait(timeout=60)
        info = c.shard("big")
        reader = IndexReader(info["path"])
        r.check("index split into many blocks", len(reader.footer["blocks"]) > 100,
                f"blocks={len(reader.footer['blocks'])}")
        repd = json.load(open(rep))
        pub = repd["published"][0]
        r.check("builder buffer bounded by chunk size",
                pub["max_buffer_postings"] <= 8, f"max_buffer={pub['max_buffer_postings']}")

        data, headers = get_bytes(url, "/v1/shards/big/index")
        r.eq("downloaded complete index", len(data), info["size"])
        r.eq("download checksum", hashlib.sha256(data).hexdigest(), info["sha256"])
        r.eq("published header version", headers.get("X-Published-Version"), "1")
        tmp = os.path.join(root, "dl.idx")
        with open(tmp, "wb") as f:
            f.write(data)
        r.eq("complete postings match reference", index_postings(tmp),
             expected_postings(paths.source, "big", 1))
    finally:
        srv.stop()
    return r


def scenario_same_lease_concurrent(root: str) -> Report:
    """Two different artifacts under one lease: exactly one may publish.

    A lease token belongs to a single attempt.  If two commits race with
    different artifacts (e.g. a retry that rebuilt rather than replayed), the
    queue must publish exactly one, reject the other, leave the winner
    downloadable, and keep version/size/sha256 consistent with the bytes on
    disk.  The loser must never delete or replace the winner's artifact.
    """
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a"], [1, 2], docs_per_version=60)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=20000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-a", "a", 1)
        lease = c.claim("racer")
        tok = lease["token"]
        staged_one = os.path.join(paths.staging, f"{tok[:8]}-a-v1-one.part")
        staged_two = os.path.join(paths.staging, f"{tok[:8]}-a-v1-two.part")
        # Two byte-different artifacts for the *same* pinned version: a
        # different chunk size changes the block layout but not the postings.
        build_index(paths.source, "a", 1, staged_one, chunk_size=8)
        build_index(paths.source, "a", 1, staged_two, chunk_size=16)
        r.check("the two artifacts differ on disk", open(staged_one, "rb").read()
                != open(staged_two, "rb").read())

        outcomes: dict[str, object] = {}

        def go(name: str, path: str) -> None:
            try:
                outcomes[name] = c.commit(tok, path)
            except ClientError as e:
                outcomes[name] = (e.status, e.code)

        threads = [
            threading.Thread(target=go, args=("one", staged_one)),
            threading.Thread(target=go, args=("two", staged_two)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        published = [k for k, v in outcomes.items() if isinstance(v, dict) and v.get("status") == "published"]
        r.eq("exactly one artifact published", len(published), 1)
        loser = "two" if published == ["one"] else "one"
        r.check("loser rejected (409 conflict)", outcomes[loser] == (409, "conflict"),
                f"loser={outcomes[loser]!r}")

        info = c.shard("a")
        r.eq("published version is the pinned lease version", info["version"], 1)
        r.check("winner artifact still downloadable", os.path.isfile(info["path"]),
                info["path"])
        r.eq("published size matches bytes on disk", info["size"],
             os.path.getsize(info["path"]))
        r.eq("published sha256 matches bytes on disk", info["sha256"],
             hashlib.sha256(open(info["path"], "rb").read()).hexdigest())
        # The winning index must be the *v1* artifact, not the v2 loser.
        r.eq("downloadable index is the v1 winner", index_postings(info["path"]),
             expected_postings(paths.source, "a", 1))
        data, headers = get_bytes(url, "/v1/shards/a/index")
        r.eq("served bytes equal recorded size", len(data), info["size"])
        r.eq("served bytes equal recorded sha256",
             hashlib.sha256(data).hexdigest(), info["sha256"])
    finally:
        srv.stop()
    return r


def scenario_lost_response_replay(root: str) -> Report:
    """A commit whose response was lost replays the original result.

    Even across a queue SIGKILL+restart, re-submitting the *same* commit (same
    lease token and same artifact) returns exactly the original outcome, and a
    different artifact under that token cannot claim the success.
    """
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b"], [1], docs_per_version=50)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=20000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-a", "a", 1)
        lease = c.claim("lost")
        tok = lease["token"]
        staged = os.path.join(paths.staging, f"{tok[:8]}-a-v1-lost.part")
        build_index(paths.source, "a", 1, staged, chunk_size=8)
        first = c.commit(tok, staged)  # client "loses" this response
        r.eq("commit published", first["status"], "published")

        # Retry the same commit in the same process: identical result.
        replay = c.commit(tok, staged)
        r.eq("same-process replay returns the same result", replay, first)

        # Retry after a queue SIGKILL + restart: still the same result.
        srv.kill()
        time.sleep(0.1)
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                            log_path=os.path.join(root, "server2.log"))
        url2 = srv2.start()
        c2 = QueueClient(url2)
        try:
            replay2 = c2.commit(tok, staged)
            r.eq("replay after restart returns the same result", replay2, first)
            info = c2.shard("a")
            r.eq("published size still matches disk", info["size"],
                 os.path.getsize(info["path"]))
            r.eq("published sha256 still matches disk", info["sha256"],
                 hashlib.sha256(open(info["path"], "rb").read()).hexdigest())
            r.eq("download still complete", index_postings(info["path"]),
                 expected_postings(paths.source, "a", 1))

            # A different artifact under the committed token cannot hijack it.
            impostor = os.path.join(paths.staging, f"{tok[:8]}-a-v1-impostor.part")
            build_index(paths.source, "b", 1, impostor, chunk_size=8)
            try:
                c2.commit(tok, impostor)
                hijacked = True
            except ClientError as e:
                hijacked = e.status != 409
            r.check("impostor artifact rejected with 409", not hijacked, "expected 409")
            r.eq("shard a still points at the original artifact",
                 c2.shard("a")["version"], 1)
        finally:
            srv2.stop()
        srv = srv2
    finally:
        srv.stop()
    return r


def scenario_kill_during_handoff(root: str) -> Report:
    """SIGKILL the queue mid-handoff: valid lease can retry; expired cannot.

    While a publication is in flight (ledger row ``publishing``) a killed queue
    must not leave a half-published state:
      * if the lease is still valid at restart, the original artifact can be
        re-submitted and publishes (and is downloadable, size/sha consistent);
      * if the lease expired before restart, the attempt is rolled back, the
        late commit is rejected (410), and another process may take over.
    """
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b"], [1], docs_per_version=40)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=20000)
    url = srv.start()
    c = QueueClient(url)
    try:
        # --- valid lease: crash after registering, before settling --------
        c.submit("r-a", "a", 1)
        lease = c.claim("valid")
        tok = lease["token"]
        staged = os.path.join(paths.staging, f"{tok[:8]}-a-v1-valid.part")
        build_index(paths.source, "a", 1, staged, chunk_size=8)
        final = os.path.join(paths.published, f"a-v1-{tok[:12]}.idx")
        _insert_publishing_row(paths.db, tok, "a", 1, "valid", staged, final)
        srv.kill()
        time.sleep(0.1)

        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                            log_path=os.path.join(root, "server2.log"))
        url2 = srv2.start()
        c2 = QueueClient(url2)
        try:
            # Startup recovery reconciles the in-flight handoff.  The shard is
            # either already published (recovered) or still owned by the valid
            # lease; either way re-submitting the original artifact succeeds.
            res = c2.commit(tok, staged)
            r.eq("valid-lease retry publishes", res["status"], "published")
            info = c2.shard("a")
            r.eq("published version after recovery", info["version"], 1)
            r.eq("published size matches disk", info["size"],
                 os.path.getsize(info["path"]))
            r.eq("published sha256 matches disk", info["sha256"],
                 hashlib.sha256(open(info["path"], "rb").read()).hexdigest())
            r.eq("recovered index complete", index_postings(info["path"]),
                 expected_postings(paths.source, "a", 1))

            # A different artifact under the valid lease's token cannot hijack
            # the recovered publication.
            impostor = os.path.join(paths.staging, f"{tok[:8]}-a-v1-imp.part")
            build_index(paths.source, "a", 1, impostor, chunk_size=8)
            try:
                c2.commit(tok, impostor)
                hijacked = True
            except ClientError as e:
                hijacked = e.status != 409
            r.check("different artifact under recovered token rejected (409)",
                    not hijacked)

            # --- expired lease: crash leaves a stale publishing row --------
            c2.submit("r-b", "b", 1)
            lease_b = c2.claim("expiring")
            tokb = lease_b["token"]
            staged_b = os.path.join(paths.staging, f"{tokb[:8]}-b-v1-exp.part")
            build_index(paths.source, "b", 1, staged_b, chunk_size=8)
            final_b = os.path.join(paths.published, f"b-v1-{tokb[:12]}.idx")
            _insert_publishing_row(paths.db, tokb, "b", 1, "expiring", staged_b, final_b)
            _expire_lease(paths.db, tokb)
            srv2.kill()
            time.sleep(0.1)

            srv3 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                                log_path=os.path.join(root, "server3.log"))
            url3 = srv3.start()
            c3 = QueueClient(url3)
            try:
                try:
                    c3.shard("b")
                    published = True
                except ClientError as e:
                    published = e.status != 404
                r.check("expired-lease handoff did not publish", not published,
                        "expected shard b unpublished")
                try:
                    c3.commit(tokb, staged_b)
                    rejected = False
                except ClientError as e:
                    rejected = e.status == 410
                r.check("expired-lease late commit rejected (410)", rejected)
                takeover = c3.claim("taker")
                r.check("shard handed to another process after expiry",
                        takeover is not None and takeover["shard_id"] == "b",
                        f"got={takeover}")
                c3.release(takeover["token"])
                start_worker(url3, paths, paths.source, "taker2", chunk_size=32).wait(timeout=30)
                r.eq("takeover published b", c3.shard("b")["version"], 1)
                r.eq("b index complete after takeover", index_postings(c3.shard("b")["path"]),
                     expected_postings(paths.source, "b", 1))
            finally:
                srv3.stop()
        finally:
            srv2.stop()
        srv = srv2
    finally:
        srv.stop()
    return r


def scenario_valid_lease_catches_up(root: str) -> Report:
    """An old lease that commits successfully must still catch up to a higher target."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a"], [1, 2, 3], docs_per_version=40)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=20000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-a1", "a", 1)
        lease = c.claim("old")
        r.eq("lease pinned at v1", lease["version"], 1)
        # Higher target arrives while the old lease is still building.
        c.submit("r-a2", "a", 3)
        staged = os.path.join(paths.staging, f"{lease['token'][:8]}-a-v1-old.part")
        build_index(paths.source, "a", 1, staged, chunk_size=8)
        res = c.commit(lease["token"], staged)
        r.eq("old lease still publishes v1 and reports behind", res["status"], "behind")
        r.eq("published v1", c.shard("a")["version"], 1)
        r.eq("still behind target", c.shard_state("a")["accepted_version"], 3)
        r.check("shard remains claimable to catch up",
                c.shard_state("a")["behind"] is True)
        # A follow-up lease reaches v3.
        start_worker(url, paths, paths.source, "catchup", chunk_size=16).wait(timeout=30)
        info = c.shard("a")
        r.eq("caught up to v3", info["version"], 3)
        r.eq("final index complete", index_postings(info["path"]),
             expected_postings(paths.source, "a", 3))
    finally:
        srv.stop()
    return r


def scenario_slow_handoff_isolated(root: str) -> Report:
    """A stuck large-artifact handoff must not block other shards.

    The publish step (fsync + rename) is deliberately slowed via
    ``RQ_PUBLISH_DELAY_MS`` and runs outside any DB lock, so other shards can
    still be claimed, renewed and committed while it is in progress.
    """
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["big", "small"], [1], docs_per_version=1200)
    env = os.environ.get("RQ_PUBLISH_DELAY_MS")
    os.environ["RQ_PUBLISH_DELAY_MS"] = "1500"
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=8000)
    url = srv.start()
    c = QueueClient(url)
    try:
        c.submit("r-big", "big", 1)
        c.submit("r-small", "small", 1)
        lease_big = c.claim("slow")
        tok = lease_big["token"]
        staged_big = os.path.join(paths.staging, f"{tok[:8]}-big-v1-slow.part")
        build_index(paths.source, "big", 1, staged_big, chunk_size=16)

        res: dict[str, object] = {}

        def slow_commit() -> None:
            try:
                res["big"] = c.commit(tok, staged_big)
            except Exception as e:  # pragma: no cover
                res["big"] = repr(e)

        t = threading.Thread(target=slow_commit)
        t.start()
        time.sleep(0.15)  # let the slow handoff begin

        # While the big handoff is stuck, another process claims & commits small.
        lease_small = c.claim("other")
        r.check("another shard claimable during stuck handoff",
                lease_small is not None and lease_small["shard_id"] == "small",
                f"got={lease_small}")
        r.check("stuck lease can still be renewed", bool(c.renew(tok)["token"]))
        staged_small = os.path.join(paths.staging,
                                    f"{lease_small['token'][:8]}-small-v1-o.part")
        build_index(paths.source, "small", 1, staged_small, chunk_size=16)
        other = c.commit(lease_small["token"], staged_small)
        r.eq("other shard commits during stuck handoff", other["status"], "published")
        t.join(timeout=20)
        r.eq("stuck handoff eventually publishes", res.get("big", {}).get("status"),
             "published")
        r.eq("both shards at target", c.stats()["behind"], 0)
    finally:
        if env is None:
            os.environ.pop("RQ_PUBLISH_DELAY_MS", None)
        else:
            os.environ["RQ_PUBLISH_DELAY_MS"] = env
        srv.stop()
    return r


def _insert_publishing_row(db_path: str, token: str, shard_id: str, version: int,
                           worker_id: str, staged_path: str, final_path: str) -> None:
    """Simulate a crash after registering a commit, before settling it."""
    import sqlite3

    from refresh_queue.store import now_ms

    conn = sqlite3.connect(db_path, timeout=10)
    try:
        with conn:
            conn.execute(
                "INSERT INTO commit_attempts(token, shard_id, version, worker_id,"
                " staged_path, final_path, status, created_ms, updated_ms)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (token, shard_id, version, worker_id, staged_path, final_path,
                 "publishing", now_ms(), now_ms()),
            )
    finally:
        conn.close()


def _expire_lease(db_path: str, token: str) -> None:
    import sqlite3

    from refresh_queue.store import now_ms

    conn = sqlite3.connect(db_path, timeout=10)
    try:
        with conn:
            conn.execute("UPDATE leases SET expires_ms = ? WHERE token = ?",
                         (now_ms() - 1, token))
    finally:
        conn.close()


# ======================================================================
# Runner
# ======================================================================
SCENARIOS = [
    ("duplicate / reordered notifications + capacity", scenario_admission),
    ("multi-process workers with mid-flight versions", scenario_concurrent_workers),
    ("lease expiry, takeover, rejected late commit", scenario_lease_expiry),
    ("paused worker does not block others", scenario_pause_isolation),
    ("queue SIGKILL + restart recovery", scenario_crash_restart),
    ("large index: block-wise, bounded memory, full download", scenario_large_index),
    ("same lease, concurrent different artifacts: one winner", scenario_same_lease_concurrent),
    ("lost commit response: replay original result across restart", scenario_lost_response_replay),
    ("SIGKILL during handoff: valid vs expired lease", scenario_kill_during_handoff),
    ("old valid lease commits then catches up", scenario_valid_lease_catches_up),
    ("stuck large handoff does not block other shards", scenario_slow_handoff_isolated),
]


def main() -> int:
    failures = 0
    ran = 0
    print("=" * 78)
    print("Refresh queue — multi-process end-to-end tests")
    print("=" * 78)
    for title, fn in SCENARIOS:
        if remaining() <= 5:
            print(f"\n[SKIP] {title} (global time budget exhausted)")
            failures += 1
            continue
        root = tempfile.mkdtemp(prefix="rq-e2e-")
        t0 = time.monotonic()
        print(f"\n\u25b6 {title}")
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
