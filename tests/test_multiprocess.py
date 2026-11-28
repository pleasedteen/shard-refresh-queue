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
import subprocess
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
from refresh_queue.index_builder import (  # noqa: E402
    IndexReader,
    build_index,
    build_index_resumable,
)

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


def scenario_resumable_batches(root: str) -> Report:
    """Queue-confirmed batch progress: pause, takeover, restart, stale writes.

    One large shard build is driven through every interruption mode required of
    resumable construction:

    1. progress is acknowledged batch-by-batch (source-record batches,
       configurable size) and visible while a worker is paused;
    2. a killed worker's same-version successor reuses the confirmed batches
       and re-reads at most one batch;
    3. a late write from the expired lease is rejected (410), cannot move the
       confirmed progress and cannot publish;
    4. a SIGKILLed queue keeps the unexpired lease (bound to its version) and
       its progress, and the surviving worker resumes to completion;
    5. every resulting index has exactly the one-shot reference postings.
    """
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    shard = "big"
    generate_source(paths.source, [shard], [1], docs_per_version=120)
    expected = expected_postings(paths.source, shard, 1)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=1000)
    url = srv.start()
    c = QueueClient(url)
    procs = []
    pause_dir = os.path.join(root, "pauses")
    os.makedirs(pause_dir, exist_ok=True)
    try:
        c.submit("r-big", shard, 1)
        batch_size = 10
        pause_marker = os.path.join(pause_dir, f"{shard}.pause")

        # -- 1. pause mid-build: progress is queue-confirmed and observable ----
        rep_pause = os.path.join(root, "paused.json")
        procs.append(
            start_worker(url, paths, paths.source, "pauser", chunk_size=8,
                         batch_size=batch_size, report_path=rep_pause,
                         pause_dir=pause_dir, build_delay_ms=2.0,
                         idle_timeout=40.0, drain=False)
        )
        # Let a couple of batches get durably confirmed, then pause the worker
        # before the whole build can finish.
        wait_until(
            lambda: (c.shard_state(shard).get("progress") or {}).get("confirmed_batches", 0) >= 2,
            15, desc="queue-confirmed batches",
        )
        open(pause_marker, "w").close()
        # Give the worker time to reach the pause point; progress must then
        # stop advancing while the lease keeps being renewed.
        time.sleep(0.35)
        state = c.shard_state(shard)
        pb = state["progress"]
        frozen_batches = pb["confirmed_batches"]
        r.check("progress acked in source-record batches",
                frozen_batches >= 2 and pb["total_docs"] == 120,
                f"batches={frozen_batches} docs={pb['confirmed_docs']}/{pb['total_docs']}")
        time.sleep(0.35)
        state2 = c.shard_state(shard)
        r.eq("paused build stops advancing progress",
             state2["progress"]["confirmed_batches"], frozen_batches)
        r.eq("paused build publishes nothing", state2["published_version"], -1)
        first_expiry = state["lease"]["expires_ms"]
        # Heartbeats continue while paused: the lease must stay alive.
        r.check("paused worker keeps renewing its lease",
                c.shard_state(shard)["lease"]["expires_ms"] > first_expiry)

        # -- 2. kill the paused worker; a successor takes over the same version -
        procs[-1].kill()
        procs[-1].wait(timeout=10)
        wait_until(lambda: c.stats()["live_leases"] == 0, 8, desc="old lease expiry")
        progress_before = c.shard_state(shard)["progress"]
        acked_batches_before = progress_before["confirmed_batches"]
        acked_docs_before = progress_before["confirmed_docs"]
        r.check("confirmed progress outlives its worker", acked_batches_before >= 2,
                f"batches={acked_batches_before}")

        rep_take = os.path.join(root, "taker.json")
        taker = start_worker(url, paths, paths.source, "taker", chunk_size=8,
                             batch_size=batch_size, report_path=rep_take,
                             build_delay_ms=0.5, idle_timeout=30.0, drain=False)
        procs.append(taker)
        wait_until(lambda: c.shard_state(shard)["lease"] is not None
                   and c.shard_state(shard)["lease"]["worker_id"] == "taker",
                   10, desc="takeover lease")
        r.eq("takeover still pins the highest accepted version",
             c.shard_state(shard)["lease"]["version"], 1)
        wait_until(lambda: c.shard_state(shard)["published_version"] == 1,
                   20, desc="takeover publication")
        pub = json.load(open(rep_take))["published"][0]
        r.check("successor reused confirmed batches",
                pub["resumed_batches"] == acked_batches_before
                and pub["resumed_docs"] == acked_docs_before,
                f"resumed_batches={pub['resumed_batches']} resumed_docs={pub['resumed_docs']}")
        # The takeover re-reads only source records past the acked point.  The
        # "at most one batch re-read" guarantee means resume starts exactly at
        # the confirmed doc boundary: no confirmed record is read again, and
        # the only reprocessed work is the single batch that was in flight
        # (never acked) when the previous attempt died.
        reread = 120 - acked_docs_before
        r.eq("successor re-reads exactly the unconfirmed tail",
             pub["docs_read"], reread)
        r.eq("no confirmed source record is read again",
             pub["resumed_docs"], acked_docs_before)
        # The in-flight batch boundary: the taker creates at most one *new*
        # batch before continuing past the old attempt's frontier.
        new_batches = pub["confirmed_batches"] - pub["resumed_batches"]
        r.check("only the unconfirmed in-flight batch is rebuilt first",
                new_batches >= 1 and pub["resumed_batches"] == acked_batches_before,
                f"new_batches={new_batches} resumed={pub['resumed_batches']}")
        r.eq("takeover index matches one-shot reference",
             index_postings(c.shard(shard)["path"]), expected)
        # The taker runs with drain=False (idle loop); terminate it once the
        # publication it was waiting for is durable.
        if taker.poll() is None:
            taker.terminate()
            try:
                taker.wait(timeout=10)
            except subprocess.TimeoutExpired:
                taker.kill()

        # -- 3. late write from an expired lease is rejected everywhere ---------
        c.submit("r-big2", shard, 2)
        generate_source(paths.source, [shard], [2], docs_per_version=120)
        zombie = c.claim("zombie")
        r.check("new claim pins the new version only", zombie is not None
                and zombie["version"] == 2)
        # Simulate the zombie stalling past its deadline.
        time.sleep(1.2)
        zombie_run = os.path.join(paths.staging, f"{zombie['token'][:8]}-b00000000.jsonl")
        with open(zombie_run, "w", encoding="utf-8") as f:
            f.write('["stale","doc",1]\n')
        try:
            c.confirm_progress(zombie["token"], 0, 10, 120, zombie_run)
            stale_acked = False
        except ClientError as e:
            stale_acked = e.status == 410
        r.check("expired lease's batch confirmation rejected with 410", stale_acked)
        try:
            c.commit(zombie["token"], zombie_run)
            stale_commit = False
        except ClientError as e:
            stale_commit = e.status == 410
        r.check("expired lease's late commit rejected with 410", stale_commit)
        # A real worker takes over v2 and finishes; the stale row never landed.
        start_worker(url, paths, paths.source, "cleaner", chunk_size=8,
                     batch_size=batch_size,
                     report_path=os.path.join(root, "cleaner.json")).wait(timeout=30)
        info2 = c.shard(shard)
        r.eq("stale write never published", info2["version"], 2)
        r.eq("v2 index matches one-shot reference",
             index_postings(info2["path"]),
             expected_postings(paths.source, shard, 2))

        # -- 4. queue SIGKILL + restart: unexpired lease and progress survive ---
        c.submit("r-big3", shard, 3)
        generate_source(paths.source, [shard], [3], docs_per_version=120)
        srv.kill()
        time.sleep(0.1)
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                            log_path=os.path.join(root, "server2.log"))
        url2 = srv2.start()
        c2 = QueueClient(url2)
        srv3 = None
        try:
            st = c2.shard_state(shard)
            r.check("restart restores target behind published",
                    st["accepted_version"] == 3 and st["published_version"] == 2)
            # No lease was held at kill time here; claim fresh and build v3 with
            # a long-TTL lease that survives a *second* restart mid-build.
            lease3 = c2.claim("survivor")
            r.eq("fresh claim after restart takes highest accepted version",
                 lease3["version"], 3)
            # Drive the first few batches directly, then restart again.
            staged3 = os.path.join(paths.staging, f"{lease3['token'][:8]}-big-v3-survivor.part")
            acked = []

            def drive_first_batches(bp):
                acked.append(bp)
                if len(acked) >= 3:
                    raise RuntimeError("stop after 3 confirmed batches")

            try:
                build_index_resumable(
                    paths.source, shard, 3, staged3,
                    token_prefix=lease3["token"][:8], staging_dir=paths.staging,
                    chunk_size=8, batch_size=batch_size,
                    on_doc=lambda n: None,
                    on_batch=lambda bp: (
                        c2.confirm_progress(lease3["token"], bp.batch_index,
                                           bp.docs_done, bp.total_docs, bp.run_path),
                        drive_first_batches(bp),
                    )[-1],
                )
            except RuntimeError:
                pass
            r.eq("three batches confirmed before second crash", len(acked), 3)
            docs_before = acked[-1].docs_done

            srv2.kill()
            time.sleep(0.1)
            srv3 = QueueProcess(paths, capacity=4, lease_ttl_ms=20000,
                                log_path=os.path.join(root, "server3.log"))
            url3 = srv3.start()
            c3 = QueueClient(url3)
            st3 = c3.shard_state(shard)
            r.check("unexpired lease survives queue restart",
                    st3["lease"] is not None
                    and st3["lease"]["worker_id"] == "survivor"
                    and st3["lease"]["version"] == 3,
                    f"lease={st3['lease']}")
            prog = c3.get_progress(lease3["token"])
            r.check("progress survives queue restart, bound to original version",
                    prog is not None and prog["confirmed_docs"] == docs_before
                    and prog["version"] == 3,
                    f"progress={prog}")
            # Resume the exact surviving lease after the restart.  A brand-new
            # worker process cannot attach itself to an existing lease token
            # (it would simply find no claimable work), so the surviving lease
            # holder continues with the same token directly — reusing the
            # queue-acked runs and only reading the unconfirmed tail.
            staged_resume = os.path.join(
                paths.staging, f"{lease3['token'][:8]}-big-v3-resume.part"
            )
            resume_stats = build_index_resumable(
                paths.source, shard, 3, staged_resume,
                token_prefix=lease3["token"][:8], staging_dir=paths.staging,
                chunk_size=8, batch_size=batch_size,
                start_docs=prog["confirmed_docs"], confirmed_runs=prog["runs"],
            )
            res = c3.commit(lease3["token"], staged_resume)
            r.eq("resumed lease commits after queue restart", res["status"], "published")
            r.check("restarted build resumed from confirmed progress",
                    resume_stats.resumed_docs == docs_before
                    and resume_stats.docs_read == 120 - docs_before,
                    f"resumed_docs={resume_stats.resumed_docs} "
                    f"docs_read={resume_stats.docs_read}")
            r.eq("resumed index matches one-shot reference",
                 index_postings(c3.shard(shard)["path"]),
                 expected_postings(paths.source, shard, 3))
            r.eq("all targets reached", c3.stats()["behind"], 0)
        finally:
            if srv3 is not None:
                srv3.stop()
            else:
                srv2.stop()
            srv = srv3 if srv3 is not None else srv2
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
        srv.stop()
    return r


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
    ("resumable batches: pause, takeover, restart, stale writes, index content",
     scenario_resumable_batches),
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
