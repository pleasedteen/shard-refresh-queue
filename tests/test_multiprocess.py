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


# ======================================================================
# Runner
# ======================================================================
def _types(events: list[dict], attempt_id: str | None = None) -> list[str]:
    if attempt_id is not None:
        events = [e for e in events if e["attempt_id"] == attempt_id]
    return [e["event_type"] for e in events]


def _read_all_timeline(c: QueueClient, shard: str) -> dict:
    """Page through the whole timeline using the resumable seq cursor."""
    after = 0
    all_events: list[dict] = []
    page = None
    for _ in range(100):
        page = c.timeline(shard, after=after, limit=64)
        all_events.extend(page["events"])
        after = page["next_after"]
        if not page["has_more"]:
            break
    assert page is not None
    page["events"] = all_events
    return page


def scenario_timeline_restart_backfill(root: str) -> Report:
    """Stages survive a reporting outage and backfill onto the same attempt;
    the timeline cursor resumes across a queue restart."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a"], [1], docs_per_version=400)
    srv = QueueProcess(paths, capacity=4, lease_ttl_ms=30000)
    url = srv.start()
    c = QueueClient(url)
    procs = []
    try:
        c.submit("r-a", "a", 1)
        rep = os.path.join(root, "w-backfill.json")
        # 400 docs * 12 ms ~= 14 s of build: still running through the ~4 s
        # queue outage, and well inside the 30 s lease, so the same worker
        # survives and commits on the original attempt after restart.  The
        # worker follows the restarted queue's new ephemeral port via the
        # shared ready file (--url-file).
        w = start_worker(url, paths, paths.source, "backfiller", chunk_size=8,
                         report_path=rep, build_delay_ms=12.0,
                         idle_timeout=60.0, drain=False)
        procs.append(w)
        wait_until(lambda: c.stats()["live_leases"] == 1, 10, desc="a leased")
        first_lease = c.shard_state("a")["lease"]
        r.check("worker holds a lease before outage", first_lease is not None)
        attempt_id = c.timeline("a")["attempts"][0]["attempt_id"]

        # Cursor position before the outage.
        pre = c.timeline("a", after=0, limit=4)
        cursor = pre["next_after"]
        r.check("timeline already shows the attempt start",
                "attempt_started" in _types(pre["events"]))

        # Reporting channel goes hard-down (SIGKILL, no graceful close).
        srv.kill()
        time.sleep(1.5)  # worker keeps building, heartbeats and spooling stages
        srv2 = QueueProcess(paths, capacity=4, lease_ttl_ms=30000,
                            log_path=os.path.join(root, "server2.log"))
        url2 = srv2.start()
        c2 = QueueClient(url2)
        r.check("restarted queue is reachable at its new address", bool(url2))
        # The ready file the worker watches now points at the new instance.
        ready_url = json.load(open(paths.ready))["url"]
        r.eq("ready file advertises the restarted URL", ready_url, url2)
        procs_2 = []
        try:
            # The same lease is still valid after restart (20 s ttl).
            st = c2.shard_state("a")
            r.eq("lease survives queue restart",
                 (st["lease"] or {}).get("worker_id"), "backfiller")

            # The old cursor keeps reading subsequent events, none repeated.
            resumed = c2.timeline("a", after=cursor, limit=256)
            r.check("resume returns only newer seqs",
                    all(e["seq"] > cursor for e in resumed["events"]))

            wait_until(lambda: c2.shard_state("a")["published_version"] == 1,
                       25, desc="a published after restart")
            tl = _read_all_timeline(c2, "a")
            events = tl["events"]
            r.check("seqs are gap-free and ordered",
                    [e["seq"] for e in events] == list(range(1, len(events) + 1)),
                    f"seqs={[e['seq'] for e in events]}")

            # Exactly one attempt: the backfilled stages belong to the original.
            r.eq("backfill stays on the original attempt",
                 [a["attempt_id"] for a in tl["attempts"]], [attempt_id])
            r.eq("original attempt reached published terminal state",
                 tl["attempts"][0]["outcome"], "published")

            types = _types(events, attempt_id)
            for stage in ("read_source", "merge", "write_blocks"):
                r.check(f"timeline contains {stage} stages",
                        any(e["event_type"].startswith("stage_")
                            and e["payload"].get("stage") == stage for e in events))
            enter_order = [
                e["payload"].get("stage") for e in events
                if e["event_type"] == "stage_enter"
            ]
            r.check("stage order is read_source -> merge -> write_blocks",
                    enter_order == ["read_source", "merge", "write_blocks"],
                    f"order={enter_order}")
            r.check("queue confirmation closes the attempt",
                    types[-1] == "index_published")

            # Backfilled worker events were recorded after they happened.
            late = [e for e in events
                    if e["source"] == "worker" and e["recorded_ms"] > e["event_ms"]]
            r.check("backfilled stages show recorded_ms > event_ms",
                    len(late) >= 1, f"{len(late)} late events")

            # Cursor resume from a middle position returns a strict tail.
            mid = events[len(events) // 2]["seq"]
            tail = c2.timeline("a", after=mid)
            r.check("cursor tail is strictly after the cursor",
                    all(e["seq"] > mid for e in tail["events"]) and tail["events"])

            repd = json.load(open(rep))
            r.eq("worker attributes its publication to the original attempt",
                 repd["published"][0]["attempt_id"], attempt_id)
            r.check("worker actually sent stage events after recovery",
                    repd["stage_events_sent"] >= 6)
            r.eq("no stage events were dropped", repd["stage_events_dropped"], 0)
        finally:
            srv = srv2
            c = c2
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
        srv.stop()
    return r


def scenario_timeline_takeover_and_terminal(root: str) -> Report:
    """Lease-expiry takeover, build errors, rejected/superseded commits and the
    rule that late stages only fill history and never change a terminal state."""
    r = Report()
    paths = HarnessPaths(root)
    paths.ensure()
    generate_source(paths.source, ["a", "b", "c"], [1, 2, 3], docs_per_version=60)
    srv = QueueProcess(paths, capacity=6, lease_ttl_ms=900)
    url = srv.start()
    c = QueueClient(url)
    procs = []
    try:
        # --- a: slow worker loses its lease; another process takes over ----
        c.submit("r-a", "a", 1)
        rep1 = os.path.join(root, "slow.json")
        slow = start_worker(url, paths, paths.source, "slowpoke", chunk_size=8,
                            report_path=rep1, build_delay_ms=30.0,
                            idle_timeout=30.0, drain=False)
        procs.append(slow)
        wait_until(lambda: c.stats()["live_leases"] == 1, 10, desc="a leased")
        first = c.timeline("a")["attempts"][0]
        # Hard-kill mid-build: its lease ages out and another worker takes over.
        slow.kill()
        slow.wait(timeout=10)
        wait_until(lambda: c.shard_state("a")["lease"] is None, 8,
                   desc="slow lease expiry")
        rep2 = os.path.join(root, "taker.json")
        start_worker(url, paths, paths.source, "taker", chunk_size=32,
                     report_path=rep2).wait(timeout=30)

        tl = _read_all_timeline(c, "a")
        attempts = tl["attempts"]
        r.eq("takeover creates a second attempt", len(attempts), 2)
        r.eq("first attempt is expired", attempts[0]["outcome"], "expired")
        r.eq("takeover attempt is published", attempts[1]["outcome"], "published")
        t1, t2 = (a["attempt_id"] for a in attempts)
        r.check("lease_expired event recorded on the first attempt",
                "lease_expired" in _types(tl["events"], t1))
        r.check("takeover attempt has its own start event",
                "attempt_started" in _types(tl["events"], t2))
        # Per-attempt filter scopes the timeline to one build.
        scoped = c.timeline("a", attempt_id=t2)
        r.check("attempt-scoped timeline only contains that attempt",
                all(e["attempt_id"] == t2 for e in scoped["events"]))
        r.check("published index is the takeover build",
                c.shard("a")["version"] == 1)

        # --- b: an expired lease's late commit is rejected with 410 --------
        c.submit("r-b", "b", 1)
        lease = c.claim("late")
        staged = os.path.join(paths.staging, f"{lease['token'][:8]}-b-v1-late.part")
        build_index(paths.source, "b", 1, staged, chunk_size=16)
        time.sleep(1.2)  # let the lease expire; no other worker claims yet
        r.eq("lease expired but not yet reaped",
             c.shard_state("b")["lease"], None)
        try:
            c.commit(lease["token"], staged)
            rejected = False
        except ClientError as e:
            rejected = e.status == 410
        r.check("late commit rejected with 410", rejected)
        tlb = _read_all_timeline(c, "b")
        b_attempt = tlb["attempts"][0]
        r.check("commit_rejected appears on the timeline",
                "commit_rejected" in _types(tlb["events"], b_attempt["attempt_id"]))
        r.eq("rejected attempt is in rejected terminal state",
             b_attempt["outcome"], "rejected")
        # A late stage report after the rejection fills history only.
        ack = c.report_events(lease["token"], [{
            "event_type": "stage_exit",
            "event_ms": int(time.time() * 1000) - 5000,
            "payload": {"stage": "read_source", "source_docs": 60},
        }])
        r.eq("late report accepted but outcome unchanged",
             (ack["accepted"], ack["outcome"], ack["terminal"]),
             (1, "rejected", True))
        tlb2 = _read_all_timeline(c, "b")
        r.eq("terminal state still rejected after late stage",
             tlb2["attempts"][0]["outcome"], "rejected")
        r.check("late stage appended to history",
                any(e["event_type"] == "stage_exit" for e in tlb2["events"]))
        # The shard's actual state is still governed by the queue, not reports.
        r.eq("rejected attempt never published b",
             c.shard_state("b")["published_version"], -1)
        # Now a fresh worker claims the dead shard.  Its claim reaps the expired
        # lease row; the rejected attempt keeps its rejected outcome (terminal
        # states are immutable) and the new attempt publishes b.
        start_worker(url, paths, paths.source, "taker-b", chunk_size=32).wait(timeout=30)
        r.eq("b eventually published by a fresh attempt", c.shard("b")["version"], 1)
        tlb3 = _read_all_timeline(c, "b")
        first_b, second_b = tlb3["attempts"]
        r.eq("rejected outcome stays terminal after takeover",
             first_b["outcome"], "rejected")
        r.eq("new attempt publishes b", second_b["outcome"], "published")
        r.check("history retains the rejection on the original attempt",
                "commit_rejected" in _types(tlb3["events"], first_b["attempt_id"]))

        # --- c: build failure is distinguishable; superseded commit --------
        c.submit("r-c", "c", 1)
        lc = c.claim("failing")
        # Worker-style build_failed report, then the worker releases the lease.
        c.report_events(lc["token"], [{
            "event_type": "build_failed",
            "event_ms": int(time.time() * 1000),
            "payload": {"error": "ValueError", "message": "boom"},
        }])
        c.release(lc["token"])
        tlc = _read_all_timeline(c, "c")
        r.check("build_failed event is on the timeline",
                "build_failed" in _types(tlc["events"], lc["token"]))
        r.eq("released attempt keeps released outcome despite build_failed",
             tlc["attempts"][0]["outcome"], "released")

        # Invalid reports are refused rather than corrupting the timeline.
        try:
            c.report_events(lc["token"], [{"event_type": "stage_enter",
                                           "payload": {"stage": "nope"}}])
            bad = False
        except ClientError as e:
            bad = e.status == 409
        r.check("unknown stage refused with 409", bad)
        try:
            c.report_events("deadbeef" * 8, [{"event_type": "stage_enter",
                                              "payload": {"stage": "merge"}}])
            missing = False
        except ClientError as e:
            missing = e.status == 404
        r.check("unknown attempt refused with 404", missing)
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
    ("timeline backfill across queue restart, cursor resume", scenario_timeline_restart_backfill),
    ("timeline takeover, build errors, terminal-state immutability", scenario_timeline_takeover_and_terminal),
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
