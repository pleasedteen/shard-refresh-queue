"""Fast single-process tests of the queue semantics (no HTTP, no subprocesses)."""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fixtures.harness import expected_postings, generate_source, index_postings
from refresh_queue.core import RefreshQueue
from refresh_queue.errors import (
    Conflict,
    LeaseLost,
    NotFound,
    RequestRejected,
)
from refresh_queue.index_builder import build_index


class QueueTestBase(unittest.TestCase):
    capacity = 4
    lease_ttl_ms = 400

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="rq-test-")
        self.source = os.path.join(self.tmp, "source")
        generate_source(self.source, ["a", "b", "c", "d", "e"], [0, 1, 2], docs_per_version=12)
        self.q = self.make_queue()

    def tearDown(self) -> None:
        self.q.store.close()

    def make_queue(self, capacity=None, ttl=None) -> RefreshQueue:
        return RefreshQueue(
            os.path.join(self.tmp, "state.db"),
            os.path.join(self.tmp, "published"),
            os.path.join(self.tmp, "staging"),
            max_live_shards=capacity or self.capacity,
            lease_ttl_ms=ttl or self.lease_ttl_ms,
        )

    def build_and_commit(self, q: RefreshQueue, lease, version=None) -> dict:
        version = lease.version if version is None else version
        staged = os.path.join(self.tmp, "staging", f"{lease.token[:8]}-{lease.shard_id}.part")
        build_index(self.source, lease.shard_id, version, staged, chunk_size=16)
        return q.commit(lease.token, staged)


class AdmissionTests(QueueTestBase):
    def test_duplicate_request_is_idempotent(self):
        r1 = self.q.submit("r1", "a", 1)
        r2 = self.q.submit("r1", "a", 1)
        self.assertEqual(r1.status, "accepted")
        self.assertEqual(r2.status, "accepted")
        self.assertEqual(self.q.stats()["requests"], 1)
        self.assertEqual(self.q.stats()["behind"], 1)

    def test_request_covered_by_published_version_is_satisfied(self):
        lease = self.q.submit("r1", "a", 1) and self.q.claim("w1")
        self.build_and_commit(self.q, lease)
        r = self.q.submit("r2", "a", 1)
        self.assertEqual(r.status, "satisfied")
        self.assertEqual(r.satisfied_by, 1)
        self.assertIsNone(self.q.claim("w2"))

    def test_replayed_request_becomes_satisfied_once_published(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.build_and_commit(self.q, lease)
        replay = self.q.submit("r1", "a", 1)
        self.assertEqual(replay.status, "satisfied")
        self.assertEqual(replay.satisfied_by, 1)

    def test_capacity_counts_claimed_shards(self):
        q = self.make_queue(capacity=2)
        q.submit("r1", "a", 1)
        q.submit("r2", "b", 1)
        q.claim("w1")
        with self.assertRaises(RequestRejected):
            q.submit("r3", "c", 1)
        # Raising an existing target needs no new slot.
        r = q.submit("r4", "b", 2)
        self.assertEqual(r.status, "accepted")
        self.assertEqual(r.accepted_version, 2)
        q.store.close()

    def test_capacity_releases_after_publish(self):
        q = self.make_queue(capacity=1)
        q.submit("r1", "a", 1)
        with self.assertRaises(RequestRejected):
            q.submit("r2", "b", 1)
        lease = q.claim("w1")
        self.build_and_commit(q, lease)
        q.submit("r2", "b", 1)
        self.assertEqual(q.stats()["behind"], 1)
        q.store.close()

    def test_at_target_shard_needs_slot_when_target_rises(self):
        q = self.make_queue(capacity=1)
        q.submit("r1", "a", 1)
        lease = q.claim("w1")
        self.build_and_commit(q, lease)
        q.submit("r2", "b", 1)  # at-target shard "a" no longer occupies slot
        with self.assertRaises(RequestRejected):
            q.submit("r3", "a", 2)
        q.store.close()


class LeaseTests(QueueTestBase):
    def test_claim_exclusive_and_version_pinned(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.assertEqual(lease.version, 1)
        self.assertIsNone(self.q.claim("w2"))
        self.q.submit("r2", "a", 2)
        # Version is pinned at claim time.
        self.assertEqual(self.q.renew(lease.token).version, 1)

    def test_new_version_mid_build_still_publishes_and_stays_behind(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.q.submit("r2", "a", 2)  # arrives during the build
        result = self.build_and_commit(self.q, lease)
        self.assertEqual(result["status"], "behind")
        self.assertEqual(result["published_version"], 1)
        state = self.q.get_shard_state("a")
        self.assertTrue(state["behind"])
        nxt = self.q.claim("w2")
        self.assertEqual(nxt.version, 2)
        result = self.build_and_commit(self.q, nxt)
        self.assertEqual(result["status"], "published")
        self.assertFalse(self.q.get_shard_state("a")["behind"])

    def test_expired_commit_is_rejected_and_taken_over(self):
        q = self.make_queue(ttl=250)
        q.submit("r1", "a", 1)
        first = q.claim("w1")
        staged = os.path.join(self.tmp, "staging", f"{first.token[:8]}-a.part")
        build_index(self.source, "a", 1, staged, chunk_size=16)
        time.sleep(0.4)  # let the lease expire
        with self.assertRaises(LeaseLost):
            q.commit(first.token, staged)
        second = q.claim("w2")
        self.assertIsNotNone(second)
        self.assertNotEqual(second.token, first.token)
        with self.assertRaises(LeaseLost):
            q.commit(first.token, staged)  # late worker still rejected
        res = self.build_and_commit(q, second)
        self.assertEqual(res["status"], "published")
        q.store.close()

    def test_renew_expired_lease_fails(self):
        q = self.make_queue(ttl=250)
        q.submit("r1", "a", 1)
        lease = q.claim("w1")
        time.sleep(0.35)
        with self.assertRaises(LeaseLost):
            q.renew(lease.token)
        q.store.close()

    def test_release_frees_shard(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.q.release(lease.token)
        self.assertEqual(self.q.claim("w2").shard_id, "a")

    def test_only_one_live_lease_under_concurrent_claims(self):
        for i in range(3):
            self.q.submit(f"r{i}", f"s{i}", 1)
        tokens: list[str] = []
        lock = threading.Lock()

        def worker(wid: str) -> None:
            for _ in range(15):
                lease = self.q.claim(wid)
                if lease:
                    with lock:
                        tokens.append(lease.token)

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(tokens), 3)
        self.assertEqual(len(set(tokens)), 3)
        # Exactly one lease per shard remains.
        with self.q.store.read_tx() as conn:
            rows = conn.execute("SELECT shard_id, COUNT(*) c FROM leases GROUP BY shard_id").fetchall()
        self.assertTrue(all(r["c"] == 1 for r in rows))


class PublicationTests(QueueTestBase):
    def test_published_index_matches_reference(self):
        lease = self.q.submit("r1", "a", 2) and self.q.claim("w1")
        self.build_and_commit(self.q, lease)
        info = self.q.get_published("a")
        self.assertEqual(info["version"], 2)
        self.assertEqual(
            index_postings(info["path"]), expected_postings(self.source, "a", 2)
        )

    def test_query_returns_current_published_version(self):
        lease = self.q.submit("r1", "a", 1) and self.q.claim("w1")
        self.build_and_commit(self.q, lease)
        self.q.submit("r2", "a", 2)
        # Not yet rebuilt -> still serves v1 in full.
        self.assertEqual(self.q.get_published("a")["version"], 1)
        lease2 = self.q.claim("w2")
        self.build_and_commit(self.q, lease2)
        self.assertEqual(self.q.get_published("a")["version"], 2)

    def test_query_unknown_shard(self):
        with self.assertRaises(NotFound):
            self.q.get_published("nope")

    def test_commit_rejects_foreign_staged_file(self):
        from refresh_queue.errors import InvalidArtifact

        self.q.submit("r1", "a", 1)
        self.q.submit("r2", "b", 1)
        la = self.q.claim("w1")
        lb = self.q.claim("w2")
        staged_b = os.path.join(self.tmp, "staging", f"{lb.token[:8]}-b.part")
        build_index(self.source, "b", 1, staged_b, chunk_size=16)
        with self.assertRaises(InvalidArtifact):
            self.q.commit(la.token, staged_b)  # b's artifact under a's lease
        outsider = os.path.join(self.tmp, f"{la.token[:8]}-a.part")
        build_index(self.source, "a", 1, outsider, chunk_size=16)
        with self.assertRaises(InvalidArtifact):
            self.q.commit(la.token, outsider)  # outside staging dir

    def test_older_commit_cannot_overwrite_newer(self):
        # Two leases can never coexist, but a stale commit must still not
        # regress a shard. Simulate by committing v1 while a newer one exists.
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = os.path.join(self.tmp, "staging", f"{lease.token[:8]}-a.part")
        build_index(self.source, "a", 1, staged, chunk_size=16)
        self.q.submit("r2", "a", 3)
        # Simulate a racing publication of v3 (as if another queue process
        # had committed v3 first).
        with self.q.store.write_tx() as conn:
            conn.execute(
                "UPDATE shards SET published_version = 3, published_path = '/x' WHERE shard_id='a'"
            )
        res = self.q.commit(lease.token, staged)
        self.assertEqual(res["status"], "superseded")
        self.assertEqual(self.q.get_shard_state("a")["published_version"], 3)

    def test_build_buffer_bounded_by_chunk(self):
        src = self.source
        stats = build_index(src, "a", 2, os.path.join(self.tmp, "big.idx"), chunk_size=7)
        self.assertLessEqual(stats.max_buffer_postings, 7)
        self.assertGreater(stats.runs, 1)


class PersistenceTests(QueueTestBase):
    def test_restart_recovers_targets_publications_and_leases(self):
        q = self.make_queue(ttl=5000)
        q.submit("r1", "a", 1)
        lease_a = q.claim("w1")
        res = self.build_and_commit(q, lease_a)
        self.assertEqual(res["status"], "published")
        q.submit("r2", "b", 2)
        lease_b = q.claim("w2")  # live lease at crash time
        q.submit("r3", "c", 1)
        q.store.close()

        # Restart against the same database.
        q2 = self.make_queue(ttl=5000)
        self.assertEqual(q2.get_published("a")["version"], 1)
        self.assertEqual(q2.get_shard_state("b")["accepted_version"], 2)
        # The live lease survives; nobody else can claim b.
        claimed = []
        while (lease := q2.claim("w3")) is not None:
            claimed.append(lease.shard_id)
        self.assertNotIn("b", claimed)
        # b's lease can still be renewed after the restart, then committed.
        self.assertEqual(q2.renew(lease_b.token).version, 2)
        staged = os.path.join(self.tmp, "staging", f"{lease_b.token[:8]}-b.part")
        build_index(self.source, "b", 2, staged, chunk_size=16)
        self.assertEqual(q2.commit(lease_b.token, staged)["status"], "published")
        # c is still owed a rebuild.
        self.assertEqual([s["shard_id"] for s in q2.pending_shards()], ["c"])
        q2.store.close()

    def test_expired_lease_not_resumed_after_restart(self):
        q = self.make_queue(ttl=200)
        q.submit("r1", "a", 1)
        q.claim("w1")
        q.store.close()
        time.sleep(0.3)
        q2 = self.make_queue(ttl=200)
        lease = q2.claim("w2")
        self.assertIsNotNone(lease)
        q2.store.close()


class TimelineTests(QueueTestBase):
    def _attempt_id(self, q: RefreshQueue, shard: str = "a") -> str:
        return q.timeline(shard)["attempts"][0]["attempt_id"]

    def test_claim_opens_attempt_and_publish_closes_it(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        tl = self.q.timeline("a")
        self.assertEqual([a["outcome"] for a in tl["attempts"]], ["running"])
        self.assertEqual(tl["events"][0]["event_type"], "attempt_started")
        self.assertEqual(tl["events"][0]["source"], "queue")
        self.build_and_commit(self.q, lease)
        tl2 = self.q.timeline("a")
        self.assertEqual(tl2["attempts"][0]["outcome"], "published")
        self.assertTrue(tl2["attempts"][0]["terminal"])
        self.assertEqual(tl2["events"][-1]["event_type"], "index_published")

    def test_worker_events_append_and_resume_from_cursor(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        aid = lease.token
        for stage in ("read_source", "merge", "write_blocks"):
            self.q.record_worker_events(aid, [{
                "event_type": "stage_enter",
                "event_ms": 1000,
                "payload": {"stage": stage},
            }])
        page = self.q.timeline("a", after=0, limit=2)
        self.assertTrue(page["has_more"])
        self.assertEqual(len(page["events"]), 2)
        cursor = page["next_after"]
        rest = self.q.timeline("a", after=cursor, limit=64)
        self.assertTrue(all(e["seq"] > cursor for e in rest["events"]))
        full = self.q.timeline("a", limit=64)
        self.assertEqual(
            [e["seq"] for e in full["events"]],
            list(range(1, len(full["events"]) + 1)),
        )
        # Attempt-scoped query.
        scoped = self.q.timeline("a", attempt_id=aid)
        self.assertTrue(all(e["attempt_id"] == aid for e in scoped["events"]))

    def test_late_worker_events_never_change_terminal_state(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.build_and_commit(self.q, lease)
        self.assertEqual(self.q.timeline("a")["attempts"][0]["outcome"], "published")
        ack = self.q.record_worker_events(lease.token, [{
            "event_type": "stage_exit",
            "event_ms": 1,  # deliberately ancient timestamp
            "payload": {"stage": "merge", "runs": 3},
        }])
        self.assertTrue(ack["terminal"])
        self.assertEqual(ack["outcome"], "published")
        tl = self.q.timeline("a")
        self.assertEqual(tl["attempts"][0]["outcome"], "published")
        late = [e for e in tl["events"] if e["event_type"] == "stage_exit"]
        self.assertEqual(len(late), 1)
        self.assertEqual(late[0]["event_ms"], 1)
        self.assertGreaterEqual(late[0]["recorded_ms"], late[0]["event_ms"])

    def test_invalid_worker_events_are_refused(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        with self.assertRaises(Conflict):
            self.q.record_worker_events(lease.token, [
                {"event_type": "stage_enter", "payload": {"stage": "bogus"}}
            ])
        with self.assertRaises(Conflict):
            self.q.record_worker_events(lease.token, [
                {"event_type": "not_a_real_event", "payload": {}}
            ])
        with self.assertRaises(NotFound):
            self.q.record_worker_events("deadbeef" * 8, [
                {"event_type": "stage_enter", "payload": {"stage": "merge"}}
            ])
        # Refused batches append nothing.
        types_ = [e["event_type"] for e in self.q.timeline("a")["events"]]
        self.assertNotIn("not_a_real_event", types_)

    def test_expired_commit_records_rejection_then_takeover_publishes(self):
        q = self.make_queue(ttl=250)
        q.submit("r1", "a", 1)
        first = q.claim("w1")
        staged = os.path.join(self.tmp, "staging", f"{first.token[:8]}-a.part")
        build_index(self.source, "a", 1, staged, chunk_size=16)
        time.sleep(0.4)
        with self.assertRaises(LeaseLost):
            q.commit(first.token, staged)
        tl = q.timeline("a")
        self.assertEqual(tl["attempts"][0]["outcome"], "rejected")
        self.assertIn("commit_rejected", [e["event_type"] for e in tl["events"]])
        # A late stage still appends but cannot resurrect the attempt.
        q.record_worker_events(first.token, [{
            "event_type": "stage_enter", "payload": {"stage": "read_source"}
        }])
        self.assertEqual(q.timeline("a")["attempts"][0]["outcome"], "rejected")
        second = q.claim("w2")
        self.assertNotEqual(second.token, first.token)
        res = self.build_and_commit(q, second)
        self.assertEqual(res["status"], "published")
        tl2 = q.timeline("a")
        # The rejected attempt is immutable; the takeover is a fresh attempt.
        self.assertEqual(
            [a["outcome"] for a in tl2["attempts"]], ["rejected", "published"]
        )
        self.assertEqual(
            [e["event_type"] for e in tl2["events"]].count("attempt_started"), 2
        )
        q.store.close()

    def test_release_marks_attempt_released(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        self.q.release(lease.token)
        tl = self.q.timeline("a")
        self.assertEqual(tl["attempts"][0]["outcome"], "released")
        self.assertIn("lease_released", [e["event_type"] for e in tl["events"]])


class StageReporterTests(unittest.TestCase):
    """The reporting thread must be fully decoupled from the build/heartbeat."""

    def test_stuck_reporter_never_blocks_producers(self):
        import queue as queue_mod
        from refresh_queue.worker import MAX_PENDING_EVENTS, WorkerReport, _StageReporter

        class _HangingClient:
            def __init__(self):
                self.calls = 0

            def report_events(self, attempt_id, events):
                self.calls += 1
                raise ConnectionRefusedError("simulated dead queue")

        stats = WorkerReport(worker_id="t")
        rep = _StageReporter("http://127.0.0.1:1", stats)
        rep._client = _HangingClient()  # type: ignore[assignment]
        rep.start()
        try:
            # Far more events than the spool can hold: every producer call must
            # still return promptly instead of blocking the build thread.
            t0 = time.monotonic()
            for i in range(MAX_PENDING_EVENTS * 3):
                rep.report("att", {"event_type": "stage_enter",
                                   "event_ms": i, "payload": {"stage": "merge"}})
            self.assertLess(time.monotonic() - t0, 2.0)
            # Overflow was counted, never raised into the build.
            self.assertGreater(stats.stage_events_dropped, 0)
            self.assertEqual(stats.stage_events_sent, 0)
        finally:
            # close() must also return in bounded time despite a dead channel.
            t0 = time.monotonic()
            rep.close()
            self.assertLess(time.monotonic() - t0, 7.0)

    def test_reporter_batches_valid_events_through_client(self):
        from refresh_queue.worker import WorkerReport, _StageReporter

        seen: list[tuple[str, list]] = []

        class _OkClient:
            def report_events(self, attempt_id, events):
                seen.append((attempt_id, list(events)))
                return {"accepted": len(events)}

        stats = WorkerReport(worker_id="t")
        rep = _StageReporter("http://127.0.0.1:1", stats)
        rep._client = _OkClient()  # type: ignore[assignment]
        rep.start()
        try:
            for i in range(5):
                rep.report("att", {"event_type": "stage_exit",
                                   "event_ms": i, "payload": {"stage": "merge"}})
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and stats.stage_events_sent < 5:
                time.sleep(0.02)
            self.assertEqual(stats.stage_events_sent, 5)
            self.assertEqual(stats.stage_events_dropped, 0)
            self.assertEqual(sum(len(b) for _, b in seen), 5)
        finally:
            rep.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
