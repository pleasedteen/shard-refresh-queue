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
from refresh_queue.errors import LeaseLost, NotFound, RequestRejected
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


class BuildProgressTests(QueueTestBase):
    """Queue-acked batch progress, resume and stale-write rejection."""

    def _run_file(self, token: str, batch: int) -> str:
        path = os.path.join(
            self.tmp, "staging", f"{token[:8]}-b{batch:08d}.jsonl"
        )
        with open(path, "w", encoding="utf-8") as f:
            f.write('["term","doc",1]\n')
        return path

    def test_progress_is_confirmed_in_order_and_idempotent(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        p0 = self._run_file(lease.token, 0)
        out = self.q.confirm_progress(lease.token, 0, 10, 30, p0)
        self.assertEqual((out["confirmed_batches"], out["confirmed_docs"]), (1, 10))
        # Replaying the same batch confirmation is idempotent.
        again = self.q.confirm_progress(lease.token, 0, 10, 30, p0)
        self.assertEqual(again["confirmed_docs"], 10)
        # Out-of-order batches are refused.
        p2 = self._run_file(lease.token, 2)
        with self.assertRaises(Exception):
            self.q.confirm_progress(lease.token, 2, 30, 30, p2)
        p1 = self._run_file(lease.token, 1)
        out = self.q.confirm_progress(lease.token, 1, 20, 30, p1)
        self.assertEqual(out["confirmed_batches"], 2)
        # Replaying an *earlier* batch after later ones were acked is still
        # idempotent and must not move the counters in either direction.
        replay = self.q.confirm_progress(lease.token, 0, 10, 30, p0)
        self.assertEqual((replay["confirmed_batches"], replay["confirmed_docs"]), (2, 20))
        # The progress is readable through the lease and via shard state.
        self.assertEqual(self.q.get_progress(lease.token)["confirmed_docs"], 20)
        self.assertEqual(
            self.q.get_shard_state("a")["progress"]["confirmed_batches"], 2
        )

    def test_expired_lease_cannot_advance_progress(self):
        q = self.make_queue(ttl=250)
        q.submit("r1", "a", 1)
        first = q.claim("w1")
        p0 = self._run_file(first.token, 0)
        q.confirm_progress(first.token, 0, 10, 40, p0)
        # The zombie's next batch file exists before the lease expires.
        p1 = self._run_file(first.token, 1)
        time.sleep(0.35)  # lease expires
        with self.assertRaises(LeaseLost):
            q.confirm_progress(first.token, 1, 20, 40, p1)
        # Progress did not move.
        state = q.get_shard_state("a")
        self.assertIsNone(state["lease"])
        self.assertEqual(state["progress"]["confirmed_batches"], 1)
        # A takeover reuses the confirmed batches for the same version.
        second = q.claim("w2")
        self.assertEqual(second.version, 1)
        prog = q.get_progress(second.token)
        self.assertEqual(prog["confirmed_docs"], 10)
        self.assertEqual(os.path.basename(prog["runs"][0]), os.path.basename(p0))
        # The old token still cannot write after the takeover either.
        with self.assertRaises(LeaseLost):
            q.confirm_progress(first.token, 1, 20, 40, p1)
        q.store.close()

    def test_takeover_at_newer_version_discards_old_progress(self):
        self.q.submit("r1", "a", 1)
        v1 = self.q.claim("w1")
        p0 = self._run_file(v1.token, 0)
        self.q.confirm_progress(v1.token, 0, 10, 40, p0)
        self.q.release(v1.token)
        # New target arrives before the build finishes.
        self.q.submit("r2", "a", 2)
        v2 = self.q.claim("w2")
        self.assertEqual(v2.version, 2)
        # The v1 progress must not be visible for the v2 lease or shard state.
        self.assertIsNone(self.q.get_progress(v2.token))
        self.assertIsNone(self.q.get_shard_state("a")["progress"])
        # And its run file is reaped as an orphan.
        self.assertFalse(os.path.exists(p0))

    def test_foreign_run_file_rejected(self):
        from refresh_queue.errors import InvalidArtifact

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        outsider = os.path.join(self.tmp, f"{lease.token[:8]}-b0.jsonl")
        with open(outsider, "w") as f:
            f.write("[]\n")
        with self.assertRaises(InvalidArtifact):
            self.q.confirm_progress(lease.token, 0, 10, 40, outsider)

    def test_resumed_index_equals_one_shot_index(self):
        # End-to-end at the queue level: confirm half the batches with one
        # lease, release, take over with a second lease, and verify the final
        # published index matches the reference postings.
        self.q.submit("r1", "a", 2)
        first = self.q.claim("w1")
        from refresh_queue.index_builder import (
            BatchProgress,
            build_index,
            build_index_resumable,
        )
        staged1 = os.path.join(self.tmp, "staging", f"{first.token[:8]}-a.part")
        acked = []

        def stop_half(bp: BatchProgress) -> None:
            acked.append(bp)
            if len(acked) >= 2:
                raise RuntimeError("simulated crash")

        try:
            build_index_resumable(
                self.source, "a", 2, staged1,
                token_prefix=first.token[:8], staging_dir=os.path.join(self.tmp, "staging"),
                chunk_size=8, batch_size=10, on_batch=lambda bp: (
                    self.q.confirm_progress(
                        first.token, bp.batch_index, bp.docs_done,
                        bp.total_docs, bp.run_path
                    ),
                    stop_half(bp),
                )[-1],
            )
        except RuntimeError:
            pass
        self.q.release(first.token)
        second = self.q.claim("w2")
        prog = self.q.get_progress(second.token)
        self.assertEqual(prog["confirmed_batches"], 2)
        staged2 = os.path.join(self.tmp, "staging", f"{second.token[:8]}-a.part")
        stats = build_index_resumable(
            self.source, "a", 2, staged2,
            token_prefix=second.token[:8], staging_dir=os.path.join(self.tmp, "staging"),
            chunk_size=8, batch_size=10,
            start_docs=prog["confirmed_docs"], confirmed_runs=prog["runs"],
        )
        result = self.q.commit(second.token, staged2)
        self.assertIn(result["status"], ("published", "behind"))
        info = self.q.get_published("a")
        self.assertEqual(
            index_postings(info["path"]), expected_postings(self.source, "a", 2)
        )
        # Committing purges the progress rows and their run files.
        self.assertIsNone(self.q.get_shard_state("a")["progress"])
        self.assertEqual(stats.docs_read, stats.source_docs - prog["confirmed_docs"])

    def test_publish_purges_progress_and_run_files(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        p0 = self._run_file(lease.token, 0)
        self.q.confirm_progress(lease.token, 0, 10, 40, p0)
        self.assertTrue(os.path.exists(p0))
        self.build_and_commit(self.q, lease)
        self.assertFalse(os.path.exists(p0))
        self.assertIsNone(self.q.get_shard_state("a")["progress"])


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


if __name__ == "__main__":
    unittest.main(verbosity=2)


class MergeAggregationTests(unittest.TestCase):
    """The run merge must fold identical keys across any number of runs."""

    def test_duplicate_keys_across_three_runs_are_summed(self):
        import json as _json
        from refresh_queue.index_builder import _merge_aggregate, _write_run

        tmpd = tempfile.mkdtemp(prefix="rq-merge-")
        paths = []
        # The same (term, doc) appears in three separate sorted runs, and each
        # run also contributes distinct keys.  A naive "compare with previous"
        # merge loses the third occurrence instead of summing all frequencies.
        for i, freq in enumerate((1, 2, 3), start=1):
            p = os.path.join(tmpd, f"run{i}.jsonl")
            _write_run(p, [("alpha", "d1", freq), ("beta", f"d{i}", 1)])
            paths.append(p)
        merged = list(_merge_aggregate(paths))
        alpha = [p for p in merged if p[0] == "alpha"]
        self.assertEqual(alpha, [("alpha", "d1", 6)])
        keys = [(t, d) for t, d, _ in merged]
        self.assertEqual(len(keys), len(set(keys)))
