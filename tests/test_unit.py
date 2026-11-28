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


class CommitIdempotencyTests(QueueTestBase):
    def _staged(self, lease, name, version=None, chunk=16) -> str:
        version = lease.version if version is None else version
        path = os.path.join(
            self.tmp, "staging", f"{lease.token[:8]}-{lease.shard_id}-{name}.part"
        )
        build_index(self.source, lease.shard_id, version, path, chunk_size=chunk)
        return path

    def test_replay_same_artifact_returns_original_result(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "one")
        first = self.q.commit(lease.token, staged)
        replay = self.q.commit(lease.token, staged)  # staged file now gone
        self.assertEqual(replay, first)
        self.assertEqual(replay["status"], "published")
        info = self.q.get_published("a")
        self.assertEqual(info["size"], os.path.getsize(info["path"]))
        from refresh_queue.store import file_sha256
        self.assertEqual(info["sha256"], file_sha256(info["path"]))

    def test_replay_after_artifact_renamed_is_not_missing(self):
        """A retry that finds its staged file already renamed must replay,
        not fail as ``invalid_artifact``/missing."""
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "one")
        first = self.q.commit(lease.token, staged)
        self.assertFalse(os.path.exists(staged))  # renamed into place
        replay = self.q.commit(lease.token, staged)
        self.assertEqual(replay, first)
        self.assertEqual(replay["status"], "published")

    def test_different_artifact_under_same_token_rejected(self):
        from refresh_queue.errors import Conflict

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        winner = self._staged(lease, "winner", chunk=8)
        loser = self._staged(lease, "loser", chunk=16)
        self.q.commit(lease.token, winner)
        with self.assertRaises(Conflict):
            self.q.commit(lease.token, loser)
        self.assertEqual(self.q.get_published("a")["version"], 1)
        # The winner's file is still downloadable and untouched.
        info = self.q.get_published("a")
        self.assertTrue(os.path.isfile(info["path"]))
        self.assertEqual(
            index_postings(info["path"]),
            expected_postings(self.source, "a", 1),
        )

    def test_same_name_but_changed_bytes_rejected(self):
        from refresh_queue.errors import Conflict

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "x", chunk=8)
        with open(staged, "rb") as f:
            original_bytes = f.read()
        self.q.commit(lease.token, staged)
        # Recreate a same-named file with different bytes (e.g. a rebuild).
        build_index(self.source, "a", 1, staged, chunk_size=16)
        with open(staged, "rb") as f:
            self.assertNotEqual(f.read(), original_bytes)
        with self.assertRaises(Conflict):
            self.q.commit(lease.token, staged)

    def test_replay_survives_restart(self):
        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "one")
        first = self.q.commit(lease.token, staged)
        self.q.store.close()
        q2 = self.make_queue(ttl=20000)
        self.assertEqual(q2.commit(lease.token, staged), first)
        q2.store.close()

    def test_concurrent_commit_under_one_token_has_one_winner(self):
        from refresh_queue.errors import Conflict

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        paths = [
            self._staged(lease, "one", chunk=8),
            self._staged(lease, "two", chunk=16),
        ]
        results: dict[str, object] = {}
        lock = threading.Lock()

        def go(name: str, path: str) -> None:
            try:
                out = self.q.commit(lease.token, path)
            except Exception as e:  # noqa: BLE001
                out = e
            with lock:
                results[name] = out

        ts = [threading.Thread(target=go, args=(n, p)) for n, p in zip(("one", "two"), paths)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        wins = [v for v in results.values() if isinstance(v, dict)]
        losses = [v for v in results.values() if isinstance(v, Conflict)]
        self.assertEqual(len(wins), 1)
        self.assertEqual(len(losses), 1)
        info = self.q.get_published("a")
        self.assertTrue(os.path.isfile(info["path"]))
        from refresh_queue.store import file_sha256
        self.assertEqual(info["sha256"], file_sha256(info["path"]))

    def test_crash_before_rename_recovers_on_retry(self):
        from refresh_queue.store import file_sha256, now_ms

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "w")
        final = os.path.join(self.q.published_dir, f"a-v1-{lease.token[:12]}.idx")
        with self.q.store.write_tx() as conn:
            conn.execute(
                "INSERT INTO commit_attempts(token, shard_id, version, worker_id,"
                " staged_path, final_path, status, created_ms, updated_ms)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (lease.token, "a", 1, "w1", staged, final, "publishing",
                 now_ms(), now_ms()),
            )
        res = self.q.commit(lease.token, staged)
        self.assertEqual(res["status"], "published")
        info = self.q.get_published("a")
        self.assertEqual(info["size"], os.path.getsize(info["path"]))
        self.assertEqual(info["sha256"], file_sha256(info["path"]))

    def test_crash_after_rename_recovers_on_restart(self):
        from refresh_queue.store import file_sha256, now_ms

        self.q.submit("r1", "a", 1)
        lease = self.q.claim("w1")
        staged = self._staged(lease, "w")
        final = os.path.join(self.q.published_dir, f"a-v1-{lease.token[:12]}.idx")
        with self.q.store.write_tx() as conn:
            conn.execute(
                "INSERT INTO commit_attempts(token, shard_id, version, worker_id,"
                " staged_path, final_path, status, created_ms, updated_ms)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (lease.token, "a", 1, "w1", staged, final, "publishing",
                 now_ms(), now_ms()),
            )
        os.replace(staged, final)  # rename happened, settle did not
        self.q.store.close()
        q2 = self.make_queue(ttl=20000)
        info = q2.get_published("a")
        self.assertEqual(info["version"], 1)
        self.assertEqual(info["sha256"], file_sha256(info["path"]))
        self.assertEqual(q2.get_published("a")["size"], os.path.getsize(final))
        q2.store.close()

    def test_expired_pending_attempt_rolls_back_and_allows_takeover(self):
        from refresh_queue.store import now_ms

        q = self.make_queue(ttl=250)
        q.submit("r1", "a", 1)
        lease = q.claim("w1")
        staged = os.path.join(
            self.tmp, "staging", f"{lease.token[:8]}-a-v1-w.part"
        )
        build_index(self.source, "a", 1, staged, chunk_size=16)
        final = os.path.join(self.tmp, "published", f"a-v1-{lease.token[:12]}.idx")
        with q.store.write_tx() as conn:
            conn.execute(
                "INSERT INTO commit_attempts(token, shard_id, version, worker_id,"
                " staged_path, final_path, status, created_ms, updated_ms)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (lease.token, "a", 1, "w1", staged, final, "publishing",
                 now_ms(), now_ms()),
                )
            conn.execute("UPDATE leases SET expires_ms = ?", (now_ms() - 1,))
        q.store.close()
        q2 = self.make_queue(ttl=20000)
        with self.assertRaises(NotFound):
            q2.get_published("a")  # nothing was published
        takeover = q2.claim("w2")
        self.assertIsNotNone(takeover)
        self.assertEqual(takeover.shard_id, "a")
        with self.assertRaises(LeaseLost):
            q2.commit(lease.token, staged)  # late commit rejected
        q2.store.close()


    def test_lease_expiring_during_hash_does_not_publish_after_takeover(self):
        """A slow publisher must not publish once its lease has run out."""
        q = self.make_queue(ttl=300)
        q.submit("r1", "a", 1)
        lease = q.claim("w1")
        staged = os.path.join(
            self.tmp, "staging", f"{lease.token[:8]}-a-v1-w.part"
        )
        build_index(self.source, "a", 1, staged, chunk_size=16)

        original = q._artifact_identity

        def slow_identity(path: str):
            time.sleep(0.4)  # let the lease expire while "hashing"
            return original(path)

        q._artifact_identity = slow_identity  # type: ignore[assignment]
        with self.assertRaises(LeaseLost):
            q.commit(lease.token, staged)
        with self.assertRaises(NotFound):
            q.get_published("a")  # nothing published after the expiry
        takeover = q.claim("w2")  # shard is free for another process
        self.assertIsNotNone(takeover)
        self.assertEqual(takeover.shard_id, "a")
        q.store.close()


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
