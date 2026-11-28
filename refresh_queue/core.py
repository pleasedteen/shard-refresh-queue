"""Queue core: admission, leases, commits and publication.

All public methods are synchronous and safe to call from multiple threads
(each thread owns its SQLite connection) and from multiple processes (SQLite
``BEGIN IMMEDIATE`` serialises writers; WAL lets readers proceed).
"""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
from dataclasses import dataclass
from typing import Any

from .errors import (
    Conflict,
    InvalidArtifact,
    LeaseLost,
    NotFound,
    RequestRejected,
)
from .store import Store, atomic_publish, fsync_file, now_ms


@dataclass(frozen=True)
class LeaseInfo:
    token: str
    shard_id: str
    version: int
    worker_id: str
    expires_ms: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "shard_id": self.shard_id,
            "version": self.version,
            "worker_id": self.worker_id,
            "expires_ms": self.expires_ms,
        }


@dataclass(frozen=True)
class RequestResult:
    request_id: str
    shard_id: str
    version: int
    status: str            # "satisfied" | "accepted"
    satisfied_by: int | None
    accepted_version: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "shard_id": self.shard_id,
            "version": self.version,
            "status": self.status,
            "satisfied_by": self.satisfied_by,
            "accepted_version": self.accepted_version,
        }


class RefreshQueue:
    def __init__(
        self,
        db_path: str,
        published_dir: str,
        staging_dir: str,
        max_live_shards: int = 4,
        lease_ttl_ms: int = 5_000,
    ):
        self.store = Store(db_path)
        self.published_dir = os.path.abspath(published_dir)
        self.staging_dir = os.path.abspath(staging_dir)
        os.makedirs(self.published_dir, exist_ok=True)
        os.makedirs(self.staging_dir, exist_ok=True)
        self.max_live_shards = max(1, int(max_live_shards))
        self.lease_ttl_ms = max(200, int(lease_ttl_ms))
        self._clean_staging()

    def _clean_staging(self) -> None:
        """Remove staging files that no live build can still use.

        A file survives the sweep when either:

        * it is prefixed with the token of a still-valid lease (a worker may be
          mid-batch or mid-merge across a queue restart), or
        * it is referenced by a queue-acked ``build_progress`` row (confirmed
          batches that a same-version takeover is allowed to reuse).

        Everything else is an orphan from a dead attempt and is safe to delete.
        """
        with self.store.read_tx() as conn:
            at = now_ms()
            live = {
                r["token"][:8]
                for r in conn.execute(
                    "SELECT token FROM leases WHERE expires_ms > ?", (at,)
                )
            }
            kept: set[str] = set()
            for r in conn.execute("SELECT runs FROM build_progress"):
                try:
                    for p in json.loads(r["runs"]):
                        kept.add(os.path.basename(p))
                except (ValueError, TypeError):
                    continue
        for name in os.listdir(self.staging_dir):
            path = os.path.join(self.staging_dir, name)
            if not os.path.isfile(path):
                continue
            if not (name.endswith(".part") or name.endswith(".jsonl")):
                continue
            if name in kept:
                continue
            prefix = name.split("-", 1)[0]
            if prefix in live:
                continue
            try:
                os.unlink(path)
            except OSError:
                pass

    def _purge_progress(
        self, conn: sqlite3.Connection, shard_id: str, max_version: int | None = None
    ) -> list[str]:
        """Delete progress rows for a shard and return their run file paths.

        When ``max_version`` is given, only rows pinned to *older* versions are
        removed (a worker taking over at a newer version must not reuse old
        source data); otherwise every progress row for the shard is purged.
        """
        if max_version is None:
            rows = conn.execute(
                "SELECT runs FROM build_progress WHERE shard_id = ?", (shard_id,)
            ).fetchall()
            conn.execute("DELETE FROM build_progress WHERE shard_id = ?", (shard_id,))
        else:
            rows = conn.execute(
                "SELECT runs FROM build_progress"
                " WHERE shard_id = ? AND version < ?",
                (shard_id, max_version),
            ).fetchall()
            conn.execute(
                "DELETE FROM build_progress WHERE shard_id = ? AND version < ?",
                (shard_id, max_version),
            )
        paths: list[str] = []
        for r in rows:
            try:
                paths.extend(json.loads(r["runs"]))
            except (ValueError, TypeError):
                continue
        return paths

    @staticmethod
    def _unlink_outsiders(paths: list[str], staging_dir: str) -> None:
        for p in paths:
            p = os.path.abspath(p)
            if os.path.dirname(p) != staging_dir or not os.path.basename(p).endswith(".jsonl"):
                continue
            try:
                os.unlink(p)
            except OSError:
                pass

    # ------------------------------------------------------------------
    # Internal helpers (run inside a write transaction unless noted)
    # ------------------------------------------------------------------
    def _get_shard(self, conn: sqlite3.Connection, shard_id: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM shards WHERE shard_id = ?", (shard_id,)
        ).fetchone()

    def _behind_count(self, conn: sqlite3.Connection) -> int:
        """Number of shards that have not yet reached their accepted target.

        Claimed shards are behind by construction (a lease only exists for a
        shard with ``published < accepted``), so they are counted here as well.
        """
        return conn.execute(
            "SELECT COUNT(*) FROM shards WHERE published_version < accepted_version"
        ).fetchone()[0]

    def _check_capacity(self, conn: sqlite3.Connection, at_ms: int, extra: int = 0) -> None:
        if self._behind_count(conn) + extra > self.max_live_shards:
            raise RequestRejected(
                "queue is at capacity; retry later",
                retry_after_ms=200,
                capacity=self.max_live_shards,
            )

    def _live_lease_count(self, conn: sqlite3.Connection, at_ms: int) -> int:
        return conn.execute(
            "SELECT COUNT(*) FROM leases WHERE expires_ms > ?", (at_ms,)
        ).fetchone()[0]

    # ------------------------------------------------------------------
    # Submit / request admission
    # ------------------------------------------------------------------
    def submit(self, request_id: str, shard_id: str, version: int) -> RequestResult:
        """Accept a refresh request.

        * Replayed request ids are idempotent and echo their original answer.
        * A request already covered by the published version is *satisfied*
          and never consumes a slot or creates a lease.
        * A request that raises the target of an already-tracked shard is
          always allowed (no new slot needed).
        * A request for a brand-new shard is refused when the queue is at
          capacity, so it can be retried later.
        """
        if not request_id:
            raise Conflict("request_id is required")
        if version < 0:
            raise Conflict("version must be >= 0")

        with self.store.write_tx() as conn:
            at = now_ms()
            prior = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if prior is not None:
                row = self._get_shard(conn, prior["shard_id"])
                satisfied_by = prior["satisfied_by"]
                if satisfied_by is None and row is not None and row["published_version"] >= prior["version"]:
                    satisfied_by = row["published_version"]
                return RequestResult(
                    request_id=request_id,
                    shard_id=prior["shard_id"],
                    version=prior["version"],
                    status="satisfied" if satisfied_by is not None else "accepted",
                    satisfied_by=satisfied_by,
                    accepted_version=row["accepted_version"] if row else -1,
                )

            shard = self._get_shard(conn, shard_id)

            # Already published at or beyond this version -> satisfied.
            if shard is not None and shard["published_version"] >= version:
                conn.execute(
                    "INSERT INTO requests(request_id, shard_id, version, satisfied_by, created_ms)"
                    " VALUES (?,?,?,?,?)",
                    (request_id, shard_id, version, shard["published_version"], at),
                )
                return RequestResult(
                    request_id=request_id,
                    shard_id=shard_id,
                    version=version,
                    status="satisfied",
                    satisfied_by=shard["published_version"],
                    accepted_version=shard["accepted_version"],
                )

            # A shard currently occupies a slot iff it still has work pending
            # (accepted > published).  "Claimed" shards are behind too, so the
            # same predicate covers them.
            occupies = (
                shard is not None
                and shard["published_version"] < shard["accepted_version"]
            )

            if shard is not None:
                new_target = max(shard["accepted_version"], version)
                if new_target > shard["accepted_version"] and not occupies:
                    # Raising an at-target shard puts it back in the queue, so
                    # it needs a fresh slot.  Check against the bound with this
                    # shard already re-counted once it is behind.
                    self._check_capacity(conn, at, extra=1)
                conn.execute(
                    "UPDATE shards SET accepted_version = ?, updated_ms = ? WHERE shard_id = ?",
                    (new_target, at, shard_id),
                )
            else:
                # A brand-new shard adds one more unmet target.
                self._check_capacity(conn, at, extra=1)
                conn.execute(
                    "INSERT INTO shards(shard_id, accepted_version, published_version, updated_ms)"
                    " VALUES (?,?,?,?)",
                    (shard_id, version, -1, at),
                )

            row = self._get_shard(conn, shard_id)
            conn.execute(
                "INSERT INTO requests(request_id, shard_id, version, satisfied_by, created_ms)"
                " VALUES (?,?,?,NULL,?)",
                (request_id, shard_id, version, at),
            )
            return RequestResult(
                request_id=request_id,
                shard_id=shard_id,
                version=version,
                status="accepted",
                satisfied_by=None,
                accepted_version=row["accepted_version"],
            )

    # ------------------------------------------------------------------
    # Leases
    # ------------------------------------------------------------------
    def claim(self, worker_id: str) -> LeaseInfo | None:
        """Claim one shard that is behind target and has no valid lease.

        The returned lease pins the highest *accepted* version.  Any progress
        confirmed for older versions was built from different source data and is
        purged here; progress for the pinned version is kept and returned via
        :meth:`get_progress` so a same-version takeover reuses every confirmed
        batch and re-reads at most the single unconfirmed one.
        """
        picked: LeaseInfo | None = None
        with self.store.write_tx() as conn:
            at = now_ms()
            # Drop expired leases so their shards become claimable again, and
            # reap the staging files of the dead attempts (an expired lease can
            # never be committed, so its artifact is unreachable).
            expired = [
                r["token"]
                for r in conn.execute(
                    "SELECT token FROM leases WHERE expires_ms <= ?", (at,)
                )
            ]
            conn.execute("DELETE FROM leases WHERE expires_ms <= ?", (at,))
            rows = conn.execute(
                """
                SELECT s.shard_id, s.accepted_version
                  FROM shards s
                  LEFT JOIN leases l ON l.shard_id = s.shard_id
                 WHERE s.published_version < s.accepted_version
                   AND l.shard_id IS NULL
                 ORDER BY s.updated_ms ASC, s.shard_id ASC
                 LIMIT 1
                """
            ).fetchone()
            if rows is not None:
                token = secrets.token_hex(16)
                expires = at + self.lease_ttl_ms
                conn.execute(
                    "INSERT INTO leases(shard_id, token, version, worker_id, expires_ms, created_ms)"
                    " VALUES (?,?,?,?,?,?)",
                    (rows["shard_id"], token, rows["accepted_version"], worker_id, expires, at),
                )
                # A newer lease must never resume progress built from older
                # source data; drop those rows (and their run files) now.
                stale_runs = self._purge_progress(
                    conn, rows["shard_id"], max_version=rows["accepted_version"]
                )
                picked = LeaseInfo(
                    token=token,
                    shard_id=rows["shard_id"],
                    version=rows["accepted_version"],
                    worker_id=worker_id,
                    expires_ms=expires,
                )
        # Filesystem work stays outside the write lock.
        for tok in expired:
            self._discard_staging(tok)
        if picked is not None:
            self._unlink_outsiders(stale_runs, self.staging_dir)
        return picked

    # ------------------------------------------------------------------
    # Queue-acked batch progress
    # ------------------------------------------------------------------
    def _load_progress_row(
        self, conn: sqlite3.Connection, shard_id: str, version: int
    ) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM build_progress WHERE shard_id = ? AND version = ?",
            (shard_id, version),
        ).fetchone()

    @staticmethod
    def _progress_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "shard_id": row["shard_id"],
            "version": row["version"],
            "confirmed_batches": row["confirmed_batches"],
            "confirmed_docs": row["confirmed_docs"],
            "total_docs": row["total_docs"],
            "runs": json.loads(row["runs"]),
            "last_token": row["last_token"],
            "updated_ms": row["updated_ms"],
        }

    def get_progress(self, token: str) -> dict[str, Any] | None:
        """Return acked progress for the lease's pinned (shard, version).

        Only a live lease may read its resume point.  The lease row — not the
        progress row — binds the version, so after a queue restart an unexpired
        lease still resumes exactly the version it originally pinned.
        """
        with self.store.read_tx() as conn:
            at = now_ms()
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ? AND expires_ms > ?",
                (token, at),
            ).fetchone()
            if lease is None:
                raise LeaseLost("lease expired or was taken over", shard_id=None)
            row = self._load_progress_row(conn, lease["shard_id"], lease["version"])
            return None if row is None else self._progress_dict(row)

    def confirm_progress(
        self,
        token: str,
        batch_index: int,
        docs_done: int,
        total_docs: int,
        run_path: str,
    ) -> dict[str, Any]:
        """Durably confirm one finished source-record batch.

        The write is accepted only while the lease still exists, unexpired, and
        pinned to the same version.  Therefore a late write from an expired or
        taken-over lease fails with ``LeaseLost`` *before* any state changes and
        can neither advance confirmed progress nor ever publish an index.

        Confirmation is idempotent per batch: re-sending the same batch index
        (e.g. after an HTTP retry) only validates the stored state instead of
        double-counting it.
        """
        run_path = os.path.abspath(run_path)
        if os.path.dirname(run_path) != self.staging_dir:
            raise InvalidArtifact("batch run must live in the staging directory")
        name = os.path.basename(run_path)
        if not name.startswith(token[:8] + "-") or not name.endswith(".jsonl"):
            raise InvalidArtifact("batch run does not belong to this lease")
        if batch_index < 0 or docs_done < 0 or total_docs < 0 or docs_done > total_docs:
            raise Conflict("inconsistent batch counters")

        with self.store.write_tx() as conn:
            at = now_ms()
            # Lease validity is established *before* touching the artifact so a
            # late write always reports the real reason (lease gone), even when
            # its staging file has already been reaped.
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ? AND expires_ms > ?",
                (token, at),
            ).fetchone()
            if lease is None:
                raise LeaseLost("lease expired before progress was confirmed")
            if not os.path.isfile(run_path):
                raise InvalidArtifact("batch run is missing")
            fsync_file(run_path)
            shard_id = lease["shard_id"]
            version = lease["version"]
            row = self._load_progress_row(conn, shard_id, version)

            if row is None:
                if batch_index != 0:
                    raise Conflict("first confirmation must start at batch 0")
                runs = [run_path]
                batch_docs = [docs_done]
                conn.execute(
                    "INSERT INTO build_progress(shard_id, version, confirmed_batches,"
                    " confirmed_docs, total_docs, runs, batch_docs, last_token, updated_ms)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    (shard_id, version, 1, docs_done, total_docs,
                     json.dumps(runs), json.dumps(batch_docs), token, at),
                )
            else:
                confirmed_batches = row["confirmed_batches"]
                confirmed_docs = row["confirmed_docs"]
                runs = json.loads(row["runs"])
                try:
                    batch_docs = json.loads(row["batch_docs"] or "[]")
                except (ValueError, TypeError):
                    batch_docs = []
                if batch_index < confirmed_batches:
                    # Idempotent retry of an already-acked batch: validate it
                    # against the exact stored boundary instead of the running
                    # total, and refuse any attempt to swap the batch's file.
                    expected_run = runs[batch_index] if batch_index < len(runs) else None
                    expected_docs = (
                        batch_docs[batch_index]
                        if batch_index < len(batch_docs)
                        else confirmed_docs
                    )
                    if expected_run != run_path or docs_done != expected_docs:
                        raise Conflict("stale batch confirmation does not match state")
                elif batch_index == confirmed_batches:
                    if docs_done <= confirmed_docs:
                        raise Conflict("batch must advance the confirmed doc count")
                    if row["total_docs"] != total_docs:
                        raise Conflict("total_docs changed within one build")
                    runs.append(run_path)
                    batch_docs.append(docs_done)
                    conn.execute(
                        "UPDATE build_progress SET confirmed_batches = ?,"
                        " confirmed_docs = ?, runs = ?, batch_docs = ?,"
                        " last_token = ?, updated_ms = ?"
                        " WHERE shard_id = ? AND version = ?",
                        (confirmed_batches + 1, docs_done, json.dumps(runs),
                         json.dumps(batch_docs), token, at, shard_id, version),
                    )
                else:
                    raise Conflict("batches must be confirmed in order")
            out = self._progress_dict(
                self._load_progress_row(conn, shard_id, version)
            )
            return out

    def renew(self, token: str) -> LeaseInfo:
        with self.store.write_tx() as conn:
            at = now_ms()
            row = conn.execute(
                "SELECT * FROM leases WHERE token = ? AND expires_ms > ?", (token, at)
            ).fetchone()
            if row is None:
                raise LeaseLost("lease expired or was taken over", shard_id=None)
            expires = at + self.lease_ttl_ms
            conn.execute(
                "UPDATE leases SET expires_ms = ? WHERE token = ?", (expires, token)
            )
            return LeaseInfo(
                token=token,
                shard_id=row["shard_id"],
                version=row["version"],
                worker_id=row["worker_id"],
                expires_ms=expires,
            )

    def release(self, token: str) -> None:
        with self.store.write_tx() as conn:
            conn.execute("DELETE FROM leases WHERE token = ?", (token,))

    # ------------------------------------------------------------------
    # Commit / publication
    # ------------------------------------------------------------------
    def _discard_staging(self, token: str) -> None:
        """Reap staging files owned by a dead lease attempt.

        Covers the final ``.part`` artifact as well as batch runs, per-batch
        chunk spills and merge intermediates (all prefixed with the lease
        token).  Files referenced by surviving ``build_progress`` rows are
        protected: a same-version takeover is allowed to reuse those confirmed
        batches even though the lease that produced them is gone.
        """
        prefix = token[:8] + "-"
        with self.store.read_tx() as conn:
            kept: set[str] = set()
            for r in conn.execute("SELECT runs FROM build_progress"):
                try:
                    for p in json.loads(r["runs"]):
                        kept.add(os.path.basename(p))
                except (ValueError, TypeError):
                    continue
        try:
            names = os.listdir(self.staging_dir)
        except OSError:
            return
        for name in names:
            if not name.startswith(prefix):
                continue
            if not (name.endswith(".part") or name.endswith(".jsonl")):
                continue
            if name in kept:
                continue
            try:
                os.unlink(os.path.join(self.staging_dir, name))
            except OSError:
                pass

    def stage_path(self, shard_id: str, token: str) -> str:
        return os.path.join(self.staging_dir, f"{token[:8]}-{shard_id}.part")

    def commit(self, token: str, staged_path: str) -> dict[str, Any]:
        """Publish a staged index for the lease's pinned version.

        The lease must still exist, unexpired and with the same token.  The
        pinned version is always >= the target we were asked to reach, but if a
        newer target arrived while rebuilding we still publish this result and
        the shard stays behind, to be picked up again.
        """
        staged_path = os.path.abspath(staged_path)

        # Lease validity is checked *before* the artifact so that a late commit
        # always reports the real reason (lease gone) even if its staging file
        # has already been reaped.
        with self.store.read_tx() as conn:
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ?", (token,)
            ).fetchone()
            if lease is None:
                raise LeaseLost("lease no longer valid")
            if lease["expires_ms"] <= now_ms():
                raise LeaseLost("lease expired")

        # A commit may only publish an artifact produced for this very lease:
        # the staging file name is prefixed with the lease token prefix, and it
        # must live inside the configured staging directory.  This prevents one
        # worker from publishing another worker's (or a stale attempt's) file.
        if os.path.dirname(staged_path) != self.staging_dir:
            raise InvalidArtifact("staged artifact must live in the staging directory")
        if not os.path.basename(staged_path).startswith(token[:8] + "-"):
            raise InvalidArtifact("staged artifact does not belong to this lease")
        if not os.path.isfile(staged_path):
            raise InvalidArtifact("staged artifact is missing")

        fsync_file(staged_path)
        shard_id = lease["shard_id"]
        version = lease["version"]
        tag = token[:12]
        final_path, size, digest = atomic_publish(
            staged_path, self.published_dir, shard_id, version, tag
        )

        with self.store.write_tx() as conn:
            # Re-check validity inside the transaction; another process may
            # have taken over between our read and this write.
            now = now_ms()
            fresh = conn.execute(
                "SELECT * FROM leases WHERE token = ? AND shard_id = ?",
                (token, shard_id),
            ).fetchone()
            if fresh is None or fresh["expires_ms"] <= now:
                # Publication lost the race; remove the artifact so only
                # published rows are ever queryable.
                try:
                    os.unlink(final_path)
                except OSError:
                    pass
                raise LeaseLost("lease expired before commit was accepted")

            cur = conn.execute(
                """
                UPDATE shards
                   SET published_version = ?,
                       published_path = ?,
                       published_size = ?,
                       published_sha256 = ?,
                       updated_ms = ?
                 WHERE shard_id = ?
                   AND published_version < ?
                """,
                (version, final_path, size, digest, now, shard_id, version),
            )
            if cur.rowcount == 0:
                # A newer version was already published by a racing commit;
                # discard this older artifact.
                try:
                    os.unlink(final_path)
                except OSError:
                    pass
                row = self._get_shard(conn, shard_id)
                conn.execute("DELETE FROM leases WHERE token = ?", (token,))
                # All batched progress for the shard is now moot: a newer
                # version is published and any future rebuild starts from new
                # source data.
                stale_runs = self._purge_progress(conn, shard_id)
                result = {
                    "shard_id": shard_id,
                    "version": version,
                    "published_version": row["published_version"],
                    "accepted_version": row["accepted_version"],
                    "status": "superseded",
                }
            else:
                conn.execute("DELETE FROM leases WHERE token = ?", (token,))
                row = self._get_shard(conn, shard_id)
                # Mark any requests for this shard covered by this version.
                conn.execute(
                    "UPDATE requests SET satisfied_by = ?"
                    " WHERE shard_id = ? AND version <= ? AND satisfied_by IS NULL",
                    (version, shard_id, version),
                )
                # The index is published: its confirmed batch runs have been
                # merged into the immutable artifact and are no longer needed.
                stale_runs = self._purge_progress(conn, shard_id)
                result = {
                    "shard_id": shard_id,
                    "version": version,
                    "published_version": row["published_version"],
                    "accepted_version": row["accepted_version"],
                    "status": "published" if row["published_version"] >= row["accepted_version"] else "behind",
                }
        # Reap the confirmed run files outside the database critical section.
        self._unlink_outsiders(stale_runs, self.staging_dir)
        return result

    # ------------------------------------------------------------------
    # Queries / introspection
    # ------------------------------------------------------------------
    def get_published(self, shard_id: str) -> dict[str, Any]:
        with self.store.read_tx() as conn:
            row = self._get_shard(conn, shard_id)
            if row is None:
                raise NotFound(f"unknown shard {shard_id!r}")
            if row["published_version"] < 0:
                raise NotFound(f"shard {shard_id!r} has no published index yet")
            return {
                "shard_id": shard_id,
                "version": row["published_version"],
                "accepted_version": row["accepted_version"],
                "path": row["published_path"],
                "size": row["published_size"],
                "sha256": row["published_sha256"],
            }

    def get_shard_state(self, shard_id: str) -> dict[str, Any]:
        with self.store.read_tx() as conn:
            row = self._get_shard(conn, shard_id)
            if row is None:
                raise NotFound(f"unknown shard {shard_id!r}")
            lease = conn.execute(
                "SELECT * FROM leases WHERE shard_id = ?", (shard_id,)
            ).fetchone()
            # Only a lease that has not expired is reported; expired rows are
            # waiting to be reaped and must not look like live ownership.
            live = lease is not None and lease["expires_ms"] > now_ms()
            # Confirmed progress is keyed by (shard, version), not by lease, so
            # it must stay observable for a same-version takeover even while no
            # lease is live.  Only progress matching a live lease (if any) or
            # the shard's still-pending target is relevant.
            progress = None
            version = lease["version"] if live else row["accepted_version"]
            prow = self._load_progress_row(conn, shard_id, version)
            if prow is not None:
                d = self._progress_dict(prow)
                progress = {
                    "version": d["version"],
                    "confirmed_batches": d["confirmed_batches"],
                    "confirmed_docs": d["confirmed_docs"],
                    "total_docs": d["total_docs"],
                    "last_worker": lease["worker_id"] if live else None,
                }
            return {
                "shard_id": shard_id,
                "accepted_version": row["accepted_version"],
                "published_version": row["published_version"],
                "behind": row["published_version"] < row["accepted_version"],
                "lease": (
                    {
                        "worker_id": lease["worker_id"],
                        "version": lease["version"],
                        "expires_ms": lease["expires_ms"],
                    }
                    if live
                    else None
                ),
                "progress": progress,
            }

    def stats(self) -> dict[str, Any]:
        with self.store.read_tx() as conn:
            at = now_ms()
            shards = conn.execute("SELECT COUNT(*) FROM shards").fetchone()[0]
            behind = conn.execute(
                "SELECT COUNT(*) FROM shards WHERE published_version < accepted_version"
            ).fetchone()[0]
            live = self._live_lease_count(conn, at)
            requests = conn.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
            return {
                "shards": shards,
                "behind": behind,
                "live_leases": live,
                "active_slots": self._behind_count(conn),
                "capacity": self.max_live_shards,
                "requests": requests,
            }

    def pending_shards(self) -> list[dict[str, Any]]:
        with self.store.read_tx() as conn:
            rows = conn.execute(
                "SELECT * FROM shards WHERE published_version < accepted_version"
                " ORDER BY updated_ms ASC, shard_id ASC"
            ).fetchall()
            return [
                {
                    "shard_id": r["shard_id"],
                    "accepted_version": r["accepted_version"],
                    "published_version": r["published_version"],
                }
                for r in rows
            ]
