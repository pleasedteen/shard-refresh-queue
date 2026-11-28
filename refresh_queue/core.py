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

# Worker-reported stage/event whitelist.  Stages are the three visible phases
# of a rebuild; anything else is refused with 409.
WORKER_STAGE_EVENTS = frozenset(
    {
        "stage_enter",
        "stage_exit",
        "build_failed",
    }
)
STAGE_NAMES = frozenset({"read_source", "merge", "write_blocks"})
MAX_BATCH_EVENTS = 256
MAX_TIMELINE_LIMIT = 500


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
        """Remove staging files that no live lease can still commit.

        A worker that is mid-build (possibly across a queue restart) holds a
        lease whose token prefix is embedded in the staging file name.  Those
        files must survive, because the worker may still commit them.  Anything
        else is an orphan from a dead attempt and is safe to delete.
        """
        with self.store.read_tx() as conn:
            live = {
                r["token"][:8]
                for r in conn.execute(
                    "SELECT token FROM leases WHERE expires_ms > ?", (now_ms(),)
                )
            }
        for name in os.listdir(self.staging_dir):
            path = os.path.join(self.staging_dir, name)
            if not os.path.isfile(path) or not name.endswith(".part"):
                continue
            prefix = name.split("-", 1)[0]
            if prefix in live:
                continue
            try:
                os.unlink(path)
            except OSError:
                pass

    # ------------------------------------------------------------------
    # Internal helpers (run inside a write transaction unless noted)
    # ------------------------------------------------------------------
    def _append_event(
        self,
        conn: sqlite3.Connection,
        attempt_id: str,
        shard_id: str,
        event_type: str,
        event_ms: int,
        source: str,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Append one timeline row.  Never updates attempt outcome."""
        conn.execute(
            "INSERT INTO attempt_events(attempt_id, shard_id, event_type, event_ms,"
            " recorded_ms, source, payload) VALUES (?,?,?,?,?,?,?)",
            (
                attempt_id,
                shard_id,
                event_type,
                int(event_ms),
                now_ms(),
                source,
                json.dumps(payload or {}, separators=(",", ":")),
            ),
        )

    def _record_outcome(
        self,
        conn: sqlite3.Connection,
        attempt_id: str,
        outcome: str,
        event_type: str,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Move an attempt to a terminal/known outcome and log the event.

        The row is only updated while it is still ``running``: an attempt that
        already reached a terminal state (e.g. published) keeps that state no
        matter what late news arrives.
        """
        row = conn.execute(
            "SELECT shard_id, created_ms FROM attempts WHERE attempt_id = ?",
            (attempt_id,),
        ).fetchone()
        if row is None:
            return
        at = now_ms()
        cur = conn.execute(
            "UPDATE attempts SET outcome = ?, updated_ms = ?"
            " WHERE attempt_id = ? AND outcome = 'running'",
            (outcome, at, attempt_id),
        )
        if cur.rowcount:
            self._append_event(
                conn, attempt_id, row["shard_id"], event_type,
                at, "queue", payload,
            )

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
        """Claim one shard that is behind target and has no valid lease."""
        with self.store.write_tx() as conn:
            at = now_ms()
            # Drop expired leases so their shards become claimable again, and
            # reap the staging files of the dead attempts (an expired lease can
            # never be committed, so its artifact is unreachable).
            expired_rows = conn.execute(
                "SELECT token, shard_id, version, worker_id FROM leases"
                " WHERE expires_ms <= ?",
                (at,),
            ).fetchall()
            expired = [r["token"] for r in expired_rows]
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
            # Expiry is a queue-authoritative terminal outcome for the dead
            # attempts, each carrying a lease_expired timeline event.
            for dead in expired_rows:
                self._record_outcome(
                    conn, dead["token"], "expired", "lease_expired",
                    {"worker_id": dead["worker_id"], "version": dead["version"]},
                )
            if rows is None:
                picked = None
            else:
                token = secrets.token_hex(16)
                expires = at + self.lease_ttl_ms
                conn.execute(
                    "INSERT INTO leases(shard_id, token, version, worker_id, expires_ms, created_ms)"
                    " VALUES (?,?,?,?,?,?)",
                    (rows["shard_id"], token, rows["accepted_version"], worker_id, expires, at),
                )
                # Every claim opens a new build attempt.  Its timeline starts
                # here; workers append stage events against this id.
                conn.execute(
                    "INSERT INTO attempts(attempt_id, shard_id, version, worker_id,"
                    " outcome, created_ms, updated_ms) VALUES (?,?,?,?, 'running', ?,?)",
                    (token, rows["shard_id"], rows["accepted_version"], worker_id, at, at),
                )
                self._append_event(
                    conn, token, rows["shard_id"], "attempt_started",
                    at, "queue",
                    {"worker_id": worker_id, "version": rows["accepted_version"]},
                )
                picked = LeaseInfo(
                    token=token,
                    shard_id=rows["shard_id"],
                    version=rows["accepted_version"],
                    worker_id=worker_id,
                    expires_ms=expires,
                )
        # Staging cleanup happens outside the write lock: it is only filesystem
        # work and must not extend the critical section.
        for token in expired:
            self._discard_staging(token)
        return picked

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
            row = conn.execute(
                "SELECT * FROM leases WHERE token = ?", (token,)
            ).fetchone()
            conn.execute("DELETE FROM leases WHERE token = ?", (token,))
            if row is not None:
                self._record_outcome(
                    conn, token, "released", "lease_released",
                    {"worker_id": row["worker_id"]},
                )

    # ------------------------------------------------------------------
    # Commit / publication
    # ------------------------------------------------------------------
    def _discard_staging(self, token: str) -> None:
        prefix = token[:8] + "-"
        try:
            names = os.listdir(self.staging_dir)
        except OSError:
            return
        for name in names:
            if name.startswith(prefix) and name.endswith(".part"):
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

        Every rejection and every confirmation is recorded on the attempt's
        timeline, so on-call can distinguish build errors, lease takeover and
        the queue's publish confirmation.  Rejection events are committed in
        their own transaction *before* the error is raised, because the write
        transaction would otherwise roll the history back.
        """
        staged_path = os.path.abspath(staged_path)

        # Lease validity is checked *before* the artifact so that a late commit
        # always reports the real reason (lease gone) even if its staging file
        # has already been reaped.  The check also runs again inside the write
        # transaction to close the takeover race.
        with self.store.write_tx() as conn:
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ?", (token,)
            ).fetchone()
            reject_reason: str | None = None
            if lease is None:
                # The lease row may already have been reaped by a takeover
                # claim.  The attempt still exists in that case, so record the
                # rejected late commit against it instead of dropping the news.
                self._record_outcome(
                    conn, token, "rejected", "commit_rejected",
                    {"reason": "lease_lost", "message": "lease no longer valid"},
                )
                reject_reason = "lease no longer valid"
            elif lease["expires_ms"] <= now_ms():
                # Leave the expired lease row in place: the next claim reaps it
                # and records the authoritative lease_expired outcome.  Here we
                # only record that this late commit was refused.
                self._record_outcome(
                    conn, token, "rejected", "commit_rejected",
                    {"reason": "lease_lost", "message": "lease expired"},
                )
                reject_reason = "lease expired"
        if reject_reason is not None:
            # The event transaction has committed; raise outside it so the
            # timeline survives the rejection.
            raise LeaseLost(reject_reason)

        # A commit may only publish an artifact produced for this very lease:
        # the staging file name is prefixed with the lease token prefix, and it
        # must live inside the configured staging directory.  This prevents one
        # worker from publishing another worker's (or a stale attempt's) file.
        if os.path.dirname(staged_path) != self.staging_dir:
            self._log_commit_rejection(token, "invalid_artifact",
                                       "staged artifact must live in the staging directory")
            raise InvalidArtifact("staged artifact must live in the staging directory")
        if not os.path.basename(staged_path).startswith(token[:8] + "-"):
            self._log_commit_rejection(token, "invalid_artifact",
                                       "staged artifact does not belong to this lease")
            raise InvalidArtifact("staged artifact does not belong to this lease")
        if not os.path.isfile(staged_path):
            self._log_commit_rejection(token, "invalid_artifact", "staged artifact is missing")
            raise InvalidArtifact("staged artifact is missing")

        fsync_file(staged_path)
        shard_id = lease["shard_id"]
        version = lease["version"]
        tag = token[:12]
        final_path, size, digest = atomic_publish(
            staged_path, self.published_dir, shard_id, version, tag
        )

        late_lease_lost = False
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
                self._record_outcome(
                    conn, token, "rejected", "commit_rejected",
                    {"reason": "lease_lost", "version": version},
                )
                late_lease_lost = True
            else:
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
                    self._record_outcome(
                        conn, token, "superseded", "commit_superseded",
                        {"version": version, "published_version": row["published_version"]},
                    )
                    return {
                        "shard_id": shard_id,
                        "version": version,
                        "published_version": row["published_version"],
                        "accepted_version": row["accepted_version"],
                        "status": "superseded",
                    }

                conn.execute("DELETE FROM leases WHERE token = ?", (token,))
                row = self._get_shard(conn, shard_id)
                # Mark any requests for this shard covered by this version.
                conn.execute(
                    "UPDATE requests SET satisfied_by = ?"
                    " WHERE shard_id = ? AND version <= ? AND satisfied_by IS NULL",
                    (version, shard_id, version),
                )
                status = "published" if row["published_version"] >= row["accepted_version"] else "behind"
                self._record_outcome(
                    conn, token, "published", "index_published",
                    {
                        "version": version,
                        "published_version": row["published_version"],
                        "accepted_version": row["accepted_version"],
                        "size": size,
                        "sha256": digest,
                        "status": status,
                    },
                )
        if late_lease_lost:
            # The rejection event committed with the transaction above.
            raise LeaseLost("lease expired before commit was accepted")
        return {
            "shard_id": shard_id,
            "version": version,
            "published_version": row["published_version"],
            "accepted_version": row["accepted_version"],
            "status": status,
        }

    def _log_commit_rejection(self, token: str, reason: str, message: str) -> None:
        """Record a commit refused on artifact grounds, in its own transaction.

        Separate from the lease checks because the exception is raised outside
        any open transaction; this commit must not be rolled back.
        """
        try:
            with self.store.write_tx() as conn:
                att = conn.execute(
                    "SELECT shard_id FROM attempts WHERE attempt_id = ?", (token,)
                ).fetchone()
                if att is None:
                    return
                self._record_outcome(
                    conn, token, "rejected", "commit_rejected",
                    {"reason": reason, "message": message},
                )
        except Exception:
            pass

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

    # ------------------------------------------------------------------
    # Worker stage reporting / timeline
    # ------------------------------------------------------------------
    def record_worker_events(self, attempt_id: str, events: list[dict[str, Any]]) -> dict[str, Any]:
        """Persist worker-reported stage events for one build attempt.

        Events are append-only: even if the attempt already reached a terminal
        state (published / expired / rejected ...), late backfilled stages are
        still stored so the gap during a reporting outage can be reconstructed,
        but the attempt's ``outcome`` is never changed.
        """
        if not isinstance(events, list) or not events:
            raise Conflict("a non-empty events array is required")
        if len(events) > MAX_BATCH_EVENTS:
            raise Conflict(f"at most {MAX_BATCH_EVENTS} events per batch")
        with self.store.write_tx() as conn:
            att = conn.execute(
                "SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)
            ).fetchone()
            if att is None:
                raise NotFound(f"unknown build attempt {attempt_id!r}")
            at = now_ms()
            accepted: list[dict[str, Any]] = []
            for ev in events:
                etype = str(ev.get("event_type", ""))
                if etype not in WORKER_STAGE_EVENTS:
                    raise Conflict(f"unsupported worker event_type {etype!r}")
                payload_in = ev.get("payload") or {}
                if not isinstance(payload_in, dict):
                    raise Conflict("event payload must be an object")
                payload = dict(payload_in)
                if etype in ("stage_enter", "stage_exit"):
                    stage = str(payload.get("stage", ""))
                    if stage not in STAGE_NAMES:
                        raise Conflict(
                            f"stage must be one of {sorted(STAGE_NAMES)}"
                        )
                event_ms = int(ev.get("event_ms") or at)
                self._append_event(
                    conn, attempt_id, att["shard_id"], etype,
                    event_ms, "worker", payload,
                )
                accepted.append({"event_type": etype, "event_ms": event_ms})
            # Echo the authoritative outcome so the worker knows the current
            # state is driven by queue confirmations, not by its reports.
            fresh = conn.execute(
                "SELECT outcome FROM attempts WHERE attempt_id = ?", (attempt_id,)
            ).fetchone()
            return {
                "attempt_id": attempt_id,
                "shard_id": att["shard_id"],
                "accepted": len(accepted),
                "outcome": fresh["outcome"],
                "terminal": fresh["outcome"] != "running",
            }

    def timeline(
        self,
        shard_id: str,
        after: int = 0,
        limit: int = 200,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        """Return the append-only timeline of a shard from cursor ``after``.

        ``after`` is a previously returned ``next_after`` cursor; the durable
        AUTOINCREMENT sequence makes resume correct across a queue restart.
        """
        limit = max(1, min(int(limit), MAX_TIMELINE_LIMIT))
        after = max(0, int(after))
        with self.store.read_tx() as conn:
            shard = self._get_shard(conn, shard_id)
            if shard is None:
                raise NotFound(f"unknown shard {shard_id!r}")
            if attempt_id is not None:
                scope = conn.execute(
                    "SELECT attempt_id FROM attempts"
                    " WHERE attempt_id = ? AND shard_id = ?",
                    (attempt_id, shard_id),
                ).fetchone()
                if scope is None:
                    raise NotFound(
                        f"unknown build attempt {attempt_id!r} for shard {shard_id!r}"
                    )
                rows = conn.execute(
                    "SELECT * FROM attempt_events WHERE shard_id = ? AND attempt_id = ?"
                    " AND seq > ? ORDER BY seq ASC LIMIT ?",
                    (shard_id, attempt_id, after, limit + 1),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM attempt_events WHERE shard_id = ? AND seq > ?"
                    " ORDER BY seq ASC LIMIT ?",
                    (shard_id, after, limit + 1),
                ).fetchall()
            has_more = len(rows) > limit
            rows = rows[:limit]
            events = [self._event_dict(r) for r in rows]
            next_after = rows[-1]["seq"] if rows else after

            att_rows = conn.execute(
                "SELECT attempt_id, version, worker_id, outcome, created_ms, updated_ms"
                " FROM attempts WHERE shard_id = ?"
                " ORDER BY created_ms ASC, attempt_id ASC",
                (shard_id,),
            ).fetchall()
            attempts = [
                {
                    "attempt_id": r["attempt_id"],
                    "version": r["version"],
                    "worker_id": r["worker_id"],
                    "outcome": r["outcome"],
                    "terminal": r["outcome"] != "running",
                    "created_ms": r["created_ms"],
                    "updated_ms": r["updated_ms"],
                }
                for r in att_rows
            ]
        return {
            "shard_id": shard_id,
            "after": after,
            "next_after": next_after,
            "has_more": has_more,
            "attempts": attempts,
            "events": events,
        }

    @staticmethod
    def _event_dict(row: sqlite3.Row) -> dict[str, Any]:
        try:
            payload = json.loads(row["payload"]) if row["payload"] else {}
        except json.JSONDecodeError:
            payload = {}
        return {
            "seq": row["seq"],
            "attempt_id": row["attempt_id"],
            "shard_id": row["shard_id"],
            "event_type": row["event_type"],
            "event_ms": row["event_ms"],
            "recorded_ms": row["recorded_ms"],
            "source": row["source"],
            "payload": payload,
        }
