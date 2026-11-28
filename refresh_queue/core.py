"""Queue core: admission, leases, commits and publication.

All public methods are synchronous and safe to call from multiple threads
(each thread owns its SQLite connection) and from multiple processes (SQLite
``BEGIN IMMEDIATE`` serialises writers; WAL lets readers proceed).
"""

from __future__ import annotations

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
from .store import Store, file_sha256, fsync_dir, fsync_file, now_ms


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
            conn.execute("DELETE FROM leases WHERE token = ?", (token,))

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

    def _final_path(self, shard_id: str, version: int, token: str) -> str:
        """Deterministic published-file name for one lease attempt.

        Because the name is a pure function of the lease, a commit that is
        retried after a crash can find (and adopt) the artifact its previous
        attempt had already moved into place.
        """
        return os.path.join(
            self.published_dir, f"{shard_id}-v{version}-{token[:12]}.idx"
        )

    def commit(self, token: str, staged_path: str) -> dict[str, Any]:
        """Publish a staged index for the lease's pinned version.

        Committing is **idempotent per lease**.  The whole decision runs in a
        single write transaction: if this lease already committed, the
        recorded outcome is returned unchanged and neither the published index
        nor the staging area is touched.  Otherwise the artifact is moved into
        place, the shard row is updated and the outcome is recorded — all
        atomically with respect to other commits of the same lease, so when
        several artifacts are committed concurrently only the first one takes
        effect and later requests can never overwrite or delete the published
        index.

        A worker whose commit response was lost can therefore simply resend
        the original commit: it gets the original outcome back, even if the
        queue was restarted or a newer version was published for the shard in
        the meantime.  A commit that never took effect and whose lease is gone
        is still rejected with 410.

        The pinned version is always >= the target we were asked to reach, but
        if a newer target arrived while rebuilding we still publish this
        result and the shard stays behind, to be picked up again.
        """
        staged_path = os.path.abspath(staged_path)
        with self.store.write_tx() as conn:
            recorded = conn.execute(
                "SELECT * FROM commits WHERE token = ?", (token,)
            ).fetchone()
            if recorded is not None:
                result = {
                    "shard_id": recorded["shard_id"],
                    "version": recorded["version"],
                    "published_version": recorded["published_version"],
                    "accepted_version": recorded["accepted_version"],
                    "status": recorded["status"],
                }
            else:
                result = self._commit_fresh(conn, token, staged_path)
        # Any other staged artifact carrying this lease's prefix (e.g. a
        # duplicate build that lost the race) is now unreachable.  Reap it
        # outside the write lock; the published index is never touched.
        self._discard_staging(token)
        return result

    def _commit_fresh(
        self, conn: sqlite3.Connection, token: str, staged_path: str
    ) -> dict[str, Any]:
        """First (effectful) commit attempt for a lease, inside the write tx."""
        # Lease validity is checked *before* the artifact so that a late
        # commit always reports the real reason (lease gone) even if its
        # staging file has already been reaped.
        now = now_ms()
        lease = conn.execute(
            "SELECT * FROM leases WHERE token = ?", (token,)
        ).fetchone()
        if lease is None:
            raise LeaseLost("lease no longer valid")
        if lease["expires_ms"] <= now:
            raise LeaseLost("lease expired")

        shard_id = lease["shard_id"]
        version = lease["version"]
        final_path = self._final_path(shard_id, version, token)

        # A commit may only publish an artifact produced for this very lease:
        # the staging file name is prefixed with the lease token prefix, and it
        # must live inside the configured staging directory.  This prevents one
        # worker from publishing another worker's (or a stale attempt's) file.
        if os.path.dirname(staged_path) != self.staging_dir:
            raise InvalidArtifact("staged artifact must live in the staging directory")
        if not os.path.basename(staged_path).startswith(token[:8] + "-"):
            raise InvalidArtifact("staged artifact does not belong to this lease")

        if os.path.isfile(staged_path):
            fsync_file(staged_path)
            os.replace(staged_path, final_path)
            fsync_dir(self.published_dir)
        elif os.path.isfile(final_path):
            # A previous attempt of this same commit was killed after moving
            # the artifact but before the transaction committed.  Adopt the
            # moved file so the retried commit still succeeds.
            fsync_file(final_path)
            fsync_dir(self.published_dir)
        else:
            raise InvalidArtifact("staged artifact is missing")

        size = os.path.getsize(final_path)
        digest = file_sha256(final_path)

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
        row = self._get_shard(conn, shard_id)
        if cur.rowcount == 0:
            # A newer version is already published (e.g. a racing queue
            # process committed it first).  Our artifact is an unreferenced
            # orphan and is removed; the published file itself is never
            # touched.
            status = "superseded"
            if row["published_path"] != final_path:
                try:
                    os.unlink(final_path)
                except OSError:
                    pass
        else:
            status = (
                "published"
                if row["published_version"] >= row["accepted_version"]
                else "behind"
            )
            # Mark any requests for this shard covered by this version.
            conn.execute(
                "UPDATE requests SET satisfied_by = ?"
                " WHERE shard_id = ? AND version <= ? AND satisfied_by IS NULL",
                (version, shard_id, version),
            )
        conn.execute("DELETE FROM leases WHERE token = ?", (token,))
        # Record the outcome so a resent commit confirms it instead of
        # touching the index again.  The record survives queue restarts.
        conn.execute(
            "INSERT INTO commits(token, shard_id, version, status,"
            " published_version, accepted_version, created_ms)"
            " VALUES (?,?,?,?,?,?,?)",
            (
                token,
                shard_id,
                version,
                status,
                row["published_version"],
                row["accepted_version"],
                now,
            ),
        )
        return {
            "shard_id": shard_id,
            "version": version,
            "published_version": row["published_version"],
            "accepted_version": row["accepted_version"],
            "status": status,
        }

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
