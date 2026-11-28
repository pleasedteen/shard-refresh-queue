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
import time
from dataclasses import dataclass
from typing import Any

from .errors import (
    Conflict,
    InvalidArtifact,
    LeaseLost,
    NotFound,
    QueueError,
    RequestRejected,
    ServiceBusy,
)
from .store import (
    Store,
    file_sha256,
    fsync_file,
    now_ms,
    publish_file,
)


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
        # Test-only hook: simulate a slow/hung artifact handoff (fsync+rename)
        # *outside* the write lock, to prove other shards keep flowing.
        try:
            self._publish_delay_s = max(
                0.0, float(os.environ.get("RQ_PUBLISH_DELAY_MS", "0")) / 1000.0
            )
        except ValueError:
            self._publish_delay_s = 0.0
        # Finish any publication a previous process was cut off in the middle
        # of, then drop staging files that no live lease can still commit.
        self._recover_commit_attempts()
        self._clean_staging()

    def _clean_staging(self) -> None:
        """Remove staging files that no live lease or pending commit can use.

        A worker mid-build (possibly across a queue restart) holds a lease whose
        token prefix is embedded in the staging file name; those files must
        survive because the worker may still commit them.  Files belonging to a
        ``publishing`` row are also kept until that row is settled.  Anything
        else is an orphan from a dead attempt and is safe to delete.
        """
        with self.store.read_tx() as conn:
            live = {
                r["token"][:8]
                for r in conn.execute(
                    "SELECT token FROM leases WHERE expires_ms > ?", (now_ms(),)
                )
            }
            live |= {
                r["token"][:8]
                for r in conn.execute(
                    "SELECT token FROM commit_attempts WHERE status = 'publishing'"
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

    # -- commit ledger ---------------------------------------------------
    #
    # Every commit is recorded in ``commit_attempts`` *before* its artifact is
    # moved into place, and settled afterwards.  This gives the queue the
    # properties a plain "check lease, then publish" flow lacks:
    #
    # 1. Exactly one artifact wins per lease.  Two concurrent commits under the
    #    same token naming different artifacts are serialised by
    #    ``BEGIN IMMEDIATE``: the first to register owns the token; the other is
    #    told that token already committed a different artifact and its file is
    #    discarded.  A token can never publish two artifacts, and the loser can
    #    never overwrite or delete the winner's file.
    # 2. Committed outcomes are durable and replayable.  Once a row reaches
    #    ``published`` / ``superseded`` a retry of the *same* commit (same token
    #    and artifact) after a lost response or a queue restart returns exactly
    #    the original result; a *different* artifact under that token cannot
    #    inherit it.
    # 3. A crash between registering and settling is recoverable.  A
    #    ``publishing`` row is reconciled from what is actually on disk: if the
    #    artifact is staged or already renamed into place the publication is
    #    completed; otherwise it is rolled back.  Later retries see the settled
    #    result.  All file I/O (fsync, rename, hashing) happens *outside* the
    #    write lock, so a large stuck handoff never blocks other shards'
    #    claims or renewals.

    def _artifact_identity(self, path: str) -> tuple[int, str]:
        """Size and sha256 of the artifact as it currently exists on disk."""
        return os.path.getsize(path), file_sha256(path)

    @staticmethod
    def _result_from_row(row: sqlite3.Row) -> dict[str, Any]:
        if row["result_json"]:
            return json.loads(row["result_json"])
        return {
            "shard_id": row["shard_id"],
            "version": row["version"],
            "published_version": None,
            "accepted_version": None,
            "status": row["status"],
        }

    @staticmethod
    def _settle_row(
        conn: sqlite3.Connection,
        token: str,
        *,
        status: str,
        result: dict[str, Any] | None,
        error_code: str | None,
        error_message: str | None,
        now: int,
        artifact_size: int | None = None,
        artifact_sha256: str | None = None,
    ) -> None:
        conn.execute(
            """
            UPDATE commit_attempts
               SET status = ?,
                   result_json = ?,
                   error_code = ?,
                   error_message = ?,
                   artifact_size = COALESCE(?, artifact_size),
                   artifact_sha256 = COALESCE(?, artifact_sha256),
                   updated_ms = ?
             WHERE token = ?
            """,
            (
                status,
                json.dumps(result, separators=(",", ":")) if result is not None else None,
                error_code,
                error_message,
                artifact_size,
                artifact_sha256,
                now,
                token,
            ),
        )

    def _settle_publishing(
        self,
        conn: sqlite3.Connection,
        attempt: sqlite3.Row,
        size: int | None,
        digest: str | None,
    ) -> dict[str, Any]:
        """Settle a ``publishing`` attempt whose artifact is on disk.

        Runs inside a write transaction and does no file I/O: the caller passes
        the size/sha256 it computed from the final path outside the lock.  The
        stored metadata therefore always describes exactly the downloadable
        bytes.  ``size`` is ``None`` when the artifact never made it into place,
        in which case nothing is published and the shard is left to be rebuilt.

        The lease is re-checked *inside* this transaction: a slow publisher
        (large file hashed while the lease ran out) must not publish after a
        takeover.  Such an attempt is rolled back and raises ``LeaseLost``.
        """
        token = attempt["token"]
        shard_id = attempt["shard_id"]
        version = attempt["version"]
        final_path = attempt["final_path"]
        now = now_ms()

        live = conn.execute(
            "SELECT * FROM leases WHERE token = ?", (token,)
        ).fetchone()
        lease_ok = live is not None and live["expires_ms"] > now

        if size is None or digest is None or not lease_ok:
            conn.execute("DELETE FROM leases WHERE token = ?", (token,))
            if size is None or digest is None:
                code, message = "invalid_artifact", "staged artifact was not published"
            else:
                code, message = "lease_lost", "lease expired before commit was accepted"
            self._settle_row(
                conn, token, status="failed", result=None,
                error_code=code, error_message=message, now=now,
            )
            try:
                os.unlink(final_path)
            except OSError:
                pass
            row = self._get_shard(conn, shard_id)
            return {
                "shard_id": shard_id,
                "version": version,
                "published_version": row["published_version"] if row else None,
                "accepted_version": row["accepted_version"] if row else None,
                "status": "aborted" if lease_ok else "lease_lost",
            }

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
            # A newer version is already published: this artifact is stale.  It
            # is still this token's recorded outcome, and it is safe to delete
            # because the shard row points at the newer file.
            conn.execute("DELETE FROM leases WHERE token = ?", (token,))
            result = {
                "shard_id": shard_id,
                "version": version,
                "published_version": row["published_version"],
                "accepted_version": row["accepted_version"],
                "status": "superseded",
            }
            self._settle_row(
                conn, token, status="superseded", result=result,
                error_code=None, error_message=None, now=now,
                artifact_size=size, artifact_sha256=digest,
            )
            try:
                os.unlink(final_path)
            except OSError:
                pass
            return result

        conn.execute("DELETE FROM leases WHERE token = ?", (token,))
        conn.execute(
            "UPDATE requests SET satisfied_by = ?"
            " WHERE shard_id = ? AND version <= ? AND satisfied_by IS NULL",
            (version, shard_id, version),
        )
        result = {
            "shard_id": shard_id,
            "version": version,
            "published_version": row["published_version"],
            "accepted_version": row["accepted_version"],
            "status": "published" if row["published_version"] >= row["accepted_version"] else "behind",
        }
        self._settle_row(
            conn, token, status="published", result=result,
            error_code=None, error_message=None, now=now,
            artifact_size=size, artifact_sha256=digest,
        )
        return result

    def _finish_publishing(self, token: str) -> dict[str, Any]:
        """Drive a registered attempt to a settled outcome.

        Filesystem work (completing a missing rename, hashing the artifact) runs
        outside the write lock; only the short pointer/ledger update is
        transaction-protected.  Safe to call from the committing thread, from
        startup recovery, and from a retry that finds a dead publisher's row.
        """
        with self.store.read_tx() as conn:
            attempt = conn.execute(
                "SELECT * FROM commit_attempts WHERE token = ?", (token,)
            ).fetchone()
        if attempt is None:
            raise LeaseLost("lease no longer valid")

        final_path = attempt["final_path"]
        staged_path = attempt["staged_path"]

        # A crash may have happened after registering but before (or during)
        # the rename.  Decide from the lease state, not from the artifact
        # alone: only a lease that is *still live* may complete its publish.
        # A dead lease's attempt is rolled back and its shard handed on, even
        # if a leftover file happens to exist.
        with self.store.read_tx() as conn:
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ?", (token,)
            ).fetchone()
        lease_live = lease is not None and lease["expires_ms"] > now_ms()

        if not lease_live:
            # Roll back an unpublished/abandoned attempt from a dead lease.
            # Any artifact already renamed into place belongs to no published
            # pointer (it was never settled), so removing it is safe.
            with self.store.write_tx() as conn:
                row = conn.execute(
                    "SELECT * FROM commit_attempts WHERE token = ?", (token,)
                ).fetchone()
                if row["status"] == "publishing":
                    conn.execute("DELETE FROM leases WHERE token = ?", (token,))
                    self._settle_row(
                        conn, token,
                        status="failed", result=None,
                        error_code="lease_lost",
                        error_message="lease expired before the commit was accepted",
                        now=now_ms(),
                    )
                    try:
                        os.unlink(final_path)
                    except OSError:
                        pass
            with self.store.read_tx() as conn:
                row = conn.execute(
                    "SELECT * FROM commit_attempts WHERE token = ?", (token,)
                ).fetchone()
            return self._replay_row(row, staged_path)

        # Complete a rename the previous process may have been cut off before.
        if not os.path.isfile(final_path) and os.path.isfile(staged_path):
            try:
                fsync_file(staged_path)
                publish_file(staged_path, final_path)
            except OSError:
                pass
        if os.path.isfile(final_path):
            size, digest = self._artifact_identity(final_path)
        else:
            size = digest = None

        with self.store.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM commit_attempts WHERE token = ?", (token,)
            ).fetchone()
            if row["status"] != "publishing":
                return self._replay_row(row, staged_path)
            result = self._settle_publishing(conn, row, size, digest)
        if result["status"] == "lease_lost":
            raise LeaseLost("lease expired before commit was accepted")
        if result["status"] == "aborted":
            # The artifact disappeared (or was never renamed into place): this
            # attempt failed and the shard is left to be rebuilt.
            raise InvalidArtifact("staged artifact was not published")
        return result

    def _recover_commit_attempts(self) -> None:
        """Settle ``publishing`` rows left behind by a crash.

        Called at startup, before the server accepts traffic.  Each row is
        driven to its outcome from what is on disk; afterwards a retry of that
        commit simply replays the durable result.
        """
        with self.store.read_tx() as conn:
            tokens = [
                r["token"]
                for r in conn.execute(
                    "SELECT token FROM commit_attempts WHERE status = 'publishing'"
                )
            ]
        for token in tokens:
            try:
                self._finish_publishing(token)
            except QueueError:
                # A rolled-back (expired) attempt is a normal outcome at
                # startup; it must not abort recovery of the other rows.
                pass

    def commit(self, token: str, staged_path: str) -> dict[str, Any]:
        """Publish a staged index for the lease's pinned version.

        Idempotent and crash-safe.  The first commit registered under a token is
        authoritative: replaying it with the same artifact returns the recorded
        result, while naming a different artifact under that token is refused.
        See the commit-ledger notes above.
        """
        staged_path = os.path.abspath(staged_path)

        # -- 1. Fast path: this token already has a ledger row. -------------
        with self.store.read_tx() as conn:
            prior = conn.execute(
                "SELECT * FROM commit_attempts WHERE token = ?", (token,)
            ).fetchone()
        if prior is not None:
            return self._replay_or_settle(prior, staged_path)

        # -- 2. Lease must be live before any artifact is accepted. ---------
        with self.store.read_tx() as conn:
            lease = conn.execute(
                "SELECT * FROM leases WHERE token = ?", (token,)
            ).fetchone()
            if lease is None:
                raise LeaseLost("lease no longer valid")
            if lease["expires_ms"] <= now_ms():
                raise LeaseLost("lease expired")

        # -- 3. The artifact must belong to this very lease. ----------------
        if os.path.dirname(staged_path) != self.staging_dir:
            raise InvalidArtifact("staged artifact must live in the staging directory")
        if not os.path.basename(staged_path).startswith(token[:8] + "-"):
            raise InvalidArtifact("staged artifact does not belong to this lease")
        if not os.path.isfile(staged_path):
            # A concurrent/earlier commit of this very artifact may already
            # have renamed it into place.  If a ledger row exists, this is a
            # legitimate retry and must replay the recorded result rather than
            # failing as "missing".
            with self.store.read_tx() as conn:
                prior = conn.execute(
                    "SELECT * FROM commit_attempts WHERE token = ?", (token,)
                ).fetchone()
            if prior is not None:
                return self._replay_or_settle(prior, staged_path)
            raise InvalidArtifact("staged artifact is missing")

        shard_id = lease["shard_id"]
        version = lease["version"]
        final_path = os.path.join(
            self.published_dir, f"{shard_id}-v{version}-{token[:12]}.idx"
        )

        # -- 4. Durably register the attempt under the write lock.  Whoever
        #       inserts the row first owns the token; a racing committer either
        #       replays the recorded outcome or is told the artifact differs. -
        now = now_ms()
        with self.store.write_tx() as conn:
            existing = conn.execute(
                "SELECT * FROM commit_attempts WHERE token = ?", (token,)
            ).fetchone()
            if existing is not None:
                registered = False
            else:
                live = conn.execute(
                    "SELECT * FROM leases WHERE token = ? AND shard_id = ?",
                    (token, shard_id),
                ).fetchone()
                if live is None or live["expires_ms"] <= now:
                    raise LeaseLost("lease expired before commit was accepted")
                conn.execute(
                    """
                    INSERT INTO commit_attempts(
                        token, shard_id, version, worker_id, staged_path,
                        final_path, status, created_ms, updated_ms
                    ) VALUES (?,?,?,?,?,?,?,?,?)
                    """,
                    (token, shard_id, version, live["worker_id"], staged_path,
                     final_path, "publishing", now, now),
                )
                registered = True

        if not registered:
            with self.store.read_tx() as conn:
                prior = conn.execute(
                    "SELECT * FROM commit_attempts WHERE token = ?", (token,)
                ).fetchone()
            return self._replay_or_settle(prior, staged_path)

        # -- 5. fsync + atomic rename outside the lock, then settle. --------
        try:
            fsync_file(staged_path)
            publish_file(staged_path, final_path)
            if self._publish_delay_s:
                # Simulated slow handoff: deliberately outside any DB lock.
                time.sleep(self._publish_delay_s)
        except OSError as exc:
            # A concurrent retry of this same attempt may already have renamed
            # the artifact into place; if the final file exists, the publish
            # effectively happened and we go on to settle it normally.
            if not os.path.isfile(final_path):
                with self.store.write_tx() as conn:
                    conn.execute("DELETE FROM leases WHERE token = ?", (token,))
                    self._settle_row(
                        conn, token, status="failed", result=None,
                        error_code="invalid_artifact",
                        error_message=f"could not publish artifact: {exc}",
                        now=now_ms(),
                    )
                raise InvalidArtifact(f"could not publish artifact: {exc}")

        size, digest = self._artifact_identity(final_path)
        with self.store.write_tx() as conn:
            row = conn.execute(
                "SELECT * FROM commit_attempts WHERE token = ?", (token,)
            ).fetchone()
            if row["status"] != "publishing":
                return self._replay_row(row, staged_path)
            result = self._settle_publishing(conn, row, size, digest)
        if result["status"] == "lease_lost":
            raise LeaseLost("lease expired before commit was accepted")
        if result["status"] == "aborted":
            raise InvalidArtifact("staged artifact was not published")
        return result

    def _replay_or_settle(
        self, prior: sqlite3.Row | None, staged_path: str
    ) -> dict[str, Any]:
        """Answer a commit whose token already has a ledger row.

        * ``publishing`` with a live lease: another committer owns the token and
          is still publishing.  Wait briefly for it to settle, then replay its
          result (never settle it ourselves: we may be the losing artifact).
        * ``publishing`` with a dead/expired lease: recover it from disk.
        * Final status: replay the recorded result, but only to a retry naming
          the same artifact.  A different artifact under that token cannot
          inherit someone else's success.
        """
        if prior is None:
            raise LeaseLost("lease no longer valid")

        if prior["status"] == "publishing":
            same_artifact = (
                os.path.basename(staged_path) == os.path.basename(prior["staged_path"])
            )
            if same_artifact:
                # This is the same attempt being retried (e.g. the client lost
                # the response, or the queue restarted mid-handoff): drive it to
                # a settled outcome from disk.  Idempotent and safe even if the
                # original publisher is still finishing (the rename is atomic).
                return self._finish_publishing(prior["token"])

            # A *different* artifact under a still-publishing token must not
            # preempt the owner.  Wait for it to settle, then replay its
            # outcome; if its lease is dead, recover it (roll back or finish).
            deadline = time.monotonic() + 3.0
            while True:
                with self.store.read_tx() as conn:
                    row = conn.execute(
                        "SELECT * FROM commit_attempts WHERE token = ?",
                        (prior["token"],),
                    ).fetchone()
                    lease = conn.execute(
                        "SELECT * FROM leases WHERE token = ?", (prior["token"],)
                    ).fetchone()
                if row["status"] != "publishing":
                    return self._replay_row(row, staged_path)
                lease_live = lease is not None and lease["expires_ms"] > now_ms()
                if not lease_live:
                    return self._finish_publishing(prior["token"])
                if time.monotonic() >= deadline:
                    raise ServiceBusy("commit is still being published; retry")
                time.sleep(0.01)

        return self._replay_row(prior, staged_path)

    def _replay_row(self, row: sqlite3.Row, staged_path: str) -> dict[str, Any]:
        if row["status"] == "failed":
            if row["error_code"] == "lease_lost":
                raise LeaseLost(row["error_message"] or "lease expired")
            raise InvalidArtifact(row["error_message"] or "commit failed")
        # A replay must reference the artifact the winner committed.  A retry
        # after a lost response names the staged path, whose basename is
        # preserved in the ledger (the winner may have renamed it away).  If the
        # staged file is still present, its bytes must also match the recorded
        # digest, so a same-named but different artifact cannot inherit a
        # success it did not earn.
        if os.path.basename(staged_path) != os.path.basename(row["staged_path"]):
            raise Conflict(
                "lease token already committed a different artifact",
                committed_path=row["final_path"],
            )
        recorded_sha = row["artifact_sha256"]
        if (
            recorded_sha
            and os.path.isfile(staged_path)
            and file_sha256(staged_path) != recorded_sha
        ):
            raise Conflict(
                "lease token already committed a different artifact",
                committed_path=row["final_path"],
            )
        return self._result_from_row(row)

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
