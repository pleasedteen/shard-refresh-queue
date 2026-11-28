"""SQLite-backed persistence for the refresh queue.

Design notes
------------
* One SQLite database file holds all queue state.  Every mutation happens
  inside ``BEGIN IMMEDIATE`` so writers serialise at the database level; readers
  use WAL snapshots, which lets a paused worker keep reading while others
  mutate.
* A *shard* has:
    - ``accepted_version``: highest version the queue has accepted (the target).
    - ``published_version``: highest version published for that shard.
    - ``published_path`` / ``published_size`` / ``published_sha256``: location of
      the immutable index file for ``published_version``.
* A *lease* is a row in ``leases`` keyed by ``shard``; a shard can only hold one
  valid lease at a time.  The lease pins ``version`` (the version captured at
  claim time).  A commit is accepted iff the lease row still exists with the
  same token and has not expired.
* ``requests`` is the set of accepted request ids, used for idempotency so that
  duplicate/replayed notifications never create duplicate work and a request
  covered by an already-published version is answered "satisfied" without
  creating a lease.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS shards (
    shard_id            TEXT PRIMARY KEY,
    accepted_version    INTEGER NOT NULL,
    published_version   INTEGER NOT NULL DEFAULT -1,
    published_path      TEXT,
    published_size      INTEGER,
    published_sha256    TEXT,
    updated_ms          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    request_id          TEXT PRIMARY KEY,
    shard_id            TEXT NOT NULL,
    version             INTEGER NOT NULL,
    satisfied_by        INTEGER,
    created_ms          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS leases (
    shard_id            TEXT PRIMARY KEY,
    token               TEXT NOT NULL UNIQUE,
    version             INTEGER NOT NULL,
    worker_id           TEXT NOT NULL,
    expires_ms          INTEGER NOT NULL,
    created_ms          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key                 TEXT PRIMARY KEY,
    value               TEXT NOT NULL
);

/*
 * One row per build attempt (a claim == an attempt, identified by the lease
 * token).  ``outcome`` is only ever changed by queue-side lease/commit
 * transitions, never by worker-reported events, so a late backfill can append
 * history without mutating a finished attempt's terminal state.
 */
CREATE TABLE IF NOT EXISTS attempts (
    attempt_id          TEXT PRIMARY KEY,
    shard_id            TEXT NOT NULL,
    version             INTEGER NOT NULL,
    worker_id           TEXT NOT NULL,
    outcome             TEXT NOT NULL,
    created_ms          INTEGER NOT NULL,
    updated_ms          INTEGER NOT NULL
);

/*
 * Append-only timeline.  ``seq`` is a durable AUTOINCREMENT cursor: after a
 * queue restart, readers resume from the last seq they saw and never miss or
 * re-read events, including stages backfilled by workers during the outage.
 * ``event_ms`` is when the event happened (worker clock for worker events),
 * ``recorded_ms`` is when the queue persisted it, so late reports are visible
 * as such.
 */
CREATE TABLE IF NOT EXISTS attempt_events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt_id          TEXT NOT NULL,
    shard_id            TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    event_ms            INTEGER NOT NULL,
    recorded_ms         INTEGER NOT NULL,
    source              TEXT NOT NULL,
    payload             TEXT
);

CREATE INDEX IF NOT EXISTS idx_events_shard_seq
    ON attempt_events(shard_id, seq);
CREATE INDEX IF NOT EXISTS idx_events_attempt_seq
    ON attempt_events(attempt_id, seq);
"""

BUSY_TIMEOUT_MS = 30_000


def now_ms() -> int:
    return int(time.time() * 1000)


class Store:
    """Thread- and process-safe SQLite store.

    Each thread gets its own connection (SQLite connections are not safe to
    share across threads by default).  ``fork`` is handled by discarding
    inherited connections in the child via the pid guard.
    """

    def __init__(self, db_path: str):
        self.db_path = os.path.abspath(db_path)
        self._local = threading.local()
        self._pid = os.getpid()
        self._init_schema()

    # -- connections -----------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=BUSY_TIMEOUT_MS / 1000,
            isolation_level=None,  # explicit transaction control
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def conn(self) -> sqlite3.Connection:
        if getattr(self, "_pid", None) != os.getpid():
            # Forked child: inherited connections are unsafe to reuse.
            self._local = threading.local()
            self._pid = os.getpid()
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect()
            self._local.conn = conn
        return conn

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Serialised write transaction (BEGIN IMMEDIATE)."""
        conn = self.conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    @contextmanager
    def read_tx(self) -> Iterator[sqlite3.Connection]:
        """Consistent read snapshot.

        A deferred ``BEGIN`` is used: SQLite only pins the snapshot once the
        first statement runs, and the transaction is closed even if the body
        raises (e.g. NotFound computed from a row).
        """
        conn = self.conn()
        conn.execute("BEGIN")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    # -- setup -----------------------------------------------------------
    def _init_schema(self) -> None:
        conn = self.conn()
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', '1')"
        )

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None


class QueueError(Exception):
    """Legacy alias kept for compatibility."""


def file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_publish(
    src_tmp: str, dest_dir: str, shard_id: str, version: int, tag: str
) -> tuple[str, int, str]:
    """Move a finished temp file into the published store atomically.

    The destination name is unique per lease attempt (``tag``) so that a late
    commit that lost its lease can never overwrite or delete a file published
    by the worker that took the shard over.
    """
    os.makedirs(dest_dir, exist_ok=True)
    final = os.path.join(dest_dir, f"{shard_id}-v{version}-{tag}.idx")
    os.replace(src_tmp, final)
    # fsync directory so the rename is durable across crashes.
    try:
        dfd = os.open(dest_dir, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass
    return final, os.path.getsize(final), file_sha256(final)


def fsync_file(path: str) -> None:
    with open(path, "rb") as f:
        os.fsync(f.fileno())
