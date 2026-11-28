"""Worker process: claims shards, rebuilds indexes, commits results.

A worker holds at most one lease at a time.  While a build is running, a
heartbeat thread renews the lease every ``ttl/3``.  If renewal fails (lease
taken over because this process stalled past the deadline) the build is marked
lost and its result is discarded at commit time.

Stage reporting (read-source / merge / write-blocks) runs on a *separate*
reporter thread with a bounded in-memory spool.  If the reporting channel is
stuck — the queue is down, or the HTTP call hangs — the build, the heartbeat,
commit and the next claim all keep working.  Reports stay spooled (oldest are
dropped only if the spool overflows) and are flushed, with their original
timestamps, as soon as the channel recovers; the queue then backfills them
into the attempt's history.

Workers are completely independent processes: they talk to the queue only over
HTTP.  A worker that is paused (or hard-killed) therefore never prevents other
workers from claiming other shards, renewing their own leases, or committing.
"""

from __future__ import annotations

import json
import os
import queue as queue_mod
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field

from .client import ClientError, QueueClient
from .index_builder import BuildStats, build_index


# Bounded spool: a long queue outage cannot make the worker grow without limit.
MAX_PENDING_EVENTS = 4096
REPORT_BATCH = 64
REPORT_TIMEOUT_S = 2.5
REPORT_RETRY_S = 0.3


@dataclass
class WorkerConfig:
    url: str
    source_root: str
    staging_root: str
    worker_id: str = field(default_factory=lambda: f"w-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    chunk_size: int = 4096
    job_limit: int | None = None
    idle_timeout_s: float = 30.0
    pause_dir: str | None = None
    build_delay_ms: float = 0.0
    drain: bool = False
    report_file: str | None = None
    # When set, the worker re-reads the queue URL from this file after every
    # failed request, so a queue restart on a new port is followed transparently.
    url_file: str | None = None


def _make_url_provider(url: str, url_file: str | None):
    if not url_file:
        return None

    def provider() -> str:
        try:
            with open(url_file, "r", encoding="utf-8") as f:
                return str(json.load(f)["url"])
        except (OSError, ValueError, KeyError):
            return url

    return provider


@dataclass
class WorkerReport:
    worker_id: str
    published: list[dict] = field(default_factory=list)
    rejected_commits: int = 0
    released_lost: int = 0
    stage_events_sent: int = 0
    stage_events_dropped: int = 0

    def as_dict(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "published": self.published,
            "rejected_commits": self.rejected_commits,
            "released_lost": self.released_lost,
            "stage_events_sent": self.stage_events_sent,
            "stage_events_dropped": self.stage_events_dropped,
        }


class _StageReporter:
    """Background, failure-tolerant timeline reporter.

    Producers call :meth:`report` which only enqueues; a dedicated daemon
    thread performs the HTTP work with its own short-timeout client, so a
    blocked or dead queue never stalls the build thread or the heartbeat.
    Failed batches go back to the head of the spool and are retried, which is
    how events generated during an outage get backfilled afterwards.
    """

    def __init__(self, url: str, stats: WorkerReport, url_provider=None):
        self._client = QueueClient(url, timeout=REPORT_TIMEOUT_S,
                                   url_provider=url_provider)
        self._stats = stats
        self._q: queue_mod.Queue[tuple[str, dict] | None] = queue_mod.Queue(
            maxsize=MAX_PENDING_EVENTS
        )
        self._closing = threading.Event()
        self._thread = threading.Thread(target=self._run, name="stage-reporter", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def report(self, attempt_id: str, event: dict) -> None:
        try:
            self._q.put_nowait((attempt_id, event))
        except queue_mod.Full:
            # The channel has been unavailable for too long: shed oldest
            # history rather than blocking the build.  Count it for visibility.
            try:
                self._q.get_nowait()
                self._stats.stage_events_dropped += 1
                self._q.put_nowait((attempt_id, event))
            except (queue_mod.Empty, queue_mod.Full):
                self._stats.stage_events_dropped += 1

    def _run(self) -> None:
        parked: tuple[str, dict] | None = None
        while True:
            if parked is not None:
                attempt_id, first = parked
                parked = None
            else:
                item = self._q.get()
                if item is None:
                    return
                attempt_id, first = item
            batch = [first]
            # Drain further events for the same attempt into one request.
            while len(batch) < REPORT_BATCH:
                try:
                    nxt = self._q.get_nowait()
                except queue_mod.Empty:
                    break
                if nxt is None:
                    # Shutdown requested: flush the current batch first.
                    self._flush_with_retry(attempt_id, batch)
                    return
                aid, ev = nxt
                if aid != attempt_id:
                    # A worker handles one lease at a time, but stay correct if
                    # two attempts ever interleave: park the foreign event.
                    parked = nxt
                    break
                batch.append(ev)
            self._flush_with_retry(attempt_id, batch)

    def _flush_with_retry(self, attempt_id: str, batch: list[dict]) -> None:
        backoff = REPORT_RETRY_S
        while not self._closing.is_set():
            try:
                self._client.report_events(attempt_id, batch)
                self._stats.stage_events_sent += len(batch)
                return
            except ClientError as e:
                if e.status in (404, 409):
                    # Attempt is unknown or the payload is invalid: retrying
                    # cannot help, drop the batch and move on.
                    sys.stderr.write(
                        f"[stage-reporter] {attempt_id} reports refused: {e}\n"
                    )
                    self._stats.stage_events_dropped += len(batch)
                    return
                # 5xx / 429 etc: transient, retry with backoff.
            except Exception:
                # Network error / queue restarted: retry until the worker
                # shuts down; events stay spooled and get backfilled.
                pass
            if self._closing.wait(min(backoff, 1.0)):
                break
            backoff = min(backoff * 1.5, 2.0)
        # Shutting down with an undeliverable backlog: count and let go.
        self._stats.stage_events_dropped += len(batch)

    def close(self) -> None:
        # Give queued reports a bounded grace period to flush, then stop.  A
        # dead or stuck channel must never delay worker shutdown.
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline and not self._q.empty():
            time.sleep(0.05)
        self._closing.set()
        try:
            self._q.put_nowait(None)
        except queue_mod.Full:
            pass
        self._thread.join(timeout=4.0)


class _Heartbeat:
    def __init__(self, client: QueueClient, token: str, ttl_ms: int):
        self.client = client
        self.token = token
        self.interval = max(0.05, ttl_ms / 3000.0)
        self.lost = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=2.0)

    def _run(self):
        while not self._stop.wait(self.interval):
            try:
                self.client.renew(self.token)
            except ClientError as e:
                if e.status in (410, 404):
                    self.lost.set()
                    return
            except Exception:
                # Transient networking issue: keep trying until lease expiry.
                continue


class _LeaseLostDuringBuild(Exception):
    pass


class Worker:
    def __init__(self, cfg: WorkerConfig):
        self.cfg = cfg
        provider = _make_url_provider(cfg.url, cfg.url_file)
        self.client = QueueClient(cfg.url, url_provider=provider)
        self.stats = WorkerReport(worker_id=cfg.worker_id)
        self.reporter = _StageReporter(cfg.url, self.stats, url_provider=provider)
        self.reporter.start()

    def _leased_ttl_ms(self) -> int:
        health = self.client.health()
        return int(health.get("lease_ttl_ms", 5000))

    def _wait_if_paused(self, shard_id: str, heartbeat: _Heartbeat) -> bool:
        """Block while ``<pause_dir>/<shard>.pause`` exists (heartbeat continues).

        Returns False if the lease was lost while waiting, meaning the partial
        build is worthless and must not be committed.
        """
        if not self.cfg.pause_dir:
            return True
        marker = os.path.join(self.cfg.pause_dir, f"{shard_id}.pause")
        announced = False
        while os.path.exists(marker):
            if heartbeat.lost.is_set():
                return False
            if not announced:
                sys.stderr.write(f"[{self.cfg.worker_id}] paused on {shard_id}\n")
                announced = True
            time.sleep(0.02)
        return not heartbeat.lost.is_set()

    def _flush_report(self) -> None:
        """Atomically persist the current report so a killed worker still leaves
        evidence of what it published."""
        if not self.cfg.report_file:
            return
        tmp = self.cfg.report_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.stats.as_dict(), f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.cfg.report_file)

    def run(self) -> WorkerReport:
        self._flush_report()
        deadline = time.monotonic() + self.cfg.idle_timeout_s
        jobs = 0
        try:
            while True:
                if self.cfg.job_limit is not None and jobs >= self.cfg.job_limit:
                    break
                if time.monotonic() > deadline:
                    break
                try:
                    lease = self.client.claim(self.cfg.worker_id)
                except Exception as e:  # server down / transient error
                    sys.stderr.write(f"[{self.cfg.worker_id}] claim failed: {e}\n")
                    time.sleep(0.2)
                    continue
                if lease is None:
                    if self.cfg.drain:
                        break
                    time.sleep(0.1)
                    continue
                deadline = time.monotonic() + self.cfg.idle_timeout_s
                jobs += 1
                self._run_lease(lease)
                self._flush_report()
        finally:
            self.reporter.close()
        return self.stats

    def _commit_with_retry(self, token: str, staged: str) -> dict:
        """Commit, retrying only transient network/5xx failures.

        A stuck or restarting queue must not cost the build its publication:
        while the retry loop sleeps, the heartbeat thread keeps the lease
        alive, and stage reporting continues on its own thread.  Definitive
        answers (410/409/404/422) are returned immediately.
        """
        backoff = 0.1
        deadline = time.monotonic() + 30.0
        while True:
            try:
                return self.client.commit(token, staged)
            except ClientError as e:
                if e.status in (410, 404, 409, 422):
                    raise
                if time.monotonic() >= deadline:
                    raise
                sys.stderr.write(
                    f"[{self.cfg.worker_id}] commit transient {e.status}, retrying\n"
                )
            except Exception as e:
                if time.monotonic() >= deadline:
                    raise
                sys.stderr.write(
                    f"[{self.cfg.worker_id}] commit unreachable ({e}), retrying\n"
                )
            time.sleep(min(backoff, 1.0))
            backoff = min(backoff * 1.5, 1.0)

    def _stage_event(self, phase: str, stage: str, payload: dict) -> dict:
        return {
            "event_type": f"stage_{phase}",
            "event_ms": int(time.time() * 1000),
            "payload": {"stage": stage, **payload},
        }

    def _run_lease(self, lease: dict) -> None:
        token = lease["token"]
        shard_id = lease["shard_id"]
        version = int(lease["version"])
        staged = os.path.join(
            self.cfg.staging_root,
            f"{token[:8]}-{shard_id}-v{version}-{self.cfg.worker_id}.part",
        )
        os.makedirs(self.cfg.staging_root, exist_ok=True)
        lost = False

        def on_stage(phase: str, stage: str, payload: dict) -> None:
            # Reporting only enqueues locally; it can never block the build for
            # longer than an in-memory queue put, and never touches the lease.
            self.reporter.report(token, self._stage_event(phase, stage, payload))

        try:
            with _Heartbeat(self.client, token, self._leased_ttl_ms()) as hb:
                def on_progress(_n: int) -> None:
                    if self.cfg.build_delay_ms:
                        time.sleep(self.cfg.build_delay_ms / 1000.0)
                    if not self._wait_if_paused(shard_id, hb):
                        raise _LeaseLostDuringBuild()

                stats: BuildStats = build_index(
                    self.cfg.source_root,
                    shard_id,
                    version,
                    staged,
                    chunk_size=self.cfg.chunk_size,
                    on_progress=on_progress,
                    on_stage=on_stage,
                )
                lost = hb.lost.is_set()
                if not lost:
                    result = self._commit_with_retry(token, staged)
                    self.stats.published.append(
                        {
                            "worker": self.cfg.worker_id,
                            "shard_id": shard_id,
                            "version": version,
                            "attempt_id": token,
                            "status": result.get("status"),
                            "published_version": result.get("published_version"),
                            "postings": stats.postings,
                            "blocks": stats.blocks,
                            "max_buffer_postings": stats.max_buffer_postings,
                            "completed_ms": int(time.time() * 1000),
                        }
                    )
                    self._flush_report()
                    return
        except _LeaseLostDuringBuild:
            sys.stderr.write(f"[{self.cfg.worker_id}] lease lost during build of {shard_id}\n")
            lost = True
        except ClientError as e:
            if e.status == 410:
                self.stats.rejected_commits += 1
                lost = True
            else:
                sys.stderr.write(f"[{self.cfg.worker_id}] error on {shard_id}: {e}\n")
                lost = True
        except Exception as e:
            sys.stderr.write(f"[{self.cfg.worker_id}] build failed on {shard_id}: {e}\n")
            traceback.print_exc()
            # Distinguish build errors from lease takeover on the timeline.
            # This is worker history only; the attempt outcome stays owned by
            # the queue's lease/commit transitions.
            self.reporter.report(
                token,
                {
                    "event_type": "build_failed",
                    "event_ms": int(time.time() * 1000),
                    "payload": {
                        "error": type(e).__name__,
                        "message": str(e)[:300],
                    },
                },
            )
            self._flush_report()
            lost = True
        finally:
            if lost:
                self.stats.released_lost += 1
                try:
                    if os.path.exists(staged):
                        os.unlink(staged)
                except OSError:
                    pass
                try:
                    self.client.release(token)
                except Exception:
                    pass
