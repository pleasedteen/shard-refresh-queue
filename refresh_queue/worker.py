"""Worker process: claims shards, rebuilds indexes, commits results.

A worker holds at most one lease at a time.  While a build is running, a
heartbeat thread renews the lease every ``ttl/3``.  If renewal fails (lease
taken over because this process stalled past the deadline) the build is marked
lost and its result is discarded at commit time.

Workers are completely independent processes: they talk to the queue only over
HTTP.  A worker that is paused (or hard-killed) therefore never prevents other
workers from claiming other shards, renewing their own leases, or committing.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field

from .client import ClientError, QueueClient
from .index_builder import BatchProgress, BuildStats, build_index_resumable


@dataclass
class WorkerConfig:
    url: str
    source_root: str
    staging_root: str
    worker_id: str = field(default_factory=lambda: f"w-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    chunk_size: int = 4096
    batch_size: int = 1000
    job_limit: int | None = None
    idle_timeout_s: float = 30.0
    pause_dir: str | None = None
    build_delay_ms: float = 0.0
    drain: bool = False
    report_file: str | None = None


@dataclass
class WorkerReport:
    worker_id: str
    published: list[dict] = field(default_factory=list)
    rejected_commits: int = 0
    released_lost: int = 0

    def as_dict(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "published": self.published,
            "rejected_commits": self.rejected_commits,
            "released_lost": self.released_lost,
        }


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
        self.client = QueueClient(cfg.url)
        self.stats = WorkerReport(worker_id=cfg.worker_id)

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
        return self.stats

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
        try:
            with _Heartbeat(self.client, token, self._leased_ttl_ms()) as hb:
                # Resume point: whatever the queue has durably confirmed for
                # this lease's pinned (shard, version).  On a same-version
                # takeover or a queue restart the confirmed batches are reused
                # verbatim, so at most the single unconfirmed in-flight batch is
                # re-read.  A newer pinned version has no matching row -> start
                # at zero and read only the new version's source.
                progress = self.client.get_progress(token)
                start_docs = int(progress["confirmed_docs"]) if progress else 0
                confirmed_runs = list(progress["runs"]) if progress else []

                def on_doc(_n: int) -> None:
                    if self.cfg.build_delay_ms:
                        time.sleep(self.cfg.build_delay_ms / 1000.0)
                    if not self._wait_if_paused(shard_id, hb):
                        raise _LeaseLostDuringBuild()

                def on_batch(bp: BatchProgress) -> None:
                    if hb.lost.is_set():
                        raise _LeaseLostDuringBuild()
                    # A pause marker arriving between batches holds the build
                    # here (heartbeats continue) without discarding the already
                    # queue-confirmed progress.
                    if not self._wait_if_paused(shard_id, hb):
                        raise _LeaseLostDuringBuild()
                    # The queue is the sole authority on confirmed progress.
                    # An expired/taken-over lease gets 410 here: its batch can
                    # neither advance progress nor ever be published.
                    acked = self.client.confirm_progress(
                        token,
                        bp.batch_index,
                        bp.docs_done,
                        bp.total_docs,
                        bp.run_path,
                    )
                    # Re-sync with the queue's view so an idempotent retry never
                    # desynchronises the local builder from the durable state.
                    if acked["confirmed_docs"] < bp.docs_done:
                        raise _LeaseLostDuringBuild()

                stats: BuildStats = build_index_resumable(
                    self.cfg.source_root,
                    shard_id,
                    version,
                    staged,
                    token_prefix=token[:8],
                    staging_dir=self.cfg.staging_root,
                    chunk_size=self.cfg.chunk_size,
                    batch_size=self.cfg.batch_size,
                    start_docs=start_docs,
                    confirmed_runs=confirmed_runs,
                    on_doc=on_doc,
                    on_batch=on_batch,
                )
                lost = hb.lost.is_set()
                if not lost:
                    result = self.client.commit(token, staged)
                    self.stats.published.append(
                        {
                            "worker": self.cfg.worker_id,
                            "shard_id": shard_id,
                            "version": version,
                            "status": result.get("status"),
                            "published_version": result.get("published_version"),
                            "postings": stats.postings,
                            "blocks": stats.blocks,
                            "max_buffer_postings": stats.max_buffer_postings,
                            "total_docs": stats.source_docs,
                            "docs_read": stats.docs_read,
                            "resumed_docs": stats.resumed_docs,
                            "resumed_batches": stats.resumed_batches,
                            "confirmed_batches": stats.confirmed_batches,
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
            lost = True
        finally:
            if lost:
                self.stats.released_lost += 1
                # Only the uncommitted final artifact is ours to remove.
                # Confirmed batch runs belong to the queue's build_progress and
                # must survive so the next same-version attempt can resume them;
                # the queue reaps them when the lease is reclaimed or committed.
                try:
                    if os.path.exists(staged):
                        os.unlink(staged)
                except OSError:
                    pass
                try:
                    self.client.release(token)
                except Exception:
                    pass
