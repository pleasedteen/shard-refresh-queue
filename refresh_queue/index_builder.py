"""Index construction.

The builder is deliberately memory-bounded: it never keeps the full index in
memory.  Source documents are tokenised into postings which are accumulated in
a buffer of at most ``chunk_size`` postings, sorted, and spilled to a temporary
run file.  The runs are then k-way merged (in several passes if there are many)
into the final block-structured index file.

File format (``RQIDX1``)::

    magic       7 bytes  b"RQIDX1\\n"
    block 0     <block bytes>
    block 1     ...
    footer      UTF-8 JSON line: format/shards/version/blocks/postings
    trailer     16 bytes: <Q footer_length><Q magic_int>

A block is a newline-separated list of compact JSON postings
``["term", "doc_id", frequency]`` sorted by (term, doc_id).  Blocks are capped
at ``chunk_size`` postings, which also caps the builder's write buffer.  The
block directory in the footer allows a reader to stream the complete index
block by block without loading it all.
"""

from __future__ import annotations

import heapq
import json
import os
import re
import struct
import uuid
from dataclasses import dataclass, field
from typing import Callable, Iterable, Iterator

MAGIC = b"RQIDX1\n"
MAGIC_INT = 0x3158444951  # "QIDX1" little-endian-ish marker
TRAILER = struct.Struct("<QQ")
DEFAULT_CHUNK_SIZE = 4096
MAX_FAN_IN = 16

_WORD_RE = re.compile(r"[a-z0-9]+")
Posting = tuple[str, str, int]


class SourceVersionMissing(FileNotFoundError):
    pass


@dataclass
class BuildStats:
    postings: int = 0
    blocks: int = 0
    runs: int = 0
    max_buffer_postings: int = 0
    bytes_written: int = 0
    source_docs: int = 0
    resumed_docs: int = 0
    resumed_batches: int = 0
    docs_read: int = 0
    confirmed_batches: int = 0


@dataclass
class SourceDoc:
    doc_id: str
    text: str


def tokenize(text: str) -> list[str]:
    return _WORD_RE.findall(text.lower())


def source_version_dir(source_root: str, shard_id: str, version: int) -> str:
    return os.path.join(source_root, shard_id, f"v{version}")


def iter_source_docs(source_root: str, shard_id: str, version: int) -> Iterator[SourceDoc]:
    vdir = source_version_dir(source_root, shard_id, version)
    if not os.path.isdir(vdir):
        raise SourceVersionMissing(
            f"source for shard {shard_id!r} version {version} not found at {vdir}"
        )
    for name in sorted(os.listdir(vdir)):
        if not name.endswith(".jsonl"):
            continue
        with open(os.path.join(vdir, name), "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                yield SourceDoc(str(rec["id"]), str(rec.get("text", "")))


def count_source_docs(source_root: str, shard_id: str, version: int) -> int:
    """Total number of source records for a version (the batching universe)."""
    return sum(1 for _ in iter_source_docs(source_root, shard_id, version))


def _doc_postings(doc: SourceDoc) -> Iterator[Posting]:
    freq: dict[str, int] = {}
    for term in tokenize(doc.text):
        freq[term] = freq.get(term, 0) + 1
    for term, count in freq.items():
        yield (term, doc.doc_id, count)


def _write_run(path: str, postings: list[Posting]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        for term, doc, freq in postings:
            f.write(json.dumps([term, doc, freq], separators=(",", ":")))
            f.write("\n")


def _iter_run(path: str) -> Iterator[Posting]:
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            term, doc, freq = json.loads(line)
            yield (term, doc, freq)


def _merge_aggregate(paths: list[str]) -> Iterator[Posting]:
    """Merge sorted runs, summing frequencies of identical (term, doc).

    All equal keys emitted by the k-way merge are folded into one posting:
    comparing only against the immediately previous item would lose the third
    and later occurrences, leaving duplicate keys for the reader to trip over.
    """
    if not paths:
        return
    merged = heapq.merge(*[_iter_run(p) for p in paths], key=lambda p: (p[0], p[1]))
    cur: Posting | None = None
    for term, doc, freq in merged:
        if cur is not None and cur[0] == term and cur[1] == doc:
            cur = (term, doc, cur[2] + freq)
        else:
            if cur is not None:
                yield cur
            cur = (term, doc, freq)
    if cur is not None:
        yield cur


def _reduce_runs(runs: list[str], workdir: str, counter: list) -> list[str]:
    """Multi-pass merge so we never open more than MAX_FAN_IN run files."""
    while len(runs) > MAX_FAN_IN:
        new_runs: list[str] = []
        for i in range(0, len(runs), MAX_FAN_IN):
            group = runs[i : i + MAX_FAN_IN]
            if len(group) == 1:
                new_runs.append(group[0])
                continue
            counter[1] += 1
            out = os.path.join(workdir, f"mrow-{counter[0]}-{counter[1]}.jsonl")
            with open(out, "w", encoding="utf-8") as f:
                for term, doc, freq in _merge_aggregate(group):
                    f.write(json.dumps([term, doc, freq], separators=(",", ":")))
                    f.write("\n")
            for p in group:
                try:
                    os.unlink(p)
                except OSError:
                    pass
            new_runs.append(out)
        runs = new_runs
    return runs


def _write_final(
    merged: Iterator[Posting],
    out_path: str,
    shard_id: str,
    version: int,
    chunk_size: int,
    stats: BuildStats,
) -> None:
    blocks: list[dict[str, int]] = []
    buf: list[Posting] = []
    with open(out_path, "wb") as f:
        f.write(MAGIC)
        offset = len(MAGIC)

        def flush() -> None:
            nonlocal offset
            if not buf:
                return
            body = "".join(
                json.dumps([t, d, n], separators=(",", ":")) + "\n" for t, d, n in buf
            ).encode("utf-8")
            f.write(body)
            blocks.append({"offset": offset, "length": len(body), "count": len(buf)})
            offset += len(body)
            stats.postings += len(buf)
            buf.clear()

        for posting in merged:
            buf.append(posting)
            if len(buf) > stats.max_buffer_postings:
                stats.max_buffer_postings = len(buf)
            if len(buf) >= chunk_size:
                flush()
        flush()

        footer = {
            "format": "rqidx1",
            "shard_id": shard_id,
            "version": version,
            "postings": stats.postings,
            "blocks": blocks,
        }
        footer_bytes = json.dumps(footer, separators=(",", ":")).encode("utf-8")
        f.write(footer_bytes)
        f.write(TRAILER.pack(len(footer_bytes), MAGIC_INT))
        stats.blocks = len(blocks)
        stats.bytes_written = f.tell()


def build_index(
    source_root: str,
    shard_id: str,
    version: int,
    out_path: str,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    on_progress: Callable[[int], None] | None = None,
) -> BuildStats:
    """Build the index for ``(shard_id, version)`` into ``out_path``.

    At no point does the in-memory write buffer exceed ``chunk_size`` postings.
    """
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    workdir = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(workdir, exist_ok=True)
    stats = BuildStats()
    runs: list[str] = []
    counter = [uuid.uuid4().hex[:8], 0]
    buf: list[Posting] = []

    def spill() -> None:
        if not buf:
            return
        buf.sort(key=lambda p: (p[0], p[1]))
        counter[1] += 1
        run = os.path.join(workdir, f"run-{counter[0]}-{counter[1]}.jsonl")
        _write_run(run, buf)
        runs.append(run)
        buf.clear()

    try:
        for doc in iter_source_docs(source_root, shard_id, version):
            stats.source_docs += 1
            if on_progress is not None:
                on_progress(stats.source_docs)
            for posting in _doc_postings(doc):
                buf.append(posting)
                if len(buf) > stats.max_buffer_postings:
                    stats.max_buffer_postings = len(buf)
                if len(buf) >= chunk_size:
                    spill()
        spill()
        stats.runs = len(runs)
        runs = _reduce_runs(runs, workdir, counter)
        _write_final(
            _merge_aggregate(runs) if runs else iter(()),
            out_path,
            shard_id,
            version,
            chunk_size,
            stats,
        )
    finally:
        for p in runs:
            try:
                os.unlink(p)
            except OSError:
                pass
    return stats


# ----------------------------------------------------------------------
# Resumable, queue-acked batched construction
# ----------------------------------------------------------------------
@dataclass
class BatchProgress:
    """Passed to the worker after one source-record batch is on disk."""

    batch_index: int       # 0-based position of the batch in the source
    docs_in_batch: int
    docs_done: int         # source records processed through this batch
    total_docs: int
    run_path: str          # staging file holding the batch's sorted postings


def _reduce_runs_named(
    runs: list[str],
    workdir: str,
    prefix: str,
    tag: str,
    delete_inputs: bool,
) -> list[str]:
    """Multi-pass fan-in-limited merge with explicit, token-prefixed names.

    Unlike :func:`_reduce_runs`, the resumable path never deletes its inputs
    inside the merge: confirmed batch runs must survive a crash anywhere before
    the final commit.  Every intermediate file is prefixed with the lease token
    so the queue's orphan reaper can remove it if the lease dies.
    """
    counter = 0
    while len(runs) > MAX_FAN_IN:
        new_runs: list[str] = []
        for i in range(0, len(runs), MAX_FAN_IN):
            group = runs[i : i + MAX_FAN_IN]
            if len(group) == 1:
                new_runs.append(group[0])
                continue
            counter += 1
            out = os.path.join(workdir, f"{prefix}-mrow-{tag}-{counter}.jsonl")
            with open(out, "w", encoding="utf-8") as f:
                for term, doc, freq in _merge_aggregate(group):
                    f.write(json.dumps([term, doc, freq], separators=(",", ":")))
                    f.write("\n")
            if delete_inputs:
                for p in group:
                    try:
                        os.unlink(p)
                    except OSError:
                        pass
            new_runs.append(out)
        runs = new_runs
    return runs


def build_index_resumable(
    source_root: str,
    shard_id: str,
    version: int,
    out_path: str,
    *,
    token_prefix: str,
    staging_dir: str,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    batch_size: int = 1000,
    start_docs: int = 0,
    confirmed_runs: list[str] | None = None,
    on_doc: Callable[[int], None] | None = None,
    on_batch: Callable[[BatchProgress], None] | None = None,
) -> BuildStats:
    """Build an index in source-record batches with durable resume points.

    The source is read in order and split into batches of ``batch_size``
    records.  Each batch is tokenised into a memory buffer bounded by
    ``chunk_size`` (spilled into per-batch chunk files) and then merged into a
    single sorted run file named deterministically from the batch index.  When
    the run file is durable, ``on_batch`` is invoked; the worker asks the queue
    to confirm the batch, and only queue-acked batches become resume points.

    On resume the first ``start_docs`` records are skipped and the already
    confirmed run files are reused verbatim, so at most the single
    in-flight (never-acked) batch is re-read.  The final k-way merge and block
    layout are identical to :func:`build_index`, hence the postings of a
    resumed index are exactly those of a one-shot build.
    """
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    staging_dir = os.path.abspath(staging_dir)
    os.makedirs(staging_dir, exist_ok=True)
    total_docs = count_source_docs(source_root, shard_id, version)
    if start_docs > total_docs:
        raise ValueError(
            f"resume point {start_docs} is past the source size {total_docs}"
        )
    stats = BuildStats(source_docs=total_docs)
    stats.resumed_docs = start_docs
    stats.docs_read = 0
    # Defensive copy: the caller's list must never be mutated by the builder.
    confirmed = [os.path.abspath(p) for p in (confirmed_runs or [])]
    stats.resumed_batches = len(confirmed)
    stats.confirmed_batches = len(confirmed)
    runs: list[str] = list(confirmed)

    # A previous attempt of *this* lease may have died between writing a batch
    # run and the queue confirming it.  Only files carrying this attempt's token
    # prefix are candidates, and the explicitly confirmed runs (which may carry
    # a previous same-version lease's prefix — that is the whole point of
    # takeover resume) are always preserved.  Files belonging to other attempts
    # are left untouched: the queue's orphan reaper owns their lifecycle.
    keep_names = {os.path.basename(p) for p in confirmed}
    try:
        for name in os.listdir(staging_dir):
            if not name.startswith(token_prefix + "-") or not name.endswith(".jsonl"):
                continue
            if name in keep_names:
                continue
            try:
                os.unlink(os.path.join(staging_dir, name))
            except OSError:
                pass
    except OSError:
        pass

    tag = uuid.uuid4().hex[:8]
    buf: list[Posting] = []
    chunk_paths: list[str] = []
    chunk_seq = 0
    docs_in_batch = 0
    doc_ordinal = 0          # 0-based position in the source
    # The resume point is a doc count, while batch files are named by their
    # 0-based batch index, which must continue after the confirmed batches
    # (never recompute it from start_docs: a mid-batch crash resumes inside a
    # batch whose index is already known).
    batch_index = len(confirmed)

    def spill_chunk() -> None:
        nonlocal chunk_seq
        if not buf:
            return
        buf.sort(key=lambda p: (p[0], p[1]))
        chunk_seq += 1
        path = os.path.join(
            staging_dir,
            f"{token_prefix}-b{batch_index:08d}-c{chunk_seq:06d}.jsonl",
        )
        _write_run(path, buf)
        chunk_paths.append(path)
        buf.clear()

    def finish_batch() -> None:
        nonlocal chunk_paths, chunk_seq, docs_in_batch
        idx = batch_index
        run_path = os.path.join(
            staging_dir, f"{token_prefix}-b{idx:08d}.jsonl"
        )
        # Flush whatever remains in the buffer first: the branch below must
        # never assume a single spill already holds the whole batch (a batch
        # boundary can land with one chunk on disk *and* a non-empty buffer).
        spill_chunk()
        if len(chunk_paths) == 1:
            # A single sorted chunk already has the final shape; move it into
            # place deterministically so retries overwrite the same name.
            os.replace(chunk_paths[0], run_path)
        else:
            with open(run_path, "w", encoding="utf-8") as f:
                for term, doc, freq in _merge_aggregate(chunk_paths):
                    f.write(json.dumps([term, doc, freq], separators=(",", ":")))
                    f.write("\n")
            for p in chunk_paths:
                try:
                    os.unlink(p)
                except OSError:
                    pass
        chunk_paths = []
        chunk_seq = 0
        fsync_run(run_path)
        runs.append(run_path)
        if on_batch is not None:
            on_batch(
                BatchProgress(
                    batch_index=idx,
                    docs_in_batch=docs_in_batch,
                    docs_done=doc_ordinal,
                    total_docs=total_docs,
                    run_path=run_path,
                )
            )
        stats.confirmed_batches += 1
        docs_in_batch = 0

    try:
        for doc in iter_source_docs(source_root, shard_id, version):
            if doc_ordinal < start_docs:
                doc_ordinal += 1
                continue
            stats.docs_read += 1
            if on_doc is not None:
                on_doc(doc_ordinal + 1)
            for posting in _doc_postings(doc):
                buf.append(posting)
                if len(buf) > stats.max_buffer_postings:
                    stats.max_buffer_postings = len(buf)
                if len(buf) >= chunk_size:
                    spill_chunk()
            docs_in_batch += 1
            doc_ordinal += 1
            if docs_in_batch >= batch_size:
                finish_batch()
                batch_index += 1
        if docs_in_batch:
            finish_batch()
            batch_index += 1

        stats.runs = len(runs)
        # Fan-in-limited reduction without deleting confirmed inputs.
        merged_runs = _reduce_runs_named(
            runs, staging_dir, token_prefix, tag, delete_inputs=False
        )
        _write_final(
            _merge_aggregate(merged_runs) if merged_runs else iter(()),
            out_path,
            shard_id,
            version,
            chunk_size,
            stats,
        )
        # The immutable index now contains every posting, so this attempt's
        # merge intermediates are no longer needed.  The confirmed batch runs
        # are intentionally kept until the queue purges them at commit.
        mrow_prefix = f"{token_prefix}-mrow-{tag}-"
        for name in os.listdir(staging_dir):
            if name.startswith(mrow_prefix) and name.endswith(".jsonl"):
                try:
                    os.unlink(os.path.join(staging_dir, name))
                except OSError:
                    pass
    finally:
        # Only un-acked chunk spills are ours to delete; confirmed run files are
        # garbage-collected by the queue (commit purge or orphan reaping) so
        # progress remains reusable after a crash.
        for p in chunk_paths:
            try:
                os.unlink(p)
            except OSError:
                pass
    return stats


def fsync_run(path: str) -> None:
    """Durably flush a batch run file before asking the queue to confirm it."""
    with open(path, "rb") as f:
        os.fsync(f.fileno())


# ----------------------------------------------------------------------
# Reading
# ----------------------------------------------------------------------
@dataclass
class IndexReader:
    path: str
    footer: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        size = os.path.getsize(self.path)
        if size < len(MAGIC) + TRAILER.size:
            raise ValueError("index file too short")
        with open(self.path, "rb") as f:
            f.seek(-TRAILER.size, os.SEEK_END)
            flen, magic = TRAILER.unpack(f.read(TRAILER.size))
            if magic != MAGIC_INT:
                raise ValueError("bad index trailer magic")
            f.seek(-TRAILER.size - flen, os.SEEK_END)
            self.footer = json.loads(f.read(flen).decode("utf-8"))

    @property
    def version(self) -> int:
        return int(self.footer["version"])

    @property
    def shard_id(self) -> str:
        return str(self.footer["shard_id"])

    @property
    def count(self) -> int:
        return int(self.footer["postings"])

    def iter_postings(self) -> Iterator[Posting]:
        with open(self.path, "rb") as f:
            for block in self.footer["blocks"]:
                f.seek(int(block["offset"]))
                raw = f.read(int(block["length"]))
                for line in raw.splitlines():
                    if line:
                        t, d, n = json.loads(line)
                        yield (t, d, int(n))

    def all_postings(self) -> list[Posting]:
        return list(self.iter_postings())


def read_index(path: str) -> tuple[dict, list[Posting]]:
    reader = IndexReader(path)
    return reader.footer, reader.all_postings()
