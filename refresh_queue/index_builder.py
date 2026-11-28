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
    """Merge sorted runs, summing frequencies of identical (term, doc)."""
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
    on_stage: Callable[[str, str, dict], None] | None = None,
) -> BuildStats:
    """Build the index for ``(shard_id, version)`` into ``out_path``.

    At no point does the in-memory write buffer exceed ``chunk_size`` postings.
    ``on_stage(phase, stage, payload)`` (when given) marks the three visible
    build phases — ``read_source``, ``merge`` and ``write_blocks`` — each with
    an ``enter`` and ``exit`` call, so a worker can publish a stage timeline.
    """
    def stage(phase: str, name: str, payload: dict | None = None) -> None:
        if on_stage is not None:
            on_stage(phase, name, payload or {})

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
        stage("enter", "read_source", {"chunk_size": chunk_size})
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
        stage("exit", "read_source", {"source_docs": stats.source_docs})
        stats.runs = len(runs)
        stage("enter", "merge", {"runs": stats.runs})
        runs = _reduce_runs(runs, workdir, counter)
        stage("exit", "merge", {"runs": len(runs)})
        stage("enter", "write_blocks", {"chunk_size": chunk_size})
        _write_final(
            _merge_aggregate(runs) if runs else iter(()),
            out_path,
            shard_id,
            version,
            chunk_size,
            stats,
        )
        stage("exit", "write_blocks", {
            "blocks": stats.blocks,
            "postings": stats.postings,
            "bytes_written": stats.bytes_written,
        })
    finally:
        for p in runs:
            try:
                os.unlink(p)
            except OSError:
                pass
    return stats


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
