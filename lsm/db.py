"""The storage engine: write path, read path, recovery and compaction.

Write path::

    put/delete -> WAL buffer --(group commit: one PUT per batch)--> wal/<id>
               -> memtable (dict)
    memtable full -> sorted SST in L0 -> new manifest version -> delete old WAL

Read path (newest data first)::

    memtable -> L0 tables (newest first) -> runs in ``levels`` (newer first)

A write is *acknowledged* (durable) once the WAL segment holding it has been
PUT. ``put`` buffers; ``flush_wal`` (or ``sync=True``) makes buffered writes
durable. Batching many writes into one segment is what makes object storage
affordable: S3 bills per request and each PUT costs tens of milliseconds.

Fencing: every object the writer creates (WAL segments, SSTs, manifests) is
created with ``put_if_absent`` under a name that a newer writer would also
claim, so a zombie writer fails instead of corrupting state.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field

from . import manifest as mf
from .manifest import Fenced, Manifest
from .objstore import ObjectExists, ObjectStore
from .sstable import (DEL, PUT, BlockCache, TableMeta, TableReader, build_table,
                      decode_entries, encode_entries)

WAL_PREFIX = "wal/"
SST_PREFIX = "sst/"


def wal_key(i: int) -> str:
    return f"{WAL_PREFIX}{i:020d}"


@dataclass
class Options:
    memtable_bytes: int = 1 << 20          # flush memtable to L0 at this size
    wal_batch_ops: int = 64                # group commit: ops per WAL segment
    block_size: int = 4096
    bloom_bits_per_key: float = 10.0
    block_cache_blocks: int = 256
    compaction: str = "leveled"            # "leveled" | "tiered" | "none"
    l0_trigger: int = 4                    # L0 files before compaction
    target_file_bytes: int = 2 << 20       # output SST size during compaction
    level_base_bytes: int = 8 << 20        # leveled: L1 size limit
    level_ratio: int = 10                  # leveled: size ratio between levels
    tier_min_merge: int = 4                # tiered: runs of similar size to merge
    tier_size_ratio: float = 4.0           # tiered: "similar size" bound


@dataclass
class Stats:
    user_bytes: int = 0         # key+value bytes accepted from the user
    wal_bytes: int = 0
    flush_bytes: int = 0        # memtable -> L0
    compaction_bytes: int = 0   # bytes written by compactions
    compactions: int = 0
    wal_segments: int = 0
    tables_probed: int = 0      # sum over gets of SSTs whose bloom/range was checked
    gets: int = 0
    extra: dict = field(default_factory=dict)

    @property
    def write_amplification(self) -> float:
        if not self.user_bytes:
            return 0.0
        return (self.wal_bytes + self.flush_bytes + self.compaction_bytes) / self.user_bytes


def _newest_per_key(iters, drop_tombstones: bool):
    """K-way merge of sorted entry iterators, keeping only the newest version
    of each key (no snapshots are supported, so older versions are dead)."""
    heap = []
    for idx, it in enumerate(iters):
        it = iter(it)
        e = next(it, None)
        if e is not None:
            heap.append((e[0], -e[1], idx, e, it))
    heapq.heapify(heap)
    last_key = None
    while heap:
        key, _, idx, e, it = heap[0]
        nxt = next(it, None)
        if nxt is None:
            heapq.heappop(heap)
        else:
            heapq.heapreplace(heap, (nxt[0], -nxt[1], idx, nxt, it))
        if key == last_key:
            continue
        last_key = key
        if drop_tombstones and e[2] == DEL:
            continue
        yield e


class DB:
    """A single-writer LSM key-value store on an object store."""

    def __init__(self, store: ObjectStore, options: Options | None = None) -> None:
        self.store = store
        self.opts = options or Options()
        self.stats = Stats()
        self.cache = BlockCache(self.opts.block_cache_blocks)
        self._readers: dict[int, TableReader] = {}
        self.memtable: dict[bytes, tuple[int, int, bytes]] = {}
        self.mem_bytes = 0
        self._wal_buf: list = []
        self._in_batch = False
        self.closed = False
        self._open()

    # ------------------------------------------------------------------ open
    def _open(self) -> None:
        cur = mf.load_latest(self.store)
        new = cur.copy()
        new.version = cur.version + 1
        new.writer_epoch = cur.writer_epoch + 1
        mf.install(self.store, new)   # claims the writer role, fences older writers
        self.man = new
        self.epoch = new.writer_epoch
        self.seq = new.last_seq
        # Replay WAL segments not yet covered by SSTs, then write an empty
        # fence segment at the next id. If a zombie writer races us to that
        # id, replay what it wrote and try the next one.
        replayed = self.man.wal_replayed_upto
        while True:
            for k in self.store.list(WAL_PREFIX):
                i = int(k[len(WAL_PREFIX):])
                if i <= replayed:
                    continue
                for key, seq, kind, value in decode_entries(self.store.get(k)):
                    self._apply(key, seq, kind, value)
                    self.seq = max(self.seq, seq)
                replayed = i
            try:
                self.store.put_if_absent(wal_key(replayed + 1), encode_entries([]))
                self.wal_next = replayed + 2
                break
            except ObjectExists:
                continue
        self._gc_orphans()

    def _gc_orphans(self) -> None:
        """Delete SSTs from older epochs that no manifest references
        (left behind by a crash between SST upload and manifest install)."""
        live = {t.key for t in self.man.all_tables()}
        for k in self.store.list(SST_PREFIX):
            if k not in live and int(k[len(SST_PREFIX):].split("-")[0]) < self.epoch:
                self.store.delete(k)

    # ----------------------------------------------------------------- write
    def _check(self) -> None:
        if self.closed:
            raise RuntimeError("database is closed or fenced")

    def _apply(self, key: bytes, seq: int, kind: int, value: bytes) -> None:
        old = self.memtable.get(key)
        if old is not None:
            self.mem_bytes -= len(key) + len(old[2]) + 16
        self.memtable[key] = (seq, kind, value)
        self.mem_bytes += len(key) + len(value) + 16

    def _write(self, key: bytes, kind: int, value: bytes, sync: bool) -> None:
        self._check()
        if not isinstance(key, bytes) or not isinstance(value, bytes):
            raise TypeError("keys and values must be bytes")
        if not key or len(key) > 65535:
            raise ValueError("key must be 1..65535 bytes")
        self.seq += 1
        self._wal_buf.append((key, self.seq, kind, value))
        self._apply(key, self.seq, kind, value)
        self.stats.user_bytes += len(key) + len(value)
        if self._in_batch:
            return
        if sync or len(self._wal_buf) >= self.opts.wal_batch_ops:
            self.flush_wal()
        if self.mem_bytes >= self.opts.memtable_bytes:
            self.flush_memtable()

    def put(self, key: bytes, value: bytes, sync: bool = False) -> None:
        """Insert or overwrite. Durable once ``flush_wal`` returns (or at once
        with ``sync=True``)."""
        self._write(key, PUT, value, sync)

    def delete(self, key: bytes, sync: bool = False) -> None:
        self._write(key, DEL, b"", sync)

    def write_batch(self, ops, sync: bool = True) -> None:
        """Apply ``[(key, value_or_None), ...]`` atomically: all ops land in
        the same WAL segment, so recovery sees all or none of them."""
        self._check()
        ops = list(ops)
        if len(self._wal_buf) + len(ops) > self.opts.wal_batch_ops:
            self.flush_wal()
        self._in_batch = True   # suppress WAL / memtable flushes mid-batch
        try:
            for key, value in ops:
                if value is None:
                    self._write(key, DEL, b"", False)
                else:
                    self._write(key, PUT, value, False)
        finally:
            self._in_batch = False
        if sync or len(self._wal_buf) >= self.opts.wal_batch_ops:
            self.flush_wal()
        if self.mem_bytes >= self.opts.memtable_bytes:
            self.flush_memtable()

    def flush_wal(self) -> None:
        """Group commit: PUT all buffered writes as one WAL segment."""
        if not self._wal_buf:
            return
        data = encode_entries(self._wal_buf)
        try:
            self.store.put_if_absent(wal_key(self.wal_next), data)
        except ObjectExists:
            self.closed = True
            raise Fenced(f"WAL segment {self.wal_next} claimed by a newer writer") from None
        self.wal_next += 1
        self._wal_buf = []
        self.stats.wal_bytes += len(data)
        self.stats.wal_segments += 1

    def _new_table_key(self) -> tuple[int, str]:
        tid = self.man.next_table_id
        self.man.next_table_id += 1
        return tid, f"{SST_PREFIX}{self.epoch:06d}-{tid:010d}"

    def _write_table(self, entries) -> TableMeta:
        tid, key = self._new_table_key()
        data, meta = build_table(entries, tid, key, self.opts.block_size, self.opts.bloom_bits_per_key)
        try:
            self.store.put_if_absent(key, data)
        except ObjectExists:
            self.closed = True
            raise Fenced(f"table {key} exists") from None
        return meta

    def _install(self, new: Manifest, obsolete: list[TableMeta]) -> None:
        new.version = self.man.version + 1
        try:
            mf.install(self.store, new)
        except Fenced:
            self.closed = True
            raise
        self.man = new
        for t in obsolete:
            self._readers.pop(t.id, None)
            self.store.delete(t.key)
        mf.gc_old(self.store, new.version - 2)

    def flush_memtable(self) -> None:
        """Write the memtable as an L0 SST and record it in the manifest."""
        self._check()
        self.flush_wal()
        if not self.memtable:
            return
        entries = [(k, s, kind, v) for k, (s, kind, v) in sorted(self.memtable.items())]
        meta = self._write_table(entries)
        self.stats.flush_bytes += meta.size
        new = self.man.copy()
        new.l0.insert(0, meta)
        new.last_seq = self.seq
        new.wal_replayed_upto = self.wal_next - 1
        self._install(new, [])
        for k in self.store.list(WAL_PREFIX):
            if int(k[len(WAL_PREFIX):]) <= new.wal_replayed_upto:
                self.store.delete(k)
        self.memtable = {}
        self.mem_bytes = 0
        self.maybe_compact()

    # ------------------------------------------------------------------ read
    def _reader(self, meta: TableMeta) -> TableReader:
        r = self._readers.get(meta.id)
        if r is None:
            r = TableReader(self.store, meta, self.cache)
            self._readers[meta.id] = r
        return r

    def get(self, key: bytes) -> bytes | None:
        """Newest value for ``key``, or None if absent or deleted."""
        self._check()
        self.stats.gets += 1
        hit = self.memtable.get(key)
        if hit is not None:
            return None if hit[1] == DEL else hit[2]
        for t in self.man.l0:
            if t.smallest <= key <= t.largest:
                self.stats.tables_probed += 1
                e = self._reader(t).get(key)
                if e is not None:
                    return None if e[2] == DEL else e[3]
        for run in self.man.levels:
            t = _find_in_run(run, key)
            if t is not None:
                self.stats.tables_probed += 1
                e = self._reader(t).get(key)
                if e is not None:
                    return None if e[2] == DEL else e[3]
        return None

    def scan(self, lo: bytes | None = None, hi: bytes | None = None):
        """Yield ``(key, value)`` for live keys with lo <= key < hi, sorted."""
        self._check()
        mem = sorted((k, s, kind, v) for k, (s, kind, v) in self.memtable.items()
                     if (lo is None or k >= lo) and (hi is None or k < hi))
        iters = [mem]
        for t in self.man.l0:
            iters.append(self._reader(t).scan(lo, hi))
        for run in self.man.levels:
            iters.append(_scan_run(self, run, lo, hi))
        for key, _, kind, value in _newest_per_key(iters, drop_tombstones=True):
            yield key, value

    # ------------------------------------------------------------ compaction
    def _merge_to_run(self, inputs: list[list[TableMeta]], drop_tombstones: bool) -> list[TableMeta]:
        """Merge input runs (newer first) into a new sorted run of SSTs."""
        iters = [_scan_run(self, run, None, None) for run in inputs]
        out, cur, cur_bytes = [], [], 0
        for e in _newest_per_key(iters, drop_tombstones):
            cur.append(e)
            cur_bytes += len(e[0]) + len(e[3]) + 15
            if cur_bytes >= self.opts.target_file_bytes:
                out.append(self._write_table(cur))
                cur, cur_bytes = [], 0
        if cur:
            out.append(self._write_table(cur))
        written = sum(t.size for t in out)
        self.stats.compaction_bytes += written
        self.stats.compactions += 1
        return out

    def maybe_compact(self) -> None:
        if self.opts.compaction == "leveled":
            self._compact_leveled()
        elif self.opts.compaction == "tiered":
            self._compact_tiered()

    def compact_all(self) -> None:
        """Merge everything into a single run (manual full compaction)."""
        self.flush_memtable()
        tables = self.man.all_tables()
        if not tables:
            return
        runs = [[t] for t in self.man.l0] + list(self.man.levels)
        out = self._merge_to_run(runs, drop_tombstones=True)
        new = self.man.copy()
        new.l0 = []
        new.levels = [out] if out else []
        self._install(new, tables)

    def _compact_leveled(self) -> None:
        opts = self.opts
        if len(self.man.l0) >= opts.l0_trigger:
            l1 = self.man.levels[0] if self.man.levels else []
            lo = min(t.smallest for t in self.man.l0)
            hi = max(t.largest for t in self.man.l0)
            overlap = [t for t in l1 if t.overlaps(lo, hi)]
            bottom = len(self.man.levels) <= 1
            out = self._merge_to_run([[t] for t in self.man.l0] + [overlap], bottom)
            new = self.man.copy()
            keep = [t for t in l1 if not t.overlaps(lo, hi)]
            if not new.levels:
                new.levels.append([])
            new.levels[0] = sorted(keep + out, key=lambda t: t.smallest)
            obsolete = list(self.man.l0) + overlap
            new.l0 = []
            self._install(new, obsolete)
        level = 0
        while level < len(self.man.levels):
            run = self.man.levels[level]
            limit = opts.level_base_bytes * (opts.level_ratio ** level)
            if sum(t.size for t in run) <= limit:
                level += 1
                continue
            # Round-robin pick via a per-level cursor so all key ranges get compacted.
            cursor = self.stats.extra.setdefault(f"cursor{level}", b"")
            pick = next((t for t in run if t.smallest > cursor), run[0])
            self.stats.extra[f"cursor{level}"] = pick.largest
            nxt = self.man.levels[level + 1] if level + 1 < len(self.man.levels) else []
            overlap = [t for t in nxt if t.overlaps(pick.smallest, pick.largest)]
            bottom = level + 2 >= len(self.man.levels)
            out = self._merge_to_run([[pick], overlap], bottom)
            new = self.man.copy()
            if level + 1 >= len(new.levels):
                new.levels.append([])
            ids = {pick.id} | {t.id for t in overlap}
            new.levels[level] = [t for t in new.levels[level] if t.id != pick.id]
            new.levels[level + 1] = sorted([t for t in new.levels[level + 1] if t.id not in ids] + out,
                                           key=lambda t: t.smallest)
            self._install(new, [pick] + overlap)

    def _compact_tiered(self) -> None:
        opts = self.opts
        if len(self.man.l0) >= opts.l0_trigger:
            bottom = not self.man.levels
            out = self._merge_to_run([[t] for t in self.man.l0], bottom)
            new = self.man.copy()
            new.l0 = []
            if out:
                new.levels.insert(0, out)
            self._install(new, list(self.man.l0))
        changed = True
        while changed:
            changed = False
            runs = self.man.levels
            sizes = [sum(t.size for t in r) for r in runs]
            i = 0
            while i < len(runs):
                j = i + 1
                lo_s = hi_s = sizes[i]
                while j < len(runs):
                    lo2, hi2 = min(lo_s, sizes[j]), max(hi_s, sizes[j])
                    if hi2 > opts.tier_size_ratio * lo2:
                        break
                    lo_s, hi_s = lo2, hi2
                    j += 1
                if j - i >= opts.tier_min_merge:
                    group = runs[i:j]
                    bottom = j == len(runs)
                    out = self._merge_to_run(group, bottom)
                    new = self.man.copy()
                    new.levels = runs[:i] + ([out] if out else []) + runs[j:]
                    self._install(new, [t for r in group for t in r])
                    changed = True
                    break
                i += 1

    # ------------------------------------------------------------------ misc
    def close(self) -> None:
        """Make buffered writes durable and stop accepting operations."""
        if not self.closed:
            self.flush_wal()
            self.closed = True

    def shape(self) -> dict:
        return {
            "l0_files": len(self.man.l0),
            "runs": [{"files": len(r), "bytes": sum(t.size for t in r)} for r in self.man.levels],
            "memtable_keys": len(self.memtable),
            "manifest_version": self.man.version,
            "writer_epoch": self.epoch,
        }


def _find_in_run(run: list[TableMeta], key: bytes) -> TableMeta | None:
    lo, hi = 0, len(run)
    while lo < hi:
        mid = (lo + hi) // 2
        if run[mid].largest < key:
            lo = mid + 1
        else:
            hi = mid
    if lo < len(run) and run[lo].smallest <= key:
        return run[lo]
    return None


def _scan_run(db: DB, run: list[TableMeta], lo, hi):
    for t in run:
        if hi is not None and t.smallest >= hi:
            return
        if lo is not None and t.largest < lo:
            continue
        yield from db._reader(t).scan(lo, hi)
