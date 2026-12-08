"""Sorted String Table (SSTable) format, writer and reader.

Layout of one SST object::

    +-------------------+  offset 0
    | data block 0      |  entries sorted by (key asc, seq desc), crc32 tail
    | data block 1      |
    | ...               |
    +-------------------+  meta_off
    | index             |  per block: first key, last key, offset, length
    | bloom filter      |
    | footer (24 bytes) |  index_len, bloom_len, magic
    +-------------------+

The manifest records ``meta_off`` and the object size for every table, so a
reader opens a table with exactly one ranged GET of ``[meta_off, size)``, and
then needs one more ranged GET per data block it touches. Everything above is
immutable once written, which is what makes object storage a good fit.

An entry is ``(key: bytes, seq: int, kind: int, value: bytes)``. ``kind`` is
``PUT`` or ``DEL`` (a tombstone). Higher ``seq`` means newer.
"""

from __future__ import annotations

import bisect
import struct
import zlib
from dataclasses import dataclass

from .bloom import BloomFilter
from .objstore import ObjectStore

PUT = 0
DEL = 1
MAGIC = b"OSLSMv01"
_ENTRY_HDR = struct.Struct("<HQBI")  # key_len, seq, kind, value_len
_FOOTER = struct.Struct("<II8s")


class CorruptionError(Exception):
    pass


Entry = tuple  # (key, seq, kind, value)


def encode_entries(entries) -> bytes:
    """Encode entries as a checksummed block (also used for WAL segments)."""
    parts = []
    for key, seq, kind, value in entries:
        parts.append(_ENTRY_HDR.pack(len(key), seq, kind, len(value)))
        parts.append(key)
        parts.append(value)
    body = b"".join(parts)
    return body + struct.pack("<I", zlib.crc32(body))


def decode_entries(block: bytes) -> list[Entry]:
    if len(block) < 4:
        raise CorruptionError("block too short")
    body, (crc,) = block[:-4], struct.unpack("<I", block[-4:])
    if zlib.crc32(body) != crc:
        raise CorruptionError("block checksum mismatch")
    out, pos, n = [], 0, len(body)
    while pos < n:
        klen, seq, kind, vlen = _ENTRY_HDR.unpack_from(body, pos)
        pos += _ENTRY_HDR.size
        key = body[pos:pos + klen]
        pos += klen
        value = body[pos:pos + vlen]
        pos += vlen
        out.append((key, seq, kind, value))
    return out


@dataclass
class TableMeta:
    """What the manifest stores about one SST."""

    id: int
    key: str           # object key
    size: int
    meta_off: int
    smallest: bytes
    largest: bytes
    entries: int
    max_seq: int

    def to_json(self) -> dict:
        return {
            "id": self.id, "key": self.key, "size": self.size, "meta_off": self.meta_off,
            "smallest": self.smallest.hex(), "largest": self.largest.hex(),
            "entries": self.entries, "max_seq": self.max_seq,
        }

    @classmethod
    def from_json(cls, d: dict) -> "TableMeta":
        return cls(d["id"], d["key"], d["size"], d["meta_off"], bytes.fromhex(d["smallest"]),
                   bytes.fromhex(d["largest"]), d["entries"], d["max_seq"])

    def overlaps(self, lo: bytes, hi: bytes) -> bool:
        return not (self.largest < lo or self.smallest > hi)


def build_table(entries, table_id: int, key: str, block_size: int = 4096,
                bloom_bits_per_key: float = 10.0) -> tuple[bytes, TableMeta]:
    """Serialise sorted ``entries`` into an SST. Returns (bytes, meta)."""
    entries = list(entries)
    if not entries:
        raise ValueError("empty table")
    blocks, index = [], []
    cur, cur_size, offset = [], 0, 0

    def flush_block():
        nonlocal cur, cur_size, offset
        data = encode_entries(cur)
        index.append((cur[0][0], cur[-1][0], offset, len(data)))
        blocks.append(data)
        offset += len(data)
        cur, cur_size = [], 0

    for e in entries:
        cur.append(e)
        cur_size += _ENTRY_HDR.size + len(e[0]) + len(e[3])
        if cur_size >= block_size:
            flush_block()
    if cur:
        flush_block()

    idx_parts = [struct.pack("<I", len(index))]
    for first, last, off, ln in index:
        idx_parts.append(struct.pack("<HH", len(first), len(last)))
        idx_parts += [first, last, struct.pack("<QI", off, ln)]
    idx_bytes = b"".join(idx_parts)
    if bloom_bits_per_key > 0:
        bloom_bytes = BloomFilter.build({e[0] for e in entries}, bloom_bits_per_key).to_bytes()
    else:
        bloom_bytes = b""
    meta_off = offset
    data = b"".join(blocks) + idx_bytes + bloom_bytes + _FOOTER.pack(len(idx_bytes), len(bloom_bytes), MAGIC)
    meta = TableMeta(table_id, key, len(data), meta_off, entries[0][0], max(e[0] for e in entries),
                     len(entries), max(e[1] for e in entries))
    return data, meta


class BlockCache:
    """Small LRU cache of decoded data blocks keyed by (table id, block no)."""

    def __init__(self, capacity_blocks: int) -> None:
        from collections import OrderedDict
        self.capacity = capacity_blocks
        self._d: "OrderedDict[tuple, list]" = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, k):
        v = self._d.get(k)
        if v is None:
            self.misses += 1
            return None
        self.hits += 1
        self._d.move_to_end(k)
        return v

    def put(self, k, v):
        if self.capacity <= 0:
            return
        self._d[k] = v
        self._d.move_to_end(k)
        while len(self._d) > self.capacity:
            self._d.popitem(last=False)


class TableReader:
    """Reads one SST. Opening costs one ranged GET (index + bloom)."""

    def __init__(self, store: ObjectStore, meta: TableMeta, cache: BlockCache | None = None) -> None:
        self.store = store
        self.meta = meta
        self.cache = cache
        tail = store.get_range(meta.key, meta.meta_off, meta.size - meta.meta_off)
        idx_len, bloom_len, magic = _FOOTER.unpack_from(tail, len(tail) - _FOOTER.size)
        if magic != MAGIC:
            raise CorruptionError(f"bad magic in {meta.key}")
        self.firsts, self.lasts, self.offsets = [], [], []
        (n,) = struct.unpack_from("<I", tail, 0)
        pos = 4
        for _ in range(n):
            fl, ll = struct.unpack_from("<HH", tail, pos)
            pos += 4
            first = tail[pos:pos + fl]
            pos += fl
            last = tail[pos:pos + ll]
            pos += ll
            off, ln = struct.unpack_from("<QI", tail, pos)
            pos += 12
            self.firsts.append(first)
            self.lasts.append(last)
            self.offsets.append((off, ln))
        self.bloom = BloomFilter.from_bytes(tail[idx_len:idx_len + bloom_len]) if bloom_len else None
        self.block_reads = 0

    def _block(self, i: int) -> list[Entry]:
        ck = (self.meta.id, i)
        if self.cache is not None:
            hit = self.cache.get(ck)
            if hit is not None:
                return hit
        off, ln = self.offsets[i]
        self.block_reads += 1
        entries = decode_entries(self.store.get_range(self.meta.key, off, ln))
        if self.cache is not None:
            self.cache.put(ck, entries)
        return entries

    def get(self, key: bytes, max_seq: int | None = None) -> Entry | None:
        """Newest entry for ``key`` with seq <= max_seq, or None.

        Returns the entry itself (which may be a tombstone) so the caller can
        stop searching older tables.
        """
        if key < self.meta.smallest or key > self.meta.largest:
            return None
        if self.bloom is not None and not self.bloom.may_contain(key):
            return None
        # A key's versions may straddle blocks; start at the first block whose
        # last key is >= key.
        i = bisect.bisect_left(self.lasts, key)
        while i < len(self.offsets) and self.firsts[i] <= key:
            for e in self._block(i):
                if e[0] == key and (max_seq is None or e[1] <= max_seq):
                    return e
                if e[0] > key:
                    return None
            i += 1
        return None

    def scan(self, lo: bytes | None = None, hi: bytes | None = None):
        """Yield entries with lo <= key < hi in table order."""
        start = 0 if lo is None else bisect.bisect_left(self.lasts, lo)
        for i in range(start, len(self.offsets)):
            if hi is not None and self.firsts[i] >= hi:
                return
            for e in self._block(i):
                if lo is not None and e[0] < lo:
                    continue
                if hi is not None and e[0] >= hi:
                    return
                yield e
