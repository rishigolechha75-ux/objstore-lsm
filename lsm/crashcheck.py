"""Crash-consistency checker.

For a seeded random workload, the checker first counts how many mutating
object-store requests the workload issues. Then, for each crash point ``c``
(either every point or a sample), it re-runs the workload on a fresh store
wrapped in :class:`FaultyStore`, which raises :class:`Crash` at request ``c``.
After the crash it reopens the database on the surviving objects and checks:

1. every *acknowledged* write is visible: the reopened value of each key
   equals the value of the last acknowledged write, or the value of one of the
   writes issued after it (those were in flight and may or may not land);
2. no value appears that was never written;
3. the reopened database is internally consistent (a full scan agrees with
   point lookups) and accepts new writes.

A write counts as acknowledged once ``flush_wal`` / ``sync=True`` returned.
With ``torn=True`` the request that crashes still lands in the store (the
client simply never sees the ack), which covers the "crash after the PUT
succeeded but before we learned it" case.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .db import DB, Options
from .objstore import Crash, FaultyStore, MemoryStore


@dataclass
class CrashResult:
    crash_points: int
    checked: int
    violations: list


def _workload(seed: int, n_ops: int, n_keys: int):
    rnd = random.Random(seed)
    ops = []
    for i in range(n_ops):
        key = f"k{rnd.randrange(n_keys):04d}".encode()
        r = rnd.random()
        if r < 0.15:
            ops.append(("del", key, None, False))
        else:
            ops.append(("put", key, f"v{i}".encode(), rnd.random() < 0.1))
        if rnd.random() < 0.02:
            ops.append(("flushmem", None, None, False))
    return ops


def _run(db: DB, ops, acked: dict, pending: dict) -> None:
    """Execute ops. ``acked[key]`` is the last acknowledged value (None means
    deleted); ``pending[key]`` collects values issued since the last ack."""
    for kind, key, value, sync in ops:
        if kind == "flushmem":
            db.flush_memtable()
            _ack_all(acked, pending)
            continue
        pending.setdefault(key, []).append(value)
        if kind == "put":
            db.put(key, value, sync=sync)
        else:
            db.delete(key, sync=sync)
        if sync or not db._wal_buf:
            _ack_all(acked, pending)
    db.flush_wal()
    _ack_all(acked, pending)


def _ack_all(acked, pending):
    for key, vals in pending.items():
        acked[key] = vals[-1]
    pending.clear()


def check(seed: int = 0, n_ops: int = 400, n_keys: int = 60, options: Options | None = None,
          max_points: int | None = None, torn: bool = False) -> CrashResult:
    opts = options or Options(memtable_bytes=2048, block_size=256, target_file_bytes=2048,
                              level_base_bytes=8192, level_ratio=3, wal_batch_ops=5)
    ops = _workload(seed, n_ops, n_keys)
    probe = FaultyStore(MemoryStore())
    _run(DB(probe, opts), ops, {}, {})
    total = probe.writes
    points = list(range(total))
    if max_points is not None and len(points) > max_points:
        points = sorted(random.Random(seed).sample(points, max_points))
    violations = []
    for c in points:
        inner = MemoryStore()
        acked, pending = {}, {}
        try:
            _run(DB(FaultyStore(inner, crash_after=c, torn=torn), opts), ops, acked, pending)
        except Crash:
            pass
        db = DB(inner, opts)
        allowed_any = {}
        for key in set(acked) | set(pending):
            allowed = {acked[key]} if key in acked else {None}
            allowed |= set(pending.get(key, []))
            allowed_any[key] = allowed
            got = db.get(key)
            if got not in allowed:
                violations.append({"crash_at": c, "key": key.decode(), "got": got, "allowed": sorted(map(str, allowed))})
        scanned = dict(db.scan())
        for key, val in scanned.items():
            if key not in allowed_any or val not in allowed_any[key]:
                violations.append({"crash_at": c, "key": key.decode(), "got": val, "error": "phantom"})
            elif db.get(key) != val:
                violations.append({"crash_at": c, "key": key.decode(), "error": "scan/get mismatch"})
        db.put(b"after-crash", b"ok", sync=True)
        if DB(inner, opts).get(b"after-crash") != b"ok":
            violations.append({"crash_at": c, "error": "cannot write after recovery"})
    return CrashResult(total, len(points), violations)
