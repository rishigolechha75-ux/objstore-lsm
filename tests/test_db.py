import random

import pytest

from lsm.db import DB, Options
from lsm.manifest import Fenced
from lsm.objstore import LocalDirStore, MemoryStore, MeteredStore

SMALL = dict(memtable_bytes=4096, block_size=512, target_file_bytes=4096,
             level_base_bytes=16384, level_ratio=4, wal_batch_ops=8)


def k(i):
    return f"k{i:06d}".encode()


@pytest.mark.parametrize("style", ["leveled", "tiered", "none"])
def test_random_ops_match_dict_model(style):
    rnd = random.Random(hash(style) & 0xFFFF)
    store = MemoryStore()
    db = DB(store, Options(compaction=style, **SMALL))
    truth = {}
    for step in range(6000):
        i = rnd.randrange(800)
        r = rnd.random()
        if r < 0.6:
            v = rnd.randbytes(rnd.randint(1, 60))
            db.put(k(i), v)
            truth[k(i)] = v
        elif r < 0.75:
            db.delete(k(i))
            truth.pop(k(i), None)
        else:
            assert db.get(k(i)) == truth.get(k(i))
        if step % 1500 == 0:
            lo, hi = sorted((k(rnd.randrange(800)), k(rnd.randrange(800))))
            assert list(db.scan(lo, hi)) == sorted((x, y) for x, y in truth.items() if lo <= x < hi)
    assert list(db.scan()) == sorted(truth.items())
    if style != "none":
        assert db.stats.compactions > 0
    db.close()
    db2 = DB(store, Options(compaction=style, **SMALL))
    assert list(db2.scan()) == sorted(truth.items())


def test_reopen_recovers_unflushed_wal():
    store = MemoryStore()
    db = DB(store, Options(**SMALL))
    db.put(b"a", b"1", sync=True)
    db.put(b"b", b"2")
    db.flush_wal()
    # simulate a crash: drop the object without close/flush_memtable
    del db
    db2 = DB(store, Options(**SMALL))
    assert db2.get(b"a") == b"1" and db2.get(b"b") == b"2"
    assert db2.shape()["memtable_keys"] == 2


def test_unacknowledged_writes_may_be_lost_but_acked_are_not():
    store = MemoryStore()
    db = DB(store, Options(wal_batch_ops=1000))
    db.put(b"acked", b"1", sync=True)
    db.put(b"buffered", b"2")  # never flushed
    db2 = DB(store, Options())
    assert db2.get(b"acked") == b"1"
    assert db2.get(b"buffered") is None


def test_write_batch_is_atomic_in_one_segment():
    store = MeteredStore(MemoryStore())
    db = DB(store, Options(wal_batch_ops=2, memtable_bytes=1 << 30))
    before = store.metrics.by_prefix.get("wal", {}).get("puts", 0)
    db.write_batch([(k(i), b"v") for i in range(50)] + [(k(0), None)])
    assert store.metrics.by_prefix["wal"]["puts"] - before == 1
    db2 = DB(store.inner, Options())
    assert db2.get(k(0)) is None and db2.get(k(49)) == b"v"


def test_group_commit_reduces_puts():
    puts = {}
    for batch in (1, 64):
        store = MeteredStore(MemoryStore())
        db = DB(store, Options(wal_batch_ops=batch, memtable_bytes=1 << 30))
        for i in range(640):
            db.put(k(i), b"x" * 100)
        db.flush_wal()
        puts[batch] = store.metrics.by_prefix["wal"]["puts"]
    assert puts[1] == 641 and puts[64] == 11  # +1 fence segment written on open


def test_zombie_writer_is_fenced_and_acked_writes_survive():
    store = MemoryStore()
    old = DB(store, Options(**SMALL))
    for i in range(100):
        old.put(k(i), b"old", sync=(i % 10 == 9))
    new = DB(store, Options(**SMALL))  # takes over
    assert new.get(k(99)) == b"old"
    old.put(b"zombie", b"x")
    with pytest.raises(Fenced):
        old.flush_wal()
    with pytest.raises(RuntimeError):
        old.put(b"again", b"y")
    new.put(b"fresh", b"1", sync=True)
    assert new.get(b"zombie") is None
    assert DB(store, Options()).get(b"fresh") == b"1"


def test_zombie_memtable_flush_is_fenced():
    store = MemoryStore()
    old = DB(store, Options(memtable_bytes=1 << 30))
    old.put(b"a", b"1", sync=True)
    new = DB(store, Options())
    old._wal_buf = []  # nothing to flush; go straight to the SST + manifest path
    with pytest.raises(Fenced):
        old.flush_memtable()
    assert new.get(b"a") == b"1"
    # the zombie's SST used its own epoch in the name and is collected later
    DB(store, Options())
    assert all("000001-" not in x for x in store.list("sst/"))


def test_delete_tombstones_are_dropped_at_bottom():
    store = MemoryStore()
    db = DB(store, Options(**SMALL))
    for i in range(500):
        db.put(k(i), b"v" * 20)
    for i in range(500):
        db.delete(k(i))
    db.compact_all()
    assert list(db.scan()) == []
    assert store.list("sst/") == []


def test_input_validation():
    db = DB(MemoryStore())
    with pytest.raises(TypeError):
        db.put("str", b"v")
    with pytest.raises(ValueError):
        db.put(b"", b"v")
    db.close()
    with pytest.raises(RuntimeError):
        db.get(b"x")


def test_local_dir_backend_end_to_end(tmp_path):
    store = LocalDirStore(str(tmp_path / "db"))
    db = DB(store, Options(**SMALL))
    for i in range(1000):
        db.put(k(i), str(i).encode())
    db.close()
    db2 = DB(LocalDirStore(str(tmp_path / "db")), Options(**SMALL))
    assert db2.get(k(777)) == b"777"
    assert sum(1 for _ in db2.scan()) == 1000


def test_obsolete_objects_are_garbage_collected():
    store = MemoryStore()
    db = DB(store, Options(**SMALL))
    for r in range(5):
        for i in range(300):
            db.put(k(i), bytes([r]) * 30)
    db.flush_memtable()
    live = {t.key for t in db.man.all_tables()}
    assert set(store.list("sst/")) == live
    assert len(store.list("manifest/")) <= 3
