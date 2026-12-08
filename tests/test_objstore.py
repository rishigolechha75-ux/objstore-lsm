import pytest

from lsm.objstore import (Crash, FaultyStore, LocalDirStore, MemoryStore, MeteredStore,
                          ObjectExists, ObjectNotFound)


@pytest.fixture(params=["mem", "dir"])
def store(request, tmp_path):
    return MemoryStore() if request.param == "mem" else LocalDirStore(str(tmp_path / "s"))


def test_put_get_range_list_delete(store):
    store.put("a/1", b"hello world")
    store.put("a/2", b"x")
    store.put("b/1", b"y")
    assert store.get("a/1") == b"hello world"
    assert store.get_range("a/1", 6, 5) == b"world"
    assert store.list("a/") == ["a/1", "a/2"]
    store.delete("a/1")
    store.delete("a/1")  # idempotent
    with pytest.raises(ObjectNotFound):
        store.get("a/1")


def test_put_if_absent_is_exclusive(store):
    store.put_if_absent("m/1", b"first")
    with pytest.raises(ObjectExists):
        store.put_if_absent("m/1", b"second")
    assert store.get("m/1") == b"first"


def test_localdir_rejects_path_escape(tmp_path):
    s = LocalDirStore(str(tmp_path))
    with pytest.raises(ValueError):
        s.put("../evil", b"x")


def test_metered_counts_and_cost():
    m = MeteredStore(MemoryStore())
    m.put("wal/1", b"x" * 1000)
    m.get("wal/1")
    m.get_range("wal/1", 0, 10)
    with pytest.raises(ObjectExists):
        m.put_if_absent("wal/1", b"z")
    assert m.metrics.puts == 2 and m.metrics.gets == 2
    assert m.metrics.bytes_read == 1010
    assert m.metrics.by_prefix["wal"]["puts"] == 2
    assert m.metrics.cost_usd(m.model) == pytest.approx(2 * 0.005 / 1000 + 2 * 0.0004 / 1000)


def test_faulty_store_crashes_after_n_writes():
    inner = MemoryStore()
    f = FaultyStore(inner, crash_after=2)
    f.put("k/1", b"1")
    f.put("k/2", b"2")
    with pytest.raises(Crash):
        f.put("k/3", b"3")
    assert inner.list("k/") == ["k/1", "k/2"]
    with pytest.raises(Crash):
        f.put("k/4", b"4")  # stays crashed


def test_faulty_store_torn_write_lands():
    inner = MemoryStore()
    f = FaultyStore(inner, crash_after=0, torn=True)
    with pytest.raises(Crash):
        f.put("k/1", b"1")
    assert inner.get("k/1") == b"1"
