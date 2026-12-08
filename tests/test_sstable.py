import random

import pytest

from lsm.bloom import BloomFilter, expected_fpr
from lsm.objstore import MemoryStore, MeteredStore
from lsm.sstable import (DEL, PUT, BlockCache, CorruptionError, TableReader, build_table,
                         decode_entries, encode_entries)


def k(i):
    return f"key{i:08d}".encode()


def test_block_roundtrip_and_checksum():
    es = [(k(1), 5, PUT, b"v"), (k(2), 4, DEL, b"")]
    blob = encode_entries(es)
    assert decode_entries(blob) == es
    bad = bytearray(blob)
    bad[3] ^= 1
    with pytest.raises(CorruptionError):
        decode_entries(bytes(bad))


def test_bloom_no_false_negatives_and_fpr_close_to_theory():
    keys = [k(i) for i in range(5000)]
    bf = BloomFilter.from_bytes(BloomFilter.build(keys, 10).to_bytes())
    assert all(bf.may_contain(x) for x in keys)
    fp = sum(bf.may_contain(k(i)) for i in range(10000, 30000)) / 20000
    assert fp < 3 * expected_fpr(10)


def build(entries, **kw):
    store = MeteredStore(MemoryStore())
    data, meta = build_table(entries, 1, "sst/1", **kw)
    store.put(meta.key, data)
    return store, meta


def test_point_lookup_multi_version_and_missing():
    entries = []
    for i in range(0, 2000, 2):
        entries.append((k(i), 100 + i, PUT, b"new" * 20))
        entries.append((k(i), 1, PUT, b"old" * 20))
    store, meta = build(entries, block_size=512)
    r = TableReader(store, meta)
    assert len(r.offsets) > 10
    assert r.get(k(10))[3] == b"new" * 20
    assert r.get(k(10), max_seq=50)[3] == b"old" * 20
    assert r.get(k(11)) is None
    assert r.get(b"zzz") is None and r.get(b"") is None


def test_versions_straddling_block_boundary():
    # one key with many versions forces it across several blocks
    entries = [(b"a", 1, PUT, b"x")] + [(b"m", s, PUT, b"y" * 50) for s in range(300, 0, -1)] + [(b"z", 1, PUT, b"z")]
    store, meta = build(entries, block_size=256)
    r = TableReader(store, meta)
    assert r.get(b"m")[1] == 300
    assert r.get(b"m", max_seq=7)[1] == 7
    assert r.get(b"z")[3] == b"z"


def test_bloom_saves_block_reads():
    entries = [(k(i), 1, PUT, b"v" * 30) for i in range(0, 4000, 2)]
    gets = {}
    for bits in (0, 10):
        store, meta = build(entries, bloom_bits_per_key=bits)
        r = TableReader(store, meta)
        before = store.metrics.gets
        for i in range(1, 2001, 2):
            assert r.get(k(i)) is None
        gets[bits] = store.metrics.gets - before
    assert gets[0] > 900  # nearly every miss costs a block GET without a filter
    assert gets[10] < 50


def test_scan_range_and_cache():
    entries = [(k(i), 1, PUT, str(i).encode()) for i in range(1000)]
    store, meta = build(entries, block_size=300)
    cache = BlockCache(1000)
    r = TableReader(store, meta, cache)
    got = [e[0] for e in r.scan(k(100), k(200))]
    assert got == [k(i) for i in range(100, 200)]
    before = store.metrics.gets
    list(r.scan(k(100), k(200)))
    assert store.metrics.gets == before  # all blocks cached
    assert [e[0] for e in r.scan()] == [k(i) for i in range(1000)]


def test_random_tables_match_dict():
    rnd = random.Random(7)
    keys = sorted({rnd.randbytes(rnd.randint(1, 12)) for _ in range(800)})
    entries = [(x, 1, PUT, rnd.randbytes(rnd.randint(0, 100))) for x in keys]
    store, meta = build(entries, block_size=rnd.choice([128, 1024, 4096]))
    r = TableReader(store, meta)
    truth = {e[0]: e[3] for e in entries}
    for x in keys:
        assert r.get(x)[3] == truth[x]
    assert [e[0] for e in r.scan()] == keys
