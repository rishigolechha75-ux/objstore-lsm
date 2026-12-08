import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from lsm.crashcheck import check
from lsm.db import DB, Options
from lsm.objstore import MemoryStore


@pytest.mark.parametrize("seed", [0, 1])
@pytest.mark.parametrize("torn", [False, True])
def test_every_crash_point_preserves_acked_writes(seed, torn):
    res = check(seed=seed, n_ops=250, torn=torn)
    assert res.checked == res.crash_points > 50
    assert res.violations == []


def test_crash_check_detects_a_broken_engine(monkeypatch):
    """Mutation test: if the WAL were not replayed, the checker must notice."""
    monkeypatch.setattr("lsm.db.decode_entries", lambda data: [])
    res = check(seed=3, n_ops=150, max_points=20)
    assert res.violations


TINY = Options(memtable_bytes=1024, block_size=128, target_file_bytes=1024,
               level_base_bytes=2048, level_ratio=2, wal_batch_ops=3, l0_trigger=2)
keys = st.sampled_from([b"a", b"b", b"c", b"d", b"e", b"f"])


class LSMMachine(RuleBasedStateMachine):
    """Stateful property test: the DB must behave like a dict across puts,
    deletes, flushes, compactions and reopen-after-close."""

    def __init__(self):
        super().__init__()
        self.store = MemoryStore()
        self.db = DB(self.store, TINY)
        self.model = {}

    @rule(k=keys, v=st.binary(min_size=0, max_size=40))
    def put(self, k, v):
        self.db.put(k, v)
        self.model[k] = v

    @rule(k=keys)
    def delete(self, k):
        self.db.delete(k)
        self.model.pop(k, None)

    @rule()
    def flush(self):
        self.db.flush_memtable()

    @rule()
    def compact(self):
        self.db.compact_all()

    @rule()
    def reopen(self):
        self.db.close()
        self.db = DB(self.store, TINY)

    @rule(k=keys)
    def get(self, k):
        assert self.db.get(k) == self.model.get(k)

    @invariant()
    def scan_matches(self):
        assert list(self.db.scan()) == sorted(self.model.items())


TestLSMMachine = LSMMachine.TestCase
TestLSMMachine.settings = settings(max_examples=60, stateful_step_count=40, deadline=None)
