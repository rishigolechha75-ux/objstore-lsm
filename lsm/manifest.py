"""Versioned manifest with writer fencing via conditional PUT.

The manifest is the single source of truth for which SSTables make up the
database. Each version is a separate immutable object ``manifest/<n>``; the
current state is the one with the highest ``n``. A writer installs version
``n+1`` with ``put_if_absent``. Two writers that both read version ``n`` race
to create ``n+1``; exactly one wins, and the loser learns it has been fenced
(another writer has taken over) and must stop.

On open, a writer immediately installs a new version that bumps
``writer_epoch``. Any older ("zombie") writer still running will fail its next
manifest write, because the name it wants is already taken.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from .objstore import ObjectExists, ObjectStore
from .sstable import TableMeta

PREFIX = "manifest/"


class Fenced(Exception):
    """This writer has been superseded by a newer one."""


def manifest_key(n: int) -> str:
    return f"{PREFIX}{n:020d}"


@dataclass
class Manifest:
    version: int = 0
    writer_epoch: int = 0
    next_table_id: int = 1
    last_seq: int = 0
    wal_replayed_upto: int = 0     # WAL segments with id <= this are in SSTs
    l0: list = field(default_factory=list)       # newest first, may overlap
    levels: list = field(default_factory=list)   # list of sorted runs, newer first

    def to_bytes(self) -> bytes:
        return json.dumps({
            "version": self.version, "writer_epoch": self.writer_epoch,
            "next_table_id": self.next_table_id, "last_seq": self.last_seq,
            "wal_replayed_upto": self.wal_replayed_upto,
            "l0": [t.to_json() for t in self.l0],
            "levels": [[t.to_json() for t in run] for run in self.levels],
        }, separators=(",", ":")).encode()

    @classmethod
    def from_bytes(cls, data: bytes) -> "Manifest":
        d = json.loads(data)
        return cls(d["version"], d["writer_epoch"], d["next_table_id"], d["last_seq"],
                   d["wal_replayed_upto"], [TableMeta.from_json(t) for t in d["l0"]],
                   [[TableMeta.from_json(t) for t in run] for run in d["levels"]])

    def all_tables(self) -> list[TableMeta]:
        return list(self.l0) + [t for run in self.levels for t in run]

    def copy(self) -> "Manifest":
        return Manifest.from_bytes(self.to_bytes())


def load_latest(store: ObjectStore) -> Manifest:
    keys = store.list(PREFIX)
    if not keys:
        return Manifest()
    return Manifest.from_bytes(store.get(keys[-1]))


def install(store: ObjectStore, new: Manifest) -> None:
    """Install ``new`` as version ``new.version``; raises Fenced on conflict."""
    try:
        store.put_if_absent(manifest_key(new.version), new.to_bytes())
    except ObjectExists:
        raise Fenced(f"manifest version {new.version} already exists") from None


def gc_old(store: ObjectStore, keep_from: int) -> None:
    """Delete manifest versions older than ``keep_from``."""
    for k in store.list(PREFIX):
        if int(k[len(PREFIX):]) < keep_from:
            store.delete(k)
