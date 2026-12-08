"""YCSB-style key generators and workloads.

The Yahoo! Cloud Serving Benchmark (Cooper et al., SoCC 2010) defines the
standard key-value workloads used here:

* A: 50% reads, 50% updates (session store)
* B: 95% reads, 5% updates (photo tagging)
* C: 100% reads (profile cache)

Request keys follow a scrambled Zipfian distribution with constant 0.99, as
in YCSB: a few keys are very hot, and hashing spreads the hot keys over the
key space so they do not all sit in one SSTable.
"""

from __future__ import annotations

import hashlib
import random


class Zipfian:
    """Zipfian over [0, n) using the rejection-free method of Gray et al.
    ("Quickly generating billion-record synthetic databases", SIGMOD 1994),
    the same algorithm as YCSB's ZipfianGenerator."""

    def __init__(self, n: int, theta: float = 0.99, seed: int = 0) -> None:
        self.n = n
        self.theta = theta
        self.rnd = random.Random(seed)
        self.zetan = sum(1.0 / (i ** theta) for i in range(1, n + 1))
        zeta2 = 1.0 + 0.5 ** theta
        self.alpha = 1.0 / (1.0 - theta)
        self.eta = (1 - (2.0 / n) ** (1 - theta)) / (1 - zeta2 / self.zetan)

    def next(self) -> int:
        u = self.rnd.random()
        uz = u * self.zetan
        if uz < 1.0:
            return 0
        if uz < 1.0 + 0.5 ** self.theta:
            return 1
        return int(self.n * ((self.eta * u - self.eta + 1) ** self.alpha))


class ScrambledZipfian(Zipfian):
    def next(self) -> int:
        r = super().next()
        h = hashlib.blake2b(r.to_bytes(8, "little"), digest_size=8).digest()
        return int.from_bytes(h, "little") % self.n


def key_of(i: int) -> bytes:
    """YCSB-like key: 'user' + zero-padded hash so insert order is not sorted."""
    h = hashlib.blake2b(i.to_bytes(8, "little"), digest_size=8).hexdigest()
    return f"user{h}".encode()


def value_of(i: int, version: int, size: int) -> bytes:
    base = f"{i}:{version}:".encode()
    return (base * (size // len(base) + 1))[:size]


WORKLOADS = {"A": 0.50, "B": 0.95, "C": 1.00}  # read fraction


def ycsb_ops(workload: str, n_records: int, n_ops: int, seed: int = 0):
    """Yield ("read", i) or ("update", i) operations."""
    read_frac = WORKLOADS[workload]
    z = ScrambledZipfian(n_records, seed=seed)
    rnd = random.Random(seed + 1)
    for _ in range(n_ops):
        i = z.next()
        yield ("read", i) if rnd.random() < read_frac else ("update", i)
