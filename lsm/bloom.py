"""Bloom filter with double hashing (Kirsch & Mitzenmacher, 2006).

Each SSTable carries one filter over its user keys. A point lookup checks the
filter before fetching a data block, which on object storage saves a whole
GET request (tens of milliseconds) for every table that does not hold the key.

With ``m`` bits, ``n`` keys and ``k`` hash functions the false-positive rate
is approximately ``(1 - e^(-k n / m))^k``, minimised at ``k = (m/n) ln 2``.
"""

from __future__ import annotations

import hashlib
import math
import struct


def _hash_pair(key: bytes) -> tuple[int, int]:
    d = hashlib.blake2b(key, digest_size=16).digest()
    h1, h2 = struct.unpack("<QQ", d)
    return h1, h2 | 1  # odd step so all positions are reachable


def optimal_k(bits_per_key: float) -> int:
    return max(1, min(30, round(bits_per_key * math.log(2))))


def expected_fpr(bits_per_key: float) -> float:
    """Theoretical false-positive rate for the optimal k."""
    if bits_per_key <= 0:
        return 1.0
    k = optimal_k(bits_per_key)
    return (1 - math.exp(-k / bits_per_key)) ** k


class BloomFilter:
    """Immutable-after-build bloom filter, serialisable to bytes."""

    def __init__(self, nbits: int, k: int, bits: bytearray | None = None) -> None:
        self.nbits = max(8, nbits)
        self.k = k
        self.bits = bits if bits is not None else bytearray((self.nbits + 7) // 8)

    @classmethod
    def build(cls, keys, bits_per_key: float) -> "BloomFilter":
        keys = list(keys)
        bf = cls(int(len(keys) * bits_per_key) or 8, optimal_k(bits_per_key))
        for key in keys:
            bf.add(key)
        return bf

    def add(self, key: bytes) -> None:
        h1, h2 = _hash_pair(key)
        for i in range(self.k):
            pos = (h1 + i * h2) % self.nbits
            self.bits[pos >> 3] |= 1 << (pos & 7)

    def may_contain(self, key: bytes) -> bool:
        h1, h2 = _hash_pair(key)
        for i in range(self.k):
            pos = (h1 + i * h2) % self.nbits
            if not self.bits[pos >> 3] & (1 << (pos & 7)):
                return False
        return True

    def to_bytes(self) -> bytes:
        return struct.pack("<IB", self.nbits, self.k) + bytes(self.bits)

    @classmethod
    def from_bytes(cls, data: bytes) -> "BloomFilter":
        nbits, k = struct.unpack_from("<IB", data, 0)
        return cls(nbits, k, bytearray(data[5:]))
