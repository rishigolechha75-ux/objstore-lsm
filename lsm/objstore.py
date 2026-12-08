"""Object-store abstraction used by the engine.

The engine never touches a filesystem directly. Everything it persists
(WAL segments, SSTables, manifests) is an immutable object addressed by a
string key, which is the model offered by S3, GCS and Azure Blob. The
interface is deliberately small:

* ``put``            unconditional write of a whole object
* ``put_if_absent``  conditional create (S3 ``If-None-Match: *``); this is the
                     only primitive the engine needs for writer fencing
* ``get`` / ``get_range``  whole-object and byte-range reads
* ``list`` / ``delete``

Three backends are provided:

* :class:`MemoryStore`   in-process dict, used by tests and benchmarks
* :class:`LocalDirStore` a directory on disk, atomic via rename / O_EXCL
* :class:`MeteredStore`  wrapper that counts requests and bytes and applies a
                         simple latency / price model
* :class:`FaultyStore`   wrapper that raises :class:`Crash` after N requests,
                         used to test crash recovery
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field


class ObjectExists(Exception):
    """Raised by ``put_if_absent`` when the key already exists."""


class ObjectNotFound(KeyError):
    """Raised when reading a key that does not exist."""


class Crash(Exception):
    """Simulated process crash raised by :class:`FaultyStore`."""


class ObjectStore:
    """Abstract base class; see module docstring for semantics."""

    def put(self, key: str, data: bytes) -> None:
        raise NotImplementedError

    def put_if_absent(self, key: str, data: bytes) -> None:
        raise NotImplementedError

    def get(self, key: str) -> bytes:
        raise NotImplementedError

    def get_range(self, key: str, start: int, length: int) -> bytes:
        return self.get(key)[start:start + length]

    def list(self, prefix: str) -> list[str]:
        raise NotImplementedError

    def delete(self, key: str) -> None:
        raise NotImplementedError


class MemoryStore(ObjectStore):
    """Thread-safe in-memory object store."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self._lock = threading.Lock()

    def put(self, key: str, data: bytes) -> None:
        with self._lock:
            self._data[key] = bytes(data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        with self._lock:
            if key in self._data:
                raise ObjectExists(key)
            self._data[key] = bytes(data)

    def get(self, key: str) -> bytes:
        try:
            return self._data[key]
        except KeyError:
            raise ObjectNotFound(key) from None

    def get_range(self, key: str, start: int, length: int) -> bytes:
        return self.get(key)[start:start + length]

    def list(self, prefix: str) -> list[str]:
        with self._lock:
            return sorted(k for k in self._data if k.startswith(prefix))

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def total_bytes(self, prefix: str = "") -> int:
        """Bytes stored under ``prefix`` (used for space amplification)."""
        with self._lock:
            return sum(len(v) for k, v in self._data.items() if k.startswith(prefix))


class LocalDirStore(ObjectStore):
    """Objects stored as files under ``root``; keys may contain ``/``.

    Writes go to a temp file and are renamed into place, so readers never see
    a partial object. ``put_if_absent`` uses ``os.link`` which fails if the
    target exists, giving an atomic create-if-absent on POSIX filesystems.
    """

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)

    def _path(self, key: str) -> str:
        if key.startswith("/") or ".." in key.split("/"):
            raise ValueError(f"invalid key {key!r}")
        return os.path.join(self.root, key)

    def _write_tmp(self, path: str, data: bytes) -> str:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        return tmp

    def put(self, key: str, data: bytes) -> None:
        path = self._path(key)
        os.replace(self._write_tmp(path, data), path)

    def put_if_absent(self, key: str, data: bytes) -> None:
        path = self._path(key)
        tmp = self._write_tmp(path, data)
        try:
            os.link(tmp, path)
        except FileExistsError:
            raise ObjectExists(key) from None
        finally:
            os.unlink(tmp)

    def get(self, key: str) -> bytes:
        try:
            with open(self._path(key), "rb") as f:
                return f.read()
        except FileNotFoundError:
            raise ObjectNotFound(key) from None

    def get_range(self, key: str, start: int, length: int) -> bytes:
        try:
            with open(self._path(key), "rb") as f:
                f.seek(start)
                return f.read(length)
        except FileNotFoundError:
            raise ObjectNotFound(key) from None

    def list(self, prefix: str) -> list[str]:
        out = []
        for dirpath, _, files in os.walk(self.root):
            for name in files:
                if ".tmp-" in name:
                    continue
                key = os.path.relpath(os.path.join(dirpath, name), self.root).replace(os.sep, "/")
                if key.startswith(prefix):
                    out.append(key)
        return sorted(out)

    def delete(self, key: str) -> None:
        try:
            os.unlink(self._path(key))
        except FileNotFoundError:
            pass


@dataclass
class CostModel:
    """Latency and price assumptions for an S3-standard-like store.

    Defaults: first-byte latency of 20 ms for PUT and 15 ms for GET, plus
    transfer at 100 MB/s; prices of USD 0.005 per 1,000 PUT/LIST and USD
    0.0004 per 1,000 GET requests (S3 Standard list prices, us-east-1).
    These are assumptions, not measurements; they only turn request counts
    into comparable numbers.
    """

    put_latency_s: float = 0.020
    get_latency_s: float = 0.015
    bandwidth_bps: float = 100e6
    put_price: float = 0.005 / 1000
    get_price: float = 0.0004 / 1000


@dataclass
class Metrics:
    puts: int = 0
    gets: int = 0
    lists: int = 0
    deletes: int = 0
    bytes_written: int = 0
    bytes_read: int = 0
    modelled_latency_s: float = 0.0
    by_prefix: dict = field(default_factory=dict)

    def snapshot(self) -> "Metrics":
        m = Metrics(**{k: v for k, v in self.__dict__.items() if k != "by_prefix"})
        m.by_prefix = {k: dict(v) for k, v in self.by_prefix.items()}
        return m

    def minus(self, other: "Metrics") -> "Metrics":
        m = Metrics()
        for k in ("puts", "gets", "lists", "deletes", "bytes_written", "bytes_read", "modelled_latency_s"):
            setattr(m, k, getattr(self, k) - getattr(other, k))
        for p, d in self.by_prefix.items():
            od = other.by_prefix.get(p, {})
            m.by_prefix[p] = {k: v - od.get(k, 0) for k, v in d.items()}
        return m

    def cost_usd(self, model: CostModel) -> float:
        return (self.puts + self.lists) * model.put_price + self.gets * model.get_price


class MeteredStore(ObjectStore):
    """Wraps a store and records request counts, bytes and modelled latency."""

    def __init__(self, inner: ObjectStore, model: CostModel | None = None) -> None:
        self.inner = inner
        self.model = model or CostModel()
        self.metrics = Metrics()
        self._lock = threading.Lock()

    def _rec(self, kind: str, key: str, nbytes: int) -> None:
        prefix = key.split("/", 1)[0]
        with self._lock:
            m = self.metrics
            d = m.by_prefix.setdefault(prefix, {"puts": 0, "gets": 0, "bytes_written": 0, "bytes_read": 0})
            if kind == "put":
                m.puts += 1
                m.bytes_written += nbytes
                d["puts"] += 1
                d["bytes_written"] += nbytes
                m.modelled_latency_s += self.model.put_latency_s + nbytes / self.model.bandwidth_bps
            elif kind == "get":
                m.gets += 1
                m.bytes_read += nbytes
                d["gets"] += 1
                d["bytes_read"] += nbytes
                m.modelled_latency_s += self.model.get_latency_s + nbytes / self.model.bandwidth_bps
            elif kind == "list":
                m.lists += 1
            elif kind == "delete":
                m.deletes += 1

    def put(self, key, data):
        self.inner.put(key, data)
        self._rec("put", key, len(data))

    def put_if_absent(self, key, data):
        self._rec("put", key, len(data))  # a rejected conditional PUT is still billed
        self.inner.put_if_absent(key, data)

    def get(self, key):
        data = self.inner.get(key)
        self._rec("get", key, len(data))
        return data

    def get_range(self, key, start, length):
        data = self.inner.get_range(key, start, length)
        self._rec("get", key, len(data))
        return data

    def list(self, prefix):
        self._rec("list", prefix, 0)
        return self.inner.list(prefix)

    def delete(self, key):
        self._rec("delete", key, 0)
        self.inner.delete(key)


class FaultyStore(ObjectStore):
    """Raises :class:`Crash` on the request after ``crash_after`` successful
    mutating requests. Reads are never failed, so the crash point is always
    "between two writes", which is how a real process crash looks to an
    object store whose writes are atomic.

    Set ``torn`` to emulate a crash *during* an unconditional put that still
    lands (the client never sees the ack): the object is written, then Crash
    is raised.
    """

    def __init__(self, inner: ObjectStore, crash_after: int | None = None, torn: bool = False) -> None:
        self.inner = inner
        self.crash_after = crash_after
        self.torn = torn
        self.writes = 0
        self.crashed = False

    def _tick(self) -> bool:
        if self.crashed:
            raise Crash("store unusable after crash")
        if self.crash_after is not None and self.writes >= self.crash_after:
            self.crashed = True
            return True
        self.writes += 1
        return False

    def put(self, key, data):
        if self._tick():
            if self.torn:
                self.inner.put(key, data)
            raise Crash(f"crash at put {key}")
        self.inner.put(key, data)

    def put_if_absent(self, key, data):
        if self._tick():
            if self.torn:
                try:
                    self.inner.put_if_absent(key, data)
                except ObjectExists:
                    pass
            raise Crash(f"crash at put_if_absent {key}")
        self.inner.put_if_absent(key, data)

    def get(self, key):
        return self.inner.get(key)

    def get_range(self, key, start, length):
        return self.inner.get_range(key, start, length)

    def list(self, prefix):
        return self.inner.list(prefix)

    def delete(self, key):
        if self._tick():
            raise Crash(f"crash at delete {key}")
        self.inner.delete(key)
