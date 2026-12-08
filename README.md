# objstore-lsm

A log-structured merge-tree (LSM) key-value storage engine that keeps all of
its durable state on object storage (S3-style: immutable objects, whole-object
PUT, ranged GET, conditional create). It is built from scratch in Python and
includes:

- a group-commit write-ahead log, where each batch of writes becomes one object;
- SSTables with checksummed blocks, a block index and bloom filters, read with ranged GETs;
- a versioned manifest with **writer fencing through conditional PUT**, so a stale
  ("zombie") writer cannot corrupt the database and no lock service is needed;
- leveled and size-tiered compaction, with tombstone handling;
- crash recovery, checked by injecting a crash at every mutating request;
- an LRU block cache, a FastAPI HTTP API and a CLI;
- a benchmark suite that measures request counts and amplification, and converts
  them into modelled latency and cost.

The design follows the same ideas as SlateDB and other "storage on S3" systems.
[WALKTHROUGH.md](WALKTHROUGH.md) explains the design in depth.

## Key results

All numbers come from `python -m bench.run_all --scale 10` and are copied
from [reports/results.json](reports/results.json). Setup: Python 3.12 on an Apple
M-series laptop, an in-memory object store, 100-byte values. Request counts,
bytes and amplification factors are measured. **Latency and dollar figures are
modelled** from request counts: 20 ms per PUT, 15 ms per GET, 100 MB/s, and
S3 Standard list prices of USD 0.005 per 1k PUT and USD 0.0004 per 1k GET.

**1. Group commit (200,000 writes).** Baseline: batch size 1, one object per write.

| writes per WAL segment | PUTs per 1k writes | USD per million writes | modelled ack latency at 1k writes/s |
|---|---|---|---|
| 1 (baseline) | 1000.0 | 5.0 | 20.0 ms |
| 16 | 62.5 | 0.3125 | 27.5 ms |
| 64 (default) | 15.625 | 0.0781 | 51.6 ms |
| 256 | 3.91 | 0.0196 | 147.8 ms |

A batch of 64 cuts WAL request cost 64x. In exchange, at 1,000 writes/s each
write waits on average 31.5 ms longer to be acknowledged.

**2. Bloom filters (1,000,000 keys, 132 SSTs, 50,000 lookups, no block cache).**

| bits per key | GETs per missing-key lookup | GETs per present-key lookup | measured block-fetch rate per in-range table (missing keys) | theoretical FPR |
|---|---|---|---|---|
| 0 (baseline) | 5.2741 | 5.3065 | 0.9708 | 1.0 |
| 5 | 0.4851 | 1.391 | 0.0893 | 0.0918 |
| 10 (default) | 0.0433 | 1.0354 | 0.008 | 0.0082 |
| 15 | 0.0038 | 1.0031 | 0.0007 | 0.0007 |

At 10 bits per key (about 1.2 MB of filter per million keys), a lookup for a
missing key costs 0.0433 GETs instead of 5.27. The measured false-positive
rates match the theoretical values.

**3. Compaction strategy (1M inserts plus about 1M Zipfian updates, 50,000 Zipfian reads).**

| compaction | write amplification | space amplification | sorted runs | tables probed per get | object GETs per get |
|---|---|---|---|---|---|
| none (baseline) | 2.0601 | 1.869 | 842 | 97.1326 | 1.7847 |
| size-tiered | 5.3417 | 1.4825 | 8 | 3.0832 | 1.0208 |
| leveled | 13.9459 | 1.3024 | 5 | 2.4936 | 1.0162 |

This is the textbook trade-off. Leveled compaction writes 2.6x more bytes than
tiered, but it stores less redundant data and probes fewer tables per read.
Without compaction, each read checks 97 bloom filters and runs of duplicate
versions pile up.

**4. YCSB (500,000 records, 200,000 Zipfian operations, leveled compaction).**

| workload | block cache (4 KB blocks) | object GETs per op | cache hit rate | modelled store time per op | USD per million ops |
|---|---|---|---|---|---|
| A (50% update) | 0 | 0.4051 | 0.0 | 6.2729 ms | 0.2076 |
| A | 4096 | 0.2548 | 0.3719 | 4.0117 ms | 0.1475 |
| B (5% update) | 0 | 0.577 | 0.0 | 8.6966 ms | 0.2351 |
| B | 4096 | 0.3045 | 0.4726 | 4.5966 ms | 0.1261 |
| C (read only) | 0 | 1.0084 | 0.0 | 15.1677 ms | 0.4034 |
| C | 4096 | 0.3459 | 0.6572 | 5.2029 ms | 0.1384 |

Workload A needs fewer GETs per read than C. Under a Zipfian distribution the
hot keys were recently updated, so they are still in the memtable.

**5. Crash consistency.** 10 seeds x 400 operations, with a crash injected at
every mutating object-store request: 2,269 crash points, 0 violations. The same
holds with "torn" writes, where the crashing PUT lands but its ack is lost
(2,269 points, 0 violations). A mutation test disables WAL replay and confirms
that the checker then reports violations.

![summary](reports/summary.png)

## Architecture

```mermaid
flowchart LR
    C[client: put / delete] --> WB[WAL buffer]
    WB -- group commit, put_if_absent --> W[(wal/&lt;id&gt;)]
    WB --> M[memtable]
    M -- full --> L0[(sst/&lt;epoch&gt;-&lt;id&gt;  L0)]
    L0 -- compaction --> L1[(L1 .. Ln sorted runs)]
    L0 & L1 -. listed in .-> MF[(manifest/&lt;version&gt;)]
    R[client: get / scan] --> M
    R --> BF{bloom filter}
    BF -- maybe --> BC[block cache] -- miss --> RG[ranged GET of one block]
```

```
object layout
  manifest/00000000000000000042   JSON: writer epoch, L0 + runs, wal_replayed_upto
  wal/00000000000000000107        checksummed batch of (key, seq, kind, value)
  sst/000003-0000000188           data blocks | index | bloom | footer
```

### How it works

- **Writes** get a sequence number and go into the WAL buffer and the memtable.
  When the buffer holds `wal_batch_ops` writes, or when `sync=True` is passed, it
  is written as one WAL object. A write counts as durable once that PUT
  returns.
- **Flush:** a full memtable becomes a sorted L0 SSTable. A new manifest version
  records it, and the WAL segments it covers are then deleted.
- **Reads** check the memtable, then the L0 tables from newest to oldest, then
  each sorted run (binary search over table key ranges). For each candidate
  table the bloom filter runs before any data GET.
- **Fencing:** on open, a writer installs manifest version `n+1` with a bumped
  epoch, replays the WAL, and writes an empty fence segment at the next WAL id.
  Every object is created with `put_if_absent` under a name that a newer writer
  would also claim. A zombie writer therefore gets `ObjectExists` on its next
  WAL, SST or manifest write and stops (`Fenced`). Acknowledged writes are never
  lost to a takeover.
- **Compaction:** in leveled mode, L0 merges into L1, and a level over its
  size limit (8 MB x 10^i by default) pushes one table into the next level.
  In tiered mode, 4 or more adjacent runs within a 4x size band are merged. A
  merge keeps only the newest version of each key and drops tombstones only at
  the bottom run.

## Tech stack

Python 3.12 using only the standard library for the engine (struct, zlib,
hashlib, heapq), FastAPI and uvicorn for the HTTP API, pytest and Hypothesis
for tests, matplotlib for charts, Docker, and GitHub Actions.

## Setup and usage

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
```

```bash
python -m lsm.cli --dir data/db put user1 alice
python -m lsm.cli --dir data/db get user1
python -m lsm.cli --dir data/db scan --start user --limit 10
python -m lsm.cli --dir data/db info
python -m lsm.cli crashcheck --seeds 5 --ops 400 --torn
```

HTTP API (stores objects under `data/db` with the local-directory backend):

```bash
python -m lsm.cli --dir data/db serve --port 8000
curl -X PUT --data-binary hello "localhost:8000/kv/greeting?sync=true"
curl localhost:8000/kv/greeting
curl localhost:8000/stats
```

Docker:

```bash
docker build -t objstore-lsm . && docker run -p 8000:8000 objstore-lsm
```

## Tests and benchmarks

```bash
python -m pytest -q                       # 38 tests
python -m bench.run_all --scale 10        # results in the README (about 5 minutes)
python -m bench.run_all --scale 1         # quick run (about 15 seconds)
```

The tests cover object-store semantics on both backends; the SSTable format,
including corruption detection and multi-version keys that span blocks; bloom
filter false-positive rates; a random-operation dict model for each compaction
style with reopen; recovery of unflushed WAL; atomic write batches; zombie
writer fencing on both the WAL path and the flush path; garbage collection;
exhaustive crash points; a mutation test of the crash checker; a Hypothesis
stateful test; and the HTTP API and CLI.

## Project structure

```
lsm/
  objstore.py     object-store interface; memory, local-dir, metered and faulty backends
  bloom.py        bloom filter (double hashing)
  sstable.py      SST format, writer, reader, block cache
  manifest.py     versioned manifest and fencing
  db.py           engine: WAL, memtable, flush, reads, recovery, compaction
  crashcheck.py   crash-point consistency checker
  workload.py     YCSB workloads, scrambled Zipfian generator
  server.py       FastAPI app
  cli.py          command-line interface
bench/run_all.py  experiments -> reports/results.json, reports/summary.png
tests/            pytest suite
```

## Limitations

- The engine has a single writer and is synchronous: flushes and compactions run
  inline on the write path, and there is no background thread or timer-based WAL
  flush.
- There are no MVCC snapshots. Compaction keeps only the newest version of each
  key.
- No S3 backend ships, so everything was run against the in-memory and
  local-directory stores. An S3 backend needs about 40 lines with boto3
  (`put_object(IfNoneMatch="*")` for `put_if_absent`, `get_object(Range=...)`).
  It was left out so the project runs without cloud credentials.
- Latency and cost are modelled from request counts, not measured over a
  network. Wall-clock throughput in `results.json` measures the Python engine
  on an in-memory store and is CPU-bound and noisy; do not compare it with
  RocksDB or SlateDB.
- The sizes are scaled down so that a 1M-key run produces several levels:
  256 KB memtables, 1 MB tables and a 2 MB L1. Production engines use 64 MB+
  memtables, so absolute request counts would differ; the comparisons between
  strategies are the meaningful part.
- The workloads are synthetic YCSB-style key/value streams (Cooper et al.
  2010), not a recorded production trace.

## License

MIT, see [LICENSE](LICENSE).
