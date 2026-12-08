# Walkthrough: objstore-lsm

This document is for learning the project well enough to explain every line in
an interview. Read it top to bottom once, then use the file tour to read the
code side by side.

## 1. The problem and why it matters

Classic storage engines (RocksDB, LevelDB, the InnoDB B-tree) assume a local
disk: cheap small random writes, microsecond latency, data lost if the machine
dies. Cloud object storage (S3, GCS, Azure Blob) has the opposite profile:

| | local NVMe | object storage |
|---|---|---|
| durability | one machine | 11 nines, replicated across zones |
| latency per request | ~10-100 us | ~10-50 ms |
| cost model | buy the disk | pay per request (S3: USD 0.005 per 1,000 PUTs) and per GB-month |
| update in place | yes | no: objects are immutable, whole-object PUT |
| atomic primitives | fsync, rename | conditional PUT (`If-None-Match`, since Aug 2024 on S3) |

A growing set of systems now store their data directly on object storage
instead of local disks: SlateDB (an embedded LSM on object storage), Neon and
Turbopuffer, WarpStream (Kafka on S3), Delta Lake and Iceberg table formats.
The reason is operational: if the durable state lives in S3, compute nodes are
stateless and can be replaced or scaled in seconds.

An LSM tree (log-structured merge tree) is a natural fit because it never
updates anything in place. It only ever *creates* immutable files (WAL
segments and sorted tables) and later replaces groups of them with merged
ones. That is exactly what an object store is good at.

This project builds such an engine from scratch and measures the three
trade-offs that dominate its design:

1. **Write cost vs latency** (group commit): batching writes into fewer WAL
   objects is cheaper but each write waits longer for its acknowledgement.
2. **Read requests vs memory** (bloom filters, block cache): every avoided GET
   saves ~15 ms.
3. **Write amplification vs read amplification** (leveled vs tiered
   compaction).

It also deals with the hard correctness problem: with no lock server, how do
you make sure two processes never both act as the writer and corrupt the
database? The answer is *fencing with conditional PUTs*.

## 2. Architecture and data flow

```
            put/delete                          get / scan
                |                                   |
                v                                   v
    +-------------------+  group commit   +------------------+
    | WAL buffer        | --------------> | wal/<id>  (PUT)  |   ack = segment PUT returned
    +-------------------+                 +------------------+
                |
                v
    +-------------------+  memtable full  +------------------+
    | memtable (dict)   | --------------> | sst/<epoch>-<id> |   L0 table
    +-------------------+                 +------------------+
                                                  |
                                       compaction (leveled / tiered)
                                                  v
                                   L1, L2, ... sorted runs of SSTs
                                                  |
    manifest/<version>  <-- each change installs a new version with put_if_absent
```

**Write path.** `DB.put` gives the write the next sequence number, appends it
to an in-memory WAL buffer and applies it to the memtable. When the buffer
reaches `wal_batch_ops` writes (or the caller asks for `sync=True`), the
buffer is encoded as one checksummed segment and written as `wal/<id>`. Only
then is the write *acknowledged*: it survives any crash after that point.

**Flush.** When the memtable exceeds `memtable_bytes`, it is sorted and written
as an SSTable in L0. A new manifest version is installed that lists the table
and records `wal_replayed_upto`, the last WAL segment whose contents are now
inside SSTs. Those WAL segments are then deleted.

**Read path.** Newest data first: memtable, then L0 tables newest-first (they
may overlap), then each sorted run in `levels`. In a sorted run the tables do
not overlap, so a binary search over table key ranges finds the one candidate.
For each candidate the bloom filter is checked *before* any data block is
fetched; the first entry found (value or tombstone) wins.

**Recovery.** On open: read the latest manifest, install a new version with
`writer_epoch + 1`, replay every WAL segment newer than `wal_replayed_upto`
into the memtable, and write an empty "fence" WAL segment. Then delete SSTs
from older epochs that the manifest does not reference (orphans left by a
crash between uploading a table and installing the manifest).

## 3. File-by-file tour

| File | What to look at |
|---|---|
| `lsm/objstore.py` | The `ObjectStore` interface with only six operations. `put_if_absent` is the single primitive the whole correctness story rests on. `LocalDirStore` implements it with `os.link`, which fails if the target exists, so it is atomic. `MeteredStore` counts requests and turns them into modelled latency and dollars. `FaultyStore` simulates a crash at the N-th mutating request, optionally letting that request land ("torn": the PUT succeeded but the client never saw the ack). |
| `lsm/bloom.py` | Bloom filter with double hashing: two 64-bit hashes from one blake2b digest, position `i` is `h1 + i*h2 mod m`. `optimal_k` and `expected_fpr` are the textbook formulas. |
| `lsm/sstable.py` | The on-object format: data blocks with CRC32, an index of (first key, last key, offset, length) per block, the bloom filter and a footer. `TableReader` opens a table with **one** ranged GET for index + bloom, then one ranged GET per data block. Note the straddling-versions logic in `get`: multiple versions of a key can span two blocks, so the search starts at the first block whose *last* key is >= the key. |
| `lsm/manifest.py` | The manifest is a sequence of immutable objects `manifest/<n>`; installing version n+1 uses `put_if_absent`. If that name is taken, another writer got there first and this one is fenced. |
| `lsm/db.py` | The engine. Read in this order: `_open` (recovery and fencing), `_write` and `flush_wal` (group commit), `flush_memtable`, `get`, `_newest_per_key` (k-way heap merge used by scans and compactions), `_compact_leveled`, `_compact_tiered`. |
| `lsm/crashcheck.py` | The crash-consistency checker: runs a workload, crashes at every mutating request in turn, reopens and checks that every acknowledged write is visible and that nothing unwritten appears. |
| `lsm/workload.py` | YCSB workloads A/B/C and the scrambled Zipfian key generator (Gray et al. 1994), as used by YCSB. |
| `lsm/server.py`, `lsm/cli.py` | FastAPI HTTP API and an argparse CLI. |
| `bench/run_all.py` | The five experiments that produce `reports/results.json` and `reports/summary.png`. |
| `tests/` | Unit tests per module, a dict-model test for every compaction style, the crash-point tests, a mutation test that proves the crash checker can fail, and a Hypothesis stateful test. |

## 4. Key design decisions and trade-offs

**Fencing with conditional PUT, not a lock service.** Alternatives: a lease in
ZooKeeper/etcd/DynamoDB, or trusting an orchestrator to run only one writer.
Leases need a second system and are still unsafe without fencing tokens (a
paused process can wake up after its lease expired; see Kleppmann, "How to do
distributed locking"). Here, *the storage itself* rejects the stale writer:
every name a writer creates (`manifest/<n+1>`, `wal/<next id>`) is also the
name a newer writer claims, and creation uses `put_if_absent`. Three places
matter:

1. The new writer installs manifest version n+1 on open. The zombie's next
   manifest install also targets n+1 (or later): it fails.
2. The new writer writes an empty WAL fence segment at the next free id
   *after* replaying. If a zombie sneaks in a segment first, the fence write
   fails, the new writer replays that segment too, and retries one id higher.
   After the fence is in place the zombie's next WAL write fails, so every
   write the zombie ever acknowledged was replayed.
3. SST names include the writer epoch (`sst/<epoch>-<id>`). Without it, a
   zombie and the new writer could both pick table id 7 and the zombie could
   overwrite a live table before its manifest install failed. This bug is the
   kind of thing interviewers love; the test
   `test_zombie_memtable_flush_is_fenced` covers it.

**Explicit group commit instead of a timer.** Real systems (SlateDB's
`flush_interval`, Postgres `commit_delay`) flush on a timer *or* a size
threshold. Here the threshold is a count of writes and `sync=True` forces a
flush. That keeps the engine deterministic, which is what makes the
crash-point checker exhaustive. The cost is that a lone write without `sync`
waits until enough others arrive; the benchmark converts this into an
expected waiting time at an assumed arrival rate.

**One version per key, no snapshots.** Compaction keeps only the newest
version of each key. Adding MVCC snapshots would mean keeping versions newer
than the oldest live snapshot, which is a straightforward extension
(`TableReader.get` already accepts `max_seq`).

**Tombstones are dropped only at the bottom.** A delete must shadow older
values in lower levels. Dropping a tombstone during a non-bottom compaction
would resurrect the old value. The code drops tombstones only when the output
is the last run.

**Leveled vs tiered compaction.** Leveled (LevelDB/RocksDB default) keeps one
sorted run per level with a 10x size ratio. A key is rewritten roughly once per
level per 10x growth, so write amplification is high, but a point read probes
at most one table per level. Tiered (Cassandra STCS, RocksDB "universal")
merges several similar-sized runs at once, so data is rewritten less often but
there are more runs to probe and more duplicate data on disk. The experiment
measures exactly this.

**Pure Python.** The goal is clarity and measurable *request counts*, which
are independent of language speed. Wall-clock throughput is reported but is
not the point; on real S3 the per-request latency dwarfs CPU time.

## 5. How the evaluation works

`python -m bench.run_all --scale 10` runs five experiments (the README table is
from this run). The object store is in memory, wrapped in `MeteredStore`.
**Latencies and dollar costs are modelled** from request counts with
`CostModel` (20 ms per PUT, 15 ms per GET, 100 MB/s, S3 Standard list prices).
They are not network measurements. Request counts, bytes and amplification
factors *are* measured.

1. **Group commit.** Writes N keys with WAL batch sizes 1..256. Reports PUTs
   per 1,000 writes, dollars per million writes, and the modelled ack latency
   = PUT latency + average wait for the batch to fill at 1,000 writes/s, i.e.
   `(B-1)/(2*rate)`. Batch size 1 is the baseline (one object per write).
2. **Bloom filters.** Loads N keys with leveled compaction, then looks up
   missing and present keys with the block cache disabled. Reports object GETs
   per lookup. With 0 bits per key every missing lookup that falls inside a
   table's key range costs a GET per table.
3. **Compaction.** Loads N keys plus about N Zipfian updates under `none`,
   `tiered` and `leveled`. Reports write amplification (bytes written to WAL +
   SSTs divided by user bytes), space amplification (SST bytes / logical live
   bytes), tables probed per get, and object GETs per get with the bloom
   filter on.
4. **YCSB A/B/C** with block caches of 0, 256 and 4,096 blocks: GETs and PUTs
   per operation, cache hit rate, modelled store time and dollar cost per
   million operations.
5. **Crash consistency.** 10 seeds x 400 operations, every mutating request as
   a crash point, with and without torn writes. Reports violations.

How to read them: look at the *shape* of the trade-offs, not the absolute
numbers. The memtable and level sizes are scaled down (256 KB memtable, 2 MB
L1) so that a 1M-key run produces several levels; production systems use
64 MB+ memtables and the absolute counts would differ, but the ratios between
strategies hold.

## 6. Likely interview questions

1. **Why is an LSM tree a better fit for object storage than a B-tree?**
   A B-tree updates pages in place; on S3 each page update is a whole-object
   PUT costing ~20 ms and USD 0.000005. An LSM only creates immutable objects
   and batches many writes into each one.

2. **When is a write durable in your engine?** When the WAL segment containing
   it has been PUT, i.e. `flush_wal` (or `sync=True`) returned. Writes still
   in the buffer can be lost in a crash; the crash checker allows that but
   never allows losing an acknowledged write.

3. **What is group commit and what does it trade?** Many writes share one log
   write. Cost and request rate drop by the batch factor; latency rises by the
   time spent waiting for the batch to fill.

4. **How do you prevent two writers corrupting the database?** Fencing via
   `put_if_absent` on names that a newer writer also claims (manifest version,
   WAL fence segment, epoch-qualified SST names). See section 4.

5. **Why not just use a lock with a TTL?** A process can pause (GC, VM freeze)
   past its TTL and then write. Without a fencing check at the storage layer
   the lock alone is unsafe.

6. **What does a bloom filter guarantee?** No false negatives; false positives
   at rate about `(1 - e^(-kn/m))^k`. At 10 bits per key with k = 7 that is
   about 0.8%.

7. **What is write amplification, and why is leveled compaction's higher?**
   Bytes physically written per byte the user wrote. In leveled compaction a
   key moves through every level, and each move rewrites overlapping data in
   the next level (up to ~10x per level). Tiered compaction rewrites data less
   often but leaves more overlapping runs.

8. **What are read and space amplification?** Read amp: tables or requests per
   lookup. Space amp: stored bytes / live data bytes, which rises with
   duplicate versions and tombstones not yet compacted.

9. **Why can tombstones only be dropped at the bottom level?** An older value
   may still exist below; dropping the tombstone early would resurrect it.

10. **How does recovery work after a crash mid-flush?** The SST may be
    uploaded but the manifest not installed. The WAL still holds the data
    (WAL is deleted only after the manifest is installed), so replay rebuilds
    the memtable; the orphan SST is deleted on open because its epoch is older
    and no manifest references it.

11. **How did you test crash safety?** Deterministic crash injection at every
    mutating request (several thousand crash points), with and without torn
    writes, plus a mutation test that disables WAL replay and checks the
    checker catches it, plus a Hypothesis stateful model test.

12. **Why does a point lookup sometimes cost more than one GET even with
    bloom filters?** Bloom false positives, and multiple versions of a key in
    different runs: the newest is found first, but L0 tables overlap.

13. **What would you change to run on real S3?** Implement the store
    interface with boto3 (`put_object` with `IfNoneMatch="*"` for
    `put_if_absent`, `get_object` with `Range`), add a background timer for
    WAL flushes, parallelise compaction uploads, and add a local disk cache for
    SST blocks.

14. **How would you support multiple readers?** Readers poll the latest
    manifest and open its tables read-only. Because objects are immutable,
    readers need no coordination; the writer must delay deleting obsolete
    objects (a grace period) so readers holding an old manifest still find
    them.

15. **Why are the latencies modelled instead of measured?** The run uses an
    in-memory store so results are reproducible and free. Request counts are
    exact; converting them to time and dollars with stated assumptions is
    honest and easy to redo with other numbers.

## 7. Concepts to study further

- O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)", 1996:
  https://www.cs.umb.edu/~poneil/lsmtree.pdf
- LevelDB implementation notes (levels, compaction):
  https://github.com/google/leveldb/blob/main/doc/impl.md
- RocksDB wiki, leveled and universal compaction:
  https://github.com/facebook/rocksdb/wiki/Compaction
- Dayan et al., "Monkey: Optimal Navigable Key-Value Store" (bloom filter
  allocation across levels), SIGMOD 2017: https://stratos.seas.harvard.edu/files/stratos/files/monkeykeyvaluestore.pdf
- SlateDB design docs (LSM on object storage, fencing):
  https://slatedb.io/
- Amazon S3 conditional writes:
  https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
- Martin Kleppmann, "How to do distributed locking" (fencing tokens):
  https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
- Kirsch and Mitzenmacher, "Less Hashing, Same Performance: Building a Better
  Bloom Filter" (double hashing): https://www.eecs.harvard.edu/~michaelm/postscripts/rsa2008.pdf
- Cooper et al., "Benchmarking Cloud Serving Systems with YCSB", SoCC 2010:
  https://courses.cs.duke.edu/fall13/cps296.4/838-CloudPapers/ycsb.pdf
