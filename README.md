# objstore-lsm

A key-value database that keeps everything in object storage, the way you'd build one on top
of S3. The engine is written from scratch in Python with only the standard library.

Object storage is cheap and hard to lose data in, but awkward for a database. You can't append
to an object or change part of one, every request takes milliseconds, and you pay per request.
So most of this project is about making fewer requests without losing writes. SlateDB is a real
system built on the same idea.

## Try it

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

python -m lsm.cli --dir data/db put user1 alice
python -m lsm.cli --dir data/db get user1
python -m lsm.cli --dir data/db scan --start user --limit 10
python -m lsm.cli --dir data/db info
```

There's an HTTP API as well:

```bash
python -m lsm.cli --dir data/db serve --port 8000
curl -X PUT --data-binary hello "localhost:8000/kv/greeting?sync=true"
curl localhost:8000/kv/greeting
```

or `docker build -t objstore-lsm . && docker run -p 8000:8000 objstore-lsm`.

Note that no S3 backend is included. It runs against a local folder or memory, so you don't
need a cloud account. Adding S3 means implementing the same small interface with boto3.

## How it works

Writes collect in a buffer and go out together as one write-ahead log object. A write is safe
once that upload returns. The same data sits in memory until there's enough to write out as a
sorted table (an SSTable), and a manifest file lists which tables make up the database.

A read checks memory first, then the tables from newest to oldest. Each table has a bloom filter
that can say "definitely not here", which saves a request. If the key might be there, only the
one block that could hold it is fetched.

Over time old versions pile up, so tables get merged as part of normal writes. Both
common strategies are implemented, leveled and size-tiered.

The part I find most interesting is what happens when two processes both think they're the
writer. There's no lock service. Every new object is created with "only if this name doesn't
exist", and a new writer claims the next name in the sequence. When the old writer wakes up and
tries to write, the name is taken, so it knows it has been replaced and stops.

## What I measured

These are request counts from a run with 1M keys and 100-byte values. Dollar and latency figures
are worked out from those counts using S3 list prices, 20 ms per PUT and 15 ms per GET. Nothing
here ran against real S3.

**Batching writes.** Sending 64 writes per object instead of one takes the cost of a million
writes from $5.00 to $0.08. The price is waiting: at 1,000 writes a second, the average
acknowledgement goes from 20 ms to 51.6 ms.

**Bloom filters.** Looking up a key that doesn't exist takes 5.27 requests without filters and
0.04 with 10 bits per key. The false positive rate came out at 0.0080 against 0.0082 in theory.

**Merging tables:**

| | Bytes written per byte put in | Space used vs live data | Tables checked per read |
|---|---|---|---|
| Never merge | 2.06x | 1.87x | 97.1 |
| Size-tiered | 5.34x | 1.48x | 3.1 |
| Leveled | 13.95x | 1.30x | 2.5 |

Leveled reads best and wastes the least space, but writes 2.6 times as much as tiered. Neither
is simply better.

![summary](reports/summary.png)

The YCSB results and everything else are in `reports/results.json`. To reproduce:

```bash
python -m bench.run_all --scale 10    # about 5 minutes
python -m bench.run_all --scale 1     # about 15 seconds
```

## Does it lose data?

The crash checker runs random operations and kills the database at every single request that
changes something, then reopens it and compares. That's 2,269 crash points, and no acknowledged
write was lost. Another 2,269 cover the nastier case where the upload succeeded but the reply
never arrived, also with no losses.

A checker that never complains isn't worth much, so one test turns log replay off on purpose and
makes sure the checker notices.

```bash
python -m pytest -q                                      # 38 tests
python -m lsm.cli crashcheck --seeds 5 --ops 400 --torn
```

## Limits

- One writer at a time, and merging happens inline, so some writes stall while it runs.
- No snapshots or transactions across reads.
- Tables are much smaller than in a real system (1 MB) so that a 1M-key run fills several levels.
  Compare the strategies with each other, not the absolute numbers with RocksDB.
- The workload is generated, not taken from a real application.

[WALKTHROUGH.md](WALKTHROUGH.md) has the full design. The engine itself is `lsm/db.py`.

MIT licensed.
