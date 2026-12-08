"""Run every experiment and write reports/results.json plus charts.

Usage:  python -m bench.run_all [--scale 1.0]

``--scale`` multiplies record and operation counts (default sizes are chosen
so the whole suite finishes in a few minutes on a laptop CPU).

All object-store latencies and dollar costs are *modelled* from request
counts using :class:`lsm.objstore.CostModel`; the store itself is in memory.
Wall-clock throughput numbers are real but measure the Python engine on an
in-memory store, not network I/O.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import time

from lsm.bloom import expected_fpr
from lsm.crashcheck import check
from lsm.db import DB, Options
from lsm.objstore import CostModel, MemoryStore, MeteredStore
from lsm.workload import key_of, value_of, ycsb_ops

VALUE = 100
REPORTS = os.path.join(os.path.dirname(__file__), "..", "reports")


def r4(x: float) -> float:
    return round(x, 4)


def load(db: DB, n: int) -> None:
    for i in range(n):
        db.put(key_of(i), value_of(i, 0, VALUE))
    db.flush_wal()


# --------------------------------------------------------------- E1 group commit
def exp_group_commit(n_writes: int) -> dict:
    """WAL segments per write vs. batch size."""
    model = CostModel()
    rate = 1000.0  # assumed arrival rate for the batching-delay estimate
    rows = []
    for batch in (1, 4, 16, 64, 256):
        store = MeteredStore(MemoryStore(), model)
        db = DB(store, Options(wal_batch_ops=batch, memtable_bytes=1 << 40, compaction="none"))
        before = store.metrics.snapshot()
        for i in range(n_writes):
            db.put(key_of(i), value_of(i, 0, VALUE))
        db.flush_wal()
        d = store.metrics.minus(before)
        seg_bytes = d.bytes_written / max(1, d.puts)
        put_latency = model.put_latency_s + seg_bytes / model.bandwidth_bps
        rows.append({
            "batch_ops": batch,
            "wal_puts": d.puts,
            "puts_per_1k_writes": r4(1000 * d.puts / n_writes),
            "usd_per_million_writes": r4(1e6 * d.puts * model.put_price / n_writes),
            "mean_segment_bytes": round(seg_bytes, 1),
            "modelled_put_latency_ms": r4(1000 * put_latency),
            "modelled_ack_latency_ms_at_1k_wps": r4(1000 * (put_latency + (batch - 1) / (2 * rate))),
        })
    return {"n_writes": n_writes, "value_bytes": VALUE, "arrival_rate_wps": rate, "rows": rows}


# ------------------------------------------------------------------ E2 bloom filter
def exp_bloom(n_records: int, n_lookups: int) -> dict:
    rows = []
    for bits in (0, 2, 5, 10, 15):
        inner = MemoryStore()
        store = MeteredStore(inner)
        opts = Options(bloom_bits_per_key=bits, block_cache_blocks=0, memtable_bytes=256 << 10,
                       compaction="leveled", level_base_bytes=2 << 20, target_file_bytes=1 << 20)
        db = DB(store, opts)
        load(db, n_records)
        db.flush_memtable()
        res = {"bloom_bits_per_key": bits, "expected_fpr": r4(expected_fpr(bits)) if bits else 1.0}
        for label, base in (("missing", 10 * n_records), ("present", 0)):
            db2 = DB(store, opts)   # fresh reader cache; the reopen itself is not timed
            for t in db2.man.all_tables():   # open readers (index + bloom fetch) up front
                db2._reader(t)
            g0, probed0 = store.metrics.gets, db2.stats.tables_probed
            blocks0 = sum(r.block_reads for r in db2._readers.values())
            t0 = time.perf_counter()
            for i in range(n_lookups):
                v = db2.get(key_of(base + i))
                if label == "present":
                    assert v is not None
            dt = time.perf_counter() - t0
            gets = store.metrics.gets - g0
            probed = db2.stats.tables_probed - probed0
            blocks = sum(r.block_reads for r in db2._readers.values()) - blocks0
            res[label] = {"gets_per_lookup": r4(gets / n_lookups),
                          "tables_in_range_per_lookup": r4(probed / n_lookups),
                          "lookups_per_s": round(n_lookups / dt, 1)}
            if label == "missing":
                res["block_fetch_rate_per_in_range_table"] = r4(blocks / probed) if probed else 0.0
            db2.closed = True
        res["sst_files"] = len(db.man.all_tables())
        rows.append(res)
    return {"n_records": n_records, "n_lookups": n_lookups, "rows": rows}


# ---------------------------------------------------------- E3 compaction styles
def exp_compaction(n_records: int, n_updates: int, n_lookups: int) -> dict:
    rows = []
    for style in ("none", "tiered", "leveled"):
        inner = MemoryStore()
        store = MeteredStore(inner)
        opts = Options(compaction=style, memtable_bytes=256 << 10, target_file_bytes=1 << 20,
                       level_base_bytes=2 << 20, level_ratio=10, block_cache_blocks=0)
        db = DB(store, opts)
        t0 = time.perf_counter()
        load(db, n_records)
        upd = ycsb_ops("A", n_records, n_updates * 2, seed=11)
        version = 0
        live = {}
        for op, i in upd:
            if op == "update":
                version += 1
                v = value_of(i, version, VALUE)
                db.put(key_of(i), v)
                live[i] = v
        db.flush_memtable()
        load_s = time.perf_counter() - t0
        logical = sum(len(key_of(i)) + VALUE for i in range(n_records))
        sst_bytes = inner.total_bytes("sst/")
        g0 = store.metrics.gets
        p0 = db.stats.tables_probed
        t1 = time.perf_counter()
        for op, i in ycsb_ops("C", n_records, n_lookups, seed=5):
            v = db.get(key_of(i))
            assert v == live.get(i, value_of(i, 0, VALUE))
        read_s = time.perf_counter() - t1
        rows.append({
            "compaction": style,
            "write_amplification": r4(db.stats.write_amplification),
            "space_amplification": r4(sst_bytes / logical),
            "sst_files": len(db.man.all_tables()),
            "sorted_runs": len(db.man.l0) + len(db.man.levels),
            "compactions": db.stats.compactions,
            "tables_probed_per_get": r4((db.stats.tables_probed - p0) / n_lookups),
            "object_gets_per_get": r4((store.metrics.gets - g0) / n_lookups),
            "write_ops_per_s": round((n_records + version) / load_s, 1),
            "get_ops_per_s": round(n_lookups / read_s, 1),
            "shape": db.shape()["runs"],
        })
    return {"n_records": n_records, "n_updates_approx": n_updates, "n_lookups": n_lookups, "rows": rows}


# ------------------------------------------------------------- E4 YCSB + cache
def exp_ycsb(n_records: int, n_ops: int) -> dict:
    model = CostModel()
    rows = []
    for wl in ("A", "B", "C"):
        for cache in (0, 256, 4096):
            inner = MemoryStore()
            store = MeteredStore(inner, model)
            opts = Options(block_cache_blocks=cache, memtable_bytes=256 << 10,
                           target_file_bytes=1 << 20, level_base_bytes=2 << 20, wal_batch_ops=64)
            db = DB(store, opts)
            load(db, n_records)
            db.flush_memtable()
            db = DB(store, opts)   # cold cache
            before = store.metrics.snapshot()
            t0 = time.perf_counter()
            reads = 0
            for op, i in ycsb_ops(wl, n_records, n_ops, seed=21):
                if op == "read":
                    reads += 1
                    db.get(key_of(i))
                else:
                    db.put(key_of(i), value_of(i, 1, VALUE))
            db.flush_wal()
            dt = time.perf_counter() - t0
            d = store.metrics.minus(before)
            rows.append({
                "workload": wl, "cache_blocks": cache, "ops": n_ops, "reads": reads,
                "ops_per_s_wallclock": round(n_ops / dt, 1),
                "object_gets_per_op": r4(d.gets / n_ops),
                "object_puts_per_op": r4(d.puts / n_ops),
                "cache_hit_rate": r4(db.cache.hits / max(1, db.cache.hits + db.cache.misses)),
                "modelled_store_time_per_op_ms": r4(1000 * d.modelled_latency_s / n_ops),
                "usd_per_million_ops": r4(1e6 * d.cost_usd(model) / n_ops),
            })
    return {"n_records": n_records, "rows": rows}


# ----------------------------------------------------------- E5 crash consistency
def exp_crash(seeds: int, n_ops: int) -> dict:
    rows = []
    for torn in (False, True):
        pts = viol = 0
        for s in range(seeds):
            r = check(seed=s, n_ops=n_ops, torn=torn)
            pts += r.checked
            viol += len(r.violations)
        rows.append({"torn_writes": torn, "seeds": seeds, "crash_points_checked": pts, "violations": viol})
    return {"n_ops_per_seed": n_ops, "rows": rows}


def charts(results: dict) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink, accent, accent2 = "#1f2a30", "#c4572e", "#2e7d6b"
    plt.rcParams.update({"font.size": 10, "axes.edgecolor": ink, "axes.labelcolor": ink,
                         "xtick.color": ink, "ytick.color": ink})
    fig, axes = plt.subplots(1, 3, figsize=(14, 4))

    g = results["group_commit"]["rows"]
    ax = axes[0]
    ax.plot([r["batch_ops"] for r in g], [r["usd_per_million_writes"] for r in g], "o-", color=accent)
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.set_xlabel("writes per WAL segment")
    ax.set_ylabel("USD per million writes (modelled)", color=accent)
    ax2 = ax.twinx()
    ax2.plot([r["batch_ops"] for r in g], [r["modelled_ack_latency_ms_at_1k_wps"] for r in g], "s--", color=accent2)
    ax2.set_ylabel("ack latency ms at 1k writes/s (modelled)", color=accent2)
    ax.set_title("Group commit: cost vs latency")

    b = results["bloom"]["rows"]
    ax = axes[1]
    xs = [r["bloom_bits_per_key"] for r in b]
    ax.plot(xs, [r["missing"]["gets_per_lookup"] for r in b], "o-", color=accent, label="missing keys")
    ax.plot(xs, [r["present"]["gets_per_lookup"] for r in b], "s-", color=accent2, label="present keys")
    ax.set_xlabel("bloom bits per key")
    ax.set_ylabel("object GETs per lookup (no cache)")
    ax.set_title("Bloom filters vs read requests")
    ax.legend(frameon=False)

    c = results["compaction"]["rows"]
    ax = axes[2]
    names = [r["compaction"] for r in c]
    x = range(len(names))
    w = 0.38
    ax.bar([i - w / 2 for i in x], [r["write_amplification"] for r in c], w, color=accent, label="write amp")
    ax.bar([i + w / 2 for i in x], [r["tables_probed_per_get"] for r in c], w, color=accent2, label="tables probed / get")
    ax.set_xticks(list(x))
    ax.set_xticklabels(names)
    ax.set_yscale("log")
    ax.set_title("Compaction trade-off (log scale)")
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(os.path.join(REPORTS, "summary.png"), dpi=130)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--only", default="")
    args = ap.parse_args()
    s = args.scale
    os.makedirs(REPORTS, exist_ok=True)
    path = os.path.join(REPORTS, "results.json")
    results = json.load(open(path)) if args.only and os.path.exists(path) else {}
    exps = {
        "group_commit": lambda: exp_group_commit(int(20000 * s)),
        "bloom": lambda: exp_bloom(int(100000 * s), int(5000 * s)),
        "compaction": lambda: exp_compaction(int(100000 * s), int(100000 * s), int(5000 * s)),
        "ycsb": lambda: exp_ycsb(int(50000 * s), int(20000 * s)),
        "crash": lambda: exp_crash(10, 400),
    }
    for name, fn in exps.items():
        if args.only and name not in args.only.split(","):
            continue
        t0 = time.perf_counter()
        results[name] = fn()
        print(f"{name}: {time.perf_counter() - t0:.1f}s", flush=True)
    results["env"] = {"python": platform.python_version(), "machine": platform.machine(),
                      "scale": s, "cost_model": CostModel().__dict__}
    with open(path, "w") as f:
        json.dump(results, f, indent=2)
    if all(k in results for k in ("group_commit", "bloom", "compaction")):
        charts(results)


if __name__ == "__main__":
    main()
