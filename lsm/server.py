"""HTTP API over one database (single writer per process).

Endpoints:
    PUT    /kv/{key}         body = raw value bytes; ?sync=true for an immediate ack
    GET    /kv/{key}         raw value, 404 if missing
    DELETE /kv/{key}
    GET    /scan?start=&end=&limit=   JSON list of {key, value} (UTF-8, replacement on error)
    POST   /flush            make buffered writes durable and flush the memtable
    POST   /compact          full compaction
    GET    /stats            engine stats, LSM shape and object-store request counters

Configure with env vars: LSM_DATA_DIR (default ./data/db) and
LSM_WAL_BATCH (writes per WAL segment, default 64).
"""

from __future__ import annotations

import os
import threading

from fastapi import FastAPI, HTTPException, Request, Response

from .db import DB, Options
from .manifest import Fenced
from .objstore import LocalDirStore, MeteredStore, ObjectStore


def create_app(store: ObjectStore | None = None, options: Options | None = None) -> FastAPI:
    if store is None:
        store = LocalDirStore(os.environ.get("LSM_DATA_DIR", "./data/db"))
    metered = store if isinstance(store, MeteredStore) else MeteredStore(store)
    opts = options or Options(wal_batch_ops=int(os.environ.get("LSM_WAL_BATCH", "64")))
    db = DB(metered, opts)
    lock = threading.Lock()   # the engine is single-threaded
    app = FastAPI(title="objstore-lsm")
    app.state.db = db

    def guarded(fn):
        with lock:
            try:
                return fn()
            except Fenced as e:
                raise HTTPException(409, f"writer fenced: {e}") from None
            except RuntimeError as e:
                raise HTTPException(503, str(e)) from None

    @app.put("/kv/{key:path}")
    async def put(key: str, request: Request, sync: bool = False):
        body = await request.body()
        guarded(lambda: db.put(key.encode(), body, sync=sync))
        return {"ok": True, "durable": sync}

    @app.get("/kv/{key:path}")
    def get(key: str):
        v = guarded(lambda: db.get(key.encode()))
        if v is None:
            raise HTTPException(404, "not found")
        return Response(v, media_type="application/octet-stream")

    @app.delete("/kv/{key:path}")
    def delete(key: str, sync: bool = False):
        guarded(lambda: db.delete(key.encode(), sync=sync))
        return {"ok": True}

    @app.get("/scan")
    def scan(start: str = "", end: str | None = None, limit: int = 100):
        def run():
            out = []
            for k, v in db.scan(start.encode() or None, end.encode() if end else None):
                out.append({"key": k.decode(errors="replace"), "value": v.decode(errors="replace")})
                if len(out) >= limit:
                    break
            return out
        return guarded(run)

    @app.post("/flush")
    def flush():
        guarded(db.flush_memtable)
        return {"ok": True, "shape": db.shape()}

    @app.post("/compact")
    def compact():
        guarded(db.compact_all)
        return {"ok": True, "shape": db.shape()}

    @app.get("/stats")
    def stats():
        m = metered.metrics
        return {
            "shape": db.shape(),
            "write_amplification": round(db.stats.write_amplification, 4),
            "compactions": db.stats.compactions,
            "wal_segments": db.stats.wal_segments,
            "store": {"puts": m.puts, "gets": m.gets, "lists": m.lists,
                      "bytes_written": m.bytes_written, "bytes_read": m.bytes_read,
                      "modelled_cost_usd": round(m.cost_usd(metered.model), 6)},
        }

    return app
