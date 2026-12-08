"""Command-line interface.

    python -m lsm.cli --dir data/db put user1 alice
    python -m lsm.cli --dir data/db get user1
    python -m lsm.cli --dir data/db del user1
    python -m lsm.cli --dir data/db scan --start user --limit 10
    python -m lsm.cli --dir data/db compact
    python -m lsm.cli --dir data/db info
    python -m lsm.cli crashcheck --seeds 5 --ops 400
    python -m lsm.cli serve --dir data/db --port 8000

Every invocation opens the database as a new writer (bumping the writer
epoch), so the CLI also demonstrates recovery on each run.
"""

from __future__ import annotations

import argparse
import json
import sys

from .db import DB, Options
from .objstore import LocalDirStore


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="lsm")
    ap.add_argument("--dir", default="data/db", help="database directory (object store root)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("put")
    p.add_argument("key")
    p.add_argument("value")
    sub.add_parser("get").add_argument("key")
    sub.add_parser("del").add_argument("key")
    p = sub.add_parser("scan")
    p.add_argument("--start", default="")
    p.add_argument("--end", default=None)
    p.add_argument("--limit", type=int, default=20)
    sub.add_parser("compact")
    sub.add_parser("info")
    p = sub.add_parser("crashcheck")
    p.add_argument("--seeds", type=int, default=3)
    p.add_argument("--ops", type=int, default=300)
    p.add_argument("--torn", action="store_true")
    p = sub.add_parser("serve")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args(argv)

    if args.cmd == "crashcheck":
        from .crashcheck import check
        total = bad = 0
        for s in range(args.seeds):
            r = check(seed=s, n_ops=args.ops, torn=args.torn)
            total += r.checked
            bad += len(r.violations)
            print(f"seed {s}: {r.checked} crash points, {len(r.violations)} violations")
        print(f"total: {total} crash points, {bad} violations")
        return 1 if bad else 0

    if args.cmd == "serve":
        import os
        import uvicorn
        os.environ["LSM_DATA_DIR"] = args.dir
        from .server import create_app
        uvicorn.run(create_app(), host=args.host, port=args.port)
        return 0

    db = DB(LocalDirStore(args.dir), Options())
    try:
        if args.cmd == "put":
            db.put(args.key.encode(), args.value.encode(), sync=True)
        elif args.cmd == "get":
            v = db.get(args.key.encode())
            if v is None:
                print("(not found)", file=sys.stderr)
                return 1
            print(v.decode(errors="replace"))
        elif args.cmd == "del":
            db.delete(args.key.encode(), sync=True)
        elif args.cmd == "scan":
            n = 0
            for k, v in db.scan(args.start.encode() or None, args.end.encode() if args.end else None):
                print(f"{k.decode(errors='replace')}\t{v.decode(errors='replace')}")
                n += 1
                if n >= args.limit:
                    break
        elif args.cmd == "compact":
            db.compact_all()
            print(json.dumps(db.shape(), indent=2))
        elif args.cmd == "info":
            print(json.dumps(db.shape(), indent=2))
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
