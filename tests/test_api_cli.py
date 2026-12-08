from fastapi.testclient import TestClient

from lsm.cli import main
from lsm.db import DB, Options
from lsm.objstore import MemoryStore
from lsm.server import create_app
from lsm.workload import ScrambledZipfian, Zipfian, key_of, ycsb_ops


def test_http_api_roundtrip():
    store = MemoryStore()
    c = TestClient(create_app(store, Options(memtable_bytes=2048)))
    for i in range(100):
        assert c.put(f"/kv/user/{i:03d}", content=f"v{i}".encode()).status_code == 200
    assert c.get("/kv/user/042").content == b"v42"
    assert c.get("/kv/nope").status_code == 404
    assert c.delete("/kv/user/042", params={"sync": True}).status_code == 200
    assert c.get("/kv/user/042").status_code == 404
    rows = c.get("/scan", params={"start": "user/040", "end": "user/045"}).json()
    assert [r["key"] for r in rows] == ["user/040", "user/041", "user/043", "user/044"]
    assert c.post("/flush").json()["ok"]
    s = c.get("/stats").json()
    assert s["store"]["puts"] > 0 and s["shape"]["writer_epoch"] == 1


def test_http_api_reports_fencing():
    store = MemoryStore()
    c = TestClient(create_app(store, Options()))
    DB(store, Options())  # another writer takes over
    c.put("/kv/a", content=b"1")
    r = c.put("/kv/b", content=b"2", params={"sync": True})
    assert r.status_code == 409


def test_cli_commands(tmp_path, capsys):
    d = str(tmp_path / "db")
    assert main(["--dir", d, "put", "a", "1"]) == 0
    assert main(["--dir", d, "put", "b", "2"]) == 0
    assert main(["--dir", d, "get", "a"]) == 0
    assert capsys.readouterr().out.strip() == "1"
    assert main(["--dir", d, "del", "a"]) == 0
    assert main(["--dir", d, "get", "a"]) == 1
    main(["--dir", d, "scan"])
    assert capsys.readouterr().out.strip() == "b\t2"
    assert main(["--dir", d, "compact"]) == 0
    assert main(["crashcheck", "--seeds", "1", "--ops", "80"]) == 0


def test_zipfian_is_skewed_and_in_range():
    z = Zipfian(1000, seed=1)
    xs = [z.next() for _ in range(20000)]
    assert 0 <= min(xs) and max(xs) < 1000
    assert xs.count(0) / len(xs) > 0.08  # the hottest item gets far more than 1/1000
    s = ScrambledZipfian(1000, seed=1)
    assert all(0 <= s.next() < 1000 for _ in range(1000))
    ops = list(ycsb_ops("B", 1000, 2000, seed=2))
    reads = sum(op == "read" for op, _ in ops)
    assert 0.92 < reads / 2000 < 0.98
    assert len({key_of(i) for i in range(1000)}) == 1000
