"""p83 snapshot: consistent read-only copies of the three operating SQLite DBs.

Uses the SQLite backup API from a read-only source connection, so the copy is
transactionally consistent while collectors keep writing. Records byte size,
page count, sha256 and the source mtime at copy time.

Usage: python3 p83_snapshot.py
Writes: research/.p83_track_b/snapshots/<mk>_snapshot_<stamp>.db + snapshot_manifest.json
"""
import hashlib, json, os, sqlite3, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = "<WORKSPACE>"
OUT = os.path.join(os.path.dirname(HERE), "snapshots")
DBS = {
    "UP": ROOT + "/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "KR": ROOT + "/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "US": ROOT + "/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}
STAMP = time.strftime("%Y%m%dT%H%M%S", time.localtime())


def sha256(path, chunk=4 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def main():
    os.makedirs(OUT, exist_ok=True)
    manifest = {"stamp": STAMP, "dbs": {}}
    for mk, src in DBS.items():
        dst = os.path.join(OUT, f"{mk.lower()}_snapshot_{STAMP}.db")
        if os.path.exists(dst):
            os.remove(dst)
        t0 = time.time()
        src_stat = os.stat(src)
        con = sqlite3.connect(f"file:{src}?mode=ro", uri=True, timeout=30)
        dcon = sqlite3.connect(dst)
        con.backup(dcon, pages=2000, progress=None)
        dcon.execute("PRAGMA journal_mode=DELETE")
        dcon.close()
        con.close()
        dt = time.time() - t0
        info = {
            "source": src,
            "source_bytes": src_stat.st_size,
            "source_mtime": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(src_stat.st_mtime)),
            "snapshot": dst,
            "snapshot_bytes": os.path.getsize(dst),
            "sha256": sha256(dst),
            "copy_sec": round(dt, 2),
        }
        c = sqlite3.connect(f"file:{dst}?mode=ro", uri=True)
        info["integrity_check"] = c.execute("PRAGMA integrity_check").fetchone()[0]
        info["page_count"] = c.execute("PRAGMA page_count").fetchone()[0]
        info["freelist_count"] = c.execute("PRAGMA freelist_count").fetchone()[0]
        c.close()
        manifest["dbs"][mk] = info
        print(json.dumps(info, ensure_ascii=False), flush=True)
    with open(os.path.join(OUT, "snapshot_manifest.json"), "w") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    print("manifest written", flush=True)


if __name__ == "__main__":
    main()
