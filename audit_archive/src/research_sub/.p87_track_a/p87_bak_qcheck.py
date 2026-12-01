#!/usr/bin/env python3
"""512MiB 백업 무결성 검사(읽기 전용, immutable=1). 원본 파일은 건드리지 않는다."""
import json, os, sqlite3, sys, time
from datetime import datetime, timezone, timedelta
KST = timezone(timedelta(hours=9))
P = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db"
OUT = "<WORKSPACE>/research/.p87_track_a/bak_qcheck.json"
def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)
def save(d):
    json.dump(d, open(OUT + ".tmp", "w"), ensure_ascii=False, indent=1)
    os.replace(OUT + ".tmp", OUT)
d = {"kind": "p87_bak_qcheck", "path": P, "bytes": os.path.getsize(P),
     "sha256_started": datetime.now(KST).isoformat(timespec="seconds")}
save(d)
t0 = time.time()
c = sqlite3.connect(f"file:{P}?mode=ro&immutable=1", uri=True, timeout=300)
c.execute("pragma temp_store=memory")
c.execute("pragma cache_size=-400000")
try:
    d["quick_check"] = c.execute("pragma quick_check").fetchall()
except Exception as e:
    d["quick_check_error"] = f"{type(e).__name__}: {e}"
d["quick_check_seconds"] = round(time.time() - t0, 1); save(d)
log(f"quick_check {d.get('quick_check')} {d['quick_check_seconds']}s")
# 테이블별 집계 시도(부분 손상이면 앞쪽 테이블은 읽힌다)
c2 = sqlite3.connect(f"file:{P}?mode=ro&immutable=1", uri=True, timeout=300)
try:
    tabs = [r[0] for r in c2.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%'")]
    d["tables"] = tabs; save(d)
    per = {}
    for t in tabs:
        t1 = time.time()
        try:
            per[t] = {"rows": c2.execute(f'select count(*) from "{t}"').fetchone()[0],
                      "seconds": round(time.time() - t1, 1)}
        except Exception as e:
            per[t] = {"error": f"{type(e).__name__}: {e}", "seconds": round(time.time() - t1, 1)}
        d["per_table"] = per; save(d); log(f"{t}: {per[t]}")
except Exception as e:
    d["tables_error"] = f"{type(e).__name__}: {e}"; save(d)
try:
    d["integrity_check"] = c2.execute("pragma integrity_check(200)").fetchall()
except Exception as e:
    d["integrity_check_error"] = f"{type(e).__name__}: {e}"
d["total_seconds"] = round(time.time() - t0, 1)
d["finished"] = datetime.now(KST).isoformat(timespec="seconds")
save(d); log("done")
