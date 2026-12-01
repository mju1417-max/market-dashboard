#!/usr/bin/env python3
"""제84차 트랙A 1항 — 프리플라이트 기록(안전 창·크기·행수·상한) 및 83차 아카이브 검증.
단계: prep → build → reconcile → swap (p84_us_cutover2.py).
"""
import sqlite3, os, json, hashlib, time, shutil, resource
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9)); ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{ACT}/us_1m.db"
ARCHDIR = f"{ACT}/archive"
WORK = f"{ROOT}/research/.p84_track_a/cutover"
STATE = f"{WORK}/cutover_state.json"
BAK84 = f"{ARCHDIR}/us_1m_full_20261124T143553.db"
B83 = f"{ARCHDIR}/us_1m_full_20261124T132638.db"
B83_SHA = "d1455fc331eb962cad5b97305b535487539607677b4339e9080b5d9562f5981d"
os.makedirs(WORK, exist_ok=True)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=30000"); c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


now_kst, now_et = datetime.now(KST), datetime.now(ET)
st = os.stat(LIVE)
lim = resource.getrlimit(resource.RLIMIT_FSIZE)[0]
c = ro(LIVE)
pre = {
    "now_kst": now_kst.isoformat(), "now_et": now_et.isoformat(),
    "et_weekday": now_et.weekday(),
    "in_extended_session": now_et.weekday() < 5 and 4 <= now_et.hour < 20,
    "live_path": LIVE, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
    "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
    "aux_files": [f for f in os.listdir(ACT) if f.startswith("us_1m.db")],
    "fsize_limit_bytes": lim if lim > 0 else None,
    "df_avail_gb": round(shutil.disk_usage(ROOT).free / 1e9, 1),
    "live_sha256": sha(LIVE),
    "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
    "page_size": c.execute("pragma page_size").fetchone()[0],
    "page_count": c.execute("pragma page_count").fetchone()[0],
    "freelist": c.execute("pragma freelist_count").fetchone()[0],
    "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
    "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
    "max_ts_utc": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
    "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
    "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
    "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
    "partial_ts_rows": c.execute("select count(*) from candles_1m where ts_utc%60<>0").fetchone()[0],
    "quick_check": c.execute("pragma quick_check").fetchone()[0],
    "et_sessions": dict(c.execute("select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")),
    "regular_bars": dict(c.execute("""select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m
        where (cast(strftime('%H',ts_utc-5*3600,'unixepoch') as int)*60+cast(strftime('%M',ts_utc-5*3600,'unixepoch') as int)) between 570 and 959
        group by d""")),
}
pre["pct_of_limit"] = round(st.st_size / lim * 100, 2) if lim > 0 else None
pre["remaining_mib"] = round((lim - st.st_size) / 1048576, 2) if lim > 0 else None
bpr = st.st_size / pre["rows"]
pre["bytes_per_row"] = round(bpr, 2)
last = max(pre["et_sessions"].values())
pre["last_session_bars"] = last
pre["est_mib_per_session"] = round(last * bpr / 1048576, 2)
pre["sessions_until_limit_before_cutover"] = round((lim - st.st_size) / (last * bpr), 2) if lim > 0 else None
c.close()

# 83차 아카이브 검증
a = {"path": B83, "bytes": os.path.getsize(B83), "sha256": sha(B83)}
a["sha256_matches_83rd_report"] = a["sha256"] == B83_SHA
ac = ro(B83)
a["rows"] = ac.execute("select count(*) from candles_1m").fetchone()[0]
a["receipts"] = ac.execute("select count(*) from bar_receipts").fetchone()[0]
a["quick_check"] = ac.execute("pragma quick_check").fetchone()[0]
ac.close()
a["delta_rows_vs_live_now"] = pre["rows"] - a["rows"]

s = {"kind": "p84_us_cutover", "preflight": pre, "archive_83rd": a,
     "fresh_backup": {"path": BAK84, "bytes": os.path.getsize(BAK84),
                      "mib": round(os.path.getsize(BAK84) / 1048576, 2),
                      "created_at": datetime.fromtimestamp(os.path.getmtime(BAK84), KST).isoformat(),
                      "method": "sqlite3.Connection.backup(pages=4096) from mode=ro live"},
     "started_at": now_kst.isoformat()}
with open(STATE + ".tmp", "w") as f:
    json.dump(s, f, ensure_ascii=False, indent=1)
os.replace(STATE + ".tmp", STATE)
print(json.dumps({"preflight": pre, "archive_83rd": a, "backup": s["fresh_backup"]}, ensure_ascii=False, indent=1))
