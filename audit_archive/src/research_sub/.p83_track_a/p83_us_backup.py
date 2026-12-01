#!/usr/bin/env python3
"""제83차 트랙A 1① — US DB 실제 크기·세션별 증가량·512MiB 위험 재계산 + SQLite 일관 백업.
- 운영 DB는 읽기 전용으로만 연다. 백업은 sqlite3.Connection.backup() (온라인 백업 API).
"""
import sqlite3, os, json, hashlib, time, resource
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
DB = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
OUT = f"{ROOT}/research/.p83_track_a"
ARCH = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive"
LIMIT_BYTES = 536870912  # ulimit -f
os.makedirs(ARCH, exist_ok=True)


def sha256(p, chunk=1 << 20):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def ulimit_f():
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    return soft, hard


def us_session_label(ts_utc):
    """US 정규장 세션 라벨(ET 날짜). 09:30~16:00 ET → 23:30~06:00 KST(다음날).
    ET는 11월이 EST(UTC-5)라 14:30~21:00 UTC."""
    dt = datetime.fromtimestamp(ts_utc, timezone.utc)
    et = dt - timedelta(hours=5)  # EST (2026-11-01 이후)
    return et.strftime("%Y-%m-%d")


def main():
    res = {"kind": "p83_us_db_size_backup", "generated_at": datetime.now(KST).isoformat()}
    st = os.stat(DB)
    res["db_path"] = DB
    res["bytes"] = st.st_size
    res["mib"] = round(st.st_size / 1048576, 2)
    res["mtime_kst"] = datetime.fromtimestamp(st.st_mtime, KST).isoformat()
    soft, hard = ulimit_f()
    res["ulimit_f"] = {"soft": soft, "hard": hard, "mib": round(soft / 1048576, 2)}

    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.execute("pragma temp_store=memory")
    q = lambda s: con.execute(s).fetchone()
    res["rows"] = q("select count(*) from candles_1m")[0]
    res["symbols"] = q("select count(distinct symbol) from candles_1m")[0]
    res["ts_min_kst"], res["ts_max_kst"] = q("select min(ts_kst),max(ts_kst) from candles_1m")
    res["page"] = {"page_size": q("pragma page_size")[0], "page_count": q("pragma page_count")[0],
                   "freelist": q("pragma freelist_count")[0], "journal_mode": q("pragma journal_mode")[0]}
    res["bytes_per_row"] = round(st.st_size / res["rows"], 2)

    # 세션별(ET 정규장 날짜) 봉 수
    rows = con.execute(
        "select ts_utc from candles_1m").fetchall()
    from collections import Counter
    per = Counter()
    for (t,) in rows:
        d = datetime.fromtimestamp(t, timezone.utc) - timedelta(hours=5)
        hh, mm = d.hour, d.minute
        mins = hh * 60 + mm
        if 9 * 60 + 30 <= mins < 16 * 60:
            per["REG " + d.strftime("%Y-%m-%d")] += 1
        elif 4 * 60 <= mins < 9 * 60 + 30:
            per["PRE " + d.strftime("%Y-%m-%d")] += 1
        elif 16 * 60 <= mins < 20 * 60:
            per["POST " + d.strftime("%Y-%m-%d")] += 1
        else:
            per["OFF " + d.strftime("%Y-%m-%d")] += 1
    res["bars_by_et_bucket"] = dict(sorted(per.items()))

    reg = sorted((k, v) for k, v in per.items() if k.startswith("REG "))
    sess = []
    prev = None
    for k, v in reg:
        sess.append({"session_et": k[4:], "bars": v, "delta_vs_prev": (v - prev) if prev is not None else None})
        prev = v
    res["regular_sessions"] = sess

    # bar_receipts 기준 수신일
    res["receipts"] = {"count": q("select count(*) from bar_receipts")[0],
                       "min_kst": datetime.fromtimestamp(q("select min(received_at) from bar_receipts")[0], KST).isoformat(),
                       "max_kst": datetime.fromtimestamp(q("select max(received_at) from bar_receipts")[0], KST).isoformat()}
    con.close()

    # 512MiB 위험
    rec_recent = [s for s in sess if s["delta_vs_prev"] is not None]
    d = [s["delta_vs_prev"] for s in rec_recent if s["delta_vs_prev"] > 0]
    avg_delta = sum(d) / len(d) if d else 0
    bytes_per_row = st.st_size / res["rows"]
    res["risk_512"] = {
        "limit_bytes": LIMIT_BYTES, "limit_mib": 512.0, "current_mib": res["mib"],
        "pct_of_limit": round(st.st_size / LIMIT_BYTES * 100, 2),
        "remaining_mib": round((LIMIT_BYTES - st.st_size) / 1048576, 2),
        "avg_daily_regular_bars_growth": round(avg_delta, 1),
        "bytes_per_row": round(bytes_per_row, 2),
        "est_mib_per_session": round(avg_delta * bytes_per_row / 1048576, 2),
        "sessions_until_limit": round((LIMIT_BYTES - st.st_size) / (avg_delta * bytes_per_row), 2) if avg_delta else None,
        "note": "정규장 봉 증가분 × 행당 바이트. 프리/에프터장 유입은 별도(11-24 현재 09:59 이후 유입 0)",
    }

    # 백업
    t0 = time.time()
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    bak = f"{ARCH}/us_1m_full_{stamp}.db"
    src = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    dst = sqlite3.connect(bak)
    src.backup(dst, pages=-1, sleep=0.0)
    dst.execute("pragma journal_mode=delete")
    dst.close()
    src.close()
    dur = round(time.time() - t0, 2)
    bst = os.stat(bak)
    bcon = sqlite3.connect(f"file:{bak}?mode=ro", uri=True)
    bq = lambda s: bcon.execute(s).fetchone()
    res["backup"] = {
        "method": "sqlite3.Connection.backup (online backup API)",
        "path": bak, "bytes": bst.st_size, "mib": round(bst.st_size / 1048576, 2),
        "duration_s": dur, "sha256": sha256(bak),
        "integrity_check": bq("pragma integrity_check")[0],
        "quick_check": bq("pragma quick_check")[0],
        "foreign_key_violations": bq("pragma foreign_key_check") and "n/a" or 0,
        "rows": bq("select count(*) from candles_1m")[0],
        "rows_match": bq("select count(*) from candles_1m")[0] == res["rows"],
        "min_max_kst": bq("select min(ts_kst),max(ts_kst) from candles_1m"),
        "indexes": [r[0] for r in bcon.execute("select name from sqlite_master where type='index'")],
    }
    bcon.close()
    res["original_untouched"] = {"sha256": sha256(DB), "bytes": os.stat(DB).st_size}
    res["note"] = "운영 DB는 ro로만 열었다. 절체·교체 없음."
    out = f"{OUT}/us_size_backup_{stamp}.json"
    json.dump(res, open(out, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    print("WROTE", out)


if __name__ == "__main__":
    main()
