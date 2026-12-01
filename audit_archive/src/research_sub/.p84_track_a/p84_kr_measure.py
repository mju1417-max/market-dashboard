#!/usr/bin/env python3
"""제84차 트랙A 1-4항 — KR 크기·세션당 증가량 재측정 (읽기 전용: mode=ro + query_only).

장중이므로 쓰기 없음. 백업·분할 리허설은 p84_kr_rehearsal.py 가 격리 사본에서만 한다.
"""
import json, os, sqlite3, time, resource, shutil
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
DB = f"{ACT}/kr_1m.db"
WORK = f"{ROOT}/research/.p84_track_a/kr_rehearsal"
os.makedirs(WORK, exist_ok=True)
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")


def main():
    out = {"kind": "p84_kr_measure", "at": datetime.now(KST).isoformat()}
    st = os.stat(DB)
    lim = resource.getrlimit(resource.RLIMIT_FSIZE)[0]
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=30000")
    c.execute("pragma query_only=ON")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    m = {
        "path": DB, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
        "aux_files": [f for f in os.listdir(ACT) if f.startswith("kr_1m.db")],
        "fsize_limit_bytes": lim, "pct_of_limit": round(st.st_size / lim * 100, 2),
        "remaining_mib": round((lim - st.st_size) / 1048576, 2),
        "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
        "page_size": c.execute("pragma page_size").fetchone()[0],
        "page_count": c.execute("pragma page_count").fetchone()[0],
        "freelist": c.execute("pragma freelist_count").fetchone()[0],
        "quick_check": c.execute("pragma quick_check").fetchone()[0],
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "max_ts_utc": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
    }
    m["lag_sec_at_measure"] = int(time.time()) - int(m["max_ts_utc"])
    dates = dict(c.execute("select date(ts_utc+32400,'unixepoch') d, count(*) from candles_1m group by d"))
    reg = dict(c.execute("""select date(ts_utc+32400,'unixepoch') d, count(*) from candles_1m
        where (cast(strftime('%H',ts_utc+32400,'unixepoch') as int)*60+cast(strftime('%M',ts_utc+32400,'unixepoch') as int))
              between 540 and 929 group by d"""))
    m["bars_by_kst_date"] = dates
    m["regular_bars_by_kst_date"] = reg
    bpr = st.st_size / m["rows"]
    m["bytes_per_row"] = round(bpr, 2)
    full = [(d, n) for d, n in sorted(dates.items()) if d < datetime.now(KST).strftime("%Y-%m-%d")]
    m["last_full_session"] = full[-1][0] if full else None
    m["last_full_session_regular_bars"] = reg.get(full[-1][0], 0) if full else None
    m["est_mib_per_session_total"] = round(full[-1][1] * bpr / 1048576, 2) if full else None
    m["est_mib_per_session_regular"] = round(reg.get(full[-1][0], 0) * bpr / 1048576, 2) if full else None
    m["sessions_until_limit_total"] = round((lim - st.st_size) / (full[-1][1] * bpr), 2) if full else None
    m["sessions_until_limit_regular"] = round((lim - st.st_size) / (reg.get(full[-1][0], 1) * bpr), 2) if full else None
    # 오늘(부분 세션) 진행량
    today = datetime.now(KST).strftime("%Y-%m-%d")
    m["today_bars_so_far"] = dates.get(today, 0)
    m["today_regular_so_far"] = reg.get(today, 0)
    c.close()
    # 히스토리 파트 합계
    ad = f"{ACT}/archive"
    parts = [f for f in os.listdir(ad) if f.startswith("kr_1m_hist_")]
    m["history_parts"] = {"count": len(parts),
                          "bytes": sum(os.path.getsize(f"{ad}/{f}") for f in parts),
                          "files": parts}
    out["measure"] = m
    # 다음 세션 날짜 추정(주말 제외)
    d = datetime.now(KST)
    nxt, seq = [], 0
    while len(nxt) < 4:
        d = d + timedelta(days=1)
        if d.weekday() < 5:
            nxt.append(d.strftime("%Y-%m-%d"))
    out["projection"] = {"next_sessions": nxt,
                         "sessions_until_limit_total": m["sessions_until_limit_total"],
                         "sessions_until_limit_regular": m["sessions_until_limit_regular"],
                         "eta_date_total": nxt[int(m["sessions_until_limit_total"]) - 1] if m["sessions_until_limit_total"] and int(m["sessions_until_limit_total"]) <= 4 else None,
                         "eta_date_regular": nxt[int(m["sessions_until_limit_regular"]) - 1] if m["sessions_until_limit_regular"] and int(m["sessions_until_limit_regular"]) <= 4 else None}
    p = f"{WORK}/kr_measure_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    print("WROTE", p)


if __name__ == "__main__":
    main()
