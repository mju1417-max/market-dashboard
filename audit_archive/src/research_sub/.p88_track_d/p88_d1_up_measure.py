#!/usr/bin/env python3
"""88차 트랙D — UP 1분봉 DB 실측·증가율·분할 규모 산정 (읽기 전용).

산출: research/.p88_track_d/d1_up_measure.json
경계: `mode=ro`만. WAL/SHM 파일은 stat만 한다(수정·삭제 없음).
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
STATE = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state"
DB = f"{STATE}/upbit_1m.db"
OUT = "<WORKSPACE>/research/.p88_track_d/d1_up_measure.json"
CAP = 536870912


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=60000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


c = ro(DB)
st = os.stat(DB)
d = {
    "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
    "path": DB,
    "bytes": st.st_size,
    "mib": round(st.st_size / 1048576, 3),
    "pct_of_cap": round(st.st_size / CAP * 100, 2),
    "headroom_mib": round((CAP - st.st_size) / 1048576, 2),
    "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
    "mtime_age_sec": round(time.time() - st.st_mtime, 1),
    "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
    "page_size": c.execute("pragma page_size").fetchone()[0],
    "page_count": c.execute("pragma page_count").fetchone()[0],
    "freelist": c.execute("pragma freelist_count").fetchone()[0],
    "aux": {e: (os.path.getsize(DB + e) if os.path.exists(DB + e) else None)
            for e in ("-wal", "-shm", "-journal")},
    "quick_check": c.execute("pragma quick_check").fetchone()[0],
    "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
    "markets": c.execute("select count(distinct market) from candles_1m").fetchone()[0],
    "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
    "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
    "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
    "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
}
d["per_kst_day"] = {r[0]: r[1] for r in c.execute(
    "select substr(ts_kst,1,10) d, count(*) from candles_1m group by d order by d")}
d["per_kst_hour_24h"] = {r[0]: r[1] for r in c.execute(
    "select substr(ts_kst,1,13) h, count(*) from candles_1m "
    "where ts_kst >= strftime('%Y-%m-%dT%H', 'now', '+9 hours', '-23 hours') "
    "group by h order by h")}
# 시장별 최신 봉(커서) 분포 — 분할이 보존해야 할 최소 집합
d["cursor_distribution"] = {r[0]: r[1] for r in c.execute(
    "select substr(max_ts,1,10) d, count(*) from "
    "(select max(ts_kst) max_ts from candles_1m group by market) group by d order by d")}
# receipty 지연 분포(봉 시각 대비 수신) — 참고
d["receipt_span"] = c.execute(
    "select datetime(min(bar_ts),'unixepoch','+9 hours'), datetime(max(bar_ts),'unixepoch','+9 hours') "
    "from bar_receipts").fetchone()
c.close()

days = sorted(d["per_kst_day"])
last3 = days[-3:]
last7 = days[-7:]
d["growth"] = {
    "rows_last3_days": sum(d["per_kst_day"][x] for x in last3),
    "rows_last7_days": sum(d["per_kst_day"][x] for x in last7),
    "avg_rows_per_day_3": round(sum(d["per_kst_day"][x] for x in last3) / 3),
    "avg_rows_per_day_7": round(sum(d["per_kst_day"][x] for x in last7) / 7),
    "bytes_per_row": round(st.st_size / d["rows"], 2),
    "receipts_per_row": round(d["receipts"] / d["rows"], 4),
    "days": last3 + [x for x in last7 if x not in last3],
}
bpr = st.st_size / d["rows"]
for label, rpd in (("3d", d["growth"]["avg_rows_per_day_3"]),
                   ("7d", d["growth"]["avg_rows_per_day_7"])):
    mib_day = rpd * bpr / 1048576
    d["growth"][f"mib_per_day_{label}"] = round(mib_day, 2)
    d["growth"][f"days_to_cap_{label}"] = round(d["headroom_mib"] / mib_day, 2) if mib_day else None

# 분할 규모 산정: 최근 K일 유지 + 시장별 최신 봉(커서) 보존
total_rows = d["rows"]
keep_opts = {}
for k in (3, 5, 7):
    kept_days = days[-k:]
    keep_rows = sum(d["per_kst_day"][x] for x in kept_days)
    # 커서(최신 봉)가 보관 창 밖인 시장 수
    cur_out = sum(v for kk, v in d["cursor_distribution"].items() if kk < kept_days[0])
    arch_rows = total_rows - keep_rows - cur_out
    keep_live = keep_rows + cur_out
    keep_opts[str(k)] = {
        "kept_kst_days": kept_days, "keep_rows": keep_rows, "cursor_rows_outside": cur_out,
        "live_est_rows": keep_live, "live_est_mib": round(keep_live * bpr / 1048576, 1),
        "live_est_pct_of_cap": round(keep_live * bpr / CAP * 100, 1),
        "archive_est_rows": arch_rows, "archive_est_mib": round(arch_rows * bpr / 1048576, 1),
        "headroom_after_mib": round(CAP / 1048576 - keep_live * bpr / 1048576, 1),
        "days_until_again_cap_at_7d": round((CAP / 1048576 - keep_live * bpr / 1048576)
                                            / d["growth"]["mib_per_day_7d"], 1),
    }
d["split_options"] = keep_opts

# 저부하 창: 최근 7일 같은 시각대 평균 봉 수(시간대별)
d["hour_profile_7d"] = {r[0]: r[1] for r in []}
c = ro(DB)
prof = {}
for h in range(24):
    q = c.execute("select count(*) from candles_1m where substr(ts_kst,12,2)=? and "
                  "substr(ts_kst,1,10) >= ?", (f"{h:02d}", days[-8])).fetchone()[0]
    prof[f"{h:02d}"] = round(q / 7.0)
d["hour_profile_7d_avg_rows"] = prof
c.close()
d["low_load_hours"] = sorted(prof, key=lambda h: prof[h])[:5]

with open(OUT, "w") as f:
    json.dump(d, f, ensure_ascii=False, indent=1)
print(json.dumps({k: d[k] for k in ("at_kst", "mib", "pct_of_cap", "headroom_mib", "journal_mode",
                                   "page_count", "freelist", "rows", "markets", "receipts",
                                   "aux", "growth", "low_load_hours")}, ensure_ascii=False, indent=1))
print("split_options", json.dumps(keep_opts, ensure_ascii=False)[:1200])
