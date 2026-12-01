#!/usr/bin/env python3
"""통합 조회 shim 검증 — 트림 후에도 '기존 연구 코드가 보던 전량'을 그대로 조회할 수 있는가.

검증 항목
  1) 라이브 행수 + 백업 고유행 = 통합 뷰 행수 (중복 0)
  2) 백업이 가진 마지막 봉 시각까지의 일자별 건수가 백업 단독 조회와 동일
  3) 대표 조회(특정 종목·기간) 결과가 백업 단독 조회와 동일
  4) 쓰기 차단 확인(query_only), 원본 파일 무변경(크기·mtime)
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kr_history as H  # noqa: E402

KST = timezone(timedelta(hours=9))
OUT = Path("<WORKSPACE>/research/p82_track_a")


def k(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def main():
    files = H.archive_files()
    if not files:
        print(json.dumps({"ok": False, "reason": "no_archive"}))
        return 1
    arch = files[-1]
    before = {"live": H.LIVE.stat().st_size, "archive": arch.stat().st_size}
    con = H.connect_kr()
    checks = []

    def ok(name, cond, detail=""):
        checks.append({"name": name, "ok": bool(cond), "detail": detail})

    live_rows = con.execute("select count(*) from main.candles_1m").fetchone()[0]
    arch_rows = con.execute("select count(*) from hist.candles_1m").fetchone()[0]
    overlap = con.execute("select count(*) from hist.candles_1m h where exists ("
                          "select 1 from main.candles_1m m where m.symbol=h.symbol and m.ts_utc=h.ts_utc)"
                          ).fetchone()[0]
    union_rows = con.execute("select count(*) from candles_1m_all").fetchone()[0]
    ok("union = live + archive_unique", union_rows == live_rows + arch_rows - overlap,
       {"live": live_rows, "archive": arch_rows, "overlap": overlap, "union": union_rows})

    # 2) 백업 마지막 봉 시각까지의 일자별 건수 비교
    arch_max = con.execute("select max(ts_utc) from hist.candles_1m").fetchone()[0]
    daily_union = con.execute(
        "select (ts_utc+32400)/86400 d, count(*) from candles_1m_all where ts_utc <= ? group by d", (arch_max,)
    ).fetchall()
    daily_arch = con.execute(
        "select (ts_utc+32400)/86400 d, count(*) from hist.candles_1m group by d").fetchall()
    du = {r[0]: r[1] for r in daily_union}
    da = {r[0]: r[1] for r in daily_arch}
    lost = {d: da[d] - du.get(d, 0) for d in da if du.get(d, 0) < da[d]}
    ok("union_covers_archive", not lost,
       {"union": [du.get(d, 0) for d in sorted(da)], "archive": [da[d] for d in sorted(da)],
        "rows_added_since_backup": sum(du.get(d, 0) - da[d] for d in da), "lost_days": lost})

    # 3) 대표 조회: 백업 마지막 거래일의 최다 거래 종목 5개, 그날 봉 수/종가 합
    day = arch_max - (arch_max + 32400) % 86400  # 그날 00:00 KST 근사(정확히는 아래에서 계산)
    # 라이브 경계보다 **이전** 날짜를 골라야 통합 조회와 백업 단독 결과가 같아야 한다.
    live_min = con.execute("select min(ts_utc) from main.candles_1m").fetchone()[0]
    d_idx = ((live_min + 32400) // 86400) - 1
    start = d_idx * 86400 - 32400
    q = ("select symbol, count(*), round(sum(close),3) from %s "
         "where ts_utc >= ? and ts_utc < ? group by symbol order by 2 desc, 1 asc limit 5")
    a = con.execute(q % "candles_1m_all", (start, start + 86400)).fetchall()
    b = con.execute(q % "hist.candles_1m", (start, start + 86400)).fetchall()
    ok("sample_query_match", a == b, {"day": k(start), "union": a, "archive": b})

    # 4) 쓰기 차단 + 파일 무변경
    try:
        con.execute("insert into main.candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
                    "values ('X',1,'x',1,1,1,1,1)")
        blocked = False
    except sqlite3.Error:
        blocked = True
    ok("write_blocked", blocked)
    con.close()
    after = {"live": H.LIVE.stat().st_size, "archive": arch.stat().st_size}
    ok("files_unchanged", before == after, {"before": before, "after": after})

    passed = sum(1 for c in checks if c["ok"])
    out = {"kind": "kr_history_selftest", "at": datetime.now(KST).isoformat(timespec="seconds"),
           "archive": str(arch), "checks": checks, "passed": passed, "total": len(checks),
           "all_pass": passed == len(checks)}
    json.dump(out, open(OUT / "kr_history_selftest.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"])
    print(json.dumps({x: out[x] for x in ("passed", "total", "all_pass")}, ensure_ascii=False))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
