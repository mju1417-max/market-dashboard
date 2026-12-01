#!/usr/bin/env python3
"""87차 트랙A 2항 — 457종목 복구분 백필(스테이징 → 운영 라이브).

안전장치
  · 장외(수집기 쓰기 정지) + 보조저널 파일 없음 + 라이브 지문 60초 무변화 를 확인한 뒤에만 쓴다.
  · INSERT OR IGNORE 만 쓴다(기존 행·기존 최초수신시각을 덮어쓰지 않는다).
  · 추가한 행을 별도 기록(rollback_backfill.sql)으로 남겨 되돌릴 수 있게 한다.
  · 백필 수신기록(received_at)은 '지금 받았다'는 사실 그대로 지금 시각으로 남긴다(최초 수신 위조 금지).
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
W = f"{ROOT}/research/.p87_track_a"
LIVE = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
STAGE = f"{W}/staging_1125.db"
OUT = f"{W}/backfill_result.json"
RB = f"{W}/rollback_backfill.sql"


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def gate():
    import sys
    sys.path.insert(0, f"{ROOT}/research")
    import us_market_calendar as cal
    return cal.gate(datetime.now(timezone.utc))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    in_session, info = gate()
    aux = [LIVE + e for e in ("-journal", "-wal", "-shm") if os.path.exists(LIVE + e)]
    st = os.stat(LIVE)
    time.sleep(61)
    st2 = os.stat(LIVE)
    stable = (st.st_mtime == st2.st_mtime and st.st_size == st2.st_size)
    res = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "gate": info,
           "in_session": in_session, "aux_before": aux,
           "mtime_kst_1": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
           "mtime_kst_2": datetime.fromtimestamp(st2.st_mtime, KST).isoformat(timespec="seconds"),
           "stable_61s": stable, "bytes_before": st2.st_size}
    ok = (not in_session) and not aux and stable
    res["safe_to_write"] = ok
    log(f"safe={ok} in_session={in_session} aux={aux} stable61={stable}")
    if not ok:
        json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
        log("안전 조건 미충족 — 쓰지 않는다")
        return
    s = sqlite3.connect(f"file:{STAGE}?mode=ro", uri=True, timeout=120)
    rows = s.execute("select symbol,ts_utc,ts_kst,open,high,low,close,volume from candles_1m "
                     "order by symbol,ts_utc").fetchall()
    s.close()
    c = sqlite3.connect(LIVE, timeout=180)
    c.execute("pragma busy_timeout=180000")
    c.execute("pragma journal_mode=delete")
    before_rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    before_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    now = int(time.time())
    added, skipped, added_rec = [], 0, 0
    for r in rows:
        cur = c.execute("INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)", r)
        if cur.rowcount:
            added.append(r)
        else:
            skipped += 1
        rc = c.execute("INSERT OR IGNORE INTO bar_receipts VALUES (?,?,?)", (r[0], r[1], now))
        if rc.rowcount:
            added_rec += 1
    c.commit()
    after_rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    after_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    dup = c.execute("select count(*) from (select symbol,ts_utc,count(*) n from candles_1m "
                    "group by 1,2 having n>1)").fetchone()[0]
    qc = c.execute("pragma quick_check").fetchone()[0]
    per = {r[0]: r[1] for r in c.execute(
        "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d "
        "having d>='2026-11-24'")}
    c.close()
    with open(RB, "w") as f:
        f.write("-- 87차 트랙A 백필 되돌리기 (실행 시 위 행만 삭제)\n")
        f.write(f"-- 대상: {len(added)}행 / 수신기록 {added_rec}행\n")
        for r in added:
            f.write(f"DELETE FROM candles_1m WHERE symbol='{r[0]}' AND ts_utc={r[1]};\n")
            f.write(f"DELETE FROM bar_receipts WHERE symbol='{r[0]}' AND bar_ts={r[1]} AND received_at={now};\n")
    res.update({"staged_rows": len(rows), "inserted": len(added), "skipped_existing": skipped,
                "receipts_added": added_rec, "rows_before": before_rows, "rows_after": after_rows,
                "receipts_before": before_rec, "receipts_after": after_rec,
                "dup_keys_after": dup, "quick_check": qc, "per_et_date_recent": per,
                "symbols_inserted": len({r[0] for r in added}),
                "rollback_script": RB, "bytes_after": os.path.getsize(LIVE)})
    res["PASS"] = bool(dup == 0 and qc == "ok" and after_rows == before_rows + len(added)
                       and after_rec == before_rec + added_rec)
    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
    log(f"backfill {res}") if False else None
    log(f"backfill: +{len(added)}행 / 457종목 스테이징 {len(rows)}행 중 기존 {skipped}행 건너뜀, "
        f"수신기록 +{added_rec}, dup={dup}, qc={qc}, PASS={res['PASS']}")
    log(f"최근 ET 날짜 행수: {per}")


if __name__ == "__main__":
    main()
