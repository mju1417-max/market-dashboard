#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A — 개장 후 경과별 퍼널 재현/집계.

두 가지를 만든다.
  (1) 실제 원장(라이브) 퍼널: scheduled-actions/…/state/p78_shadow.db 의 ticks·eval_sym 을
      회차 시각 기준으로 세어, 개장 후 5·15·30·60분 시점의 누적 고유 평가 종목 수를 낸다.
  (2) 소급 재현 퍼널: 수정 러너로 **당시 시각 그대로** 5분 간격 회차를 다시 돌려(별도 연구 원장,
      origin=verify_direct, 발송 없음) 같은 표를 만든다. 당시 관측이 아니라 재현임을 표기한다.

쓰기는 research/.p81_track_a/replay/ 아래에서만. 원천 DB 는 mode=ro.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "runner"))
import p78_common as C          # noqa: E402
import p79_shadow as S          # noqa: E402

KST = timezone(timedelta(hours=9))
LIVE = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
OUTDIR = os.path.join(ROOT, "replay")
MARKS = (5, 15, 30, 60)


def kst(s):
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def fmt(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%m-%d %H:%M")


def funnel_from(db, market, session_open_ts, marks=MARKS, label=""):
    """원장 ticks·eval_sym 기준 누적 고유 평가 종목 수."""
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    rows = []
    for mk in marks:
        t_cut = session_open_ts + mk * 60
        try:
            n = con.execute(
                "SELECT COUNT(DISTINCT e.symbol) FROM eval_sym e JOIN ticks t "
                "ON t.market=e.market AND t.round_no=e.first_round "
                "WHERE e.market=? AND t.mock_ts <= ?",
                (market, int(t_cut))
            ).fetchone()[0]
        except sqlite3.Error:
            n = None
        rows.append({"분": mk, "누적_고유_평가_종목": n})
    tot = con.execute("SELECT COUNT(DISTINCT symbol) FROM eval_sym WHERE market=?",
                      (market,)).fetchone()[0]
    ticks = [tuple(r) for r in con.execute(
        "SELECT round_no,run_at,mock_ts,scan_status,n_universe,n_queried,n_symbols_loaded,"
        "n_short_history,n_stale_skipped,n_eval_symbols,n_bars,n_signals,n_late FROM ticks "
        "WHERE market=? ORDER BY round_no", (market,))]
    con.close()
    return {"label": label, "market": market, "session_open": fmt(session_open_ts),
            "marks": rows, "unique_evaluated_total": tot, "rounds": len(ticks),
            "first_rounds": ticks[:6], "last_rounds": ticks[-4:]}


def replay(market, times, db_path, max_sec=30.0):
    """수정 러너로 과거 시각 회차를 순서대로 재현(발송 없음, origin=verify_direct)."""
    con = S.open_state(db_path)
    ver = S.load_version(market)
    stats = []
    for t in times:
        st = S.run_market(market, con, int(t), ver, time.time() + max_sec, dry_run=False,
                          verbose=False, origin="verify_direct")
        stats.append({k: st.get(k) for k in
                      ("round_no", "scan_status", "n_universe", "n_queried", "n_symbols_loaded",
                       "n_short_history", "n_eval_symbols", "n_bars", "n_scored", "n_signals",
                       "n_late", "n_settled", "n_expired", "n_pending", "elapsed_ms")})
    con.close()
    return stats


def main():
    os.makedirs(OUTDIR, exist_ok=True)
    out = {"generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), "items": {}}

    # ── US: 실제 세션 개장 2026-11-23 23:30 KST (09:30 ET). 지금(01:3x)은 세션 중.
    us_open = kst("2026-11-23 23:30")
    out["items"]["US_live"] = funnel_from(LIVE, "US", us_open, label="라이브(예약 회차)")

    # 소급 재현: 개장 직후부터 5분 간격
    # 개장 직후(23:30)부터 5분 간격으로 지금까지 — 실제 예약 회차와 같은 간격
    now_ts = int(time.time())
    times = list(range(us_open + 5 * 60, now_ts - 120, 300))
    us_db = os.path.join(OUTDIR, "p81_replay_us.db")
    if os.path.exists(us_db):
        os.remove(us_db)
    st_us = replay("US", times, us_db)
    out["items"]["US_replay"] = funnel_from(us_db, "US", times[0], label="소급 재현(수정 러너)")
    out["items"]["US_replay"]["rounds_detail"] = st_us

    # ── KR: 오늘 휴장 → 직전 유효 거래일(2026-11-23 월) 개장을 실제 데이터로 재현
    kr_open = kst("2026-11-23 09:00")
    kr_times = [kr_open + 5 * 60 + i * 300 for i in range(13)]   # 09:05~10:05, 5분 간격
    kr_db = os.path.join(OUTDIR, "p81_replay_kr.db")
    if os.path.exists(kr_db):
        os.remove(kr_db)
    st_kr = replay("KR", kr_times, kr_db, max_sec=35.0)
    out["items"]["KR_replay"] = funnel_from(kr_db, "KR", kr_open, label="직전 거래일 재현(11-23 월)")
    out["items"]["KR_replay"]["rounds_detail"] = st_kr
    out["items"]["KR_today"] = {
        "session_state": S.session_state("KR", int(time.time())),
        "note": "오늘(11-24) KR 휴장 — 라이브 회차는 SESSION_GATE_CLOSED. 다음 개장 09:00 KST 확인 조건.",
        "live_ticks": [tuple(r) for r in sqlite3.connect(
            f"file:{LIVE}?mode=ro", uri=True).execute(
            "SELECT round_no,run_at,session_state,scan_status FROM ticks WHERE market='KR' "
            "ORDER BY round_no DESC LIMIT 5")],
    }

    # ── UP: 24시간 시장 → 개장 개념 없음. 시간대별 퍼널(라이브)
    up_now = int(time.time())
    out["items"]["UP_live"] = funnel_from(LIVE, "UP", up_now - 3600, marks=(5, 15, 30, 60),
                                          label="라이브(최근 1시간 기준)")

    p = os.path.join(OUTDIR, "funnel_p81.json")
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: {"marks": v.get("marks"), "total": v.get("unique_evaluated_total"),
                          "rounds": v.get("rounds")} for k, v in out["items"].items()
                      if isinstance(v, dict)}, ensure_ascii=False, indent=1))
    print("→", p)


if __name__ == "__main__":
    main()
