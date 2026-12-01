#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A — UP 지연복구 감사(2항 ③).

1) 라이브 원장의 UP 전 회차를 **upbit_1m.db 의 실제 신규 확정봉**과 대조해, 신규 봉이
   있었는데 평가 0봉이었던 회차를 전수 탐지하고 원인을 분류한다.
     · SCAN_TIME_EXHAUSTED — 조회·로드가 마감시한을 다 써서 0종목(로드 0, 경과≈예산)
     · CURSOR_STAGNATION   — 위 회차가 이어져 커서가 멈춘 구간
     · COLLECT_DELAY       — 그 시점 원천 DB 최신 봉이 회차 시각보다 오래됨
     · NO_DATA             — 실제로 신규 확정봉이 없음
2) 그 구간을 수정 러너로 **그때 시각 그대로** 다시 돌려(별도 연구 원장) 복구 대상 봉·신호를
   계량하고, 실제 복구 시점(나중에 계산) 기준으로는 유효시간이 지나 실시간 기회가 아님을
   함께 확인한다.

원천 DB 는 mode=ro. 쓰기는 research/.p81_track_a/recovery/ 안에서만.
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
OUTDIR = os.path.join(ROOT, "recovery")
UP_DB = C.MARKETS["UP"]["db"]


def fmt(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%m-%d %H:%M:%S")


def minute_counts(con, since_ts, until_ts):
    """분(minute)별 UP 봉 수 — 시장 전체(수집기 산출량)."""
    d0 = datetime.fromtimestamp(since_ts, timezone.utc).strftime("%Y-%m-%d %H:%M:00")
    rows = con.execute("SELECT substr(ts_utc,1,16) t, COUNT(*) FROM candles_1m "
                       "WHERE ts_utc>=? AND ts_utc<? GROUP BY t ORDER BY t", (d0, datetime.fromtimestamp(
                           until_ts + 86400, timezone.utc).strftime("%Y-%m-%d %H:%M:00"))).fetchall()
    out = {}
    for t, n in rows:
        ts = int(datetime.strptime(t, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc).timestamp())
        if since_ts <= ts < until_ts:
            out[ts] = n
    return out


def main():
    os.makedirs(OUTDIR, exist_ok=True)
    lcon = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    lcon.execute("PRAGMA query_only=ON")
    rounds = [dict(zip(("round_no", "mock_ts", "run_at", "session_state", "n_universe",
                        "n_queried", "n_loaded", "n_short", "n_eval_symbols", "n_bars",
                        "n_signals", "n_late", "cursor_before", "cursor_after", "truncated",
                        "elapsed_ms", "scan_status", "load_ms", "listing_ms", "origin"), r))
              for r in lcon.execute(
        "SELECT round_no,mock_ts,run_at,session_state,n_universe,n_queried,n_symbols_loaded,"
        "n_short_history,n_eval_symbols,n_bars,n_signals,n_late,cursor_before,cursor_after,"
        "truncated,elapsed_ms,scan_status,load_ms,listing_ms,origin FROM ticks "
        "WHERE market='UP' AND mock_ts IS NOT NULL ORDER BY round_no")]
    lcon.close()

    up = S.ro(UP_DB)
    t_first = min(int(r["mock_ts"]) for r in rounds)
    counts = minute_counts(up, t_first - 600, int(time.time()))
    latest = max(counts) if counts else 0

    def bars_between(a, b):
        return sum(n for t, n in counts.items() if a < t <= b)

    # 회차별 기대 신규봉 / 실제 평가봉 / 분류
    prev_ts = None
    for r in rounds:
        t = int(r["mock_ts"])
        exp = bars_between(prev_ts if prev_ts else t - 300, t)
        # 그 시점 수집 지연: 회차 시각 이전 마지막 봉 시각
        avail = [x for x in counts if x <= t] or [0]
        lag = t - max(avail)
        r["기대_신규봉"] = exp
        r["수집지연_초"] = lag
        r["초과_미평가봉"] = max(0, exp - int(r["n_bars"] or 0))
        if r["n_bars"] == 0 and exp > 0:
            if lag > 120:
                cls = "COLLECT_DELAY"
            elif (r["n_loaded"] or 0) == 0:
                cls = "SCAN_TIME_EXHAUSTED"
            else:
                cls = "CURSOR_STAGNATION"
        elif r["n_bars"] == 0:
            cls = "NO_DATA"
        else:
            cls = "OK"
        r["분류"] = cls
        prev_ts = t

    zero = [r for r in rounds if r["분류"] == "SCAN_TIME_EXHAUSTED"]
    # 커서 정체 구간(연속 2회 이상 커서 그대로)
    stagn = []
    for a, b in zip(rounds, rounds[1:]):
        if (a["cursor_after"] is not None and a["cursor_after"] == b["cursor_after"]
                and b["n_bars"] == 0):
            stagn.append({"from": a["round_no"], "to": b["round_no"],
                          "cursor": a["cursor_after"],
                          "구간": [fmt(a["mock_ts"]), fmt(b["mock_ts"])]})
    # 원인 근거: 시간 배분(구버전 0.18 가중 → 닫힌 시장 0.37/0.45 점유 시 6.8초)
    budget_old = {"UP": round(38 * 0.18 / (0.18 + 0.37 + 0.45), 2),
                  "UP_KR_US_닫힘시": round(38 * 0.18 / (0.18 + 0.37 + 0.45), 2)}
    budget_old["설명"] = ("구버전은 닫힌 시장에도 원래 가중치를 줬다. US 개장 전(23:30 이전)에는 "
                          "KR·US 가 닫혀 있어도 UP 몫은 38초×(0.18/1.00)=6.84초였고, "
                          "수집기 WAL 복제본 동기화(302MB/5분)로 캐시가 식은 원천 DB 에서 "
                          "후보 목록 조회 한 번이 4.8~11.7초를 썼다.")

    # ── 복구 대상 구간(첫 0봉 회차 ~ 회복 회차 직전)
    rec = {"rounds_zero": [{"round": r["round_no"], "시각": fmt(r["mock_ts"]),
                            "기대_신규봉": r["기대_신규봉"], "n_loaded": r["n_loaded"],
                            "n_bars": r["n_bars"], "경과_ms": round(r["elapsed_ms"] or 0),
                            "수집지연_초": r["수집지연_초"]} for r in zero],
           "stagnation": stagn[:12], "budget": budget_old}

    if zero:
        t0 = int(zero[0]["mock_ts"]) - 300
        t1 = int(zero[-1]["mock_ts"]) + 300
        times = list(range(t0, t1, 300))
        db = os.path.join(OUTDIR, "p81_up_recovery.db")
        if os.path.exists(db):
            os.remove(db)
        con = S.open_state(db)
        ver = S.load_version("UP")
        # 복구 재현 1: 그때 시각 그대로(정시 실행 가정) — 놓친 봉·신호의 크기를 잰다
        detail = []
        for t in times:
            st = S.run_market("UP", con, t, ver, time.time() + 25, dry_run=False, verbose=False,
                              origin="verify_direct")
            detail.append({k: st.get(k) for k in ("round_no", "scan_status", "n_symbols_loaded",
                                                  "n_eval_symbols", "n_bars", "n_scored",
                                                  "n_signals", "n_late", "elapsed_ms")})
        sig = con.execute("SELECT status, COUNT(*), SUM(actionable) FROM signals GROUP BY status").fetchall()
        con.close()
        rec["counterfactual_replay"] = {
            "구간": [fmt(times[0]), fmt(times[-1])],
            "회차": len(times), "detail": detail,
            "신호_상태": sig,
            "설명": "그때 시각 그대로(5분 간격) 재현 — 실행됐다면 평가됐을 봉과 신호의 크기다.",
        }

        # 복구 재현 2: 지금 모두 계산 → 유효시간 경과로 LATE_RECOVERY (실시간 기회 제외)
        db2 = os.path.join(OUTDIR, "p81_up_recovery_late.db")
        if os.path.exists(db2):
            os.remove(db2)
        con2 = S.open_state(db2)
        # 실패 직전 커서 상태를 재현: 첫 0봉 회차 전 회차까지 정상 처리된 원장을 만든 뒤,
        # 지금 시각으로 백로그를 한 번에 계산한다.
        first_ok = [r for r in rounds if r["round_no"] < zero[0]["round_no"] and r["n_bars"] and r["n_bars"] > 0]
        if first_ok:
            base_t = int(first_ok[-1]["mock_ts"])
            S.run_market("UP", con2, base_t, ver, time.time() + 25, dry_run=False, verbose=False,
                         origin="verify_direct")
        st = S.run_market("UP", con2, int(time.time()), ver, time.time() + 30, dry_run=False,
                          verbose=False, origin="verify_direct")
        late = con2.execute("SELECT status, COUNT(*), SUM(actionable) FROM signals GROUP BY status").fetchall()
        con2.close()
        rec["recovery_now"] = {
            "계산시각": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
            "회차": {k: st.get(k) for k in ("n_symbols_loaded", "n_eval_symbols", "n_bars",
                                            "n_scored", "n_signals", "n_late", "scan_status")},
            "신호_상태": late,
            "설명": "지금 계산하면 유효시간(봉 확정+300초)이 지나 LATE_RECOVERY 로 닫혀 "
                    "실시간 매수 기회·발송에서 제외된다(가격 상한 초과분은 PRICE_ESCAPED).",
        }
    up.close()

    out = {"generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           "rounds": rounds, "zero_rounds": len(zero), "recovery": rec}
    p = os.path.join(OUTDIR, "up_delay_audit_p81.json")
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    print("zero rounds:", [(r["round_no"], fmt(r["mock_ts"]), r["기대_신규봉"], r["n_loaded"])
                           for r in zero])
    print("stagnation pairs:", len(stagn))
    print("→", p)


if __name__ == "__main__":
    main()
