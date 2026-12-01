#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A — 백데이터 JSON 조립(research/evaluation_summaries/gpt_81st_track_a_20261124.json).

보고서의 모든 표를 기계 판독 가능한 형태로 남긴다. 원천: 라이브 원장(읽기전용)과
앞 단계 산출물 JSON. 숫자는 여기서 다시 세고, 보고서는 이 파일을 인용한다.
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
KST = timezone(timedelta(hours=9))
LIVE = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_81st_track_a_20261124.json"


def load(p):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return {}


def fmt(ts):
    return "-" if ts is None else datetime.fromtimestamp(int(ts), KST).strftime("%m-%d %H:%M:%S")


def main():
    con = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    ticks = [dict(r) for r in con.execute(
        "SELECT * FROM ticks ORDER BY market, round_no")]
    sigs = [dict(r) for r in con.execute("SELECT * FROM signals")]
    exits = [dict(r) for r in con.execute("SELECT * FROM exits")]
    notified = [dict(r) for r in con.execute("SELECT * FROM notified")]
    notify_log = [dict(r) for r in con.execute("SELECT * FROM notify_log")]
    eval_sym = [dict(r) for r in con.execute("SELECT * FROM eval_sym")]
    obs = [dict(r) for r in con.execute(
        "SELECT * FROM eval_sym WHERE market='US' AND session_day="
        "(SELECT MAX(session_day) FROM eval_sym WHERE market='US')")]
    con.close()

    # US 개장(11-23 23:30) 이후 배포 전 회차 — 평가 0
    us_before = [t for t in ticks if t["market"] == "US" and t["session_state"] == "IN_SESSION"
                 and t["mock_ts"] and t["mock_ts"] < 1795449500]
    us_after = [t for t in ticks if t["market"] == "US" and t.get("scan_status")
                and t["mock_ts"] and t["mock_ts"] >= 1795449500]

    # 퍼널 6단(시장별 최신 상태)
    funnel = {}
    for m in ("UP", "KR", "US"):
        mt = [t for t in ticks if t["market"] == m and t["mock_ts"]]
        if not mt:
            continue
        last = mt[-1]
        n_sent = sum(1 for n in notified if n["kind"] == "signal" and f"|{m}|" in (n["id"] or ""))
        funnel[m] = {
            "전체_감시_대상": last.get("n_universe"),
            "해당_회차_조회": last.get("n_queried"),
            "필요_이력_확보": last.get("n_symbols_loaded"),
            "이력_부족_제외": last.get("n_short_history"),
            "미수신_제외": last.get("n_stale_skipped"),
            "신규_확정봉_평가_종목": last.get("n_eval_symbols"),
            "평가봉": last.get("n_bars"),
            "신호": last.get("n_signals"),
            "실시간_기회_아님(LATE)": last.get("n_late"),
            "발송(누적)": n_sent,
            "마지막_회차": {"round": last.get("round_no"), "run_at": last.get("run_at"),
                          "status": last.get("scan_status")},
        }

    fu = load(os.path.join(ROOT, "replay/funnel_p81.json"))
    up = load(os.path.join(ROOT, "recovery/up_delay_audit_p81.json"))
    ob = load(os.path.join(ROOT, "recovery/origin_and_balance_p81.json"))
    vf = load("<WORKSPACE>/research/test_results/verify_p81_track_a_20261124.json")

    out = {
        "generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "task": "P81 트랙A — 개장감시(2항①②) · UP지연복구(③) · 신호기원(④)",
        "ledger": LIVE,
        "rounds": {"total": len(ticks),
                   "by_market": {m: sum(1 for t in ticks if t["market"] == m)
                                 for m in ("UP", "KR", "US")}},
        "us_defect_before_fix": {
            "구간": [fmt(min(t["mock_ts"] for t in us_before)), fmt(max(t["mock_ts"] for t in us_before))]
                    if us_before else None,
            "회차": len(us_before),
            "n_loaded_0_회차": sum(1 for t in us_before if (t["n_symbols_loaded"] or 0) == 0),
            "n_bars_합": sum((t["n_bars"] or 0) for t in us_before),
            "회차목록": [{"round": t["round_no"], "run_at": t["run_at"],
                        "session": t["session_state"], "n_symbols": t["n_symbols"],
                        "n_loaded": t["n_symbols_loaded"], "n_bars": t["n_bars"]}
                       for t in us_before],
        },
        "us_after_fix": [{"round": t["round_no"], "run_at": t["run_at"],
                          "status": t["scan_status"], "universe": t["n_universe"],
                          "loaded": t["n_symbols_loaded"], "short": t["n_short_history"],
                          "stale": t["n_stale_skipped"], "eval": t["n_eval_symbols"],
                          "bars": t["n_bars"], "signals": t["n_signals"], "late": t["n_late"],
                          "lookback_h": t["lookback_hours"], "ms": round(t["elapsed_ms"] or 0)}
                         for t in us_after],
        "funnel": funnel,
        "funnel_marks": {k: v for k, v in (fu.get("items") or {}).items() if isinstance(v, dict)},
        "up_delay": {
            "zero_rounds": up.get("recovery", {}).get("rounds_zero"),
            "stagnation": up.get("recovery", {}).get("stagnation"),
            "budget": up.get("recovery", {}).get("budget"),
            "counterfactual": up.get("recovery", {}).get("counterfactual_replay"),
            "recovery_now": up.get("recovery", {}).get("recovery_now"),
            "rounds": [{"round": r["round_no"], "time": r["run_at"],
                        "expected_new_bars": r.get("기대_신규봉"), "n_bars": r.get("n_bars"),
                        "n_loaded": r.get("n_loaded"), "elapsed_ms": round(r.get("elapsed_ms") or 0),
                        "collect_lag_sec": r.get("수집지연_초"), "class": r.get("분류")}
                       for r in (up.get("rounds") or [])],
        },
        "origin_balance": {
            "registered_at": ob.get("registered_at"),
            "assigned": ob.get("origin_assigned"),
            "signals_by_origin": ob.get("signals_by_origin"),
            "exits_by_origin": ob.get("exits_by_origin"),
            "p80_ten": ob.get("p80_ten_trades"),
            "p80_no_fill": ob.get("p80_no_fill"),
            "reconciliation": ob.get("reconciliation"),
            "first_scheduled_auto": {k: (v if isinstance(v, dict) else None)
                                     for k, v in (ob.get("first_scheduled_auto_path") or {}).items()},
        },
        "signals_summary": {
            "by_market_status": {},
            "total": len(sigs),
            "exits": len(exits),
            "notify_sent": sum(1 for n in notified if n["sent_at"]),
            "notify_messages": len(notify_log),
            "notify_api_ok": sum(1 for x in notify_log if x["api_ok"] == 1),
        },
        "verify": {"total": vf.get("total"), "passed": vf.get("passed"),
                   "failed": vf.get("failed"),
                   "path": "<WORKSPACE>/research/test_results/verify_p81_track_a_20261124.json"},
    }
    for s in sigs:
        k = f"{s['market']}/{s['status']}"
        out["signals_summary"]["by_market_status"][k] = \
            out["signals_summary"]["by_market_status"].get(k, 0) + 1

    # 현재 보유/대기(정책 반영)
    out["open_positions"] = [
        {"market": s["market"], "symbol": s["symbol"], "status": s["status"],
         "origin": s.get("origin"), "entry": s.get("entry_px"), "tp": s.get("tp_px"),
         "sl": s.get("sl_px"), "entry_ts": fmt(s.get("sim_entry_ts")),
         "expire_ts": fmt(s.get("expire_ts")), "actionable": s.get("actionable")}
        for s in sigs if s["status"] in ("OPEN", "PENDING_ENTRY")]

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"rounds": out["rounds"], "us_before": out["us_defect_before_fix"]["회차"],
                      "us_before_zero": out["us_defect_before_fix"]["n_loaded_0_회차"],
                      "us_after": len(out["us_after_fix"]),
                      "funnel": {k: v for k, v in funnel.items()},
                      "verify": out["verify"]}, ensure_ascii=False, indent=1))
    print("→", OUT)


if __name__ == "__main__":
    main()
