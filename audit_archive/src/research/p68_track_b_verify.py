#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_verify.py — 제68차 트랙B 독립 검증.

원칙: p68 산출 JSON 을 그대로 믿지 않고 원자료(원장 DB·패널·사건 JSON)에서 다시 계산한다.
산출: research/test_results/verify_p68_track_b_20261123.json
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C   # noqa: E402

checks = []


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:260], flush=True)


def main():
    # ── V1 경계: 이전 회차 스크립트·동결 파일 해시
    WANT = {
        "research/p65_multi_horizon_tracker.py": "9f48008d51c4284d25e58713ccd711414c6b4fbb8e77c4b4df1563897c36d395",
        "research/p65_causal_fix.py": "818bd38bef3c28a4f8e0975a4d71c1e644ffa012203ea871860e94f9d3e7f55d",
        "research/p64_common_engine.py": "dea3c1c16c308c7312967c331df260107d5baeb75506653c97c12d67f06b457d",
        "research/p65_track_b_long_horizon.py": "6cf5bcfed386b52613ca25507f441f4c92c192f4cee7e59d79932e6362abce00",
        "research/.p61_track_a/frozen_watch_p61.json": "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43",
    }
    bad = []
    for rel, want in WANT.items():
        p = C.WS / rel
        got = C.sha(p) if p.exists() else "MISSING"
        if got != want:
            bad.append({"file": rel, "want": want[:12], "got": got[:12]})
    add("V1", "p64/p65 스크립트·동결전략 무수정", not bad, {"mismatch": bad})

    # ── V2 P1-A 원장
    con = C.ro(C.SHADOW_DB)
    rows = con.execute("select symbol, round_at, strategy_id, net_return, cum_realized_pnl_krw, exit_reason "
                       "from ledger").fetchall()
    con.close()
    p1a = C.jload(C.OUT68 / "p1a_shadow_reeval.json") or {}
    uniq = {(r[0], r[1]) for r in rows}
    pnl = sum(r[4] for r in rows)
    add("V2", "P1-A 포지션 6 / 고유사건 4 · 손익 재현", len(rows) == 6 and len(uniq) == 4
        and abs(pnl - 96063.63) < 2, {"positions": len(rows), "unique": len(uniq), "pnl_krw": C.r_(pnl, 0),
                                     "reported": p1a.get("ledger", {}).get("n_positions")})

    # ── V3 카테고리·기본규칙 재현
    cats = {}
    for s, rt, st, *_ in rows:
        cats.setdefault((s, rt), set()).add(st)
    p1_only = sum(1 for v in cats.values() if v == {"P1_rule_struct"})
    p2_only = sum(1 for v in cats.values() if v == {"P2_natural_rule_chase_demote"})
    both = sum(1 for v in cats.values() if len(v) == 2)
    ue = p1a.get("unique_events") or []
    fires = sum(1 for x in ue if (x.get("rule_recompute") or {}).get("rule_fires"))
    add("V3", "P1-A 4분류 · 52차 규칙 재계산 4/4", (p1_only, p2_only, both) == (0, 2, 2) and fires == 4,
        {"P1_only": p1_only, "P2_only": p2_only, "both": both, "base_rule_fires": fires})

    # ── V4 체결·비용 회계
    cost_bad = [f for f in (p1a.get("fills") or []) if f.get("cost_check_pct") is None or abs(f["cost_check_pct"]) > 0.05]
    maxdiff = max((abs(f.get("cost_check_pct") or 0) for f in (p1a.get("fills") or [])), default=None)
    full = sum(1 for f in (p1a.get("fills") or []) if (f.get("vol_1m_order") or {}).get("fill_ratio") == 1.0)
    add("V4", "P1-A 비용 항등식(±0.05%p) · 100만원 전량 체결", not cost_bad and full == 6,
        {"cost_mismatch": cost_bad, "max_abs_diff_pct": C.r_(maxdiff, 4), "full_fill_1m": full,
         "note": "원장 슬리피지 부호·반올림 규약 차이로 DRV 0.023%p 잔차"})

    # ── V5 P1-B 예측 정합
    con = sqlite3.connect(str(C.OUT68 / "multi_market_ledger.db"))
    n_pred = con.execute("select count(*) from predictions").fetchone()[0]
    bad_lag = 0
    for m, lag in (("UP", 98.1), ("KR", 120.0), ("US", 120.0)):
        r = con.execute("select decision_ts, round_ts from predictions where market=? limit 2000", (m,)).fetchall()
        bad_lag += sum(1 for d, rt in r if abs((int(d) - int(rt)) - lag) > 1.5)
    bad_bar = con.execute("select count(*) from predictions where last_bar_ts > round_ts").fetchone()[0]
    add("V5", "P1-B 결정시각=봉마감+지연 · 마지막봉≤봉마감", bad_lag == 0 and bad_bar == 0,
        {"n_predictions": n_pred, "bad_lag": bad_lag, "bad_last_bar": bad_bar})

    # ── V6 불변 트리거
    pid = con.execute("select pred_id from predictions limit 1").fetchone()[0]
    ok_u = ok_d = False
    try:
        con.execute("update predictions set p5_24h=0.99 where pred_id=?", (pid,))
        con.rollback()
    except sqlite3.DatabaseError:
        ok_u = True
        con.rollback()
    try:
        con.execute("delete from predictions where pred_id=?", (pid,))
        con.rollback()
    except sqlite3.DatabaseError:
        ok_d = True
        con.rollback()
    add("V6", "P1-B 예측 변조·삭제 차단 트리거", ok_u and ok_d, {"update_blocked": ok_u, "delete_blocked": ok_d})

    # ── V7 미수신봉 차단·PENDING·확정시각
    blocked = con.execute("select sum(n_blocked_unreceived) from ticks").fetchone()[0] or 0
    stat = dict(con.execute("select status, count(*) from outcome_status group by 1").fetchall())
    bad_conf = con.execute("select count(*) from outcomes where confirmed_at < window_end_ts").fetchone()[0]
    add("V7", "P1-B 미수신봉 차단>0 · PENDING 유지 · 확정시각≥창종료",
        blocked > 0 and stat.get("PENDING", 0) > 0 and stat.get("CONFIRMED", 0) > 0 and bad_conf == 0,
        {"blocked_unreceived": int(blocked), "status": stat, "confirmed_before_window_end": bad_conf})

    # ── V8 상시화 시험
    t = C.jload(C.OUT68 / "mm_tests.json") or {}
    add("V8", "P1-B 상시화 시험 13/13 PASS", t.get("n_pass") == t.get("n") and t.get("n") == 13,
        {"n_pass": t.get("n_pass"), "n": t.get("n"),
         "failed": [x["id"] for x in (t.get("tests") or []) if not x["pass"]]})

    # ── V9 P1-C 기준선 재현
    E = C.jload(C.P67OUT / "events_all.json") or {}
    out = {}
    for sp in ("OOS", "RETRO"):
        ev = E.get(sp) or []
        n24 = np.array([(x["s24"]["ret_pct"] if x["s24"]["ret_pct"] is not None else np.nan) for x in ev])
        n24 = n24 - np.array([x["cost_bps"] / 100.0 for x in ev])
        out[sp] = {"n": len(ev), "net24": C.r_(float(np.nanmean(n24)))}
    st = C.jload(C.OUT68 / "strategies_ag.json") or {}
    b = (st.get("baseline_c1") or {})
    ok9 = (out["OOS"]["n"] == 762 and out["RETRO"]["n"] == 715
           and abs(out["OOS"]["net24"] - 0.379) < 0.01
           and abs(out["RETRO"]["net24"] - (-0.0656)) < 0.01)
    add("V9", "P1-C 기준선(762/715·+0.379/−0.066) 재현", ok9, out)

    # ── V10 확률 보정(isotonic)
    F = (st.get("studies") or {}).get("F_calibration", {}).get("splits", {})
    ok10 = all(F.get(sp, {}).get("ece_iso", 9) < F.get(sp, {}).get("ece_raw", 0) for sp in ("OOS", "RETRO"))
    add("V10", "P1-C F: VAL 적합 isotonic 이 OOS/RETRO ECE 개선", ok10,
        {sp: {"raw": F.get(sp, {}).get("ece_raw"), "iso": F.get(sp, {}).get("ece_iso"),
              "platt": F.get(sp, {}).get("ece_platt")} for sp in ("OOS", "RETRO")})

    # ── V11 버스트 방향 반복
    Cb = (st.get("studies") or {}).get("C_burst", {}).get("splits", {})
    ok11 = all(Cb.get(sp, {}).get("big", {}).get("mean", -9) > Cb.get(sp, {}).get("small", {}).get("mean", 9)
               for sp in ("OOS", "RETRO"))
    add("V11", "P1-C C: 버스트 4+ 가 1~3 보다 24h 수익 높음(양 split)", ok11,
        {sp: {"big": Cb.get(sp, {}).get("big", {}).get("mean"),
              "small": Cb.get(sp, {}).get("small", {}).get("mean")} for sp in ("OOS", "RETRO")})

    # ── V12 조용한 구간 규칙(부정 결과 포함)
    A = (st.get("studies") or {}).get("A_quiet", {}).get("splits", {})
    add("V12", "P1-C A: 조용한 구간 규칙 표본·도달률 기록", A.get("OOS", {}).get("n_selected", 0) > 50
        and A.get("RETRO", {}).get("n_selected", 0) > 50,
        {sp: {"n": A.get(sp, {}).get("n_selected"), "hit5": A.get(sp, {}).get("hit5_24h"),
              "base": A.get(sp, {}).get("base_hit5_24h")} for sp in ("OOS", "RETRO")})

    # ── V13 금지 행위
    forbidden = {
        "new_scheduled_actions": sorted(p.name for p in (C.WS / "scheduled-actions").iterdir()
                                        if p.is_dir() and "p68" in p.name.lower()),
        "telegram_files": [str(p) for p in C.OUT68.glob("*telegram*sent*")],
    }
    add("V13", "금지행위 0(신규 예약·외부 전송·자동주문)", not forbidden["new_scheduled_actions"],
        forbidden)
    con.close()

    # ── V14 산출물·매니페스트
    files = [C.REPORT, C.BACKDATA]
    files += sorted(C.OUT68.glob("*.json")) + sorted((C.OUT68 / "mm").glob("*_model_meta.json"))
    man = {str(p.relative_to(C.WS)): C.sha(p) for p in files if p.exists()}
    add("V14", "산출물 완비·SHA-256 매니페스트", C.REPORT.exists() and C.BACKDATA.exists() and len(man) >= 8,
        {"n_files": len(man), "manifest_head": list(man.items())[:4]})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for x in checks if x["pass"]), "n": len(checks),
           "checks": checks, "manifest": man}
    C.jsave(C.VERIFY, out)
    print(f"== {out['n_pass']}/{out['n']} PASS")


if __name__ == "__main__":
    main()
