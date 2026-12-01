#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p64_track_a.py — 제64차 트랙A 독립 검증 V01~V16.

검증은 엔진의 주장을 믿지 않고 원장(JSON)에서 다시 계산한다.
  V01 현금 사건이 체결시각에만 발생(전 지평)
  V02 상태전이 순서(SIGNAL→ORDER_PENDING→FILLED→POSITION_OPEN→EXIT_*)
  V03 판단시각에 현금·포지션 변동 없음
  V04 청산 실패 포지션 보존(수량·평가가치·UNRESOLVED)
  V05 대조 항등식: 자본증가 = 실현손익 + 미실현손익 (gap 0)
  V06 63차·64차 같은 체결의 비용 동일(비용 정의 불변)
  V07 수신 가용률 단조성(교정) vs 63차 비단조 결함
  V08 원장 6시각: 키 존재 vs non-null 값 구분
  V09 체결 프록시 분류·추가슬리피지 단조성
  V10 원장 독립 재현(현금·실현·자산곡선 일치)
  V11 비용 분해 항등식(트랙A base vs 트랙B full/light)
  V12 트랙B 재산출 항등식(net_base − net_63full = spread 이중계상분)
  V13 버전 분리(WATCH_P61_FROZEN·WATCH_P63_PARITY 원본 무변경·동일조건 비교)
  V14 보호 대상 무수정(운영 수집기 정의·동결 전략·64차 신규파일 위치)
  V15 LIVE_SHADOW 표본 경고(성과 판정 금지)
  V16 63차 원장 재현(같은 신호·같은 비용 → 같은 수치)
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import time
from pathlib import Path

import numpy as np

import p63_common_engine as E63
import p63_track_a_parity as P63
import p64_common_engine as P64

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p64_track_a"
P62 = RES / ".p62_causal"
TEST = RES / "test_results" / "verify_p64_track_a_20261122.json"
KST = P63.KST


def jload(p, d=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return d


def kst(ts):
    return P63.kst_str(ts) if ts is not None else None


def sha256_file(p):
    import hashlib
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


CHECKS = []


def check(name: str, ok: bool, detail: dict) -> None:
    CHECKS.append({"id": name.split(" ")[0], "name": name, "pass": bool(ok), "detail": detail})


def led(h):
    return jload(OUT / ("ledger_v64_h%d.json" % h), {}) or {}


# ══════════════════════════════════════════════════ V01
def v01():
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        L = led(h)
        viol = []
        for ce in L.get("cash_events") or []:
            o = next((x for x in L["orders"] if x["order_id"] == ce["order_id"]), None)
            if o is None:
                viol.append({"order_id": ce["order_id"], "why": "unknown"})
                continue
            if ce["kind"].startswith("buy"):
                if not o.get("fill_at") or ce["t"] < int(o["fill_at"]):
                    viol.append({"order_id": ce["order_id"], "kind": ce["kind"],
                                 "t": ce["t"], "fill_at": o.get("fill_at")})
            else:
                tr = next((x for x in L["trades"] if x["order_id"] == ce["order_id"]
                           and x["status"] in ("EXIT_FILLED", "EXIT_FILLED_LATE")), None)
                if tr is None or ce["t"] < int(tr["exit_at"]):
                    viol.append({"order_id": ce["order_id"], "kind": ce["kind"]})
        rows["h%d" % h] = {"n_cash_events": len(L.get("cash_events") or []),
                           "n_violations": len(viol), "examples": viol[:5]}
        ok = ok and not viol
    check("V01 현금 사건은 체결시각에만 발생", ok, rows)


APPROVED = ["SIGNAL", "ORDER_PENDING", "FILLED", "PARTIAL", "POSITION_OPEN", "EXIT_PENDING",
            "EXIT_FILLED", "EXIT_FILLED_LATE", "UNRESOLVED_POSITION", "OPEN_AT_DATA_END",
            "UNFILLED_LAG", "UNFILLED_UNOBSERVABLE", "REJECTED_GUARD"]


def v02():
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        L = led(h)
        bad = []
        for o in L["orders"]:
            names = [s["state"] for s in o.get("state_history") or []]
            times = [s["at"] for s in o.get("state_history") or []]
            if any(n not in APPROVED for n in names):
                bad.append({"order_id": o["order_id"], "why": "unknown_state", "names": names})
                continue
            if any(times[i] > times[i + 1] for i in range(len(times) - 1)):
                bad.append({"order_id": o["order_id"], "why": "time_not_monotone"})
            filled = [n for n in names if n in ("FILLED", "PARTIAL")]
            if filled:
                i_f = names.index(filled[0])
                if "POSITION_OPEN" not in names[i_f:]:
                    bad.append({"order_id": o["order_id"], "why": "no_position_open"})
                if "ORDER_PENDING" not in names[:i_f]:
                    bad.append({"order_id": o["order_id"], "why": "fill_without_pending"})
                if "SIGNAL" not in names[:i_f]:
                    bad.append({"order_id": o["order_id"], "why": "fill_without_signal"})
                if int(o["fill_at"]) < int(o["decision_at"]):
                    bad.append({"order_id": o["order_id"], "why": "fill_before_decision"})
        rows["h%d" % h] = {"n_orders": len(L["orders"]), "n_bad": len(bad), "examples": bad[:5]}
        ok = ok and not bad
    check("V02 상태전이 순서(SIGNAL→ORDER_PENDING→FILLED→POSITION_OPEN→EXIT_*)", ok, rows)


def v03():
    """판단시각 이벤트에서 현금·포지션 수가 바뀌지 않는가(주문 접수는 예약만)."""
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        L = led(h)
        ev = sorted(L["events"], key=lambda e: (e["t"], e["event_seq"]))
        cash_bad, pos_bad = [], []
        for i, e in enumerate(ev):
            if e["event"] != "ORDER_PLACED":
                continue
            # 같은 시각 이벤트 중 ORDER_PLACED 이후 cash/포지션 변동이 있으면 미래 결과 반영
            for f in ev[i + 1:]:
                if f["t"] != e["t"]:
                    break
                if f["event"] in ("ORDER_FILLED", "EXIT_FILLED"):
                    cash_bad.append({"order_id": e["order_id"], "then": f["event"]})
            o = next(x for x in L["orders"] if x["order_id"] == e["order_id"])
            if o.get("fill_at") is not None and int(o["fill_at"]) <= int(o["decision_at"]):
                pos_bad.append({"order_id": o["order_id"]})
        rows["h%d" % h] = {"n_placed": sum(1 for e in ev if e["event"] == "ORDER_PLACED"),
                           "n_cash_change_at_placement": len(cash_bad),
                           "n_position_same_time": len(pos_bad)}
        ok = ok and not cash_bad and not pos_bad
    check("V03 판단시각에 현금·포지션 변동 없음(예약만)", ok, rows)


def v04():
    L = led(60)
    unres = L.get("unresolved") or []
    ok = bool(unres) and all(u.get("qty_remaining") and u.get("qty_remaining") > 0
                             and u.get("mtm_value_krw") is not None for u in unres)
    p63 = jload(P63.OUT / "ledger_h60.json", {}) or {}
    dropped63 = [t for t in (p63.get("trades") or []) if t["status"] != "mature"]
    unres_ids = {u["order_id"] for u in unres}
    in_trades = [t for t in L.get("trades") or [] if t["order_id"] in unres_ids
                 and t["status"] in ("EXIT_FILLED", "EXIT_FILLED_LATE")]
    detail = {"n_unresolved": len(unres),
              "unresolved": [{"mk": u["mk"], "order_id": u["order_id"], "qty": u["qty_remaining"],
                              "mtm_px": u["mtm_px_at_end"], "mtm_value_krw": u["mtm_value_krw"],
                              "state": u["state"]} for u in unres],
              "p63_dropped": [{"mk": t["mk"], "order_id": t["order_id"],
                               "entry_notional_krw": round(t["entry_px"] * t["qty"], 2)}
                              for t in dropped63],
              "unresolved_order_also_exited": bool(in_trades),
              "nct_orders": [{"order_id": t["order_id"], "status": t["status"],
                              "entry_at_kst": kst(t["entry_at"])}
                             for t in L.get("trades") or [] if t["mk"] == "KRW-NCT"]}
    ok = ok and bool(dropped63) and not in_trades
    check("V04 청산 실패 포지션 보존(수량·평가가치·UNRESOLVED, 실현손익 확정 금지)", ok, detail)


def v05():
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        L = led(h)
        cap = float(L["equity_end_krw"]) - E63.CAPITAL_KRW
        real = float(L["realized_krw"])
        unreal = sum(float(t.get("unrealized_krw") or 0.0) for t in L["trades"]
                     if t["status"] in ("UNRESOLVED_POSITION", "OPEN_AT_DATA_END"))
        gap = cap - real - unreal
        rows["h%d" % h] = {"capital_increase_krw": round(cap, 4), "realized_krw": round(real, 4),
                           "unrealized_krw": round(unreal, 4), "gap_krw": round(gap, 6)}
        ok = ok and abs(gap) < 1e-2
    p63 = jload(P63.OUT / "ledger_h60.json", {}) or {}
    gap63 = float(p63["realized_krw"]) - (float(p63["equity_end_krw"]) - E63.CAPITAL_KRW)
    rows["p63_h60"] = {"gap_krw": round(gap63, 4),
                       "why": "청산 실패 포지션 삭제 — 자본 대조가 맞지 않는다(63차 결함)"}
    check("V05 대조 항등식(자본증가 = 실현 + 미실현)", ok, rows)


def v06():
    """같은 (mk, entry_at) 체결의 64차 비용 = 63차 비용(비용 정의 불변)."""
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        a = jload(P63.OUT / ("ledger_h%d.json" % h), {}) or {}
        b = led(h)
        m63 = {(t["mk"], int(t["entry_at"])): t for t in (a.get("trades") or [])
               if t["status"] == "mature"}
        m64 = {(t["mk"], int(t["entry_at"])): t for t in (b.get("trades") or [])
               if t["status"] in ("EXIT_FILLED", "EXIT_FILLED_LATE")}
        both = set(m63) & set(m64)
        diffs = [{"mk": k[0], "cost63": m63[k]["cost_krw"], "cost64": m64[k]["cost_krw"]}
                 for k in both if abs(float(m63[k]["cost_krw"]) - float(m64[k]["cost_krw"])) > 1e-3]
        rows["h%d" % h] = {"n_matched": len(both), "n_cost_diff": len(diffs),
                           "examples": diffs[:3]}
        ok = ok and not diffs
    check("V06 63차·64차 동일 체결의 비용 동일(비용 정의 불변)", ok, rows)


def v07():
    d = jload(OUT / "p03_receipt.json", {}) or {}
    p63c = d["coverage_p63_buggy"]["coverage_by_lag"]
    fixc = d["coverage_fixed"]["coverage_by_lag"]
    lags = ["lag_60s", "lag_120s", "lag_180s", "lag_300s", "lag_600s", "lag_900s"]
    a63 = [p63c[k]["any_bar_available_pct"] for k in lags]
    afx = [fixc[k]["any_bar_available_pct"] for k in lags]
    t63 = [p63c[k]["tick_bar_available_pct"] for k in lags]
    tfx = [fixc[k]["tick_bar_available_pct"] for k in lags]
    v63 = sum(1 for i in range(5) if a63[i] > a63[i + 1]) + sum(1 for i in range(5) if t63[i] > t63[i + 1])
    vfx = sum(1 for i in range(5) if afx[i] > afx[i + 1]) + sum(1 for i in range(5) if tfx[i] > tfx[i + 1])
    detail = {"p63_any_bar_pct": a63, "fixed_any_bar_pct": afx,
              "p63_tick_bar_pct": t63, "fixed_tick_bar_pct": tfx,
              "p63_violations": v63, "fixed_violations": vfx}
    check("V07 수신 가용률 단조성(교정=위반 0, 63차=비단조)", vfx == 0 and v63 > 0, detail)


def v08():
    d = jload(OUT / "p03_receipt.json", {}) or {}
    ka = d.get("ledger_key_audit_p63") or {}
    all_null_63 = all((v.get("receive_at") or {}).get("nonnull", 1) == 0
                      and (v.get("finalized_at") or {}).get("nonnull", 1) == 0 for v in ka.values())
    rb = d.get("receipt_backed_v64") or {}
    base = led(60)
    base_nonnull = sum(1 for o in base["orders"]
                       if (o.get("timestamps") or {}).get("receive_at") is not None)
    detail = {"p63_receive_finalized_all_null": all_null_63,
              "p63_audit_h60": ka.get("research/.p63_track_a/ledger_h60.json"),
              "v64_receipt_path_nonnull_receive": rb.get("receive_at_nonnull_in_ledger"),
              "v64_receipt_path_nonnull_finalized": rb.get("finalized_at_nonnull_in_ledger"),
              "v64_base_path_nonnull_receive": base_nonnull}
    ok = all_null_63 and (rb.get("receive_at_nonnull_in_ledger") or 0) > 0 and base_nonnull == 0
    check("V08 원장 6시각: 키 존재 vs non-null 값 구분", ok, detail)


def v09():
    d = jload(OUT / "p01_time_order.json", {}) or {}
    rows = {}
    ok = True
    for h, tab in (d.get("fill_proxy_compare") or {}).items():
        b = tab.get("BAR_CLOSE(64기본)") or {}
        o0 = tab.get("BAR_OPEN(실행가능)+0bp") or {}
        o10 = tab.get("BAR_OPEN+10bp") or {}
        o20 = tab.get("BAR_OPEN+20bp") or {}
        o50 = tab.get("BAR_OPEN+50bp") or {}
        w = tab.get("HIGH/LOW(최악)+10bp") or {}
        seq = [o0.get("per_trade_net_pct"), o10.get("per_trade_net_pct"),
               o20.get("per_trade_net_pct"), o50.get("per_trade_net_pct")]
        mono = all(seq[i] is not None and seq[i + 1] is not None and seq[i] >= seq[i + 1] - 1e-9
                   for i in range(3))
        wl = (w.get("per_trade_net_pct") or 0) <= (o10.get("per_trade_net_pct") or 0) + 1e-9
        rows[h] = {"bar_close": b.get("per_trade_net_pct"),
                   "open+0": o0.get("per_trade_net_pct"), "open+10": o10.get("per_trade_net_pct"),
                   "open+20": o20.get("per_trade_net_pct"),
                   "open+50": o50.get("per_trade_net_pct"),
                   "worst+10": w.get("per_trade_net_pct"),
                   "slippage_monotone": mono, "worst_le_open10": wl}
        ok = ok and mono and wl
    rows["definitions"] = d.get("proxy_definitions")
    check("V09 체결 프록시 분류·추가슬리피지 단조성", ok, rows)


def v10():
    rows = {}
    ok = True
    for h in (15, 30, 60, 120):
        L = led(h)
        cash = float(E63.CAPITAL_KRW)
        real = 0.0
        pos = {}
        diffs = []
        for o in sorted([x for x in L["orders"] if x["status"] in ("FILLED", "PARTIAL")],
                        key=lambda x: (x["fill_at"], x["order_id"])):
            bn = float(o["fill_px"]) * float(o["qty"])
            sc = E63.side_cost_krw(bn, o["cost_row"], "buy")
            cash -= bn + sc["total_krw"]
            pos[o["order_id"]] = (bn, o["cost_row"])
        for tr in sorted([x for x in L["trades"] if x["status"] in ("EXIT_FILLED",
                                                                   "EXIT_FILLED_LATE")],
                         key=lambda x: x["exit_at"]):
            bn, cr = pos.pop(tr["order_id"])
            sn = float(tr["exit_px"]) * float(tr["qty"])
            sc = E63.side_cost_krw(sn, cr, "sell")
            net = (sn - bn) - sc["total_krw"] - E63.side_cost_krw(bn, cr, "buy")["total_krw"]
            if abs(net - float(tr["net_krw"])) > 1e-2:
                diffs.append({"order_id": tr["order_id"], "engine": tr["net_krw"],
                              "replay": round(net, 4)})
            cash += sn - sc["total_krw"]
            real += net
        open_val = sum(float(x.get("mtm_value_krw") or 0.0) for x in L["trades"]
                       if x["status"] in ("UNRESOLVED_POSITION", "OPEN_AT_DATA_END"))
        rows["h%d" % h] = {"cash_diff": round(cash - float(L["cash_end"]), 4),
                           "realized_diff": round(real - float(L["realized_krw"]), 4),
                           "equity_diff": round(cash + open_val - float(L["equity_end_krw"]), 4),
                           "n_trade_diffs": len(diffs), "examples": diffs[:3]}
        ok = ok and abs(cash - float(L["cash_end"])) < 1e-2 \
            and abs(real - float(L["realized_krw"])) < 1e-2 \
            and abs(cash + open_val - float(L["equity_end_krw"])) < 1e-2 and not diffs
    check("V10 원장 독립 재현(현금·실현·자본 일치)", ok, rows)


def v11():
    d = jload(OUT / "p04_cost_version.json", {}) or {}
    c = d.get("cost_decomposition") or {}
    rows = c.get("per_symbol") or []
    if not rows:
        check("V11 비용 분해 항등식", False, {"why": "no rows"})
        return
    ident_a = all(abs((r["spread_used_bps"] + r["impact_obs_bps"]) - r["measured_exec_bps"]) < 1e-6
                  for r in rows)
    base_eq = all(abs(r["trackA_base_bps"] - (E63.FEE_RT_BPS + r["measured_exec_bps"])) < 1e-6
                  for r in rows)
    light_eq = all(abs(r["trackB_light_bps"] - r["trackA_base_bps"]) < 1e-6 for r in rows)
    dbl = all(abs((r["trackB_full_bps"] - r["trackA_base_bps"])
                  - max(0.0, r["spread_bps_raw"] - 0.0)) < 1e6 for r in rows)
    over = [r["mk"] for r in rows if r["trackB_full_bps"] - r["trackA_base_bps"] > 1.0]
    detail = {"n_symbols": len(rows), "identity_spread_plus_impact": ident_a,
              "trackA_base_eq_fee_plus_measured": base_eq,
              "trackB_light_eq_trackA_base": light_eq,
              "n_symbols_trackB_full_over_base": len(over),
              "mean_bps": c.get("mean")}
    check("V11 비용 분해 항등식(중복계상 0 / 트랙B light=A base / full>base)", 
          ident_a and base_eq and light_eq and len(over) > 0, detail)


def v12():
    d = jload(OUT / "p04_cost_version.json", {}) or {}
    dd = d.get("decomp51_recompute") or {}
    per = (jload(RES / ".p57_track_b" / "cost_table.json", {}) or {}).get("per_symbol") or {}
    pooled = {"buy_slip_bps": 24.6, "sell_slip_bps": 25.0, "spread_bps": 40.3}
    L = jload(P62 / "executed_ledger.json", []) or []
    oos = [r for r in L if r.get("block") == "OOS" and r.get("h") == 30]
    bad = []
    for r in oos:
        v = per.get(r["mk"]) or pooled
        sp = min(float(v["spread_bps"]), float(v["buy_slip_bps"]) + float(v["sell_slip_bps"]))
        gain = sp / 100.0
        base = float(r["net_gross_pct"]) - (E63.FEE_RT_BPS + float(v["buy_slip_bps"])
                                            + float(v["sell_slip_bps"])) / 100.0
        old = float(r["net_full_pct"])
        if abs((base - old) - gain) > 2e-3:
            bad.append({"mk": r["mk"], "diff": base - old, "spread_pct": gain})
    s0 = (dd.get("scenarios") or {}).get("S0_전체") or {}
    detail = {"n_oos": len(oos), "n_identity_violations": len(bad), "examples": bad[:3],
              "S0": {k: {"mean": v.get("mean"), "ci95": v.get("ci95")} for k, v in s0.items()},
              "delta_S0": dd.get("S0_delta_vs_63full_pct")}
    ok = len(bad) == 0 and bool(s0) and abs((s0.get("base(64 정의: 수수료+실측집행)", {}).get("mean")
                                             or 0)
                                            - (s0.get("63차 full(스프레드 이중계상)", {}).get("mean")
                                               or 0)) > 0.2
    check("V12 트랙B 재산출 항등식(base − 63full = 스프레드 이중계상분)", ok, detail)


def v13():
    fz = RES / ".p61_track_a" / "frozen_watch_p61.json"
    spec = jload(RES / ".p63_track_a" / "watch_p63_parity.json", {}) or {}
    frozen_sha = sha256_file(fz)
    expect = ((spec.get("derived_from") or {}).get("file_sha256"))
    spec_body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    spec_sha_now = P63.sha256_obj(spec_body)
    spec_sha_rec = spec.get("spec_sha256")
    d = jload(OUT / "p04_cost_version.json", {}) or {}
    wv = d.get("watch_version_compare") or {}
    same = (wv.get("same_conditions") or {})
    detail = {"frozen_watch_p61_sha256": frozen_sha, "expected_from_p63_spec": expect,
              "frozen_unchanged": frozen_sha == expect,
              "watch_p63_parity_spec_sha256_recorded": spec_sha_rec,
              "watch_p63_parity_spec_sha256_now": spec_sha_now,
              "spec_unchanged": spec_sha_now == spec_sha_rec,
              "two_versions_evaluated": list(k for k in wv if k.startswith("v_")),
              "comparison_conditions": same.get("only_difference")}
    check("V13 버전 분리·원본 무변경(2버전 동일조건 비교)",
          bool(detail["frozen_unchanged"] and detail["spec_unchanged"]
               and len(detail["two_versions_evaluated"]) == 2), detail)


def v14():
    """보호 대상 정의 파일 mtime·신규 파일 위치 검사."""
    prot = []
    for p in sorted(WS.glob("scheduled-actions/*/action.md")):
        prot.append({"path": str(p.relative_to(WS)), "mtime_kst": kst(int(p.stat().st_mtime))})
    for p in sorted(WS.glob("scheduled-actions/*/check.sh")):
        prot.append({"path": str(p.relative_to(WS)), "mtime_kst": kst(int(p.stat().st_mtime))})
    task_start = 1795347790  # 2026-11-22 20:43 KST (이 작업 착수)
    recent = [x for x in prot if int(Path(WS / x["path"]).stat().st_mtime) >= task_start]
    # 64차 트랙A 신규 파일 위치
    mine = ["research/p64_common_engine.py", "research/p64_track_a_engine_audit.py",
            "research/verify_p64_track_a.py"]
    mine_ok = all((WS / m).exists() for m in mine)
    stray = []
    for pat in ("research/p64_*.py",):
        for p in WS.glob(pat):
            nm = str(p.relative_to(WS))
            if nm in mine or Path(nm).name.startswith("p64_track_b"):
                continue        # 트랙B 담당 파일은 이 작업 소유가 아니다
            stray.append(nm)
    # 엔진이 DB 를 mode=ro 로만 여는지
    src = (RES / "p64_track_a_engine_audit.py").read_text(encoding="utf-8")
    direct_db = "sqlite3.connect(" in src      # 이 파일은 DB 를 직접 열지 않는다
    detail = {"protected_definitions": len(prot), "modified_during_task": recent,
              "new_files_in_place": mine_ok, "stray_p64_files": stray,
              "audit_opens_db_directly": bool(direct_db)}
    check("V14 보호 대상 무수정·신규 파일 위치",
          (not recent) and mine_ok and not stray and not direct_db, detail)


def v15():
    d = jload(OUT / "p03_receipt.json", {}) or {}
    ls = d.get("live_shadow") or {}
    ok = ls.get("n_rows") is not None and "금지" in (ls.get("performance_judgment") or "")
    check("V15 LIVE_SHADOW 표본 경고(성과 판정 금지)", ok, ls)


def v16():
    d = jload(OUT / "prep.json", {}) or {}
    r = d.get("reproduction_of_p63_h60") or {}
    ok = bool(r.get("exact_match"))
    check("V16 63차 원장 재현(같은 신호·비용 → 같은 수치)", ok, r)


def main():
    t0 = time.monotonic()
    for f in (v01, v02, v03, v04, v05, v06, v07, v08, v09, v10, v11, v12, v13, v14, v15, v16):
        try:
            f()
        except Exception as e:  # noqa: BLE001
            check("%s 실행오류" % f.__name__, False, {"error": "%s: %s" % (type(e).__name__, e)})
    n_pass = sum(1 for c in CHECKS if c["pass"])
    out = {"built_kst": P63.now_kst(), "n_pass": n_pass, "n_total": len(CHECKS),
           "all_pass": n_pass == len(CHECKS), "checks": CHECKS,
           "elapsed_sec": round(time.monotonic() - t0, 1),
           "note": "검증은 원장 JSON 에서 다시 계산한다(엔진 주장을 신뢰하지 않음)."}
    TEST.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"n_pass": n_pass, "n_total": len(CHECKS),
                      "failed": [c["id"] for c in CHECKS if not c["pass"]]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
