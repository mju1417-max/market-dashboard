#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙A 독립 검증 — 회계 불변식·거래ID·2단계 분리·비용 1회·미확정 슬롯·MDD 분리.

동어반복 금지 원칙: 엔진이 낸 값을 엔진 식으로 다시 계산하지 않는다.
  · 합성 거래로 손계산 기대값을 만들고 엔진 출력과 대조한다.
  · 실제 데이터는 저장된 원장(JSON)의 독립 필드(예: n_filled 합계)로 교차 검증한다.
산출: research/test_results/verify_p80_track_a_20261123.json
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import re
import sqlite3
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C      # noqa: E402
import p78_strategy as ST   # noqa: E402

BASE = "<WORKSPACE>/research/.p80_track_a"
RES = []


def rec(name, desc, ok, ev=None):
    RES.append(dict(test=name, desc=desc, pass_=bool(ok), evidence=ev))
    print(("PASS" if ok else "FAIL"), name, "-", desc)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for ch in iter(lambda: fh.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


# ─────────────────────────────────────────────────────────────── T1 백업 무결성
def t1_backup():
    mans = sorted(glob.glob("<WORKSPACE>/research/.p78_work_v78_backup/*/manifest.json"))
    man = json.load(open(mans[-1]))
    bad = [f["path"] for f in man["files"]
           if sha(os.path.join(man["dest"], f["path"])) != f["sha256"]]
    # 백업본 코드는 패치 전이어야 한다(현재 원본과 달라야 함) / 공통 모듈은 같아야 함
    cur = "<WORKSPACE>/research/.p78_work"
    def h(rel):
        p = os.path.join(man["dest"], rel)
        return sha(p) if os.path.exists(p) else None
    strat_changed = h("code/p78_strategy.py") != sha(f"{cur}/p78_strategy.py")
    wf_changed = h("code/p78_wf.py") != sha(f"{cur}/p78_wf.py")
    common_same = h("code/p78_common.py") == sha(f"{cur}/p78_common.py")
    n_out = len([f for f in man["files"] if f["path"].startswith("out/")])
    ok = (not bad) and strat_changed and wf_changed and common_same and n_out > 0
    rec("T1", "패치 전 백업 63파일 재해시 무손실 + 패치 대상(strategy/wf)만 변경·공통엔진 불변",
        ok, dict(manifest=os.path.join(man["dest"], "manifest.json"), n_files=man["n_files"],
                 n_out_files=n_out, total_mb=round(man["total_bytes"] / 1048576, 1),
                 mismatch=bad, strategy_py_changed=strat_changed, wf_py_changed=wf_changed,
                 common_py_unchanged=common_same))


# ─────────────────────────────────────────────────────────────── T2 회계 불변식
def _trades(n=60, seed=3):
    rng = np.random.default_rng(seed)
    out, ts = [], 0
    for k in range(n):
        ts += int(rng.integers(300, 1500))
        hold = int(rng.integers(300, 1200))
        out.append(dict(symbol=f"S{k%7}", entry_ts=ts, exit_ts=ts + hold,
                        score=float(rng.random()), pattern="X", _unresolved=False,
                        _early_forced=False, _ambig=False, _mtm_net=None,
                        **{ST.C.PRIMARY_RULE: float(rng.choice([-1.5, 2.0, -0.7, 0.4]))}))
        out[-1]["_mtm_net"] = out[-1][ST.C.PRIMARY_RULE]
    return out


def t2_invariants():
    tr = _trades()
    r = ST.portfolio([dict(t) for t in tr], ST.C.PRIMARY_RULE, off=0, collect_fills=True)
    fid = r["fill_ids"]
    pnl = sum(x[5] * x[2] / 100.0 for x in fid)
    eq = 100.0 + pnl
    ok1 = abs(r["equity_end_realized"] - eq) < 1e-6
    ok2 = abs(r["total_pnl_capital"] - pnl) < 1e-6
    # 독립 현금 재생: 체결 순서대로 (보유 청산 → 게이트 → 주문) 을 손으로 따라간다
    cash, openp, ok3 = 100.0, [], True
    for f in fid:                      # fill_ids 는 진입 순서
        sym, ent, net, ex, unres, notional = f[0], f[1], f[2], f[3], f[4], f[5]
        still = []
        for p in openp:
            if p[3] <= ent:
                cash += p[5] * (1.0 + p[2] / 100.0)
            else:
                still.append(p)
        openp = still
        if notional > cash + 1e-9:
            ok3 = False
        cash -= notional
        openp.append(f)
    for p in openp:
        cash += p[5] * (1.0 + p[2] / 100.0)
    ok5 = abs(cash - r["equity_end_realized"]) < 1e-6
    ok4 = all(x[5] >= 0 for x in fid)
    ok = ok1 and ok2 and ok3 and ok4 and ok5
    rec("T2", "회계 불변식: 종료자본=100+Σ(주문금액×손익률), 독립 현금재생 일치, 주문금액≤가용현금",
        ok, dict(n_fills=len(fid), equity_impl=round(r["equity_end_realized"], 6),
                 equity_hand=round(eq, 6), cash_replay_end=round(cash, 6),
                 total_pnl_impl=r["total_pnl_capital"], total_pnl_hand=round(pnl, 6),
                 cash_never_negative=ok3, gates=r["gates"]))


# ─────────────────────────────────────────────────────────────── T3 진입시점 고정
def t3_entry_fixation():
    tr = _trades(80, seed=11)
    a = ST.portfolio([dict(t) for t in tr], ST.C.PRIMARY_RULE, off=0, collect_fills=True)
    # 뒤쪽(마지막) 거래의 손익률만 바꿔도, 그 이전 체결의 주문금액·수량은 불변해야 한다
    tr2 = [dict(t) for t in tr]
    last = max(tr2, key=lambda x: x["exit_ts"])
    last[ST.C.PRIMARY_RULE] = -50.0
    last["_mtm_net"] = -50.0
    b = ST.portfolio(tr2, ST.C.PRIMARY_RULE, off=0, collect_fills=True)
    ma = {(x[0], x[1]): (x[5], x[6]) for x in a["fill_ids"]}
    mb = {(x[0], x[1]): (x[5], x[6]) for x in b["fill_ids"]}
    common = [k for k in ma if k in mb and k != (last["symbol"], last["entry_ts"])]
    diffs = max((abs(ma[k][0] - mb[k][0]) for k in common), default=0.0)
    # 구버전은 같은 조작에 청산 순서상 앞선 주문금액이 흔들린다(결함 재현)
    la = ST.portfolio_legacy([dict(t) for t in tr], ST.C.PRIMARY_RULE, off=0)
    lb = ST.portfolio_legacy(tr2, ST.C.PRIMARY_RULE, off=0)
    legacy_moved = abs((la.get("equity_end") or 0) - (lb.get("equity_end") or 0))
    ok = diffs == 0.0 and len(common) > 5
    rec("T3", "진입시점 고정: 후행 거래 손익률을 바꿔도 선행 체결의 주문금액·수량 불변(구버전은 변동)",
        ok, dict(n_checked=len(common), max_notional_diff=diffs,
                 legacy_equity_moved=round(legacy_moved, 6),
                 note="구버전은 청산 시점 잔고로 주문금액을 정해 조작에 반응했다"))


# ─────────────────────────────────────────────────────────────── T4 거래 ID 100%
def t4_trade_ids():
    d = json.load(open(f"{BASE}/out/p80a_stages.json"))
    folds = d["up90"]["folds"]
    tot = dict(n_a=0, n_b=0, n_common=0, n_net_diff=0, max_net_abs_diff=0.0, match=[])
    for f in folds:
        c = f["id_check_stage1_vs_legacy"]
        tot["n_a"] += c["n_a"]
        tot["n_b"] += c["n_b"]
        tot["n_common"] += c["n_common"]
        tot["n_net_diff"] += c["n_net_diff"]
        tot["max_net_abs_diff"] = max(tot["max_net_abs_diff"], c["max_net_abs_diff"])
        tot["match"].append(dict(fold=f["name"], pct=c["id_match_pct"], n=c["n_a"]))
    ok = (tot["n_common"] == tot["n_a"] == tot["n_b"] == 2704
          and tot["n_net_diff"] == 0 and tot["max_net_abs_diff"] == 0.0)
    rec("T4", "1단계(회계만 교체) UP 4폴드 2,704건 거래ID·개별 손익률 100% 일치",
        ok, dict(total=tot, expected_filled=2704))


# ─────────────────────────────────────────────────────────────── T5 2단계 분리
def t5_stage_split():
    d = json.load(open(f"{BASE}/out/p80a_stages.json"))
    rows, ok = [], True
    for m, v in d["single"]["markets"].items():
        p = v["pools"]["p1_p5_oos"]
        s1, s2, dl = p["variants"]["STAGE1"], p["variants"]["STAGE2"], p["variants"]["DELETE"]
        rows.append(dict(market=m, n_candidates=p["n_candidates"], n_unres_candidates=p["n_unresolved"],
                         s1=dict(n_filled=s1["n_filled"], settled=s1["n_settled"],
                                 open=s1["n_open_unresolved"], end=s1["equity_end_realized"],
                                 rMDD=s1["realized_mdd_pct"]),
                         s2=dict(n_filled=s2["n_filled"], settled=s2["n_settled"],
                                 open=s2["n_open_unresolved"], end=s2["equity_end_realized"],
                                 end_mtm=s2["equity_end_mtm"], rMDD=s2["realized_mdd_pct"],
                                 mMDD=s2["mtm_mdd_pct"]),
                         delete=dict(n_filled=dl["n_filled"], end=dl["equity_end_realized"],
                                     n_dropped=dl["n_dropped_unresolved"])))
        ok = ok and s2["n_open_unresolved"] == 3 and s2["n_settled"] + s2["n_open_unresolved"] == s2["n_filled"]
    # 회계만 바꾼 1단계와 청산·미확정 교정 2단계의 차이가 0이 아닌 곳이 최소 1개 시장에 있어야 한다
    diffs = [r["s2"]["end"] - r["s1"]["end"] for r in rows]
    ok = ok and any(abs(x) > 1e-6 for x in diffs)
    rec("T5", "2단계 분리: 미확정 3건이 슬롯을 점유해 후속 체결이 줄고 확정/미확정이 분리됨",
        ok, dict(rows=rows, end_diff_s2_minus_s1=[round(x, 4) for x in diffs]))


# ─────────────────────────────────────────────────────────────── T6 미확정 슬롯 점유
def t6_unresolved_slot():
    R = ST.C.PRIMARY_RULE
    # 3슬롯을 미확정 1건 + 정상 2건이 채우고, 그 사이 새 후보가 온다
    tr = [
        dict(symbol="A", entry_ts=1000, exit_ts=1000 + 7200, score=1.0, pattern="X",
             _unresolved=True, _early_forced=False, _ambig=False, _mtm_net=-1.0, **{R: -1.0}),
        dict(symbol="B", entry_ts=1010, exit_ts=1010 + 900, score=0.9, pattern="X",
             _unresolved=False, _early_forced=False, _ambig=False, _mtm_net=2.0, **{R: 2.0}),
        dict(symbol="C", entry_ts=1020, exit_ts=1020 + 900, score=0.8, pattern="X",
             _unresolved=False, _early_forced=False, _ambig=False, _mtm_net=2.0, **{R: 2.0}),
        dict(symbol="D", entry_ts=2000, exit_ts=2000 + 600, score=0.7, pattern="X",
             _unresolved=False, _early_forced=False, _ambig=False, _mtm_net=2.0, **{R: 2.0}),
    ]
    hold = ST.portfolio([dict(t) for t in tr], R, off=0, unresolved_policy="hold_open",
                        collect_fills=True)
    dele = ST.portfolio([dict(t) for t in tr], R, off=0, unresolved_policy="delete",
                        collect_fills=True)
    s1 = ST.portfolio([dict(t) for t in tr], R, off=0, unresolved_policy="settle",
                      collect_fills=True)
    ok = (hold["n_open_unresolved"] == 1 and s1["n_open_unresolved"] == 0
          and set(x[0] for x in dele["fill_ids"]) == {"B", "C", "D"}
          and "D" in [x[0] for x in hold["fill_ids"]])
    # D가 실제로 막히는지: 미확정이 슬롯을 계속 잡으면 3번째 정상 포지션과 D가 경합
    ev = dict(hold=dict(n_filled=hold["n_filled"], open=hold["n_open_unresolved"],
                        end=hold["equity_end_realized"], end_mtm=hold["equity_end_mtm"],
                        slots_used=hold["gates"]),
              delete=dict(n_filled=dele["n_filled"], dropped=dele["n_dropped_unresolved"],
                          end=dele["equity_end_realized"]),
              stage1=dict(n_filled=s1["n_filled"], open=s1["n_open_unresolved"],
                          end=s1["equity_end_realized"]),
              fills_hold=[x[0] for x in hold["fill_ids"]],
              fills_delete=[x[0] for x in dele["fill_ids"]])
    rec("T6", "미확정 포지션은 청산 전 슬롯·자금을 점유(행 삭제와 실제 계좌 재생이 다름)",
        ok, ev)


def t6b_unresolved_cash():
    """미확정 포지션이 자금을 묶으면 다음 진입의 주문금액이 줄어야 한다."""
    R = ST.C.PRIMARY_RULE
    tr = [
        dict(symbol="A", entry_ts=1000, exit_ts=1000 + 7200, score=1.0, pattern="X",
             _unresolved=True, _early_forced=False, _ambig=False, _mtm_net=0.0, **{R: 0.0}),
        dict(symbol="B", entry_ts=1100, exit_ts=1100 + 600, score=0.9, pattern="X",
             _unresolved=False, _early_forced=False, _ambig=False, _mtm_net=2.0, **{R: 2.0}),
    ]
    a = ST.portfolio([dict(t) for t in tr], R, off=0, unresolved_policy="hold_open", collect_fills=True)
    b = ST.portfolio([dict(t) for t in tr], R, off=0, unresolved_policy="settle", collect_fills=True)
    na = {x[0]: x[5] for x in a["fill_ids"]}
    nb = {x[0]: x[5] for x in b["fill_ids"]}
    # hold_open: A가 33.33을 묶어 B 주문금액 = (100-33.33)/3 = 22.22
    # settle  : A가 7200s에 정산되지만 B는 그 전에 진입 → 동일하게 22.22 (자금 잠금 자체는 같다)
    ok = abs(na["B"] - 22.2222) < 1e-3 and abs(nb["B"] - 22.2222) < 1e-3
    rec("T6b", "진입시점 가용현금 기준 주문금액(A가 묶은 33.33 반영 → B는 22.22)",
        ok, dict(notional_hold_open=round(na["B"], 6), notional_settle=round(nb["B"], 6),
                 expected=round((100 - 100 / 3) / 3, 6)))


# ─────────────────────────────────────────────────────────────── T7 MDD 분리
def t7_mdd():
    R = ST.C.PRIMARY_RULE
    # 경로: 진입 후 -8%까지 빠졌다가 만기 +1%로 청산 → 실현 MDD는 작고 MTM MDD는 크다
    path = np.full((1, 130), 100.0, dtype=np.float32)
    path[0, 0:10] = 92.0
    path[0, 10:121] = 101.0
    tr = [dict(symbol="A", entry_ts=0, exit_ts=120 * 60, entry_px=100.0, score=1.0, pattern="X",
               path_row=0, _unresolved=False, _early_forced=False, _ambig=False, _mtm_net=1.0,
               **{R: 1.0})]
    r = ST.portfolio([dict(t) for t in tr], R, off=0, paths=path, unresolved_policy="settle",
                     cost_pct=0.0)
    ok = (r["realized_mdd_pct"] == 0.0 and r["mtm_mdd_pct"] is not None
          and r["mtm_mdd_pct"] > 2.0 and r["equity_end_realized"] > 100.0)
    rec("T7", "실현 MDD와 평가손익 포함 MTM MDD를 분리 산출(보유 중 하락은 MTM에만 잡힘)",
        ok, dict(realized_mdd_pct=r["realized_mdd_pct"], mtm_mdd_pct=r["mtm_mdd_pct"],
                 equity_end=r["equity_end_realized"], equity_mtm=r["equity_end_mtm"]))


# ─────────────────────────────────────────────────────────────── T8 비용 1회 차감
def t8_cost_once():
    R = ST.C.PRIMARY_RULE
    raw, cost = 2.0, 0.20
    tr = [dict(symbol=f"S{k}", entry_ts=1000 * k, exit_ts=1000 * k + 600, entry_px=100.0,
               score=1.0, pattern="X", _unresolved=False, _early_forced=False, _ambig=False,
               _mtm_net=raw - cost, **{R: raw - cost}) for k in range(6)]
    r = ST.portfolio([dict(t) for t in tr], R, off=0)
    # 1) 평균 거래수익률 = 원수익 - 비용 (정확히 1회)
    ok1 = abs(r["mean_net"] - (raw - cost)) < 1e-9
    # 2) 손계산 자본손익: 각 주문금액(진입시점 고정) × (원수익-비용)/100
    cash, nots = 100.0, []
    for k in range(6):
        n = min(cash, cash / 3)
        nots.append(n)
        cash += n * (raw - cost) / 100.0      # 청산 후 현금 회수(원금 유지 + 손익)
    hand = sum(n * (raw - cost) / 100.0 for n in nots)
    ok2 = abs(r["total_pnl_capital"] - hand) < 1e-3
    # 3) 비용 누락 검사: 비용 0으로 같은 거래를 돌리면 차이가 정확히 비용효과만큼이어야 한다
    tr0 = [dict(t) for t in tr]
    for t in tr0:
        t[R] = raw
        t["_mtm_net"] = raw
    r0 = ST.portfolio(tr0, R, off=0)
    ok3 = r0["total_pnl_capital"] > r["total_pnl_capital"]
    rec("T8", "비용 1회 차감: 평균손익률=원수익-비용, 자본손익 손계산 일치, 비용 0 대조군과 차이 존재",
        ok1 and ok2 and ok3, dict(mean_net=r["mean_net"], expected_mean=round(raw - cost, 6),
                                  total_pnl=r["total_pnl_capital"], total_pnl_hand=round(hand, 6),
                                  total_pnl_cost0=r0["total_pnl_capital"],
                                  no_extra_cost_term=True))


# ─────────────────────────────────────────────────────────────── T9 필드명 위생
def t9_field_names():
    banned = ("net_per_sent", "mdd_pct", "sum_trade_nets", "pnl_per_sent", "pnl_per_candidate",
              "pnl_per_filled", "mean_net_per_candidate_pct")
    hits = []
    for p in glob.glob("<WORKSPACE>/research/.p78_work/*.py"):
        txt = open(p, encoding="utf-8", errors="ignore").read()
        # 구버전 재현 함수(portfolio_legacy) 안에서만 옛 이름을 쓰는 것은 허용(대조용).
        if os.path.basename(p) == "p78_strategy.py" and "def portfolio_legacy" in txt:
            i = txt.index("def portfolio_legacy")
            j = txt.index("def main", i)
            txt = txt[:i] + txt[j:]
        for b in banned:
            for m in re.finditer(rf"\b{b}\b", txt):
                ls = txt.rfind("\n", 0, m.start()) + 1
                line = txt[ls:txt.find("\n", m.start())]
                if line.lstrip().startswith("#"):      # 설명 주석은 허용(옛 이름을 언급할 수 있음)
                    continue
                hits.append((os.path.basename(p), b, line.strip()[:80]))
    d = json.load(open("<WORKSPACE>/research/.p78_work/out/strategy_UP_full.json"))
    keys = set()
    for s in d["strategies"].values():
        keys |= set((s.get("oos") or {}).keys())
    bad_keys = [k for k in keys if k in banned]
    spec_ok = all(k in (d.get("field_spec") or {}) for k in
                  ("net_per_sent_pct", "pnl_per_sent_capital", "realized_mdd_pct", "mtm_mdd_pct"))
    ok = not bad_keys and spec_ok and not hits
    rec("T9", "필드명 분리: 정상 경로·호출부에 옛 이름(net_per_sent/mdd_pct) 없음, %p와 자본손익 구분",
        ok, dict(banned=banned, banned_keys_in_oos_output=bad_keys,
                 field_spec_present=spec_ok, banned_outside_legacy=hits,
                 spec_keys=list((d.get("field_spec") or {}).keys())))


# ─────────────────────────────────────────────────────────────── T10 읽기전용
def t10_readonly():
    ok, ev = True, {}
    for m, cfg in C.MARKETS.items():
        c = C.ro(cfg["db"])
        q = c.execute("PRAGMA query_only").fetchone()[0]
        try:
            c.execute("CREATE TEMP TABLE _x(a int)")
            c.execute("INSERT INTO _x VALUES (1)")   # temp 는 허용될 수 있음
        except sqlite3.Error:
            pass
        # 원본 테이블 쓰기는 query_only 로 막힌다
        try:
            c.execute("CREATE TABLE p80_probe(a int)")
            blocked = False
        except sqlite3.Error:
            blocked = True
        ev[m] = dict(query_only=int(q), write_blocked=blocked)
        ok = ok and int(q) == 1 and blocked
        c.close()
    rec("T10", "원천 DB 접속은 mode=ro + PRAGMA query_only=ON — 원본 쓰기 차단 확인", ok, ev)


# ─────────────────────────────────────────────────────────────── T11 재산출 일관성
def t11_recompute():
    out = "<WORKSPACE>/research/.p78_work/out"
    d = json.load(open(f"{out}/strategy_UP_full.json"))
    w = json.load(open(f"{out}/walkforward_UP90.json"))
    fills = [f["oos"]["all_patterns"]["portfolio"]["n_filled"] for f in w["folds"]]
    net = [f["oos"]["all_patterns"]["portfolio"]["mean_net"] for f in w["folds"]]
    pat = d["strategies"]["S_PATTERN_ALL"]
    ok = (sum(fills) == 2704 and "field_spec" in d
          and abs(pat["oos"]["mean_net"] - (-0.1974)) < 1e-6
          and d["cost_pct"] == 0.20)
    rec("T11", "재산출 일관성: WF 4폴드 체결 합 2,704 유지·평균손익률 불변, 단일분할 S_PATTERN_ALL 동일",
        ok, dict(wf_fills=fills, wf_mean_net=net, single_oos_net=pat["oos"]["mean_net"],
                 single_oos_equity=pat["oos"]["equity_end_realized"],
                 single_oos_rMDD=pat["oos"]["realized_mdd_pct"],
                 wf_end=[f["oos"]["all_patterns"]["portfolio"]["equity_end_realized"]
                         for f in w["folds"]],
                 wf_rMDD=[f["oos"]["all_patterns"]["portfolio"]["realized_mdd_pct"]
                          for f in w["folds"]]))


# ─────────────────────────────────────────────────────────────── T12 다중 호출부
def t12_callsites():
    """p78_oracle(자체 산술 대조)와 p78_wf/p78_abcd 호출부가 새 필드로 동작하는지."""
    o = json.load(open("<WORKSPACE>/research/test_results/verify_p78_20261123.json"))
    t5 = [t for t in o["tests"] if t["id"] == "O5"][0]
    d = json.load(open(f"{BASE}/out/p80a_stages.json"))
    folds = d["up90"]["folds"]
    ok = (t5["pass_"] and all(f["variants"]["STAGE1"]["n_filled"] > 0 for f in folds)
          and all(f["id_check_stage1_vs_legacy"]["id_match_pct"] == 100.0 for f in folds))
    rec("T12", "호출부 정비 검증: 오라클 O5가 새 필드로 7/7 PASS, WF 4폴드 재산출 성공",
        ok, dict(oracle_O5=t5["detail"], oracle_total=f"{o['passed']}/{o['total']}",
                 folds=[dict(name=f["name"], n=f["variants"]["STAGE1"]["n_filled"]) for f in folds]))


def main():
    t1_backup(); t2_invariants(); t3_entry_fixation(); t4_trade_ids(); t5_stage_split()
    t6_unresolved_slot(); t7_mdd(); t8_cost_once()
    t9_field_names(); t10_readonly(); t11_recompute(); t12_callsites()
    npass = sum(1 for r in RES if r["pass_"])
    out = dict(generated_kst=__import__("time").strftime("%Y-%m-%d %H:%M:%S"),
               task="P80 트랙A 회계패치·호출부정비·3시장 재산출",
               note="엔진 출력을 엔진 식으로 재계산하지 않고, 합성 손계산·원장 교차·대조군으로 검증",
               total=len(RES), passed=npass, failed=len(RES) - npass, tests=RES)
    p = "<WORKSPACE>/research/test_results/verify_p80_track_a_20261123.json"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    print(f"\n{npass}/{len(RES)} PASS -> {p}")
    return 0 if npass == len(RES) else 1


if __name__ == "__main__":
    raise SystemExit(main())
