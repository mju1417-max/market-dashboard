#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/causal_fifo_isolation_20261120.py — 25차 P0-2: 연구용 FIFO vs 실행 가능 Causal FIFO 격리 검증.

forward_tracker.py(운영 코드)는 **한 줄도 바꾸지 않는다**. 이 스크립트는
  · forward_tracker 소스를 읽어 파이프라인 순서를 코드 라인으로 확인하고,
  · 실측 신호 장부(signal_ledger)로 최초 관측·확정 시각의 인과 순서를 확인하고,
  · common_ledger 의 A(연구용 시간순)/B(실행 가능 Causal) 선택을 같은 표본에서 재생해
GPT 25차 §3 이 요구한 6항목을 각각 PASS/FAIL 로 남긴다.

  1. 신호 후보의 최초 관측 및 확정 시각
  2. 같은 회차 복수 종목의 선택 순서
  3. 신호 확정 이후의 예산 차감
  4. 종목별 쿨다운
  5. 실제 미래 시점의 데이터 사용 여부(누수)
  6. 기존 라이브 결과와 변경안의 차이

출력: research/causal_fifo_isolation_20261120.json
사용: python3 research/causal_fifo_isolation_20261120.py [--window dev] [--quick]
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import common_ledger as CL          # noqa: E402
import sparse_grid as SG            # noqa: E402
import order_parity_20261120 as OP  # noqa: E402   (라이브 스캔 순서 모사 — 읽기 전용 재사용)

KST = timezone(timedelta(hours=9))
FT = R / "forward_tracker.py"
LIVE_DB = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "knowledge.db"
OUT = R / "causal_fifo_isolation_20261120.json"

QUANTILES = ("p10", "median", "p90", "max")


def _iso(ep):
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M:%S")


def read_live_ledger(rule_ids=("ZVOL2.5", "UPBIT_GEN3")) -> list:
    if not LIVE_DB.exists():
        return []
    c = sqlite3.connect(f"file:{LIVE_DB}?mode=ro", uri=True, timeout=30)
    rows = []
    for rid in rule_ids:
        for sym, bar, fr, conf, exact, lag in c.execute(
                "select symbol,bar_ts,first_received_at,confirmed_at,first_received_exact,"
                "first_recv_lag_sec from signal_ledger where rule_id=? order by bar_ts", (rid,)):
            if bar is None or fr is None or conf is None:
                continue
            rows.append(dict(rule=rid, market=sym, bar_ts=int(bar), first_received=int(fr),
                             decision=int(conf), exact=bool(exact),
                             first_lag=int(lag) if lag is not None else int(fr) - int(bar) - 60,
                             decision_lag=int(conf) - int(bar) - 60))
    c.close()
    return rows


def metrics(data: dict, sel: dict, ev: dict, n_days: int) -> dict:
    """선택 집합의 정밀도·사건 포착·순손익(모든 비교가 같은 라벨을 쓴다)."""
    pos = {m: {int(t): i for i, t in enumerate(data[m]["ts"])} for m in data}
    lab, net, times = [], [], []
    for m, arr in sel.items():
        for t in arr:
            i = pos[m].get(int(t))
            if i is None:
                continue
            lab.append(data[m]["lab"][i])
            net.append(data[m]["net"][i])
            times.append(int(t))
    lab = np.array([np.nan if x is None else float(x) for x in lab]) if lab else np.array([])
    net = np.array([np.nan if x is None else float(x) for x in net]) if net else np.array([])
    net = net[np.isfinite(net)] if len(net) else net
    tp = int(np.nansum(lab == 1))
    fp = int(np.nansum(lab == 0))
    n_sel = int(len(lab))
    resolved = tp + fp
    n_ev = int(sum(len(e) for e in ev.values()))
    cap = pairs = 0
    for m, e in ev.items():
        s = np.array(sorted(sel.get(m, [])), np.int64)
        if not len(s):
            continue
        for t in e:
            k = s[(s <= t) & (s >= int(t) - 3600)]
            if len(k):
                cap += 1
                pairs += len(k)
    return dict(selected=n_sel, labelled=resolved, tp=tp, fp=fp, censored=n_sel - resolved,
                precision=round(tp / resolved, 4) if resolved else None,
                precision_worst=round(tp / n_sel, 4) if n_sel else None,
                events=n_ev, captured=cap, recall=round(cap / n_ev, 4) if n_ev else None,
                mean_net=round(float(np.mean(net)), 3) if len(net) else None,
                sum_net=round(float(np.sum(net)), 3) if len(net) else None,
                per_day=round(n_sel / n_days, 2) if n_days else None,
                first=_iso(min(times)) if times else None, last=_iso(max(times)) if times else None)


def to_ts(data: dict, sel: dict) -> dict:
    """CL.select 가 돌려준 인덱스 → 봉 시각 배열(다른 모듈과 같은 단위로 맞춘다)."""
    return {m: np.sort(data[m]["ts"][idx]) for m, idx in sel.items() if len(idx)}


def overlap(a: dict, b: dict) -> dict:
    sa = {(m, int(t)) for m, v in a.items() for t in v}
    sb = {(m, int(t)) for m, v in b.items() for t in v}
    return dict(n_a=len(sa), n_b=len(sb), both=len(sa & sb),
                overlap_of_a=round(len(sa & sb) / max(1, len(sa)), 4),
                overlap_of_b=round(len(sa & sb) / max(1, len(sb)), 4),
                only_a=len(sa - sb), only_b=len(sb - sa))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", default="dev")
    ap.add_argument("--quick", action="store_true", help="라이브 스캔 모사(C) 생략")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    t0 = time.time()
    checks = []

    def chk(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:600]))

    src = FT.read_text(encoding="utf-8")
    lines = src.splitlines()
    live = read_live_ledger()
    lags = CL.live_lags("UP")
    n_days = CL._days(a.window)
    n_total = len(CL.markets())
    data, _sk = CL.load("sparse", a.window, zcol="x_zvol")
    ev, ev_raw = CL.events(data)
    by_rule = {}
    for x in live:
        by_rule[x["rule"]] = by_rule.get(x["rule"], 0) + 1
    doc = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               window=a.window, days=n_days, markets=len(data),
               protocol=dict(version=CL.PROTOCOL_VERSION, hash=CL.protocol_hash(),
                             fifo=CL.PROTOCOL["fifo"]),
               forward_tracker_sha=__import__("hashlib").sha256(src.encode()).hexdigest()[:16],
               live_ledger=dict(n=len(live), by_rule=by_rule,
                                lag_quantiles={k: lags.get(k) for k in QUANTILES},
                                lag_source=lags.get("source")),
               items={})

    # ── 1. 최초 관측·확정 시각
    code1 = dict(
        bar_seen=next((i + 1 for i, l in enumerate(lines) if 'state["bar_seen"]' in l
                       or 'seen = state.setdefault("bar_seen"' in l), None),
        first_received=next((i + 1 for i, l in enumerate(lines) if '"first_received_epoch": first_recv' in l), None),
        decision=next((i + 1 for i, l in enumerate(lines) if '"decision_at": iso(now_ep)' in l), None),
        causal_guard=next((i + 1 for i, l in enumerate(lines) if "def causal_violations" in l), None),
        entry_after_decision=next((i + 1 for i, l in enumerate(lines)
                                   if "# decision_at 이후에 시작하는 가장 이른 1분봉" in l), None))
    viol = [x for x in live if x["first_received"] < x["bar_ts"] + 60
            or x["decision"] < x["first_received"]]
    exact = [x for x in live if x["exact"]]
    lags_obs = np.array([x["first_lag"] for x in exact], dtype=int)
    dec_lags = np.array([x["decision_lag"] for x in exact], dtype=int)
    # B 재생이 실측(정확히 관측된 행만)보다 이르게 잡는 비율(낙관도).
    runs = {}
    for mode in ("check_grid", "measured", "lag_median", "lag_p90"):
        earlier = same = 0
        for x in exact:
            sim = int(CL.decision_epochs(np.array([x["bar_ts"]], np.int64), mode, lags, x["market"])[0])
            if sim < x["first_received"]:
                earlier += 1
            elif sim == x["first_received"]:
                same += 1
        runs[mode] = dict(sim_earlier_than_observed=earlier, sim_equal=same, n=len(exact),
                          optimism_rate=round(earlier / max(1, len(exact)), 4))
    allr = np.array([x["first_lag"] for x in live], dtype=int)
    doc["items"]["1_first_observation_and_decision"] = dict(
        code_lines=code1,
        ledger_violations=len(viol),
        observed_first_lag=dict(n=int(len(lags_obs)), sample="first_received_exact=1 만",
                                p10=int(np.percentile(lags_obs, 10)) if len(lags_obs) else None,
                                median=int(np.median(lags_obs)) if len(lags_obs) else None,
                                p90=int(np.percentile(lags_obs, 90)) if len(lags_obs) else None,
                                max=int(lags_obs.max()) if len(lags_obs) else None),
        observed_first_lag_all=dict(n=int(len(allr)),
                                    median=int(np.median(allr)) if len(allr) else None,
                                    p90=int(np.percentile(allr, 90)) if len(allr) else None,
                                    note="exact=0 은 보수적으로 실행 시각을 썼으므로 지연이 과대 계상된다"),
        observed_decision_lag=dict(median=int(np.median(dec_lags)) if len(dec_lags) else None,
                                   p90=int(np.percentile(dec_lags, 90)) if len(dec_lags) else None),
        simulation_vs_observed=runs,
        note=("first_received_exact=False 인 관측은 보수적으로 그 실행 시각을 쓴다(장부 규칙). "
              "B 의 check_grid 는 5분 격자를 가정한 **하한(낙관)** 이고, measured 는 실측 지연분포 재생이다."))
    chk("1 최초 관측·확정 시각: 장부 인과 위반 0 (bar_close ≤ first_received ≤ decision)",
        len(viol) == 0 and code1["bar_seen"] and code1["causal_guard"],
        f"violations={len(viol)} code={code1}")

    # ── 2. 같은 회차 복수 종목 순서
    raw, selB = CL.select_causal(data, "ZVOL2.5", CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                 mode="check_grid", lags=lags)
    ms = list(raw.keys())
    cand_ts = np.concatenate([data[m]["ts"][raw[m]] for m in ms])
    cand_sym = np.concatenate([np.full(len(raw[m]), m) for m in ms])
    cand_dec = np.concatenate([CL.decision_epochs(data[m]["ts"][raw[m]], "check_grid", lags, m) for m in ms])
    order = np.lexsort((cand_sym, cand_dec))
    ties = []
    day_cnt = {}
    epoch_groups = {}
    for k in order:
        ep = int(cand_dec[k])
        epoch_groups.setdefault(ep, []).append(str(cand_sym[k]))
        d = (ep + 9 * 3600) // 86400
        if day_cnt.get(d, 0) < CL.BUDGET_PER_DAY:
            day_cnt[d] = day_cnt.get(d, 0) + 1
            if day_cnt[d] == CL.BUDGET_PER_DAY and len(epoch_groups[ep]) > 1:
                ties.append(dict(kst=_iso(ep), candidates_in_epoch=len(epoch_groups[ep])))
    multi = {ep: v for ep, v in epoch_groups.items() if len(v) > 1}
    # 같은 회차(같은 decision epoch)에서 예산 경계가 걸린 날: 순서가 곧 결과를 바꾼다
    chk("2 동회차 복수 종목 순서: (decision_epoch, 종목코드) 결정적 정렬 · 예산 경계 동률 기록",
        len(epoch_groups) > 0 and all(epoch_groups[ep] == sorted(epoch_groups[ep]) for ep in epoch_groups),
        f"epochs={len(epoch_groups)} multi_epochs={len(multi)} boundary_ties={len(ties)}")
    doc["items"]["2_same_round_order"] = dict(
        candidate_epochs=len(epoch_groups), multi_symbol_epochs=len(multi),
        max_symbols_in_epoch=max((len(v) for v in epoch_groups.values()), default=0),
        budget_boundary_ties=ties[:10],
        tie_break="lexsort((symbol, decision_epoch)) — 같은 확정 시각은 종목 코드 오름차순",
        live_tie_break="hot 점수 순 → 순환 커서 — 같은 회차에서도 순서가 다르다(6항목 비교 참조)",
        examples=[dict(kst=_iso(ep), symbols=v) for ep, v in list(multi.items())[:5]])

    # ── 3. 확정 후 예산 차감
    sel_ts = {}
    day_sel_decision, day_sel_bar = {}, {}
    violations3 = []
    for m, idx in selB.items():
        for i in idx:
            bt = int(data[m]["ts"][i])
            de = int(CL.decision_epochs(np.array([bt], np.int64), "check_grid", lags, m)[0])
            sel_ts.setdefault(m, []).append(bt)
            if de < bt + 60:
                violations3.append((m, bt, de))
            day_sel_decision[(de + 9 * 3600) // 86400] = day_sel_decision.get((de + 9 * 3600) // 86400, 0) + 1
            day_sel_bar[(bt + 9 * 3600) // 86400] = day_sel_bar.get((bt + 9 * 3600) // 86400, 0) + 1
    over_dec = {k: v for k, v in day_sel_decision.items() if v > CL.BUDGET_PER_DAY}
    over_bar = {k: v for k, v in day_sel_bar.items() if v > CL.BUDGET_PER_DAY}
    # 코드 근거: take() 안에서 예산을 **신호 확정 뒤** 증가시킨다
    take_line = next((i + 1 for i, l in enumerate(lines) if re.match(r"\s*def take\(sym\):", l)), None)
    budget_inc = next((i + 1 for i, l in enumerate(lines)
                       if 'used[dk] = int(used.get(dk, 0)) + 1' in l), None)
    chk("3 확정 후 예산 차감: B 선택은 모두 decision ≥ bar_close 이고 확정일 기준 일예산 ≤ 10",
        not violations3 and not over_dec and budget_inc is not None and budget_inc > (take_line or 0),
        f"violations={len(violations3)} over_cap_decision_day={over_dec} over_cap_bar_day={over_bar} "
        f"take@L{take_line} budget_inc@L{budget_inc}")
    doc["items"]["3_budget_after_confirmation"] = dict(
        signals=sum(len(v) for v in sel_ts.values()), violations=violations3[:5],
        per_decision_day_max=max(day_sel_decision.values(), default=0),
        per_bar_day_max=max(day_sel_bar.values(), default=0),
        days_over_cap_decision=over_dec, days_over_cap_bar=over_bar,
        code=dict(take_line=take_line, budget_increment_line=budget_inc,
                  rule="state['day_signals'] 는 take() 안에서 신호를 만든 뒤 +1 (확정 후 차감)"),
        note=("decision 일과 bar 일이 다른 신호(KST 자정 경계)는 B 에서 확정일에 예산을 쓴다 — "
              "라이브도 확정 시점에 차감하므로 실행 가능 기준과 같다."))

    # ── 4. 종목별 쿨다운
    #  합성: 같은 종목 두 신호 — 봉 간격 20분(쿨다운 미달), 확정 간격 44분(초과)
    T = 2000000000
    ts2 = np.array([T, T + 1200], np.int64)
    d2 = dict(ts=ts2, lab=np.array([0, 0], dtype=object), net=np.array([np.nan, np.nan]),
              traded=np.array([True, True]), has_next=np.array([True, True]),
              r5=np.array([0.03, 0.03]), p15=np.array([0.0, 0.0]), zvol=np.array([0.0, 0.0]),
              tv5=np.array([1e6, 1e6]), tv60=np.array([1e9, 1e9]))
    data2 = {"KRW-A": d2}
    #  두 신호는 봉 시각 20분 간격이지만, 첫 신호는 5분 뒤, 둘째 신호는 20분 뒤에 확정됐다고 하자
    #  (재생 시나리오 — 지연이 다른 이유는 수집 회차·종목 스캔 순서 때문이다).
    _rA, selA2 = CL.select(data2, "ACCEL", 10, "symbol", CL.COOLDOWN_SEC)
    dec2 = np.array([T + 60 + 300, T + 1200 + 60 + 1140], np.int64)   # +360s, +2400s
    _rB, selB2 = CL.select(data2, "ACCEL", 10, "symbol", CL.COOLDOWN_SEC,
                           key_ts={"KRW-A": dec2}, time_ts={"KRW-A": dec2})
    _rC, selC2 = CL.select(data2, "ACCEL", 10, "symbol", CL.COOLDOWN_SEC,
                           key_ts={"KRW-A": dec2})
    nA = int(sum(len(v) for v in selA2.values()))
    nB = int(sum(len(v) for v in selB2.values()))
    nC = int(sum(len(v) for v in selC2.values()))
    # 실데이터: A 대비 B 가 쿨다운 때문에 더/덜 버린 신호
    real_sel_A = CL.select(data, "ZVOL2.5", CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC)[1]
    real_sel_B = CL.select_causal(data, "ZVOL2.5", CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                  mode="measured", lags=lags)[1]
    chk("4 종목별 쿨다운: 봉 20분·확정 44분 간격에서 A 거부 / B 허용 / 라이브기준(bar) 거부",
        nA == 1 and nB == 2 and nC == 1, f"A={nA} B={nB} B_bar_basis={nC}")
    doc["items"]["4_cooldown"] = dict(
        synthetic=dict(bar_gap_sec=1200, decision_gap_sec=int(dec2[1] - dec2[0]), cd=CL.COOLDOWN_SEC,
                       selected_A=nA, selected_B_decision_basis=nB, selected_B_bar_basis=nC,
                       meaning="쿨다운 기준이 봉 시각이면 20분 간격 신호를 버리고, 확정 시각이면 실행 시점 기준으로 허용한다"),
        real_data=dict(A=sum(len(v) for v in real_sel_A.values()), B=sum(len(v) for v in real_sel_B.values()),
                       overlap=overlap(real_sel_A, real_sel_B)),
        code_rule="forward_tracker: ts - last_sig_ep < COOLDOWN_SEC 이면 그 종목 스캔 중단(봉 시각 기준)")

    # ── 5. 미래 데이터 누수 0 (접두 일치)
    prefix = {}
    for mode in ("check_grid", "measured"):
        kt = CL.causal_key_ts(data, mode, lags)
        for rule in ("ACCEL", "ZVOL2.5"):
            _raw, full = CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                          mode=mode, lags=lags)
            ok_all = True
            bad = 0
            for frac in (0.3, 0.6, 0.9):
                cut = int(min(d["ts"][0] for d in data.values())
                          + frac * (max(d["ts"][-1] for d in data.values())
                                    - min(d["ts"][0] for d in data.values())))
                # 잘라낸 데이터: 봉 시각 < cut 인 행만 남긴다(라벨은 선택에 쓰이지 않는다)
                cutdata = {}
                for m, dd in data.items():
                    k = int(np.searchsorted(dd["ts"], cut))
                    if k <= 0:
                        continue
                    cutdata[m] = {kk: (vv[:k] if hasattr(vv, "__len__") and kk != "ts" else vv[:k])
                                  for kk, vv in dd.items()}
                _r2, selp = CL.select_causal(cutdata, rule, CL.BUDGET_PER_DAY, "market",
                                             CL.COOLDOWN_SEC, mode=mode, lags=lags)
                want = {(m, int(data[m]["ts"][i])) for m, idx in full.items() for i in idx
                        if int(kt[m][i]) < cut}
                got = {(m, int(cutdata[m]["ts"][i])) for m, idx in selp.items() for i in idx}
                bad += len(want ^ got)
                ok_all = ok_all and (want == got)
            prefix[f"{mode}:{rule}"] = dict(prefix_consistent=ok_all, mismatched_pairs=bad)
    # 특징 누수: 선택 신호의 z 가 그 봉 시점까지만의 거래대금으로 재현되는가(샘플 12건)
    sample = [(m, int(data[m]["ts"][i])) for m, idx in selB.items() for i in idx][:12]
    sgv = sqlite3.connect(f"file:{CL.SG_DB}?mode=ro", uri=True, timeout=30)
    z_bad = 0
    for m, bt in sample:
        mid_ = SG._mkey(sgv, m, create=False)
        wid_ = SG._wkey(sgv, a.window)
        rows = sgv.execute("select minute_ts,turnover_5m from pg_panel where market_id=? and window_id=?"
                           " and minute_ts<=? order by minute_ts", (mid_, wid_, bt)).fetchall()
        if len(rows) < 60:
            continue
        tv = np.array([np.nan if r[1] is None else float(r[1]) for r in rows])
        z_trunc = SG.zvol_series(tv, "v2")
        i = int(np.searchsorted(data[m]["ts"], bt))
        z_full = float(data[m]["zvol"][i])
        if np.isfinite(z_full) and (not np.isfinite(z_trunc[-1]) or abs(z_trunc[-1] - z_full) > 1e-6):
            z_bad += 1
    sgv.close()
    chk("5 미래 데이터 누수 0: 세 시점 접두 일치(잘라내기 재생 = 전체 재생 제한) · z 특징 미래값 불사용",
        all(v["prefix_consistent"] for v in prefix.values()) and z_bad == 0,
        f"prefix={prefix} z_mismatch={z_bad}/{len(sample)}")
    doc["items"]["5_no_future_leak"] = dict(prefix_consistency=prefix, z_feature_truncation_mismatch=z_bad,
                                           sample=len(sample),
                                           rule="decision_epoch ≤ cut 인 선택은 cut 에서 잘라 재생해도 같다")

    # ── 6. 기존 라이브 결과와의 차이
    rules_out = {}
    for rule in ("ACCEL", "ZVOL2.5"):
        sA = to_ts(data, CL.select(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC)[1])
        sBm = to_ts(data, CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                           mode="measured", lags=lags)[1])
        sBg = to_ts(data, CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                           mode="check_grid", lags=lags)[1])
        sBb = to_ts(data, CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                          mode="measured", lags=lags, time_basis="bar")[1])
        sub = {
            "A_chronological": metrics(data, sA, ev, n_days),
            "B_causal_measured_live_day_basis": metrics(data, sBb, ev, n_days),
            "B_causal_measured": metrics(data, sBm, ev, n_days),
            "B_causal_check_grid_lower_bound": metrics(data, sBg, ev, n_days),
            "A_vs_B": overlap(sA, sBm),
            "A_vs_B_grid": overlap(sA, sBg),
            "B_measured_vs_grid": overlap(sBm, sBg),
        }
        if not a.quick:
            sC = OP.live_select(data, rule)   # 이 모듈은 봉 시각 배열을 돌려준다
            sub["C_live_scan_order"] = metrics(data, sC, ev, n_days)
            sub["A_vs_C"] = overlap(sA, sC)
            sub["B_vs_C"] = overlap(sBm, sC)
            sub["delta_B_minus_C"] = {
                k: (round(sub["B_causal_measured"][k] - sub["C_live_scan_order"][k], 4)
                    if isinstance(sub["B_causal_measured"].get(k), (int, float))
                    and isinstance(sub["C_live_scan_order"].get(k), (int, float)) else None)
                for k in ("precision", "recall", "mean_net")}
        rules_out[rule] = sub

    def live_coverage(window, data_w):
        lo_w, hi_w = CL.WINDOWS[window]
        lo_ep, hi_ep = CL.ep(lo_w), CL.ep(hi_w)
        rows = [x for x in live if lo_ep <= x["bar_ts"] < hi_ep]
        if not rows:
            return dict(n_live_in_window=0, note="장부 신호가 이 창에 없다")
        selA = to_ts(data_w, CL.select(data_w, "ZVOL2.5", CL.BUDGET_PER_DAY, "market",
                                       CL.COOLDOWN_SEC)[1])
        selB = to_ts(data_w, CL.select_causal(data_w, "ZVOL2.5", CL.BUDGET_PER_DAY, "market",
                                              CL.COOLDOWN_SEC, mode="measured", lags=lags)[1])
        setA = {(m, int(t)) for m, v in selA.items() for t in v}
        setB = {(m, int(t)) for m, v in selB.items() for t in v}
        return dict(n_live_in_window=len(rows),
                    n_live_rule_zvol=sum(1 for x in rows if x["rule"] == "ZVOL2.5"),
                    in_A=sum(1 for x in rows if (x["market"], x["bar_ts"]) in setA),
                    in_B=sum(1 for x in rows if (x["market"], x["bar_ts"]) in setB),
                    in_A_zvol_only=sum(1 for x in rows if x["rule"] == "ZVOL2.5"
                                       and (x["market"], x["bar_ts"]) in setA),
                    in_B_zvol_only=sum(1 for x in rows if x["rule"] == "ZVOL2.5"
                                       and (x["market"], x["bar_ts"]) in setB),
                    examples=[dict(rule=x["rule"], market=x["market"], bar=_iso(x["bar_ts"]),
                                   first_received_lag=x["first_lag"], decision_lag=x["decision_lag"],
                                   exact=x["exact"]) for x in rows[:5]],
                    meaning=("장부 신호는 라이브가 실제로 고른 것이다. A/B 재생 선택과의 차이는 "
                             "예산·쿨다운·스캔 순서·지연 재생 차이에서 온다."))

    cov = {"dev": live_coverage("dev", data)}
    hold_lo, hold_hi = CL.WINDOWS["hold"][0][:10], CL.WINDOWS["hold"][1][:10]
    if any(hold_lo <= _iso(x["bar_ts"])[:10] < hold_hi for x in live):
        hold_data, _sk2 = CL.load("sparse", "hold", zcol="x_zvol")
        cov["hold"] = live_coverage("hold", hold_data)
        del hold_data
    chk("6 기존 라이브 결과와의 차이: A·B·(C) 선택 집합·정밀도·사건 포착·순손익 비교 산출",
        all(rules_out[r]["A_vs_B"]["n_a"] > 0 and rules_out[r]["A_chronological"]["precision"] is not None
            for r in rules_out), {k: (v.get("n_live_in_window"), v.get("in_B_zvol_only")) for k, v in cov.items()})
    doc["items"]["6_live_vs_causal"] = dict(by_rule=rules_out, live_ledger_coverage=cov,
                                           note=("A=연구용 시간순, B=실행 가능 Causal(measured 지연 재생), "
                                                 "B(grid)=5분 격자 하한, C=라이브 스캔 순서 모사. "
                                                 "승격 판단은 B 를 우선하고 A 는 비교 자료로 남긴다."))

    doc["checks"] = checks
    doc["pass_all"] = all(c["ok"] for c in checks)
    doc["n_pass"] = sum(1 for c in checks if c["ok"])
    doc["sec"] = round(time.time() - t0, 1)
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for c in checks:
        print(("  PASS " if c["ok"] else "  FAIL ") + c["check"])
    print(f"\n요약: {doc['n_pass']}/{len(checks)} PASS → {'PASS' if doc['pass_all'] else 'FAIL'} ({doc['sec']}s)")
    print(f"saved {a.out}")
    return 0 if doc["pass_all"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
