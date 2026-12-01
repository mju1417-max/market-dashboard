#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/order_parity_20261120.py — 24차 P0-3: 연구 FIFO vs 라이브 선택 순서 실측 비교.

무엇을 비교하나
  A. 봉 시각 FIFO            research·common_ledger·sparse_grid 기본 (bar ts 오름차순)
  B. decision_at FIFO        실제 확정 시각(= 봉 마감 후 처음 돈 5분 체크) 순서로 같은 예산 적용
  C. 라이브 스캔 순서        forward_tracker._scan_symbol 그대로:
                             5분마다 → hot(15분 변동률·거래대금 상위 130) → 나머지 순환,
                             종목 안에서는 **최신 봉부터**, 예산·쿨다운은 발견 즉시 차감,
                             한 회차 최대 6건(MAX_NEW_SIGNALS_PER_RUN)

같은 규칙·같은 라벨·같은 @market 10/day 예산에서 세 선택의 **집합 차이**와
정밀도·사건 포착·순손익이 얼마나 달라지는지 잰다.
출력: research/order_parity_20261120.json
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import common_ledger as CL          # noqa: E402

OUT = R / "order_parity_20261120.json"
CHECK_SEC = 300          # 라이브 체크 주기 5분
SIGNAL_WINDOW = 900      # _scan_symbol 이 보는 창(최근 15분)
RUN_CAP = 6              # MAX_NEW_SIGNALS_PER_RUN
HOT_N = 130              # HOT_LIMIT


def decision_ts(ts: np.ndarray) -> np.ndarray:
    """봉 마감(ts+60) 뒤 처음 도는 5분 체크 시각 — forward_tracker 의 decision_at 근사."""
    return (((ts + 60 + CHECK_SEC - 1) // CHECK_SEC) * CHECK_SEC).astype(np.int64)


def _rule_mask(d: dict, rule: str) -> np.ndarray:
    r5, p15 = d["r5"], d["p15"]
    with np.errstate(invalid="ignore"):
        if rule == "ACCEL":
            return (r5 >= 0.02) & (r5 >= 2.0 * p15)
        return (d["zvol"] >= 2.5) & (r5 >= 0.01)


def fifo_select(data: dict, rule: str, key: str = "bar"):
    raw, sel = CL.select(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                        key_ts=({m: decision_ts(d["ts"]) for m, d in data.items()}
                                if key == "decision" else None))
    out = {}
    for m, idx in sel.items():
        out[m] = np.sort(data[m]["ts"][idx])
    return out


def live_select(data: dict, rule: str, per_day: int = CL.BUDGET_PER_DAY,
                cd: int = CL.COOLDOWN_SEC, hot_n: int = HOT_N, run_cap: int = RUN_CAP) -> dict:
    """forward_tracker 의 스캔 순서를 그대로 옮긴 시뮬레이터.

    · 5분 체크마다 직전 15분 창을 본다.
    · 종목 순서: 핫(15분 |수익률|·15분 거래대금) → 나머지 순환(종목 코드 순, 체크마다 시작점 회전).
    · 종목 안: **최신 봉 → 과거** 로 훑고 첫 매치에서 멈춤(그 종목의 가장 새 신호 하나만).
    · 종목 쿨다운(1800초)·전략 일예산(10건)은 발견 즉시 차감, 소진되면 그날 다른 종목도 break.
    """
    mk = sorted(data.keys())
    ts = {m: data[m]["ts"] for m in mk}
    fired = {m: _rule_mask(data[m], rule) for m in mk}
    tv5 = {m: data[m]["tv5"] for m in mk}
    all_ts = np.concatenate([ts[m] for m in mk]) if mk else np.array([], np.int64)
    if not len(all_ts):
        return {}
    t0 = int(all_ts.min()) // CHECK_SEC * CHECK_SEC + CHECK_SEC
    t1 = int(all_ts.max()) + 60
    last_sig = {}
    day_cnt = {}
    picks = {}
    cursor = 0
    t = t0
    while t <= t1:
        lo = t - SIGNAL_WINDOW
        # 15분 창 안의 후보 종목과 핫 점수(실시간 스캔과 같은 정보만 쓴다)
        active = []
        for m in mk:
            a = ts[m]
            k0 = int(np.searchsorted(a, lo, "right"))
            k1 = int(np.searchsorted(a, t, "right"))
            if k1 <= k0:
                continue
            j = k1 - 1
            r5 = data[m]["r5"][j]
            r5 = 0.0 if not np.isfinite(r5) else abs(float(r5))
            tv = tv5[m][j]
            tv = 0.0 if not np.isfinite(tv) else float(tv)
            active.append((m, r5 * 1e6 + tv, k0, k1))
        if not active:
            t += CHECK_SEC
            continue
        active.sort(key=lambda x: -x[1])
        head = active[:hot_n]
        rest = active[hot_n:]
        if rest:
            start = cursor % len(rest)
            rest = rest[start:] + rest[:start]
            cursor = (cursor + 1) % max(1, len(rest))
        added = 0
        for m, _score, _k0, _k1 in head + rest:
            if added >= run_cap:
                break
            a = ts[m]
            k0 = int(np.searchsorted(a, lo, "right"))
            k1 = int(np.searchsorted(a, t, "right"))
            for j in range(k1 - 1, k0 - 1, -1):
                bt = int(a[j])
                if not fired[m][j]:
                    continue
                # forward_tracker 는 일예산을 **봉 시각** 기준 day_key 로 센다(체크 시각 아님).
                day = (bt + 9 * 3600) // 86400
                if day_cnt.get(day, 0) >= per_day:
                    break
                if last_sig.get(m) is not None and bt - last_sig[m] < cd:
                    break        # 최신 봉부터 내려오다 쿨다운 걸리면 그 종목 종료(라이브와 동일)
                picks.setdefault(m, []).append(bt)
                last_sig[m] = bt
                day_cnt[day] = day_cnt.get(day, 0) + 1
                added += 1
                break
        t += CHECK_SEC
    return {m: np.array(sorted(v), np.int64) for m, v in picks.items()}


def metrics(data: dict, sel: dict, rule: str, ev: dict, n_days: int) -> dict:
    """선택 집합의 정밀도·사건 포착·순손익을 **같은 라벨**로 계산한다."""
    pos = {m: {int(t): i for i, t in enumerate(data[m]["ts"])} for m in data}
    lab, net, tv5, tv60 = [], [], [], []
    for m, arr in sel.items():
        for t in arr:
            i = pos[m].get(int(t))
            if i is None:
                continue
            lab.append(data[m]["lab"][i])
            net.append(data[m]["net"][i])
            tv5.append(data[m]["tv5"][i])
            tv60.append(data[m]["tv60"][i])
    lab = np.array([np.nan if x is None else float(x) for x in lab]) if lab else np.array([])
    net = np.array([np.nan if x is None else float(x) for x in net]) if net else np.array([])
    net = net[np.isfinite(net)] if len(net) else net
    tp = int(np.nansum(lab == 1))
    fp = int(np.nansum(lab == 0))
    resolved = tp + fp
    n_sel = int(len(lab))
    n_ev = int(sum(len(e) for e in ev.values()))
    cap = 0
    pairs = 0
    for m, e in ev.items():
        s = np.array(sorted(sel.get(m, [])), np.int64)
        if not len(s):
            continue
        for t in e:
            k = s[(s <= t) & (s >= int(t) - 3600)]
            if len(k):
                cap += 1
                pairs += len(k)
    return dict(signals_selected=n_sel, tp=tp, fp=fp, censored=n_sel - resolved,
                precision=(tp / resolved) if resolved else None,
                precision_worst=(tp / n_sel) if n_sel else None,
                events=n_ev, captured=cap, recall=(cap / n_ev) if n_ev else None,
                pairs=pairs, duplicate_matches=pairs - cap,
                mean_net=round(float(np.mean(net)), 3) if len(net) else None,
                sum_net=round(float(np.sum(net)), 3) if len(net) else None,
                per_day=round(n_sel / n_days, 2) if n_days else None)


def compare_set(a: dict, b: dict) -> dict:
    pa = {(m, int(t)) for m, v in a.items() for t in v}
    pb = {(m, int(t)) for m, v in b.items() for t in v}
    only_a = sorted(pa - pb)
    only_b = sorted(pb - pa)
    ex = []
    for m, t in only_a[:6]:
        ex.append(dict(market=m, bar=datetime.fromtimestamp(t, CL.KST).strftime("%m-%d %H:%M"),
                       in_first=True))
    return dict(n_first=len(pa), n_second=len(pb), both=len(pa & pb),
                only_first=len(only_a), only_second=len(only_b),
                overlap_rate=(len(pa & pb) / max(1, len(pa))),
                examples=ex)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", default="dev")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    t_start = time.time()
    n_days = CL._days(a.window)
    doc = dict(generated_at=datetime.now(CL.KST).strftime("%Y-%m-%d %H:%M:%S"), window=a.window,
               days=n_days, protocol=dict(version=CL.PROTOCOL_VERSION, hash=CL.protocol_hash()),
               live_params=dict(check_sec=CHECK_SEC, signal_window_sec=SIGNAL_WINDOW,
                                run_cap=RUN_CAP, hot_limit=HOT_N,
                                code="forward_tracker._scan_symbol / detect_signals / fill_pending"),
               methods={})
    sources = {}
    cont, _ = CL.load("continuous", a.window)
    sources["continuous"] = cont
    sp, _ = CL.load("sparse", a.window, zcol="x_zvol")
    sources["sparse_v2"] = sp
    for name, data in sources.items():
        ev, _raw = CL.events(data)
        blk = dict(markets=len(data), rules={})
        for rule in ("ACCEL", "ZVOL2.5"):
            t0 = time.time()
            A = fifo_select(data, rule, "bar")
            B = fifo_select(data, rule, "decision")
            C = live_select(data, rule)
            blk["rules"][rule] = dict(
                A_bar_fifo=metrics(data, A, rule, ev, n_days),
                B_decision_fifo=metrics(data, B, rule, ev, n_days),
                C_live_order=metrics(data, C, rule, ev, n_days),
                diff_A_vs_B=compare_set(A, B),
                diff_A_vs_C=compare_set(A, C),
                diff_B_vs_C=compare_set(B, C),
                sec=round(time.time() - t0, 1))
            print(f"  {name} {rule} {blk['rules'][rule]['sec']}s", flush=True)
        doc["methods"][name] = blk
        del data
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"saved {a.out} ({time.time()-t_start:.0f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
