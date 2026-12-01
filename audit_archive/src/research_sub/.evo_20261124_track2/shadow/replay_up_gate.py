#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C — A(과거 재생): UP 90일 아카이브 + 라이브 DB에서 GEN3 후보 스트림을
날짜별로 재구성하고, 같은 스트림에 두 팔(A=기존 / B=09:00~13:00 진입 배제)을 돌린다.

경계
  · 원천은 읽기 전용(mode=ro + PRAGMA query_only). 산출물은 이 폴더 out/ 에만.
  · 신호 정의·진입·청산·비용·게이트는 `tg_engine.py`(동결 v1) 하나만 쓴다 → 실시간과 동일 정의.
  · 기존 GEN3 원장을 **삭제·수정하지 않는다.** 체결분을 지워 성과를 만드는 방식이 아니라,
    두 팔을 처음부터 다시 굴려 슬롯이 비는 순간 뒤 신호가 들어오는 구성을 재현한다.

사용:
  python3 replay_up_gate.py [--lag 336] [--out replay_up_gate.json]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from collections import defaultdict

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tg_engine as E  # noqa: E402

WS = "<WORKSPACE>"
ARCHIVE = f"{WS}/research/.p64_long_data/bars"
UP_DB = f"{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
WIN_START = "2026-08-24"
DISCOVERY_START = "2026-11-18"
BASE_LAG = 336            # 라이브 GEN3 원장 634건의 decision−bar_close 중앙값(초)


def ro(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    return con


def load_live_db():
    """market -> (n,6) [ts,o,h,l,c,turnover] (turnover=close×volume, GEN3 평가기와 같은 근사)."""
    con = ro(UP_DB)
    rows = con.execute(
        "SELECT market, CAST(strftime('%s', ts_utc) AS INTEGER) ts, open, high, low, close, volume "
        "FROM candles_1m ORDER BY market, ts").fetchall()
    con.close()
    out = defaultdict(list)
    for mk, ts, o, h, l, c, v in rows:
        out[mk].append((int(ts), o, h, l, c, (c * v) if (c and v) else 0.0))
    return {k: np.array(sorted(v), dtype=float) for k, v in out.items()}


def iter_archive(limit=None):
    import polars as pl
    files = sorted(f for f in os.listdir(ARCHIVE) if f.endswith(".parquet"))
    k = 0
    for fn in files:
        d = pl.read_parquet(os.path.join(ARCHIVE, fn))
        for (mk,), g in d.sort("ts").group_by(["market"], maintain_order=True):
            ts = g["ts"].to_numpy().astype(np.int64)
            o = g["open"].to_numpy().astype(np.float64)
            h = g["high"].to_numpy().astype(np.float64)
            l = g["low"].to_numpy().astype(np.float64)
            c = g["close"].to_numpy().astype(np.float64)
            tv = g["acc_trade_price"].to_numpy().astype(np.float64)
            ok = np.isfinite(ts) & (c > 0) & (o > 0) & (h > 0) & (l > 0)
            ts, o, h, l, c, tv = ts[ok], o[ok], h[ok], l[ok], c[ok], tv[ok]
            if ts.size < 3:
                continue
            yield mk, np.stack([ts, o, h, l, c, tv], axis=1)
            k += 1
            if limit and k >= limit:
                return


def merge_archive_live(arch, live):
    if arch is None:
        return live
    if live is None:
        return arch
    tail = live[live[:, 0] > arch[-1, 0]]
    return arch if tail.size == 0 else np.vstack([arch, tail])


def build_candidates(mats, lag=BASE_LAG):
    """한 종목 관측봉 → (후보 리스트, 5분 marks dict). marks는 체결 후보만."""
    ts, o, h, l, c, tv = (mats[:, j] for j in range(6))
    idx = E.gen3_signals(ts, o, h, l, c, tv)
    if idx.size == 0:
        return [], {}
    out, marks = [], {}
    for st in E.space_signals(ts[idx]):
        decision = int(st) + 60 + int(lag)
        entry_ts, entry_px, why = E.fill_from_bars(ts, o, c, decision)
        row = dict(signal_ts=int(st), bar_close=int(st) + 60, decision_epoch=decision,
                   entry_gate_ts=E.entry_gate_ts(decision), fill_reason=why)
        if entry_ts is None:
            row.update(entry_ts=None, entry_px=None, exit_ts=None, exit_px=None,
                       exit_reason=None, net=None, mfe=None, mae=None)
            out.append(row)
            continue
        ex_ts, ex_px, ex_reason = E.exit_from_bars(ts, c, entry_ts)
        row.update(entry_ts=int(entry_ts), entry_px=float(entry_px), exit_ts=ex_ts,
                   exit_px=ex_px, exit_reason=ex_reason)
        if ex_px is None:
            row.update(net=None, mfe=None, mae=None)
        else:
            row["net"] = round(E.net_pnl_pct(entry_px, ex_px), 4)
            m = (ts >= entry_ts) & (ts <= ex_ts)
            if m.any():
                row["mfe"] = round(float((h[m].max() / entry_px - 1.0) * 100.0), 3)
                row["mae"] = round(float((l[m].min() / entry_px - 1.0) * 100.0), 3)
            # 5분 간격 평가손익용 종가 marks(만기까지 25점, 마지막 값 유지)
            grid = np.arange(entry_ts, entry_ts + E.RULE["hold_sec"] + 1, 300)
            j = np.searchsorted(ts, grid, side="right") - 1
            j = np.clip(j, 0, ts.size - 1)
            marks[(st, int(entry_ts))] = c[j].astype(np.float32).tolist()
        out.append(row)
    return out, marks


def mtm_mdd(fills, marks):
    """5분 간격 평가손익 포함 낙폭(포지션별 보유 구간만 계산)."""
    if not fills:
        return 0.0
    t0 = min(f["entry_ts"] for f in fills)
    t1 = max(f["exit_ts"] for f in fills)
    n = int((t1 - t0) // 300) + 2
    grid = t0 + 300 * np.arange(n)
    pnl_at = defaultdict(float)
    for f in fills:
        pnl_at[f["exit_ts"]] += f["notional"] * f["net"] / 100.0
    ex_ts = np.array(sorted(pnl_at), float)
    cum = np.concatenate([[0.0], np.cumsum([pnl_at[t] for t in ex_ts])])
    realized = cum[np.searchsorted(ex_ts, grid, side="right")]
    unreal = np.zeros(n)
    for f in fills:
        mk = marks.get((f["symbol"], f["signal_ts"], f["entry_ts"]))
        if mk is None:
            continue
        arr = np.asarray(mk, float)
        k0 = max(0, int(math.ceil((f["entry_ts"] - t0) / 300.0)))
        k1 = min(n, int((f["exit_ts"] - t0) // 300) + 1)
        if k1 <= k0:
            continue
        ks = np.arange(k0, k1)
        j = np.clip(((grid[ks] - f["entry_ts"]) // 300).astype(int), 0, arr.size - 1)
        unreal[ks] += f["notional"] * ((arr[j] / f["entry_px"] - 1.0) * 100.0 - 0.20) / 100.0
    eq = 100.0 + realized + unreal
    peak = np.maximum.accumulate(np.concatenate([[100.0], eq]))[1:]
    return round(float(np.max((peak - eq) / np.maximum(peak, 1e-9) * 100.0)), 4)


def run_arm(name, rows, gate, cost_add=0.0, exclude=(), marks=None, mtm=True):
    sim = E.ArmSim(name=name, cost_add_pct=cost_add, exclude=exclude)
    events, fills = [], []
    for r in rows:
        if r["entry_ts"] is None or r["exit_ts"] is None or r["net"] is None:
            continue
        if gate and not E.gate_decision(r["entry_ts"])[0]:
            ev = sim.consider(r["symbol"], r["entry_ts"], r["exit_ts"], r["entry_px"],
                              r["exit_px"], r.get("exit_reason") or "120분 만기",
                              r["signal_ts"], r["decision_epoch"], counterfactual_only=True)
            ev["gate"] = "BLOCKED"
            events.append(ev)
            continue
        ev = sim.consider(r["symbol"], r["entry_ts"], r["exit_ts"], r["entry_px"],
                          r["exit_px"], r.get("exit_reason") or "120분 만기",
                          r["signal_ts"], r["decision_epoch"])
        ev["gate"] = "ALLOW" if gate else "NO_GATE"
        events.append(ev)
        if ev["event"] == "ENTER":
            fills.append(ev)
    sim.finish()
    m = sim.metrics()
    m["mtm_mdd_pct"] = mtm_mdd(fills, marks or {}) if mtm else None
    m["events"] = events
    return m


def day_pnl(events):
    by = defaultdict(float)
    for e in events:
        if e["event"] == "ENTER":
            by[E.kst_day(e["exit_ts"])] += e["notional"] * e["net"] / 100.0
    return dict(by)


def summarize(m, n_alerts, n_blocked=None, gate=False):
    tot = m["n_fills"]
    sum_net = m["sum_net"]
    return dict(arm=m["arm"], n_fills=tot, gates=m["gates"],
                equity_end=m["equity_end"], portfolio_return_pct=m["portfolio_return_pct"],
                total_pnl=m["total_pnl"], mean_net=m["mean_net"], sum_net=sum_net,
                win_rate=m["win_rate"], realized_mdd_pct=m["realized_mdd_pct"],
                mtm_mdd_pct=m["mtm_mdd_pct"], avg_notional=m["avg_notional"],
                n_alerts=n_alerts, n_blocked=n_blocked,
                fill_rate=round(tot / n_alerts, 4) if n_alerts else None,
                pnl_per_alert_pct=(round(sum_net / n_alerts, 4) if (n_alerts and sum_net is not None) else None),
                pnl_per_fill_pct=m["mean_net"])


def window_block(rows, wname, marks):
    A = run_arm("A_baseline", rows, gate=False, marks=marks)
    B = run_arm("B_gate_0913", rows, gate=True, marks=marks)
    blocked = [e for e in B["events"] if e["event"] == "COUNTERFACTUAL"]
    cf = [e["net"] for e in blocked if e.get("net") is not None]
    n_alert_A = sum(1 for r in rows if r["entry_ts"] and r["exit_ts"] and r["net"] is not None)
    n_alert_B = sum(1 for r in rows if r["entry_ts"] and r["exit_ts"] and r["net"] is not None
                    and E.gate_decision(r["entry_ts"])[0])
    out = dict(window=wname, n_candidates=len(rows), n_fillable=n_alert_A,
               A=summarize(A, n_alert_A), B=summarize(B, n_alert_B, n_blocked=len(blocked), gate=True),
               delta=dict(portfolio_return_pct=round(B["portfolio_return_pct"] - A["portfolio_return_pct"], 4),
                          total_pnl=round(B["total_pnl"] - A["total_pnl"], 4),
                          realized_mdd_pct=round(B["realized_mdd_pct"] - A["realized_mdd_pct"], 4),
                          mtm_mdd_pct=round(B["mtm_mdd_pct"] - A["mtm_mdd_pct"], 4),
                          n_fills=B["n_fills"] - A["n_fills"]),
               blocked_counterfactual=dict(
                   n=len(cf),
                   sum_net_pct=round(float(np.sum(cf)), 4) if cf else 0.0,
                   mean_net_pct=round(float(np.mean(cf)), 4) if cf else None,
                   win_rate=round(float(np.mean([x > 0 for x in cf])), 4) if cf else None,
                   missed_profit_pct=round(float(np.sum([x for x in cf if x > 0])), 4) if cf else 0.0,
                   avoided_loss_pct=round(float(-np.sum([x for x in cf if x < 0])), 4) if cf else 0.0,
                   ci95=E.bootstrap_ci(cf)),
               hours=hour_table(rows))
    out["paired_daily"] = paired_daily(A, B)
    # 구성 변화 증거: A가 슬롯 때문에 못 잡은 신호를 B가 잡았는가 / 그 반대
    a_skip = {(e["symbol"], e["entry_ts"]) for e in A["events"] if e["event"] == "SKIP_SLOT"}
    a_enter = {(e["symbol"], e["entry_ts"]) for e in A["events"] if e["event"] == "ENTER"}
    b_skip = {(e["symbol"], e["entry_ts"]) for e in B["events"] if e["event"] == "SKIP_SLOT"}
    b_enter = {(e["symbol"], e["entry_ts"]) for e in B["events"] if e["event"] == "ENTER"}
    out["structure"] = dict(
        A_enter=len(a_enter), B_enter=len(b_enter),
        A_slot_skipped=len(a_skip), B_slot_skipped=len(b_skip),
        A_slot_skipped_but_B_entered=len(a_skip & b_enter),
        B_slot_skipped_but_A_entered=len(b_skip & a_enter),
        note="같은 신호라도 슬롯이 비는 순간에 따라 어느 팔이 잡는지가 달라진다(체결분 삭제 방식 아님)")
    gap = {}
    for r in rows:
        if r["entry_ts"] is None or r["exit_ts"] is None:
            continue
        g = r["entry_ts"] + E.RULE["hold_sec"] - r["exit_ts"]
        k = "0-5분" if g <= 300 else ("5-30분" if g <= 1800 else "30분 이상")
        gap[k] = gap.get(k, 0) + 1
    out["exit_price_basis"] = dict(
        distribution=gap, n_no_price=sum(1 for r in rows if r["entry_ts"] and r["exit_ts"] is None),
        note="만기 시점에 실제로 이용 가능했던 마지막 관측봉 종가로 청산(사후 복원·만기 이전 임의봉 사용 없음)")
    return out


def hour_table(rows):
    by = defaultdict(list)
    for r in rows:
        if r["entry_ts"] is None or r["net"] is None:
            continue
        by[E.kst_hour(r["entry_ts"])].append(r["net"])  # 후보 전수(체결 가정 손익)
    return {f"{hh:02d}": dict(n=len(v), mean=round(float(np.mean(v)), 4),
                              sum=round(float(np.sum(v)), 2),
                              win_pct=round(100 * float(np.mean([x > 0 for x in v])), 1),
                              blocked_hour=(9 <= hh < 13))
            for hh, v in sorted(by.items())}


def paired_daily(A, B):
    da, db = day_pnl(A["events"]), day_pnl(B["events"])
    days = sorted(set(da) | set(db))
    diffs = [db.get(d, 0.0) - da.get(d, 0.0) for d in days]
    return dict(n_days=len(days),
                mean_diff=round(float(np.mean(diffs)), 4) if diffs else None,
                sum_diff=round(float(np.sum(diffs)), 4) if diffs else None,
                ci95_bootstrap=E.bootstrap_ci(diffs),
                days_pos=sum(1 for x in diffs if x > 0),
                days_neg=sum(1 for x in diffs if x < 0),
                daily_A_sum=round(float(sum(da.values())), 4),
                daily_B_sum=round(float(sum(db.values())), 4))


def strip_events(res):
    def clean(o):
        if isinstance(o, dict):
            return {k: clean(v) for k, v in o.items() if k != "events"}
        if isinstance(o, list):
            return [clean(x) for x in o]
        return o
    return clean(res)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lag", type=int, default=BASE_LAG)
    ap.add_argument("--out", default="replay_up_gate.json")
    ap.add_argument("--cutoff", type=int, default=0, help="이 시각 이후 봉은 쓰지 않는다(재현 고정)")
    args = ap.parse_args()
    t0 = time.time()
    cutoff = int(args.cutoff or t0)          # 실행 시각으로 고정(라이브 DB가 계속 늘어도 결과 재현)
    live = {k: v[v[:, 0] <= cutoff] for k, v in load_live_db().items()}
    rows, marks, per_sym = [], {}, {}
    for mk, mats in iter_archive():
        mats = mats[mats[:, 0] <= cutoff]
        mats = merge_archive_live(mats, live.get(mk))
        cand, mk_marks = build_candidates(mats, lag=args.lag)
        for r in cand:
            r["symbol"] = mk
        rows.extend(cand)
        for k, v in mk_marks.items():
            marks[(mk, k[0], k[1])] = v
        per_sym[mk] = len(cand)
    for mk, mats in live.items():
        if mk in per_sym:
            continue
        cand, mk_marks = build_candidates(mats, lag=args.lag)
        for r in cand:
            r["symbol"] = mk
        rows.extend(cand)
        for k, v in mk_marks.items():
            marks[(mk, k[0], k[1])] = v
        per_sym[mk] = len(cand)
    rows.sort(key=lambda r: (r["entry_ts"] or r["entry_gate_ts"], r["symbol"], r["signal_ts"]))
    scan_sec = round(time.time() - t0, 1)
    # marks 키를 (symbol, signal_ts, entry_ts)로 평탄화
    marks_flat = {(s, st, et): v for (s, st, et), v in marks.items()}

    def in_win(r, lo, hi):
        d = E.kst_day(r["entry_ts"] or r["entry_gate_ts"])
        return lo <= d < hi
    last_day = max(E.kst_day(r["entry_ts"] or r["entry_gate_ts"]) for r in rows)
    pre = [r for r in rows if in_win(r, WIN_START, DISCOVERY_START)]
    disc = [r for r in rows if in_win(r, DISCOVERY_START, "9999")]

    res = dict(meta=dict(
        rule=E.RULE, rule_hash=E.rule_hash(), lag_sec=args.lag,
        window=[WIN_START, last_day], discovery_window=[DISCOVERY_START, last_day],
        symbols_scanned=len(per_sym),
        n_candidates_all=len(rows), n_candidates_pre=len(pre), n_candidates_disc=len(disc),
        n_days_pre=len({E.kst_day(r["entry_ts"] or r["entry_gate_ts"]) for r in pre}),
        n_days_disc=len({E.kst_day(r["entry_ts"] or r["entry_gate_ts"]) for r in disc}),
        scan_sec=scan_sec, sources=[ARCHIVE, UP_DB], cutoff_epoch=cutoff, cutoff_kst=E.kst_day(cutoff) + " " + str(E.kst_hour(cutoff)) + "h",
        limitation=("재생은 DB에 남은 관측봉으로 후보를 재구성한다(실시간 5분 회차는 최근 15분 창만 "
                    "부분 스캔하므로 재생 후보가 실시간보다 많다 — 실시간 스트림 재현은 "
                    "replay_live_stream.py가 따로 맡는다). decision 지연은 라이브 GEN3 원장 634건의 "
                    "중앙값 %ds를 고정 적용." % args.lag)))

    res["windows"] = {}
    for wname, sub in (("pre_discovery", pre), ("discovery", disc), ("all", rows)):
        res["windows"][wname] = window_block(sub, wname, marks_flat)

    res["stress"] = {}
    for wname, sub in (("pre_discovery", pre), ("all", rows)):
        for tag, cadd in (("cost_x2(+0.20%p)", 0.20), ("slip20bp(+0.20%p)", 0.20), ("both(+0.40%p)", 0.40)):
            A = run_arm("A", sub, False, cost_add=cadd, marks=marks_flat, mtm=False)
            B = run_arm("B", sub, True, cost_add=cadd, marks=marks_flat, mtm=False)
            na = sum(1 for r in sub if r["entry_ts"] and r["exit_ts"] and r["net"] is not None)
            nb = sum(1 for r in sub if r["entry_ts"] and r["exit_ts"] and r["net"] is not None
                     and E.gate_decision(r["entry_ts"])[0])
            res["stress"][f"{wname}|{tag}"] = dict(
                A_params=summarize(A, na), B_params=summarize(B, nb),
                A_port=A["portfolio_return_pct"], B_port=B["portfolio_return_pct"],
                delta=round(B["portfolio_return_pct"] - A["portfolio_return_pct"], 4))

    res["topk"] = {}
    res["topk_delta"] = {}
    for wname, sub in (("pre_discovery", pre), ("all", rows)):
        for arm, gate in (("A", False), ("B", True)):
            base = run_arm(arm, sub, gate, marks=marks_flat, mtm=False)
            order = sorted([e for e in base["events"] if e["event"] == "ENTER"],
                           key=lambda e: -(e["notional"] * e["net"] / 100.0))
            for k in (1, 3, 5):
                top = order[:k]
                exc = {(e["symbol"], e["entry_ts"]) for e in top}
                rr = run_arm(arm, sub, gate, exclude=exc, marks=marks_flat, mtm=False)
                res["topk"][f"{wname}|{arm}|top{k}"] = dict(
                    base_port=round(base["portfolio_return_pct"], 4),
                    excl_port=round(rr["portfolio_return_pct"], 4),
                    n_fills=rr["n_fills"],
                    removed=[[e["symbol"], E.kst_day(e["entry_ts"]), round(e["net"], 3)] for e in top])
    for wname in ("pre_discovery", "all"):
        for k in (1, 3, 5):
            a = res["topk"][f"{wname}|A|top{k}"]["excl_port"]
            b = res["topk"][f"{wname}|B|top{k}"]["excl_port"]
            res["topk_delta"][f"{wname}|top{k}"] = round(b - a, 4)

    # 플라시보 — "09~13시"가 특별한가? 임의의 4시간 차단 창 24개와 같은 회계로 비교
    res["placebo"] = {}
    for wname, sub in (("pre_discovery", pre), ("discovery", disc)):
        base = run_arm("A", sub, False, marks=marks_flat, mtm=False)
        rows_p = []
        for start in range(24):
            hrs = {(start + i) % 24 for i in range(4)}
            sim = E.ArmSim(name="P%d" % start)
            for r in sub:
                if r["entry_ts"] is None or r["exit_ts"] is None or r["net"] is None:
                    continue
                if E.kst_hour(r["entry_ts"]) in hrs:
                    continue
                sim.consider(r["symbol"], r["entry_ts"], r["exit_ts"], r["entry_px"], r["exit_px"],
                             r.get("exit_reason") or "120분 만기", r["signal_ts"], r["decision_epoch"])
            sim.finish()
            rows_p.append(dict(start_hour=start, hours=sorted(hrs),
                               port=round(sim.metrics()["portfolio_return_pct"], 4),
                               n_fills=sim.metrics()["n_fills"],
                               delta_vs_A=round(sim.metrics()["portfolio_return_pct"] - base["portfolio_return_pct"], 4)))
        ds = [r["delta_vs_A"] for r in rows_p]
        target = [r for r in rows_p if r["start_hour"] == 9][0]
        res["placebo"][wname] = dict(
            A_port=round(base["portfolio_return_pct"], 4),
            windows=rows_p,
            target_0913=target,
            n_better=sum(1 for d in ds if d > target["delta_vs_A"]),
            n_windows=len(ds),
            delta_min=min(ds), delta_median=round(float(np.median(ds)), 4), delta_max=max(ds),
            note="같은 3슬롯·같은 후보 스트림에서 임의의 4시간 창을 똑같이 차단한 대조군")

    # 시간대별 실제 체결 품질(A팔 기준) — 09~13시가 정말 나쁜가
    res["hour_quality"] = {}
    for wname, sub in (("pre_discovery", pre), ("discovery", disc)):
        base = run_arm("A", sub, False, marks=marks_flat, mtm=False)
        by = defaultdict(list)
        for e in base["events"]:
            if e["event"] != "ENTER":
                continue
            by[E.kst_hour(e["entry_ts"])].append(e["net"])
        res["hour_quality"][wname] = {
            f"{h:02d}": dict(n=len(v), mean=round(float(np.mean(v)), 4),
                             sum=round(float(np.sum(v)), 2),
                             win_pct=round(100 * float(np.mean([x > 0 for x in v])), 1),
                             blocking_hour=(9 <= h < 13))
            for h, v in sorted(by.items())}

    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, args.out)
    with open(p, "w") as f:
        json.dump(strip_events(res), f, ensure_ascii=False, indent=1)
    print("wrote", p, "candidates:", len(rows), "pre:", len(pre), "disc:", len(disc),
          "in", round(time.time() - t0, 1), "s")


if __name__ == "__main__":
    main()
