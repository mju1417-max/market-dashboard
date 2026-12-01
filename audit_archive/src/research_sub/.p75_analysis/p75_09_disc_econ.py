#!/usr/bin/env python3
"""P75 9단계 — ① 승패 결정변수(AUC·효과크기·분위 손익) ② 알림 예산 K 기준 Recall/Precision/선행/순손익."""
import json, csv, math
from collections import defaultdict
import numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p75_analysis/out"
BARS = "<WORKSPACE>/research/.p76_inbox/outputs/up_1m_2d.csv"


# ── ① 결정변수 ────────────────────────────────────────────────
def auc(x, y):
    """y=1 성공, 0 실패. rank 기반 AUC(동률 0.5)."""
    x = np.asarray(x, float); y = np.asarray(y, int)
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    if y.sum() == 0 or y.sum() == len(y):
        return None, len(y)
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks = np.empty(len(x), float)
    i = 0
    while i < len(x):
        j = i
        while j + 1 < len(x) and xs[j + 1] == xs[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1
        i = j + 1
    n1 = y.sum(); n0 = len(y) - n1
    return float((ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)), len(y)


def cliffs_delta(x, y):
    """x(성공) vs y(실패) 확률적 우위."""
    x = np.asarray(x, float); y = np.asarray(y, float)
    x = x[np.isfinite(x)]; y = y[np.isfinite(y)]
    if not len(x) or not len(y):
        return None
    gt = sum((xi > y).sum() for xi in x); lt = sum((xi < y).sum() for xi in x)
    return float((gt - lt) / (len(x) * len(y)))


lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
tr = pl.read_parquet(f"{OUT}/trades_feat.parquet")
up = tr.filter(pl.col("market") == "UP").join(
    lt.filter(pl.col("market") == "UP").select(["symbol", "signal_epoch", "recv_lag_sec", "day_range_pct",
                                                "turnover_60m", "pnl_pct", "mfe_pct", "mae_pct", "hold_sec"]),
    left_on=["symbol", "t"], right_on=["symbol", "signal_epoch"], how="left")
rows = [r for r in up.to_dicts() if r.get("pnl") is not None and r.get("pnl") == r.get("pnl")]
y = [1 if r["pnl"] > 0 else 0 for r in rows]
cands = {
    "ret_5": "직전 5분 수익률", "ret_15": "직전 15분 수익률", "ret_30": "직전 30분 수익률", "ret_60": "직전 60분 수익률",
    "volx_5": "5분 거래량 배율", "volx_15": "15분 거래량 배율", "rng_comp": "변동성 압축비(5/60)",
    "atr_pct_60": "ATR60/가격", "upper_wick_5": "5분 윗꼬리", "close_pos_5": "5분 종가 위치",
    "dist_hi60": "60분 고점 괴리", "rel_str30": "시장 대비 상대강도", "turnover_60": "60분 거래대금",
    "recv_lag_sec": "수신 지연(초)", "day_range_pct": "당일 레인지",
}
disc = {}
for k, lab in cands.items():
    x = [r.get(k) for r in rows]
    a, n = auc(x, y)
    if a is None:
        continue
    pos = [r.get(k) for r, yy in zip(rows, y) if yy == 1 and r.get(k) is not None and np.isfinite(r[k])]
    neg = [r.get(k) for r, yy in zip(rows, y) if yy == 0 and r.get(k) is not None and np.isfinite(r[k])]
    # 분위별 평균 순손익
    vals = np.array([r[k] if r.get(k) is not None else np.nan for r in rows], float)
    pnl = np.array([r["pnl"] for r in rows], float)
    ok = np.isfinite(vals)
    qs = {}
    if ok.sum() > 40:
        edges = np.percentile(vals[ok], [20, 40, 60, 80])
        for b in range(5):
            m = ok & (vals >= (edges[b - 1] if b > 0 else -np.inf)) & (vals < (edges[b] if b < 4 else np.inf))
            if m.sum():
                qs[f"Q{b+1}"] = dict(n=int(m.sum()), mean_pnl=round(float(pnl[m].mean()), 3),
                                     win=round(float((pnl[m] > 0).mean()), 3),
                                     range=[round(float(edges[b - 1]) if b > 0 else None, 3) if b > 0 else None,
                                            round(float(edges[b]), 3) if b < 4 else None])
    disc[k] = dict(label=lab, auc=round(a, 4), n=n,
                   auc_dist_from_half=round(abs(a - 0.5), 4),
                   cliffs_delta=round(cliffs_delta(pos, neg) or 0, 4),
                   median_win=round(float(np.nanmedian(pos)), 4) if pos else None,
                   median_loss=round(float(np.nanmedian(neg)), 4) if neg else None,
                   quintiles=qs)
ranked = sorted(disc.items(), key=lambda kv: -kv[1]["auc_dist_from_half"])


# ── ② 알림 예산 K 기준 지표 ─────────────────────────────────────
def load_bars(path):
    out = defaultdict(list)
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            out[r["symbol"]].append((int(float(r["ts"])), float(r["open"]), float(r["high"]),
                                     float(r["low"]), float(r["close"]), float(r["volume"])))
    for v in out.values():
        v.sort()
    return out


def events_of(bars, threshold=0.05, lookback=30, cooldown=60):
    ev = []
    for sym, rows in bars.items():
        last = -10 ** 19
        for i in range(lookback, len(rows)):
            t = rows[i][0]
            if t - last < cooldown * 60:
                continue
            w = rows[i - lookback:i + 1]
            if any(w[j + 1][0] - w[j][0] != 60 for j in range(lookback)):
                continue
            lo = min(r[3] for r in w[:-1]); hi = rows[i][2]
            if lo > 0 and hi / lo - 1 >= threshold:
                ev.append((sym, t)); last = t
    return ev


def econ(bars, alerts, K, fee_pct=0.2):
    """일별 상위 K 알림만 채택. 순손익 = 결정 다음 봉 시가 진입 → 30분 뒤 종가 청산 - 비용."""
    by_day = defaultdict(list)
    for a in alerts:
        day = (a["decision_ts"] + 32400) // 86400   # KST 일
        by_day[day].append(a)
    sel = []
    for d, as_ in by_day.items():
        as_.sort(key=lambda a: (-a["score"], a["symbol"]))
        seen = set(); picked = []
        for a in as_:
            if a["symbol"] in seen:
                continue
            seen.add(a["symbol"]); picked.append(a)
            if len(picked) >= K:
                break
        sel += picked
    ev = events_of(bars)
    ev_by_sym = defaultdict(list)
    for s, t in ev:
        ev_by_sym[s].append(t)
    captured = set(); net = []; leads = []
    sel_syms = defaultdict(list)
    for a in sel:
        sel_syms[a["symbol"]].append(a["decision_ts"])
    for s_, ts_ in ev:
        cand = [d for d in sel_syms.get(s_, []) if 300 <= ts_ - d <= 3600]
        if cand:
            d = max(cand)
            captured.add((s_, ts_)); leads.append((ts_ - d) / 60)
    for a in sel:
        rows = bars.get(a["symbol"], [])
        ts = a["decision_ts"]
        idx = None
        for i in range(len(rows)):
            if rows[i][0] > ts:
                idx = i; break
        if idx is None:
            continue
        ent = rows[idx][1]
        j = idx
        while j < len(rows) and rows[j][0] < rows[idx][0] + 1800:
            j += 1
        if j >= len(rows):
            continue
        exitp = rows[j][4]
        net.append((exitp / ent - 1) * 100 - fee_pct)
    return dict(K=K, n_alerts=len(sel), n_events=len(ev), events_captured=len(captured),
                recall=round(len(captured) / len(ev), 4) if ev else None,
                precision=round(len(captured) / len(sel), 4) if sel else None,
                lead_min_median=round(float(np.median(leads)), 2) if leads else None,
                lead_min_min=round(float(np.min(leads)), 2) if leads else None,
                net_mean_pct=round(float(np.mean(net)), 4) if net else None,
                net_ci95=[round(float(np.percentile(np.random.default_rng(7).choice(net, (2000, len(net))).mean(axis=1), 2.5)), 4),
                          round(float(np.percentile(np.random.default_rng(7).choice(net, (2000, len(net))).mean(axis=1), 97.5)), 4)] if len(net) > 2 else None,
                win_rate=round(float(np.mean([x > 0 for x in net])), 4) if net else None,
                cost_pct=fee_pct)


bars = load_bars(BARS)
econ_out = {}
for tag in ("v16", "live3"):
    alerts = []
    for r in csv.DictReader(open(f"{OUT}/alerts_{tag}.csv")):
        alerts.append(dict(symbol=r["symbol"], decision_ts=int(r["decision_ts"]), score=float(r["score"])))
    econ_out[tag] = [econ(bars, alerts, K, fee_pct=0.2) for K in (3, 5, 15, 30, 10**6)]
    econ_out[tag + "_cons"] = [econ(bars, alerts, 15, fee_pct=0.6)]

json.dump(dict(discriminants={k: v for k, v in ranked}, ranked_keys=[k for k, _ in ranked],
               alert_econ=econ_out,
               note="net = 다음 봉 시가 진입 → 30분 종가 청산 - 왕복비용. 알림예산 K는 KST/UTC 일 단위 상위 K."),
          open(f"{OUT}/disc_econ.json", "w"), ensure_ascii=False, indent=1)

print("== 승패 결정변수 (AUC 이탈도 순) ==")
for k, v in ranked[:6]:
    print(f"  {k:14s} AUC={v['auc']:.3f} delta={v['cliffs_delta']:+.3f} 승중앙={v['median_win']} 패중앙={v['median_loss']} n={v['n']}")
print("== 알림 예산 ==")
for k, v in econ_out.items():
    for e in v:
        print(" ", k, e)
