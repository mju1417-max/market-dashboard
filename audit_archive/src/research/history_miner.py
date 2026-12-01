#!/usr/bin/env python3
"""history_miner.py — 과거 30일 업비트 1분봉(research/history_data.db) '폭등 직전 반복 공식' 역추적

연구 전용 DB만 읽는다(mode=ro). 기존 5분 파이프라인 DB는 열지 않는다.

1) 각 종목 1분봉에서 신호봉 t까지 '관측 가능한' 피처만 계산한다(미래 정보 차단).
2) 라벨: t 이후 30분 내 +5% 도달(y5), 60분 내 +10% 도달(y10). 기준선 대비 lift로 지문을 찾는다.
3) 체결 정책 3종을 미리 계산한다(신호 다음 봉 시가 진입, 왕복 0.20% 차감).
   A 폭등포획 TP+5%/SL-3%/60분   B 단타 TP+3%/SL-1.5%/30분   C 고정 30분 청산
4) 규칙 탐색: 단일 조건 → 상위 조건 조합(AND 2개). IS(앞 60% 날짜)에서 발굴하고
   OOS(뒤 40%) + 5개 날짜 버킷 부호 일관성으로 검증. 모두 통과한 것만 '유망'.
5) 주 정책 = B(단타). A·C도 함께 보고해 정책 의존성을 드러낸다.

사용: python3 research/history_miner.py [--min-days 20] [--out research/history_miner.json]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DB = Path(os.environ.get("HIST_DB", str(ROOT / "research" / "history_data.db")))
KST = timezone(timedelta(hours=9))
COST = 0.20
POLICIES = {
    "A_surge": dict(tp=5.0, sl=3.0, h=60, label="폭등포획 TP+5%/SL-3%/60분"),
    "B_scalp": dict(tp=3.0, sl=1.5, h=30, label="단타 TP+3%/SL-1.5%/30분"),
    "C_fix30": dict(tp=None, sl=None, h=30, label="고정 30분 청산"),
    "F_fix60": dict(tp=None, sl=None, h=60, label="고정 60분 청산"),
    "G_fix240": dict(tp=None, sl=None, h=240, label="고정 4시간 청산"),
    "D_wide": dict(tp=5.0, sl=5.0, h=60, label="넓은손절 TP+5%/SL-5%/60분"),
    "E_scalp2": dict(tp=2.0, sl=1.0, h=30, label="단타 TP+2%/SL-1%/30분"),
}
PRIMARY = "B_scalp"
FWD_SURGE, FWD_WIN = 5.0, 30
FWD_SURGE10, FWD_WIN10 = 10.0, 60

FEATS = ["r5", "r15", "r30", "r60", "volr", "tvr", "pos60", "ddown60", "pos_day", "ret_day",
         "body", "up10", "std30", "ltv60", "volz", "dist_ma60", "contract", "accel",
         "h0_6", "h6_12", "h12_18", "h18_24", "weekend"]
FEAT_KR = {
    "r5": "5분 수익률(%)", "r15": "15분 수익률(%)", "r30": "30분 수익률(%)", "r60": "60분 수익률(%)",
    "volr": "5분/60분 거래량 배율", "tvr": "5분/60분 거래대금 배율", "pos60": "60분 레인지 내 위치(0~1)",
    "ddown60": "60분 고점 대비 낙폭(%)", "pos_day": "당일 레인지 내 위치(0~1)", "ret_day": "당일 수익률(%)",
    "body": "현재 봉 몸통(%)", "up10": "최근 10봉 양봉 비율", "std30": "30봉 수익률 변동성(%)",
    "ltv60": "log10(60분 거래대금)", "volz": "거래량 z(60봉)", "dist_ma60": "60봉 이평 대비(%)",
    "contract": "10봉/60봉 레인지 수축비", "accel": "가속도(r15 − r60/4)",
    "h0_6": "KST 00~06시 여부", "h6_12": "KST 06~12시 여부", "h12_18": "KST 12~18시 여부",
    "h18_24": "KST 18~24시 여부", "weekend": "주말 여부",
}


# ───────────────────────── rolling helpers ─────────────────────────
def rsum(a, k):
    n = len(a); out = np.full(n, np.nan, np.float64)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a, dtype=np.float64)))
        out[k - 1:] = cs[k:] - cs[:-k]
    return out


def rmean(a, k):
    return rsum(a, k) / k


def rstd(a, k):
    n = len(a); out = np.full(n, np.nan, np.float64)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a, dtype=np.float64)))
        cs2 = np.concatenate(([0.0], np.cumsum(a * a, dtype=np.float64)))
        s = cs[k:] - cs[:-k]; s2 = cs2[k:] - cs2[:-k]
        out[k - 1:] = np.sqrt(np.maximum(s2 / k - (s / k) ** 2, 0))
    return out


def _win(a, k):
    from numpy.lib.stride_tricks import sliding_window_view
    return sliding_window_view(a, k)


def rmax(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        out[k - 1:] = _win(a, k).max(axis=1)
    return out


def rmin(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        out[k - 1:] = _win(a, k).min(axis=1)
    return out


def fwd_max(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[:n - k] = _win(a[1:], k).max(axis=1)
    return out


def sim(o, h, l, c, tp, sl, H, cost=COST):
    """신호봉 t 종가 확정 → t+1 시가 진입. 정수 오프셋 기준, 같은 봉 동시 도달 시 손절 우선."""
    n = len(c)
    entry = np.full(n, np.nan)
    entry[:n - 1] = o[1:]
    if tp is None and sl is None:
        cH = np.full(n, np.nan)
        if n > H:
            cH[:n - H] = c[H:]
        net = (cH / entry - 1.0) * 100.0 - cost
        return net.astype(np.float32)
    tpp = entry * (1 + tp / 100.0) if tp is not None else np.full(n, np.inf)
    slp = entry * (1 - sl / 100.0) if sl is not None else np.full(n, -np.inf)
    first_tp = np.zeros(n, np.int16); first_sl = np.zeros(n, np.int16)
    for k in range(1, H + 1):
        if k >= n:
            break
        hk = np.full(n, -np.inf); lk = np.full(n, np.inf)
        hk[:n - k] = h[k:]
        lk[:n - k] = l[k:]
        openm = (first_tp == 0) & (first_sl == 0)
        hit_sl = openm & (lk <= slp)
        hit_tp = openm & ~hit_sl & (hk >= tpp)
        first_sl[hit_sl] = k
        first_tp[hit_tp] = k
    no_tp = first_tp == 0
    ftp = np.where(no_tp, 10 ** 6, first_tp.astype(np.int32))
    sl_first = (first_sl > 0) & (no_tp | (first_sl.astype(np.int32) < ftp))
    exit_px = np.full(n, np.nan)
    exit_px[sl_first] = slp[sl_first]
    tp_first = (~no_tp) & ~sl_first
    exit_px[tp_first] = tpp[tp_first]
    tout = (first_sl == 0) & no_tp
    cH = np.full(n, np.nan)
    if n > H:
        cH[:n - H] = c[H:]
    exit_px[tout] = cH[tout]
    net = (exit_px / entry - 1.0) * 100.0 - cost
    return np.where(np.isfinite(net), net, np.nan).astype(np.float32)


# ───────────────────────── feature build ─────────────────────────
def build_symbol(m):
    n = len(m["c"])
    o, h, l, c, v, tv, ts = m["o"], m["h"], m["l"], m["c"], m["v"], m["tv"], m["ts"]
    F = {}
    with np.errstate(divide="ignore", invalid="ignore"):
        for k in (5, 15, 30, 60):
            prev = np.full(n, np.nan)
            if n > k:
                prev[k:] = c[:-k]
            F[f"r{k}"] = (c / prev - 1.0) * 100.0
        F["volr"] = rsum(v, 5) / (rsum(v, 60) / 12.0)
        F["tvr"] = rsum(tv, 5) / (rsum(tv, 60) / 12.0)
        hh, ll = rmax(h, 60), rmin(l, 60)
        F["pos60"] = (c - ll) / np.maximum(hh - ll, 1e-12)
        F["ddown60"] = (c / np.maximum(hh, 1e-12) - 1.0) * 100.0
        day = np.array([datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d") for t in ts])
        day_change = np.r_[True, day[1:] != day[:-1]]
        dhi = np.empty(n); dlo = np.empty(n); dop = np.empty(n)
        for i in range(n):
            if day_change[i]:
                dhi[i] = h[i]; dlo[i] = l[i]; dop[i] = o[i]
            else:
                dhi[i] = max(dhi[i - 1], h[i]); dlo[i] = min(dlo[i - 1], l[i]); dop[i] = dop[i - 1]
        F["pos_day"] = (c - dlo) / np.maximum(dhi - dlo, 1e-12)
        F["ret_day"] = (c / dop - 1.0) * 100.0
        F["body"] = (c / o - 1.0) * 100.0
        r1 = np.r_[np.nan, c[1:] / c[:-1] - 1.0] * 100.0
        F["up10"] = rmean((r1 > 0).astype(np.float64), 10)
        F["std30"] = rstd(r1, 30)
        F["ltv60"] = np.log10(np.maximum(rsum(tv, 60), 1.0))
        F["volz"] = (v - rmean(v, 60)) / np.maximum(rstd(v, 60), 1e-12)
        F["dist_ma60"] = (c / rmean(c, 60) - 1.0) * 100.0
        F["contract"] = (rmax(h, 10) - rmin(l, 10)) / np.maximum(rmax(h, 60) - rmin(l, 60), 1e-12)
        F["accel"] = F["r15"] - F["r60"] / 4.0
        hrs = np.array([datetime.fromtimestamp(int(t), KST).hour for t in ts])
        wk = np.array([datetime.fromtimestamp(int(t), KST).weekday() for t in ts])
        F["h0_6"] = (hrs < 6).astype(np.float64)
        F["h6_12"] = ((hrs >= 6) & (hrs < 12)).astype(np.float64)
        F["h12_18"] = ((hrs >= 12) & (hrs < 18)).astype(np.float64)
        F["h18_24"] = (hrs >= 18).astype(np.float64)
        F["weekend"] = (wk >= 5).astype(np.float64)
        m["y5"] = (fwd_max(h, FWD_WIN) >= c * (1 + FWD_SURGE / 100.0)).astype(np.float32)
        m["y10"] = (fwd_max(h, FWD_WIN10) >= c * (1 + FWD_SURGE10 / 100.0)).astype(np.float32)
        entry = np.full(n, np.nan)
        entry[:n - 1] = o[1:]
        m["hit5"] = (fwd_max(h, 30) >= entry * 1.05).astype(np.float32)      # 진입 후 30분 내 +5% 도달
    m["F"] = {k: np.asarray(v, np.float32) for k, v in F.items()}
    for pname, p in POLICIES.items():
        m["net_" + pname] = sim(o, h, l, c, p["tp"], p["sl"], p["h"])
    m["daystr"] = day
    return m


def load(min_days=20):
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    markets = [r[0] for r in conn.execute(
        "SELECT market, COUNT(DISTINCT date(ts,'unixepoch','+9 hours')) d FROM upbit_1m "
        "GROUP BY market HAVING d >= ? ORDER BY d DESC", (min_days,))]
    out = {}
    for mkt in markets:
        rows = conn.execute("SELECT ts,open,high,low,close,volume,trade_value FROM upbit_1m "
                            "WHERE market=? ORDER BY ts", (mkt,)).fetchall()
        if len(rows) < 5000:
            continue
        a = np.array(rows, dtype=np.float64)
        d = dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3], c=a[:, 4],
                 v=a[:, 5], tv=a[:, 6])
        out[mkt] = build_symbol(d)
    conn.close()
    print(f"  종목 {len(out)} · 봉 {sum(len(s['ts']) for s in out.values()):,}", flush=True)
    return out


# ───────────────────────── rule engine ─────────────────────────
def masks(S, conds):
    out = None
    for f, op, thr in conds:
        arr = S["F"][f]
        with np.errstate(invalid="ignore"):
            m = (arr >= thr) if op == "ge" else (arr <= thr)
        out = m if out is None else (out & m)
    return out


def eval_rule(syms, conds, day_split):
    parts = {p: [] for p in POLICIES}
    y5s, hit5s, days = [], [], []
    for S in syms.values():
        m = masks(S, conds)
        if m is None:
            continue
        m = m & np.isfinite(S["net_" + PRIMARY])
        idx = np.flatnonzero(m)
        if idx.size == 0:
            continue
        for p in POLICIES:
            parts[p].append(S["net_" + p][idx].astype(np.float64))
        y5s.append(S["y5"][idx].astype(np.float64))
        hit5s.append(S["hit5"][idx].astype(np.float64))
        days.append(S["dayid"][idx])
    if not y5s:
        return None
    return dict(net={p: np.concatenate(parts[p]) for p in POLICIES},
                y5=np.concatenate(y5s), hit5=np.concatenate(hit5s), day=np.concatenate(days),
                is_mask=np.concatenate(days) < day_split)


def summ(res, day_split, total_days, n_buckets=5):
    if res is None:
        return None
    net = res["net"][PRIMARY]
    if net.size == 0:
        return None
    day = res["day"]; is_m = res["is_mask"]
    width = max(total_days / n_buckets, 1)
    bk = np.clip((day // width).astype(int), 0, n_buckets - 1)
    d = dict(n=int(net.size), avg=float(net.mean()), win=float((net > 0).mean() * 100),
             med=float(np.median(net)), y5=float(res["y5"].mean() * 100),
             hit5=float(res["hit5"].mean() * 100),
             per_day=float(net.size / max(total_days, 1)))
    for p in POLICIES:
        d["avg_" + p] = float(np.nanmean(res["net"][p]))
        if p != PRIMARY:
            d["win_" + p] = float(np.nanmean(res["net"][p] > 0) * 100)
    if is_m.any():
        d.update(n_is=int(is_m.sum()), avg_is=float(net[is_m].mean()),
                 win_is=float((net[is_m] > 0).mean() * 100))
    if (~is_m).any():
        d.update(n_oos=int((~is_m).sum()), avg_oos=float(net[~is_m].mean()),
                 win_oos=float((net[~is_m] > 0).mean() * 100))
    bka = []
    for b in range(n_buckets):
        s = net[bk == b]
        bka.append(dict(n=int(s.size), avg=float(s.mean()) if s.size else None))
    d["buckets"] = bka
    d["bucket_pos"] = sum(1 for x in bka if x["avg"] is not None and x["avg"] > 0)
    gp = net[net > 0].sum(); gl = -net[net < 0].sum()
    d["pf"] = float(gp / gl) if gl > 0 else None
    return d


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-days", type=int, default=20)
    ap.add_argument("--out", default=str(ROOT / "research" / "history_miner.json"))
    ap.add_argument("--top", type=int, default=8)
    a = ap.parse_args(argv)
    t0 = time.time()
    print("[mine] DB 로드·피처·정책 계산", flush=True)
    syms = load(a.min_days)
    nbars = sum(len(s["ts"]) for s in syms.values())

    dates = sorted({d for S in syms.values() for d in S["daystr"]})
    didx = {d: i for i, d in enumerate(dates)}
    for S in syms.values():
        S["dayid"] = np.array([didx[d] for d in S["daystr"]], dtype=np.int32)
    total_days = len(dates)
    day_split = int(round(total_days * 0.6))
    print(f"[mine] 달력 {dates[0]} ~ {dates[-1]} ({total_days}일) → IS {day_split}일 / OOS {total_days-day_split}일",
          flush=True)

    y5 = np.concatenate([s["y5"] for s in syms.values()])
    y10 = np.concatenate([s["y10"] for s in syms.values()])
    day_all = np.concatenate([s["dayid"] for s in syms.values()])
    is_m = day_all < day_split
    base = dict(n=nbars, days=total_days, symbols=len(syms),
                y5=float(np.nanmean(y5) * 100), y10=float(np.nanmean(y10) * 100),
                y5_is=float(np.nanmean(y5[is_m]) * 100), y5_oos=float(np.nanmean(y5[~is_m]) * 100))
    for p in POLICIES:
        v = np.concatenate([s["net_" + p] for s in syms.values()])
        base["net_" + p] = float(np.nanmean(v))
        base["win_" + p] = float(np.nanmean(v > 0) * 100)
        base["net_is_" + p] = float(np.nanmean(v[is_m]))
        base["net_oos_" + p] = float(np.nanmean(v[~is_m]))
    print(f"[mine] 기준선 +5%(30분) {base['y5']:.2f}% · +10%(60분) {base['y10']:.2f}% | "
          + " | ".join(f"{p} {base['net_'+p]:+.3f}%(승 {base['win_'+p]:.1f}%)" for p in POLICIES), flush=True)

    # ── 지문: IS 분위 경계, IS/OOS 양쪽 +5% 도달률
    rng = np.random.default_rng(20261118)
    samp = {}
    for f in FEATS:
        parts = []
        for S in syms.values():
            arr = S["F"][f]
            ok = np.isfinite(arr) & np.isfinite(S["net_" + PRIMARY])
            ii = np.flatnonzero(ok)
            if ii.size:
                parts.append(arr[ii[rng.random(ii.size) < 0.15]].astype(np.float64))
        samp[f] = np.concatenate(parts) if parts else np.array([])

    def rate(sel_feat, lo, hi, is_only, label):
        num = den = 0.0
        for S in syms.values():
            arr = S["F"][sel_feat]
            sel = np.isfinite(arr) & np.isfinite(S["net_" + PRIMARY]) & ((S["dayid"] < day_split) == is_only)
            sel &= (arr >= lo) & (arr < hi)
            if sel.any():
                num += float(S[label][sel].sum()); den += float(sel.sum())
        return (num / den * 100) if den > 0 else float("nan")

    fingerprint = []
    for f in FEATS:
        v = samp[f]
        if v.size < 1000:
            continue
        qs = np.percentile(v, [5, 10, 25, 50, 75, 90, 95])
        segs = [(-np.inf, qs[1], "P0-10"), (qs[1], qs[2], "P10-25"), (qs[2], qs[3], "P25-50"),
                (qs[3], qs[4], "P50-75"), (qs[4], qs[5], "P75-90"), (qs[5], np.inf, "P90-100")]
        rows = []
        for lo, hi, tag in segs:
            rows.append(dict(bucket=tag, rng=[float(lo) if np.isfinite(lo) else None,
                                              float(hi) if np.isfinite(hi) else None],
                             y5_is=rate(f, lo, hi, True, "y5"), y5_oos=rate(f, lo, hi, False, "y5")))
        best = max(rows, key=lambda r: r["y5_is"] if np.isfinite(r["y5_is"]) else -1)
        fingerprint.append(dict(feat=f, feat_kr=FEAT_KR[f], base_is=base["y5_is"], base_oos=base["y5_oos"],
                                best=best, rows=rows))
    fingerprint.sort(key=lambda r: -(r["best"]["y5_is"] or 0))
    print("[mine] 지문 상위:", [(r["feat"], round(r["best"]["y5_is"], 2), r["best"]["bucket"]) for r in fingerprint[:6]],
          flush=True)

    # ── 조건 라이브러리: 유리한 방향 + 그 방향의 분위 임계
    conds = []
    for r in fingerprint[:12]:
        f = r["feat"]; v = samp[f]
        if v.size < 1000:
            continue
        qs = np.percentile(v, [5, 10, 25, 50, 75, 90, 95])
        upper = r["best"]["bucket"] in ("P75-90", "P90-100")
        cand = [(f, "ge", float(q)) for q in (qs[4], qs[5], qs[6])] if upper else \
               [(f, "le", float(q)) for q in (qs[2], qs[1], qs[0])]
        for c in cand:
            sel = float(((v >= c[2]) if c[1] == "ge" else (v <= c[2])).mean())
            if 0.005 <= sel <= 0.35:          # 너무 넓거나 너무 좁은 조건 제외
                conds.append(c)
    conds = list(dict.fromkeys(conds))

    singles = []
    for c in conds:
        st = summ(eval_rule(syms, [c], day_split), day_split, total_days)
        if st and st["n"] >= 300:
            singles.append(([c], st))
    singles.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
    print(f"[mine] 단일 조건 {len(conds)}개 → 표본 300+ {len(singles)}개", flush=True)

    pairs = []
    top = singles[:a.top]
    for i in range(len(top)):
        for j in range(i + 1, len(top)):
            cs = top[i][0] + top[j][0]
            st = summ(eval_rule(syms, cs, day_split), day_split, total_days)
            if st and st["n"] >= 200:
                pairs.append((cs, st))
    pairs.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
    print(f"[mine] 조합 후보 {len(pairs)}개", flush=True)

    passed, failed = [], []
    for cs, st in singles + pairs:
        ok_is = st.get("n_is", 0) >= 100 and st.get("avg_is", -9) > 0
        ok_oos = st.get("n_oos", 0) >= 60 and st.get("avg_oos", -9) > 0
        ok_bk = st["bucket_pos"] >= 4
        pos_pol = sum(1 for p in POLICIES if st.get("avg_" + p, -9) > 0)
        ok_multi = pos_pol >= 3
        rec = dict(rule=[f"{f} {op} {thr:.4f}" for f, op, thr in cs],
                   **{k: v for k, v in st.items() if k != "buckets"})
        rec["gross"] = st["avg"] + COST
        rec["buckets"] = st["buckets"]
        rec["pos_pol"] = pos_pol
        rec["pos_pol_names"] = [p for p in POLICIES if st.get("avg_" + p, -9) > 0]
        if ok_is and ok_oos and ok_bk and ok_multi:
            passed.append(rec)
        else:
            why = []
            if not ok_is: why.append("IS 기대≤0/표본부족")
            if not ok_oos: why.append("OOS 기대≤0/표본부족")
            if not ok_bk: why.append(f"버킷 {st['bucket_pos']}/5")
            if not ok_multi: why.append(f"정책 부호 {pos_pol}/5")
            rec["why"] = ", ".join(why)
            failed.append(rec)
    passed.sort(key=lambda r: -r["avg_oos"])

    out = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               db=str(DB.relative_to(ROOT)), bars=int(nbars), symbols=len(syms),
               days=total_days, is_days=day_split, oos_days=total_days - day_split,
               date_range=[dates[0], dates[-1]], cost=COST,
               policies={k: dict(**v) for k, v in POLICIES.items()}, primary=PRIMARY,
               baseline=base, fingerprint=fingerprint, passed=passed[:15], failed=failed[:20])
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print(f"\n[mine] 통과 {len(passed)} / 탈락 {len(failed)} → {a.out} ({time.time()-t0:.0f}s)")
    for r in passed[:8]:
        print(f"  PASS {' & '.join(r['rule'])} n={r['n']} avg={r['avg']:+.3f}% win={r['win']:.1f}% "
              f"IS={r['avg_is']:+.3f} OOS={r['avg_oos']:+.3f} bk={r['bucket_pos']}/5 y5={r['y5']:.2f}%")
    for r in failed[:5]:
        print(f"  FAIL {' & '.join(r['rule'])} n={r['n']} avg={r['avg']:+.3f}% ({r['why']})")


if __name__ == "__main__":
    main()
