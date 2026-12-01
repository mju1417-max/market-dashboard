#!/usr/bin/env python3
"""쟁점2·3·4 — 미국 듀얼 모멘텀 재검증 (읽기 전용)

1) lab DM_12M 월별 원자료(23개월, OOS 13개월) 전부 출력 — 편입종목·회전율·α
2) 절대모멘텀 필터 발동 여부(개월별 제거 종목 수)
3) 12-2 모멘텀(최근 1개월 제외) vs 12개월
4) 분할 보정: lab 보정 / 무보정(raw) / yfinance 확인분만 — α 변화
5) SPY·QQQ·동일가중 벤치마크 비교, 베타
6) 슬리피지 0.1/0.2% 편도 적용 시 성과·MDD, 동시보유·회전율
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import sqlite3

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402

OUT = ROOT / ".reval_20261118"
COST = 0.10


def load_raw_us():
    """lab.load_daily와 같은 필터, 분할보정만 생략."""
    conn = sqlite3.connect(f"file:{ROOT/'history_data.db'}?mode=ro", uri=True)
    dates = [r[0] for r in conn.execute("SELECT DISTINCT date FROM daily WHERE market='US' ORDER BY date")]
    dcode = {d: i for i, d in enumerate(dates)}
    raw = {}
    for sym, name, d, o, h, l, c, v in conn.execute(
            "SELECT symbol,name,date,open,high,low,close,volume FROM daily WHERE market='US' ORDER BY symbol,date"):
        if None in (o, h, l, c, v):
            continue
        o, h, l, c, v = float(o), float(h), float(l), float(c), float(v)
        if o <= 0 or c <= 0:
            continue
        s = raw.setdefault(sym, dict(name=name, di=[], o=[], h=[], l=[], c=[], v=[]))
        s["di"].append(dcode[d]); s["o"].append(o); s["h"].append(h); s["l"].append(l); s["c"].append(c); s["v"].append(v)
    conn.close()
    out = {}
    for sym, s in raw.items():
        if len(s["c"]) < 60:
            continue
        c = np.array(s["c"], np.float64)
        if np.median(c) < 1.0:
            continue
        out[sym] = dict(name=s["name"], di=np.array(s["di"], np.int32), o=np.array(s["o"]), h=np.array(s["h"]),
                        l=np.array(s["l"]), c=c, v=np.array(s["v"]), nsplit=0)
    return out, dates


def prep(syms, nd):
    for sym, s in syms.items():
        s["sym"] = sym
        pos = np.full(nd, -1, np.int32)
        pos[s["di"]] = np.arange(len(s["di"]), dtype=np.int32)
        s["pos"] = pos
        s["dv20"] = L.rmean(s["c"] * s["v"], 20)


def momentum(syms, dates, look=252, skip=0, top=0.10, cap=50, absf=True):
    nd = len(dates)
    ml = {}
    for i, d in enumerate(dates):
        ml[d[:7]] = i
    reb = [i for i in ml.values() if i >= look + skip + 1 and i < nd - 1]
    recs = []
    prev = set()
    for k in range(len(reb) - 1):
        dk, nxt = reb[k], reb[k + 1]
        cands = []
        for sym, s in syms.items():
            p = s["pos"]; j = int(p[dk]); j2 = int(p[nxt])
            if j < 0 or j2 < 0 or j2 <= j + 1 or j - look - skip < 0:
                continue
            if not (np.isfinite(s["dv20"][j]) and s["dv20"][j] >= 5e5):
                continue
            c0 = s["c"][j - look - skip]; c1 = s["c"][j - skip]
            if not (np.isfinite(c0) and c0 > 0):
                continue
            cands.append((c1 / c0 - 1, sym, j, j2))
        if len(cands) < 40:
            continue
        cands.sort(key=lambda x: -x[0])
        kk = min(cap, max(3, int(len(cands) * top)))
        topk = cands[:kk]
        neg = sum(1 for p in topk if p[0] <= 0)
        pick = [p for p in topk if p[0] > 0] if absf else topk
        def r_of(lst):
            vals = [(syms[sy]["c"][j2] / syms[sy]["o"][j + 1] - 1) * 100 for _r, sy, j, j2 in lst
                    if syms[sy]["o"][j + 1] > 0]
            return float(np.mean(vals)) if vals else np.nan
        bench = r_of(cands)
        if not pick:
            recs.append(dict(d=dates[dk], n=0, gross=0.0, ret=0.0, bench=bench, turnover=1.0, removed=neg,
                             picks=[], n_cand=len(cands)))
            prev = set()
            continue
        gross = r_of(pick)
        hold = {p[1] for p in pick}
        to = 1 - len(hold & prev) / max(len(hold), 1)
        recs.append(dict(d=dates[dk], n=len(pick), gross=gross, ret=gross - COST * to, bench=bench, turnover=to,
                         removed=neg, picks=[p[1] for p in pick], n_cand=len(cands), kk=kk))
        prev = hold
    return recs


def summarize(recs, split, label, slip=0.0):
    ret0 = np.array([r["gross"] for r in recs], float)
    to = np.array([r["turnover"] for r in recs], float)
    ret = ret0 - (COST + 2 * slip) * to
    bm = np.array([r["bench"] for r in recs], float)
    ds = [r["d"] for r in recs]
    ism = np.array([d < split for d in ds])
    ex = ret - bm
    eq = np.cumprod(1 + ret / 100)
    peak = np.maximum.accumulate(eq)
    res = dict(label=label, n=len(ret), avg=round(float(ret.mean()), 3),
               avg_is=round(float(ret[ism].mean()), 3), avg_oos=round(float(ret[~ism].mean()), 3),
               alpha=round(float(ex.mean()), 3), alpha_is=round(float(ex[ism].mean()), 3),
               alpha_oos=round(float(ex[~ism].mean()), 3),
               alpha_ci_full=L.bootstrap_ci(ex),
               alpha_ci_oos=L.bootstrap_ci(ex[~ism], block=3),
               t_full=round(float(ex.mean() / (ex.std(ddof=1) / np.sqrt(len(ex)))), 2),
               t_oos=round(float(ex[~ism].mean() / (ex[~ism].std(ddof=1) / np.sqrt((~ism).sum()))), 2),
               ex_std=round(float(ex.std(ddof=1)), 2),
               win=round(float((ret > 0).mean() * 100), 1),
               cagr=round(float((eq[-1] ** (12.0 / len(ret)) - 1) * 100), 1),
               mdd=round(float(((peak - eq) / peak).max() * 100), 1),
               turnover=round(float(to.mean()), 3), nhold=round(float(np.mean([r["n"] for r in recs])), 1),
               removed_total=int(sum(r.get("removed", 0) for r in recs)),
               months_with_filter=[r["d"] for r in recs if r.get("removed", 0) > 0],
               ci_lo=round(float(ex[~ism].mean() - 1.782 * ex[~ism].std(ddof=1) / np.sqrt((~ism).sum())), 3),
               ci_hi=round(float(ex[~ism].mean() + 1.782 * ex[~ism].std(ddof=1) / np.sqrt((~ism).sum())), 3))
    return res, ret, bm, ds, ism


def main():
    lab_syms, dates = L.load_daily("US")
    raw_syms, _ = load_raw_us()
    nd = len(dates)
    split = dates[int(nd * 0.6)]
    print(f"US 종목 lab {len(lab_syms)} / raw {len(raw_syms)} · 날짜 {nd} · split {split}")
    prep(lab_syms, nd); prep(raw_syms, nd)

    out = dict(split=split, dates=[dates[0], dates[-1]], variants={}, monthly=None)

    # 기준 재현(lab 보정)
    recs_lab = momentum(lab_syms, dates)
    s_lab, ret, bm, ds, ism = summarize(recs_lab, split, "lab보정(재현)")
    out["variants"]["lab"] = s_lab
    print(s_lab)

    # 무보정
    recs_raw = momentum(raw_syms, dates)
    s_raw, ret_raw, bm_raw, ds_raw, ism_raw = summarize(recs_raw, split, "무보정(raw, 이미 수정주가)")
    out["variants"]["raw"] = s_raw
    print(s_raw)

    # 12-2 모멘텀 (최근 1개월 제외)
    for base, syms, tag in (("raw", raw_syms, "raw"), ("lab", lab_syms, "lab")):
        recs122 = momentum(syms, dates, look=252, skip=20)
        s122, *_ = summarize(recs122, split, f"12-2 모멘텀({tag})")
        out["variants"][f"mom12_2_{tag}"] = s122
        print(s122)

    # 슬리피지
    for slip in (0.001, 0.002):
        s_slip, *_ = summarize(recs_raw, split, f"raw+편도슬리피지{slip*100:.1f}%", slip=slip)
        out["variants"][f"raw_slip{slip*1000:.0f}"] = s_slip
        print(s_slip)

    # 월별 원자료 (raw 기준; lab도 저장)
    for tag, recs in (("raw", recs_raw), ("lab", recs_lab)):
        out[f"monthly_{tag}"] = [dict(d=r["d"], n=r["n"], gross=round(r["gross"], 3), bench=round(r["bench"], 3),
                                      ret=round(r["gross"] - COST * r["turnover"], 3),
                                      alpha=round((r["gross"] - COST * r["turnover"]) - r["bench"], 3),
                                      turnover=round(r["turnover"], 3), removed=r.get("removed", 0),
                                      n_cand=r.get("n_cand"), picks=r.get("picks")) for r in recs]

    # SPY/QQQ 벤치마크
    import yfinance as yf
    px = yf.download(["SPY", "QQQ", "RSP"], start="2024-10-01", end="2026-11-19", progress=False, auto_adjust=True)["Close"]
    px = px.dropna(how="all")
    mret = {}
    for c in px.columns:
        ser = px[c].dropna()
        m = ser.groupby([ser.index.year, ser.index.month]).last()
        mret[str(c)] = m
    # 전략 월수익률과 같은 월말 기준으로 맞추기
    def align(sym):
        ser = mret[sym]
        vals = {}
        for (y, mm), v in ser.items():
            vals[f"{y:04d}-{mm:02d}"] = v
        return vals
    bench_rows = []
    for r in recs_raw:
        d = r["d"]
        key = d[:7]
        row = dict(d=d, ret=r["gross"] - COST * r["turnover"], ew=r["bench"])
        for sym in ("SPY", "QQQ", "RSP"):
            v = align(sym)
            prev_key = None
            ks = sorted(v)
            i = ks.index(key) if key in ks else None
            if i is not None and i > 0:
                row[sym] = (v[key] / v[ks[i - 1]] - 1) * 100
        bench_rows.append(row)
    bdf = pd.DataFrame(bench_rows).dropna(subset=["SPY"])
    out["bench"] = {}
    for b in ("SPY", "QQQ", "RSP"):
        if b in bdf:
            ex = bdf["ret"] - bdf[b]
            oos = bdf["d"] >= split
            beta = float(np.cov(bdf["ret"], bdf[b])[0, 1] / np.var(bdf[b], ddof=1))
            out["bench"][b] = dict(months=len(bdf), mean_strat=round(float(bdf["ret"].mean()), 3),
                                   mean_bench=round(float(bdf[b].mean()), 3),
                                   alpha=round(float(ex.mean()), 3),
                                   alpha_oos=round(float(ex[oos].mean()), 3), beta=round(beta, 2))
            print(b, out["bench"][b])
    out["bench_rows"] = bdf.round(3).to_dict("records")

    (OUT / "us_momentum.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print("saved")


if __name__ == "__main__":
    main()
