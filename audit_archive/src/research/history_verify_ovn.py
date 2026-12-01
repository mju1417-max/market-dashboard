#!/usr/bin/env python3
"""history_verify_ovn.py — '종가 매수 → 다음날 시가 매도'(오버나이트) 규칙 독립 재계산 검증

history_daily_surge.py 가 찾은 한국시장 오버나이트 규칙이 실제로 재현되는지,
데이터 인공물(상한가 종가 매수 불가, 유동성 부족, 소수 이상치 의존) 없이 성립하는지 확인한다.

규칙(예): 전일 거래량 ≥ 20일평균 × 1.7  &  20일 수익률 ≥ +18%  → 종가 매수, 다음날 시가 매도
검증 항목
  · 원수익률 평균/중앙값/승률/t값, 연도별
  · 상한가 근접일(+25% 이상) 제외 시
  · 거래대금 하위 제외(유동성) 시
  · 상위 이상치 1% 제거 시
"""
from __future__ import annotations

import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))
import history_daily_lab as hl  # noqa: E402

KST = timezone(timedelta(hours=9))
COST = 0.41


def rmean_prev(a, k):
    """직전 k일 평균(당일 제외)."""
    from numpy.lib.stride_tricks import sliding_window_view
    n = len(a)
    out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).mean(axis=1)[:n - k]
    return out


def collect(syms):
    recs = []
    for sym, s in syms.items():
        o, c, v, d = s["o"], s["c"], s["v"], s["d"]
        n = len(c)
        if n < 300:
            continue
        v20 = rmean_prev(v, 20)
        with np.errstate(divide="ignore", invalid="ignore"):
            r20 = np.full(n, np.nan)
            r20[20:] = c[20:] / c[:-20] - 1
            r1 = np.full(n, np.nan)
            r1[1:] = c[1:] / c[:-1] - 1
            ovn = np.full(n, np.nan)
            ovn[:n - 1] = (o[1:] / c[:-1] - 1) * 100          # 종가 → 다음날 시가 (%)
        vr = v / v20
        for i in range(260, n - 1):
            if not np.isfinite(ovn[i]) or not np.isfinite(vr[i]) or not np.isfinite(r20[i]):
                continue
            recs.append((sym, d[i], float(r20[i]), float(vr[i]),
                         float(r1[i]) if np.isfinite(r1[i]) else 0.0,
                         float(ovn[i]), float(v[i] * c[i] / 1e8)))   # 거래대금(억원)
    return recs


def stat(arr, label):
    arr = np.asarray(arr, dtype=np.float64)
    if arr.size == 0:
        return None
    t = arr.mean() / (arr.std(ddof=1) / np.sqrt(arr.size)) if arr.size > 2 and arr.std() > 0 else 0.0
    return dict(label=label, n=int(arr.size), avg=float(arr.mean()), med=float(np.median(arr)),
                win=float((arr > 0).mean() * 100), t=float(t))


def main():
    syms = hl.load_market("KR")
    recs = collect(syms)
    print(f"[verify] 한국 표본 {len(recs):,}일 · 종목 {len(syms)}", flush=True)
    r20 = np.array([r[2] for r in recs])
    vr = np.array([r[3] for r in recs])
    r1 = np.array([r[4] for r in recs])
    ovn = np.array([r[5] for r in recs])
    tv = np.array([r[6] for r in recs])
    yr = np.array([r[1][:4] for r in recs])

    out = {}
    base = stat(ovn - COST, "전체(비용후)")
    out["baseline"] = base
    print(" 기준선:", base, flush=True)

    # 발견된 규칙 재현
    tests = {
        "A 거래량1.7배 & 20일+18%": (vr >= 1.7) & (r20 >= 0.18),
        "B 거래량1.7배 & 50일선+15.8%": None,      # 아래에서 따로
        "C 전일+3.3% & 200일선+37.8%": None,
        "D 거래량1.7배 & 20일+10%": (vr >= 1.7) & (r20 >= 0.10),
        "E 거래량1.7배 & 20일+30%": (vr >= 1.7) & (r20 >= 0.30),
    }
    res = {}
    for name, m in tests.items():
        if m is None:
            continue
        sub = ovn[m]
        sub_net = sub - COST
        rows = dict(raw=stat(sub, "원수익률 %"), net=stat(sub_net, "비용후 %"))
        # 연도별
        rows["by_year"] = {}
        for y in sorted(set(yr[m])):
            mm = m & (yr == y)
            rows["by_year"][y] = stat(ovn[mm] - COST, y)
        # 상한가 근접일(전일 +25% 이상) 제외
        rows["ex_limitup"] = stat(ovn[m & (r1 < 0.20)] - COST, "전일 +20% 미만만")
        # 유동성: 거래대금 20억 이상만
        rows["ex_illiquid"] = stat(ovn[m & (tv >= 20)] - COST, "거래대금 20억+")
        # 이상치 1% 제거(상·하위 0.5%씩)
        s = np.sort(sub)
        lo, hi = np.percentile(s, [0.5, 99.5])
        rows["trim"] = stat(s[(s >= lo) & (s <= hi)] - COST, "상하위 0.5% 절단")
        res[name] = rows
        print(f"\n[{name}] n={rows['net']['n']:,} 원수익률 {rows['raw']['avg']:+.3f}%(중앙 {rows['raw']['med']:+.3f}% 승률 {rows['raw']['win']:.1f}%) "
              f"→ 비용후 {rows['net']['avg']:+.3f}% (t={rows['net']['t']:.1f})", flush=True)
        for k in ("ex_limitup", "ex_illiquid", "trim"):
            r = rows[k]
            print(f"    {r['label']}: n={r['n']:,} {r['avg']:+.3f}% t={r['t']:.1f}", flush=True)
        print("    연도별:", {y: (v["n"], round(v["avg"], 3)) for y, v in rows["by_year"].items()}, flush=True)

    # 50일선 규칙 / 200일선 규칙은 피처 필요 → 별도 계산
    extra = defaultdict(list)
    for sym, s in syms.items():
        o, c, v, d = s["o"], s["c"], s["v"], s["d"]
        n = len(c)
        if n < 300:
            continue
        F = s.get("F")
        if F is None:
            hl.features(s); F = s["F"]
        with np.errstate(divide="ignore", invalid="ignore"):
            ovn_i = np.full(n, np.nan); ovn_i[:n - 1] = (o[1:] / c[:-1] - 1) * 100
        m1 = (F["vratio"] >= 1.7) & (F["dist_ma50"] >= 15.8)
        m2 = (F["r1"] >= 0.0334) & (F["dist_ma200"] >= 37.8)
        for i in np.flatnonzero((m1 | m2)[260:n - 1]) + 260:
            if not np.isfinite(ovn_i[i]):
                continue
            if m1[i]:
                extra["B 거래량1.7배 & 50일선+15.8%"].append((ovn_i[i], F["r1"][i]))
            if m2[i]:
                extra["C 전일+3.3% & 200일선+37.8%"].append((ovn_i[i], F["r1"][i]))
    for name, rows in extra.items():
        a = np.array([x[0] for x in rows]); r1s = np.array([x[1] for x in rows])
        r = dict(net=stat(a - COST, "비용후"),
                 ex_limitup=stat(a[r1s < 0.20] - COST, "전일+20% 미만"),
                 ex_illiquid=None, trim=None,
                 by_year={})
        res[name] = r
        print(f"\n[{name}] n={r['net']['n']:,} 원수익률 {a.mean():+.3f}% → 비용후 {r['net']['avg']:+.3f}% "
              f"(t={r['net']['t']:.1f}, 중앙 {np.median(a-COST):+.3f}%) | 상한가근접 제외 {r['ex_limitup']['avg']:+.3f}%",
              flush=True)

    Path(ROOT / "research" / "history_verify_ovn.json").write_text(
        json.dumps({k: v for k, v in res.items()}, ensure_ascii=False, indent=1, default=str))
    print("\n[verify] research/history_verify_ovn.json 저장")


if __name__ == "__main__":
    main()
