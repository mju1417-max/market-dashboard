#!/usr/bin/env python3
"""쟁점1·2 — 한국 쌍끌이: 거래목록 1:1 대조 + 통일 규칙 α 재계산 + CI 분리 (읽기 전용)

- lab/verify 거래를 (심볼, 진입일) 기준으로 매칭해 누락·중복·청산 차이를 센다.
- 기준선 후보:
  (a) lab 방식  : liq = close*mean(close*vol) >= 3억  (차원 오류: 사실상 필터 없음)
  (b) 올바른 방식: mean(close*vol) >= 3억
  (c) 필터 없음
- 10일 보유 D+1 시가 진입 기준선을 날짜별로 만들고, 거래집합×기준선 조합의 OOS α를 계산.
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import sqlite3

ROOT = Path("<WORKSPACE>/research")
OUT = ROOT / ".reval_20261118"
COST = 0.41


def load_bars():
    con = sqlite3.connect(f"file:{ROOT/'kr_alpha.db'}?mode=ro", uri=True)
    df = pd.read_sql_query("SELECT symbol,date,open,high,low,close,volume FROM daily ORDER BY symbol,date", con)
    uni = pd.read_sql_query("SELECT symbol,name FROM universe", con)
    con.close()
    return df, dict(zip(uni.symbol, uni.name))


def bench_series(df, use_filter, H=10):
    """D+1 시가 진입 → D+H 종가 청산, 날짜별 전 종목 동일가중 평균(비용 전)."""
    acc = defaultdict(lambda: [0.0, 0])
    liq_pass = 0
    liq_all = 0
    for sym, g in df.groupby("symbol", sort=False):
        o = g["open"].to_numpy(float); c = g["close"].to_numpy(float)
        v = g["volume"].to_numpy(float); d = g["date"].to_numpy()
        n = len(c)
        dv20 = pd.Series(c * v).rolling(20).mean().to_numpy(float)
        wrong_liq = c * dv20            # lab 차원 오류 필터
        for t in range(1, n - H):
            if not (np.isfinite(o[t]) and o[t] > 0 and np.isfinite(c[t + H - 1])):
                continue
            liq_all += 1
            if use_filter == "lab":
                if not (np.isfinite(wrong_liq[t]) and wrong_liq[t] >= 3e8):
                    continue
            elif use_filter == "dv":
                if not (np.isfinite(dv20[t]) and dv20[t] >= 3e8):
                    continue
            liq_pass += 1
            r = (c[t + H - 1] / o[t] - 1) * 100
            a = acc[d[t]]; a[0] += r; a[1] += 1
    ser = {k: v[0] / v[1] for k, v in acc.items() if v[1]}
    return ser, liq_pass, liq_all


def block_boot(x, block=5, iters=4000, seed=7):
    x = np.asarray(x, float); n = len(x)
    if n < 5:
        return None
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    out = np.empty(iters)
    for k in range(iters):
        st = rng.integers(0, max(1, n - block), nb)
        idx = (st[:, None] + np.arange(block)[None, :]).ravel()[:n]
        out[k] = x[idx].mean()
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]


def main():
    lab = json.loads((OUT / "krsup_lab_trades.json").read_text())
    ver = json.loads((OUT / "krsup_verify_trades.json").read_text())
    split = lab["split_date"]
    lt = [t for t in lab["trades"]["KR_DUAL_STRONG"]]
    vt = ver["trades"]
    print(f"split={split} lab_n={len(lt)} ver_n={len(vt)}")

    # ── 1:1 매칭 ──
    def key(t): return (t["sym"], t["entry_date"])
    lk = defaultdict(list); vk = defaultdict(list)
    for t in lt: lk[key(t)].append(t)
    for t in vt: vk[key(t)].append(t)
    common = set(lk) & set(vk)
    only_lab = set(lk) - set(vk)
    only_ver = set(vk) - set(lk)
    # 중복 키
    dup_lab = {k: len(v) for k, v in lk.items() if len(v) > 1}
    dup_ver = {k: len(v) for k, v in vk.items() if len(v) > 1}
    # 같은 키에서 청산일·손익 차이
    exit_diff = []
    for k in common:
        a, b = lk[k][0], vk[k][0]
        if a["exit_date"] != b["exit_date"] or abs(a["gross"] - b["gross"]) > 1e-6:
            exit_diff.append((k, a["exit_date"], b["exit_date"], round(a["gross"], 3), round(b["gross"], 3)))
    print(f"공통키 {len(common)} / lab만 {len(only_lab)} / verify만 {len(only_ver)} / 청산·손익 차이 {len(exit_diff)}")

    # 청산이 다른 공통키의 차이 원인(손절 여부)
    print("exit_diff sample", exit_diff[:8])

    # ── 통일 α ──
    df, names = load_bars()
    bench = {}
    for mode in ("lab", "dv", "none"):
        b, p, a = bench_series(df, mode)
        bench[mode] = b
        print(f"bench[{mode}] 날짜 {len(b)} · 통과 표본 {p:,}/{a:,} ({p/a*100:.1f}%)")

    def alpha(trades, bmode, label):
        rows = []
        for t in trades:
            b = bench[bmode].get(t["entry_date"])
            if b is None or not np.isfinite(b):
                continue
            net = t["gross"] - COST
            rows.append((t["entry_date"], t["sym"], net, b - COST, net - (b - COST)))
        r = pd.DataFrame(rows, columns=["d", "sym", "net", "bench", "ex"])
        oos = r["d"] >= split
        is_ = ~oos
        out = dict(label=label, n=len(r), n_oos=int(oos.sum()),
                   avg=round(float(r["net"].mean()), 3),
                   avg_is=round(float(r.loc[is_, "net"].mean()), 3),
                   avg_oos=round(float(r.loc[oos, "net"].mean()), 3),
                   bench=round(float(r["bench"].mean()), 3),
                   bench_is=round(float(r.loc[is_, "bench"].mean()), 3),
                   bench_oos=round(float(r.loc[oos, "bench"].mean()), 3),
                   alpha=round(float(r["ex"].mean()), 3),
                   alpha_is=round(float(r.loc[is_, "ex"].mean()), 3),
                   alpha_oos=round(float(r.loc[oos, "ex"].mean()), 3),
                   ci_full=block_boot(r["ex"].to_numpy()),
                   ci_oos=block_boot(r.loc[oos, "ex"].to_numpy()))
        print(f"[{label}] n={out['n']} OOS n={out['n_oos']} avgOOS={out['avg_oos']} benchOOS={out['bench_oos']} "
              f"α={out['alpha']} αIS={out['alpha_is']} αOOS={out['alpha_oos']} CI_full={out['ci_full']} CI_oos={out['ci_oos']}")
        return out

    res = {}
    res["lab_dv"] = alpha(lt, "dv", "lab trades + 올바른 유동성 기준선")
    res["lab_labbench"] = alpha(lt, "lab", "lab trades + lab 기준선(차원오류)")
    res["lab_none"] = alpha(lt, "none", "lab trades + 무필터 기준선")
    res["ver_dv"] = alpha(vt, "dv", "verify trades + 올바른 유동성 기준선")
    res["ver_labbench"] = alpha(vt, "lab", "verify trades + lab 기준선(차원오류)")
    # 공통 거래만
    common_trades = [lk[k][0] for k in common]
    res["common_dv"] = alpha(common_trades, "dv", "공통 거래만 + 올바른 기준선")

    summary = dict(split=split, match=dict(common=len(common), only_lab=len(only_lab), only_verify=len(only_ver),
                                          dup_lab=len(dup_lab), dup_verify=len(dup_ver), exit_diff=len(exit_diff)),
                   only_lab_sample=sorted(only_lab)[:15], only_ver_sample=sorted(only_ver)[:15],
                   exit_diff_sample=exit_diff[:15], alpha=res,
                   bench_rows={k: len(v) for k, v in bench.items()})
    (OUT / "krsup_alpha_compare.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    print(json.dumps(summary["match"], ensure_ascii=False))


if __name__ == "__main__":
    main()
