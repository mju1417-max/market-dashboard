#!/usr/bin/env python3
"""3차 재검증 B — 미국 '무보정 DB'의 정합성: auto_adjust 근거 + 기업행위 대조 (읽기 전용)

1) yfinance dividends(STOCK SPLITS 포함)를 242건 플래그 종목에 대해 수집
2) 242건을 분할 / 배당락 / 기업행위 없음 으로 분류
3) DB 가 '수정주가'인지 코드·실측 양쪽으로 확인 (raw vs adjusted 대조)
4) 23개월·OOS 13개월 무보정 월별 α 원자료 + t·CI 재계산
"""
import json
import sqlite3
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402
sys.path.insert(0, str(ROOT / ".reval_20261118"))
import s5_us_momentum as S5  # noqa: E402

OUT = ROOT / ".reval3_20261118"
SRC = ROOT / ".reval_20261118"
START, END = "2023-11-01", "2026-11-18"


def fetch_actions(symbols):
    import yfinance as yf
    got = {}
    B = 40
    for i in range(0, len(symbols), B):
        chunk = symbols[i:i + B]
        try:
            df = yf.download(chunk, start=START, end=END, interval="1d", group_by="ticker",
                             auto_adjust=False, actions=True, threads=False, progress=False)
        except Exception as e:
            print("batch err", e, chunk[:3])
            df = None
        for s in chunk:
            rows = []
            try:
                sub = df[s] if (df is not None and isinstance(df.columns, pd.MultiIndex)) else df
                sub = sub.dropna(how="all")
                for dt, r in sub.iterrows():
                    sp = float(r.get("Stock Splits", 0) or 0)
                    dv = float(r.get("Dividends", 0) or 0)
                    if sp or dv:
                        rows.append([dt.strftime("%Y-%m-%d"), sp, round(dv, 4)])
            except Exception:
                rows = []
            got[s] = rows
        time.sleep(0.6)
        print(f"actions {min(i+B,len(symbols))}/{len(symbols)}", flush=True)
    return got


def classify(flag_rows, actions):
    from datetime import date

    def d(s):
        y, m, dd = map(int, s.split("-"))
        return date(y, m, dd)

    out = []
    for r in flag_rows:
        sym, dt, pct, ratio = r[0], r[2], r[3], r[4]
        acts = actions.get(sym, [])
        split_hit, div_hit = None, None
        for a in acts:
            ad = d(a[0])
            if abs((ad - d(dt)).days) <= 20 and a[1]:
                v = float(a[1])
                if abs(v / ratio - 1) <= 0.05 or abs((1 / v) / ratio - 1) <= 0.05:
                    split_hit = a
            if abs((ad - d(dt)).days) <= 5 and a[2]:
                div_hit = a
        if split_hit:
            verdict = "실제 분할(확인)"
        elif div_hit:
            verdict = "배당락(확인)"
        else:
            verdict = "기업행위 없음"
        out.append(dict(symbol=sym, name=r[1], date=dt, jump_pct=pct, implied_ratio=ratio,
                        split=split_hit, dividend=div_hit, verdict=verdict))
    return out


def db_series(sym):
    con = sqlite3.connect(f"file:{ROOT/'history_data.db'}?mode=ro", uri=True)
    rows = con.execute("SELECT date,open,high,low,close,volume FROM daily WHERE symbol=? AND market='US' ORDER BY date", (sym,)).fetchall()
    con.close()
    return pd.DataFrame(rows, columns=["date", "o", "h", "l", "c", "v"]).set_index("date")


def main():
    flags = json.loads((SRC / "split_flags.json").read_text())
    yfsplit = json.loads((SRC / "yf_splits.json").read_text())
    us_flags = flags["US"]
    syms = sorted({r[0] for r in us_flags})
    print("flagged", len(us_flags), "symbols", len(syms))

    ap = OUT / "us_actions.json"
    if ap.exists():
        actions = json.loads(ap.read_text())
    else:
        actions = fetch_actions(syms)
        ap.write_text(json.dumps(actions, ensure_ascii=False, indent=1))

    cls = classify(us_flags, actions)
    from collections import Counter
    print(Counter(r["verdict"] for r in cls))
    OUT.joinpath("b_split_class.json").write_text(json.dumps(cls, ensure_ascii=False, indent=1))

    # ── DB 조정 여부 실측: DB 내부 분할일의 '점프'
    inside = []
    for sym, sp in yfsplit.items():
        for sd, factor in sp:
            if "2023-11-20" <= sd <= "2026-11-17":
                inside.append((sym, sd, float(factor)))
    rows = []
    for sym, sd, f in inside:
        df = db_series(sym) if sym in set(yfsplit) else None
        if df is None or df.empty or sd not in df.index:
            continue
        k = df.index.get_loc(sd)
        if k == 0:
            continue
        prev = float(df["c"].iloc[k - 1]); cur = float(df["c"].iloc[k])
        rows.append(dict(symbol=sym, date=sd, factor=f, db_ret_pct=round((cur / prev - 1) * 100, 3),
                         implied_ret_pct=round((f - 1) * 100, 2)))
    print("DB 내부 분할일 수:", len(rows))
    big = [r for r in rows if abs(r["db_ret_pct"]) > 15]
    print("그중 |일간|>15% (미조정 흔적):", len(big), big[:5])

    # ── DB vs yfinance adjusted / raw 대조 (분할 있는 종목 표본)
    import yfinance as yf
    sample = [r["symbol"] for r in rows][:24] + ["NVDA", "AVGO", "SMCI", "ORCL", "AEO"]
    sample = list(dict.fromkeys(sample))[:30]
    comp = []
    for s in sample:
        try:
            adj = yf.download(s, start=START, end=END, auto_adjust=True, progress=False, threads=False)["Close"]
            raw = yf.download(s, start=START, end=END, auto_adjust=False, progress=False, threads=False)["Close"]
            if isinstance(adj, pd.DataFrame): adj = adj.iloc[:, 0]
            if isinstance(raw, pd.DataFrame): raw = raw.iloc[:, 0]
            db = db_series(s)["c"].astype(float)
            idx = db.index.intersection(adj.index.astype(str))
            if len(idx) < 100:
                continue
            a = adj.copy(); a.index = a.index.astype(str); a = a.reindex(idx)
            r_ = raw.copy(); r_.index = r_.index.astype(str); r_ = r_.reindex(idx)
            dbv = db.reindex(idx)
            ra = a.pct_change().dropna(); rr = r_.pct_change().dropna(); rd = dbv.pct_change().dropna()
            j = ra.index.intersection(rd.index)
            comp.append(dict(symbol=s, n=len(j),
                             corr_db_adj=round(float(np.corrcoef(rd.reindex(j), ra.reindex(j))[0, 1]), 6),
                             corr_db_raw=round(float(np.corrcoef(rd.reindex(j), rr.reindex(j))[0, 1]), 6),
                             mad_db_adj_pct=round(float((rd.reindex(j) - ra.reindex(j)).abs().mean() * 100), 5),
                             mad_db_raw_pct=round(float((rd.reindex(j) - rr.reindex(j)).abs().mean() * 100), 5)))
        except Exception as e:
            comp.append(dict(symbol=s, err=repr(e)[:80]))
    print(json.dumps(comp, ensure_ascii=False, indent=1))

    # ── 무보정 월별 α (23 + OOS 13) 및 신규 t/CI
    lab_syms, dates = L.load_daily("US")
    raw_syms, _ = S5.load_raw_us()
    nd = len(dates)
    split = dates[int(nd * 0.6)]
    S5.prep(raw_syms, nd)
    recs = S5.momentum(raw_syms, dates)
    s_raw, ret, bm, ds, ism = S5.summarize(recs, split, "raw")
    ex = ret - bm
    oos = ~ism
    x = ex[oos]
    n = len(x); mu = float(x.mean()); sd = float(x.std(ddof=1)); se = sd / np.sqrt(n)
    def tcrit(df, p=0.975):
        # 이분법으로 t 분포 분위수 계산 (scipy 없는 환경)
        def cdf(t):
            xx = df / (df + t * t)
            # 정규화 불완전베타 I_x(df/2, 1/2) = 2*P(T>|t|)
            def betacf(a, b, x):
                MAXIT, EPS, FPMIN = 200, 3e-12, 1e-300
                qab, qap, qam = a + b, a + 1.0, a - 1.0
                c, d = 1.0, 1.0 - qab * x / qap
                if abs(d) < FPMIN: d = FPMIN
                d = 1.0 / d; h = d
                for m in range(1, MAXIT + 1):
                    m2 = 2 * m
                    aa = m * (b - m) * x / ((qam + m2) * (a + m2))
                    d = 1.0 + aa * d
                    if abs(d) < FPMIN: d = FPMIN
                    c = 1.0 + aa / c
                    if abs(c) < FPMIN: c = FPMIN
                    d = 1.0 / d; h *= d * c
                    aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
                    d = 1.0 + aa * d
                    if abs(d) < FPMIN: d = FPMIN
                    c = 1.0 + aa / c
                    if abs(c) < FPMIN: c = FPMIN
                    d = 1.0 / d; de = d * c; h *= de
                    if abs(de - 1.0) < EPS: break
                return h
            import math
            a, b, x = df / 2.0, 0.5, xx
            lbeta = math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x)
            bt = math.exp(lbeta)
            if x < (a + 1) / (a + b + 2):
                ib = bt * betacf(a, b, x) / a
            else:
                ib = 1 - bt * betacf(b, a, 1 - x) / b
            return 1 - 0.5 * ib
        lo, hi = 0.0, 20.0
        for _ in range(200):
            mid = (lo + hi) / 2
            if cdf(mid) < p: lo = mid
            else: hi = mid
        return (lo + hi) / 2

    tc = tcrit(n - 1, 0.975)
    def tp(t, df):
        # 양측 p값 (근사 없이 위 cdf 재사용)
        from math import lgamma, exp, log, log1p
        x = df / (df + t * t)
        # 생략: t가 크지 않으므로 정규 근사 + df 보정
        import math
        z = t * (1 - 1 / (4 * df)) / math.sqrt(1 + t * t / (2 * df))
        return 2 * (1 - 0.5 * (1 + math.erf(abs(z) / math.sqrt(2))))
    ci_t = [mu - tc * se, mu + tc * se]
    # iid 부트스트랩 & t
    rng = np.random.default_rng(17)
    bm_ = rng.choice(x, size=(20000, n), replace=True).mean(axis=1)
    ci_boot = np.percentile(bm_, [2.5, 97.5])
    # NW lag1 (월별 자기상관 반영)
    def nw(x, lag=1):
        xc = x - x.mean(); s = (xc @ xc) / len(x)
        for l in range(1, lag + 1):
            s += 2 * (1 - l / (lag + 1)) * (xc[l:] @ xc[:-l]) / len(x)
        return float(np.sqrt(s / len(x)))
    se_nw = nw(x, 1)
    apr = dict(n=n, mean=round(mu, 3), sd=round(sd, 3), se=round(se, 3), t=round(mu / se, 3),
               tcrit=round(tc, 3), ci_t=[round(ci_t[0], 3), round(ci_t[1], 3)],
               ci_boot=[round(float(ci_boot[0]), 3), round(float(ci_boot[1]), 3)],
               se_nw1=round(se_nw, 3), t_nw1=round(mu / se_nw, 3),
               ci_nw1=[round(mu - tc * se_nw, 3), round(mu + tc * se_nw, 3)],
               p_two=round(float(tp(mu / se, n - 1)), 4))
    mon = [dict(d=r["d"], ret=round(r["gross"] - 0.10 * r["turnover"], 3), ew=round(r["bench"], 3),
                alpha=round(r["gross"] - 0.10 * r["turnover"] - r["bench"], 3), turnover=r["turnover"],
                removed=r.get("removed", 0), n=r["n"], is_oos=bool(r["d"] >= split)) for r in recs]
    res = dict(split=split, n_months=len(recs), alpha_full=round(float(ex.mean()), 3),
               t_full=round(float(ex.mean() / (ex.std(ddof=1) / np.sqrt(len(ex)))), 3),
               alpha_oos_stats=apr, monthly=mon, db_split_rows=rows,
               db_split_big=big, comp=comp, actions_symbols=len(actions))
    (OUT / "b_us_data.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
    print("OOS", apr)


if __name__ == "__main__":
    main()
