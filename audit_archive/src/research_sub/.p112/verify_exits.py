#!/usr/bin/env python3
"""P112 청산 재생 독립 검증 — 원본 1분봉에서 직접 시뮬레이션해 데이터셋 청산 열과 대조."""
import sqlite3, numpy as np, pandas as pd
import eval_lib as E

DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
bars = pd.read_sql_query("select market, ts_utc, open, high, low, close from candles_1m", con)
con.close()
bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
bars = bars.sort_values(["market", "ts"])
by = {mk: g.reset_index(drop=True) for mk, g in bars.groupby("market")}

rng = np.random.default_rng(11)
idx = rng.choice(len(E.TS), 400, replace=False)
res = []
for i in idx:
    mk = E.SYM[i]; ts = int(E.TS[i])
    g = by[mk]
    k = int(np.searchsorted(g.ts.values, ts))
    if k + 122 >= len(g) or g.ts.values[k] != ts:
        continue
    entry = float(g.open.values[k + 1])
    hi = g.high.values[k + 1:k + 121]
    lo = g.low.values[k + 1:k + 121]
    tp, tr, hold = 0.03, 0.03, 120
    ktp = next((j for j in range(hold) if hi[j] >= entry * (1 + tp)), 9999)
    run = -1e9; ktr = 9999; xtr = None
    for j in range(hold):
        run = max(run, hi[j])
        if lo[j] <= run * (1 - tr):
            ktr = j; xtr = run * (1 - tr); break
    if ktp < ktr:
        g_ret = tp * 100; code = "tp"; kk = ktp
    elif ktr < 9999:
        g_ret = (xtr / entry - 1) * 100; code = "sl"; kk = ktr
    else:
        g_ret = (g.close.values[k + 120] / entry - 1) * 100; code = "time"; kk = 120
    res.append((i, g_ret, code, kk, float(E.O[i, E.OI["xtr0.03_120"]] * 100),
                float(E.O[i, E.OI["ktr0.03_120"]])))
R = pd.DataFrame(res, columns=["i", "manual", "code", "kbars", "ds_xtr", "ds_ktr"])
print("n", len(R), "code match", (R.code == np.where(R.ds_ktr < 9999, "sl", "x")).mean() if len(R) else None)
print("max |manual - ds(TP3TR3_120 재생)|", np.abs(R.manual - E.exit_ret(E.O, 3, None, 3, 120)[0][R.i]).max())
print(R.head(10).to_string())
print("mean manual", R.manual.mean(), "mean ds", E.exit_ret(E.O, 3, None, 3, 120)[0][R.i].mean())
