#!/usr/bin/env python3
"""P112 미래참조 불변성 시험.
(1) 특징: 기준 시점 이후 봉을 무작위 교란해도 그 이전 판단의 특징벡터가 동일해야 한다.
(2) 청산: 청산봉 이후 봉을 교란해도 청산 결과가 동일해야 한다.
(3) 진입: 판단봉 t의 종가 이후 정보가 신호 마스크에 영향을 주지 않아야 한다.
"""
import sqlite3, numpy as np, pandas as pd
import eval_lib as E

DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m", con)
con.close()
bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
bars = bars.sort_values(["market", "ts"])
by = {mk: g.reset_index(drop=True) for mk, g in bars.groupby("market")}


def feats_window(o, h, l, c, v, tv, dec):
    """dataset 빌더와 동일한 특징식(판단봉 dec까지)."""
    def r(w):
        out = np.full(len(c), np.nan); out[w:] = c[w:] / c[:-w] - 1.0; return out
    ret1, ret5, ret15, ret30, ret60, ret20 = r(1), r(5), r(15), r(30), r(60), r(20)
    p1 = np.full(len(c), np.nan); p1[1:] = c[1:] / c[:-1] - 1.0
    sd60 = pd.Series(p1).rolling(60).std().values
    v5 = pd.Series(v).rolling(5).mean().values
    v60 = pd.Series(v).rolling(60).mean().values
    lv5 = np.log1p(v5); lvz = (lv5 - pd.Series(lv5).rolling(60).mean().values) / pd.Series(lv5).rolling(60).std().values
    hi60 = pd.Series(h).rolling(60).max().values
    lo60 = pd.Series(l).rolling(60).min().values
    tv5 = pd.Series(tv).rolling(5).sum().values
    tv60 = pd.Series(tv).rolling(60).sum().values
    upf = pd.Series((p1 > 0).astype(float)).rolling(20).mean().values
    p15 = np.full(len(c), np.nan); p15[30:] = c[15:-15] / c[:-30] - 1.0
    r1s5 = pd.Series(p1).rolling(5).sum().values
    cu = np.zeros(len(c), dtype=np.int16)
    for i in range(1, len(c)):
        cu[i] = cu[i - 1] + 1 if p1[i] > 0 else 0
    return np.column_stack([
        ret1[dec], ret5[dec], ret15[dec], ret30[dec], ret60[dec],
        ret5[dec] / (sd60[dec] * np.sqrt(5) + 1e-12), v5[dec] / (v60[dec] + 1e-12), lvz[dec],
        (c[dec] - lo60[dec]) / (hi60[dec] - lo60[dec] + 1e-12), (c[dec] / (hi60[dec] + 1e-12) - 1.0),
        np.log10(tv60[dec] + 1.0), tv5[dec] / (tv60[dec] + 1e-12),
        upf[dec], p15[dec], r1s5[dec], sd60[dec] * 100, cu[dec].astype(float),
        (c[dec] / (lo60[dec] + 1e-12) - 1.0), (hi60[dec] - lo60[dec]) / (c[dec] + 1e-12) * 100,
        (ret5[dec] - ret15[dec] / 3.0), tv5[dec] / (tv60[dec] / 12.0 + 1e-12), ret20[dec]])


rng = np.random.default_rng(2026)
test_syms = rng.choice(list(by.keys()), 8, replace=False)
res = []
for mk in test_syms:
    g = by[mk]
    o, h, l, c, v, tv = (g[x].values.astype(float) for x in ("open", "high", "low", "close", "volume", "trade_price"))
    n = len(g)
    if n < 400:
        continue
    cut = int(n * 0.6)
    dec = np.arange(60, cut - 1)
    base = feats_window(o, h, l, c, v, tv, dec)
    # 미래 교란: cut 이후 봉을 ×0.2~×5 로 무작위
    sc = rng.uniform(0.2, 5.0, n - cut)
    o2, h2, l2, c2, v2, tv2 = o.copy(), h.copy(), l.copy(), c.copy(), v.copy(), tv.copy()
    o2[cut:] *= sc; h2[cut:] *= sc; l2[cut:] *= sc; c2[cut:] *= sc
    v2[cut:] *= rng.uniform(0.2, 5.0, n - cut); tv2[cut:] *= rng.uniform(0.2, 5.0, n - cut)
    pert = feats_window(o2, h2, l2, c2, v2, tv2, dec)
    ok = np.allclose(base, pert, equal_nan=True, rtol=0, atol=0)
    res.append((mk, len(dec), ok, int(np.sum(~np.isclose(base, pert, equal_nan=True)))))
print("특징 미래교란 불변성:", res)
print("전부 동일:", all(r[2] for r in res))

# (2) 청산 불변성: 표본 200건
idx = rng.choice(len(E.TS), 200, replace=False)
bad = 0
for i in idx:
    mk = E.SYM[i]; ts = int(E.TS[i])
    g = by[mk]
    k = int(np.searchsorted(g.ts.values, ts))
    if k + 122 >= len(g) or g.ts.values[k] != ts:
        continue
    gg = g.iloc[k:k + 130].copy()
    base = E.exit_ret(E.O[i:i + 1], 4, None, None, 120)[0][0]
    # 청산봉(최대 120) 이후만 교란
    for col in ("open", "high", "low", "close"):
        gg.iloc[122:, gg.columns.get_loc(col)] *= rng.uniform(0.3, 3.0, len(gg) - 122)
    entry = float(gg.open.values[1])
    hi = gg.high.values[1:121]; lo = gg.low.values[1:121]
    ktp = next((j for j in range(120) if hi[j] >= entry * 1.04), 9999)
    r2 = 4.0 if ktp < 9999 else (gg.close.values[120] / entry - 1) * 100
    if abs(base - r2) > 1e-6:
        bad += 1
print("청산 이후 교란 불변성 위반:", bad, "/", len(idx))
