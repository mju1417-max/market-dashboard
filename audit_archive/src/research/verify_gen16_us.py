#!/usr/bin/env python3
"""gen16 검증용: US 1단 규칙의 Test 성적을 엔진 코드와 무관하게 원본 DB에서 직접 재계산한다.

엔진(surge_miner.py)의 평가 경로(진입 5분 지연, TP/SL 판정 순서, 비용 차감, 30분 쿨다운)를
독립적으로 다시 구현해 표본 수·승률·평균 순손익이 일치하는지 확인한다.
"""
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))
import importlib.util
spec = importlib.util.spec_from_file_location("sm", ROOT / "research" / "surge_miner.py")
sm = importlib.util.module_from_spec(spec); spec.loader.exec_module(sm)

cfg = sm.MARKETS["us"]
fee = cfg["fee"]
conn = sqlite3.connect(f"file:{ROOT / cfg['db']}?mode=ro", uri=True)
syms = [r[0] for r in conn.execute("SELECT DISTINCT symbol FROM candles_1m ORDER BY symbol")]
dd = [(int(r[0]), int(r[1])) for r in conn.execute(
    "SELECT (ts_utc+32400)/86400 AS d, count(*) FROM candles_1m GROUP BY d ORDER BY d")]
tot = sum(c for _, c in dd); acc = 0; cut_day = dd[-1][0] + 1
for d_, c_ in dd:
    acc += c_
    if acc >= tot * sm.TRAIN_FRAC:
        cut_day = d_ + 1
        break
print("cut_day", cut_day)

R = sm.market_regime("us", cfg, log=print)
mn = R["mn"]

RULES = {
    "1단#1 atr>=0.5989 & turnover_acc>=0.9263 & 시장중앙60<=-0.3756": dict(
        atr_min=0.5989, tacc_min=0.9263, med60_max=-0.3756),
    "1단#4 atr>=0.5989 & hour<=0 & breadth60<=0.4004": dict(
        atr_min=0.5989, hour_max=0.0, br60_max=0.4004),
}
res = {k: dict(trades=[]) for k in RULES}

for si, sym in enumerate(syms):
    rows = conn.execute(
        "SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE symbol=? ORDER BY ts_utc",
        (sym,)).fetchall()
    if len(rows) < 40:
        continue
    a = np.array(rows, dtype=np.float64)
    ts, o, h, l, c, v = a[:, 0].astype(np.int64), a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5]
    for s0, s1 in sm.blocks_of(ts):
        tss = ts[s0:s1 + 1]
        if len(tss) < 40:
            continue
        L = int((tss[-1] - tss[0]) // 60) + 1
        if L > 25000 or L < 40:
            continue
        off = ((tss - tss[0]) // 60).astype(int)
        go = np.full(L, np.nan); gh = np.full(L, np.nan); gl = np.full(L, np.nan)
        gc = np.full(L, np.nan); gv = np.zeros(L)
        go[off] = o[s0:s1 + 1]; gh[off] = h[s0:s1 + 1]; gl[off] = l[s0:s1 + 1]
        gc[off] = c[s0:s1 + 1]; gv[off] = v[s0:s1 + 1]
        obs = np.zeros(L, bool); obs[off] = True
        last = np.maximum.accumulate(np.where(obs, np.arange(L), -1))
        good = last >= 0
        for arr in (go, gh, gl, gc):
            arr[good] = arr[last[good]]
        base_ts = int(tss[0])
        kst = base_ts + 32400 + np.arange(L) * 60
        mod = (kst // 60) % 1440
        day = kst // 86400
        prev_c = np.r_[np.nan, gc[:-1]]
        tr = np.maximum(gh - gl, np.maximum(np.abs(gh - prev_c), np.abs(gl - prev_c)))
        tr[0] = gh[0] - gl[0]
        atr60 = sm.rmean_min(tr, 60, 15)
        atr_pct = atr60 / gc * 100.0
        to60 = sm.rsum_min(gv * gc, 60, 10)
        tacc = to60 / sm.shift_right(to60, 60)
        i = np.arange(L)
        mmin = base_ts // 60 + i - mn
        okr = (mmin >= 0) & (mmin < R["nm"])
        med60 = np.full(L, np.nan); br60 = np.full(L, np.nan)
        med60[okr] = R["med60"][mmin[okr]]
        br60[okr] = R["b60"][mmin[okr]]
        hour = (mod // 60).astype(float)
        base_ok = (obs & (to60 >= cfg["min_turnover"]) & (i >= 5) & (i + sm.DELAY + 15 <= L - 1)
                   & (day >= cut_day))
        if not base_ok.any():
            continue
        for name, r in RULES.items():
            m = base_ok & np.isfinite(atr_pct) & (atr_pct >= r["atr_min"])
            if "tacc_min" in r:
                m &= np.isfinite(tacc) & (tacc >= r["tacc_min"])
            if "med60_max" in r:
                m &= np.isfinite(med60) & (med60 <= r["med60_max"])
            if "br60_max" in r:
                m &= np.isfinite(br60) & (br60 <= r["br60_max"])
            if "hour_max" in r:
                m &= hour <= r["hour_max"]
            if not m.any():
                continue
            idx = np.where(m)[0]
            keep, lt = [], -10 ** 18
            for k in idx:
                tk = base_ts + int(k) * 60
                if tk - lt >= 1800:      # 종목별 30분 쿨다운(greedy) — 엔진과 동일
                    keep.append(int(k)); lt = tk
            for k in keep:
                E = gc[k + sm.DELAY]
                win = slice(k + sm.DELAY + 1, min(k + sm.DELAY + 1 + 55, L))
                hs = gh[win]; ls = gl[win]; cs = gc[win]
                tp = E * 1.05; sl = E * 0.97
                kt = np.where(hs >= tp)[0]; ks = np.where(ls <= sl)[0]
                kt0 = kt[0] if len(kt) else 10 ** 9
                ks0 = ks[0] if len(ks) else 10 ** 9
                if kt0 < ks0:
                    g = 5.0
                elif ks0 < 10 ** 9:
                    g = -3.0
                else:
                    g = (cs[np.isfinite(cs)][-1] / E - 1.0) * 100.0
                res[name]["trades"].append((sym, base_ts + k * 60, round(g - fee, 4)))

print("\n=== 독립 재계산 (Test, 5분 지연, 비용 차감) ===")
out = {}
for name, r in res.items():
    n = np.array([t[2] for t in r["trades"]], dtype=float)
    if len(n) == 0:
        print(name, "거래 없음"); continue
    gains = n[n > 0].sum(); losses = -n[n < 0].sum()
    se = n.std(ddof=1) / np.sqrt(len(n))
    o_ = dict(n=int(len(n)), win=round(float((n > 0).mean()), 4), ev=round(float(n.mean()), 4),
              pf=round(float(gains / losses), 3), t=round(float(n.mean() / se), 2))
    out[name] = o_
    print(name, json.dumps(o_, ensure_ascii=False))

print("\n=== 엔진(evolved_rules.json) 기록 ===")
d = json.loads((ROOT / "research" / "evolved_rules.json").read_text())
for r in d["markets"]["us"]["v2"]["stage1"]:
    print(f"1단#{r['rank']}", r["chosen_exit"], json.dumps(
        {k: r["test"].get(k) for k in ("n", "win", "ev", "pf", "t")}, ensure_ascii=False))
conn.close()
