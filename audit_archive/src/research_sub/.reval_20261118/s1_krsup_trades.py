#!/usr/bin/env python3
"""쟁점1 — 한국 쌍끌이 OOS α 재현 불일치: lab·verify 거래 목록 1:1 추출 (읽기 전용)

lab 경로: global_strategies_lab.py 의 함수를 그대로 import 해서 run_krsup 과 동일한 거래를 생성하되,
          종목·진입/청산 인덱스까지 기록한다.
verify 경로: global_strategies_verify.verify_krsup 루프를 그대로 옮겨 적고(동일 규칙), 심볼·청산일을 기록한다.
출력: .reval_20261118/krsup_lab_trades.json, krsup_verify_trades.json
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402

OUT = ROOT / ".reval_20261118"
COST = 0.41


def lab_trades():
    syms, dates = L.load_kr_alpha()
    nd = len(dates)
    split_date = dates[int(nd * 0.6)]
    regime = L.market_regime(syms, nd, 20)
    rec = defaultdict(list)
    for sym, s in syms.items():
        s["sym"] = sym
        L.features(s)
        s["liq"] = (s["c"] * s["F"]["v20"]) >= L.LIQ["KRSUP"]
        for key, (arr, spec, kind) in L.strat_krsup(s).items():
            base = np.asarray(arr, bool) & s["liq"]
            for t in L.sim_nextopen(s, base, spec, COST):
                t = dict(t)
                t["mkt"] = 0
                rec[key].append(t)
            if key in ("KR_DUAL_STRONG", "KR_DUAL_BO"):
                for t in L.sim_nextopen(s, base & regime[s["di"]], spec, COST):
                    t = dict(t)
                    t["mkt"] = 1
                    rec[key + "_MKT"].append(t)
    out = dict(split_date=split_date, dates=dates, trades={})
    for k, tr in rec.items():
        rows = []
        for t in sorted(tr, key=lambda z: (z["ed"], z["sym"])):
            rows.append(dict(sym=t["sym"], ed=int(t["ed"]), xd=int(t["xd"]), e_i=int(t["e_i"]), x_i=int(t["x_i"]),
                             gross=round(float(t["gross"]), 6), hold=int(t["hold"]), trunc=int(t["trunc"]),
                             entry_date=dates[t["ed"]], exit_date=dates[t["xd"]]))
        net = np.array([r["gross"] for r in rows]) - COST
        oos = np.array([r["entry_date"] >= split_date for r in rows])
        out["trades"][k] = rows
        print(f"lab {k:22s} n={len(rows):5d} avg={net.mean():+.4f} avgOOS={net[oos].mean():+.4f} nOOS={oos.sum()}")
    return out


def verify_trades():
    """global_strategies_verify.verify_krsup 과 같은 규칙, 거래 상세만 추가 기록."""
    import sqlite3
    import pandas as pd
    import re
    KRDB = ROOT / "kr_alpha.db"
    con = sqlite3.connect(f"file:{KRDB}?mode=ro", uri=True)
    bars = pd.read_sql_query("SELECT symbol,date,open,high,low,close,volume FROM daily WHERE date>=? ORDER BY symbol,date",
                             con, params=("2025-05-28",))
    sup = pd.read_sql_query("SELECT symbol,date,foreign_net,organ_net FROM supply ORDER BY symbol,date", con)
    uni = pd.read_sql_query("SELECT symbol,name FROM universe", con)
    con.close()
    sup_dates = sorted(sup["date"].unique())
    sup_split = sup_dates[int(len(sup_dates) * 0.6)]
    names = dict(zip(uni["symbol"], uni["name"]))
    import global_strategies_verify as V
    rows = []
    for sym, g in bars.groupby("symbol"):
        g = g.reset_index(drop=True)
        if len(g) < 60 or g["close"].median() < 1000:
            continue
        if re.search(r"\d?우[BC]?$", str(names.get(sym, "")).strip()):
            continue
        g = V.fix_splits(g)
        s = sup[sup["symbol"] == sym]
        if len(s) < 20:
            continue
        m = dict(zip(s["date"], zip(s["foreign_net"], s["organ_net"])))
        o = g["open"].to_numpy(float); h = g["high"].to_numpy(float)
        l = g["low"].to_numpy(float); c = g["close"].to_numpy(float)
        v = g["volume"].to_numpy(float); dts = g["date"].to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        n = len(c)
        a = V.atr14(g)
        last_exit = -1
        for i in range(21, n - 10 - 1):
            if i <= last_exit:
                continue
            if not (np.isfinite(dv20[i]) and dv20[i] >= 3e8):
                continue
            f0, og0 = m.get(dts[i], (np.nan, np.nan))
            if not (np.isfinite(f0) and np.isfinite(og0)):
                continue
            ok_days = 0; sf = 0.0; so = 0.0; sv = 0.0
            for k in range(3):
                f, og = m.get(dts[i - k], (np.nan, np.nan))
                if np.isfinite(f) and np.isfinite(og) and f > 0 and og > 0:
                    ok_days += 1
                sf += f if np.isfinite(f) else 0
                so += og if np.isfinite(og) else 0
                sv += v[i - k]
            if ok_days < 1 or not (sf > 0 and so > 0):
                continue
            if not ((sf + so) / max(sv, 1) >= 0.01):
                continue
            if not (c[i] > max(h[i - 20:i])):
                continue
            e = o[i + 1]
            if not (np.isfinite(e) and e > 0):
                continue
            stop = e - 2.0 * (a[i] if np.isfinite(a[i]) else e * 0.02)
            x = None; ex = i + 10; stopped = 0
            for j in range(i + 1, i + 11):
                if j > i + 1 and o[j] <= stop:
                    x, ex, stopped = o[j], j, 1; break
                if l[j] <= stop:
                    x, ex, stopped = stop, j, 1; break
            if x is None:
                x = c[i + 10]
            rows.append(dict(sym=str(sym), ed=int(i + 1), xd=int(ex), sig_i=int(i),
                             entry_date=str(dts[i + 1]), exit_date=str(dts[ex]),
                             gross=round((x / e - 1) * 100, 6), hold=int(ex - i), stopped=stopped))
            last_exit = ex
    net = np.array([r["gross"] for r in rows]) - COST
    oos = np.array([r["entry_date"] >= sup_split for r in rows])
    print(f"verify KR_DUAL_STRONG n={len(rows)} avg={net.mean():+.4f} avgOOS={net[oos].mean():+.4f} nOOS={oos.sum()}")
    return dict(split_date=sup_split, sup_dates=sup_dates, trades=rows)


if __name__ == "__main__":
    lab = lab_trades()
    ver = verify_trades()
    (OUT / "krsup_lab_trades.json").write_text(json.dumps(lab, ensure_ascii=False))
    (OUT / "krsup_verify_trades.json").write_text(json.dumps(ver, ensure_ascii=False))
    print("lab split", lab["split_date"], "verify split", ver["split_date"])
