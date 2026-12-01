#!/usr/bin/env python3
"""P102 부속 — 진입 후 조기 경로(+5/+15/+30분)가 극단 손실을 예고하는가 (읽기 전용).

각 거래의 진입가(net_entry_price) 대비 +5/+15/+30분 종가 수익률을 1분봉에서 계산.
- 사전(진입 전) 조건이 아니라 '진입 직후 조기 청산' 규칙의 근거를 재는 분석이다.
"""
import json, sqlite3
from datetime import datetime, timedelta

D = json.load(open("<WORKSPACE>/research/.p102_audit/tail_dataset.json"))
LIVE = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
ARCH = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/archive/upbit_1m_hist_pre20261121_20261127T160659.db"

ST = "<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state"
led = {}
for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
    d = json.load(open(f"{ST}/{f}"))
    for t in d["closed"]:
        if t.get("status") == "closed":
            led.setdefault(t["id"], t)
for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
    line = line.strip()
    if line:
        t = json.loads(line)
        if t.get("status") == "closed":
            led.setdefault(t["id"], t)

l = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
a = sqlite3.connect(f"file:{ARCH}?mode=ro", uri=True)

def close_at(sym, ts):
    for db in (l, a):
        r = db.execute("select close from candles_1m where market=? and ts_kst=?", (sym, ts + ":00")).fetchone()
        if r:
            return r[0]
    return None

def shift(ts, m):
    return (datetime.strptime(ts, "%Y-%m-%dT%H:%M") + timedelta(minutes=m)).strftime("%Y-%m-%dT%H:%M")

out = []
miss = 0
for r in D:
    t = led.get(r["id"])
    if not t:
        miss += 1
        continue
    net = t.get("net_entry_price") or t.get("entry_price")
    ets = (t.get("entry_ts") or "")[:16]
    if not net or not ets:
        miss += 1
        continue
    row = {"id": r["id"], "pnl_pct": r["pnl_pct"], "track": r["track"], "entry_ts": ets,
           "exit_reason": r["exit_reason"], "kst_hour": r["kst_hour"]}
    for m in (5, 15, 30, 60):
        c = close_at(r["symbol"], shift(ets, m))
        row[f"r{m}"] = round((c / net - 1) * 100, 3) if c else None
    out.append(row)

print("rows", len(out), "missing", miss)
json.dump(out, open("<WORKSPACE>/research/.p102_audit/early_path.json", "w"), ensure_ascii=False)

import numpy as np
from sklearn.metrics import roc_auc_score
for m in (5, 15, 30, 60):
    v = [x for x in out if x[f"r{m}"] is not None]
    y = [1 if x["pnl_pct"] <= -4 else 0 for x in v]
    xs = [x[f"r{m}"] for x in v]
    print(f"+{m}min n={len(v)} auc(deep<=-4)={roc_auc_score(y, [-z for z in xs]):.3f}")

# 30분 시점 -2% 이하 규칙 시뮬레이션 (30분 이후 종가에 청산했다고 가정)
for thr in (1.5, 2.0, 2.5, 3.0):
    sim = []
    trig = 0
    for x in out:
        if x["r30"] is not None and x["r30"] <= -thr:
            trig += 1
            sim.append(min(x["pnl_pct"], x["r30"]))
        else:
            sim.append(x["pnl_pct"])
    base = sum(x["pnl_pct"] for x in out if x["r30"] is not None)
    print(f"early-exit 30m<=-{thr}%: trig {trig}, sum {base:+.1f} -> {sum(sim):+.1f}")

# deep tail arose: 30분 시점 분포
deep = [x for x in out if x["pnl_pct"] <= -4 and x["r30"] is not None]
print("deep n", len(deep), "share r30<=-2:", round(float(np.mean([x["r30"] <= -2 for x in deep])) * 100, 1),
      "median r30", round(float(np.median([x["r30"] for x in deep])), 2))
win = [x for x in out if x["pnl_pct"] > 0 and x["r30"] is not None]
print("winners n", len(win), "share r30<=-2:", round(float(np.mean([x["r30"] <= -2 for x in win])) * 100, 1))
