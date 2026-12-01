from datetime import datetime
#!/usr/bin/env python3
"""P75 9단계 — ① 승패 결정변수(AUC·효과크기·분위 손익) ② 알림 예산 K 기준 Recall/Precision/선행/순손익."""
import json, csv, math
from collections import defaultdict
import numpy as np
import polars as pl

OUT = "<WORKSPACE>/research/.p75_analysis/out"
BARS = "<WORKSPACE>/research/.p76_inbox/outputs/up_1m_2d.csv"


# ── ① 결정변수 ────────────────────────────────────────────────

def load_bars(path):
    out = defaultdict(list)
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            out[r["symbol"]].append((int(float(r["ts"])), float(r["open"]), float(r["high"]),
                                     float(r["low"]), float(r["close"]), float(r["volume"])))
    for v in out.values():
        v.sort()
    return out


def events_of(bars, threshold=0.05, lookback=30, cooldown=60):
    ev = []
    for sym, rows in bars.items():
        last = -10 ** 19
        for i in range(lookback, len(rows)):
            t = rows[i][0]
            if t - last < cooldown * 60:
                continue
            w = rows[i - lookback:i + 1]
            if any(w[j + 1][0] - w[j][0] != 60 for j in range(lookback)):
                continue
            lo = min(r[3] for r in w[:-1]); hi = rows[i][2]
            if lo > 0 and hi / lo - 1 >= threshold:
                ev.append((sym, t)); last = t
    return ev


def econ(bars, alerts, K, fee_pct=0.2):
    """일별 상위 K 알림만 채택. 순손익 = 결정 다음 봉 시가 진입 → 30분 뒤 종가 청산 - 비용."""
    by_day = defaultdict(list)
    for a in alerts:
        day = (a["decision_ts"] + 32400) // 86400   # KST 일
        by_day[day].append(a)
    sel = []
    for d, as_ in by_day.items():
        as_.sort(key=lambda a: (-a["score"], a["symbol"]))
        seen = set(); picked = []
        for a in as_:
            if a["symbol"] in seen:
                continue
            seen.add(a["symbol"]); picked.append(a)
            if len(picked) >= K:
                break
        sel += picked
    ev = events_of(bars)
    ev_by_sym = defaultdict(list)
    for s, t in ev:
        ev_by_sym[s].append(t)
    captured = set(); net = []; leads = []
    sel_syms = defaultdict(list)
    for a in sel:
        sel_syms[a["symbol"]].append(a["decision_ts"])
    for s_, ts_ in ev:
        cand = [d for d in sel_syms.get(s_, []) if 300 <= ts_ - d <= 3600]
        if cand:
            d = max(cand)
            captured.add((s_, ts_)); leads.append((ts_ - d) / 60)
    for a in sel:
        rows = bars.get(a["symbol"], [])
        ts = a["decision_ts"]
        idx = None
        for i in range(len(rows)):
            if rows[i][0] > ts:
                idx = i; break
        if idx is None:
            continue
        ent = rows[idx][1]
        j = idx
        while j < len(rows) and rows[j][0] < rows[idx][0] + 1800:
            j += 1
        if j >= len(rows):
            continue
        exitp = rows[j][4]
        net.append((exitp / ent - 1) * 100 - fee_pct)
    return dict(K=K, n_alerts=len(sel), n_events=len(ev), events_captured=len(captured),
                recall=round(len(captured) / len(ev), 4) if ev else None,
                precision=round(len(captured) / len(sel), 4) if sel else None,
                lead_min_median=round(float(np.median(leads)), 2) if leads else None,
                lead_min_min=round(float(np.min(leads)), 2) if leads else None,
                net_mean_pct=round(float(np.mean(net)), 4) if net else None,
                net_ci95=[round(float(np.percentile(np.random.default_rng(7).choice(net, (2000, len(net))).mean(axis=1), 2.5)), 4),
                          round(float(np.percentile(np.random.default_rng(7).choice(net, (2000, len(net))).mean(axis=1), 97.5)), 4)] if len(net) > 2 else None,
                win_rate=round(float(np.mean([x > 0 for x in net])), 4) if net else None,
                cost_pct=fee_pct)



import json, csv
from datetime import timezone, timedelta
import numpy as np
KST = timezone(timedelta(hours=9))
bars = load_bars(BARS)
out = {}
for tag in ("v16", "live3"):
    al = [dict(symbol=r["symbol"], decision_ts=int(r["decision_ts"]), score=float(r["score"]))
          for r in csv.DictReader(open(f"{OUT}/alerts_{tag}.csv"))]
    f_al = [x for x in al if not (9 <= datetime.fromtimestamp(x["decision_ts"], KST).hour < 13)]
    out[tag + "_all"] = [econ(bars, al, K, 0.2) for K in (15, 30)]
    out[tag + "_no0913"] = [econ(bars, f_al, K, 0.2) for K in (15, 30)]
    print(tag, [(e["K"], e["n_alerts"], e["recall"], e["precision"], e["net_mean_pct"]) for e in out[tag + "_all"]],
          [(e["K"], e["n_alerts"], e["recall"], e["precision"], e["net_mean_pct"]) for e in out[tag + "_no0913"]])
json.dump(out, open(f"{OUT}/alert_hour_ab.json", "w"), ensure_ascii=False, indent=1)
