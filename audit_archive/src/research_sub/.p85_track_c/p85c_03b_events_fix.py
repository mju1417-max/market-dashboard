#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 3항 보정 — (a) 수신 공백을 baseline 대비로 재정의 (b) 04시 보고 9/62 정의 그대로 재현
(c) 고유 사건 Recall@K·선행시간·오탐 (d) SKY TP 49.85% 실측 확인."""
import json, numpy as np, datetime as dt, collections, statistics, glob

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
KST = dt.timezone(dt.timedelta(hours=9))
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")
def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())

bars = dict(np.load(ART + "/bars_cache.npz"))
d = json.load(open(sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]: rows[r["id"]] = dict(r, _src="live")

T0, T1 = ep("2026-11-20 00:00"), ep("2026-11-25 07:00")
# ---------- (a) coverage ----------
cnt = collections.Counter()
for s, a in bars.items():
    ts = a[:, 0].astype(np.int64)
    for t in ts[(ts >= T0) & (ts <= T1)]:
        cnt[int(t) - int(t) % 60] += 1
allmin = list(range(T0 - T0 % 60, T1, 60))
cov = np.array([cnt.get(t, 0) for t in allmin], dtype=float)
# 60분 이동중앙 대비 20% 미만 = 수신 중단
med = np.array([np.median(cov[max(0, i - 30):i + 31]) for i in range(len(cov))])
low = cov < np.maximum(5, med * 0.2)
runs = []
i = 0
while i < len(allmin):
    if low[i]:
        j = i
        while j + 1 < len(allmin) and low[j + 1]: j += 1
        if (j - i + 1) >= 5:
            runs.append({"start": iso(allmin[i]), "end": iso(allmin[j] + 60), "minutes": j - i + 1, "min_cov": int(cov[i:j + 1].min())})
        i = j + 1
    else:
        i += 1
gap_doc = {"definition": "분당 봉 보유 종목 수 < max(5, 60분 이동중앙×0.2) 가 5분 이상 지속", "universe": len(bars),
           "coverage_p50": int(np.median(cov)), "outages": runs, "total_minutes": sum(r["minutes"] for r in runs)}

# ---------- (b) 9/62 재현 ----------
sp = json.load(open("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/surge_patterns.json"))["surges"]
lo, hi = ep("2026-11-24 04:00"), ep("2026-11-25 04:00")
win = [x for x in sp if lo <= ep(x["detected_at"]) < hi]
ent_by_sym = collections.defaultdict(list)
for r in rows.values():
    if r.get("entry_ts_epoch"): ent_by_sym[r["symbol"]].append(r["entry_ts_epoch"])
cap = []
for x in win:
    e = ep(x["detected_at"])
    ok = any(e - 3600 <= t <= e + 300 for t in ent_by_sym.get(x["market"], []))
    cap.append({"symbol": x["market"], "name": x["name"], "at": iso(e), "captured": ok, "jump": x["jump_pct_since_prev"]})
raw = {"records": len(win), "captured": sum(1 for c in cap if c["captured"]), "definition": "report: entry_ep ∈ [급등-60분, 급등+5분], 같은 종목"}
raw["by_symbol"] = [c for c in cap if c["captured"]]

# ---------- (c) unique events + recall@K ----------
def dedupe(recs, gap=1800):
    recs = sorted(recs, key=lambda x: x["detected_at"]); ev = []; last = {}
    for x in recs:
        s = x["market"]; t = ep(x["detected_at"])
        if s in last and t - last[s]["last"] <= gap:
            last[s]["last"] = t; last[s]["n"] += 1; last[s]["jump"] = max(last[s]["jump"], x["jump_pct_since_prev"] or 0)
            last[s]["rp"].append(x["cur_price"])
        else:
            e = {"symbol": s, "name": x["name"], "start": t, "last": t, "n": 1, "jump": x["jump_pct_since_prev"] or 0, "rp": [x["cur_price"]]}
            ev.append(e); last[s] = e
    return ev

def cap_event(ev):
    e = ev["start"]
    return any(e - 3600 <= t <= e + 300 for t in ent_by_sym.get(ev["symbol"], []))

evs = dedupe(win)
for e in evs:
    e["captured"] = cap_event(e)
    e["lead_min"] = None
    if e["captured"]:
        cand = [t for t in ent_by_sym[e["symbol"]] if e["start"] - 3600 <= t <= e["start"] + 300]
        if cand: e["lead_min"] = round((e["start"] - max(cand)) / 60.0, 1)
uniq = {"events": len(evs), "captured": sum(1 for e in evs if e["captured"]),
        "rate": round(sum(1 for e in evs if e["captured"]) / len(evs), 4) if evs else None,
        "lead_min_p50": round(statistics.median([e["lead_min"] for e in evs if e["lead_min"] is not None]), 1) if any(e["lead_min"] is not None for e in evs) else None,
        "events_detail": [{"symbol": e["symbol"], "name": e["name"], "start": iso(e["start"]), "detections": e["n"], "max_jump": e["jump"], "captured": e["captured"], "lead_min": e["lead_min"]} for e in evs]}
# K별: 상위 K개만 발송했다면? (실시간 순차 = 시각순 상위 K; 사후 = 급등 큰 것 상위 K)
for K in (1, 3, 5, 15):
    uniq[f"recall_at_{K}_chronological"] = round(sum(1 for e in sorted(evs, key=lambda x: x["start"])[:K] if e["captured"]) / len(evs), 4) if evs else None
    uniq[f"recall_at_{K}_oracle_by_jump"] = round(sum(1 for e in sorted(evs, key=lambda x: -x["jump"])[:K] if e["captured"]) / len(evs), 4) if evs else None

# 오탐: 창 내 진입 신호가 60분 안에 +5%를 못 만든 비율
fp = 0; n = 0
for r in rows.values():
    if not r.get("decision_epoch") or not (lo <= r["decision_epoch"] < hi): continue
    a = bars.get(r["symbol"]);
    if a is None: continue
    ts = a[:, 0].astype(np.int64)
    i0 = np.searchsorted(ts, r["decision_epoch"]); i1 = np.searchsorted(ts, r["decision_epoch"] + 3600)
    if i1 - i0 < 3: continue
    n += 1
    base = float(a[i0, 4]) if i0 < len(a) else None
    if base and float(a[i0:i1, 2].max()) < base * 1.05: fp += 1

# ---------- (d) SKY TP 검증 ----------
sky = [r for r in rows.values() if r["symbol"] == "KRW-SKY" and r.get("exit_reason") == "TP"]
sky_doc = []
for r in sky:
    a = bars["KRW-SKY"]; ts = a[:, 0].astype(np.int64)
    sel = (ts >= r["entry_ts_epoch"] - 300) & (ts <= r["exit_ts_epoch"] + 120)
    sky_doc.append({"id": r["id"], "entry": r["entry_ts"], "entry_price": r["entry_price"], "tp_price": r["tp_price"],
                    "exit": r["exit_ts"], "exit_price": r["exit_price"], "pnl": r["pnl_pct"], "settled": r.get("settled_at"),
                    "bars": [{"kst": iso(t), "o": o, "h": h, "l": l, "c": c} for t, o, h, l, c, v in a[sel]],
                    "max_high_vs_entry_pct": round((float(a[sel, 2].max()) / r["entry_price"] - 1) * 100, 2)})

# 누적 손익에서 상위 거래 제외
allp = [(r["symbol"], float(r.get("pnl_pct") or 0), r["id"]) for r in rows.values()]
tot = sum(p for _, p, _ in allp)
top = sorted(allp, key=lambda x: -x[1])[:5]
excl = {"total_sum_pct": round(tot, 3), "n": len(allp), "top5": top,
        "sum_excl_top1": round(tot - top[0][1], 3), "sum_excl_top3": round(tot - sum(p for _, p, _ in top[:3]), 3),
        "sum_excl_top5": round(tot - sum(p for _, p, _ in top[:5]), 3),
        "mean_excl_top1": round((tot - top[0][1]) / (len(allp) - 1), 4)}

json.dump({"coverage": gap_doc, "raw_62": raw, "unique": uniq, "fp": {"signals": n, "without_5pct": fp, "rate": round(fp / n, 4) if n else None}, "sky": sky_doc, "top_exclusion": excl},
          open(ART + "/events_v2.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({"coverage": gap_doc, "raw": {k: v for k, v in raw.items() if k != "by_symbol"}, "unique": {k: v for k, v in uniq.items() if k != "events_detail"},
                  "fp": {"signals": n, "without_5pct": fp, "rate": round(fp / n, 4) if n else None}, "sky": sky_doc, "top": excl}, ensure_ascii=False, indent=1))
