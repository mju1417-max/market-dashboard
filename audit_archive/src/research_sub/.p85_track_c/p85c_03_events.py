#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 3항 — GEN3 고·저 집계 장애 구간 · 만기 재표기(true expiry) · 고유 사건/Recall.

- coverage: 분당 봉 보유 종목 수로 수신 공백 구간 특정
- true-expiry re-mark: 기록된 만기 청산가가 만기 시점 봉이 아닌 경우(719건) 실제 만기봉 종가로 다시 계산
- unique events: surge_patterns 반복 감지를 종목·시간·가격경로로 고유 사건화, Recall@K·선행시간·오탐
"""
import json, numpy as np, datetime as dt, collections, os, statistics

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
KST = dt.timezone(dt.timedelta(hours=9))
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"

def iso(e):
    return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())

bars = dict(np.load(ART + "/bars_cache.npz"))
d = json.load(open(sorted(__import__("glob").glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(__import__("glob").glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]:
    rows[r["id"]] = dict(r, _src="live")

T0, T1 = ep("2026-11-18 00:00"), ep("2026-11-25 07:00")

# ---------- 1) coverage per minute ----------
minute_count = collections.Counter()
for s, a in bars.items():
    ts = a[:, 0].astype(np.int64)
    m = (ts >= T0) & (ts <= T1)
    for t in ts[m]:
        minute_count[int(t) - int(t) % 60] += 1
allmin = [T0 - T0 % 60 + 60 * i for i in range(int((T1 - T0) / 60) + 1)]
cov = np.array([minute_count.get(t, 0) for t in allmin])
nsym = len(bars)
gaps = []
run = None
for t, c in zip(allmin, cov):
    low = c < max(10, nsym * 0.5)
    if low and run is None:
        run = [t, t, c]
    elif low:
        run[1] = t; run[2] = min(run[2], c)
    elif run is not None:
        gaps.append(run); run = None
if run: gaps.append(run)
gaps = [g for g in gaps if g[1] - g[0] >= 60]
gap_doc = {"universe_symbols": nsym, "minutes": len(allmin),
           "coverage": {"min": int(cov.min()), "p05": int(np.percentile(cov, 5)), "p50": int(np.percentile(cov, 50)), "max": int(cov.max())},
           "gaps_ge1min": [{"start": iso(g[0]), "end": iso(g[1] + 60), "minutes": int((g[1] - g[0]) / 60 + 1), "min_symbols": int(g[2])} for g in gaps],
           "gap_total_minutes": int(sum((g[1] - g[0]) / 60 + 1 for g in gaps))}

# ---------- 2) true-expiry re-mark ----------
re_mark = []
for r in rows.values():
    if not r.get("entry_ts_epoch") or not r.get("exit_ts_epoch"):
        continue
    if r.get("exit_reason") not in ("120분 만기", "120분 만기(데이터 공백)"):
        continue
    ent = r["entry_ts_epoch"]; win = ent + 7200
    a = bars.get(r["symbol"])
    if a is None:
        continue
    ts = a[:, 0].astype(np.int64)
    idx = np.searchsorted(ts, win, side="right") - 1
    if idx < 0:
        continue
    # 만기 시각과 정확히 같은 봉(±60s)이 있는지
    exact = abs(int(ts[idx]) - win) <= 60
    close_true = float(a[idx, 4])
    ne = r.get("net_entry_price"); xp = r.get("exit_price")
    if not ne or not xp:
        continue
    pnl_rec = (xp * 0.9995 * 0.9995 / ne - 1) * 100
    pnl_true = (close_true * 0.9995 * 0.9995 / ne - 1) * 100
    re_mark.append({"id": r["id"], "symbol": r["symbol"], "entry": r.get("entry_ts"), "exit": r.get("exit_ts"),
                    "settled": r.get("settled_at"), "stale_sec": win - r["exit_ts_epoch"],
                    "pnl_recorded": round(pnl_rec, 4), "pnl_true_expiry": round(pnl_true, 4),
                    "delta": round(pnl_true - pnl_rec, 4), "exact_bar": bool(exact),
                    "exit_reason": r.get("exit_reason")})
stale = [x for x in re_mark if x["stale_sec"] > 60]
deltas = [x["delta"] for x in re_mark]
big = sorted(stale, key=lambda x: -abs(x["delta"]))
remark_doc = {
    "n_considered": len(re_mark), "n_stale": len(stale),
    "sum_recorded": round(sum(x["pnl_recorded"] for x in re_mark), 4),
    "sum_true_expiry": round(sum(x["pnl_true_expiry"] for x in re_mark), 4),
    "delta_total": round(sum(deltas), 4),
    "delta_mean": round(statistics.mean(deltas), 4),
    "delta_p50": round(statistics.median(deltas), 4),
    "improved": sum(1 for x in deltas if x > 0.005), "worsened": sum(1 for x in deltas if x < -0.005),
    "top_abs": big[:25],
    "by_stale_bucket": {},
    "note": "기록된 청산가는 만기봉이 아니라 '정산 시점까지 존재한 마지막 봉'이다. 같은 진입·비용으로 "
            "만기(진입+7200초) 봉 종가로 다시 표기한 값(백필된 봉 사용, 판단 시점 가용성과는 별개).",
}
for lo, hi, lbl in [(0, 61, "0~60s"), (61, 300, "1~5분"), (301, 900, "5~15분"), (901, 3600, "15~60분"), (3601, 99999, "60분+")]:
    sub = [x["delta"] for x in re_mark if lo <= x["stale_sec"] <= hi]
    if sub:
        remark_doc["by_stale_bucket"][lbl] = {"n": len(sub), "sum_delta": round(sum(sub), 4), "mean_delta": round(statistics.mean(sub), 4)}

# ---------- 3) day high/low aggregation: recorded day_high vs full-day high ----------
hl = []
for r in rows.values():
    m = r.get("metrics") or {}
    if not m or not r.get("decision_epoch"):
        continue
    sym = r["symbol"]; ts = bars[sym][:, 0].astype(np.int64)
    day0 = ep(iso(r["decision_epoch"])[:10] + " 00:00:00")
    sel = (ts >= day0) & (ts <= r["decision_epoch"])
    if not sel.any():
        continue
    hi_now = float(bars[sym][sel, 2].max()); lo_now = float(bars[sym][sel, 3].min())
    rec_hi, rec_lo = m.get("day_high"), m.get("day_low")
    if not rec_hi or not rec_lo:
        continue
    hl.append({"id": r["id"], "symbol": sym, "decision": iso(r["decision_epoch"]),
               "day_high_recorded": rec_hi, "day_high_db_at_decision": hi_now,
               "high_gap_pct": round((hi_now / rec_hi - 1) * 100, 3) if rec_hi else None,
               "day_low_recorded": rec_lo, "day_low_db_at_decision": lo_now,
               "low_gap_pct": round((lo_now / rec_lo - 1) * 100, 3) if rec_lo else None,
               "pnl": r.get("pnl_pct")})
bad = [x for x in hl if x["high_gap_pct"] is not None and abs(x["high_gap_pct"]) > 0.5]
hl_doc = {"n": len(hl), "n_high_mismatch_gt0.5pct": len(bad),
          "high_mismatch_sample": sorted(bad, key=lambda x: -abs(x["high_gap_pct"]))[:20],
          "note": "day_high/low는 KST 자정부터 '수신된 봉'으로 누적된다. 백필된 봉까지 포함한 DB 값과 "
                  "판단 시점 기록값을 비교했다(차이 0.5% 초과만 표시). 차이는 대부분 수신 공백·백필 구간이다."}

# ---------- 4) unique events & recall ----------
def dedupe_events(recs, gap_sec, key="market", name="name", price="cur_price"):
    recs = sorted(recs, key=lambda x: x["detected_at"])
    events = []
    last = {}
    for x in recs:
        sym = x.get(key); t = ep(x["detected_at"])
        prev = last.get(sym)
        if prev and t - prev["last_ts"] <= gap_sec:
            prev["last_ts"] = t
            prev["n"] += 1
            prev["path"].append({"t": x["detected_at"], "px": x.get(price), "jump": x.get("jump_pct_since_prev")})
            prev["max_jump"] = max(prev["max_jump"], x.get("jump_pct_since_prev") or 0)
        else:
            ev = {"symbol": sym, "name": x.get(name), "start_ts": t, "last_ts": t, "n": 1, "max_jump": x.get("jump_pct_since_prev") or 0,
                  "path": [{"t": x["detected_at"], "px": x.get(price), "jump": x.get("jump_pct_since_prev")}]}
            events.append(ev); last[sym] = ev
    return events

up_sp = json.load(open("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/surge_patterns.json"))["surges"]
win_start = ep("2026-11-24 04:00"); win_end = ep("2026-11-25 04:00")
up_win = [x for x in up_sp if win_start <= ep(x["detected_at"]) < win_end]
up_events = dedupe_events(up_win, 1800)
up_all_events = dedupe_events(up_sp, 1800)

# GEN3 signals for recall
sigs = [r for r in rows.values() if r.get("decision_epoch")]
sigs_sorted = sorted(sigs, key=lambda r: r["decision_epoch"])

def recall_at(events, k_minutes=60):
    hit = 0; leads = []
    for ev in events:
        cand = [s for s in sigs_sorted if s["symbol"] == ev["symbol"] and ev["start_ts"] - k_minutes * 60 <= s["decision_epoch"] <= ev["start_ts"]]
        if cand:
            hit += 1
            leads.append((ev["start_ts"] - cand[-1]["decision_epoch"]) / 60.0)
    return hit, leads

hit, leads = recall_at(up_events)
# repeat-detection cases called out in the directive
named = {}
for nm in ("USDS", "EGLD"):
    recs = [x for x in up_sp if nm in (x.get("market") or "") + (x.get("name") or "")]
    evs = dedupe_events(recs, 1800)
    named[nm] = {"raw_detections": len(recs), "unique_events": len(evs),
                 "events": [{"start": iso(e["start_ts"]), "n": e["n"], "max_jump": e["max_jump"],
                             "path_len": len(e["path"])} for e in evs]}
# FP: GEN3 signals in the save window with no +5% surge within 60 min after
fp = 0; n_sig_win = 0
for s in sigs:
    if not (win_start <= s["decision_epoch"] < win_end):
        continue
    n_sig_win += 1
    a = bars.get(s["symbol"]); ts = a[:, 0].astype(np.int64)
    i0 = np.searchsorted(ts, s["decision_epoch"]); i1 = np.searchsorted(ts, s["decision_epoch"] + 3600)
    if i0 >= len(a) or i1 <= i0 + 2:
        continue
    base = float(a[i0, 4])
    if float(a[i0:i1, 2].max()) >= base * 1.05:
        pass
    else:
        fp += 1

events_doc = {
    "window": [iso(win_start), iso(win_end)],
    "up_surge_records_in_window": len(up_win),
    "up_unique_events_in_window": len(up_events),
    "preserved_log_figure": {"report_0400": "62건 중 9건 포착(14.5%)", "basis": "surge_patterns 보존 로그 내 창 안 기록"},
    "unique_event_recall_60min": {"hit": hit, "events": len(up_events), "rate": round(hit / len(up_events), 4) if up_events else None,
                                  "lead_minutes_p50": round(statistics.median(leads), 1) if leads else None},
    "raw_record_recall_60min": None,
    "signals_in_window": n_sig_win, "signals_without_5pct_60min": fp,
    "false_positive_rate": round(fp / n_sig_win, 4) if n_sig_win else None,
    "named_repeat_cases": named,
    "events": [{"symbol": e["symbol"], "name": e["name"], "start": iso(e["start_ts"]), "n_detections": e["n"], "max_jump": e["max_jump"]} for e in up_events],
    "all_preserved_unique_events": len(up_all_events),
}
raw_hit, _ = (0, None)
for ev in up_win:
    cand = [s for s in sigs_sorted if s["symbol"] == ev["market"] and ep(ev["detected_at"]) - 3600 <= s["decision_epoch"] <= ep(ev["detected_at"])]
    if cand:
        raw_hit += 1
events_doc["raw_record_recall_60min"] = {"hit": raw_hit, "records": len(up_win), "rate": round(raw_hit / len(up_win), 4) if up_win else None}

json.dump(gap_doc, open(ART + "/coverage_gaps.json", "w"), ensure_ascii=False, indent=1)
json.dump(remark_doc, open(ART + "/true_expiry_remark.json", "w"), ensure_ascii=False, indent=1)
json.dump(hl_doc, open(ART + "/dayhl_audit.json", "w"), ensure_ascii=False, indent=1)
json.dump(events_doc, open(ART + "/unique_events.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({"gaps": gap_doc, "remark": {k: v for k, v in remark_doc.items() if k not in ("top_abs",)},
                  "hl": {k: v for k, v in hl_doc.items() if k != "high_mismatch_sample"},
                  "events": {k: v for k, v in events_doc.items() if k != "events"}}, ensure_ascii=False, indent=1))
