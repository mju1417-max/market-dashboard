#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 2항 — 성공/실패 비교 · 진입시점 관측 대조군 · 시장 대비 초과수익 · 상위일/상위거래 제외 · 독립구간 검증."""
import json, numpy as np, datetime as dt, statistics, random, glob, math

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
KST = dt.timezone(dt.timedelta(hours=9))
def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

bars = {k: v for k, v in np.load(ART + "/bars_cache.npz").items()}
TS = {k: v[:, 0].astype(np.int64) for k, v in bars.items()}
d = json.load(open(sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]: rows[r["id"]] = dict(r, _src="live")

# --- 사전 계산: 종목별 60분 거래대금(롤링), 24시간 레인지
def roll_turnover(a):
    v = a[:, 5] * a[:, 4]
    c = np.cumsum(np.insert(v, 0, 0))
    out = np.empty(len(v)); out[:] = np.nan
    idx = np.arange(len(v))
    lo = np.maximum(0, idx - 59)
    out = (c[idx + 1] - c[lo]) / np.maximum(1, idx - lo + 1) * 60  # 시간당 환산 근사
    return out
TURN = {k: roll_turnover(v) for k, v in bars.items()}
def prev24_range(sym, t):
    ts = TS[sym]; i = np.searchsorted(ts, t) - 1
    if i < 60: return None
    j = max(0, i - 1440)
    hi = bars[sym][j:i + 1, 2].max(); lo = bars[sym][j:i + 1, 3].min()
    return (hi / lo - 1) * 100 if lo > 0 else None

def fwd_net(sym, t_decision, delay=60, hold=7200, cost=0.002):
    a = bars[sym]; ts = TS[sym]
    i0 = np.searchsorted(ts, t_decision + delay, side="left")
    if i0 >= len(a): return None
    entry = a[i0, 1]
    i1 = np.searchsorted(ts, ts[i0] + hold, side="right") - 1
    if i1 <= i0: return None
    exitp = a[i1, 4]
    return (exitp * (1 - cost / 2) / (entry * (1 + cost / 2)) - 1) * 100

def beta_prior(sym, t, n=120):
    a = bars[sym]; b = bars.get("KRW-BTC")
    if b is None: return None
    ts = TS[sym]; i = np.searchsorted(ts, t)
    if i < n + 2: return None
    tsb = TS["KRW-BTC"]; j = np.searchsorted(tsb, t)
    if j < n + 2: return None
    rs = np.diff(a[i - n:i, 4]) / a[i - n:i - 1, 4]
    rb = np.diff(b[j - n:j, 4]) / b[j - n:j - 1, 4]
    m = min(len(rs), len(rb)); rs, rb = rs[-m:], rb[-m:]
    var = rb.var()
    if var <= 0: return None
    return float(np.cov(rs, rb)[0, 1] / var)

import os
CACHE = ART + "/control_rows.json"
REMARK = {}
try:
    _rm = json.load(open(ART + "/true_expiry_remark.json"))
    for _x in _rm.get("top_abs", []):
        pass
except Exception:
    pass
recs = []
if os.path.exists(CACHE):
    recs = json.load(open(CACHE))
for r in ([] if recs else rows.values()):
    m = r.get("metrics") or {}
    if not m or not r.get("decision_epoch") or r.get("pnl_pct") is None: continue
    if r.get("exit_reason") not in ("120분 만기", "TP", "120분 만기(데이터 공백)"): continue
    t = r["decision_epoch"]; sym = r["symbol"]
    pnl = float(r["pnl_pct"])
    turn = m.get("turnover_60m_krw") or r.get("liquidity_turnover_60m")
    rng = m.get("day_range_pct")
    # 대조군: 같은 시점, 거래대금 0.5~2배, 직전 24h 레인지 ±50%
    cand = []
    for s in bars:
        if s == sym: continue
        ts = TS[s]; i = np.searchsorted(ts, t) - 1
        if i < 5: continue
        tt = TURN[s][i]
        if not np.isfinite(tt) or tt <= 0: continue
        if turn and not (0.5 * turn <= tt <= 2.0 * turn): continue
        rr = prev24_range(s, t)
        if rr is None: continue
        if rng and not (0.5 * rng <= rr <= 1.5 * rng): continue
        cand.append((s, tt, rr))
    random.seed(hash(r["id"]) % 10 ** 6)
    sample = random.sample(cand, min(10, len(cand))) if cand else []
    ctrl = []
    for s_, _, _ in sample:
        v = fwd_net(s_, t)
        if v is not None: ctrl.append(v)
    market = []
    random.seed(7)
    msamp = random.sample([s for s in bars if s != sym], 40)
    for s_ in msamp:
        v = fwd_net(s_, t)
        if v is not None: market.append(v)
    btc = fwd_net("KRW-BTC", t) if "KRW-BTC" in bars else None
    beta = beta_prior(sym, t)
    recs.append({"id": r["id"], "symbol": sym, "decision": iso(t), "day": iso(t)[:10], "pnl": pnl,
                 "mfe": r.get("mfe_pct"), "mae": r.get("mae_pct"),
                 "win": pnl > 0,
                 "pos": m.get("intraday_pos"), "range": rng, "ret60": m.get("ret_60m_pct"),
                 "turn": turn, "minute": m.get("kst_minute_of_day"), "stale": r.get("staleness_sec"),
                 "entry_delay": r.get("entry_after_decision_sec"),
                 "n_ctrl": len(ctrl), "ctrl_med": statistics.median(ctrl) if ctrl else None,
                 "mkt_med": statistics.median(market) if market else None,
                 "btc_ret": btc, "beta": beta,
                 "excess_ctrl": (pnl - statistics.median(ctrl)) if ctrl else None,
                 "excess_mkt": (pnl - statistics.median(market)) if market else None,
                 "excess_beta": (pnl - (beta or 1.0) * btc) if btc is not None else None})

# 동일 회계: 기록 청산가 대신 만기(진입+7200초) 봉 종가로 다시 표기(true_expiry_remark 와 합치)
try:
    audit = json.load(open(ART + "/liquidation_audit.json"))["rows"]
    for a in audit:
        if a.get("pnl_recomputed") is not None:
            REMARK[a["id"]] = a["pnl_recomputed"]
    import sqlite3
    con = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db?mode=ro", uri=True)
    for x in recs:
        r = rows.get(x["id"])
        if not r or not r.get("entry_ts_epoch"): continue
        win = r["entry_ts_epoch"] + 7200
        a = bars.get(r["symbol"])
        ts = TS[r["symbol"]]
        i = np.searchsorted(ts, win, side="right") - 1
        if i < 0: continue
        ne = r.get("net_entry_price")
        if not ne: continue
        x["pnl_recorded"] = x.get("pnl_recorded", x["pnl"])
        if r.get("exit_reason") not in ("120분 만기", "120분 만기(데이터 공백)"):
            x["pnl"] = x["pnl_recorded"]; x["win"] = x["pnl"] > 0
            continue
        x["pnl"] = round((float(a[i, 4]) * 0.9995 * 0.9995 / ne - 1) * 100, 4)
        x["win"] = x["pnl"] > 0
except Exception as e:
    print("re-mark skipped", e)
json.dump(recs, open(CACHE, "w"), ensure_ascii=False)

# --- 성공/실패 특성 비교
def agg(key, f):
    w = [v for v in (f(x) for x in recs if x["win"]) if v is not None]
    l = [v for v in (f(x) for x in recs if not x["win"]) if v is not None]
    return {"win_n": len(w), "win_mean": round(statistics.mean(w), 3) if w else None,
            "loss_n": len(l), "loss_mean": round(statistics.mean(l), 3) if l else None}
features = {k: agg("id", (lambda kk: lambda x: x[kk])(k)) for k in ("pos", "range", "ret60", "minute", "stale", "entry_delay")}
features["turn_log10"] = agg("id", lambda x: math.log10(x["turn"]) if x["turn"] else None)

# --- 초과수익 통계 (일자 부트스트랩 CI)
def mean(v): return statistics.mean(v) if v else None
def ci_day(vals_by_day, B=2000, seed=11):
    days = list(vals_by_day)
    if len(days) < 2: return None
    random.seed(seed); means = []
    for _ in range(B):
        pick = [random.choice(days) for _ in days]
        allv = [v for d_ in pick for v in vals_by_day[d_]]
        if allv: means.append(statistics.mean(allv))
    means.sort(); return [round(means[int(0.025 * len(means))], 4), round(means[int(0.975 * len(means))], 4)]

def group_by_day(sel, key):
    g = {}
    for x in sel:
        if x[key] is not None: g.setdefault(x["day"], []).append(x[key])
    return g
allv = recs
summary = {
    "n": len(allv), "mean_pnl": round(mean([x["pnl"] for x in allv]), 4),
    "win_rate": round(sum(1 for x in allv if x["win"]) / len(allv), 4),
    "mean_excess_ctrl": round(mean([x["excess_ctrl"] for x in allv if x["excess_ctrl"] is not None]), 4),
    "ci_excess_ctrl": ci_day(group_by_day(allv, "excess_ctrl")),
    "mean_excess_mkt": round(mean([x["excess_mkt"] for x in allv if x["excess_mkt"] is not None]), 4),
    "ci_excess_mkt": ci_day(group_by_day(allv, "excess_mkt")),
    "mean_excess_beta": round(mean([x["excess_beta"] for x in allv if x["excess_beta"] is not None]), 4),
    "ci_excess_beta": ci_day(group_by_day(allv, "excess_beta")),
    "mean_ctrl": round(mean([x["ctrl_med"] for x in allv if x["ctrl_med"] is not None]), 4),
    "mean_mkt": round(mean([x["mkt_med"] for x in allv if x["mkt_med"] is not None]), 4),
    "coverage_ctrl": round(sum(1 for x in allv if x["n_ctrl"] > 0) / len(allv), 4),
}

# --- 상위 일자/거래 제외
by_day = {}
for x in allv: by_day.setdefault(x["day"], []).append(x["pnl"])
day_sum = {k: sum(v) for k, v in by_day.items()}
top_days = sorted(day_sum.items(), key=lambda kv: -kv[1])[:5]
tot = sum(x["pnl"] for x in allv)
excl = {
    "total": round(tot, 3), "top_days": [(k, round(v, 2), len(by_day[k])) for k, v in top_days],
    "total_excl_top1day": round(tot - top_days[0][1], 3),
    "total_excl_top3day": round(tot - sum(v for _, v in top_days[:3]), 3),
    "per_day": {k: {"n": len(v), "sum": round(sum(v), 3), "mean": round(sum(v) / len(v), 3)} for k, v in sorted(by_day.items())},
}

# --- 반등/손실 사례에서 조건 도출 → 독립 구간 검증
CUT = ep("2026-11-24 00:00")
deriv = [x for x in allv if ep(x["decision"]) < CUT]
valid = [x for x in allv if ep(x["decision"]) >= CUT]
def test_rule(sel, rule):
    s = [x for x in sel if rule(x)]
    return {"n": len(s), "mean": round(mean([x["pnl"] for x in s]), 4) if s else None,
            "win_rate": round(sum(1 for x in s if x["win"]) / len(s), 4) if s else None}
rules = {
    "A: pos≤0.05 & ret60≤-2.5": lambda x: x["pos"] is not None and x["pos"] <= 0.05 and x["ret60"] is not None and x["ret60"] <= -2.5,
    "B: pos≤0.15 & ret60 -1.5~-2.5": lambda x: x["pos"] is not None and x["pos"] <= 0.15 and x["ret60"] is not None and -2.5 < x["ret60"] <= -1.5,
    "C: 거래대금≥1억": lambda x: x["turn"] is not None and x["turn"] >= 1e8,
    "D: 새벽(0~6시)": lambda x: x["minute"] is not None and x["minute"] < 360,
    "E: 오후(12~18시)": lambda x: x["minute"] is not None and 720 <= x["minute"] < 1080,
    "F: 진입지연≤120초": lambda x: x["entry_delay"] is not None and x["entry_delay"] <= 120,
}
validation = {k: {"derive": test_rule(deriv, r), "validate": test_rule(valid, r), "all": test_rule(allv, r)} for k, r in rules.items()}

out = {"generated_at": dt.datetime.now(KST).isoformat(), "n": len(recs), "features": features, "summary": summary,
       "exclusion": excl, "rules": validation,
       "segments": {"derive_until": iso(CUT), "derive_n": len(deriv), "validate_from": iso(CUT), "validate_n": len(valid)},
       "method": "대조군: 같은 결정 시각, 60분 거래대금 0.5~2배·직전 24h 레인지 0.5~1.5배 종목 10개 무작위(시드=ID). "
                 "시장: 무작위 40종목 중앙값. 베타: 직전 120분 1분수익률 회귀(진입 이전 자료만). "
                 "모두 동일 진입(결정+60초 첫 봉 시가)·만기(진입+7200초 봉 종가)·왕복 0.2% 비용.",
       "rows": recs,
       "mean_excess_ctrl_excl_sky": round(statistics.mean([x["excess_ctrl"] for x in recs if x["excess_ctrl"] is not None and x["symbol"] != "KRW-SKY"]), 4),
       "mean_pnl_excl_sky": round(statistics.mean([x["pnl"] for x in recs if x["symbol"] != "KRW-SKY"]), 4),
       "sum_pnl_excl_sky": round(sum(x["pnl"] for x in recs if x["symbol"] != "KRW-SKY"), 3)}
json.dump(out, open(ART + "/control_study.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in out.items() if k != "rows"}, ensure_ascii=False, indent=1))
