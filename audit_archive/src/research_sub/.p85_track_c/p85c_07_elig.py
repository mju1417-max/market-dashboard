#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 5항 — 300초 유효 정합 · 지연 스트레스 · 사후 Top-K vs 실시간 순차 · 예측 필드 · 3시장 실전 발송 자격."""
import json, numpy as np, datetime as dt, statistics, random, glob, sqlite3, hashlib

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
FROZ = "<WORKSPACE>/research/.p85_track_c/frozen"
UPDB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = dt.timezone(dt.timedelta(hours=9))
FEE, SLIP, E0, SLOTS = 0.0005, 0.0005, 100.0, 3

def ep(s):
    s = s.replace("T", " ")[:19]
    if len(s) == 16: s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
def iso(e): return dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

bars = dict(np.load(ART + "/bars_cache.npz")); TS = {k: v[:, 0].astype(np.int64) for k, v in bars.items()}
con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)
RECV = {}
for m, b, r in con.execute("select market,bar_ts,received_at from bar_receipts"):
    RECV.setdefault(m, {})[b] = min(r, RECV.get(m, {}).get(b, 1 << 62))
d = json.load(open(sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]))
arc = [json.loads(l) for l in open(sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1])]
rows = {r["id"]: dict(r, _src="archive") for r in arc}
for r in d["closed"]: rows[r["id"]] = dict(r, _src="live")
ent = [r for r in rows.values() if r.get("entry_ts_epoch") and r.get("net_entry_price")]

def px_available(sym, t_target, grace=600, look=3600):
    a = bars[sym]; ts = TS[sym]; rec = RECV.get(sym, {})
    i = int(np.searchsorted(ts, t_target, side="left"))
    while i < len(a) and ts[i] <= t_target + look:
        rv = rec.get(int(ts[i]))
        if rv is not None and rv <= t_target + grace:
            return float(a[i, 4]), int(ts[i])
        i += 1
    return None

# ---------- (a) 300초 유효 정합 ----------
delays = [r.get("entry_after_decision_sec") for r in ent if r.get("entry_after_decision_sec") is not None]
fill300 = sum(1 for x in delays if x <= 300)
fill = {"signals": d["stats"]["signals_detected"], "entries": d["stats"]["entries"], "no_fill": d["stats"]["no_fill"],
        "fill_rate": round(d["stats"]["entries"] / (d["stats"]["entries"] + d["stats"]["no_fill"]), 4),
        "entry_after_decision_n": len(delays), "le_300s": fill300, "gt_300s": len(delays) - fill300,
        "gt_300s_pct": round((len(delays) - fill300) / len(delays), 4),
        "p50_sec": statistics.median(delays), "p90_sec": sorted(delays)[int(.9 * len(delays))],
        "note": "장부는 PENDING_MAX_SEC=900초까지 체결을 기다린다. 300초 유효로 바꾸면 300초 초과 체결분은 미체결이 된다."}

lab = json.load(open(ART + "/exit_rules_study.json"))
align = {"H5_300s": lab["all"]["H5"], "H120_7200s": lab["all"]["H120"],
         "holdout_H5": lab["holdout"]["H5"], "holdout_H120": lab["holdout"]["H120"],
         "mismatch": "훈련/검증 데이터셋(p83)의 net120은 체결 유효시간 900초로 계산됐다(라이브 300초보다 관대). "
                     "300초 유효 전략을 평가할 때 900초 라벨을 쓰면 체결 가능성을 과대평가한다.",
         "dataset_300s_alignment": "이번 회차는 봉 단위로 300초(5분) 라벨·평가지표를 다시 계산했다(H5). "
                                   "H5는 1,047건 중 584건만 '가용 가격'이 있어 나머지 463건은 측정 불가다."}

# ---------- (b) 지연 스트레스: 결정+300초 체결 ----------
stress = []
for r in ent:
    sym = r["symbol"]; dec = r["entry_ts_epoch"] - int(r.get("entry_after_decision_sec") or 0)
    v = px_available(sym, dec + 300)
    if v is None:
        stress.append({"id": r["id"], "filled": False, "pnl": None}); continue
    entry_px = v[0]
    net_entry = entry_px * (1 + FEE) * (1 + SLIP)
    ex = px_available(sym, v[1] + 7200)
    stress.append({"id": r["id"], "filled": True,
                   "pnl": round((ex[0] * (1 - FEE) * (1 - SLIP) / net_entry - 1) * 100, 4) if ex else None})
ok = [s for s in stress if s.get("pnl") is not None]
by_day = {}
for s in ok: by_day.setdefault(iso(ent[[x["id"] for x in ent].index(s["id"])]["entry_ts_epoch"])[:10], []).append(s["pnl"])
random.seed(3); bs = []
days = list(by_day)
if len(days) > 1:
    for _ in range(800):
        pick = [random.choice(days) for _ in days]
        v = [x for dd in pick for x in by_day[dd]]
        if v: bs.append(statistics.mean(v))
bs.sort()
stress_doc = {"n": len(stress), "filled": sum(1 for s in stress if s["filled"]),
              "fill_rate": round(sum(1 for s in stress if s["filled"]) / len(stress), 4),
              "priced": len(ok),
              "mean_pnl_pct": round(statistics.mean([s["pnl"] for s in ok]), 4) if ok else None,
              "win_rate": round(sum(1 for s in ok if s["pnl"] > 0) / len(ok), 4) if ok else None,
              "ci95_day_boot": [round(bs[int(.025 * len(bs))], 4), round(bs[int(.975 * len(bs))], 4)] if bs else None,
              "note": "결정+300초에 '그때 알 수 있던' 첫 봉 종가로 체결하고 같은 120분 보유. 모의 봉 기반."}

# ---------- (c) 사후 Top-K vs 실시간 순차 ----------
def portfolio(trades, slots=SLOTS):
    tr = sorted([t for t in trades if t.get("pnl") is not None], key=lambda t: t["entry"])
    cash, openp, fills = E0, [], []
    for t in tr:
        still = []
        for p in sorted(openp, key=lambda x: x["exit_ts"]):
            if p["exit_ts"] <= t["entry"]: cash += p["notional"] * (1 + p["net"] / 100)
            else: still.append(p)
        openp = still
        if len(openp) >= slots: continue
        n = min(cash, (cash + sum(p["notional"] for p in openp)) / slots)
        if n <= 1e-9: continue
        openp.append({"exit_ts": t["exit_ts"], "notional": n, "net": t["net"]}); cash -= n; fills.append(t)
    for p in openp: cash += p["notional"] * (1 + p["net"] / 100)
    return {"n": len(fills), "ret": round((cash / E0 - 1) * 100, 3),
            "mean": round(statistics.mean([t["net"] for t in fills]), 4) if fills else None}

pool = []
for r in ent:
    v = px_available(r["symbol"], r["entry_ts_epoch"] + 7200)
    pnl = None
    if v: pnl = (v[0] * (1 - FEE) * (1 - SLIP) / r["net_entry_price"] - 1) * 100
    pool.append({"id": r["id"], "symbol": r["symbol"], "entry": r["entry_ts_epoch"], "day": iso(r["entry_ts_epoch"])[:10],
                 "exit_ts": v[1] if v else r["entry_ts_epoch"] + 7200, "pnl": round(pnl, 4) if pnl is not None else None,
                 "turn": (r.get("metrics") or {}).get("turnover_60m_krw") or 0})
K = 15
byday = {}
for t in pool: byday.setdefault(t["day"], []).append(t)
seq, rank, oracle = [], [], []
for day, ts in byday.items():
    chron = sorted(ts, key=lambda x: x["entry"])[:K]
    seq += [dict(x, net=x["pnl"]) for x in chron]
    rk = sorted(ts, key=lambda x: -x["turn"])[:K]
    rank += [dict(x, net=x["pnl"]) for x in rk]
    orc = sorted([x for x in ts if x["pnl"] is not None], key=lambda x: -x["pnl"])[:K]
    oracle += [dict(x, net=x["pnl"]) for x in orc]
topk = {"budget_per_day": K, "days": len(byday),
        "realtime_sequential": portfolio(seq), "exante_rank_by_turnover": portfolio(rank),
        "posthoc_oracle_top15": portfolio(oracle),
        "note": "실시간 순차=그날 시각순 첫 15건(3슬롯). 사전랭크=결정시점 거래대금 상위 15건(그날 전체를 미리 안다는 가정=룩어헤드). "
                "사후 오라클=실현 손익 상위 15건(상한). 세 값의 차이가 '선정 능력'의 상한과 하한이다."}

# ---------- (d) 예측 필드 ----------
keys = set()
for r in ent[:200]: keys |= set(r.keys())
pred = {"ledger_fields": sorted(keys),
        "expected_upside": "없음", "max_upside_expected": "없음", "target_time": "없음", "target_probability": "없음",
        "existing": "mfe_pct/mae_pct(사후 실제값)만 있다",
        "status": "미측정 — 판단 시점 저장값이 없어 예측 오차를 계산할 수 없다",
        "proposal": "신규 기록부터 expected_upside_pct, target_time_min, p_reach_target, p_down_3pct 4개 필드를 추가하고, "
                    "청산 시 예측-실제 오차(MAE·Brier)를 누적한다. 운영 코드 변경은 이번 경계 밖(읽기 전용)이라 제안만 남긴다."}

# ---------- (e) 3시장 자격 ----------
def stat_block(mean, ci, n, fill_rate, extra=None):
    return {"mean_pct": mean, "ci95": ci, "n": n, "fill_rate": fill_rate, **(extra or {})}

hold = lab["holdout"]
up_gates = [
    ["G1 동결 규칙 존재", True, "GEN3 규칙·비용·120분 청산 동결(코드 sha 고정)"],
    ["G2 비용 차감 평균>0 & CI 하한>0 (독립구간)", False,
     f"holdout H120 평균 {hold['H120']['mean_pnl_pct']}% · CI {hold['H120']['ci95_day_boot']} — 0 포함"],
    ["G2' 전체 표본 평균", False, f"1,047건 평균 {round(38.087/1047,4)}% · 상위 1건 제외 시 -0.0105%/건"],
    ["G3 기준선 대비 개선", False, "동적 청산(SL/TP·트레일)·단기 만기 모두 120분 만기보다 나빴다"],
    ["G4 낙폭", False, "holdout H60 3슬롯 낙폭 4.60% · 수익 -1.94% (수익 대비 낙폭 큼)"],
    ["G5 체결 가능성", True, f"미체결 {d['stats']['no_fill']}/{d['stats']['signals_detected']} (6.2%) · 300초 초과 체결 {fill['gt_300s_pct']*100:.1f}%"],
    ["G6 예측 필드·오차 누적", False, "판단 시점 예측값 없음 → 미측정"],
    ["G7 발송 게이트 승인", False, "승인 버전 없음"],
]
kr_s16 = json.load(open(ART + "/kr_s16_reconcile.json"))
us = {"US_GEN16": {"closed": 31, "sum_pnl_pct": -4.311, "mean_pct": round(-4.311 / 31, 4), "signals": 34},
      "US_WAVE_RANK": {"closed": 2, "sum_pnl_pct": 3.887, "signals": 2}}
elig = {
    "UP": {"verdict": "실전 발송 불가", "gates": up_gates,
           "blocking": ["G2 독립구간 평균이 0 이하(CI 0 포함)", "G2' 수익이 단일 거래(SKY +49.85%)에 의존",
                        "G3 청산 규칙 개선 없음", "G6 예측 필드 미측정", "G7 승인 없음"]},
    "KR": {"verdict": "실전 발송 불가",
           "blocking": ["확정 청산 0건(진입 6·대기 38·미체결 355) — 성과 측정 불가",
                        "신호 370 ≠ 진입+미체결+대기 399 (29건 불일치)",
                        "04시 보고 '신규 진입 0'과 장부 11-24 진입 3건 불일치",
                        "일봉 20거래일 스윙 규칙은 독립 전진 표본이 아직 없다"]},
    "US": {"verdict": "실전 발송 불가",
           "blocking": [f"US_GEN16 누적 31건 평균 {round(-4.311/31,4)}% (음수)",
                        "이번 창 신규 청산 0건 · 발송 0건", "프리마켓 표본은 거래량·체결 근거 확보 전"]},
}
out = {"generated_at": dt.datetime.now(KST).isoformat(), "fill_300s": fill, "label_alignment": align,
       "delay_stress": stress_doc, "topk": topk, "prediction_fields": pred,
       "market_eligibility": elig, "all_marked": "어느 시장도 '매수 검토 가능' 아님"}
json.dump(out, open(ART + "/eligibility_300s.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in out.items() if k not in ("label_alignment",)}, ensure_ascii=False, indent=1))
