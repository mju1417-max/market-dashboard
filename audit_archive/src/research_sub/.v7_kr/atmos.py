#!/usr/bin/env python3
"""7차 KR — 구조적 상한(종목 커버리지)·6차 검정 편향 정량."""
import json, pickle
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]
DIDX = {d: k for k, d in enumerate(DAYS6)}
DAY0 = {d: int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) for d in DAYS6}


def day_of(t):
    return datetime.fromtimestamp(t + 9 * 3600, timezone.utc).strftime("%Y-%m-%d")


def main():
    cache = pickle.load(open(OUT + "/cache.pkl", "rb"))
    der = pickle.load(open(OUT + "/derived.pkl", "rb"))
    data = cache["data"]
    ev = {s: sorted(e["ts"] for e in lst if e["kind"] == "intraday") for s, lst in der["ev_strict"].items()}
    res = {}

    # (1) 종목별 dense60 가용일 → 사건 모집단 분할
    dense_sym_day = set()
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64)
        if len(ts) < 61:
            continue
        d = (ts[60:] - ts[:-60]) == 3600
        for k in np.where(d)[0]:
            dense_sym_day.add((sym, day_of(int(ts[k + 60]))))
    tot = 0; in_dense = 0; in_sig_symbols = 0
    sig_syms = {sym for sym, lst in der["sig"]["ACCEL"].items() for r in lst if r["sym_day"] in DIDX}
    for sym, lst in ev.items():
        for t in lst:
            dd = day_of(t)
            if dd not in DIDX:
                continue
            tot += 1
            if (sym, dd) in dense_sym_day:
                in_dense += 1
            if sym in sig_syms:
                in_sig_symbols += 1
    res["event_universe"] = {
        "intraday_events": tot,
        "in_dense60_symbol_days": in_dense,
        "share_dense60_pct": round(100 * in_dense / tot, 1),
        "in_symbols_that_ever_signal": in_sig_symbols,
        "share_signal_symbols_pct": round(100 * in_sig_symbols / tot, 1),
        "note": "dense60 조건은 ACCEL이 신호를 낼 수 있는 종목·날의 상한. 전체 사건 중 이 모집단 비중이 곧 구조적 recall 상한."}

    # (2) ACCEL recall을 '도달 가능한 사건' 기준으로
    acc_hit = set()
    for sym, lst in der["sig"]["ACCEL"].items():
        for r in lst:
            if r["sym_day"] not in DIDX:
                continue
            for e in ev.get(sym, []):
                if 900 <= e - r["ts"] <= 3600:
                    acc_hit.add((sym, e))
    att = [(s, t) for s, lst in ev.items() for t in lst if (s, day_of(t)) in dense_sym_day and day_of(t) in DIDX]
    hit_att = [x for x in att if x in acc_hit]
    res["recall_vs_attainable"] = {
        "events_attainable": len(att), "events_hit": len(hit_att),
        "recall_pct_of_attainable": round(100 * len(hit_att) / max(len(att), 1), 2),
        "recall_pct_of_all": round(100 * len(hit_att) / max(tot, 1), 2),
        "note": "전체 사건 recall은 6~8%지만, ACCEL이 관측 가능한 종목·시점의 사건만 놓고 보면 그 값이 더 높다(구조적 상한 분리)."}

    # (3) 6차 이동검정이 보존한 신호 개수
    rng = np.random.default_rng(11)
    kept = []
    for w, ds in (("H1", H1), ("H2", H2)):
        by = {}
        for sym, lst in der["sig"]["ACCEL"].items():
            for r in lst:
                if r["sym_day"] in ds:
                    by.setdefault(sym, []).append(r["ts"])
        allowed = {DIDX[d] for d in ds}
        n_orig = sum(len(v) for v in by.values())
        for _ in range(200):
            k = 0
            for s, ss in by.items():
                sh = int(rng.integers(900, 86400 * 3))
                k += sum(1 for t in ss if DIDX.get(day_of(t + sh)) in allowed)
            kept.append(k / n_orig)
    res["eval6_null_count_bias"] = {
        "signals_kept_mean_fraction": round(float(np.mean(kept)), 3),
        "signals_lost_pct": round(100 * (1 - float(np.mean(kept))), 1),
        "note": "6차 이동검정은 이동 후 창 밖으로 나간 신호를 버려 귀무분포의 신호 수가 원본보다 적다 → null TP를 낮춰 lift를 과대평가"}

    # (4) 시간 군집: 같은 분에 여러 종목 사건(시장 공통 충격)
    per_min = {}
    for s, lst in ev.items():
        for t in lst:
            d = day_of(t)
            if d in DIDX:
                per_min[(d, t // 60)] = per_min.get((d, t // 60), 0) + 1
    vals = sorted(per_min.values())
    res["clustering"] = {
        "minutes_with_any_event": len(vals),
        "mean_events_per_event_minute": round(float(np.mean(vals)), 2),
        "share_events_in_minutes_with_ge5": round(100 * sum(v for v in vals if v >= 5) / sum(vals), 1),
        "max_minute": max(vals),
        "note": "시장 공통 충격(같은 분 다종목 동시 급등)이 사건의 상당 부분 → 종목별 이동검정은 이 상관을 깨고, 전종목 동일 회전만 이를 보존"}
    json.dump(res, open(OUT + "/atmos.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
