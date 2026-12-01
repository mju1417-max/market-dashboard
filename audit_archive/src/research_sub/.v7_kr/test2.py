#!/usr/bin/env python3
"""7차 KR — 신호 이후 +5% 도달(진입기준) 성과, 오경보 원인 분해, 필터 변형."""
import json, pickle
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]


def load():
    with open(OUT + "/cache.pkl", "rb") as f:
        cache = pickle.load(f)
    with open(OUT + "/derived.pkl", "rb") as f:
        der = pickle.load(f)
    return cache, der


def fwd(a, i, lo=900, hi=3600):
    """신호봉 종가 대비 [t+lo, t+hi] 구간 최대 고가/종가 상승률, +5% 도달 시각, 최대 낙폭."""
    ts = a[:, 0].astype(np.int64); h = a[:, 2]; l = a[:, 3]; c = a[:, 4]
    t = int(ts[i]); c0 = float(c[i])
    j0 = int(np.searchsorted(ts, t + lo, "left"))
    j1 = int(np.searchsorted(ts, t + hi, "right"))
    if j0 >= j1:
        return None
    hs = h[j0:j1]; cs = c[j0:j1]; ls = l[j0:j1]; tt = ts[j0:j1]
    mx_h = float(hs.max()) / c0 - 1.0
    mx_c = float(cs.max()) / c0 - 1.0
    mn_l = float(ls.min()) / c0 - 1.0
    hit_idx = np.where(hs / c0 - 1.0 >= 0.05)[0]
    t5 = round(float(tt[hit_idx[0]] - t) / 60.0, 1) if len(hit_idx) else None
    return dict(max_high_pct=round(mx_h * 100, 2), max_close_pct=round(mx_c * 100, 2),
                max_dd_pct=round(mn_l * 100, 2), t_to_5=t5, bars=int(len(hs)))


def bucket(f):
    tod = f["tod"]
    if tod < 570:
        return "open_30m"
    if tod < 720:
        return "morning"
    if tod < 870:
        return "afternoon"
    return "close_60m"


def classify(f):
    if f["tod"] < 570 and (f["gap_pct"] or 0) >= 2.0:
        return "open_gap"
    p60 = f["prior60"]
    if (p60 is not None and p60 <= -0.5) or f["dist_high_pct"] <= -2.0:
        return "intraday_rebound"
    if p60 is not None and p60 > 0 and f["dist_high_pct"] > -1.0:
        return "uptrend_accelerate"
    return "flat_other"


def wci(k, n):
    if n == 0:
        return None
    p = k / n
    z = 1.96
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5) / den
    return [round(100 * max(0, mid - half), 1), round(100 * min(1, mid + half), 1)]


def main():
    cache, der = load()
    data = cache["data"]
    res = {"entry_metrics": {}, "decomposition": {}, "filters": {}, "facets": {}}

    # 신호별 성과 계산 (규칙·신호 단위)
    perf = {}
    for rule in ("ACCEL", "S3", "VOL3X"):
        rows = []
        for sym, lst in der["sig"][rule].items():
            a = data[sym]
            for f in lst:
                if f["sym_day"] not in DAYS6:
                    continue
                fm = fwd(a, f["idx"])
                if fm is None:
                    continue
                r = dict(symbol=sym, day=f["sym_day"], **f, **fm)
                r["cls"] = classify(f)
                r["bucket"] = bucket(f)
                r["hit5"] = bool(fm["t_to_5"] is not None)
                r["hit5_close"] = fm["max_close_pct"] >= 5.0
                rows.append(r)
        perf[rule] = rows
        cell = {}
        for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
            rr = [r for r in rows if r["day"] in ds]
            n = len(rr); hit = sum(r["hit5"] for r in rr)
            nd = len(ds)
            cell[w] = {"signals": n, "signals_per_day": round(n / nd, 1),
                       "hit5_entry": hit, "hit5_rate_pct": round(100 * hit / n, 2) if n else None,
                       "hit5_ci95": wci(hit, n),
                       "fp_per_day": round((n - hit) / nd, 1),
                       "median_max_high_pct": round(float(np.median([r["max_high_pct"] for r in rr])), 2) if rr else None,
                       "mean_max_high_pct": round(float(np.mean([r["max_high_pct"] for r in rr])), 2) if rr else None,
                       "median_t_to_5": round(float(np.median([r["t_to_5"] for r in rr if r["t_to_5"]])), 1) if hit else None,
                       "mean_max_dd_pct": round(float(np.mean([r["max_dd_pct"] for r in rr])), 2) if rr else None}
        res["entry_metrics"][rule] = cell

    # ---- ACCEL 오경보 원인 분해 ----
    rows = perf["ACCEL"]
    dec = {}
    for cls in ("open_gap", "intraday_rebound", "uptrend_accelerate", "flat_other"):
        rr = [r for r in rows if r["cls"] == cls]
        n = len(rr); hit = sum(r["hit5"] for r in rr)
        dec[cls] = {"signals": n, "share_of_signals_pct": round(100 * n / len(rows), 1),
                    "hit5": hit, "hit_rate_pct": round(100 * hit / n, 2) if n else None,
                    "fp": n - hit, "fp_per_day": round((n - hit) / 6, 1),
                    "share_of_fp_pct": round(100 * (n - hit) / max(len(rows) - sum(r["hit5"] for r in rows), 1), 1),
                    "median_max_high_pct": round(float(np.median([r["max_high_pct"] for r in rr])), 2) if rr else None,
                    "mean_max_dd_pct": round(float(np.mean([r["max_dd_pct"] for r in rr])), 2) if rr else None}
    res["decomposition"]["accel_by_context"] = dec
    # 실패 유형: 즉시 역전 / 완만한 상승(<5%) / 횡보
    fp = [r for r in rows if not r["hit5"]]
    typ = {"reversal_below_entry": sum(1 for r in fp if r["max_high_pct"] < 1.0),
           "slow_climb_1_5pct": sum(1 for r in fp if 1.0 <= r["max_high_pct"] < 5.0),
           "close_below_entry_at_max": sum(1 for r in fp if r["max_close_pct"] < 0)}
    res["decomposition"]["accel_fp_types"] = {k: {"n": v, "pct": round(100 * v / max(len(fp), 1), 1)} for k, v in typ.items()}
    # 시간대·데이터 품질·변동성 facet
    for key, groups in (("bucket", ["open_30m", "morning", "afternoon", "close_60m"]),
                        ("cov_bucket", ["lt20", "20_44", "45_59", "ge60"]),
                        ("ret5_bucket", ["2_3", "3_5", "ge5"])):
        out = {}
        for g in groups:
            if key == "cov_bucket":
                rr = [r for r in rows if (g == "lt20" and r["cov60"] < 20) or (g == "20_44" and 20 <= r["cov60"] < 45)
                      or (g == "45_59" and 45 <= r["cov60"] < 60) or (g == "ge60" and r["cov60"] >= 60)]
            elif key == "ret5_bucket":
                rr = [r for r in rows if (g == "2_3" and r["ret5"] < 3) or (g == "3_5" and 3 <= r["ret5"] < 5)
                      or (g == "ge5" and r["ret5"] >= 5)]
            else:
                rr = [r for r in rows if r["bucket"] == g]
            n = len(rr); hit = sum(r["hit5"] for r in rr)
            out[g] = {"signals": n, "signals_per_day": round(n / 6, 1), "hit5_rate_pct": round(100 * hit / n, 2) if n else None,
                      "fp_per_day": round((n - hit) / 6, 1)}
        res["facets"][key] = out

    # ---- 필터 변형 (사전지식 기반, 재적합 없음) ----
    fl = {}
    defs = {
        "ACCEL_raw": lambda r: True,
        "ACCEL_no_open30": lambda r: r["bucket"] != "open_30m",
        "ACCEL_trend_only": lambda r: (r["prior60"] is None or r["prior60"] > 0) and r["dist_high_pct"] > -1.0,
        "ACCEL_trend+vwap": lambda r: (r["prior60"] is not None and r["prior60"] > 0) and r["above_vwap"] and r["dist_high_pct"] > -1.0,
        "ACCEL_trend+cov": lambda r: (r["prior60"] is not None and r["prior60"] > 0) and r["dist_high_pct"] > -1.0 and r["cov60"] >= 55,
        "ACCEL_trend+vwap+late": lambda r: (r["prior60"] is not None and r["prior60"] > 0) and r["above_vwap"] and r["dist_high_pct"] > -1.0 and r["bucket"] != "open_30m",
    }
    for name, fn in defs.items():
        rr = [r for r in rows if fn(r)]
        n = len(rr); hit = sum(r["hit5"] for r in rr)
        fl[name] = {"signals": n, "per_day": round(n / 6, 1), "hit5": hit,
                    "hit5_rate_pct": round(100 * hit / n, 2) if n else None, "fp_per_day": round((n - hit) / 6, 1),
                    "hit_rate_ci95": wci(hit, n)}
    res["filters"] = fl
    with open(OUT + "/entry.json", "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    # 신호 단위 원본 저장(후속 분석용)
    with open(OUT + "/signals.pkl", "wb") as f:
        pickle.dump(perf, f, protocol=4)
    print(json.dumps(res["entry_metrics"], ensure_ascii=False, indent=1))
    print(json.dumps(res["decomposition"], ensure_ascii=False, indent=1))
    print(json.dumps(res["filters"], ensure_ascii=False, indent=1))
    print(json.dumps(res["facets"], ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
