#!/usr/bin/env python3
"""7차 KR — 수신지연 반영 실행가능 성과(진입 3·5분 지연), 포착률 정의별 정합."""
import json, pickle
from datetime import datetime, timezone, timedelta
import numpy as np

OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]


def hit_delayed(a, t, delay_s, lo=900, hi=3600):
    ts = a[:, 0].astype(np.int64); h = a[:, 2]; c = a[:, 4]
    j = int(np.searchsorted(ts, t + delay_s, "left"))   # 지연 후 첫 체결 가능 봉
    if j >= len(ts) or c[j] <= 0:
        return None
    c0 = float(c[j]); t0 = int(ts[j])
    k0 = int(np.searchsorted(ts, t0 + lo, "left")); k1 = int(np.searchsorted(ts, t0 + hi, "right"))
    if k0 >= k1:
        return None
    return 1 if float(h[k0:k1].max()) / c0 - 1.0 >= 0.05 else 0


def main():
    cache = pickle.load(open(OUT + "/cache.pkl", "rb"))
    sig = pickle.load(open(OUT + "/signals.pkl", "rb"))
    data = cache["data"]
    res = {}
    for rule in ("ACCEL", "S3"):
        rows = sig[rule]
        for delay in (0, 180, 300):
            dkey = "delay_" + (str(delay) if delay == 0 else "%dm" % (delay // 60))
            out = {}
            for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
                rr = [r for r in rows if r["day"] in ds]
                vals = [hit_delayed(data[r["symbol"]], r["ts"], delay) for r in rr]
                v = [x for x in vals if x is not None]
                p = sum(v) / len(v) if v else 0
                out[w] = {"evaluable": len(v), "hits": int(sum(v)),
                          "hit_rate_pct": round(100 * p, 2) if v else None,
                          "ci95_pp": round(196 * (max(p * (1 - p), 0) / len(v)) ** 0.5, 1) if v else None,
                          "unevaluable": len(vals) - len(v)}
            res.setdefault(rule, {})[dkey] = out
    # close-basis
        out = {}
        for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
            rr = [r for r in rows if r["day"] in ds]
            n = len(rr); h = sum(1 for r in rr if r["hit5_close"])
            out[w] = {"n": n, "hits": h, "rate_pct": round(100 * h / n, 2) if n else None}
        res[rule]["close_basis"] = out
    # 정의별 포착률 정합표 (ACCEL)
    st = json.load(open(OUT + "/stat.json"))
    en = json.load(open(OUT + "/entry.json"))
    recon = {
        "definition_A_event_completion_eval6d60": st["performance"]["ACCEL"]["ALL"]["d60"],
        "definition_B_event_completion_allEvents": st["performance"]["ACCEL"]["ALL"]["strict"],
        "definition_C_entry_plus5pct_high": {k: en["entry_metrics"]["ACCEL"]["ALL"][k] for k in ("signals", "hit5_entry", "hit5_rate_pct", "hit5_ci95", "fp_per_day")},
        "definition_D_entry_plus5pct_delay3m": res["ACCEL"]["delay_3m"]["ALL"],
        "definition_E_close_basis_delay0": res["ACCEL"]["close_basis"]["ALL"],
        "reconciliation_note": "A는 데이터가 완전한 종목의 사건 3.3%만 분모로 써서 3.5%가 나옴. B는 전체 사건 기준(신호가 사건 '완성' 15~60분 전). C는 진입가 대비 +5% 도달(고가). D는 3분 수신지연 반영.",
    }
    res["reconciliation"] = recon
    with open(OUT + "/delay.json", "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
