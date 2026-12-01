#!/usr/bin/env python3
"""P99 파일럿 백데이터 집계: probe/storage/snapshot analysis/US posthoc/WS를 1개 JSON으로."""
import json, statistics as st, glob, os

D = "<WORKSPACE>/research/.p99_up_micro"
OUT = "<WORKSPACE>/research/evaluation_summaries/p99_up_micro_pilot_20261127.json"


def j(name, default=None):
    p = f"{D}/{name}"
    try:
        return json.load(open(p))
    except Exception:
        return default


TICK_FEATS = {"buy_ratio_60s", "net_buy_krw_60s_log", "trade_krw_60s_log", "n_60s",
              "buy_ratio_300s", "net_buy_krw_300s_log", "trade_krw_300s_log", "n_300s"}
# s0·s1은 체결틱 창을 '마지막 체결 시각' 기준으로 잡아 커버리지가 100%로 부풀려진 회차다.
# 창을 스냅숏 시각 기준으로 고친 s2부터만 체결 특징 평균에 쓴다.
TICK_VALID = {"s2", "s3", "s4", "s5"}


def agg_snapshot(d):
    rs = d["per_snapshot"]
    out = {"snapshots": [], "micro_features": {}}
    for r in rs:
        out["snapshots"].append({"tag": r["tag"], "n_joined": r["n_markets_joined"],
                                 "n_sparse_excluded": r["n_sparse_excluded"],
                                 "median_bar_span_min": r["median_bar_span_min"],
                                 "tick_coverage": r["tick_coverage"], "fwd": r["fwd_dist"]})
    tags = [r["tag"] for r in rs]
    for k in rs[0]["corr_micro_candle"]:
        use = [r for r in rs if (k not in TICK_FEATS or r["tag"] in TICK_VALID)]

        def col(fn):
            v = [fn(r) for r in use]
            return [x for x in v if x is not None]
        c5 = col(lambda r: r["corr_micro_candle"][k]["ret5"])
        c60 = col(lambda r: r["corr_micro_candle"][k]["ret60"])
        ctv = col(lambda r: r["corr_micro_candle"][k]["log_tv60"])
        r2 = col(lambda r: r["explained_R2"][k])
        p10 = col(lambda r: r["pred"][k]["rho_fwd10"])
        pr10 = col(lambda r: r["pred"][k]["rho_resid_fwd10"])
        signs = [1 if (r["pred"][k]["rho_fwd10"] or 0) > 0 else -1
                 for r in use if r["pred"][k]["rho_fwd10"] is not None]

        def m(x):
            return round(st.mean(x), 3) if x else None
        out["micro_features"][k] = {
            "n_snapshots_used": len(use),
            "rho_ret5": m(c5), "rho_ret60": m(c60), "rho_log_tv60": m(ctv),
            "max_abs_rho_candle": round(max(abs(x) for x in c5 + c60 + ctv), 3)
            if (c5 + c60 + ctv) else None,
            "candle_shared_R2": m(r2),
            "rho_fwd10": m(p10), "rho_resid_fwd10_all_controls": m(pr10),
            "fwd10_sign_consistency": f"{max(signs.count(1), signs.count(-1))}/{len(signs)}"
            if signs else None,
        }
    out["baseline_candle_fwd10"] = {k: round(st.mean([r["baseline_candle_pred"][k]["rho_fwd10"]
                                                     for r in rs
                                                     if r["baseline_candle_pred"][k]["rho_fwd10"] is not None]), 3)
                                    for k in rs[0]["baseline_candle_pred"]}
    return out


def main():
    p1, p2 = j("probe_api.json"), j("probe_api2.json")
    bench = j("bench_storage2.json")
    ana = j("analysis.json")
    us = j("us_posthoc.json")
    usd = j("us_posthoc_daypos.json")
    ws = j("ws_probe.json")
    snaps = j("snapshots.json", []) or []
    res = {
        "pilot": "P99 UP 마이크로구조(호가 불균형·체결강도) 수집 타당성",
        "measured_at_kst": "2026-11-27 19:02~19:45",
        "universe": p1["market_universe"],
        "api_efficiency": {
            "orderbook": {
                "batch_limit_tested": p1["orderbook_batch_limit"],
                "single_call_all_302": p2["orderbook_single_call_all"],
                "full_scan_serial_4x100": {k: v for k, v in p1["orderbook_full_scan_no_delay"].items() if k != "runs"},
                "parallel4_100chunks": p2["orderbook_parallel4"],
                "rate_limit_header": "group=orderbook; 600/min, 10/s",
            },
            "ticker": {"batch_limit_tested": p1["ticker_batch_limit"],
                       "full_scan": {k: v for k, v in p1["ticker_full_scan"].items() if k != "runs"}},
            "trades_ticks": {
                "count100_serial_with_sleep": {k: v for k, v in p1["trades_ticks_all"].items() if k != "secs"},
                "count100_parallel8_8rps": {k: v for k, v in p2["ticks_all_parallel8"].items()
                                            if k != "per_market"},
                "rate_limit_header": "group=crix-trades; 600/min, 10/s",
                "coverage_probe_count500": p2["ticks_count500_probe"],
            },
            "burst_12": p1["burst_12_no_delay"],
        },
        "storage": bench,
        "live_snapshots": {
            "count": len(snaps),
            "windows": [(s["tag"], s["t_kst"], s["elapsed_sec"], s.get("bytes")) for s in snaps],
            "analysis": agg_snapshot(ana) if ana else None,
        },
        "websocket_alternative": ws,
        "us_posthoc": us,
        "us_posthoc_daypos_variant": usd,
        "artifacts": sorted(os.path.basename(p) for p in glob.glob(f"{D}/*") if p.endswith(".json")),
    }
    with open(OUT, "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res["live_snapshots"]["analysis"], ensure_ascii=False, indent=1))
    print("saved", OUT, round(os.path.getsize(OUT) / 1024, 1), "KB")


if __name__ == "__main__":
    main()
