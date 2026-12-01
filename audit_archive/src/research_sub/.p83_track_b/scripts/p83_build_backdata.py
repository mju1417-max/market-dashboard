"""Assemble research/evaluation_summaries/gpt_83rd_track_b_20261124.json from artifacts."""
import json, os

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_83rd_track_b_20261124.json"


def L(name):
    return json.load(open(os.path.join(ART, name)))


def main():
    cat, par, ab = L("data_catalog.json"), L("parity_report.json"), L("ab_summary.json")
    lat, mc, live = L("latency_audit.json"), L("model_comparison.json"), L("live_linkage.json")
    tri, ov = L("three_market_scan.json"), L("overlap_audit.json")
    out = {
        "round": "제83차 트랙B",
        "generated_kst": "2026-11-24T15:35:00+09:00",
        "directive": "research/directives/gpt_83rd_directive_20261124.md §4-1·4-2·4-3·4-4·4-5·4-6·5",
        "pre_registration": {"ab": "research/.p83_track_b/prereg_ab_coverage.json",
                              "hypotheses": "research/.p83_track_b/prereg_hypotheses.json",
                              "note": "A/B 문서는 실행 직후 작성(순서 위반) — 문서에 명시"},
        "catalog": {k: {"bars": v["bars"], "symbols": v["symbols"], "session_days": v["session_days"],
                        "first_ts": v["first_ts"], "last_ts": v["last_ts"],
                        "parquet_mb": round(v["parquet_bytes"] / 1e6, 1),
                        "receipts": v.get("receipts"), "per_day": v.get("per_day")}
                    for k, v in cat["sources"].items()},
        "official_up_90d": cat["official_up_90d"],
        "utilization": cat["utilization"],
        "overlap_audit": ov,
        "parity": {"all_equal": all(v.get("bars_equal") and v.get("keys_equal") and v.get("per_date_equal")
                                    for v in par["sources"].values()),
                   "sources": par["sources"], "queries": par["parity"], "maxrss_mb": par["maxrss_mb"],
                   "note": "P2(60봉 이동평균)는 고정소수 1/1000 단위에서 1단위 허용오차(0.001 가격) — 부동소수 합산 순서 차이"},
        "parquet_pipeline": {
            "layout": "parquet_store/bars|receipts/market=<MK>/src=<SRC>/date=<session_date>/part.parquet (+inc-<run>.parquet)",
            "session_date": {"UP": "KST date (GEN3 day definition)", "KR": "KST date", "US": "America/New_York date"},
            "conversion": [{"market": "UP", "src": "live", "rows": 2067683, "sec": 7.77, "maxrss_mb": 147.2, "partitions": 23},
                           {"market": "KR", "src": "live", "rows": 2457054, "sec": 4.11, "maxrss_mb": 185.0, "partitions": 8},
                           {"market": "US", "src": "live", "rows": 3630701, "sec": 11.39, "maxrss_mb": 196.6, "partitions": 11},
                           {"market": "KR", "src": "archive", "rows": 5308529, "sec": 18.48, "maxrss_mb": 200.4, "partitions": 12},
                           {"market": "US", "src": "archive", "rows": 5360371, "sec": 20.07, "maxrss_mb": 210.4, "partitions": 16}],
            "two_way_parallel_wall_sec": 20.1,
            "resume": {"run1_dates": 3, "run2_dates": 17, "final_rows": 2066283, "fingerprint_equal_to_live": True},
            "incremental": {"new_rows": 1400, "missing": 0, "extra": 0, "idempotent_rerun_parts": 0},
            "query_speedup": {"UP_P1": [1.848, 0.116], "KR_P1": [1.976, 0.082], "US_P1": [2.871, 0.191],
                              "range": "10x~30x faster on DuckDB+Parquet than sqlite3"},
            "compression": "UP 344.1MB→46.0MB (7.5x), KR 295.0MB→23.1MB (12.8x), US 402.5MB→48.1MB (8.4x)"},
        "surge_study": {
            "events": ab["events"], "controls": ab["controls"], "grid_days": ab["grid_days"],
            "slot_coverage_pct": ab["slot_coverage_pct"], "pre_event_returns": ab["pre_event_returns"],
            "control_hit_rate": ab["control_hit_rate"], "classes": ab["non_capture_classes_A"],
            "class_share": {k: round(v / ab["events"] * 100, 2) for k, v in ab["non_capture_classes_A"].items()},
            "fill_basis": "BAR_MOCK",
            "live_ledger": {k: live[k] for k in ("events", "events_in_ledger_window", "events_per_day",
                                                "holding_at_surge", "valid_reco_before",
                                                "earlier_entries_before_but_expired", "neither",
                                                "window_counts", "ledger_trades")}},
        "ab": {"arms": ab["arm_summary"], "capture": ab["event_capture"],
               "fill_basis": "BAR_MOCK",
               "price_basis": "official Upbit 90-day archive (post-hoc restored; not as-available)",
               "stage_table": {
                   "coverage": {"A": "5분 슬롯 존재율 35.08%", "B": "동일"},
                   "candidates": {"A": ab["candidates"]["A"], "B": ab["candidates"]["B"]},
                   "notifications": {"A": ab["arm_summary"]["A"]["notifications"], "B": ab["arm_summary"]["B"]["notifications"]},
                   "filled": {"A": ab["arm_summary"]["A"]["filled"], "B": ab["arm_summary"]["B"]["filled"]},
                   "mean_net_pct": {"A": ab["arm_summary"]["A"]["mean_net_pct"], "B": ab["arm_summary"]["B"]["mean_net_pct"]},
                   "ci95": {"A": ab["arm_summary"]["A"]["ci95_mean_net"], "B": ab["arm_summary"]["B"]["ci95_mean_net"]}}},
        "latency_audit": lat,
        "models": {k: mc.get(k) for k in ("rows", "labels", "features", "date_weights", "fill_basis", "price_basis",
                                          "baseline_rule", "simple_logit", "lightgbm_base", "lightgbm_optuna",
                                          "gplearn", "river", "hypotheses", "H5", "regression", "nan_rows_not_zeroed")},
        "three_market_scan": tri,
        "shadow_time_gate": live.get("shadow_time_gate"),
        "shadow_post_registration": live.get("shadow_time_gate_post_registration"),
        "promotion_verdict": {"UP": "REJECTED", "KR": "NO_EVIDENCE", "US": "NO_EVIDENCE",
                              "rule": "시장별 독립 검증에서 비용 차감 평균 순손익 95% CI 하한 > 0, n>=100"},
        "files": {"report": "research/reports/gpt_83rd_track_b_20261124.md",
                  "verify": "research/test_results/verify_p83_track_b_20261124.json",
                  "parquet_store": "research/.p83_track_b/parquet_store",
                  "events": "research/.p83_track_b/artifacts/events.parquet",
                  "candidates": "research/.p83_track_b/artifacts/candidates.parquet",
                  "dataset": "research/.p83_track_b/artifacts/dataset (300 files, 897,836 rows)"},
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    print("written", os.path.getsize(OUT))


if __name__ == "__main__":
    main()
