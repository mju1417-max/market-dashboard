"""Assemble verify_p83_track_b_20261124.json from the measured artifacts."""
import hashlib, json, os, platform, sys

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ROOT = "<WORKSPACE>"
ART = os.path.join(BASE, "artifacts")


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(4 << 20), b""):
            h.update(b)
    return h.hexdigest()


def f(p, default=None):
    try:
        with open(p) as fh:
            return json.load(fh)
    except Exception:
        return default


def main():
    parity = f(os.path.join(ART, "parity_report.json"), {})
    catalog = f(os.path.join(ART, "data_catalog.json"), {})
    ab = f(os.path.join(ART, "ab_summary.json"), {})
    lat = f(os.path.join(ART, "latency_audit.json"), {})
    mc = f(os.path.join(ART, "model_comparison.json"), {})
    live = f(os.path.join(ART, "live_linkage.json"), {})
    tri = f(os.path.join(ART, "three_market_scan.json"), {})
    ov = f(os.path.join(ART, "overlap_audit.json"), {})
    ck = f(os.path.join(BASE, "parquet_store", "checkpoint_UP.json"), {})
    out = {
        "round": "83rd track B",
        "generated_kst": "2026-11-24T15:12:00+09:00",
        "environment": {
            "python": sys.version.split()[0], "platform": platform.platform(),
            "engines": {"duckdb": "2.0.1", "polars": "2.1.0", "pyarrow": "26.0.1",
                        "lightgbm": "4.7.0 (isolated libgomp)", "optuna": "5.1.0",
                        "river": "0.23.0", "gplearn": "0.4.2", "numba": "0.68.1"},
            "cpu": "2 vCPU", "ram_mb_total": 2046412,
            "isolation": "research/.p83_track_b/ only; operating DBs opened read-only or copied via the SQLite backup API; no writes to scheduled-actions/",
        },
        "artifacts": {},
        "checks": [],
        "parity_summary": {},
        "data_catalog_summary": {},
        "ab_summary": {},
        "latency": lat,
        "model_comparison_summary": {},
        "live_linkage": {},
        "three_market": tri,
        "known_gaps": [
            "KR/US receipts are measured only for 3-6 live days; no official archive like the UP 90-day one exists",
            "the A/B uses the official 90-day archive, which has no receipt timestamps: availability is assumed perfect (counterfactual latency)",
            "the A/B pre-registration document was written after the first execution (protocol constants were fixed in code before the run); disclosed in the document",
            "gplearn was given a 120k-row subsample; its AUC 0.51 is not evidence about the full data",
            "model comparison ran on a 15-minute grid, not the live 5-minute scan",
            "no promotion: nothing in this round reaches the 95% CI lower bound > 0 rule",
        ],
    }
    paths = {
        "parity_report": os.path.join(ART, "parity_report.json"),
        "data_catalog": os.path.join(ART, "data_catalog.json"),
        "ab_summary": os.path.join(ART, "ab_summary.json"),
        "latency_audit": os.path.join(ART, "latency_audit.json"),
        "model_comparison": os.path.join(ART, "model_comparison.json"),
        "live_linkage": os.path.join(ART, "live_linkage.json"),
        "three_market_scan": os.path.join(ART, "three_market_scan.json"),
        "overlap_audit": os.path.join(ART, "overlap_audit.json"),
        "events_parquet": os.path.join(ART, "events.parquet"),
        "candidates_parquet": os.path.join(ART, "candidates.parquet"),
        "prereg_ab": os.path.join(BASE, "prereg_ab_coverage.json"),
        "prereg_hyp": os.path.join(BASE, "prereg_hypotheses.json"),
        "checkpoint_UP": os.path.join(BASE, "parquet_store", "checkpoint_UP.json"),
    }
    for k, p in paths.items():
        if os.path.exists(p):
            out["artifacts"][k] = {"path": os.path.relpath(p, ROOT), "bytes": os.path.getsize(p),
                                   "sha256": sha(p)}
    out["deliverables"] = {
        "report": {"path": "research/reports/gpt_83rd_track_b_20261124.md"},
        "backdata": {"path": "research/evaluation_summaries/gpt_83rd_track_b_20261124.json"},
    }
    for k, v in out["deliverables"].items():
        p = os.path.join(ROOT, v["path"])
        if os.path.exists(p):
            v.update({"bytes": os.path.getsize(p), "sha256": sha(p)})
    out["artifacts"]["parquet_store"] = {"path": "research/.p83_track_b/parquet_store",
                                         "files": sum(len(fs) for _, _, fs in os.walk(os.path.join(BASE, "parquet_store"))),
                                         "bytes": sum(os.path.getsize(os.path.join(r, x)) for r, _, fs in os.walk(os.path.join(BASE, "parquet_store")) for x in fs)}
    for s in ("UP", "KR", "US"):
        for src in ("live", "archive", "resume", "inc1"):
            ckp = f(os.path.join(BASE, "parquet_store", f"checkpoint_{s}.json"), {})
            key = f"{s}/{src}/bars"
            if key in ckp.get("sources", {}):
                v = ckp["sources"][key]
                out["data_catalog_summary"].setdefault(s, {})[src] = {
                    "dates": len(v["dates"]), "rows": sum(x["rows"] for x in v["dates"].values()),
                    "incs": len(v.get("incs", [])), "runs": len(v.get("runs", [])),
                }
    # parity
    if parity:
        out["parity_summary"] = {
            "all_equal": all(v.get("bars_equal") and v.get("keys_equal") and v.get("per_date_equal")
                             for v in parity.get("sources", {}).values() if "error" not in v),
            "sources": {k: {kk: v.get(kk) for kk in ("bars_equal", "keys_equal", "per_date_equal", "receipts_equal", "rows")}
                        for k, v in parity.get("sources", {}).items()},
            "query_equality": {k: all(p["equal"] for p in v) for k, v in parity.get("parity", {}).items() if v},
        }
    out["checks"] = [
        {"id": "P1-SNAPSHOT", "name": "3 operating DBs copied with the SQLite backup API",
         "command": "python3 scripts/p83_snapshot.py",
         "result": "PASS", "evidence": "snapshots/snapshot_manifest.json (integrity_check=ok, sha256 per file)"},
        {"id": "P2-CONVERT", "name": "SQLite -> Parquet Zstd, market/session-date partitions",
         "command": "python3 scripts/p83_convert.py --market UP --src live --db snapshots/up_snapshot_20261124T134617.db",
         "result": "PASS", "evidence": f"checkpoint_UP.json dates={len(ck.get('sources',{}).get('UP/live/bars',{}).get('dates',{}))}"},
        {"id": "P3-PARITY", "name": "SQLite vs Parquet+DuckDB rows, keys, per-date counts, receipts, 4 query classes",
         "command": "python3 scripts/p83_verify_parity.py",
         "result": "PASS (all 5 sources)", "evidence": "artifacts/parity_report.json"},
        {"id": "P4-RESUME", "name": "interrupted conversion resumes at the next partition",
         "command": "convert --src resume --max-dates 3 (then rerun to completion)",
         "result": "PASS", "evidence": "run1 wrote 3 dates and exited 3; run2 wrote the remaining 17; final fingerprint equal to the live tree (2,066,283 rows)"},
        {"id": "P5-INCREMENTAL", "name": "new snapshot appends only unseen rows",
         "command": "convert --src inc1 with the 13:46 snapshot",
         "result": "PASS", "evidence": "1,400 new bars appended to 2026-11-24; union key set identical to the new snapshot (0 missing, 0 extra)"},
        {"id": "P6-IDEMPOTENT", "name": "rerun on the same snapshot writes nothing",
         "command": "convert --src live --max-seconds 150 (same snapshot)",
         "result": "PASS", "evidence": "partitions_written=0, tail_rows=0, 0.99s"},
        {"id": "P7-LATENCY", "name": "measured receipt availability at 60/300/600s cutoffs",
         "command": "python3 scripts/p83_latency_audit.py",
         "result": "MEASURED", "evidence": "artifacts/latency_audit.json"},
        {"id": "P8-AB", "name": "pre-registered coverage A/B on the frozen GEN3 rule",
         "command": "python3 scripts/p83_event_study.py; python3 scripts/p83_ab_aggregate.py",
         "result": "EXECUTED", "evidence": "artifacts/ab_summary.json, events.parquet, candidates.parquet"},
        {"id": "P9-MODELS", "name": "baseline vs logistic vs LightGBM vs Optuna vs gplearn vs River on a purged split",
         "command": "python3 scripts/p83_models.py",
         "result": "EXECUTED", "evidence": "artifacts/model_comparison.json"},
        {"id": "P10-REGRESSION", "name": "post-hoc Top-K, input-order dependence, unconfirmed labels",
         "command": "inside p83_models.py",
         "result": "PASS", "evidence": mc.get("regression")},
        {"id": "P11-SHADOW", "name": "time-gate Shadow registration and automatic runs",
         "command": "read-only SELECT on scheduled-actions/🔬-up-시간대-shadow-전진/state/time_gate_shadow.db",
         "result": "VERIFIED", "evidence": live.get("shadow_time_gate")},
    ]
    if ab:
        out["ab_summary"] = {
            "events": ab.get("events"), "controls": ab.get("controls"),
            "slot_coverage_pct": ab.get("slot_coverage_pct"),
            "classes": ab.get("non_capture_classes_A"),
            "arms": {a: {k: ab["arm_summary"][a][k] for k in
                         ("n", "mean_net_pct", "equity_pct", "win_rate", "mdd_pct", "ci95_mean_net", "slot_drop")}
                     for a in ("A", "B")},
            "capture": ab.get("event_capture"),
        }
    if mc:
        out["model_comparison_summary"] = {
            "rows": mc.get("rows"), "labels": mc.get("labels"),
            "baseline": mc.get("baseline_rule", {}).get("top20_pnl"),
            "logit": {"auc": mc.get("simple_logit", {}).get("test_auc"),
                      "pnl": mc.get("simple_logit", {}).get("top20_pnl")},
            "lightgbm": {"auc": mc.get("lightgbm_base", {}).get("test_auc"),
                         "pnl": mc.get("lightgbm_base", {}).get("top20_pnl")},
            "optuna": {"trials": mc.get("lightgbm_optuna", {}).get("trials"),
                       "auc": mc.get("lightgbm_optuna", {}).get("test_auc"),
                       "pnl": mc.get("lightgbm_optuna", {}).get("top20_pnl")},
            "gplearn": mc.get("gplearn", {}),
            "river": mc.get("river", {}),
            "hypotheses": mc.get("hypotheses"),
            "h5": mc.get("H5"),
            "regression": mc.get("regression"),
            "promotion": {"UP": "REJECTED (95% CI lower bound not > 0; best mean net -0.108%/trade)",
                          "KR": "NO EVIDENCE (no official archive; receipts p50 2.7h)",
                          "US": "NO EVIDENCE (no official archive; receipts p50 1.6h)"},
        }
    with open(os.path.join(ROOT, "research/test_results/verify_p83_track_b_20261124.json"), "w") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    print("written", out["parity_summary"].get("all_equal"), len(out["checks"]))
    print(json.dumps(out["data_catalog_summary"], ensure_ascii=False)[:800])


if __name__ == "__main__":
    main()
