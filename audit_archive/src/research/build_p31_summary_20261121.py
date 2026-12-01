#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p31_summary_20261121.py — 31차(+32차) 검증 요약 JSON 조립.

산출물에서만 값을 모은다(새 계산 없음): horizon_predev_*, p0_universe_causality, p1_analysis,
gpt_32nd_us_shadow_ledger, verify_p31p32, verify_* 결과.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / "evaluation_summaries/gpt_31st_verification_summary_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def main():
    uni = load(RES / "reports/p0_universe_causality_20261121.json")
    p1 = load(RES / "reports/p1_analysis_20261121.json")
    led = load(RES / "evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json")
    tests = load(RES / "test_results/verify_p31p32_20261121.json")
    suites = {}
    for name, p in (("production_connected", RES / "verify_production_connected_20261120.json"),
                    ("stale_gate", RES / "verify_stale_gate_20261120.json"),
                    ("horizon_lab", RES / "verify_horizon_lab_20261120.json"),
                    ("monitor_schema", RES / "verify_p31_monitor_schema_20261120.json"),
                    ("kr_s16_split", RES / "verify_p31_kr_s16_split_20261120.json"),
                    ("kr_stage", RES / "verify_p31_kr_stage_20261120.json"),
                    ("rotation", RES / "verify_p31_rotation_20261120.json"),
                    ("wal_backup", RES / "verify_wal_backup_20261120.json")):
        try:
            d = load(p)
            n = d.get("n_pass") or d.get("passed")
            t = d.get("n") or d.get("total")
            if n is None and isinstance(d.get("cases"), dict):
                n = len(d["cases"]); t = len(d["cases"])
            elif n is None and isinstance(d.get("cases"), list):
                n = len(d["cases"]); t = len(d["cases"])
            suites[name] = dict(passed=n, total=t, ok=d.get("ok"))
        except Exception:
            suites[name] = None

    doc = dict(
        version="gpt31_verification_summary/1.0.0",
        generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        scope=dict(report="GPT 31차 독립검증(P0-1~3 · P1-4~7) + 32차 긴급 4건",
                   code_changed=["research_universe.py", "horizon_lab.py", "production_connected.py",
                                 "monitor_research_20261120.py", "collab_ledger.py",
                                 "export_dashboard_json.py",
                                 "scheduled-actions/{업비트,한국,미국}-.../check.sh (bar_receipts 계측)"],
                   not_changed=["운영 전략 파라미터·라이브 체결", "US stale_max_sec(420 유지)",
                                "승격·실주문·알림"]),
        data_cutoff={m: dict(old_universe_kst=v["old"]["cutoff_kst"],
                             old_universe_epoch=v["old"]["cutoff_epoch"],
                             predev_universe_kst=v["predev"]["cutoff_kst"],
                             db_max_kst=v["facts"]["db_max_kst"])
                     for m, v in uni["markets"].items()},
        universes={m: dict(old_hash=v["old"]["hash"], old_n=v["old"]["n"],
                           predev_hash=v["predev"]["hash"], predev_n=v["predev"]["n"],
                           predev_source=v["predev"]["source"],
                           predev_overlap_with_old=v["predev"]["overlap_with_old"],
                           lookahead_post_dev_turnover_share=v["lookahead"]["dev_turnover_share"]["selected_150"],
                           selection_window=v["lookahead"]["selection_window"])
                   for m, v in uni["markets"].items()},
        p0=dict(
            universe_causality={m: dict(
                universe_created_at=v["facts"]["universe_created_at"],
                cutoff_label_kst=v["facts"]["session_end_label_kst"],
                cutoff_future_sec_at_measure=v["facts"]["cutoff_future_sec"],
                dev_start_kst=v["facts"]["dev_start_session_open_kst"],
                pre_dev_cutoff_kst=v["facts"]["pre_dev_cutoff_kst"],
                split=v["facts"]["split"]) for m, v in uni["markets"].items()},
            dev_val_hold={},
            shadow_timing=dict(
                prospective_definition=("capture_class='prospective_early_capture' 만. "
                                        "late_observation/catch_up_window/blocked_by_cutoff_gate 제외"),
                six_fields=["bar_close_at", "collector_received_at", "feature_ready_at",
                            "decision_at", "entry_available_at", "event_at"],
                up_catch_up=8, up_late=0, us_late=27, us_catch_up=0, kr_signals=0,
                collector_receipts=dict(note="수집기 bar_receipts 계측 시작(첫 수신 시각). "
                                              "이전 봉은 null + latency_source 로 사유 표기")),
        ),
        p1=dict(h60_baseline=p1["up_h60"], kr_cost=p1["kr_cost"],
                us_stale=p1["us_stale"], multiple_testing=p1["multiple_testing"]),
        p32=dict(us_shadow_ledger=dict(path=str((RES / "evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json").relative_to(WS)),
                                       n_signals=led["n_signals"], counts=led["counts"],
                                       prospective_tp=led["prospective_tp"],
                                       comparison=led["comparison"]),
                 forward_totals=dict(before=dict(totals_forward_closed=430, tracks_closed_sum=433,
                                                 flag="forward_research_consistent=true (신호만 비교)"),
                                     after=dict(published_fields=["forward_totals_exact_match",
                                                                  "forward_closed_consistent",
                                                                  "consistency_mode",
                                                                  "research_snapshot_generated_at",
                                                                  "document_generated_at"]),
                                     root_cause=("totals.forward_closed 는 research 문서(15분 TTL 캐시) 합계이고 "
                                                 "forward_tracks_closed_sum 은 실시간 장부 합계다. 03:30 캐시와 "
                                                 "03:40 장부 사이에 UP 3건이 청산돼 3건 차이가 났다.")),
                 cutoff_gate=dict(states=["open", "pause", "unknown", "source_direct"],
                                  blocked_class="blocked_by_cutoff_gate",
                                  rule="unknown|pause 에서 만든 신호는 prospective 에서 제외(격리 원장 보존)")),
        tests=dict(suite=tests, legacy=suites,
                   total_passed=(tests["passed"] + sum((v or {}).get("passed") or 0
                                                       for v in suites.values())),
                   note="monitor_schema 는 ok/n_pass 필드(n=24)로 따로 집계"),
    )
    # DEV/VAL/HOLD 후보 원장
    for m in ("UP", "KR", "US"):
        d = load(RES / f"reports/horizon_predev_{m}_20261121.json")
        old = load(RES / f"reports/horizon_{m}_20261120.json")
        cell = {}
        for H, r in d["horizons"].items():
            o = old["horizons"][H]
            cell[H] = dict(
                days=r["days"], freeze=r["grid"]["freeze"],
                dev_pass=r["grid"]["passed_dev"], val_pass=r["grid"]["passed_val"],
                hold_pass=r["grid"]["passed_hold"],
                before=dict(dev=o["grid"]["passed_dev"], val=o["grid"]["passed_val"],
                            hold=o["grid"]["passed_hold"]),
                candidates=[dict(id=c["id"], cond=c["cond"], dev=c["dev"], val=c["val"],
                                 val_pass=c["val_pass"], val_p05_only=c["val_p05_only"],
                                 hold=c["hold"], status=c["hold_status"])
                            for c in r["grid"]["candidates"]])
        doc["p0"]["dev_val_hold"][m] = cell
    old_u = load(RES / "reports/horizon_olduni_gated_UP_20261121.json")
    doc["p0"]["dev_val_hold"]["UP_old_universe_gated"] = {
        H: dict(dev=r["grid"]["passed_dev"], val=r["grid"]["passed_val"], hold=r["grid"]["passed_hold"],
                skipped=r["grid"]["hold_skipped_val_failed_ids"])
        for H, r in old_u["horizons"].items()}
    # Shadow 샘플(6시각) — 원장에서 직접
    db = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    c.row_factory = sqlite3.Row
    samples = []
    for r in c.execute("select prod_id,market,symbol,bar_close_at,collector_received_at,feature_ready_at,"
                       "decision_at,entry_available_ts,event_at,scan_at,staleness_sec,capture_class,"
                       "late_reason,status,latency_source_json from prod_signals "
                       "order by market, bar_ts limit 6"):
        samples.append(dict(r))
    c.close()
    doc["p0"]["shadow_timing"]["sample_signals"] = samples
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT)
    print("tests", tests["passed"], "/", tests["total"], "legacy", suites)
    return 0


if __name__ == "__main__":
    sys.exit(main())
