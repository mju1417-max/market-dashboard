#!/usr/bin/env python3
"""제88차 트랙A 백데이터 JSON 조립 — 정적 검증 결과 + 관측 회차."""
import hashlib
import json
import sys
from pathlib import Path

R = Path("<WORKSPACE>/research")
B = R / ".p88_track_a"
OUT = R / "evaluation_summaries" / "gpt_88th_track_a_20261126.json"


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def round_row(path):
    d = load(path)
    if not d:
        return None
    ls = d.get("last_status") or {}
    return {"label": d.get("label"), "target": d.get("target"), "rc": d.get("rc"),
            "elapsed_s": d.get("elapsed_s"),
            "target_date": ls.get("target_date"), "as_of": ls.get("as_of"),
            "data_gate": ls.get("data_gate"), "gate_dates": ls.get("gate_dates"),
            "coverage": ls.get("coverage"), "gap_dates": ls.get("gap_dates"),
            "low_coverage_pre": ls.get("low_coverage_pre"),
            "new_signals": ls.get("new_signals"), "signal_date": ls.get("signal_date"),
            "supply_latest": ls.get("supply_latest"), "supply_fetched": ls.get("supply_fetched"),
            "bars_fetched": ls.get("bars_fetched"), "bars_attempted": ls.get("bars_attempted"),
            "nontrading_detected": ls.get("nontrading_detected"),
            "collection_delayed": ls.get("collection_delayed"),
            "nontrading_keys": (d.get("after") or {}).get("nontrading_keys"),
            "delayed_keys": (d.get("after") or {}).get("delayed_keys"),
            "daily_by_date": (d.get("after") or {}).get("daily_by_date"),
            "note": ls.get("note"), "errors": ls.get("errors"),
            "signal_dates": (d.get("after") or {}).get("ledger", {}).get("signal_dates"),
            "signals_per_date_tail": (d.get("after") or {}).get("ledger", {}).get("signals_per_date_tail")}


def main():
    manifest = load(B / "snapshot" / "snapshot_manifest.json")
    prod_head = {"sha256": sha(R / "forward_tracker_kr_s16.py"),
                 "bytes": (R / "forward_tracker_kr_s16.py").stat().st_size}
    patched = B / "s16_patched" / "forward_tracker_kr_s16.py"

    rounds = {}
    for tag in ("A_unpatched", "B_patched", "D2_chain", "D3_chain_patched", "E_impact"):
        rows = []
        for p in sorted((B / tag / "rounds").glob("*.json")) if (B / tag / "rounds").exists() else []:
            r = round_row(p)
            if r:
                rows.append(r)
        rounds[tag] = rows

    # 11-23/11-24 오염 수치
    prod = load(B / "snapshot" / "forward_trades_kr_s16.json", {})
    impact = load(B / "E_impact" / "state" / "forward_trades_kr_s16.json", {})
    def syms(st, d):
        return {s["symbol"] for s in (st.get("signals") or []) if s.get("signal_date") == d}
    contam = {}
    for d in ("2026-11-23", "2026-11-24"):
        a, b = syms(prod, d), syms(impact, d)
        contam[d] = {"prod_confirmed": len(a), "full_coverage_reeval": len(b),
                     "overlap": len(a & b), "prod_only": sorted(a - b), "full_only": sorted(b - a),
                     "prod_coverage_pct": {"2026-11-23": 47.0, "2026-11-24": 43.9}[d],
                     "prod_supply_as_of": sorted({s.get("supply_as_of") for s in prod.get("signals", [])
                                                  if s.get("signal_date") == d}, key=str)}

    # 오늘(11-26) 운영 확정 vs 100% 재평가
    prod_live = load(R.parent / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json", {})
    full_today = load(B / "H_full" / "state" / "forward_trades_kr_s16.json", {})
    today = {}
    for d in ("2026-11-25", "2026-11-26"):
        a = {(s["symbol"], s["name"], s["f5"]) for s in (prod_live.get("signals") or []) if s.get("signal_date") == d}
        b = {(s["symbol"], s["name"], s["f5"]) for s in (full_today.get("signals") or []) if s.get("signal_date") == d}
        sa, sb = {x[0] for x in a}, {x[0] for x in b}
        top = lambda rows: [[n, f] for _, n, f in sorted(rows, key=lambda x: -x[2])[:3]]
        today[d] = {"official_n": len(a), "full_n": len(b), "overlap": len(sa & sb),
                    "official_only": sorted(sa - sb), "missing": len(sb - sa),
                    "official_top3": top(a), "full_top3": top(b),
                    "official_coverage_pct": 41.6}
    today_cov = load(B / "snapshot" / "forward_trades_kr_s16.json", {})
    live_rounds = []
    lp = B / "live" / "observe_20261126_rounds.json"
    if lp.exists():
        live_rounds = load(lp, [])

    out = {
        "meta": {"track": "88A", "market": "KR", "report": "research/reports/gpt_88th_track_a_20261126.md",
                 "directive": "research/directives/gpt_88th_directive_20261126.md",
                 "boundaries": ["운영 DB 무변경", "운영 코드 무변경", "11-25 일봉 운영 선적재 보류",
                                "실거래·자동주문·동결 전략·발송 잠금 유지"]},
        "operator_snapshot": manifest,
        "operator_code": {"research/forward_tracker_kr_s16.py": prod_head,
                          "patched_isolated": {"path": str(patched),
                                               "sha256": sha(patched) if patched.exists() else None,
                                               "diff": "research/.p88_track_a/s16_r1r2.patch"}},
        "r1_r2": {
            "mechanism": {
                "R1": "todo_dates=trading_days_between(db_max,T_target) 만 커버리지 검사 → 부분 수집일이 DB 최대일이 되면 재검사 없이 평가일 T 로 확정",
                "R2": "d==T_target and have==0 and got(회차 전체 수집량)>=20 → nontrading 마커 → 목표일 영구 후퇴",
                "VCP_exempt": "VCP 는 complete_dates 로 매 회차 재계산, 무수신 판정도 날짜별 + 기준종목 확인 → 해당 없음",
            },
            "sandbox_values_87th": {"coverage_pct": 49.4, "signals": 32,
                                    "note": "87차 사본 시험값(616/1,247). 이번 독립 재현은 59.2%(738/1,247) → 42건. 오늘 운영 실측은 live 참조"},
            "fix": {"gate_lookback_days": 5, "min_nontrading_attempts": 100, "probe_symbols": 30,
                    "new_state_keys": ["low_coverage_dates", "collection_delayed:<date>", "collect_attempts:<date>"],
                    "removed_behavior": "nontrading 마커 생성(실제 거래일)"},
            "tests": rounds,
            "self_test": {"prod": "OK · 신호 1 · 체결 1 · 청산 1 · 누적 9.590%",
                          "patched": "OK · 신호 1 · 체결 1 · 청산 1 · 누적 9.590%"},
            "subset_check": {"unpatched_1125_signals": 42, "patched_1125_signals": 63,
                             "overlap": 42, "quiet_omission": 21,
                             "top5_patched": [["069510", "에스텍", 58.15], ["036030", "케이티알파", 40.63],
                                              ["206640", "바디텍메드", 38.06], ["094800", "맵스리얼티", 30.76],
                                              ["086900", "메디톡스", 30.76]],
                             "note": "부분집합: 미수정 42건 전부가 수정 63건에 포함"},
        },
        "contamination_1123_1124": contam,
        "retro_separation": {
            "retro_ledger": "research/.p87_track_b/retro_scored_1125.json",
            "labels": {"provenance": "retro_scored", "excluded_from_realtime": True, "scoring_mode": "backfill"},
            "prod_s16_signal_dates_max": (prod.get("signal_dates") or [None])[-1],
            "prod_vcp_last_evaluated": load(R.parent / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json", {}).get("last_evaluated_date"),
            "daily_review_20261126_retro_mentions": 0,
            "caveat": "오늘 15:46 운영 회차가 11-25 신호를 장부에 새로 등록한다(따라잡기). VCP 원장에는 late_fill 표시 필드가 없음(87차 D5).",
        },
        "today_2026_11_26": {
            "s16": today,
            "official_total": sum(v["official_n"] for v in today.values()),
            "full_total": sum(v["full_n"] for v in today.values()),
            "missing_total": sum(v["missing"] for v in today.values()),
            "nontrading_marker": None,
            "rounds": [
                {"round": 0, "hb": "15:44:14", "note": "in_session(15:45 정각까지) → VCP·S16 미실행"},
                {"round": 1, "hb": "15:49:31", "s16": {"target": "2026-11-26", "as_of": "2026-11-24",
                 "coverage": {"2026-11-25": "41.6%(515/1238)", "2026-11-26": "41.6%(515/1238)"},
                 "data_gate": "incomplete", "gap_dates": ["2026-11-25", "2026-11-26"], "new_signals": 0,
                 "bars_incomplete": 723, "supply_latest": "2026-11-17"},
                 "vcp": {"as_of": "2026-11-24", "cov_1125": "35.7%(349/981)", "left": 631, "new_signals": 0},
                 "postclose": {"absorbed": "state/absorbed_20261126.jsonl", "daily_direct_reason": "postclose_due"}},
                {"round": 2, "hb": "15:54:48", "s16": {"target": "2026-11-26", "as_of": "2026-11-26",
                 "coverage": None, "data_gate": "complete", "gap_dates": None, "new_signals": 53,
                 "split": {"2026-11-25": 25, "2026-11-26": 28}, "no_bars": 724,
                 "supply_as_of": "2026-11-25", "supply_fetched": "75+88"},
                 "vcp": {"as_of": "2026-11-24", "cov_1125": "71.2%(699/981)",
                         "note": "미완결 일봉 — 신규 진입 판정 보류"}},
                {"round": 3, "hb": "15:59:20", "s16": {"new_signals": 0, "elapsed_s": 0.4},
                 "vcp": {"cov_1125": "99.9%(980/981)", "cov_1126": "99.9%", "new_signals": 1, "fills": 1,
                         "signal": "044820 코스맥스비티아이 11-25, entry 2026-11-26 25,950"}},
                {"round": 4, "hb": "16:04:02", "s16": {"new_signals": 0, "elapsed_s": 0.9}, "vcp": {"new_signals": 0, "elapsed_s": 1.5}},
                {"round": 5, "hb": "16:08:51", "s16": {"new_signals": 0, "bars_fetched": 0, "data_gate": "complete"}, "vcp": {"new_signals": 0}},
            ],
            "s16_entries_today": {"late_fills_1124": [["279570", "케이뱅크", 5140.0], ["097950", "CJ제일제당", 189600.0], ["001060", "JW중외제약", 22900.0]],
                                  "replay_excluded": [["094800", "맵스리얼티", 6950.0, "decision_after_fill"]],
                                  "open_positions": 9},
            "vcp_open": [["051160.KQ", "지어소프트", 15300.0, 2.614], ["377450.KQ", "리파인", 14520.0, -0.138],
                         ["044820.KS", "코스맥스비티아이", 25950.0, -1.156]],
            "s16_db_rows_after": {"2026-11-24": 548, "2026-11-25": 515, "2026-11-26": 515},
            "note": "11-25·11-26 행 515/1,238(41.6%)에서 확정, 후속 회차 no-op → 누락은 영구",
        },
        "live": {"rounds": live_rounds, "source": "research/.p88_track_a/live/observe_20261126.jsonl"},
        "approvals": [
            {"id": "D-1", "item": "11-23·11-24 신호 66건 low_coverage_confirmed 라벨링"},
            {"id": "D-2", "item": "R1·R2 패치 운영 적용(research/forward_tracker_kr_s16.py)"},
            {"id": "D-3", "item": "stale_supply 라벨(수급 창이 목표일 대비 오래된 신호)"},
            {"id": "D-4", "item": "11-23·11-24 커버리지 복구(운영 수집 여부)"},
        ],
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", OUT, OUT.stat().st_size, "bytes")
    print("rounds:", {k: len(v) for k, v in rounds.items()}, "live:", len(live_rounds))


if __name__ == "__main__":
    main()
