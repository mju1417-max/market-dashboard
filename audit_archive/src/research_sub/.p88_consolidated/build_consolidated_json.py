#!/usr/bin/env python3
"""제88차 통합 백데이터 생성 — 기존 산출물을 **인용**하고 이번 회차 실측만 새로 담는다.

산출: research/evaluation_summaries/gpt_88th_consolidated_20261126.json
경계: 읽기 전용(원천 원장·DB) · 운영 코드/예약 무변경.
"""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
R = Path(__file__).resolve().parents[1]
WS = R.parent
SA = WS / "scheduled-actions"
EU = R / "evaluation_summaries"


def jl(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return {}


def ro(p):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True)


now = datetime.now(KST)
out = {"meta": {
    "kind": "gpt_88th_consolidated",
    "title": "제88차 통합 — 3시장 판단시점 예상상승폭 · 04시 첫 줄 · 텔레그램 수신확인 · 알림 중복 제거",
    "generated_at_kst": now.isoformat(timespec="seconds"),
    "directives": ["research/directives/gpt_88th_consolidation_20261126.md (#18818)",
                   "research/directives/gpt_88th_ops_rules_20261126.md (#18821, steering 19:07)"],
    "reused": ["gpt_89th_p1_strategy_oos_20261126.json", "entry_gap_r2_shadow_start_20261126.json",
               "gpt_88th_finalize_20261126.json"],
    "boundary": "실거래·자동주문·동결 전략·추천 발송 잠금 무변경 · 추천 실발송 0 · 텔레그램 수신확인 1건만 발송",
    "recompute": "기존 산출물 재계산 없음. 새 계산은 3시장 포착률/예상 상승폭/기록 구현/04시 첫 줄만.",
}}

# ── 텔레그램
tg = jl(R / ".daily" / "tg_receive_check_20261126.json")
out["telegram_check"] = {
    "source": "research/.daily/tg_receive_check_20261126.json",
    "paths": tg.get("paths"),
    "getMe": tg.get("getMe"), "getChat": tg.get("getChat"), "send": tg.get("send"),
    "delivery_stages": tg.get("delivery_stages"),
    "other_evidence": {
        "periodic_report_message_id": "980", "periodic_report_at": "2026-11-26T19:03:58+09:00",
        "daily_report_message_id": jl(R / ".daily" / "auto_report_sent_20261126.json").get("message_id"),
        "daily_report_at": jl(R / ".daily" / "auto_report_sent_20261126.json").get("sent_at"),
    },
}

# ── 3시장 비교
tm = jl(EU / "three_market_expected_upside_latest.json")
out["three_market"] = {
    "source": "research/evaluation_summaries/three_market_expected_upside_latest.json",
    "generated_at": tm.get("generated_at_kst"), "window": tm.get("window"),
    "definitions": tm.get("definitions"), "budget_per_day": tm.get("budget_per_day"),
    "markets": {mk: {
        "bars": (tm.get("markets", {}).get(mk) or {}).get("bars"),
        "events": (tm.get("markets", {}).get(mk) or {}).get("events", {}).get("n"),
        "by_day": (tm.get("markets", {}).get(mk) or {}).get("events", {}).get("by_day"),
        "capture": (tm.get("markets", {}).get(mk) or {}).get("capture"),
        "ledger": (tm.get("markets", {}).get(mk) or {}).get("ledger"),
        "pnl_all_time": (tm.get("markets", {}).get(mk) or {}).get("pnl_all_time"),
        "pnl_window": (tm.get("markets", {}).get(mk) or {}).get("pnl_window"),
        "expected_upside": (tm.get("markets", {}).get(mk) or {}).get("expected_upside"),
        "current_version": (tm.get("markets", {}).get(mk) or {}).get("current_version"),
        "previous_version": (tm.get("markets", {}).get(mk) or {}).get("previous_version"),
        "verdict": (tm.get("markets", {}).get(mk) or {}).get("verdict"),
        "limits": (tm.get("markets", {}).get(mk) or {}).get("limits"),
        "next_verification": (tm.get("markets", {}).get(mk) or {}).get("next_verification"),
    } for mk in ("UP", "KR", "US")},
    "up_89th_reference": tm.get("up_89th_reference"),
    "verdict": tm.get("verdict"),
}

# ── 예상 상승폭 기록
v = jl(EU / "expected_upside_verify_20261126.json")
out["expected_upside_recording"] = {
    "module": "research/expected_upside.py", "version": "EXP_UP_MFE_WF1", "min_history": 50,
    "state_rule": "estimated 만 기록, 표본<50 은 NULL+unmeasured, measured 로 승격 금지",
    "selftest": "10/10 PASS", "copy_verify": {"all_pass": v.get("all_pass"),
                                               "passed": v.get("passed"), "checks": v.get("checks")},
    "items_by_strategy": v.get("items_by_strategy"),
    "walk_forward_mae": (tm.get("markets", {}).get("UP") or {}).get("expected_upside"),
    "wired_into": "research/rec_market_link.items_for → rec_pipeline.record_judgment(exp_rise_pct)",
}

# 운영 첫 기록(실측)
try:
    con = ro(SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db")
    row = con.execute(
        "SELECT j.rec_id,r.market,r.symbol,r.strategy,j.exp_rise_pct,j.exp_rise_state,"
        "j.pred_version,j.created_at,j.scope FROM judgment_record j LEFT JOIN recommendation r"
        " ON r.rec_id=j.rec_id WHERE j.exp_rise_state='estimated' ORDER BY j.judged_at_ts DESC LIMIT 3"
    ).fetchall()
    tot = con.execute("SELECT COUNT(*), SUM(exp_rise_pct IS NOT NULL) FROM judgment_record").fetchone()
    con.close()
    out["expected_upside_recording"]["production"] = {
        "first_records": [dict(rec_id=a, market=b, symbol=c, strategy=d, exp_rise_pct=e,
                               state=f, pred_version=g, created_at=h, scope=i) for a, b, c, d, e, f, g, h, i in row],
        "judgment_rows": tot[0], "with_exp_rise": tot[1]}
except Exception as exc:      # noqa: BLE001
    out["expected_upside_recording"]["production"] = {"error": "%s:%s" % (type(exc).__name__, exc)}

# ── 원장 대조
S = SA / "📊-업비트-전진검증-채점" / "state"
g = jl(S / "forward_trades_gen3.json")
arch = []
if (S / "forward_trades_closed_archive.jsonl").exists():
    for line in (S / "forward_trades_closed_archive.jsonl").read_text(encoding="utf-8").splitlines():
        if line.strip():
            arch.append(json.loads(line))
live = [t for t in (g.get("closed") or []) if t.get("status") == "closed"]
rows = {t["id"]: t for t in live}
arch_closed = [t for t in arch if t.get("status") == "closed"]
for t in arch_closed:
    rows.setdefault(t["id"], t)
pnl = [t["pnl_pct"] for t in rows.values() if isinstance(t.get("pnl_pct"), (int, float))]
out["ledger_reconciliation"] = {
    "1385_decomposition": {"live_kept_rows": len(live), "archive_rows": len(arch),
                           "archive_closed_rows": len(arch_closed),
                           "sum_rows": len(live) + len(arch_closed), "unique_ids": len(rows),
                           "note": "1,385 = 580행 + 805행(17:20 스냅숏). 아카이브 805 중 청산 749·비청산 56 — 고유 청산 ID 17:20=1,306 / 현재=1,329"},
    "at_1820": {"GEN3": 1318, "ZVOL": 79, "total": 1397, "source": "gpt_89th_p1"},
    "now": {"GEN3_n_closed": (g.get("stats") or {}).get("n_closed"), "ZVOL_n_closed": 79,
            "unique_rows": len(rows), "mean_pnl_pct": round(sum(pnl) / len(pnl), 4) if pnl else None,
            "sum_pnl_pct": round(sum(pnl), 2) if pnl else None,
            "mfe_missing": sum(1 for t in rows.values() if t.get("mfe_pct") is None)},
    "plus_74": {"unresolved_as_up_ledger": True, "increments": {"to_1820": 12, "to_now": 23},
                "matching_other_metric": "KR 100% 재평가 신호 74건(운영 28 + 누락 46)",
                "conclusion": "UP 원장 증분 아님 — 서로 다른 시장·분모를 합산하지 않는다"},
    "unidentified_ids": "없음(행수와 고유 수 차이는 아카이브 비청산 56행 등) · MFE 결측 95건(구 아카이브)",
}

# ── 04시 첫 줄 미리보기
prev = jl(R / ".p88_consolidated" / "preview_marketfirst.json")
out["report_first_line"] = {
    "implemented_in": "research/daily_report_generator.py :: market_progress_block()",
    "preview": {"md": "research/.p88_consolidated/preview_marketfirst.md",
                "json": "research/.p88_consolidated/preview_marketfirst.json",
                "cutoff": "2026-11-27 04:00", "generated_at": (prev.get("meta") or {}).get("generated_at_kst")},
    "data": prev.get("market_progress_88"),
    "kept": "맨 앞 3줄(ENTRY_GAP R2·UP 평가 재개·추천 자격) 유지 + 2번 줄에 원인 문장 추가",
}

# ── UP 연구
try:
    con = ro(SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db")
    runs = con.execute(
        "SELECT rotation_id,started_at,status,run_status,tested,evaluated_at,note FROM rotation_runs"
        " WHERE market='UP' ORDER BY started_at DESC LIMIT 6").fetchall()
    ck = con.execute("SELECT last_bar_ts,updated_at FROM ingest_checkpoint WHERE market='UP'"
                     " AND dataset='auto_researcher/panel' ORDER BY updated_at DESC LIMIT 1").fetchone()
    con.close()
    out["up_research"] = {
        "last_6_runs": [dict(rotation_id=a, started_at=b, status=c, run_status=d, tested=e,
                             evaluated_at=f, note=g) for a, b, c, d, e, f, g in runs],
        "panel_checkpoint": {"last_bar_kst": datetime.fromtimestamp(ck[0], KST).isoformat() if ck else None,
                             "updated_at": ck[1] if ck else None},
        "fix": {"file": "research/auto_researcher.py", "change": "INGEST_CHUNK_SEC 1800→600",
                "backup": "research/.bak_p88cons_pre_ingestchunk_20261126.py",
                "why": "30분 청크 실측 55.36초 > 엔진 예산 30초(상한 38초) → 매 회차 partial·전진 0",
                "evidence": "수리 후 4회 만에 17:32→18:27 전진, 신규 256행, ingest_done=true"},
        "dev_freeze": {"dev_period": "2026-11-09~2026-11-24", "dev_rows": 151101,
                       "dev_hash": "b547489e4a5c7e89", "holdout": "2026-11-25", "split_version": "split/2.0.0",
                       "cycle_due": False,
                       "conclusion": "no_new_data 는 DEV 입력 고정 때문 — 고장 아님. 새 평가는 split 사이클 갱신 때"},
    }
except Exception as exc:      # noqa: BLE001
    out["up_research"] = {"error": "%s:%s" % (type(exc).__name__, exc)}

# ── 알림 중복 제거
try:
    import sys
    sys.path.insert(0, str(R))
    import alert_dedupe as AD
    files = list((SA).glob("*/state/alert_dedupe.jsonl")) + [R / ".daily" / "alert_dedupe.jsonl"]
    agg = {"n": 0, "sent": 0, "suppressed_duplicate": 0, "deferred_to_04": 0, "files": 0}
    per = []
    for f in files:
        if not f.exists():
            continue
        st = AD.stats(24, ledger=f)
        agg["files"] += 1
        for k in ("n", "sent", "suppressed_duplicate", "deferred_to_04"):
            agg[k] += int(st.get(k) or 0)
        per.append({"file": str(f.relative_to(WS)), **{k: st[k] for k in ("n", "sent", "suppressed_duplicate", "deferred_to_04")}})
    out["alert_dedupe"] = {"policy": "research/ALERT_POLICY.md", "module": "research/alert_dedupe.py",
                           "selftest": "7/7 PASS", "stats_24h": agg, "per_ledger": per,
                           "wired": ["telegram_reporter POSID(72h 지문)", "telegram_reporter 체결/청산(48h)",
                                     "04시 5절 표", "rec_04am_checklist 8번 항목"],
                           "status": "UNMEASURED(실적 0 — 억제할 사건이 없었다)"}
except Exception as exc:      # noqa: BLE001
    out["alert_dedupe"] = {"error": "%s:%s" % (type(exc).__name__, exc)}

# ── 인용(89차)
d89 = jl(EU / "gpt_89th_p1_strategy_oos_20261126.json")
out["cited_89th"] = {
    "baselines": {k: (d89.get("baselines", {}).get(k) if k != "UP_P1_P2" else "n=3/7 판정 불가")
                  for k in ("UP_GEN3", "UP_ZVOL", "UP_GEN2", "LightGBM")},
    "entry_delay_counterfactual": (d89.get("entry_delay") or {}).get("counterfactual"),
    "loss_avoidance_r9": ((d89.get("loss_avoidance") or {}).get("rules") or {}).get("R9_gap≤0.2 & ret60≥-2"),
    "maturity": {"hold_24h": (d89.get("maturity") or {}).get("hold_24h_GEN3"),
                 "hold_72h": (d89.get("maturity") or {}).get("hold_72h_GEN3")},
    "surge_study": (d89.get("early_selection") or {}).get("surge_study"),
    "final_candidate": ((d89.get("early_selection") or {}).get("final_candidate") or {}).get("same_budget"),
    "verdict": d89.get("verdict"),
}

# ── 판정·한계
out["verdict"] = {
    "telegram": "PASS(API 접수) / 단말 수신 미측정 / 사용자 확인 미확인",
    "report_first_line": "PASS(구현·미리보기)",
    "expected_upside_recording": "PASS(기록) · 성과 개선 미입증(MAE 1.3394 vs 1.3414)",
    "three_market_same_budget": "UP만 비교 가능(B −0.511→+0.130%/건, CI하한 −0.025, 포착률 2.65→0.59%) · KR/US 미입증",
    "alert_dedupe": "구현·정책 PASS · 실적 UNMEASURED",
    "up_research": "적재 결함 수리 PASS · 평가 재개 아님(DEV 동결)",
    "ci_low_positive_strategies": 0,
}
out["limits"] = [
    "단말 수신·사용자 확인 미확인",
    "KR/US 같은 예산 손익 불가(청산 0·휴장·라이브 절체)",
    "UP 사건 분모 741 vs 89차 1,020 — 포착률 정본은 89차",
    "예상 상승폭은 estimated(모델 아님)",
    "ENTRY_GAP R2 성숙 4/200·블록 0/10",
    "UP DEV 강제 재분할 하지 않음",
    "텔레그램 수신확인·체크리스트·action.md 는 수정 전 사본 없음(변경은 추가형)",
    "3시장 비교 산출물은 수동 실행 시점 기준 — 04시 자동 갱신 미연결",
]
out["artifacts"] = {
    "report": "research/reports/gpt_88th_consolidated_20261126.md",
    "json": "research/evaluation_summaries/gpt_88th_consolidated_20261126.json",
    "three_market": "research/evaluation_summaries/three_market_expected_upside_20261126.json (+_latest)",
    "verify": "research/evaluation_summaries/expected_upside_verify_20261126.json",
    "telegram": "research/.daily/tg_receive_check_20261126.json",
    "preview": ["research/.p88_consolidated/preview_marketfirst.md",
                "research/.p88_consolidated/preview_marketfirst.json"],
    "code_new": ["research/expected_upside.py", "research/alert_dedupe.py",
                 "research/.p88_consolidated/three_market_upside.py",
                 "research/.p88_consolidated/tg_receive_check_20261126.py",
                 "research/.p88_consolidated/verify_expected_upside.py"],
    "code_changed": ["research/daily_report_generator.py", "research/rec_market_link.py",
                     "research/telegram_reporter.py", "research/auto_researcher.py",
                     "research/rec_04am_checklist.py",
                     "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md"],
    "backups": ["research/.bak_p88cons_pre_marketfirst_20261126.py",
                "research/.bak_p88cons_pre_expupside_20261126.py",
                "research/.bak_p88cons_pre_ingestchunk_20261126.py"],
}

OUT = EU / "gpt_88th_consolidated_20261126.json"
OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
print("saved", OUT, len(json.dumps(out, ensure_ascii=False)) // 1024, "KB")
