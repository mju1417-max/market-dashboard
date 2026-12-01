#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 산출물 백데이터 생성 — p0_evidence/segment_eval/dedupe_proposal + 원장·스냅숏 실측을 합친다."""
import json
import sqlite3
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
WS = HERE.parent.parent
OUT = WS / "research" / "evaluation_summaries" / "gpt_89th_p0_stagnation_20261126.json"

p0 = json.loads((HERE / "p0_evidence.json").read_text())
seg = json.loads((HERE / "segment_eval.json").read_text())
seg_prod = json.loads((HERE / "segment_eval_prod.json").read_text())
ded = json.loads((HERE / "dedupe_proposal.json").read_text())
scan = json.loads((HERE.parent.parent / "tmp" / "p89" / "scan_rows.json").read_text())

# research 캐시 나이 분포(오늘 176회 게시)
def parse(s):
    return datetime.fromisoformat(s) if s else None
ages = []
for r in scan:
    g, c = parse(r["gen"]), parse(r["rsga"])
    if g and c:
        ages.append((g - c).total_seconds())
ages.sort()

# 연구 원장 실측
KDB = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
k = sqlite3.connect(f"file:{KDB}?mode=ro", uri=True)
k.row_factory = sqlite3.Row
runs = [dict(r) for r in k.execute(
    "select run_key,market,started_at,finished_at,n_new_rows,n_dev_rows,n_dev_days,n_tested,n_passed,n_rejected,status"
    " from research_runs order by started_at")]
up_runs = [r for r in runs if r["market"] == "UP"]
trials = k.execute("select count(*) from candidate_trials").fetchone()[0]
trials_up = k.execute("select count(*) from candidate_trials where market='UP'").fetchone()[0]
reg = dict(k.execute("select market,count(*) from strategy_registry group by market").fetchall())
hyp = k.execute("select count(*) from hypotheses").fetchone()[0]
buckets = dict(k.execute("select bucket,count(*) from failure_patterns where market='UP' group by bucket").fetchall())
best = k.execute("select candidate_key,precision,mean_net,reason from candidate_trials"
                 " where run_key='b266f34fa01f2001' order by precision desc limit 1").fetchone()
bestnet = k.execute("select candidate_key,precision,mean_net,reason from candidate_trials"
                    " where run_key='b266f34fa01f2001' order by mean_net desc limit 1").fetchone()
gate = k.execute("select base_rate,binom_p,p_threshold,base_precision_best,base_net_best from candidate_trials"
                 " where run_key='b266f34fa01f2001' limit 1").fetchone()
panel_days = [dict(day=r[0], day_i=r[1], rows=r[2], first=None, last=None) for r in k.execute(
    "select day, day_i, count(*) from research_panel where market='UP' group by day order by day")]
for p in panel_days:
    lo, hi = k.execute("select min(bar_ts),max(bar_ts) from research_panel where market='UP' and day=?",
                       (p["day"],)).fetchone()
    p["first"] = datetime.fromtimestamp(lo, KST).strftime("%H:%M")
    p["last"] = datetime.fromtimestamp(hi, KST).strftime("%H:%M")
k.close()

# 오늘 연구 회차 상태(하트비트)
hb = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "check_heartbeat.log"
rounds = [l for l in hb.read_text().splitlines() if "2026-11-26" in l]
status = {}
import re
for l in rounds:
    m = re.search(r"status=(\w+)", l)
    key = m.group(1) if m else ("no-json" if "no-json" in l else "?")
    status[key] = status.get(key, 0) + 1

# 최신 run의 최초/최종 trial 시각
r0 = up_runs[-1]
k = sqlite3.connect(f"file:{KDB}?mode=ro", uri=True)
tspan = k.execute("select min(created_at),max(created_at) from candidate_trials where run_key=?",
                  (r0["run_key"],)).fetchone()
k.close()

p74 = [t["pnl_pct"] for t in p0["p0_1"]["trades74"]]
p16 = [t["pnl_pct"] for t in p0["p0_1"]["windows"]["w16"]["ids"] and
       [x for x in p0["p0_1"]["trades74"] if x["id"] in p0["p0_1"]["windows"]["w16"]["ids"]]]

out = {
    "meta": {
        "round": 89,
        "kind": "P0-2건 + P1(연구정체) + 사용자 추가지시(#18740 2항 일부)",
        "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "boundaries": ["실거래·자동주문·동결전략·추천 발송 잠금 변경 없음",
                       "연구 원장에는 추가 전용 기록 1건(segment_evaluations 표)만 — candidate_trials/strategy_registry/research_panel 불변, 백업 knowledge_prod_pre89_1900.db",
                       "코드 수정은 사본 패치 + 검증까지만(운영 미적용)"],
        "sources": ["GitHub mju1417-max/market-dashboard monitor/latest.json 커밋별 스냅숏",
                    "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_*.json (18:44 KST 스냅숏)",
                    "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db (mode=ro)",
                    "research/.p89_p0/* (사본·패치·실행 로그)"],
    },
    "p0_1": {
        **p0["p0_1"],
        "averages": {
            "w74_avg_pnl": round(statistics.mean(p74), 4),
            "w74_avg_without_01360": round(statistics.mean([x for x in p74 if x != -12.773]), 4),
            "w16_avg_pnl": round(statistics.mean(p16), 4),
            "note": "GEN3는 sl_pct=50/tp_pct=50(시간청산 전용) → -12.773%(01360) 같은 큰 손실이 정상 경로다(버그 아님).",
        },
        "verdict": ("두 수치는 원장 오류가 아니라 GitHub 스냅숏 사이의 차분이다. 개별 원장과 74/74, 16/16 1건 단위 일치, "
                    "중복 0·누락 0. 차이는 반올림 0.005뿐."),
    },
    "p0_2": {
        **p0["p0_2"],
        "ttl": {
            "configured": "check.sh ②-1 --max-age 1800 (30분)",
            "documented": "문서·주석에 15분/20분/900초 혼재",
            "publishes_today": len(ages),
            "age_gt_1200": sum(1 for a in ages if a > 1200),
            "age_gt_1800": sum(1 for a in ages if a > 1800),
            "age_gt_3600": sum(1 for a in ages if a > 3600),
            "age_median": sorted(ages)[len(ages) // 2],
            "age_max": max(ages),
            "age_max_at": "2026-11-26T04:01:54+09:00 (전일 13:56:08 캐시)",
            "target_case": {"generated_at": "2026-11-26T17:45:23+09:00",
                            "cache_generated_at": "2026-11-26T17:25:20+09:00",
                            "age_sec": 1203.0},
        },
        "root_cause": ("research 캐시 갱신이 회차 뒤쪽(①·② 다음)에 있고 `ELAPSED_NOW<15`일 때만 실행돼, "
                       "회차가 15초를 넘기면 갱신을 건너뛴다. TTL 1800초는 '최소 간격'으로만 작동해 실제 나이는 30~65분까지 벌어진다. "
                       "17:45 게시물의 1,203초는 설정 TTL(1,800초) 위반이 아니며, 1,200초 기준으로만 3초 초과다."),
        "patch": {
            "check_sh": "research/.p89_p0/patch/check.sh (+ diff) — ⓪ 캐시 TTL 갱신을 회차 맨 앞으로, TTL 1200초, 하트비트에 cache=나이/ttl 기록",
            "collab_ledger": "research/.p89_p0/patch/collab_ledger.py (+ diff) — totals에 research_cache_age_sec/ttl/stale 추가",
            "tests": ["sh -n PASS", "TTL 게이트 4케이스 PASS(0s SKIP/1140s SKIP/1260s REFRESH/파일없음 REFRESH)",
                      "build_latest 합성문서: age=1203, ttl=1800, stale=False (설정 기준으로는 미초과임을 그대로 보여줌)"],
            "applied_to_production": False,
        },
    },
    "p1": {
        "stagnation_6528": {
            "trials_total_published": 6528,
            "rejected_count": 6528,
            "up_runs": len(up_runs),
            "up_trials": trials_up,
            "all_trials": trials,
            "all_runs": len(runs),
            "hypotheses_tested": 272,
            "hypotheses_table_rows": hyp,
            "strategy_registry": reg,
            "failure_buckets_up": buckets,
            "grid_composition": {"anchors": 6, "contexts": 14, "structural": 8,
                                 "single": 20, "pair": 84, "triple": 168, "total": 272},
            "equation": "24회(UP) × 272 = 6,528 — 가설 수는 272에서 한 번도 늘지 않았다(hypotheses 0행).",
            "last_up_run": r0,
            "last_run_trial_span": {"first": tspan[0], "last": tspan[1],
                                    "note": "272건이 07:38(104건)+09:08(168건) 두 회차에 걸쳐 기록됨 = 한 번의 전수 평가가 90분 소요"},
            "gate_math": {"base_rate": gate[0], "p_threshold": gate[2], "baseline_precision": gate[3],
                          "baseline_net": gate[4],
                          "best_precision": {"key": best[0], "precision": best[1], "net": best[2], "reason": best[3]},
                          "best_net": {"key": bestnet[0], "precision": bestnet[1], "net": bestnet[2], "reason": bestnet[3]},
                          "multiple_comparison_fail": 0, "unstable_days": 0},
            "conclusion": ("정체는 입력·엔진 고장이 아니라 (1) 고정 272 격자(가설 생성 0), (2) 정밀도와 순수익을 동시에 요구하는 게이트에서 "
                           "272개가 '고정밀도=적자 / 흑자근접=기준선 수준 정밀도'로 갈려 0통과, (3) 같은 격자를 국면마다 재평가해 행만 쌓임(6,528)."),
        },
        "eval_gap_since_0908": {
            "last_completed_run": {"run_key": r0["run_key"], "started_at": r0["started_at"], "finished_at": r0["finished_at"],
                                   "n_new_rows": r0["n_new_rows"], "n_dev_rows": r0["n_dev_rows"], "n_dev_days": r0["n_dev_days"],
                                   "n_tested": r0["n_tested"], "n_passed": r0["n_passed"]},
            "dev_hold": {"dev": "2026-11-09~2026-11-24 (day_i 20766~20781, 16일)",
                         "hold": "2026-11-25 (day_i 20782)",
                         "today": "2026-11-26 (day_i 20783) — DEV·HOLD 밖"},
            "why_no_eval": ["data_sig(=DEV 내용 해시)가 09:08 이후 불변 → 엔진이 no_new_data로 재평가를 건너뜀(설계)",
                            "다음 국면 갱신은 11-26이 완결되는 11-27 00:00 이후(ROLL_MIN_NEW_DAYS=1)",
                            "회차 예산 부족으로 평가 단계에 도달하지 못한 회차가 많다(오늘 29회 중 budget_stop 14·no-json 2·ingest_partial 3)"],
            "today_rounds": {"total": len(rounds), "by_status": status},
            "input_flow": {"panel_total_now": 162172, "panel_today_rows": 6986,
                           "ingest_examples": ["11:08 new=385", "14:08 new=1038", "16:38 new=516", "18:38 new=237"],
                           "meaning": "입력은 계속 들어오지만 DEV 밖(11-26)이라 평가 대상이 아니다."},
            "data_holes": {"panel_days_tail": panel_days[-3:],
                           "note": "11-24 21:02 이후 3시간, 11-25 13:04 이후 11시간, 11-26 01:28 이전 1.5시간이 패널에 없다. "
                                   "원본 upbit_1m.db도 11-25 14:05~24:00 주요 종목 봉이 비어 있다(수집 정지 11-25 14:06~11-26 04:01, 부분 백필)."},
        },
        "checkpoint_recovery": {
            "source": "rotation_checkpoint.json (UP: status ok, resume_decision=resume_checkpoint from ROT_5871c44d7017, deferred [8], same_snapshot true)",
            "engine_runs_on_copy": [
                {"run": 1, "status": "budget_stop", "new_rows": 147, "sec_ingest": 18.87, "note": "예산 2.9s<6.0s — 평가 생략(운영과 같은 경로 재현)"},
                {"run": 2, "status": "no_new_data", "new_rows": 0, "run_key": "b266f34fa01f2001",
                 "input_digest": "182b5e5b86174cfa", "layer2_rows": 151101,
                 "note": "체크포인트에서 복구해 적재·입력지문까지 완료, DEV 동일 → 재평가 생략(중복 연구 차단이 작동하는 증거)"}],
        },
        "segment_eval": {k2: seg[k2] for k2 in ("status", "run_key", "segment", "segment_start", "segment_end",
                                                "n_segment_rows", "n_days", "dev_rows_cached", "dev_rerun",
                                                "tested", "with_signal", "baselines", "elapsed_sec", "note")}
        | {"log": "research/.p89_p0/segment_eval.log", "top": seg["top"][:5], "all_rows": "research/.p89_p0/segment_eval.json",
           "prod": {k2: seg_prod[k2] for k2 in ("segment_start", "segment_end", "n_segment_rows", "tested",
                                                 "with_signal", "elapsed_sec")}
           | {"eval_id": "SEG_UP_b266f34f", "table": "segment_evaluations", "rows_written": 1,
              "untouched": {"candidate_trials": 7888, "strategy_registry": 816, "research_panel": 497454,
                             "research_runs": 29, "hypotheses": 0},
              "integrity_check": "ok",
              "post_write_round": {"rotation_id": "ROT_d98a0183a7bc", "started_at": "2026-11-26 19:08:24",
                                   "status": "budget_stop", "note": "격회차 예산 소진 패턴(15:08·16:08·17:08과 동일), DB 쓰기 정상"},
              "backup": "research/.p89_p0/ledger/knowledge_prod_pre89_1900.db",
              "rollback": "drop table segment_evaluations",
              "log": "research/.p89_p0/segment_eval_prod.log"}},
        "dedupe": {"self_test": ded["self_test"], "proposed": len(ded.get("proposed") or []),
                   "proposed_sample": (ded.get("proposed") or [])[:5],
                   "segment_metrics_top": sorted((ded.get("segment_metrics") or []),
                                                   key=lambda x: -(x.get("mean_net") if x.get("mean_net") is not None else -9e9))[:5],
                   "mechanism": ["signature(조건집합→열/연산/임계 정규화 sha1) 로 동일 가설 차단",
                                 "shape(열/연산) 로 임계만 다른 형제 차단",
                                 "실패 버킷(too_few/precision) 상위에서 형제 임계 교체로 신규 가설 생성",
                                 "같은 열 중복(한 특징의 두 임계) 금지"],
                   "file": "research/.p89_p0/research_dedupe.py"},
    },
    "artifacts": ["research/reports/gpt_89th_p0_stagnation_20261126.md",
                  "research/evaluation_summaries/gpt_89th_p0_stagnation_20261126.json",
                  "research/.p89_p0/p0_evidence.json", "research/.p89_p0/segment_eval.json",
                  "research/.p89_p0/segment_eval.log", "research/.p89_p0/dedupe_proposal.json",
                  "research/.p89_p0/patch/check.sh.diff", "research/.p89_p0/patch/collab_ledger.py.diff"],
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1))
print("wrote", OUT, OUT.stat().st_size)
