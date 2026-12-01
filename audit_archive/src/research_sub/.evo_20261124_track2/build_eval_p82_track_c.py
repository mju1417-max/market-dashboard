#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C 백데이터 조립 — 재생·실시간 재현·2부·Shadow 상태·검증을 한 JSON으로 묶는다.

  → research/evaluation_summaries/gpt_82nd_track_c_20261124.json
"""
from __future__ import annotations

import json
import os
import sqlite3

WS = "<WORKSPACE>"
HERE = os.path.dirname(os.path.abspath(__file__))
SH = f"{HERE}/shadow"
ACT = f"{WS}/scheduled-actions/🔬-up-시간대-shadow-전진"


def load(p, default=None):
    try:
        return json.load(open(p))
    except Exception:
        return default


def shadow_state():
    p = f"{ACT}/state/time_gate_shadow.db"
    if not os.path.exists(p):
        return dict(error="no state")
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    out = dict(meta=dict(con.execute("SELECT key, value FROM meta").fetchall()))
    out["signals"] = con.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    out["orders_by_arm_state"] = [
        dict(arm=r[0], state=r[1], n=r[2]) for r in con.execute(
            "SELECT arm, state, COUNT(*) FROM orders GROUP BY arm, state").fetchall()]
    out["blocks"] = con.execute("SELECT COUNT(*), COUNT(cf_net) FROM blocks").fetchone()
    out["ticks"] = con.execute("SELECT COUNT(*), MIN(run_at), MAX(run_at) FROM ticks").fetchone()
    out["notify"] = dict(zip(("n", "sent", "queued"), con.execute(
        "SELECT COUNT(*), SUM(api_ok=1), SUM(sent_at IS NULL) FROM notify").fetchone()))
    out["last_tick"] = [dict(zip(("tick_id", "run_at", "n_new", "fill_a", "fill_b", "settled",
                                  "blocked", "pending", "expired", "src_age", "eq_a", "eq_b"), r))
                        for r in con.execute(
        "SELECT tick_id, run_at, n_new, n_fill_a, n_fill_b, n_settled, n_blocked, n_pending, "
        "n_expired, source_age_sec, equity_a, equity_b FROM ticks ORDER BY run_at DESC LIMIT 5").fetchall()]
    con.close()
    return out


def main():
    rep = load(f"{SH}/out/replay_up_gate.json", {})
    live = load(f"{SH}/out/replay_live_stream.json", {})
    p2 = load(f"{HERE}/out/p2_kr_us_missed.json", {})
    ver = load(f"{WS}/research/test_results/verify_p82_track_c_20261124.json", {})
    doc = dict(
        track="p82_track_c",
        title="제82차 트랙C — UP 시간대(09~13 KST) 진입 배제 독립 전진 A/B · KR 14:30 3종 · US 프리마켓 · 3시장 미포착 분해",
        generated_at_kst="2026-11-24",
        label="전진검증 중 · 비거래",
        rule=rep.get("meta", {}).get("rule"),
        rule_hash=rep.get("meta", {}).get("rule_hash"),
        judgment_protocol=dict(
            primary="동일 기간 3슬롯 포트폴리오 비용차감 손익(B−A)",
            primary_window="2026-08-24~2026-11-17 (발견 전 86거래일) 먼저 고정, 11-18~11-23은 발견 구간으로 분리",
            secondary=["고유 알림당 순손익", "체결률", "확정 체결당 손익", "실현/평가 MDD",
                       "놓친 이익·피한 손실", "거래일 쌍대 차이 95% CI", "상위 1/3/5건 제외",
                       "비용 2배 +20bp 개별·동시"],
            promotion_rule="①B−A>0 & 거래일 쌍대 95% CI 하한>0 ②비용 스트레스 생존 ③상위 5건 제외 생존 "
                           "④플라시보 24창 중 상위 3위 ⑤신규 20거래일·차단 100건 이상. 미달은 전진검증 중·비거래 유지.",
            verdict="미달 — 승격 없음. 실시간 5분 Shadow로만 관측한다."),
        part1_up_gate=dict(
            replay_windows=rep.get("windows"),
            stress=rep.get("stress"),
            topk=rep.get("topk"),
            topk_delta=rep.get("topk_delta"),
            placebo=rep.get("placebo"),
            hour_quality=rep.get("hour_quality"),
            meta={k: rep.get("meta", {}).get(k) for k in
                  ("window", "discovery_window", "lag_sec", "n_candidates_all", "n_candidates_pre",
                   "n_candidates_disc", "n_days_pre", "n_days_disc", "cutoff_kst", "symbols_scanned",
                   "sources", "limitation")},
        ),
        part1_live_stream=live,
        part2=dict(
            kr_late_3way=p2.get("kr_late_3way"),
            kr_close_1520_1530=p2.get("kr_close_1520_1530"),
            kr_exit_timing=p2.get("kr_exit_timing"),
            us_premarket=p2.get("us_premarket"),
            missed_surge=p2.get("missed_surge"),
            reused=p2.get("reused"),
        ),
        shadow_action=dict(
            path="scheduled-actions/🔬-up-시간대-shadow-전진",
            files=dict(action="action.md", check="check.sh",
                       runner=["runner/tg_engine.py", "runner/time_gate_shadow.py", "runner/RULE_v1.json"]),
            check_test=load(f"{SH}/out/check_result.json", {}),
            state=shadow_state(),
            register_command='scheduled-action register "scheduled-actions/🔬-up-시간대-shadow-전진"',
            register_note="등록 직후 첫 회차는 GEN3 원장의 신규 신호부터 처리한다(과거 신호 소급 체결 없음).",
        ),
        verification=dict(n_tests=ver.get("n_tests"), n_pass=ver.get("n_pass"),
                          n_fail=ver.get("n_fail"), result=ver.get("result"),
                          path="research/test_results/verify_p82_track_c_20261124.json"),
        artifacts=dict(
            report="research/reports/gpt_82nd_track_c_20261124.md",
            eval_json="research/evaluation_summaries/gpt_82nd_track_c_20261124.json",
            replay=f"{SH}/out/replay_up_gate.json",
            live_stream=f"{SH}/out/replay_live_stream.json",
            p2=f"{HERE}/out/p2_kr_us_missed.json",
            rule=f"{SH}/RULE_v1.json"),
    )
    os.makedirs(f"{WS}/research/evaluation_summaries", exist_ok=True)
    p = f"{WS}/research/evaluation_summaries/gpt_82nd_track_c_20261124.json"
    json.dump(doc, open(p, "w"), ensure_ascii=False, indent=1)
    print("wrote", p, round(os.path.getsize(p) / 1024, 1), "KB")


if __name__ == "__main__":
    main()
