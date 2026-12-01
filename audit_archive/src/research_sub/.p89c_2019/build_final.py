#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 20:19 증분 — 최종 백데이터 JSON 조립(analysis_part1 + part2 + 2×2 분해)."""
from __future__ import annotations
import json, os
from datetime import datetime, timezone, timedelta
import pandas as pd

OUT = "<WORKSPACE>/research/.p89c_2019"
SUM = "<WORKSPACE>/research/evaluation_summaries/gpt_89th_2019_increment_20261126.json"
KST = timezone(timedelta(hours=9))

p1 = json.load(open(os.path.join(OUT, "analysis_part1.json")))
p2 = json.load(open(os.path.join(OUT, "analysis_part2.json")))
snap = json.load(open(os.path.join(OUT, "snapshot.json")))
t = pd.read_pickle(os.path.join(OUT, "today_with_market.pkl"))
t["lg"] = t.leader - t.mkt_median


def cell(mask):
    s = t[mask]
    if not len(s):
        return {"n": 0}
    return {"n": int(len(s)), "mean_pct": round(float(s.pnl_pct.mean()), 4),
            "win_rate_pct": round(100 * float((s.pnl_pct > 0).mean()), 1),
            "sum_pct": round(float(s.pnl_pct.sum()), 3),
            "alpha_vs_mkt_mean_pct": round(float((s.pnl_pct - s.mkt_median).mean()), 4)}


two_by_two = {
    "definition": "당일 GEN3 청산 150건. 열=진입 갭(entry_price/signal_bar_close-1), 행=대장주 국면(진입 직전 60분 거래대금 1위 종목의 같은 보유구간 수익률 − 전종목 동일가중 수익률).",
    "leader_up__gap_le_02": cell((t.lg > 0) & (t.gap_pct <= 0.2)),
    "leader_down__gap_le_02": cell((t.lg <= 0) & (t.gap_pct <= 0.2)),
    "leader_up__gap_gt_02": cell((t.lg > 0) & (t.gap_pct > 0.2)),
    "leader_down__gap_gt_02": cell((t.lg <= 0) & (t.gap_pct > 0.2)),
    "corr": {"pnl_vs_leader": round(float(t[["pnl_pct", "leader"]].corr().iloc[0, 1]), 3),
             "pnl_vs_mkt_median": round(float(t[["pnl_pct", "mkt_median"]].corr().iloc[0, 1]), 3),
             "pnl_vs_gap": round(float(t[["pnl_pct", "gap_pct"]].corr().iloc[0, 1]), 3)},
    "verdict": "양(+)인 칸은 '대장주>시장 & 갭≤0.2' 하나뿐(+1.604%/건, n=25, 승률 56.0%). 갭 효과는 같은 국면 안에서 +0.44%p(대장주↑)·+0.12%p(대장주↓)이지만, 대장주 국면 효과는 갭≤0.2 안에서 +2.00%p로 더 크다. 광의 시장 방향(동일가중) 설명력은 작다(corr 0.18).",
}

res = {
    "schema": "gpt_89th_2019_increment/1.0",
    "meta": {
        "title": "89차 20:19 감사 증분 — 1,401건 지표 · 구간(오전/중간/저녁) 시장방향·갭 분해 · 제외 민감도 · 패치 후 동일컷오프 · UP COUNT 중단 · Shadow 4축 04시 반영",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "directive": "research/directives/gpt_89th_2019_increment_20261126.md (#19045, 2026-11-26 20:23 KST)",
        "boundaries": {
            "live_enabled": False, "frozen_strategies_touched": 0, "send_lock": "유지",
            "prod_code_modified": ["research/daily_report_generator.py (Shadow 4축 표 추가·기존 출력 불변)"],
            "backup": "research/backups_89th/daily_report_generator.py.bak_p89c_pre_capture4_20261126_203524",
            "read_only_sources": "운영 원장·1분봉 DB·knowledge.db·GitHub 게시물 전부 읽기 전용(사본 research/.p89c_2019/ro/)",
            "telegram": "발송 0건",
        },
        "reuse": {
            "ledger_copy": "research/.p88b_1914/ (88차 사본) 대신 이번엔 20:25 시점 사본 research/.p89c_2019/ro/ 를 새로 떠서 증분만 계산(중복 재실행 없음)",
            "reused_files": ["research/evaluation_summaries/gpt_88th_1914_audit_20261126.json (패치 전 기록, 덮어쓰지 않음)",
                             "research/evaluation_summaries/gpt_89th_p0_stagnation_20261126.json (6,528 원인)",
                             "research/evaluation_summaries/gpt_88th_ttl_shadow_split_20261126.json (TTL·Shadow 등록)",
                             "research/evaluation_summaries/gpt_89th_p1_strategy_oos_20261126.json (손실회피·6지표)"],
        },
    },
    "snapshot": snap,
    "p1_1401": p1["p1_1401_metrics"],
    "p2_segments": p1["p2_segments_1126"],
    "p2_two_by_two": two_by_two,
    "p3_exclusion": p1["p1_exclusion"],
    "p4_patch_same_cutoff": p2["b_same_cutoff"],
    "p5_up_count_halt": p2["c_up_count_halt"],
    "prepatch_preserved": p2["a_prepatch_preserved"],
}
json.dump(res, open(SUM, "w"), ensure_ascii=False, indent=1, default=str)
print("written", SUM, os.path.getsize(SUM))

# 04시 미리보기 요약을 백데이터에 붙인다
prev = json.load(open(os.path.join(OUT, "preview_0400.json")))
st = prev.get("shadow_top_89") or {}
res["p6_shadow_four_axes"] = {
    "generator": "research/daily_report_generator.py shadow_top_block (89차 20:19 증분 보완)",
    "axes": ["포착률", "선행시간", "상승률 오차", "실제 진입가 기준 비용차감 손익"],
    "missing_before": "기존 블록은 건당 손익·PF·상위3 제외·종목별 오차·추천 자격만 있었고 **포착률·선행시간이 팔별로 없었다**.",
    "added": "팔(A·B·D·E)별 4축 표 + 사전등록 창 분리·분모 차이 경고. 팔 재구성은 사전등록 규칙(갭>0.20% 취소, 갭≤0, 거래대금≤8,886만원) + 하루 20건 FIFO + 30분 쿨다운으로 runner 와 같은 슬롯 의미.",
    "four_axes_raw": st.get("raw", {}).get("four_axes"),
    "preview": {"path": "research/.p89c_2019/preview_0400.md", "cutoff": "2026-11-27 04:00",
                "exit": 0, "sent": False, "note": "미발송 미리보기. 운영 발송 경로·잠금 무변경."},
}
json.dump(res, open(SUM, "w"), ensure_ascii=False, indent=1, default=str)
print("updated with 4axes", os.path.getsize(SUM))
print(json.dumps(two_by_two, ensure_ascii=False, indent=1))
