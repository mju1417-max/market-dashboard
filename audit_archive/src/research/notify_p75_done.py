#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P75 완료 알림 1회(중복 가드) — [기존 데이터 심층분석 완료]."""
import json, sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

MARK = WS / "research/.p75_analysis/telegram_sent.json"
B = json.loads((WS / "research/evaluation_summaries/existing_data_deep_analysis_20261123.json").read_text(encoding="utf-8"))
S2, S3, S5 = B["section_2_strategy_pnl"], B["section_3_recall"], B["section_5_ab"]
g3 = dict(S2["forward_tracks"]["UPBIT_GEN3"]["basic"]); g3["n"] = S2["gen3_deep"]["n"]
arms = S5["arms"]


def build():
    b3 = arms["B3a_09-13시만제외"]["basic"]; b4 = arms["B4_P76_PWATCH50(p>=0.1022)"]["basic"]
    miss = S3["three_groups"]["UP"]
    return "\n".join([
        "<b>[기존 데이터 심층분석 완료]</b>",
        "",
        f"· 원본 3시장 1분봉 <b>{B['section_1_coverage']['markets']['UP']['bars']+B['section_1_coverage']['markets']['KR']['bars']+B['section_1_coverage']['markets']['US']['bars']:,}봉</b>"
        f" + 90일 아카이브 1,363만봉 · 고유 +5% 사건 <b>1,242(UP)·2,066(KR)·985(US)·8,169(90일)</b>",
        f"· GEN3 {g3['n']}건 <b>{g3['mean']:+.3f}%/건</b>(승률 {g3['win_rate']*100:.1f}%), 보수 1.0% 비용 <b>-0.932%/건</b>",
        "· 손실 원인은 청산이 아니라 <b>진입</b>: 청산 7종 교체 모두 음수(최선 -0.098%)",
        f"· 급등 사건 <b>미포착률 {miss['miss_rate']*100:.1f}%</b> — 놓친 84.5%가 '거래량 없는 조용한 바닥'에서 출발",
        f"· 개선 후보 A/B: 09–13시 배제 <b>{b3['mean']:+.3f}%/건</b>(n={b3['n']}) · p_watch50 <b>{b4['mean']:+.3f}%/건</b>(기각)",
        "· P76 14/14 PASS · P62 수치 완전 일치(DEV -1.734/VAL -0.561/OOS +0.099)",
        "",
        "보고서: research/reports/existing_data_deep_analysis_20261123.md",
        "백데이터: research/evaluation_summaries/existing_data_deep_analysis_20261123.json",
        "",
        "<i>운영·동결전략·실거래 변경 0. 승격 가능한 전략은 아직 없음.</i>",
    ])


if __name__ == "__main__":
    sent = json.loads(MARK.read_text()) if MARK.exists() else {}
    if sent.get("deep_analysis_done") and "--force" not in sys.argv:
        print("already sent", sent["deep_analysis_done"])
        sys.exit(0)
    t = T.Telegram()
    body = build()
    if "--dry-run" in sys.argv:
        print(body)
        sys.exit(0)
    ok = t.send(body)
    if ok:
        sent["deep_analysis_done"] = str(T.now_kst())
        MARK.write_text(json.dumps(sent, ensure_ascii=False, indent=1))
    print("sent" if ok else f"fail: {t.reason}")
