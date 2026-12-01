#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 일일개발 DDEV-20261127-01 백데이터 번들 — eval.json 등 산출물을 손대지 않고 그대로 묶는다.

출력: research/evaluation_summaries/gpt_91st_daily_dev_20261127.json
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
R = os.path.join(WS, "research")
P92 = os.path.join(R, ".p92_rank")
OUT = os.path.join(R, "evaluation_summaries", "gpt_91st_daily_dev_20261127.json")
KST = timezone(timedelta(hours=9))


def load(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def main():
    ev = load(os.path.join(P92, "eval.json"), {}) or {}
    bm = load(os.path.join(P92, "build_meta.json"), {}) or {}
    latest = load(os.path.join(R, "evaluation_summaries", "daily_dev_latest.json"), {}) or {}
    doc = {
        "schema": 1,
        "kind": "gpt_91st_daily_dev_backdata",
        "task_id": "DDEV-20261127-01",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "parts": {
            "build_meta": bm,
            "eval": ev,
            "latest_summary": latest,
        },
        "notes": {
            "pnl_basis": "체결 손익은 현재 1분봉 DB 로 재계산(진입=정보 도착 뒤 첫 봉 시가, 청산=진입+120분 이하 마지막 봉 종가, "
                         "왕복 0.1999% 차감). p90 pool.pnl 은 빌드 시점 스냅샷이라 쓰지 않았다.",
            "recall": "고유 급등 사건(종목·발생시각 중복 제거) 대비 알림·진입이 [onset-60분, onset+5분] 안에 든 비율.",
            "positive_trade_rank": "비용 차감 pnl>0 체결의 정밀도(AUC·P@K) — 급등 포착률(Recall)과 분리한 지표.",
            "cohorts": {
                "T_timely": "창(61봉) 최대 도착지연 ≤300초 — 판단 시점에 실제로 평가할 수 있었던 후보",
                "TD_timely_delayed": "≤900초",
                "ALL_receipt_window": "영수증이 존재하는 구간(11-21~26) 전체 — 사후/백필 포함, 승격 판단에 쓰지 않는다",
            },
            "oracle": "ORACLE 은 실현 MFE(사후) 순위로, 판단에 쓸 수 없는 상한 참고값이다.",
            "expected_upside": "EXP_UP_MFE_WF1 — 그 판단일 이전에 청산된 GEN3 거래 MFE 중앙값(최소 50건). "
                               "판단 시점 값은 처음 기록한 뒤 덮어쓰지 않고, 실현 최대 상승폭은 성숙 뒤에 따로 기록한다.",
        },
    }
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1, default=str)
    size = os.path.getsize(OUT)
    print(json.dumps({"ok": True, "out": OUT, "bytes": size}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
