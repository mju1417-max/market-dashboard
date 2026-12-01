#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/freeze_eval_protocol_20261120.py — 25차: 평가 규약 최종 동결(budget-proto-v3).

GPT 25차 §2·§3 은 "P0 산술 정합성 확인 + FIFO A/B 분리"를 마친 뒤에만 평가 규약을 확정하라고 했다.
이 스크립트는 그 확정본을 **산출물로 남긴다**(코드의 PROTOCOL 과 1:1).

동결 내용
  · 예산 단위는 v2 그대로: @symbol(종목별 N/일) · @market(전략 합계 N/일, 승격 기본) · @global(복수 전략 합계)
  · 선택 순서는 두 기준으로 **분리**: A(연구용 Chronological, 봉 시각) · B(실행 가능 Causal, 의사결정 가능 시각)
  · 승격 판단은 B 성적을 우선하고 A 는 비교 자료로만 남긴다.
  · 과거 데이터에는 신호별 실측 수신시각이 없으므로 B 는 **재생/지연 시뮬레이션**이며 실측이라 쓰지 않는다.
    (실측은 전진 장부 first_received_at/decision_at 이 있는 신호에 한정 — `precapture_abc` C 라벨)
  · 산술 정의: precision = TP / labelled(라벨 확정). selected 를 분모로 쓰지 않는다(보수적 하한은 precision_worst).

출력: research/eval_protocol_frozen_20261120.json
사용: python3 research/freeze_eval_protocol_20261120.py
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import common_ledger as CL          # noqa: E402

OUT = R / "eval_protocol_frozen_20261120.json"
EVIDENCE = {
    "P0-1 산술정합": "research/precision_denominator_audit_20261120.json",
    "P0-2 Causal FIFO 격리검증": "research/causal_fifo_isolation_20261120.json",
    "P0-2 Causal FIFO(hold)": "research/causal_fifo_isolation_hold_20261120.json",
    "P0-3 샤딩 검증": "research/sparse_grid_verify_20261120.json",
    "P0-3 샤드 매니페스트": "research/sparse_shards/MANIFEST.json",
    "예산 단위 재산출": "research/budget_audit_dev_20261120.json",
    "순서 비교(24차)": "research/order_parity_20261120.json",
    "사전포착 A/B/C": "research/precapture_abc_hold_20261120.json",
}


def file_sha(p: str) -> str:
    f = WS / p
    if not f.exists():
        return None
    return hashlib.sha256(f.read_bytes()).hexdigest()[:16]


def main() -> int:
    doc = dict(
        kind="evaluation-protocol-freeze",
        version=CL.PROTOCOL_VERSION,
        hash=CL.protocol_hash(),
        frozen_at=datetime.now(CL.KST).strftime("%Y-%m-%d %H:%M:%S"),
        frozen_by="25차 트랙1 (GPT 25차 §2·§3 완료 후)",
        supersedes=CL.PROTOCOL_SUPERSEDES,
        statement=("이 규약은 GPT 25차가 요구한 마지막 산술 정합성 확인과 FIFO A/B 분리를 마친 뒤 확정됐다. "
                   "새로운 오류가 발견되지 않는 한, 기본 평가 논쟁(분모·예산 단위·순서 기준)을 반복하지 않는다. "
                   "바꿔야 할 근거가 생기면 버전을 올리고(v4) 이전 버전 산출물은 그대로 보존한다."),
        arithmetic=dict(
            precision="TP / labelled(라벨 확정) — selected 를 분모로 쓰지 않는다",
            precision_worst="TP / selected — 검열을 모두 오탐으로 가정한 보수적 하한",
            censored="selected − labelled (창 미완성·무체결·수집누락)",
            invariant="signals_selected == labelled + censored · TP + FP == labelled",
            why="25차 P0-1: 24차 보고 표의 '라벨 확정' 열에 선택 건수가 인쇄돼 11.36%/2.30%/8.14% 가 분모 100 과 모순됐다. "
                "원장 값(88/87/86)은 처음부터 옳았고 표기만 틀렸다.",
        ),
        budget_units=CL.PROTOCOL["units"],
        budget_default=dict(per_day=CL.BUDGET_PER_DAY, cooldown_sec=CL.COOLDOWN_SEC,
                            promotion_unit="market", day_boundary="KST 00:00",
                            tie_break="같은 시각 → 종목 코드 오름차순"),
        fifo=CL.PROTOCOL["fifo"],
        promotion_policy=dict(
            primary_metric="B_executable_causal",
            primary_dashboard=["실제 급등 사전포착률(의사결정 가능 시각 기준)", "기존 전략 대비 추가 포착 사건 수",
                               "정밀도(TP/labelled)", "비용 반영 순손익"],
            research_reference="A_chronological",
            never_mix=("B(재생·시뮬레이션)와 C(실측 장부)를 하나의 숫자로 합치지 않는다 — "
                       "B 는 '이렇게 됐을 것', C 는 '실제로 이랬다'"),
            live_trade_allowed=False,
            live_trade_block_reason="모든 주요 조합의 평균 순손익이 음수 — GPT 25차 §9 유지",
            auto_promotion="금지(자동 기각만 허용) — GPT 25차 §5-2",
        ),
        measurement_labels=dict(
            A="연구용 사전포착(봉 마감 재생)",
            B="지연 시뮬레이션 [추정]",
            C="실시간 실측(first_received_at/decision_at) [실측]",
            sim="합성·단위 테스트(구현 검증)",
        ),
        protocol=CL.PROTOCOL,
        evidence={k: dict(path=v, sha16=file_sha(v)) for k, v in EVIDENCE.items()},
    )
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: doc[k] for k in ("version", "hash", "frozen_at", "statement")},
                     ensure_ascii=False, indent=1))
    print(f"saved {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
