#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p74_20261123.py — 제74차 텔레그램 알림 1건(중복 가드).

  --which done : [제74차 완료] (기본)
  옵션: --dry-run (본문만 출력) / --force (가드 무시)

가드: research/.p74_work/telegram_sent.json (which 별 1회). 토큰은 읽기만 하고 출력하지 않는다.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

W = WS / "research/.p74_work"
MARK = W / "telegram_sent.json"
BUNDLE = WS / "research/evaluation_summaries/gpt_74th_bundle_20261123.json"
VERIFY = WS / "research/test_results/verify_p74_20261123.json"


def build_done() -> str:
    B = json.loads(BUNDLE.read_text(encoding="utf-8"))
    V = json.loads(VERIFY.read_text(encoding="utf-8")) if VERIFY.exists() else {}
    perf = B["p1_performance_table"]
    g3 = perf["UPBIT_GEN3"]
    rz = perf["UP_ZVOL_GATE"]
    us = perf["US_GEN16"]
    rec = B["p3_receipts"]
    s16 = B["p2_kr_s16"]
    pf = B["p7_work_files"]["p74_preflight.json"]["gen3_latest"]
    ops = B["p4_ops_state"]
    p70 = B.get("p5b_p70_live") or {}
    return "\n".join([
        "<b>[제74차 완료] 수신 영수증 원인 규명 · US 시점 감사 · KR 아직 rotate</b>",
        "",
        "<b>1) 동봉 검증</b>",
        "· <code>MANIFEST_SHA256</code> 8/8 일치 · 단위시험 <b>11/11 PASS</b>",
        "· 실제 <code>research_universe.py</code>로 <b>US 04:35 ET 프리마켓이 순위를 바꿈</b> 재현",
        "· GEN3 실시간 <b>8회 연속 ok</b>(스캔 93.05→95.03%·시드 ok·무절단) · 12회 미달은 숨기지 않음",
        "· 수집기 프로브 8회 중 <b>7회 UNVERIFIED</b>(콜드 2.5초 초과) — 수집기 이상 아님",
        "",
        "<b>2) P0 수신 영수증 — 코드 결함 확정</b>",
        "· <code>_receipts()</code>가 <code>bar_receipts where symbol=?</code> 로 조회하는데 <b>업비트 컬럼명은 market</b>",
        "  → 예외를 삼켜 <b>UP 전 행 NULL</b>(수집 실패 아님)",
        f"· 원장 {rec['totals']['rows']}행 중 NULL {rec['totals']['null']} · <b>UP 40행은 영수증 실재</b>"
        "(지연 7~423초·인과 위반 0) · 35행은 보존창 밖",
        "· P70 라이브는 <b>receipt_proven 1,127/1,127</b> — 기록 구현은 이미 있다",
        "",
        "<b>3) P0 KR 운영</b>",
        f"· 19:38 정규 회차 <b>+5,029행</b>·최신봉 11:44→<b>13:14</b> 전진(수집기 15:44) · 아직 rotate",
        "· 남은 2시간30분 → KR 회차 2회 더, 백필 완료 <b>21~22시</b> 예상. shadow 4단계는 <b>11-24 04~05시</b>",
        "",
        "<b>4) P0 KR_S16 '미체결 320' — 모델 오류 아님</b>",
        f"· {s16['no_fill_decomposition']['skipped_slots']} 슬롯한도 + {s16['no_fill_decomposition']['pending']} 미도래"
        f" + {s16['no_fill_decomposition']['skipped_duplicate']} 중복 = 320",
        "· 진입은 다음날 종가 방식 → 호가 미체결 개념 없음. 실제 무체결 0",
        "· 11-18·19 신호 174건은 <b>11-19 실행 기록 누락</b>으로 늦게 생성 → 전진 제외",
        "",
        "<b>5) P1 US 정책·수집기·집계</b>",
        "· 문서는 '정규장 완결'인데 실제는 <b>ASOF_INTRADAY_INCLUDING_EXTENDED</b>(캐시 04:35:57 ET·라벨 미래)",
        "· 엣지케이스 9/9 PASS (DST·휴일·조기폐장·프리마켓·KR 장중)",
        "· 수집기 GROUP BY 콜드 <b>29.9초</b> 관측 → 2.5초 예산 신뢰 불가(복제 매니페스트 1.7ms 대안)",
        f"· 글로벌 최신봉≠전종목: UP 302종목 중 15분 신선 {B['p7_work_files']['p74_fresh_symbol_coverage.json']['markets']['UP']['candle_fresh_le_900s']}종목(66.6%)",
        "",
        "<b>6) 성과(비용차감·확정)</b>",
        f"· UP GEN3 120분 {g3['n_closed']}청산 <b>{g3['avg_net_pct']:+.3f}%</b>/건 · ZVOL {rz['n_closed']} <b>{rz['avg_net_pct']:+.3f}%</b>"
        f" · US GEN16 {us['n_closed']} <b>{us['avg_net_pct']:+.3f}%</b>",
        f"· P70 라이브 2h {p70['confirmed_outcomes'][0]['n']+p70['confirmed_outcomes'][1]['n']}건 평균 <b>−0.582%</b> (수신증명 100%)",
        "· KR 청산 0 · <b>비용차감 후 플러스 전략 여전히 없음</b>",
        "",
        f"<b>독립검증 {V.get('n_pass')}/{V.get('n_checks')} PASS</b> · 보고서·백데이터·감사 ZIP 반환",
        "운영 원본·예약·DB·전략 <b>변경 0</b> · 강제 연속 실행 0",
    ])


def main() -> int:
    which = "done"
    for a in sys.argv[1:]:
        if a.startswith("--which="):
            which = a.split("=", 1)[1]
    dry = "--dry-run" in sys.argv
    force = "--force" in sys.argv
    text = build_done()
    if dry:
        print(text)
        return 0
    state = json.loads(MARK.read_text(encoding="utf-8")) if MARK.exists() else {}
    if state.get(which, {}).get("sent") and not force:
        print(json.dumps({"skipped": True, "which": which, "reason": "already_sent",
                          "at": state[which].get("at")}, ensure_ascii=False))
        return 0
    tg = T.Telegram()
    ok = tg.send(text)
    state[which] = {"sent": bool(ok), "at": str(T.now_kst()), "chars": len(text),
                    "reason": None if ok else getattr(tg, "reason", "unknown")}
    MARK.parent.mkdir(parents=True, exist_ok=True)
    MARK.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(state[which], ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
