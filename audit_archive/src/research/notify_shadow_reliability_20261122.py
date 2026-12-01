#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_shadow_reliability_20261122.py — [변경적용 · Shadow신뢰성7대수정] 텔레그램 1건."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T  # noqa: E402

KST = timezone(timedelta(hours=9))
S = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_p55_shadow_reliability_fix_20261122.json")
               .read_text(encoding="utf-8"))
item = {i["n"]: i for i in S["items"]}
lv = S["live_ledger"]
br = (item[3].get("summary") or {})
hs = S["hashes"]


def n(x):
    return "—" if x is None else f"{x:,}"


msg = "\n".join([
    "<b>[변경적용 · Shadow신뢰성7대수정]</b>",
    f"· 회귀검증 <b>{S['verify']['pass_']}/{S['verify']['total']} PASS</b> · 러너 회귀 <b>{S['regression']['pass_']}/"
    f"{S['regression']['pass_'] + S['regression']['fail']}</b> · 운영 수집기·예산·동결·실거래 <b>무변경</b> (REST 0·429 Δ0)",
    f"· ZIP `{hs['zip_sha256'][:16]}…` · runner `{hs['runner']['sha256'][:16]}…` (파일=ZIP내부=MANIFEST=보고서=요약)",
    "",
    "<b>1) 해시 불일치 원인·일치</b>",
    "· 요약이 해시를 09:58:52에 채집 → runner 10:01:19·verify 10:00:55에 추가 수정 → 패키지만 10:03:19 재빌드",
    "· 그래서 요약 b51b40e9… vs ZIP 내부 5d128167… 로 갈라짐(변조 아님, 순서 결함)",
    "· 이번 판은 최종 파일에서 재계산 + ZIP 멤버 원본과 바이트 동일 + MANIFEST.superseded에 구값·원인 기록",
    "",
    "<b>2) 매 tick 독립 청산</b>",
    f"· 회차중복·수집지연·후보0건과 무관하게 열린 포지션 청산을 <b>최우선</b> 평가 · 회귀 5/5",
    "· 차단된 회차에서도 청산 1건(105.0원, +5.0%/순4.9%) 실증",
    "",
    "<b>3) 연구용 WS → 특징 연결 실측</b>",
    f"· 마감봉 <b>{br.get('closed_bars')}개</b> · 수집기 보유 <b>{br.get('collector_had_bar')}</b>봉 <b>값 완전 일치 "
    f"{br.get('collector_value_equal')}/{br.get('collector_had_bar')}</b>",
    f"· 같은 as_of 특징 <b>최대차 {br.get('feature_max_abs_diff_when_comparable')}</b> ({br.get('comparable_same_asof')}건) · 규칙점수 동일",
    f"· 판단시각 전 as_of봉 가용: WS <b>{br.get('ws_available_before_decision')}/{br.get('feature_checks')}</b> vs 수집기 "
    f"{br.get('db_row_present_at_decision')}/{br.get('feature_checks')}",
    f"· 봉마감 감지 p50 {(br.get('ws_latency_s') or {}).get('p50')}초 vs 수집기 수신 p50 {(br.get('collector_receipt_lag_s') or {}).get('p50')}초 · REST 0",
    "",
    "<b>4) 누락 봉·불완전 봉·오래된 호가 분리 차단</b>",
    "· <code>missing_bar</code>·<code>incomplete_bar</code>·<code>stale_quote</code> 별도 stage/reason",
    "· rejections + ticks 카운터 + pipeline_diagnostics.jsonl에 분리 기록 · 실데이터 회차 배선 10/10",
    "",
    "<b>5) 잔량 부족 시 가상 전량체결 금지</b>",
    "· 100만원 미만 → <code>partial_fill</code>(실제 금액·비율) / 10% 미만 <code>unfilled</code>",
    "· 청산 bid 잔량 부족 → <code>exit_insufficient_depth</code>로 보류, 실현손익 null 유지",
    "· 40만원 부분체결 진입→목표 청산 5.8941%(순 5.7941%) 실증 · 손익 오염 0",
    "",
    "<b>6) 신규 미래 Shadow 실측</b>",
    f"· 등록 {S['live_ledger'].get('first_run_at')} 부터 tick <b>{lv.get('ticks')}회</b> ~ {lv.get('last_run_at')}",
    f"· 정상 회차 <b>{lv.get('normal_rounds')}</b> · 오류 {lv.get('error_ticks')} · 간격 p50 {(lv.get('gap_min') or {}).get('p50')}분/최대 "
    f"{(lv.get('gap_min') or {}).get('max')}분 · 12분 초과 {(lv.get('gap_min') or {}).get('gaps_over_12min')}회",
    f"· 인과성/누락/불완전/오래된호가 차단 <b>0건</b>(후보 도달 0) · 신호 0 · 진입 0 · 청산 0 · 순손익 <b>0</b>",
    "· 동결 규칙 후보가 0건이라 거래 자체가 없음 — 조건 완화 안 함, 표본 0을 성과로 포장 안 함",
    "",
    "<b>7) 무과금 오류·실행누락 감지</b>",
    "· 정상 무신호 <b>exit 1(quiet·AI 0원)</b> / 연속오류 3회·간격 12분 초과·기록누락만 <b>exit 2</b>",
    "· 고정 4상황 실측(정상0·오류2·공백2·경과2)·check.sh 연결 8/8",
    "",
    "<b>[추가 발견·수정]</b> 진입 호가 12필드가 원장 INSERT에서 빠져 첫 실제 신호부터 <code>entry_price=NULL</code>이 될 결함."
    " 실측 신호 0건이라 오염 없음. 수정 후 통합검증 7/7",
    "",
    "보고서 research/reports/gpt_p55_shadow_reliability_fix_20261122.md",
    "백데이터 research/evaluation_summaries/gpt_p55_shadow_reliability_fix_20261122.json",
    "패키지 research/.p55_diag/p55_independent_verification_package_20261122.zip",
])

tg = T.Telegram()
ok = tg.send(msg)
out = dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
           at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
p = Path("<WORKSPACE>/research/.p55_diag/telegram_shadow_reliability_20261122.json")
p.parent.mkdir(parents=True, exist_ok=True)
p.write_text(json.dumps(dict(out, text=msg), ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False))
sys.exit(0 if ok else 3)
