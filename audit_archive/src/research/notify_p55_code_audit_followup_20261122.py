#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p55_code_audit_followup_20261122.py — [변경적용 · 코드감사후속(수량청산·오류전파)] 텔레그램 1건."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T  # noqa: E402

KST = timezone(timedelta(hours=9))
S = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_p55_code_audit_followup_20261122.json")
               .read_text(encoding="utf-8"))
item = {i["n"]: i for i in S["items"]}
lv = S["live_ledger"]
au = item[3]
br = item[4]
ba = br.get("bar_availability") or {}
sa = br.get("same_asof") or {}
hs = S["hashes"]
late = ", ".join("%s" % x.get("symbol") for x in (br.get("late_symbols") or [])) or "없음"


def f(x):
    return "—" if x is None else f"{x:,}"


msg = "\n".join([
    "<b>[변경적용 · 코드감사후속(수량청산·오류전파)]</b>",
    f"· 회귀검증 <b>{S['verify']['pass_']}/{S['verify']['total']} PASS</b> · 러너 회귀 <b>{S['regression']['pass_']}/"
    f"{S['regression']['pass_'] + S['regression']['fail']}</b> · 운영 수집기·동결·예산·D70c·실거래 <b>무변경</b> (REST 0·429 Δ0)",
    f"· ZIP <code>{hs['zip_sha256'][:16]}…</code> · runner <code>{hs['runner']['sha256'][:16]}…</code> "
    "(파일=ZIP내부=MANIFEST=보고서=요약 100% 일치, 시크릿·식별자 0건)",
    "",
    "<b>P0-1) 청산을 원화가 아니라 코인 수량으로</b>",
    "· 진입 <code>entry_filled_qty</code> 저장 → 청산은 <b>remaining_qty</b>만큼 bid 사다리 소진",
    "· 부분청산은 <code>exit_fills</code>(append-only)에 누적, <b>포지션 유지</b>·대표손익 NULL(가상 전량체결 금지)",
    "· <code>accounting_version=qty_v2</code> · 100원→110원 +10%, 100원→95원 부분청산 회귀 <b>10/10 PASS</b>",
    "",
    "<b>P0-2) 청산 오류·신규 tick_id·감시기 오류 전파</b>",
    "· 청산 예외 → 최상위 <code>errors</code>·<code>ticks.errors/exit_error</code>·watchdog 연속오류로 전파(강제주입 실측)",
    "· 이번 실행 tick_id 가 <b>state·last_tick·DB 3곳</b>에 실제 저장됐는지 검사 → 미저장이면 <code>tick_not_persisted</code> + <b>exit 2</b>",
    "· 감시기 자체 예외·rc≠0 도 <b>exit 2</b>로 전파(조용한 exit 1 금지) · 검증 S항목 <b>12/12 PASS</b>",
    "",
    "<b>P1-1) 실행 출처·중복 원인·실측 vs 미러</b>",
    f"· tick <b>{au.get('ticks_total')}회</b> = 예약 <b>{(au.get('by_run_source') or {}).get('scheduled', {}).get('ticks')}</b> / "
    f"수동·검증 <b>{(au.get('by_run_source') or {}).get('manual_or_verification', {}).get('ticks')}</b> / "
    f"수동 check <b>{(au.get('by_run_source') or {}).get('manual_check', {}).get('ticks')}</b>",
    "· 중복은 전부 <b>체크 위상 겹침</b>(예약 tick 직후 같은 5분에 수동/검증 check) → <code>round_already_evaluated</code>로 신호·진입 0",
    f"· 미러는 스냅샷 전 <b>{(au.get('mirror') or {}).get('behind_ticks_before')}tick·"
    f"{round(((au.get('mirror') or {}).get('behind_seconds_before') or 0) / 60.0, 1)}분 뒤</b> → 스냅샷 후 행수·tick_id·최종시각 동일"
    "(파일 SHA는 SQLite backup 페이지 배치 차이로 다름 = 정상, 근거 기록)",
    "",
    "<b>P1-2) 300종목 WS 특징 독립 전진 비교 (ws_300_v2 별도 원장)</b>",
    f"· 상위 <b>{br.get('requested_symbols')}종목</b> 구독 · 마감봉 <b>{br.get('closed_bars')}건</b> · 종목×회차 <b>{br.get('compared')}건</b> 비교",
    f"· 같은 as_of <b>{sa.get('symbols')}건</b>: 특징·규칙·게이트·신호·OHLCV <b>전부 동일(최대차 {sa.get('feature_max_abs_diff')})</b>",
    f"· 특징별 사용 봉 <b>{ba.get('feature_bar_refs_checked')}개</b>를 수신시각으로 전수 판정 → <b>{ba.get('all_bars_available')}/{ba.get('symbols_checked')}</b> 완전 가용",
    f"· 미달 <b>{ba.get('symbols_with_late_bars')}건</b>은 숨기지 않고 보고({late} · 제거 재계산 시 특징 변함=원래 그 봉 의존) · REST 0·429 Δ0",
    "· P1·P2 원장과 파일·버전·스키마 분리 → <b>실적 합산 불가 구조</b>",
    "",
    "<b>실측 현황</b>",
    f"· tick <b>{lv.get('ticks')}회</b> ~ {lv.get('last_run_at')} · 정상 회차 {lv.get('normal_rounds')} · 오류 {lv.get('error_ticks')}"
    f" · 간격 p50 {(lv.get('gap_min') or {}).get('p50')}분/최대 {(lv.get('gap_min') or {}).get('max')}분",
    f"· 신호 {lv.get('rows')} · 진입 {lv.get('priced')} · 청산 {lv.get('exited')} · 순손익 <b>{f(lv.get('net_sum'))}</b>"
    " (동결 규칙 후보 0건 → 표본 0, 조건 완화 안 함)",
    "",
    "보고서 research/reports/gpt_p55_code_audit_followup_20261122.md",
    "백데이터 research/evaluation_summaries/gpt_p55_code_audit_followup_20261122.json",
    "패키지 research/.p55_diag/p55_independent_verification_package_20261122.zip",
])

tg = T.Telegram()
ok = tg.send(msg)
out = dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
           at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
p = Path("<WORKSPACE>/research/.p55_diag/telegram_p55_code_audit_followup_20261122.json")
p.parent.mkdir(parents=True, exist_ok=True)
p.write_text(json.dumps(dict(out, text=msg), ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False))
sys.exit(0 if ok else 3)
