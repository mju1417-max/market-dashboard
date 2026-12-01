#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_46th_track_b.py — 46차 트랙B 결과 텔레그램 1건 발송([변경적용])."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T   # noqa: E402

KST = timezone(timedelta(hours=9))
S = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_46th_track_b_20261121.json")
               .read_text(encoding="utf-8"))
V = json.loads(Path("<WORKSPACE>/research/test_results/verify_p46_track_b_20261121.json")
               .read_text(encoding="utf-8"))
ph = S["p0_b"]["published_history"]
rp = S["p0_b"]["reproduction_before_fix"]["summary"]
rg = S["p0_b"]["regression"]["scenarios"]
live = S["p0_b"]["live_status"]
p11 = S["p1_1"]
p13 = S["p1_3"]
p14 = S["p1_4"]
vs = V["summary"]

post = (rg.get("rotation_post_clean_close_ro_dir") or {}).get("markets", {}).get("UP", {})
lock = (rg.get("rotation_during_exclusive_lock") or {}).get("markets", {}).get("UP", {})

msg = "\n".join([
    "<b>[변경적용 · 46차 트랙B(query_error복구·원장재현·KR수신설계)]</b>",
    f"· 회귀 <b>{'ALL PASS' if vs['all_pass'] else 'FAIL'} {vs['passed']}/{vs['total']}</b> · 라이브 DB mode=ro · 수집기·예산·모의투자·실거래 <b>무변경</b>",
    "",
    "<b>1) COMMON query_error 복구(P0-B)</b>",
    f"· 발행 60회 중 query_error <b>{ph['query_error_publications']}회</b>({ph['query_error_window'][0][11:16]}~{ph['query_error_window'][1][11:16]}) · <b>3시장 동시 실패</b> · 오류 캐시 {len(ph['error_cache_generations'])}세대",
    f"· 원인: 원장(knowledge.db) 한 파일 조회 실패 — 1분봉 DB는 정상, 원장 계열만 전부 null",
    f"· 수정 전 재현: 잠금 <b>{rp['rotation_exclusive_lock']['exc']['message']}</b>(5) {rp['rotation_exclusive_lock']['elapsed_s']}s · 회전 종료+읽기전용 디렉토리 <b>{rp['post_rotation_clean_close_ro_dir']['exc']['message']}</b>(1544) {rp['post_rotation_clean_close_ro_dir']['elapsed_s']}s",
    f"· 수정: 유한 재시도(상한 6s) + 일관 사본 + 실패 격리 + 상태 분리 → 회전 직후 실패(1544)도 <b>사본 {post.get('snapshot_ms')}ms</b>로 3시장 지표 측정",
    f"· 지표: query_attempt_at·query_status·last_good_at·error_code·data_age_sec 분리 · 실패는 null(<b>0 아님</b>) + 직전 정상값 인용",
    f"· 라이브 3시장 정상 조회 {live['build_sec']}s · 정규 회차 재발 0 · <b>14:20 회차가 새 필드로 정상 발행</b>",
    "",
    "<b>2) 원장 같은 분 늦은 도착 행 누락(P1-1)</b>",
    f"· knowledge_ledger.py <b>{p11['code_line']}행</b> `int(r[1]) &gt; last_ts` — 같은 분 늦은 행 <b>{p11['dropped_count']}건 누락</b>({p11['rows_in_ledger_before_fix']}/{p11['rows_expected']}행)",
    f"· `&gt;=` 사본에서는 {p11['with_ge_condition_rows']}/{p11['rows_expected']}행·누락 0(멱등) → 수정 제안(라이브 미적용, 읽기전용 지시)",
    "",
    "<b>3) KR bar_receipts 0행 + 실수신 기준 평가 설계(P1-3)</b>",
    f"· 원인: 수집기 수신기록이 <b>{p13['why_zero_rows']['collector_check_sh_mtime_kst']}</b> 반영, 마지막 한국장 봉 {p13['why_zero_rows']['last_candle'][5:16]} → <b>세션 종료 후 계측 시작</b>(고장 아님)",
    f"· 격리 시험: 수집기 코드 그대로 {p13['isolated_pipeline_test']['recorded_by_collector_code']:,}건 기록·멱등 · 지금 받은 과거봉은 전부 backfill",
    f"· as-of 설계(수집기 무수정): genuine/late/backfill 분류 + 미래참조 위반 <b>{p13['isolated_pipeline_test']['asof_simulated_realtime']['lookahead_violations']}건</b> · KR 실수신 원장은 <b>11-23 개장</b>부터",
    "",
    "<b>4) D70c 보류 · 3시장 공통 회귀 · 운영 무변경(E5)</b>",
    f"· D70c 라이브 수집기 <b>문자열 0건</b>(운영 미적용 유지) · US 수집기 해시 동일",
    f"· 3시장 공통 스키마 필수키 누락 0 · 전진==트랙 · shadow 오류 0 · 라이브 코드 해시 변경 <b>0</b>",
    "",
    "보고서 research/reports/gpt_46th_track_b_report_20261121.md",
    "백데이터 research/evaluation_summaries/gpt_46th_track_b_20261121.json",
    "검증 research/test_results/verify_p46_track_b_20261121.json",
])

tg = T.Telegram()
ok = tg.send(msg)
out = dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
           at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
Path("<WORKSPACE>/research/.p46_track_b/telegram_46th_b.json").write_text(
    json.dumps(dict(out, text=msg), ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False))
sys.exit(0 if ok else 3)
