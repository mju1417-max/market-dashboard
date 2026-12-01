#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_45th_track_a.py — 45차 트랙A 결과 텔레그램 1건 발송([변경적용])."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T   # noqa: E402

KST = timezone(timedelta(hours=9))
B = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_45th_track_a_20261121.json").read_text(encoding="utf-8"))
V = json.loads(Path("<WORKSPACE>/research/test_results/verify_p45_track_a_20261121.json").read_text(encoding="utf-8"))
m = B["replay_eval"]["models"]
st = B["combos"]["strategies"]
bd = B["combos"]["bidirectional"]
au = B["audit302"]
bs = B["batch"]["summary"]
pr = B["prospective"]
rc = pr.get("receipt") or {}
vs = V["summary"]


def pct(x):
    return "—" if x is None else "%+.2f%%" % x


msg = "\n".join([
    "<b>[변경적용 · 45차 트랙A(UP병렬Shadow·결합·302감사)]</b>",
    f"· 회귀 <b>{'ALL PASS' if vs['all_pass'] else 'FAIL'} {vs['passed']}/{vs['total']}</b> · 라이브 DB 전부 mode=ro · 수집·예산·실거래 <b>무변경</b>",
    "",
    "<b>1) UP 전종목(302) 병렬 Shadow — 재현구간</b>",
    f"· 평가 <b>{B['replay_eval']['rows']:,}행</b>·양성률 {B['replay_eval']['prevalence']:.2%}·동일 K=<b>{st['rule']['K']}</b>",
    f"· AP 규칙 <b>{m['rule']['ap']:.3f}</b> / 로지스틱 <b>{m['logistic']['ap']:.3f}</b> / LightGBM <b>{m['lightgbm']['ap']:.3f}</b>",
    f"· 정밀도@K {m['rule']['precision']:.1%} / {m['logistic']['precision']:.1%} / <b>{m['lightgbm']['precision']:.1%}</b> · 사건 {m['rule']['events_captured']}/{m['logistic']['events_captured']}/{m['lightgbm']['events_captured']}",
    f"· 순손익/건 {pct(m['rule']['net_mean_pct'])} / {pct(m['logistic']['net_mean_pct'])} / <b>{pct(m['lightgbm']['net_mean_pct'])}</b> (왕복 0.10%)",
    "",
    "<b>2) 결합 3종(같은 K) · 양방향</b>",
    f"· 사건 포착 규칙 <b>{st['rule']['events_captured']}</b> → R+L <b>{st['rule_logistic']['events_captured']}</b> · R+G <b>{st['rule_lightgbm']['events_captured']}</b> · 3모델 <b>{st['rule_logistic_lightgbm']['events_captured']}</b>",
    f"· 3모델 정밀도 {st['rule_logistic_lightgbm']['precision']:.1%}인데 순손익 {pct(st['rule_logistic_lightgbm']['net_mean_pct'])} → <b>재현율↑·경제성 희석</b>",
    f"· 양방향: 로지스틱만 {bd['logistic']['n_model_only']} / 규칙만 {bd['logistic']['n_rule_only']} · LightGBM만 {bd['lightgbm']['n_model_only']} / 규칙만 {bd['lightgbm']['n_rule_only']}",
    "",
    "<b>3) UP 302종목 무결측 독립감사</b>",
    f"· 거래소 대조 {au['api']['n_req']:,}요청(429 {au['api']['n_429']}) · 창 {au['window']['minutes']:,}분 × 302종목",
    f"· 잔여 수집공백 <b>{au['totals']['collection_gap']}분</b> (감사 중 도착 {au['late_arrival_minutes']}분은 공백 아님)",
    f"· 무거래 {au['totals']['no_trade']:,}분 · 상장전 {au['totals']['before_first_bar']:,}분 · 미확정 {au['totals']['unresolved']:,}분(거래지원 종료 2종목)",
    f"· 판정: <b>{au['verdict']}</b>",
    "",
    "<b>4) AI 0콜 일일배치(드라이런)</b>",
    f"· 런타임 {bs['runtime_s']}초 · RSS {bs['peak_rss_mb']}MB(재학습 분기 994MB) · <b>AI콜 0·네트워크 0·DB오류 0</b>",
    f"· 재학습 분기 {bs['retrained']} (정상상태 0 · 격리강제 1) · 비용 <b>0원</b>",
    "",
    "<b>5) 미래(사전) 신호</b>",
    f"· 동결 {B['freeze']['model_freeze_hash'][:12]}… ({B['freeze']['freeze_ts_iso']}) · 사전 <b>{pr['rows']:,}행/{pr['signals']}건/{pr['rounds']}회차</b> · 성숙 라벨 {pr['labels']}",
    f"· 결정봉 실수신 지연 <b>중앙 {rc.get('lag_median_s')}초</b>·p90 {rc.get('lag_p90_s')}초 → 회차 시각엔 봉이 없음(행동가능 {rc.get('actionable')}/{rc.get('with_receipt')})",
    "",
    "<b>6) Shadow query_error</b>",
    f"· 라이브 모니터 {B['monitor']['files']['live_scheduled']['generated_at']} 3시장 query_error · 내 직접 조회 6/6 성공 → 간헐 잠금(복구 단정 안 함)",
    "",
    "<b>성능 주장 없음</b>: 채택은 사전 30일·200사건 이후. 재현 수치는 탐색 데이터",
    "보고서 research/reports/gpt_45th_track_a_report_20261121.md",
    "백데이터 research/evaluation_summaries/gpt_45th_track_a_20261121.json",
])

tg = T.Telegram()
ok = tg.send(msg)
out = dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
           at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
Path("<WORKSPACE>/research/.p45_shadow").mkdir(parents=True, exist_ok=True)
Path("<WORKSPACE>/research/.p45_shadow/telegram_45th_a.json").write_text(
    json.dumps(dict(out, text=msg), ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False))
sys.exit(0 if ok else 3)
