#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_43rd_infra.py — 43차 보완 결과 텔레그램 1건 발송([변경적용])."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T   # noqa: E402

KST = timezone(timedelta(hours=9))
B = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_43rd_infra_20261121.json").read_text(encoding="utf-8"))
V = json.loads(Path("<WORKSPACE>/research/test_results/verify_43rd_infra_20261121.json").read_text(encoding="utf-8"))
a, b_, c, d_, m, s = B["p0a"], B["p0b"], B["p0c"], B["p0d"], B["p1a"], B["p1bc"]
ca = a["recovery_vs_resume"]
cmp_ = d_["compare"]
lag = d_["chart_verify_lag"]
vsum = V["summary"]

msg = "\n".join([
    "<b>[변경적용 · 43차 P0-A~D + P1-A~C 보완 검증 완료]</b>",
    f"· 회귀 <b>{'ALL PASS' if vsum['all_pass'] else 'FAIL'} {vsum['passed']}/{vsum['total']}</b> · 운영 원장 읽기만 · 시뮬은 격리",
    "",
    "<b>1) P0-A 정규지표 — 회복·재개 분리</b>",
    f"· 회복 {ca['error_recovery']['recovered']}/{ca['error_recovery']['rounds']}"
    f"(06:08→06:38) · <b>보류 재개 {ca['deferred_resume']['rounds_resumed']}/{ca['deferred_resume']['rounds']}회차"
    f"({ca['deferred_resume']['steps_resumed']}/{ca['deferred_resume']['steps']}단계)</b>"
    f" · 엔진 이월 {ca['engine_carryover']['reached_eval']}/{ca['engine_carryover']['rounds']}(08:38→09:08)",
    f"· 09:08:41 vs 09:08:17 = heartbeat(종료 후) vs started_at → <b>24.0초 차이 규명</b>",
    f"· deferred=[8]+pending 0 = 모순 아님(run_key=null) · failure_links 중복 82행 = legacy 80+post 0",
    f"· 창 {a['window']['hours_elapsed']}시간(24h 미도달 정직 표기)",
    "",
    "<b>2) P0-B US Layer2 272 완주</b>",
    f"· <b>{b_['verdict']['l2_status']} · tested {b_['verdict']['l2_tested']} · 후보 {b_['verdict']['l2_candidate_trials']}행</b>"
    f" · 새 run_key {b_['verdict']['l2_run_key']} · 예산 {b_['verdict']['budget_used']:.0f}초 1회",
    f"· 운영 US 지문 0건(정규 2회차 둘 다 ingest_partial, 적재가 엔진시간 99%) — 예산 배분 문제로 병기",
    "",
    "<b>3) P0-C 9항목</b>",
    f"· C 점수 누출 <b>수정</b>(미방문 {c['c_score']['unvisited_symbol_rounds']:,}건이 미래 봉으로 점수화) → 위반 0",
    f"· spark 실측: 봉별 거래량·OHLC 없음(42차 'close만'은 부정확) · Hot 사용봉 미래사용 0",
    f"· A vs C: <b>A {c['A_vs_C']['rows'][0]['A']['verdict'] and sum(1 for x in c['A_vs_C']['rows'] if x['A']['verdict']=='pre')}/44"
    f" · C {sum(1 for x in c['A_vs_C']['rows'] if x['C']['verdict']=='pre')}/44</b> · C만 사전포착 {len(c['A_vs_C']['c_only'])}건(ID·시각 표)",
    f"· watch 23/44(52.3%) 분리 · 거짓경보 정밀도 chart 20.6% vs watch 9.3%",
    f"· 경제성(실제 원장 33건): 슬리피지 중앙 −0.10%·평균 +0.72%·p90 +3.29%, 왕복비용 0.20%",
    "",
    "<b>4) P0-D 결합안 D(A+Spark) — 동일 220요청</b>",
    f"· D85(Hot85)는 chart 142&lt;핵심145 → <b>연구60 위반(최대 7,200초)</b>",
    f"· D70: 연구60 정상, 결합 사전포착 <b>23/44</b>, 순환 455분·최장 미방문 8.25h·15.9GB",
    f"· <b>D70b(spark 격회): 결합 23/44, 순환 140분, 최장 미방문 2.3h, 12.9GB, 검증지연 p90 85분</b>",
    f"· A: 12/44·5,700초·9.95GB · C: 19/44·9,600초",
    f"· 위상 민감도 A 12~13 → 44건 표본의 ±2~4건은 잡음(42차 A=16은 창 30분 차이)",
    "",
    "<b>5) P1-A 메모리 실측</b>",
    f"· 호스트 {m['verdict']['current_used_gb']}GB 사용/{m['host']['total_gb']}GB(swap 0) · cgroup 파일 없음(한도 확인 불가)",
    f"· 연구 단독 <b>{m['verdict']['research_peak_mb']:.0f}MB</b> · 동시 실행 <b>{m['verdict']['concurrent_peak_gb']}GB"
    f"(가용 {m['verdict']['min_available_mb']:.0f}MB)</b> → OOM 위험 낮음",
    f"· 수집기는 별도 PID 네임스페이스라 RSS 직접 조회 불가 — 호스트 델타 상한으로만",
    "",
    "<b>6) P1-B/C 4단계 분리·시간순 편입</b>",
    f"· 강제중단→재개: 2청크(800행) 중단 → {s['stage1']['resume']['inserted']:,}행 이어 적재 · 중복 0 · 재실행 0행",
    f"· 라벨 검열 {s['stage2']['censored']:,}행(35%) · 컷오프 초과 사용 0 · 272셀 × DEV/VAL/OOS 분리",
    f"· DEV lift 5.8× → OOS 1.7× (net 전부 음수) · 3블록 정책·이행안 문서화",
    "",
    "<b>변경 없음</b>: US 예산 38초 · Hot 70 · 캡 250 · 풀 1,500 · 회차 24초 · 엔진 코드",
    "보고서 research/reports/gpt_43rd_infra_report_20261121.md",
    "백데이터 research/evaluation_summaries/gpt_43rd_infra_20261121.json",
])

tg = T.Telegram()
ok = tg.send(msg)
print(json.dumps(dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
                      at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")), ensure_ascii=False))
Path("<WORKSPACE>/research/.p43").mkdir(parents=True, exist_ok=True)
Path("<WORKSPACE>/research/.p43/telegram_43rd.json").write_text(
    json.dumps(dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
                    at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"), text=msg),
               ensure_ascii=False, indent=1), encoding="utf-8")
sys.exit(0 if ok else 3)
