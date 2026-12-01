---
title: "📉 스캔 커버리지 감시"
kind: scheduled-action
schedule:
  - repeat: weekly
    weekday: ["mon", "tue", "wed", "thu", "fri"]
    at: "16:20"
flexible: true
---

한국장 마감(15:45) 뒤, 세 시장(업비트·한국·미국)의 **스캔 커버리지**를 세어 스캔이 덜 끝난 채로
'후보 0건'이 보고되는 일을 막는다. 91차(2026-11-27)에 KR 회차 예산이 36→20초로 줄어
3,210종목 중 1,758종목(54.8%)이 그날 한 번도 방문되지 않았는데(91차 트랙B 2.2) 보고서에는
'후보 0건'만 남았던 사고가 계기다. 예산은 42초로 복구됐고, 이 액션은 그 복구가 유지되는지
매 거래일 실측한다.

## 매 회차 하는 일

1. 감지 결과를 대기열·원장에 등록한다(예약 check 는 읽기 전용이라 여기서 기록한다):
   `cd /workspace && python3 research/scan_coverage.py --cut 15:45`
   - 기록: `research/evaluation_summaries/scan_coverage_latest.json`(3시장 공통),
     `kr_scan_recovery_latest.json`(KR 복구 판정), `scan_coverage_history.jsonl`(일별 1줄),
     `scan_coverage_alerts.json`, `research/.p78_work/research_queue.json`(중복 제거 후 등록),
     `research/knowledge.db`의 `scan_anomalies` 표(멱등).
2. 판정을 확인한다: `kr_scan_recovery_latest.json`의 `verdict`
   (`recovered` ≥90% · `recovering` 60~90% · `unresolved` <60% · `pending_preopen` 판정 보류).

## 무엇을 알릴지

- `verdict`가 `unresolved`(①봉 보유 < 60%)이거나 `scan_drop`·`carryover_repeat`가 새로 등록되면
  **한 번 알린다**: KR 대상·완료·미처리 수, 원인(순환 미방문/요청 실패/무거래), 최근 회차 순환 처리량,
  대기열에 등록한 id.
- `recovered`/`recovering`이고 새 이상이 없으면 `[silent]`. 정상인 날에 사용자를 깨우지 않는다.
- 실거래·자동주문·발송 잠금(`live_enabled=false`)은 이 액션에서 절대 바꾸지 않는다.

## 경계

- 예약 check(`check.sh`)는 `--no-write`로 계산만 한다. state/ 밖에 쓰지 않는다.
- 운영 DB(`upbit_1m.db`·`kr_1m.db`·`us_1m.db`)는 `mode=ro`+`query_only=ON` 으로만 연다.
- 이 액션의 새 이상 서명은 `state/alert_state.json`에 남아 같은 이상을 3일 간격으로만 다시 연다.

## 다른 작성자·소비자 (97차 0031 C, 2026-11-28 추가)

- `research/evaluation_summaries/scan_coverage_latest.json`(정본)은 **전체 실행만** 쓴다 — 이 액션의 실행,
  또는 04시 보고·검수 앞단계의 `python3 research/scan_coverage.py`. 예약 check 샌드박스는 `research/` 쓰기가
  막혀 있다.
- 5분 게시 경로(`📊-업비트-전진검증-채점` check.sh ⓪-2)는 `scan_coverage.py --light --out`으로
  **자기 state/ 사본**(`state/scan_coverage_latest.json`, TTL 900초)을 갱신하고, 공개물
  (`data/status.json`·`monitor/latest.json`)의 `markets.*.scan_coverage`·`totals.analyzed_symbols`는
  사본과 정본 중 `as_of` 가 새로운 것을 읽어 싣는다. 시장별 `judged=false`(휴장·개장 전)면 완료 0을
  스캔 실패로 읽지 않는다.
- 그래서 이 액션의 실행이 오래 열리지 않아도 공개물의 분석 종목 수는 15분마다 갱신된다.
