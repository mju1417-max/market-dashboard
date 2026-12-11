#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_surge_alert.py — 3단계 텔레그램 즉시 알림 + 3단 시각 기록 + 04시 집계 (지시 #21914).

정욱님 확정 규격(2026-11-28 16:41 KST, #21914) — **3단계**
  1. `[급등 전조]`  검증을 통과한 **사전** 신호. 매수 검토 조건 충족 여부와 **관계없이** 감지 회차에 즉시 발송.
                    표시: 판단 근거 · 예상 시간 범위 · 유효시간.
  2. `[급등 진행 중]` 기존 급등 기준(+5%) 충족 **그리고 그 움직임이 지금도 이어지는 것이 관측**될 때 즉시 발송.
                    표시: 종목명·코드 · 상승률 · 측정 구간 · 관측가 · 관측 시각 + **추격 금지·분할익절
                    참고 1줄**(P107 실측: 급등 직후 매수는 다음 60분 평균이 마이너스 — 매수 신호 아님).
  3. `[매수 검토]`   현재 가격·체결 가능성·거래비용·하락 위험까지 검토해 **기존 추천 기준(3중 잠금+11조건)** 을
                    통과한 경우에만 표시. **미검증 Shadow 신호와 뒤늦게 확인한 급등(사후 감지)은 보내지 않고**
                    원장과 04시 보고에만 집계한다.
  4. 같은 사건의 같은 단계는 중복 발송 금지. 단 `[급등 전조]` 이후 **실제 급등이 시작되면 상태 변경을 1회** 알린다.
     모든 건에 **최초 수신(`recv_ts`) · 판단(`decision_ts`) · 텔레그램 서버 접수(`server_ts`)** 를 기록하고,
     04시 보고는 **단계별 발송 건수와 지연·누락 원인**을 요약한다.

'검증을 통과한'의 정의(단일 출처)
  등급은 `rec_ledger.classify_tier` 만 만든다(이 파일은 새 기준을 만들지 않는다).
    · `매수 검토 가능` (전진 표본 ≥100 + 비용차감 순수익 95% CI 하한 > 0)  → **검증 통과** → `[급등 전조]` 대상
    · `전진검증 중` (n 20~99 또는 CI가 0 포함) = 판정 전 = **미검증** → 발송 없이 원장·04시 집계만
    · `실험 후보`(n<20)·`매수 부적합` = 미검증/부적합 → 발송 없이 원장·04시 집계만
  후보 단위 11조건(가격·체결가능·비용·하락위험·신선도·유효시간…)까지 통과하면 `[매수 검토]` 로 승격한다.
  ※ 현재 3시장 모두 `매수 검토 가능` 등급이 없어 `[급등 전조]`·`[매수 검토]` 는 0건이고, 그 사유가
    04시 보고에 숫자로 남는다. 등급이 올라가면 설정 변경 없이 같은 회차부터 나간다.

보완 입력 — 1분봉 DB 직접 스캔(`bar_scan`, 2.1.0 / #22346)
  수집기 기록(`surge_patterns.json`)에만 기대면 감지가 **한 곳에서 끊긴다**. 2026-11-28 실측:
  16:15 이후 그 파일에 새 기록이 없었지만 `upbit_1m.db` 에는 16:34 `KRW-SC +8.4%`, 16:54
  `KRW-XEC +10.9%`, 18:43 `KRW-MLK +13.3%` 의 5분 +5% 급등이 실제로 있었다(수집기 감지기의
  10원 미만 제외·24h 거래대금 30억 미만 제외 필터에 걸림). 그래서 `ongoing_pass` 는 이제
  ① 수집기 기록과 ② **1분봉 DB(`mode=ro`) 최근 마감 봉 5분 창 +5% 직접 스캔** 을 합쳐 판단한다.
  · 급등 기준(+5%/5분)은 수집기와 같은 값을 쓴다(`markets.*.min_jump_pct`, `bar_scan.window_sec`).
  · 같은 종목·같은 상승 사건(±10분)은 1건만 처리한다(수집기 기록 우선).
  · `bar_receipts` 최초 수신 시각으로 대응 가능 시간(`actionable_sec`)을 판정한다 — 늦게 도착한
    봉은 `POST_FACTO` 로 원장·04시에만 기록하고 발송하지 않는다.
  · 발송 조건(진행 관측)·중복·한도 규약은 수집기 기록 경로와 **완전히 같다**(새 기준을 만들지 않는다).

미검증 참고 발송(2.3.0, 사용자 명시 승인 #22632·#22640)
  기존에는 `매수 검토 가능`(검증 통과) 등급만 `[급등 전조]` 로 나갔다. 이제 설정
  `precursor.allow_unverified: true` 이면 `전진검증 중`·`실험 후보`(미검증) 신호도
  **`[급등 전조 · 미검증 참고]`** 헤더로 나간다 — 본문에 예상 상승폭(과거 청산 MFE 중앙값)·
  상승 예측 확률(전진 승률 n·95% 하한)·현재 검증 성적(비용차감 평균·CI·과거 최악 낙폭)을
  **원장·전략 메타에 실제로 있는 값만** 적는다(없으면 '미측정', 지어내지 않는다).
  · `precursor.unverified_enabled_at` **이전에 판단된 신호는 소급 발송하지 않는다**(SHADOW_ONLY 유지).
  · `매수 부적합`(게이트 실패·CI 상한<0·전략 기각)은 미검증이 아니라 **부적합**이므로 보내지 않는다.
  · `[매수 검토]` 잠금(3중)은 그대로고, 중복 방지(같은 종목 1시간)만 남는다 — **일일·회차 상한은
    2.5.1 에서 해제**(아래 「발송 상한 해제·HTML 안전」). 검증·미검증 발송이 같은 쿨다운을 공유한다.
  · 발송 시점의 기준가·예상 상승폭·확률·검증 성적을 `surge_event.detail_json.alert` 에 고정하고,
    `delivery_attempt`(송신 시도)·`message_link`(메시지↔rec_id)로 원장에 잇는다. 이후 추적은
    같은 rec_id 의 `judgment_record`·`shadow_handoff`(목표 도달·1분봉 고저 경로)·`outcome`(비용차감
    손익)·`surge_path`(5·15·30분) 를 그대로 쓰며, `--monitor`·04시 집계가 연결 상태를 보여준다.

A232 표시 등급 — `연구 후보 · 실매수 잠금` + 실패 게이트 1줄(2.8.0, 2026-12-08 정욱님 승인 #39788 Q1)
  문제: 원장 등급 `매수 검토 가능` 은 게이트 11조건 중 **2조건**(전진 n≥100·비용차감 95% CI 하한>0)만
  통과한 **연구 후보**인데 본문에 그대로 찍혀 실매수 신호로 읽혔다. 12-08 하루 그 등급 발송 21건 전부가
  게이트 4~7조건 실패(`version_approved`·`market_enabled`·`baseline_improvement`·`drawdown_ok` 등) 상태였다.
  수정: 판정(`rec_ledger.classify_tier`)·게이트(`rec_market_link.send_gate`)·3중 잠금(`live_enabled=false`)·
  원장 스키마는 그대로 두고, **본문에 찍는 이름**과 **실패 게이트 1줄**만 바꾼다.
    3줄  … · 연구 후보 · 실매수 잠금
    4줄  미통과 조건 4개(11조건 중): 버전승인·시장개방·기준선개선·낙폭
  원장 `alert.tier` 는 원래 등급 그대로(하위 호환), 본문에 찍은 이름은 `alert.tier_display` 에 함께 고정한다.
  `gate` 가 없는 경로(미리보기)에서는 실패 게이트 줄을 만들지 않는다(모름 ≠ 실패 0).

A245 표시 의미 분리 — 일반 상승/급등 (2.9.0, 2026-12-08 정욱님 승인 "진행시켜")
  문제: 본문의 `예상 상승폭` 은 **과거 청산 MFE 중앙값**, `상승 예측 확률` 은 **과거 조건부 승률**,
  `도달 약 N분` 은 **과거 고점 도달 시간 중앙값**인데, 문구가 셋 다 **미래 예측·도달확률**로 읽혔다.
  실제 producer/field(`research/rec_cond_forecast.py` `_bucket_stats`·`conditional_forecast`)를 확인했다 —
  셋 다 판단 시점 이전에 **청산이 끝난** 전진 원장 표본의 통계이고, 사전 고정 목표·지평의 확률이 아니다.
  수정(표시만): ① 표제는 `상승 연구 후보` — 사전 고정 목표/지평의 **보정된 미래 도달확률**이
  `targetCalibrated===true && prospectiveVerified===true` + 보정 artifact 정체성 + 승인된 연구 증거 +
  확률 선택 적격 + 표기 지평까지 확인될 때만 목표별(폭등/강한 급등/급등/강한 상승) 이름을 쓴다.
  없으면 `목표 도달확률·시간 미검증`. 과거 MFE 중앙값이 5% 이상이어도 급등 전조·미래 확률을 주지 않는다.
  ② `과거 최대상승폭 중앙값`·`과거 조건부 승률`·`전략 비용후 평균손익` 을 **각자의 n과 함께** 분리 표기.
  ③ 진행 중 알림은 `관측(예측 아님) · 추가 상승·반등·급락위험 확률 미검증` 으로 관측임을 명시한다.
  바꾸지 않은 것: 판정·게이트 11조건·발송량·쿨다운·한도·원장 스키마·3중 실매수 잠금.

종목별·조건별 예측치(2.5.0, 2026-11-29)
  문제: 2.4.0 까지는 예상 상승폭·상승 예측 확률이 **전략 전체 평균**이라 서로 다른 종목
  (`KRW-O` 60분거래대금 29.9억 vs `KRW-WIF` 0.37억)도 숫자가 같았다(+0.97% / 43.0%).
  이제 `rec_cond_forecast.conditional_forecast` 가 같은 전략의 **과거 전진 청산 원장**(체결·청산 완료,
  `no_fill` 제외, 판단 시점 이전 청산만)에서 현재 신호의 조건과 같은 표본을 계층적으로 찾아
  (3조건 → 2조건 → 1조건 → 전략 전체, 최소 n>=20) 그 버킷의 MFE 중앙값·승률(+Wilson 95% 하한)을
  본문에 적고, 매칭 조건(`유동성 고·눌림 얕음·당일 중간 n=31`)과 종목 자체 이력(n>=3)을 함께 보여준다.
  · 전략 전체 성적은 `현재 검증 성적: … 전략 전체 n=589 …` 로 분리해 과대해석을 막는다.
  · 발송 스냅숏 `alert.exp_rise_pct`/`pred_prob` 는 **본문에 적은 값**(조건 버킷)을 고정하고
    `exp_rise_scope`(cond_bucket·strategy_fallback)·`exp_rise_strategy_pct`·`cond`(버킷 상세·구간 경계)를 함께 남긴다.
  · 원장에 없는 값은 여전히 '미측정'이다 — 도달 시간(`eta_min`)은 원장에 그 필드가 있을 때만 표시한다.

발송 상한 해제·HTML 안전(2.5.1, 2026-11-29)
  · 정욱님 지시(`"더늘려야지 상한이어디있어 돈버는데"`): `precursor.max_per_day`·`max_per_round` 를
    **0(무제한)** 으로 두고, 코드는 **0 이하 = 한도 없음**(`_cap`)으로 읽는다. 검증 발송과 미검증
    참고 발송이 같은 규칙을 쓴다. 남는 것은 **중복 발송 방지뿐** — 같은 종목 1시간 쿨다운, 같은 사건
    같은 단계 중복 금지, `매수 부적합` 제외. `[매수 검토]` 3중 잠금도 그대로다.
  · 2.5.2(2026-11-29 정욱님 `"풀어"`): `[급등 진행 중]`(`ongoing`)의 회차·일일 상한(직전 회차 3건,
    일일 UP 30 / KR 30 / US 40)도 **0(무제한)** 으로 풀었다 — 진행 관측 게이트도 같은 `_cap` 규약을
    쓰므로 무제한이면 한도 비교 없이 관측·발송한다(`_under_cap`). 중복 방지(같은 종목·같은 상승
    사건 30분)·900초 대응가능 판정(`POST_FACTO` 는 미발송)은 그대로다. 한도·조회예산으로 못 보낸
    건은 `RATE_LIMITED` 와 사유(`회차 한도`·`일일 한도`·`회당 현재가 조회 예산 소진`)로 원장에 남긴다.
  · 발송 본문에 넣는 동적 문자열은 `esc()`(`html.escape(quote=False)`)로 이스케이프하고, 발송 직전
    `tg_html_safe()` 가 태그가 아닌 꺾쇠를 엔티티로 바꾸는 최종 안전망을 둔다 — 2026-11-29
    09:11~09:41 `HTTP 400 can't parse entities: Unsupported start tag ""` 9건(`표본 부족(n=2 < 3)`
    의 `<`) 같은 발송 실패를 다시 내지 않는다.

관측 시각 판정(2.5.3, 2026-12-03 DOT01)
  문제: `continuing` 은 `decision_ts - obs_ts <= 600` 만 봤다. 그래서 급등 관측(detected_ts)보다
  **앞선 체결 시각**의 현재가도(STRR -195s·CMCM -281s·IQMXW -60s)가 '신선'으로 통과해 본문에
  "현재 … 확인"으로 찍혔다 — 지금도 이어진다는 근거가 아닌데도 그렇게 보였다.
  이제 `obs_time_status` 가 ①역순 ②미래(5초 시계 오차) ③형식오류(None·비숫자·NaN·inf) ④노후를
  구분하고, 급등 관측 이후 시각이 확인된 관측만 `[급등 진행 중]`·`전조→진행 확인`을 쓴다(아니면
  `[급등 관측 · 지속 미확인]`). 봉 라벨(`naver_minute`·`1m_bar`)은 시작 시각이라 90초 역순까지 허용한다.
  미발송 사유는 `_continuation_block` 이 역순/미래/형식오류/노후를 '되돌림'으로 뭉개지 않고 적는다.
  추격 금지 1줄은 `caution_for_market` — P107 OOS 실측(+3%/+5%/+8% → -2.73/-2.81/-3.71%)은 **업비트
  전용**이라 UP +3% 이상일 때만 그 수치를 쓰고, KR·US·UP<3% 는 '근거 미제시'로 적는다.
  판정은 전부 fail-closed 다 — 깨진 값에도 예외를 내지 않고 '지속 확인 불가'로 닫는다.

경계
  · 실거래·자동주문·모의 포지션 변경 0. 수집기 급등 기록·1분봉 DB·원장은 **읽기 전용**.
  · 쓰기는 `state/`(REC_WORK_DIR) 안의 `rec_live.db`(surge_event·surge_alert_cursor)와 발송 원장뿐이다.
  · 발송 스위치는 `rec_surge_alert.json`. 끄면 `DISABLED` 로만 기록한다.

사용
  python3 research/rec_surge_alert.py --pass        # 진행 중 급등 1회 스캔·발송(회차 경로와 동일)
  python3 research/rec_surge_alert.py --summary     # 04시 보고용 단계별 집계(최근 24시간)
  python3 research/rec_surge_alert.py --recent 20   # 최근 사건 표
  python3 research/rec_surge_alert.py --selftest    # 모의 발송 회귀(네트워크 0)
  python3 research/rec_surge_alert.py --bar-scan-report --from 2026-11-28T16:15 --to 2026-11-28T19:15
                                                    # 1분봉 직접 스캔 재생(원장·발송 0, 읽기 전용)
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import math
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
sys.path.insert(0, str(ROOT / "research"))
KST = timezone(timedelta(hours=9))

try:
    import symbol_names as SN
except Exception:                                    # 이름 모듈이 없어도 발송은 계속된다
    SN = None

VERSION = "rec_surge_alert/2.11.0"                    # 2.0.0 = 3단계 규격(#21914) · 2.1.0 = 1분봉 DB 직접 감지(#22346)
#                                                      # 2.8.0 = A232 전조 표시 등급 '연구 후보 · 실매수 잠금' + 실패 게이트 1줄(2026-12-08)
#                                                      # 2.9.0 = A245 일반 상승/급등 표시 분리(과거 통계 ↔ 미래 도달확률) (2026-12-08)
#                                                      # 2.10.0 = 관측 알림 발송 뮤트 `ongoing.mute_send` (2026-12-10, #44378)
#   2.2.0(#22455) = 사건 ID별 **5단 시각**(기준 충족→봉 최초 수신→탐지→현재가 재확인→텔레그램 접수) 명시 기록
#                   · 미발송 4분류 집계 · 발송(관측) 시점 가격 이후 5·15·30분 가격 경로(`surge_path`) ·
#                   · 회차별 봉 스캔 연결 상태(`surge_scan_round`) · 락 경합 재시도(safe_ro 경유 읽기)
#   2.3.0(#22632·#22640) = **미검증 참고 전조 발송** — `전진검증 중`·`실험 후보` 신호를
#                   `[급등 전조 · 미검증 참고]` 로 발송(적용 시각 이후 신규만) · 본문에 예상 상승폭·
#                   상승 예측 확률·현재 검증 성적 · 발송 시점 스냅숏(`detail_json.alert`) ·
#                   `delivery_attempt`·`message_link` 연결 · 발송 건 이후 채점 연결(`--monitor`) ·
#                   미검증 건도 5·15·30분 경로(`surge_path`) 추적
#   2.4.0(P107)     = `[급등 진행 중]` 본문에 **추격 금지·분할익절 참고 1줄** — P107 마이크로 횡단면
#                   역추출 실측(+3%/+5%/+8% 급등 직후 매수 → 다음 60분 평균 -2.73/-2.81/-3.71%, OOS)을
#                   급등 크기별로 골라 적는다. `[급등 전조]`·`[매수 검토]` 본문은 바꾸지 않는다.
#   2.5.0(2026-11-29) = **종목별·조건별 예측치** — 전략 전체 평균 대신 `rec_cond_forecast` 의
#                   계층 버킷(3조건→2조건→1조건→전략 전체, n>=20) 값으로 예상 상승폭·상승 예측 확률·
#                   도달 시간을 적고 매칭 조건·종목 자체 이력을 병기. 스냅숏에 `cond`·`exp_rise_scope` 고정.
#   2.5.1(2026-11-29) = 두 가지 — ① **일일·회차 발송 상한 해제**(정욱님 "더늘려야지 상한이어디있어
#                   돈버는데"): `precursor.max_per_day`/`max_per_round` **0 이하 = 무제한**(중복 방지
#                   쿨다운·`매수 부적합` 제외는 그대로) ② **텔레그램 HTML 400 수정** — 본문에 넣는 동적
#                   문자열(종목명·등급·조건명·근거 등)을 `html.escape(quote=False)` 로 이스케이프하고,
#                   `_send` 에 태그가 아닌 꺾쇠를 엔티티로 바꾸는 최종 안전망(`tg_html_safe`)을 둔다
#                   (2026-11-29 09:11~09:41 `can't parse entities: Unsupported start tag ""` 9건 재발 방지).
#   2.5.2(2026-11-29) = **`[급등 진행 중]` 회차·일일 상한도 해제**(사용자 승인 "풀어", 직전 회차 3건·
#                   일일 UP 30/KR 30/US 40): `ongoing.max_per_round`/`max_per_day` **0 이하 = 무제한**이고,
#                   진행 관측 게이트도 한도 비교 전에 None 을 허용한다(`_under_cap`). 중복 방지(같은 사건
#                   30분)·900초 대응가능 판정(POST_FACTO 미발송)·`매수 부적합` 제외·`[매수 검토]` 3중 잠금은 그대로.
#                   한도 판정을 관측 앞으로 옮겨, 한도·조회예산 때문인 미발송을 `CONTINUATION_UNVERIFIED`
#                   가 아닌 `RATE_LIMITED`(사유 병기)로 남긴다. 남는 실질 천장은 회당 현재가 조회 예산
#                   `max_quote_per_round`(기본 4 — 관측 성공이 발송 조건이라 회차당 4건).
#   2.5.3(2026-12-03 DOT01-B+) = **관측 시각 판정** — `[급등 진행 중]`의 "현재 …확인"이 급등 관측보다
#                   **앞선 체결 시각**(STRR -195s·CMCM -281s·IQMXW -60s)의 가격을 '지금도 이어진다'로
#                   오인하던 것을 닫는다: 역순(봉 라벨 90초 허용)·미래(5초)·형식오류·노후를 구분해
#                   발송 표제를 `[급등 관측 · 지속 미확인]`으로 내리고, 미발송 사유에 그대로 적는다.
#                   추격 금지 1줄은 시장별(`caution_for_market`) — P107 OOS 수치는 업비트 전용임을 지킨다.
#   2.7.0(2026-12-06 A139 — 정욱님 **직접 승인** 운영 반영)
#                   (a) 텔레그램 **4줄 압축**(설정 `format: compact_v1`) — 관측·전조 모두 4줄. 기준가·관측가·현재가를
#                   라벨로 구분하고 미래 예측 미검증 / 연구 관측·전조 알림 구분을 유지한다. P107 추격 금지 문구는
#                   본문에서 빼고 `detail_json.text_full`(관측)·`detail_json.alert.text_full`(전조)에 전체 본문을 보존한다.
#                   (b) **수집 완료 즉시 판정(callback)** — 수집기 check.sh 가 1분봉 수집 직후 자기 state/ DB 로 한 회차
#                   돌리고(`--callback`), 정규 회차는 그 SENT 행을 읽기 전용으로 멱등 이관해 다시 보내지 않는다.
#                   두 경로는 수집기 state/ 의 flock 하나로 판정·발송 구간을 직렬화한다(중복 0).
#   2.6.0(2026-12-03 ALERT-SEMANTICS·UTILITY-V1, 정욱님 승인 #30656 — **운영 반영**)
#                   (a) 추격 금지 1줄의 **시간창 정합**: P107 실측은 15분(+3/+5%)·30분(+8%) 창이다.
#                   이 알림은 5분 창이므로, 5분 알림에는 P107 수치를 붙이지 않고
#                   `사후관측`(창이 일치할 때만)·`미검증`(KR·US)·`판단보류`(5분·창 미상)로 구분한다.
#                   (b) `surge_context` 24h 맥락: 원천(전회차 스냅숏·수집 응답)과 가용 시각을 라벨링하고,
#                   결측·비정상은 0으로 대체하지 않고 생략한다(0.00% 는 실제 값일 때만 적는다).
#                   (c) B+ 추가 방어: `parse_ts`·`int()`·`_obs_epoch` 의 OverflowError, 가격 비정상 사유 분리,
#                   merge 가 SENT 행의 기준가·급등률을 덮어쓰지 않도록 동결(GAP-I1), 같은 event_key 재삽입이
#                   SENT 행을 지우지 않도록 상태 보존(GAP-I2).
#                   (d) 사후관측/미래예측 분리: 본문 마지막 줄과 `detail_json.observation` 에 관측임을 명시하고
#                   예측 필드를 만들지 않는다(`alert_utility.py` v1.0.0 계약). 반복 급등은 `surge_repeat` 에
#                   별개 event 로 보존한다(같은 event_key 안에서 n_hits 로 뭉개지 않는다).
#                   (e) 같은 스냅숏 **차단 모드가 기본**이다 — `ongoing.block_same_snapshot=true` 면
#                   관측가가 비교 기준가와 같고 관측 시각이 급등 관측 시각 이하(봉 라벨은 +60초)일 때
#                   새 시세가 아니므로 발송하지 않고 CONTINUATION_UNVERIFIED(same_snapshot)로 원장에만 남긴다.
#                   false 로 두면 종전처럼 `[급등 관측 · 지속 미확인]` 라벨만 붙여 발송한다(라벨 동작 보존).
#                   재생: 발송 351건 2.5.3 319 → 2.6.0 312(차단 7=전부 same_snapshot) · P107 인용 0.

WORK = Path(os.environ.get("REC_WORK_DIR") or (ROOT / "research" / ".p85_track_e"))
CFG_PATH = Path(os.environ.get("REC_SURGE_ALERT_PATH")
                or (ROOT / "research" / ".p84_track_b" / "rec_surge_alert.json"))
DELIVERY_LEDGER = WORK / "surge_alert_delivery.jsonl"

STAGE_LABEL = {"precursor": "[급등 전조]", "ongoing": "[급등 진행 중]", "buy_review": "[매수 검토]"}
MARKET_LABEL = {"UP": "업비트", "KR": "한국주식", "US": "미국주식"}
MARKETS = ("UP", "KR", "US")

# 3시장 수집기가 쓰는 급등 기록(읽기 전용) — rec_lifecycle.SURGE_FILES 와 같은 경로.
SURGE_FILES = {
    "UP": ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "surge_patterns.json",
    "KR": ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "surge_patterns.json",
    "US": ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "surge_patterns.json",
}
BARS_DB = {
    "UP": ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}

DEFAULTS = {
    "version": VERSION,
    "enabled": True,
    "send_mode": "live",
    "markets": {m: {"enabled": True, "min_jump_pct": 5.0} for m in MARKETS},
    # ── [급등 전조] 검증 통과 사전 신호
    "precursor": {
        "enabled": True,
        "min_tier": ["매수 검토 가능"],       # rec_ledger.classify_tier 의 등급 이름 그대로(검증 통과)
        "allow_unverified": False,            # 미검증 참고 발송은 설정 파일에서 **명시적으로** 켠다
        "unverified_tiers": ["전진검증 중", "실험 후보"],   # `매수 부적합`은 부적합이므로 제외
        "unverified_enabled_at": 0,          # 이 시각(epoch) 이후 **판단된** 신호만 발송(소급 금지)
        "cooldown_sec": 3600,                 # 같은 종목 1시간 내 재발송 금지(검증·미검증 공유)
        "max_per_round": 0,                   # 0 이하 = 무제한(2.5.1 일일·회차 상한 해제)
        "max_per_day": {"UP": 0, "KR": 0, "US": 0},   # 0 이하 = 무제한(2.5.1)
    },
    # ── [급등 진행 중] 기존 급등 기준 + 현재 진행 관측
    "ongoing": {
        "enabled": True,
        "mute_send": False,                 # true = 텔레그램 발송만 끔다(수집·원장·가격경로·전진채점은 그대로, MUTED 기록)
        "merge_sec": 1800,                    # 같은 종목 30분 이내 = 같은 상승 사건
        "scan_interval_sec": {"UP": 300, "KR": 300, "US": 300},
        "actionable_sec": {"UP": 900, "KR": 900, "US": 900},
        "send_post_facto": False,             # 사후 감지는 태그만(추격 유도 방지)
        "max_per_round": 0,                   # 0 이하 = 무제한(2.5.2 진행 중 상한 해제)
        "max_per_day": {"UP": 0, "KR": 0, "US": 0},   # 0 이하 = 무제한(2.5.2)
        "continuation_max_age_sec": 600,      # 관측이 이보다 오래되면 '진행 중'으로 보지 않는다
        "continuation_floor_ratio": 0.99,     # 관측가 대비 이만큼까지만 되돌림 허용
        "continuation_min_gain_ratio": 0.5,   # 급등폭의 절반 이상 유지
        "block_same_snapshot": True,          # 2.6.0 — 정욱님 승인(#30656): 같은 가격·같은(이전) 스냅숏은 발송하지 않는다(차단 모드). false면 '라벨만'
    },
    # ── 1분봉 DB 직접 스캔(수집기 기록이 멈춰도 감지가 끊기지 않게 하는 보완 입력)
    "bar_scan": {
        "enabled": True,
        "window_sec": 300,                    # 급등 측정 창(수집기와 같은 5분)
        "window_tol_sec": 90,                 # 기준 봉이 정확히 5분 전에 없을 때 허용 오차
        "replica_max_age_sec": 420,           # 수집기가 게시한 복제본을 쓸 수 있는 최대 나이(7분, 더 오래되면 원본)
        "lock_retry": 1,                      # 락 경합(database is locked) 시 스캔 재시도 횟수
        "bars_per_market": 16,                # 호환용(범위 질의로 대체됨) — 더 이상 종목별 조회에 쓰지 않는다
        "max_age_sec": 21600,                 # 이보다 오래된 봉은 스캔하지 않는다(늦게 온 봉은 POST_FACTO 로 기록)
        "max_sec": 3.0,                       # 스캔 자체 시간 상한(회차 10초 예산 보호)
        "range_query": True,                  # R67(2026-12-10): UP 도 종목별 PK 질의 대신 시간 범위 질의 1회(ix_candles_1m_ts). false 면 종전 동작.
        "min_price": 0.0,                     # 0 = 가격 하한 없음(수집기의 10원 하한을 되풀이하지 않는다)
        "min_turnover_krw": 0,                # 0 = 거래대금 하한 없음(본문에 표시만)
        "first_lookback_sec": 21600,          # 봉 커서가 없을 때(첫 회차) 되돌아보는 창 — 사후 감지로만 기록
        "idle_grace_sec": 1800,               # 사건이 없는 회차에도 이만큼은 되짚어 본다(늦게 오는 봉 흡수)
        "max_lookback_sec": 604800,           # 아무리 비어도 이보다 과거는 다시 세지 않는다
        "merge_tol_sec": 600,                 # 수집기 기록과 같은 사건으로 볼 시간 폭(±10분)
    },
    # ── 발송(관측) 시점 가격 이후 5·15·30분 가격 경로(#22455)
    "path_track": {
        "enabled": True,
        "horizons_sec": [300, 900, 1800],     # 5분·15분·30분
        "lookback_sec": 259200,               # 3일 안의 사건만 따라간다
        "max_events_per_round": 12,
        "max_sec": 1.5,                       # 경로 추적 자체 시간 상한(회차 예산 보호)
        "bar_close_grace_sec": 60,            # 지평 봉이 마감된 뒤에만 기록
    },
    "max_quote_per_round": 4,                 # 현재가 조회(네트워크) 회당 상한
    "lookback_sec": 3600,                     # 커서가 없을 때(첫 회차) 되돌아보는 창
    "format": "full",                        # A139 4줄 본문은 운영 설정에서 compact_v1 로 켠다(미설정=종전 본문)
    "callback": {                            # A139 ④ 수집 완료 즉시 판정 — 기본 꺼짐(운영 설정에서 켠다)
        "enabled": False,
        "markets": ["UP"],
        "budget_sec": 6.0,
        "max_quote_per_round": 3,
        "lock_timeout_sec": 2.0,
        "seed_lookback_sec": 600,
        "note": "수집기 check.sh 가 1분봉 수집을 마친 직후 자기 state/ DB 로 한 회차 돌린다.",
    },
    "note": "기존 급등 기준(+5%)을 새로 만들지 않는다. 수집기 기록을 읽어 3단계 알림만 담당한다.",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS surge_event(
  event_key TEXT PRIMARY KEY,
  market TEXT NOT NULL,
  symbol TEXT NOT NULL,
  symbol_name TEXT,
  stage TEXT NOT NULL,             -- precursor | ongoing | buy_review
  origin TEXT NOT NULL,            -- recommendation | surge_pattern
  ref_id TEXT,                     -- 추천 ID(사전 신호·매수 검토)
  first_ts INTEGER,                -- 상승 시작 근사(진행 중) / 판단 시각(사전 신호)
  detected_ts INTEGER,             -- 수집기가 급등을 기록한 시각 / 추천 판단 시각
  recv_ts INTEGER,                 -- 최초 데이터 수신 시각
  decision_ts INTEGER,             -- 판단 시각
  server_ts INTEGER,               -- 텔레그램 서버 접수 시각
  rise_window_sec INTEGER,
  rise_window_basis TEXT,
  jump_pct REAL,
  prev_px REAL,
  observed_px REAL,
  obs_now_px REAL,                 -- 진행 관측(현재가) 값
  obs_now_ts INTEGER,              -- 진행 관측 시각
  obs_basis TEXT,                  -- live_ticker | naver_minute | yahoo_chart | 1m_bar
  n_hits INTEGER DEFAULT 1,
  post_facto INTEGER DEFAULT 0,
  post_facto_reason TEXT,
  lag_detect_sec INTEGER,          -- decision_ts - detected_ts
  lag_total_sec INTEGER,           -- (server_ts|decision_ts) - first_ts
  send_state TEXT NOT NULL,        -- SENT|POST_FACTO|CONTINUATION_UNVERIFIED|DUPLICATE|RATE_LIMITED|
                                   -- SEND_FAILED|DISABLED|SHADOW_ONLY|GATE_BLOCKED|SUPERSEDED
  send_block TEXT,
  message_id TEXT,
  transition_of TEXT,              -- 전조 → 진행 중 상태 변경이면 전조 event_key
  state_notified INTEGER DEFAULT 0,-- 상태 변경 1회 알림 여부
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  detail_json TEXT
);
CREATE INDEX IF NOT EXISTS ix_surge_event_mk ON surge_event(market, detected_ts);
CREATE INDEX IF NOT EXISTS ix_surge_event_st ON surge_event(stage, send_state, detected_ts);
CREATE INDEX IF NOT EXISTS ix_surge_event_sym ON surge_event(market, symbol, stage, detected_ts);
CREATE TABLE IF NOT EXISTS surge_alert_cursor(
  market TEXT PRIMARY KEY, last_ts INTEGER NOT NULL, updated_at TEXT, note TEXT);
CREATE TABLE IF NOT EXISTS surge_bar_cursor(
  market TEXT PRIMARY KEY, last_bar_ts INTEGER NOT NULL, updated_at TEXT, note TEXT);
-- 발송(관측) 시점 가격 이후 가격 경로 — 사건·지평마다 1행을 **추가만** 한다(덮어쓰지 않음).
CREATE TABLE IF NOT EXISTS surge_path(
  event_key TEXT NOT NULL,
  horizon_sec INTEGER NOT NULL,      -- 300 | 900 | 1800
  base_ts INTEGER,                   -- 기준 시각(발송 관측 시각 / 봉 확정 시각)
  base_px REAL,                      -- 기준 가격(발송 시점 관측가 / 봉 종가)
  base_kind TEXT,                    -- sent_price | observe | bar_close
  sent_state TEXT,                   -- 기록 당시 사건 상태(SENT/POST_FACTO/…)
  at_ts INTEGER,                     -- 지평 도달 봉 시각
  px REAL,                           -- 그 시점 가격
  ret_pct REAL,                      -- 기준가 대비 수익률(%)
  max_px REAL,                       -- 지평 안 최고가(고가)
  mfe_pct REAL,                      -- 기준가 대비 최대 상승 여지(%)
  mfe_ts INTEGER,
  method TEXT,                       -- 1m_high | 1m_close | 1m_high_close | 1m_high_close_rescore
  created_at TEXT NOT NULL,
  PRIMARY KEY(event_key, horizon_sec)
);
CREATE INDEX IF NOT EXISTS ix_surge_path_h ON surge_path(horizon_sec, base_ts);
-- 반복 급등 별개 보존(2.6.0) — 같은 상승 사건 안에서 다시 탐지된 관측을 **추가만** 한다.
--   `surge_event` 의 한 행(n_hits)으로 뭉개지 않고, 탐지 시각·급등률·가격을 각각 남긴다.
CREATE TABLE IF NOT EXISTS surge_repeat(
  event_key TEXT NOT NULL,
  repeat_seq INTEGER NOT NULL,      -- 같은 event_key 안의 반복 번호(1부터)
  detected_ts INTEGER NOT NULL,
  decision_ts INTEGER,
  jump_pct REAL,
  prev_px REAL,
  cur_px REAL,
  window_sec INTEGER,
  source TEXT,
  note TEXT,
  created_at TEXT NOT NULL,
  PRIMARY KEY(event_key, repeat_seq)
);
CREATE INDEX IF NOT EXISTS ix_surge_repeat_dt ON surge_repeat(detected_ts);
-- 송신 시도(추가 전용) — rec_id 로 추천·채점 원장과 잇는다. 정의는 rec_ledger 와 같다.
CREATE TABLE IF NOT EXISTS delivery_attempt(
  attempt_id  INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id      TEXT NOT NULL,
  attempted_at TEXT NOT NULL,
  channel     TEXT NOT NULL,
  ok          INTEGER NOT NULL,
  message_id  TEXT,
  http_status INTEGER,
  error       TEXT
);
-- 텔레그램 **한 메시지**가 나른 추천의 연결(1:N). 정의는 rec_ledger 와 같다.
CREATE TABLE IF NOT EXISTS message_link(
  link_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id     TEXT NOT NULL,
  message_id TEXT,
  chat_tail  TEXT,
  seq        INTEGER NOT NULL,
  kind       TEXT NOT NULL,
  trade_id   TEXT,
  track      TEXT,
  symbol     TEXT,
  sent_at    TEXT NOT NULL,
  text_sha256 TEXT,
  ok         INTEGER NOT NULL,
  UNIQUE(rec_id, message_id, seq, kind)
);
-- 회차별 1분봉 스캔 연결 상태 — 04시 보고가 'KR/US 는 연결만 확인' 임을 근거로 읽는다.
CREATE TABLE IF NOT EXISTS surge_scan_round(
  round_ts INTEGER NOT NULL,
  market TEXT NOT NULL,
  ok INTEGER NOT NULL,
  skipped TEXT,
  read_mode TEXT,
  symbols INTEGER DEFAULT 0,
  bars INTEGER DEFAULT 0,
  n_raw INTEGER DEFAULT 0,
  elapsed_ms INTEGER DEFAULT 0,
  error TEXT,
  created_at TEXT NOT NULL,
  PRIMARY KEY(round_ts, market)
);
CREATE INDEX IF NOT EXISTS ix_surge_scan_mk ON surge_scan_round(market, round_ts);
-- 회차별 판정 건수 — 중뵹은 원장에 새 행을 만들지 않으므로(n_hits 로 합침) 회차 표에 따로 센다.
CREATE TABLE IF NOT EXISTS surge_round_stat(
  round_ts INTEGER NOT NULL,
  market TEXT NOT NULL,
  n_raw INTEGER DEFAULT 0,
  n_new INTEGER DEFAULT 0,
  n_sent INTEGER DEFAULT 0,
  n_post_facto INTEGER DEFAULT 0,
  n_continuation_unverified INTEGER DEFAULT 0,
  n_duplicate INTEGER DEFAULT 0,
  n_other INTEGER DEFAULT 0,
  created_at TEXT NOT NULL,
  PRIMARY KEY(round_ts, market)
);
CREATE INDEX IF NOT EXISTS ix_surge_round_mk ON surge_round_stat(market, round_ts);
"""

REASON_LABEL = {
    "SENT": "발송",
    "POST_FACTO": "사후 감지(대응 시간 경과)",
    "CONTINUATION_UNVERIFIED": "진행 관측 실패(움직임 지속 미확인)",
    "DUPLICATE": "중복 억제(같은 사건·같은 단계)",
    "RATE_LIMITED": "회차·일일 한도",
    "SEND_FAILED": "발송 실패",
    "DISABLED": "발송 설정 꺼짐",
    "SHADOW_ONLY": "미검증 Shadow(원장만)",
    "GATE_BLOCKED": "매수 검토 게이트 차단(전조로 대체)",
    "SUPERSEDED": "상위 단계로 대체(전조→매수 검토)",
}


# ─────────────────────────────────────────────────────────────── 공통 유틸
def now_epoch():
    return int(time.time())


def iso(ep):
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S")


EPOCH_MAX = 253402214400          # 9999-12-31 — datetime 이 다룰 수 있는 상한(넘으면 OverflowError)


def hhmmss(ep):
    """epoch → HH:MM:SS. 깨진 값(없음·비숫자·범위 밖)은 '-' (예외 없음)."""
    v = _safe_epoch(ep)
    if v is None:
        return "-"
    try:
        return datetime.fromtimestamp(v, KST).strftime("%H:%M:%S")
    except (ValueError, OverflowError, OSError):
        return "-"


def _safe_epoch(value):
    """None·bool·비숫자·NaN·inf·범위 밖 → None. 유한한 epoch 초만 int 로 돌려준다."""
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v) or not (0 <= v < EPOCH_MAX):
        return None
    return int(v)


def _safe_int(value):
    """None·bool·비숫자·NaN·inf·비현실적 거대값 → None (GAP-E1). `int(inf)` OverflowError 방지."""
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v) or abs(v) > 1e15:
        return None
    return int(v)


def parse_ts(value):
    """'2026-11-28T16:05:40.333791+09:00' / epoch / 'YYYY-MM-DDTHH:MM:SS' → epoch.

    2.6.0: Infinity·거대 정수·범위 밖 epoch 는 None (GAP-E1′ — `int(inf)` OverflowError 로 회차가
    통째로 죽던 경로). 문자열 숫자도 같은 상한을 쓴다.
    """
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return _safe_epoch(value)
    s = str(value).strip()
    if s.isdigit():
        return _safe_epoch(s)
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    try:
        return _safe_epoch(dt.timestamp())
    except (ValueError, OverflowError, OSError):
        return None


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def fmt_px(value):
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return "-"
    if not math.isfinite(v):
        return "-"
    if v >= 1000:
        return "{:,.0f}".format(v)
    if v >= 1:
        return "{:,.2f}".format(v)
    return "{:.6g}".format(v)


def fmt_jump(value):
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return "-"
    if not math.isfinite(v):
        return "-"                      # GAP-M1: 비유한 급등률을 '+inf%' 로 적어 보내지 않는다
    return "%+.2f%%" % v


def ensure_schema(con):
    con.executescript(SCHEMA)
    con.commit()


def _merge(dst, src):
    for k, v in (src or {}).items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            dst[k].update(v)
        else:
            dst[k] = v
    return dst


def load_config(path=None):
    """설정 파일 + 기본값(중첩 병합). 파일이 깨져도 기본값으로 동작한다."""
    cfg = json.loads(json.dumps(DEFAULTS))           # 깊은 복사
    doc = load_json(path or CFG_PATH, None)
    if isinstance(doc, dict):
        _merge(cfg, doc)
    for m in MARKETS:
        cfg["markets"].setdefault(m, {"enabled": True, "min_jump_pct": 5.0})
        for blk, key, dflt in (("ongoing", "scan_interval_sec", 300),
                               ("ongoing", "actionable_sec", 900)):
            cfg[blk].setdefault(key, {})
            cfg[blk][key][m] = int(cfg[blk][key].get(m) or dflt)
        for blk in ("ongoing", "precursor"):
            cfg[blk].setdefault("max_per_day", {})
            # 2.5.1: 0 이하 = 무제한이므로 `or 30` 으로 0 을 지우지 않는다(설정 파일의 0 을 그대로 보존).
            raw = cfg[blk]["max_per_day"].get(m)
            if raw is None or raw == "":
                cfg[blk]["max_per_day"][m] = 30
            else:
                try:
                    cfg[blk]["max_per_day"][m] = int(raw)
                except (TypeError, ValueError):
                    cfg[blk]["max_per_day"][m] = 30
    return cfg


def _cap(value, default):
    """발송 한도 해석 — 미설정·해석 불가 = 기본값, **0 이하 = 무제한(None)**.

    2.5.1(정욱님 "상한이어디있어 돈버는데"): 일일·회차 상한은 설정에서 0 으로 두면 걸리지 않는다.
    중복 발송 방지(같은 종목 쿨다운)·`매수 부적합` 제외 규칙은 이 함수와 무관하게 그대로다.
    """
    if value is None or value == "":
        return int(default)
    try:
        n = int(value)
    except (TypeError, ValueError):
        return int(default)
    return None if n <= 0 else n


def _under_cap(n, cap):
    """회차·일일 한도 검사 — cap 이 None(무제한)이면 항상 통과한다.

    2.5.2: `[급등 진행 중]` 게이트도 `_cap` 규약(0 이하 = 무제한 → None)을 쓰므로, None 과
    숫자를 그대로 비교(`n < None`)하지 않도록 이 함수를 거친다.
    """
    return cap is None or n < cap


def _name(market, symbol, hint=None):
    """종목명 — 수집기가 준 이름 우선, 없으면 로컬 캐시. **네트워크는 쓰지 않는다**(회차 예산 보호)."""
    if hint:
        return str(hint).strip() or None
    if SN is None or not symbol:
        return None
    try:
        cached = (SN._cache_load() or {}).get("names") or {}
        nm = cached.get("%s|%s" % (market, symbol))
        if nm:
            return str(nm).strip() or None
        if market == "KR":
            nm = SN._kr_name(symbol)          # 운영 1분봉 DB fetch_log(로컬 파일)
            return str(nm).strip() if nm else None
    except Exception:
        return None
    return None


def _label(market, symbol, name):
    """'종목명 (코드)' — 이름을 모르면 코드만."""
    symbol = str(symbol or "").strip()
    nm = (name or "").strip()
    if nm and nm != symbol:
        return "%s (%s)" % (nm, symbol)
    return symbol or "-"


# ─────────────────────────────────────────────────────────────── 발송자
_SENDER = {"init": False, "tg": None, "note": None}


def reset_sender():
    _SENDER.update(init=False, tg=None, note=None)


def make_sender(cfg):
    """(sender, mode_note). 네트워크 설정이 없으면 (None, 사유)."""
    if os.environ.get("REC_SURGE_ALERT_NO_SEND") == "1":
        return None, "no_send(env)"
    mode = str(cfg.get("send_mode") or "live").lower()
    if mode == "off":
        return None, "off(설정)"
    try:
        import telegram_reporter as TR
    except Exception as exc:                       # noqa: BLE001
        return None, "import_error:%s" % type(exc).__name__
    try:
        tg = TR.Telegram(ledger_path=DELIVERY_LEDGER)
    except Exception as exc:                       # noqa: BLE001
        return None, "init_error:%s" % type(exc).__name__
    if not getattr(tg, "ready", False):
        return None, "telegram_config_missing:%s" % (getattr(tg, "reason", "") or "")
    return tg, ("mock(TG_MOCK_DIR)" if os.environ.get("TG_MOCK_DIR") else "live")


def get_sender(cfg=None):
    # 시험 격리 스위치 — 회귀·종단 시험이 실제 텔레그램을 건드리지 않게 매 호출마다 확인한다.
    #   (이미 만들어진 발송자가 있어도 이 값이 있으면 돌려주지 않는다)
    if os.environ.get("REC_SURGE_ALERT_NO_SEND") == "1":
        return None, "no_send(env)"
    if not _SENDER["init"]:
        cfg = cfg or load_config()
        tg, note = make_sender(cfg) if cfg.get("enabled") else (None, "disabled")
        _SENDER.update(init=True, tg=tg, note=note)
    return _SENDER["tg"], _SENDER["note"]


def _send(sender, text, refs):
    """(ok, message_id, server_ts, error). 어떤 실패도 예외를 올리지 않는다."""
    # 2.5.1 안전망 — 태그가 아닌 꺾쇠가 남으면 텔레그램이 HTTP 400 으로 발송을 거부한다.
    text = tg_html_safe(text)
    try:
        ok = bool(sender.send(text, refs=refs))
    except Exception as exc:                       # noqa: BLE001
        return False, None, None, "send_error:%s" % type(exc).__name__
    last = getattr(sender, "last", {}) or {}
    if ok:
        return True, last.get("message_id"), (parse_ts(last.get("sent_at")) or now_epoch()), None
    return False, None, None, (last.get("error") or "send_failed")


# ─────────────────────────────────────────────────────────────── 현재가 관측
def _http_json(url, timeout=3.0):
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "PickleSurgeAlert/2.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read(400_000).decode("utf-8", "replace"))


def observe_now(market, symbols, timeout=3.0):
    """현재가 관측 {symbol: (price, ts, basis)} — 실패한 종목은 빠진다(예외 없음).

    `[급등 진행 중]` 의 '지금도 이어지는 것이 관측됨' 근거를 만드는 유일한 함수.
    """
    symbols = [s for s in dict.fromkeys(symbols) if s]
    if not symbols:
        return {}
    out = {}
    try:
        if market == "UP":
            url = ("https://api.upbit.com/v1/ticker?markets="
                   + urllib.parse.quote(",".join(symbols)))
            for t in (_http_json(url, timeout) or []):
                m = t.get("market")
                px = t.get("trade_price")
                if m and isinstance(px, (int, float)) and px > 0:
                    ts = t.get("trade_timestamp")
                    out[m] = (float(px), int(ts // 1000) if ts else now_epoch(), "live_ticker")
        elif market == "KR":
            for sym in symbols[:3]:
                code = str(sym).split(".")[0]
                url = ("https://api.stock.naver.com/chart/domestic/item/%s/minute?timeframe=minute"
                       % urllib.parse.quote(code))
                data = _http_json(url, timeout)
                if not isinstance(data, list) or not data:
                    continue
                last = data[-1] or {}
                px = last.get("currentPrice")
                ldt = last.get("localDateTime")
                if not isinstance(px, (int, float)) or px <= 0:
                    continue
                ts = now_epoch()
                if ldt:
                    try:
                        ts = int(datetime.strptime(str(ldt), "%Y%m%d%H%M%S")
                                 .replace(tzinfo=KST).timestamp())
                    except ValueError:
                        pass
                out[sym] = (float(px), ts, "naver_minute")
        elif market == "US":
            for sym in symbols[:3]:
                url = ("https://query1.finance.yahoo.com/v8/finance/chart/%s"
                       "?range=1d&interval=1m&includePrePost=true" % urllib.parse.quote(str(sym)))
                doc = _http_json(url, timeout)
                res = ((doc or {}).get("chart") or {}).get("result") or []
                if not res:
                    continue
                meta = res[0].get("meta") or {}
                px = meta.get("regularMarketPrice")
                ts = meta.get("regularMarketTime")
                if isinstance(px, (int, float)) and px > 0:
                    out[sym] = (float(px), int(ts) if ts else now_epoch(), "yahoo_chart")
    except Exception:                              # noqa: BLE001 — 조회 실패는 '관측 실패'로 처리
        pass
    return out


def observe_from_bars(market, symbol, max_age_sec=600):
    """1분봉 DB 최신 봉(수집기가 실제로 받은 마지막 값) — 네트워크 없이 쓰는 대체 근거."""
    path = BARS_DB.get(market)
    if not path or not path.exists():
        return None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
    except sqlite3.Error:
        return None
    # A248(2026-12-08): kr_1m.db 를 WAL 로 바꾸면서, 사이드카(-shm)를 못 만드는 읽기전용 샌드박스에서는
    #   `mode=ro` 첫 질의가 'attempt to write a readonly database' 로 실패할 수 있다. 그때는
    #   safe_ro 를 거쳐(사본/immutable) 같은 값을 읽는다. 실패했을 때만 드는 경로다.
    try:
        key = "market" if market == "UP" else "symbol"
        cands = [str(symbol)]
        if market == "KR" and "." not in str(symbol):
            cands += [str(symbol) + ".KS", str(symbol) + ".KQ", str(symbol) + ".K"]
        sql = ("SELECT ts_utc, close FROM candles_1m WHERE %s=?"
               " ORDER BY ts_utc DESC LIMIT 1" % key)
        for sym in cands:
            try:
                row = con.execute(sql, (sym,)).fetchone()
            except sqlite3.Error:
                break
            if not row:
                continue
            raw = row[0]
            ts = parse_ts(raw) if isinstance(raw, str) else int(raw)
            if not ts or now_epoch() - ts > max_age_sec:
                return None
            return (float(row[1]), ts, "1m_bar")
    finally:
        con.close()
    # mode=ro 가 WAL 사이드카 때문에 막힌 경우의 폴백(값이 같다).
    try:
        import safe_ro
        con2, _info = safe_ro.open_ro(path, timeout=5)
    except Exception:
        return None
    try:
        con2.execute("PRAGMA query_only=ON")
        key = "market" if market == "UP" else "symbol"
        cands = [str(symbol)]
        if market == "KR" and "." not in str(symbol):
            cands += [str(symbol) + ".KS", str(symbol) + ".KQ", str(symbol) + ".K"]
        sql = ("SELECT ts_utc, close FROM candles_1m WHERE %s=?"
               " ORDER BY ts_utc DESC LIMIT 1" % key)
        for sym in cands:
            row = con2.execute(sql, (sym,)).fetchone()
            if not row:
                continue
            raw = row[0]
            ts = parse_ts(raw) if isinstance(raw, str) else int(raw)
            if not ts or now_epoch() - ts > max_age_sec:
                return None
            return (float(row[1]), ts, "1m_bar_safe_ro")
    except sqlite3.Error:
        return None
    finally:
        con2.close()
    return None


# ────────────────────────────────────────── 1분봉 DB 직접 스캔(보완 입력, 2.1.0 / #22346)
def _ts_param(market, ep):
    """DB 조건값 — UP 은 ts_utc 가 UTC 문자열, KR/US 는 epoch 정수."""
    if market == "UP":
        return datetime.fromtimestamp(int(ep), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return int(ep)


def _bar_ts_to_ep(market, raw):
    """candles_1m.ts_utc → epoch. 형식이 다르면 None(예외 없음)."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return int(raw)
    try:
        return int(datetime.strptime(str(raw)[:19], "%Y-%m-%dT%H:%M:%S")
                   .replace(tzinfo=timezone.utc).timestamp())
    except ValueError:
        return None


_BARS_READ = {}                                 # market → 마지막 읽기 방식(ro/replica_ro/…)


def _bars_conn(market):
    """1분봉 DB 읽기 전용 연결 — (con, 오류문자열). 수집기 DB 는 절대 쓰지 않는다.

    2.2.0: `safe_ro.open_ro` 를 거친다 — 수집기 복제본(신선할 때) → mode=ro 재시도 → 실패 사유 기록.
    예약 샌드박스에서 WAL 재시작·체크포인트와 겹칠 때 `database is locked` 로 그 회차 탐지가
    통째로 비는 일을 막는다. 쓰기 가능 경로·수집기 상태는 건드리지 않는다.
    """
    path = BARS_DB.get(market)
    if not path or not Path(path).exists():
        _BARS_READ[market] = {"mode": "missing"}
        return None, "bars_db_missing"
    try:
        import safe_ro
        con, info = safe_ro.open_ro(
            path, label="surge_%s" % market, timeout=2.0, retries=2, snap_dir=None,
            prefer_replica=_bars_prefer_replica(), replica_max_age=_bars_replica_max_age())
        _BARS_READ[market] = {"mode": info.get("mode"),
                              "replica_reject": info.get("replica_reject"),
                              "last_error": info.get("last_error")}
        try:
            con.execute("PRAGMA query_only=ON")
            con.execute("PRAGMA busy_timeout=1500")
        except sqlite3.Error:
            pass
        return con, None
    except sqlite3.OperationalError as exc:
        _BARS_READ[market] = {"mode": "failed", "last_error": str(exc)[:200]}
        return None, "bars_db_error:OperationalError"
    except Exception as exc:                       # noqa: BLE001 — 어떤 실패든 스캔만 쉬고 회차는 계속
        _BARS_READ[market] = {"mode": "failed", "last_error": str(exc)[:200]}
        return None, "bars_db_error:%s" % type(exc).__name__


def _bars_prefer_replica():
    """수집기 게시 복제본을 먼저 읽을지 — 기본 **아니다**.

    복제본은 5분 주기로 게시되므로 그만큼 늦다. '제때 알림'이 목적인 급등 감지에서 늦은 복제본을
    읽으면 최신 봉이 없어 사건이 POST_FACTO 로 밀린다 — 그래서 기본은 원본 직접 읽기(재시도 포함)다.
    """
    try:
        cfg = load_config()
        return bool((cfg.get("bar_scan") or {}).get("use_replica", False))
    except Exception:                              # noqa: BLE001
        return False


def _bars_replica_max_age():
    try:
        cfg = load_config()
        return float((cfg.get("bar_scan") or {}).get("replica_max_age_sec") or 420)
    except Exception:                              # noqa: BLE001
        return 420.0


def _bar_cursor_get(con, market):
    try:
        row = con.execute("SELECT last_bar_ts FROM surge_bar_cursor WHERE market=?",
                          (market,)).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row else None


def _bar_cursor_set(con, market, ts, note=""):
    try:
        con.execute("INSERT OR REPLACE INTO surge_bar_cursor(market,last_bar_ts,updated_at,note)"
                    " VALUES(?,?,?,?)", (market, int(ts), iso(now_epoch()), note))
        con.commit()
    except sqlite3.Error:
        pass


def _market_freshness(con):
    """시장 전체 최신 봉 시각(epoch)과 그 증거 출처 — fetch_log ∪ bar_receipts.

    fetch_log 는 수집기 *장부*라 마지막 flush 가 유실되면 낡는다(A195 10:30:30 동결 실측).
    bar_receipts.received_at/bar_ts 는 봉을 실제로 받은 기록이므로, 경로가 다른 두 테이블 중
    더 새로운 쪽을 채택하고 어느 쪽을 썼는지 info 에 남긴다. 미래 시각으로 보정하지 않는다.
    """
    newest, src, ev = None, None, {}
    lk = None
    for q in ("SELECT MAX(latest_kst) FROM fetch_log", "SELECT MAX(last_fetched_at) FROM fetch_log"):
        try:
            lk = con.execute(q).fetchone()[0]
            if lk:
                break
        except sqlite3.Error:
            lk = None
    if lk:
        try:
            ev["fetch_log"] = int(datetime.fromisoformat(str(lk)[:19]).replace(tzinfo=KST).timestamp())
        except ValueError:
            ev["fetch_log"] = None
        if ev["fetch_log"]:
            newest, src = ev["fetch_log"], "fetch_log"
    try:
        # bar_receipts 에는 bar_ts 단독 인덱스가 없다(MAX(bar_ts) 전수 스캔은 이 DB 에서 >3초).
        #   received_at 인덱스로 최근 수신 64건만 읽어 그중 최신 봉 시각을 쓴다(실측 ms 단위).
        rows = con.execute("SELECT bar_ts FROM bar_receipts ORDER BY received_at DESC LIMIT 64").fetchall()
        rb = max((int(r[0]) for r in rows if r[0] is not None), default=None)
    except (sqlite3.Error, ValueError):
        rb = None
    if rb:
        ev["bar_receipts"] = int(rb)
        if newest is None or int(rb) > newest:
            newest, src = int(rb), "bar_receipts"
    ev["selected"] = newest
    ev["source"] = src
    return newest, src, ev


def scan_bars_direct(market, *, since_ep, now, cfg=None, until_ep=None, max_age_sec=None,
                     verbose=False, _retry_left=None):
    """1분봉 DB(읽기 전용)에서 **최근 마감 봉 기준 5분 +5%** 사건을 직접 찾는다.

    수집기 기록(`surge_patterns.json`)이 섰거나 그쪽 필터(10원 미만· 24h 거래대금 30억 미만)에
    걸려도 감지가 끊기지 않도록 하는 보완 입력이다. 급등 기준은 새로 만들지 않고 수집기와 같은
    `markets.*.min_jump_pct`(+5%) · `bar_scan.window_sec`(5분)를 쓴다.

    반환: (entries, info) — entries 항목 모양은 `_entries()` 와 같고 `source='bar_scan'` 이 붙는다.
    """
    cfg = cfg or load_config()
    bcfg = cfg.get("bar_scan") or {}
    window = int(bcfg.get("window_sec") or 300)
    tol = int(bcfg.get("window_tol_sec") or 90)
    hi = int(until_ep or now)
    max_age = int(max_age_sec or bcfg.get("max_age_sec") or 21600)
    max_sec = float(bcfg.get("max_sec") or 3.0)
    min_px = float(bcfg.get("min_price") or 0.0)
    min_to = float(bcfg.get("min_turnover_krw") or 0.0)
    min_jump = float(((cfg.get("markets") or {}).get(market) or {}).get("min_jump_pct") or 5.0)
    t0 = time.monotonic()
    wall0 = int(time.time())
    if _retry_left is None:
        _retry_left = int(bcfg.get("lock_retry") or 0)
    info = dict(error=None, error_detail=None, symbols=0, bars=0, n_raw=0, sparse_skipped=0,
                low_turnover_skipped=0, window_sec=window, since=iso(since_ep), until=iso(hi),
                elapsed_ms=0, scan_started_ts=wall0, read_mode=None)
    con, err = _bars_conn(market)
    info["read_mode"] = (_BARS_READ.get(market) or {}).get("mode")
    if con is None:
        info["error"] = err
        info["error_detail"] = (_BARS_READ.get(market) or {}).get("last_error")
        return [], info
    key = "market" if market == "UP" else "symbol"
    out = []
    deadline = t0 + max_sec
    try:
        # 질의 하나가 길어지면 회차 예산을 먹는다 → 진행 핸들로 **강제 중단**한다(중단=truncated, 다음 회차 재시도).
        try:
            con.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 20000)
        except Exception:                           # noqa: BLE001 — 미지원 버전은 시간 검사만
            pass
        # 시장 전체의 최신 봉이 내 창보다 오래됐으면(휴장·주말) 질의를 열지 않는다.
        #  A195(2026-12-07): 신선도 증거를 fetch_log(수집기 장부) 한 곳에만 두지 않는다.
        #   수집기가 flush 를 잃으면 장부만 낡고 실제 봉·수신기록은 최신인 상태가 된다(실측 10:30 동결).
        #   → fetch_log 의 *봉 시각*과 bar_receipts 의 *실제 수신 봉 시각*(bar_ts) 중 더 새로운 쪽을 쓴다.
        #     둘 다 DB 에 이미 기록된 사실이며, 현재 시각으로 덮어쓰지 않는다(위조 금지).
        newest, fresh_src, fresh_ev = _market_freshness(con)
        info["freshness_evidence"] = fresh_ev
        info["freshness_source"] = fresh_src
        if newest and newest < int(since_ep):
            info["skipped"] = "market_data_stale"
            info["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
            return [], info
        cols = {r[1] for r in con.execute("PRAGMA table_info(candles_1m)")}
        has_turnover = "trade_price" in cols
        low = int(since_ep) - window - tol - 60
        sel = "ts_utc, close" + (", trade_price" if has_turnover else "")
        by = {}
        # ① [R67 2026-12-10] 종전에는 UP 만 `market_visit` 활성 종목별 **PK 질의**를 돌렸다(종목당 5~8ms
        #   → 265~305종목이면 1.7~3.8초). 수집 직후 콜백은 수집기·micro·anchor 와 같은 순간에 겹쳐
        #   그 비용이 더 커졌고, `bar_scan.max_sec`(3.0초)를 넘겨 **콜백 회차의 33%가 truncated** 됐다
        #   (DOTS_M3 지연 분해: 봉 수신→판단 p50 106초·p90 283초, 잘린 회차는 다음 5분 회차까지 대기).
        #   실측: 같은 데이터를 ix_candles_1m_ts 범위 질의 1회로 받으면 50~150ms(≈30배). 2026-12-05
        #   A195 가 만든 ix_candles_1m_ts 덕분에 '전수 스캔' 우려는 더 이상 사실이 아니다.
        #   기본은 범위 질의, 설정 `bar_scan.range_query=false` 로 종전 종목별 경로를 그대로 되돌린다.
        use_range = bool(bcfg.get("range_query", True))
        syms = []
        if key == "market" and not use_range:
            try:
                syms = [r[0] for r in con.execute(
                    "SELECT market FROM market_visit WHERE last_bar_ts>=?", (int(since_ep),))]
            except sqlite3.Error:
                syms = []
        if syms:
            for sym in sorted(syms):
                if time.monotonic() > deadline:
                    info["truncated"] = True
                    break
                rows = con.execute("SELECT %s FROM candles_1m WHERE %s=? AND ts_utc>=?"
                                   " ORDER BY ts_utc" % (sel, key),
                                   (sym, _ts_param(market, low))).fetchall()
                for r in rows:
                    ep = _bar_ts_to_ep(market, r[0])
                    if ep is None or r[1] is None:
                        continue
                    by.setdefault(str(sym), []).append(
                        (ep, float(r[1]), (float(r[2]) if has_turnover and r[2] is not None else None)))
        else:
            # ② 시간 범위 질의 한 번으로 받아 파이썬에서 종목별로 묶는다(UP 포함 — R67).
            #   upper bound 는 hi 로 두고, 아래 후보 판정에서 `ep > hi` 를 한 번 더 거른다(종전과 동일).
            rows = con.execute("SELECT %s, %s FROM candles_1m WHERE ts_utc>=? AND ts_utc<=?"
                               % (key, sel), (_ts_param(market, low),
                                              _ts_param(market, hi))).fetchall()
            for r in rows:
                ep = _bar_ts_to_ep(market, r[1])
                if ep is None or r[2] is None:
                    continue
                by.setdefault(str(r[0]), []).append(
                    (ep, float(r[2]), (float(r[3]) if has_turnover and r[3] is not None else None)))
        info["bars"] = sum(len(v) for v in by.values())
        for sym in sorted(by):
            if time.monotonic() > deadline:
                info["truncated"] = True
                break
            bars = by[sym]
            bars.sort()
            info["symbols"] += 1
            for i, (ep, close, _to) in enumerate(bars):
                if ep <= int(since_ep) or ep > hi or (hi - ep) > max_age:
                    continue
                base = None
                for j in range(i - 1, -1, -1):
                    if ep - bars[j][0] >= window:
                        base = bars[j]
                        break
                if base is None or not base[1] or base[1] <= 0 or close <= 0:
                    continue
                gap = ep - base[0]
                if gap > window + tol:             # 봉 간격이 5분을 넘으면 '5분 급등'으로 세지 않는다
                    info["sparse_skipped"] += 1
                    continue
                if base[1] < min_px:
                    continue
                jump = (close / base[1] - 1.0) * 100.0
                if jump < min_jump:
                    continue
                recv = None
                try:
                    rr = con.execute("SELECT MIN(received_at) FROM bar_receipts"
                                     " WHERE %s=? AND bar_ts=?" % key, (sym, ep)).fetchone()
                    recv = int(rr[0]) if rr and rr[0] else None
                except sqlite3.Error:
                    recv = None
                turnover = None
                if has_turnover:
                    try:
                        tr = con.execute(
                            "SELECT COALESCE(SUM(trade_price),0) FROM candles_1m"
                            " WHERE %s=? AND ts_utc>=?" % key,
                            (sym, _ts_param(market, ep - 86400))).fetchone()
                        turnover = float(tr[0] or 0.0)
                    except sqlite3.Error:
                        turnover = None
                if min_to and turnover is not None and turnover < min_to:
                    info["low_turnover_skipped"] += 1
                    continue
                entry = {key: str(sym)}
                if turnover:
                    entry["cur_vol_억"] = round(turnover / 1e8)
                detected = ep + 60                 # 봉 확정(분 시작 + 60초)
                out.append(dict(symbol=str(sym), name=None, entry=entry, detected_ts=detected,
                                jump_pct=round(jump, 2), prev_px=base[1], cur_px=close,
                                source="bar_scan", recv_ts=recv, bar_ts=ep, gap_sec=window,
                                basis="bar_scan_5m", turnover_krw=turnover))
                info["n_raw"] += 1
                if verbose:
                    print("  [bar] %s %s %+.2f%% %s→%s" % (market, sym, jump, fmt_px(base[1]),
                                                          fmt_px(close)))
    except sqlite3.Error as exc:                    # noqa: BLE001 — 스캔 실패가 회차를 깨지 않는다
        if "interrupt" in str(exc).lower():         # 진행 핸들 중단 = 시간 초과(다음 회차 재시도)
            info["truncated"] = True
        else:
            info["error"] = "bars_scan_error:%s" % type(exc).__name__
            info["error_detail"] = str(exc)[:200]
    finally:
        try:
            con.set_progress_handler(None, 0)
        except Exception:                           # noqa: BLE001
            pass
        con.close()
    # 락·경합으로 끝났으면 한 번 다시 열어 재시도한다(그 회차 감지를 잃지 않게).
    _det = str(info.get("error_detail") or "").lower()
    if (info.get("error") and _retry_left > 0 and not info.get("truncated")
            and ("locked" in _det or "busy" in _det)):
        time.sleep(0.4)
        return scan_bars_direct(market, since_ep=since_ep, now=now, cfg=cfg,
                                until_ep=until_ep, max_age_sec=max_age_sec,
                                verbose=verbose, _retry_left=_retry_left - 1)
    out.sort(key=lambda x: (x["detected_ts"], x["symbol"]))
    wall_done = int(time.time())
    for e in out:
        e["detect_ts"] = wall_done                  # 탐지(스캔 완료) 시각 — 봉 확정 시각과 구분해 기록
    info["scan_done_ts"] = wall_done
    info["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    return out, info


def _round_stat_put(con, market, now, mres):
    """회차 판정 건수 기록 — 미발송 4분류(사후·지속 미확인·중복·기타)의 회차 단위 근거."""
    try:
        n_other = (int(mres.get("n_rate_limited") or 0) + int(mres.get("n_failed") or 0)
                   + int(mres.get("n_disabled") or 0) + int(mres.get("n_muted") or 0))
        con.execute(
            "INSERT OR REPLACE INTO surge_round_stat(round_ts,market,n_raw,n_new,n_sent,"
            " n_post_facto,n_continuation_unverified,n_duplicate,n_other,created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)",
            (int(now), market, int(mres.get("n_raw") or 0), int(mres.get("n_new") or 0),
             int(mres.get("n_sent") or 0), int(mres.get("n_post_facto") or 0),
             int(mres.get("n_continuation_unverified") or 0), int(mres.get("n_duplicate") or 0),
             n_other, iso(now)))
        con.execute("DELETE FROM surge_round_stat WHERE round_ts<?", (int(now) - 7 * 86400,))
        con.commit()
    except sqlite3.Error:
        pass


def _scan_round_put(con, market, now, binfo):
    """회차별 봉 스캔 연결 상태 기록 — 04시 보고가 KR/US '연결만 확인'의 근거로 읽는다."""
    try:
        con.execute(
            "INSERT OR REPLACE INTO surge_scan_round(round_ts,market,ok,skipped,read_mode,"
            " symbols,bars,n_raw,elapsed_ms,error,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (int(now), market, 0 if (binfo.get("error") or binfo.get("truncated")) else 1,
             binfo.get("skipped"), binfo.get("read_mode"), int(binfo.get("symbols") or 0),
             int(binfo.get("bars") or 0), int(binfo.get("n_raw") or 0),
             int(binfo.get("elapsed_ms") or 0),
             (binfo.get("error") or ("truncated" if binfo.get("truncated") else None)),
             iso(now)))
        con.execute("DELETE FROM surge_scan_round WHERE round_ts<?", (int(now) - 7 * 86400,))
        con.commit()
    except sqlite3.Error:
        pass


# ─────────────────────────────── 발송(관측) 시점 가격 이후 경로(2.2.0 / #22455)
def _bar_rows(con, market, symbol, lo_ep, hi_ep):
    """[lo,hi] 1분봉 — (ep, close, high) 목록. 종목이 DB 에 없으면 빈 목록."""
    key = "market" if market == "UP" else "symbol"
    cands = [str(symbol)]
    if market == "KR" and "." not in str(symbol):
        cands += [str(symbol) + ".KS", str(symbol) + ".KQ", str(symbol) + ".K"]
    for sym in cands:
        try:
            rows = con.execute(
                "SELECT ts_utc, close, high FROM candles_1m WHERE %s=? AND ts_utc>=? AND ts_utc<=?"
                " ORDER BY ts_utc" % key,
                (sym, _ts_param(market, lo_ep), _ts_param(market, hi_ep))).fetchall()
        except sqlite3.Error:
            return None
        if rows:
            out = []
            for r in rows:
                ep = _bar_ts_to_ep(market, r[0])
                if ep is None:
                    continue
                out.append((ep, (float(r[1]) if r[1] is not None else None),
                            (float(r[2]) if r[2] is not None else None)))
            return out
    return []


BAR_SEC = 60                                    # 1분봉 길이 — 라벨(시작)과 가격 시점(마감) 구분
PATH_METHOD_CLOSE = "1m_high_close"             # 2.7.0: 만기 시각에 마감한 봉만(at_ts=라벨+60)
PATH_METHOD_RESCORE = "1m_high_close_rescore"   # 절단 행을 1회 재채점해 고친 표시


def peak_since(market, symbol, from_ts, to_ts):
    """(from_ts, to_ts] 1분봉 **고가** 최고 — (px, 가격시각). 없으면 (None, None).

    `[급등 진행 중]` 본문의 `직전 고점 대비` 한 줄용. 읽기 전용이며, 봉 DB 가 없거나 막혀도
    발송을 막지 않는다(예외 없이 None).
    """
    lo, hi = _obs_epoch(from_ts), _obs_epoch(to_ts)
    if lo is None or hi is None or hi <= lo:
        return None, None
    bcon = None
    try:
        bcon, _err = _bars_conn(market)
        if not bcon:
            return None, None
        bars = _bar_rows(bcon, market, symbol, lo, hi) or []
    except Exception:                                  # noqa: BLE001 — 부가 정보라 실패는 무시
        return None, None
    finally:
        if bcon:
            try:
                bcon.close()
            except Exception:                          # noqa: BLE001
                pass
    best = None
    for b in bars:
        if b[0] < lo or b[1] is None:
            continue
        cand = b[2] if b[2] else b[1]
        if cand and (best is None or cand > best[0]):
            best = (float(cand), int(b[0]) + BAR_SEC)
    return best if best else (None, None)


def track_paths(con, *, now=None, cfg=None, limit=None, verbose=False):
    """발송(관측) 시점 가격 이후 **5·15·30분 가격 경로**를 원장에 추가 기록한다.

    기준가 = ① 발송·판정 시 쓴 현재가 관측가(`obs_now_px`, SENT 면 그게 곲 `sent_price`) >
             ② 없으면 봉 확정 종가(`observed_px`). 기준 종류를 `base_kind` 로 남겨 섮지 않는다.
    만기 가격은 **만기 시각에 이미 마감한 1분봉**(라벨+60초 <= 기준+지평)만 쓴다 — 2.7.0(P101-CPOOL):
    종전에는 라벨 <= 만기 인 봉을 써서 만기+60초 가격(look-ahead 239/363)이 섞였고, 늦은 봉으로
    채점한 행이 영구 고정됐다. 이제 ① 마감 봉만 ② 이 코드가 찍은 행이 절단됐으면 grace 안에서
    **1회 재채점** ③ `at_ts` 는 봉 라벨이 아니라 가격 시점(라벨+60) 으로 남긴다. 과거 행은 건드리지 않는다.
    """
    now = int(now or now_epoch())
    cfg = cfg or load_config()
    pcfg = cfg.get("path_track") or {}
    horizons = sorted(int(x) for x in (pcfg.get("horizons_sec") or [300, 900, 1800]) if int(x) > 0)
    out = dict(enabled=bool(pcfg.get("enabled", True)), at=iso(now), horizons=horizons,
               considered=0, events=0, inserted=0, rescored=0, no_bars=0, errors=[])
    if not out["enabled"] or not horizons:
        return out
    limit = int(limit or pcfg.get("max_events_per_round") or 12)
    budget = float(pcfg.get("max_sec") or 1.5)
    grace = int(pcfg.get("bar_close_grace_sec") or 60)
    rescore_grace = int(pcfg.get("rescore_grace_sec") or 600)
    lookback = int(pcfg.get("lookback_sec") or 3 * 86400)
    t0 = time.monotonic()
    try:
        ensure_schema(con)
        rows = con.execute(
            "SELECT e.event_key, e.market, e.symbol, e.send_state, e.observed_px, e.obs_now_px,"
            " e.obs_now_ts, e.detected_ts, e.stage, e.decision_ts FROM surge_event e"
            " WHERE (e.stage='ongoing' OR (e.stage='precursor' AND e.send_state='SENT'))"
            " AND e.detected_ts>=?"
            " AND ((SELECT COUNT(*) FROM surge_path p WHERE p.event_key=e.event_key)<?"
            "      OR EXISTS(SELECT 1 FROM surge_path p2 WHERE p2.event_key=e.event_key"
            "                AND p2.method=? AND p2.base_ts + p2.horizon_sec + ? > ?))"
            " ORDER BY e.detected_ts DESC LIMIT ?",
            (now - lookback, len(horizons), PATH_METHOD_CLOSE, grace + rescore_grace, now,
             limit)).fetchall()
    except sqlite3.Error as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, exc)
        return out
    cons = {}
    try:
        for ekey, market, symbol, state, observed_px, obs_px, obs_ts, det_ts, stage, dec_ts in rows:
            if time.monotonic() - t0 > budget:
                out["truncated"] = True
                break
            if stage == "precursor":
                # 전조 발송은 **판단(발송) 시각의 관측가**가 기준가다(발송 본문과 같은 값).
                base_ts = int(dec_ts or det_ts or 0)
                base_px = float(observed_px) if observed_px else None
                base_kind = "sent_price"
            elif obs_px and obs_ts:
                base_ts, base_px = int(obs_ts), float(obs_px)
                base_kind = "sent_price" if state == "SENT" else "observe"
            elif observed_px and det_ts:
                base_ts, base_px = int(det_ts), float(observed_px)
                base_kind = "bar_close"
            else:
                continue                           # 기준 가격이 없는 사건은 측정 불가(추정 금지)
            if not base_px or float(base_px) <= 0 or not base_ts:
                out["no_base"] = out.get("no_base", 0) + 1
                continue
            due = [h for h in horizons if now >= base_ts + h + grace]
            if not due:
                continue
            have = {int(r[0]): dict(at_ts=r[1], px=r[2], method=r[3]) for r in con.execute(
                "SELECT horizon_sec, at_ts, px, method FROM surge_path WHERE event_key=?",
                (ekey,)).fetchall()}
            # 새 지평 + 이 코드가 남긴 '절단' 행(1m_high_close)의 1회 재채점 후보만.
            #   과거 `1m_high` 행은 소급 수정하지 않는다(운영 DB 과거 행 보존).
            due = [h for h in due if (h not in have)
                   or (str(have[h].get("method") or "") == PATH_METHOD_CLOSE)]
            if not due:
                continue
            if market not in cons:
                cons[market], err = _bars_conn(market)
                if cons[market] is None:
                    out["errors"].append("%s:%s" % (market, err))
                    cons[market] = False
            bcon = cons[market]
            if not bcon:
                continue
            bars = _bar_rows(bcon, market, symbol, base_ts - 60, base_ts + max(due))
            out["considered"] += 1
            if not bars:
                out["no_bars"] += 1
                continue
            out["events"] += 1
            for h in due:
                # 만기 시각에 **이미 마감한** 봉만: 라벨(시작) >= 기준가 시각 AND 라벨+60초 <= 만기.
                anchor = base_ts + h
                upto = [b for b in bars if b[0] >= base_ts and b[0] + BAR_SEC <= anchor and b[1]]
                if not upto:
                    continue                 # 마감 봉 미도착 — 추정하지 않고 다음 회차에
                at = upto[-1]
                at_ts = int(at[0]) + BAR_SEC     # 가격 시점(라벨+60)으로 기록
                px = float(at[1])
                row_old = have.get(h)
                if row_old is not None:
                    # 절단 행을 늦은 봉이 도착하면 grace 안에서 **1회만** 고친다.
                    if str(row_old.get("method") or "") != PATH_METHOD_CLOSE:
                        continue
                    if at_ts <= int(row_old.get("at_ts") or 0):
                        continue
                    if now > anchor + grace + rescore_grace:
                        continue
                ret = (px / base_px - 1.0) * 100.0
                hi_px, hi_ts = None, None
                for b in upto:
                    cand = b[2] if b[2] else b[1]
                    if cand and (hi_px is None or cand > hi_px):
                        hi_px, hi_ts = cand, int(b[0]) + BAR_SEC
                mfe = (hi_px / base_px - 1.0) * 100.0 if hi_px else None
                try:
                    if row_old is not None:
                        con.execute(
                            "UPDATE surge_path SET at_ts=?, px=?, ret_pct=?, max_px=?, mfe_pct=?,"
                            " mfe_ts=?, method=? WHERE event_key=? AND horizon_sec=?",
                            (at_ts, px, round(ret, 3), hi_px,
                             (round(mfe, 3) if mfe is not None else None), hi_ts,
                             PATH_METHOD_RESCORE, ekey, h))
                        out["rescored"] = out.get("rescored", 0) + 1
                    else:
                        con.execute(
                            "INSERT OR IGNORE INTO surge_path(event_key,horizon_sec,base_ts,base_px,"
                            " base_kind,sent_state,at_ts,px,ret_pct,max_px,mfe_pct,mfe_ts,method,created_at)"
                            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (ekey, h, base_ts, base_px, base_kind, state, at_ts, px, round(ret, 3),
                             hi_px, (round(mfe, 3) if mfe is not None else None), hi_ts,
                             PATH_METHOD_CLOSE, iso(now)))
                        out["inserted"] += 1
                except sqlite3.Error as exc:
                    out["errors"].append("insert:%s" % type(exc).__name__)
            if verbose:
                print("  [path] %s %s base=%.6g(%s)" % (market, symbol, base_px, base_kind))
        con.commit()
    finally:
        for c in cons.values():
            if c:
                try:
                    c.close()
                except Exception:                  # noqa: BLE001
                    pass
    out["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    return out


def merge_bar_entries(file_ents, bar_ents, tol_sec=600):
    """수집기 기록 + 1분봉 스캔 = 한 목록. 같은 종목·같은 상승 사건(±tol)은 **수집기 기록만** 남긴다.

    봉끼리의 중복(같은 상승이 이어진 여러 봉)은 여기서 합치지 않는다 — 회차 루프의
    `merge_sec` 중복 처리(상승률 MAX·n_hits 증가)가 그 역할을 한다.
    """
    out = list(file_ents)
    added = 0
    for b in bar_ents:
        dup = False
        for f in file_ents:                     # 수집기 기록과만 비교한다(봉끼리 합치면 최대 상승률을 잃는다)
            if f["symbol"] != b["symbol"]:
                continue
            if abs(int(f["detected_ts"]) - int(b["detected_ts"])) <= int(tol_sec):
                dup = True
                break
        if not dup:
            out.append(b)
            added += 1
    out.sort(key=lambda x: (x["detected_ts"], x["symbol"]))
    return out, added


# ─────────────────────────────────────────────────────────────── 메시지
def _cond_basis(cond):
    """조건 버킷 표기 — `유동성 고·눌림 얕음·당일 중간 n=31` (rec_cond_forecast 결과)."""
    b = (cond or {}).get("bucket") or {}
    label = esc((cond or {}).get("label") or "전략 전체")
    if b.get("n") is None:
        return "%s n=측정불가" % label
    return "%s n=%d" % (label, int(b["n"]))


# ── 텔레그램 HTML 안전(2.5.1) ────────────────────────────────────────────────
#  telegram_reporter.Telegram.send 는 `parse_mode=HTML` 로 보낸다. 본문에 `<` 가 들어가면 텔레그램이
#  태그로 해석하고, 태그가 아니면 **HTTP 400 `can't parse entities: Unsupported start tag ""`** 로
#  발송이 통째로 실패한다(2026-11-29 09:11~09:41 미검증 참고 9건 — `표본 부족(n=2 < 3)` 의 `<`).
#  이 파일의 본문은 굵게·링크 같은 HTML 태그를 **쓰지 않는다**. 그래서
#   ① 동적 문자열(종목명·등급·전략·조건명·근거·맥락 등)은 만들 때 `esc()` 로 이스케이프하고,
#   ② 발송 직전 `tg_html_safe()` 가 남은 꺾쇠를 엔티티로 바꾸는 최종 안전망을 둔다(재발 0).
_TG_TAG_RE = re.compile(
    r"</?(?:b|strong|i|em|u|ins|s|strike|del|code|pre|a|span|tg-spoiler|blockquote)"
    r"(?:\s[^<>]*)?/?>")
_TG_ENTITY_RE = re.compile(r"&(?:lt|gt|amp|quot|#\d{1,6}|#x[0-9a-fA-F]{1,6});")


def esc(value):
    """parse_mode=HTML 본문에 넣는 **동적** 문자열 — `&`·`<`·`>` 를 엔티티로(따옴표는 그대로)."""
    return html.escape("" if value is None else str(value), quote=False)


def tg_html_unsafe(text):
    """본문에 텔레그램이 모르는 꺾쇠(태그가 아닌 `<` 또는 `>`)가 남았는가."""
    core = _TG_TAG_RE.sub("", "" if text is None else str(text))
    return ("<" in core) or (">" in core)


def tg_html_safe(text):
    """발송 직전 최종 안전망 — 태그가 아닌 꺾쇠만 엔티티로 바꾼다(정상 태그·기존 엔티티는 보존).

    정상 경로에서는 `esc()` 덕분에 바뀌는 것이 없다(반환값이 입력과 같다).
    """
    text = "" if text is None else str(text)
    if not tg_html_unsafe(text):
        return text
    out, pos = [], 0
    for m in _TG_TAG_RE.finditer(text):
        out.append(_esc_angles(text[pos:m.start()]))
        out.append(m.group(0))               # 정상 태그는 그대로 둔다
        pos = m.end()
    out.append(_esc_angles(text[pos:]))
    return "".join(out)


def _esc_angles(chunk):
    """한 조각의 `&`(엔티티가 아닌 것)·`<`·`>` 를 엔티티로 바꾼다."""
    protected = _TG_ENTITY_RE.sub(lambda m: m.group(0).replace("&", "\x00", 1), chunk)
    protected = protected.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return protected.replace("\x00", "&")


def build_precursor_message(*, market, symbol, name, version, tier, rationale,
                            horizon_label, valid_until, observed_px, decided_at,
                            eta_range=None, n_forward=None, unverified=False, zone=None,
                            exp_rise_pct=None, exp_rise_n=None, target_pct=None,
                            hit_rate=None, hit_n=None, hit_ci_low=None, mean_pct=None,
                            ci_low=None, ci_high=None, downside_pct=None, model_prob=None,
                            cond=None, gate=None, target=None):
    """`[급등 전조]`(검증 통과) / `[급등 전조 · 미검증 참고]`(미검증) — 사전 신호.

    본문 원칙: **원장·전략 메타에 실제로 있는 값만** 쓴다.
      · 예상 상승폭 = 판단 시점까지 청산된 MFE 중앙값(미래정보 없음, 비용 전) + 전략 TP
      · 상승 예측 확률 = 모형 확률(measured)이 있으면 그것, 없으면 **전진 승률**(비용차감 pnl>0 비율)
      · 현재 검증 성적 = 전진 표본 수·비용차감 평균·95% CI·과거 최악 낙폭
    `cond`(rec_cond_forecast.conditional_forecast 결과)가 오면 예상 상승폭·확률·도달 시간을
    **그 종목의 조건과 같은 과거 청산 버킷** 값으로 바꾸고 어떤 조건으로 매칭했는지 적는다.
    버킷 표본이 모자라면(level 0) 전략 전체 값으로 돌아가되 그 사실을 본문에 적는다.
    값이 없으면 지어내지 않고 '미측정'이라고 적는다.
    """
    cond = cond if isinstance(cond, dict) else None
    disp = precursor_display(cond=cond, exp_rise_pct=exp_rise_pct, exp_rise_n=exp_rise_n,
                             hit_rate=hit_rate, hit_n=hit_n, hit_ci_low=hit_ci_low,
                             mean_pct=mean_pct, n_forward=n_forward, eta_range=eta_range,
                             model_prob=model_prob, target=target)
    cb = (cond or {}).get("bucket") or {}
    head = "[%s] " % disp["title"]
    gt = grade_text(tier) or "-"
    lines = [head + "%s · %s" % (esc(_label(market, symbol, name)),
                                MARKET_LABEL.get(market, market)),
             "전략 %s · %s%s" % (esc(version or "-"), gt,
                                ("" if n_forward is None else " · 전진 %d건" % int(n_forward)))]
    gl = gate_failing_line(gate)                 # A232 — 실패 게이트 투명 표시(gate 없으면 생략)
    if gl:
        lines.append(gl)
    px_bits = []
    if observed_px:
        px_bits.append("기준가 %s (판단 %s)" % (fmt_px(observed_px), hhmmss(decided_at)))
    if zone:
        px_bits.append("검토 범위 %s~%s" % (fmt_px(zone[0]), fmt_px(zone[1])))
    if px_bits:
        lines.append(" · ".join(px_bits))
    # ── A245: 과거 통계 3종 분리 — 최대상승폭 중앙값 / 조건부 승률 / 전략 비용후 평균손익
    #   셋 다 **과거 청산 표본**의 값이다. 미래 도달확률·도달시간으로 읽히지 않게 라벨을 붙인다.
    if disp["rise"] is not None:
        if disp["rise_scope"] == "cond_bucket":
            basis = "조건 버킷 %s n=%s · 비용 전" % (
                _cond_basis(cond), disp["rise_n"] if disp["rise_n"] is not None else "-")
        elif cond is not None and cond.get("fallback"):
            basis = "전략 전체 n=%s · 비용 전 — 조건 버킷 표본 부족" % (
                disp["rise_n"] if disp["rise_n"] is not None else "-")
        else:
            basis = "비용 전" + ((" n=%d" % disp["rise_n"]) if disp["rise_n"] is not None else "")
        rise = "%s %s (%s)" % (L_RISE, fmt_jump(disp["rise"]), basis)
    else:
        rise = "%s 미측정 (과거 청산 표본 없음)" % L_RISE
    if isinstance(target_pct, (int, float)):
        rise += " · 전략 목표(TP) %s" % fmt_jump(target_pct)
    lines.append(rise)
    # ── 과거 조건부 승률(모형 확률이 별도로 있으면 그것도 '모형 추정'으로 따로 적는다)
    if disp["model_prob"] is not None:
        if disp["target_verified"]:
            lines.append("%s %.1f%% (사전 고정 목표 +%.1f%% / %d분)"
                         % (MODEL_PROB_LABEL, disp["model_prob"],
                            disp["target"]["target_pct"], disp["target"]["horizon_min"]))
        else:
            lines.append("모형 추정 확률 %.1f%% (보정·전진검증 미확인 — 미래 도달확률 아님)"
                         % disp["model_prob"])
    if disp["prob"] is not None:
        lines.append("%s %.1f%% (조건 버킷 n=%d%s)"
                     % (L_PROB, disp["prob"], disp["prob_n"] or 0,
                        "" if disp["prob_ci_low"] is None
                        else " · 95%% 하한 %.1f%%" % disp["prob_ci_low"]))
    elif disp["model_prob"] is None:
        lines.append("%s 미측정 (과거 청산 표본 없음)" % L_PROB)
    # ── 종목 자체 이력(같은 종목의 과거 청산 표본) — 조건 버킷과 별도로 병기한다
    if cond is not None:
        hist = cond.get("symbol_hist") or {}
        n_own = int(hist.get("n") or 0)
        if n_own and hist.get("enough"):
            lines.append("종목 자체 이력: n=%d건 · 승률 %.1f%% · 평균 %+.2f%%"
                         % (n_own, float(hist.get("hit") or 0.0) * 100.0,
                            float(hist.get("mean_pct") or 0.0)))
        elif n_own:
            lines.append("종목 자체 이력: 표본 부족(n=%d건, 최소 %d건)"
                         % (n_own, int(cond.get("min_symbol_n") or 3)))
        else:
            lines.append("종목 자체 이력: 없음(이 종목 첫 전진 신호)")
    # ── 전략 비용후 평균손익(전략 전체 표본) — 조건 버킷 승률과 분리해 적는다
    if disp["perf"] is not None:
        ci = ("" if ci_low is None or ci_high is None
              else " · 95%% CI [%+.2f, %+.2f]%%p" % (float(ci_low), float(ci_high)))
        dd = ("" if not isinstance(downside_pct, (int, float))
              else " · 과거 최악 낙폭 %+.1f%%p" % float(downside_pct))
        lines.append("%s %+.2f%%p (전략 전체 n=%s%s%s) · 매수 지시 아님"
                     % (L_PERF, disp["perf"],
                        disp["perf_n"] if disp["perf_n"] is not None else "-", ci, dd))
    else:
        lines.append("%s 미측정 (전략 전진 청산 표본 0건) · 매수 지시 아님" % L_PERF)
    if rationale:
        lines.append("근거: %s" % esc(str(rationale)[:200]))
    # ── 목표 도달확률·시간 — 보정·전진검증된 경우에만 목표/지평을 적고, 아니면 미검증이라고 명시
    if disp["target_verified"]:
        lines.append("목표 +%.1f%% / %d분 이내 · %s %.1f%%"
                     % (disp["target"]["target_pct"], disp["target"]["horizon_min"],
                        MODEL_PROB_LABEL, disp["target"]["target_prob"] * 100.0))
    else:
        tline = TARGET_UNVERIFIED
        if disp["eta_min"] is not None:
            tline += " · %s 약 %d분(n=%s, 과거)" % (L_ETA, int(round(disp["eta_min"])),
                                                disp["eta_n"] if disp["eta_n"] is not None else "-")
        elif disp["eta_range"]:
            tline += " · 과거 %s" % esc(disp["eta_range"])
        lines.append(tline)
    tail = []
    if valid_until:
        tail.append("유효 %s까지" % hhmmss(valid_until))
    if tail:
        lines.append(" · ".join(tail))
    if disp["target_verified"]:
        lines.append("※ %s — %s · 보장 아님 · 매수 지시 아님 · 실주문 없음"
                     % (disp["title"], MODEL_PROB_LABEL))
    else:
        lines.append("※ %s — %s · 급등 선행 아님 · 매수 지시 아님 · 실주문 없음"
                     % (disp["title"], TARGET_UNVERIFIED))
    return "\n".join(lines)


# ── 추격 금지 안내 1줄(P107) ─────────────────────────────────────────────────
#  근거: `research/reports/p107_upbit_micro_cross_section_20261129.md` §추격 금지 — 업비트 마이크로
#  횡단면 역추출, OOS·비용 차감. 급등 직후 매수는 다음 60분 평균이 마이너스이므로, 이 알림을 매수
#  신호로 읽지 않게 측정값을 본문에 그대로 적는다. 아래 수치는 **보고서 표의 실측값**이며 추정이 아니다.
#    (급등 크기 하한 %, 문구, 다음 60분 평균(비용 차감) %, OOS 표본 수)
CHASE_CAUTION = (
    (8.0, "+8% 돌파 후 60분 평균 -3.71%", 39),
    (5.0, "+5% 돌파 후 60분 평균 -2.81%", 45),
    (None, "+3% 상승 후 60분 평균 -2.73%", 145),
)


def chase_caution_line(jump_pct):
    """`[급등 진행 중]` 안내 1줄 — 추격 매수 금지 · 분할익절 참고(P107 OOS 실측).

    급등 크기가 클수록 실측 역행 폭이 크므로, 가장 가까운(작지 않은) 구간의 값을 그대로 쓴다.
    """
    try:
        jump = float(jump_pct or 0.0)
    except (TypeError, ValueError):
        jump = 0.0
    for floor_pct, label, n in CHASE_CAUTION:
        if floor_pct is None or jump >= floor_pct:
            return ("⚠️ 추격 매수 금지 · %s 역행 (P107 업비트 OOS n=%d) · 분할익절 참고"
                    % (label, n))
    return "⚠️ 추격 매수 금지 · 분할익절 참고"              # 위 분기에서 항상 반환된다(방어용)

# ── DOT01 보완: 관측 시각 판정 ────────────────────────────────────────────────
#  왜 필요한가(2026-12-03 실측): `continuing` 은 `decision_ts - obs_ts <= 600` 만 봤다.
#  그래서 **급등 관측(detected_ts)보다 앞선 체결 시각**의 현재가도(예: STRR -195s,
#  CMCM -281s, IQMXW -60s) '신선'으로 통과했고, 본문에는 "현재 … 확인"으로 찍혔다.
#  판정 기준: ①봉 라벨(봉 시작 시각) 소스는 관측 시점보다 최대 90초 앞설 수 있다
#  ②티커·차트(체결 시각) 소스는 관측 시점 이후여야 '지금도 이어진다'는 근거가 된다
#  ③미래 시각은 5초 시계 오차까지만 허용 ④기존 continuation_max_age_sec 는 그대로.
OBS_REVERSED_ALLOW_SEC = {"naver_minute": 90, "1m_bar": 90}
OBS_REVERSED_ALLOW_DEFAULT_SEC = 15
OBS_FUTURE_ALLOW_SEC = 5


def _obs_epoch(value):
    """None·비숫자·NaN·inf·범위 밖 → None (예외 없음). int/float/숫자 문자열만 epoch 로 읽는다.

    2.6.0: `float(10**1000)` 의 OverflowError 와 datetime 범위 밖 값을 닫는다
    (GAP-E2 — `_obs_price` 와 비대칭이던 지점). `alert_utility.epoch` 와 같은 상한을 쓴다.
    """
    return _safe_epoch(value)


def obs_time_status(obs_ts, detected_ts, decision_ts=None, basis=None, max_age_sec=600):
    """관측 시각 판정 — ok / missing / invalid / reversed / future / stale."""
    obs = _obs_epoch(obs_ts)
    det = _obs_epoch(detected_ts)
    if obs is None:
        return "missing" if obs_ts is None else "invalid"
    dec = _obs_epoch(decision_ts)
    age_limit = _obs_epoch(max_age_sec)
    if det is None or dec is None or dec < det or age_limit is None or age_limit < 0:
        return "invalid"
    allow = OBS_REVERSED_ALLOW_SEC.get(str(basis or ""), OBS_REVERSED_ALLOW_DEFAULT_SEC)
    if obs < det - allow:
        return "reversed"
    if obs > dec + OBS_FUTURE_ALLOW_SEC:
        return "future"
    if dec - obs > age_limit:
        return "stale"
    return "ok"


def _continuation_block(obs, obs_state, detected_ts, decision_ts, reason=None, order=None):
    """미발송 사유 — 역순/미래/형식오류를 '되돌림'으로 뭉개지 않고 그대로 적는다.

    2.6.0: 가격 이상(관측가·비교 기준가·직전 기준가)과 같은 스냅숏 재판정을 **시간 오류와 분리**한다
    (GAP-L1 — 가격이 이상한데 '관측 시각 형식 오류'로 적히던 문구). `reason` 은 게이트가 정한다.
    """
    if reason in ("price_obs", "price_ref", "price_prev"):
        raw = order if order is not None else (obs[0] if obs else None)
        return {"price_obs": "관측 가격 비정상(%r) — 지속 확인 불가",
                "price_ref": "비교 기준가(급등 시점 현재가) 비정상(%r) — 지속 판정 불가",
                "price_prev": "직전 기준가 비정상(%r) — 상승폭 재계산 불가"}[reason] % (raw,)
    if reason == "same_snapshot":
        ep = _obs_epoch(obs[1]) if obs else None
        return ("같은 스냅숏 재판정 — 관측 %s 는 급등 관측 %s 이전 시세(새 시세 정보 없음)"
                % (hhmmss(ep), hhmmss(detected_ts)))
    if reason == "below_floor":
        return "관측가 되돌림 — %s < 기준 %s × %.2f" % order if order else "관측가 되돌림"
    if reason == "gain_low":
        if order:
            return "상승폭 유지 실패 — 관측 %s < 직전 %s 기준" % order
        return "상승폭 유지 실패 — 직전 기준가 대비"
    if not obs:
        return "진행 관측 실패 — 현재가 확인 안 됨"
    _px, ts, obasis = obs
    obs_ep = _obs_epoch(ts)
    if obs_state == "reversed":
        return ("관측 시각 역순 — 관측 %s < 급등 관측가 %s (지속 확인 불가, %s)"
                % (hhmmss(obs_ep) if obs_ep else "?", hhmmss(detected_ts), obasis))
    if obs_state == "future":
        return ("관측 시각 미래 — 관측 %s > 판정 %s (지속 확인 불가, %s)"
                % (hhmmss(obs_ep) if obs_ep else "?", hhmmss(decision_ts), obasis))
    if obs_state == "invalid":
        return "관측 시각 형식 오류(%r, %s) — 지속 확인 불가" % (ts, obasis)
    if obs_state == "stale":
        dec = _obs_epoch(decision_ts)
        age = dec - obs_ep if dec is not None and obs_ep is not None else "?"
        return "관측 노후(%s, %s초) — 지속 확인 불가" % (obasis, age)
    return "되돌림/관측 노후(%s)" % obasis


CAUTION_RETRO = "retrospective"      # 사후관측 — 알림의 시간창과 일치하는 실측이 있을 때만
CAUTION_UNVERIFIED = "unverified"    # 미검증 — 그 시장의 실측 자체가 없음
CAUTION_PENDING = "pending"          # 판단보류 — 실측은 있지만 이 시간창에 맞는 값이 없음

# P107 실측의 **원천 시간창**(research/reports/p107_upbit_micro_cross_section_20261129.md §추격 금지).
#   (창 초, 급등 하한 %, 다음 60분 평균 %, OOS n)
P107_SOURCE = (
    (30 * 60, 8.0, -3.71, 39),
    (15 * 60, 5.0, -2.81, 45),
    (15 * 60, 3.0, -2.73, 145),
)

# 2026-12-05 CPOOL 사후·사전 감사(§5): 같은 크기(5~10%) 과거 알림 90사건을 60초 편향 제거 후 재채점.
#   (창 초, 급등 하한 %, 급등 상한 %, 그 창 수익 평균 %, 95% CI 하한, 상한, n) — 비용 전.
#   5분 창은 이제 실측이 있다(종전 '역행 실측 없음' 문구 교정).
AUDIT_WINDOW_SOURCE = (
    (300, 5.0, 10.0, -0.55, -1.09, -0.01, 89),
)

# 모든 추격 금지 줄의 마지막 조건 — 수신자가 보유자인지 알 수 없으므로 조건부로 적는다.
HOLD_TAIL = "보유 중이면 분할익절 참고 · 미보유면 추격 금지"


def caution_detail(market, jump_pct, window_sec=None):
    """추격 금지 1줄의 **판정 근거**를 구조로 돌려준다 — 문구와 등급을 함께 계산한다.

    2.6.0: P107 실측은 15분(+3·+5%)·30분(+8%) 창에서 추출됐다. 이 알림의 `rise_window_sec` 가
    그 창과 같을 때만 `사후관측`으로 수치를 인용하고, 5분 창·창 미상은 `판단보류`, KR·US는
    `미검증` 이다. 5분 알림에 15/30분 OOS 수치를 붙이던 시간창 불일치를 여기서 끝낸다.
    2.7.0(2026-12-05 CPOOL 감사 §7-3·4): 5분 창에도 같은 크기 실측(n=89)이 생겼으므로 인용하고,
    '분할익절 참고'는 **보유자 조건부**로 바꿨다(이 사건 전 전조·매수 알림이 없으면 수신자는 보유자가 아니다).
    """
    try:
        jump = float(jump_pct)
    except (TypeError, ValueError, OverflowError):
        jump = float("nan")
    try:
        window = int(window_sec) if window_sec is not None else None
    except (TypeError, ValueError, OverflowError):
        window = None
    mkt = str(market or "").upper()
    if mkt != "UP":
        return dict(cls=CAUTION_UNVERIFIED, market=mkt, window_sec=window, jump_pct=(jump if math.isfinite(jump) else None),
                    source_window_sec=None, mean_next60_pct=None, n=None,
                    line="⚠️ 추격 매수 주의 · [미검증] 이 시장(급등 직후 역행) 실측 없음 · " + HOLD_TAIL)
    if math.isfinite(jump) and window:
        # 창이 **일치**하는 행만(±60초, 수집 지터) — 30분 창은 +8% 행, 15분 창은 +5%/+3% 행.
        for src_win, floor, mean, n in P107_SOURCE:
            if abs(window - src_win) <= 60 and jump >= floor:
                return dict(cls=CAUTION_RETRO, market=mkt, window_sec=window, jump_pct=jump,
                            source_window_sec=src_win, mean_next60_pct=mean, n=n,
                            line=(f"⚠️ 추격 매수 금지 · [사후관측] {src_win // 60}분 창 +{floor:g}% 돌파 후 "
                                  f"60분 평균 {mean:+.2f}% (P107 OOS n={n} · 제한표본 33.3h·하락장) "
                                  "· " + HOLD_TAIL))
        # 5분 창 — 2026-12-05 CPOOL 감사 §5 실측(같은 크기 5~10%, 60초 편향 제거·비용 전).
        for src_win, lo, hi, mean, ci_lo, ci_hi, n in AUDIT_WINDOW_SOURCE:
            if abs(window - src_win) <= 60 and lo <= jump < hi:
                return dict(cls=CAUTION_RETRO, market=mkt, window_sec=window, jump_pct=jump,
                            source_window_sec=src_win, mean_next60_pct=None, n=n,
                            mean_window_pct=mean, ci95=(ci_lo, ci_hi),
                            line=(f"⚠️ 추격 매수 금지 · [사후관측] {src_win // 60}분 창 "
                                  f"+{lo:g}~{hi:g}% 급등 후 {src_win // 60}분 평균 {mean:+.2f}% "
                                  f"(CPOOL 감사 OOS n={n} · 95% CI {ci_lo:+.2f}~{ci_hi:+.2f} · 비용 전) "
                                  "· " + HOLD_TAIL))
    if window:
        where = "%d분 창" % max(1, int(round(window / 60.0)))
        tail = f"이 알림의 {where}에 맞는 역행 실측 없음(15·30분 창 값은 적용 안 함)"
        if math.isfinite(jump):
            # 5분 창은 5~10% 구간만 실측이 있다 — 범위 밖이면 '없음'이 아니라 '범위 밖'으로 적는다.
            for src_win, lo, hi, mean, ci_lo, ci_hi, n in AUDIT_WINDOW_SOURCE:
                if abs(window - src_win) <= 60:
                    tail = (f"{where}은 +{lo:g}~{hi:g}% 구간만 실측(n={n} 평균 {mean:+.2f}%) "
                            f"· 이 알림 {jump:+.2f}% 는 그 범위 밖")
    else:
        tail = "시간창을 알 수 없어 역행 실측 적용 보류"
    return dict(cls=CAUTION_PENDING, market=mkt, window_sec=window,
                jump_pct=(jump if math.isfinite(jump) else None),
                source_window_sec=None, mean_next60_pct=None, n=None,
                line=(f"⚠️ 추격 매수 판단 보류 · [판단보류] {tail} · " + HOLD_TAIL))


def caution_for_market(market, jump_pct, window_sec=None):
    """시장·시간창별 추격 금지 1줄 — `caution_detail` 의 문구.

    기존 호출부(2인자)는 그대로 동작한다: 창을 모르면 `판단보류`. P107 OOS 수치는 창이 일치할 때만
    인용하고, KR·US 는 '실측 미검증'으로 적는다(2.5.3 의 시장 분리를 시간창까지 확장).
    """
    return caution_detail(market, jump_pct, window_sec)["line"]


def _obs_price(value):
    """유한 양수 가격만 허용; bool은 가격이 아니다."""
    if isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v) or v <= 0:
        return None
    return v


def observation_line(detected_ts, obs_ts, obs_px, obs_basis, fmt_px=str, hhmmss=str, esc=str):
    """`현재 …확인` 줄 — 관측 시각이 없거나 급등 관측보다 앞서면 '미확인'으로만 적는다.

    형식이 깨진 값(None·비숫자·NaN)에도 예외를 내지 않는다(발송 본문 생성 보호).
    """
    det = _obs_epoch(detected_ts)
    obs = _obs_epoch(obs_ts)
    if obs is None or det is None or obs < det or _obs_price(obs_px) is None:
        return "현재가 미확인 · 급등 관측 이후 시세 미확보"
    try:
        px_txt = fmt_px(obs_px)
    except (TypeError, ValueError):
        px_txt = "-"
    return "현재 %s 확인 (%s, %s)" % (px_txt, hhmmss(obs), esc(obs_basis))



def build_ongoing_message(*, market, symbol, name, jump_pct, prev_px, cur_px,
                          detected_ts, rise_window_sec, rise_basis, obs_ts, obs_px, obs_basis,
                          context=None, transition_from=None, continuity_basis=None,
                          decision_ts=None, peak_px=None, peak_ts=None):
    """`[급등 진행 중]` — 급등 기준 충족 + 지금도 이어지는 것이 관측됨.

    본문 마지막에 **추격 금지·분할익절 참고 1줄**(`chase_caution_line`, P107 실측)을 붙인다 —
    이 알림은 매수 신호가 아니라 보유자의 분할익절·추격 자제 참고용이라는 뜻이다.

    2.7.0(2026-12-05 CPOOL 감사 §7): ① 본문 첫머리에 `관측 … · 발송 …(+N초)`를 상시 병기해
    표시된 %가 발송 시점 값이 아님을 밝힌다 ② 1분봉 5분 창은 **봉 라벨**(봉 시작)도 적어
    가격 시각과 구분한다 ③ 관측가가 직전 고점(봉 고가)보다 낮으면 그 폭을 한 줄로 남긴다.
    """
    obs_ep, det_ep = _obs_epoch(obs_ts), _obs_epoch(detected_ts)
    verified_current = (obs_ep is not None and det_ep is not None and obs_ep > det_ep
                        and _obs_price(obs_px) is not None)
    head = ("[급등 진행 중] " if verified_current else "[급등 관측 · 지속 미확인] ") + esc(_label(market, symbol, name))
    if transition_from and verified_current:
        head += " · 전조→진행 확인"
    start = int(detected_ts) - int(rise_window_sec or 0)
    basis_txt = {"snapshot_gap": "수집 간격", "scan_interval": "5분 스캔",
                 "bar_scan_5m": "1분봉 5분 창"}.get(rise_basis, "")
    label_note = ""
    if det_ep is not None and str(rise_basis or "") == "bar_scan_5m":
        # 봉 라벨은 봉 **시작** 시각 — 본문 구간 표기는 가격 시각(라벨+60)이다.
        label_note = " · 봉 라벨 %s→%s" % (hhmmss(det_ep - BAR_SEC - int(rise_window_sec or 0)),
                                          hhmmss(det_ep - BAR_SEC))
    lines = [head]
    if det_ep is not None:                      # 관측(급등 기준) 시각 vs 발송 시각 — 간격을 숨기지 않는다.
        dec_ep = _obs_epoch(decision_ts)
        if dec_ep is not None and dec_ep >= det_ep:
            lines.append("관측 %s · 발송 %s (+%d초)" % (hhmmss(det_ep), hhmmss(dec_ep),
                                                     dec_ep - det_ep))
        else:
            lines.append("관측 %s · 발송 시각 미기록" % hhmmss(det_ep))
    lines += [
             "%s · 측정 구간 %s → %s (%d분%s%s)"
             % (fmt_jump(jump_pct), hhmmss(start), hhmmss(detected_ts),
                max(1, int(round((rise_window_sec or 60) / 60.0))),
                (", " + basis_txt) if basis_txt else "", label_note),
             "관측가 %s (%s, 직전 %s)" % (fmt_px(cur_px), hhmmss(detected_ts), fmt_px(prev_px)),
             observation_line(detected_ts, obs_ts, obs_px, obs_basis, fmt_px, hhmmss, esc)]
    pk = _obs_price(peak_px)
    if verified_current and pk is not None and _obs_price(obs_px) is not None and pk > float(obs_px):
        pk_ep = _obs_epoch(peak_ts)
        lines.append("직전 고점 %s (%s) 대비 %s" % (
            fmt_px(pk), (hhmmss(pk_ep) + " 봉 고가") if pk_ep else "시각 미기록",
            fmt_jump((float(obs_px) / pk - 1.0) * 100.0)))
    if transition_from and verified_current:
        lines.insert(1, "사전 알림 %s 발송 후 실제 급등 시작 (상태 변경 1회)" % hhmmss(transition_from))
    if context:
        lines.append(esc(str(context)[:180]))
    if continuity_basis == "same_snapshot_allowed":
        lines.append("※ 관측가와 같은 가격의 동일 스냅숏 — 새 시세 아님 · 지속 확인 아님")
    lines.append(caution_for_market(market, jump_pct, rise_window_sec))
    lines.append("※ 사후 관측 — 이미 발생한 변동 · 추가 상승·반등·급락위험 확률 미검증"
                 " · 미래 상승폭·도달시간·순수익 미검증 · 판단 보류")
    lines.append("※ 매수 지시 아님 · 실주문 없음")
    return "\n".join(lines)


# ─────────────────────────────────────── A139 압축 본문(4줄) — 2026-12-06 정욱님 직접 승인
#  계약 `compact-alert/v1.0.0 · a139-ops`
#   · 관측 4줄 / 전조 4줄(+A232 실패 게이트 줄이 있으면 5줄): ①표제(상승률·창) ②가격(기준가·관측가·현재가 라벨)
#     ③시각·고점·검증성적 ④면책(미래 예측 미검증 / 연구 관측·전조 알림 구분 유지).
#   · P107 '추격 금지' 문구는 본문에서 뺀다 — 전체 본문은 `detail_json.text_full` 에 그대로 보존한다.
#   · 값은 `build_ongoing_message`·`build_precursor_message` 와 **같은 입력·같은 포맷터**로 계산한다
#     (본문 4줄과 원장 스냅숏 숫자가 갈라지지 않게). 압축 중 예외가 나면 호출부가 전체 본문으로 폴백한다.
COMPACT_V1 = "compact_v1"
_MKT_SHORT = {"UP": "UP", "KR": "KR", "US": "US"}
COMPACT_DISCLAIMER = {
    # A245 — 관측(이미 발생한 변동)과 예측을 구분한다. 추가 상승·반등·급락위험은 확률 미검증이다.
    "ongoing": "관측(예측 아님) · 추가 상승·반등·급락위험 확률 미검증 · 매수 지시 아님",
    "precursor": "목표 도달확률·시간 미검증 · 급등 선행 아님 · 매수 지시 아님",
    "precursor_verified": "모형 추정 도달확률(전진검증) · 보장 아님 · 매수 지시 아님",
}

# ───────────────────── A232 전조 '표시 등급' — 연구 후보 · 실매수 잠금 (2026-12-08 정욱님 승인 #39788 Q1)
#  문제: `rec_ledger.classify_tier` 의 `매수 검토 가능` 은 게이트 11조건 중 **2조건**
#        (전진 n≥100 · 비용차감 95% CI 하한>0)만 통과한 **연구 후보**인데 본문에 그대로 찍혀
#        실매수 신호로 읽혔다. 12-08 실측: 그 등급으로 나간 21건 전부 게이트 4~7조건 실패
#        (version_approved·market_enabled·baseline_improvement·drawdown_ok 등).
#  수정: 판정(`rec_ledger.classify_tier`)·게이트(`rec_market_link.send_gate`)·3중 잠금
#        (`live_enabled=false`)·원장 스키마는 **그대로** 두고, **본문에 찍는 이름**과
#        **실패 게이트 1줄**만 바꾼다. 원장 `alert.tier` 는 원래 등급을 보존한다(하위 호환).
VERIFIED_TIER = "매수 검토 가능"            # 원장 등급 — 이제 본문에 그대로 쓰지 않는다
GRADE_LABEL_RESEARCH_LOCKED = "연구 후보 · 실매수 잠금"
GATE_TOTAL_DEFAULT = 11
GATE_LABEL_KO = {
    "version_approved": "버전승인",
    "market_enabled": "시장개방",
    "independent_forward_n": "전진표본",
    "cost_adjusted_ci_low": "비용차감CI",
    "baseline_improvement": "기준선개선",
    "cost_stress": "비용스트레스",
    "latency_stress": "지연스트레스",
    "drawdown_ok": "낙폭",
    "price_valid": "가격",
    "freshness_ok": "신선도",
    "valid_window": "유효시간",
    "provenance_backfill": "과거재생",
}


def grade_label(tier):
    """등급 **이름**만 돌려준다(원장 스냅숏·집계용). 검증 등급은 `연구 후보 · 실매수 잠금`."""
    t = str(tier or "").strip()
    return GRADE_LABEL_RESEARCH_LOCKED if t == VERIFIED_TIER else t


def grade_text(tier):
    """본문 표시 등급 — 검증 등급은 `연구 후보 · 실매수 잠금`, 그 밖은 `등급 <원장 등급>`."""
    t = str(tier or "").strip()
    if not t:
        return ""
    return GRADE_LABEL_RESEARCH_LOCKED if t == VERIFIED_TIER else "등급 %s" % esc(t)


def gate_failing_line(gate):
    """실패 게이트 1줄 — `미통과 조건 4개(11조건 중): 버전승인·시장개방·기준선개선·낙폭`.

    `gate` 는 `rec_market_link.send_gate` 가 만든 dict(eligible·failing·checks)를 그대로 받는다.
    `gate` 가 없으면 **모름**이므로 줄을 만들지 않는다(‘실패 0’ 과 구분한다).
    """
    if not isinstance(gate, dict):
        return None
    failing = gate.get("failing")
    if failing is None:
        return None
    names = [str(k) for k in failing]
    total = len(gate.get("checks") or {}) or GATE_TOTAL_DEFAULT
    if not names:
        return "게이트 %d조건 통과 표시 · 실매수는 별도 승인 전(잠금)" % total
    ko = "·".join(GATE_LABEL_KO.get(k, k) for k in names)
    return "미통과 조건 %d개(%d조건 중): %s" % (len(names), total, esc(ko))


# ─────────────── A245 표시 의미 분리 — 일반 상승/급등 (2026-12-08 정욱님 승인 "진행시켜")
#  producer/field 실측 — `research/rec_cond_forecast.py`:
#    `conditional_forecast()` 의 `bucket` = **판단 시점 이전에 청산된** 전진 원장 표본(no_fill 제외) 통계
#      · mfe_p50  청산 표본 최대 상승 여지(MFE) **중앙값**(비용 전)  ← 지금까지 본문 `예상 상승폭`
#      · hit      청산 표본 중 비용차감 손익>0 비율 = **과거 조건부 승률**  ← 지금까지 `상승 예측 확률`
#      · mean_pct 그 버킷 표본의 비용차감 평균(%p)
#    `alert_candidate(stats=…)` = 전략 전진 원장 전체의 비용차감 평균/CI/n  ← `전략 비용후 평균손익`
#    `eta_min`  과거 목표/고점 도달 소요 시간 **중앙값**(n>=5)  ← 지금까지 `도달 약 N분`
#  ⇒ 셋 다 **과거** 통계다. 사전 고정 목표·지평의 미래 도달확률·도달시간이 아니다.
#  A245 규칙(fail-closed): 보정된 미래 도달확률(`targetCalibrated===true && prospectiveVerified===true`
#    + 보정 artifact 정체성 + 승인된 연구 증거 + 확률 선택 적격 + 표기 지평)이 없으면
#    표제 `상승 연구 후보` · `목표 도달확률·시간 미검증` 이다. 과거 MFE가 5% 이상이어도
#    그것만으로 급등 전조나 미래 확률을 부여하지 않는다.
A245_CONTRACT = "a245-alert-split/v1.0.0"
RESEARCH_TITLE = "상승 연구 후보"
TARGET_UNVERIFIED = "목표 도달확률·시간 미검증"
L_RISE = "과거 최대상승폭 중앙값"
L_PROB = "과거 조건부 승률"
L_PERF = "전략 비용후 평균손익"
L_ETA = "과거 고점 도달 중앙값"
MODEL_PROB_LABEL = "모형 추정 도달확률(전진검증)"


def target_probability_eligible(*, target=None):
    """사전 고정 목표·지평의 **보정된 미래 도달확률**이 실제로 있는가 — fail-closed.

    `target` 은 신호가 실어 오는 dict(없으면 미검증):
      target_pct · horizon_min · target_prob · target_calibrated · prospective_verified ·
      artifact_id(보정 artifact 정체성) · research_evidence(승인된 연구 증거) ·
      selection_eligible(확률 선택 적격) · label_horizon(표기 지평)
    하나라도 없거나 형식이 틀리면 False — '모름'을 '검증됨'으로 읽지 않는다.
    """
    if not isinstance(target, dict):
        return False
    vals = {}
    for k in ("target_pct", "horizon_min", "target_prob"):
        try:
            v = float(target.get(k))
        except (TypeError, ValueError, OverflowError):
            return False
        if not math.isfinite(v):
            return False
        vals[k] = v
    if not (vals["target_pct"] > 0 and vals["horizon_min"] > 0
            and 0.0 <= vals["target_prob"] <= 1.0):
        return False
    if target.get("target_calibrated") is not True or \
            target.get("prospective_verified") is not True:
        return False
    for k in ("artifact_id", "research_evidence", "label_horizon"):
        if not str(target.get(k) or "").strip():
            return False
    return target.get("selection_eligible") is True


def research_title(*, target_pct=None, horizon_min=None, eligible=False):
    """A245 prototype `route(x)` 와 같은 제목 규칙 — 자격(보정·전진검증)이 없으면 `상승 연구 후보`."""
    if not eligible:
        return RESEARCH_TITLE
    try:
        r, t = float(target_pct), float(horizon_min)
    except (TypeError, ValueError, OverflowError):
        return RESEARCH_TITLE
    if not (math.isfinite(r) and math.isfinite(t) and r > 0 and t > 0):
        return RESEARCH_TITLE
    if r >= 20 and t <= 60:
        return "폭등 연구 후보"
    if r >= 10 and t <= 30:
        return "강한 급등 연구 후보"
    if (r >= 5 and t <= 60) or (r >= 3 and t <= 5):
        return "급등 연구 후보"
    if (r >= 3 and t <= 30) or (r >= 2 and t <= 5):
        return "강한 상승 연구 후보"
    return RESEARCH_TITLE


def precursor_display(*, cond=None, exp_rise_pct=None, exp_rise_n=None, hit_rate=None,
                      hit_n=None, hit_ci_low=None, mean_pct=None, n_forward=None,
                      eta_range=None, model_prob=None, target=None):
    """전조 본문의 표시 값 — 숫자와 라벨을 **한 번만** 계산해 전체/압축 본문이 갈라지지 않게 한다.

    반환: title · target_verified · rise(과거 MFE 중앙값·n·scope) · prob(과거 조건부 승률·n·CI) ·
          perf(전략 비용후 평균·n) · eta(과거 고점 도달 중앙값·n) · model_prob.
    """
    cond = cond if isinstance(cond, dict) else None
    cb = (cond or {}).get("bucket") or {}
    use_bucket = bool(cond and not cond.get("fallback") and cb.get("mfe_p50") is not None)
    use_prob = bool(cond and not cond.get("fallback") and cb.get("hit") is not None
                    and cb.get("hit_n"))
    rise_val = cb.get("mfe_p50") if use_bucket else exp_rise_pct
    rise_n = None
    if use_bucket and cb.get("n") is not None:
        rise_n = _safe_int(cb.get("n"))
    elif exp_rise_n:
        rise_n = _safe_int(exp_rise_n)
    prob_val = prob_n = prob_ci = None
    if use_prob:
        prob_val = float(cb["hit"]) * 100.0
        prob_n = _safe_int(cb.get("hit_n") or cb.get("n"))
        prob_ci = (float(cb["hit_ci_low"]) * 100.0 if cb.get("hit_ci_low") is not None else None)
    elif isinstance(hit_rate, (int, float)) and hit_n:
        prob_val = float(hit_rate) * 100.0
        prob_n = _safe_int(hit_n)
        prob_ci = float(hit_ci_low) * 100.0 if isinstance(hit_ci_low, (int, float)) else None
    eta_min = float(cb["eta_min"]) if cb.get("eta_min") is not None else None
    eta_n = _safe_int(cb.get("eta_n")) if cb.get("eta_n") else None
    eligible = target_probability_eligible(target=target)
    tg = target if eligible else None
    mp = None
    if isinstance(model_prob, (int, float)) and not isinstance(model_prob, bool):
        try:
            mp = float(model_prob) * (100.0 if float(model_prob) <= 1.0 else 1.0)
        except (TypeError, ValueError, OverflowError):
            mp = None
    if mp is None and tg is not None:
        # 자격을 갖춘 신호는 target_prob 자체가 그 목표/지평의 보정된 모형 확률이다.
        mp = float(tg["target_prob"]) * 100.0
    return dict(
        contract=A245_CONTRACT,
        title=research_title(target_pct=(tg or {}).get("target_pct"),
                             horizon_min=(tg or {}).get("horizon_min"), eligible=eligible),
        target_verified=eligible,
        rise=(float(rise_val) if isinstance(rise_val, (int, float))
              and not isinstance(rise_val, bool) else None),
        rise_n=rise_n,
        rise_scope=("cond_bucket" if use_bucket
                    else ("strategy_fallback" if cond is not None else "signal")),
        prob=prob_val, prob_n=prob_n, prob_ci_low=prob_ci, model_prob=mp,
        perf=(float(mean_pct) if isinstance(mean_pct, (int, float))
              and not isinstance(mean_pct, bool) else None),
        perf_n=_safe_int(n_forward) if n_forward else None,
        eta_min=eta_min, eta_n=eta_n,
        eta_range=(str(eta_range).strip()[:16]
                   if isinstance(eta_range, str) and eta_range.strip() else None),
        target=(dict(target_pct=float(tg["target_pct"]), horizon_min=float(tg["horizon_min"]),
                     target_prob=float(tg["target_prob"])) if tg else None))


def compact_enabled(cfg):
    """운영 설정 `format` 이 `compact_v1` 이면 압축 본문을 쓴다(미설정·`full` = 종전 전체 본문)."""
    return str((cfg or {}).get("format") or "").strip().lower() in (COMPACT_V1, "compact")


def _cticker(symbol):
    s = str(symbol or "")
    if s.startswith("KRW-"):
        return s[4:]
    if s.endswith(".KQ") or s.endswith(".KS"):
        return s[:-3]
    return s


def _cname(name, symbol, limit=12):
    """4줄 표제용 짧은 이름 — 없거나 티커와 같거나 긴 라틴 이름이면 티커만."""
    n = str(name or "").strip()
    t = _cticker(symbol)
    if not n or n == str(symbol or "") or n == t:
        return t
    if all(ord(c) < 128 for c in n) and len(n) > 10:
        return t
    return n if len(n) <= limit else n[:limit - 1] + "…"


def _pxu(value, market):
    """가격 + 통화 — UP·KR=원, US=$. 값이 없으면 '-'."""
    f = _obs_price(value)
    if f is None:
        return "-"
    return ("$" + fmt_px(f)) if market == "US" else (fmt_px(f) + "원")


def _cdur(a, b):
    """+N분NN초 — 두 epoch 의 차이(관측→발송)."""
    if a is None or b is None:
        return None
    s = int(round(float(b) - float(a)))
    sign = "-" if s < 0 else "+"
    s = abs(s)
    if s < 60:
        return "%s%d초" % (sign, s)
    m, sec = divmod(s, 60)
    if m < 60:
        return "%s%d분%02d초" % (sign, m, sec)
    h, m = divmod(m, 60)
    return "%s%d시간%02d분" % (sign, h, m)


def compact_ongoing_text(*, market, symbol, name, jump_pct, prev_px, cur_px,
                         detected_ts, rise_window_sec, rise_basis, obs_ts, obs_px, obs_basis,
                         transition_from=None, decision_ts=None, peak_px=None, peak_ts=None,
                         continuity_basis=None):
    """`[급등 관측]` 4줄 본문 — 기준가·관측가·현재가를 라벨로 구분한다.

    1줄  ⚡ 급등 관측[ · 전조→진행] | 종목명(티커) UP +16.17%/5분
    2줄  기준가 16,820원 → 관측가 19,540원 → 현재가 20,400원
    3줄  고점 20,820원 대비 -2.02% · 17:12:00 관측 → 17:19:07 발송 (+7분07초)
    4줄  미래 예측 미검증 · 연구 관측 알림(추천 아님)
    """
    det_ep, obs_ep = _obs_epoch(detected_ts), _obs_epoch(obs_ts)
    verified = bool(obs_ep is not None and det_ep is not None and obs_ep > det_ep
                    and _obs_price(obs_px) is not None)
    head = "⚡ 급등 관측" if verified else "⚡ 급등 관측(지속 미확인)"
    if transition_from and verified:
        head += " · 사전→진행"
    win = max(1, int(round((_safe_int(rise_window_sec) or 300) / 60.0)))
    l1 = "%s | %s(%s) %s %s/%d분" % (
        head, esc(_cname(name, symbol)), esc(_cticker(symbol)),
        _MKT_SHORT.get(market, market), fmt_jump(jump_pct), win)
    # 2줄 — 세 가격을 **이름으로** 구분한다: 기준가(상승 창 시작) · 관측가(창 끝) · 현재가(재확인)
    base_px = _obs_price(prev_px)
    obs_px_f = _obs_price(cur_px)
    px_bits = []
    if base_px is not None:
        px_bits.append("기준가 %s" % _pxu(base_px, market))
    if obs_px_f is not None:
        px_bits.append("관측가 %s" % _pxu(obs_px_f, market))
    now_px = _obs_price(obs_px) if verified else None
    if now_px is not None:
        px_bits.append("현재가 %s" % _pxu(now_px, market))
    l2 = " → ".join(px_bits) if px_bits else "가격 미상"
    if not verified:
        l2 += " · 현재가 미확인"
    # 3줄 — 고점 대비(있으면) + 관측·발송 시각과 경과
    parts = []
    pk = _obs_price(peak_px)
    cur_ref = now_px if now_px is not None else obs_px_f
    if pk is not None and cur_ref is not None and pk > 0:
        if float(cur_ref) > pk:
            parts.append("고점 %s 갱신" % _pxu(pk, market))
        else:
            parts.append("고점 %s 대비 %s" % (_pxu(pk, market),
                                             fmt_jump((float(cur_ref) / pk - 1.0) * 100.0)))
    dec_ep = _obs_epoch(decision_ts)
    if det_ep is not None:
        if dec_ep is not None and dec_ep >= det_ep:
            parts.append("%s 관측 → %s 발송 (%s)" % (hhmmss(det_ep), hhmmss(dec_ep),
                                                    _cdur(det_ep, dec_ep)))
        else:
            parts.append("%s 관측 → 발송 시각 미기록" % hhmmss(det_ep))
    else:
        parts.append("관측 시각 미기록")
    if continuity_basis == "same_snapshot_allowed":
        parts.append("같은 시세 재관측")
    l3 = " · ".join(parts) if parts else "시각 미기록"
    return "\n".join([l1, l2, l3, COMPACT_DISCLAIMER["ongoing"]])


def compact_precursor_text(*, market, symbol, name, version, tier, decided_at, observed_px,
                           unverified=False, exp_rise_pct=None, exp_rise_n=None,
                           hit_rate=None, hit_n=None, hit_ci_low=None, mean_pct=None,
                           eta_range=None, n_forward=None, model_prob=None, cond=None,
                           gate=None, target=None):
    """`상승 연구 후보` 압축 본문 (A245) — 과거 통계와 미래 확률을 분리한다.

    1줄  ⚡ 상승 연구 후보 | 리추얼(RITUAL) UP · UP_GEN3/V3.1
    2줄  기준가 71.80원 · 과거 최대상승폭 중앙값 +2.92% · 과거 조건부 승률 52.1% (n=71)
    3줄  전략 비용후 평균손익 +0.25%p (n=571) · 과거 고점 도달 중앙값 약 49분 · 연구 후보 · 실매수 잠금
    4줄  미통과 조건 4개(11조건 중): …   ← A232, gate 가 있을 때만
    5줄  목표 도달확률·시간 미검증 · 급등 선행 아님 · 매수 지시 아님

    보정·전진검증된 목표 도달확률이 있을 때만 제목/3줄이 목표별로 바뀐다.
    """
    cond = cond if isinstance(cond, dict) else None
    disp = precursor_display(cond=cond, exp_rise_pct=exp_rise_pct, exp_rise_n=exp_rise_n,
                             hit_rate=hit_rate, hit_n=hit_n, hit_ci_low=hit_ci_low,
                             mean_pct=mean_pct, n_forward=n_forward, eta_range=eta_range,
                             model_prob=model_prob, target=target)
    head = "⚡ %s" % disp["title"]
    l1 = "%s | %s(%s) %s · %s" % (head, esc(_cname(name, symbol)), esc(_cticker(symbol)),
                                  _MKT_SHORT.get(market, market), esc(str(version or "-")))
    bits = []
    if _obs_price(observed_px) is not None:
        bits.append("기준가 %s" % _pxu(observed_px, market))
    if disp["rise"] is not None:
        bits.append("%s %s" % (L_RISE, fmt_jump(disp["rise"])))
    else:
        bits.append("%s 미측정" % L_RISE)
    if disp["prob"] is not None:
        bits.append("%s %.1f%%%s" % (L_PROB, disp["prob"],
                                   (" (n=%d)" % disp["prob_n"]) if disp["prob_n"] else ""))
    elif disp["model_prob"] is None:
        bits.append("%s 미측정" % L_PROB)
    if disp["model_prob"] is not None:
        bits.append("%s %.1f%%" % (MODEL_PROB_LABEL if disp["target_verified"]
                                   else "모형 추정 확률(보정 미확인)", disp["model_prob"]))
    l2 = " · ".join(bits)
    b3 = []
    if disp["perf"] is not None:
        b3.append("%s %+.2f%%p%s" % (L_PERF, disp["perf"],
                                    (" (n=%d)" % disp["perf_n"]) if disp["perf_n"] else ""))
    else:
        b3.append("%s 미측정" % L_PERF)
    if disp["target_verified"]:
        b3.append("목표 +%.1f%% / %d분" % (disp["target"]["target_pct"],
                                       disp["target"]["horizon_min"]))
    elif disp["eta_min"] is not None:
        b3.append("%s 약 %d분" % (L_ETA, int(round(disp["eta_min"]))))
    gt = grade_text(tier)
    if gt:
        b3.append(gt)
    l3 = " · ".join(b3)
    lines = [l1, l2, l3]
    gl = gate_failing_line(gate)                 # A232 — 실패 게이트 투명 표시(gate 없으면 생략)
    if gl:
        lines.append(gl)
    lines.append(COMPACT_DISCLAIMER["precursor_verified" if disp["target_verified"]
                                    else "precursor"])
    return "\n".join(lines)


def _ctx_num(value):
    """맥락 값 검증 — bool·비숫자·NaN·inf → None(결측). 0 은 **실제 값**이므로 살린다."""
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return v if math.isfinite(v) else None


def _fmt_amount(v):
    """거래대금(억) — 정수면 그대로, 소수면 한 자리까지만(312.00억 → 312억)."""
    if v is None:
        return "-"
    return "{:,.0f}".format(v) if abs(v - round(v)) < 0.05 else "{:,.1f}".format(v)


def _prev_snapshot_ts(market, detected_ts):
    """수집기 `market_history.prev_time` — 전회차 스냅숏 시각을 알 수 있을 때만.

    정상 운전에서는 이 값이 탐지 회차의 now(≥ detected_ts)라 '값의 원천 시각'이 아니다.
    수집기가 멈춰 있다가 뒤늦게 처리된 경우(prev_time ≤ detected_ts)에만 그 시각을 쓴다.
    그 밖에는 None → '시각 미기록'으로 정직하게 적는다.
    """
    path = SURGE_FILES.get(market)
    if not path:
        return None
    hist = load_json(path.parent / "market_history.json", None)
    if not isinstance(hist, dict):
        return None
    pt = parse_ts(hist.get("prev_time"))
    dt = _obs_epoch(detected_ts)
    if pt is None or dt is None or pt > dt:
        return None
    return pt


def observation_view(*, event_key, market, symbol, detected_ts, window_sec, start_price,
                     observed_price, recheck_ts=None, recheck_price=None, decision_ts=None):
    """`alert_utility.py` v1.0.0 `Observation` 계약과 같은 필드·검증으로 사후관측을 표현한다.

    이 모듈은 관측을 **발송하지 않고 예측도 만들지 않는다**는 계약을 함수 하나로 고정한 것이다.
    `valid` 규칙은 `alert_utility.evaluate_observation` 과 같다(시장·ID·시간·창·가격).
    테스트(`test_alert_v2.py`)가 같은 입력에서 두 모듈의 판정이 같은지 대조한다.
    """
    det = _obs_epoch(detected_ts)
    w = _ctx_num(window_sec)
    jump = None
    a, b = _obs_price(start_price), _obs_price(observed_price)
    if a is not None and b is not None:
        jump = (b / a - 1.0) * 100.0
        if not math.isfinite(jump):
            jump = None
    dec = None if decision_ts is None else _obs_epoch(decision_ts)
    valid = (isinstance(event_key, str) and bool(event_key.strip()) and market in MARKETS
             and isinstance(symbol, str) and bool(symbol.strip()) and det is not None
             and w is not None and 0 < w <= det and jump is not None
             and (decision_ts is None or (dec is not None and dec >= det)))
    return dict(event_id=event_key, market=market, symbol=symbol, detected_ts=det,
                window_sec=w, start_price=a, observed_price=b, recheck_ts=_obs_epoch(recheck_ts),
                recheck_price=_obs_price(recheck_price), decision_ts=dec,
                valid=bool(valid), jump_pct=jump,
                kind="retrospective_observation", prediction=None,
                route=("research_or_digest" if valid else "quarantine"))


def surge_context(market, entry, detected_ts=None, now=None):
    """수집기가 함께 남긴 맥락(가용한 것만) — 2.6.0 원천·가용시각 라벨링.

    `pre_chg_24h` 는 **전회차 스냅숏** 값이다(수집기 `market_history.prev_snapshot`). 그 스냅숏의
    시각은 엔트리에 기록되지 않으므로 '시각 미기록'으로 적는다(수집기가 `pre_snapshot_ts` 를 넣으면
    그 값을 쓴다). `cur_vol_억` 은 수집 시점 업비트 티커의 24h 누적 거래대금이므로 기록 시각을 붙인다.
    결측·비정상은 0 으로 대체하지 않고 문구에서 생략한다(값이 0 인 경우에만 0 을 적는다).
    """
    entry = entry if isinstance(entry, dict) else {}
    bits = []
    if market == "UP":
        chg = _ctx_num(entry.get("pre_chg_24h"))
        if chg is not None:
            src_ts = _safe_epoch(entry.get("pre_snapshot_ts")) or _prev_snapshot_ts(market, detected_ts)
            bits.append("24h %s (전회차 스냅숏, %s)"
                        % (fmt_jump(chg), (hhmmss(src_ts) + " 기준") if src_ts else "시각 미기록"))
        vol = _ctx_num(entry.get("cur_vol_억"))
        if vol is not None and vol >= 0:
            at = _safe_epoch(detected_ts)
            bits.append("24h 거래대금 %s억 (%s)"
                        % (_fmt_amount(vol), (hhmmss(at) + " 수집") if at else "수집 응답"))
    elif market == "KR":
        chg = _ctx_num(entry.get("cur_day_chg_pct"))
        if chg is not None:
            at = _safe_epoch(detected_ts)
            bits.append("당일 %s (%s)"
                        % (fmt_jump(chg), (hhmmss(at) + " 수집") if at else "수집 응답"))
        if entry.get("market"):
            bits.append(str(entry.get("market"))[:16])
    elif market == "US":
        if entry.get("basis"):
            bits.append("basis=%s" % str(entry.get("basis"))[:24])
    return " · ".join(bits)


def surge_context_detail(market, entry, detected_ts=None):
    """`surge_context` 의 원천·가용시각·결측 표기 — `detail_json.context_meta` 로 원장에 남긴다."""
    entry = entry if isinstance(entry, dict) else {}
    fields, missing = {}, []
    keys = {"UP": ("pre_chg_24h", "cur_vol_억"), "KR": ("cur_day_chg_pct", "market"),
            "US": ("basis",)}.get(market, ())
    for k in keys:
        raw = entry.get(k)
        if market in ("UP", "KR") and k != "market":
            v = _ctx_num(raw)
            state = "present" if v is not None else ("missing" if raw is None else "invalid")
        else:
            v = raw if raw is not None else None
            state = "present" if raw not in (None, "") else "missing"
        fields[k] = dict(value=v, raw=raw, state=state)
        if state != "present":
            missing.append(k)
    at = _safe_epoch(detected_ts)
    src = _safe_epoch(entry.get("pre_snapshot_ts")) or _prev_snapshot_ts(market, detected_ts)
    return dict(surge_file=str(SURGE_FILES.get(market) or ""), fields=fields, missing=missing,
                source_ts=at, pre_snapshot_ts=src,
                source_note=("pre_chg_24h=전회차 스냅숏(원천 시각은 수집기 엔트리에 없음), "
                             "cur_vol_억=수집 응답의 24h 누적 거래대금" if market == "UP" else None))


# ─────────────────────────────────────────────────────────────── DB 쓰기
def _cursor_get(con, market):
    row = con.execute("SELECT last_ts FROM surge_alert_cursor WHERE market=?", (market,)).fetchone()
    return int(row[0]) if row else None


def _cursor_set(con, market, ts, note=""):
    con.execute("INSERT OR REPLACE INTO surge_alert_cursor(market,last_ts,updated_at,note)"
                " VALUES(?,?,?,?)", (market, int(ts), iso(now_epoch()), note))
    con.commit()


EVENT_COLS = ("event_key", "market", "symbol", "symbol_name", "stage", "origin", "ref_id",
              "first_ts", "detected_ts", "recv_ts", "decision_ts", "server_ts",
              "rise_window_sec", "rise_window_basis", "jump_pct", "prev_px", "observed_px",
              "obs_now_px", "obs_now_ts", "obs_basis", "n_hits", "post_facto",
              "post_facto_reason", "lag_detect_sec", "lag_total_sec", "send_state",
              "send_block", "message_id", "transition_of", "state_notified",
              "created_at", "updated_at", "detail_json")


def _insert_event(con, row):
    """행 삽입 — 같은 event_key 의 **SENT 행은 덮어쓰지 않는다**(2.6.0 GAP-I2).

    `INSERT OR REPLACE` 는 같은 key 재삽입 시 직전 SENT 행(message_id·본문·기준가)을 지운다.
    같은 단계의 SENT 행이 이미 있으면 새 기록을 버리고 False 를 돌려준다(반복 관측은
    `surge_repeat` 가 별개 event 로 보존). 단계가 다른 상위 기록(전조→매수 검토)은 그대로 대체한다.
    """
    key = row.get("event_key")
    if key:
        old = con.execute("SELECT stage, send_state FROM surge_event WHERE event_key=?",
                          (key,)).fetchone()
        if old and old[1] == "SENT" and old[0] == row.get("stage"):
            con.commit()
            return False
    con.execute("INSERT OR REPLACE INTO surge_event(%s) VALUES(%s)"
                % (",".join(EVENT_COLS), ",".join("?" * len(EVENT_COLS))),
                [row.get(c) for c in EVENT_COLS])
    con.commit()
    return True


def _repeat_and_merge(con, event_key, ent, jump, now):
    """같은 상승 사건의 반복 탐지 — 2.6.0.

    · `surge_repeat` 에 반복 1건을 **별개 event**(event_key, repeat_seq)로 보존한다.
    · SENT 행은 `observed_px`(발송 기준가)·`jump_pct`(발송 시 급등률)·`detected_ts` 를 **동결**한다
      (GAP-I1 — 30분 내 재탐지가 원장 기준가를 새 값으로 덮어 본문과 원장이 벌어지던 문제).
    · 미발송 행은 관측을 갱신하되, 결측을 0 으로 대체하지 않는다(COALESCE).
    반환값: SENT 행이어서 동결했는가.
    """
    row = con.execute("SELECT send_state FROM surge_event WHERE event_key=?",
                      (event_key,)).fetchone()
    frozen = bool(row and row[0] == "SENT")
    seq = con.execute("SELECT COALESCE(MAX(repeat_seq),0)+1 FROM surge_repeat"
                      " WHERE event_key=?", (event_key,)).fetchone()[0] or 1
    try:
        con.execute(
            "INSERT OR REPLACE INTO surge_repeat(event_key,repeat_seq,detected_ts,decision_ts,"
            "jump_pct,prev_px,cur_px,window_sec,source,note,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (event_key, int(seq), int(ent["detected_ts"]), int(now), jump,
             _obs_price(ent.get("prev_px")), _obs_price(ent.get("cur_px")),
             _safe_int((ent.get("entry") or {}).get("gap_sec")),
             (ent.get("source") or "surge_file"),
             ("SENT 기준가·급등률 동결" if frozen else "관측만 갱신"), iso(now)))
        if frozen:
            con.execute("UPDATE surge_event SET n_hits=n_hits+1, updated_at=? WHERE event_key=?",
                        (iso(now), event_key))
        else:
            con.execute(
                "UPDATE surge_event SET n_hits=n_hits+1,"
                " jump_pct=CASE WHEN ? IS NULL THEN jump_pct"
                "               WHEN jump_pct IS NULL THEN ? ELSE MAX(jump_pct,?) END,"
                " observed_px=COALESCE(?, observed_px), prev_px=COALESCE(?, prev_px),"
                " detected_ts=? , updated_at=? WHERE event_key=?",
                (jump, jump, jump, _obs_price(ent.get("cur_px")),
                 _obs_price(ent.get("prev_px")), int(ent["detected_ts"]), iso(now), event_key))
        con.commit()
    except sqlite3.Error:
        con.rollback()
    return frozen


def _sent_count(con, market, stage, since_ts):
    return int(con.execute(
        "SELECT COUNT(*) FROM surge_event WHERE market=? AND stage=? AND send_state='SENT'"
        " AND detected_ts>=?", (market, stage, int(since_ts))).fetchone()[0])


def _day_start(now):
    return int(datetime.fromtimestamp(int(now), KST).replace(
        hour=0, minute=0, second=0, microsecond=0).timestamp())


def _score_window_sec(items):
    """발송 후 채점 창 — 전략 보유 규칙(장중 120분·일봉 24시간). 예측 기간(horizon)과 다른 개념이다."""
    try:
        h = int((items or {}).get("horizon_sec") or 0)
    except (TypeError, ValueError):
        h = 0
    return 86400 if h >= 86400 else 7200


def _record_send_links(con, *, rec_id, market, symbol, at_ep, ok, message_id, text,
                       unverified, error=None):
    """송신 시도(`delivery_attempt`)·메시지↔추천 연결(`message_link`)을 남긴다.

    두 표는 rec_ledger 정의를 그대로 쓰는 **추가 전용** 기록이다.
    실패해도 발송·원장 기록은 계속된다(예외를 올리지 않는다).
    """
    at = iso(at_ep)
    try:
        con.execute(
            "INSERT INTO delivery_attempt(rec_id,attempted_at,channel,ok,message_id,http_status,error)"
            " VALUES(?,?,?,?,?,?,?)",
            (rec_id, at, "telegram", 1 if ok else 0, message_id, None,
             None if ok else (error or "send_failed")))
        con.commit()
    except sqlite3.Error:
        pass
    if not ok:
        return
    try:
        con.execute(
            "INSERT OR IGNORE INTO message_link(rec_id,message_id,chat_tail,seq,kind,track,symbol,"
            "sent_at,text_sha256,ok) VALUES(?,?,?,?,?,?,?,?,?,1)",
            (rec_id, message_id, (text or "")[:120], 1,
             ("surge_precursor_unverified" if unverified else "surge_precursor"),
             market, symbol, at, hashlib.sha256((text or "").encode("utf-8")).hexdigest()))
        con.commit()
    except sqlite3.Error:
        pass


# ───────────────────────────────── stage 1·3: 추천 신호(전조/매수 검토)
def alert_candidate(con, *, market, symbol, symbol_name, rec_id, tier, recv_ts, decision_ts,
                    observed_px, valid_until, rationale, items=None, stats=None, zone=None,
                    stage_tier=None, gate=None, gate_eligible=False, send_ok=False,
                    send_block=None, message_id=None, server_ts=None, now=None, cfg=None,
                    sender=None, cond=None):
    """추천 후보 1건을 3단계 규격으로 처리한다(전조 발송 또는 매수 검토 기록/발송).

    · 게이트(11조건) 통과 + 발송 성공   → stage=buy_review, SENT
    · 게이트 통과했지만 발송 차단(준비·발송자) → stage=buy_review, GATE_BLOCKED/SEND_FAILED
    · 등급이 '매수 검토 가능'(검증 통과) → stage=precursor, 검증 통과 사전 신호로 **즉시 발송**
    · 그 밖(전진검증 중·실험 후보·매수 부적합) → stage=precursor, SHADOW_ONLY(발송 없음)

    `cond` = `rec_cond_forecast.conditional_forecast` 결과(그 종목·그 조건의 과거 청산 버킷).
    주어지면 본문의 예상 상승폭·확률·도달 시간이 전략 평균 대신 **그 버킷 값**으로 바뀌고,
    발송 시점 스냅숏에도 무엇을 기준으로 적었는지 함께 고정된다.
    """
    now = int(now or now_epoch())
    cfg = cfg or load_config()
    items = items or {}
    tier = stage_tier or tier
    if sender is not None:                 # 시험·회차 단위 주입(운영은 싱글턴 발송자)
        _SENDER.update(init=True, tg=sender, note="given")
    snd, snd_note = ((sender, "given") if sender is not None else get_sender(cfg))
    ensure_schema(con)
    out = dict(rec_id=rec_id, market=market, symbol=symbol, tier=tier, stage=None,
               state=None, sent=False, block=None)
    key = "rec|%s" % rec_id
    prev = con.execute("SELECT stage, send_state, server_ts, message_id FROM surge_event"
                       " WHERE event_key=?", (key,)).fetchone()
    rank = {"SHADOW_ONLY": 0, "RATE_LIMITED": 1, "GATE_BLOCKED": 2, "SEND_FAILED": 3,
            "SUPERSEDED": 4, "SENT": 5}
    recv_ts = int(recv_ts) if recv_ts else None
    decision_ts = int(decision_ts or now)

    # ── 3단계: 매수 검토 (게이트 통과 후보)
    if gate_eligible or (gate is not None and gate.get("eligible")):
        stage = "buy_review"
        state = "SENT" if send_ok else ("SEND_FAILED" if send_block and
                                       str(send_block).startswith("send_failed") else "GATE_BLOCKED")
        if prev and rank.get(prev[1], 0) > rank.get(state, 0):
            return dict(out, kept=prev[1], stage=prev[0], state=prev[1])
        _insert_event(con, dict(
            event_key=key, market=market, symbol=str(symbol), symbol_name=symbol_name,
            stage=stage, origin="recommendation", ref_id=rec_id, first_ts=decision_ts,
            detected_ts=decision_ts, recv_ts=recv_ts, decision_ts=decision_ts,
            server_ts=int(server_ts) if server_ts else None, rise_window_basis="signal",
            observed_px=observed_px, n_hits=1, post_facto=0,
            lag_detect_sec=(decision_ts - recv_ts) if recv_ts else None,
            lag_total_sec=((int(server_ts) if server_ts else decision_ts) - recv_ts) if recv_ts else None,
            send_state=state, send_block=send_block, message_id=message_id,
            transition_of=None, state_notified=0, created_at=iso(now), updated_at=iso(now),
            detail_json=json.dumps(dict(zone=list(zone) if zone else None,
                                        valid_until=valid_until,
                                        downside_pct=items.get("downside_risk_pct"),
                                        send_block=send_block), ensure_ascii=False)))
        return dict(out, stage=stage, state=state, sent=state == "SENT", block=send_block)

    # ── 1단계: 급등 전조 (검증 통과 = '매수 검토 가능' / 미검증 참고 = 명시 승인된 미검증 등급)
    stage = "precursor"
    pcfg = cfg.get("precursor") or {}
    min_tiers = pcfg.get("min_tier") or ["매수 검토 가능"]
    verified = tier in min_tiers
    unv_tiers = pcfg.get("unverified_tiers") or ["전진검증 중", "실험 후보"]
    allow_unv = bool(pcfg.get("allow_unverified"))
    unv_at = int(pcfg.get("unverified_enabled_at") or 0)
    unverified = bool((not verified) and allow_unv and tier in unv_tiers
                      and (not unv_at or decision_ts >= unv_at))
    cond = cond if isinstance(cond, dict) else None
    cb = (cond or {}).get("bucket") or {}
    cond_rise = (cb.get("mfe_p50") if (cond and not cond.get("fallback")
                                       and cb.get("mfe_p50") is not None) else None)
    cond_prob = (cb.get("hit") if (cond and not cond.get("fallback")
                                  and cb.get("hit") is not None) else None)
    state, block, sent, msg_id, srv_ts = "SHADOW_ONLY", None, False, None, None
    # 발송 시점 스냅숏 — 본문에 적은 기준가·예상 상승폭·확률·검증 성적을 원장에 **그대로** 고정한다.
    #   `cond` 가 있으면 본문에 찍힌 값(조건 버킷)을, 없으면 기존 전략 전체 값을 넣는다.
    alert_snap = dict(
        unverified=bool(unverified), verified=bool(verified), base_px=observed_px,
        base_ts=int(decision_ts), strategy=items.get("strategy"),
        version=items.get("model_version"), tier=tier,
        tier_display=(grade_label(tier) or None),      # A232 — 본문에 찍은 이름(원장 tier 는 원본 보존)
        target_pct=items.get("sell_target_pct"), stop_pct=items.get("downside_risk_pct"),
        cost_bp=items.get("cost_bp"), horizon_sec=items.get("horizon_sec"),
        window_sec=_score_window_sec(items),
        exp_rise_pct=(cond_rise if cond_rise is not None else items.get("exp_rise_pct")),
        exp_rise_basis_n=(cb.get("n") if cond_rise is not None else items.get("exp_rise_basis_n")),
        exp_rise_state=items.get("pred_state"),
        exp_rise_scope=("cond_bucket" if cond_rise is not None
                        else ("strategy_fallback" if cond is not None else None)),
        exp_rise_strategy_pct=items.get("exp_rise_pct"),
        pred_prob=(cond_prob if cond_prob is not None else (stats or {}).get("hit")),
        pred_prob_basis=("cond_bucket_forward_win_rate" if cond_prob is not None
                         else "forward_win_rate"),
        pred_prob_n=(cb.get("hit_n") if cond_prob is not None else (stats or {}).get("n")),
        pred_prob_ci_low=(cb.get("hit_ci_low") if cond_prob is not None
                          else (stats or {}).get("hit_ci_low")),
        cond=(dict(version=cond.get("version"), level=cond.get("level"), dims=cond.get("dims"),
                   step=cond.get("step"), label=cond.get("label"), n=cb.get("n"),
                   n_sample=cond.get("n_sample"), fallback=bool(cond.get("fallback")),
                   mfe_p50=cb.get("mfe_p50"), hit=cb.get("hit"), hit_ci_low=cb.get("hit_ci_low"),
                   mean_pct=cb.get("mean_pct"), eta_min=cb.get("eta_min"), eta_n=cb.get("eta_n"),
                   signal_class=cond.get("signal_class"), cuts=cond.get("cuts"),
                   symbol_hist=cond.get("symbol_hist"), note=cond.get("note"))
             if cond is not None else None),
        mean_pct=(stats or {}).get("mean"), ci_low=(stats or {}).get("ci_low"),
        ci_high=(stats or {}).get("ci_high"), downside_pct=items.get("downside_risk_pct"),
        text=None, sent_at=None)
    if not cfg.get("enabled") or not pcfg.get("enabled", True) or \
            not (cfg.get("markets", {}).get(market) or {}).get("enabled"):
        state, block = "DISABLED", "설정 꺼짐"
    elif not (verified or unverified):
        if allow_unv and tier in unv_tiers and unv_at and decision_ts < unv_at:
            state, block = ("SHADOW_ONLY", "미검증 발송 적용 전 판단(%s < %s)"
                            % (iso(decision_ts), iso(unv_at)))
        elif allow_unv and tier not in unv_tiers:
            state, block = "SHADOW_ONLY", "미검증 발송 대상 등급 아님(%s)" % tier
        else:
            state, block = "SHADOW_ONLY", "미검증 등급 %s" % tier
    else:
        # 같은 종목 쿨다운 → 같은 사건의 같은 단계 중복 발송 금지(검증·미검증 공유)
        cool = int(pcfg.get("cooldown_sec") or 3600)
        dup = con.execute(
            "SELECT event_key, decision_ts FROM surge_event WHERE market=? AND symbol=?"
            " AND stage='precursor' AND send_state='SENT' AND decision_ts>=?"
            " ORDER BY decision_ts DESC LIMIT 1", (market, str(symbol), decision_ts - cool)).fetchone()
        if dup:
            state, block = "DUPLICATE", "같은 종목 전조 %s 발송(쿨다운 %d초)" % (hhmmss(dup[1]), cool)
        else:
            day_start = _day_start(now)
            n_round = _sent_count(con, market, "precursor", now - 300)
            n_day = _sent_count(con, market, "precursor", day_start)
            # 2.5.1: 설정 0 이하 = 무제한(None) → 한도 검사를 건너뛰고 그대로 발송한다.
            max_round = _cap(pcfg.get("max_per_round"), 2)
            max_day = _cap((pcfg.get("max_per_day") or {}).get(market), 12)
            if max_round is not None and n_round >= max_round:
                state, block = "RATE_LIMITED", "회차 한도 %d건" % max_round
            elif max_day is not None and n_day >= max_day:
                state, block = "RATE_LIMITED", "일일 한도 %d건" % max_day
            else:
                sender_now = snd
                if sender_now is None:
                    state, block = "SEND_FAILED", "발송자 없음:%s" % (snd_note or "-")
                else:
                    # A139: 전체 본문은 그대로 만들고(추격 금지·근거·유효시간·검증 성적 모두 포함),
                    #   compact_v1 이면 4줄을 보낸다. 전체 본문은 detail_json.alert.text_full 에 보존.
                    kw_pre = dict(
                        market=market, symbol=symbol, name=symbol_name,
                        version=(items.get("model_version") or "-"), tier=tier,
                        rationale=rationale, horizon_label=items.get("horizon_label"),
                        valid_until=valid_until, observed_px=observed_px, decided_at=decision_ts,
                        eta_range=items.get("eta_range"),
                        n_forward=(stats or {}).get("n"), unverified=unverified, zone=zone,
                        exp_rise_pct=items.get("exp_rise_pct"),
                        exp_rise_n=items.get("exp_rise_basis_n"),
                        target_pct=items.get("sell_target_pct"),
                        hit_rate=(stats or {}).get("hit"), hit_n=(stats or {}).get("n"),
                        hit_ci_low=(stats or {}).get("hit_ci_low"),
                        mean_pct=(stats or {}).get("mean"), ci_low=(stats or {}).get("ci_low"),
                        ci_high=(stats or {}).get("ci_high"),
                        downside_pct=items.get("downside_risk_pct"),
                        model_prob=(items.get("model_prob")
                                    if items.get("model_prob_state") == "measured" else None),
                        cond=cond, gate=gate, target=items.get("target"))
                    text_full = build_precursor_message(**kw_pre)
                    text = text_full
                    if compact_enabled(cfg):
                        try:
                            text = compact_precursor_text(
                                market=market, symbol=symbol, name=symbol_name,
                                version=(items.get("model_version") or "-"), tier=tier,
                                decided_at=decision_ts, observed_px=observed_px,
                                unverified=unverified, exp_rise_pct=items.get("exp_rise_pct"),
                                exp_rise_n=items.get("exp_rise_basis_n"),
                                hit_rate=(stats or {}).get("hit"), hit_n=(stats or {}).get("n"),
                                hit_ci_low=(stats or {}).get("hit_ci_low"),
                                mean_pct=(stats or {}).get("mean"),
                                eta_range=items.get("eta_range"),
                                n_forward=(stats or {}).get("n"),
                                model_prob=(items.get("model_prob")
                                            if items.get("model_prob_state") == "measured" else None),
                                cond=cond, gate=gate, target=items.get("target"))
                        except Exception:                  # 압축 실패 → 전체 본문으로 폴백
                            text = text_full
                    ok, msg_id, srv_ts, err = _send(sender_now, text, [{"rec_id": rec_id,
                                                                      "symbol": symbol,
                                                                      "track": market}])
                    if ok:
                        state, sent = "SENT", True
                        alert_snap.update(text=text[:1500], text_full=text_full[:4000],
                                          sent_at=iso(srv_ts or now))
                        # 발송 시도·메시지↔추천 연결을 원장에 남긴다(이후 추적의 입구).
                        _record_send_links(con, rec_id=rec_id, market=market, symbol=symbol,
                                           at_ep=(srv_ts or now), ok=True, message_id=msg_id,
                                           text=text, unverified=unverified)
                        con.execute("UPDATE surge_event SET send_state='SUPERSEDED', updated_at=?"
                                    " WHERE event_key=? AND stage='precursor' AND send_state='SHADOW_ONLY'",
                                    (iso(now), key))
                    else:
                        state, block = "SEND_FAILED", err
                        _record_send_links(con, rec_id=rec_id, market=market, symbol=symbol,
                                           at_ep=now, ok=False, message_id=None, text=None,
                                           unverified=unverified, error=err)
    if prev and rank.get(prev[1], 0) > rank.get(state, 0):
        return dict(out, kept=prev[1], stage=prev[0], state=prev[1])
    _insert_event(con, dict(
        event_key=key, market=market, symbol=str(symbol), symbol_name=symbol_name,
        stage=stage, origin="recommendation", ref_id=rec_id, first_ts=decision_ts,
        detected_ts=decision_ts, recv_ts=recv_ts, decision_ts=decision_ts,
        server_ts=srv_ts, rise_window_basis="signal", observed_px=observed_px, n_hits=1,
        post_facto=0,
        lag_detect_sec=(decision_ts - recv_ts) if recv_ts else None,
        lag_total_sec=((srv_ts or decision_ts) - recv_ts) if recv_ts else None,
        send_state=state, send_block=block, message_id=msg_id, transition_of=None,
        state_notified=0, created_at=iso(now), updated_at=iso(now),
        detail_json=json.dumps(dict(zone=list(zone) if zone else None, valid_until=valid_until,
                                    horizon=items.get("horizon_label"),
                                    rationale=str(rationale or "")[:300],
                                    downside_pct=items.get("downside_risk_pct"),
                                    gate_failing=(gate or {}).get("failing"),
                                    alert=alert_snap), ensure_ascii=False)))
    # 발송 시점 예측값을 불변 원장에 고정(예측 성능 평가의 입력). 실패해도 발송은 그대로 진행.
    _forecast_ledger_hook(alert=alert_snap, rec_id=rec_id, market=market, symbol=symbol,
                          symbol_name=symbol_name, strategy=items.get("strategy"),
                          decision_ts=decision_ts, event_key=key, send_state=state, tier=tier)
    return dict(out, stage=stage, state=state, sent=sent, block=block,
                server_ts=srv_ts, message_id=msg_id)


def _forecast_ledger_hook(*, alert, rec_id, market, symbol, symbol_name, strategy, decision_ts,
                          event_key, send_state, tier):
    """발송 시점 예측값을 **변경 불가능 원장**(research/forecast_ledger.py)에 고정한다.

    왜: `exp_rise_pct`·`pred_prob` 가 본문에 찍혔다고 예측이 검증된 것은 아니다. 발송 스냅숏과
    같은 값을 append-only 원장(해시 사슬)에 남겨, 나중에 값이 바뀌지 않았음을 확인하고
    `research/forecast_eval.py` 가 실제 결과와 대조할 수 있게 한다.
    **어떤 경우에도 예외를 올리지 않는다** — 원장 쓰기 실패가 발송·rec_live.db 기록을 깨면 안 된다.
    """
    try:
        import forecast_ledger as FLE
        FLE.hook_precursor(alert, rec_id=rec_id, market=market, symbol=str(symbol),
                           symbol_name=symbol_name, strategy=strategy, decision_ts=decision_ts,
                           event_key=event_key, send_state=send_state, tier=tier)
    except Exception as exc:  # noqa: BLE001
        try:
            print("[forecast_ledger] hook skip: %s:%s" % (type(exc).__name__, exc), file=sys.stderr)
        except Exception:
            pass


def find_precursor(con, market, symbol, before_ts, max_age_sec=6 * 3600):
    """[급등 전조] 가 최근에 나갔는지 — 상태 변경 1회 알림의 근거.

    콜백 회차는 자기 DB 에 추천 원장이 없으므로, `REC_SURGE_MAIN_DB`(정규 회차 원장)를
    **읽기 전용**으로 한 번 더 본다(A139 — 전조→진행 상태 변경 알림을 잃지 않는다).
    """
    sql = ("SELECT event_key, decision_ts FROM surge_event WHERE market=? AND symbol=?"
           " AND stage='precursor' AND send_state='SENT' AND decision_ts BETWEEN ? AND ?"
           " ORDER BY decision_ts DESC LIMIT 1")
    args = (market, str(symbol), int(before_ts - max_age_sec), int(before_ts))
    row = con.execute(sql, args).fetchone()
    if row is not None:
        return row
    main = os.environ.get("REC_SURGE_MAIN_DB")
    if not main or not Path(main).exists():
        return None
    try:
        mc = sqlite3.connect("file:%s?mode=ro" % main, uri=True, timeout=3)
    except sqlite3.Error:
        return None
    try:
        mc.execute("PRAGMA query_only=ON")
        return mc.execute(sql, args).fetchone()
    except sqlite3.Error:
        return None
    finally:
        mc.close()


def _main_db_sent_recent(market, symbol, detected_ts, merge_sec):
    """정규 회차 원장에 같은 사건의 SENT 가 있는가 — 콜백 원장이 상실돼도 중복을 막는 최후 방벽."""
    main = os.environ.get("REC_SURGE_MAIN_DB")
    if not main or not Path(main).exists():
        return None
    try:
        mc = sqlite3.connect("file:%s?mode=ro" % main, uri=True, timeout=3)
    except sqlite3.Error:
        return None
    try:
        mc.execute("PRAGMA query_only=ON")
        return mc.execute(
            "SELECT event_key, detected_ts FROM surge_event WHERE market=? AND symbol=?"
            " AND stage='ongoing' AND send_state='SENT' AND detected_ts BETWEEN ? AND ?"
            " ORDER BY detected_ts DESC LIMIT 1",
            (market, str(symbol), int(detected_ts) - int(merge_sec), int(detected_ts) + 60)
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        mc.close()


def _entries(market, since_ep):
    """수집기 급등 기록 → 표준 항목. (항목, 파일 나이 초, 오류)"""
    path = SURGE_FILES[market]
    if not path.exists():
        return [], None, "surge_file_missing"
    doc = load_json(path, None)
    if not isinstance(doc, dict):
        return [], None, "surge_file_unreadable"
    raw = doc.get("surges") or []
    age = None
    try:
        age = max(0, now_epoch() - int(path.stat().st_mtime))
    except OSError:
        pass
    out = []
    for r in raw:
        if not isinstance(r, dict):
            continue
        ep = parse_ts(r.get("detected_at"))
        if not ep or ep <= (since_ep or 0):
            continue
        if market == "UP":
            sym = r.get("market") or r.get("symbol")
        elif market == "KR":
            sym = r.get("code") or r.get("symbol")
        else:
            sym = r.get("symbol")
        if not sym:
            continue
        out.append(dict(symbol=str(sym), name=r.get("name"), entry=r, detected_ts=ep,
                        jump_pct=_ctx_num(r.get("jump_pct_since_prev")),
                        jump_raw=r.get("jump_pct_since_prev"),
                        prev_px=r.get("prev_price"), cur_px=r.get("cur_price"),
                        recv_ts=_safe_epoch(r.get("recv_ts"))))
    out.sort(key=lambda x: (x["detected_ts"], x["symbol"]))
    return out, age, None


# ───────────────────────────────────────────────── stage 2: 급등 진행 중
# ── A139 ④ 수집 완료 즉시 판정(callback) 연결 ─────────────────────────────────────
#  왜 별도 원장인가: 예약 check 샌드박스는 **자기 state/ 밖이 읽기 전용**이다(2026-12-06 실측).
#  수집기 액션은 자기 state/ 에만 쓸 수 있으므로, 콜백은 자기 DB(`surge_callback.db`)에 보내고
#  정규 회차(🚀 액션)가 그 SENT 행을 **읽기 전용으로 가져와**(멱등) 같은 사건을 다시 보내지 않는다.
#  두 경로의 판정·발송 구간은 수집기 state/ 의 잠금 파일 하나로 직렬화한다(동시 발송 0).
CALLBACK_DEFAULT_LOCK = (ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
                         / "surge_callback.lock")
CALLBACK_DEFAULT_DB = (ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
                       / "surge_callback.db")


def _callback_conf(cfg):
    return (cfg or {}).get("callback") or {}


def _callback_markets(cfg):
    raw = _callback_conf(cfg).get("markets") or ("UP",)
    return tuple(m for m in raw if m in MARKETS) or ("UP",)


def _callback_db_path():
    """콜백 원장 경로 — 정규 회차에서는 환경변수로 받는다(읽기 전용으로만 연다)."""
    for p in (os.environ.get("REC_SURGE_CALLBACK_DB"), CALLBACK_DEFAULT_DB):
        if p and Path(p).exists():
            return Path(p)
    return None


def _callback_lock_path():
    for p in (os.environ.get("REC_SURGE_CALLBACK_LOCK"), CALLBACK_DEFAULT_LOCK):
        if p:
            return Path(p)
    return None


def acquire_send_lock(path=None, timeout=0.0, create=True):
    """판정·발송 구간 직렬화 — 수집기 state/ 의 잠금 파일(flock).

    파일이 없으면 콜백(쓰기 가능한 쪽)이 만든다. 정규 회차는 읽기 전용으로 열어도 flock 은 된다.
    반환: 잠긴 파일 객체(성공) / None(잠금 없음·시간 초과·권한 없음 — 호출부가 안전하게 포기한다).
    """
    import fcntl
    path = Path(path or _callback_lock_path() or CALLBACK_DEFAULT_LOCK)
    deadline = time.monotonic() + max(0.0, float(timeout or 0))
    mode = "a+" if create else "r"
    while True:
        try:
            fh = open(path, mode)
        except OSError:
            return None
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except OSError:
            fh.close()
        if time.monotonic() >= deadline:
            return None
        time.sleep(0.05)


def release_send_lock(fh):
    if not fh:
        return
    try:
        import fcntl
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except Exception:
        pass
    try:
        fh.close()
    except Exception:
        pass


def _import_callback_events(con, market, now, max_age_sec=3600):
    """콜백이 이미 보낸 SENT 사건을 정규 원장으로 **멱등** 이관한다(A139).

    · 콜백 DB 는 `mode=ro` 로만 연다 — 두 프로세스가 같은 파일을 쓰지 않는다.
    · event_key 가 원장에 이미 있으면 건너뛰고 SENT 행은 그대로 둔다(_insert_event 가 보호).
    · 실패해도 회차를 깨지 않는다 — 사유를 돌려주고 호출부가 회차 요약에 적는다.
    반환: (이관 건수, 오류 문자열 또는 None)
    """
    path = _callback_db_path()
    if not path:
        return 0, None
    try:
        cb = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
    except sqlite3.Error as exc:
        return 0, "callback_db_open:%s" % type(exc).__name__
    try:
        cb.execute("PRAGMA query_only=ON")
        rows = cb.execute(
            "SELECT %s FROM surge_event WHERE market=? AND stage='ongoing'"
            " AND send_state='SENT' AND detected_ts>=?" % ",".join(EVENT_COLS),
            (market, int(now) - int(max_age_sec))).fetchall()
    except sqlite3.Error as exc:
        return 0, "callback_db_read:%s" % type(exc).__name__
    finally:
        cb.close()
    n = 0
    for row in rows:
        d = dict(zip(EVENT_COLS, row))
        if con.execute("SELECT 1 FROM surge_event WHERE event_key=?", (d["event_key"],)).fetchone():
            continue
        try:
            dj = json.loads(d.get("detail_json") or "{}")
            if not isinstance(dj, dict):
                dj = {}
        except ValueError:
            dj = {}
        dj["imported_from"] = "callback"
        dj["imported_at"] = iso(now)
        d["detail_json"] = json.dumps(dj, ensure_ascii=False)
        try:
            if _insert_event(con, d):
                n += 1
        except sqlite3.Error:
            continue
    return n, None


def _row_imported_from_callback(con, event_key):
    """그 원장 행이 콜백이 보낸 것인가 — 정규 회차가 '중복'으로 잘못 세지 않게 구분한다."""
    try:
        raw = con.execute("SELECT detail_json FROM surge_event WHERE event_key=?",
                          (event_key,)).fetchone()
        if not raw or not raw[0]:
            return False
        dj = json.loads(raw[0])
        return isinstance(dj, dict) and dj.get("imported_from") == "callback"
    except (sqlite3.Error, ValueError):
        return False


def ongoing_pass(con, *, now=None, cfg=None, budget_sec=8.0, sender=None, verbose=False,
                 callback=False):
    """1회 스캔 — 기존 급등 기준 충족 + 진행 관측 → `[급등 진행 중]` 즉시 발송.

    `callback=True` 는 수집 완료 직후 호출되는 경로다(A139 ④): 시장은 `callback.markets`(기본 UP)만
    보고, 가격 경로 추적은 이번 회차에서 생략하며(다음 정규 회차가 한다), 발송 원장에
    `delivered_by='callback'` 을 남긴다. 실패해도 예외를 올리지 않는다(회차 보호).
    """
    t0 = time.monotonic()
    now = int(now or now_epoch())
    cfg = cfg or load_config()
    ocfg = cfg.get("ongoing") or {}
    # 2.10.0: 발송만 끄는 스위치(정욱님 #44378). 0/None/미설정 = 종전과 동일하게 발송한다.
    mute_ongoing = bool(ocfg.get("mute_send"))
    delivered_by = "callback" if callback else "round"
    markets = tuple((cfg.get("callback") or {}).get("markets") or ("UP",)) if callback else MARKETS
    markets = tuple(m for m in markets if m in MARKETS) or ("UP",)
    ensure_schema(con)
    out = dict(version=VERSION, at=iso(now), enabled=bool(cfg.get("enabled")), markets={},
               sent=0, post_facto=0, duplicate=0, rate_limited=0, failed=0, disabled=0,
               muted=0, muted_send=bool((cfg.get("ongoing") or {}).get("mute_send")),
               continuation_unverified=0, transitions=0, mode_note=None, events=[],
               callback=bool(callback), delivered_by=delivered_by)
    if sender is None:
        sender, out["mode_note"] = get_sender(cfg)
    else:
        out["mode_note"] = "given"
    quotes_left = int(((cfg.get("callback") or {}).get("max_quote_per_round")
                       if callback else cfg.get("max_quote_per_round")) or 4)
    # ── 동시 발송 방지(A139 ④): 콜백과 정규 회차는 같은 잠금 파일로 판정·발송 구간을 직렬화한다.
    #   정규 회차는 읽기 전용으로 연다(샌드박스가 수집기 state/ 에 쓸 수 없다). 잠금 파일이
    #   아직 없으면(콜백 미가동) 종전과 동일하게 진행한다.
    lock_path = _callback_lock_path()
    lock_fh = acquire_send_lock(lock_path, timeout=(2.0 if callback else 3.0),
                                create=bool(callback))
    if lock_fh is None and lock_path is not None and Path(lock_path).exists():
        out["lock"] = "busy(다른 판정 발송 중)"
        out["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
        return out
    if lock_fh is not None:
        out["lock"] = "held"
    for market in markets:
        mcfg = (cfg.get("markets") or {}).get(market) or {}
        mres = dict(enabled=bool(mcfg.get("enabled")), n_raw=0, n_new=0, n_sent=0,
                    n_post_facto=0, n_duplicate=0, n_rate_limited=0, n_failed=0, n_disabled=0,
                    n_muted=0, n_continuation_unverified=0, n_transition=0, file_age_sec=None, error=None,
                    events=[])
        out["markets"][market] = mres
        # A139 ④: 콜백이 이미 보낸 사건을 이 원장으로 멱등 이관한다(정규 회차는 UP 만).
        if not callback and market in _callback_markets(cfg):
            n_imp, imp_err = _import_callback_events(con, market, now)
            if n_imp:
                mres["n_callback_imported"] = n_imp
                out["callback_imported"] = int(out.get("callback_imported") or 0) + n_imp
            if imp_err:
                mres["callback_import_error"] = imp_err
        cur = _cursor_get(con, market)
        if cur is None:
            # 첫 회차 = 기준선. 과거 기록을 지금 알림처럼 터뜨리지 않는다.
            ents, age, err = _entries(market, max(0, now - int(cfg.get("lookback_sec") or 3600)))
            mres["file_age_sec"] = age
            if err:
                mres["error"] = err
            _cursor_set(con, market, now, note="baseline_seed(기존 기록 %d건은 미발송)" % len(ents))
            mres["baseline_entries_skipped"] = len(ents)
            continue
        ents, age, err = _entries(market, cur)
        mres["file_age_sec"] = age
        if err:
            mres["error"] = err
            ents = []                    # 기록 파일이 없거나 깨졌어도 1분봉 스캔은 계속한다
        # ── 보완 입력: 1분봉 DB 직접 스캔(#22346). 수집기 기록이 섰어도 감지가 끊기지 않는다.
        bcfg = cfg.get("bar_scan") or {}
        bar_ents = []
        if bcfg.get("enabled", True):
            bcur = _bar_cursor_get(con, market)
            bsince = (now - int(bcfg.get("first_lookback_sec") or 6 * 3600)) \
                if bcur is None else int(bcur)
            bsince = int(max(bsince, now - int(bcfg.get("max_lookback_sec") or 7 * 86400)))
            bar_ents, binfo = scan_bars_direct(market, since_ep=bsince, now=now, cfg=cfg,
                                               verbose=verbose)
            mres["bar_scan"] = binfo
            if binfo.get("error"):
                mres["bar_scan_error"] = binfo["error"]
            _scan_round_put(con, market, now, binfo)   # 회차별 연결 상태(04시 보고 근거)
        if bar_ents:
            ents, n_bar_added = merge_bar_entries(
                ents, bar_ents, tol_sec=int(bcfg.get("merge_tol_sec") or 600))
            mres["n_bar_added"] = n_bar_added
        mres["n_raw"] = len(ents)
        sent_this_round = 0
        # 2.5.1: 설정 0 이하 = 무제한(None) — 전조·진행 중 모두 같은 규약이다.
        max_round = _cap(ocfg.get("max_per_round"), 3)
        max_day = _cap((ocfg.get("max_per_day") or {}).get(market), 30)
        sent_today = _sent_count(con, market, "ongoing", _day_start(now))
        processed_max = 0                 # 이번에 실제로 판정한 최대 시각(예산 소진 시 되짚기 위해)
        for ent in ents:
            if time.monotonic() - t0 >= budget_sec:
                mres["budget_exhausted"] = True
                break
            processed_max = max(processed_max, int(ent["detected_ts"]))
            symbol = ent["symbol"]
            jump = _ctx_num(ent.get("jump_pct"))
            if jump is None:
                # GAP-T1/ GAP-M1: 급등률이 깨진 엔트리는 원장(merge 기준)을 오염시키지 않도록 사건으로 만들지 않고,
                #   회차 요약 + `surge_skipped.jsonl` 에 사유를 남긴다(조용히 사라지지 않는다).
                mres["n_invalid_entry"] = int(mres.get("n_invalid_entry") or 0) + 1
                rec = dict(at=iso(now), market=market, symbol=symbol,
                           detected_ts=ent["detected_ts"], reason="jump_invalid",
                           raw=ent.get("jump_raw"))
                out.setdefault("skipped", []).append(rec)
                try:
                    WORK.mkdir(parents=True, exist_ok=True)
                    with open(WORK / "surge_skipped.jsonl", "a", encoding="utf-8") as fh:
                        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                except OSError:
                    pass
                continue
            if jump < float(mcfg.get("min_jump_pct") or 5.0):
                continue
            window_raw = ent["entry"].get("gap_sec")
            _w = _safe_int(window_raw)
            if window_raw is not None and _w is None:
                # 측정 창이 깨진 엔트리 — '5분'으로 단정해 발송하지 않는다(측정 구간 날조 금지).
                mres["n_invalid_entry"] = int(mres.get("n_invalid_entry") or 0) + 1
                rec = dict(at=iso(now), market=market, symbol=symbol,
                           detected_ts=ent["detected_ts"], reason="window_invalid",
                           raw=window_raw)
                out.setdefault("skipped", []).append(rec)
                try:
                    WORK.mkdir(parents=True, exist_ok=True)
                    with open(WORK / "surge_skipped.jsonl", "a", encoding="utf-8") as fh:
                        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                except OSError:
                    pass
                continue
            last = con.execute(
                "SELECT event_key, detected_ts FROM surge_event WHERE market=? AND symbol=?"
                " AND stage='ongoing' ORDER BY detected_ts DESC LIMIT 1",
                (market, symbol)).fetchone()
            if last and (ent["detected_ts"] - int(last[1] or 0)) <= int(ocfg.get("merge_sec") or 1800):
                # 같은 상승 사건 — 반복 발송하지 않고, 반복은 surge_repeat 에 별개 보존(SENT 기준가는 동결).
                if _row_imported_from_callback(con, last[0]):
                    # 콜백이 이미 보낸 사건 — 정규 회차는 기록만 하고 '중복'으로 세지 않는다.
                    mres["n_callback_dedup"] = int(mres.get("n_callback_dedup") or 0) + 1
                    continue
                _repeat_and_merge(con, last[0], ent, jump, now)
                mres["n_duplicate"] += 1
                out["duplicate"] += 1
                continue
            if callback and last is None:
                # 최후 방벽: 정규 회차 원장이 같은 사건을 이미 보냈으면 다시 보내지 않는다
                #   (콜백 DB 를 잃거나 이관이 늦은 경우에도 중복 0).
                hit = _main_db_sent_recent(market, symbol, ent["detected_ts"],
                                           int(ocfg.get("merge_sec") or 1800))
                if hit:
                    mres["n_main_dedup"] = int(mres.get("n_main_dedup") or 0) + 1
                    out["duplicate"] += 1
                    continue
            mres["n_new"] += 1
            window = ent["entry"].get("gap_sec")
            basis = ent.get("basis") or "snapshot_gap"
            window = _safe_int(window)
            if not window or window <= 0:
                window = int(ocfg["scan_interval_sec"].get(market) or 300)
                basis = "scan_interval"
            if ent.get("source") == "bar_scan":
                basis = "bar_scan_5m"
            window = max(60, min(int(window), 4 * 3600))
            first_ts = ent["detected_ts"] - window
            # 판정은 그 봉을 실제로 찾아낸 뒤에 일어난다 — 회차 시작(now)보다 늦을 수 있으므로
            #   탐지 시각보다 앞서지 않게 맞춘다(5단 시각이 음수 지연이 되지 않도록).
            decision_ts = max(int(now), _safe_int(ent.get("detect_ts")) or now)
            actionable = int(ocfg["actionable_sec"].get(market) or 900)
            lag_detect = max(0, decision_ts - ent["detected_ts"])
            recv_ev = _safe_int(ent.get("recv_ts"))
            post = (decision_ts - first_ts) > actionable
            post_reason = None
            if post:
                post_reason = ("상승 시작 추정 %s → 판정 %s (%d초 > 대응가능 %d초)"
                               % (hhmmss(first_ts), hhmmss(decision_ts),
                                  decision_ts - first_ts, actionable))
            # 1분봉 직접 감지: 봉이 늦게 도착했으면 그 자체가 대응 불가 사유다(bar_receipts 최초 수신).
            if not post and recv_ev and (decision_ts - recv_ev) > actionable:
                post = True
                post_reason = ("봉 최초 수신 %s → 판정 %s (%d초 > 대응가능 %d초)"
                               % (hhmmss(recv_ev), hhmmss(decision_ts),
                                  decision_ts - recv_ev, actionable))
            name = _name(market, symbol, ent.get("name"))
            ctx = surge_context(market, ent["entry"], detected_ts=ent["detected_ts"], now=now)
            ctx_meta = surge_context_detail(market, ent["entry"], detected_ts=ent["detected_ts"])
            caution = caution_detail(market, jump, window)            # ── 5단 시각(2.2.0 / #22455) — 같은 사건 ID(event_key)에 그대로 묶어 남긴다.
            #   ①기준 충족(봉 확정 = bar_ts+60 / 수집기 기록 시각) ②봉 최초 수신(bar_receipts)
            #   ③탐지(회차 스캔 완료) ④현재가 재확인 ⑤텔레그램 서버 접수
            bar_ts = _safe_int(ent.get("bar_ts"))
            trigger_ts = (bar_ts + 60) if bar_ts is not None else int(ent["detected_ts"])
            receipt_ts = recv_ev if recv_ev else None
            detect_ts = _safe_int(ent.get("detect_ts")) or decision_ts

            # ── 한도 판정은 관측보다 먼저 — 관측을 건너뛴 이유를 '지속 미확인'으로 숨기지 않는다.
            #    (회차·일일 한도 = 설정값, 0 이하면 `_cap` → None = 무제한 / 현재가 조회 예산은 별도)
            cap_block = None
            if not _under_cap(sent_this_round, max_round):
                cap_block = "회차 한도 %d건" % max_round
            elif not _under_cap(sent_today, max_day):
                cap_block = "일일 한도 %d건" % max_day
            elif quotes_left <= 0:
                cap_block = "회당 현재가 조회 예산 소진(max_quote_per_round %s)" % \
                    (cfg.get("max_quote_per_round") or 4)
            # ── 진행 관측(현재도 이어지는가) — 사후 감지가 아니고 보낼 수 있을 때만 조회
            obs = None
            if (not post and not cap_block and cfg.get("enabled") and mres["enabled"]):
                quotes_left -= 1
                o = observe_now(market, [symbol]) or {}
                if symbol in o:
                    obs = o[symbol]
                else:
                    obs = observe_from_bars(market, symbol,
                                            int(ocfg.get("continuation_max_age_sec") or 600))
            continuing = False
            obs_state = "missing"
            block_reason = None            # 가격·같은 스냅숏 사유(시간 사유와 분리)
            block_order = None
            px_f = None
            same_price = False
            continuity_basis = None
            obs_ep = _obs_epoch(obs[1]) if obs else None
            det_ep = _obs_epoch(ent["detected_ts"])
            if obs:
                px, ts, obasis = obs
                # DOT01 보완: 관측 시각이 급등 관측보다 앞서면(역순) '지금도 이어진다'는 근거가 아니다.
                obs_state = obs_time_status(ts, ent["detected_ts"], decision_ts, obasis,
                                            int(ocfg.get("continuation_max_age_sec") or 600))
                floor = float(ocfg.get("continuation_floor_ratio") or 0.99)
                keep = float(ocfg.get("continuation_min_gain_ratio") or 0.5)
                prev_px = ent.get("prev_px")
                px_f = _obs_price(px)
                cur_ref = _obs_price(ent.get("cur_px"))
                prev_ref = _obs_price(prev_px)
                # 2.6.0 GAP-L1: 가격 이상을 '관측 시각 형식 오류'로 적지 않도록 사유를 나눈다.
                if px_f is None:
                    block_reason = "price_obs"
                    block_order = px
                elif cur_ref is None:
                    block_reason = "price_ref"
                    block_order = ent.get("cur_px")
                elif prev_px is not None and prev_ref is None:
                    block_reason = "price_prev"
                    block_order = prev_px
                if block_reason:
                    obs_state = "invalid"
                else:
                    # 같은 가격을 다시 본 것이 **새 시세**인지 구분한다(alert_utility 계약: 같은 가격·같은 시각만으로는
                    # 지속을 주장할 수 없다). 봉 라벨 소스는 라벨+60초를 관측 시각으로 본다.
                    same_price = abs(px_f - cur_ref) <= max(1e-12, abs(cur_ref) * 1e-9)
                    bar_like = str(obasis) in ("1m_bar", "naver_minute")
                    obs_eff = (obs_ep + 60) if (bar_like and obs_ep is not None) else obs_ep
                    same_snapshot = bool(same_price and obs_eff is not None and det_ep is not None
                                         and obs_eff <= det_ep)
                    gain_ok = (prev_px is None or (prev_ref is not None and px_f is not None
                               and px_f >= prev_ref * (1 + (jump / 100.0) * keep)))
                    block_same = bool(ocfg.get("block_same_snapshot", True))   # 미설정 시에도 차단(승인 #30656)
                    same_blocked = bool(same_snapshot and block_same)
                    continuing = (obs_state == "ok" and not same_blocked
                                  and px_f >= cur_ref * floor and gain_ok)
                    if continuing:
                        continuity_basis = ("same_snapshot_allowed" if same_snapshot else
                                            ("new_price" if not same_price else "same_price_later"))
                    elif obs_state == "ok":
                        if same_blocked:
                            block_reason = "same_snapshot"
                        elif px_f < cur_ref * floor:
                            block_reason = "below_floor"
                            block_order = (fmt_px(px_f), fmt_px(cur_ref), floor)
                        elif not gain_ok:
                            block_reason = "gain_low"
                            block_order = (fmt_px(px_f), fmt_px(prev_ref))

            confirmed_current = (obs_ep is not None and det_ep is not None and obs_ep > det_ep)
            trans = find_precursor(con, market, symbol, decision_ts) if (obs and continuing and confirmed_current) else None
            transition_of = None
            if trans:
                notified = con.execute(
                    "SELECT 1 FROM surge_event WHERE transition_of=? AND send_state='SENT'",
                    (trans[0],)).fetchone()
                transition_of = None if notified else trans[0]

            state, block, message_id, server_ts, text, text_full = None, None, None, None, None, None
            if obs and continuing:
                peak_px, peak_ts = peak_since(market, symbol, ent["detected_ts"], obs[1])
                kwargs_ongoing = dict(
                    market=market, symbol=symbol, name=name, jump_pct=jump,
                    prev_px=ent.get("prev_px"), cur_px=ent.get("cur_px"),
                    detected_ts=ent["detected_ts"], rise_window_sec=window, rise_basis=basis,
                    obs_ts=obs[1], obs_px=obs[0], obs_basis=obs[2], context=ctx,
                    transition_from=(trans[1] if transition_of else None),
                    continuity_basis=continuity_basis,
                    decision_ts=decision_ts, peak_px=peak_px, peak_ts=peak_ts)
                # A139: 전체 본문(추격 금지 1줄 포함)은 그대로 만들고, compact_v1 일 때만 4줄을 보낸다.
                #  전체 본문은 detail_json.text_full 에 보존한다(추격 금지 문구는 내부 기록에만 남는다).
                text_full = build_ongoing_message(**kwargs_ongoing)
                text = text_full
                if compact_enabled(cfg):
                    try:
                        ckw = dict(kwargs_ongoing)
                        ckw.pop("context", None)
                        text = compact_ongoing_text(**ckw)
                    except Exception:                      # 압축 실패 → 전체 본문으로 폴백(발송은 계속)
                        text = text_full
            if not cfg.get("enabled") or not mres["enabled"]:
                state, block = "DISABLED", "설정 꺼짐(enabled=false)"
                mres["n_disabled"] += 1
                out["disabled"] += 1
            elif post and not ocfg.get("send_post_facto"):
                state, block = "POST_FACTO", post_reason
                mres["n_post_facto"] += 1
                out["post_facto"] += 1
            elif cap_block:
                state, block = "RATE_LIMITED", cap_block
                mres["n_rate_limited"] += 1
                out["rate_limited"] += 1
            elif not (obs and continuing):
                state = "CONTINUATION_UNVERIFIED"
                block = _continuation_block(obs, obs_state, ent["detected_ts"], decision_ts,
                                            reason=block_reason, order=block_order)
                mres["n_continuation_unverified"] += 1
                out["continuation_unverified"] += 1
            elif mute_ongoing:
                # 2.10.0(정욱님 #44378) — 사후 관측 알림은 **발송만** 하지 않는다. 분류(사후·지속 미확인·중복·
                #   한도)는 위에서 종전과 똑같이 마쳤으므로 여기까지 온 것은 '보냈을 건'이다. 원장에는 MUTED 로
                #   남겨 04시가 '뮤트 몇 건'을 숨기지 않고 셀 수 있게 한다(발송·서버 접수 없음).
                state = "MUTED"
                block = "텔레그램 발송 꺼짐(관측 알림 뮤트 — 원장에는 기록)"
                mres["n_muted"] += 1
                out["muted"] += 1
            elif sender is None:
                state, block = "SEND_FAILED", "발송자 없음:%s" % (out["mode_note"] or "-")
                mres["n_failed"] += 1
                out["failed"] += 1
            else:
                ok, message_id, server_ts, err = _send(
                    sender, text, [{"symbol": symbol, "track": market}])
                if ok:
                    state = "SENT"
                    sent_this_round += 1
                    sent_today += 1
                    mres["n_sent"] += 1
                    out["sent"] += 1
                    if transition_of:
                        mres["n_transition"] += 1
                        out["transitions"] += 1
                else:
                    state, block = "SEND_FAILED", err
                    mres["n_failed"] += 1
                    out["failed"] += 1
            key = "%s|%s|%d" % (market, symbol, ent["detected_ts"] // 60)
            obs_px_out = _obs_price(obs[0]) if obs else None
            obs_ts_out = _obs_epoch(obs[1]) if obs else None
            obs_basis_out = (str(obs[2])[:32] if obs else None)
            recheck_ts = obs_ts_out
            tg_ts = int(server_ts) if (state == "SENT" and server_ts) else None
            sent_price = obs_px_out

            def _lag(a, b):
                try:
                    return int(b) - int(a) if (a is not None and b is not None) else None
                except (TypeError, ValueError, OverflowError):
                    return None

            ts5 = dict(
                trigger_ts=trigger_ts, bar_ts=(int(bar_ts) if bar_ts is not None else None),
                bar_receipt_ts=receipt_ts, detect_ts=detect_ts, recheck_ts=recheck_ts,
                tg_accepted_ts=tg_ts, sent_price=sent_price, recheck_status=obs_state,
                lags=dict(trigger_to_receipt=_lag(trigger_ts, receipt_ts),
                          receipt_to_detect=_lag(receipt_ts, detect_ts),
                          detect_to_recheck=_lag(detect_ts, recheck_ts),
                          recheck_to_tg=_lag(recheck_ts, tg_ts),
                          detect_to_decision=_lag(detect_ts, decision_ts),
                          trigger_to_decision=_lag(trigger_ts, decision_ts),
                          trigger_to_tg=_lag(trigger_ts, tg_ts)),
                missing=dict(
                    bar_receipt_ts=(None if receipt_ts else (
                        "bar_receipts 에 해당 봉 없음" if ent.get("source") == "bar_scan"
                        else "수집기 기록 경로 — 봉 수신 시각 미제공")),
                    recheck_ts=(None if recheck_ts else (
                        "관측 실패(현재가 확인 안 됨)" if state == "CONTINUATION_UNVERIFIED"
                        else "발송 불가 판정(%s) — 재확인 생략" % state)),
                    tg_accepted_ts=(None if tg_ts else "발송 없음(%s)" % state)))
            _insert_event(con, dict(
                event_key=key, market=market, symbol=symbol, symbol_name=name, stage="ongoing",
                origin=("bar_scan" if ent.get("source") == "bar_scan" else "surge_pattern"),
                ref_id=None, first_ts=first_ts,
                detected_ts=ent["detected_ts"], recv_ts=int(recv_ev or ent["detected_ts"]),
                decision_ts=decision_ts, server_ts=server_ts, rise_window_sec=window,
                rise_window_basis=basis, jump_pct=jump, prev_px=ent.get("prev_px"),
                observed_px=ent.get("cur_px"),
                obs_now_px=obs_px_out, obs_now_ts=obs_ts_out,
                obs_basis=obs_basis_out, n_hits=1, post_facto=1 if post else 0,
                post_facto_reason=post_reason, lag_detect_sec=lag_detect,
                lag_total_sec=((server_ts or decision_ts) - first_ts),
                send_state=state, send_block=block, message_id=message_id,
                transition_of=transition_of, state_notified=1 if (transition_of and state == "SENT") else 0,
                created_at=iso(now), updated_at=iso(now),
                detail_json=json.dumps(dict(window=window, basis=basis, actionable_sec=actionable,
                                            continuing=bool(obs and continuing), context=ctx,
                                            obs_time_status=obs_state,
                                            current_after_detection=bool(confirmed_current and continuing),
                                            source=(ent.get("source") or "surge_file"),
                                            bar_ts=bar_ts,
                                            turnover_krw=ent.get("turnover_krw"),
                                            ts5=ts5,
                                            observation=dict(
                                                kind="retrospective", prediction=None,
                                                window_sec=window, price_ts_known=False,
                                                continuity_basis=continuity_basis,
                                                same_price=bool(same_price),
                                                recheck_delay_sec=(recheck_ts - ent["detected_ts"])
                                                if recheck_ts is not None else None,
                                                block_reason=block_reason,
                                                contract="alert_utility/v1.0.0",
                                                route="observation_alert(비예측)"),
                                            caution=caution,
                                            context_meta=ctx_meta,
                                            not_sent_class=(None if state == "SENT" else
                                                            ("POST_FACTO" if state == "POST_FACTO" else
                                                             "CONTINUATION_UNVERIFIED" if state == "CONTINUATION_UNVERIFIED"
                                                             else "DUPLICATE" if state == "DUPLICATE" else "기타")),
                                            recv_lag_sec=((recv_ev - _safe_int(ent.get("bar_ts")))
                                                          if (recv_ev and _safe_int(ent.get("bar_ts")))
                                                          else None),
                                            text=text, text_full=text_full,
                                            delivered_by=delivered_by), ensure_ascii=False)))
            ev = dict(event_key=key, symbol=symbol, name=name, jump_pct=jump, state=state,
                      post_facto=bool(post), transition=bool(transition_of),
                      source=(ent.get("source") or "surge_file"),
                      server_ts=server_ts, lag_total_sec=(server_ts or decision_ts) - first_ts,
                      block=block)
            mres["events"].append(ev)
            out["events"].append(dict(market=market, **ev))
            if verbose:
                print("  [%s] %s %s %s %s" % (market, symbol, fmt_jump(jump), state, block or ""))
        if ents and processed_max:
            _cursor_set(con, market, processed_max,
                        note="%d건 처리(%d 신규·%d 중복%s)" % (
                            len(ents), mres["n_new"], mres["n_duplicate"],
                            " · 예산 소진" if mres.get("budget_exhausted") else ""))
        if bar_ents:
            # 예산을 다 썼으면 판정한 시각까지만 커서를 옮긴다(다음 회차에 나머지를 집는다).
            bar_max = max(int(e["detected_ts"]) for e in bar_ents)
            bar_to = bar_max if not mres.get("budget_exhausted") else max(processed_max or 0, 0)
            if bar_to:
                _bar_cursor_set(con, market, bar_to,
                                note="1분봉 스캔 %d건(%d 보탬)" % (len(bar_ents),
                                                              mres.get("n_bar_added") or 0))
        elif bcfg.get("enabled", True):
            _bs = mres.get("bar_scan") or {}
            if not _bs.get("error") and not _bs.get("truncated"):
                # 사건이 없는 회차에도 커서를 now-grace 로 두어 스캔 창을 짧게 유지한다.
                grace = int(bcfg.get("idle_grace_sec") or 1800)
                _bar_cursor_set(con, market, max(0, now - grace),
                                note="1분봉 스캔 0건(창 %ds 유지)" % grace)
    out["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    release_send_lock(lock_fh)
    for market in markets:
        m = out["markets"][market]
        m["not_sent"] = dict(post_facto=int(m.get("n_post_facto") or 0),
                             continuation_unverified=int(m.get("n_continuation_unverified") or 0),
                             duplicate=int(m.get("n_duplicate") or 0),
                             muted=int(m.get("n_muted") or 0),
                             other=(int(m.get("n_rate_limited") or 0)
                                    + int(m.get("n_failed") or 0)
                                    + int(m.get("n_disabled") or 0)
                                    + int(m.get("n_muted") or 0)))
        _round_stat_put(con, market, now, m)      # 0건 회차도 남긴다(회차 수·4분류 집계의 분모)
    # 발송(관측) 시점 가격 이후 5·15·30분 경로 — 실패해도 회차를 깨지 않는다.
    #   (callback 회차는 생략한다: 정규 회차가 같은 일을 하고, 수집 직후 예산을 아껴야 한다)
    if callback:
        out["paths"] = dict(skipped="callback_round")
        release_send_lock(lock_fh)
        return out
    try:
        out["paths"] = track_paths(con, now=now, cfg=cfg, verbose=verbose)
    except Exception as exc:                       # noqa: BLE001
        out["paths"] = dict(error="%s:%s" % (type(exc).__name__, exc))
    return out


# ─────────────────────────────────────────────────────────────── 04시 집계
def _q(vals, pct):
    if not vals:
        return None
    vals = sorted(vals)
    i = min(len(vals) - 1, max(0, int(round((len(vals) - 1) * pct))))
    return vals[i]


def _stage_stats(con, lo_ep, hi_ep):
    """5단 시각 지연(기준 충족→봉 수신→탐지→현재가 재확인→TG 접수) — 사건 ID 별 `detail_json.ts5`.

    2.2.0 이전 행은 ts5 가 없다 → 원장 열(detected_ts·recv_ts·obs_now_ts·server_ts)로 대체하고
    대체한 행 수를 `n_legacy` 로 따로 센다(섮어서 '기록됐다'고 하지 않는다).
    """
    keys = ("trigger_to_receipt", "receipt_to_detect", "detect_to_recheck", "recheck_to_tg",
            "trigger_to_decision", "trigger_to_tg")
    out = {m: dict(n=0, n_ts5=0, n_legacy=0, n_receipt=0, n_recheck=0, n_tg=0,
                   lags={k: [] for k in keys}) for m in MARKETS}
    try:
        rows = con.execute(
            "SELECT market, send_state, detected_ts, recv_ts, obs_now_ts, server_ts, detail_json,"
            " decision_ts FROM surge_event WHERE stage='ongoing'"
            " AND detected_ts>=? AND detected_ts<?",
            (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error as exc:
        return None, "%s:%s" % (type(exc).__name__, exc)
    for market, state, det, recv, obs_ts, srv, dj, dec in rows:
        d = out.get(market)
        if d is None:
            continue
        d["n"] += 1
        ts5, _dj = None, None
        if dj:
            try:
                _dj = json.loads(dj) or {}
                ts5 = _dj.get("ts5")
            except (TypeError, ValueError):
                _dj, ts5 = None, None
        if isinstance(ts5, dict):
            lags = ts5.get("lags") or {}
            v = dict((k, lags.get(k)) for k in keys)
            d["n_ts5"] += 1
            if ts5.get("bar_receipt_ts"):
                d["n_receipt"] += 1
            if ts5.get("recheck_ts"):
                d["n_recheck"] += 1
            if ts5.get("tg_accepted_ts"):
                d["n_tg"] += 1
        else:                                   # 2.2.0 이전 행 — 원장 열로 대체
            d["n_legacy"] += 1
            # 2.2.0 이전 행의 '기준 충족'은 그 행이 기록한 봉의 마감(bar_ts+60)이다.
            #   detected_ts 는 같은 사건의 뒤 봉으로 밀릴 수 있어(병합) 그대로 쓰면 음수 지연이 난다.
            _bar_ts = (_dj or {}).get("bar_ts")
            trg = (int(_bar_ts) + 60) if _bar_ts else (int(det) if det else None)
            v = dict(trigger_to_receipt=((int(recv) - trg) if (trg and recv) else None),
                     receipt_to_detect=None, detect_to_recheck=None,
                     recheck_to_tg=None,
                     trigger_to_decision=((int(dec) - trg) if (trg and dec) else None),
                     trigger_to_tg=((int(srv) - trg) if (trg and srv and state == "SENT") else None))
            if recv:
                d["n_receipt"] += 1
            if obs_ts:
                d["n_recheck"] += 1
            if srv:
                d["n_tg"] += 1
        for k in keys:
            val = v.get(k)
            if val is not None and 0 <= int(val) < 7 * 86400:
                d["lags"][k].append(int(val))
    for m in MARKETS:
        for k in keys:
            d = out[m]["lags"][k]
            out[m].setdefault("p50", {})[k] = _q(d, 0.5)
            out[m].setdefault("max", {})[k] = max(d) if d else None
        out[m]["p50"]["n_measured"] = len(out[m]["lags"]["trigger_to_receipt"])
    return out, None


def _path_stats(con, lo_ep, hi_ep, cap=12):
    """발송(관측) 시점 가격 이후 5·15·30분 경로 — `surge_path` 집계."""
    out = {m: dict(n_rows=0, n_events=0, n_sent_events=0, ret={}, mfe={}, base_kinds={},
                   events=[]) for m in MARKETS}
    try:
        rows = con.execute(
            "SELECT e.event_key, e.market, e.symbol, e.symbol_name, e.send_state, p.horizon_sec,"
            " p.base_px, p.base_kind, p.ret_pct, p.mfe_pct"
            " FROM surge_path p JOIN surge_event e ON e.event_key=p.event_key"
            " WHERE e.detected_ts>=? AND e.detected_ts<?", (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error as exc:
        return None, "%s:%s" % (type(exc).__name__, exc)
    by_ev = {}
    for ekey, market, symbol, name, state, h, base_px, base_kind, ret, mfe in rows:
        d = out.get(market)
        if d is None:
            continue
        d["n_rows"] += 1
        d["base_kinds"][base_kind] = d["base_kinds"].get(base_kind, 0) + 1
        if ret is not None:
            d["ret"].setdefault(int(h), []).append(float(ret))
        if mfe is not None:
            d["mfe"].setdefault(int(h), []).append(float(mfe))
        ev = by_ev.setdefault(ekey, dict(market=market, symbol=symbol, name=name, state=state,
                                         base_px=base_px, base_kind=base_kind, rets={}, mfe=None))
        ev["rets"][int(h)] = ret
        if mfe is not None and (ev["mfe"] is None or mfe > ev["mfe"]):
            ev["mfe"] = mfe
    for m in MARKETS:
        d = out[m]
        d["ret_p50"] = dict((h, _q(v, 0.5)) for h, v in d.pop("ret", {}).items())
        d["mfe_p50"] = dict((h, _q(v, 0.5)) for h, v in d.pop("mfe", {}).items())
    for ev in by_ev.values():
        d = out[ev["market"]]
        d["n_events"] += 1
        if ev["state"] == "SENT":
            d["n_sent_events"] += 1
    out_list = sorted(by_ev.items(), key=lambda kv: kv[0])[-cap:]
    for market in MARKETS:
        out[market]["events"] = [dict(event_key=k, **v) for k, v in out_list if v["market"] == market]
    return out, None


def _scan_stats(con, lo_ep, hi_ep):
    """회차별 봉 스캔 연결 상태 — 시장별 마지막 회차 + 기간 내 성공/스킵/오류 회차 수."""
    out = {}
    try:
        rows = con.execute(
            "SELECT market, round_ts, ok, skipped, read_mode, symbols, bars, n_raw, elapsed_ms, error"
            " FROM surge_scan_round ORDER BY round_ts DESC LIMIT 400").fetchall()
    except sqlite3.Error:
        return out
    per = {}
    for market, rts, ok, skipped, mode, syms, bars, nraw, ms, err in rows:
        per.setdefault(market, []).append(dict(ts=int(rts), ok=int(ok or 0), skipped=skipped,
                                               mode=mode, symbols=int(syms or 0),
                                               bars=int(bars or 0), n_raw=int(nraw or 0),
                                               ms=ms, err=err))
    for market, lst in per.items():
        inwin = [r for r in lst if int(lo_ep) <= r["ts"] < int(hi_ep) + 1]
        base = (inwin or lst)[0]                # lst 는 round_ts 내림차순
        out[market] = dict(
            last_at=iso(base["ts"]), ok=bool(base["ok"]), skipped=base["skipped"],
            read_mode=base["mode"], symbols=base["symbols"], bars=base["bars"],
            n_raw=base["n_raw"], elapsed_ms=base["ms"], error=base["err"],
            rounds=len(inwin), ok_rounds=sum(1 for r in inwin if r["ok"]),
            skip_rounds=sum(1 for r in inwin if r["skipped"]),
            error_rounds=sum(1 for r in inwin if r["err"]),
            last_in_window=(iso(inwin[0]["ts"]) if inwin else None),
            stale=(not inwin))
    return out


def _precursor_split(con, lo_ep, hi_ep):
    """전조 발송을 **검증 통과 / 미검증 참고**로 나눈다(detail_json.alert.unverified 기준)."""
    out = {m: dict(sent=0, sent_verified=0, sent_unverified=0) for m in MARKETS}
    try:
        rows = con.execute(
            "SELECT market, detail_json FROM surge_event WHERE stage='precursor'"
            " AND send_state='SENT' AND detected_ts>=? AND detected_ts<?",
            (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        return None
    for market, dj in rows:
        d = out.get(market)
        if d is None:
            continue
        d["sent"] += 1
        unv = False
        try:
            unv = bool((json.loads(dj or "{}").get("alert") or {}).get("unverified"))
        except (TypeError, ValueError):
            unv = False
        d["sent_unverified" if unv else "sent_verified"] += 1
    return out


def precursor_monitor(con, *, lo_ep, hi_ep, cap=8):
    """발송한 전조(검증·미검증 참고) 건의 **이후 추적·채점 연결** 상태(읽기 전용).

    새 채점 기준을 만들지 않고, 같은 rec_id 로 이미 쌓이는 원장을 그대로 이어 읽는다.
      · 발송 시점 값: `surge_event.detail_json.alert`(기준가·예상 상승폭·확률·검증 성적)
      · 목표 도달·1분봉 경로: `shadow_handoff`(rec_shadow_score: hit_target·hit_stop·max/min/end)
      · 비용차감 손익: `outcome`(realized_pct·win, 원장 청산 연결) · `surge_path`(5·15·30분)
    표가 없거나(첫 회차 전) 읽기가 실패하면 0건으로 돈다(예외 없음).
    """
    out = {m: dict(sent=0, sent_verified=0, sent_unverified=0, scored=0, pending=0,
                   target_hit=0, stop_hit=0, exp_rise_hit=0, n_outcome=0, n_path=0,
                   mfe_p50=None, end_pct_p50=None, realized_p50=None, events=[]) for m in MARKETS}
    try:
        rows = con.execute(
            "SELECT event_key, market, symbol, symbol_name, ref_id, decision_ts, detail_json"
            " FROM surge_event WHERE stage='precursor' AND send_state='SENT'"
            " AND decision_ts>=? AND decision_ts<? ORDER BY decision_ts DESC",
            (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error as exc:
        return None, "%s:%s" % (type(exc).__name__, exc)
    recs = {}
    for ekey, market, symbol, name, rid, dec_ts, dj in rows:
        d = out.get(market)
        if d is None or not rid:
            continue
        d["sent"] += 1
        try:
            alert = (json.loads(dj or "{}").get("alert") or {})
        except (TypeError, ValueError):
            alert = {}
        if alert.get("unverified"):
            d["sent_unverified"] += 1
        else:
            d["sent_verified"] += 1
        recs.setdefault(rid, dict(event_key=ekey, market=market, symbol=symbol, name=name,
                                  decision_ts=int(dec_ts or 0), alert=alert))
    if not recs:
        out["totals"] = dict(sent=0, sent_unverified=0, scored=0, pending=0, target_hit=0,
                             stop_hit=0, exp_rise_hit=0, n_outcome=0, n_path=0)
        out["note"] = "발송한 전조 0건 — 이후 채점 연결 없음"
        return out, None
    keys = list(recs)
    sh, oc, pc = {}, {}, {}
    for i in range(0, len(keys), 200):
        chunk = keys[i:i + 200]
        marks = ",".join("?" * len(chunk))
        try:
            for rid, st, mx, mn, end, ht, hs in con.execute(
                    "SELECT rec_id, state, max_pct, min_pct, end_pct, hit_target, hit_stop"
                    " FROM shadow_handoff WHERE rec_id IN (%s)" % marks, chunk).fetchall():
                sh[rid] = dict(state=st, max_pct=mx, min_pct=mn, end_pct=end,
                               hit_target=ht, hit_stop=hs)
        except sqlite3.Error:
            pass
        try:
            for rid, real, win in con.execute(
                    "SELECT rec_id, realized_pct, win FROM outcome WHERE rec_id IN (%s)" % marks,
                    chunk).fetchall():
                oc[rid] = dict(realized_pct=real, win=win)
        except sqlite3.Error:
            pass
        try:
            for rid, n in con.execute(
                    "SELECT substr(event_key, 5), COUNT(*) FROM surge_path"
                    " WHERE substr(event_key, 1, 4)='rec|' AND substr(event_key, 5) IN (%s)"
                    " GROUP BY event_key" % marks, chunk).fetchall():
                pc[rid] = int(n or 0)
        except sqlite3.Error:
            pass
    for rid, ev in recs.items():
        d = out[ev["market"]]
        s, o, npath = sh.get(rid), oc.get(rid), pc.get(rid, 0)
        d["n_path"] += npath
        if o and isinstance(o.get("realized_pct"), (int, float)):
            d["n_outcome"] += 1
        if s:
            if s.get("state") == "SCORED":
                d["scored"] += 1
                if s.get("hit_target") == 1:
                    d["target_hit"] += 1
                if s.get("hit_stop") == 1:
                    d["stop_hit"] += 1
                er = ev["alert"].get("exp_rise_pct")
                if isinstance(er, (int, float)) and isinstance(s.get("max_pct"), (int, float)) \
                        and float(s["max_pct"]) >= float(er):
                    d["exp_rise_hit"] += 1
            elif s.get("state") == "PENDING":
                d["pending"] += 1
    for m in MARKETS:
        d = out[m]
        scored = [sh[r]["max_pct"] for r in sh if r in recs and recs[r]["market"] == m
                  and sh[r].get("state") == "SCORED" and isinstance(sh[r].get("max_pct"), (int, float))]
        ends = [sh[r]["end_pct"] for r in sh if r in recs and recs[r]["market"] == m
                and sh[r].get("state") == "SCORED" and isinstance(sh[r].get("end_pct"), (int, float))]
        reals = [oc[r]["realized_pct"] for r in oc if r in recs and recs[r]["market"] == m
                 and isinstance(oc[r].get("realized_pct"), (int, float))]
        d["mfe_p50"] = _q(scored, 0.5)
        d["end_pct_p50"] = _q(ends, 0.5)
        d["realized_p50"] = _q(reals, 0.5)
        evs = [r for r in recs if recs[r]["market"] == m][:cap]
        d["events"] = [dict(rec_id=r, symbol=recs[r]["symbol"], name=recs[r]["name"],
                            decision_ts=int(recs[r]["decision_ts"]),
                            unverified=bool(recs[r]["alert"].get("unverified")),
                            base_px=recs[r]["alert"].get("base_px"),
                            exp_rise_pct=recs[r]["alert"].get("exp_rise_pct"),
                            pred_prob=recs[r]["alert"].get("pred_prob"),
                            scored=(sh.get(r) or {}).get("state"),
                            max_pct=(sh.get(r) or {}).get("max_pct"),
                            end_pct=(sh.get(r) or {}).get("end_pct"),
                            hit_target=(sh.get(r) or {}).get("hit_target"),
                            realized_pct=(oc.get(r) or {}).get("realized_pct"),
                            path_rows=pc.get(r, 0)) for r in evs]
    tot = dict(sent=sum(out[m]["sent"] for m in MARKETS),
               sent_unverified=sum(out[m]["sent_unverified"] for m in MARKETS),
               scored=sum(out[m]["scored"] for m in MARKETS),
               pending=sum(out[m]["pending"] for m in MARKETS),
               target_hit=sum(out[m]["target_hit"] for m in MARKETS),
               stop_hit=sum(out[m]["stop_hit"] for m in MARKETS),
               exp_rise_hit=sum(out[m]["exp_rise_hit"] for m in MARKETS),
               n_outcome=sum(out[m]["n_outcome"] for m in MARKETS),
               n_path=sum(out[m]["n_path"] for m in MARKETS))
    out["totals"] = tot
    out["note"] = ("발송한 전조는 같은 rec_id 의 shadow_handoff(1분봉 고저 목표 도달)·surge_path(5·15·30분)"
                   "·outcome(비용차감 청산 손익)로 계속 채점된다. exp_rise_hit = 구간 최대 상승이 발송 본문의"
                   " 예상 상승폭 이상에 닿은 수(n). 새 채점 기준이 아니라 기존 채점 원장의 연결 상태다.")
    return out, None


def _round_counts(con, lo_ep, hi_ep):
    """회차 단위 미발송 4분류 집계(중복 포함) — 원장에 행을 만들지 않는 중복도 여기서는 센다."""
    out = {m: dict(rounds=0, raw=0, new=0, sent=0, post_facto=0, continuation_unverified=0,
                   duplicate=0, other=0) for m in MARKETS}
    try:
        rows = con.execute(
            "SELECT market, COUNT(*), SUM(n_raw), SUM(n_new), SUM(n_sent), SUM(n_post_facto),"
            " SUM(n_continuation_unverified), SUM(n_duplicate), SUM(n_other)"
            " FROM surge_round_stat WHERE round_ts>=? AND round_ts<? GROUP BY market",
            (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error as exc:
        return None, "%s:%s" % (type(exc).__name__, exc)
    for market, nr, raw, new, sent, pf, cu, dup, other in rows:
        d = out.get(market)
        if d is None:
            continue
        d.update(rounds=int(nr or 0), raw=int(raw or 0), new=int(new or 0), sent=int(sent or 0),
                 post_facto=int(pf or 0), continuation_unverified=int(cu or 0),
                 duplicate=int(dup or 0), other=int(other or 0))
    return out, None


def summarize(con, *, lo_ep, hi_ep):
    """기간(lo~hi)의 **단계별** 발송·집계 — 04시 보고 본문/JSON 공용."""
    out = dict(version=VERSION, lo=iso(lo_ep), hi=iso(hi_ep), markets={}, totals={},
               reasons={k: 0 for k in REASON_LABEL})
    try:
        rows = con.execute(
            "SELECT market, stage, send_state, post_facto, COUNT(*), SUM(n_hits),"
            " SUM(CASE WHEN message_id IS NOT NULL THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN transition_of IS NOT NULL THEN 1 ELSE 0 END)"
            " FROM surge_event WHERE detected_ts>=? AND detected_ts<? GROUP BY 1,2,3,4",
            (int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, exc)
        return out
    for m in MARKETS:
        out["markets"][m] = dict(
            label=MARKET_LABEL[m],
            precursor=dict(sent=0, shadow=0, duplicate=0, rate_limited=0, failed=0, total=0),
            ongoing=dict(sent=0, post_facto=0, continuation_unverified=0, duplicate=0,
                         rate_limited=0, failed=0, transitions=0, raw=0, unique=0, muted=0),
            buy_review=dict(sent=0, gate_blocked=0, shadow=0),
            message_ids=0, reasons={}, lag_detect_p50_sec=None, lag_total_p50_sec=None,
            lag_total_max_sec=None, line=None)
    lag_detect, lag_total = {}, {}
    for market, stage, state, post, n, hits, mid, trans in rows:
        m = out["markets"].get(market)
        if m is None:
            continue
        n, hits = int(n or 0), int(hits or n)
        m["message_ids"] += int(mid or 0)
        m["reasons"][state] = m["reasons"].get(state, 0) + n
        out["reasons"][state] = out["reasons"].get(state, 0) + n
        if stage == "precursor":
            m["precursor"]["total"] += n
            if state == "SENT":
                m["precursor"]["sent"] += n
            elif state in ("SHADOW_ONLY", "SUPERSEDED"):
                m["precursor"]["shadow"] += n
            elif state == "DUPLICATE":
                m["precursor"]["duplicate"] += n
            elif state == "RATE_LIMITED":
                m["precursor"]["rate_limited"] += n
            elif state in ("SEND_FAILED", "DISABLED"):
                m["precursor"]["failed"] += n
        elif stage == "ongoing":
            g = m["ongoing"]
            g["unique"] += n
            g["raw"] += hits
            if state == "SENT":
                g["sent"] += n
                g["transitions"] += int(trans or 0)
            elif state == "POST_FACTO":
                g["post_facto"] += n
            elif state == "CONTINUATION_UNVERIFIED":
                g["continuation_unverified"] += n
            elif state == "DUPLICATE":
                g["duplicate"] += n
            elif state == "RATE_LIMITED":
                g["rate_limited"] += n
            elif state == "MUTED":
                g["muted"] += n
            elif state in ("SEND_FAILED", "DISABLED"):
                g["failed"] += n
        elif stage == "buy_review":
            b = m["buy_review"]
            if state == "SENT":
                b["sent"] += n
            elif state == "GATE_BLOCKED":
                b["gate_blocked"] += n
            else:
                b["shadow"] += n
    for col, bucket in (("lag_detect_sec", lag_detect), ("lag_total_sec", lag_total)):
        try:
            for mk, v in con.execute(
                    "SELECT market, %s FROM surge_event WHERE stage='ongoing'"
                    " AND detected_ts>=? AND detected_ts<?"
                    " AND %s IS NOT NULL AND %s>=0" % (col, col, col),
                    (int(lo_ep), int(hi_ep))).fetchall():
                if mk in out["markets"]:
                    bucket.setdefault(mk, []).append(int(v))
        except sqlite3.Error:
            pass
    for m in MARKETS:
        d = out["markets"][m]
        d["lag_detect_p50_sec"] = _q(lag_detect.get(m), 0.5)
        d["lag_total_p50_sec"] = _q(lag_total.get(m), 0.5)
        d["lag_total_max_sec"] = max(lag_total.get(m) or []) if lag_total.get(m) else None
    # 2.2.0(#22455): 5단 시각 지연 · 미발송 4분류 · 발송 이후 가격 경로 · 봉 스캔 연결 상태
    stages, _serr = _stage_stats(con, lo_ep, hi_ep)
    if _serr:
        out["stages_error"] = _serr
    paths, _perr = _path_stats(con, lo_ep, hi_ep)
    if _perr:
        out["path_error"] = _perr
    out["scan"] = _scan_stats(con, lo_ep, hi_ep)
    round_counts, _cerr = _round_counts(con, lo_ep, hi_ep)
    if _cerr:
        out["round_counts_error"] = _cerr
    out["round_counts"] = round_counts
    # 2.3.0(#22632·#22640): 미검증 참고 발송 분리 + 발송 건의 **이후 채점 연결** 상태
    pre = _precursor_split(con, lo_ep, hi_ep)
    if pre:
        out["precursor_split"] = pre
    mon, _monerr = precursor_monitor(con, lo_ep=lo_ep, hi_ep=hi_ep)
    if _monerr:
        out["monitor_error"] = _monerr
    out["precursor_monitor"] = mon
    out["stage_labels"] = dict(
        trigger="① 급등 기준 충족(봉 확정·수집기 기록)", receipt="② 봉 최초 수신",
        detect="③ 탐지(회차 스캔)", recheck="④ 현재가 재확인", tg="⑤ 텔레그램 서버 접수")
    for m in MARKETS:
        d = out["markets"][m]
        g = d["ongoing"]
        d["stages"] = (stages or {}).get(m)
        d["not_sent"] = dict(post_facto=g["post_facto"],
                             continuation_unverified=g["continuation_unverified"],
                             duplicate=g["duplicate"],
                             muted=g["muted"],
                             other=(g["rate_limited"] + g["failed"] + g["muted"]))
        d["path"] = (paths or {}).get(m)
        d["rounds"] = (round_counts or {}).get(m)
        d["precursor"]["monitor"] = (mon or {}).get(m)
        if pre and pre.get(m):
            d["precursor"]["sent_verified"] = pre[m]["sent_verified"]
            d["precursor"]["sent_unverified"] = pre[m]["sent_unverified"]
    out["non_send"] = {k: sum(out["markets"][m]["not_sent"][k] for m in MARKETS)
                       for k in ("post_facto", "continuation_unverified", "duplicate",
                                 "muted", "other")}
    out["paths_summary"] = dict(
        horizons=[300, 900, 1800],
        n_rows=sum((out["markets"][m]["path"] or {}).get("n_rows", 0) for m in MARKETS),
        n_events=sum((out["markets"][m]["path"] or {}).get("n_events", 0) for m in MARKETS),
        n_sent_events=sum((out["markets"][m]["path"] or {}).get("n_sent_events", 0) for m in MARKETS))
    for m in MARKETS:
        d = out["markets"][m]
        p, g, b = d["precursor"], d["ongoing"], d["buy_review"]
        ns = d["not_sent"]
        mon_m = d["precursor"].get("monitor") or {}
        mon_tail = ("" if not mon_m.get("sent") else
                    " · 전조 발송 채점 %d/%d건(목표 도달 %d·손절 %d)"
                    % (mon_m.get("scored", 0), mon_m.get("sent", 0),
                       mon_m.get("target_hit", 0), mon_m.get("stop_hit", 0)))
        d["line"] = ("%s — [급등 전조] 발송 %d건(검증 %d·미검증 참고 %d·원장만 %d·중복 %d·한도 %d·실패 %d)"
                     " · [급등 진행 중] 발송 %d건(고유 사건 %d/원천 %d·사후 수신 %d·지속 미확인 %d·중복 %d·기타 %d%s)"
                     " · [매수 검토] 발송 %d건(게이트 차단 %d)"
                     " · 상태변경 알림 %d건 · 감지→판정 p50 %s초%s"
                     % (MARKET_LABEL[m], p["sent"], p.get("sent_verified", p["sent"]),
                        p.get("sent_unverified", 0), p["shadow"], p["duplicate"],
                        p["rate_limited"], p["failed"], g["sent"], g["unique"], g["raw"],
                        ns["post_facto"], ns["continuation_unverified"], ns["duplicate"],
                        ns["other"], ("· 뮤트 %d건(발송 안 함)" % g["muted"]) if g.get("muted") else "",
                        b["sent"], b["gate_blocked"], g["transitions"],
                        "-" if d["lag_detect_p50_sec"] is None else d["lag_detect_p50_sec"],
                        mon_tail))
    t = out["totals"]
    for key in ("precursor", "ongoing", "buy_review"):
        t[key] = {k: sum(v for v in (out["markets"][m][key].get(k) for m in MARKETS)
                         if isinstance(v, (int, float)))
                  for k in out["markets"]["UP"][key]
                  if isinstance(out["markets"]["UP"][key].get(k), (int, float))}
    t["monitor"] = (mon or {}).get("totals") or dict(sent=0, scored=0, target_hit=0)
    t["post_facto"] = t["ongoing"]["post_facto"]
    t["shadow"] = t["precursor"]["shadow"] + t["buy_review"]["shadow"]
    t["lines"] = [out["markets"][m]["line"] for m in MARKETS]
    _dup_round = sum(((round_counts or {}).get(m) or {}).get("duplicate", 0) for m in MARKETS)
    t["duplicate_rounds"] = _dup_round
    t["headline"] = ("[급등 전조] %d건(미검증 참고 %d건) · [급등 진행 중] %d건 · [매수 검토] %d건 발송"
                     " · 사후 수신 %d건 · 상승 지속 미확인 %d건 · 중복 억제 %d건(회차 기준 %d건)"
                     " · 미검증 Shadow %d건"
                     % (t["precursor"]["sent"], t["precursor"].get("sent_unverified", 0),
                        t["ongoing"]["sent"], t["buy_review"]["sent"],
                        t["ongoing"]["post_facto"], t["ongoing"]["continuation_unverified"],
                        t["ongoing"]["duplicate"] + t["precursor"]["duplicate"], _dup_round,
                        t["shadow"]))
    out["note"] = ("단계 정의 — 전조=전략 기준(전진 n≥100·비용차감 CI하한>0) 충족 **연구 후보** 사전 신호"
                   "(본문 표시 `연구 후보 · 실매수 잠금` · 미통과 게이트 1줄 — A232), 진행 중=기존 +5% 기준 충족 +"
                   " 현재가 관측으로 지속 확인, 매수 검토=게이트 11조건(가격·체결가능·비용·하락위험·유효시간) 통과."
                   " 미발송은 **사후 수신(대응 시간 경과)·상승 지속 미확인·중복·기타(한도·실패·설정 꺼짐)** 로 구분하고,"
                   " 그 밖의 미검증 Shadow 는 전조 단계에서 따로 센다."
                   " 5단 시각은 기준 충족→봉 최초 수신→탐지→현재가 재확인→텔레그램 접수를 같은 사건 ID로 묶은 것이고,"
                   " 발송 이후 경로는 발송 시점 관측가(없으면 봉 확정가) 기준 5·15·30분 수익률과 최대 상승 여지(MFE)다."
                   " 미검증 참고 발송은 detail_json.alert 에 기준가·예상 상승폭·확률·검증 성적을 고정하고,"
                   " 같은 rec_id 의 shadow_handoff·outcome·surge_path 로 계속 채점한다.")
    return out


def resolve_db():
    """04시 보고가 읽을 DB — 실행 회차가 쓰는 state/rec_live.db 우선."""
    env = os.environ.get("REC_LIVE_DB")
    if env and Path(env).exists():
        return Path(env)
    act = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
    if act.exists():
        return act
    return ROOT / "research" / ".p84_track_b" / "rec_live.db"


def daily_summary(*, db_path=None, lo_ep=None, hi_ep=None, now=None):
    """외부(04시 보고)에서 부르는 진입점 — DB 를 읽기 전용으로 열어 집계만 돌려준다."""
    now = int(now or now_epoch())
    hi_ep = int(hi_ep or now)
    lo_ep = int(lo_ep or (hi_ep - 24 * 3600))
    path = Path(db_path or resolve_db())
    if not path.exists():
        return dict(version=VERSION, error="db_missing", db=str(path),
                    markets={m: dict(label=MARKET_LABEL[m],
                                     line="%s: 급등 집계 불가(원장 없음)" % MARKET_LABEL[m])
                             for m in MARKETS},
                    totals=dict(lines=[], headline="급등 집계 불가(원장 없음)"))
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    try:
        con.execute("PRAGMA query_only=ON")
        has = con.execute("SELECT name FROM sqlite_master WHERE name='surge_event'").fetchone()
        if not has:
            return dict(version=VERSION, db=str(path), error="surge_event_missing",
                        markets={m: dict(label=MARKET_LABEL[m],
                                         line="%s: 급등 알림 원장 없음(첫 회차 전)" % MARKET_LABEL[m])
                                 for m in MARKETS},
                        totals=dict(lines=[], headline="급등 알림 원장 없음(첫 회차 전)"))
        return summarize(con, lo_ep=lo_ep, hi_ep=hi_ep)
    finally:
        con.close()


def recent_events(con, limit=20):
    rows = con.execute(
        "SELECT market, symbol, symbol_name, stage, detected_ts, recv_ts, decision_ts, server_ts,"
        " jump_pct, post_facto, send_state, send_block, message_id, transition_of"
        " FROM surge_event ORDER BY detected_ts DESC LIMIT ?", (int(limit),)).fetchall()
    keys = ("market", "symbol", "name", "stage", "detected", "recv", "decision", "server",
            "jump_pct", "post_facto", "state", "block", "message_id", "transition_of")
    out = []
    for r in rows:
        d = dict(zip(keys, r))
        for k in ("detected", "recv", "decision", "server"):
            d[k] = iso(d[k]) if d[k] else None
        out.append(d)
    return out


# ─────────────────────────────────────────────────────────────── 회귀 시험
class _MockSender:
    """네트워크로 아무것도 내보내지 않는 발송자(telegram_reporter.Telegram.last 모양)."""

    def __init__(self, mock_dir):
        self.dir = Path(mock_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.sent = 0
        self.texts = []
        self.fail = False
        self.now_override = None          # 시험에서 가상 시각으로 고정
        self.last = {}

    def send(self, text, refs=None, kind="sendMessage"):
        stamp = datetime.fromtimestamp(self.now_override, KST) if self.now_override else datetime.now(KST)
        if self.fail:
            self.last = {"sent_at": None, "ok": False, "mock": True, "message_id": None,
                         "http_status": None, "error": "mock_failure"}
            return False
        self.sent += 1
        self.texts.append(text)
        self.last = {"sent_at": stamp.isoformat(timespec="seconds"),
                     "ok": True, "mock": True, "message_id": str(900000 + self.sent),
                     "http_status": "MOCK", "error": None}
        with open(self.dir / "mock_delivery.jsonl", "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"text": text, "refs": refs}, ensure_ascii=False) + "\n")
        return True


def selftest(tmpdir=None):
    """3단계 규격 모의 회귀 — 형식·중복·상태변경 1회·3단 시각·사후/Shadow·집계(네트워크 0)."""
    tmp = Path(tmpdir or (WORK / "surge_alert_test")) / ("run" + datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    tmp.mkdir(parents=True, exist_ok=True)
    checks = []

    def chk(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    global SURGE_FILES, DELIVERY_LEDGER, BARS_DB
    saved_files, saved_ledger, saved_bars_all = dict(SURGE_FILES), DELIVERY_LEDGER, dict(BARS_DB)
    con = sqlite3.connect(tmp / "t.db")
    con.executescript(SCHEMA)
    mock = _MockSender(tmp / "mock")
    now = int(time.time())
    cfg = load_config(Path("/nonexistent.json"))
    cfg["enabled"] = True
    cfg["markets"] = {m: dict(enabled=True, min_jump_pct=5.0) for m in MARKETS}
    real_observe = globals()["observe_now"]
    global_obs = {}
    # 모의 회귀가 **실제 예측 원장**을 오염시키지 않도록 경로를 임시로 돌린다(2026-12-01).
    saved_ledger_env = {k: os.environ.get(k) for k in
                        ("FORECAST_LEDGER_PATH", "FORECAST_LEDGER_ERROR_PATH")}
    os.environ["FORECAST_LEDGER_PATH"] = str(tmp / "forecast_ledger_test.jsonl")
    os.environ["FORECAST_LEDGER_ERROR_PATH"] = str(tmp / "forecast_ledger_errors_test.jsonl")
    # A139 callback 원장·잠금도 시험 경로로 격리한다(운영 콜백 DB 를 읽거나 잠그지 않는다).
    saved_ledger_env.update({k: os.environ.get(k) for k in
                             ("REC_SURGE_CALLBACK_DB", "REC_SURGE_CALLBACK_LOCK")})
    os.environ["REC_SURGE_CALLBACK_DB"] = str(tmp / "cb_none.db")
    os.environ["REC_SURGE_CALLBACK_LOCK"] = str(tmp / "cb.lock")

    def fake_observe(market, symbols, timeout=4.0):
        return {s: global_obs[s] for s in symbols if s in global_obs}

    try:
        files = {m: tmp / ("surge_%s.json" % m) for m in MARKETS}
        SURGE_FILES = files
        DELIVERY_LEDGER = tmp / "deliv.jsonl"
        # 1분봉 DB 도 시험용 빈 경로로 격리한다(운영 DB 읽기·같은 이벤트 간섭 금지).
        BARS_DB = {m: tmp / ("none_%s.db" % m) for m in MARKETS}
        globals()["observe_now"] = fake_observe
        # 절대 실제 텔레그램으로 나가지 않게 한다(발송자는 아래에서 모의로 주입).
        os.environ["REC_SURGE_ALERT_NO_SEND"] = "1"
        _SENDER.update(init=True, tg=mock, note="selftest_mock")
        for m in MARKETS:
            files[m].write_text(json.dumps({"surges": []}), encoding="utf-8")

        # 0) 기준선: 첫 회차는 아무것도 보내지 않는다
        old = dict(market="KRW-OLD", name="과거종목",
                   detected_at=datetime.fromtimestamp(now - 600, KST).isoformat(),
                   jump_pct_since_prev=6.0, prev_price=100.0, cur_price=106.0)
        files["UP"].write_text(json.dumps({"surges": [old]}, ensure_ascii=False), encoding="utf-8")
        mock.now_override = now
        r0 = ongoing_pass(con, now=now, cfg=cfg, sender=mock)
        chk("첫 회차는 기준선(과거 기록 미발송)", r0["sent"] == 0 and mock.sent == 0, r0["sent"])

        # 1) [급등 전조] — 검증 통과(매수 검토 가능) 사전 신호는 즉시 발송
        #    A232(2026-12-08 승인 #39788 Q1) — 실제 운영처럼 게이트 판정(failing)을 같이 넘긴다.
        _gkeys = ["version_approved", "market_enabled", "independent_forward_n",
                  "cost_adjusted_ci_low", "baseline_improvement", "cost_stress",
                  "latency_stress", "drawdown_ok", "price_valid", "freshness_ok",
                  "valid_window"]
        _fail = ["version_approved", "market_enabled", "baseline_improvement", "drawdown_ok"]
        gate = dict(eligible=False, failing=list(_fail),
                    checks={k: dict(ok=k not in _fail) for k in _gkeys})
        common = dict(market="UP", symbol="KRW-PRE", symbol_name="전조코인", tier="매수 검토 가능",
                      recv_ts=now - 40, decision_ts=now, observed_px=100.0,
                      valid_until=now + 900, rationale="60분 +1.4% · 당일위치 0.82",
                      items=dict(horizon_label="PT60M", downside_risk_pct=-2.0,
                                 model_version="UP_GEN3/V3.1"),
                      stats=dict(n=589), zone=(99.8, 100.2), cfg=cfg, gate=gate)
        mock.now_override = now
        a1 = alert_candidate(con, rec_id="recPRE1", sender=mock, **common)
        pre_msg = mock.texts[-1] if mock.texts else ""
        chk("[상승 연구 후보] 검증 통과 신호 즉시 발송", a1["sent"] and a1["stage"] == "precursor", a1)
        chk("[상승 연구 후보] 라벨·종목명(코드)",
            pre_msg.startswith("[상승 연구 후보] 전조코인 (KRW-PRE)"), pre_msg.splitlines()[0])
        chk("상승 연구 후보: 근거·목표 도달확률·시간 미검증·유효시간 표시(A245)",
            "근거:" in pre_msg and "목표 도달확률·시간 미검증" in pre_msg and "유효" in pre_msg,
            pre_msg.replace("\n", " / ")[:200])
        chk("A245: 이전 표제·미래확률 문구가 본문에 남아 있지 않다",
            "[급등 전조]" not in pre_msg and "예상 상승폭" not in pre_msg
            and "상승 예측 확률" not in pre_msg and "예상 시간 범위" not in pre_msg,
            pre_msg.replace("\n", " / ")[:300])
        # 1-b) A232: 검증 등급 표시를 '연구 후보 · 실매수 잠금' 으로 — 판정·원장 스키마는 그대로.
        chk("[전조] 표시 등급 = '연구 후보 · 실매수 잠금' ('매수 검토 가능' 본문 노출 0)",
            "연구 후보 · 실매수 잠금" in pre_msg and "매수 검토 가능" not in pre_msg, pre_msg)
        _pj = json.loads(con.execute("SELECT detail_json FROM surge_event WHERE ref_id='recPRE1'")
                         .fetchone()[0] or "{}")
        chk("[전조] 원장 등급·표시 이름 분리 보존(alert.tier 원본 + alert.tier_display)",
            (_pj.get("alert") or {}).get("tier") == "매수 검토 가능"
            and (_pj.get("alert") or {}).get("tier_display") == "연구 후보 · 실매수 잠금",
            {"tier": (_pj.get("alert") or {}).get("tier"),
             "tier_display": (_pj.get("alert") or {}).get("tier_display")})
        chk("[전조] 게이트 실패 목록 1줄(미통과 4개/11 · 한국어 명칭) 및 원장 기록",
            "미통과 조건 4개(11조건 중): 버전승인·시장개방·기준선개선·낙폭" in pre_msg
            and _pj.get("gate_failing") == _fail, pre_msg.replace("\n", " / ")[:300])
        chk("[전조] 게이트 실패여도 전조는 발송된다(발송 기준·3중 잠금 불변)",
            a1["sent"] and a1["stage"] == "precursor", a1)
        # 1-c) A232 단위: gate 가 없으면(미리보기) 미통과 줄을 만들지 않는다 — 모름 ≠ 실패 0.
        _nog = compact_precursor_text(market="UP", symbol="KRW-NOG", name="무게이트",
                                      version="UP_GEN3/V3.1", tier="매수 검토 가능",
                                      decided_at=now, observed_px=100.0)
        chk("[전조] gate 없으면 미통과 줄 생략(4줄 유지·표시 등급은 동일)",
            "미통과 조건" not in _nog and "연구 후보 · 실매수 잠금" in _nog
            and len(_nog.splitlines()) == 4, _nog)
        _cg = compact_precursor_text(market="UP", symbol="KRW-CG", name="게이트압축",
                                     version="UP_GEN3/V3.1", tier="매수 검토 가능",
                                     decided_at=now, observed_px=100.0, n_forward=571,
                                     mean_pct=0.34, gate=gate)
        chk("[전조] 4줄 압축 + 미통과 1줄 = 5줄(면책 줄은 마지막 유지)",
            len(_cg.splitlines()) == 5 and _cg.splitlines()[3].startswith("미통과 조건 4개")
            and _cg.splitlines()[4] == COMPACT_DISCLAIMER["precursor"], _cg)

        # 2) 미검증(전진검증 중) 신호는 발송 없이 원장만
        before = mock.sent
        a2 = alert_candidate(con, rec_id="recSHADOW1", sender=mock, **dict(
            common, symbol="KRW-SHADOW", symbol_name="미검증코인", tier="전진검증 중"))
        chk("미검증 신호 = 텔레그램 없이 원장만(SHADOW_ONLY)",
            a2["state"] == "SHADOW_ONLY" and mock.sent == before, a2)

        # 3) 같은 사건 같은 단계 중복 금지
        before = mock.sent
        a3 = alert_candidate(con, rec_id="recPRE2", sender=mock,
                             **dict(common, decision_ts=now + 60, recv_ts=now + 20))
        chk("[급등 전조] 같은 종목 재발송 금지(쿨다운)", a3["state"] == "DUPLICATE"
            and mock.sent == before, a3)

        # 4) [매수 검토] — 게이트 통과 시에만, 전조는 상위 단계로 대체
        gate = dict(eligible=True, failing=[])
        mock.now_override = now + 121
        a4 = alert_candidate(con, rec_id="recBUY1", sender=mock, **dict(
            common, symbol="KRW-BUY", symbol_name="매수코인", decision_ts=now + 120,
            recv_ts=now + 80, gate=gate, gate_eligible=True, send_ok=True,
            message_id="555", server_ts=now + 121))
        chk("[매수 검토] 게이트 통과 + 발송 성공 = SENT", a4["stage"] == "buy_review"
            and a4["state"] == "SENT", a4)
        b = con.execute("SELECT stage, send_state, server_ts, message_id FROM surge_event"
                        " WHERE ref_id='recBUY1'").fetchone()
        chk("[매수 검토] 3단 시각·message_id 기록", b and b[1] == "SENT" and b[2] == now + 121
            and b[3] == "555", b)

        # 5) [급등 진행 중] — 급등 기준 충족 + 현재 진행 관측 → 발송(전조→진행 상태 변경 1회)
        ent = dict(market="KRW-PRE", name="전조코인",
                   detected_at=datetime.fromtimestamp(now + 200, KST).isoformat(),
                   jump_pct_since_prev=7.5, prev_price=100.0, cur_price=107.5,
                   pre_chg_24h=12.0, cur_vol_억=88)
        files["UP"].write_text(json.dumps({"surges": [ent]}, ensure_ascii=False), encoding="utf-8")
        global_obs["KRW-PRE"] = (107.9, now + 240, "live_ticker")
        mock.now_override = now + 240
        r1 = ongoing_pass(con, now=now + 240, cfg=cfg, sender=mock)
        g_msg = mock.texts[-1] if mock.texts else ""
        grow = con.execute("SELECT stage, send_state, recv_ts, decision_ts, server_ts, transition_of,"
                           " state_notified, rise_window_sec, obs_now_px FROM surge_event"
                           " WHERE market='UP' AND symbol='KRW-PRE' AND stage='ongoing'").fetchone()
        chk("[급등 진행 중] 진행 관측 + 급등 기준 충족 → 즉시 발송", r1["sent"] == 1
            and grow and grow[1] == "SENT", {"sent": r1["sent"], "row": grow})
        chk("[급등 진행 중] 라벨·상승률·측정 구간·관측가·관측 시각",
            g_msg.startswith("[급등 진행 중] 전조코인 (KRW-PRE)") and "+7.50%" in g_msg
            and "측정 구간" in g_msg and "관측가" in g_msg and "현재" in g_msg,
            g_msg.replace("\n", " / ")[:260])
        chk("[급등 전조]→[급등 진행 중] 상태 변경 1회 알림", grow and grow[5] == "rec|recPRE1"
            and grow[6] == 1 and "전조→진행 확인" in g_msg, grow)
        chk("[급등 진행 중] 3단 시각 기록", grow and grow[2] and grow[3] and grow[4]
            and grow[4] >= grow[3], grow)
        # P107: 급등 직후 매수는 다음 60분 평균 마이너스 — 본문 1줄로 추격 금지·분할익절 참고를 적는다.
        # 2.7.0: 5분 창도 같은 크기 실측(n=89, CPOOL 감사 §5)이 있어 수치를 인용한다(종전 '판단보류').
        chk("[급등 진행 중] 5분 창 추격 안내 = 사후관측(CPOOL 감사 n=89 인용, P107 미인용)",
            "추격 매수 금지" in g_msg and "[사후관측]" in g_msg
            and "CPOOL 감사 OOS n=89" in g_msg and "5분 평균 -0.55%" in g_msg
            and "P107" not in g_msg and "[판단보류]" not in g_msg
            and "보유 중이면 분할익절 참고 · 미보유면 추격 금지" in g_msg
            and g_msg.count("⚠️") == 1
            and "※ 사후 관측 — 이미 발생한 변동" in g_msg and "매수 지시 아님" in g_msg,
            g_msg.splitlines()[-3:])
        chk("24h 맥락 원천 라벨(전회차 스냅숏·수집 시각) + 정수 거래대금 표기",
            "24h +12.00% (전회차 스냅숏" in g_msg and "24h 거래대금 88억" in g_msg,
            [ln for ln in g_msg.splitlines() if "24h" in ln])
        chk("추격 안내 등급: 창 일치=사후관측(15분 P107·5분 감사)·큰 급등 5분=판단보류·KR/US=미검증",
            "P107 OOS n=45" in caution_for_market("UP", 5.0, 900)
            and "15분 창" in caution_for_market("UP", 5.0, 900)
            and "P107" not in caution_for_market("UP", 5.0, 300)
            and "CPOOL 감사 OOS n=89" in caution_for_market("UP", 5.0, 300)
            and "[판단보류]" in caution_for_market("UP", 12.0, 300)
            and "P107" not in caution_for_market("KR", 9.0, 900)
            and "미검증" in caution_for_market("KR", 9.0, 900)
            and "보유 중이면 분할익절 참고" in caution_for_market("KR", 9.0, 900),
            [caution_for_market("UP", 5.0, 900), caution_for_market("UP", 5.0, 300),
             caution_for_market("UP", 12.0, 300), caution_for_market("KR", 9.0, 900)])
        chk("추격 금지 안내: 급등 크기별 실측값 선택(8%↑ -3.71/n=39 · 5%↑ -2.81/n=45 · 3%↑ -2.73/n=145)",
            all(k in chase_caution_line(9.0) for k in ("-3.71%", "n=39"))
            and all(k in chase_caution_line(5.0) for k in ("-2.81%", "n=45"))
            and all(k in chase_caution_line(4.99) for k in ("-2.73%", "n=145"))
            and chase_caution_line(4.99).count("\n") == 0,
            [chase_caution_line(v) for v in (9.0, 5.0, 4.99)])
        chk("추격 금지 안내: 상승 연구 후보 본문에는 붙지 않는다(진행 중 전용)",
            "추격 매수 금지" not in pre_msg and "⚠️" not in pre_msg
            and pre_msg.startswith("[상승 연구 후보]") and "급등 선행 아님" in pre_msg,
            (pre_msg.splitlines() or [""])[-1])

        # 6) 같은 사건 반복 → 다음 회차 발송 없음(단계별 중복 금지)
        ent2 = dict(ent, detected_at=datetime.fromtimestamp(now + 300, KST).isoformat(),
                    cur_price=108.4, jump_pct_since_prev=8.4)
        files["UP"].write_text(json.dumps({"surges": [ent2]}, ensure_ascii=False), encoding="utf-8")
        before = mock.sent
        mock.now_override = now + 360
        r2 = ongoing_pass(con, now=now + 360, cfg=cfg, sender=mock)
        chk("같은 상승 사건 반복 발송 제거", r2["sent"] == 0 and mock.sent == before
            and r2["duplicate"] >= 1, {"sent": r2["sent"], "dup": r2["duplicate"]})
        # 2.6.0: 반복은 surge_repeat 에 별개 event 로 남기고, SENT 행의 기준가·급등률은 동결한다.
        rep = con.execute("SELECT repeat_seq, detected_ts, jump_pct, cur_px, note FROM surge_repeat"
                          " ORDER BY repeat_seq").fetchall()
        frozen_row = con.execute("SELECT observed_px, jump_pct, detected_ts FROM surge_event"
                                 " WHERE symbol='KRW-PRE' AND stage='ongoing'").fetchone()
        chk("반복 급등 = surge_repeat 별개 보존 + SENT 기준가·급등률 동결(GAP-I1)",
            len(rep) >= 1 and rep[-1][2] == 8.4 and rep[-1][3] == 108.4
            and frozen_row and abs(frozen_row[0] - 107.5) < 1e-9
            and abs(frozen_row[1] - 7.5) < 1e-9 and frozen_row[2] == now + 200,
            {"repeats": rep, "frozen": frozen_row})

        # 7) 진행 관측 실패 → 발송 없이 기록
        ent3 = dict(market="KRW-NOOBS", name="미관측코인",
                    detected_at=datetime.fromtimestamp(now + 420, KST).isoformat(),
                    jump_pct_since_prev=6.0, prev_price=10.0, cur_price=10.6)
        files["UP"].write_text(json.dumps({"surges": [ent3]}, ensure_ascii=False), encoding="utf-8")
        global_obs.pop("KRW-NOOBS", None)
        mock.now_override = now + 480
        r3 = ongoing_pass(con, now=now + 480, cfg=cfg, sender=mock)
        nrow = con.execute("SELECT send_state, send_block FROM surge_event"
                           " WHERE symbol='KRW-NOOBS'").fetchone()
        chk("진행 관측 실패 = 발송 없이 CONTINUATION_UNVERIFIED", nrow
            and nrow[0] == "CONTINUATION_UNVERIFIED", nrow)

        # 8) 사후 감지 — 대응 가능 시간 경과 → 발송 없이 태그
        late = dict(market="KRW-LATE", name="지연코인",
                    detected_at=datetime.fromtimestamp(now + 500, KST).isoformat(),
                    jump_pct_since_prev=6.0, prev_price=10.0, cur_price=10.6, gap_sec=None)
        files["UP"].write_text(json.dumps({"surges": [late]}, ensure_ascii=False), encoding="utf-8")
        global_obs["KRW-LATE"] = (10.7, now + 2600, "live_ticker")
        mock.now_override = now + 2600
        r4 = ongoing_pass(con, now=now + 2600, cfg=cfg, sender=mock)
        lrow = con.execute("SELECT post_facto, send_state FROM surge_event"
                           " WHERE symbol='KRW-LATE'").fetchone()
        chk("뒤늦게 확인한 급등 = 사후 감지(미발송)", lrow and lrow[0] == 1
            and lrow[1] == "POST_FACTO", lrow)

        # 9) 발송 실패 → SEND_FAILED 기록(회차는 계속)
        mock.fail = True
        ent5 = dict(market="KRW-FAIL", name="실패코인",
                    detected_at=datetime.fromtimestamp(now + 2700, KST).isoformat(),
                    jump_pct_since_prev=6.0, prev_price=10.0, cur_price=10.6)
        files["UP"].write_text(json.dumps({"surges": [ent5]}, ensure_ascii=False), encoding="utf-8")
        global_obs["KRW-FAIL"] = (10.65, now + 2760, "live_ticker")
        mock.now_override = now + 2760
        r5 = ongoing_pass(con, now=now + 2760, cfg=cfg, sender=mock)
        frow = con.execute("SELECT send_state FROM surge_event WHERE symbol='KRW-FAIL'").fetchone()
        mock.fail = False
        chk("발송 실패 = SEND_FAILED 기록", frow and frow[0] == "SEND_FAILED", frow)

        # 10) 설정 꺼짐 → 발송 0·DISABLED 기록
        cfg_off = json.loads(json.dumps(cfg))
        cfg_off["enabled"] = False
        ent6 = dict(market="KRW-OFF", name="꺼짐코인",
                    detected_at=datetime.fromtimestamp(now + 2800, KST).isoformat(),
                    jump_pct_since_prev=9.0, prev_price=10.0, cur_price=10.9)
        files["UP"].write_text(json.dumps({"surges": [ent6]}, ensure_ascii=False), encoding="utf-8")
        before = mock.sent
        r6 = ongoing_pass(con, now=now + 2860, cfg=cfg_off, sender=mock)
        orow = con.execute("SELECT send_state FROM surge_event WHERE symbol='KRW-OFF'").fetchone()
        chk("설정 꺼짐 = 발송 0·DISABLED 기록", r6["sent"] == 0 and mock.sent == before
            and orow and orow[0] == "DISABLED", orow)

        # 10b) 2.10.0 — 관측 알림 뮤트(정욱님 #44378): **발송만** 끄고 원장·관측가는 그대로 남긴다.
        cfg_mute = json.loads(json.dumps(cfg))
        cfg_mute["ongoing"]["mute_send"] = True
        ent6b = dict(market="KRW-MUTE", name="뮤트코인",
                     detected_at=datetime.fromtimestamp(now + 2820, KST).isoformat(),
                     jump_pct_since_prev=7.0, prev_price=10.0, cur_price=10.7)
        files["UP"].write_text(json.dumps({"surges": [ent6b]}, ensure_ascii=False), encoding="utf-8")
        global_obs["KRW-MUTE"] = (10.75, now + 2840, "live_ticker")
        before = mock.sent
        r6b = ongoing_pass(con, now=now + 2860, cfg=cfg_mute, sender=mock)
        mrow2 = con.execute("SELECT send_state, send_block, obs_now_px, message_id, detail_json"
                            " FROM surge_event WHERE symbol='KRW-MUTE'").fetchone()
        _mdetail = json.loads(mrow2[4]) if (mrow2 and mrow2[4]) else {}
        chk("[뮤트] 관측 알림 끄면 발송 0·MUTED 로 원장 기록(관측가·경로 입력 보존)",
            r6b["sent"] == 0 and mock.sent == before and r6b.get("muted") == 1
            and mrow2 and mrow2[0] == "MUTED" and mrow2[2] == 10.75 and mrow2[3] is None
            and ("뮤트" in (mrow2[1] or "")) and _mdetail.get("continuing") is True,
            {"res": dict(sent=r6b["sent"], muted=r6b.get("muted")),
             "row": (mrow2[:4] if mrow2 else None)})
        # 뮤트를 풀면 같은 종류의 다음 사건은 종전대로 발송된다(끼기만 하는 스위치).
        ent6c = dict(market="KRW-UNMUTE", name="복구코인",
                     detected_at=datetime.fromtimestamp(now + 2880, KST).isoformat(),
                     jump_pct_since_prev=7.0, prev_price=10.0, cur_price=10.7)
        files["UP"].write_text(json.dumps({"surges": [ent6c]}, ensure_ascii=False), encoding="utf-8")
        global_obs["KRW-UNMUTE"] = (10.75, now + 2900, "live_ticker")
        mock.now_override = now + 2920
        r6c = ongoing_pass(con, now=now + 2920, cfg=cfg, sender=mock)
        chk("[뮤트] 설정을 되돌리면 같은 종류 사건은 다시 발송된다",
            r6c["sent"] == 1 and r6c.get("muted") == 0, {"res": dict(sent=r6c["sent"])})

        # 11) 깨진 기록 파일 → 예외 없이 사유만
        files["KR"].write_text("{not json", encoding="utf-8")
        mock.now_override = now + 2900
        r7 = ongoing_pass(con, now=now + 2900, cfg=cfg, sender=mock)
        chk("깨진 급등 파일 = 예외 없이 사유 기록",
            r7["markets"]["KR"].get("error") == "surge_file_unreadable",
            r7["markets"]["KR"].get("error"))

        # ── 11b) 미검증 참고 발송(2.3.0, 사용자 승인 #22632·#22640)
        cfg_unv = json.loads(json.dumps(cfg))
        cfg_unv["precursor"].update(allow_unverified=True, unverified_enabled_at=now + 3400,
                                    unverified_tiers=["전진검증 중", "실험 후보"])
        stats_u = dict(n=134, mean=-0.265, ci_low=-0.576, ci_high=0.045, hit=0.4339, hit_ci_low=0.3945)
        items_u = dict(horizon_label="PT60M", horizon_sec=3600, downside_risk_pct=-4.2, cost_bp=20.0,
                       sell_target_pct=3.0, exp_rise_pct=1.122, exp_rise_basis_n=590,
                       pred_state="estimated", model_version="UP_GEN3/V3.1", strategy="UP_GEN3")
        mock.now_override = now + 3400
        u1 = alert_candidate(con, market="UP", symbol="KRW-UNV", symbol_name="미검증코인",
                             rec_id="recUNV1", tier="전진검증 중", recv_ts=now + 3360,
                             decision_ts=now + 3400, observed_px=101.0, valid_until=now + 4300,
                             rationale="60분 +1.2", items=items_u, stats=stats_u,
                             zone=(100.8, 101.2), cfg=cfg_unv, sender=mock, now=now + 3400)
        utext = mock.texts[-1] if mock.texts else ""
        chk("미검증 참고: 전진검증 중 신호도 [상승 연구 후보] 로 발송(A245)",
            u1["sent"] and u1["state"] == "SENT"
            and utext.startswith("[상승 연구 후보] 미검증코인 (KRW-UNV)"),
            {"res": u1, "head": utext.splitlines()[:1]})
        chk("미검증 참고: 본문에 종목명(코드)·전략·기준가·과거 통계 3종 라벨(A245)",
            all(k in utext for k in ("전략 UP_GEN3/V3.1", "기준가 101", "과거 최대상승폭 중앙값 +1.12%",
                                     "과거 조건부 승률 43.4%", "전략 비용후 평균손익", "매수 지시 아님")),
            utext.replace("\n", " / ")[:400])
        snap = (json.loads(con.execute("SELECT detail_json FROM surge_event"
                                       " WHERE event_key='rec|recUNV1'").fetchone()[0])
                .get("alert") or {})
        chk("미검증 참고: 발송 시점 스냅숏(기준가·예상 상승폭·확률)을 원장에 고정",
            snap.get("unverified") is True and snap.get("base_px") == 101.0
            and snap.get("exp_rise_pct") == 1.122 and snap.get("pred_prob") == 0.4339
            and snap.get("target_pct") == 3.0 and snap.get("window_sec") == 7200, snap)
        drow = con.execute("SELECT channel, ok, message_id FROM delivery_attempt"
                           " WHERE rec_id='recUNV1' ORDER BY attempt_id DESC").fetchone()
        chk("미검증 참고: 송신 시도(delivery_attempt) 기록",
            drow and drow[0] == "telegram" and drow[1] == 1 and drow[2], drow)
        mrow = con.execute("SELECT kind, message_id FROM message_link"
                           " WHERE rec_id='recUNV1'").fetchone()
        chk("미검증 참고: 메시지↔추천 연결(message_link) 기록",
            mrow and mrow[0] == "surge_precursor_unverified" and mrow[1], mrow)
        # 적용 시각 이전에 판단된 신호는 소급 발송 금지
        before = mock.sent
        u2 = alert_candidate(con, market="UP", symbol="KRW-OLDUNV", symbol_name="소급코인",
                             rec_id="recUNV2", tier="전진검증 중", recv_ts=now + 3300,
                             decision_ts=now + 3399, observed_px=50.0, valid_until=now + 4300,
                             rationale="t", items=items_u, stats=stats_u, cfg=cfg_unv,
                             sender=mock, now=now + 3400)
        chk("미검증 참고: 적용 시각 이전 판단 신호는 소급 발송 안 함",
            u2["state"] == "SHADOW_ONLY" and mock.sent == before, u2)
        # 매수 부적합은 '미검증'이 아니라 부적합 → 보내지 않는다
        before = mock.sent
        u3 = alert_candidate(con, market="UP", symbol="KRW-BAD", symbol_name="부적합코인",
                             rec_id="recUNV3", tier="매수 부적합", recv_ts=now + 3370,
                             decision_ts=now + 3401, observed_px=10.0, valid_until=now + 4300,
                             rationale="t", items=items_u, stats=stats_u, cfg=cfg_unv,
                             sender=mock, now=now + 3401)
        chk("미검증 참고: '매수 부적합' 등급은 보내지 않는다",
            u3["state"] == "SHADOW_ONLY" and mock.sent == before, u3)

        # ── 11c) 종목별·조건별 예측치(2.5.0) — 같은 전략이라도 조건이 다르면 숫자가 달라야 한다
        cond_hi = dict(version="COND_BUCKET_WF1", level=3, dims=["turnover", "pullback", "daypos"],
                       step="3조건", label="유동성 고·눌림 얕음·당일 중간", fallback=False, n_sample=589,
                       min_symbol_n=3, note="3조건 버킷 n=31",
                       signal_class=dict(turnover="고", pullback="얕음", daypos="중간"),
                       cuts=dict(turnover=dict(lo=51055594.0, hi=172303729.0, n=589)),
                       bucket=dict(n=31, mfe_p50=1.84, mfe_n=31, hit=0.5161, hit_n=31,
                                   hit_ci_low=0.3512, mean_pct=0.11, eta_min=None, eta_n=0),
                       symbol_hist=dict(n=4, hit=0.5, mean_pct=-0.92, mfe_p50=1.2, enough=True))
        cond_lo = dict(cond_hi, label="유동성 저·눌림 깊음·당일 바닥", level=3,
                       signal_class=dict(turnover="저", pullback="깊음", daypos="바닥"),
                       bucket=dict(n=44, mfe_p50=0.37, mfe_n=44, hit=0.3409, hit_n=44,
                                   hit_ci_low=0.2182, mean_pct=-0.41, eta_min=68.0, eta_n=12),
                       symbol_hist=dict(n=2, hit=0.5, mean_pct=0.2, mfe_p50=1.0, enough=False))
        # 격리된 DB·발송자 — 기존 집계 시험의 회차/일일 한도를 건드리지 않는다.
        ccon = sqlite3.connect(tmp / "cond.db")
        ccon.executescript(SCHEMA)
        cmock = _MockSender(tmp / "mock_cond")
        cfg_cond = json.loads(json.dumps(cfg_unv))
        cfg_cond["precursor"].update(cooldown_sec=0, max_per_round=99,
                                     max_per_day={"UP": 999, "KR": 999, "US": 999})
        cmock.now_override = now + 3500
        c1 = alert_candidate(ccon, market="UP", symbol="KRW-CO", symbol_name="조건코인",
                             rec_id="recCON1", tier="전진검증 중", recv_ts=now + 3460,
                             decision_ts=now + 3500, observed_px=1178.0, valid_until=now + 4400,
                             rationale="60분 -1.587", items=items_u, stats=stats_u, cond=cond_hi,
                             cfg=cfg_cond, sender=cmock, now=now + 3500)
        t1 = cmock.texts[-1] if cmock.texts else ""
        c2 = alert_candidate(ccon, market="UP", symbol="KRW-CW", symbol_name="조건코인2",
                             rec_id="recCON2", tier="전진검증 중", recv_ts=now + 3510,
                             decision_ts=now + 3511, observed_px=185.0, valid_until=now + 4400,
                             rationale="60분 -3.141", items=items_u, stats=stats_u, cond=cond_lo,
                             cfg=cfg_cond, sender=cmock, now=now + 3511)
        t2 = cmock.texts[-1] if cmock.texts else ""
        chk("조건 예측: 두 종목이 모두 발송된다", c1["sent"] and c2["sent"], (c1, c2))
        chk("조건 예측: 과거 최대상승폭 중앙값이 조건 버킷 값(+1.84%)으로 바뀐다",
            "과거 최대상승폭 중앙값 +1.84%" in t1
            and "조건 버킷 유동성 고·눌림 얕음·당일 중간 n=31" in t1,
            t1.replace("\n", " / ")[:400])
        chk("조건 예측: 과거 조건부 승률이 조건 버킷 승률(51.6%·하한 35.1%)로 표기된다",
            "과거 조건부 승률 51.6%" in t1 and "95% 하한 35.1%" in t1,
            t1.replace("\n", " / ")[:400])
        chk("조건 예측: 두 종목의 과거 통계·조건구간이 서로 다르다",
            ("+1.84%" in t1 and "+0.37%" in t2) and ("51.6%" in t1 and "34.1%" in t2)
            and ("유동성 고·눌림 얕음·당일 중간" in t1 and "유동성 저·눌림 깊음·당일 바닥" in t2),
            [t1.splitlines()[3:5], t2.splitlines()[3:5]])
        chk("조건 예측: 종목 자체 이력 병기(n>=3 / 부족)",
            "종목 자체 이력: n=4건 · 승률 50.0% · 평균 -0.92%" in t1
            and "종목 자체 이력: 표본 부족(n=2건, 최소 3건)" in t2, [t1.splitlines()[5], t2.splitlines()[5]])
        chk("조건 예측: 전략 비용후 평균손익은 전략 전체 표본으로 분리 유지(A245)",
            "전략 비용후 평균손익" in t1 and "전략 전체 n=134" in t1,
            t1.replace("\n", " / ")[:500])
        chk("조건 예측: 원장에 도달 시간이 있으면 '과거 고점 도달 중앙값'으로 표기(A245)",
            "과거 고점 도달 중앙값 약 68분" in t2 and "목표 도달확률·시간 미검증" in t2,
            t2.splitlines()[-4:])
        chk("조건 예측: 도달 시간이 없으면 시간 미검증만 적는다(A245)",
            "목표 도달확률·시간 미검증" in t1 and "과거 고점 도달 중앙값" not in t1,
            t1.splitlines()[-4:])
        snap_c = (json.loads(ccon.execute("SELECT detail_json FROM surge_event"
                                        " WHERE event_key='rec|recCON1'").fetchone()[0])
                  .get("alert") or {})
        chk("조건 예측: 스냅숏에 본문 값(버킷 MFE·승률)과 조건 상세를 고정",
            snap_c.get("exp_rise_pct") == 1.84 and snap_c.get("pred_prob") == 0.5161
            and snap_c.get("exp_rise_scope") == "cond_bucket"
            and (snap_c.get("cond") or {}).get("label") == "유동성 고·눌림 얕음·당일 중간"
            and (snap_c.get("cond") or {}).get("n") == 31
            and snap_c.get("exp_rise_strategy_pct") == 1.122, snap_c)
        # 버킷 표본이 모자라 전략 전체로 돌아간 경우 — 그 사실을 본문에 적는다
        cond_fb = dict(cond_hi, level=0, dims=[], step="fallback", fallback=True,
                       label="전략 전체", bucket=dict(cond_hi["bucket"], n=12))
        cmock.now_override = now + 3520
        c3 = alert_candidate(ccon, market="UP", symbol="KRW-CFB", symbol_name="대체코인",
                             rec_id="recCON3", tier="전진검증 중", recv_ts=now + 3515,
                             decision_ts=now + 3520, observed_px=10.0, valid_until=now + 4400,
                             rationale="t", items=items_u, stats=stats_u, cond=cond_fb,
                             cfg=cfg_cond, sender=cmock, now=now + 3520)
        t3 = cmock.texts[-1] if cmock.texts else ""
        chk("조건 예측: 표본 부족 → 전략 전체 값 + '조건 버킷 표본 부족' 표기",
            c3["sent"] and "과거 최대상승폭 중앙값 +1.12%" in t3
            and "조건 버킷 표본 부족" in t3 and "전략 전체 n=590" in t3,
            t3.replace("\n", " / ")[:400])
        ccon.close()

        # ── 11d) 2.5.1 ① 발송 상한 해제 — 0 이하 = 무제한, 유한값은 그대로 걸린다
        #      (정욱님 2026-11-29 "더늘려야지 상한이어디있어 돈버는데")
        def _cap_run(n, per_day, per_round, tag):
            """같은 날·같은 회차 창(300초) 안에서 n건을 넣고 상태를 센다."""
            capdb = sqlite3.connect(tmp / ("cap_%s.db" % tag))
            capdb.executescript(SCHEMA)
            capmock = _MockSender(tmp / ("mock_cap_%s" % tag))
            cfg_cap = json.loads(json.dumps(cfg_unv))
            cfg_cap["precursor"].update(max_per_day={"UP": per_day, "KR": 0, "US": 0},
                                        max_per_round=per_round)
            capmock.now_override = now + 3700
            for i in range(n):
                alert_candidate(capdb, market="UP", symbol="KRW-CAP%02d" % i,
                                symbol_name="상한코인%d" % i, rec_id="recCAP%s%02d" % (tag, i),
                                tier="전진검증 중", recv_ts=now + 3690,
                                decision_ts=now + 3700 + i, observed_px=100.0,
                                valid_until=now + 5400, rationale="t", items=items_u,
                                stats=stats_u, cfg=cfg_cap, sender=capmock, now=now + 3700 + i)
            states = dict((r[0], r[1]) for r in capdb.execute(
                "SELECT symbol, send_state FROM surge_event WHERE stage='precursor'"))
            capdb.close()
            return capmock.sent, states

        n_free, st_free = _cap_run(30, 0, 0, "free")
        chk("상한 해제: 일일 0·회차 0 = 무제한 — 30건 모두 발송(24건에서 멈추지 않음)",
            n_free == 30 and sum(1 for v in st_free.values() if v == "SENT") == 30
            and not any(v == "RATE_LIMITED" for v in st_free.values()),
            {"sent": n_free, "states": st_free})
        n_lim, st_lim = _cap_run(30, 24, 0, "day24")
        chk("상한 유지: 설정값 24 는 그대로 걸린다(25번째부터 RATE_LIMITED)",
            n_lim == 24 and sum(1 for v in st_lim.values() if v == "SENT") == 24
            and sum(1 for v in st_lim.values() if v == "RATE_LIMITED") == 6,
            {"sent": n_lim, "sent_states": sum(1 for v in st_lim.values() if v == "SENT")})
        n_rnd, st_rnd = _cap_run(6, 0, 2, "round2")
        chk("상한 유지: 회차 설정값 2 도 그대로 걸린다",
            n_rnd == 2 and sum(1 for v in st_rnd.values() if v == "RATE_LIMITED") == 4,
            {"sent": n_rnd, "states": st_rnd})
        chk("상한 해석: _cap — 미설정=기본값, 0·음수=무제한(None)",
            _cap(None, 2) == 2 and _cap("", 3) == 3 and _cap(0, 2) is None
            and _cap(-1, 2) is None and _cap("24", 2) == 24 and _cap("x", 7) == 7,
            [_cap(None, 2), _cap(0, 2), _cap(-1, 2), _cap("24", 2)])
        # 상한을 없애도 중복 발송 방지(같은 종목 1시간)·매수 부적합 제외는 그대로여야 한다
        ddb = sqlite3.connect(tmp / "dedup.db")
        ddb.executescript(SCHEMA)
        dmock = _MockSender(tmp / "mock_dedup")
        cfg_dd = json.loads(json.dumps(cfg_unv))
        cfg_dd["precursor"].update(max_per_day={"UP": 0, "KR": 0, "US": 0}, max_per_round=0)
        dmock.now_override = now + 3900
        dd1 = alert_candidate(ddb, market="UP", symbol="KRW-DEDUP", symbol_name="중복코인",
                             rec_id="recDED1", tier="전진검증 중", recv_ts=now + 3890,
                             decision_ts=now + 3900, observed_px=100.0, valid_until=now + 5400,
                             rationale="t", items=items_u, stats=stats_u, cfg=cfg_dd,
                             sender=dmock, now=now + 3900)
        dd2 = alert_candidate(ddb, market="UP", symbol="KRW-DEDUP", symbol_name="중복코인",
                             rec_id="recDED2", tier="전진검증 중", recv_ts=now + 3904,
                             decision_ts=now + 3905, observed_px=101.0, valid_until=now + 5400,
                             rationale="t", items=items_u, stats=stats_u, cfg=cfg_dd,
                             sender=dmock, now=now + 3905)
        chk("상한 해제 후에도 중복 방지(같은 종목 1시간 쿨다운)는 그대로",
            dd1["sent"] and dd2["state"] == "DUPLICATE" and dmock.sent == 1,
            {"first": dd1["state"], "second": dd2["state"], "sent": dmock.sent})
        ddb.close()

        # ── 11f) 2.5.2 ② [급등 진행 중] 회차·일일 상한 해제(사용자 승인 "풀어")
        #      직전: 회차 3건·일일 UP 30/KR 30/US 40 → ongoing.max_per_round=0/max_per_day=0
        def _ongoing_cap_run(n, per_day, per_round, tag, quote_cap=20):
            """격리된 DB·기록 파일에서 n건을 한 회차에 넣고 상태를 센다(네트워크 0)."""
            global SURGE_FILES
            odb = sqlite3.connect(tmp / ("ocap_%s.db" % tag))
            odb.executescript(SCHEMA)
            omock = _MockSender(tmp / ("mock_ocap_%s" % tag))
            ofile = tmp / ("osurge_%s.json" % tag)
            cfg_o = json.loads(json.dumps(cfg))
            cfg_o["ongoing"].update(max_per_round=per_round,
                                    max_per_day={"UP": per_day, "KR": 0, "US": 0})
            cfg_o["max_quote_per_round"] = quote_cap
            saved_files_now = dict(SURGE_FILES)
            SURGE_FILES = {"UP": ofile, "KR": tmp / ("okr_%s.json" % tag),
                           "US": tmp / ("ous_%s.json" % tag)}
            for mm in MARKETS:
                SURGE_FILES[mm].write_text(json.dumps({"surges": []}), encoding="utf-8")
            t_round = now + 6000
            try:
                omock.now_override = t_round - 60           # 1회차 = 기준선 시드
                ongoing_pass(odb, now=t_round - 60, cfg=cfg_o, sender=omock)
                ents_o = [dict(market="KRW-OC%02d" % i, name="상한진행%d" % i,
                                detected_at=datetime.fromtimestamp(t_round - 30, KST).isoformat(),
                                jump_pct_since_prev=6.0 + i * 0.1, prev_price=100.0,
                                cur_price=106.0 + i * 0.1) for i in range(n)]
                ofile.write_text(json.dumps({"surges": ents_o}, ensure_ascii=False), encoding="utf-8")
                for i in range(n):
                    global_obs["KRW-OC%02d" % i] = (106.2 + i * 0.1, t_round - 5, "live_ticker")
                before_o = omock.sent
                omock.now_override = t_round
                r_o = ongoing_pass(odb, now=t_round, cfg=cfg_o, sender=omock)
                states_o = dict((row[0], row[1]) for row in odb.execute(
                    "SELECT symbol, send_state FROM surge_event WHERE stage='ongoing'"))
                return omock.sent - before_o, states_o, r_o
            finally:
                SURGE_FILES = saved_files_now
                odb.close()

        n_ofree, st_ofree, r_ofree = _ongoing_cap_run(6, 0, 0, "free")
        uperr = (r_ofree["markets"].get("UP") or {}).get("error")
        chk("진행 중 상한 해제: 회차 0·일일 0 = 무제한 — 6건 모두 발송(회차 3건에서 멈추지 않고 예외 없음)",
            n_ofree == 6 and sum(1 for v in st_ofree.values() if v == "SENT") == 6
            and not any(v == "RATE_LIMITED" for v in st_ofree.values()) and not uperr,
            {"sent": n_ofree, "states": st_ofree, "error": uperr})
        n_ornd, st_ornd, _ = _ongoing_cap_run(5, 0, 2, "round2")
        chk("진행 중 상한 유지: 회차 설정값 2 는 그대로 걸린다",
            n_ornd == 2 and sum(1 for v in st_ornd.values() if v == "RATE_LIMITED") == 3,
            {"sent": n_ornd, "states": st_ornd})
        n_oday, st_oday, _ = _ongoing_cap_run(4, 3, 0, "day3")
        chk("진행 중 상한 유지: 일일 설정값 3 도 그대로 걸린다",
            n_oday == 3 and sum(1 for v in st_oday.values() if v == "RATE_LIMITED") == 1,
            {"sent": n_oday, "states": st_oday})
        # 남는 실질 제한: 회당 현재가 조회 예산(max_quote_per_round, 기본 4) — 무제한 상한과 별개다.
        n_oquo, st_oquo, _ = _ongoing_cap_run(6, 0, 0, "quote2", quote_cap=2)
        chk("진행 중: 현재가 조회 예산(max_quote_per_round)은 상한 해제와 별도로 그대로 작동(사유도 RATE_LIMITED 로 표기)",
            n_oquo == 2 and sum(1 for v in st_oquo.values() if v == "RATE_LIMITED") == 4,
            {"sent": n_oquo, "states": st_oquo})

        # ── 11e) 2.5.1 ② HTML 400 재발 방지 — 동적 문자열의 `<`·`>`·`&` 이스케이프
        #      (2026-11-29 09:11~09:41 `can't parse entities: Unsupported start tag ""` 9건)
        chk("HTML 안전: esc/ tg_html_safe 단위 — 태그가 아닌 꺾쇠만 엔티티로",
            esc("a < b & c") == "a &lt; b &amp; c"
            and tg_html_safe("a < b") == "a &lt; b"
            and tg_html_safe("<b>굵게</b> x < y") == "<b>굵게</b> x &lt; y"
            and tg_html_safe("이미 &lt; 이스케이프") == "이미 &lt; 이스케이프"
            and tg_html_unsafe("a &lt; b") is False and tg_html_unsafe("a < b") is True,
            [esc("a < b & c"), tg_html_safe("<b>굵게</b> x < y"), tg_html_safe("이미 &lt; 이스케이프")])
        hcon = sqlite3.connect(tmp / "html.db")
        hcon.executescript(SCHEMA)
        hmock = _MockSender(tmp / "mock_html")
        cfg_h = json.loads(json.dumps(cfg_unv))
        cfg_h["precursor"].update(max_per_day={"UP": 0, "KR": 0, "US": 0}, max_per_round=0)
        cond_h = dict(cond_hi, label="유동성 저<중·눌림 얕음",
                      symbol_hist=dict(n=2, hit=0.5, mean_pct=0.2, enough=False))
        hmock.now_override = now + 3800
        h1 = alert_candidate(hcon, market="UP", symbol="KRW-HTML", symbol_name="꺾쇠<코인&",
                             rec_id="recHTML1", tier="전진검증 중", recv_ts=now + 3790,
                             decision_ts=now + 3800, observed_px=100.0, valid_until=now + 5400,
                             rationale="60분 <1.5 & 눌림>2", items=items_u, stats=stats_u,
                             cond=cond_h, cfg=cfg_h, sender=hmock, now=now + 3800)
        htext = hmock.texts[-1] if hmock.texts else ""
        chk("HTML 안전: 동적 문자열의 `<`·`&` 를 이스케이프해 본문에 남기지 않는다",
            h1["sent"] and htext and tg_html_unsafe(htext) is False
            and "&lt;코인&amp;" in htext and "60분 &lt;1.5 &amp; 눌림&gt;2" in htext
            and "유동성 저&lt;중" in htext, htext.replace("\n", " / ")[:500])
        chk("HTML 안전: 09:11 실패 유형(표본 부족 n=2) 본문이 텔레그램 파서를 통과한다",
            "표본 부족(n=2건, 최소 3건)" in htext and tg_html_unsafe(htext) is False,
            [l for l in htext.splitlines() if "종목 자체 이력" in l])
        gtext = build_ongoing_message(
            market="UP", symbol="KRW-<ON>", name="진행<코인", jump_pct=6.2, prev_px=100.0,
            cur_px=106.2, detected_ts=now, rise_window_sec=300, rise_basis="bar_scan_5m",
            obs_ts=now + 5, obs_px=106.3, obs_basis="live_ticker<&>",
            context="24h <+8%> · 24h 거래대금 12억")
        chk("HTML 안전: [급등 진행 중] 종목명·관측기준·맥락도 이스케이프",
            tg_html_unsafe(gtext) is False and "진행&lt;코인" in gtext
            and "live_ticker&lt;&amp;&gt;" in gtext and "24h &lt;+8%&gt;" in gtext,
            gtext.replace("\n", " / ")[:400])
        # 2.7.0(2026-12-05 CPOOL 감사 §7): 문구 6건 — 관측/발송 병기·봉 라벨·직전 고점·5분 실측·보유자 조건부.
        cpool_msg = build_ongoing_message(
            market="UP", symbol="KRW-CPOOL", name="클리어풀", jump_pct=7.01, prev_px=21.4,
            cur_px=22.9, detected_ts=now, rise_window_sec=300, rise_basis="bar_scan_5m",
            obs_ts=now + 429, obs_px=22.8, obs_basis="live_ticker",
            decision_ts=now + 429, peak_px=24.1, peak_ts=now + 180)
        chk("CPOOL 문구 6건: 관측/발송 병기·봉 라벨·직전 고점·5분 실측·보유자 조건부",
            ("관측 %s · 발송 %s (+429초)" % (hhmmss(now), hhmmss(now + 429))) in cpool_msg
            and ("봉 라벨 %s→%s" % (hhmmss(now - 360), hhmmss(now - 60))) in cpool_msg
            and "직전 고점 24.10" in cpool_msg and "대비 -5.39%" in cpool_msg
            and "CPOOL 감사 OOS n=89" in cpool_msg
            and "보유 중이면 분할익절 참고 · 미보유면 추격 금지" in cpool_msg,
            cpool_msg.replace("\n", " / ")[:420])
        hsaved = (json.loads(hcon.execute("SELECT detail_json FROM surge_event"
                                        " WHERE event_key='rec|recHTML1'").fetchone()[0])
                  .get("alert") or {}).get("text") or ""
        chk("HTML 안전: 발송 스냅숏에도 이스케이프된 본문이 남는다",
            hsaved == htext, hsaved[:200])
        hcon.close()

        # ── 12) 1분봉 DB 직접 감지(#22346) — 수집기 기록이 멈춰도 DB 에서 직접 찾는다
        saved_bars = dict(BARS_DB)
        bar_db = tmp / "up_1m.db"
        bcon = sqlite3.connect(str(bar_db))
        bcon.executescript("""
        CREATE TABLE candles_1m (market TEXT NOT NULL, ts_utc TEXT NOT NULL, ts_kst TEXT NOT NULL,
          open REAL, high REAL, low REAL, close REAL, volume REAL, trade_price REAL,
          PRIMARY KEY(market, ts_utc));
        CREATE TABLE bar_receipts (market TEXT NOT NULL, bar_ts INTEGER NOT NULL,
          received_at INTEGER NOT NULL, PRIMARY KEY(market, bar_ts));
        """)

        def put(mk, ep, px, recv_lag=90, vol=100.0, high=None):
            t = datetime.fromtimestamp(ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            tk = datetime.fromtimestamp(ep, KST).strftime("%Y-%m-%dT%H:%M:%S")
            hi = px if high is None else float(high)
            bcon.execute("INSERT OR REPLACE INTO candles_1m VALUES(?,?,?,?,?,?,?,?,?)",
                         (mk, t, tk, px, hi, px, px, vol, px * vol))
            bcon.execute("INSERT OR REPLACE INTO bar_receipts VALUES(?,?,?)",
                         (mk, ep, ep + 60 + recv_lag))

        nowB = now + 3600
        m0 = (nowB - 600) - ((nowB - 600) % 60)      # 분 정렬
        # (a) 5분 +7% (기준 100 → 107), (b) 10원 미만 +10%, (c) 봉이 7분 비었던 +8%, (d) 3시간 전 +6%
        for i, px in enumerate((100.0, 100.0, 100.0, 100.0, 100.0, 107.0)):
            put("KRW-FIVE", m0 + 60 * i, px)
        for i, px in enumerate((0.005, 0.005, 0.005, 0.005, 0.005, 0.0055)):
            put("KRW-CENT", m0 + 60 * i, px)
        put("KRW-SPARSE", m0, 50.0)
        put("KRW-SPARSE", m0 + 420, 54.0)
        put("KRW-OLDBAR", nowB - 3 * 3600, 20.0)
        put("KRW-OLDBAR", nowB - 3 * 3600 + 300, 21.2, recv_lag=60)
        # (e) 수집기 기록과 봉이 같은 사건 — 1건만 남아야 한다
        for i, px in enumerate((10.0, 10.0, 10.0, 10.0, 10.0, 10.6)):
            put("KRW-BOTH", m0 + 60 * i, px)
        bcon.commit()
        BARS_DB["UP"] = bar_db
        SURGE_FILES["UP"] = files["UP"]
        files["UP"].write_text(json.dumps({"surges": [dict(
            market="KRW-BOTH", name="둘다코인",
            detected_at=datetime.fromtimestamp(m0 + 360, KST).isoformat(),
            jump_pct_since_prev=6.0, prev_price=10.0, cur_price=10.6)]}, ensure_ascii=False),
            encoding="utf-8")
        global_obs.update({"KRW-FIVE": (108.0, nowB, "live_ticker"),
                           "KRW-CENT": (0.0056, nowB, "live_ticker"),
                           "KRW-BOTH": (10.7, nowB, "live_ticker")})
        before = mock.sent
        mock.now_override = nowB
        r8 = ongoing_pass(con, now=nowB, cfg=cfg, sender=mock)
        grew = dict((r[0], r) for r in con.execute(
            "SELECT symbol, send_state, rise_window_basis, origin, post_facto, jump_pct"
            " FROM surge_event WHERE stage='ongoing' AND detected_ts>=?", (nowB - 4 * 3600,)))
        chk("1분봉 직접 감지: 5분 +5% 봉 사건을 DB 에서 찾아 발송",
            grew.get("KRW-FIVE") and grew["KRW-FIVE"][1] == "SENT"
            and grew["KRW-FIVE"][2] == "bar_scan_5m" and grew["KRW-FIVE"][3] == "bar_scan",
            grew.get("KRW-FIVE"))
        chk("1분봉 직접 감지: 10원 미만 종목도 감지(수집기 필터와 무관)",
            grew.get("KRW-CENT") and grew["KRW-CENT"][1] == "SENT", grew.get("KRW-CENT"))
        chk("1분봉 직접 감지: 봉 간격이 5분을 넘으면 사건으로 보지 않는다",
            "KRW-SPARSE" not in grew, grew.get("KRW-SPARSE"))
        chk("1분봉 직접 감지: 대응 시간이 지난 봉은 POST_FACTO(미발송)",
            grew.get("KRW-OLDBAR") and grew["KRW-OLDBAR"][1] == "POST_FACTO"
            and grew["KRW-OLDBAR"][4] == 1, grew.get("KRW-OLDBAR"))
        both = con.execute("SELECT COUNT(*) FROM surge_event WHERE symbol='KRW-BOTH'"
                           " AND stage='ongoing'").fetchone()[0]
        chk("1분봉 직접 감지: 수집기 기록과 같은 사건은 1건만(기록 우선)",
            both == 1 and grew.get("KRW-BOTH") and grew["KRW-BOTH"][3] == "surge_pattern",
            {"rows": both, "row": grew.get("KRW-BOTH")})
        chk("1분봉 직접 감지: 기록이 멈춘 회차에도 봉 스캔이 돈다(UP 기록 있음)",
            (r8["markets"]["UP"].get("bar_scan") or {}).get("n_raw", 0) >= 2,
            r8["markets"]["UP"].get("bar_scan"))
        # 파일을 지운 뒤에도 봉 사건이 잡히는지(같은 스캔을 다른 종목으로)
        SURGE_FILES["UP"] = tmp / "no_such_surge.json"
        m1 = m0 + 600
        for i, px in enumerate((2.0, 2.0, 2.0, 2.0, 2.0, 2.14)):
            put("KRW-NOFILE", m1 + 60 * i, px)
        bcon.commit()
        global_obs["KRW-NOFILE"] = (2.2, nowB + 480, "live_ticker")
        mock.now_override = nowB + 480
        r9 = ongoing_pass(con, now=nowB + 480, cfg=cfg, sender=mock)
        nfr = con.execute("SELECT send_state FROM surge_event WHERE symbol='KRW-NOFILE'"
                          " AND stage='ongoing'").fetchone()
        chk("1분봉 직접 감지: 급등 기록 파일 부재 시에도 봉으로 감지·발송",
            r9["markets"]["UP"].get("error") == "surge_file_missing"
            and nfr and nfr[0] == "SENT", {"row": nfr, "sent": r9["sent"]})
        # ── 12b) 5단 시각 · 미발송 4분류 · 발송 이후 5·15·30분 경로(#22455)
        frow = con.execute("SELECT detail_json FROM surge_event WHERE symbol='KRW-FIVE'"
                           " AND stage='ongoing'").fetchone()
        ts5 = (json.loads(frow[0] or "{}") or {}).get("ts5") or {}
        chk("5단 시각: 기준 충족(봉 확정)·봉 최초 수신·탐지·재확인·TG 접수를 같은 사건 ID에 기록",
            ts5.get("trigger_ts") == m0 + 360 and ts5.get("bar_ts") == m0 + 300
            and ts5.get("bar_receipt_ts") == m0 + 450 and ts5.get("detect_ts"),
            ts5)
        chk("5단 시각: 지연(기준충족→봉수신 90초, 재확인→TG)이 계산되어 있다",
            (ts5.get("lags") or {}).get("trigger_to_receipt") == 90
            and (ts5.get("lags") or {}).get("detect_to_recheck") is not None
            and (ts5.get("lags") or {}).get("trigger_to_tg") is not None, ts5.get("lags"))
        orow = con.execute("SELECT detail_json FROM surge_event WHERE symbol='KRW-OLDBAR'"
                           " AND stage='ongoing'").fetchone()
        ots5 = (json.loads(orow[0] or "{}") or {}).get("ts5") or {}
        chk("5단 시각: 미발송 건은 사유와 함께 빈 칸을 남긴다(추정 금지)",
            ots5.get("tg_accepted_ts") is None
            and "발송 없음" in ((ots5.get("missing") or {}).get("tg_accepted_ts") or "")
            and "재확인 생략" in ((ots5.get("missing") or {}).get("recheck_ts") or ""), ots5)
        # 발송 관측가(108.0, nowB) 이후 분봉을 넣고 5·15·30분 경로를 기록한다.
        for ep, px, hi in ((nowB + 120, 109.0, 110.0), (nowB + 600, 112.0, 115.0),
                           (nowB + 1200, 105.0, 106.0)):
            put("KRW-FIVE", ep, px, high=hi)
        # 미검증 참고 발송(recUNV1, 기준 now+3400·관측가 101) 이후 봉 — 전조도 경로를 따라간다
        for ep, px, hi in ((now + 3460, 102.0, 103.0), (now + 4000, 104.0, 105.0),
                           (now + 5100, 103.0, 104.0)):
            put("KRW-UNV", ep, px, high=hi)
        bcon.commit()
        tp = track_paths(con, now=nowB + 1920, cfg=cfg)
        prow = dict((r[0], r) for r in con.execute(
            "SELECT horizon_sec, px, ret_pct, mfe_pct FROM surge_path"
            " WHERE event_key=(SELECT event_key FROM surge_event WHERE symbol='KRW-FIVE'"
            " AND stage='ongoing')").fetchall())
        chk("가격 경로: 5·15·30분 지평을 각각 기록",
            set(prow) == {300, 900, 1800} and tp["inserted"] >= 3, {"rows": prow, "tp": tp})
        chk("가격 경로: 수익률·최대 상승 여지(MFE)가 기준가 대비로 계산된다",
            prow.get(900) and abs(prow[900][2] - (112.0 / 108.0 - 1) * 100) < 0.01
            and abs(prow[900][3] - (115.0 / 108.0 - 1) * 100) < 0.01, prow.get(900))
        tp2 = track_paths(con, now=nowB + 1920, cfg=cfg)
        chk("가격 경로: 같은 사건·지평은 덮어쓰지 않는다(추가만)", tp2["inserted"] == 0, tp2)
        upre = dict((r[0], r) for r in con.execute(
            "SELECT horizon_sec, base_px, base_kind, ret_pct, mfe_pct FROM surge_path"
            " WHERE event_key='rec|recUNV1'").fetchall())
        chk("미검증 참고: 발송 시점 기준가(sent_price)로 5·15·30분 경로 기록",
            set(upre) == {300, 900, 1800} and upre[300][1] == 101.0
            and upre[300][2] == "sent_price"
            and abs(upre[900][3] - (104.0 / 101.0 - 1) * 100) < 0.01, upre)
        # 발송 → 채점 연결: 같은 rec_id 의 shadow_handoff(목표 도달·경로)·outcome(비용차감 손익)
        con.executescript("""
        CREATE TABLE IF NOT EXISTS shadow_handoff(rec_id TEXT PRIMARY KEY, market TEXT, symbol TEXT,
          strategy_version TEXT, judged_at_ts INTEGER, horizon_sec INTEGER, entry_ref REAL,
          target_pct REAL, stop_pct REAL, scope TEXT, state TEXT, created_at TEXT, scored_at TEXT,
          max_pct REAL, min_pct REAL, end_pct REAL, hit_target INTEGER, hit_stop INTEGER,
          n_bars INTEGER, score_basis TEXT, score_note TEXT);
        CREATE TABLE IF NOT EXISTS outcome(rec_id TEXT PRIMARY KEY, observed_at TEXT, horizon_sec INTEGER,
          entry_px REAL, exit_px REAL, mfe_pct REAL, mae_pct REAL, realized_pct REAL, win INTEGER,
          pred_prob REAL, prob_error REAL, target_hit INTEGER, stop_hit INTEGER,
          settle_basis TEXT, note TEXT);
        """)
        con.execute("INSERT OR REPLACE INTO shadow_handoff(rec_id,market,symbol,judged_at_ts,horizon_sec,"
                    " entry_ref,scope,state,max_pct,min_pct,end_pct,hit_target,hit_stop,n_bars)"
                    " VALUES('recUNV1','UP','KRW-UNV',?,3600,101.0,'realtime','SCORED',4.2,-1.1,2.0,1,0,60)",
                    (now + 3400,))
        con.execute("INSERT OR REPLACE INTO outcome(rec_id,observed_at,horizon_sec,realized_pct,win,"
                    " settle_basis) VALUES('recUNV1',?,7200,1.8,1,'bar_close')", (iso(now + 10600),))
        con.commit()
        mon, merr = precursor_monitor(con, lo_ep=now, hi_ep=now + 4000)
        mu = (mon or {}).get("UP") or {}
        chk("미검증 참고: 발송 후 목표 도달·경로·비용차감 손익이 같은 rec_id 로 연결",
            merr is None and mu.get("scored") == 1 and mu.get("target_hit") == 1
            and mu.get("exp_rise_hit") == 1 and mu.get("realized_p50") == 1.8
            and mu.get("n_path", 0) >= 3, mu)
        BARS_DB = saved_bars
        SURGE_FILES["UP"] = files["UP"]
        bcon.close()
        # 13) 04시 집계 — 단계별 구분
        s = summarize(con, lo_ep=now - 60, hi_ep=now + 3000)
        t = s["totals"]
        chk("집계: 단계별 발송([전조]·[진행 중]·[매수 검토])",
            t["precursor"]["sent"] >= 1 and t["ongoing"]["sent"] >= 1
            and t["buy_review"]["sent"] >= 1, t)
        chk("집계: 사후감지·Shadow 분리", t["ongoing"]["post_facto"] >= 1
            and t["precursor"]["shadow"] >= 1, t)
        chk("집계: 지연 원인(p50) 기록", s["markets"]["UP"]["lag_detect_p50_sec"] is not None,
            s["markets"]["UP"]["lag_detect_p50_sec"])
        s2 = summarize(con, lo_ep=now - 60, hi_ep=now + 7200)
        rc = (s2.get("round_counts") or {}).get("UP") or {}
        chk("집계: 미발송 4분류(사후·지속 미확인·중복·기타)",
            s2["non_send"]["post_facto"] >= 1 and rc.get("duplicate", 0) >= 1
            and rc.get("other", 0) >= 1, {"non_send": s2["non_send"], "rounds": rc})
        chk("집계: 관측 알림 뮤트 건을 숨기지 않고 따로 센다(2.10.0)",
            s2["non_send"].get("muted", 0) >= 1
            and s2["markets"]["UP"]["ongoing"].get("muted", 0) >= 1
            and "뮤트" in s2["totals"]["lines"][0],
            {"non_send_muted": s2["non_send"].get("muted"),
             "line": s2["totals"]["lines"][0][:200]})
        chk("집계: 5단 시각 지연(기준충족→봉수신 p50)",
            (s2["markets"]["UP"]["stages"] or {}).get("p50", {}).get("trigger_to_receipt") == 90,
            s2["markets"]["UP"].get("stages"))
        chk("집계: 발송 이후 가격 경로(지평별 p50)",
            s2["markets"]["UP"]["path"]["ret_p50"].get(900) is not None
            and s2["paths_summary"]["n_events"] >= 1, s2["markets"]["UP"].get("path"))
        chk("집계: 미검증 참고 발송을 검증 통과와 분리",
            s2["totals"]["precursor"].get("sent_unverified") == 1
            and s2["totals"]["precursor"].get("sent_verified") == 1
            and "미검증 참고 1" in s2["totals"]["lines"][0],
            {"precursor": s2["totals"]["precursor"], "line": s2["totals"]["lines"][0][:160]})
        m2 = (s2.get("precursor_monitor") or {}).get("UP") or {}
        chk("집계: 미검증 참고 발송의 이후 채점 연결(목표 도달·경로·손익)",
            m2.get("sent_unverified") == 1 and m2.get("scored") == 1
            and m2.get("n_path", 0) >= 3, m2)
        chk("집계: 회차별 봉 스캔 연결 상태(시장별)",
            (s.get("scan") or {}).get("UP", {}).get("rounds", 0) >= 1, s.get("scan"))
        chk("집계: 시장별 1줄", len(t["lines"]) == 3 and "[급등 전조]" in t["lines"][0],
            t["lines"][0][:120])

        # ── 14) A139 4줄 압축(2026-12-06 정욱님 직접 승인) — 관측·전조 모두 4줄,
        #      P107 추격 금지 문구는 본문에서 빼고 detail_json.text_full 에만 보존한다.
        cdb = sqlite3.connect(tmp / "compact.db")
        cdb.executescript(SCHEMA)
        cmock = _MockSender(tmp / "mock_compact")
        cfg_c = json.loads(json.dumps(cfg))
        cfg_c["format"] = COMPACT_V1
        cfg_c["ongoing"].update(max_per_round=0, max_per_day={"UP": 0, "KR": 0, "US": 0})
        cfg_c["precursor"].update(allow_unverified=True, unverified_enabled_at=now - 86400,
                                  cooldown_sec=0, max_per_round=0,
                                  max_per_day={"UP": 0, "KR": 0, "US": 0})
        cfg_c["max_quote_per_round"] = 6
        saved_up_file = SURGE_FILES["UP"]
        cfile = tmp / "compact_surge.json"
        SURGE_FILES = dict(SURGE_FILES, UP=cfile)
        try:
            t_c = now + 9000
            cfile.write_text(json.dumps({"surges": []}), encoding="utf-8")
            cmock.now_override = t_c - 60
            ongoing_pass(cdb, now=t_c - 60, cfg=cfg_c, sender=cmock)          # 기준선 시드
            cent = dict(market="KRW-CMP", name="진행코인",
                        detected_at=datetime.fromtimestamp(t_c - 40, KST).isoformat(),
                        jump_pct_since_prev=7.5, prev_price=100.0, cur_price=107.5)
            cfile.write_text(json.dumps({"surges": [cent]}, ensure_ascii=False),
                             encoding="utf-8")
            global_obs["KRW-CMP"] = (107.9, t_c - 5, "live_ticker")
            cmock.now_override = t_c
            rc = ongoing_pass(cdb, now=t_c, cfg=cfg_c, sender=cmock)
            ctext = cmock.texts[-1] if cmock.texts else ""
            clines = ctext.split("\n")
            cjs = json.loads(cdb.execute("SELECT detail_json FROM surge_event"
                                         " WHERE symbol='KRW-CMP' AND stage='ongoing'").fetchone()[0])
            chk("4줄 압축(관측): 발송 본문이 정확히 4줄",
                rc["sent"] >= 1 and len(clines) == 4, clines)
            chk("4줄 압축(관측): 1줄 표제 + 기준가·관측가·현재가 라벨 구분",
                clines[0].startswith("⚡ 급등 관측 | 진행코인(CMP) UP +7.50%/5분")
                and "기준가 100.00원" in clines[1] and "관측가 107.50원" in clines[1]
                and "현재가 107.90원" in clines[1], clines[:2])
            chk("4줄 압축(관측): 3줄에 관측·발송 시각과 경과가 있다",
                ("%s 관측 → %s 발송" % (hhmmss(t_c - 40), hhmmss(t_c))) in clines[2], clines[2])
            chk("4줄 압축(관측): 마지막 줄이 '관측(예측 아님)·추가 상승·반등·급락위험 미검증'(A245)",
                clines[3] == COMPACT_DISCLAIMER["ongoing"]
                and "관측(예측 아님)" in clines[3] and "급락위험" in clines[3], clines[3])
            chk("4줄 압축: P107 추격 금지 문구는 본문에서 빠지고 내부 기록(text_full)에만 남는다",
                "추격" not in ctext and "P107" not in ctext and "⚠️" not in ctext
                and "추격 매수 금지" in (cjs.get("text_full") or "")
                and "※ 사후 관측" in (cjs.get("text_full") or "")
                and "측정 구간" in (cjs.get("text_full") or ""),
                {"body": ctext.replace("\n", " / ")[:200],
                 "text_full_head": (cjs.get("text_full") or "")[:80]})
            chk("4줄 압축: 원장 text=4줄 본문, text_full=전체 본문으로 같이 남는다",
                (cjs.get("text") or "").count("\n") == 3 and cjs.get("text") == ctext
                and (cjs.get("text_full") or "").count("\n") >= 6, cjs.get("text_full", "")[:60])
            # 전조 — 과거 통계 3종(최대상승폭 중앙값·조건부 승률·전략 평균손익)을 n 과 함께 4줄에
            cmock.now_override = t_c + 100
            cpre = alert_candidate(cdb, market="UP", symbol="KRW-CU", symbol_name="압축코인",
                                   rec_id="recCMP1", tier="전진검증 중", recv_ts=t_c + 60,
                                   decision_ts=t_c + 100, observed_px=101.0,
                                   valid_until=t_c + 1900, rationale="60분 +1.2",
                                   items=items_u, stats=stats_u, cfg=cfg_c, sender=cmock,
                                   now=t_c + 100)
            ptext = cmock.texts[-1] if cmock.texts else ""
            plines = ptext.split("\n")
            pjs = json.loads(cdb.execute("SELECT detail_json FROM surge_event"
                                        " WHERE event_key='rec|recCMP1'").fetchone()[0])
            chk("4줄 압축: 발송 본문이 정확히 4줄 + A245 표제·라벨",
                cpre["sent"] and len(plines) == 4
                and plines[0].startswith("⚡ 상승 연구 후보 | 압축코인(CU) UP · UP_GEN3/V3.1"), plines)
            chk("4줄 압축: 기준가·과거 최대상승폭 중앙값·과거 조건부 승률(n)",
                "기준가 101.00원" in plines[1] and "과거 최대상승폭 중앙값 +1.12%" in plines[1]
                and "과거 조건부 승률 43.4%" in plines[1] and "(n=134)" in plines[1], plines[1])
            chk("4줄 압축: 전략 비용후 평균손익(n)·등급",
                "전략 비용후 평균손익 -0.27%p" in plines[2] and "(n=134)" in plines[2]
                and "등급 전진검증 중" in plines[2], plines[2])
            chk("4줄 압축: 마지막 줄이 A245 미검증·급등 선행 아님",
                plines[3] == COMPACT_DISCLAIMER["precursor"], plines[3])
            chk("4줄 압축: 전체 본문(근거·유효시간·전략손익)은 text_full 에 보존",
                "근거:" not in ptext and "유효" not in ptext
                and "근거:" in (pjs.get("alert", {}).get("text_full") or "")
                and "유효" in (pjs.get("alert", {}).get("text_full") or "")
                and "전략 비용후 평균손익" in (pjs.get("alert", {}).get("text_full") or ""),
                (pjs.get("alert", {}).get("text_full") or "")[:120])
            chk("4줄 압축: 숫자는 전체 본문과 압축 본문이 같다(단일 계산)",
                all(x in (pjs.get("alert", {}).get("text_full") or "")
                    for x in ("+1.12%", "43.4%", "n=134"))
                and "+7.50%" in (cjs.get("text_full") or ""),
                [k for k in ("+1.12%", "43.4%", "n=134")])
        finally:
            SURGE_FILES = dict(SURGE_FILES, UP=saved_up_file)
            cdb.close()
    finally:
        globals()["observe_now"] = real_observe
        for _k, _v in saved_ledger_env.items():
            if _v is None:
                os.environ.pop(_k, None)
            else:
                os.environ[_k] = _v
        os.environ.pop("REC_SURGE_ALERT_NO_SEND", None)
        reset_sender()
        SURGE_FILES = saved_files
        DELIVERY_LEDGER = saved_ledger
        BARS_DB = saved_bars_all
        con.close()
    # ── A245 표시 의미 분리 — 과거 통계 ↔ 미래 도달확률 (fail-closed)
    chk("A245: 보정 정보 없는 신호는 제목 '상승 연구 후보'",
        research_title(target_pct=5.0, horizon_min=30, eligible=False) == "상승 연구 후보")
    _tgt = dict(target_pct=5.0, horizon_min=30, target_prob=0.58, target_calibrated=True,
                prospective_verified=True, artifact_id="calib-UP-20261208",
                research_evidence="EVD-A245-01", selection_eligible=True, label_horizon="30m")
    chk("A245: 보정·전진검증+artifact 정체성·연구 증거·확률 적격·지평이 모두 있으면 자격",
        target_probability_eligible(target=_tgt))
    _missing = []
    for _k in ("target_calibrated", "prospective_verified", "artifact_id", "research_evidence",
               "selection_eligible", "label_horizon", "target_prob", "horizon_min"):
        _t = dict(_tgt)
        _t.pop(_k)
        if target_probability_eligible(target=_t):
            _missing.append(_k)
    chk("A245: 자격 요소 하나라도 빠지면 미자격(fail-closed)", not _missing, _missing)
    chk("A245: targetCalibrated/prospectiveVerified 가 문자열 'true' 면 미자격(엄격 비교)",
        not target_probability_eligible(target=dict(_tgt, target_calibrated="true"))
        and not target_probability_eligible(target=dict(_tgt, prospective_verified="true")))
    chk("A245: 자격이 있을 때만 목표/지평별 제목(폭등·강한 급등·급등·강한 상승)",
        research_title(target_pct=20, horizon_min=60, eligible=True) == "폭등 연구 후보"
        and research_title(target_pct=10, horizon_min=30, eligible=True) == "강한 급등 연구 후보"
        and research_title(target_pct=5, horizon_min=60, eligible=True) == "급등 연구 후보"
        and research_title(target_pct=3, horizon_min=5, eligible=True) == "급등 연구 후보"
        and research_title(target_pct=3, horizon_min=30, eligible=True) == "강한 상승 연구 후보"
        and research_title(target_pct=2, horizon_min=30, eligible=True) == "상승 연구 후보")
    _big = compact_precursor_text(market="UP", symbol="KRW-BIG", name="과거통계", version="UP_GEN3/V3.1",
                                  tier="전진검증 중", decided_at=now_epoch(), observed_px=100.0,
                                  exp_rise_pct=8.2, exp_rise_n=120, hit_rate=0.71, hit_n=120,
                                  mean_pct=0.31, n_forward=571)
    chk("A245: 과거 MFE 중앙값이 5% 이상이어도 그것만으로 급등 제목·미래 확률을 주지 않는다",
        "급등" not in _big.splitlines()[0] and "상승 연구 후보" in _big.splitlines()[0]
        and "목표 도달확률·시간 미검증" in _big, _big)
    _elig = compact_precursor_text(market="UP", symbol="KRW-ELG", name="자격코인", version="UP_GEN3/V3.1",
                                   tier="전진검증 중", decided_at=now_epoch(), observed_px=100.0,
                                   exp_rise_pct=1.2, exp_rise_n=120, hit_rate=0.44, hit_n=120,
                                   mean_pct=0.25, n_forward=571, target=_tgt)
    chk("A245: 자격 신호는 '모형 추정 도달확률(전진검증)'·목표/지평을 적는다",
        _elig.splitlines()[0].startswith("⚡ 급등 연구 후보 | 자격코인(ELG)")
        and "모형 추정 도달확률(전진검증) 58.0%" in _elig
        and "목표 +5.0% / 30분" in _elig
        and COMPACT_DISCLAIMER["precursor_verified"] in _elig, _elig)
    ok = sum(1 for c in checks if c["ok"])
    return {"kind": "rec_surge_alert_selftest", "at": iso(now_epoch()), "passed": ok,
            "total": len(checks), "all_pass": ok == len(checks), "checks": checks,
            "mock_sent": mock.sent, "tmp": str(tmp)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pass", dest="do_pass", action="store_true")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--recent", type=int, default=0)
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--bar-scan-report", action="store_true",
                    help="1분봉 DB 직접 스캔 재생(원장·발송 0, 읽기 전용)")
    ap.add_argument("--track-paths", action="store_true",
                    help="발송(관측) 시점 이후 5·15·30분 가격 경로 기록(원장에 추가만)")
    ap.add_argument("--monitor", action="store_true",
                    help="발송한 전조(검증·미검증 참고)의 이후 채점 연결 상태(읽기 전용)")
    ap.add_argument("--callback", action="store_true",
                    help="A139 ④ 수집 완료 즉시 판정 — 자기 state/ DB·잠금·짧은 예산으로 한 회차")
    ap.add_argument("--seed-baseline", action="store_true",
                    help="콜백 기준선 시드(과거 봉을 지금 알림처럼 보내지 않는다)")
    ap.add_argument("--db", default=None)
    ap.add_argument("--from", dest="from_iso", default=None)
    ap.add_argument("--to", dest="to_iso", default=None)
    ap.add_argument("--market", default="UP", choices=list(MARKETS))
    ap.add_argument("--verbose", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        r = selftest()
        print(json.dumps({k: r[k] for k in ("passed", "total", "all_pass", "mock_sent", "tmp")},
                         ensure_ascii=False))
        for c in r["checks"]:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
                  ("" if c["ok"] else "  %s" % (c["detail"],)))
        return 0 if r["all_pass"] else 1
    if a.bar_scan_report:
        cfg = load_config()
        now = now_epoch()
        to_ep = parse_ts(a.to_iso) or now
        lo_ep = parse_ts(a.from_iso) or (to_ep - 3600)
        ents, info = scan_bars_direct(a.market, since_ep=lo_ep, now=to_ep, cfg=cfg,
                                     until_ep=to_ep, max_age_sec=max(60, to_ep - lo_ep))
        out = dict(market=a.market, **info, n=len(ents), events=[
            dict(symbol=e["symbol"], detected=iso(e["detected_ts"]),
                 bar=iso(e["bar_ts"]), recv=(iso(e["recv_ts"]) if e.get("recv_ts") else None),
                 recv_lag_sec=((int(e["recv_ts"]) - e["bar_ts"]) if e.get("recv_ts") else None),
                 jump_pct=e["jump_pct"], prev_px=e["prev_px"], cur_px=e["cur_px"],
                 turnover_krw=e.get("turnover_krw"), name=_name(a.market, e["symbol"]))
            for e in ents])
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0
    db = Path(a.db) if a.db else resolve_db()
    if a.callback or a.seed_baseline:
        # A139 ④ — 수집기 check.sh 가 1분봉 수집 직후 부른다. 이 프로세스는 **자기 state/** 에만 쓴다.
        #   쓰기 가능한 경로는 REC_WORK_DIR(수집기 state)·REC_LIVE_DB(콜백 DB) 두 개뿐이다.
        cfg = load_config()
        cc = cfg.get("callback") or {}
        work = WORK
        cdb = Path(a.db) if a.db else Path(os.environ.get("REC_LIVE_DB") or CALLBACK_DEFAULT_DB)
        now = now_epoch()
        res = dict(at=iso(now), version=VERSION, db=str(cdb), callback=True,
                   enabled=bool(cfg.get("enabled") and cc.get("enabled")),
                   markets=list(_callback_markets(cfg)))
        if not res["enabled"]:
            res["result"] = "disabled"
        else:
            try:
                cdb.parent.mkdir(parents=True, exist_ok=True)
            except OSError:
                pass
            con = sqlite3.connect(str(cdb), timeout=10)
            con.execute("PRAGMA busy_timeout=8000")
            try:
                ensure_schema(con)
                if a.seed_baseline:
                    look = int(cc.get("seed_lookback_sec") or 600)
                    for m in _callback_markets(cfg):
                        _cursor_set(con, m, now, note="callback_baseline_seed(과거 기록 미발송)")
                        _bar_cursor_set(con, m, max(0, now - look),
                                        note="callback_baseline_seed(%ds 창)" % look)
                    res["result"] = "baseline_seeded"
                else:
                    r = ongoing_pass(con, now=now, cfg=cfg,
                                     budget_sec=float(cc.get("budget_sec") or 6.0),
                                     callback=True, verbose=a.verbose)
                    res.update(result="ran", sent=r.get("sent"), lock=r.get("lock"),
                               mode=r.get("mode_note"), elapsed_ms=r.get("elapsed_ms"),
                               duplicate=r.get("duplicate"),
                               post_facto=r.get("post_facto"),
                               continuation_unverified=r.get("continuation_unverified"),
                               rate_limited=r.get("rate_limited"), failed=r.get("failed"),
                               markets_res=dict((m, dict(n_new=v.get("n_new"),
                                                          n_sent=v.get("n_sent"),
                                                          n_bar_added=v.get("n_bar_added"),
                                                          scan=(v.get("bar_scan") or {}).get("n_raw"),
                                                          err=v.get("error")))
                                                 for m, v in (r.get("markets") or {}).items()),
                               events=[e for e in (r.get("events") or [])][:8])
            except Exception as exc:                     # 수집 회차를 깨지 않는다 — 사유만 남긴다
                res.update(result="error", error="%s:%s" % (type(exc).__name__, exc))
            finally:
                con.close()
        try:
            work.mkdir(parents=True, exist_ok=True)
            (work / "surge_callback_state.json").write_text(
                json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
            with open(work / "surge_callback.log", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(dict(t=res["at"], result=res.get("result"),
                                         sent=res.get("sent"), lock=res.get("lock"),
                                         dur_ms=res.get("elapsed_ms"),
                                         scan=res.get("markets_res"),
                                         err=res.get("error")), ensure_ascii=False) + "\n")
        except OSError:
            pass
        print(json.dumps(res, ensure_ascii=False))
        return 0
    if a.track_paths:
        con = sqlite3.connect(str(db))
        con.execute("PRAGMA busy_timeout=15000")
        try:
            ensure_schema(con)
            r = track_paths(con, cfg=load_config(), verbose=a.verbose)
        finally:
            con.close()
        print(json.dumps(r, ensure_ascii=False, indent=1))
        return 0
    if a.do_pass:
        cfg = load_config()
        con = sqlite3.connect(str(db))
        con.execute("PRAGMA busy_timeout=15000")
        try:
            ensure_schema(con)
            r = ongoing_pass(con, cfg=cfg, verbose=a.verbose)
        finally:
            con.close()
        print(json.dumps({k: r[k] for k in ("at", "enabled", "sent", "post_facto", "duplicate",
                                           "rate_limited", "failed", "continuation_unverified",
                                           "transitions", "mode_note", "elapsed_ms")},
                         ensure_ascii=False, indent=1))
        for m, v in r["markets"].items():
            print("  %s 신규 %d·발송 %d·사후 %d·미확인 %d·중복 %d·한도 %d·실패 %d%s"
                  % (m, v["n_new"], v["n_sent"], v["n_post_facto"],
                     v["n_continuation_unverified"], v["n_duplicate"], v["n_rate_limited"],
                     v["n_failed"], (" · " + v["error"]) if v["error"] else ""))
            bs = v.get("bar_scan") or {}
            print("    · 1분봉 스캔 %s건(%d마켓·%d봉·%dms%s) · 보탬 %d"
                  % (bs.get("n_raw", "-"), bs.get("symbols", 0), bs.get("bars", 0),
                     bs.get("elapsed_ms", 0), (" · " + bs["error"]) if bs.get("error") else "",
                     v.get("n_bar_added", 0) or 0))
        return 0
    if a.monitor:
        con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        try:
            if not con.execute("SELECT name FROM sqlite_master WHERE name='surge_event'").fetchone():
                print(json.dumps(dict(error="surge_event_missing"), ensure_ascii=False))
                return 0
            now = now_epoch()
            mon, err = precursor_monitor(con, lo_ep=now - 7 * 86400, hi_ep=now + 1)
            print(json.dumps(dict(at=iso(now), error=err, monitor=mon), ensure_ascii=False, indent=1))
        finally:
            con.close()
        return 0
    if a.summary:
        print(json.dumps(daily_summary(db_path=db), ensure_ascii=False, indent=1))
        return 0
    if a.recent:
        con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        try:
            if not con.execute("SELECT name FROM sqlite_master WHERE name='surge_event'").fetchone():
                print("surge_event 표 없음 — 아직 회차가 돌지 않았다")
                return 0
            for r in recent_events(con, a.recent):
                print(json.dumps(r, ensure_ascii=False))
        finally:
            con.close()
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
