# [급등 전조 · 미검증 참고] 예측 발송 연결 — 구현·검증 보고

- 작업: `handoffs/🔓-급등전조-미검증참고-예측발송-연결` (사용자 승인 #22632·#22640, 모니터링 강조 #22652)
- 적용: 2026-11-28 20:10 KST (`precursor.unverified_enabled_at = 1795864200`)
- 코드: `research/rec_surge_alert.py` **2.3.0**, `research/rec_market_link.py`(items 전략명·회차 경로 추적 연결), 설정 `research/.p84_track_b/rec_surge_alert.json`

## 1. 무엇이 열렸나 (그리고 무엇이 그대로 잠겨 있나)

| 항목 | 변경 전 | 변경 후 |
|---|---|---|
| `[급등 전조]`(검증 = `매수 검토 가능`) | 발송 | 그대로 발송 |
| `전진검증 중`·`실험 후보`(미검증) | `SHADOW_ONLY`(원장만) | **`[급등 전조 · 미검증 참고]` 발송** |
| `매수 부적합` | 원장만 | **원장만 유지**(부적합은 미검증이 아니다) |
| `[매수 검토]` 3중 잠금 | `live_enabled=false` | **그대로 잠김**(손대지 않음) |
| 쿨다운/한도 | 1시간 / 회차 2 / 일일 UP24·KR12·US12 | **그대로, 검증·미검증 합산 공유** |
| 과거 기록 | — | **소급 발송 없음**(적용 시각 이전 판단은 `SHADOW_ONLY` + 사유 기록) |

설정 키(추가): `precursor.allow_unverified`, `unverified_tiers`, `unverified_enabled_at`.

## 2. 메시지 본문 (실제 발송분 1076)

```
[급등 전조 · 미검증 참고] 메디블록 (KRW-MED) · 업비트
전략 UP_GEN3/V3.1 · 등급 전진검증 중 · 전진 590건
기준가 1.69 (판단 20:13:31) · 검토 범위 1.69~1.69
예상 상승폭 +1.10% (과거 청산 MFE 중앙값 n=590 · 비용 전) · 목표(TP) +3.00%
상승 예측 확률 43.0% (전진 승률 n=590 · 95% 하한 39.1%)
현재 검증 성적: 미검증 참고용 · 전진 590건 비용차감 평균 -0.29%p · 95% CI [-0.60, +0.02]%p · 과거 최악 낙폭 -42.4%p · 매수 지시 아님
근거: UP_GEN3 전진 장부 신호 · 60분 -3.429 · 당일위치 0.125 · 60분거래대금 232729106.0
예상 시간 범위: 판단 후 60분 · 도달 시간 미측정
유효 20:28:31까지
※ 미검증 참고 — 매수 지시 아님 · 실주문 없음
```

값의 출처(지어내지 않음):
- 예상 상승폭 = `items.exp_rise_pct` (판단 시점까지 청산된 같은 전략 MFE 중앙값, `expected_upside.EXP_UP_MFE_WF1`, 미래정보 없음) + `items.sell_target_pct`(전략 TP)
- 상승 예측 확률 = 모형 확률(`model_prob`, 실측된 경우만) → 없으면 **전진 승률**(`stats.hit`, 비용차감 pnl>0 비율, `stats.hit_ci_low` Wilson)
- 현재 검증 성적 = `stats.n / mean / ci_low / ci_high` + `items.downside_risk_pct`(과거 최악 MAE)
- 표본이 없으면 “미측정”으로 표기(KR은 전진 청산 0건 → 미측정).

## 3. 발송 → 이후 모니터링·채점 연결

발송 시점 값은 `surge_event.detail_json.alert`에 고정:

```json
{"unverified": true, "base_px": 1.69, "base_ts": 1795864411, "strategy": "UP_GEN3",
 "version": "UP_GEN3/V3.1", "tier": "전진검증 중", "target_pct": 3.0, "stop_pct": -42.431,
 "cost_bp": 20.0, "horizon_sec": 3600, "window_sec": 7200,
 "exp_rise_pct": 1.0975, "exp_rise_basis_n": 590, "exp_rise_state": "estimated",
 "pred_prob": 0.4305, "pred_prob_basis": "forward_win_rate", "pred_prob_n": 590,
 "pred_prob_ci_low": 0.3911, "mean_pct": -0.2861, "ci_low": -0.5959, "ci_high": 0.0237,
 "downside_pct": -42.431, "sent_at": "2026-11-28T20:16:57", "text": "…전문…"}
```

기존 원장과의 연결(새 채점 기준을 만들지 않음):

| 축 | 원장 | 확인 |
|---|---|---|
| 송신 시도 | `delivery_attempt`(rec_id·message_id·ok) | 2행(1076·1077) 기록 확인 |
| 메시지↔추천 | `message_link`(kind=`surge_precursor_unverified`) | 2행 확인 |
| 판단 시점 예측 | `judgment_record`(exp_rise_pct=1.0975, model_prob=unmeasured) | 일치 |
| 목표 도달·경로 | `shadow_handoff`(entry_ref=발송 기준가, TP 3%, horizon 3600) → `rec_shadow_score`가 1분봉 고저로 hit_target/hit_stop/max/min/end 채점 | PENDING 등록 확인 |
| 발송 후 5·15·30분 | `surge_path`(base_kind=`sent_price`, base=발송 관측가) | 실측: KRW-MED 5분 ret 0.0%/MFE 0.0%, KRW-PRL 5분 +0.225% |
| 비용차감 손익 | `outcome`(원장 청산 연결, realized_pct) | 청산 시 자동 연결(기존 `link_outcomes`) |
| 집계 | `summarize()` → `surge_alerts.precursor.{sent_verified,sent_unverified,monitor}` · `--monitor` CLI | 동작 확인 |

## 4. 검증 결과

| 시험 | 결과 |
|---|---|
| `python3 research/rec_surge_alert.py --selftest` (`REC_SURGE_ALERT_NO_SEND=1`) | **50/50 PASS** (신규 10항목 포함) |
| `python3 research/rec_market_link.py --lifecycle-test` | **26/26 PASS** |
| `python3 research/rec_market_link.py --selftest` | **23/23 PASS** |
| `scheduled-action check scheduled-actions/🚀-실시간-추천-발송-연결` | **quiet(exit 1)** |
| 운영 첫 발송 | 20:16:57 KRW-MED(1076) · 20:16:59 KRW-PRL(1077) · 20:27:00 KRW-IQ(1079) |
| 소급 차단 | 20:11:47 KRW-SKY → `SHADOW_ONLY` “미검증 발송 적용 전 판단(20:08:29 < 20:10:00)” |
| 한도 | 같은 라운드 KRW-W → `RATE_LIMITED` “회차 한도 2건” |
| 잠금 | `rec_send_gate.json live_enabled=false`, 승인 0건 유지 |

신규 회귀 항목: 헤더·본문 4요소 표기 / 적용 시각 이전 소급 금지 / `매수 부적합` 미발송 / 스냅숏 고정 / `delivery_attempt`·`message_link` 기록 / 전조 `sent_price` 기준 5·15·30분 경로 / 발송 후 목표 도달·경로·손익의 rec_id 연결 / 집계 분리.

## 5. 남은 것 / 다음 손볼 곳

1. **04시 보고 7-2b 문구**: 전조 0건 시장에 “`전진검증 중`·`실험 후보`는 … 텔레그램으로 보내지 않는다”가 자동 출력된다(이제 사실과 다름). `daily_report_generator.py`는 다른 작업이 수정 중이라 이번에 손대지 않았다 — 그 작업 종료 후 “미검증 참고로 발송”으로 고칠 것.
2. **shadow 채점 대기 410건**: `score_pass(limit=10)`이 오래된 순으로 처리해 신규 발송 건 채점이 수 시간 늦을 수 있다(경로·원장은 즉시 적재). 늦어도 같은 날 채점된다.
3. **알림 빈도**: 미검증 참고는 회차 2건·일일 UP 24/KR 12/US 12 상한까지 나간다. 사용량은 0원(파이썬 발송)이지만 텔레그램 체감량이 늘어난다.
4. KR·US는 주말 휴장으로 아직 미검증 참고 발송 실적이 없다(경로·설정만 연결).
