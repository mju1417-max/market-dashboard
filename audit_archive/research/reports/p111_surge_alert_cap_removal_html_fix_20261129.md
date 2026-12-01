# P111 — `[급등 전조]` 일일 상한 해제 + 텔레그램 HTML 400 수정 (2026-11-29)

정욱님 지시: **"더늘려야지 상한이어디있어 돈버는데"** (2026-11-29 14:10)
→ `[급등 전조 · 미검증 참고]` 일일 24건 상한 해제 + 오전 `SEND_FAILED` 9건(HTTP 400 `can't parse entities`) 원인 수정.

## 1. 무엇이 바뀌었나

| 항목 | 이전 | 이후 |
|---|---|---|
| `precursor.max_per_day` | UP 24 · KR 12 · US 12 | **UP 0 · KR 0 · US 0 = 무제한** |
| `precursor.max_per_round` | 2건 | **0 = 무제한** |
| 중복 발송 방지 | 같은 종목 1시간 쿨다운 · 같은 사건 같은 단계 중복 금지 | **그대로** |
| `매수 부적합` 제외 | 제외 | **그대로** |
| `[매수 검토]` 3중 잠금 | 잠김 | **그대로 잠김** |
| 본문 HTML | 동적 문자열 그대로 → `<` 가 태그로 오인 | **동적 문자열 `html.escape(quote=False)` + 발송 직전 `tg_html_safe()` 안전망** |
| `ongoing`(급등 진행 중) 한도 | 회차 3 · 일일 UP 30/KR 30/US 40 | **변경 없음**(이번 지시 대상 아님 — 아래 §5) |

- 코드: `research/rec_surge_alert.py` → `rec_surge_alert/2.5.1`
  - `_cap(value, default)`: **0 이하 = 무제한(None)**, 미설정 = 기본값. 전조·진행 중 게이트가 같은 규약을 쓴다.
  - `load_config`: `int(... or 30)` 이 **0 을 지워버리던** 결함 수정(설정 0 보존).
  - `esc()` / `tg_html_unsafe()` / `tg_html_safe()`: 이 파일 본문은 HTML 태그를 쓰지 않으므로, 태그가 아닌 꺾쇠는 엔티티로 바꾼다(정상 태그·기존 엔티티는 보존).
  - 동적 값 이스케이프: 종목명·등급·전략 버전·조건 버킷 라벨·근거(rationale)·도달 시간 문구·관측 기준(obs_basis)·수집기 맥락(context).
  - 본문 문구 `종목 자체 이력: 표본 부족(n=2 < 3)` → `표본 부족(n=2건, 최소 3건)`(실패를 만든 원천 문구 제거).
- 설정: `research/.p84_track_b/rec_surge_alert.json` (`version 2.5.1`, `precursor.max_per_round=0`, `max_per_day=0/0/0`, note 갱신)
- 문서: `scheduled-actions/🚀-실시간-추천-발송-연결/action.md` (미검증 참고 절의 한도 문구·2.5.1 절 추가)

## 2. HTTP 400 9건의 원인 (실측 확정)

- 실패 9건 전부 `send_state='SEND_FAILED'`, `detail_json.alert.cond.symbol_hist.n` = **1 또는 2**, `enough=false`
  → 본문에 `종목 자체 이력: 표본 부족(n=2 < 3)` 줄이 들어간 건과 **정확히 일치**.
- 그 줄의 `<` 가 유일한 원시 꺾쇠였고, 텔레그램은 `<` 다음 글자가 태그 이름이 아니면 `Unsupported start tag ""` 로 거부한다(파서 최소 재현으로 동일 오류 문자열 확인).
- 실패 목록: KRW-AHT·META2·WAXP·FOLD·MET2·MLK·CHZ·COW·OP (09:11:25~09:41:12, 9건).

## 3. 검증 (전부 실제 실행)

| 검증 | 결과 |
|---|---|
| `rec_surge_alert.py --selftest` | **73/73 PASS** (상한 해제 30건 전부 발송·설정 24/회차 2 는 그대로 걸림·쿨다운 유지·HTML 이스케이프·09:11 실패유형 재현 방지 포함) |
| `rec_lifecycle.py --selftest` | **25/25 PASS** |
| `rec_market_link.py --selftest` | **23/23 PASS** |
| `rec_market_link.py --lifecycle-test` | **26/26 PASS** (운영 텔레그램 원장 무변경 포함) |
| `scheduled-action check scheduled-actions/🚀-실시간-추천-발송-연결` | 2회 모두 **quiet(exit 1)** — 회차 OK, `last_error.txt` 0바이트 |
| 운영 설정 실측 | `load_config()` → `precursor.max_per_round=0→무제한`, `max_per_day 0/0/0→무제한`, `ongoing` 은 3·30/30/40 유지 |
| 운영 설정 + 운영 DB 사본 + 모의 발송자 | 30건 연속 **30 SENT · RATE_LIMITED 0**, 본문에 원시 `<` 0 |
| 실제 발송 여부 | 테스트는 전부 `REC_SURGE_ALERT_NO_SEND=1` 또는 모의 발송자 → **가짜 테스트 메시지 0건** |

운영 회차(14:16·14:17·14:19)는 새 코드(`rec_surge_alert/2.5.1`)로 정상 종료(OK, 2~19초).
**스케줄러가 직접 돌린 14:23:34 회차도 OK(2.98초·오류 0)** — `surge_alert.version=rec_surge_alert/2.5.1`, 이번 회차 신규 신호 0건이다.

## 4. 지금 상태 — "상한이 풀렸는데 아직 알림이 없는 이유"

- 오늘 전조 처리: **발송 24건(07:13~09:38) · 실패 9건 · 한도 차단 54건(08:34~11:13) · 부적합 제외 74건**.
- **11:00 이후 새로 판단된 신호 40건 중 39건이 `매수 부적합`**(규칙상 제외), 1건이 11:13 의 한도 차단. 즉 **11:13 이후 전조 대상 신호 자체가 없었다** → 상한을 풀어도 보낼 것이 없어 오늘 오후 알림이 없는 것은 정상 동작이다.
- 한도로 막혔던 54건·실패한 9건은 **소급 발송하지 않았다** — 판단 시각이 08:34~11:13 이고 유효시간(900초)이 지나 지금 보내면 사후 알림·추격 유도가 된다. 원장에는 `RATE_LIMITED`/`SEND_FAILED` 사유로 남아 있다.
- 앞으로 전조 대상(`전진검증 중`·`실험 후보`) 신호가 나오면 **한도 없이** 그 회차에 발송된다.

## 5. 남은 한도·위험 (알려 둘 것)

1. `ongoing`(급등 진행 중)은 **회차 3건 · 일일 UP 30/KR 30/US 40** 그대로다. 이번 지시는 전조 알림이었고, 진행 중 알림은 매수 신호가 아닌 사실 알림(추격 금지 문구 포함)이라 손대지 않았다. 필요하면 같은 방식(0=무제한)으로 바로 풀 수 있다.
2. 발송은 텔레그램 API 호출 1건당 0.5~2초다. 최근 회차 후보는 최대 6건(회차 2~19초, 상한 52초)이라 상한을 없애도 회차 시간 여유가 있다. 다만 아주 큰 버스트가 오면 429/타임아웃 가능성은 남고, 그때는 `SEND_FAILED` 로 원장에 남는다.
3. `[매수 검토]` 본문(`rec_pipeline.build_buy_review_message`)은 이번에 손대지 않았다(경로가 3중 잠금으로 닫혀 있음). 잠금이 열릴 때 근거 문구에 `<` 가 들어가면 같은 400 이 날 수 있으니 그때 같은 방식으로 막아야 한다.

## 6. 파일

- 코드: `research/rec_surge_alert.py` (2.5.1)
- 설정: `research/.p84_track_b/rec_surge_alert.json`
- 문서: `scheduled-actions/🚀-실시간-추천-발송-연결/action.md`
- 검증 스크래치: 운영 DB 사본은 검증 후 삭제했다(프로덕션 데이터 복제본을 남기지 않음).
- 셀프테스트 산출: `research/.p85_track_e/surge_alert_test/`, `.p85_track_e/lifecycle_test/`
