# GPT → Pickle 제83차 **트랙C** 보고서 — 04시 Python 자동 보고 생성기 · 알림 체계 통합 · 7항 수치 정합

> 생성 2026-11-24 13:5x KST · 지시 원문 `research/directives/gpt_83rd_directive_20261124.md` (7·8항)
> 작업 폴더 `research/.p83_track_c/` · 백업 `research/.p83_track_c/backup/`(4종, sha256 고정)
> 경계: **운영 텔레그램 발송 0건**(시험은 `TG_MOCK_DIR` 모의 경로만) · 실거래·동결 전략·수집기·예약 스케줄 **변경 0** · 원천 DB/원장은 전부 `mode=ro` + `PRAGMA query_only=ON`
> 산출물: 이 보고서 · 생성기 `research/daily_report_generator.py` · 미리보기 `research/reports/daily_auto_preview_20261124.md` + `research/evaluation_summaries/daily_auto_preview_20261124.json` · 백데이터 `research/evaluation_summaries/gpt_83rd_track_c_20261124.json` · 검증 `research/test_results/verify_p83_track_c_20261124.json` (**29/29 PASS**)

---

## 0. 한 줄 결론

**04:00 KST 보고를 이제 Python이 만든다.** 원장·DB 수신영수증·Shadow·텔레그램 발송원장·하트비트·연구 대기열을 읽어 7-2항 11개 항목을 3시장 전부 자동 집계하고, 본문 첫머리에 `자동 생성 · AI 검수 대기` 배지를 달며, AI가 검수 마커를 남기면 `AI 검수 완료`로 바뀐다. 같은 회차를 원장에서 다시 계산해 7-3의 다섯 수치를 **전부 재현**했다(133건·+1.1765%/건·GEN3 123건 +1.2748%/건·3슬롯 +5.7277%·MDD 3.501 vs 3.6022). 08:30 브리핑과 장마감 일일결산은 **텔레그램 발송을 끄고 04시 보고로 흡수**했고, 06시 검수팩은 내부 파일 전용으로 바꿨다. 30분 정기 보고 중단과 POSID 알림은 그대로 두었다. **29개 회귀 시험 전부 통과, 운영 발송 원장 0건 증가.**

---

## 1. 04:00 KST Python 자동 보고 생성기 (7-1① · 7-2)

### 1-1. 무엇을 어디서 읽는가 (실행 4.1초 · AI 호출 0 · 0원)

| 원천 | 경로 | 읽는 내용 |
|---|---|---|
| 전진검증 장부 7종 | `📊-업비트-전진검증-채점/state/forward_trades_gen3·zvol·gen2.json`, `🇰🇷-한국주식/…kr_s16·kr_vcp`, `🇺🇸-미국주식/…gen16·wave` | 신호·체결·확정청산·보유·대기, 진입/청산 시각, `pnl_pct`, MFE/MAE, `stats`, `last_run_at` |
| 모의투자 장부 | `📈-업비트-모의투자/state/portfolio.json` | closed_trades·보유·통산 stats |
| 1분봉 DB 3종 | `upbit_1m.db`·`kr_1m.db`·`us_1m.db` | 창 내 봉 수, `bar_receipts`(제때 도착한 봉만·백필 구분), 수신 지연 p50/p90, 20분 초과 공백, DB/WAL 크기, `fetch_log` 오류 |
| P78 Shadow | `🔬-p78-shadow-전진/state/p78_shadow.db` | ticks·signals(실행가능 포함)·exits(`net_after_cost`)·notify_log, 기원(scheduled_auto/manual_test) |
| 텔레그램 발송 원장 | `*/state/telegram_delivery.jsonl` + `rec_ledger.db#message_link` | 메시지 수, 서버 접수(ok+message_id), rec_id↔message_id 연결, 718 tag |
| 장애 | `*/meta.json`(check_fail_count), `*/state/check_heartbeat.log` | 상태 계수(fired/quiet/tg-sent/rc=N), 5분 루프 액션의 10분 초과 공백 |
| 연구·코드 | `.p78_work/research_queue.json`, `research/*.py`·`check.sh` mtime | 대기열 규모·우선순위, 창 내 변경 코드 목록 |
| 통합 보관물 | `research/.daily/absorbed_*.jsonl`, `audit_pack_*.md` | 08:30 브리핑·장마감 요약·06시 검수팩 |

전부 열기 전용이다. 이 생성기는 **어떤 원천에도 쓰지 않는다**(쓰기는 자기 산출물 2개와 발송 마커뿐).

### 1-2. 7-2항 → 구현 매핑 (본문 2절이 시장별로 이 순서를 그대로 반복)

| 7-2 요구 | 본문 위치 | 실측 예(UP, 11-23 04:00~11-24 04:00) |
|---|---|---|
| 실제 평가 범위와 공백 | (1) | 봉 139,604 · 종목 300 · 영수증 127,640건(백필 1,239) · **20분 초과 공백 185분**(00:54~04:00) · 신선 봉 지연 p50 254초/p90 527초 · 90초 초과 96.35% · DB 328.6MiB |
| 신규 추천 ID·서버 접수 | (2) | 창 내 발송 0건 · 4시 이후 발송 21건(730·732·733·738·746·748·749·755·760·763·766·768…)은 **4시 확정에 불포함** |
| 모의체결·확정청산·미확정 | (3) | GEN3 신호 934/체결 869/창 내 진입 123/확정 123/보유 84/대기 2 |
| 예측 상승폭·급등률 vs 실제 | (4) | 예측 상승폭 **미측정**(원장에 필드 없음) / 실현 +1.2748% · MFE +3.001% · MAE −1.359% · 95%CI [+0.3732, +2.1764] / 급등 37건(최대 유에스디에스 +21.57%) |
| 확률 보정 | (5) | `rec_ledger.outcome` 비어 있음 → **미측정**(0으로 대체하지 않음) |
| 포착률 | (6) | 급등 37건 중 60분 내 신호 포착 4건(10.8%) — 표본은 `surge_patterns` 보존분 한정 |
| 비용 차감 손익·낙폭 | (7) | 합 +156.472%p · 건당 +1.1765%p · **3슬롯 +5.7277% · 실현 MDD 3.501%** · 승 73/133 |
| 이전 버전 대비 변화 | (8) | 자동 생성 첫 회차라 직전 자동 JSON 없음 → 82차 기준값과 3절 대조, 다음 회차부터 Δ 자동 |
| 신규 연구·기각·Shadow | (9) | P78 이 시장 신호 351건(실행가능 209)·청산 6건(manual_test 4/scheduled_auto 2) · 19전략 `REJECTED` 유지 |
| 코드 변경·실제 실행 | 7절 | 창 내 변경 85건(mtime) · 대기열 9건(최우선 3건 표기) |
| AI 사용량·장애 | 6절 | 사용량 **미측정**(사유 명시) · 액션별 check_fail_count·하트비트·공백 표 |

KR·US도 같은 9개 항목을 각자 숫자로 채운다(KR 확정 0·US 확정 0, 0건은 "0으로 계상"이 아니라 `해당없음`으로 표기).

### 1-3. 상태 배지와 04:00 컷오프 (엄격 분리)

- 기본: `자동 생성 · AI 검수 대기`. AI가 `research/.daily/ai_review_YYYYMMDD.json`을 남기면 다음 생성부터 **`AI 검수 완료`**(마커 경로도 본문에 표기). 시험 C23·C24로 두 상태 모두 확인.
- 창은 **[전일 04:00, 당일 04:00)** 반개구간. **04:04 확정은 04시 확정에 들어가지 않는다.**
- 실증(C22): `UPBIT_GEN3-00614`는 exit 00:47·`settled_at` **04:00:22**다. 청산시각 기준 123건에 들어가고, `settled_at` 기준(117건)에서는 빠진다. 같은 배치(04:00:22)에 6건(00614~00619)이 묶여 있다.
- 그래서 본문 1절은 **청산시각 기준(주 지표)** 과 **`settled_at` 기준(참고 열)** 을 나란히 적고, 창 경계에서 5건(00486~00490, exit 11-23 02:11~02:30·settled 04:00:21)이 반대로 들어오는 것도 함께 밝힌다. `settled_at`은 배치 시각이라 **경계 판정 근거로 쓰지 않는다**는 규칙을 생성기 docstring과 8절 한계에 못 박았다.

### 1-4. 이번 회차 실제 산출물

| 파일 | 크기 | sha256(16) |
|---|---:|---|
| `research/reports/daily_auto_preview_20261124.md` | 16,545 B (197줄) | `a9cbaafbd52306cd` |
| `research/evaluation_summaries/daily_auto_preview_20261124.json` | 62,708 B | `db3a5c572b690cb2` |
| `research/daily_report_generator.py` | — | `0b416147496af3d5` |

- 실행: `python3 research/daily_report_generator.py --cutoff "2026-11-24 04:00"` → **4.1초**(warm) · 콜드 시 DB 전량 스캔 3회(각 1~2초) 포함 15~20초 추정.
- 발송: `--send`(같은 날짜·같은 기준시각은 본문이 조금 달라도 재발송 금지, 재발송은 `--force-send`). 이번 회차는 **미발송**(미리보기 목적).

---

## 2. 7-3 수치 정합 — 다섯 수치 전부 원장에서 재현

| 항목 | 기록(7-3) | 재계산(원장) | 판정 |
|---|---:|---:|---|
| UP 24h 모의 청산 | 133건 | **133건** (GEN3 123 + ZVOL 10) | 일치 |
| 133건 평균 | +1.1765%/건 | **+1.1765%/건** (합 +156.472%p) | 일치 |
| GEN3 123건 평균 | +1.2748%/건 | **+1.2748%/건** (합 +156.804%p) | 일치 |
| 3슬롯 자본곡선 | +5.7277% | **+5.7277%** (슬롯 탈락 105건) | 일치 |
| 실현 MDD | 보고 3.501% / 재현 3.6022% (**0.10%p 미해명**) | 3.5010% | **두 값 병기** |
| 텔레그램 718 | 서버 접수된 **점검** 메시지 | `[테스트 · 🧪점검] 82차 message_id 원장 실증` · server_accepted=true · refs=`049cde52…`/`UPBIT_GEN3-00727`/KRW-OPEN | 확인 |

**분리 원칙(본문 3절에 그대로 명시):**
- (a) 133건 = GEN3 123 + ZVOL 10. **+1.1765%는 133건 전체 평균**, **+1.2748%는 GEN3 123건만의 평균**이다. 두 숫자를 섞어 쓰지 않는다.
- (b) **실발송으로 증명된 추천**은 `message_link`의 **rec_id 7건**(메시지 7건, 그중 점검 메시지 718 경유 1건). 모의 청산 133건과 **분모가 다르므로 합산하지 않는다**. 서버 접수만 확인, 단말 수신·열람은 미측정.
- (c) 3슬롯 +5.7277%는 3슬롯 회계(1건당 자본 1/3·진입시각 순·청산 복리)이며, MDD는 보고 3.501%와 트랙B 재현 3.6022%의 **0.10%p 차이를 미해명으로 남긴 채 두 값을 병기**한다.
- (d) 718은 **점검(probe) 메시지**다. 추천 실적 건수로 세지 않는다.

> 참고: 이번 생성기는 `08_std_table.capital_curve`와 같은 모형을 그대로 구현해 3.501%를 재현했다. 트랙B의 3.6022%는 같은 수익률(+5.7277%)에서 MDD만 다른데, 이는 MDD 산정 가정 차이로 보이며 **이번에도 확정하지 못했다**(추정 금지 원칙에 따라 미해명 유지).

---

## 3. 알림 체계 통합 (7-1) — 최소 수정 + 백업 + 회귀

### 3-1. 바꾼 것 (4개 파일, diff는 아래와 같음)

| 파일 | 변경 | diff |
|---|---|---|
| `research/telegram_reporter.py` | ① `--morning` → **텔레그램 발송 없이** `research/.daily/absorbed_YYYYMMDD.jsonl`(kind=morning_briefing) 보관 ② `--daily-direct` → 발송 대신 kind=daily_digest 보관(종전 직송은 시험용 `--daily-digest-direct-send`) ③ `--audit-pack` → `research/.daily/audit_pack_YYYYMMDD.md` **파일 전용** ④ 시험용 `TG_MOCK_DIR`(네트워크 무접촉 모의 발송) · `--absorb-dir` ⑤ 하루 1회 가드 유지 | +180 / −41 |
| `📈-업비트-모의투자-분석/check.sh` | 주석·의미 동기화 + **08:30 창의 수집 예산 22초 축소 제거**(브리핑 발송이 없어져 근거 소멸) | +10 / −9 |
| `🇰🇷-한국주식-패턴-분석/check.sh` | postclose 결산 주석 동기화 | +3 / −2 |
| `🇺🇸-미국주식-패턴-분석/check.sh` | 미국장 일일결산 주석 동기화 | +2 / −1 |
| `🌅-매일-04시-종합-성과-리뷰-보고서/action.md` | **6절 신설**: Python 자동 생성 → AI 검수(마커) → 발송 순서, 통합 채널, 연구 대기열 Python 분할 실행 | 문서 |
| 3개 시장 `action.md` | 83차 7-1 반영 한 줄(직송 중단·04시 통합) — 문서가 동작과 어긋나면 다음 회차가 직송을 되살리므로 동기화 | 문서 3줄 |

check.sh의 **호출 자체는 그대로** 두었다(리포터가 흡수하므로 셸 로직·종료코드 경로를 건드리지 않는 것이 가장 안전하다). 08:30 예산 축소만 근거가 사라져 제거했고, 06:00 검수팩 예산 축소는 그대로 유지했다.

### 3-2. 동작 증명 (모의 발송 회귀 시험)

| 시험 | 내용 | 결과 |
|---|---|---|
| C07·C08 | 아침 브리핑: 보관 파일 생성·`telegram_sent=false`·모의 발송 0건 / 2회차 rc=1 | PASS |
| C09·C10 | 06시 검수팩: `audit_pack_YYYYMMDD.md` 생성(머리말 `telegram_sent=false`)·모의 0건 / 2회차 rc=1 | PASS |
| C11·C12 | 일일결산: 보관(absorbed kind=daily_digest)·**pending 삭제**·모의 0건·스냅샷 `daily_direct_telegram_sent=false` / 같은 날 2회차 중복 가드 rc=1 | PASS |
| C13 | 30분 정기 보고 **중단 유지**(이벤트·급등 없음 → rc=1 "정기 보고 생략") | PASS |
| C14 | 모의 발송 경로 자체 동작(`mock: true`만 기록) | PASS |
| C15·C16 | POSID 경로 보존(정적) + `--market posid --dry-run` 무예외 | PASS |
| C25·C26 | 04시 보고 `--send`: 모의 1건·마커 기록 / 같은 회차 재발송 가드 | PASS |
| C28 | **운영 `telegram_delivery.jsonl` 5곳 줄 수·sha256 before/after 동일 → 0건 증가** | PASS |

### 3-3. 유지한 것
30분 정기 투자 보고 **중단 상태**(`user_directive_15737`, `periodic_skipped_reason`) · POSID 중요 소식 알림 · 급등 속보(`surge_burst` 문턱) · 체결/청산 `--events-only` · 장애 알림. 이 경로는 코드 변경 없음(C13·C15로 확인).

### 3-4. 백업·복원
`research/.p83_track_c/backup/` (sha256 `SHA256SUMS.txt` 고정, C06으로 무결성 확인)

```sh
cp research/.p83_track_c/backup/telegram_reporter.py.bak_20261124 research/telegram_reporter.py
cp research/.p83_track_c/backup/check.sh.upbit.bak_20261124 'scheduled-actions/📈-업비트-모의투자-분석/check.sh'
cp research/.p83_track_c/backup/check.sh.kr.bak_20261124   'scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh'
cp research/.p83_track_c/backup/check.sh.us.bak_20261124   'scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh'
```

---

## 4. 회귀 시험 결과 — **29/29 PASS**

`research/test_results/verify_p83_track_c_20261124.json` (각 시험의 실행 명령·rc·증거 JSON 포함)

C01·C02 py_compile · C03~C05 `sh -n` 3종 · C06 백업 해시 · C07~C14 알림 통합·중복·중단 유지 · C15·C16 POSID 보존 · C17 생성기 실행 · C18 7-2 9항목×3시장 존재 · C19 7-3·7-1 핵심 표기 · C20 정합 5종 일치 · C21 04:00 경계 · C22 04:04 확정 제외 실증 · C23·C24 배지 2상태 · C25·C26 발송·중복 가드 · C27 재실행 결정성 · C28 운영 채널 무접촉 · C29 check.sh 연결 정적 확인.

재현: `python3 research/.p83_track_c/tests/run_tests.py`

---

## 5. 남은 위험·미확인·다음 조치

1. **check.sh 샌드박스 쓰기 범위(가장 중요).** 액션 check.sh는 자기 `state/` 밖이 읽기전용일 수 있다. 그래서 보관 경로를 **① `research/.daily` → ② 그 액션 `state/` → ③ `/tmp`** 순으로 시도하고, 생성기는 세 곳 모두를 스캔해 04시 보고에 합친다. 실제 운영 회차에서 ①이 막히면 `state/absorbed_*.jsonl`·`state/audit_pack_*.md`로 남고 보고에는 그대로 들어간다. → 다음 06:00·08:30·15:46 실회차에서 **어느 경로에 쌓였는지 확인 필요**(아직 실발화 전, 이 창의 통합 보관물 0건).
2. **AI 사용량은 미측정.** Pickle 크레딧은 앱 계정에만 있고 Python이 읽을 수 없다. AI 검수가 `research/.daily/ai_usage_YYYYMMDD.json`(`{used_pct, account_observed_at, note}`)을 남기면 다음 회차부터 자동 기입되고, 04시 보고 시각과 계정 갱신 시각을 따로 적는다(지시 6항②).
3. **예측 상승폭·확률 보정 미측정.** 전진원장에 예측 필드가 없고 `rec_ledger.outcome`이 비어 있다. 추정으로 채우지 않았다. 12항목 원장(3항③)을 쓰기 시작하면 자동으로 채워지도록 생성기 필드는 이미 자리만 잡아 두었다.
4. **KR/US 24시간 확정 0건**은 사실이다(KR 세션 공백 733분, US은 04:00 이전 마지막 수신 00:54). 0으로 계상하지 않고 `해당없음`으로 표기.
5. **수집 공백 185분(UP·US 00:54~04:00)** 은 이번 회차의 실측 결함이다(제82차 04시 보고가 적은 00:52~04:00 공백과 일치). 생성기가 매일 자동으로 이 숫자를 올리므로 별도 감시를 만들 필요는 없으나, **원인(수집기 pending 적체로 인한 조기 종료 의심)** 은 이번 트랙 범위 밖이라 손대지 않았다.
6. **문서 동기화**는 4개 문서(04시 action.md 본문 + 시장 action.md 3줄)로 끝냈다. 그 밖의 문서(예: `research/DAILY_RERUN.md`)가 08:30/직송을 언급하면 후속 정리 대상.

---

## 6. 재현 명령·지문

```sh
# 1) 04시 보고 자동 생성(미발송)
python3 research/daily_report_generator.py --cutoff "2026-11-24 04:00"

# 2) 발송(모의) — 운영 채널 무접촉
TG_MOCK_DIR=/tmp/mock python3 research/daily_report_generator.py --cutoff "2026-11-24 04:00" --send

# 3) 06시 검수팩 파일 전용 확인
TG_MOCK_DIR=/tmp/mock python3 research/telegram_reporter.py --audit-pack \
  --state-dir /tmp/st --absorb-dir /tmp/ab && ls /tmp/ab/audit_pack_*.md

# 4) 회귀 시험 전체(29건)
python3 research/.p83_track_c/tests/run_tests.py
```

| 파일 | sha256(16) |
|---|---|
| `research/telegram_reporter.py` | `29c53872d45634e3` |
| `research/daily_report_generator.py` | `0b416147496af3d5` |
| `scheduled-actions/📈-업비트-모의투자-분석/check.sh` | `3df6e3cb98bd954d` |
| `scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh` | `40a2844dc204f5b0` |
| `scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh` | `62adfc9651e242a5` |
| `research/reports/daily_auto_preview_20261124.md` | `a9cbaafbd52306cd` |
| `research/evaluation_summaries/daily_auto_preview_20261124.json` | `db3a5c572b690cb2` |

> 종합 판정: **04시 Python 자동 생성·통합 발송 경로 = `EXECUTION_VERIFIED`(모의 검증 완료, 운영 발화 대기)** · 7-3 정합 = `HISTORICAL_EVALUATED`(원장 재계산 일치) · 알림 통합 = `CODE_CHANGED` + `EXECUTION_VERIFIED`(모의) · 다음 실회차(06:00 검수팩 쓰기 위치, 15:46 KR 결산 흡수, 익일 04:00 자동 보고)에서 운영 증거 확보 필요.
