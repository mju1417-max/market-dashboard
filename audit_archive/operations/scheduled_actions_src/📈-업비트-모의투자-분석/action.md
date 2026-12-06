---
title: "📈 업비트 모의투자 분석"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

업비트 KRW 마켓 전체(유의종목·스테이블코인 제외)를 대상으로 5분마다 `check.sh`가 AI를 깨우지 않고 시세 스냅샷·급등 직전 패턴 수집(`state/surge_patterns.json`)·모의투자 정산(`state/portfolio.json`)을 자동 처리합니다. 실제 주문은 절대 실행하지 않으며 가상 기록만 관리합니다.

**보고 경로(2026-11-18 텔레그램 직송 = 사용량 0원 모드 / 2026-11-27 92차 #19791 정기 중단)**: **30분 정기 요약은 텔레그램으로 보내지 않습니다.** `check.sh`가 `research/telegram_reporter.py --market upbit`을 부르면 정기분 본문은 `research/.daily/absorbed_YYYYMMDD.jsonl`(`kind=periodic_digest`)에만 기록되고 `state/pending_report.json`을 지운 뒤 조용히 끝납니다(quiet, AI 호출 0). 보관에 실패했을 때만 pending이 남아 exit 0 폴백으로 AI가 앱에서 보고합니다. **+5% 급등 속보(누적 6건 이상)·체결·청산 이벤트는 종전처럼 즉시 발송**하고, 04시 종합보고·자격 추천·중대 변경/철회·중대 장애·복구 경로도 그대로입니다. 전진검증 트랙 채점·체결/청산 알림·공개 대시보드 푸시는 **2026-11-19 분리된 `📊-업비트-전진검증-채점` 액션**이 5분마다 무과금으로 맡습니다(이 액션의 `check.sh`는 1분봉 수집·모의투자 정산·정기 보고만 → 실측 45초, 60초 상한 대비 여유 +15초). 메시지 첫 줄 말머리는 **`[정기 · 🪙업비트]`**(30분 정기) · **`[속보 · 🪙업비트]`**(+5% 급등 누적·체결·청산 속보) · **`[아침 브리핑 · 08:30]`**(아침, 세종·대전 날씨 포함)로 통일되어 있습니다. 매일 06:00~06:04 KST 1회 `--audit-pack` **`[일일 GPT 검수용 현황팩 · 06:00]`**(텔레그램 2개 메시지, 각 3,700자 이내)도 보냅니다 — 수집 방식·신선도 한계, DB 무결성(봉/종목/오류/≤15m·≤60m·p50 지연), 24h 하트비트 실행률, 핵심 스크립트 SHA256 앞8자리, 공개 status.json 시각, 외부 워치독 상태, 분석 파이프라인 설명, **8개 전략의 진입·청산 규칙·비용·전진 성적·평균/중앙 체결지연·최근 청산**, 일일 재탐색 OOS 수치(직전 대비 Δ), 오늘의 +5% 급등 TOP3까지 한 팩에 담아 GPT에 그대로 붙여 검수받게 합니다(비밀값 없음, 중복 방지는 `state/telegram_audit.json`). 매일 08:30~08:34 KST 1회 `--morning` **아침 브리핑**(간밤 미국장 요약 + 오늘 한국장 `KR_S16`·`KR_VCP` 보유·대기 + 업비트 보유 + 세종·대전 날씨)을 보내며, 중복 방지는 이 액션의 `state/telegram_morning.json`이 합니다(별도 스케줄 액션 없음).

**AI(이 실행)가 열리는 경우는 2026-11-23부터 한 가지뿐입니다**: 텔레그램 발송 실패(설정·네트워크) 폴백 — 이때 `pending_report.json`이 남아 exit 0으로 열리므로 **앱에서 같은 보고를 한다**. 09~13시 일일결산(`daily_due`)도 `check.sh`가 `telegram_reporter.py --daily-direct`로 **직접 직송**하고(0원) pending을 지우므로 AI를 깨우지 않습니다(정욱님 승인 `#13892`). 30분 정기 요약은 내부 원장(`absorbed_YYYYMMDD.jsonl`)으로만 가고 텔레그램에는 가지 않는다(92차 #19791).

이 실행이 열렸다면 `state/pending_report.json`에 사용자에게 보고할 변동이 기록된 상태입니다(발송 실패 폴백).

**전진검증 3트랙 장부는 2026-11-19 `📊-업비트-전진검증-채점` 액션으로 옮겼습니다**(그 액션의 `state/forward_trades*.json`). 이 액션은 그 장부를 **읽기만** 해서 보유·대기 종목을 우선 수집하고, 2026-11-20부터는 **24h 거래대금 상위 72종목(최대 80, 회차마다 동적)** 까지 우선 감시합니다 — 급등·체결은 거래대금 상위에서 나오는데 302마켓 순환만으로는 그 종목 재방문이 4~15분이라 1분봉 연속·60분 전방 라벨이 끊겼기 때문입니다(실측: DEV 122봉 연속 24종목). 우선 감시도 같은 45초 예산 안에서 돌고, 나머지 마켓은 기존 순환(`collector_cursor.json`)이 그대로 덮습니다. 합성 0거래 봉은 만들지 않습니다. 보고 때 `stats`(신호·체결·청산·승률·평균 순손익)를 보조 지표로 참고합니다. 장부는 서로 완전히 분리되어 있고, 채점 규칙은 아래와 같습니다(AI 없이 매 5분).

- `UPBIT_S1`(`forward_trades.json`): 5분 거래량 3배·+0.5%·양봉 3개 신호 → 5분 확인 뒤 다음 봉 시가 진입, 수수료 0.05%·슬리피지 0.10% 편도, 30분 보유(손절 -2% 먼저 판정, 익절 +5%). 스캔은 **핫 종목 우선**(보유·대기 → 최근 60분 변동 상위 → 15분 변동·거래대금 상위) 후 `scan_cursor` 순환.
- `UPBIT_GEN2` → `forward_trades_gen2.json`: 2세대 후보 `낙폭 되돌림 매수`(60분 −2% 이상 하락 & 60분 거래대금 1천만~1억원 → 120분 고정청산).
- `UPBIT_GEN3` → `forward_trades_gen3.json`: 3세대 후보 `UP_MR120`(research/strategy_lab_gen3_report.md §3.1, 독립검증 research/verify_gen3.py). 조건은 ① 당일 레인지 하단 15% 이내 `(종가−당일저가)/(당일고가−당일저가) ≤ 0.15`(당일 = KST 00:00부터 누적 고/저, 관측 1분봉 기준) ② 60분 수익률 ≤ −1.5%(같은 KST 일자 안의 60분 전 종가) ③ 60분 거래대금 ≥ 1,000만원. 종목별 30분 쿨다운, 신호 확인 후 다음 봉 시가 진입, **120분 고정청산**(익절·손절 없음), 왕복 비용 0.20%. 이 규칙은 3세대 탐색 523개 변형 중 IS·OOS·독립 재계산을 모두 통과한 유일한 후보이며(백테스트 n=1,251 · 승률 54.9% · 평균 +0.297%), 표본이 20건 이상 쌓이면 백테스트와 비교해 보고합니다.

`check.sh`는 세 장부의 `pending`/`open` 종목 + 24h 거래대금 상위 종목을 1분봉 **우선 수집** 대상에 넣어 진입·정산 봉이 제때 들어오게 합니다(`no_fill` 방지). 우선 감시 목록·건수는 `state/collector_cursor.json`의 `last_priority_ft`(장부에서 온 종목) · `last_priority_targets`(회차 목표, 기본 72) · `last_priority_fetched`(실제 수집)로 확인합니다.

**A139 ④ 수집 완료 즉시 판정(callback) — 2026-12-06 정욱님 직접 승인**: 1분봉 병렬 수집을 **마친 직후** `state/surge_callback.*` 로 급등 판정을 한 번 더 돌립니다(`research/rec_surge_alert.py --callback`, check.sh 안에서 **백그라운드** 실행). 종전에는 알림이 5분 회차(`🚀-실시간-추천-발송-연결`)에만 돌아 봉이 수집된 뒤 다음 회차까지 평균 4분을 기다렸습니다(BSV 260초).
- **쓰기 범위**: 이 샌드박스는 자기 `state/` 밖이 읽기 전용이라 콜백 원장은 `state/surge_callback.db`, 상태·로그는 `state/surge_callback_state.json`·`surge_callback.log` 에만 씁니다. 수집기 원본 DB·다른 액션 state 는 **읽기만** 합니다.
- **동시 발송 0**: 정규 회차와 콜백은 `state/surge_callback.lock`(flock) 하나로 판정·발송 구간을 직렬화합니다. 잠금이 잡혀 있으면 그 차례는 건너뛰고 다음 차례가 처리합니다. 정규 회차는 콜백의 `SENT` 행을 **읽기 전용으로 멱등 이관**해 같은 사건을 다시 보내지 않습니다(`event_key` 기준).
- **중복 0 보장 3중**: ① flock 직렬화 ② 정규 회차의 콜백 원장 이관 후 중복 판정 ③ 콜백 DB 가 상실돼도 정규 원장(`🚀/state/rec_live.db`)의 SENT 를 읽어 재발송을 막는 최후 방벽.
- **API·충돌**: 판정 1회당 현재가 조회 1회(업비트 ticker 배치, `callback.max_quote_per_round=3`), 새 수집 호출 0. `A144 ENGINE_V2`(mode=ro)·수집 본류와 같은 파일을 쓰지 않습니다(콜백 DB 는 별도 파일).
- **끄기·되돌리기**: `state/surge_callback.off` 파일을 만들면 다음 회차부터 콜백을 띄우지 않습니다. 설정 `research/.p84_track_b/rec_surge_alert.json` 의 `callback.enabled=false` 로도 꺼집니다. 4줄 본문은 같은 설정의 `format` 을 `full` 로 바꾸면 즉시 종전 본문으로 돌아갑니다.
- **관측**: 하트비트 마지막 필드 `cb=ran/sentN/NNNNms`(또는 `!busy`·`none`), `state/surge_callback.log` 1줄/회차.

**1분봉 증분 수집(2026-11-18 적용 / 2026-11-20 22차 P0-4 중복 제거)**: 회차마다 종목당 `count=200`을 통째로 다시 받지 않고, `state/upbit_1m.db`의 그 마켓 마지막 `ts_utc`를 읽어 경과 분에 맞춰 `count = min(200, max(5, 경과분+3))`만 요청합니다(`to=` 파라미터는 쓰지 않는다 — 지정 시각 **이전** 봉을 주므로 최신 봉이 빠진다). 신규 마켓이거나 180분 이상 밀린 마켓만 `count=200` 전량 재수집입니다. API 연결은 keep-alive로 재사용해 요청당 실측 0.63초 → 0.13초가 됐고, **45초 수집 예산(`CANDLE_TIME_BUDGET_SEC`)** 안에서 회차당 **고유 294마켓**을 돕니다. 22차에서 우선 감시에서 이미 받은 종목을 순환 배치가 **건너뛰도록** 고쳐(회차 조회 완료 집합 `fetched_now`), 같은 분 봉을 두 번 받던 중복 조회가 **회차당 47~58건 → 0건**이 됐고 그 시간만큼 고유 마켓이 241 → 294로 늘었습니다(실측 `last_unique_fetched`·`last_dedup_skipped`). 진행 상황은 `state/collector_cursor.json`의 `last_batch_processed`(순환에서 실제 받은 마켓), `last_unique_fetched`(회차 고유 마켓), `last_dedup_skipped`(건너뛴 중복), `last_api_candle_requests`(봉 요청 수), `last_count_avg`(평균 요청 봉 수), `last_full_refetch`, `last_priority_fetched`로 확인하고 보고에 적습니다.

**마이크로구조(양방향 호가·잔량 + 체결강도) 5분 수집 — 2026-11-27 P99 파일럿 승인 연결 / 2026-11-28 P100 수리**: `check.sh`가 **1분봉 수집을 마친 직후**(꼬리 아님) `micro_collect.py`를 **Python 단독 실행**(AI 호출 0)으로 부릅니다. ① `/v1/orderbook` **전종목 1회**(실측 1.1초·0.82MB)로 **매수 5단·매도 5단 양방향** 잔량(코인)·원화깊이·최우선 1단 잔량·5단 집중도·불균형·스프레드를 ② `/v1/trades/ticks?count=200` **당일 거래대금 상위 100종목**(8rps·6동시)으로 300초 창 체결강도(매수체결 비율·순매수 금액·체결건수·틱이 덮은 구간)를 계산해 **`state/upbit_micro.db`(upbit_1m.db와 별도 파일, 5분 1행·30일 보관)** 에 적재합니다.

**2026-11-28 P100이 고친 것**: 종전에는 알림·보고를 모두 끝낸 **꼬리**에 마이크로를 돌려서, 08:30 아침(24.5초)·09:00 일일결산(~10초)·06:00 검수팩(21초) 회차에 예산이 모자라 `timeout`이 회차를 끊고 **그 5분 버킷이 통째로 비었습니다**(실측 46/232구간 >330초, 09:00→09:11·08:25→08:36 각 660초). 지금은 ① 수집 직후 예약 슬롯으로 옮겨 시작 경과를 22~29초로 고정하고 ② `micro_collect.py`가 **호가를 받자마자 커밋**한 뒤 체결을 UPDATE 하며 ③ 예산에 따라 **17초↑ 호가+체결 / 5~16초 호가만(`--skip-ticks`) / 5초 미만 skip** 으로 갈라집니다. 06:00·08:30·09:00 창은 1분봉 수집 예산을 줄이고(12/10/16초, 백필 금지) 마이크로도 호가만 받습니다. 실측(16:18 이후 12회차): **실패 0**, 660초 공백 0, 호가·양방향 잔량 **매 회차 302/302종목**, 회차 소요 34~49초(60초 상한 대비 11~26초 여유).

스키마는 **schema 2** — `micro_5m`에 `ask_depth5_krw`·`ask_conc5_bp`·`bid_size5`·`ask_size5`·`bid_size1`·`ask_size1`이 추가됐고(기존 DB는 `ALTER TABLE`로 열만 추가, 기존 행 NULL = 하위 호환), 같은 분 재실행은 호가(200행↑)/체결(20행↑)을 따로 판정해 **모자란 단계만** 채웁니다. 현황은 `state/upbit_micro_stats.json`(최근 시각·**누적 버킷 수 = DB `COUNT(DISTINCT ts)`**·`both5_rows_this_bucket`·`recent_bucket_gap_max_s`·누적 행수·DB 크기)과 `state/micro_collect.log`(회차 1줄), 하트비트의 `micro=ob302/tk100/100/15.3s`와 단계별 초 `ph=c/m/r/g/a`로 확인합니다. 공개 대시보드 `status.json`의 `markets.upbit.micro`와 04시 보고의 마이크로 한 줄에도 같은 요약(양방향 5단 잔량 n/302)이 실립니다.

**1분봉 수집 커버리지(같은 날 부수 수리)**: 우선 감시 목록이 장부 종목으로 먼저 차서 **거래대금 상위가 들어가지 못했고**(KRW-BTC 15:14~16:26 70분 공백), 순환은 회차당 29마켓뿐이었습니다. 거래대금 상위 **24종목을 장부 수와 무관하게 항상** 우선 감시에 넣고(상한 80→96) 백필 상한을 22→28초로 올려, 회차 고유 수집이 101→171마켓으로 늘었습니다. 캔들 요청 타임아웃은 4초로 묶어 예산 오버런(실측 35.3초)을 막았습니다. 남은 한계: 302마켓 전체의 5분 커버는 순차 호출 구조로 불가(우선 96은 매 5분, 꼬리는 10~15분) — 순환 병렬화는 회귀시험 후 승인 사항입니다.

**1분봉 **병렬** 수집 — 2026-11-28 P105 적용(지시 #22061, 1단계)**: 위 순차 블록은 `up_parallel_collect.py` 로 바뀌었습니다. `check.sh` 는 ① 추적 후보(전진검증 장부 + Shadow 최근 24시간 신호)·② 24h 거래대금 상위 24 ·③ 신규 봉 가능 종목(거래대금 순)·④ 나머지 **LRU** 순의 작업 목록(`state/collect_job.json`)을 만들어 모듈을 부르고, 모듈이 **3워커**로 HTTP 캔들 조회를 병렬화합니다. 캔들 요청은 **파일+flock 공용 토큰 버킷**(`/tmp/.upbit_candle_bucket`, 8.0rps — 같은 IP의 다른 프로세스와 한도 공유)을 통과하고, **DB 쓰기는 메인 스레드 단일 writer** 만 합니다(`bar_receipts.received_at` 은 응답 수신 즉시 값 + `INSERT OR IGNORE` 로 최초 수신 시각 보존). 신규 봉 가능 판정은 `ticker.trade_timestamp > 마지막 봉 + 60초` 이고, 그래서 **신규 봉이 필요한 종목은 매 회차 전수** 조회하며 조용한 종목은 LRU 로 채웁니다. 실시간 예산 16초 → 연장 상한 29초(회차 조회 232마켓 안팎, 종전 101~119), micro 는 기준을 54초로 올려 호가+체결을 그대로 유지합니다(실측 회차 52초, 60초 상한 대비 8초 여유, 429 0). 상태는 커서의 `collect_mode=parallel`·`collect_workers`·`collect_rps`·`collect_end_s`·`last_unique_fetched`·`collect_needed_n`·`collect_needed_attempted`·`collect_ok_with_bars`·`collect_new_bar_markets`·`collect_ok_no_bar`(무거래 0건)·`collect_not_visited`·`collect_order_plan`·`collect_lag_p50_s`·`collect_revisit_p50_s` 로, 회차 1줄은 `state/collect_metrics.jsonl`, 적용 기록은 `state/p105_apply.json` 입니다. **롤백**: `state/archive/check_pre_p105_20261128.sh` 를 `check.sh` 로 되돌리면 순차 방식으로 복귀합니다. 업비트 캔들 한도는 실측 8회/초라 302종목 전수(38초)와 micro(15초)를 60초에 함께 담을 수 없습니다 — 2단계(연장 36초·micro 호가만, 회차 288마켓)는 별도 판단 사항으로 남겨 두었습니다.

**HTTP 응답코드 계수(2026-11-20 23차 P1 — 관측성만 추가)**: 수집 로직은 그대로 두고, `_api_get`이 응답을 받을 때마다 상태코드를 센다. 커서에 `last_api_requests`(이번 회차 API 요청), `last_http_status_counts`(상태코드별), `last_http_429_count`, `last_net_errors`(응답 없이 실패한 횟수), 그리고 누적 `http_requests_total`·`http_status_total`·`http_429_total`을 기록한다. 429는 업비트 호출 한도 신호이므로 회차 보고에 0이 아닐 때만 언급한다(실측 2026-11-20 14:10~14:12 3회차: 요청 302×3 = 906, 전부 200, 429 0, 네트워크 오류 0).

**일일 결산(09~13시 `daily_due`) — 2026-11-23부터 0원 텔레그램 직송**
`check.sh`가 pending 보고를 만들 때 `telegram_reporter.py --market upbit --daily-direct`로 결산을 폰에 직접 보내고 `pending_report.json`을 지운 뒤 조용히 끝냅니다(AI 호출 0). 결산 본문에는 그 시점 장부(모의투자 승/패·순손익·보유), 전진검증 장부(glob이라 새 트랙 자동 포함), 1분봉 커버리지·오류, 오늘 +5% 급등 TOP3, 그리고 `research/.daily/up_latest.md` 요약(마지막 갱신일 표기, 오늘 갱신이 없으면 경고 한 줄)이 들어갑니다. 중복은 `state/telegram_reporter.json`의 `daily_direct_date`로 막고, 발송에 실패했을 때만 exit 0 폴백으로 AI 회차가 열립니다.

**심층 재탐색(`research/daily_rerun.py`)에 대해 — 실측 제약**
예전에는 AI 결산 회차가 `timeout 280 python3 research/daily_rerun.py --market up --once`(폭등공식·5대기법·S1~S6 백테스트, 실측 140~280초)를 먼저 돌렸습니다. 0원 직송으로 바뀌며 이 러너는 자동으로 돌지 않습니다: 체크 샌드박스는 자기 `state/` 밖이 **읽기전용**이고 60초 상한이라 `research/.daily/`에 쓸 수 없습니다(2026-11-23 실측). 그래서 결산 텔레그램은 마지막으로 생성된 `up_latest.md`를 그대로 인용하고 갱신일을 함께 적습니다. 심층 재탐색이 필요한 날은 위 폴백 회차에서 같은 한 줄을 **수동으로** 돌리거나(쓰기 가능), 별도 0원 단계 액션으로 분할해야 합니다(미착수 — 정욱님 승인 필요).

실행 순서:
1. `state/pending_report.json`과 `state/portfolio.json`, `state/surge_patterns.json`을 읽고, `python3 scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py`를 실행해 1분봉 DB(`state/upbit_1m.db`) 커버리지·에러 여부·다중 구간 급등 통계를 확인합니다.
2. **전종목 급등 패턴 분석**(새로 포착된 급등 종목의 직전 조건·유형 분류·후속 흐름, 1분봉 다중 구간 통계, 예측 적중률 및 평균 상승률)을 메인으로 정리하고, 모의투자 검증 현황(청산 내역·보유·누적 손익)을 보조 지표로 함께 간결하게 보고합니다. (KRW 마켓 전용, BTC/USDT 마켓 제외 명시) 이 회차가 일일결산 폴백(발송 실패로 열림)이라면 `research/.daily/up_latest.md`를 인용해 ①성과 리뷰 ②개선 제안/유지 근거를 함께 담습니다(심층 재탐색은 위 '실측 제약' 항목 참고).
3. 보고를 마친 뒤 `state/pending_report.json`을 삭제해 다음 리포트까지 중복 실행을 막습니다(텔레그램 직송이 성공한 회차는 `check.sh`가 이미 지우므로, 이 삭제는 폴백으로 열린 회차에서만 필요합니다).
4. 표본이 10건 이상 쌓이거나 뚜렷한 패턴 개선점이 보이면 적중률을 높이기 위한 `check.sh` 진입·필터 기준 개선안을 함께 제안하거나 반영합니다.
5. 공개 대시보드(`https://mju1417-max.github.io/market-dashboard/`)는 `📊-업비트-전진검증-채점` 액션의 `check.sh`가 5분마다 `research/push_dashboard_api.py`로 3개 시장 전체를 한 번에 갱신하므로(무과금·AI 불필요) 보고 때 따로 올릴 필요가 없습니다. 값이 이상해 보이면 `python3 research/export_dashboard_json.py --pretty --out /tmp/status.json`으로 같은 숫자를 확인합니다(POSID·개인정보 제외).
6. 보안 경계: 텔레그램 자격증명은 `research/.telegram_config.json`(권한 600)에만 있고, 공개 저장소(`dashboard-repo/`)나 보고·로그에 절대 옮기지 않습니다. 텔레그램 문구·구성을 바꾸려면 `research/telegram_reporter.py` 한 곳만 고치면 3개 시장이 함께 바뀝니다(트랙 장부는 glob으로 읽어 새 트랙도 자동 포함).
7. 보고할 때마다 DB `fetch_log` 오류 건수, 전진검증 장부 세 개(`📊-업비트-전진검증-채점/state/`의 `forward_trades.json`·`forward_trades_gen2.json`·`forward_trades_gen3.json`)의 `last_status`(지연·예산 초과 여부)와 신호·체결·미체결, 마지막 수집 시각 이상 유무를 함께 검수하고 이상 시 즉시 원인 파악·수리 후 보고합니다(채점 액션의 `state/check_heartbeat.log`가 멈추면 채점도 멈춘 것이다).

> **2026-11-24 83차 7-1 반영**: 이 액션의 `--daily-direct` 일일결산 텔레그램 직송은 **중단**되었다. 본문은 `research/.daily/absorbed_YYYYMMDD.jsonl`(kind=daily_digest)에 보관되어 **04:00 종합 보고**에 통합된다. 08:30 아침 브리핑·06:00 검수파일도 같은 회차에 04:00 보고 통합·내부 파일 전용으로 바뀌었다(검수파 `research/.daily/audit_pack_YYYYMMDD.md`). 근거: `research/reports/gpt_83rd_track_c_20261124.md`.
