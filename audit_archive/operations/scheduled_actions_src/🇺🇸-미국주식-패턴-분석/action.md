---
title: "🇺🇸 미국주식 패턴 분석"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

미국 주식시장 전종목(기준 풀 1,400종목 + 당일 거래활발 동적 100종목 = 최대 1,500종목)을 대상으로 프리마켓·정규장·애프터마켓 전체(월요일 18:00 KST ~ 토요일 10:15 KST, `includePrePost=true`)에 `check.sh`가 AI를 깨우지 않고 5분마다 시세 스냅샷·급등 직전 패턴(`state/surge_patterns.json`)·1분봉 SQLite(`state/us_1m.db`)를 분할 수집합니다. 주말 및 장외 시간에는 즉시 조용히 종료합니다.

**감시 유니버스(2026-11-17 확대)**: `state/us_universe.json`에 하루 한 번(20시간 캐시) 나스닥 공개 목록(나스닥 스크리너 전종목 덤프의 가격·시가총액·거래량 + 나스닥 트레이더 심볼 디렉터리의 ETF/테스트종목 플래그)으로 1,400종목을 재구성합니다. 구성 = 시가총액 상위 1,100 + 나머지 중 달러거래대금 상위 300, $1 미만·ETF·워런트·유닛·우선주 제외. 여기에 매 실행마다 야후 스크리너(day_gainers·most_actives·day_losers·aggressive_small_caps·small_cap_gainers)에서 뽑은 당일 활발 종목 최대 100개를 더해 풀을 1,500까지 채웁니다.

**수집 방식**: 1회 실행 예산 **38초**·최대 250종목. ⓪ **연구 60종목 우선 큐**(2026-11-21 40차): 자가발전 액션의 US 연구 유니버스(`prod_universe_US.json`, 컷오프 고정 60종목)를 매 회차 **먼저** 수집합니다(자기 state에 `us_research_universe.json` 으로 복사). 회전 큐에서 겹치는 종목은 중복 제거되므로 풀 1,500종목 순환은 중단되지 않고, 순환 주기는 약 81분 → 91~105분이 됩니다. 이 큐의 목적은 연구 종목을 420초 stale 게이트 안에 넣는 것입니다(420초 게이트 자체는 완화하지 않음). ① 당일 변동 상위 종목(핫, 최대 85)을 다음 ② 나머지는 `state/collector_cursor.json`의 `next_symbol`부터 전 풀을 순환. 직전 수집 이후 구간만 요청(`period1`/`period2` 창)해 응답을 작게 유지하고, DB에 없는 종목만 5일치 백필(`range=5d`)합니다. 요청 간격 0.05초·요청 타임아웃 7초, 429가 3회 연속이면 즉시 중단하고 5분간 스로틀(다음 실행 상한 90종목)로 되돌립니다. 400/401/404 종목은 `dead_symbols`로 하루 격리합니다.

**미국 선물·VIX·프리마켓 시세 지연 기록 — 2026-11-28 제100차 3항**: 같은 `check.sh` 끝에서 `research/us_lead_signals.py`(AI 호출 0, `timeout 10`·전체 마감 8초·요청 5초)를 돌려 ES=F·NQ=F·^VIX·SPY·QQQ·BTC-USD(24시간 대조군)의 가격·전일종가 대비 %·마지막 1분봉 시각과 **지연(지금−마지막 봉)**·`regularMarketTime` 경과·응답시간을 `state/us_lead_signals.json`(최신)·`.jsonl`(회차 1줄, 4,000줄 보관)·`.log`(1줄)에 남깁니다. 세션은 `research/us_market_calendar.py`의 달력(조기폐장 포함)으로 분류하고, 휴장일의 큰 지연은 `session_et=closed`로 구분됩니다. 실측 비용 0.43~0.57초/회, 실패·예외는 로그 1줄만 남기고 종료코드를 바꾸지 않습니다. **기록 전용**이며 매매·알림·승격에 쓰지 않습니다(`live_enabled=false` 유지).

**회차 통계**: `state/queue_stats.json`에 회차마다 `processed`·`tag_counts(hot/res/rot)`·`errors`·`throttled`·`avg_req_sec`·연구/일반 종목의 마지막 수집 경과(중앙·p90)·`research_source`를 남깁니다. 우선 큐 효과를 이 파일로 검수합니다(연구 60이 매 회차 60/60 수집되는지, 429=0인지, 총 소요가 60초 안인지).

**보고 경로(2026-11-18 텔레그램 직송 = 사용량 0원 모드)**: 30분 정기 보고·급등 보고는 `check.sh`가 `research/telegram_reporter.py --market us`으로 **정욱님 텔레그램에 직접 보내고 `state/pending_report.json`을 지운 뒤 조용히 끝납니다(quiet, AI 호출 0)**. `US_WAVE_RANK`·`US_GEN16` 체결·청산은 5분마다 `--events-only`로 짧게 알립니다. 메시지 첫 줄 말머리는 **`[정기 · 🇺🇸미국주식]`**(30분 정기) · **`[속보 · 🇺🇸미국주식]`**(급등 누적·체결·청산 속보)로 통일되어 있습니다. 대시보드 갱신은 업비트 `check.sh`가 5분마다 3개 시장을 한 번에 올리므로 이 액션에서는 하지 않습니다(중복 커밋 방지).

**AI(이 실행)가 열리는 경우는 2026-11-23부터 하나입니다**: 텔레그램 발송 실패 폴백(`pending_report.json` 유지, exit 0). 미국장 일일결산도 `check.sh`가 `telegram_reporter.py --daily-direct`로 **직접 직송**하고(0원) pending을 지우므로 AI를 깨우지 않습니다(정욱님 승인 `#13892`). 그 밖의 정기 보고는 텔레그램으로 이미 전달됐으므로 여기서 다시 보고하지 않는다.

이 실행이 열렸다면 `state/pending_report.json`에 보고할 내용이 기록된 상태입니다(위 ①·②). `new_surges_detail`에 신규 급등 종목의 상승률·가격·`basis`(`snapshot`=직전 실행가 대비, `candles_5m`=1분봉 5분 급등, `gap_sec`=직전 관측과의 시간차)가 들어 있으니, `gap_sec`이 큰 건은 장 개시 갭으로 따로 분류해 해석합니다.

같은 `check.sh` 끝에서 `python3 research/forward_tracker.py --track US_WAVE_RANK`(2026-11-19 신규 Shadow, 예산 4초)가 **ACCEL×파형 랭크 전진검증 장부**(`state/forward_trades_wave.json`)를 AI 없이 갱신합니다. `state/us_1m.db`는 읽기 전용으로만 열고, 정규장 최근 15분 봉에서 ①ACCEL(5분 +2% & 그 수익률이 직전 15분 수익률의 2배 이상) ②60분 거래대금 ≥ $100,000 · 가격 ≥ $1 ③파형 유사도 점수(2026-11-19 06:53 `online_evaluator`의 IS 사건 템플릿 24개, k=5 코사인 평균) ≥ 동결 문턱 0.7497 을 모두 통과한 봉만 잡아 종목당 30분 쿨다운·하루 5건 예산·다음 봉 시가 진입(슬리피지 0.10% 편도, 수수료 0) 후 **+5%/-3%/최대 60분**으로 정산합니다. 템플릿·문턱은 `research/wave_template_us.json`(해시 `1075d0b95a1ac75b`)에 동결돼 있고 **재학습하지 않습니다**. `US_S3`(3승6패 -7.70%)는 2026-11-19 폐기했고 마지막 장부는 `state/archive/forward_trades_us_s3_archived_20261119.json`에 있습니다. 보고할 때 이 장부의 `stats`와 `last_scan.wave_template`(템플릿 해시·문턱·세션시가 종목수)를 함께 봅니다.

그 뒤 남은 시간이 있으면(`CHECK_ELAPSED < 50`) `--track US_GEN16`이 **2세대 우승 규칙 전진검증 장부**(`state/forward_trades_gen16.json`, 예산 3초)를 별도로 갱신합니다. 규칙은 `research/surge_miner.py` generation 16 미국 1단#1: ①ATR60/가격 ≥0.60% ②60분 거래대금 ≥ 직전 60분(최소 $100만·미국 유동성 필터 동일) ③**시장 60분 중앙 수익률 ≤ -0.38%**(역추세 반등 매수)를 모두 만족하는 최근 15분 봉을 잡아 30분 쿨다운·다음 봉 시가 진입(슬리피지 0.10% 편도, 수수료 0) 후 **+5%/-3%/최대 60분**으로 정산합니다. 시장 중앙값은 매 실행마다 `us_1m.db`를 한 번 읽어(최근 135분, 60분 유예 forward-fill, 유동 종목 20개 이상) 다시 계산해 `market_regime`(분 단위 med60)에 캐시하므로 23:30 정규장 전 프리마켓처럼 유동 표본이 모자란 구간에서는 신호가 나지 않습니다. `forward_trades_wave.json`(US_WAVE_RANK)은 이 트랙이 절대 건드리지 않습니다. 보고할 때 두 장부를 혼동하지 말고, GEN16은 `last_scan.regime`(계산 성공 여부·최신 med60·표본 수)과 `entry_delay_sec`(신호봉→체결 지연)를 함께 봅니다.

**일일 결산(KST 06:00 이후 그날 첫 보고) — 2026-11-23부터 0원 텔레그램 직송**
`check.sh`가 그날 첫 보고를 `telegram_reporter.py --market us --daily-direct`로 폰에 직접 보냅니다(하루 1회는 `state/telegram_reporter.json`의 `daily_direct_date`로 보장, AI 호출 0). 결산 본문에는 장부(`US_WAVE_RANK`·`US_GEN16`), 풀 규모·수집 현황·오류, 오늘 급등 TOP, `research/.daily/us_latest.md` 요약(마지막 갱신일 표기)이 들어갑니다.

**심층 재탐색(`research/daily_rerun.py`)에 대해 — 실측 제약**
예전에는 AI 결산 회차가 `daily_rerun.py --market us --only surge` → `--only lab,backtest` 두 줄(합계 약 5분)을 먼저 돌렸습니다. 0원 직송으로 바뀌며 이 러너는 자동으로 돌지 않습니다: 체크 샌드박스는 자기 `state/` 밖이 **읽기전용**이고 60초 상한이라 `research/.daily/`에 쓸 수 없습니다(2026-11-23 실측). 그래서 결산 텔레그램은 마지막으로 생성된 `us_latest.md`를 인용하고 갱신일을 함께 적습니다. 심층 재탐색이 필요한 날은 아래 폴백 회차에서 두 줄을 **수동으로** 돌리거나(쓰기 가능), 별도 0원 단계 액션으로 분할해야 합니다(미착수 — 정욱님 승인 필요).

**그 회차인지 판별하는 표시**: 폴백으로 열린 회차에서 그날 결산을 안 했으면 `state/pending_report.json`에 `"daily_gate": "us_daily"`가 찍혀 있을 수 있습니다(check.sh가 남긴다). 그때는 아래 두 줄을 돌리고 ①성과 리뷰 ②개선 제안/유지 근거를 보고에 담은 뒤 `state/pending_report.json`을 지웁니다.

일일 결산의 심층 재탐색을 돌릴 때는 두 줄로 나누어 부른다(DB 읽기 전용·무과금, 실측 합계 약 5분 — 셸 1회 상한 300초를 넘으므로 나눠 부른다).
① `timeout 280 python3 research/daily_rerun.py --market us --only surge --once` (약 85초) → ② `timeout 280 python3 research/daily_rerun.py --market us --only lab,backtest --once` (약 200초, 끝나면 `research/.daily/us_latest.md`가 완성된다)
이 러너가 `python3 research/surge_miner.py us`(실제 +5% 이상 급등 직전 반복 공식 재역추적)과 `python3 research/strategy_lab.py --market US --chunk 1`(5대 기법 OOS 재채점 — `.lab` 분 격자 캐시를 지워 그날까지 쌓인 봉으로 재구축)을 차례로 돌리고, 직전 실행 스냅샷과 비교한 요약 `research/.daily/us_latest.md`를 남긴다(사용법·한도·실패 대처는 `research/DAILY_RERUN.md`). `--once`가 오늘 이미 성공한 실행을 건너뛰므로 하루 여러 번 불러도 중복되지 않는다. 보고에는 이 파일을 읽고 **매일 예외 없이** 아래 두 가지를 적는다.
- ① 오늘 누적 데이터·전진검증 성과 리뷰: 새 봉·후보봉·급등 표본 증가량과 두 장부(`US_WAVE_RANK`·`US_GEN16`)의 신호·체결·청산·승률·평균 순손익을 적고, **왜 먹혔는지/왜 깨졌는지**를 해석한다(청산 20건 미만이면 "표본 부족, 판단 보류"). `US_WAVE_RANK`는 신규 Shadow(하루 5건)이고 수익 대조군은 `US_GEN16`이다.
- ② 다음 개선·업그레이드 제안 또는 유지 근거: 새 데이터에서 더 강한 반복 공식이 떴는지(Test 표본 30건 미만이면 채택 금지), `US_GEN16`의 백테스트 기대값(n=60·승63.3%·+0.595%)이 유지되는지/깨졌는지, 그래서 다음에 무엇을 바꿀지 또는 왜 그대로 둘지를 한 줄 이상.
이상이 없어도 ①②는 생략하지 않는다 — 정상인 날은 "유지 근거"가 답이다. 미국 DB는 하루 약 70만 봉씩 늘어 재탐색 시간도 함께 는다 — 300초 셸 상한에 닿기 시작하면 `--only` 분할을 더 잘게 가르고(예: `--only surge` / `--only lab` / `--only backtest` 따로), 그래도 안 되면 그 사실과 필요한 개편을 보고한다(다른 시장 러너와 동시 실행 금지, vCPU 2개·1.5GB 환경).

실행 순서:
1. `state/pending_report.json`, `state/surge_patterns.json`, `state/collector_cursor.json`을 읽고 `state/us_1m.db` 커버리지·오류 건수, `universe_size`·`universe_base`·`universe_stale`(유니버스 재구성 실패 시 true)를 확인합니다.
2. **미국주식 급등 패턴 분석**(신규 급등 종목의 직전 조건·거래량 변화·유형 분류·후속 흐름)을 정리해 간결하게 보고합니다. 풀 규모는 `universe_base + universe_dynamic`으로 정확히 표기하고, "전종목"이라는 표현은 실제 풀 수치와 함께만 씁니다. 이 회차가 일일결산 폴백(발송 실패로 열림)이라면 `research/.daily/us_latest.md`를 인용해 ①성과 리뷰 ②개선 제안/유지 근거를 함께 담습니다(심층 재탐색은 위 '실측 제약' 항목 참고).
3. 보고 후 `state/pending_report.json`을 삭제합니다(텔레그램 직송이 성공한 회차는 `check.sh`가 이미 지웠으므로, 이 삭제는 폴백으로 열린 회차에서만 필요합니다).
4. 표본이 쌓일수록 `check.sh`의 감시 대상·급등 기준·필터 조건을 직접 고도화합니다. 유니버스 규모·순환 주기·요청 상한은 `state/collector_cursor.json`(`last_batch_processed`, `last_avg_req_sec`, `last_batch_throttled`, `fetch_cap`)과 `state/us_universe.json`(`market_cap_floor_usd`, `dollar_volume_floor_usd`)로 실측해 조정합니다.
5. 공개 대시보드(`https://mju1417-max.github.io/market-dashboard/`)는 업비트 `check.sh`가 5분마다 `research/push_dashboard_api.py`로 3개 시장 전체를 한 번에 갱신합니다(무과금·AI 불필요). 이 액션에서 따로 올릴 필요가 없고, 값이 이상하면 `python3 research/export_dashboard_json.py --pretty --out /tmp/status.json`으로 같은 숫자를 확인합니다(POSID·개인정보 제외). 대시보드의 종목 수는 `fetch_log` 기준이라 풀 확대가 자동 반영됩니다.
6. 텔레그램 문구·구성을 바꾸려면 `research/telegram_reporter.py` 한 곳만 고칩니다(트랙 장부를 glob으로 읽어 새 트랙도 자동 포함). 자격증명 `research/.telegram_config.json`은 공개 저장소·보고·로그에 절대 옮기지 않습니다.
7. 보고할 때마다 DB `fetch_log` 오류 건수, `forward_trades.json`·`forward_trades_gen16.json`의 `last_status`(지연·예산 초과 여부), `collector_cursor.json`의 스로틀 여부, 마지막 수집 시각 이상 유무를 함께 검수하고 이상 시 즉시 원인 파악·수리 후 보고합니다.

> **2026-11-24 83차 7-1 반영**: 이 액션의 `--daily-direct` 미국장 일일결산 텔레그램 직송은 **중단**되었다. 본문은 `research/.daily/absorbed_YYYYMMDD.jsonl`(kind=daily_digest)에 보관되어 **04:00 종합 보고**에 통합된다. 근거: `research/reports/gpt_83rd_track_c_20261124.md`.
