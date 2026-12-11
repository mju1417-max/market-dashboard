---
title: "📊 업비트 전진검증 채점"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

업비트 1분봉 수집과 **분리된 전진검증 채점 전용 액션**입니다(2026-11-19 분리). `check.sh`가 AI를 깨우지 않고 5분마다 아래 네 가지를 조용히 처리합니다(**AI 호출 0**).
**종료 코드(27차 P0-F 정정)**: `0`=AI 호출(이상), `1`=조용한 정상(quiet), `2`=실제 오류. 예전에는 어떤 경우에도 `exit 1` 이라 `ft-fail`·푸시 실패가 조용히 삼켜졌습니다. 이제 트랙 채점 실패, 텔레그램 오류(rc≥2), 대시보드 **3회 연속** 실패는 `exit 2` 로 올립니다(일시적 GitHub 장애 1회는 quiet 유지).

1. `research/forward_tracker.py`로 전진검증 트랙 채점 — `UP_ZVOL_GATE`(`state/forward_trades_zvol.json`, 2026-11-19 신규 Shadow: 거래대금 5분 Z≥2.5 & 5분 +1% & 60분 거래대금 ≥10억, 하루 10건 FIFO, +5%/-3%/60분) · `UPBIT_GEN2`(`state/forward_trades_gen2.json`, 낙폭 되돌림 매수 120분 고정청산) · `UPBIT_GEN3`(`state/forward_trades_gen3.json`, UP_MR120 120분 고정청산, **알림 Off Shadow**). 각 `--max-runtime 3.5`.
   **GEN3 왕복비용(2026-11-30 P122, D4 정정)**: 종전 0.20% 고정 가정은 실측(0.478~0.506%)의 절반이하였다.
   이제 GEN3 는 **체결 시점에 그 거래의 실측 비용**을 확정해 장부에 적는다 — 판단 시각에 실제로 받아 둔 5분 호가
   버킷(`upbit_micro.db`)의 스프레드 + 수수료 0.10%. 마이크로 원장 이전 구간은 실측 중앙값 0.4782%로 **표기**하고
   `cost_src` 에 사유를 남긴다. 과거 확정 2,402건은 `--recompute-cost` 로 소급 재계산했고(합계 −312.6 → −1,070.1%p,
   승 1,066 → 880), 종전 값은 각 거래의 `pnl_pct_cost0p20` 에 보존돼 있다. 청산·진입 규칙은 변경 없다.
   ZVOL(0.30%)·GEN2(0.20%)는 이번 승인 범위 밖이라 설정값 그대로다(다음 후보). **장부(forward_trades*.json)와 이벤트 기준선(`state/telegram_reporter.json`)은 이 액션의 `state/`에 있습니다** — check.sh는 자신의 `state/` 밖에 쓸 수 없기(샌드박스 읽기전용) 때문입니다. 1분봉 DB만 수집 액션의 `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`를 `--db`로 **읽기만** 합니다. 대시보드·리포터·일일 재탐색·검수팩은 이 폴더의 장부를 함께 읽도록 이미 연결돼 있습니다(`research/export_dashboard_json.py`의 `forward_states`, `research/telegram_reporter.py`의 `JOURNAL_EXTRA_DIRS`, `research/daily_rerun.py`의 ledger 경로).
   - **2026-11-19 폐기**: `UPBIT_S1`(전진 533회 · 4승 10패 -7.28%, 평균 -0.52%/건)은 더 이상 돌지 않습니다. 마지막 장부는 `state/archive/forward_trades_upbit_s1_archived_20261119.json`에 보관돼 있습니다(대시보드·알림에서는 제외).
2. `research/telegram_reporter.py --market upbit --events-only` — 새 체결·청산만 짧게 정욱님 텔레그램으로 직송(새 이벤트가 없으면 아무것도 보내지 않음). `UPBIT_GEN3`는 알림 Off Shadow라 여기서 걸러집니다(장부는 계속 기록).
3. `research/push_dashboard_api.py` — 공개 대시보드 `data/status.json`(3개 시장 한 번에) 갱신, 최대 12초.

**⓷-2 업비트 공개 체결 틱 7일 백필 + 상시 수집(2026-12-09 신설 · 0원)**
- `trades_hf_collect.py` — 유동성 상위 30 KRW 마켓(24h 거래대금 순)의 `/v1/trades/ticks` 를 받아 **최근 7일(days_ago 1~7) 소급 백필**을 여러 회차에 나눠 완주하고, 매 회차 **신규 체결을 마지막 sequential_id 까지** 따라붙인다. 업비트 trades 그룹 한도 10/s 대비 **7/s**(IP 공유)로만 요청한다.
- **이 액션에 붙인 이유**: `⚡-업비트-호가-고빈도-수집` 은 회차 42~48초/50초로 이미 포화라 같은 창에 넣으면 rc=124 다. 이 액션은 평시 3~6초만 쓰므로 **맨 뒤 단계**로 붙여 `48-경과` 만큼만 쓴다(최대 20초). 경과 30초가 넘은 회차는 통째로 건너뛴다 — 기존 채점·알림·대시보드 예산을 건드리지 않는다. 3회 연속 실패해야 `exit 2`(일시적 429·잠금으로 AI 턴을 열지 않는다).
- **저장은 UTC 하루 1샤드**: 이 환경은 `ulimit -f` = 파일 1개 **512MiB**(hard=soft, 올릴 수 없음)다. 30마켓×7일 ≈ 900만 행 ≈ 900MB 라 단일 DB 는 512MiB 에서 **잘려 손상**된다(2026-12-09 실제 발생 → 샤드로 재설계).
  - `state/trades_hf/d{UTC epoch day}.db` — `trades(market, seq, ts_ms, side, price, volume)` PK `(market, seq)` WITHOUT ROWID. 실측 60~140MB/일.
  - `state/upbit_trades_hf.db` — 제어 DB(작음): `universe`·`cursor`(마켓별 `last_seq`·`bf_day`·`bf_cursor`)·`days`(마켓×일 틱 수·완료)·`runs`·`meta`.
  - `sequential_id` 는 **64비트 INTEGER 그대로**(1.79e16, JS float 금지). 중복 제거는 `(market, seq)` + `INSERT OR IGNORE`.
  - 보관 **21일**(2026-12-10 변경, `--retain-days`) — 지난 샤드 **파일을 지운다**(하루 1회). 하루 ≈100MB. 백필 API 한도(7일)는 `--days`(백필 깊이)로 따로 두었으므로 **이미 받은 틱은 21일 보관**된다(12-02 UTC `d20789` 원본이 R59 패널 근거). 요약은 `state/trades_hf.log`·`trades_hf.err`, 하트비트에는 `trades[...]` 1토큰으로 남는다.
- **API 동작 실측(2026-12-09)**: `cursor` 만 주면 빈 응답(기본 범위=당일), `days_ago`+`cursor` 조합만 동작하며 **그 날 안에서만** 움직인다. 다른 날의 cursor 를 넘기면 빈 응답 → 빈 응답·목표일보다 과거 행이 나오면 그 날을 닫고 다음 날로 간다.
- **읽는 법**: `glob(state/trades_hf/d*.db)` 로 파일별 `trades` 를 읽거나 `ATTACH` 후 UNION. 하루 = 파일 1개라 기간 선택이 파일 선택이다.
- 수동 점검: `python3 trades_hf_collect.py --state-dir state --budget-s 250 --rate 7 --workers 6 --mode backfill`(긴 백필), `--mode prune`(보관 정리), `--mode vacuum`(샤드 압축), `--reset-backfill`(커서를 7일로 되돌림 · 중복은 무시).
- **실측(2026-12-09 23:17 KST 완료)**: 7일 백필 완주 `done=30/30` · **9,532,681틱** · UTC 하루 샤드 8개(12-02~12-09) · 압축 후 **443MB**(최대 샤드 84.7MB) · 중복 0( PK `(market, seq)` ) · 검증 회차 5~6초·전체 check 19~30초(타임아웃 0) · 하트비트 `trades[TRADES ok=True … done=30/30]`.
- **커버리지 감시 R58b(2026-12-10 · A292·R59 권고 반영)** — `coverage_guard.py` v2가 회차마다 **전역 + 마켓별**을 판정한다.
  - **마켓별**: 유니버스 30마켓마다 공식 1분봉 `volume>0` 인 분을 기대값으로 삼아 대조한다(창 2시간, 끝 6분 유예). 전역은 정상인데 한 마켓만 빈 구간(LOSS) · 통째로 빈 마켓(EMPTY/STALE)은 `ok=False`. **다른 마켓도 같이 빈** 꼬리 구간은 마켓 구멍이 아니라 전역 stale이 맡는다(회차 skip 때 30개 경보 방지).
  - `live_gap`(페이지 상한으로 못 메운 구간)·`stale`(3회차=15분 넘게 미수집)·빈 자료도 이제 `ok=False`이고, `coverage_guard` import 실패는 **fail-closed**(감시 없이 조용히 통과하지 않는다).
  - **재장전 국소화**: 공백이 확인된 **마켓 행만** `bf_day`를 올리고, 커서는 그 구멍 바로 뒤 틱 `seq`로 지정한다(다른 마켓의 진행 중 `bf_cursor`는 그대로).
  - **당일 구멍 복구**: `days_ago`로는 오늘을 못 받으므로 오늘 구멍은 라이브 커서 페이징으로 메운다(회차당 최대 3마켓·12페이지·`--repair-s` 6초, 오늘 구멍은 최대 8일 목록 유지).
  - **회차당 streak 1회 상한**: 수집 실패와 감시 실패가 겹쳐도 1만 올라간다(3회 연속이면 exit 2). 감시는 **수집기가 돈 회차에는 두 번 돌지 않는다**(수집기 끝 감사가 그 역할, 예산으로 건너뛴 회차만 check.sh ③-3이 맡는다 — 하트비트 `guard=skip`).
  - 하트비트 추가 토큰: `mloss=<마켓 손실 분>`·`mopen=<열린 마켓 구멍>`·`rep=<복구 틱>`·`cg=<감시 rc>`.
- **압축(VACUUM) 필요성**: 백필은 새 틱 → 옛 틱(내림차순)으로 쓰여 b-tree 왼쪽에 페이지가 반쯤 빈 채로 쌓인다. 실측 870MB → VACUUM 후 443MB(−49%), 전 구간 스캔도 수십 배 빨라졌다. 백필을 크게 돌린 뒤에는 `--mode vacuum` 을 한 번 돌린다(샤드당 2초).

**장부 초기화 방지 가드(2026-12-01, 18:17:54 사고 대응)**: 2026-11-30 18:17:54 회차가 공유 state 마운트에서 `forward_trades_gen3.json`의 디렉터리 엔트리를 잠깐 보지 못해 **2,464청산·−1,131.24%p 장부를 0건으로 덮어썼습니다**(같은 회차 공개 커밋 `6bf6d28c`에는 GEN3 블록이 아예 없고 `.nfs...` silly-rename 잔재가 남아 있었다 → 삭제가 아니라 '내용을 모르는 상태의 덮어쓰기'). 지금 `research/forward_tracker.py`는:
- `load_state`가 **"파일 없음"과 "신규 트랙"을 구분**합니다. 파일이 없으면 먼저 같은 폴더의 `.lastgood.json`(직전 정상본)으로 스스로 복구하고, 그것도 없으면 아무것도 쓰지 않은 채 멈춥니다.
- `guarded_save`가 저장 직전에 기존 장부와 비교합니다 — `n_closed`가 **0이 되거나 줄어들면**, `forward_started_at`이 **뒤로 밀리면**(시작 리셋), 기존 파일이 있는데 **읽을 수 없으면**, 과거 흔적(`*.bak*`·`*.guard-backup-*`·archive 행)이 있는데 **빈 장부로 새로 시작하려 하면** 저장을 막고 `state/ledger_guard.jsonl` + 가드백업(`*.guard-backup-*.json`, 최근 5개)을 남깁니다. 이때 이 액션은 `exit 2`로 올라가 하트비트가 `ft-fail`이 됩니다(정상 회차는 종전처럼 quiet).
- 저장 뒤 **다시 읽어 `n_closed` 일치를 확인**하고, 어긋나면 직전 정상본으로 되돌립니다. 의도적 초기화는 `--reset`, 의도적 건수 축소(유지보수)는 `--allow-shrink`가 있어야만 통과합니다.
- 단위 테스트: `python3 research/test_ledger_guard.py` (19항목 — 정상 증가 통과·0건 덮어쓰기 차단·급감 차단·시작시각 리셋 차단·lastgood 자동복구·깨진 파일 보존 등).
- 공개 측도 같이 고쳤습니다: `export_dashboard_json.read_forward_json`·`monitor_research._track_ledger`가 몇 번 재시도하고, 그래도 읽히지 않으면 `.lastgood` 값으로 **`ledger_source`/`ledger_note`를 붙여 게시**합니다(트랙이 말없이 사라지거나 0건으로 보이지 않게).

**⓪-2 3시장 분석 종목 수(scan_coverage) 사본 갱신(97차 0031 C, 2026-11-28 추가 — ⓪-1 뒤)**: `research/scan_coverage.py --light --out state/scan_coverage_latest.json`(TTL 900초·timeout 12초). 감사가 "3시장 실제 분석 종목 수가 미확인"이라 지적한 원인은 **필드 부재**였고, 그 값을 쓰는 `research/evaluation_summaries/scan_coverage_latest.json` 은 11-27 11:47 이후 13시간 넘게 멈춰 있었습니다(유일한 작성자가 📉-스캔-커버리지-감시 의 **열린 실행**인데 그 check 는 `--no-write` 이고 정상이면 실행이 열리지 않음). check 샌드박스는 `research/` 에 쓸 수 없어 P91 ⓪-1 과 같은 방식으로 이 액션 `state/` 에 사본을 만들고, `export_dashboard_json.scan_coverage_block` 이 **사본과 research 정본 중 `as_of` 가 더 새로운 것**을 `data/status.json`·`monitor/latest.json` 의 `markets.{upbit,kr,us}.scan_coverage` 와 `totals.analyzed_symbols` 에 싣습니다(파일 1회 읽기, 추가 DB 조회 0). `--light` 는 KR 상세(`on_time`·`fresh`)만 생략합니다 — 실측 9.8초 → 1.8초. 사본 나이는 하트비트에 `scan=Ns/ttl900s` 로 남고, 1시간(4 TTL) 넘게 갱신되지 않으면 `exit 2` 로 올립니다. **research 정본은 이 액션이 쓰지 않습니다**(전체 실행·04시 보고 앞단계 몫).

**게시물 표기(97차 0031 A·B·E)**: `monitor/latest.json` 의 `totals.candles_1m_unique_rows`·`candles_1m_label` 은 이제 **시장 값에서 파생**합니다(세 시장 모두 `COUNT(*)` 면 합계 숫자, 하나라도 미측정이면 "부분 미확인(n/3)"). 종전 고정 문자열 "미확인"이 상세 936,213 과 모순되던 감사 2번의 원인입니다. 시장별로 `candles_1m_definition`·`candles_1m_saved_note`·`counter_as_of`·`counter_stale`·`candle_count_delta_reason` 을 싣습니다(`candles_saved` 는 누적 카운터가 아니라 **그 시장을 마지막으로 갱신한 시점의 행 수**이며 절체 전 값이 남는다).

**⓪ P91 전진 Shadow 집계 사본 갱신(96차 D1, 2026-11-27 추가 — 위 세 단계보다 먼저)**: `research/p91_shadow_report.py --write --out state/p91_shadow_latest.json`(TTL 600초·timeout 10초). 공개 게시물 `monitor/latest.json`의 `p91_shadow` 섹션은 `research/p91_shadow_latest.json`을 읽는데, 그 파일을 쓰는 집계기의 **호출자가 예약·check 어디에도 없어** 2026-11-27 13:02 산출값(15건/14청산)이 4시간 동안 최신인 것처럼 게시됐습니다(실제 20건/20청산). check 샌드박스는 자기 `state/` 밖이 읽기전용이라(실측: `research/` 쓰기 불가·다른 액션 `state/` 도 불가) `research/` 원본을 직접 쓸 수 없어, research 캐시와 같은 방식으로 **이 액션 `state/` 사본**을 만들고 `collab_ledger._p91_public_section`이 그 사본을 먼저 읽습니다. P91 원장(`🔬-p91-up-상승지속-shadow/state/p91_up_shadow.json`)은 **읽기만** 합니다. 사본 나이는 하트비트에 `p91=Ns/ttl600s`로 남고, 30분 넘게 갱신되지 않으면 `exit 2`로 올립니다. `research/p91_shadow_latest.json` 원본은 04시 보고 앞단계에서 `--write`로 갱신합니다(**state 사본이 아니라 원본이 비공개 연구 저장소 정본**).

**분리 이유**: 수집 쪽 `check.sh`가 1분봉 수집(45초 예산) + 전진검증 3트랙 + 알림 + 대시보드 푸시까지 해 50~53초까지 차서 60초 상한에 근접했습니다. 채점·알림·푸시를 이 액션으로 옮겨 수집은 **실측 45초(60초 상한 대비 여유 +15초)**, 이 액션은 **≈3~6초**로 유지합니다(같은 5분 주기).

**메시지 규칙**: 이 액션은 정욱님께 따로 보고하지 않습니다. 체결·청산 알림은 위 ②가 텔레그램으로 직접 보내고, 30분 정기·급등·+5% 속보와 아침 브리핑·06:00 GPT 검수팩은 수집 액션(`📈-업비트-모의투자-분석`)이 계속 보냅니다. 채점이 조용히 멈춘 것은 이 액션의 `state/check_heartbeat.log`(시각·상태·소요초)와 장부의 `last_run_at`으로 확인합니다.

**이 실행(AI)이 열렸을 때**: 정상 회차는 `exit 1`(quiet)이고, `exit 2`(오류)일 때만 이 실행이 열립니다. 열렸다면 `state/check_heartbeat.log` 마지막 줄, `state/forward_trades*.json`의 `last_run_at`·`last_status`, `state/ledger_guard.jsonl`(최근 가드 판정 — `save_blocked`/`lastgood_restore`/`verify_failed`), `state/ft_last_err.log`(트랙 stderr), `state/dashboard_export.log`(대시보드 읽기 실패 사유), 수집 액션의 `upbit_1m.db` 접근 가능 여부를 확인하고 원인을 수리합니다. 정욱님께는 사용자에게 보이는 변화(체결·청산 알림 중단, 대시보드 정지, 장부 건수 급감)가 있을 때만 알립니다.
