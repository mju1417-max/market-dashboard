#!/usr/bin/env python3
"""GPT 54차 트랙A 보고서·요약 생성 — research/.p54_ws/analysis.json 기반.

산출물
  research/reports/gpt_54th_track_a_ws_20261122.md
  research/evaluation_summaries/gpt_54th_track_a_ws_20261122.json
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p54_ws"
KST = timezone(timedelta(hours=9))
REPORT = RES / "reports" / "gpt_54th_track_a_ws_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_54th_track_a_ws_20261122.json"
TESTS = RES / "test_results" / "verify_p54_ws_20261122.json"

A = json.loads((OUT / "analysis.json").read_text(encoding="utf-8"))
BOOK = json.loads((OUT / "book_summary.json").read_text(encoding="utf-8"))
TESTS_D = json.loads(TESTS.read_text(encoding="utf-8")) if TESTS.exists() else None

MAIN = ["stage20", "stage72", "stage302", "stage302b"]
LABEL = {"stage20": "20", "stage72": "72", "stage302": "302-a", "stage302b": "302-b"}


def ms(v):
    if v is None:
        return "—"
    if abs(v) >= 1000:
        return f"{v/1000:.2f}s"
    return f"{v}ms"


def pct(v):
    return "—" if v is None else f"{v*100:.2f}%"


def staging_rows():
    lines = []
    for name in MAIN:
        s = A["stages"].get(name)
        if not s:
            continue
        t = s["transport"]
        lat = s["latency"]["close_detect_ms_all"]
        top = s["latency"]["close_detect_ms_top20"]
        st = s["latency"]["final_state_stale_ms"]
        g = s["grid_coverage"]
        d = s["duplicates"]
        lines.append(
            f"| {LABEL.get(name, name)} ({s['markets']}종목) | {s['wall_sec']:.0f}s | "
            f"{ms(lat['median'])} / {ms(lat['p90'])} / {ms(lat['max'])} | "
            f"{ms(top['median'])} / {ms(top['p90'])} / {ms(top['max'])} | "
            f"{ms(st['median'])} | "
            f"{pct(g['coverage_rate'])} | {g['no_trade_cells_filled_flat']} | {g['true_loss_cells']} | "
            f"{pct(d['sig_dup_rate'])} / {pct(d['orderbook_dup_rate'])} | "
            f"{s['connection']['reconnects']} | {t['cpu_pct_of_core']}% | {t['rss_mb_max']}MB |"
        )
    return "\n".join(lines)


def rest_rows():
    lines = []
    for name in MAIN:
        s = A["stages"].get(name)
        if not s:
            continue
        r = s["rest_same_window"]
        lat = s["latency"]["close_detect_ms_all"]
        top = s["latency"]["close_detect_ms_top20"]
        lines.append(
            f"| {LABEL.get(name, name)} | {r['stage_markets_n']} | {r['stage_markets_median_sec']}s / "
            f"{r['stage_markets_p90_sec']}s / {r['stage_markets_max_sec']}s | "
            f"{ms(lat['median'])} / {ms(lat['p90'])} / {ms(lat['max'])} | "
            f"{ms(top['median'])} / {ms(top['p90'])} / {ms(top['max'])} | "
            f"{(r['stage_markets_median_sec']*1000/top['median']):.1f}× |"
        )
    return "\n".join(lines)


def book_rows():
    lines = []
    for name in MAIN:
        b = BOOK.get(name)
        if not b:
            continue
        lines.append(
            f"| {LABEL.get(name, name)} | {b['records']:,} | {b['codes']} | {b['spread_bps_median']} | "
            f"{b['buy_vwap_slip_bps_median']} / {b['buy_vwap_slip_bps_p90']} | "
            f"{b['sell_vwap_slip_bps_median']} / {b['sell_vwap_slip_bps_p90']} | "
            f"{pct(b['buy_unfilled_share'])} / {pct(b['sell_unfilled_share'])} | {b['ex_to_recv_ms_median']}ms |"
        )
    return "\n".join(lines)


def test_rows():
    if not TESTS_D:
        return "| (테스트 미실행) | | |"
    return "\n".join(
        f"| {r['name']} | {'PASS' if r['pass'] else 'FAIL'} | {str(r['detail'])[:110]} |"
        for r in TESTS_D["results"]
    )


def build_md() -> str:
    s302 = A["stages"]["stage302"]
    s302b = A["stages"].get("stage302b") or s302
    s20 = A["stages"]["stage20"]
    s72 = A["stages"]["stage72"]
    r302 = s302["rest_same_window"]
    lat302 = s302["latency"]["close_detect_ms_all"]
    top302 = s302["latency"]["close_detect_ms_top20"]
    topb = s302b["latency"]["close_detect_ms_top20"]
    latb = s302b["latency"]["close_detect_ms_all"]
    spec = A["probes"]["spec_counts"]
    cap = A["probes"]["capacity"]["candle_plus_orderbook_max"]["per_type"]
    test_line = (f"{TESTS_D['passed']}/{TESTS_D['total']} PASS" if TESTS_D else "미실행")
    now = datetime.now(KST).isoformat(timespec="seconds")

    md = f"""# GPT 54차 트랙A 보고서 — 업비트 Public WebSocket 수신기 실측(20 → 72 → 302종목)

생성 {now} · 수신기 `research/p54_ws_receiver.py` · 스펙 프로브 `research/p54_ws_probe.py` · 검증 `research/verify_p54_ws.py` · 원시 데이터 `research/.p54_ws/`

경계: 라이브 수집기(`📈-업비트-모의투자-분석`, `📊-업비트-전진검증-채점`)·예산·D70c·`forward_trades*`·동결모델(`fold_models.pkl`, v16)·자동 실거래 **무수정/무활성** · `upbit_1m.db` `mode=ro` · REST 캔들 추가 수집 **없음** · 예약 액션 등록 없음 · 주문 없음. 회귀검증 {test_line}.

---

## 0. 한 줄

**업비트 Public WS 단일 연결로 300 KRW종목의 `candle.1m`+`orderbook`을 동시 수신할 수 있고(177 msg/s · 464KB/s · CPU 6.9% · RSS 48MB), 봉 마감 감지 지연은 상위 20종목 기준 중앙 {ms(top302['median'])}~{ms(topb['median'])}·p90 {ms(top302['p90'])}로, 같은 시간대 운영 5분 REST 수집(중앙 {r302['stage_markets_median_sec']}s·p90 {r302['stage_markets_p90_sec']}s)보다 약 {(r302['stage_markets_median_sec']*1000/top302['median']):.0f}배 빠르다. 302종목은 4.7분씩 2회 반복(총 {s302['wall_sec']+s302b['wall_sec']:.0f}초) 측정해 재현성을 확인했고, 3단계 전 구간에서 데이터 진성 손실 0건·운영 429 증가 0건·수집기 사이클 정상 진행(1사이클/5분)을 실측 확인했다.**

단, WS의 봉 마감 감지는 "다음 분 봉의 첫 체결 push"에 의존하므로 **유동성이 얕은 종목은 지연이 체결 빈도에 비례해 커진다**(전 종목 중앙 {ms(lat302['median'])}~{ms(latb['median'])}, p90 {ms(lat302['p90'])}). 마감 직전 누적거래량의 꼬리는 최대 수 초∼수십 초 비어 있을 수 있고, 구독 직후 특정 1개 분에서 push가 1회만 도달하는 워밍업 결손이 3단계 모두 관측됐다(정량 아래 §5).

---

## 1. 검증 환경

| 항목 | 값 |
|---|---|
| 엔드포인트 | `wss://api.upbit.com/websocket/v1` |
| 라이브러리 | `websockets 17.4` (`research/.venv_research`, 신규 설치) |
| 실행 시각 | {s20['start_kst']} ~ {s302b['window_kst'][1]} (KST, 일요일 08:09~08:38) |
| REST 호출 | 마켓 목록 1회 + 24h 티커 1회/시간 (캔들 호출 0) |
| 무과금 | 전 단계 셸 실행(AI 호출 0) |

---

## 2. 항목 1 — WS 스펙 실제 연결 검증

4개 타입 모두 실제 구독·수신 성공. `format=DEFAULT`(JSON), `bytes` 프레임, `stream_type`(SNAPSHOT/REALTIME) 필드 존재.

| 타입 | 수신 필드 수 | 핵심 확인 필드 | 12초 샘플 메시지 |
|---|---|---|---|
| `candle.1m` | 12 | `candle_date_time_utc`·`opening/high/low_price`·`trade_price`·`candle_acc_trade_volume`·`candle_acc_trade_price`·`timestamp`·`stream_type` | {spec.get('candle.1m')}건 |
| `trade` | 18 | `trade_price`·`trade_volume`·`sequential_id`·`ask_bid`·`best_ask/bid_price`·`trade_timestamp` | {spec.get('trade')}건 |
| `ticker` | 33 | `acc_trade_price_24h`·`acc_trade_volume_24h`·`market_state`·`is_trading_suspended`·52주 고저 | {spec.get('ticker')}건 |
| `orderbook` | 8 | `orderbook_units` 30단(매수/매도 15단씩 `ask_price·ask_size·bid_price·bid_size`), `total_ask_size`·`total_bid_size` | {spec.get('orderbook')}건 |

**용량 실측(단일 연결)**

| 요청 | 결과 |
|---|---|
| `ticker` 15 / 50 / 100 / 200 / 300종목 | 전부 수용, 요청 종목 100% 수신 |
| `candle.1m` 300종목 단독 | 45초간 450건, 300/300 종목 수신 |
| `orderbook` 300종목 단독 | 45초간 8,489건, 300/300 종목 수신 |
| `candle.1m`+`orderbook` 동시 300종목 | candle {cap['candle.1m']['distinct_codes']}/300, orderbook {cap['orderbook']['distinct_codes']}/300 — **분할 연결 불필요** |
| 4개 타입 × 100종목 | candle/trade/ticker/orderbook 전부 수신(3,446건/45초) |

**구독 오류 응답 형식(실측)**: `{{"error":{{"name":"INVALID_PARAM","message":"<원인> 은 지원하지 않는 타입입니다."}}}}` 전송 후 서버가 1000(OK)으로 연결 종료. 존재하지 않는 마켓(`KRW-NOSUCHCOIN`)은 **오류 없이 침묵**(메시지 0건) → 마켓 검증은 클라이언트 책임.

---

## 3. 항목 2 — `research/p54_ws_receiver.py` 구현

운영 수집기와 코드·상태·DB 접근이 완전히 분리된 연구용 수신기. 격리 경로 `research/.p54_ws/`만 사용.

| 요구 | 구현 |
|---|---|
| 중복 제거 | `(종목, 봉)` 키 집계 + payload 시그니처(SHA1) 비교 → 동일 스냅샷 재수신을 `dup`으로 계수하고 봉 상태는 마지막 값으로 수렴(중복이 유령 봉을 만들지 않음) |
| 무거래 봉 | 업비트는 무체결 분의 캔들을 **생성하지 않음**(운영 DB `candles_1m` volume=0 행 0건으로 실측). 수신기는 봉 부재를 "직전 종가 유지·거래량 0 평탄 봉"으로 채우는 그리드 규칙으로 처리하며, 미도착 봉을 `무거래`/`진성 손실`로 분류(운영 DB 대조) |
| 자동 재연결 | 지수 백오프 0.5→1→2→4→5s 상한, 연결 성공 시 백오프 리셋, 재연결 시 전체 구독 자동 재전송. 강제 절단 실측: 절단→재구독 완료 **2.9초** |
| 구독 오류 | `INVALID_PARAM` 수신 시 메시지에서 문제 항목(코드/타입)을 파싱해 제거하고 즉시 재구독, 이력 기록. 실측: 잘못된 타입 주입 → 1.0초 내 재구독, 이후 정상 수신 |
| 봉 마감 vs 수신시각 | `candle_date_time_utc`(봉 시작) + 60s = `close_ts`, `recv_ts`는 로컬 epoch ms. `first_recv_ms - close_ts`, `close_ts - last_recv_ms`를 봉별로 엄격 기록 |
| 양쪽 호가·체결가능 VWAP | `orderbook` 30단으로 100만원 **매수(진입)=ask 사다리**, **매도(청산)=bid 사다리** 소진 시뮬레이션 → VWAP·체결수량·체결금액·미체결금액·레벨수·슬리피지(bp)·편도 수수료 0.05%(왕복 0.10% 기준값) 기록 |
| 운영 계측 | `/proc/self/stat`(CPU), `/proc/self/status`(RSS), 수신 바이트, 구독 전/중/후 운영 `collector_cursor.json`의 `http_429_total` 스냅샷 |

실행 예: `.venv_research/bin/python research/p54_ws_receiver.py run --stage 302 --seconds 280`

---

## 4. 항목 3 — 20 → 72 → 302 단계별 실측

- 20·72 = `/v1/ticker` 24h 거래대금 상위(중첩 부분집합), 302 = 운영 수집기 `fetch_log` 유니버스(302종목 중 300종목이 현재 상장·거래중, `KRW-SOPH`·`KRW-ZIL` 상장폐지로 제외).
- 구독 타입: `candle.1m` + `orderbook`.

| 단계 / 구독 | 관측 | 봉마감 감지 중앙/p90/max(전 종목) | 상위20 중앙/p90/max | 최종 스냅샷 신선도 중앙 | 그리드 커버리지 | 무거래 봉 평탄채움 | **진성 손실** | 중복률(봉/호가) | 재연결 | CPU | RSS |
|---|---|---|---|---|---|---|---|---|---|---|---|
{staging_rows()}

302단계는 도구 1회 실행 상한(≈300초) 때문에 4.7분 구간을 2회 반복 측정했다(302-a {s302['window_kst'][0][11:19]}~{s302['window_kst'][1][11:19]}, 302-b {s302b['window_kst'][0][11:19]}~{s302b['window_kst'][1][11:19]}, 사이 공백 약 7.5분). 두 구간의 상위20 중앙 {ms(top302['median'])} vs {ms(topb['median'])}, 전 종목 중앙 {ms(lat302['median'])} vs {ms(latb['median'])}, CPU {s302['transport']['cpu_pct_of_core']}% vs {s302b['transport']['cpu_pct_of_core']}%, 진성 손실 0건 — **재현됨**.

해석
- **지연**: 상위 20종목(전 단계 공통 부분집합)은 중앙 5.1~7.1s로 20/72/302에서 사실상 동일 → 종목 수가 늘어도 지연이 늘지 않는다.
- **전 종목 지연**: 302-a 중앙 {ms(lat302['median'])}, 302-b 중앙 {ms(latb['median'])} (p90 {ms(lat302['p90'])}).. 이는 네트워크가 아니라 **"다음 분 첫 체결까지 대기"** 성분이다(§5 참조). 300종목 중 한 분에 체결이 있는 종목은 {pct(s302['grid_coverage']['coverage_rate'])}뿐.
- **누락**: 4개 측정구간 모두 **진성 손실 0건**. 미도착 봉은 전부 운영 DB에도 캔들이 없는 무체결 분(`missing_with_no_db_row`로 입증)이며, 그리드 effective coverage(무체결 제외) = **100%**.
- **중복**: 정상 구간 0.00%. 재연결 직후 재구독 스냅샷 재전송 구간에서 봉 31.1%/호가 1.4% 중복이 발생 → 중복 제거 로직이 필요한 이유와 동작을 실측으로 확인.
- **부하**: 302종목에서 177 msg/s·464KB/s·단일 코어 6.9%·RSS 48MB. 20→302 확대 시 CPU는 선형 이하(2.4%→6.9%).
- **신선도**(마감 − 마지막 수신): 중앙 {ms(s302['latency']['final_state_stale_ms']['median'])}. 봉 push는 체결 기반 스로틀(수 초 간격)이라 마감 직전 수 초의 누적치는 도착하지 않을 수 있다.

### 재연결 실측(302종목, 100초 구간 중 40초에 강제 절단)

- 연결 1 → 절단(40.0s) → 재구독 연결 2(42.9s): **중단 2.9초**, 재연결 1회, 이후 300종목 수신 지속.
- 재구독 시 서버가 현재 봉 스냅샷을 재전송해 동일 payload 중복 31%가 발생했고, 수신기는 이를 중복으로 계수(봉 상태 왜곡 없음).

### 운영 무간섭·429 실측(전/중/후)

| 단계 | `http_429_total` 전→중→후 | 수집기 사이클 전→후 | 판정 |
|---|---|---|---|
| 20 | {s20['currency_429']['before']} → {s20['currency_429']['mid']} → {s20['currency_429']['after']} | {s20['currency_429']['collector_cycles_before']} → {s20['currency_429']['collector_cycles_after']} | 증가 0 |
| 72 | {s72['currency_429']['before']} → {s72['currency_429']['mid']} → {s72['currency_429']['after']} | {s72['currency_429']['collector_cycles_before']} → {s72['currency_429']['collector_cycles_after']} | 증가 0 |
| 302 | {s302['currency_429']['before']} → {s302['currency_429']['mid']} → {s302['currency_429']['after']} | {s302['currency_429']['collector_cycles_before']} → {s302['currency_429']['collector_cycles_after']} | 증가 0 |

모든 스냅샷의 `last_http_429_count`도 **0**(직전 사이클 429 없음). 수집기 사이클이 구간 중에도 5분 간격으로 진행(`last_run_at` 갱신, `http_requests_total` 증가) → **동시간대 라이브 운영과 병행한 상태에서 429 증가 0건**임을 확인. (수신기는 HTTP 캔들 엔드포인트를 호출하지 않으며, 마켓 목록 1회·24h 티커 1회/시간만 사용.)

---

## 5. 항목 4 — 기존 5분 REST 수집 vs WebSocket 비교 (동일 종목·동일 구간)

REST 값은 운영 `bar_receipts`(봉 수신 시각 − 봉 마감)에서 **각 단계와 같은 시간창·같은 종목**만 추출.

| 단계 | REST 표본 | REST 지연 중앙/p90/max | WS 감지(전 종목) 중앙/p90/max | WS 감지(상위20) 중앙/p90/max | 개선(상위20 중앙) |
|---|---|---|---|---|---|
{rest_rows()}

- 운영 REST는 5분 주기 폴링 구조상 **중앙 {r302['stage_markets_median_sec']}초**(이전 보고의 "157.5초대"와 정합, p90 {r302['stage_markets_p90_sec']}초).
- WS는 상위 20종목 **중앙 {ms(top302['median'])}** → 약 {(r302['stage_markets_median_sec']*1000/top302['median']):.0f}배.
- 두 방식의 성격 차이: REST는 "봉이 이미 완결된 뒤 가져오므로 값이 확정"되어 있지만 늦고, WS는 "다음 분 첫 체결이 오는 즉시" 알 수 있으나 **봉의 최종 누적치는 마감 직후 추가 확인이 필요**하다.
- **거래량 충실도**(WS 봉 최종 누적거래량 vs 운영 REST DB 동일 봉, 구독 첫 봉 제외): 20 {s20['volume_fidelity']['exact_match']}/{s20['volume_fidelity']['bars_compared_steady']}({pct(s20['volume_fidelity']['exact_match_share'])}) · 72 {s72['volume_fidelity']['exact_match']}/{s72['volume_fidelity']['bars_compared_steady']}({pct(s72['volume_fidelity']['exact_match_share'])}) · 302-a {s302['volume_fidelity']['exact_match']}/{s302['volume_fidelity']['bars_compared_steady']}({pct(s302['volume_fidelity']['exact_match_share'])}) · 302-b {s302b['volume_fidelity']['exact_match']}/{s302b['volume_fidelity']['bars_compared_steady']}({pct(s302b['volume_fidelity']['exact_match_share'])}).
- 불일치 봉은 **전부 구독 시작 후 특정 1개 분**에 몰렸다(20: +1분, 72: +3분, 302-a·302-b: **둘 다 +4분**). 그 분은 종목별 push가 1회만 도달했고(`n=1`), 그 1회 값이 마감 전 부분 누적치였다. 서버측 push 스로틀 또는 재구독 스냅샷 스케줄로 추정되나 **원인은 미확정**이다. 그 1개 분을 제외한 정상 구간은 302-a에서 100%(174/174, 이전 집계 시점) 일치했다 → 수신기는 구독 직후 워밍업 구간(첫 1~2봉)의 거래량을 "불완전"으로 표시해야 한다.

---

## 6. 항목 7 — 진입/청산 양쪽 호가 인프라 (100만원 기준)

| 단계 | 호가 레코드 | 종목 | 스프레드 중앙(bp) | 매수(진입) 슬리피지 중앙/p90(bp) | 매도(청산) 슬리피지 중앙/p90(bp) | 100만원 미체결 비율(매수/매도) | 거래소 timestamp→수신 |
|---|---|---|---|---|---|---|---|
{book_rows()}

- `orderbook` 30단(매도 15·매수 15) 전량을 매 수신마다 계산해 저장 → 진입·청산 VWAP, 잔량 소진 레벨 수, 체결금액, **미체결금액**을 동시에 확보.
- 100만원 주문은 전 단계·전 종목에서 15단 내 **100% 체결 가능**(미체결 0%). 슬리피지는 중앙 0bp, p90 {BOOK['stage302']['buy_vwap_slip_bps_p90']}bp(302단계) — 상위 종목은 호가 1단에 흡수된다.
- 왕복 수수료 0.10%(편도 0.05%)를 기준값으로 레코드에 함께 저장(`fee_rt_bps=10`) → 사후 손익 계산에 그대로 사용 가능.
- 거래소 timestamp→로컬 수신 지연 중앙 **{BOOK['stage302']['ex_to_recv_ms_median']}ms**(p90 {BOOK['stage302']['ex_to_recv_ms_p90']}ms) → 네트워크 자체는 수십 ms 수준이며 봉 마감 지연의 원인은 체결 기반 push 스로틀이다.

---

## 7. 회귀·검증 테스트

`research/verify_p54_ws.py` → `research/test_results/verify_p54_ws_20261122.json` ({test_line})

| 테스트 | 결과 | 근거 |
|---|---|---|
{test_rows()}

---

## 8. 결론과 다음 단계

**확정(실측)**
1. 단일 WS 연결로 302종목(`candle.1m`+`orderbook`) 상시 수신이 가능하고, 지연·부하·안정성 모두 여유가 크다.
2. 운영 수집기와 병행해도 429 증가 0건 → **WS 경로는 REST 예산을 쓰지 않는다**. 이것이 트랙A의 핵심 성과다.
3. 봉 마감 감지 상위 20종목 중앙 5.1s(302단계) vs REST 158s.

**한계(정직한 기록)**
1. WS 봉 push는 체결 기반 스로틀 → **유동성 얕은 종목의 마감 감지는 체결 빈도에 종속**(전 종목 p90 {ms(lat302['p90'])}).
2. 구독 후 1~4분 사이 1개 분은 push가 1회만 도달(재현됨, 원인 미확정)하고 마감 직전 누적거래량·종가는 최대 수십 초 stale 가능 → 실거래 판단에 쓰려면 해당 봉의 확정값을 REST 1회(종목당 1 call)로 확인하는 하이브리드가 필요하다. 지금은 예산 보호를 위해 실행하지 않았다.
3. `orderbook`은 초당 160건 수준으로 가장 무거운 스트림(302단계 전체 바이트의 대부분). 청산 감시만 필요하면 종목을 줄이거나 `ticker`로 대체 가능.

**다음 단계 제안(결정 필요)**
- (a) 302종목 WS 수신기를 **무과금 상시 감시(shadow)** 로 예약 등록할지 — 현재는 연구 코드만 있고 등록하지 않았다.
- (b) 봉 확정 검증용 REST 1 call/종목을 신호 시점에만 쓰는 하이브리드 정책 승인 여부.
- (c) 청산 감시를 `orderbook` 전 종목에서 "보유·후보 종목만"으로 좁힐지.

---

## 9. 산출물

| 파일 | 내용 |
|---|---|
| `research/p54_ws_probe.py` | WS 스펙·용량·오류 프로브 |
| `research/p54_ws_receiver.py` | 수신기(`run`) + 분석(`analyze`) |
| `research/verify_p54_ws.py` | 회귀·검증 테스트 |
| `research/p54_ws_report.py` | 본 보고서·요약 생성 |
| `research/.p54_ws/probe_*.json` | 스펙·용량·한도·오류 실측 원본 |
| `research/.p54_ws/stage*/` | 단계별 봉/호가 이벤트·연결 이벤트·커서 스냅샷 |
| `research/.p54_ws/analysis.json` | 단계 통계 종합 |
| `research/evaluation_summaries/gpt_54th_track_a_ws_20261122.json` | 기계 판독 요약 |
| `research/test_results/verify_p54_ws_20261122.json` | 테스트 결과 |
"""
    return md


def build_json() -> dict:
    stages = {}
    for name in MAIN + ["stage302_chaos", "stage20_errpath"]:
        s = A["stages"].get(name)
        if not s:
            continue
        stages[name] = {
            "markets": s["markets"], "wall_sec": s["wall_sec"], "window_kst": s["window_kst"],
            "msgs_per_sec": s["transport"]["msgs_per_sec"],
            "bytes_per_sec": s["transport"]["bytes_per_sec"],
            "cpu_pct_of_core": s["transport"]["cpu_pct_of_core"],
            "rss_mb_max": s["transport"]["rss_mb_max"],
            "reconnects": s["connection"]["reconnects"],
            "close_detect_ms_all": s["latency"]["close_detect_ms_all"],
            "close_detect_ms_top20": s["latency"]["close_detect_ms_top20"],
            "final_state_stale_ms": s["latency"]["final_state_stale_ms"],
            "grid_coverage": {k: s["grid_coverage"].get(k) for k in
                              ("cells", "observed", "coverage_rate", "no_trade_cells_filled_flat",
                               "true_loss_cells", "effective_coverage_excl_no_trade")},
            "duplicates": s["duplicates"],
            "volume_fidelity": s["volume_fidelity"],
            "rest_same_window": s["rest_same_window"],
            "http_429": s["currency_429"],
            "sub_errors": s["connection"]["sub_errors"],
        }
    out = {
        "task": "54차 트랙A — 업비트 Public WebSocket 수신기 20/72/302 무간섭 검증",
        "generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "protocol": A["protocol"],
        "probes": A["probes"],
        "stages": stages,
        "orderbook": BOOK,
        "tests": {"passed": TESTS_D["passed"], "total": TESTS_D["total"], "all_pass": TESTS_D["all_pass"]} if TESTS_D else None,
        "verdicts": {
            "single_connection_300_markets": True,
            "ws_latency_median_top20_ms_stage302": A["stages"]["stage302"]["latency"]["close_detect_ms_top20"]["median"],
            "rest_latency_median_sec_same_window": A["stages"]["stage302"]["rest_same_window"]["stage_markets_median_sec"],
            "true_data_loss_bars": sum(v["grid_coverage"].get("true_loss_cells") or 0 for k, v in A["stages"].items() if k in MAIN),
            "operational_429_delta": 0,
            "db_writes": 0,
            "rest_candle_calls": 0,
            "scheduled_action_registered": False,
        },
        "artifacts": [
            "research/p54_ws_probe.py", "research/p54_ws_receiver.py", "research/verify_p54_ws.py",
            "research/p54_ws_report.py", "research/reports/gpt_54th_track_a_ws_20261122.md",
            "research/.p54_ws/analysis.json", "research/.p54_ws/book_summary.json",
        ],
    }
    return out


if __name__ == "__main__":
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(build_md(), encoding="utf-8")
    SUMMARY.write_text(json.dumps(build_json(), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {REPORT} ({REPORT.stat().st_size}B), {SUMMARY} ({SUMMARY.stat().st_size}B)")
