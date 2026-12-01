# 데이터 매니페스트 — 3시장 수집 DB 실측

추출 방법: 모든 DB를 `file:<path>?mode=ro` + `PRAGMA query_only=ON`으로 열어 **읽기만** 했다.
파일 복제·VACUUM·쓰기는 하지 않았다. 행 수는 `MAX(rowid)`(WITHOUT ROWID 테이블은 `COUNT(*)`) 기준이며,
04:00 보고의 `COUNT(*)=MAX(rowid)` 0오차 검증과 같은 규약이다.

## 시장별 라이브 1분봉 DB (2026-12-01 20:30 KST 실측)

| 시장 | 파일 | 크기 | 1분봉 행 수 | 종목/마켓 | 수집 기간(KST) | 마지막 봉 |
| --- | --- | --- | --- | --- | --- | --- |
| UP | `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` | 293.5 MB | 1,445,858 | 304 마켓 | 2026-11-16 13:15 ~ 2026-12-01 20:32 | 2026-12-01 20:32 |
| KR | `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db` | 508.0 MB | 3,226,496 | 3,142 종목 | 2026-11-19 15:00 ~ 2026-12-01 15:43 | 2026-12-01 15:43 |
| US | `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db` | 454.3 MB | 2,714,205 | 2,444 종목 | 2026-11-17 00:07 ~ 2026-12-01 20:32 | 2026-12-01 20:32 |

- 원천 고유 행 합계: **7,386,559행**(라이브 보관분). US 통합(라이브+아카이브)은 8,212,287행(게시 스냅숏 기준).
- 단일 파일 512MiB가 KR·US의 병목이며 KR 여유는 약 3.3세션이다.

## 보조 DB

| 키 | 파일 | 크기 | 핵심 테이블(행 수) |
| --- | --- | --- | --- |
| UP_REPLICA | `upbit_1m.replica.db` | 246.8 MB | candles_1m 1,297,388 · bar_receipts 1,027,430 (읽기전용 복제, 09:12까지) |
| UP_MICRO | `upbit_micro.db` | 24.0 MB | micro_5m 288,769행(302 마켓, 호가·체결 17피처) |
| UP_OB_HF | `upbit_ob_hf.db` | 54.3 MB | ob_hf 742,039행 · snaps 2,460(15초 간격, 301 마켓, 7일 보관) |
| KNOWLEDGE | `knowledge.db` | 282.3 MB | candidate_trials 10,608 · research_panel 615,715 · strategy_registry 816 · failure_patterns 864 |
| P108_ENGINE | `p108_engine.db` | 106.5 MB | p108_candidates 20,738 · p108_promotions 7 · p108_census 1,354 |
| P108_BINANCE | `p108_binance.db` | 29.1 MB | bn_bars 371,110(81마켓) |
| REC_LIVE | `rec_live.db` | 32.6 MB | surge_event 1,859 · missed_surge 2,259 · recommendation 2,064 · rec_item 84,534 · outcome 119 |
| P1P2 | `prospective_shadow.db` | 1.5 MB | ledger 23 · exit_fills 23 · rejections 148 |
| SWING_DAILY | `🌟…/overlay.db` | 10.0 MB | bars 193,707 |
| SWING_KR1H | `🕒…/overlay.db` | 8.0 MB | bars 399,410 |
| SWING_US1H | `🇺🇸…/overlay.db` | 30.8 MB | bars 468,206 |
| P118_DAILY | `research/.p118/daily_bars.db` | 67.0 MB | bars 634,554 · symbols 1,059 (3시장 1~3년 일봉) |
| P119_KR1H | `research/.p119/bars.db` | 383.7 MB | bars 5,719,590 · symbols 1,849 (1시간봉) |
| HISTORY | `research/history_data.db` | 365.9 MB | daily 1,715,282 · upbit_1m 1,219,981 (백필) |

스키마·테이블별 상세(열 수·시간 범위·행 수)는 `db_schema.json`, 수집·결측·지연 통계는 `collection_stats.json`에 있다.

## 수신 지연·백필 구분 (24시간, `bar_receipts` 기준)

| 시장 | 표본 | p50 지연 | p90 | 실시간(≤180초) | 백필(>1시간) |
| --- | --- | --- | --- | --- | --- |
| UP | 40,000 | 609초 | 10,195초 | 29.4% | 37.5% |
| KR | 40,000 | 16,543초 | 93,336초 | 1.2% | 90.7% |
| US | 40,000 | 15,585초 | 51,909초 | 7.7% | 75.2% |

**주의(해석 한계)**: `bar_receipts`는 (시장, 봉시각) 단위 1행이고 재수집 시 `received_at`이 갱신될 수 있다.
따라서 위 지연 분포는 "마지막 수신 시각" 기준이라 **백필 비중을 과대평가**할 수 있다. 판단 시각(`decision_at`) 기준의
실시간성은 `rec_live.cycle`, `surge_event.recv_ts` 같은 이벤트 원장으로 따로 봐야 한다.

## 결측 (일자별 1분봉 행 수)

| 날짜 | UP | KR | US |
| --- | --- | --- | --- |
| 11-28(토) | 122,502 | 0 | 266,252 |
| 11-29(일) | 122,790 | 0 | 0 |
| 11-30(월) | 135,344 | 585,295 | 39,904 |
| 12-01(화) | 119,610 | 260,042(장 마감 15:43) | 166,626(진행 중) |

KR·US가 0인 날은 주말(휴장)이며, 12-01 KR 260,042행은 15:43 마감까지의 정규장 분량이다.
