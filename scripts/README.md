# 3시장 1분봉 백업 수집 (GitHub Actions)

앱(로컬 파이프라인)이 **사용량 한도 100%·크레딧 소진·장비 정지**로 멈춰도 업비트·한국·미국
1분봉 수집이 끊기지 않도록, GitHub Actions 러너가 **같은 공개 API**를 직접 받아 백업한다.
로컬 수집기와 같은 데이터 소스를 쓰되(업비트 캔들 API / Yahoo Finance chart 1m,
미국은 `includePrePost=true` 동일 옵션), 실행 위치만 GitHub 로 분리한 것이다.

## 무엇이 도는가

| 워크플로 | 주기 | 하는 일 | 산출물 |
|---|---|---|---|
| `backup-collect.yml` | 30분 (`:09`, `:39`) | 업비트 전 KRW 마켓 + 한국·미국 장중 1분봉을 최근 75분 창으로 수집 | 아티팩트 `intraday-<run_id>` (3일 보관) |
| `backup-daily.yml` | 01:20 UTC (10:20 KST) | 지난 거래일 **하루 전체** 수집(한국 09:00~15:30, 미국 프리·정규·시간외) | 릴리스 `backup-YYYY-MM-DD` 의 `upbit.tar.gz`·`kr.tar.gz`·`us.tar.gz` (60일 보관) + `data-backup` 브랜치 상태 |

- 30분 주기 + 75분 창이라 회차가 한두 번 밀려도 **분 단위 공백이 남지 않는다**(창이 겹친다).
- 한국장(09:00~15:40 KST)과 미국장(09:15~20:10 ET) 밖의 회차는 `--auto-sessions` 로 그 시장만 건너뛴다.
- 두 워크플로 모두 `workflow_dispatch` 로 수동 실행할 수 있고, 시장·날짜·종목 수를 인자로 줄 수 있다.

## 유니버스

| 시장 | 소스 | 파일 |
|---|---|---|
| 업비트 | `/v1/market/all` KRW 마켓 304개(실행 때마다 갱신, 실패 시 config 폴백) | `config/upbit_markets.json` |
| 한국 | 로컬 `kr_1m.db` 최근 1일 활동 상위 600종목 (`005930.KS`/`123456.KQ`) | `config/kr_symbols.txt` |
| 미국 | 로컬 `us_1m.db` 최근 30일 활동 상위 600종목 (`.B`→`-B` 변환) | `config/us_symbols.txt` |

로컬 수집은 LRU 로 3,000여 종목을 20~26% 커버리지로 도는데, 백업은 **활동 상위 종목을 매 회차 빠짐없이**
받는 쪽을 택했다(같은 시간에 더 넓은 종목을 성기게 받는 것보다 결측이 적다). 종목을 늘리려면
`config/*_symbols.txt` 에 한 줄씩 추가하면 된다.

## 출력 형식

```
out/<market>/<session-date>/bars.csv.gz
symbol,ts_epoch,ts_utc_iso,ts_kst,open,high,low,close,volume
KRW-BTC,1796555700,2026-12-06T11:15:00,2026-12-06T20:15:00,62000000,62020000,62000000,62010000,12.34
```

- `session-date`: 업비트·한국 = KST 날짜, 미국 = `America/New_York` 날짜
- 부분봉(초≠0)은 분 시작으로 내리고, 아직 확정되지 않은 현재 봉은 버린다(로컬 수집기와 동일 규칙)

## 로컬로 가져오기

```bash
# 1) 하루치 릴리스 자산 내려받기
gh release download backup-2026-12-05 -R mju1417-max/market-dashboard -D backup-2026-12-05

# 2) 기존 SQLite에 병합 (같은 봉은 덮어쓰지 않는다 — 로컬 원본 우선)
python3 scripts/import_backup.py --market upbit --db state/upbit_1m.db --src backup-2026-12-05/upbit.tar.gz
python3 scripts/import_backup.py --market kr    --db state/kr_1m.db    --src backup-2026-12-05/kr.tar.gz
python3 scripts/import_backup.py --market us    --db state/us_1m.db    --src backup-2026-12-05/us.tar.gz

# 쓰기 없이 몇 행이 들어갈지만 확인
python3 scripts/import_backup.py --market kr --db state/kr_1m.db --src backup-2026-12-05/kr.tar.gz --dry-run
```

`import_backup.py` 는 `candles_1m` 만 건드리고 `fetch_log`·`bar_receipts` 는 남긴다(로컬 수집기의
LRU·지연 통계를 오염시키지 않기 위해). `upbit` DB(`ts_utc` TEXT, `trade_price`)와 `kr/us`
DB(`ts_utc` INTEGER) 스키마 차이를 자동으로 맞춘다.

## 무료 한도

- 저장소가 **public** 이므로 표준 러너의 분·아티팩트 저장은 무료다. (private 이었다면 이 구성은
  월 2,000분을 넘는다 — 그 경우 `backup-collect` 주기를 2시간으로 늘리고 유니버스를 200/200 으로 줄일 것.)
- 회차당 실측: 업비트 304요청(~40초) / 한국 600요청(~2분) / 미국 600요청(~2분). 30분 주기 1회 합계 3분 이내.
- 릴리스는 60일만 남기고 지운다(`backup_publish.py --keep-days`).

## 장애·누락 처리

- 종목 단위 실패는 격리된다(429 는 지수 백오프 + 전역 레이트 자동 하향). 회차는 0이 아닌 종료로 살아남는다.
- 회차 예산(`--budget-sec`)을 넘기면 새 종목을 시작하지 않고 요약에 `budget_hit`·`not_attempted` 를 남긴다.
- 놓친 날짜는 수동 재수집: Actions → backup-daily → Run workflow → `date`(YYYY-MM-DD) 또는 `days`(1~6).
  업비트는 과거 전체, Yahoo 1m 은 최근 7일까지 소급된다.
- 회차 상태는 `data-backup` 브랜치의 `status/latest.json`·`status/days.json` 에 남는다.
