# 대용량 원본 데이터 접근 가이드

이 문서는 **3시장 과거 분봉·시간봉·일봉 원본과 대용량 피처셋(.npz)을 왜 이 저장소에 넣지 않았는지**, 그리고
**같은 데이터를 어떻게 검증·재수집·전달할 수 있는지**를 구체 수치로 적는다. (2026-12-01 20:30 KST 기준)

## 0. 결론 먼저

1. **공개 GitHub 저장소에는 원시 시세를 올리지 않는다.** 이유는 두 가지다.
   - 기술: 단일 파일 100MB 제한, 저장소 비대화, 3시장 원본 합계가 4.7GB를 넘는다.
   - 법적: 업비트·한국거래소·네이버·야후 어느 쪽도 **원시 시세의 제3자 재배포를 허용하지 않는다**(§3 표).
2. 대신 `data_manifest/`에 **스키마·행 수·기간·결측·지연·SHA-256**을 남겼다. 이 metadata만으로 DB가 실제로
   무엇을 담고 있는지 대조할 수 있고, 원시 값이 필요하면 §2 방법으로 재수집하거나 §1-3으로 별도 전달받는다.
3. 이 아카이브에 들어 있는 **파생물**(원장 JSONL, 전략 규칙, 연구 보고서, 집계 통계)은 원시 시세의 전량 복제가 아니라
   프로젝트가 계산한 결과물이다. 원시 값 자체를 다시 배포하지 않는다.

## 1. 파일별 크기·압축·전달 옵션

### 1-1. 원본 DB

| 파일 | 원본 | gzip 추정(샘플 24MB 실측 비율) | 100MB 이하 분할 | 권장 전달 |
| --- | --- | --- | --- | --- |
| `upbit_1m.db` | 293.5 MB | **85 MB** (비율 0.29) | 불필요 | Releases 1개 asset |
| `kr_1m.db` | 508.0 MB | **138 MB** (0.27) | 2분할(≈70MB×2) | Releases |
| `us_1m.db` | 454.3 MB | **129 MB** (0.29) | 2분할 | Releases |
| `upbit_ob_hf.db` | 54.3 MB | **19 MB** (0.35) | 불필요 | Releases (7일 보관분) |
| `knowledge.db` | 282.3 MB | **80 MB** (0.28) | 불필요 | Releases |
| `p108_engine.db` | 106.5 MB | **25 MB** (0.23) | 불필요 | Releases |
| `rec_live.db` | 32.6 MB | **5.7 MB** (0.18) | 불필요 | Releases |
| `research/.p118/daily_bars.db` | 67.0 MB | ≈20 MB | 불필요 | Releases |
| `research/.p119/bars.db` | 383.7 MB | ≈110 MB | 2분할 | Releases |
| `research/history_data.db` | 365.9 MB | ≈105 MB | 2분할 | Releases |

- gzip 비율은 파일 앞 24MB를 실제로 압축해 얻은 값이다(전체 압축 아님, ±10% 오차 가능).
- SQLite는 페이지 단위라 gzip이 잘 먹는다. 다만 **압축 파일은 바로 쿼리할 수 없으므로**, 받는 쪽에서
  `gunzip` 후 `mode=ro`로 열어야 한다.

### 1-2. 대용량 피처셋(.npz) · 모델

| 파일 | 크기 | 비고 |
| --- | --- | --- |
| `research/.p118/feat_KR.npz` | 107.0 MB | 이미 압축 포맷(npz) — 재압축 이득 거의 없음(비율 0.83) |
| `research/.p118/feat_UP.npz` | 103.0 MB | 〃 |
| `research/.p118/feat_US.npz` | 113.3 MB | 〃 |
| `research/.p119/feat_KR.npz` | 279.4 MB | 비율 0.57 |
| `research/.p119/feat_UP.npz` | 323.2 MB | 비율 0.57 |
| `research/.p119/feat_US.npz` | 343.8 MB | 비율 0.57 |
| `research/.p120/*.npz` | 2.8~3.4 MB × 다수 | walk-forward 점수 |
| `research/.p121/wf121_US.npz` | 31.2 MB | 〃 |
| `research/.p121/models/p121_us1h_alpha4810.joblib` | 학습 가중치 | 모델 사양 JSON은 `models/artifacts/`에 게시 |

각 파일의 **정확한 바이트·SHA-256·배열 형상**은 `models/ARTIFACTS_INDEX.json`에 있다. 이 아카이브만으로
"모델이 어떤 입력 형상으로 학습됐는지"는 확인 가능하고, 가중치가 필요하면 아래 방법으로 받는다.

### 1-3. 전달 방법 4가지 (선호 순)

1. **GitHub Releases asset** — 저장소와 분리된 릴리스에 최대 2GB/asset. 공개 저장소라도 릴리스는 별도 관리되고,
   필요하면 비공개로 두는 편이 안전하다. `gh release create data-20261201 --notes "DB snapshot" <files>`.
2. **분할 tar.gz** — `split -b 90M kr_1m.db.gz kr_1m.db.gz.part-` 로 100MB 미만 파트를 만들어 커밋.
   받는 쪽은 `cat kr_1m.db.gz.part-* | gunzip > kr_1m.db`. (원시 시세 재배포 문제는 §3 그대로 적용된다.)
3. **읽기 전용 전달** — 감사자가 직접 붙을 수 있는 환경(원격 셸/rsync, 읽기 전용 계정)에서만 열람. 재배포가 아니라
   열람이므로 약관 위험이 가장 낮다.
4. **재수집** — §2 방법으로 상대가 자기 키로 다시 받는다. 가장 안전하고, 검증 목적에도 충분하다
   (같은 시각대의 봉이 재현되는지 확인하는 것이 감사의 핵심이다).

## 2. 외부에서 직접 재수집하는 방법 (실제 사용 소스)

이 프로젝트가 쓰는 소스는 4곳이다. 모두 **인증키 없이** 접근하는 공개 엔드포인트이며, 코드가 저장소에 있다.

| 시장 | 소스 | 엔드포인트(코드 기준) | 수집 코드 |
| --- | --- | --- | --- |
| UP | 업비트 공개 API(시세) | `https://api.upbit.com/v1/candles/minutes/{unit}` · WebSocket `wss://api.upbit.com/websocket/v1` | `collectors/upbit/up_parallel_collect.py`, `src/research/up_parallel_collect.py` |
| UP 호가 | 업비트 공개 호가 | REST `orderbook`, WS `orderbook` | `collectors/upbit/hf_ob_collect.py` |
| KR | 네이버 증권 비공식 JSON | `https://m.stock.naver.com/api/stock/...`, `https://api.stock.naver.com/chart/domestic/item/...` | `scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh`(인라인 파이썬) |
| US | 야후 파이낸스 차트 API | `https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1m&range=...` | `collectors/us/us_bar_routing.py`, `src/research/market_adapters.py` |
| US 종목목록 | 나스닥 트레이더 심볼 디렉터리 | `https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt` | `src/research/market_adapters.py` |

재수집 예시(읽기 전용, 저장 경로만 바꿔 실행):

```bash
# 업비트 1분봉 (전 종목, 3워커·8rps 기본)
python3 audit_archive/collectors/upbit/up_parallel_collect.py --state /tmp/up_state --rps 8

# 업비트 15초 호가
python3 audit_archive/collectors/upbit/hf_ob_collect.py --state /tmp/hf_state

# 미국 1분봉 라우팅
python3 audit_archive/collectors/us/us_bar_routing.py --state /tmp/us_state
```

- 위 스크립트는 기본값이 **운영 상태 디렉터리**를 가리킬 수 있다. 감사 목적이면 `--state`를 반드시 새 경로로 준다.
  (운영 DB에 쓰지 않도록 하는 것이 이 프로젝트의 기본 규칙이다.)
- 같은 시각대를 재수집하면 봉 값은 소스가 같으므로 재현된다. 다만 **수신 지연·누락은 재현되지 않는다**.
  그 값은 `bar_receipts`·`surge_event` 원장에만 남아 있다.

## 3. 데이터 제공자별 재배포 허용 여부 (약관 원문 확인)

| 제공자 | 원시 시세 재배포 | 근거(원문) | 링크 |
| --- | --- | --- | --- |
| 업비트(두나무) | **불가** | Open API 이용약관 제5조: "Open API 서비스, Open API Docs상에서 제공되는 모든 데이터 및 내용에 대한 저작권은 두나무에 있으므로 사용자가 이를 무단으로 사용, 복제, 배포, 변경하거나 영리목적으로 이용하는 것은 금지됩니다." | <https://static.upbit.com/terms/legacy/open_api_terms_20180621.html> · <https://www.upbit.world/open_api_agreement> |
| 한국거래소(KRX) | **불가(계약 필요)** | KRX Data Marketplace 약관: "이용자는 당 사이트의 정보를 거래소의 사전 허락 없이 복사·복제·배포·전송·공중송신하여서는 아니 된다." 자동화 수단 무단 수집도 금지. | <https://data.krx.co.kr/contents/MDC/INFO/informationController/MDCINFO003.cmd> |
| 공공데이터포털(금융위 주식시세) | **불가** | 공공누리 제4유형(출처표시·상업적 이용금지·변경금지) + "상업적 목적 여부와 상관 없이 제3자 무단 제공 및 재배포가 엄격히 금지됩니다." 상업 이용은 KRX Data Marketplace 유료 구매 필요. | <https://www.data.go.kr/data/15094808/openapi.do> |
| 한국투자증권 KIS | **불가** | 개인 고객의 자기 자산 운용 목적에 한정. 시세정보를 제3자에게 제공 금지(고객 약관 제5조 ③). 제3자 서비스 제공은 법인 제휴·별도 정보이용계약 대상. | <https://file.koreainvestment.com/updata/namo/오픈API서비스이용약관_전문.pdf> |
| 네이버 증권(비공식 JSON) | **불가** | 공식 Open API가 아닌 내부 엔드포인트이며, 네이버 이용약관은 자동 수집을 제한한다. 재배포·재가공 배포 금지. (실제 수집 코드는 비공식 경로를 쓴다 — 약관 위험은 §4 참조) | <https://policy.naver.com/rules/service.html> |
| 야후 파이낸스 | **불가** | Yahoo Finance 고지: "You must not redistribute information displayed on or provided by Yahoo Finance." Yahoo 약관: 자동 수집·재배포·2차적 저작물 작성 금지, API는 개인 사용 목적. | <https://help.yahoo.com/kb/SLN2310.html> · <https://legal.yahoo.com/us/en/yahoo/terms/otos/index.html> |
| 나스닥 심볼 디렉터리 | 조건부 | 종목 목록 텍스트(시세 아님). 재배포 조항이 별도로 없으나 상표·출처 표기를 유지한다. | <https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs> |

**정리**: "원시 시세를 공개 저장소에 전량 올리는 것"은 어느 소스로도 허용되지 않는다. 이 아카이브가 원시 값을
넣지 않은 것은 게으름이 아니라 **의도된 경계**다. 공개된 것은 (a) 스키마·행 수 같은 메타데이터, (b) 이 프로젝트가
계산한 파생 결과(전략·원장·보고서·집계 통계)다.

## 4. 이 프로젝트 자체의 약관 위험 (감사자에게 남기는 메모)

- **네이버 비공식 엔드포인트 사용**: `m.stock.naver.com/api/*`는 공식 API가 아니다. 약관상 자동 수집·재배포 제한이
  있어, 이 경로를 계속 쓰는 것은 기술적·법적 위험이 있다. 대안은 KRX 유료 계약 또는 증권사 제휴다.
- **공개 대시보드의 파생물 게시**: 대시보드는 종목명·등락률 같은 **파생 집계**와 최근 급등 목록을 게시한다.
  원시 봉 전량은 아니지만, "제3자에게 보여 주는 순간" 약관 범위를 벗어날 소지가 있는 소스(특히 네이버·야후)가
  섞여 있다. 이 아카이브는 그 사실을 숨기지 않고 적어 둔다.
- **업비트**: 공개 API 데이터의 재배포·영리 이용 금지 조항이 명시적이다. 현재 대시보드는 집계 통계 위주이나,
  향후 원시 호가·체결을 그대로 노출하면 조항에 직접 닿는다.

## 5. 검증 절차 제안(감사자용)

1. `manifest.json`에서 파일별 SHA-256을 받아 내려받은 파일과 대조한다.
2. `data_manifest/db_schema.json`의 테이블·행 수와 실제 DB(`mode=ro`)를 대조한다.
3. `forward/*.jsonl`의 거래 ID로 원장을 재집계해 `audit/latest_operational_status.md`의 수치를 재현한다.
4. 원시 봉이 필요하면 §2로 **자기 키/세션**으로 같은 구간을 수집해 대조한다(재배포 없이 검증 가능).
