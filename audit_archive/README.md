# 감사 아카이브 (audit_archive)

이 디렉터리는 **시장 급등 패턴 발굴 프로젝트의 전체 자료를 외부 감사자(GPT 등)가 직접 열람·교차검증**할 수 있도록
2026-12-01 20시(KST) 기준 상태를 한 곳에 모은 공개 사본이다. 대시보드 게시(`data/status.json`, `monitor/latest.json`)와
별개 경로이며, 기존 자동 게시 동작을 건드리지 않는다.

## 5분 만에 읽는 순서

1. `audit/latest_operational_status.md` — 2026-12-01 16:38 KST 이후 최신 운영 상태 실측(7개 항목).
2. `audit/integrity_summary.json` — 파일 수 대조·해시·비밀정보 스캔 결과.
3. `data_manifest/README.md` — 3시장 DB 스키마·행 수·기간·결측·수신 지연.
4. `data_manifest/DATA_ACCESS_GUIDE.md` — **원본 대용량 데이터를 왜 저장소에 넣지 않았고, 어떻게 다시 얻는지.**
5. `strategies/STRATEGY_CATALOG.md` — 동결 전략의 실제 공식·파라미터·실행 코드 위치.
6. `strategies/registry.json` — 816개 규칙 원장(조건·코드 해시·기간·상태).
7. `forward/` — 신호·체결·청산 단위 원장(거래 ID 단위 JSONL).
8. `research/reports/` — P1~P123 연구 보고서 원문, `backtests/` — 과거 백테스트 결과 원본.

## 구성

| 경로 | 내용 |
| --- | --- |
| `src/research/` | 운영·연구 파이썬 모듈 전체(최상위 483개)와 셸 스크립트 |
| `collectors/` | 업비트·한국·미국 수집기, WAL 안전 복제, 스캔 커버리지 산출 |
| `strategies/` | 동결 전략 실행 코드(runner), 전략 카탈로그, 규칙·실패 원장 |
| `research/reports/` | 연구 보고서 286편(P1~P123 계보, 실패·기각 포함) |
| `research/evaluation_summaries/` | 평가·백테스트 결과 JSON 310건 |
| `models/` | ML/신경망 피처 정의 코드, 모델 사양, 대용량 아티팩트 인덱스 |
| `backtests/` | 과거 IS/OOS·walk-forward 결과 원본 |
| `forward/` | 전진검증·모의매매 원장(신호·체결·청산 ID 단위) + 급등 발생/미포착 원본 |
| `data_manifest/` | DB 스키마·행 수·기간·결측·수신 지연, 데이터 접근 가이드 |
| `operations/` | 디렉터리 구조, 예약 작업, 자원 사용량, 장애·복구, 게시 경로 |
| `tests/` | 테스트 코드 7편과 실행 결과 147건 |
| `coordination/` | GPT 감사 지시서와 대응 이력 |
| `audit/` | 최신 운영 상태, 비밀정보 스캔, 무결성 요약 |
| `manifest.json` | 게시 파일 전체 목록(경로·크기·SHA-256·수정 시각·용도·운영 적용 여부·원본 경로) |
| `sync_audit_archive.py` | 변경분만 동기화·커밋·푸시하는 증분 스크립트(AI 호출 0) |

## GPT가 읽는 방법

- 저장소: <https://github.com/mju1417-max/market-dashboard>
- 아카이브 루트: <https://github.com/mju1417-max/market-dashboard/tree/main/audit_archive>
- 원문 파일: `https://raw.githubusercontent.com/mju1417-max/market-dashboard/main/audit_archive/<경로>`
  (예: `.../audit_archive/audit/latest_operational_status.md`)
- 개별 파일 SHA-256은 `manifest.json`에 있으므로, 받은 파일의 해시를 대조하면 전송·보관 중 변조를 확인할 수 있다.

## 이 아카이브가 하지 않는 것

- **실거래·자동주문·전략 임계값 변경 없음.** 읽기·추출·정리만 했다.
- **대용량 DB 파일 복제 없음.** `mode=ro` + `PRAGMA query_only=ON`으로 메타데이터만 뽑았고 바이너리는 커밋하지 않았다.
- **비밀키·토큰·계좌·연락처·성명 없음.** 커밋 전 전수 스캔 0건(`audit/secret_scan_report.json`).
  내부 절대경로는 `<WORKSPACE>/`로 치환했고, 성명은 `사용자`로 비식별화했다(해당 파일은 manifest `sanitized`에 표시).
- **소급 창작 없음.** 원장에 없던 값은 `null` 또는 문서에 `미측정`으로 적었다.
