---
title: "🗄️ 전체 DB 500MiB 언더 자동 분할"
kind: scheduled-action
schedule:
  - repeat: daily
    at: "00:20"
  - repeat: daily
    at: "04:20"
  - repeat: daily
    at: "08:20"
  - repeat: daily
    at: "12:20"
  - repeat: daily
    at: "16:20"
  - repeat: daily
    at: "20:20"
flexible: true
---

정욱님이 2026-12-08(#39620)에 3시장 1분봉 DB를 **앞으로 계속 자동관리**하라고 위임했고,
2026-12-12("싹다 500언더로해서 연속되게해")에 **모든 상시 누적 DB**로 범위를 넓혔다.
이 액션은 그 자동관리 실행기다. `check.sh` 가 임계치 초과를 보고할 때만 실행되며, 아래 절차를 한 단계씩 밟는다.

## 공간 관리 3단계 원칙 (2026-12-12 정욱님 승인 "고")
1. **지금은 원자료 100% 보존 · 분할.** 어떤 수집기도 나이·크기로 원자료를 지우지 않는다.
   파일이 커지면 **500MiB 미만 파트로 무손실 분할**하고, 조회는 파트를 이어 붙여 한다.
2. 공간이 실제로 부족해지면 **① 임시·테스트 사본부터 정리**(`research/.p*`, `*_eval`, `*_isolated` 등),
   **② 오래된 원자료 압축(.gz)·Drive 이관**, **③ 최후에 통계만 남기고 삭제** 순서로 간다.
3. 이 액션은 1단계만 한다. 2단계(정리·이관·압축)는 정욱님 지시가 있을 때 별도로 하고, **임의 삭제 금지**.
   `*_precutover_*.db`·`*_full_*.db`·`*_hist_*.db` 파트는 되돌림/조회 창이라 지우지 않는다.

## 왜 필요한가
- 이 컨테이너는 **파일 1개 512MiB 상한**(`ulimit -f`)이다. 상한에 닿으면 수집이 `disk I/O error` 로 멈춘다(2026-11-24 US 사고).
- 2026-12-08 06:39/06:57 KST 에 `kr_1m.db`(417.7→71.6MiB)·`us_1m.db`(418.6→88.5MiB)를 선제 분할했다. 그때 쓴 엔진이 `research/db_auto_rotate_3m.py` 다.

## 대상과 임계치 (엔진 config 에 고정)
| 코드 | 라이브 DB | 일자 기준 | 남기는 창 | 임계치 | 비고 |
|---|---|---|---|---|---|
| UP | `📈-업비트-모의투자-분석/state/upbit_1m.db` | KST | 최근 3일 | 400MiB | WAL, 24시간 수집 |
| KR | `🇰🇷-한국주식-패턴-분석/state/kr_1m.db` | KST | 최근 3영업일 | 400MiB | DELETE 저널, 장중만 |
| US | `🇺🇸-미국주식-패턴-분석/state/us_1m.db` | ET | 최근 3세션 | 400MiB | 애프터장 계속 수집 |
| OB | `⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db` | KST | 최근 6일 | **390MiB** | 호가 8초×6스냅숏/5분, 일 ~25–32MB |
| MICRO | `📈-업비트-모의투자-분석/state/upbit_micro.db` | KST | 최근 7일 | **390MiB** | 5분 1행 마이크로구조, 일 ~8MB |

- 목표는 **모든 파일 500MiB 미만**. 점검은 4시간 간격 여섯 번(00·04·08·12·16·20시 20분).
  US 수집기가 하루 80~100MiB, 호가가 25~35MiB 씩 늘어 6시간 공백이면 상한에 가까워지기 때문이다.
- 넘은 DB 만 분할한다. 480MiB 이상은 `check.sh` 가 `danger` 로 표시한다.

## 실행 절차 (한 번에 한 단계)
```
python3 research/db_auto_rotate_3m.py --market all --next --apply
```
- 이 명령은 **DB 마다 '다음 단계' 하나씩**만 실행한다(1회 300초 상한 회피). 출력의 `remaining` 이 빌 때까지, 최대 25회 반복한다.
- 단계 순서: `preflight`(크기·무결성·계획·통합조회 기준지문) → `snapshot`(일관 사본) → `build`(아카이브 파트 + 새 라이브) → `verify`(일자별 행수·지문) → `verifykey`(키 EXCEPT) → `swap`(원자 교체) → `post`(매니페스트·통합 조회 대조).
- 호가(OB)·마이크로(MICRO)는 스키마가 달라 `research/db_rotate_parts.py` 어댑터가 같은 7단계를 수행한다
  (`ob_hf`+`snaps`+`meta`, `micro_5m`+`micro_runs`+`micro_meta`). 진입점은 위 명령 하나다
  (`--market ob` / `--market micro` 로 단독 실행도 가능).
- `swap` 은 다음 예약 회차까지 120초 이상 여유가 있고 **직전 수집 회차가 90초 안에 끝난** 창에서만 진행된다(`wait_idle`, 최대 240초). 호가·마이크로는 5분 회차 중 40~50초만 쓰므로 '방금 끝남 + 다음까지 2분 이상'이 안전 창이다. 못 잡으면 그 회차는 멈추고 다음 호출에서 다시 시도한다 — **정상 경로**다.
- `verify`/`verifykey` 가 FAIL 이면 `swap` 은 실행되지 않고 라이브는 그대로다. FAIL 사실과 실패 항목을 보고한다.

## 분할 후 연속 조회
- 파트 목록은 각 `state/archive/*_history_manifest.json` 이 유일한 기준이다(`parts` 우선순위, 라이브가 항상 최신·우선).
- 통합 조회: `research/kr_history.connect_kr()` · `research/us_history.connect_us()` ·
  `research/ob_history.connect_ob()` / `connect_micro()` (라이브 + 매니페스트 파트 ATTACH + `*_all` 뷰).
- 분할 직후 `post` 단계가 **선택 종목의 전 이력 지문**을 분할 전과 대조해 통합 조회가 끊기지 않았음을 확인한다.
- 파트가 9개를 넘으면(SQLite ATTACH 기본 상한 10) 오래된 파트를 월/분기 단위로 **합쳐** 개수를 줄인다 —
  합치기는 삭제가 아니며(원자료 보존), 한 파일이 470MiB 를 넘지 않게 나눈다. 그 전까지는 라이브+최신 9파트로 조회한다.

## 하지 않는 것
- 전략 규칙·실거래·추천 잠금·예약 변경 금지. 이 액션은 DB 파일 관리만 한다.
- **원자료 삭제 금지**(3단계 원칙 1단계). 보관 정리·`DELETE` 로 나이 지난 행을 지우지 않는다.
- 원본 아카이브·`*_precutover_*.db`·`*_full_*.db` 삭제 금지(되돌림 창).
- 검증 실패 상태에서 교체 강행 금지.

## 결과 확인(보고에 넣을 것)
- DB별 분할 전후 MiB, 라이브/파트 행수 합이 분할 전과 같은지, `integrity_check`, 통합 조회 표본 지문 일치 여부, 교체 후 첫 수집 회차의 신규 행 증가(하트비트·stats).
- 상태 파일: 3시장은 `{시장}/state/.dbrotate/state.json`, 호가·마이크로는 `state/.dbrotate/state_ob.json`·`state_micro.json` (checks·swap·post_union 포함). 실패한 회차의 증거는 같은 폴더 `history/` 에 남는다.
- `check.sh` 의 `state/last_check.json` 에 5개 DB 의 MiB·임계치·마지막 단계·파트 수·아카이브 용량이 남는다.
- 실패 시: 어느 단계에서 무엇이 실패했는지, 라이브가 바뀌었는지(바뀌지 않았다면 그대로), 남은 조치.

## 자체시험(코드 수정 후 필수)
```
python3 research/db_auto_rotate_3m.py --selftest        # 3시장 경로(합성 kr DB)
python3 research/db_rotate_parts.py --selftest          # 호가 경로(합성 ob_hf DB)
```
두 시험 모두 ① 정상 7단계 ② 파트 1행 삭제 주입 시 verify FAIL ③ 그 상태에서 swap 차단·라이브 불변
④ 불일치 제거 후 swap→post 통합 조회 일치까지 확인한다.

## 메시지 규칙
- 분할이 끝까지 성공했거나, 검증 실패로 멈췄거나, 480MiB 초과 위험이 있으면 한 번 보고한다.
- 임계치 미만으로 아무 일도 없었으면 `[silent]`.
