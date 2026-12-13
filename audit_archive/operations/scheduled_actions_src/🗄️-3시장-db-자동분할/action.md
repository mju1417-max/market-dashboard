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

> 2026-12-13 갱신: 정욱님이 "자동으로 필요없는 건 정리"라고 지시해, 2단계 중 **파생 캐시 정리만**
> 아래 "파생 캐시 자동 정리" 절의 규칙·안전장치로 이 액션에 위임됐다. 원자료·DB·문서·코드·로그는 여전히 금지다.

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
| P108 | `🔬-자가발전-패턴-연구/state/p108_engine.db` | KST | 최근 21일 | **390MiB** | 연구 원장(표본·시험·후보·센서스·회차), 일 ~15.4MiB |
| KNOWLEDGE | `🔬-자가발전-패턴-연구/state/knowledge.db` | 패널 day | 최근 21일 | 400MiB | 세대교체 원장(`research_panel` 93%), 일 ~8.5MiB |

- 목표는 **모든 파일 500MiB 미만**. 점검은 4시간 간격 여섯 번(00·04·08·12·16·20시 20분).
  US 수집기가 하루 80~100MiB, 호가가 25~35MiB 씩 늘어 6시간 공백이면 상한에 가까워지기 때문이다.
- 넘은 DB 만 분할한다. 480MiB 이상은 `check.sh` 가 `danger` 로 표시한다.

## 파생 캐시 자동 정리(2026-12-13 신설, 정욱님 "자동으로 필요없는 건 정리")
**검사 단계는 스캔만** 한다(검사 환경은 `state/` 외 읽기 전용이라 삭제 불가). 삭제는 이 액션의 런에서 한 줄로 한다.
- 엔진: `research/cache_autoclean.py` (무과금·AI 호출 0·네트워크 0).
- `check.sh` 동작: 하루 한 번 재개형 **패스**를 30초씩 이어서 훑는다. 패스가 끝나 있으면 즉시 종료(평시 비용 ≈ 0).
  찾은 후보는 `state/cache_autoclean.json` 의 `pending` 에 **누적**하고, **패스가 끝났고 지울 게 있을 때만** exit 0 으로 행을 연다
  (너무 많이 쌓이면 150개 또는 2GiB 에서 먼저 연다). 오류만 exit 2(알림).
- 런 동작(아래 실행 절차 참고): `research/cache_autoclean.py --apply-pending` → 재검증 후 삭제, 로그 `state/cache_autoclean_logs/auto_*.tsv`.
- 삭제 대상: **완료된 일회성 연구의 파생 캐시 `.npz/.npy/.pkl`**(48시간 이상 미수정)와 **중복이 증명된 DB 사본**뿐.
- 안전장치(전부 만족해야 삭제):
  1. 생성 스크립트 확인 — 그 실행 폴더의 스크립트(또는 같은 이름 계열 상위 러너)가 저장 호출과 함께 그 파일을 지목(NAME/FOLDER).
  2. 라이브 코드 미참조 — `scheduled-actions` 전체(.py/.sh/.md)와 거기서 호출하는 research 러너 텍스트에 폴더·파일명이 없어야 함.
  3. 보호 구역 — `research/.p119`, `scheduled-actions`, `work_us_alpha`, `work_pickle_r*`(현재 R-시리즈),
     `work_r63_ob_v3`, `work_r77/87/88/89`, `research/p123_v3`, `.p118`, `.p84_track_b`, `.p91`, `.p120`, `.p121`,
     `.p78_work`, `.p88_track_a/b`, `.p46_shadow`, `.p90_early`, `.p79_track_a`, `.p64_long_data`, `.p55_prospective`,
     `.p101c`, `.lab`, `lab_chunks`, `.env_probe`, `handoffs`, `memory`, `downloads`, `attachments`, `browser`, 감사 폴더.
  4. 이전 차수 보존 목록 6건(`KEEP_PATHS`)은 크기와 무관하게 제외.
  5. 심볼릭·하드링크 제외, 최근 48시간 내 수정 제외, **파일이 있는 폴더가 2일 안에 바뀌었으면(파일 추가·삭제) 제외**.
  6. 판정 시점과 삭제 직전의 크기·mtime 이 같아야 삭제(다시 쓰는 중이면 건너뜀).
  7. 회차 상한 200개/4GiB — 넘으면 다음 패스로.
- DB 사본은 `*_bak/_copy/copy_of_*/_snapshot/precutover/_old` 이고, **접미를 뗀 같은 이름·같은 크기의 원본이 같은 실행 폴더에 있을 때만** 지운다.
- 결과는 `state/last_check.json` 의 `cache_autoclean`(패스 진행·후보·pending·totals)에 남는다.

## 실행 절차 (한 번에 한 단계)

### 0) 캐시 정리 요청이 왔을 때 (`cache_autoclean.pending > 0` 이고 행이 열린 경우)
```
python3 research/cache_autoclean.py --apply-pending \
    --state "scheduled-actions/🗄️-3시장-db-자동분할/state/cache_autoclean.json" \
    --log-dir "scheduled-actions/🗄️-3시장-db-자동분할/state/cache_autoclean_logs" \
    --json "scheduled-actions/🗄️-3시장-db-자동분할/state/cache_autoclean_apply.json"
```
- **한 번만** 실행한다. 엔진이 후보마다 크기·mtime·링크·보호구역을 다시 검증하고, 바뀌었거나 사라졌으면 건너뜁니다.
- 삭제 결과(개수·GiB·로그 경로)를 그대로 보고한다. 로그: `state/cache_autoclean_logs/auto_<stamp>.tsv`(경로·크기·mtime·증거).
- 다음 패스에서 남은 것을 다시 모은다. 같은 런에서 반복 스캔하지 않는다.

### 1) DB 분할
```
python3 research/db_auto_rotate_3m.py --market all --next --apply
```
- 이 명령은 **DB 마다 '다음 단계' 하나씩**만 실행한다(1회 300초 상한 회피). 출력의 `remaining` 이 빌 때까지, 최대 25회 반복한다.
- 단계 순서: `preflight`(크기·무결성·계획·통합조회 기준지문) → `snapshot`(일관 사본) → `build`(아카이브 파트 + 새 라이브) → `verify`(일자별 행수·지문) → `verifykey`(키 EXCEPT) → `swap`(원자 교체) → `post`(매니페스트·통합 조회 대조).
- 호가(OB)·마이크로(MICRO)는 스키마가 달라 `research/db_rotate_parts.py` 어댑터가 같은 7단계를 수행한다
  (`ob_hf`+`snaps`+`meta`, `micro_5m`+`micro_runs`+`micro_meta`). 진입점은 위 명령 하나다
  (`--market ob` / `--market micro` 로 단독 실행도 가능).
- KNOWLEDGE(세대교체 원장)는 단계 구성이 달라 `research/knowledge_split.py` 가 **재구축 후 원자 교체**로 처리한다
  (`apply --state "<state>" --keep-days 21 --yes`). 400MiB 미만이면 스스로 `skipped=not_due` 로 끝난다.
  회차(`🔬-자가발전-패턴-연구`)는 `state/.split_in_progress` 표식을 보고 분할 중에는 아예 열리지 않는다.
- P108(연구 원장)은 여러 표를 일자 단위로 함께 옮겨야 해서 `research/p108_split.py` 가 같은 7단계를 수행한다
  (`--market p108` 로 단독 실행). 분할 뒤에는 `research/p108_history.py` 의 `p108_samples_all` 등
  TEMP VIEW 로 라이브+파트를 이어 읽고, 엔진은 회차 시작 때 파트를 ATTACH 해 **누적 수치**를 통합으로 센다.
  엔진은 `state/.p108_split.lock` 이 있으면 그 회차를 건너뛰므로(잃는 행 0), 분할 중에도 데이터가 안전하다.
- `swap` 은 다음 예약 회차까지 120초 이상 여유가 있고 **직전 수집 회차가 90초 안에 끝난** 창에서만 진행된다(`wait_idle`, 최대 240초). 호가·마이크로는 5분 회차 중 40~50초만 쓰므로 '방금 끝남 + 다음까지 2분 이상'이 안전 창이다. 못 잡으면 그 회차는 멈추고 다음 호출에서 다시 시도한다 — **정상 경로**다.
- `verify`/`verifykey` 가 FAIL 이면 `swap` 은 실행되지 않고 라이브는 그대로다. FAIL 사실과 실패 항목을 보고한다.

## 분할 후 연속 조회
- 파트 목록은 각 `state/archive/*_history_manifest.json` 이 유일한 기준이다(`parts` 우선순위, 라이브가 항상 최신·우선).
- 통합 조회: `research/kr_history.connect_kr()` · `research/us_history.connect_us()` ·
  `research/ob_history.connect_ob()` / `connect_micro()` (라이브 + 매니페스트 파트 ATTACH + `*_all` 뷰).
- 분할 직후 `post` 단계가 **선택 종목의 전 이력 지문**을 분할 전과 대조해 통합 조회가 끊기지 않았음을 확인한다.
- 파트가 9개를 넘으면(SQLite ATTACH 기본 상한 10) 오래된 파트를 월/분기 단위로 **합쳐** 개수를 줄인다 —
  합치기는 삭제가 아니며(원자료 보존), 한 파일이 470MiB 를 넘지 않게 나눈다. 그 전까지는 라이브+최신 9파트로 조회한다.

## p108 연구 원장 분할(2026-12-13 추가)
- 구조: **최근 21일 라이브**(엔진 분석 창 10일의 2배) + `state/p108_archive/p108_engine_hist_*.db` 파트.
  파트는 **45일 또는 390MiB** 중 먼저 닿는 쪽에서 닫고 새 파트를 연다(append). 어떤 파일도 500MiB 미만.
- 대상 표: `p108_samples`(bar_ts)·`p108_trials`(evaluated_at)·`p108_candidates`(created_at)·
  `p108_census`(created_at)·`p108_rounds`(at). 나머지 작은 상태표는 라이브에만 둔다.
- 종전 `research/p108_engine.py` 의 **12일·7일 삭제는 폐기**했다(2026-12-13). 회차 상태의
  `cleanup.mode="archive_delegated"` 가 '넘길 양'만 세고, 실제 이동은 이 액션이 한다.
- 검증: 표별 **일자별 행수·행 지문(SHA)** + PK EXCEPT(누락·추가 0) + 경계(파트 최대일 < 라이브 최소일)
  + integrity_check + 스키마/인덱스 동일 + 두 파일 512MiB 미만. 하나라도 어긋나면 swap 하지 않는다.
- 교체: 엔진이 조용해진 뒤(마지막 회차 종료 8초↑) 라이브를 원자 교체하고, 스냅숏 이후 행수·최신 시각이
  달라졌으면 **교체하지 않고 FAIL** 로 멈춘다. 절체 전 사본은 `.p108split/precutover_*.db` 에 최근 3개 보관.
- 상태: `state/.p108split/state.json`(단계·검증), `state/p108_archive/p108_history_manifest.json`(파트·지문),
  라이브 `p108_meta.archive_floor`(종목별 최초 봉 — backfill 이 옛 구간을 다시 적재하지 않게).

## knowledge 연구 원장 분할(2026-12-13 추가)
- 구조: **최근 21일 라이브**(DEV 확장 창의 최근 구간) + `state/knowledge_parts/knowledge_panel_NNN.db` 파트.
  옮기는 대상은 `research_panel` 의 오래된 `day_i` 행뿐이고, **행을 지우지 않는다**(파트가 원본을 이어받는다).
- 읽기: `research/knowledge_parts.py` 의 `connect_ledger()`(또는 `install_panel_shadow()`)를 쓰는 코드는
  라이브+파트를 `research_panel` 이라는 **TEMP VIEW**로 합쳐 본다(기존 SELECT 문 무수정).
  쓰기는 코드 패치가 이미 `main.research_panel` 로 명시한다(`research/knowledge_split_patch.py status` 로 확인).
- 실행: `check.sh` 가 `over` 에 `KNOWLEDGE` 를 넣으면 아래 한 줄.
  ```
  python3 research/knowledge_split.py apply --state "scheduled-actions/🔬-자가발전-패턴-연구/state" \
      --keep-days 21 --yes --out "scheduled-actions/🗄️-3시장-db-자동분할/runs/$(TZ=Asia/Seoul date +%Y%m%dT%H%M)/knowledge_apply.json"
  ```
  콜드 실행 3~5분(FUSE). `.split_in_progress` 표식 → `.rotation.lock` flock → `/proc` 점유 확인 →
  파트·새 라이브 전수 검증(행수·내용해시·키 EXCEPT·(market,day) 지문·36개 다른 테이블 해시) 후에만 교체한다.
  검증이 하나라도 어긋나면 라이브는 **교체 전 그대로**다(임시 파일만 남으므로 지우고 원인을 적는다).
- 확인: `python3 research/knowledge_parts.py --state "<state>" status` 와 `coverage`(ok=true = 라이브+파트 합이 분할 전과 같다).
  다음 회차 heartbeat `split=mib=…/512 due=0 floor=… parts=1 cov=ok`.
- 파트가 `MAX_PARTS-1`(9개)에 닿으면 병합이 먼저다(`knowledge_parts.py` 상한). 21일 창·하루 8.5MiB 면 파트 1개가 ~45일을 덮는다.

## 하지 않는 것
- 전략 규칙·실거래·추천 잠금·예약 변경 금지. 이 액션은 DB 파일 관리만 한다.
- **원자료 삭제 금지**(3단계 원칙 1단계). 보관 정리·`DELETE` 로 나이 지난 행을 지우지 않는다.
- 원본 아카이브·`*_precutover_*.db`·`*_full_*.db` 삭제 금지(되돌림 창).
- 검증 실패 상태에서 교체 강행 금지.
- 캐시 정리에서도 `.db`(사본 증명 없는 것)·`.md`·`.json`·`.tsv`·`.py`·`.log` 는 지우지 않는다.

## 결과 확인(보고에 넣을 것)
- DB별 분할 전후 MiB, 라이브/파트 행수 합이 분할 전과 같은지, `integrity_check`, 통합 조회 표본 지문 일치 여부, 교체 후 첫 수집 회차의 신규 행 증가(하트비트·stats).
- 상태 파일: 3시장은 `{시장}/state/.dbrotate/state.json`, 호가·마이크로는 `state/.dbrotate/state_ob.json`·`state_micro.json` (checks·swap·post_union 포함). 실패한 회차의 증거는 같은 폴더 `history/` 에 남는다.
- `check.sh` 의 `state/last_check.json` 에 7개 DB(UP·KR·US·OB·MICRO·P108·KNOWLEDGE)의 MiB·임계치·마지막 단계·파트 수·아카이브 용량이 남는다.
- KNOWLEDGE 는 `parts`·`parts_mib`·`floor_day_i`·`last_split_at` 도 함께 남는다.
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
- 캐시 정리는 조용히 한다. 지운 것이 있으면 숫자 한 줄(개수·GiB·로그 경로)만 남기고, 실패(exit 2)했을 때만 이유와 함께 알린다.
- 임계치 미만으로 아무 일도 없었으면 `[silent]`.
