---
title: "🗄️ 3시장 DB 자동 분할"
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

정욱님이 2026-12-08(#39620)에 3시장 1분봉 DB를 **앞으로 계속 자동관리**하라고 위임했다. 이 액션은 그 자동관리 실행기다. `check.sh` 가 임계치 초과를 보고할 때만 실행되며, 아래 절차를 한 단계씩 밟는다.

## 왜 필요한가
- 이 컨테이너는 **파일 1개 512MiB 상한**(`ulimit -f`)이다. 상한에 닿으면 수집이 `disk I/O error` 로 멈춘다(2026-11-24 US 사고).
- 2026-12-08 06:39/06:57 KST 에 `kr_1m.db`(417.7→71.6MiB)·`us_1m.db`(418.6→88.5MiB)를 선제 분할했다. 그때 쓴 엔진이 `research/db_auto_rotate_3m.py` 이고, 지금은 3시장(`upbit_1m.db`·`kr_1m.db`·`us_1m.db`) 공용이다.

## 시장별 경계(엔진 config 에 고정)
| 시장 | 라이브 | 일자 기준 | 남기는 창 | 비고 |
|---|---|---|---|---|
| UP | `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` | KST | 최근 3일 | WAL, 24시간 수집 |
| KR | `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db` | KST | 최근 3영업일 | DELETE 저널, 장중만 |
| US | `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db` | ET | 최근 3세션 | 애프터장 계속 수집 |

임계치 **400MiB**(상한 512MiB). 넘은 시장만 분할한다. 점검은 4시간 간격 여섯 번(00·04·08·12·16·20시 20분) — US 수집기가 하루 80~100MiB씩 늘어 6시간 공백이면 상한에 가까워지기 때문이다.

## 실행 절차 (한 번에 한 단계)
```
python3 research/db_auto_rotate_3m.py --market all --next --apply
```
- 이 명령은 **시장마다 '다음 단계' 하나씩**만 실행한다(1회 300초 상한 회피). 출력의 `remaining` 이 빌 때까지, 최대 25회 반복한다.
- 단계 순서: `preflight`(크기·무결성·계획) → `snapshot`(일관 사본) → `build`(아카이브 파트 + 새 라이브) → `verify`(일자별 행수·sha) → `verifykey`(키 EXCEPT) → `swap`(원자 교체) → `post`(매니페스트·통합 조회 대조).
- `swap` 은 다음 예약 회차까지 60초 이상 여유가 있고 마지막 수집 회차가 끝난 창에서만 진행된다(`wait_idle`, 최대 240초). 못 잡으면 그 회차는 멈추고 다음 호출에서 다시 시도한다 — **정상 경로**다.
- `verify`/`verifykey` 가 FAIL 이면 `swap` 은 실행되지 않고 라이브는 그대로다. FAIL 사실과 실패 항목을 보고한다.

## 하지 않는 것
- 전략 규칙·실거래·추천 잠금·예약 변경 금지. 이 액션은 DB 파일 관리만 한다.
- 원본 아카이브·`*_precutover_*.db`·`*_full_*.db` 삭제 금지(되돌림 창).
- 검증 실패 상태에서 교체 강행 금지.

## 결과 확인(보고에 넣을 것)
- 시장별 분할 전후 MiB, 라이브/파트 행수 합이 분할 전과 같은지, `integrity_check`, 통합 조회 표본 지문 일치 여부, 교체 후 첫 수집 회차의 신규 봉 증가(하트비트 로그).
- 상태 파일: `scheduled-actions/{시장}/state/.dbrotate/state.json` (checks·swap·post_union 포함).
- 실패 시: 어느 단계에서 무엇이 실패했는지, 라이브가 바뀌었는지(바뀌지 않았다면 그대로), 남은 조치.

## 메시지 규칙
- 분할이 끝까지 성공했거나, 검증 실패로 멈췄거나, 480MiB 초과 위험이 있으면 한 번 보고한다.
- 임계치 미만으로 아무 일도 없었으면 `[silent]`.
