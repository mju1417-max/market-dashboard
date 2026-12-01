# GPT → Pickle 제71차 통합 보고서 (운영 복구 + 코드 결함 4건 수정)

- **작성 시각**: 2026-11-23 17:02:14 KST
- **독립 검증**: 코드 결함 4건 수정 **22 / 22 PASS** · 운영 적용 3건 실측 통과 (기존 실거래·동결 전략·자동주문 무변경)

## 0. 제71차 필수 요약표

| 항목 | 실제 적용 | 정상화 증거 |
|---|---|---|
| **GEN3** | **적용** (`forward_tracker.py` `7644cecb→792c0d3e`) | `day_seed.ok=true`, `universe 302`, `scanned 297/294`(연속 2회 정상, 신규 신호 3건; 12회 누적 추적 진행 중) |
| **SQLite** | **적용** (`p55_prospective_shadow_runner.py` `2629233f→a5fc2e96`, GPT 보완패치) | `immutable=1` 제거, `source_ro` 1순위 통과, `bars 72/both 72=1.000`, `db_read_health.json` 정상 (`5.7s`) |
| **UP prod** | **연결** (`knowledge.db` `prod_state` 17→18행) | `GLOBAL/prod_markets=["UP","KR","US"]`, `UP/rotate ok (21.67s, new_gen 6)` 실측 확인 (24h 순환 진행 중) |
| **TP/SL 오류** | **수정** (`p70_track_b_confirm.py::evaluate_one()`) | 단위 8/8·무작위 400건 불일치 0, 299건 전수 재계산 변경 2건(`KRW-BMT` `NEITHER→SL_FIRST`), 종가/TP·SL 손익 분리 |
| **LIVE 이력** | **수정** (`p70_track_b_live_fast.py`) | 2예측×4기간×10회 80→8건(중복 0), 실LIVE 2회 114건(+456)/재실행 0건(+0), 트랙A·B `pred_id` 규약 통일 |
| **미래 예측** | **수정/격리** (`p70_track_b_state.py`·`confirm.py`) | P1-B 캐시 원자성 11/11(SIGKILL 복구)·P1-C 95봉 `UNKNOWN_PATH` 분리, 원장 1,127건(5분 예약은 미등록) |

---

## 1. 4단계 상태 분리표 (제71차 4항 기준)

| 영역 | ① 코드 작성 | ② 격리 시험 통과 | ③ 실제 운영 적용 | ④ 실운영 정상화 확인 |
|---|---|---|---|---|
| **GEN3** | 완료 (`gen3_day_seed_v1.patch`) | 완료 (`13/14` 재현) | **적용 완료** (`16:43 KST`) | 연속 2회 정상 (`297/294`), 12회 누적 관찰 중 |
| **SQLite P69+GPT P70** | 완료 (`p70_sqlite_safe_ro_replace_order.patch`) | 완료 (`ENOSPC`·35/35) | **적용 완료** (`16:41 KST`) | `source_ro` 1순위 통과·영수증 `1.000` (`5.7s`) |
| **UP 자가발전** | 완료 (`apply_up_prod.sql`) | 완료 (`17→18→17` 원복) | **적용 완료** (`16:44 KST`) | `UP/rotate ok (21.67s, gen=6)` 실측, 24h 추적 중 |
| **코드 결함 4건 (P0-A·P1-A·B·C)** | 완료 (3개 파일·diff 990줄) | **22/22 PASS** | 연구 코드 반영·LIVE 2회 실측 | 5분 상시 예약은 미등록(승인 시 venv 고정 필요) |

---

## 2. 운영 적용 실측 상세 (`ops_apply_report_20261123.json`)

```json
{
  "report": "제70차 지시서 4항(GEN3·SQLite 운영 복구)·7항(UP 자가발전 운영 연결) 운영 적용·실측 검증",
  "approval": "정욱님 #13574 「진행시켜」",
  "applied_at": "2026-11-23T16:44:05+09:00",
  "env": {
    "patch": "patch/git 없음 → research/.p70_ops_apply/apply_patch.py (context 정확일치만 적용, --check 지원)"
  },
  "step1_backup": {
    "dir": "<WORKSPACE>/research/.p70_ops_apply/backup",
    "forward_tracker.py": {
      "sha256_before": "7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7",
      "sha256_after": "792c0d3ee07964f7f2eca7bc7d3063fbdf3a70c7e8aab093df668b92a3faee25",
      "bytes_before": 172280,
      "bytes_after": 176088
    },
    "p55_prospective_shadow_runner.py": {
      "sha256_before": "2629233f768af625987f557c4c5c9367ba2ee1b1f109d8eb901e062300a13010",
      "sha256_after": "a5fc2e963e8380ae2d17e00876f21401c1d636c30a1d475e4745e92289e3ab0c",
      "bytes_before": 135465,
      "bytes_after": 160111
    },
    "knowledge.db": {
      "path": "<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db",
      "bytes": 193163264,
      "backup": "<WORKSPACE>/research/.p70_ops_apply/backup/knowledge.db",
      "backup_sha256": "20a3a42cc138cf53ce01d41c02f1c30ff07fc71c7e966ddc32f7a4d31893b562",
      "integrity_before": {
        "quick_check": "ok",
        "integrity_check": "ok",
        "prod_state_rows": 17
      }
    }
  },
  "step2_gen3": {
    "patch": "<WORKSPACE>/research/.p66_track_a/gen3_day_seed_v1.patch",
    "hunks": 5,
    "apply_check": "OK (context exact)",
    "py_compile": "OK",
    "canonical_diff_vs_p66_patched_file": "empty (byte-identical to research/.p66_track_a/gen3_day_seed_v1_patched_forward_tracker.py)",
    "before": {
      "day_seed_ok": false,
      "universe": 0,
      "scanned": 0,
      "observed_at": "2026-11-23T16:39 (적용 전 check)"
    },
    "after": {
      "day_seed_ok": true,
      "day_seed_symbols": 300,
      "universe": 302,
      "scanned": 297,
      "dense": 277,
      "new_signals": 3,
      "signal_ms": 1984,
      "last_run_at": "2026-11-23T16:43:09",
      "day_seed_cache": {
        "day": "2026-11-23T00:00:00",
        "until": "2026-11-23T15:18:09",
        "hi": "n=300",
        "lo": "n=300"
      }
    },
    "gen3_stats": {
      "signals_detected": 531,
      "entries": 499,
      "no_fill": 26,
      "n_closed": 499,
      "wins": 223,
      "losses": 276,
      "sum_pnl_pct": -68.9252,
      "recommended_n": 499,
      "recommended_sum_pnl_pct": -68.9252,
      "exit_reasons": {
        "120분 만기": 498,
        "120분 만기(데이터 공백)": 1
      }
    },
    "gen2_zvol_unaffected": {
      "gen2": {
        "universe": 302,
        "scanned": 300
      },
      "zvol": {
        "universe": 302,
        "scanned": 300
      }
    },
    "example_signal": {
      "symbol": "KRW-CYBER",
      "signal_bar_ts": "2026-11-23T16:40:00",
      "metrics_intraday_pos": 0.0625,
      "day_high": 282.0,
      "day_low": 250.0,
      "note": "day_seed 복구로 고/저 시드가 피처에 다시 채워짐"
    }
  },
  "step3_sqlite": {
    "patch": "<WORKSPACE>/research/.p70_gpt_zips/zip1/p70_sqlite_safe_ro_replace_order.patch",
    "hunks": 7,
    "apply_check": "OK (context exact)",
    "py_compile": "OK",
    "immutable1_fallback": "제거(코드 내 잔존은 주석·독스트링 설명뿐)",
    "measured": {
      "mode": "ro",
      "failed": false,
      "max_bar_kst": "2026-11-23T16:36:00+09:00",
      "need_bar_kst": null
    },
    "db_read": {
      "failed": false,
      "mode": "ro",
      "max_bar_kst": "2026-11-23T16:36:00+09:00",
      "need_bar_kst": null,
      "attempts": [
        {
          "route": "source_ro",
          "mode": "ro",
          "accepted": true
        }
      ],
      "replica_manifest": {
        "used": "replica",
        "reason": "ok",
        "manifest_at": "2026-11-23T16:37:44+09:00",
        "age_s": 276.2,
        "watermark_utc": "2026-11-23T07:36:00",
        "watermark_kst": "2026-11-23T16:36:00+09:00",
        "cutoff_gate": "open"
      }
    },
    "receipts_coverage": {
      "ok": true,
      "reason": null,
      "bars": 72,
      "receipts": 72,
      "both": 72,
      "bar_no_receipt": 0,
      "ratio": 1.0,
      "stale_symbols": 175,
      "max_receipt_bar": "2026-11-23T16:36:00+09:00",
      "sec": 1.798
    },
    "tick": {
      "tick_id": "tk-20261123T164219-26b1d2",
      "run_at": "2026-11-23T16:42:19+09:00",
      "universe": 0,
      "bars_at_round": 0,
      "rows_built": 0,
      "gate_pass_frozen": 0,
      "blocking_reason": "round_already_evaluated",
      "elapsed_ms": 3222.0,
      "errors": []
    },
    "before": {
      "universe": 0,
      "bars_at_round": 0,
      "note": "적용 전 16:37 tick — immutable=1 읽기로 universe 0"
    },
    "db_read_health_path": "<WORKSPACE>/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/db_read_health.json",
    "steady_state": {
      "residual": "수집기 지연 종목 175/302 (lag_p50 480s) — 읽기 문제가 아니라 수집 지연이며, 종목별 인과성 게이트가 개별 차단"
    }
  },
  "step4_up_prod": {
    "db": "<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db",
    "sql": "<WORKSPACE>/research/.p69_track_a/up/apply_up_prod.sql",
    "prod_state_rows": {
      "before": 17,
      "after": 18
    },
    "row": [
      {
        "market": "GLOBAL",
        "key": "prod_markets",
        "value": "[\"UP\",\"KR\",\"US\"]",
        "updated_at": "2026-11-23T16:42:11+09:00"
      }
    ],
    "quick_check": "ok",
    "dry_run": "research/.p70_ops_apply/up_rotation_dryrun.py → prod_markets=[UP,KR,US], cursor=US, next=US/shadow_scan, next_cursor=UP, cycle=[UP,KR,US]",
    "boundary": "자동 모델 승격 금지·동결전략/P1·P2 변경 없음 (prod_state 1행 삽입만)",
    "executed_proof": {
      "run_at": "2026-11-23T16:45:45+09:00",
      "market": "UP",
      "stage": "rotate",
      "status": "ok",
      "sec": 21.67,
      "detail": {
        "status": "ingest_partial",
        "new_gen": 6,
        "panel_total": 134092
      },
      "where": "scheduled-action check scheduled-actions/🔬-자가발전-패턴-연구 (샌드박스 research=ro 조건 그대로)",
      "heartbeat": "16:46:02 KST ok 40s ... prod=UP/rotate/ok sig=0 ex
```

---

## 3. 코드 결함 4건 수정 · 전수 재계산 · 비공개 감사자료 검토

# GPT 제71차 — 코드결함 4건(P0-A·P1-A·P1-B·P1-C) 수정·전수 재계산 + 비공개 감사자료 방안

- 작성: 2026-11-23T17:00 KST · 지시: `#13594`「GPT → Pickle 제71차 긴급 기술검수 및 운영 복구 지시」 **2항(코드 결함 4건)**·**4항(비공개 감사자료 제공 방안)**
- 수정: `research/p70_track_b_confirm.py`(P0-A·P1-C) · `research/p70_track_b_live_fast.py`(P1-A) · `research/p70_track_b_state.py`(P1-B) · `research/p70_track_a_common.py`(pred_id 규약) + 신규 `research/p71_ledger_ext.py`
- 산출: `research/reports/gpt_71st_code_fixes_20261123.md` · `research/evaluation_summaries/gpt_71st_code_fixes_20261123.json` · `research/test_results/verify_p71_code_fixes_20261123.json` · 백업·diff `research/.p71_fixes/`
- 경계: **운영 수집기·예약(`action.md`/`check.sh`) 변경 0 · 실거래·자동주문 0 · 동결전략(P1/P2) 무변경 · `outcomes`(불변) UPDATE/DELETE 0 · 외부 전송·push·업로드 0**

## 0. 한 줄 결론

**GPT가 지적한 4개 결함을 모두 코드로 고치고, 299개 기존 확정 결과를 원천에서 전수 재계산했다.** TP/SL 분류는 **2건이 바뀌었다(둘 다 `NEITHER` → `SL_FIRST`, KRW-BMT)** — 나머지 297건은 값이 같았고, `hit5`는 전 건 불변이다. LIVE 재시도 이력은 같은 입력 10회 처리에서 **80건 → 8건(중복 0)** 으로 줄었고, 실제 운영 회차 2회(신규 114예측 → 재실행 dup 115·이력 +0)로 원장에서도 확인했다. 상태 캐시는 세대별 원자 저장으로 바꿔 **SIGKILL 11/11 시험**과 3시장 이관(SHA 동일)을 통과했고, 미완결 봉은 **0(실패) 대신 `UNKNOWN_PATH`** 로 보존하도록 바꿨다(제70차 제외 95봉 = 95예측, 전부 업비트). 독립 검증 **22/22 PASS**, 운영 변경 0.

## 1. 우선 결과표 (요청 형식 + 4상태 분리)

| 항목 | 코드 작성 | 격리 시험 | 실제 적용 | 정상화(실측) 증거 |
|---|---|---|---|---|
| **TP/SL 선도달 오류** | 수정 완료 (`tpsl_from_bars`) | 4사례 8/8 · 무작위 400건 대조 불일치 0 | 원장 299건 전수 재계산 | 변경 2건(NEITHER→SL_FIRST)·`hit5` 변경 0 · `V7` 재계산=저장값 |
| **LIVE 이력 중복** | 수정 완료 (`register_predictions` + `pred_touch`) | 2예측×4기간×10회 → **2/8/8(중복 0)** · 동시 4프로세스 2/8/8 | **실운영 2회차 실행** | 1회차 신규 114·dup 1, 2회차 신규 0·dup 115·이력 **+0** · 원장 중복그룹 0 |
| **증분 캐시 원자성** | 수정 완료 (세대+매니페스트) | SIGKILL 11/11(배열1·3·6·rename·manifest·8회 반복·훼손복구) | 3시장 이관 + 실운영 `update` 1회 | 배열 SHA 이관 전후 동일 · `V16`·`V17` 통과 |
| **불완전 봉 확정** | 수정 완료 (`window_path`) | 6/6(중간공백·최근공백·영구공백·마지막봉·완전관측·무거래) | 적용(다음 확정부터 `UNKNOWN_PATH` 기록) | 제외 **95봉=95예측(UP)** · 확정 후 도착 **126예측** · 늦은 봉 터치 2건 판정 |
| **pred_id 규약** | 통일 (`canonical_pred_id`) | A·B 동일값·제70차 트랙A 값 불변 | 적용(실운영 신규 114건 새 규약) | 구 ID 1건을 자연키로 인식(신규 행 0) |
| 미래 예측 운영 | — | — | **실운영 회차 2회 실행** | 114예측 4.05s · 재실행 3.60s(dup 115) |
| GEN3 / SQLite / UP prod | **본 작업 범위 아님** — 제71차 3항(운영 복구) 별도 트랙 | — | — | — |

## 2. P0-A — TP/SL 선도달 판정 오류

### 2.1 결함과 원인
제70차 `evaluate_one()` ④는 `t5 is not None`(즉 +5% 도달)일 때만 TP/SL 비교를 시작했다. 그래서 **TP 이전에 발생한 SL을 통째로 무시**했다. GPT 재현 사례(진입 100, TP 105, SL 95):

| 봉 | 고가/저가 | 제70차 판정 | 제71차 판정 |
|---|---|---|---|
| 1 | H=100 / L=94 (SL −6%) | 비교 자체를 하지 않음 | **SL 발생 기록** (sl_ts=봉1 마감) |
| 2 | H=106 / L=99 (TP +6%) | `tp_first=1`, `sl_first=0` | `tp_first=0`, `sl_first=1` |

### 2.2 수정 규칙
1. 진입 이후 **모든 봉**에서 TP(고가 ≥ 체결가×1.05)와 SL(저가 ≤ 체결가×0.95)을 각각 독립 평가한다.
2. 첫 발생 시각을 보존하고 순서로 분류한다: `TP_FIRST / SL_FIRST / AMBIGUOUS_BOTH / NEITHER / UNKNOWN_PATH`.
3. 같은 5분봉에서 양쪽이 모두 발생하면 순서를 알 수 없으므로 **`AMBIGUOUS_BOTH`로 보존**하고, **보수적(SL 우선)**·**낙관적(TP 우선)** 청산 손익을 **별도 필드**(`net_pct_tsl_cons`/`net_pct_tsl_opt`)로 함께 낸다(예: UP 비용 63.248bps 가정 시 −5.6325% / +4.3675%).
4. 목표 도달(`hit5/10/20`)과 청산 손익을 분리한다 — `hit5=1`은 "가격이 +5%를 건드렸다"는 뜻이고, 전략 손익은 순서·청산 규칙으로 따로 계산한다.

### 2.3 4사례 단위 시험 (`p70_track_b_confirm.py --stage tests`)
| ID | 사례 | 기대 | 실측 | 판정 |
|---|---|---|---|---|
| A1 | SL→TP (GPT 재현) | SL_FIRST, hit5=1 | SL_FIRST, tp=봉2·sl=봉1 | PASS |
| A2 | TP→SL | TP_FIRST | TP_FIRST | PASS |
| A3 | 동일봉 양쪽 | AMBIGUOUS_BOTH + 보수 SL/낙관 TP | AMBIGUOUS_BOTH, −5.6325 / +4.3675 | PASS |
| A4 | 미도달 | NEITHER, hit5=0 | NEITHER, hit5=0 | PASS |
| A5 | 첫 터치 이전 공백 | UNKNOWN_PATH, hit5=NULL | 일치 | PASS |
| A6 | 터치 이후 공백 | SL_FIRST 유지·path UNKNOWN | 일치 | PASS |
| A7 | 무거래 봉 뒤 TP | TP_FIRST, path COMPLETE | 일치 | PASS |
| A8 | 제70차 알고리즘 재현 | 같은 입력을 TP_FIRST로 오판 | legacy=TP_FIRST / fixed=SL_FIRST | PASS |

**8/8 PASS** + 독립 참조 구현과의 무작위 400건 대조 **불일치 0**(`V5`).

### 2.4 기존 299개 확정 결과 전수 재계산
방법: `outcomes`(불변)는 건드리지 않고, 기록된 체결시각·체결가·창종료를 그대로 둔 채 원천 1분봉을 다시 적재해 TP/SL 경로만 재계산했다. 먼저 **제70차 알고리즘을 그대로 재구현**해 DB의 `tp_first/sl_first`를 재현했고 **299/299 일치**했다(원천 재구성 충실성 확인). 그 위에서 새 알고리즘을 돌렸다.

| 분류 | 제70차(기존) | 제71차(재계산) | 변화 |
|---|---|---|---|
| TP_FIRST | 9 | 9 | 0 |
| SL_FIRST | 0 | **2** | **+2** |
| AMBIGUOUS_BOTH | 0 | 0 | 0 |
| NEITHER | 290 | 288 | −2 |
| UNKNOWN_PATH | 0 | 0 | 0 (현재 원천 기준 경로 299건 전부 완전 관측) |
| **합계** | 299 | 299 | 변경 **2건** |

`hit5` 전환은 **0건**(1: 9 → 9, 0: 290 → 290) — 즉 이번 재계산은 "도달 여부"는 바꾸지 않았고, **SL만 먼저 온 2건의 순서 라벨**을 바로잡았다.

변경 2건 원자료(전부):

| pred_id | 종목 | 체결 | 체결가 | SL 문턱 | SL 발생 | 기존 | 신규 | 종가손익(보유) | TP/SL청산(보수) |
|---|---|---|---|---|---|---|---|---|---|
| live-a7328a2908a856faeb3393cf | KRW-BMT | 13:50 (29.2) | 29.2 | 27.74 | 15:25 | tp=0, sl=0 | **SL_FIRST** | −4.0571% | −5.6325% |
| live-bebf8c6a53329330d8a11eaa | KRW-BMT | 13:50 (29.2) | 29.2 | 27.74 | 15:25 | tp=0, sl=0 | **SL_FIRST** | −4.0571% | −5.6325% |

표본(변경 12건·불변 5건·공백 8건)은 백데이터 `P0A.samples`에 원문 그대로 들어 있다.

### 2.5 종가 수익률과 TP/SL 청산 손익의 분리
`outcomes`(불변)의 `r_close/net_pct`는 **종가 보유** 손익으로만 남기고, TP/SL 청산 손익은 새 테이블 `outcomes_tsl`의 별도 컬럼에만 쓴다(혼합 없음).

| 구분 | 평균 | 합계 |
|---|---|---|
| 종가 보유(net_pct_close) | −0.6068% | −181.4217%p |
| TP/SL 청산(보수, net_pct_tsl_cons) | −0.5853% | −175.0189%p |
| TP/SL 청산(낙관, net_pct_tsl_opt) | −0.5853% | −175.0189%p |

299건 중 `AMBIGUOUS_BOTH`가 없어 보수=낙관이다(앞으로 발생분은 자동으로 갈린다).

### 2.6 왜 `outcomes`를 고치지 않고 새 테이블인가
`outcomes`에는 `trg70_out_no_update/delete` 불변 트리거가 걸려 있고, 제70차 확정 299행은 감사 기준선이다. 그래서 **기존 값을 덮어쓰지 않고** `outcomes_tsl`(파생 테이블, 재계산 가능)에 새 분류·경로·청산 손익·기존값 대조(`legacy_*`, `changed_*`)를 남겼다. 앞으로의 확정은 `confirm()`이 `outcomes`와 `outcomes_tsl`에 동시에 쓴다(사본 원장 강제 성숙 시험에서 122건 동시 기록 확인).

## 3. P1-A — 예측 재시도 이력 중복

### 3.1 결함
`predictions`/`prediction_status`는 `INSERT OR IGNORE`인데 `status_history`만 조건 없이 매 회차 INSERT → 같은 입력을 10회 처리하면 4기간×2예측×10회 = **80건**.

### 3.2 수정
- 최초 삽입된 `pred_id`에만 상태행(4기간)·최초 이력(4기간)을 쓴다. **`pred_status_seed(pred_id,horizon)` PK 로 원자 선점**해 동시 프로세스 경합에서도 한 번만 쓴다.
- 재시도는 `pred_touch.touch_count/retry_count`로만 누계한다.
- 상태는 `(status, reason)`이 실제로 바뀔 때만 `status_change` + `status_history` 1건.
- 중단 복구: 상태행이 사라졌으면 빠진 `(pred,horizon)`만 보충(선점만 남은 경우 이력 없이 상태행만 `REPAIRED_NO_HISTORY`).
- 구 ID 규약(`p70-<28>`)으로 이미 있는 예측은 **자연키(market,symbol,판단봉,모델버전)** 로 인식해 새 행을 만들지 않고 재시도로 계수한다.

### 3.3 재현 시험 (2예측×4기간×10회)
| 구분 | 예측 | 상태행 | 상태이력 | 중복 |
|---|---|---|---|---|
| 제70차 방식 재현 | 2 | 8 | **80** | 72 |
| 제71차 | 2 | 8 | **8** | **0** |

추가: 회차별 기록은 1회차만 `신규 2·상태 8·이력 8`, 2~10회차는 `신규 0·상태 0·이력 0`(`touch_count` 20·`retry_count` 18). 동시 실행 4프로세스×5회도 **2/8/8**. 상태 재기록 3회 → 이력 +0, 실제 변경 1회 → +1. 중단 복구 → 빠진 2건만 보충.

### 3.4 실운영 증거 (새 코드로 실제 원장에 2회차 실행)
| 회차 | 신규 | dup | 재시도 계수 | 이력 증가 | 상태행 증가 | 소요 |
|---|---|---|---|---|---|---|
| 1회차 `live70-1795420761` | **114** | 1(구 ID 별칭) | 1 | **+456**(=114×4) | +456 | 4.05s |
| 2회차 `live70-1795420770` | **0** | **115** | +115 | **+0** | **+0** | 3.60s |

원장 전체 상태이력 16,594 → 17,050행은 정확히 1회차 456건 증가분이며, 동일(예측,기간,상태,사유,시각) 중복 그룹은 **0**.

### 3.5 pred_id 규약 통일
`canonical_pred_id = "p70-" + sha256("market|symbol|판단봉|모델버전")[:24]` 를 `p71_ledger_ext`에 두고 **트랙A(`make_pred_id`)** 와 **트랙B(live_fast)** 가 같은 함수를 쓴다. 제70차 트랙A 값은 비트 단위로 동일(기존 ID 불변), 트랙B는 특징해시를 ID에서 빼고 `predictions.feature_sha256` 컬럼에 그대로 남겼다(특징 버전은 동결 상태라 실질 영향 0). 실운영 1회차에서 구 규약 예측 1건을 자연키로 인식해 **중복 행 0**으로 처리했다.

## 4. P1-B — 증분 캐시 원자성

### 4.1 결함
`save_state()`가 `c/o/h/l/tv/n.npy`를 **순차 덮어쓰기** → 도중 SIGKILL이면 일부만 새 값인 "세대 혼합" 캐시가 남는다.

### 4.2 수정(5단계)
1. `.building-<gen>/` 임시 디렉터리에 6배열 + `meta.json` 전체를 쓰고 파일마다 fsync.
2. 배열별 **SHA-256·형상·dtype·바이트·봉 컷오프(b0·B·last_data_bin·첫/끝 봉시각)** 를 meta에 기록하고, 저장 직후 다시 읽어 SHA 재검증.
3. 검증 통과분만 `gen-<gen>/` 로 **원자 rename**(디렉터리 교체). 미완성 세대는 절대 공개되지 않는다.
4. `manifest.json` 을 tmp+`os.replace`+디렉터리 fsync로 **원자 교체** — 이 순간에만 새 세대가 '현재'가 된다.
5. 로드 시 매니페스트 세대 → 최신 세대 순으로 SHA 검증, 불완전·훼손 세대면 **이전 정상 세대로 자동 복구**하고 매니페스트에 `recovered_from`을 기록. 제70차 레이아웃(`meta.json`+npy)도 호환 로드.

### 4.3 장애주입 시험 11/11
| ID | 시험 | 결과 |
|---|---|---|
| B1 | 세대 저장·매니페스트 원자 교체·SHA/형상/봉컷오프 | PASS |
| B2 | 두 번째 세대 후 로드 = 최신 | PASS |
| B3~B5 | SIGKILL(배열 1·3·6개 기록 후) → 이전 세대 일관, 부분 세대 미공개 | PASS |
| B7 | SIGKILL(세대 rename 직후·매니페스트 교체 전) → 구 세대 일관 | PASS |
| B8 | SIGKILL(매니페스트 교체 직후) → 새 세대 완전·검증 통과 | PASS |
| B9 | 최신 세대 훼손 → 이전 세대 자동복구 + 복구기록 | PASS |
| B10 | 장애주입 8회 반복 → 매회 단일 세대 일관(SHA 일치) | PASS |
| B11 | 제70차 레이아웃 호환 로드 | PASS |
| B12 | 실제 3시장 캐시 로드·형상 | PASS |

### 4.4 이관과 실운영
3시장 캐시를 값 변경 없이 세대로 이관(`migration.array_sha256_unchanged: true`, 배열 SHA 앞 16자리 동일). 이후 실운영 `S.update()` 1회(UP: 5,680봉 반영, B 3,079→3,085, 0.77s)로 새 세대가 생성·검증됐다. 매니페스트와 실제 파일 SHA가 전 배열 일치(혼합 0).

## 5. P1-C — 불완전 봉의 결과 확정

### 5.1 결함
제70차는 창 안의 미완결 5분봉을 조용히 제외하고 `hit5/10/20=0`(실패)로 기록했다. 또 `n_bars_checked`를 실제 검사 봉수와 무관하게 `n_bars`와 같게 적었다.

### 5.2 수정 규칙
창 전체를 **5분 격자**로 훑어 봉마다 상태를 정한다: `OBSERVED` / `NO_TRADE`(체결 0 증명) / `CLOSED`(휴장) / `PARTIAL`(일부 분 미수집) / `MISSING`(미수집).
- `NO_TRADE`·`CLOSED`는 터치 가능성이 없으므로 그대로 통과(공백 아님).
- **첫 터치보다 앞선 공백**이 있으면 순서·도달을 단정하지 않고 `UNKNOWN_PATH`, `hit5=NULL`(0=실패와 구분).
- **종가 확정**(`return_status=CONFIRMED_END`)과 **경로 완전 관측**(`COMPLETE_PATH`)을 별도 필드로 분리. 관측 뒤 공백이면 `CENSORED_GAP`.
- 공백이 **수집소급 한도(190분) 안**이면 지금 확정하지 않고 `DATA_STALE / WINDOW_BAR_NOT_COLLECTED`로 재시도, 영구 공백만 검열 확정.

### 5.3 제70차가 제외한 미완결 봉 95개의 실측
| 항목 | 값 |
|---|---|
| 제외 행 수 / 봉 수 | **95행 / 95봉**(행당 정확히 1봉) |
| 영향 예측 수 | **95** (전부 업비트, 2h) |
| 체결 시각 범위 | 2026-11-23 13:50 ~ 14:20 KST |
| 확정 시각 범위 | 15:30:13 ~ 16:06:42 KST |
| 위치 | 늦은 봉이 있는 126행 **전부 창 마지막 봉**(예: 15:45~15:50 봉의 1분봉이 확정 13초 뒤 도착) |

확정시각 기준(as-of)으로 영수증(`received_at`)을 대조하면, **확정 후에 도착한 1분봉을 포함한 봉이 있는 예측은 95건이 아니라 126건(전체 299의 42.1%)** 이다(늦게 온 봉 134개 인스턴스). 제외 95건 중 12건은 늦은 봉이 아니라 "무거래 증명이 없어서" 제외된 경우다.

### 5.4 영향 범위(지금 원천으로 사후 확인)
- 늦게 도착한 봉이 **TP를 건드린 경우 2건**(KRW-PIEVERSE) — 두 건 모두 이미 `hit5=1`이었으므로 **잘못된 음성 라벨은 0건**이다.
- 그러나 그 95건은 **종가도 성기게 확정**됐다(마지막 봉을 5분 이른 봉으로 계산): 종가 수익률 차이 **평균 0.2877%p·최대 1.5152%p**, **부호 반전 33건**(95건 중 34.7%). 즉 0 라벨 문제와 별개로 **종가 수익률 자체가 검열값**이었다.
- 지금 원천으로 299건을 다시 계산하면 경로는 **전부 `COMPLETE_PATH`** 다(당시 늦게 온 5분봉이 이후 수집으로 채워졌다).

### 5.5 새 규칙에서는 어떻게 됐을까
제외 95건의 공백 나이(창 종료 − 확정)는 **−402 ~ −13초**, 전부 수집소급 한도(190분) 안 → 새 코드는 그 순간 **`DATA_STALE`로 확정을 미루고**, 데이터가 도착한 뒤 **완전 경로로 확정**했을 것이다. 0(실패)로 적히는 일은 없어진다.

## 6. 4항 — 비공개 감사자료 제공 방안(검토)

### 6.1 포함/배제
| 포함(화이트리스트) | 크기 |
|---|---|
| `p70_multimarket_ledger.db`(예측 1,127·상태 4,508·결과 299·`outcomes_tsl`·영수증·회차) | 6.7MB |
| 상태 캐시 3시장(5분 격자 + manifest/SHA, 세대 2개 보관 — 1개만 보내면 ≈60MB) | 121.0MB |
| 사전학습 모델(`models_purged`: pkl 3 + meta 3) | 10.9MB |
| 코드 스냅샷(p70/p71) + 제71차 diff 4건 | 0.34MB |
| 검증 JSON(p69~p71) + 보고서·백데이터 | ~0.3MB |
| **합계(원본)** | **138.9MB**(압축 추정 ≈48.6MB) |

**배제(하드 차단)**: 텔레그램 봇 토큰(`.telegram_config.json`), 대시보드 PAT(`.dashboard_pat`), 쿠키·세션, 개인정보(이름·전화·생년월일·위치). 실제로 위 두 파일은 서버에 존재하며 패키지 목록에서 제외했다.
**스캔 결과**: 코드·diff 텍스트 20개 + 원장 텍스트 셀 **180,583개**를 8종 정규식(텔레그램/GitHub/Slack/AWS/OpenAI 키, 개인키 블록, 휴대전화, 이메일)으로 훑어 **히트 0**. 원장에는 개인정보·인증정보가 없다.

### 6.2 전달 3안
| 안 | 방법 | 장점 | 단점 | 자동 실행 |
|---|---|---|---|---|
| A | 비공개 GitHub 저장소(`gh repo create --private`) 후 화이트리스트만 push | 버전·SHA 고정, 재현 스크립트 실행 용이 | 사용자 계정에 저장소가 남음, push는 승인 필요 | 아니오 |
| **B(권장)** | **암호화 ZIP(AES-256, 헤더 암호화) + SHA-256 매니페스트**, 사용자가 직접 전달 | 외부 계정 흔적 0, 키·개인정보 미포함을 스캔으로 증명 | 비밀번호 전달 채널 별도 필요 | 아니오 |
| C | 해시 매니페스트 + 스키마 + `verify_p71.py`만 전달(원장은 로컬) | 데이터 반출 0 | GPT가 원장 전체를 직접 재계산할 수 없음 | 아니오 |

**권장: B** — "원장 전체를 외부에서 재계산"(요구)과 "개인정보·계정키 불포함"(경계)을 동시에 만족하고, 전달 시점·대상은 사용자가 정한다. 패키징 직전 `p71_audit_package` 스캔(8종 정규식 + 배제 패턴)을 다시 돌려 히트가 1건이라도 있으면 중단하는 것을 전제로 한다. 계획·스캔 원문: `research/.p71_fixes/logs/audit_package_plan.json`.

## 7. 검증·경계

### 7.1 독립 검증 22/22 (`research/test_results/verify_p71_code_fixes_20261123.json`)
| ID | 내용 |
|---|---|
| V1 | 원본 백업 + diff 4건 |
| V2 | 운영 예약 정의(`action.md`/`check.sh`/*.py) 25개 최근 2시간 변경 0 |
| V3~V6 | P0-A 4사례·GPT 재현·무작위 400건 대조·보수/낙관 분리 |
| V7~V9 | 299 전수 재계산=저장값·변경 2건 재측정·NULL 보존 |
| V10 | `outcomes_tsl` 무결성 11조건 |
| V11~V12 | P1-A 2/8/8·상태변경 시에만 이력 |
| V13 | 트랙A·B pred_id 동일·기존값 불변 |
| V14~V17 | SIGKILL 3회·훼손 복구·3시장 세대 검증·세대 혼합 0 |
| V18~V20 | 제외 95봉=95예측·현재 경로 완전·as-of 영향 범위 |
| V21 | 원장 불변식(결과 299 유지·변조/삭제 차단·중복 0) |
| V22 | 완료 통지 1회 + 중복 가드 |

그 밖에 E2E 6/6(사본 원장 classify+confirm 무예외), E2E-2 5/5(성숙 강제 → 새 확정 122건이 `outcomes`+`outcomes_tsl` 동시 기록, 불변식 위반 0).

### 7.2 원장 현재 상태(실운영 회차 반영 후)
| 항목 | 값 |
|---|---|
| predictions | 1,127 (p69 이관 315 + p70 812) |
| prediction_status | CONFIRMED 299 · NOT_MATURED 4,173 · NO_DATA 20 · NO_FILL 14 · DATA_STALE 2 |
| outcomes / outcomes_tsl | 299 / 299 |
| status_history / 중복 그룹 | 17,050 / **0** |
| pred_touch | 115 (touch 230·retry 116) |

### 7.3 산출물
- 보고서 `research/reports/gpt_71st_code_fixes_20261123.md`
- 백데이터 `research/evaluation_summaries/gpt_71st_code_fixes_20261123.json`
- 검증 `research/test_results/verify_p71_code_fixes_20261123.json`
- 백업·diff `research/.p71_fixes/orig/`, `research/.p71_fixes/diffs/`
- 시험 원문 `research/.p71_fixes/logs/`(p0a_p1c_recompute·p1a_history_dedup·p1b_state_atomic·p1c_incomplete_bars·e2e_pipeline·e2e_forced_maturity·state_migration·audit_package_plan·telegram_sent)

### 7.4 환경 특이사항(중요)
`lightgbm`은 `LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib` + `<WORKSPACE>/.venv_research/bin/python` 로만 로드된다(기본 `python3` 에는 `libgomp.so.1` 이 없어 모델 pickle 로드가 실패). 위 실운영 2회차는 **이 venv 환경으로 실행**했다. 상시 회차가 시스템 `python3`로 돌면 `ModuleNotFoundError: lightgbm` → `libgomp` 오류로 실패하므로, LIVE 예약의 인터프리터·환경변수를 고정할 필요가 있다(운영 설정은 본 작업 범위 밖).

## 8. 남은 일 / 다음 단계
1. **운영 3건(GEN3·SQLite·UP 자가발전)** 은 제71차 3항 별도 트랙 소관 — 본 작업은 코드 결함 4건과 감사자료 방안만 처리했다.
2. LIVE 회차 인터프리터 고정(위 7.4) — 지금 상태로는 시스템 파이썬 실행 시 모델 로드 실패.
3. 감사자료는 **사용자 승인 후** B안(암호화 ZIP)으로 패키징. 승인 없이는 어떤 업로드·push도 하지 않는다.
4. `AMBIGUOUS_BOTH`·`UNKNOWN_PATH`는 아직 실데이터에 0건 — 앞으로 확정되는 건에서 자동 기록되므로, 2~3일 뒤 분포를 다시 확인하면 이 두 경로의 실제 발생률을 알 수 있다.

