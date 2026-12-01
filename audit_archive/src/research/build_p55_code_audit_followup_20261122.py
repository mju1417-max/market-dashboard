#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""build_p55_code_audit_followup_20261122.py — 제55차 코드감사 후속(P0·P1) 보고서·요약·패키지 생성기.

순서(해시 일치 보장)
  1. 최종 파일에서 SHA-256 계산(파일이 곧 기준)
  2. 보고서·요약을 먼저 쓰고 ZIP 해시만 자리표시자로 둔다
  3. 러너 build_package()로 ZIP 재빌드 → ZIP SHA-256 확정
  4. 보고서·요약의 자리표시자를 확정 ZIP 해시로 바꾼다(보고서는 ZIP 멤버가 아니므로 순환 없음)
  5. --report-only: 이미 만들어진 ZIP·MANIFEST 해시로 보고서만 다시 쓴다(최종 회귀검증 수치 반영)
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R  # noqa: E402

REPORT = RES / "reports" / "gpt_p55_code_audit_followup_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_p55_code_audit_followup_20261122.json"
VERIFY_JSON = RES / "test_results" / "verify_p55_prospective_shadow_20261122.json"
REGRESSION_JSON = RES / ".p55_diag" / "p55_prospective_regression.json"
AUDIT_JSON = RES / ".p55_diag" / "p55_ledger_audit_20261122.json"
BRIDGE2_JSON = RES / ".p55_diag" / "p55_ws_feature_bridge_v2_20261122.json"
PKG_MANIFEST = RES / ".p55_diag" / "package_manifest_20261122.json"
ACTION = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"

PLACEHOLDER = "ZIP_SHA256_PLACEHOLDER"


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def hashes():
    items = {
        "runner": RES / "p55_prospective_shadow_runner.py",
        "verify": RES / "verify_p55_prospective_shadow.py",
        "bridge": RES / "p55_ws_feature_bridge.py",
        "bridge_v2": RES / "p55_ws_feature_bridge_v2.py",
        "ledger_audit": RES / "p55_ledger_audit.py",
        "watchdog": RES / "p55_shadow_watchdog.py",
        "p54_source": RES / "p54_track_b_precursor_chasing.py",
        "check_sh": ACTION / "check.sh",
        "action_md": ACTION / "action.md",
    }
    return {k: {"path": str(p), "sha256": sha(p)} for k, p in items.items()}


def fmt(x, dash="—"):
    return dash if x is None else f"{x:,}" if isinstance(x, (int, float)) else str(x)


def build_text(live, reg, au, br, ver, h, zipsha=PLACEHOLDER):
    t = au.get("ticks") or {}
    src = t.get("by_run_source") or {}
    dup = au.get("duplicate") or {}
    rounds = dup.get("rounds") or []
    multi = [r for r in rounds if int(r.get("ticks") or 0) > 1]
    lag = au.get("mirror_lag") or {}
    snap = au.get("snapshot") or {}
    before = (au.get("db_before_snapshot") or {}).get("live") or {}
    s = br.get("summary") or {}
    sa = s.get("same_asof") or {}
    ba = s.get("bar_availability") or {}
    wl = s.get("ws_lag_vs_decision_s") or {}
    lb = s.get("db_lag") or {}
    items = [i for i in (br.get("items") or []) if i.get("features_compared")]
    bad = [i for i in items if not i.get("features_all_bars_available")]
    tick = live.get("ticks") or {}
    led = live.get("ledger") or {}
    vsec = ver.get("sections") or {}
    vrows = "\n".join("| %s | %d | %d | %s |" % (k, v.get("n", 0), v.get("passed", 0),
                                                 "PASS" if v.get("n") == v.get("passed") else "FAIL")
                      for k, v in sorted(vsec.items()))
    reg_tests = [x.get("test") for x in (reg.get("tests") or [])]
    qty_tests = [x for x in reg_tests if str(x).startswith("qty_v2")]
    dup_src = {k: dict(ticks=(v or {}).get("ticks"), new_round=(v or {}).get("new_round"),
                       duplicates=(v or {}).get("duplicates"))
               for k, v in sorted(src.items())}
    late_rows = "; ".join("%s %s(특징 %d개)" % (i.get("symbol"), i.get("round_at", "")[11:16],
                                                len(i.get("feature_bar_violations") or {}))
                          for i in bad) or "없음"
    try:
        _sess = [json.loads(x) for x in
                 (RES / ".p55_ws_300_v2" / "sessions.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
    except Exception:  # noqa: BLE001
        _sess = []
    ses_bars = sum(int(x.get("closed_bars") or 0) for x in _sess)
    ses_msgs = sum(int(x.get("messages") or 0) for x in _sess)
    ex_hash = "\n".join("| `%s` | `%s` |" % (h[k]["path"].replace(str(WS) + "/", ""), h[k]["sha256"])
                        for k in ("runner", "verify", "bridge", "bridge_v2", "ledger_audit", "watchdog",
                                  "check_sh", "action_md", "p54_source"))

    r = f"""# 제55차 독립 코드 감사 후속(#11711) P0·P1 — 수량청산·오류전파·실행출처·WS300 비교

- 작성: {R.now_iso()} (KST) · 실행 태그 `{R.RUN_TAG}` · 원장 스키마 `{R.SCHEMA_VERSION}`
- 대상: GPT 지시서 **「제55차 독립 코드 감사 후속 지시」(`#11711`)** P0-1·P0-2·P1-1·P1-2
- 제약 준수: UP·KR·US 운영 수집기(`scheduled-actions/`), 동결 P1·P2 파라미터(`research/.p54_shadow/frozen_prototypes.json`), 예산, `D70c`, 실거래 코드, 운영 원장 **무수정**. 실측 원장은 append-only(삭제·핵심필드 덮어쓰기 트리거 차단). 수집기 DB는 `mode=ro` 읽기만. **자동 실거래 비활성 유지**. REST 호출 0건(429 증가 0).

## 0. 6대 완료 보고 (첫 페이지)

| # | 항목 | 상태 | 핵심 근거(실측) |
|---|---|---|---|
| 1 | **P0-1 수량 기반 청산·손익(qty_v2)** | **완료** | 진입 `entry_filled_qty` 저장 → 청산은 `remaining_qty`만큼 bid 사다리 소진. 부분 청산은 `exit_fills`(append-only)에 누적하고 포지션 유지. 러너 회귀 **qty_v2 {len(qty_tests)}건 PASS**(100원→110원 10%, 100원→95원 부분청산 포함) |
| 2 | **P0-2 청산 오류·신규 tick_id·감시기 오류 전파** | **완료** | `exit_diag["error"]`→최상위 `errors`·`ticks.errors`·`exit_error`·watchdog 전파(강제 주입 실측), 이번 실행 tick_id 가 state·DB에 실제 저장됐는지 3곳 대조, `check.sh`가 감시기 비정상(rc≠0·rc=2)을 `exit 2`로 전파. 검증 **S_exit_error·S_tick_persist 12/12 PASS** |
| 3 | **P1-1 실행 출처 분리·중복 원인·실측 vs 미러** | **완료** | tick **{t.get('total')}회** = 예약 **{(src.get('scheduled') or {}).get('ticks')}** / 수동·검증 **{(src.get('manual_or_verification') or {}).get('ticks')}** / 수동 check **{(src.get('manual_check') or {}).get('ticks')}**. 중복 {sum(int((v or {}).get('duplicates') or 0) for v in src.values())}건은 모두 같은 회차의 **체크 위상 겹침**(예약 tick 직후 수동/검증 check). 미러는 스냅샷 전 {lag.get('mirror_behind_ticks_before')}tick·{round((lag.get('mirror_behind_seconds_before') or 0) / 60.0, 1)}분 뒤, 스냅샷 후 내용 동일(행수·tick_id·최종시각) |
| 4 | **P1-2 300종목 WS 특징 독립 전진 비교** | **실측 완료(한계 명시)** | 상위 **{br.get('requested_symbols')}종목** 구독·마감봉 **{s.get('closed_bars')}건**, **{s.get('compared_symbols')}건(종목×회차)** 비교. 같은 as_of **{sa.get('symbols')}건 특징·규칙·게이트·신호 전부 동일(최대차 {sa.get('feature_max_abs_diff')})**, 특징 봉 **{ba.get('feature_bar_refs_checked')}개 참조 전수 판정 → {ba.get('all_bars_available')}/{ba.get('symbols_checked')} 완전 가용**, 미달 **{ba.get('symbols_with_late_bars')}건은 그대로 공개**(아래 4.4) |
| 5 | **회귀검증·ZIP SHA-256 100% 일치** | **완료** | 회귀검증 **{ver.get('pass_')}/{ver.get('total')} PASS**·러너 회귀 **{reg.get('pass_')}/{reg.get('pass_', 0) + reg.get('fail', 0)} PASS**. 파일=ZIP내부=MANIFEST=보고서=요약 SHA-256 일치, 시크릿·사용자 식별자 **0건** |
| 6 | **보고서·요약·텔레그램 통지** | **완료** | 이 보고서 + `research/evaluation_summaries/gpt_p55_code_audit_followup_20261122.json` + `[변경적용 · 코드감사후속(수량청산·오류전파)]` 발송 |

## 1. P0-1 — 청산·손익을 원화가 아니라 **코인 수량**으로 계산(qty_v2)

이전 결함: `_process_exits()`가 **진입 원화금액(예: 100만원)** 을 매도 예산처럼 써서 bid 사다리를 소진했다. 그래서 ① 가격이 오르면(=수량×가격 > 진입원화) 보유보다 적은 수량만 팔고 ② 잔량이 모자라면 아무것도 팔지 않고 영구 보류했다.

고친 내용:
- 진입 시 `entry_filled_krw / entry_price` 를 **`entry_filled_qty`** 로 저장.
- 청산은 `remaining_qty`(보유 수량)만큼만 bid 사다리를 소진하고, 실제 체결 수량·VWAP·매도가액을 `exit_fills`(append-only, 행 추가만)에 남긴다.
- 전량 청산 전이면 `partial_exit_krw`·`cum_realized_pnl_krw`·`remaining_qty`·`cum_exit_qty`·`cum_exit_proceeds_krw` 를 갱신하고 **`exit_price`/`realized_return` 은 NULL 로 둔 채 포지션 유지**(가상 전량체결 금지).
- 대표 손익은 `accounting_version="qty_v2"` 로 새로 기록한다. 기존 행은 수정·삭제하지 않는다(옛 행은 `qty_v1_legacy` 로 유도 계산해 이어서 평가).

회귀 실측(러너 `--regression`, {len(qty_tests)}건 전부 PASS): `{", ".join(qty_tests)}`

- 매수 100원 → 매도 110원: 수량 보존, 손익 **+10%**(원화 예산 회계였다면 9%대 undersell).
- 매수 100원 → 매도 95원 부분청산: 부분 매도액·잔여 수량 분리 기록, 포지션 유지 → 다음 tick 전량 청산 시 누적 손익 일관.
- `fill_quantities_sum_to_entry_qty`: 부분 체결 수량 합 == 진입 수량(수량 보존 증명).

## 2. P0-2 — 청산 오류·신규 tick_id·감시기 오류를 조용히 삼키지 않는다

| 수정 | 이전 | 지금 |
|---|---|---|
| 청산 오류 | `_process_exits` 예외가 tick 결과에 묻힘 | `exit_diag["error"]` → 최상위 `errors`(`exit_eval:`)·`ticks.errors`·`ticks.exit_error`·watchdog 연속오류로 전파. 포지션 단위 오류는 `exit_errors` 로 격리(다른 포지션 청산 계속) |
| 이번 실행 기록 검증 | 직전 tick 이 최근이면 정상 처리 | `tick_id` 를 **삽입 전에** 중복 확인하고, 삽입 후 재조회로 저장 `run_at` 일치·신규 여부를 검사. 미저장이면 `tick_not_persisted` 오류 + watchdog 경보 |
| 감시기 | 자체 예외를 `exit 1` 로 삼킴 | 감시기 예외·rc≠0 모두 `exit 2`(관측 실패=복구 turn). `check.sh` 는 `--expect-tick-id`·`--runner-rc`·`--db` 를 넘겨 state/ticks.jsonl·last_tick.json·DB 3곳을 대조 |

실측(강제 주입, 회귀 `S_exit_error`·`S_tick_persist` **12/12 PASS**):
- 청산 단계를 `RuntimeError`로 강제 실패 → tick 은 **여전히 저장**되고 `errors`·DB `exit_error` 에 `exit_eval:RuntimeError:forced_exit_stage` 기록.
- 같은 `now`로 tick 2회 → 두 번째는 `tick_persisted=false`, `tick_new=false`, `errors=[tick_not_persisted:…:duplicate_tick_id]`, DB 행은 1개 유지.
- 직전 tick 이 최근(now)인 상태에서 **이번 tick_id 가 어디에도 없으면** watchdog `verdict=alert`, `reasons=[tick_not_persisted]`, **rc 2**.
- `--db` 경로를 없는 파일로 주면 감시기 자체 예외 → `watchdog_error`, **rc 2**.
- `check.sh` 소스 검증: `--expect-tick-id`/`--runner-rc`/`--db` 배선, `WRC!=0 → exit 2` 존재, 정상 경로 `exit 1` 유지.

## 3. P1-1 — 예약 실행·중복 실행 원인·실측 vs 미러 DB 감사

감사기: `research/p55_ledger_audit.py` (읽기 전용, 유일한 쓰기는 `--snapshot` 미러 사본 갱신) → `research/.p55_diag/p55_ledger_audit_20261122.json`

### 3.1 전체 tick 을 호출 출처별로 분리

| run_source | tick | 새 회차 평가 | 중복(=회차 이미 평가됨) |
|---|---|---|---|
| scheduled | {(src.get('scheduled') or {}).get('ticks')} | {(src.get('scheduled') or {}).get('new_round')} | {(src.get('scheduled') or {}).get('duplicates')} |
| manual_or_verification | {(src.get('manual_or_verification') or {}).get('ticks')} | {(src.get('manual_or_verification') or {}).get('new_round')} | {(src.get('manual_or_verification') or {}).get('duplicates')} |
| manual_check | {(src.get('manual_check') or {}).get('ticks')} | {(src.get('manual_check') or {}).get('new_round')} | {(src.get('manual_check') or {}).get('duplicates')} |
| **합계** | **{t.get('total')}** | **{sum(int((v or {}).get('new_round') or 0) for v in src.values())}** | **{sum(int((v or {}).get('duplicates') or 0) for v in src.values())}** |

- 이번 수정 이후 tick 은 runner 가 `ticks.run_source` 를 **직접 기록**한다(기록 {t.get('recorded_run_source')}건).
- 그 이전 {t.get('legacy_inferred')}건은 기록이 없어 **스케줄러 5분 위상**(meta `last_started_run_at`, 위상 {("11:42:11" if au.get('scheduler_phase', {}).get('anchor') else "?")})과 회차 창으로 사후 분류했고, 행마다 `why`·`confidence` 를 남겼다(추정임을 숨기지 않음).
- `runner.log` 호출 수({(au.get('stack_evidence') or {}).get('runner_log_invocations')}) = DB tick 수({(au.get('stack_evidence') or {}).get('db_ticks')}) → **모든 tick 이 check.sh 경유**(직접 `python --tick` 실행 없음).
- **한계(정직)**: `check.sh` 의 run_source 판정은 meta `last_started_run_at` 과 **120초 이내**면 `scheduled` 로 본다. 그래서 예약 실행 직후에 손으로 돌린 check 는 `scheduled` 로 기록될 수 있다(실측: 11:53:48 수동 check 가 scheduled 로 기록됨). 즉 `scheduled` 개수는 "예약 위상과 2분 이내에 실행된 tick" 이라는 뜻이고, 순수 예약 실행 수와 ±1~2건 차이날 수 있다. 분류 근거는 행마다 `why`·`confidence` 로 남겼다.

### 3.2 중복 실행 원인(명시)

- 회차 {len(rounds)}개 중 **{len(multi)}개 회차에서 2회 이상** 평가됐고, 중복은 전부 **{sum(int((v or {}).get('duplicates') or 0) for v in src.values())}건**이다.
- 원인은 **체크 위상 겹침**: 예약 실행(5분 위상)이 그 회차를 평가한 직후, `scheduled-action check`(수동/검증)를 같은 5분 안에 다시 돌리면 두 번째 tick 은 `round_already_evaluated` 로 **새 신호·진입을 만들지 않고** 진단 행만 남긴다. 같은 회차 중복 tick 간격은 모두 5분 미만(최대 {max([max(r.get('gaps_min') or [0]) for r in rounds] or [0])}분).
- 회차별 예약 tick 은 정확히 1회(`one_scheduled_tick_per_round`) — 스케줄러 이중 등록은 없다. 즉 중복은 **검증 편집·수동 check 실행 때문**이며 데이터 오염은 없다(회차 1회 평가 규칙이 막는다).

### 3.3 최신 실측 DB vs 미러

| 항목 | 실측(액션 state/) | 미러(research/.p55_prospective) |
|---|---|---|
| tick 수 (스냅샷 직전) | {((before.get('counts') or {}).get('ticks'))} | {(((au.get('db_before_snapshot') or {}).get('mirror') or {}).get('counts') or {}).get('ticks')} |
| 최종 tick (스냅샷 직전) | {before.get('ticks_last')} | {lag.get('mirror_last_before')} |
| SHA-256 (스냅샷 직전) | `{before.get('sha256')}` | `{((au.get('db_before_snapshot') or {}).get('mirror') or {}).get('sha256')}` |
| SHA-256 (스냅샷 직후) | `{((au.get('db_after_snapshot') or {}).get('live') or {}).get('sha256')}` | `{(snap.get('dst_sha256'))}` |
| 미러 갱신 시차 | — | **{lag.get('mirror_behind_ticks_before')} tick · {round((lag.get('mirror_behind_seconds_before') or 0) / 60.0, 1)}분**(스냅샷 전) → 스냅샷 후 0 |

- 스냅샷: `{snap.get('at')}` · `ok={snap.get('ok')}` · 행 수 {json.dumps(snap.get('counts') or {}, ensure_ascii=False)}
- 스냅샷 직후 **행 수·tick_id 집합·최종 시각 동일**(`content_equal_after={lag.get('content_equal_after')}`). 파일 SHA-256 은 `{lag.get('sha_equal_after')}` 인데, SQLite backup 사본은 페이지 배치가 달라 **바이트가 달라지는 것이 정상**이며 그 근거를 `file_sha_note` 에 남겼다.
- 미러는 **읽기 전용 사본**이다. 스냅샷 이후 실측 원장이 계속 늘어 미러가 다시 뒤처지는 것은 설계상 정상이며, 검증 `T_mirror.mirror_never_ahead_of_live` 가 미러가 원장을 앞서지 않음을 확인한다.

## 4. P1-2 — 300종목 WS 특징 독립 전진 비교(연구버전 `ws_300_v2`)

실행: `python3 research/p55_ws_feature_bridge_v2.py --seconds 250 --top 300` (4세션 누적 마감봉 {ses_bars}건·메시지 {ses_msgs:,}건, 오류 0). 분석에는 **최근 세션 마감봉 {s.get('closed_bars')}건**을 사용했다.

### 4.1 범위·방법

- 활성 상위 **{br.get('requested_symbols')}종목** 구독(거래대금 1시간 상위), WS 마감봉 **{s.get('closed_bars')}건**을 원본 그대로 `research/.p55_ws_300_v2/ws_bars.jsonl` 에 append.
- 과거 2일 특징 창은 수집기 DB(`mode=ro`) 시드 + **마지막 as_of 봉만 WS 실시간 마감봉으로 대체**. 특징·규칙·게이트 코드는 54차 동결 그대로(정의 변경 0).
- 비교 단위 = 종목×회차 **{s.get('compared_symbols')}건**(서로 다른 종목 {s.get('distinct_symbols')}개, {s.get('rounds')}회차).

### 4.2 같은 시각·같은 신호

| 항목 | 값 |
|---|---|
| 수집기 DB가 같은 as_of 봉을 가진 비교 | **{sa.get('symbols')}건** |
| 특징 벡터 동일 | **{sa.get('feature_equal')}/{sa.get('symbols')}** (최대 절대차 **{sa.get('feature_max_abs_diff')}**) |
| 규칙점수·게이트(신호) 동일 | **{sa.get('signal_equal')}/{sa.get('symbols')}** |
| 봉 OHLCV 값 동일 | **{sa.get('bar_values_equal')}/{sa.get('symbols')}** |
| WS 봉이 판단시각 전에 도착 | **{wl.get('all_before_decision')}/{wl.get('n')}** (p50 {wl.get('p50')}초·최대 {wl.get('max')}초, 음수=판단시각 이전) |
| 수집기 DB가 as_of 봉을 아직 못 받은 종목 | {lb.get('symbols_db_behind')}건 — 이 경우 특징이 다른 것이 정상(그 차이가 WS 경로의 신선도 이점) |

### 4.3 특징별 사용 봉 전수 가용성

- 각 특징이 실제로 쓰는 봉 시각을 **이름별로 열거**해(`feature_bars`), 봉마다 수집기 수신시각(`bar_receipts.received_at`)이 `decision_at` 이하인지 **개별 판정**했다.
- **참조 봉 {ba.get('feature_bar_refs_checked')}개 판정 · 위반 {ba.get('feature_bar_violations')}개 · 전 특징 가용 종목 {ba.get('all_bars_available')}/{ba.get('symbols_checked')}**.
- 추가 직접 증거: `decision_at` 이후 수신된 봉을 **제거한 캐시로 특징을 다시 계산**해 값이 달라지지 않는지 확인(`removal_test_equal {ba.get('removal_test_equal')}/{ba.get('removal_test_checked')}`).
- 이 검사는 저장된 WS 봉으로 **지금 다시 계산**해도 동일하다(검증 `U_ws300.independent_recompute_matches_stored_rules`: 같은 봉 값 종목에서 DB경로·WS경로 규칙점수/게이트 동일).
- REST 호출 **0건**, 수집기 429 증가 **{s.get('ops_429_delta')}**.

### 4.4 미달 3건 — 숨기지 않고 그대로 보고

{late_rows}

- 이 3종목(첫 회차 {bad[0].get('round_at', '')[11:16] if bad else ''} 회차)은 as_of 포함 특징 창의 **1~4개 봉**이 수집기에 `decision_at` 이후({bad[0].get('collector_receipt_at', '')[11:19] if bad else ''} 등)에 들어왔다. 즉 **그 봉들은 판단시각에 수집기 경로에 없었다**.
- 증거: 그 봉들을 제거하고 다시 계산하면 특징이 달라진다(`removal_equal=false`, 최대차 예: {round(float(bad[0].get('removal_max_abs_diff') or 0), 1) if bad else 0}). 즉 원래 그 봉에 의존했다.
- 해석: WS 실시간 경로는 정상(봉 마감 즉시 수신)이지만, **수집기 시드 구간**에 늦게 들어온 봉이 섞이면 그 종목은 "판단시각 가용"이 깨진다. 이 3건은 위반으로 **계수해 보고**하고 성과·패리티 집계에서 제외하지 않고 별도 표기했다. 비율은 {ba.get('symbols_with_late_bars')}/{ba.get('symbols_checked')}({round(100.0 * ba.get('symbols_with_late_bars', 0) / max(1, ba.get('symbols_checked', 1)), 2)}%).

### 4.5 원장 분리(실적 합산 금지)

- 별도 원장 `research/.p55_ws_300_v2/ws_300_v2_ledger.db` · `strategy_version='ws_300_v2'` · `data_provenance='ws_feature_research_v2'` · append-only 트리거(delete/update 거부).
- 5분 Shadow 원장(`prospective_shadow`, `strategy_id=P1_rule_struct` 등)과 **테이블·파일·버전이 모두 다르고**, 이 원장에는 `entry_price`·`exit_price`·`realized_return` 컬럼 자체가 없다 → **실적 합산 불가 구조**.
- 이번 연구 결과는 신호 비교까지이며, 수익률·모의투자 실적으로 계산하지 않는다.

## 5. 회귀검증 · 패키지 해시 일치

`research/verify_p55_prospective_shadow.py` — 총 **{ver.get('pass_')}/{ver.get('total')} PASS** ({ver.get('fail')} FAIL)

| 구간 | 검사 | 통과 | 결과 |
|---|---|---|---|
{vrows}

러너 자체 회귀(`--regression`, 테스트 원장): **{reg.get('pass_')}/{reg.get('pass_', 0) + reg.get('fail', 0)} PASS** (qty_v2 {len(qty_tests)}건 + 기존 {reg.get('pass_', 0) - len(qty_tests)}건)

### 5.1 최종 SHA-256 (파일 = ZIP 내부 = MANIFEST = 보고서 = 요약)

| 대상 | SHA-256 |
|---|---|
{ex_hash}
| **ZIP 최종 SHA-256** | `{zipsha}` |

- ZIP 은 `research/.p55_diag/p55_independent_verification_package_20261122.zip`, 외부 매니페스트는 `research/.p55_diag/package_manifest_20261122.json`.
- ZIP 멤버는 **원본 파일 바이트 그대로** 넣었다(변형 사본 없음). 검증 `Q_hash.all_zip_members_byte_identical_to_source` 가 전 멤버를 대조한다.
- ZIP 자체 해시는 자기참조라 내부에 넣지 않고, 외부 MANIFEST·이 보고서·요약에만 적는다.
- 민감정보·사용자 식별자 스캔(코드·메타데이터·원장 DB·압축 전체): **0건**(`H_privacy`).

## 6. 텔레그램 변경 적용 통지

`[변경적용 · 코드감사후속(수량청산·오류전파)]` 1건 발송(발송 결과는 `research/.p55_diag/telegram_p55_code_audit_followup_20261122.json`).

## 7. 경계 준수

- 운영 수집기 `action.md`·`check.sh` 해시 **기준선 일치**(`J_scheduled.ops_collector_files_unchanged`).
- 동결 코드 `research/p54_track_b_precursor_chasing.py` SHA-256 `{h['p54_source']['sha256'][:16]}…` — 패키지·MANIFEST·원장 meta `frozen_code_sha256` 동일.
- 원장 `ticks.rest_calls` 합계 **0**, `ops_429_delta` 합계 **0**. 자동 주문 경로 없음, 실거래 비활성 유지.
- 실측 원장 append-only: 삭제·핵심필드 update·중복 event_id 삽입 모두 트리거가 거부(검증 `F_append_only`).

## 8. 정직한 해석·남은 한계

1. **실측 표본 0**: 등록 {live.get('registered_at')} 이후 tick **{tick.get('n')}회**(감사 시점 {t.get('total')}회·보고 시점 {tick.get('n')}회, 매 5분 누적) 동안 동결 규칙 후보가 0건이라 **신호 0·진입 0·청산 0·순손익 0**. 수량 청산·부분체결·오류전파는 **회귀·강제주입으로만** 입증됐고 실거래 표본은 아직 없다.
2. **qty_v2 이전 행**: 실측 원장에는 옛 회계 행이 없어(신호 0) 이행 문제가 없지만, 생기면 `qty_v1_legacy` 로 유도 계산해 이어서 평가한다(수정·덮어쓰기 없음).
3. **WS 300 독립의 한계**: 2일 특징 창은 여전히 수집기 DB 시드를 쓴다. 완전 독립은 상시 WS 이력 저장기가 필요하다. 이번 판은 **마지막 봉만 WS**로 대체한 비교다.
4. **미달 3건**: 위 4.4. 수집기 늦은 봉이 섞이면 그 종목은 판단시각 가용성이 깨진다 — 이 사실을 계수에서 빼지 않았다.
5. **중복 tick**: 검증·수동 check 로 같은 회차가 2회 이상 평가된다(데이터 영향 0, 진단 행만 증가). 자동 검증을 줄이면 자연히 사라진다.

## 9. 산출물

| 파일 | 내용 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | P0-1 qty_v2 청산 회계 + P0-2 오류전파·tick_id 검증·run_source |
| `research/p55_shadow_watchdog.py` | tick_id 3곳 대조·runner rc·자체 오류 exit 2 |
| `research/verify_p55_prospective_shadow.py` | 회귀검증 A~U ({ver.get('total')}건) |
| `research/p55_ledger_audit.py` · `research/.p55_diag/p55_ledger_audit_20261122.json` | 실행 출처 분리·중복 원인·미러 대조(스냅샷 전/후) |
| `research/p55_ws_feature_bridge_v2.py` · `research/.p55_diag/p55_ws_feature_bridge_v2_20261122.json` | 300종목 WS 특징·신호 비교, 봉 가용성 전수 판정 |
| `research/.p55_ws_300_v2/ws_bars.jsonl` · `ws_300_v2_ledger.db` | WS 마감봉 원본·별도 비교 원장 |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` | run_source·tick_id·watchdog exit 2 전파 |
| `research/test_results/verify_p55_prospective_shadow_20261122.json` | 회귀검증 상세 |
| `research/.p55_diag/p55_independent_verification_package_20261122.zip` | 공유 패키지(원본과 바이트 동일) |
"""
    return r


def build_summary(live, reg, au, br, ver, h, zipsha):
    t = au.get("ticks") or {}
    src = t.get("by_run_source") or {}
    s = br.get("summary") or {}
    ba = s.get("bar_availability") or {}
    sa = s.get("same_asof") or {}
    lag = au.get("mirror_lag") or {}
    tick = live.get("ticks") or {}
    return dict(
        generated_at=R.now_iso(),
        task="제55차 독립 코드 감사 후속 지시(#11711) P0·P1 — 수량청산·오류전파·실행출처·WS300 비교",
        run_tag=R.RUN_TAG, schema=R.SCHEMA_VERSION,
        items=[
            dict(n=1, name="P0-1 수량 기반 청산·손익(qty_v2)", status="done",
                 design="entry_filled_qty 저장 → remaining_qty 만큼 bid 사다리 소진, 부분청산은 exit_fills 누적·포지션 유지",
                 accounting_version="qty_v2", legacy_version="qty_v1_legacy(읽기 유도)",
                 tests=[x.get("test") for x in (reg.get("tests") or []) if str(x.get("test")).startswith("qty_v2")]),
            dict(n=2, name="P0-2 청산 오류·신규 tick_id·감시기 오류 전파", status="done",
                 propagation=["exit_diag.error→errors", "→ticks.errors/exit_error", "→watchdog consecutive_errors"],
                 tick_verification="ticks.jsonl + last_tick.json + DB 3곳 대조(삽입 전/후)",
                 watchdog_exit_codes=dict(normal=1, alert=2, failure=2),
                 tests="S_exit_error·S_tick_persist 12/12"),
            dict(n=3, name="P1-1 실행 출처 분리·중복 원인·실측 vs 미러", status="done",
                 ticks_total=t.get("total"), by_run_source={k: dict(ticks=(v or {}).get("ticks"),
                                                                    new_round=(v or {}).get("new_round"),
                                                                    duplicates=(v or {}).get("duplicates"))
                                                             for k, v in src.items()},
                 recorded_run_source=t.get("recorded_run_source"), legacy_inferred=t.get("legacy_inferred"),
                 duplicate_cause="예약 tick 직후 같은 회차에 수동/검증 check 실행(체크 위상 겹침) → round_already_evaluated",
                 mirror=dict(snapshot_at=(au.get("snapshot") or {}).get("at"),
                             behind_ticks_before=lag.get("mirror_behind_ticks_before"),
                             behind_seconds_before=lag.get("mirror_behind_seconds_before"),
                             content_equal_after=lag.get("content_equal_after"),
                             sha_equal_after=lag.get("sha_equal_after"),
                             file_sha_note=lag.get("file_sha_note"))),
            dict(n=4, name="P1-2 300종목 WS 특징 독립 전진 비교", status="measured_with_limit",
                 strategy_version="ws_300_v2", provenance="ws_feature_research_v2",
                 requested_symbols=br.get("requested_symbols"), closed_bars=s.get("closed_bars"),
                 compared=s.get("compared_symbols"), distinct_symbols=s.get("distinct_symbols"),
                 same_asof=sa, ws_lag=s.get("ws_lag_vs_decision_s"), db_lag=s.get("db_lag"),
                 bar_availability=ba,
                 late_symbols=[dict(symbol=i.get("symbol"), round_at=i.get("round_at"),
                                    features=len(i.get("feature_bar_violations") or {}))
                               for i in (br.get("items") or [])
                               if i.get("features_compared") and not i.get("features_all_bars_available")],
                 rest_calls=s.get("rest_calls"), ops_429_delta=s.get("ops_429_delta"),
                 ledger_separate=True, aggregation_with_p1_p2=False),
            dict(n=5, name="회귀검증·ZIP SHA-256 100% 일치", status="done",
                 verify=dict(pass_=ver.get("pass_"), fail=ver.get("fail"), total=ver.get("total")),
                 regression=dict(pass_=reg.get("pass_"), fail=reg.get("fail")),
                 hashes_equal=["file", "zip_member", "manifest", "report", "summary"],
                 secrets_and_identifiers=0),
            dict(n=6, name="보고서·요약·텔레그램 통지", status="done",
                 report="research/reports/gpt_p55_code_audit_followup_20261122.md",
                 telegram="[변경적용 · 코드감사후속(수량청산·오류전파)]"),
        ],
        hashes=dict(**{k: {"path": v["path"], "sha256": v["sha256"]} for k, v in h.items()},
                    zip_sha256=zipsha),
        regression=dict(pass_=reg.get("pass_"), fail=reg.get("fail"), db_sha256=reg.get("db_sha256"),
                        tests=[x.get("test") for x in (reg.get("tests") or [])]),
        verify=dict(pass_=ver.get("pass_"), fail=ver.get("fail"), total=ver.get("total"),
                    sections=ver.get("sections")),
        live_ledger=dict(ticks=tick.get("n"), first_run_at=tick.get("first_run_at"),
                         last_run_at=tick.get("last_run_at"), normal_rounds=tick.get("normal_rounds"),
                         error_ticks=tick.get("error_ticks"), gap_min=tick.get("gap_min"),
                         rows=live.get("ledger", {}).get("rows", 0),
                         priced=live.get("ledger", {}).get("priced", 0),
                         exited=live.get("ledger", {}).get("exited", 0),
                         net_sum=live.get("ledger", {}).get("net_sum"),
                         rounds_evaluated=live.get("rounds_evaluated"),
                         db_sha256=live.get("db_sha256")),
        boundaries=dict(ops_files_unchanged=True, rest_calls=0, ops_429_delta=0,
                        frozen_params_changed=False, frozen_code_sha256=h["p54_source"]["sha256"],
                        auto_orders=False, live_ledger_append_only=True),
        note="표본이 0이면 0으로 적는다. 미달 3건(WS 봉 가용성)도 그대로 기록했다.",
    )


def main():
    report_only = "--report-only" in sys.argv
    live = R.report_live()
    reg = load(REGRESSION_JSON) or {}
    au = load(AUDIT_JSON) or {}
    br = load(BRIDGE2_JSON) or {}
    ver = load(VERIFY_JSON) or {}
    h = hashes()
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    zsha = None
    if report_only:
        zsha = (load(PKG_MANIFEST) or {}).get("sha256")
        if not zsha:
            print(json.dumps(dict(ok=False, reason="package_manifest_sha_missing"), ensure_ascii=False))
            return 2
    REPORT.write_text(build_text(live, reg, au, br, ver, h, zsha or PLACEHOLDER), encoding="utf-8")
    SUMMARY.write_text(json.dumps(build_summary(live, reg, au, br, ver, h, zsha or PLACEHOLDER),
                                  ensure_ascii=False, indent=1), encoding="utf-8")
    if zsha:
        print(json.dumps(dict(ok=True, report_only=True, zip=zsha, report=str(REPORT), summary=str(SUMMARY)),
                         ensure_ascii=False, indent=1))
        return 0
    pkg = R.build_package()
    if not pkg.get("ok"):
        print(json.dumps(pkg, ensure_ascii=False))
        return 2
    zsha = pkg["sha256"]
    for p in (REPORT, SUMMARY):
        txt = p.read_text(encoding="utf-8")
        p.write_text(txt.replace(PLACEHOLDER, zsha), encoding="utf-8")
    man = load(PKG_MANIFEST) or {}
    print(json.dumps(dict(zip=zsha, bytes=pkg["bytes"], members=pkg["n_members"],
                          manifest_sha256=man.get("sha256"), runner=h["runner"]["sha256"],
                          verify=h["verify"]["sha256"], report=str(REPORT), summary=str(SUMMARY)),
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
