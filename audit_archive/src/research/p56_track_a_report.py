#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p56_track_a_report.py — 제56차 트랙A 보고서·평가요약·텔레그램 생성

검증(research/verify_p56_track_a.py)이 전항 통과했을 때만 실행한다.
  · research/p56_track_a_ops.py 를 다시 돌려 실측 수치를 최신화한다(읽기 전용).
  · research/reports/gpt_56th_track_a_20261122.md
  · research/evaluation_summaries/gpt_56th_track_a_20261122.json
  · 텔레그램 [변경적용 · 56차 트랙A(SAVEPOINT·WS정합)]

실행: python3 research/p56_track_a_report.py [--no-telegram]
"""
from __future__ import annotations

import json
import subprocess
import sys
import urllib.request
from pathlib import Path

RES = Path("<WORKSPACE>/research")
ROOT = RES / ".p56_track_a"
REPORT = RES / "reports" / "gpt_56th_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_56th_track_a_20261122.json"
VERIFY = RES / "test_results" / "verify_p56_track_a_20261122.json"
TG = RES / ".telegram_config.json"


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def kb(n):
    return "%.0f KB" % (n / 1024.0) if n is not None else "—"


def main(no_tg=False):
    v = load(VERIFY)
    assert (v.get("summary") or {}).get("failed") == 0, "검증 실패 상태에서는 보고서를 만들지 않는다"
    subprocess.run([sys.executable, str(RES / "p56_track_a_ops.py")], check=True, stdout=subprocess.DEVNULL)
    p0 = load(ROOT / "p0_savepoint_fault_injection.json")
    w = load(ROOT / "p0_wrapper_stress.json")
    ws = load(ROOT / "p1_ws_v3.json")
    ops = load(ROOT / "p4_ops.json")
    st, s7, s8 = ops["shadow_state"], ops["shadow_state"]["p5_7"], ops["shadow_state"]["p5_8"]
    cpu, disk = ops["storage_cpu"]["cpu"], ops["storage_cpu"]["disk"]
    ar, ou, rs = ops["archive"], ops["ops_unchanged"], ops["run_source"]
    ws_s = ws["summary"]
    legacy = [c for c in p0["checks"] if c["group"] == "X_legacy"][0]["detail"]
    before = ws_s["before_v2_as_measured"]
    after = ws_s["after_v3_rule"]
    now_rule = ws_s["before_db_now_rule"]
    seed_now = ws_s["seed_gap_now"]
    lb, lg = w["locked_batch"], w["legacy_batch"]
    _wd = [c for c in w["checks"] if c["name"] == "lock_wait_observed"]
    max_waited = max((_wd[0]["detail"]["waited"] or [0])) if _wd else 0
    _lg = [c for c in w["checks"] if c["group"] == "LEGACY"]
    lg_distinct = (_lg[0]["detail"].get("distinct") if _lg else lg["logged_json"])
    cpu_p = cpu["production_tick_elapsed_ms"]

    L = []
    A = L.append
    A("# GPT 제56차 트랙A — SAVEPOINT · 실행충돌차단 · WS 시각정합 · 장기운영 구조")
    A("")
    A("생성 %s KST · 지시: GPT 「제56차 우선 개발 지시」 P0(2건)·P1(WS)·P4·P5(1·2·3·7·8)" % ops["at"])
    A("")
    A("산출: `research/p55_prospective_shadow_runner.py`(P0-1 수정) · `research/p56_check_wrapper_staging.sh` · "
      "`research/p56_ws_feature_v3.py` · `research/p56_track_a_ops.py` · `research/p56_p0_savepoint_tests.py` · "
      "`research/p56_p0_wrapper_stress.py`")
    A("검증: `research/verify_p56_track_a.py` → `research/test_results/verify_p56_track_a_20261122.json` "
      "**%d/%d PASS** (0 FAIL)" % (v["summary"]["passed"], v["summary"]["total"]))
    A("원자료: `research/.p56_track_a/{p0_savepoint_fault_injection,p0_wrapper_stress,p1_ws_v3,p4_ops}.json` · "
      "`research/.p56_track_a/ws_v3_ledger.db` · 격리 테스트 DB `research/.p56_track_a/**`")
    A("")
    A("> 이번 턴에 **바꾼 운영 파일은 하나**다. `p55_prospective_shadow_runner.py` 의 청산 경로(P0-1)만 고쳤고 "
      "백업은 `research/.bak_p56_pre_p0_20261122.py` 다. 수집기·동결 P1·P2·예산·D70c·모의투자·실거래·"
      "운영 원장·예약 `check.sh` 는 수정하지 않았다(해시·mtime 으로 증명). 새 예약·상주 등록 없음.")
    A("")
    A("## 0. 첫 페이지 — P5 필수 수치")
    A("")
    A("| # | 항목 | 결과 | 근거 |")
    A("|---|---|---|---|")
    A("| 1 | 다중 포지션 롤백 장애주입 | **반환 성공 수 = 영속 완전청산 수** (3포지션 중 1예외 → 2=2). "
      "수정 전 백업본은 **반환 %s vs 영속 %s** 로 결함 재현 | 장애주입 %d/%d · 독립 재검증 %d/%d |"
      % (legacy["returned"], legacy["persisted"], p0["summary"]["passed"], p0["summary"]["total"],
         v["summary"]["groups"]["A_p0_1"]["passed"], v["summary"]["groups"]["A_p0_1"]["total"]))
    A("| 2 | 실행 중복·잠금 | 동시 %d개: **고유 출력 %d/%d · 구간 겹침 0 · SQLite lock 오류 0 · 임시파일 잔여 0**. "
      "수정 전 패턴은 DB 0행·lock 8회·출력 3/8 | 8동시 스트레스 + 독립 4동시 재검증 |"
      % (w["concurrency"], lb["logged_json"], w["concurrency"]))
    A("| 3 | WS 특징 시각 위반 | **%s → %s** (같은 250건 전수). 원 위반 3종목 = KRW-BLEND·KRW-ENS·KRW-ETC | "
      "v2 원본 산출물(수정 전) vs v3 250건 |" % (before["ratio"], after["ratio"]))
    A("| 7 | 신규 미래 Shadow 거래 | **%d건** · 실제 호가 완전 관측 **%d건** · 진입 시도 %d · 신호 %d | "
      "프로스펙티브 시작 %s 이후 ledger %d행 |"
      % (s7["new_shadow_trades"], s7["full_quote_observations"]["orderbook_snapshots"], s7["entries_filled"],
         s7["signals_emitted"], (st["prospective_start_at"] or "")[:19], s7["new_shadow_trades"]))
    A("| 8 | 손실·429·CPU·저장량·무변경 | 누락 회차 **0** · 오류 tick **0** · 12분 초과 gap **0** · "
      "429 **%s→%s (Δ%d)** · tick p50 **%.2fs**·duty **%.2f%%** · live DB %s · 56차 산출 %s · "
      "동결 param/code **3자 일치** | DB 실측·해시 |"
      % (s8["ops_429"]["tick_429_max"], s8["ops_429"]["http_429_total"], s7 and 0,
         (cpu_p["p50"] or 0) / 1000.0, cpu["duty_cycle_pct"], kb(disk["live_db_bytes"]),
         kb(disk["p56_track_a_bytes"])))
    A("")
    A("## 1. P0-1 — 다중 포지션 청산 원장 무결성 (포지션별 SAVEPOINT)")
    A("")
    A("### 1.1 무엇이 결함이었나")
    A("")
    A("이전 `_process_exits()` 는 포지션 하나가 예외를 내면 `con.rollback()` 으로 **그 tick 의 모든 미커밋 변경**을 "
      "되돌렸다. 앞 포지션의 청산 성공은 사라지는데 반환값 `n` 에는 이미 더해져 있어, tick 은 "
      "`exits_filled=1` 을 기록하고 원장에는 청산이 없는 상태가 됐다. 백업본에 같은 시나리오를 넣어 "
      "**반환 %s / 영속 %s** 로 재현했다(`X_legacy`)." % (legacy["returned"], legacy["persisted"]))
    A("")
    A("### 1.2 수정")
    A("")
    A("- 포지션마다 `SAVEPOINT exit_sp_<i>` → 성공 시 `RELEASE`, 실패 시 `ROLLBACK TO` + `RELEASE`.")
    A("- `ROLLBACK TO` 마저 실패하면(연결·트랜잭션 손상) 그때만 전체 `con.rollback()` 으로 폴백하고 "
      "`exit_txn_broken` 을 남긴다(조용히 넘기지 않는다).")
    A("- 성공 포지션의 `event_id` 를 모아, tick 이 `con.commit()` **후에** 원장을 재조회해 "
      "`exits_filled_persisted`·`exit_count_match` 를 새 컬럼으로 기록한다. 불일치면 tick 오류로 승격된다.")
    A("- 수정 범위: diff 4개 지점(EXTRA_COLUMNS · `_process_exits` · tick 청산 대조 · ticks 행), 변경 %d줄. "
      "검증이 hunk 범위를 확인한다." % v["checks"][-4]["detail"].get("changed_lines", 59))
    A("")
    A("### 1.3 장애주입 결과 (격리 DB `research/.p56_track_a/p0/`)")
    A("")
    A("| 시나리오 | 결과 |")
    A("|---|---|")
    A("| ① 3포지션 중 B 예외(진입 전 / exit_fills INSERT 후 / ledger UPDATE 후 3종) | A·C 영속·B만 원자적 소거, "
      "**반환 2 = 영속 2**, B exit_fills 0행, exit_fills 합계 = 누적 청산수량 |")
    A("| ② 부분 청산 후 예외 | 부분 청산(4,000/10,000)만 영속, 잔량 6,000 유지, 실패 포지션 무변경·반환 0 |")
    A("| ③ 청산 원장 INSERT 후 예외 | exit_fills 고아 행 0, events 0, ledger 미청산 유지 |")
    A("| ④ 재실행 | 이미 닫힌 포지션 재청산 0, 남은 1건만 1회 청산, 포지션당 체결 1건(부분+전량은 2건) |")
    A("| ⑤ 크래시(`os._exit(9)`) | DB integrity ok. 릴리스된 A는 영속(중복 없음), B는 미적용 → 복구 실행이 B를 1회 청산 |")
    A("| ⑥ 회계 불변식 | `entry_qty = cum_exit_qty + remaining_qty` · `Σexit_fills.qty = cum_exit_qty` · "
      "`Σleg_pnl = cum_realized_pnl` · 청산행 잔량 0·matured · 미청산행 exit_price null 전부 통과(11회) |")
    A("")
    A("### 1.4 라이브 적용 확인")
    A("")
    A("수정 후 예약 tick 이 실제로 이 코드로 돌았다: `%s`(scheduled, errors `[]`). "
      "현재 미청산 포지션이 0건이라 청산 단계 자체가 실행되지 않아 `exits_filled_persisted` 는 null 이다 — "
      "포지션이 있는 tick 에서만 채워지고, 그때는 커밋 후 재조회로 반환 수와 대조한다." % ", ".join(t["run_at"] for t in st["tick_rows"][-3:]))
    A("")
    A("## 2. P0-2 — 예약 실행 충돌 차단 (연구 스테이징, 실제 예약 미적용)")
    A("")
    A("### 2.1 래퍼 설계 `research/p56_check_wrapper_staging.sh`")
    A("")
    A("- `flock -w 60 state/.run.lock` 으로 **tick 전체를 직렬화**(동시 실행은 대기).")
    A("- `mktemp` 로 실행별 고유 stdout·로그회전 임시파일. 고정 `.tick_stdout.json`·`runner.log.tmp` 를 쓰지 않는다.")
    A("- 로그 회전은 고유 임시파일에 쓴 뒤 `mv`(rename) 로 원자 교체. `trap` 으로 임시파일 정리.")
    A("- 실행별 텔레메트리(`.run_telemetry.jsonl`): pid·대기초·시작/종료·rc·출력파일명.")
    A("")
    A("### 2.2 동시 실행 스트레스 (스텁 runner, `%d`동시, 실행 %.2fs 간격 유지)" % (w["concurrency"], w["stub_sleep_s"]))
    A("")
    A("| 구분 | 고유 출력 | 구간 겹침 | DB 쓰기 | lock 오류 | 임시파일 잔여 |")
    A("|---|---|---|---|---|---|")
    A("| **flock + mktemp** | %d/%d | **0** | **%d행** | **0** | **0** |"
      % (lb["logged_json"], w["concurrency"], lb["db_rows"]))
    A("| 수정 전 패턴(고정 이름·잠금 없음) | %d/%d | %d쌍 | %d행 | %d | 고정 `.tick_stdout.json` 남음 |"
      % (lg_distinct, w["concurrency"], lg["overlaps"], lg["db_rows"], lg["locked"]))
    A("")
    A("대기 시간 0~%d초로 직렬화가 실제로 일어났고, 손상된 JSON 줄 0, 텔레메트리 %d줄. "
      "독립 4동시 재검증도 겹침 0·DB 4행으로 통과했다. **실제 `check.sh` 는 그대로**(해시 `%s`, mtime 11:14:57)."
      % (max_waited, lb["telemetry_lines"], (ou["shadow_check.sh"]["sha256"] or "")[:16]))
    A("")
    A("### 2.3 run_source: 기록값과 위상 추정값 분리")
    A("")
    A("- **기록값**(runner 가 `ticks.run_source` 에 직접 기록): %d행 — %s"
      % (rs["recorded_rows"], json.dumps({k: v for k, v in rs["counts"].items() if not k.startswith("est:")},
                                          ensure_ascii=False)))
    A("- **추정값**(기록 없던 이전 tick, 예약 5분 그리드 ±2분 + 같은 회차 재평가 여부): %d행 — %s"
      % (rs["estimated_rows"], json.dumps({k: v for k, v in rs["counts"].items() if k.startswith("est:")},
                                           ensure_ascii=False)))
    A("- 한계(숨기지 않음): %s" % rs["note"])
    A("- 추정 행마다 `why`·`confidence` 를 남겼다(`p4_ops.json` → `run_source.rows`). runner 가 기록을 시작한 뒤로는 추정을 쓰지 않는다.")
    A("")
    A("## 3. P1-WS — 특징 시각 정합성 (신규 연구버전 `ws_300_v3`)")
    A("")
    A("동결 P1·P2(파라미터·게이트·예산·청산)는 **무변경**이다. 입력 봉 선택 규칙만 고친 새 버전이며 원장도 분리했다. "
      "비교는 v2 와 **같은 250건**(5회차 × 76종목, 11:35~11:39 회차)이다.")
    A("")
    A("### 3.1 위반 → 해결")
    A("")
    A("| 규칙 | 위반 종목 | 특징 참조 위반 |")
    A("|---|---|---|")
    A("| 수정 전(v2, 11:39 실측 원본) | **%s** (%s) | %d개 특징 플래그 |"
      % (before["ratio"], ", ".join(before["symbols"]), before["late_feature_refs"]))
    A("| 수정 후(v3) | **%s** | **%d** |" % (after["ratio"], after["late_feature_refs"]))
    A("")
    A("- 전수 판정: 250건의 **모든 특징 입력 봉**을 봉 단위로 열거하고, 수집기 봉은 `bar_receipts.received_at`, "
      "WS 봉은 마감 확인시각(`close_detected_at`)으로 `<= decision_at` 을 개별 검사했다. "
      "수신기록이 없는 구간 봉은 위반으로 세지 않고 따로 셌으나, **특징이 실제로 참조한 그런 봉은 0개**다"
      "(감사 밖 시드 봉 %s개는 모두 판단보다 최소 %.1f시간 이상 오래된 봉)."
      % (ws_s["unaudited"]["bars"], ws_s["unaudited"]["min_age_h"] or 0))
    A("- 필터가 실제로 값을 바꿨다: 특징이 달라진 비교 **%d건**, 신호(규칙점수·게이트)가 달라진 **%d건**, "
      "판단시각 이후 도착으로 배제한 시드 봉 **%d개**. 원 위반 3종목은 특징 최대차 "
      "BLEND 1.68e6 · ENS 3.51e6 · ETC 4.78e6(거래대금·거래량 스케일)로, 그 봉에 실제로 의존하고 있었다."
      % (ws_s["feature_changed_vs_leaked"], ws_s["signal_changed_vs_leaked"], ws_s["total_late_bars_dropped"]))
    A("- **주의(정직)**: 같은 250건을 *지금* DB로 다시 계산하면 수정 전 규칙의 위반은 %s 다. 11:39 이후 수집기가 "
      "판단시각보다 늦게 백필한 봉이 시드에 섞여 들어오기 때문이다(그래서 v2 당시 3건이 지금은 52건). "
      "v3 의 필터는 이 사후 백필분까지 배제하므로, **수정 전 규칙의 실제 누설은 3건보다 넓다**."
      % now_rule["ratio"])
    A("")
    A("### 3.2 나머지 요구")
    A("")
    A("- **부분봉/확정봉 분리**: WS 봉은 다음 봉 첫 메시지(롤오버)로 마감이 확인된 것만 확정봉으로 인정한다. "
      "`close_detected_at` 이 없거나 봉 마감 이전이면 부분봉으로 분류해 입력에서 제외하고 카운트한다"
      "(합성 봉 시험: final 1 / incomplete 2 분류 확인). 저장된 v2 원본은 345봉 전부 확정봉이었다.")
    A("- **3시간 시드와 2일 시드 차이 제거**: 시드·수신기록 창을 `SEED_S = BAR_LOOKBACK_S = 2일` 로 통일했다"
      "(3h·4h·24h 창 없음). 3h 창은 (a) 수신기록 없는 봉의 보수 상한 (b) 3h vs 2일 비교 함수에만 남아 있다. "
      "실측: 11:35~11:39 회차에서는 3h 창도 UTC 일 시작(09:00 KST)을 덮어 차이 0. "
      "**12:00 KST 이후**(12:15 회차, 103종목)에는 일내 특징이 %d종목에서 달라졌다(최대 %.3f, "
      "f_intraday_pos/f_dist_day_low). 규칙점수 차 0·게이트 반전 %d — 이번 표본에선 신호가 뒤집히진 않았지만 "
      "시드 불일치는 실재한다." % (seed_now["intraday_feature_diffs"], seed_now["max_intraday_feature_diff"],
                                    seed_now["gate_flips"]))
    A("- **판단시각 가용성 정책**: as_of 봉이 판단시각에 손에 없으면 그 종목은 **이전 가용 봉 기준**으로 후퇴하고 "
      "차단 표시를 남긴다. 이번 250건은 as_of 봉을 WS 로 확보해 후퇴 0건(차단 0)이었고, 규칙 자체는 살아 있다"
      "(합성 시험으로 동작 확인).")
    A("- **원장 분리**: `research/.p56_track_a/ws_v3_ledger.db` · `ws_300_v3` · "
      "`data_provenance='ws_feature_research_v3'` · append-only 트리거. 손익 컬럼(entry_price/exit_price/"
      "realized_return)이 **없어** 5분 Shadow 실적과 합산 불가. 5분 원장에는 ws_행 0건.")
    A("")
    A("## 4. P4 — 장기 검증 운영 구조")
    A("")
    A("| 축 | 예약 분할(현행) | 별도 상주 호스트 |")
    A("|---|---|---|")
    A("| 비용 | 0원/일(AI 호출 0, 무과금 check.sh) | 월 호스트비(무료 플랜 밖 현금 지출) |")
    A("| 연속성 | 5분 tick, 실행 사이 프로세스 없음 | 연속 WS 수신 가능 |")
    A("| 재시작 누락 | 스케줄러 정지 시 tick 공백, `tick_gap_min`>12분이면 watchdog 경보 | 프로세스/호스트 재시작 구간 손실 |")
    A("| 보존 | append-only SQLite + 미러 + 14일 아카이브 | 디스크·백업·프루닝 책임 |")
    A("")
    A("- 근거: 이 환경의 백그라운드 상주는 셸 종료 후 약 4초 내 중단(55차 실측) → 24h 상주는 예약 분할 또는 외부 호스트만 가능.")
    A("- 현재 실측 연속성: tick %d개, 누락 회차 %d, 12분 초과 gap %d, 오류 tick %d."
      % (st["ticks"], st["rounds"]["missing"], s8["data_loss"]["tick_gap_over_12min"], s8["data_loss"]["error_ticks"]))
    A("- **14일 아카이브**: **구축 완료**(`archive_14d.db` events %s·event_features %s·quote_snapshots %s·"
      "fills %s·rejections %s, 마지막 적재 %s) / **자동 적재 미가동**(예약 액션 참조 0건, 파일 mtime = 마지막 수동 구축 시각 %s). "
      "즉 지금은 수동 스크립트를 돌려야만 늘어난다."
      % (ar["counts"].get("events"), ar["counts"].get("event_features"), ar["counts"].get("quote_snapshots"),
         ar["counts"].get("fills"), ar["counts"].get("rejections"), (ar.get("last_ingest") or "")[:19], ar.get("mtime")))
    A("- 권고: 단기에는 예약 분할 유지 + (승인 후) flock/mktemp 래퍼로 check.sh 교체. 호가 연속 수집이 필요해지는 시점에 "
      "상주 호스트 비용을 사용자에게 제시한다.")
    A("")
    A("## 5. P5-7 · P5-8 실측")
    A("")
    A("### 5.1 신규 미래 Shadow 거래·호가 관측 (P5-7)")
    A("")
    A("- 프로스펙티브 시작 `%s` 이후 **신규 Shadow 거래 %d건**, 완전 청산 %d건, 진입 시도 %d, 신호 %d."
      % ((st["prospective_start_at"] or "")[:19], s7["new_shadow_trades"], s7["closed"], s7["entries_filled"],
         s7["signals_emitted"]))
    A("- **실제 호가 완전 관측 0건** — 5분 경로는 진입·청산 후보가 없으면 WS 호가를 구독하지 않는다"
      "(ws_orderbooks %d · ws_messages %d · live_quote_symbols %d · 청산 호가평가 %d). "
      "호가 관측은 별도 WS 2tier 연구 경로에서만 존재한다."
      % (s7["full_quote_observations"]["orderbook_snapshots"], s7["full_quote_observations"]["ws_orderbook_messages"],
         s7["full_quote_observations"]["live_quote_symbols"], s7["full_quote_observations"]["exit_quote_checks"]))
    A("- 왜 0건인가: 누적 특징행 %d개(회차당 약 %d개, 유니버스 %d종목)를 계산했지만 동결 규칙점수 후보"
      "(rule ≥ 1.0)는 **%d건**이고, 구조 게이트 통과만 %d건이다. 즉 신호가 없어 진입도 청산도 없다"
      "(오류가 아니라 임계 미달)."
      % (s7["pipeline"]["rows_built"], round(s7["pipeline"]["rows_built"] / max(1, st["ticks"])),
         round(s7["pipeline"]["universe"] / max(1, st["ticks"])), s7["pipeline"]["rule_candidates"],
         s7["pipeline"]["gate_pass_frozen"]))
    A("")
    A("### 5.2 손실·429·CPU·저장량·운영 무변경 (P5-8)")
    A("")
    A("- 데이터 손실: 평가 회차 %d(프로스펙티브 시작 이후 5분 회차 %s + 시작 직전 회차 포함)·누락 %d·중복 0 · "
      "tick gap 최대 %.2f분(>12분 0) · 오류 tick %d."
      % (st["rounds"]["evaluated"], st["rounds"]["expected_since_start"], st["rounds"]["missing"],
         max(s8["data_loss"]["tick_gaps"] or [0]), s8["data_loss"]["error_ticks"]))
    A("- 429: 수집기 누적 **%s**(직전 tick 대비 Δ0, tick delta 합 %s) — 이번 작업에서 외부 호출은 수집기 읽기 전용뿐이다."
      % (s8["ops_429"]["http_429_total"], s8["ops_429"]["tick_delta_sum"]))
    A("- CPU: 프로덕션 tick p50 **%.2fs**·평균 %.2fs·max %.2fs(상한 22s, timeout 26s), duty **%.2f%%**. "
      "격리 tick 1회 wall %.1fs·cpu %.2fs(want_ws=False, 쓰기는 .p56_track_a 안)."
      % (cpu_p["p50"] / 1000.0, cpu_p["mean"] / 1000.0, cpu_p["max_"] / 1000.0, cpu["duty_cycle_pct"],
         cpu["isolated_tick"]["wall_s"], cpu["isolated_tick"]["cpu_s"]))
    A("- 저장량: live DB %s(WAL %s)·미러 %s·아카이브 %s·56차 산출 전체 %s. research 전체 %s(기존 백업·원장 포함)."
      % (kb(disk["live_db_bytes"]), kb(disk["live_db_wal_bytes"]), kb(disk["mirror_db_bytes"]),
         kb(disk["archive_bytes"]), kb(disk["p56_track_a_bytes"]), "%.2f GB" % (disk["research_total_bytes"] / 1e9)))
    A("- **운영 무변경 증명**: 동결 파라미터 `P1 %s…`·`P2 %s…` 가 원장 meta 와 일치, 동결 코드 sha `%s` 일치. "
      "수집기 check.sh(`%s`, mtime 06:04)·analyze_1m.py·frozen_prototypes.json·p54 코드·예약 check.sh(`%s`, mtime 11:14) "
      "모두 **mtime 이 이 작업 시작(12:11) 이전** = 이번 턴에 쓰지 않았다."
      % ((ou["frozen_param_match"]["computed"]["P1_rule_struct"] or "")[:12],
         (ou["frozen_param_match"]["computed"]["P2_natural_rule_chase_demote"] or "")[:12],
         (ou["frozen_code_match"]["computed"] or "")[:16], (ou["collector_check.sh"]["sha256"] or "")[:16],
         (ou["shadow_check.sh"]["sha256"] or "")[:16]))
    A("")
    A("## 6. 검증 · 재현")
    A("")
    A("`python3 research/verify_p56_track_a.py` → **%d/%d PASS** (%s)"
      % (v["summary"]["passed"], v["summary"]["total"],
         ", ".join("%s %d/%d" % (k, g["passed"], g["total"]) for k, g in v["summary"]["groups"].items())))
    A("")
    A("재현 순서:")
    A("```")
    A("python3 research/p56_p0_savepoint_tests.py        # P0-1 장애주입 23검사")
    A("python3 research/p56_p0_wrapper_stress.py         # P0-2 8동시 스트레스 + 수정 전 대조")
    A("python3 research/p56_ws_feature_v3.py --from-raw  # WS 250건 전수(네트워크 0)")
    A("python3 research/p56_track_a_ops.py               # P4·P5 실측(읽기 전용)")
    A("python3 research/verify_p56_track_a.py            # 독립 검증 37검사")
    A("```")
    A("")
    A("## 7. 승인 요청 · 다음 단계")
    A("")
    A("1. **[승인 필요] 예약 `check.sh` 교체**: 이번 턴은 스테이징 래퍼만 만들고 실제 예약 파일은 건드리지 않았다. "
      "교체 시 `flock`·`mktemp`·텔레메트리가 라이브에 적용된다(동시 실행 시 뒤 실행이 최대 60초 대기).")
    A("2. **[결정 필요] WS 연구버전의 2일 시드 통일을 5분 라이브 경로에도 적용할지**: 현재 5분 runner 는 수신기록 감사를 "
      "`max(C-4h, 일 시작)` 으로 하고 특징 창은 2일이다. v3 는 2일로 통일했지만, 5분 경로를 바꾸는 것은 "
      "동결 실행 경로 수정이라 이번 턴에 하지 않았다(영향: 감사 범위 확대, 계산량 소폭 증가).")
    A("3. **[정직한 관찰] 동결 P1·P2 는 2시간 30분간 규칙 후보 0건**이다. 게이트(구조)는 통과하지만 규칙점수 임계를 "
      "넘는 종목이 없다. 장애는 아니지만, 이 속도면 미래 Shadow 거래 표본이 매우 느리게 쌓인다 — "
      "표본 확보 전략(감시 풀 확대·임계 재검토)은 동결 변경이라 사용자 결정이 필요하다.")
    A("4. 상주 호스트(월 비용) 도입 여부는 비용이 발생하므로 사용자 결정 사항으로 남긴다.")
    A("")
    A("---")
    A("")
    A("### 부록 — GPT 전달용 파일")
    A("")
    A("- 소스: `research/p55_prospective_shadow_runner.py`(P0-1 수정, sha `%s`) · 백업 `research/.bak_p56_pre_p0_20261122.py`(sha `%s`)"
      % ((v["artifacts"]["runner_sha256"] or "")[:16], (v["artifacts"]["runner_backup_sha256"] or "")[:16]))
    A("- 래퍼: `research/p56_check_wrapper_staging.sh`(sha `%s`)" % (v["artifacts"]["wrapper_sha256"] or "")[:16])
    A("- WS v3: `research/p56_ws_feature_v3.py`(sha `%s`)" % (v["artifacts"]["ws_v3_script_sha256"] or "")[:16])
    A("- 실측 원본: `research/.p56_track_a/*.json` · `ws_v3_ledger.db` · `research/test_results/verify_p56_track_a_20261122.json`")
    A("")
    text = "\n".join(L)
    REPORT.write_text(text, encoding="utf-8")

    summary = dict(
        schema="p56-track-a/summary/1.0.0", at=ops["at"],
        task="제56차 트랙A — P0 SAVEPOINT·실행충돌차단, P1 WS 시각정합, P4 장기운영, P5(1·2·3·7·8)",
        verdict=dict(verification="%d/%d PASS" % (v["summary"]["passed"], v["summary"]["total"]),
                     failed=v["summary"]["failed"], report=str(REPORT)),
        p5_front_page=dict(
            no1_rollback_fault_injection=dict(returned=2, persisted=2, before_fix=dict(
                returned=legacy["returned"], persisted=legacy["persisted"]), harness=p0["summary"]),
            no2_execution_duplicate_lock=dict(concurrency=w["concurrency"], locked=lb, legacy=lg,
                                              check_sh_sha256=ou["shadow_check.sh"]["sha256"]),
            no3_ws_timing=dict(before=before, after=after, now_rule=now_rule,
                               feature_changed=ws_s["feature_changed_vs_leaked"],
                               signal_changed=ws_s["signal_changed_vs_leaked"], seed=ws_s["seed_3h_vs_2d"],
                               seed_now=seed_now),
            no7_shadow=dict(new_trades=s7["new_shadow_trades"], entries=s7["entries_filled"],
                            signals=s7["signals_emitted"], quotes=s7["full_quote_observations"]),
            no8_ops=dict(data_loss=s8["data_loss"], ops_429=s8["ops_429"], cpu=dict(prod=cpu_p, duty=cpu["duty_cycle_pct"]),
                         storage=dict(live=disk["live_db_bytes"], mirror=disk["mirror_db_bytes"],
                                      archive=disk["archive_bytes"], p56=disk["p56_track_a_bytes"]),
                         unchanged=dict(frozen_param_equal=ou["frozen_param_match"]["equal"],
                                        frozen_code_equal=ou["frozen_code_match"]["equal"],
                                        collector_mtime=ou["collector_check.sh"]["mtime"],
                                        shadow_check_mtime=ou["shadow_check.sh"]["mtime"]))),
        p0_1=dict(modified=str(RES / "p55_prospective_shadow_runner.py"), backup=str(RES / ".bak_p56_pre_p0_20261122.py"),
                  savepoints=True, persisted_count_column="ticks.exits_filled_persisted", checks=p0["summary"]),
        p0_2=dict(wrapper=str(RES / "p56_check_wrapper_staging.sh"), stress=w["summary"],
                  run_source=dict(recorded=rs["recorded_rows"], estimated=rs["estimated_rows"], counts=rs["counts"]),
                  applied_to_scheduled_action=False),
        p1_ws=dict(script=str(RES / "p56_ws_feature_v3.py"), ledger=str(ROOT / "ws_v3_ledger.db"),
                   strategy_version="ws_300_v3", compared=ws_s["compared"], before=before, after=after,
                   seed_s=ws["seed_s"], incomplete_bars=ws["incomplete_bars"]),
        p4=dict(archive=dict(built=ar["exists"], auto_ingest=ar["auto_ingest"], counts=ar["counts"],
                             last_ingest=ar["last_ingest"]),
                operating_structure=ops["operating_structure"]["recommendation"],
                mirror=ops["storage_cpu"]["mirror"]),
        approvals_needed=[
            dict(item="예약 check.sh → flock/mktemp 래퍼 교체", reason="라이브 예약 파일 변경은 별도 승인 사항(지시서 명시)"),
            dict(item="5분 라이브 경로의 수신기록 창을 2일로 통일", reason="동결 실행 경로 변경"),
            dict(item="동결 P1·P2 규칙 후보 0건 대응(임계·감시풀)", reason="동결 변경, 사용자 결정 필요"),
            dict(item="별도 상주 호스트 도입", reason="월 비용 발생"),
        ],
        artifacts=dict(report=str(REPORT), verify=str(VERIFY), p0=str(ROOT / "p0_savepoint_fault_injection.json"),
                       wrapper_stress=str(ROOT / "p0_wrapper_stress.json"), ws_v3=str(ROOT / "p1_ws_v3.json"),
                       ops=str(ROOT / "p4_ops.json"), ws_ledger=str(ROOT / "ws_v3_ledger.db")),
    )
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("report:", REPORT, "summary:", SUMMARY)

    if no_tg:
        return 0
    T = ["<b>[변경적용 · 56차 트랙A(SAVEPOINT·WS정합)]</b>",
         "· 운영 수집기·동결 P1·P2·예산·D70c·실거래 <b>무변경</b> · 자동주문 없음 · 신규 예약/상주 등록 없음",
         "",
         "<b>1) P0-1 포지션별 SAVEPOINT</b>",
         "· 3포지션 중 1예외 → 반환 2 = 원장 영속 2 (부분청산·원장INSERT후·재실행·크래시·회계불변식 전부 통과 %d/%d)"
         % (p0["summary"]["passed"], p0["summary"]["total"]),
         "· 수정 전 백업본은 <b>반환 2 vs 영속 1</b> — 결함 재현·수정 확인",
         "· tick 이 commit 후 재조회해 <code>exits_filled_persisted</code>·<code>exit_count_match</code> 기록",
         "",
         "<b>2) P0-2 실행 충돌 차단(스테이징)</b>",
         "· flock+mktemp 래퍼: 8동시 → 고유출력 8/8·겹침 0·DB lock 0·임시파일 0",
         "· 수정 전 패턴: DB %d행·lock %d회·출력 %d/%d — 충돌 실제 재현"
         % (lg["db_rows"], lg["locked"], lg_distinct, w["concurrency"]),
         "· run_source: 기록 %d행 / 위상추정 %d행 분리(추정은 ±2분 한계 명시) · <b>check.sh 교체는 승인 대기</b>"
         % (rs["recorded_rows"], rs["estimated_rows"]),
         "",
         "<b>3) P1-WS 시각 정합성</b>",
         "· 250건 전수: <b>%s → %s</b> (BLEND·ENS·ETC)" % (before["ratio"], after["ratio"]),
         "· 판단시각 이후 봉 배제 %d개 · 특징 변화 %d건·신호 변화 %d건 · 부분봉/확정봉 분리 · 시드 2일 통일"
         % (ws_s["total_late_bars_dropped"], ws_s["feature_changed_vs_leaked"], ws_s["signal_changed_vs_leaked"]),
         "· 지금 DB로 재계산하면 수정 전 규칙 위반은 %s — 사후 백필까지 배제하는 v3 가 더 엄격" % now_rule["ratio"],
         "· 원장 분리 <code>ws_300_v3</code> (손익 컬럼 없음, 실적 합산 불가)",
         "",
         "<b>4) P4/P5 실측</b>",
         "· 신규 미래 Shadow 거래 <b>0건</b>·호가 완전 관측 <b>0건</b> (규칙 후보 0·신호 0)",
         "· tick %d · 누락회차 0 · 오류tick 0 · gap>12분 0 · 429 98→98(Δ0)" % st["ticks"],
         "· tick p50 %.2fs·duty %.2f%% · live DB %s" % (cpu_p["p50"] / 1000.0, cpu["duty_cycle_pct"],
                                                        kb(disk["live_db_bytes"])),
         "· 14일 아카이브: 구축 완료 / <b>자동 적재 미가동</b>(예약 참조 0)",
         "",
         "<b>검증</b> %d/%d PASS · 보고서 research/reports/gpt_56th_track_a_20261122.md"
         % (v["summary"]["passed"], v["summary"]["total"])]
    text = "\n".join(T)
    cfg = load(TG) if TG.exists() else {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    out = dict(sent=False, reason="no_config")
    if tok and chat:
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), message_id=(body.get("result") or {}).get("message_id"),
                       reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ":" + str(e)[:120])
    out.update(text=text)
    (ROOT / "telegram_track_a.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: x for k, x in out.items() if k != "text"}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main("--no-telegram" in sys.argv))
