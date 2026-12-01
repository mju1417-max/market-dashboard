#!/usr/bin/env python3
"""87차 트랙B 백데이터 JSON 빌더(재현용)."""
import json, datetime, hashlib
from pathlib import Path

KST = datetime.timezone(datetime.timedelta(hours=9))
WS = Path(__file__).resolve().parents[2]
RES = WS / "research"
P = RES / ".p87_track_b"
now = datetime.datetime.now(KST).isoformat(timespec="seconds")


def sha16(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()[:16]


def jl(p):
    return json.load(open(p, encoding="utf-8"))


vcp = jl(P / "vcp/forward_trades_kr_vcp.json")
v25 = [s for s in vcp["signals"] if s["signal_date"] == "2026-11-25"][0]
s16a = jl(P / "s16_prod/forward_trades_kr_s16.json")
s16b = jl(P / "s16/forward_trades_kr_s16.json")
s25a = [s for s in s16a["signals"] if s.get("signal_date") == "2026-11-25"]
s25b = [s for s in s16b["signals"] if s.get("signal_date") == "2026-11-25"]

payload = {
 "meta": {
   "kind": "handoff_deliverable", "round": "제87차 트랙B", "track": "B",
   "title": "KR 11-25 소급 채점·11-26 첫 채점 준비·업비트 180초 수신 품질(04시 보고 신설)",
   "created_at_kst": now,
   "directive": "research/directives/gpt_86th_followup_20261126.md 3항 (#18084)",
   "report": "research/reports/gpt_87th_track_b_20261126.md",
   "boundaries": ["실발송·실거래 조건 무변경(rec_send_gate.json live_enabled=false 유지)",
                  "US 자동 절체 무변경", "14시간 공백 원인은 '미확인' 유지(직접 증거 없음)",
                  "소급 채점은 실시간 성과와 합산하지 않음(scoring_mode=backfill / provenance=retro_scored)"],
   "changes_made": [
     {"file": "research/forward_tracker_kr_s16.py", "type": "1줄 버그 수정(승인)",
      "line": "778행 `fail = now_kst().isoformat(timespec=\"seconds\")` → `faa = ...`",
      "sha256_before": "3df9a5a422e0b70ea34b448c159704acfd7e7a062de91e11cb874e5cfecce003",
      "sha256_after": "430c8e948ccb92621cbd3f2a12b88b588b93db782b3f258bf34701c66805369a",
      "backup": "research/.p87_track_b/backup/forward_tracker_kr_s16.py.pre87", "diff_lines": 1},
     {"file": "research/daily_report_generator.py", "type": "함수 1개 + 배선 3곳 + 출력 블록 1곳 추가(업비트 수신 품질)",
      "sha16_after": sha16(RES / "daily_report_generator.py"), "functions_added": ["up_receive_block"],
      "helpers_added": ["_up_band", "_up_blank", "_up_add", "_up_finish"]},
     {"file": "research/.gen_before87.py", "type": "A/B 비교용 임시 사본(패치 전 재구성, 016e6ec433687a2d) — 필요 없으면 삭제 가능"}],
   "production_state_untouched": {
     "kr_s16_data.db": "mtime 2026-11-24 22:03 (11-25 일봉 0행, supply 최대일 2026-11-20, nontrading 키 없음)",
     "forward_trades_kr_s16.json": "mtime 2026-11-24 22:03",
     "kr_vcp_data.db": "mtime 2026-11-24 15:59", "forward_trades_kr_vcp.json": "mtime 2026-11-24 22:03",
     "kr_s16_daily.log": "0 bytes (mtime 2026-11-24 15:54)"}},
 "kr_1125_unscored": {
   "verdict": "11-25 장마감 채점은 실행되지 않았다(확정)",
   "kr_vcp": {"last_evaluated_date": "2026-11-24", "last_run_at": "2026-11-24T15:59:04+09:00",
              "signal_dates": ["2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24"],
              "signal_dates_last": "2026-11-24", "daily_db_max": "2026-11-24",
              "daily_rows_1124": 980, "daily_rows_1125": 0,
              "daily_log": {"file": "state/kr_vcp_daily.log", "mtime": "2026-11-24 22:03",
                            "content": "as_of 2026-11-24 · noop:true"},
              "ledger": {"pending": 0, "open": 2, "closed": 0, "signals": 2}},
   "kr_s16": {"last_signal_date": "2026-11-24", "last_run_at": "2026-11-24T22:03:45+09:00",
              "signal_dates": ["2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24"],
              "daily_db_max": "2026-11-24", "daily_rows_1124": 547, "daily_rows_1125": 0,
              "daily_log": {"file": "state/kr_s16_daily.log", "size_bytes": 0, "mtime": "2026-11-24 15:54"},
              "ledger": {"pending": 38, "open": 6, "closed": 0, "signals": 370},
              "supply_latest_complete_date": "2026-11-17"},
   "scheduler_evidence": {
     "heartbeat_gap": "2026-11-25 14:06:23 (tg-sent, 20s) → 2026-11-26 04:01:24 (quiet, 1s) = 50,101초(835분)",
     "runs_dir_latest": "runs/20261124T020416Z (11-25·11-26 회차 디렉터리 0건)",
     "check_gate": "check.sh 301~320행: `hm>=(15,45)` VCP, `hm>=(15,46)` S16, 둘 다 `if not in_session` 안에서만 실행"},
   "note": "15:45 회차는 `in_session = 9:00 <= hm <= 15:45` 조건 때문에 VCP도 실행되지 않는다 → 실질 첫 실행 회차는 hm>=15:46 이후(15:46 또는 15:50 슬롯)."},
 "retro_scored_1125": {
   "labels": {"scoring_mode": "backfill", "provenance": "retro_scored", "excluded_from_realtime": True,
              "separate_ledger": "research/.p87_track_b/retro_scored_1125.json"},
   "kr_vcp": {"sandbox": ".p87_track_b/vcp/", "db": "사본(kr_vcp_data.db 44MB cp)",
              "collection": {"target": 981, "have_1125": 980, "coverage_pct": 99.9, "seconds": 49.9, "fetched": 981},
              "signals": [{"symbol": v25["symbol"], "name": v25["name"], "signal_date": v25["signal_date"],
                           "close": v25["close"], "high20": v25["high20"], "atr14": v25["atr14"],
                           "atrp_pct": v25["atrp_pct"], "vol_ratio": v25["vol_ratio"],
                           "contract": v25["contract"], "dry": v25["dry"],
                           "dist_hi252_pct": v25["dist_hi252_pct"], "initial_stop": v25["stop_2_5atr"]}],
              "fills": {"status": "채점 불가",
                        "reason": ("VCP 진입=신호일 다음 거래일 시가. 11-26 일봉 미확정(09:00). "
                                   "044820은 1분봉 수집 대상 밖(kr_1m.db 11-25 봉 0행)이라 1분봉 시가 참조도 없음")},
              "state_snapshot": {"pending": 1, "open": 2, "closed": 0, "signals": 3,
                                 "last_evaluated_date": "2026-11-25",
                                 "open_positions": [
                                     {"id": "051160.KQ-2026-11-18", "entry_date": "2026-11-19", "entry_price": 15300.0},
                                     {"id": "377450.KQ-2026-11-20", "entry_date": "2026-11-23", "entry_price": 14520.0}]},
              "coverage_note": ("운영 로그에 low_coverage_dates 11-23 72.4%·11-24 73.0% 기록이 남아 있었다(수집 진행 중 시점 값). "
                                "샌드박스는 8거래일치 재수집으로 980/981을 채웠다.")},
   "kr_s16_after_supply_fix": {
       "sandbox": ".p87_track_b/s16_prod/", "db": "사본 + 수정된 운영 스크립트 그대로 실행",
       "collection": {"target": 1247, "have_1125": 1247, "coverage_pct": 100.0, "seconds": 56.9},
       "signals_n": len(s25a),
       "supply_window": {"as_of": "2026-11-25", "window": ["2026-11-19", "2026-11-25"],
                         "exact_rows": 5, "assumed_rows": 0},
       "top5": [{"symbol": s["symbol"], "name": s["name"], "f5": s["f5"], "close": s["close"], "dd": s["dd"]}
                for s in sorted(s25a, key=lambda x: -x["f5"])[:5]],
       "fills_1125": [{"id": p["id"], "name": p.get("name"), "entry_date": p["entry_date"],
                       "entry_price": p["entry_price"], "bucket": p.get("bucket"),
                       "late_fill_days": p.get("late_fill_days")}
                      for p in s16a["open"] if p.get("entry_date") == "2026-11-25"],
       "pending_entry": "63건 entry_target=2026-11-26 15:30(오늘 종가) → 채점 불가(미래)"},
   "kr_s16_before_supply_fix": {
       "sandbox": ".p87_track_b/s16/", "signals_n": len(s25b),
       "supply_as_of_set": sorted({s.get("supply_as_of") for s in s25b}),
       "same_count_but_different_set": {"overlap": 38, "only_stale": 25, "only_fixed": 25},
       "note": ("수급 결측 상태에서도 '11-25 신호 63건'이 나왔다 → 창(11-19~11-25) 대신 11-16~11-20 수급으로 계산된 값. "
                "건수가 같아도 구성 25건이 다르다.")}},
 "s16_supply_fix": {
   "bug": {"file": "research/forward_tracker_kr_s16.py", "function": "fetch_supply",
           "cause": "`fail = now_kst().isoformat(...)` 오타(변수명) → 아래 INSERT가 `faa` 참조 → NameError",
           "why_silent": "Fetcher.run 이 `except Exception: return item, False` 로 모든 예외를 삼켜 로그·err 카운터에 남지 않음",
           "impact": ("supply 적재가 전 종목 0건. 마지막 완전 적재일 2026-11-17(1,265종목), "
                      "11-18·11-19 315종목, 11-20 131종목, 11-21~11-25 0종목")},
   "fix": {"sha256_before": "3df9a5a422e0b70ea34b448c159704acfd7e7a062de91e11cb874e5cfecce003",
           "sha256_after": "430c8e948ccb92621cbd3f2a12b88b588b93db782b3f258bf34701c66805369a",
           "diff": ("@@ -775,7 +775,7 @@\n"
                    "-            fail = now_kst().isoformat(timespec=\"seconds\")\n"
                    "+            faa = now_kst().isoformat(timespec=\"seconds\")"),
           "backup": "research/.p87_track_b/backup/forward_tracker_kr_s16.py.pre87", "py_compile": "OK"},
   "verification_same_db_copies": {
       "before": {"symbols": ["000120", "005930"], "collected": 0, "incomplete": 2,
                  "rows_delta": 0, "supply_max_date": "2026-11-20"},
       "after": {"symbols": ["000120", "005930"], "collected": 2, "incomplete": 0,
                 "rows_delta": 9, "supply_max_date": "2026-11-25",
                 "sample": [{"symbol": "000120", "date": "2026-11-25", "foreign_net": 12679.0,
                             "first_available_at": "2026-11-26T09:03:27+09:00"},
                            {"symbol": "005930", "date": "2026-11-25", "foreign_net": -5763083.0,
                             "first_available_at": "2026-11-26T09:03:27+09:00"}]}},
   "today_supply_note": "네이버 trend API 최신 bizdate=20261125 → 11-26 수급은 아직 공표 전(11-27 09:00 예상). 적재되는 최신일은 11-25.",
   "backfill_feasibility": {"possible": True, "method": "API pageSize=8 → 종목당 8거래일 일괄 반환",
                            "sandbox_evidence": "수정 후 샌드박스 실행에서 후보 140종목 수급 보강 성공(11-19~11-25 exact 5행)",
                            "labeled": "first_available_at=수집시각(보수적, 미래 사용 불가 방향)",
                            "production_db": "쓰지 않음"},
   "silent_failure_proposals": [
       "fetch_supply 결과 collected==0 이고 대상>0 이면 status['errors'] 에 'supply_zero' 를 남기고 경고 1줄 출력",
       "Fetcher.run 에서 예외 첫 1건의 타입·메시지를 보존하고 status['fetcher'] 에 오류 수를 반영(현재 ok/err 모두 0으로 남음)",
       "04시 보고 fetch_errors 항목에 '최근 24h 수급 적재 0건' 경고 1줄 추가"]},
 "readiness_1126": {
   "scheduled": {"action": "scheduled-actions/🇰🇷-한국주식-패턴-분석",
                 "next_run_at": "2026-11-26T00:13:09Z(09:13 KST)",
                 "last_finished_run_at": "2026-11-26T00:08:09Z(09:08 KST)", "check_fail_count": 0,
                 "last_failed_check_run_at": "2026-11-24T04:38:09Z",
                 "heartbeat_today": {"runs": 62, "first": "04:01:24", "last": "09:09:11",
                                     "gaps_over_6min": 10, "max_gap_sec": 589}},
   "gates": {"vcp": "hm>=15:45 (단 `in_session = 9:00<=hm<=15:45` 조건 때문에 15:45 정각 회차에는 실행 안 됨)",
             "s16": "hm>=15:46",
             "postclose_block": "15:46~16:15 1회 추가 실행 + pending_report.json 작성 후 종료",
             "budget": {"vcp_sec": "min(24, 54-elapsed)", "s16_sec": "min(32, 56-elapsed)",
                        "measured_need": {"vcp_full_scan_sec": 49.9, "s16_full_scan_sec": 56.9}}},
   "data_freshness": {"kr_1m": {"today": "2026-11-26 09:00~09:02 · 381봉/149종목",
                                "11-25": "361분 연속(09:00~15:00) · 갭 0",
                                "residual_gap": "11-25 15:01~15:30(30분) 미수집"},
                      "daily_provider": "11-25 일봉 정상 반환(양 트랙 100%/99.9% 수집 성공)"},
   "simulation_production_like": {
       "conditions": "--budget 32, 1,247종목, force-date 2026-11-26(=목표일이 오늘인 상태 재현)",
       "passes": [
           {"pass": 1, "bars_fetched": 616, "coverage_1125_pct": 49.4, "data_gate": "incomplete",
            "as_of": "2026-11-24", "nontrading_detected": "2026-11-26 → meta `nontrading:2026-11-26` 기록됨(09:15:57)"},
           {"pass": 2, "bars_fetched": 0, "data_gate": "complete", "as_of": "2026-11-25",
            "new_signals": 32, "entries": 3, "coverage_reported": None, "data_gaps_reported": None},
           {"pass": 3, "bars_fetched": 0, "new_signals": 0, "target_date": "2026-11-25"}],
       "other_sim": "T=11-25 상태 재현(force-date 없이)에서는 723/1,247(58.0%) 이후 게이트가 complete 로 바뀌며 40건 확정"},
   "defects": [
       {"id": "R1", "title": "커버리지 게이트 사각지대 — 11-25가 부분모집단에서 확정됨",
        "evidence": ("1회차 49.4% 수집 후 2회차에 data_gate=complete·as_of=11-25 로 32건 확정(전량 수집 시 63건). "
                     "coverage/data_gaps 에 저커버리지 흔적 없음"),
        "cause": "게이트를 trading_days_between(db_max,T_target)(신규 날짜)에만 적용. 평가일 T의 커버리지는 재검사하지 않음",
        "impact": "오늘 11-25 S16 신호는 전량의 약 49~58% 표본에서 확정될 가능성이 높다(~32건 vs 63건)"},
       {"id": "R2", "title": "`nontrading:` 영구 오표기",
        "evidence": "11-26 일봉이 전무한 상태에서 실행하자 meta `nontrading:2026-11-26` 기록, 이후 목표일이 11-25로 고정되어 11-26 채점 불가",
        "cause": "`if d == T_target and have==0 and got>=20` — got 이 그 날짜 수집량이 아니라 회차 전체 수집량",
        "impact": ("15:46/15:50 회차에 11-26 당일 봉이 하나도 없으면 11-26 영구 미채점(수동 meta 삭제 필요). "
                   "11-23 15:51 47.0%·11-24 15:49 43.9% 실적으로 보면 확률은 낮음")},
       {"id": "R3", "title": "11-23·11-24 커버리지 결손(47.0%·43.9%) 방치",
        "evidence": "state.data_gaps 11-23 577/1,227·11-24 547/1,247, todo_dates 는 11-25·11-26만이라 복구 대상이 아님",
        "impact": "그 두 날 신호 66건은 부분모집단 표본"},
       {"id": "R4", "title": "예산 소진 시 수급 보강이 조용히 건너뛰어짐",
        "evidence": "수집이 예산을 다 쓰면 compute_candidates 의 fetch_supply 가 건너뛰어져 옛 수급 창으로 신호를 만든다(수정 전 63건이 그 증거)",
        "impact": "15:46 회차에서 수급 보강이 밀리면 부분 신호가 확정될 수 있음"}],
   "predicted_timeline": [
       "15:45 슬롯: in_session=True → 두 트랙 모두 미실행(1분봉 수집만)",
       "15:46/15:50 슬롯: VCP 24초·S16 32초 부분 수집 → VCP는 커버리지 게이트로 평가 보류, S16은 11-25 커버리지에 따라 즉시 확정 가능",
       "15:55~16:05: VCP 11-25 전량 확보 후 11-25 신호 확정(1건 예상 · 코스맥스비티아이)",
       "16:15 이후: postclose 블록 종료, 이후 회차는 11-26 일봉 확보 시 11-26 신호·11-25 체결가 확정"],
   "guarantee": "11-25 채점이 '실행'되는 것은 보장되지만, '전량 모집단에서' 채점되는 것은 보장되지 않는다(위 R1)."},
 "generator_patch": {
   "file": "research/daily_report_generator.py",
   "added": "up_receive_block() + 헬퍼 4개 + §6-1 출력 블록 + payload['up_receive']",
   "definitions": {"lag_sec": "received_at − (bar_ts + 60)",
                   "rate_180_pct": "성숙 봉(봉 종료+180초 ≤ 창 끝) 중 지연 ≤180초 비율",
                   "bands": ["04-10 백필 버스트·아침", "10-16 국내장", "16-22 저녁", "22-04 야간"],
                   "comparison": "전일 같은 시각 창([lo-86400, hi-86400))"},
   "results_1126_cutoff": {
       "cur_window": ["2026-11-25 04:00", "2026-11-26 04:00"],
       "prev_window": ["2026-11-24 04:00", "2026-11-25 04:00"],
       "cur_total": {"mature": 106285, "within_180": 18697, "rate_180_pct": 17.59, "rate_300_pct": 28.71,
                     "lag_p50_sec": 2100, "lag_p90_sec": 33602, "lag_p99_sec": 52988,
                     "no_receipt": 0, "p78_ticks": 123, "p78_errors": 2},
       "prev_total": {"mature": 142329, "within_180": 42352, "rate_180_pct": 29.76, "rate_300_pct": 48.72,
                      "lag_p50_sec": 314, "lag_p90_sec": 13067, "no_receipt": 0,
                      "p78_ticks": 224, "p78_errors": 5},
       "bands": [
           {"band": "04-10",
            "cur": {"mature": 31000, "rate_180_pct": 34.42, "rate_300_pct": 56.63, "lag_p50_sec": 279,
                    "lag_p90_sec": 1615, "p78": "1/73"},
            "prev": {"mature": 34511, "rate_180_pct": 40.09, "lag_p50_sec": 228, "p78": "3/75"},
            "delta_180pp": -5.67},
           {"band": "10-16",
            "cur": {"mature": 28982, "rate_180_pct": 27.64, "rate_300_pct": 44.42, "lag_p50_sec": 463,
                    "lag_p90_sec": 46742, "p78": "1/50"},
            "prev": {"mature": 41868, "rate_180_pct": 37.32, "lag_p50_sec": 250, "p78": "0/74"},
            "delta_180pp": -9.68},
           {"band": "16-22",
            "cur": {"mature": 14355, "rate_180_pct": 0.0, "rate_300_pct": 0.0, "lag_p50_sec": 33772,
                    "lag_p90_sec": 44349, "p78": "0/0"},
            "prev": {"mature": 37974, "rate_180_pct": 33.45, "lag_p50_sec": 277, "p78": "2/74"},
            "delta_180pp": -33.45},
           {"band": "22-04",
            "cur": {"mature": 31948, "rate_180_pct": 0.05, "rate_300_pct": 0.26, "lag_p50_sec": 13321,
                    "lag_p90_sec": 22120, "p78": "0/0"},
            "prev": {"mature": 27976, "rate_180_pct": 0.68, "lag_p50_sec": 13062, "p78": "0/1"},
            "delta_180pp": -0.63}]},
   "baseline_windows": {
       "11-23_04:00~11-24_04:00": {"total_rate_180_pct": 42.0,
                                    "bands": {"04-10": 50.22, "10-16": 46.12, "16-22": 48.75, "22-04": 28.13},
                                    "p78_errors": 1},
       "11-24_04:00~11-25_04:00": {"total_rate_180_pct": 29.76,
                                    "bands": {"04-10": 40.09, "10-16": 37.32, "16-22": 33.45, "22-04": 0.68},
                                    "p78_errors": 5,
                                    "note": "22-04 0.68%는 11-24 22:04~04:03 정지의 흔적(전 봉 04:00 백필)"}},
   "ab_test": {"before_sha16": "016e6ec433687a2d", "after_sha16": sha16(RES / "daily_report_generator.py"),
               "before_file": "research/.gen_before87.py",
               "md_diff": "research/.p87_track_b/gen/diff_before_after.txt",
               "diff_lines": 41, "added_lines": 17,
               "substantive_change": "§6-1 블록 14줄 + payload 'up_receive' 키 1개. 나머지는 생성 시각·sha·'전체 영수증 마지막' 데이터 드리프트",
               "regression": "기존 14개 JSON 키 전부 유지, 추가 키 1개(up_receive). 기존 절 삭제·변경 0"},
   "runtime": {"before_sec": 18.1, "after_sec": 15.2, "function_only_sec": 9.9,
               "note": "회차 변동(±3초) 범위. 04시 회차 여유 안에 들어감"},
   "silent_skip_tests": {"db_missing": "None 반환 → §6-1 생략(예외 없음)",
                         "bar_receipts_없는_DB": "None 반환 → 생략",
                         "unaligned_window": "12시간 창에서도 4구간 계산 정상"},
   "no_telegram": "--send 미사용(--cutoff/--out-* 만) → 텔레그램 발송 0건",
   "finding": "`--json-only` 플래그는 argparse 에만 정의되고 코드에서 사용되지 않는 죽은 플래그(이번 라운드 미수정)"},
 "corrections": {
   "subject": "86차 트랙C 'KR S16 신호(11-25) 66건 전부 데이터 공백' 표기",
   "verdict": "오귀속 — 66건은 11-23 신호 28건 + 11-24 신호 38건이고, 11-25 신호는 0건",
   "evidence": [
       "research/.p86_track_c/artifacts/rec_class.json sets.KR_S16_signals.KR.n=66, detail decision 날짜 분포 = 11-23 28 / 11-24 38, class GAP 66",
       "p86c_rec_class.py LOAD_FROM=2026-11-22 00:00 → 신호일 11-23·11-24가 창에 들어와 66건",
       "forward_trades_kr_s16.json signal_dates 최대 = 2026-11-24 (11-25 신호 0건)",
       "66종목 중 그날 15:20~15:40 1분봉 보유는 14종목뿐 → GAP은 장애가 아니라 'S16 종목이 1분봉 유니버스 밖'이라는 구조적 결과"],
   "why_it_matters": ("① 11-25 신호가 이미 있었다고 오독되면 미채점 판정이 뒤집힌다 "
                      "② S16 채점 근거는 일봉이라 1분봉 결손은 S16 채점 불가 사유가 아니다(그 GAP은 트랙C의 '사전포착' 지표)"),
   "edit_targets": [
       {"file": "research/reports/gpt_86th_track_c_20261126.md", "line": 231,
        "change": "행 라벨 'KR S16 신호(11-25)' → 'KR S16 신호(11-23·11-24, 진입 전)'"},
       {"file": "research/reports/gpt_86th_track_c_20261126.md", "line": 236,
        "change": ("'11-25 15:30 신호인데 1분봉이 14:05에서 끊겨 전부 공백… 채점 자체 불가' → "
                   "'11-23·11-24 일봉 신호의 진입 전 상태이며, 1분봉 사전포착 판정이 불가(GAP)한 것은 "
                   "S16 종목 대부분이 1분봉 유니버스 밖이기 때문. S16 채점 근거(일봉)와는 무관'")},
       {"file": "research/reports/gpt_86th_track_c_20261126.md", "line": 274,
        "change": "판정 표의 'KR: … 신호 66건 전부 데이터 공백' → 'KR: 확정 청산 0, 11-23·11-24 신호 66건 진입 전(사전포착 판정 불가)'"},
       {"file": "research/.p86_track_c/artifacts/rec_class.json", "line": "sets.KR_S16_signals.KR",
        "change": "라벨 추가 권장(수치 변경 없음): signal_dates=[\"2026-11-23\",\"2026-11-24\"], label_note='11-25 신호 아님'"},
       {"file": "research/reports/gpt_86th_track_b_20261126.md", "line": "§2.3 표",
        "change": "수정 불필요(정확) — S16 11-25 신호 0건 사실을 각주로 보강 권장"}],
   "not_touched": "트랙C 집계 파일·보고서는 직접 수정하지 않았다(트랙C 산출물을 덮지 않기 위해). 위 목록만 제공."},
 "pending_user_decisions": [
   {"id": "D1", "title": "11-25 S16 채점이 부분모집단(약 49~58%)으로 확정되는 문제",
    "options": ["(A) 그대로 두고 04시 보고에 '11-25 S16은 부분 커버리지 표본' 라벨을 남긴다",
                "(B) 15:46 전에 11-25 일봉을 운영 S16 DB에 선적재해 커버리지를 100%로 만든다(운영 DB 쓰기)"],
    "current": "(A) 채택 — 운영 DB·코드 무변경(사용자 지시)"},
   {"id": "D2", "title": "`nontrading:2026-11-26` 오표기 방지",
    "options": ["코드 수정(다음 라운드): `got`을 그 날짜 수집량으로 계산 + 휴장 판정을 2회 연속 무수신으로 제한",
                "운영 감시: 15:46 이후 `kr_s16_data.db` meta 에 `nontrading:2026-11-26` 이 생기면 즉시 삭제"],
    "current": "제안만 기록"},
   {"id": "D3", "title": "커버리지 게이트를 평가일 T에도 적용(코드 수정, 다음 라운드)",
    "detail": "평가 전에 coverage_of(T) < 90% 면 평가를 보류하고 low_coverage_dates 에 남기는 최소 변경"},
   {"id": "D4", "title": "11-23·11-24 커버리지 결손(47.0%·43.9%) 복구 여부",
    "detail": "todo_dates 를 db_max 이후로만 잡지 말고, data_gaps 의 과거 날짜도 재수집 대상에 넣을지 결정 필요"}],
 "artifacts": {
   "report": "research/reports/gpt_87th_track_b_20261126.md",
   "this_json": "research/evaluation_summaries/gpt_87th_track_b_20261126.json",
   "retro_ledger": "research/.p87_track_b/retro_scored_1125.json",
   "vcp_sandbox": "research/.p87_track_b/vcp/",
   "s16_sandbox_full_budget": "research/.p87_track_b/s16_prod/",
   "s16_sandbox_before_fix": "research/.p87_track_b/s16/",
   "s16_prod_like_sim": "research/.p87_track_b/s16_sim2/",
   "generator_ab": {"before": ".p87_track_b/gen/before_t.md / .json",
                    "after": ".p87_track_b/gen/after_t.md / .json",
                    "diff": ".p87_track_b/gen/diff_before_after.txt"},
   "scripts": ["research/.p87_track_b/vcp_backfill.py", "research/.p87_track_b/backup/pre87_mod.py(수정 전 모듈)"]}}

out = RES / "evaluation_summaries" / "gpt_87th_track_b_20261126.json"
out.parent.mkdir(parents=True, exist_ok=True)
json.dump(payload, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("written", out, len(json.dumps(payload, ensure_ascii=False)))
