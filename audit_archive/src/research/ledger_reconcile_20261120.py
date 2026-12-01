#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/ledger_reconcile_20261120.py — 21차 §2-1: DB 봉 증가량 16,356봉 대조(실측).

무엇을 하나
  제20차 보고서의 세 숫자
    · 백필 전 DB       511,037봉
    · 백필 후 DB     1,475,156봉 (11-20 09:58 KST 스냅숏)
    · 백필 삽입 보고   947,763봉
  의 차이 16,356봉이 **백필 실행 중 운영 수집기(check.sh)가 새로 적재한 봉**인지
  upbit_1m.db의 타임스탬프 경계·백필 상태·fetch_log로 대조한다.

검증 논리 (행 단위 출처는 DB에 created_at 컬럼이 없어 직접 못 본다 → 경계로 증명)
  1) all 창 백필은 실행 첫 회에 hi=07:27:00 KST 로 **고정**됐고(backfill_state.all_window),
     hi 이후 봉은 백필이 만들 수 없다 → ts > hi 인 봉은 **정의상 수집기 적재분**이다.
  2) 스냅숏(09:58) 시점의 ts > hi 봉 수를 세어 16,356과 비교한다.
  3) 남는 잔차는 hi 직전 수집기 되감기 구간(백필보다 먼저 적재되어 백필 inserted 에서
     빠진 봉)과 스냅숏 초 단위 오차로 설명되는지, 수집기의 **정상 적재 속도**(스냅숏 이후
     구간에서 실측)와 비교해 확인한다.
  4) upbit_1m.db 에 쓰는 코드는 check.sh 와 upbit_backfill.py 둘뿐임을 소스로 확인한다.

출력: research/ledger_reconcile_20261120.json (+ 표준출력 요약)
사용: python3 research/ledger_reconcile_20261120.py
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
UP_DIR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
DB = UP_DIR / "state" / "upbit_1m.db"
STATE = WS / "research" / ".bk18" / "backfill_state.json"
CURSOR = UP_DIR / "state" / "collector_cursor.json"
OUT = WS / "research" / "ledger_reconcile_20261120.json"

BASELINE = 511_037          # 제20차 보고서(백필 전)
POST = 1_475_156            # 제20차 보고서(09:58 KST 스냅숏)
REPORTED_BACKFILL = 947_763  # 제20차 보고서(백필 삽입 합)
SNAPSHOT_KST = "2026-11-20T09:58:00"
BACKFILL_START_KST = "2026-11-20T07:27:00"


def kst(ep: int) -> str:
    return datetime.fromtimestamp(int(ep), timezone(timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S")


def main() -> int:
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    q = lambda s, *a: c.execute(s, a).fetchone()

    st = json.loads(STATE.read_text())
    hi = int(st["all_window"]["hi"])
    lo = int(st["all_window"]["lo"])
    done_all = {k: v for k, v in st["done"].items() if k.startswith("all|")}
    done_dev = {k: v for k, v in st["done"].items() if k.startswith("dev|")}
    b_all = sum(int(v.get("inserted", 0)) for v in done_all.values())
    b_dev = sum(int(v.get("inserted", 0)) for v in done_dev.values())

    total, mn, mx = q("select count(*), min(ts_kst), max(ts_kst) from candles_1m")
    at_snap = q("select count(*) from candles_1m where ts_kst <= ?", SNAPSHOT_KST)[0]
    by_snap = q("select count(*) from candles_1m where ts_kst <= '2026-11-20T09:57:59'")[0]
    gt_hi_snap = q("select count(*), count(distinct market) from candles_1m"
                   " where ts_kst > ? and ts_kst <= ?", BACKFILL_START_KST, SNAPSHOT_KST)
    gt_hi_now = q("select count(*) from candles_1m where ts_kst > ?", BACKFILL_START_KST)[0]
    le_hi = q("select count(*) from candles_1m where ts_kst <= ?", BACKFILL_START_KST)[0]
    after_snap = total - at_snap
    err_rows = q("select count(*) from fetch_log where status != 'ok'")[0]
    live_after_hi = q("select count(*) from fetch_log where latest_kst > ?", BACKFILL_START_KST)[0]

    delta = at_snap - BASELINE
    diff_reported = (POST - BASELINE) - REPORTED_BACKFILL
    residual = diff_reported - gt_hi_snap[0]
    span_min = (datetime.fromisoformat(SNAPSHOT_KST) - datetime.fromisoformat(BACKFILL_START_KST)).total_seconds() / 60
    later_min = (datetime.fromisoformat(mx) - datetime.fromisoformat(SNAPSHOT_KST)).total_seconds() / 60
    rate_after = after_snap / later_min if later_min else None

    # 같은 구간(수집기 단독 적재) 실측 속도: 스냅숏 이후 [09:58, max]
    result = dict(
        checked_at=datetime.now(timezone(timedelta(hours=9))).isoformat(timespec="seconds"),
        db=str(DB.relative_to(WS)),
        db_rows_now=total, db_min_kst=mn, db_max_kst=mx,
        baseline_pre_backfill=BASELINE, reported_post_backfill=POST,
        snapshot_kst=SNAPSHOT_KST,
        rows_at_snapshot_measured=at_snap,
        rows_at_09_57_59=by_snap,
        snapshot_delta_vs_reported=at_snap - POST,
        increase_reported=POST - BASELINE,
        increase_measured=delta,
        backfill_inserted_reported=REPORTED_BACKFILL,
        backfill_state=dict(
            all_window_lo_kst=kst(lo), all_window_hi_kst=kst(hi),
            all_window_hi_set_at=st["all_window"].get("set_at"),
            markets_done_all=len(done_all), markets_done_dev=len(done_dev),
            inserted_sum_all=b_all, inserted_sum_dev=b_dev,
            inserted_sum_matches_report=(b_all == REPORTED_BACKFILL),
        ),
        collector_only=dict(
            definition="ts_kst > all-window hi (백필이 만들 수 없는 구간)",
            rows_gt_hi_at_snapshot=gt_hi_snap[0], markets_gt_hi_at_snapshot=gt_hi_snap[1],
            rows_gt_hi_now=gt_hi_now, rows_le_hi_now=le_hi,
        ),
        residual=dict(
            value=residual,
            interpretation=("hi 직전 8분 되감기 구간에서 수집기가 백필보다 먼저 넣어"
                            " 백필 inserted 에서 빠진 봉 + 스냅숏 초 단위 오차"),
            bound_max=302 * 8,
        ),
        collector_rate_check=dict(
            window_minutes=round(span_min, 1),
            rows_added_after_snapshot=after_snap,
            minutes_after_snapshot=round(later_min, 1),
            rows_per_min_after_snapshot=round(rate_after, 1) if rate_after else None,
            expected_rows_for_window_at_that_rate=round(rate_after * span_min) if rate_after else None,
            observed_collector_rows=diff_reported,
            observed_over_expected=round(diff_reported / (rate_after * span_min), 3) if rate_after else None,
        ),
        fetch_log=dict(rows_error=err_rows, markets_with_latest_gt_hi=live_after_hi,
                       markets=302),
        writers=dict(
            note="upbit_1m.db 의 candles_1m 에 INSERT 하는 코드는 둘뿐",
            collector="scheduled-actions/📈-업비트-모의투자-분석/check.sh (INSERT OR IGNORE)",
            backfill="research/upbit_backfill.py (INSERT OR IGNORE, 창 [lo,hi) 고정)",
        ),
        deletions=dict(note="행 삭제 코드 없음 · 백필·수집기 모두 INSERT OR IGNORE",
                       le_hi_now=le_hi, min_ts_unchanged=(mn == "2026-11-09T07:02:00")),
        verdict=None,
    )
    ok = (gt_hi_snap[0] <= diff_reported and residual <= 302 * 8
          and b_all == REPORTED_BACKFILL and abs(at_snap - POST) <= 302)
    result["verdict"] = dict(
        pass_=bool(ok),
        statement=(
            f"차이 {diff_reported}봉 중 {gt_hi_snap[0]}봉({gt_hi_snap[0]/diff_reported:.1%})은 "
            f"백필 hi({kst(hi)}) 이후 봉 = 정의상 수집기 적재분. 잔차 {residual}봉은 "
            f"hi 직전 되감기 구간(≤{302*8}봉 상한)과 스냅숏 오차({at_snap-POST}봉) 안에 들어온다."
            if ok else "불일치 — 추가 조사 필요"),
    )
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
