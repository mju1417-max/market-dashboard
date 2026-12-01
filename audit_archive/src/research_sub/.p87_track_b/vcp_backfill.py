#!/usr/bin/env python3
"""87차 트랙B (a) — KR_VCP 11-25 소급 채점 드라이버 (샌드박스 전용).

· 운영 상태 디렉터리(`scheduled-actions/🇰🇷-한국주식-패턴-분석/state`)는 **읽지도 쓰지도 않는다**.
· `.p87_track_b/vcp/` 사본에만 11-25 일봉을 수집하고, 운영과 같은 run_daily 로 평가한다.
· run_daily 의 after_close 게이트(15:45 이후에만 수집)는 이 드라이버가 우회하지 않는다:
  봉 수집은 여기서 직접 하고, run_daily 는 (after_close=False 이므로) 수집 없이 평가만 한다.
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import forward_tracker_kr_vcp as fv  # noqa: E402

SANDBOX = Path(__file__).resolve().parent / "vcp"
TARGET = "2026-11-25"
DB = SANDBOX / "kr_vcp_data.db"


def coverage(conn):
    uni = sorted(fv.universe_symbols(conn) | {"005930"})
    return {"universe": len(uni), "have_1125": fv.day_symbol_count(conn, TARGET),
            "coverage_pct": round(fv.coverage_of(conn, TARGET, len(uni)) * 100, 1),
            "db_max": fv.latest_date(conn),
            "complete_dates_tail": fv.complete_dates(conn, len(uni))[-4:]}


def main():
    passes = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    conn = fv.db_open(DB)
    log = []
    try:
        for i in range(passes):
            uni = sorted(fv.universe_symbols(conn) | {"005930"})
            if fv.day_symbol_count(conn, TARGET) >= 0.9 * len(uni):
                break
            t0 = time.monotonic()
            deadline = t0 + 110.0
            fetcher = fv.Fetcher(workers=10)
            got, left = fv.fetch_missing_bars(conn, fetcher, deadline, TARGET, uni, verbose=False)
            log.append({"pass": i + 1, "fetched": got, "left": left,
                        "seconds": round(time.monotonic() - t0, 1), **coverage(conn)})
        out = fv.run_daily(SANDBOX, budget=60.0, dry_run=False, verbose=False)
        out["collect_passes"] = log
        out["coverage_after"] = coverage(conn)
        print(json.dumps(out, ensure_ascii=False, indent=1))
        (SANDBOX / "backfill_result.json").write_text(
            json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
