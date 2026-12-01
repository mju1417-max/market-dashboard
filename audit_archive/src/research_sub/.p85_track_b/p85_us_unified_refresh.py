#!/usr/bin/env python3
"""제85차 트랙B — US 라이브+아카이브 **겹침(overlap) 정밀 대조** 오프라인 단계.

왜 분리했나: 겹침 EXISTS 조인은 라이브 DB 가 뜨거운 5분 푸시 경로에서 실측 60초대까지
튄다. 그래서 푸시는 캐시된 겹침값(과 측정 시각)만 읽고, 정밀 대조는 이 스크립트가 맡는다.

  · 이력 파일 서명(경로·크기·mtime)별로 겹침 행 수를 다시 센다.
  · `candle_bars_cache.json` 에 `us_overlap` 으로 저장한다(대시보드가 읽는다).
  · 읽기 전용(mode=ro). 어떤 행도 쓰지 않는다.

실행: python3 research/.p85_track_b/p85_us_unified_refresh.py [--state-dir DIR]
권장: US 절체·대규모 백필 직후 1회, 그 외 주 1회.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(ROOT / "research"))
import us_history  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=None,
                    help="캐시를 쓸 state 디렉터리(기본: research — 로컬 실행용)")
    a = ap.parse_args()
    state = Path(a.state_dir) if a.state_dir else (ROOT / "research")
    live = us_history.LIVE
    files = [Path(p) for p in us_history.history_files() if Path(p).exists()]
    sig = [[str(p), p.stat().st_size, int(p.stat().st_mtime)] for p in files]
    t0 = time.time()
    con = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=60)
    try:
        live_n, live_min, live_max = con.execute("SELECT COUNT(*), MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
        archive = 0
        overlap = 0
        per_file = []
        file_mins = []
        for p in files:
            con.execute("ATTACH DATABASE ? AS h", ("file:%s?mode=ro" % p,))
            n, mn, mx = con.execute("SELECT COUNT(*), MIN(ts_utc), MAX(ts_utc) FROM h.candles_1m").fetchone()
            archive += n
            dup = 0
            method = "time_range_disjoint"
            if mx is not None and live_min is not None and mx >= live_min:
                dup = con.execute(
                    "SELECT COUNT(*) FROM h.candles_1m x WHERE EXISTS "
                    "(SELECT 1 FROM main.candles_1m m WHERE m.symbol=x.symbol AND m.ts_utc=x.ts_utc)"
                ).fetchone()[0]
                method = "exact_union"
            overlap += int(dup or 0)
            if mx is not None:
                file_mins.append(int(mn))
            per_file.append({"name": p.name, "bars": int(n), "overlap_rows": int(dup or 0),
                             "method": method,
                             "from": datetime.fromtimestamp(mn, KST).strftime("%Y-%m-%dT%H:%M:%S") if mn else None,
                             "to": datetime.fromtimestamp(mx, KST).strftime("%Y-%m-%dT%H:%M:%S") if mx else None})
            con.execute("DETACH DATABASE h")
        # 교차 확인: 뷰 기반 고유 건수(가장 느리지만 독립 계산)
        con.close()
        con2 = us_history.connect_us()
        unified_view = con2.execute("SELECT COUNT(*) FROM candles_1m_all").fetchone()[0]
        con2.close()
    finally:
        try:
            con.close()
        except Exception:
            pass
    unified = int(live_n) + int(archive) - int(overlap)
    out = {
        "live_bars": int(live_n), "archive_bars": int(archive), "overlap_rows": int(overlap),
        "unified_bars": unified, "unified_view_bars": int(unified_view),
        "unified_matches_view": bool(unified == int(unified_view)),
        "from": datetime.fromtimestamp(min([int(live_min)] + file_mins), KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "to": datetime.fromtimestamp(live_max, KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "files": per_file,
        "seconds": round(time.time() - t0, 2),
        "checked_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
    }
    cache_p = state / "candle_bars_cache.json"
    cache = {}
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
    except Exception:
        cache = {}
    cache["us_overlap"] = {"signature": sig, "rows": int(overlap),
                           "checked_at": out["checked_at"], "method": "exact_union",
                           "detail": out}
    cache.pop("us_history", None)   # 다음 푸시가 새 겹침값으로 다시 조립하게 한다
    tmp = cache_p.with_suffix(".tmp")
    tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, cache_p)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    print("saved", cache_p)
    return 0 if out["unified_matches_view"] else 1


if __name__ == "__main__":
    sys.exit(main())
