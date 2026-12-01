#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_cutoff_1338.py — 제73차 과업3: 13:38:05 KST 시점의 실제 last_complete_cutoff(KR) 규명.

읽기 전용(mode=ro). 원본 코드·원장·DB를 고치지 않는다.

방법
  1) 지금 KR 1분봉 DB에서 **그 시각 이전에 존재했던 봉**만 골라(`ts_utc <= asof`) 최대 봉을 구한다.
     봉은 사후에 추가되기만 하므로, asof 시점의 `max(ts_utc)` 는 `max(ts_utc where ts_utc<=asof)` 다.
  2) research_universe.last_complete_cutoff(KR) 와 **같은 식**(마지막 봉의 KST 날짜 15:30)으로
     그 최대 봉에서 컷오프를 계산한다.
  3) 캐시(11-20 22:24 생성, cutoff 11-20 15:30)와의 차이로 재사용 조건 `< 86400s` 충족 여부를 판정한다.
  4) 논리 교차검증: Errno 30 traceback 이 save_universe 에 도달했다는 사실 자체가
     "재사용 조건 불만족"을 뜻하므로, 그 조건을 만족하는 가능한 컷오프 집합을 계산해 대조한다.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
KB = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
CACHE = WS / "research/reports/universe_KR_150_20261120.json"
OUT = WS / "research/.p73_work/p73_cutoff_1338.json"

ASOF = dt.datetime(2026, 11, 23, 13, 38, 5, tzinfo=KST)


def kr_cutoff(max_ts: int) -> int:
    loc = dt.datetime.fromtimestamp(int(max_ts), KST)
    return int(loc.replace(hour=15, minute=30, second=0, microsecond=0).timestamp())


def iso(epoch: int) -> str:
    return dt.datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def main() -> int:
    out = {"asof_kst": ASOF.isoformat(), "kr_db": str(KR_DB)}
    c = sqlite3.connect(f"file:{KR_DB}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    mx_now = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    mx_asof = c.execute("select max(ts_utc) from candles_1m where ts_utc<=?", (int(ASOF.timestamp()),)).fetchone()[0]
    out["kr_db_max_ts_now"] = {"epoch": int(mx_now), "kst": iso(mx_now)}
    out["kr_db_max_ts_asof_1338"] = {"epoch": int(mx_asof), "kst": iso(mx_asof)}
    out["last_complete_cutoff_at_1338"] = {"epoch": kr_cutoff(mx_asof), "kst": iso(kr_cutoff(mx_asof))}
    out["last_complete_cutoff_now"] = {"epoch": kr_cutoff(mx_now), "kst": iso(kr_cutoff(mx_now))}

    # 그 시각 몇 초 전후로 최대 봉이 어디까지 와 있었는지(수집 지연 여유 ±90초)
    band = {}
    for d in (-90, -30, 0, 30, 90):
        t = ASOF + dt.timedelta(seconds=d)
        m = c.execute("select max(ts_utc) from candles_1m where ts_utc<=?", (int(t.timestamp()),)).fetchone()[0]
        band[f"{d:+d}s"] = {"epoch": int(m), "kst": iso(m), "cutoff_kst": iso(kr_cutoff(m))}
    out["sensitivity_band"] = band

    # 11-23 장중 봉이 실제로 있었는가(시간대별 봉 수)
    day_start = int(dt.datetime(2026, 11, 23, 0, 0, tzinfo=KST).timestamp())
    day_end = int(dt.datetime(2026, 11, 24, 0, 0, tzinfo=KST).timestamp())
    rows = c.execute(
        "select cast((ts_utc-?)/3600 as integer) h, count(*), count(distinct symbol), min(ts_utc), max(ts_utc) "
        "from candles_1m where ts_utc>=? and ts_utc<? and ts_utc<=? group by h order by h",
        (day_start, day_start, day_end, int(ASOF.timestamp()))).fetchall()
    out["kr_2026_11_23_bars_before_1338_by_hour"] = [
        {"hour_kst": f"{int(r[0]):02d}", "bars": r[1], "symbols": r[2],
         "first": iso(r[3]), "last": iso(r[4])} for r in rows]
    c.close()

    cache = json.loads(CACHE.read_text(encoding="utf-8"))
    cache_cut = int(cache["cutoff_epoch"])
    out["legacy_cache"] = {
        "path": str(CACHE), "cutoff_epoch": cache_cut, "cutoff_kst": iso(cache_cut),
        "created_at": cache.get("created_at"), "n_picked": len(cache.get("symbols") or []),
        "universe_hash": cache.get("universe_hash"),
    }
    asof_cur = kr_cutoff(mx_asof)
    out["reuse_check_at_1338"] = {
        "abs_diff_s": abs(asof_cur - cache_cut),
        "threshold_s": 86400,
        "reuse": abs(asof_cur - cache_cut) < 86400,
        "days_diff": abs(asof_cur - cache_cut) / 86400,
    }
    # 논리 교차검증: save_universe 에 도달 ⇒ |cur-cache| >= 86400
    lo, hi = cache_cut - 86400 + 1, cache_cut + 86400 - 1
    out["reachability"] = {
        "cache_cutoff_kst": iso(cache_cut),
        "must_satisfy": "|cur - cache_cutoff| >= 86400 (그래야 save_universe 까지 간다)",
        "excluded_window_kst": [iso(lo), iso(hi)],
        "possible_cur": "KR 세션종료 라벨이므로 11-21 15:30 이후만 가능(11-22 15:30 = 일요일 봉 없음 → 11-20 유지, "
                        "실제로는 11-23 15:30)",
    }

    k = sqlite3.connect(f"file:{KB}?mode=ro", uri=True, timeout=20)
    k.execute("pragma query_only=1")
    out["prod_runs_kr_rotate_errors"] = [
        {"run_id": r[0], "at": r[1], "status": r[2], "sec": r[3], "detail": r[4]}
        for r in k.execute("select run_id,at,status,sec,detail_json from prod_runs "
                           "where market='KR' and stage='rotate' and status='error' order by at")]
    out["prod_state_kr"] = {r[0]: r[1] for r in k.execute(
        "select key,value from prod_state where market='KR' and key in ('next_stage','cutoff_gate')")}
    k.close()

    future_s = asof_cur - ASOF.timestamp()
    out["verdict"] = {
        "cutoff_at_1338_kst": iso(asof_cur),
        "is_future_label": future_s > 0,
        "future_s": future_s,
        "future_min": future_s / 60,
        "cause": "last_complete_cutoff(KR) 은 마지막 봉의 KST **날짜**의 15:30 을 세션종료 라벨로 돌려준다. "
                 "13:38 의 마지막 봉은 11-23 장중 봉이므로 라벨이 11-23 15:30(112분 뒤)이 된다. "
                 "장 마감 뒤 봉이 아니라 **장중 봉의 날짜**에서 나온 라벨이며, 72차 보고서의 "
                 "'세션 종료 후 봉'·'17시 이후 값의 소급' 표현은 틀렸다.",
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
