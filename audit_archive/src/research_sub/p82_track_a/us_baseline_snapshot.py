#!/usr/bin/env python3
"""82차 트랙A ① US 수집 결손 스냅샷 — 수리 **전** 상태를 그대로 떠 둔다.

제82차 지시서: "04시대 미복구 277종목·최대 손실 봉 수는 당시 추정치이므로 현재 결손 수치로
복사하지 말라" → 이 스크립트가 실행 시점의 실제 DB에서 종목별 마지막 정상 수신시각과
실제 누락 구간을 다시 계산해 고정한다.

출력: research/p82_track_a/us_baseline_snapshot_<stamp>.json (+ 사람이 읽는 요약은 stdout)
"""
import json
import sqlite3
import sys
import datetime as dt
from collections import defaultdict, Counter
from pathlib import Path

KST = dt.timezone(dt.timedelta(hours=9))
STATE = Path(sys.argv[1] if len(sys.argv) > 1 else
             "scheduled-actions/🇺🇸-미국주식-패턴-분석/state")
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "research/p82_track_a")
DB = STATE / "us_1m.db"


def k(ts, fmt="%m-%d %H:%M"):
    return dt.datetime.fromtimestamp(ts, KST).strftime(fmt)


def epoch(y, m, d, hh, mm):
    return int(dt.datetime(y, m, d, hh, mm, tzinfo=KST).timestamp())


# 2026-11-23(월) 미국 정규장 = 09:30–16:00 EST = 23:30 KST ~ 06:00 KST(+1)
SESS = (epoch(2026, 11, 23, 23, 30), epoch(2026, 11, 24, 6, 0))

con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
now = int(dt.datetime.now(KST).timestamp())

bars = defaultdict(list)
for sym, ts in con.execute(
        "select symbol, ts_utc from candles_1m where ts_utc between ? and ? order by symbol, ts_utc",
        (SESS[0] - 3600, SESS[1] + 4 * 3600)):
    bars[sym].append(ts)

receipts = {}
for sym, ts, rec in con.execute("select symbol, bar_ts, received_at from bar_receipts"):
    receipts[(sym, ts)] = rec

symbols = {}
for sym, ts in bars.items():
    in_sess = [t for t in ts if SESS[0] <= t <= SESS[1]]
    last = ts[-1]
    last_rec = receipts.get((sym, last))
    # 정규장 내부 누락 구간(인접 봉 간격 > 2분)
    gaps = []
    for a, b in zip(in_sess, in_sess[1:]):
        if b - a > 120:
            gaps.append({"from": k(a + 60), "to": k(b - 60), "minutes": (b - a) // 60 - 1,
                         "from_epoch": a + 60, "to_epoch": b - 60})
    head_gap = None
    if in_sess and in_sess[0] > SESS[0] + 60:
        head_gap = {"from": k(SESS[0]), "to": k(in_sess[0] - 60),
                    "minutes": (in_sess[0] - SESS[0]) // 60, "from_epoch": SESS[0],
                    "to_epoch": in_sess[0] - 60}
    tail_gap = None
    if in_sess and in_sess[-1] < SESS[1] - 60:
        tail_gap = {"from": k(in_sess[-1] + 60), "to": k(SESS[1]),
                    "minutes": (SESS[1] - in_sess[-1]) // 60, "from_epoch": in_sess[-1] + 60,
                    "to_epoch": SESS[1]}
    symbols[sym] = {
        "bars_session": len(in_sess),
        "first_bar": k(in_sess[0]) if in_sess else None,
        "last_bar": k(in_sess[-1]) if in_sess else None,
        "last_bar_epoch": in_sess[-1] if in_sess else None,
        "last_any_bar": k(last),
        "last_any_bar_epoch": last,
        "last_received_at": k(last_rec) if last_rec else None,
        "receive_lag_sec": (last_rec - last) if last_rec else None,
        "internal_gaps": gaps,
        "session_head_gap": head_gap,
        "session_tail_gap": tail_gap,
        "missing_minutes_session": (SESS[1] - SESS[0]) // 60 - len(in_sess),
    }

fetched = {}
for sym, st, msg in con.execute("select symbol, status, error_msg from fetch_log"):
    fetched[sym] = {"status": st, "error": msg}
cur = json.load(open(STATE / "collector_cursor.json", encoding="utf-8"))

sess_symbols = {s: v for s, v in symbols.items() if v["bars_session"] > 0}
gap_syms = {s: v for s, v in sess_symbols.items()
            if v["internal_gaps"] or v["session_head_gap"] or v["session_tail_gap"]}
tot_missing = sum(v["missing_minutes_session"] for v in sess_symbols.values())

summary = {
    "kind": "p82_track_a_us_baseline_snapshot",
    "taken_at": dt.datetime.now(KST).isoformat(timespec="seconds"),
    "db": str(DB),
    "db_bytes": DB.stat().st_size,
    "session_kst": [k(SESS[0]), k(SESS[1])],
    "session_minutes": (SESS[1] - SESS[0]) // 60,
    "symbols_with_session_bars": len(sess_symbols),
    "symbols_with_any_bar_in_window": len(symbols),
    "symbols_with_gap": len(gap_syms),
    "symbols_missing_ge_30min": sum(1 for v in sess_symbols.values() if v["missing_minutes_session"] >= 30),
    "symbols_missing_ge_100min": sum(1 for v in sess_symbols.values() if v["missing_minutes_session"] >= 100),
    "total_missing_symbol_minutes": tot_missing,
    "median_bars_per_symbol": sorted(v["bars_session"] for v in sess_symbols.values())[len(sess_symbols) // 2],
    "fetch_cap": cur.get("fetch_cap"),
    "universe_size": cur.get("universe_size"),
    "last_run_at": cur.get("last_run_at"),
    "next_symbol": cur.get("next_symbol"),
    "fetch_log_status": dict(Counter(v["status"] for v in fetched.values())),
    "per_symbol": symbols,
}
stamp = dt.datetime.now(KST).strftime("%Y%m%dT%H%M%S")
path = OUT / f"us_baseline_snapshot_{stamp}.json"
json.dump(summary, open(path, "w", encoding="utf-8"), ensure_ascii=False)
print("saved", path)
for kk in ("taken_at", "session_kst", "symbols_with_session_bars", "symbols_with_gap",
           "symbols_missing_ge_30min", "symbols_missing_ge_100min",
           "total_missing_symbol_minutes", "median_bars_per_symbol", "fetch_cap"):
    print(kk, "=", summary[kk])
print("fetch_log_status", summary["fetch_log_status"])
worst = sorted(sess_symbols.items(), key=lambda kv: -kv[1]["missing_minutes_session"])[:10]
for s, v in worst:
    print(s, v["bars_session"], "bars, missing", v["missing_minutes_session"],
          "head", v["session_head_gap"], "tail", v["session_tail_gap"],
          "gaps", len(v["internal_gaps"]))
