#!/usr/bin/env python3
"""82차 트랙A ② KR 2026-11-24 개장 5·15·30·60분 실측.

원칙(지시서): "이미 지난 시점은 당시 예약 로그가 있는 경우에만 실측으로 인정한다."
  → 각 시점의 값은 **그 시점에 이 스크립트가 찍은 스냅샷**(또는 그 시점 예약 실행 로그)만 인정한다.
    지금 돌려 과거 시점을 역산한 값은 `derived`로 표시하고 실측과 섞지 않는다.

각 시점에 남기는 것
  · 전체 대상(fetch_log 종목수) / 봉을 받은 종목 / 개장 전 이력이 충분한 종목(60·240봉)
  · 개장 후 누적 봉 수, 종목별 첫 봉 지연(초)
  · 평가·신호: surge_patterns.json 의 오늘 감지 건수, 전진검증 장부의 오늘 신호·체결
  · 제외 사유: 이력 부족 / 가격 하한 / 거래대금 하한 / 스냅샷 없음 등 분해

사용
  python3 research/p82_track_a/kr_open_measure.py --snapshot      # 지금 시점 스냅샷
  python3 research/p82_track_a/kr_open_measure.py --table         # 5·15·30·60분 표
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
KR = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
DB = KR / "kr_1m.db"
OUT = ROOT / "research" / "p82_track_a" / "kr_open"
DATE = "2026-11-24"
OPEN = int(datetime(2026, 11, 24, 9, 0, tzinfo=KST).timestamp())
CLOSE = int(datetime(2026, 11, 24, 15, 30, tzinfo=KST).timestamp())
POINTS = (5, 15, 30, 60)


def k(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%H:%M:%S")


def snap():
    OUT.mkdir(parents=True, exist_ok=True)
    now = int(datetime.now(KST).timestamp())
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=20)
    con.execute("PRAGMA query_only=ON")
    universe = [r[0] for r in con.execute("select symbol from fetch_log where status='ok'")]
    rows = con.execute(
        "select symbol, count(*), min(ts_utc), max(ts_utc) from candles_1m "
        "where ts_utc >= ? and ts_utc <= ? group by symbol", (OPEN, OPEN + 3600 * 3)).fetchall()
    hist = {s: n for s, n in con.execute(
        "select symbol, count(*) from candles_1m where ts_utc < ? "
        "and ts_utc >= ? group by symbol", (OPEN, OPEN - 86400))}
    # 개장 전 20거래일 이력(일봉 판단용 대용): 개장 전 1분봉 누적
    hist_before = {s: n for s, n in con.execute(
        "select symbol, count(*) from candles_1m where ts_utc < ? group by symbol", (OPEN,))}
    total_before = con.execute("select count(*) from candles_1m where ts_utc < ?", (OPEN,)).fetchone()[0]
    con.close()
    got = {s: (n, a, b) for s, n, a, b in rows if b <= now}
    first_delay = sorted(((a - OPEN, s) for s, n, a, b in rows), key=lambda x: x[0])
    pats = json.load(open(KR / "surge_patterns.json", encoding="utf-8")) if (KR / "surge_patterns.json").exists() else {}
    det_today = [d for d in (pats.get("surges") or [])
                 if str(d.get("detected_at") or "").startswith(DATE)]
    s16 = json.load(open(KR / "forward_trades_kr_s16.json", encoding="utf-8")) if (KR / "forward_trades_kr_s16.json").exists() else {}
    vcp = json.load(open(KR / "forward_trades_kr_vcp.json", encoding="utf-8")) if (KR / "forward_trades_kr_vcp.json").exists() else {}
    snapd = {
        "kind": "kr_open_snapshot", "at": datetime.fromtimestamp(now, KST).isoformat(timespec="seconds"),
        "at_hm": k(now), "minutes_after_open": round((now - OPEN) / 60, 2),
        "in_session": OPEN <= now <= CLOSE + 1800,
        "universe": len(universe),
        "symbols_received": len(got),
        "bars_after_open": sum(n for n, a, b in got.values()),
        "symbols_hist_ge_60": sum(1 for s in got if hist.get(s, 0) >= 60),
        "symbols_hist_ge_240": sum(1 for s in got if hist.get(s, 0) >= 240),
        "symbols_hist_before_open_ge_240": sum(1 for n in hist_before.values() if n >= 240),
        "bars_before_open": total_before,
        "first_bar_delay_s": {"median": (first_delay[len(first_delay) // 2][0] if first_delay else None),
                              "p90": (first_delay[int(len(first_delay) * 0.9)][0] if first_delay else None),
                              "first": (first_delay[0] if first_delay else None)},
        "detections_today": len(det_today),
        "detections_today_basis": {},
        "s16_last_status": (s16.get("last_status") or {}),
        "vcp_last_status": (vcp.get("last_status") or {}),
        "exclusions": {
            "no_bar_since_open": len(universe) - len(got),
            "hist_lt_60": sum(1 for s in got if hist.get(s, 0) < 60),
        },
        "received_symbols": sorted(got),
    }
    for d in det_today:
        b = d.get("basis") or "?"
        snapd["detections_today_basis"][b] = snapd["detections_today_basis"].get(b, 0) + 1
    path = OUT / f"snap_{DATE.replace('-', '')}_{datetime.fromtimestamp(now, KST).strftime('%H%M%S')}.json"
    json.dump(snapd, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({x: snapd[x] for x in ("at_hm", "minutes_after_open", "universe",
                                            "symbols_received", "bars_after_open",
                                            "symbols_hist_ge_60", "symbols_hist_ge_240",
                                            "detections_today", "exclusions")},
                     ensure_ascii=False))
    print("saved", path)
    return snapd


def derive():
    """봉 시각으로 5/15/30/60분 시점의 커버리지를 **역산**한다(봉 시각은 불변이므로 가능).
    단, 이는 '그 시점 DB에 있었어야 할 봉'이지 '그 시점 런너가 실제로 평가한 종목'이 아니다.
    실측(스냅샷)과 구분해 derived 로 표기한다."""
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=20)
    out = {}
    for pt in POINTS:
        t = OPEN + pt * 60
        n, s = con.execute("select count(*), count(distinct symbol) from candles_1m "
                           "where ts_utc >= ? and ts_utc <= ?", (OPEN, t)).fetchone()
        # 그 시점에 **수신되어 DB에 있던** 봉(도착시각 기준) — 런너가 실제로 볼 수 있던 양
        vn, vs = con.execute("select count(*), count(distinct symbol) from bar_receipts "
                             "where received_at <= ? and bar_ts > ?", (t, OPEN)).fetchone()
        out[pt] = {"bars": n, "symbols": s, "received_by_t": vn, "symbols_received_by_t": vs}
    con.close()
    return out


def table():
    snaps = []
    for p in sorted(OUT.glob("snap_*.json")):
        d = json.load(open(p, encoding="utf-8"))
        snaps.append(d)
    rows = []
    for pt in POINTS:
        ranked = sorted(snaps, key=lambda x: abs(x["minutes_after_open"] - pt))
        best = ranked[0] if ranked else None
        cand = [best] if best and abs(best["minutes_after_open"] - pt) <= 3 else []
        rows.append({"point_min": pt,
                     "measured": bool(cand),
                     "at": cand[0]["at_hm"] if cand else None,
                     "lag_min": round(cand[0]["minutes_after_open"] - pt, 1) if cand else None,
                     "universe": cand[0]["universe"] if cand else None,
                     "symbols_received": cand[0]["symbols_received"] if cand else None,
                     "bars_after_open": cand[0]["bars_after_open"] if cand else None,
                     "hist_ge_60": cand[0]["symbols_hist_ge_60"] if cand else None,
                     "hist_ge_240": cand[0]["symbols_hist_ge_240"] if cand else None,
                     "detections": cand[0]["detections_today"] if cand else None,
                     "no_bar": cand[0]["exclusions"]["no_bar_since_open"] if cand else None,
                     "hist_lt_60": cand[0]["exclusions"]["hist_lt_60"] if cand else None})
    derived = derive()
    for r in rows:
        r["derived_bars"] = derived[r["point_min"]]["bars"]
        r["derived_symbols"] = derived[r["point_min"]]["symbols"]
        r["received_by_t_bars"] = derived[r["point_min"]]["received_by_t"]
        r["received_by_t_symbols"] = derived[r["point_min"]]["symbols_received_by_t"]
    out = {"kind": "kr_open_5_15_30_60", "derived": derived, "date": DATE, "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
           "open_kst": k(OPEN), "points": rows, "snapshot_count": len(snaps),
           "note": "측정 시점이 기준(±)보다 늦으면 lag_min을 함께 표기한다. 지난 시점 역산값은 쓰지 않는다."}
    json.dump(out, open(OUT / "table_5_15_30_60.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    for r in rows:
        print(r)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", action="store_true")
    ap.add_argument("--table", action="store_true")
    ap.add_argument("--derive", action="store_true")
    a = ap.parse_args()
    if a.snapshot:
        snap()
    elif a.table:
        table()
    elif a.derive:
        print(json.dumps(derive(), ensure_ascii=False))
    else:
        ap.print_help()
