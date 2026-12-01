#!/usr/bin/env python3
"""82차 트랙A ①-2 US 정규장 누락 백필 (2026-11-24).

배경: `check.sh`가 증분 요청 창을 `now-4h`로 잘라, 수집이 4시간 넘게 밀린 종목은
그 앞부분 봉이 **영구 소실**됐다(2026-11-24 00:57~04:00 크레딧 정지 뒤).
`us_incremental_window.patch`로 창 절단은 고쳤고, 이 스크립트는 **이미 커서가 지나가 버린**
구간을 종목별로 다시 요청해 채운다.

원칙
  · 원천 DB에는 `INSERT OR IGNORE`로만 쓴다(이미 있는 봉은 절대 덮어쓰지 않는다).
  · 백필 봉의 **실제 복구시각**을 `bar_receipts.received_at`에 남기고(기존 최초 수신시각 보존),
    같은 내용을 JSONL 원장에 한 줄씩 남긴다 → 과거 재연구에는 쓰고, 독립 실시간 추천 실적에서는 뺀다.
  · 제공자(Yahoo chart 1m)에 요청한 창과 응답한 봉을 그대로 기록해
    "거래가 없던 분"과 "가져오지 못한 분"을 응답 근거로 구분한다.
  · 429/네트워크 오류는 지수 백오프로 재시도하고, 연속 429가 길면 그 청크를 멈춘다(정상 수집 보호).
  · 신호·장부·텔레그램은 절대 건드리지 않는다(이 스크립트는 봉과 수신기록만 쓴다).

사용
  python3 research/p82_track_a/us_backfill.py --list-targets
  python3 research/p82_track_a/us_backfill.py --run --limit 400 --offset 0 --pause 0.4
  python3 research/p82_track_a/us_backfill.py --report      # 복구 전후 결손표
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
STATE = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"
DB = STATE / "us_1m.db"
OUT = ROOT / "research" / "p82_track_a"
LEDGER = OUT / "us_backfill_ledger_20261124.jsonl"
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
UA = {"Accept": "application/json, text/plain, */*",
      "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0"}

# 2026-11-23(월) 미국 정규장 09:30–16:00 EST = 23:30 KST ~ 06:00 KST(+1)
SESS_S = int(datetime(2026, 11, 23, 23, 30, tzinfo=KST).timestamp())
SESS_E = int(datetime(2026, 11, 24, 6, 0, tzinfo=KST).timestamp())
SESS_MIN = (SESS_E - SESS_S) // 60


def k(ts, fmt="%m-%d %H:%M"):
    return datetime.fromtimestamp(ts, KST).strftime(fmt)


def kfull(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")


def connect(write=False):
    if write:
        con = sqlite3.connect(DB, timeout=20)
        con.execute("PRAGMA busy_timeout=20000")
        return con
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=20)
    con.execute("PRAGMA query_only=ON")
    return con


def session_runs(ts_list):
    """정규장 안에서 '연속으로 비어 있는 분' 구간 목록 [(from_epoch, to_epoch, minutes)]."""
    runs, prev = [], SESS_S - 60
    for t in ts_list:
        if t < SESS_S or t > SESS_E:
            continue
        if t - prev > 120:
            runs.append((prev + 60, t - 60, (t - prev) // 60 - 1))
        prev = t
    if prev < SESS_E:
        runs.append((prev + 60, SESS_E, (SESS_E - prev) // 60))
    return runs


def targets(min_run_min=1):
    con = connect()
    per = defaultdict(list)
    for sym, ts in con.execute(
            "select symbol, ts_utc from candles_1m where ts_utc between ? and ? order by symbol, ts_utc",
            (SESS_S - 60, SESS_E + 60)):
        per[sym].append(ts)
    con.close()
    out = []
    for sym, ts in per.items():
        runs = session_runs(ts)
        worst = max((r[2] for r in runs), default=0)
        if worst >= min_run_min:
            out.append({"symbol": sym, "bars_session": len([t for t in ts if SESS_S <= t <= SESS_E]),
                        "max_run_min": worst, "missing_min": SESS_MIN - len([t for t in ts if SESS_S <= t <= SESS_E]),
                        "runs": runs})
    out.sort(key=lambda r: -r["max_run_min"])
    return out


def fetch_window(ysym, p1, p2, timeout=10):
    url = CHART.format(sym=ysym) + "?interval=1m&includePrePost=true&period1=%d&period2=%d" % (p1, p2)
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read(4_194_304).decode("utf-8"))


def parse(sym, ydata, now_utc):
    chart = ydata.get("chart") or {}
    results = chart.get("result") or []
    err = chart.get("error") or {}
    if not results:
        raise RuntimeError((err.get("description") or "empty chart result")[:160])
    res = results[0] or {}
    ts_list = res.get("timestamp") or []
    quote = (res.get("indicators", {}).get("quote") or [{}])[0]
    o = quote.get("open") or []
    h = quote.get("high") or []
    l = quote.get("low") or []
    c = quote.get("close") or []
    v = quote.get("volume") or []
    rows = []
    for t, oo, hh, ll, cc, vv in zip(ts_list, o, h, l, c, v):
        if t is None or t >= now_utc or None in (oo, hh, ll, cc):
            continue
        rows.append((sym, int(t), datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                     float(oo), float(hh), float(ll), float(cc), float(vv or 0)))
    return rows


def run(limit, offset, pause, min_run_min):
    tgt = targets(min_run_min)
    todo = tgt[offset:offset + limit] if limit else tgt[offset:]
    now = int(time.time())
    # 정규장 시작 1시간 전(프리마켓 꼬리) ~ 지금까지 한 번에 요청한다. 응답 ≈ 500봉(수십 KB).
    p1 = SESS_S - 3600
    p2 = now
    con = connect(write=True)
    done_path = OUT / "us_backfill_done.json"
    done = set(json.load(open(done_path, encoding="utf-8"))) if done_path.exists() else set()
    stats = {"requested": 0, "ok": 0, "empty": 0, "error": 0, "http429": 0,
             "bars_returned": 0, "bars_inserted": 0, "receipts": 0, "started": kfull(now)}
    led = open(LEDGER, "a", encoding="utf-8")
    streak429 = 0
    t0 = time.time()
    for item in todo:
        sym = item["symbol"]
        if sym in done:
            continue
        ysym = sym.replace(".", "-")
        for attempt in range(3):
            try:
                ydata = fetch_window(ysym, p1, p2)
                rows = parse(sym, ydata, now)
                break
            except urllib.error.HTTPError as he:
                if he.code == 429:
                    stats["http429"] += 1
                    streak429 += 1
                    wait = min(30, 3 * streak429)
                    time.sleep(wait)
                    if streak429 >= 5:
                        print("ABORT chunk: 5 consecutive 429 (protected live collection)")
                        stats["aborted_429"] = True
                        led.close()
                        con.close()
                        json.dump(sorted(done), open(done_path, "w"))
                        return stats
                    continue
                rows = None
                err = "HTTP %s" % he.code
                break
            except Exception as exc:  # noqa: BLE001
                rows = None
                err = str(exc)[:160]
                time.sleep(0.5 * (attempt + 1))
        else:
            rows, err = None, "retry_exhausted"
        stats["requested"] += 1
        rec = {"symbol": sym, "p1": p1, "p2": p2, "p1_kst": kfull(p1), "p2_kst": kfull(p2),
               "requested_at": kfull(int(time.time())), "ok": False}
        if rows is None:
            stats["error"] += 1
            rec["error"] = err
        else:
            streak429 = 0
            stats["ok"] += 1
            stats["bars_returned"] += len(rows)
            if not rows:
                stats["empty"] += 1
            try:
                before = con.total_changes
                con.executemany(
                    "INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
                inserted = con.total_changes - before
                recv = int(time.time())
                pairs = [(sym, r[1], recv) for r in rows]
                b2 = con.total_changes
                con.executemany("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at)"
                                " VALUES (?, ?, ?)", pairs)
                rec["receipts_added"] = con.total_changes - b2
                con.commit()
                stats["bars_inserted"] += inserted
                stats["receipts"] += rec["receipts_added"]
                sess_rows = [r for r in rows if SESS_S <= r[1] <= SESS_E]
                rec.update({"ok": True, "bars": len(rows), "bars_in_session": len(sess_rows),
                            "inserted": inserted, "recovered_at": kfull(recv),
                            "before_bars_session": item["bars_session"],
                            "before_missing_min": item["missing_min"],
                            "max_run_before": item["max_run_min"]})
            except sqlite3.OperationalError as exc:
                stats["error"] += 1
                rec["error"] = "db:%s" % exc
                con.rollback()
        led.write(json.dumps(rec, ensure_ascii=False) + "\n")
        led.flush()
        done.add(sym)
        if stats["requested"] % 50 == 0:
            print("... %d/%d  %.1fs  inserted=%d 429=%d err=%d" % (
                stats["requested"], len(todo), time.time() - t0, stats["bars_inserted"],
                stats["http429"], stats["error"]), flush=True)
        time.sleep(pause)
    led.close()
    con.close()
    json.dump(sorted(done), open(done_path, "w"))
    stats["elapsed_s"] = round(time.time() - t0, 1)
    print(json.dumps(stats, ensure_ascii=False))
    return stats


def report():
    """복구 전후 결손표 — 기준선 스냅샷(수리 전)과 제공자 응답을 종목별로 맞춘다."""
    con = connect()
    per = defaultdict(list)
    for sym, ts in con.execute(
            "select symbol, ts_utc from candles_1m where ts_utc between ? and ? order by symbol, ts_utc",
            (SESS_S - 60, SESS_E + 60)):
        per[sym].append(ts)
    con.close()
    ledger = defaultdict(list)
    if LEDGER.exists():
        for line in open(LEDGER, encoding="utf-8"):
            r = json.loads(line)
            ledger[r["symbol"]].append(r)
    snaps = sorted(OUT.glob("us_baseline_snapshot_*.json"))
    base = json.load(open(snaps[-1], encoding="utf-8"))["per_symbol"] if snaps else {}
    rows = []
    for sym, ts in per.items():
        in_sess = [t for t in ts if SESS_S <= t <= SESS_E]
        runs = session_runs(in_sess)
        b = base.get(sym, {})
        led = [r for r in ledger.get(sym, []) if r.get("ok")]
        provider_sess = max((r.get("bars_in_session", 0) for r in led), default=None)
        rows.append({
            "symbol": sym,
            "bars_before": b.get("bars_session"),
            "bars_after": len(in_sess),
            "recovered_bars": (len(in_sess) - b.get("bars_session")) if b.get("bars_session") is not None else None,
            "provider_bars_in_window": provider_sess,
            "missing_after": SESS_MIN - len(in_sess),
            "max_run_after_min": max((r[2] for r in runs), default=0),
            "runs_after": [[k(a), k(bb), m] for a, bb, m in runs][:5],
            "first_missing_after": k(runs[0][0]) if runs else None,
            "last_missing_after": k(runs[-1][1]) if runs else None,
            "provider_no_data_min": (SESS_MIN - provider_sess) if provider_sess is not None else None,
            "recovered_at": led[0]["recovered_at"] if led else None,
            "provider_error": (ledger.get(sym) or [{}])[-1].get("error"),
            "provider_explained": (provider_sess is not None
                                   and (SESS_MIN - len(in_sess)) <= (SESS_MIN - provider_sess) + 1),
        })
    rows.sort(key=lambda r: -(r["missing_after"] or 0))
    tot = {
        "symbols": len(rows),
        "bars_before_total": sum(r["bars_before"] or 0 for r in rows),
        "bars_after_total": sum(r["bars_after"] or 0 for r in rows),
        "recovered_total": sum(r["recovered_bars"] or 0 for r in rows),
        "symbols_with_gap_after": sum(1 for r in rows if r["missing_after"] > 0),
        "missing_after_total": sum(r["missing_after"] for r in rows),
        "symbols_fully_restored": sum(1 for r in rows if r["missing_after"] == 0),
        "symbols_provider_queried": sum(1 for r in rows if r["provider_bars_in_window"] is not None),
        "symbols_provider_explained": sum(1 for r in rows if r["provider_explained"]),
        "provider_no_data_total": sum((r["provider_no_data_min"] or 0) for r in rows),
        "symbols_perfect": sum(1 for r in rows if r["missing_after"] == 0),
    }
    out = {"kind": "p82_track_a_us_recovery_table", "generated_at": kfull(int(time.time())),
           "session_kst": [kfull(SESS_S), kfull(SESS_E)], "session_minutes": SESS_MIN,
           "totals": tot, "per_symbol": rows}
    path = OUT / "us_recovery_table.json"
    json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False)
    print(json.dumps(tot, ensure_ascii=False, indent=1))
    print("saved", path)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--list-targets", action="store_true")
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument("--pause", type=float, default=0.4)
    ap.add_argument("--min-run", type=int, default=1, help="이 길이(분) 이상 연속 결손 종목만 대상")
    a = ap.parse_args()
    if a.list_targets:
        t = targets(a.min_run)
        print("targets:", len(t))
        for x in t[:15]:
            print(x["symbol"], "bars", x["bars_session"], "maxrun", x["max_run_min"])
        print(json.dumps({"targets": len(t),
                          "sum_missing_min": sum(x["missing_min"] for x in t),
                          "max_run_ge5": sum(1 for x in t if x["max_run_min"] >= 5),
                          "max_run_ge30": sum(1 for x in t if x["max_run_min"] >= 30)}))
    elif a.run:
        run(a.limit, a.offset, a.pause, a.min_run)
    elif a.report:
        report()
    else:
        ap.print_help()
