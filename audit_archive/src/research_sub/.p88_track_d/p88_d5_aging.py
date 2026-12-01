#!/usr/bin/env python3
"""88차 트랙D — '보관 범위보다 오래된 백필 → 아카이브 직행' 라우팅 사본 시험.

시험 대상(샌드박스): 88차가 방금 절체를 재현한 사본 `research/.p88_track_d/sbx_us2/state`
  · 라이브 1,996,960행(ET 11-23~25 + 커서), 최신 부품 731,930행(ET 11-17~11-20)
  · 보관 창 = ET 11-23 00:00 이후

규칙(수집기 patch 후보)
  · 응답 봉의 ts_utc 가 보관 창 안  → 라이브
  · 보관 창 밖                      → **최신 아카이브 부품**
  · 둘 다 `INSERT OR IGNORE`(기존 값 불변), 영수증도 같은 목적지에 OR IGNORE

검증
  1) 실제 넓은 백필(종목 8개, range=5d)을 규칙대로 적재 → 라이브/부품 분배 수
  2) 라이브 내부 중복 키 0, 라이브∩부품 0(신규 겹침 0)
  3) 같은 응답을 한 번 더 라우팅 → 신규 0(멱등)
  4) 충돌 주입: 부품에 이미 있는 키를 다른 값으로 라우팅 → 값 불변·행 증가 0
산출: research/.p88_track_d/d5_aging.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
SBX = "<WORKSPACE>/research/.p88_track_d/sbx_us2/state"
LIVE = f"{SBX}/us_1m.db"
MAN = f"{SBX}/archive/us_history_manifest.json"
OUT = "<WORKSPACE>/research/.p88_track_d/d5_aging.json"
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
CUT_UTC = 1795410000          # 2026-11-23T05:00:00Z = ET 11-23 00:00


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def fetch_5d(sym):
    url = CHART.format(sym=sym.replace(".", "-")) + "?range=5d&interval=1m&includePrePost=true"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as r:
        d = json.load(r)
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return []
    r0 = res[0]
    ts = r0.get("timestamp") or []
    q = r0["indicators"]["quote"][0]
    rows = {}
    for i, t in enumerate(ts):
        if q["close"][i] is None:
            continue
        m = t - t % 60
        rows[m] = (sym, m, datetime.fromtimestamp(m, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                   q["open"][i] or 0, q["high"][i] or 0, q["low"][i] or 0,
                   q["close"][i] or 0, q["volume"][i] or 0)
    return [rows[k] for k in sorted(rows)]


def route(con, rows, now):
    """라우팅 규칙의 참조 구현. 반환: 분배 수."""
    per = {"live": 0, "archive": 0, "already": 0}
    for r in rows:
        tgt = "main" if r[1] >= CUT_UTC else "h"
        cur = con.execute(f"INSERT OR IGNORE INTO {tgt}.candles_1m VALUES (?,?,?,?,?,?,?,?)", r)
        if cur.rowcount:
            per["live" if tgt == "main" else "archive"] += 1
        else:
            per["already"] += 1
        con.execute(f"INSERT OR IGNORE INTO {tgt}.bar_receipts VALUES (?,?,?)", (r[0], r[1], now))
    con.commit()
    return per


def counts(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
    d = {"rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "bytes": os.path.getsize(p),
         "per_et_date": {r[0]: r[1] for r in c.execute(
             "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")},
         "dup_keys": c.execute("select count(*) from (select symbol,ts_utc,count(*) n "
                               "from candles_1m group by 1,2 having n>1)").fetchone()[0]}
    c.close()
    return d


def main():
    man = json.load(open(MAN))
    newest = [p for p in man["history_files"] if "pre20261123_20261126T152513" in p]
    newest = newest[0] if newest else man["history_files"][-1]
    c = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=120)
    stale = [r[0] for r in c.execute(
        "select symbol from (select symbol, max(ts_utc) m from candles_1m group by 1) "
        "where m < ? order by m limit 200", (CUT_UTC,))]
    c.close()
    picks = [s for s in stale if "$" not in s and "-" not in s][:8]
    log(f"보관 창 밖 커서 종목 {len(stale)}개 중 시험 대상 {len(picks)}: {picks}")

    before, abefore = counts(LIVE), counts(newest)
    res = {"kind": "p88_aging_trial", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "rule": "보관 창(ET 11-23 이후)=라이브, 그 이전=최신 아카이브 부품, 둘 다 INSERT OR IGNORE",
           "cutoff_et": "2026-11-23", "cutoff_utc": CUT_UTC, "targets": picks,
           "archive_part": os.path.basename(newest),
           "before": {"live": before, "archive": abefore}}

    lc = sqlite3.connect(LIVE, timeout=180)
    lc.execute("pragma busy_timeout=180000")
    lc.execute("pragma journal_mode=delete")
    lc.execute("pragma synchronous=OFF")
    lc.execute("ATTACH DATABASE ? AS h", (f"file:{newest}",))
    now = int(time.time())
    per, rows_cache = {}, {}
    for sym in picks:
        rows = fetch_5d(sym)
        rows_cache[sym] = rows
        per[sym] = {"fetched": len(rows), **route(lc, rows, now),
                    "oldest": datetime.fromtimestamp(rows[0][1], KST).isoformat() if rows else None,
                    "newest": datetime.fromtimestamp(rows[-1][1], KST).isoformat() if rows else None}
        log(f"  {sym}: {per[sym]}")

    # 멱등 재실행: 같은 응답을 한 번 더
    per2 = {}
    for sym in picks:
        per2[sym] = route(lc, rows_cache[sym], now)
    lc.close()
    res["per_symbol"] = per
    res["rerun"] = per2
    res["rerun_new_rows"] = sum(v["live"] + v["archive"] for v in per2.values())

    after, aafter = counts(LIVE), counts(newest)
    res["after"] = {"live": after, "archive": aafter,
                    "live_rows_delta": after["rows"] - before["rows"],
                    "live_bytes_delta": after["bytes"] - before["bytes"],
                    "archive_rows_delta": aafter["rows"] - abefore["rows"],
                    "archive_bytes_delta": aafter["bytes"] - abefore["bytes"]}

    # 라이브∩부품(신규 겹침 0) + 부품 내부 중복
    c = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=180)
    c.execute("ATTACH DATABASE ? AS h", (f"file:{newest}?mode=ro",))
    res["overlap_live_vs_part"] = c.execute(
        "select count(*) from (select symbol,ts_utc from main.candles_1m intersect "
        "select symbol,ts_utc from h.candles_1m)").fetchone()[0]
    res["overlap_live_vs_part_targets"] = c.execute(
        f"select count(*) from (select symbol,ts_utc from main.candles_1m where symbol in "
        f"({','.join('?' * len(picks))}) intersect select symbol,ts_utc from h.candles_1m "
        f"where symbol in ({','.join('?' * len(picks))}))", picks + picks).fetchone()[0]
    c.close()

    # 충돌 주입: 부품에 이미 있는 키(ET 11-20)를 다른 close 로 라우팅 → 값 불변·행 증가 0
    pc = sqlite3.connect(f"file:{newest}?mode=ro", uri=True, timeout=120)
    key = pc.execute("select symbol,ts_utc,ts_kst,open,high,low,close,volume from candles_1m "
                     "where ts_utc < ? order by symbol, ts_utc limit 1", (CUT_UTC,)).fetchone()
    pc.close()
    conflict = {"key": key[:2], "orig_close": key[6]}
    lc = sqlite3.connect(LIVE, timeout=180)
    lc.execute("ATTACH DATABASE ? AS h", (f"file:{newest}",))
    n_before = lc.execute("select count(*) from h.candles_1m").fetchone()[0]
    r = route(lc, [(key[0], key[1], key[2], key[3], key[4], key[5], 999999.0, key[7])], now)
    now_close = lc.execute("select close from h.candles_1m where symbol=? and ts_utc=?",
                           key[:2]).fetchone()[0]
    n_after = lc.execute("select count(*) from h.candles_1m").fetchone()[0]
    lc.close()
    conflict.update({"route": r, "rows_before": n_before, "rows_after": n_after,
                     "close_after": now_close, "value_unchanged": now_close != 999999.0,
                     "row_not_added": n_before == n_after})
    res["conflict_injection"] = conflict

    res["PASS"] = bool(
        res["after"]["live"]["dup_keys"] == 0
        and res["overlap_live_vs_part"] == 0
        and sum(v["archive"] for v in per.values()) > 0
        and sum(v["live"] for v in per.values()) > 0
        and res["rerun_new_rows"] == 0
        and conflict["value_unchanged"] and conflict["row_not_added"])
    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
    log(f"PASS={res['PASS']} live +{res['after']['live_rows_delta']}행 "
        f"(+{res['after']['live_bytes_delta']}B), 부품 +{res['after']['archive_rows_delta']}행 "
        f"(+{res['after']['archive_bytes_delta']}B), rerun new={res['rerun_new_rows']}, "
        f"live∩part={res['overlap_live_vs_part']} (대상만 {res['overlap_live_vs_part_targets']})")
    log("per-date delta live: " + json.dumps(
        {k: after["per_et_date"].get(k, 0) - before["per_et_date"].get(k, 0)
         for k in sorted(set(before["per_et_date"]) | set(after["per_et_date"]))}, ensure_ascii=False))
    log("per-date delta part: " + json.dumps(
        {k: aafter["per_et_date"].get(k, 0) - abefore["per_et_date"].get(k, 0)
         for k in sorted(set(abefore["per_et_date"]) | set(aafter["per_et_date"]))}, ensure_ascii=False))


if __name__ == "__main__":
    main()
