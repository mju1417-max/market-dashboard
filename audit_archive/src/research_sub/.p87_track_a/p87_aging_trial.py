#!/usr/bin/env python3
"""87차 트랙A 2항-3 — '보관 범위보다 오래된 백필'의 아카이브 적재 + 통합 중복 검사(격리 시험).

배경(실측)
  · 수집기는 종목 커서가 뒤처지면 `period1=last_ts` 로 넓게 요청한다(GAP_WINDOW_SEC 패치, 최대 6일).
  · 그 응답을 **전부 라이브 DB 에** 넣기 때문에, 보관 범위(최근 3세션)보다 오래된 날짜가 라이브로
    되돌아온다. 2026-11-26 06:00 이후 재개 구간에서 실제로 11-19 17,426행·11-20 31,256행이 이렇게 들어왔다.
  · 이 시험은 그 유입을 **보관 범위 안=라이브 / 밖=가장 최근 아카이브 부품**으로 나눠 적재하는
    규칙을 격리 사본에서 검증한다.

경계
  · 운영 파일은 읽기만 한다. 라이브·부품 모두 샌드박스 사본에서만 쓴다.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import time
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
W = "<WORKSPACE>/research/.p87_track_a"
SBX = f"{W}/sbx2/state"
LIVE = f"{SBX}/us_1m.db"
OUT = f"{W}/aging_trial.json"
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def fetch_5d(sym):
    url = CHART.format(sym=sym.replace(".", "-")) + "?range=5d&interval=1m&includePrePost=true"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as r:
        d = json.load(r)
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return []
    r0 = res[0]
    ts = r0.get("timestamp") or []
    q = r0["indicators"]["quote"][0]
    rows = []
    for i, t in enumerate(ts):
        if q["close"][i] is None:
            continue
        m = t - t % 60
        rows.append((sym, m, datetime.fromtimestamp(m, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                     q["open"][i] or 0, q["high"][i] or 0, q["low"][i] or 0,
                     q["close"][i] or 0, q["volume"][i] or 0))
    # 같은 분 중복은 확정봉(초=0) 우선, 여기선 분 키로 접는다
    dedup = {}
    for r in rows:
        dedup[r[1]] = r
    return [dedup[k] for k in sorted(dedup)]


def main():
    man = json.load(open(f"{SBX}/archive/us_history_manifest.json"))
    newest = [p for p in man["history_files"] if "pre20261123" in p][0]   # 이번 절체가 만든 최신 부품
    cut_utc = 1795410000   # 2026-11-23 05:00 UTC = ET 11-23 00:00 (보관 창 시작)
    c = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=120)
    # 커서가 보관 창보다 뒤처진 종목(넓은 백필이 나갈 조건)
    stale = [r[0] for r in c.execute(
        "select symbol from (select symbol, max(ts_utc) m from candles_1m group by 1) "
        "where m < ? limit 60", (cut_utc,))]
    c.close()
    picks = [s for s in stale if "$" not in s and "-" not in s][:8]
    log(f"보관 창 밖 커서 종목 {len(stale)}개 중 시험 대상: {picks}")
    live_before = os.path.getsize(LIVE)
    cl = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=60)
    before = {"rows": cl.execute("select count(*) from candles_1m").fetchone()[0],
              "receipts": cl.execute("select count(*) from bar_receipts").fetchone()[0],
              "bytes": live_before,
              "per_date": {r[0]: r[1] for r in cl.execute(
                  "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}}
    cl.close()
    arch_before_rows = sqlite3.connect(f"file:{newest}?mode=ro", uri=True).execute(
        "select count(*) from candles_1m").fetchone()[0]

    # 적재: 보관 창 안 → 라이브, 밖 → 최신 아카이브 부품
    lc = sqlite3.connect(LIVE, timeout=120)
    lc.execute("pragma busy_timeout=120000")
    lc.execute("pragma journal_mode=delete")
    lc.execute("ATTACH DATABASE ? AS h", (f"file:{newest}",))
    now = int(time.time())
    per = {}
    for sym in picks:
        rows = fetch_5d(sym)
        n_live = n_hist = n_dup = 0
        for r in rows:
            ins_live = r[1] >= cut_utc
            tgt = "main" if ins_live else "h"
            cur = lc.execute(f"INSERT OR IGNORE INTO {tgt}.candles_1m VALUES (?,?,?,?,?,?,?,?)", r)
            if cur.rowcount:
                (n_live := n_live + 1) if ins_live else (n_hist := n_hist + 1)
            else:
                n_dup += 1
            lc.execute(f"INSERT OR IGNORE INTO {tgt}.bar_receipts VALUES (?,?,?)", (sym, r[1], now))
        lc.commit()
        per[sym] = {"fetched": len(rows), "to_live": n_live, "to_archive": n_hist, "already": n_dup,
                    "oldest": rows[0][2] if rows else None, "newest": rows[-1][2] if rows else None}
        log(f"  {sym}: {per[sym]}")
    lc.close()

    after_live = os.path.getsize(LIVE)
    cl = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=60)
    after = {"rows": cl.execute("select count(*) from candles_1m").fetchone()[0],
             "receipts": cl.execute("select count(*) from bar_receipts").fetchone()[0],
             "bytes": after_live,
             "per_date": {r[0]: r[1] for r in cl.execute(
                 "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}}
    # 라이브 내부 중복 키
    after["dup_keys_live"] = cl.execute(
        "select count(*) from (select symbol,ts_utc,count(*) n from candles_1m group by 1,2 having n>1)"
    ).fetchone()[0]
    cl.close()
    arch_after_rows = sqlite3.connect(f"file:{newest}?mode=ro", uri=True).execute(
        "select count(*) from candles_1m").fetchone()[0]

    # 통합 중복 검사: 라이브 ∩ 최신부품, 최신부품 ∩ 이전부품
    c = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=120)
    c.execute("ATTACH DATABASE ? AS h", (f"file:{newest}?mode=ro",))
    dup_live_hist = c.execute(
        "select count(*) from (select symbol,ts_utc from main.candles_1m intersect "
        "select symbol,ts_utc from h.candles_1m)").fetchone()[0]
    dup_live_hist_picks = c.execute(
        f"select count(*) from (select symbol,ts_utc from main.candles_1m where symbol in ({','.join('?'*len(picks))}) "
        f"intersect select symbol,ts_utc from h.candles_1m where symbol in ({','.join('?'*len(picks))}))",
        picks + picks).fetchone()[0]
    c.close()
    # 이전 부품들과의 겹침
    prev = [p for p in man["history_files"] if p != newest]
    cross = []
    for p in prev:
        c = sqlite3.connect(f"file:{newest}?mode=ro", uri=True, timeout=180)
        c.execute("ATTACH DATABASE ? AS o", (f"file:{p}?mode=ro",))
        n = c.execute("select count(*) from (select symbol,ts_utc from main.candles_1m intersect "
                      "select symbol,ts_utc from o.candles_1m)").fetchone()[0]
        c.close()
        cross.append({"part": os.path.basename(p), "overlap_with_newest": n})
    res = {"kind": "p87_aging_trial", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "rule": "보관 창(ET 11-23 이후)=라이브, 그 이전=최신 아카이브 부품",
           "cutoff_et": "2026-11-23", "cutoff_utc": cut_utc,
           "targets": picks, "per_symbol": per, "before": before, "after": after,
           "archive_part": newest,
           "archive_rows_before": arch_before_rows, "archive_rows_after": arch_after_rows,
           "live_bytes_delta": after_live - live_before,
           "live_rows_delta": after["rows"] - before["rows"],
           "dup_keys_live": after["dup_keys_live"],
           "overlap_live_vs_newest_part": dup_live_hist,
           "overlap_live_vs_newest_part_targets_only": dup_live_hist_picks,
           "overlap_newest_vs_prev_parts": cross,
           "oldest_fetched": min([v["oldest"] for v in per.values() if v["oldest"]] or [None])}
    res["PASS"] = bool(res["dup_keys_live"] == 0 and dup_live_hist == 0
                       and sum(v["to_archive"] for v in per.values()) > 0
                       and sum(v["to_live"] for v in per.values()) > 0)
    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
    log(f"aging trial PASS={res['PASS']} live +{res['live_rows_delta']}행 / +{res['live_bytes_delta']}B, "
        f"부품 +{arch_after_rows - arch_before_rows}행, dup_live={res['dup_keys_live']}, "
        f"live∩부품={dup_live_hist} (대상만 {dup_live_hist_picks})")
    log(f"  per-date delta: " + json.dumps(
        {k: after['per_date'].get(k, 0) - before['per_date'].get(k, 0)
         for k in sorted(set(before['per_date']) | set(after['per_date']))}, ensure_ascii=False))


if __name__ == "__main__":
    main()
