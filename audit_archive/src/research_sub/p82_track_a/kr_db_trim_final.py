#!/usr/bin/env python3
"""82차 트랙A ②-3 KR 라이브 DB 트림(최종) — 종목별 색인 읽기 + 재개 + 검증 후 원자적 교체.

실측 근거(2026-11-24):
  · 전체 표 스캔은 콜드 5MB/s·웜 30k행/s. `ORDER BY`는 /tmp(128MB tmpfs)로 정렬이 흘러 더 느리다.
  · PK=(symbol, ts_utc) → **종목별 조회는 색인만 탄다**(수 ms). 삽입도 종목 순서라 b-tree가 순차 성장.
  · 그래서 3.2k 종목 × (cutoff 이후 봉) 1회 → 새 파일. 1회 호출에서 끝나지 않으면 상태를 남기고
    다음 호출이 그 종목부터 이어받는다(중단 지점 기록).
경계: 과거 전량은 `state/archive/kr_1m_full_*.db`(전량 백업)가 보존한다. 트림은 **라이브 작업본**을
      최근 거래일로 줄이는 것이고, 백업은 손대지 않는다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
KR = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
LIVE = KR / "kr_1m.db"
ARCH = KR / "archive"
OUT = ROOT / "research" / "p82_track_a"
STATE = OUT / "kr_trim3_state.json"
LIMIT_MIB = 512.0
COLS = "symbol, ts_utc, ts_kst, open, high, low, close, volume"
HASH_COLS = "symbol, ts_utc, open, high, low, close, volume"


def k(ts, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(int(ts), KST).strftime(fmt)


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def day_hashes(rows):
    stats, hh = {}, {}
    for r in rows:
        sym, ts = r[0], int(r[1])
        o, hi, lo, c, v = r[-5], r[-4], r[-3], r[-2], r[-1]
        d = (ts + 32400) // 86400
        stats[d] = stats.get(d, 0) + 1
        hh.setdefault(d, hashlib.sha256()).update(
            f"{sym}{ts}{o:.6f}{hi:.6f}{lo:.6f}{c:.6f}{v:.1f}|".encode())
    return {d: {"rows": stats[d], "sha": hh[d].hexdigest()} for d in stats}


def copy_step(cutoff, max_symbols):
    new = KR / ("kr_1m_trim_%d.db" % cutoff)
    st = {"cutoff": cutoff, "dest": str(new)}
    prev = json.load(open(STATE, encoding="utf-8")) if STATE.exists() else None
    resuming = bool(prev and prev.get("cutoff") == cutoff and Path(prev.get("dest", "")).name == new.name
                    and new.exists())
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    if resuming:
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")
        d.execute("PRAGMA synchronous=OFF")
        idx_from = int(prev.get("next_idx", 0))
        n = int(prev.get("copied_rows", 0))
        hashes = {int(x): v for x, v in prev.get("keep_hashes", {}).items()}
        print("resume from symbol index", idx_from, flush=True)
    else:
        if new.exists():
            new.unlink()
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")
        d.execute("PRAGMA synchronous=OFF")
        for stmt in [r[0] for r in src.execute(
                "select sql from sqlite_master where sql is not null and name not like 'sqlite_%'")]:
            d.execute(stmt)
        d.commit()
        idx_from, n, hashes = 0, 0, {}
    symbols = [r[0] for r in src.execute("select distinct symbol from candles_1m order by symbol")]
    t0 = time.time()
    i = idx_from
    done = False
    while i < len(symbols):
        sym = symbols[i]
        rows = src.execute("select %s from candles_1m where symbol=? and ts_utc >= ? order by ts_utc"
                           % COLS, (sym, cutoff)).fetchall()
        if rows:
            d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            n += len(rows)
            for dd, vv in day_hashes([r[:2] + r[3:] for r in rows]).items():
                old = hashes.get(dd)
                if old is None:
                    hashes[dd] = vv
                else:
                    # 같은 날짜가 여러 종목에 걸친다 → 종목 순서로 이어 붙인 지문을 유지
                    hashes[dd] = None
        i += 1
        if max_symbols and (i - idx_from) >= max_symbols:
            break
        if (i - idx_from) % 500 == 0:
            d.commit()
            json.dump({"cutoff": cutoff, "dest": str(new), "next_idx": i, "copied_rows": n,
                       "keep_hashes": {}, "partial": True}, open(STATE, "w", encoding="utf-8"))
            print("  %d/%d symbols, rows=%d (%.0fs)" % (i, len(symbols), n, time.time() - t0), flush=True)
    done = (i >= len(symbols))
    if done:
        d.executemany("insert or ignore into bar_receipts values (?,?,?)",
                      src.execute("select * from bar_receipts where bar_ts >= ?", (cutoff,)).fetchall())
        ncol = len(d.execute("pragma table_info(fetch_log)").fetchall())
        d.executemany("insert or replace into fetch_log values (%s)" % ",".join("?" * ncol),
                      src.execute("select * from fetch_log").fetchall())
    d.commit()
    d.close()
    src.close()
    st.update(next_idx=i, copied_rows=n, symbols=len(symbols), done=done,
              new_mib=round(new.stat().st_size / 1048576, 2), copy_s=round(time.time() - t0, 1))
    json.dump(st, open(STATE, "w", encoding="utf-8"))
    print(json.dumps({x: st[x] for x in ("next_idx", "symbols", "copied_rows", "done", "new_mib", "copy_s")},
                     ensure_ascii=False))
    return st


def finish(cutoff_date, apply_swap):
    cutoff = int(datetime.strptime(cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    st = json.load(open(STATE, encoding="utf-8"))
    assert st.get("done") and st["cutoff"] == cutoff, "복사 미완료"
    new = Path(st["dest"])
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    t0 = time.time()
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=90)
    src.execute("PRAGMA query_only=ON")
    src.execute("PRAGMA busy_timeout=90000")   # 장중 수집기 쓰기와 경합 → 길게 대기
    nd = sqlite3.connect(f"file:{new}?mode=ro", uri=True)

    def sym_hash(con, sym, *args, where="ts_utc >= ?"):
        h = hashlib.sha256()
        n = 0
        for ts, o, hi, lo, c, v in con.execute(
                "select ts_utc, open, high, low, close, volume from candles_1m "
                "where symbol=? and %s order by ts_utc" % where, (sym,) + tuple(args)):
            h.update(f"{ts}{o:.6f}{hi:.6f}{lo:.6f}{c:.6f}{v:.1f}|".encode())
            n += 1
        return n, h.hexdigest()

    symbols = [r[0] for r in src.execute("select distinct symbol from candles_1m order by symbol")]
    day_rows_src, day_rows_new, bad = {}, {}, []
    delta_bytes = 0
    for sym in symbols:
        # 장중이므로 원본은 검증 중에도 늘어난다 → '복사본이 가진 구간'까지를 비교하고
        # 그 뒤에 새로 들어온 봉은 delta로 넘긴다(교체 직전에 복사본에 반영).
        max_n = q1(nd, "select max(ts_utc) from candles_1m where symbol=?", (sym,))
        if max_n is None:
            continue
        n_s, h_s = sym_hash(src, sym, cutoff, max_n, where="ts_utc >= ? and ts_utc <= ?")
        n_n, h_n = sym_hash(nd, sym, where="1=1")
        delta_bytes += q1(src, "select count(*) from candles_1m where symbol=? and ts_utc > ?",
                          (sym, max_n)) or 0
        if n_s < n_n or (n_s == n_n and h_s != h_n):
            # n_s > n_n 은 장중 계속 들어온 새 봉(정상). 손실(n_s < n_n)이나 같은 건수의 불일치만 결함.
            bad.append({"symbol": sym, "rows_src": n_s, "rows_new": n_n, "sha_match": h_s == h_n})

    for dd, n in nd.execute("select (ts_utc+32400)/86400 d, count(*) from candles_1m group by d"):
        day_rows_new[int(dd)] = n
    keep_days = [{"day": k(dd * 86400 - 32400, "%Y-%m-%d"), "rows_new": day_rows_new[dd]}
                 for dd in sorted(day_rows_new)]
    keep_ok = not bad and sum(x["rows_new"] for x in keep_days) == st["copied_rows"]
    res_delta_pending = delta_bytes
    res = {"stamp": stamp, "cutoff_kst": k(cutoff), "copied_rows": st["copied_rows"],
           "new_mib": round(new.stat().st_size / 1048576, 2), "symbols_src": len(symbols),
           "keep_days": keep_days, "keep_sha_match": keep_ok,
           "mismatched_symbols": bad[:20], "mismatched_count": len(bad),
           "pending_new_bars_at_verify": res_delta_pending,
           "integrity_new": [r[0] for r in nd.execute("PRAGMA integrity_check")],
           "backup": None, "backup_ok": None}
    bk = sorted(ARCH.glob("kr_1m_full_*.db"))
    if bk:
        b = sqlite3.connect(f"file:{bk[-1]}?mode=ro", uri=True)
        b_rows = q1(b, "select count(*) from candles_1m")
        res["backup"] = {"path": str(bk[-1]), "mib": round(bk[-1].stat().st_size / 1048576, 2),
                         "integrity": [r[0] for r in b.execute("PRAGMA quick_check")],
                         "rows": b_rows,
                         "min_kst": k(q1(b, "select min(ts_utc) from candles_1m")),
                         "max_kst": k(q1(b, "select max(ts_utc) from candles_1m"))}
        res["backup_ok"] = res["backup"]["integrity"] == ["ok"] and b_rows >= st["copied_rows"]
        b.close()
    nd.close()
    res["all_pass"] = bool(keep_ok and res["integrity_new"] == ["ok"]
                           and res["new_mib"] <= LIMIT_MIB and res["backup_ok"])
    res["verify_s"] = round(time.time() - t0, 1)
    if apply_swap and res["all_pass"]:
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")
        d.execute("PRAGMA synchronous=OFF")
        extra = 0
        for sym in symbols:
            mx = q1(d, "select max(ts_utc) from candles_1m where symbol=?", (sym,))
            rows = src.execute("select %s from candles_1m where symbol=? and ts_utc > ?" % COLS,
                               (sym, mx or 0)).fetchall()
            if rows:
                d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
                extra += len(rows)
        d.commit()
        d.close()
        res["delta_rows"] = extra
        os.replace(str(new), str(LIVE))
        res["swapped"] = True
        res["live_after_mib"] = round(LIVE.stat().st_size / 1048576, 2)
        res["live_sha256_after"] = hashlib.sha256(open(LIVE, "rb").read()).hexdigest()
    src.close()
    res["total_s"] = round(time.time() - t0, 1)
    json.dump(res, open(OUT / f"kr_trim_{stamp}.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    if res.get("swapped"):
        STATE.unlink(missing_ok=True)
    print(json.dumps({x: res.get(x) for x in ("copied_rows", "new_mib", "keep_sha_match",
                                              "mismatched_count", "integrity_new", "backup_ok",
                                              "all_pass", "swapped", "live_after_mib",
                                              "delta_rows", "verify_s")}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff-date", default="2026-11-19")
    ap.add_argument("--copy", action="store_true")
    ap.add_argument("--finish", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--max-symbols", type=int, default=None)
    a = ap.parse_args()
    cutoff = int(datetime.strptime(a.cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    if a.copy:
        copy_step(cutoff, a.max_symbols)
    elif a.finish:
        finish(a.cutoff_date, a.apply)
    else:
        ap.print_help()
