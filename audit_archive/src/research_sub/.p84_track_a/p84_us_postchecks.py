#!/usr/bin/env python3
"""제84차 트랙A — 절체 후 검증: 쓰기 경로(격리 사본)·복원 경로·기존 연구 재현.

· 쓰기 시험은 **새 라이브의 격리 사본**에서만 한다(운영 라이브에는 쓰지 않는다).
· 복원: 라이브 + history 파트 → 새 DB. 내용 지문을 전량 백업과 대조.
· 연구 재현: 통합 조회(us_history.connect_us)로 5분 +5% 급등 신호·60봉 특징을 다시 계산해
  전량 백업과 같은지, 라이브만 읽으면 얼마나 줄어드는지 함께 남긴다.
"""
import json, os, sqlite3, shutil, time, hashlib
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{ACT}/us_1m.db"
BAK = f"{ACT}/archive/us_1m_full_20261124T143553.db"
HIST = f"{ACT}/archive/us_1m_hist_pre20261119_20261124T145053.db"
WORK = f"{ROOT}/research/.p84_track_a/postchecks"
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(WORK, exist_ok=True)
OUT = {"kind": "p84_us_postchecks", "at": datetime.now(KST).isoformat()}


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=30000"); c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def content_sha(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, vol in cur:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def surge_scan(cur, w0, w1_sql):
    """5분(+300초) 안 +5% 급등 쌍 — (symbol, ts) 목록."""
    sig, curn, buf = [], None, []
    for sym, ts, cl in cur:
        if sym != curn:
            curn, buf = sym, []
        buf.append((ts, cl))
        if len(buf) > 6:
            buf.pop(0)
        if len(buf) == 6:
            t0_, p0 = buf[0]
            if p0 >= 1.0 and cl >= 1.0 and (ts - t0_) <= 600 and (cl / p0 - 1) >= 0.05:
                sig.append((sym, ts))
    return sig


def feat60(cur):
    out, curn, buf = {}, None, []
    for sym, ts, cl in cur:
        if sym != curn:
            curn, buf = sym, []
        buf.append(cl)
        if len(buf) > 60:
            out[(sym, ts)] = round(buf[-1] / buf[-61] - 1, 8)
    return out


def main():
    # ---------- 1) 쓰기 경로 시험(격리 사본) ----------
    wt = f"{WORK}/write_test.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(wt + ext):
            os.remove(wt + ext)
    t0 = time.time()
    shutil.copyfile(LIVE, wt)
    c = sqlite3.connect(wt, timeout=30)
    c.execute("pragma journal_mode=delete")
    base = c.execute("select count(*) from candles_1m").fetchone()[0]
    base_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    max_ts = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    new_ts = int(max_ts) + 60
    # 수집기와 같은 문장(check.sh L595) + 영수증
    c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
              ("TEST84", new_ts, datetime.fromtimestamp(new_ts, KST).strftime("%Y-%m-%dT%H:%M:%S"), 1.0, 1.1, 0.9, 1.05, 1000))
    c.execute("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)", ("TEST84", new_ts, int(time.time())))
    c.execute("INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)",
              ("TEST84", new_ts, "dup", 2.0, 2.0, 2.0, 2.0, 2.0))  # 같은 키 중복은 OR IGNORE로 무시
    c.commit()
    after = c.execute("select count(*) from candles_1m").fetchone()[0]
    rec_after = c.execute("select count(*) from bar_receipts").fetchone()[0]
    row = c.execute("select symbol, ts_utc, close, volume from candles_1m where symbol='TEST84'").fetchall()
    dup = c.execute("select count(*) from candles_1m where symbol='TEST84'").fetchone()[0]
    # 롤백(원상 복구)
    c.execute("delete from candles_1m where symbol='TEST84'")
    c.execute("delete from bar_receipts where symbol='TEST84'")
    c.commit()
    restored = c.execute("select count(*) from candles_1m").fetchone()[0]
    restored_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    qk = c.execute("pragma quick_check").fetchone()[0]
    c.close()
    OUT["write_path_test"] = {
        "path": wt, "rows_before": base, "rows_after_insert": after, "receipts_before": base_rec,
        "receipts_after": rec_after, "insert_visible": after == base + 1, "dup_key_ignored": dup == 1,
        "inserted_row_kept_first_value": row[0][2] == 1.05 if row else False,
        "rows_after_cleanup": restored, "receipts_after_cleanup": restored_rec,
        "cleanup_restores": restored == base and restored_rec == base_rec,
        "quick_check": qk, "seconds": round(time.time() - t0, 1),
        "note": "운영 라이브에는 쓰지 않았다. 수집기 INSERT 문장(check.sh L595) 그대로 시험.",
    }

    # ---------- 2) 복원 경로 ----------
    rp = f"{WORK}/restored_us_1m.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(rp + ext):
            os.remove(rp + ext)
    src = ro(BAK)
    ddl = [r[0] for r in src.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]
    t0 = time.time()
    r = sqlite3.connect(rp)
    r.execute("pragma journal_mode=delete"); r.execute("pragma synchronous=OFF")
    r.execute("pragma temp_store=memory"); r.execute("pragma cache_size=-200000")
    for d in ddl:
        r.execute(d)
    r.execute("ATTACH DATABASE ? AS l", (f"file:{LIVE}?mode=ro",))
    r.execute("ATTACH DATABASE ? AS h", (f"file:{HIST}?mode=ro",))
    r.execute("INSERT INTO candles_1m SELECT * FROM l.candles_1m")
    r.execute("INSERT INTO candles_1m SELECT * FROM h.candles_1m")
    r.execute("INSERT INTO fetch_log SELECT * FROM l.fetch_log")
    r.execute("INSERT INTO bar_receipts SELECT * FROM l.bar_receipts")
    r.execute("INSERT INTO bar_receipts SELECT * FROM h.bar_receipts")
    r.commit()
    r.execute("DROP TABLE IF EXISTS temp.__x") if False else None
    r.close()
    r = sqlite3.connect(rp)
    rows = r.execute("select count(*) from candles_1m").fetchone()[0]
    rsha, n = content_sha(r.execute("select symbol, ts_utc, open, high, low, close, volume from candles_1m order by symbol, ts_utc"))
    OUT["restore_test"] = {
        "path": rp, "rows": rows, "content_sha256": rsha, "rows_hashed": n,
        "source_content_sha256": "4946b75a01adc3281147a11f8edabba7722279533228f672f7303d7f053104c2",
        "match_source": rsha == "4946b75a01adc3281147a11f8edabba7722279533228f672f7303d7f053104c2",
        "integrity_check": r.execute("pragma integrity_check").fetchone()[0],
        "bar_receipts": r.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": r.execute("select count(*) from fetch_log").fetchone()[0],
        "bytes": os.path.getsize(rp), "mib": round(os.path.getsize(rp) / 1048576, 2),
        "seconds": round(time.time() - t0, 1),
    }

    # ---------- 3) 연구 재현(통합 조회 vs 전량 백업 vs 라이브만) ----------
    import sys
    sys.path.insert(0, f"{ROOT}/research")
    import us_history
    t0 = time.time()
    u = us_history.connect_us()
    usha, un = content_sha(u.execute("select symbol, ts_utc, open, high, low, close, volume from candles_1m_all order by symbol, ts_utc"))
    OUT["integration"] = {"rows": un, "content_sha256": usha,
                          "match_full_backup": usha == OUT["restore_test"]["source_content_sha256"],
                          "live_rows": u.execute("select count(*) from candles_1m").fetchone()[0],
                          "seconds": round(time.time() - t0, 1)}

    w0 = int(datetime(2026, 11, 20, 8, 0, tzinfo=timezone.utc).timestamp())
    w1 = int(datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc).timestamp())
    q = "select symbol, ts_utc, close from {} where ts_utc >= ? and ts_utc < ? order by symbol, ts_utc"
    s_int = surge_scan(u.execute(q.format("candles_1m_all"), (w0, w1)), w0, w1)
    s_live = surge_scan(u.execute(q.format("candles_1m"), (w0, w1)), w0, w1)
    s_bak = surge_scan(src.execute(q.format("candles_1m"), (w0, w1)), w0, w1)
    OUT["research_reproduction"] = {
        "surge_window": ["2026-11-20T08:00Z", "2026-11-24T00:00Z"],
        "surge_integrated": len(s_int), "surge_full_backup": len(s_bak),
        "surge_live_only": len(s_live),
        "surge_identical_integrated_vs_backup": s_int == s_bak,
        "surge_identical_live_vs_backup": s_live == s_bak,
    }
    # 60봉 특징 표본(11-23 ET 정규장, 300종목)
    syms = [r[0] for r in src.execute("""select distinct symbol from candles_1m
        where ts_utc between ? and ? order by symbol limit 300""",
        (int(datetime(2026, 11, 23, 14, 30, tzinfo=timezone.utc).timestamp()),
         int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())))]
    ph = ",".join("?" * len(syms))
    qf = ("select symbol, ts_utc, close from {t} where symbol in (" + ph +
          ") and ts_utc >= ? and ts_utc <= ? order by symbol, ts_utc")
    args = syms + [int(datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc).timestamp()),
                   int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())]
    f_int = feat60(u.execute(qf.format(t="candles_1m_all"), args))
    f_bak = feat60(src.execute(qf.format(t="candles_1m"), args))
    OUT["research_reproduction"]["feat60_points"] = len(f_bak)
    OUT["research_reproduction"]["feat60_identical"] = f_int == f_bak
    OUT["research_reproduction"]["feat60_differing"] = sum(1 for k in f_bak if f_int.get(k) != f_bak[k])
    u.close(); src.close(); r.close()

    p = f"{WORK}/postchecks_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(OUT, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(OUT, ensure_ascii=False, indent=1))
    print("WROTE", p)


if __name__ == "__main__":
    main()
