#!/usr/bin/env python3
"""제84차 트랙A 1-4항 — KR 백업·분할 리허설 (격리 폴더에서만).

운영 kr_1m.db 는 **읽기 전용(mode=ro)** 으로만 스냅숏을 뜨고,
분할·복원·쓰기 시험은 research/.p84_track_a/kr_rehearsal/ 안에서만 한다.
단계: snap → build → verify
"""
import json, os, sqlite3, shutil, sys, time, hashlib
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
DB = f"{ACT}/kr_1m.db"
W = f"{ROOT}/research/.p84_track_a/kr_rehearsal"
STATE = f"{W}/rehearsal_state.json"
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(W, exist_ok=True)
KEEP_SESSIONS = 3


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=30000"); c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def csha(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, v in cur:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def load():
    return json.load(open(STATE))


def save(s):
    tmp = STATE + ".tmp"; json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=1); os.replace(tmp, STATE)


def snap(s):
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    full = f"{W}/kr_full_{ts}.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(full + ext):
            os.remove(full + ext)
    log("snap) 운영 kr_1m.db 읽기 전용 스냅숏(Connection.backup)")
    src = ro(DB)
    t0 = time.time()
    d = sqlite3.connect(full)
    src.backup(d, pages=4096)
    d.execute("pragma journal_mode=delete")
    d.close()
    sec = round(time.time() - t0, 2)
    c = ro(full)
    s["snapshot"] = {"path": full, "seconds": sec, "bytes": os.path.getsize(full),
                     "mib": round(os.path.getsize(full) / 1048576, 2),
                     "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
                     "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                     "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
                     "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
                     "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                     "quick_check": c.execute("pragma quick_check").fetchone()[0],
                     "integrity_check": c.execute("pragma integrity_check").fetchone()[0],
                     "sha256": sha(full)}
    t0 = time.time()
    s["snapshot"]["content_sha256"], _ = csha(c.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m order by symbol,ts_utc"))
    s["snapshot"]["content_sha_seconds"] = round(time.time() - t0, 1)
    s["snapshot"]["tables"] = [r[0] for r in c.execute("select name from sqlite_master where type='table' order by name")]
    c.close(); src.close()
    s["source_live_still_unchanged_mtime"] = datetime.fromtimestamp(os.stat(DB).st_mtime, KST).isoformat()
    save(s)
    log(f"   {s['snapshot']['mib']}MiB {sec}s rows={s['snapshot']['rows']} quick={s['snapshot']['quick_check']}")


def build(s):
    full = s["snapshot"]["path"]
    b = ro(full)
    today = datetime.now(KST).strftime("%Y-%m-%d")
    dates = [r[0] for r in b.execute("select distinct date(ts_utc+32400,'unixepoch') d from candles_1m order by d")]
    keep = dates[-KEEP_SESSIONS:]
    cut = int(datetime.strptime(keep[0], "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    s["plan"] = {"kept_kst_dates": keep, "cutoff_kst_midnight_utc": cut, "keep_sessions": KEEP_SESSIONS,
                 "sessions_in_snapshot": dates}
    ddl = [r[0] for r in b.execute("select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
                                   "order by case type when 'table' then 0 else 1 end, rowid")]
    s["schema_ddl"] = ddl
    lv = f"{W}/live_kr_rehearsal.db"; ar = f"{W}/hist_kr_rehearsal.db"
    for p in (lv, ar):
        for ext in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + ext):
                os.remove(p + ext)
    t0 = time.time()
    c = sqlite3.connect(lv)
    c.execute("pragma journal_mode=delete"); c.execute("pragma synchronous=OFF")
    c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
    for d in ddl:
        c.execute(d)
    c.execute("ATTACH DATABASE ? AS s", (f"file:{full}?mode=ro",))
    c.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    c.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    c.execute("""INSERT INTO main.candles_1m SELECT c2.symbol,c2.ts_utc,c2.ts_kst,c2.open,c2.high,c2.low,c2.close,c2.volume
        FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
        WHERE c2.ts_utc >= ? OR k.symbol IS NOT NULL""", (cut,))
    c.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
        JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
    c.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    c.execute("DROP TABLE IF EXISTS temp.lastkey")
    c.commit()
    s["split"] = {"live": {"path": lv, "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
                           "bytes": os.path.getsize(lv), "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                           "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
                           "quick_check": c.execute("pragma quick_check").fetchone()[0]},
                  "live_seconds": round(time.time() - t0, 1)}
    c.close()
    log(f"   rehearsal live {s['split']['live']['rows']}행 {s['split']['live_seconds']}s")
    t0 = time.time()
    a = sqlite3.connect(ar)
    a.execute("pragma journal_mode=delete"); a.execute("pragma synchronous=OFF")
    a.execute("pragma temp_store=memory"); a.execute("pragma cache_size=-200000")
    for d in ddl:
        a.execute(d)
    a.execute("ATTACH DATABASE ? AS s", (f"file:{full}?mode=ro",))
    a.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    a.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    a.execute("""INSERT INTO main.candles_1m SELECT c2.symbol,c2.ts_utc,c2.ts_kst,c2.open,c2.high,c2.low,c2.close,c2.volume
        FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
        WHERE c2.ts_utc < ? AND k.symbol IS NULL""", (cut,))
    a.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
        JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
    a.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    a.execute("DROP TABLE IF EXISTS temp.lastkey")
    a.commit()
    s["split"]["hist"] = {"path": ar, "rows": a.execute("select count(*) from candles_1m").fetchone()[0],
                          "bytes": os.path.getsize(ar), "symbols": a.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                          "receipts": a.execute("select count(*) from bar_receipts").fetchone()[0],
                          "quick_check": a.execute("pragma quick_check").fetchone()[0]}
    s["split"]["hist_seconds"] = round(time.time() - t0, 1)
    s["split"]["rows_sum_equals_snapshot"] = (s["split"]["live"]["rows"] + s["split"]["hist"]["rows"]
                                              == s["snapshot"]["rows"])
    a.close(); b.close()
    save(s)
    log(f"   hist {s['split']['hist']['rows']}행 {s['split']['hist_seconds']}s sum_ok={s['split']['rows_sum_equals_snapshot']}")


def verify(s):
    full = s["snapshot"]["path"]; lv = s["split"]["live"]["path"]; ar = s["split"]["hist"]["path"]
    l = ro(lv)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{ar}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS s", (f"file:{full}?mode=ro",))
    one = lambda q, *p: l.execute(q, p).fetchone()[0]
    r = {}
    r["keys_source"] = one("select count(*) from s.candles_1m")
    r["keys_union"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m union select symbol,ts_utc from a.candles_1m)")
    r["overlap"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m intersect select symbol,ts_utc from a.candles_1m)")
    r["missing"] = one("""select count(*) from s.candles_1m x where not exists(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)""")
    r["extra_live"] = one("""select count(*) from main.candles_1m x where not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    r["extra_hist"] = one("""select count(*) from a.candles_1m x where not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    r["keys_match"] = r["keys_source"] == r["keys_union"] and r["overlap"] == 0 and r["missing"] == 0 \
        and r["extra_live"] == 0 and r["extra_hist"] == 0
    t0 = time.time()
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, v in l.execute("""select symbol,ts_utc,open,high,low,close,volume from
            (select * from main.candles_1m union all select * from a.candles_1m) order by symbol, ts_utc"""):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode()); n += 1
    r["integration_rows"] = n
    r["integration_content_sha"] = h.hexdigest()
    r["content_match"] = h.hexdigest() == s["snapshot"]["content_sha256"]
    r["content_seconds"] = round(time.time() - t0, 1)
    r["receipts"] = {"source": one("select count(*) from s.bar_receipts"), "live": one("select count(*) from main.bar_receipts"),
                     "hist": one("select count(*) from a.bar_receipts"),
                     "overlap": one("select count(*) from (select symbol,bar_ts from main.bar_receipts intersect select symbol,bar_ts from a.bar_receipts)")}
    r["receipts"]["ok"] = r["receipts"]["live"] + r["receipts"]["hist"] == r["receipts"]["source"] and r["receipts"]["overlap"] == 0
    bad_cur = one("""select count(*) from (select symbol, max(ts_utc) m from s.candles_1m group by symbol) x
        where x.m <> (select max(ts_utc) from main.candles_1m y where y.symbol=x.symbol)""")
    r["cursor_mismatch"] = bad_cur
    r["fetch_log"] = {"source": one("select count(*) from s.fetch_log"), "live": one("select count(*) from fetch_log"),
                      "hist": one("select count(*) from a.fetch_log")}
    l.close()
    # 복원
    rp = f"{W}/restored_kr_rehearsal.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(rp + ext):
            os.remove(rp + ext)
    t0 = time.time()
    rr = sqlite3.connect(rp)
    rr.execute("pragma journal_mode=delete"); rr.execute("pragma synchronous=OFF")
    rr.execute("pragma temp_store=memory"); rr.execute("pragma cache_size=-200000")
    for d in s["schema_ddl"]:
        rr.execute(d)
    rr.execute("ATTACH DATABASE ? AS l", (f"file:{lv}?mode=ro",))
    rr.execute("ATTACH DATABASE ? AS h", (f"file:{ar}?mode=ro",))
    rr.execute("INSERT INTO candles_1m SELECT * FROM l.candles_1m")
    rr.execute("INSERT INTO candles_1m SELECT * FROM h.candles_1m")
    rr.execute("INSERT INTO bar_receipts SELECT * FROM l.bar_receipts")
    rr.execute("INSERT INTO bar_receipts SELECT * FROM h.bar_receipts")
    rr.execute("INSERT INTO fetch_log SELECT * FROM l.fetch_log")
    rr.commit(); rr.close()
    rr = sqlite3.connect(rp)
    rsh, rn = csha(rr.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m order by symbol, ts_utc"))
    r["restore"] = {"rows": rn, "content_sha": rsh, "match": rsh == s["snapshot"]["content_sha256"],
                    "integrity_check": rr.execute("pragma integrity_check").fetchone()[0],
                    "bytes": os.path.getsize(rp), "mib": round(os.path.getsize(rp) / 1048576, 2),
                    "seconds": round(time.time() - t0, 1)}
    rr.close()
    # 격리 사본 쓰기 시험 (리허설 live 에만)
    wl = sqlite3.connect(lv)
    base = wl.execute("select count(*) from candles_1m").fetchone()[0]
    wl.execute("INSERT OR IGNORE INTO candles_1m VALUES ('KR84','1795499521','2026-11-24T14:52:01',1,1,1,1,1)")
    wl.commit()
    seen = wl.execute("select count(*) from candles_1m where symbol='KR84'").fetchone()[0]
    wl.execute("delete from candles_1m where symbol='KR84'"); wl.commit()
    back = wl.execute("select count(*) from candles_1m").fetchone()[0]
    r["write_test_isolated"] = {"insert_visible": seen == 1, "cleanup_restores": back == base,
                                "quick_check": wl.execute("pragma quick_check").fetchone()[0]}
    wl.close()
    # 운영 DB 무변경(읽기 전용) 확인
    st = os.stat(DB)
    r["prod_db"] = {"bytes_now": st.st_size,
                    "mtime_now": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
                    "note": "리허설 중 운영 kr_1m.db 는 mode=ro 로만 읽었다(추가 쓰기 없음, 수집기 쓰기는 계속됨)."}
    s["reconciliation"] = r
    save(s)


def main():
    ph = sys.argv[1] if len(sys.argv) > 1 else "all"
    s = load() if os.path.exists(STATE) else {"kind": "p84_kr_rehearsal", "started_at": datetime.now(KST).isoformat()}
    {"snap": snap, "build": build, "verify": verify}[ph](s)
    print(json.dumps({ph: "done"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
