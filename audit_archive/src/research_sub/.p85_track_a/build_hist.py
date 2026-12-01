#!/usr/bin/env python3
"""KR hist 파트만 재생성 (라이브는 이미 만든 live_new.db 사용). 문장별 실측."""
import json, os, sqlite3, time

W = "<WORKSPACE>/research/.p85_track_a/kr_cut"
FULL = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_full_20261110_20261123.db"
s = json.load(open(f"{W}/state.json"))
sn = s["snapshot"]["path"]
lv = f"{W}/live_new.db"
hi = f"{W}/hist_new.db"
cut = s["plan"]["cutoff_kst_epoch"]
ddl = s["snapshot"]["ddl"]
for ext in ("", "-journal", "-wal", "-shm"):
    if os.path.exists(hi + ext):
        os.remove(hi + ext)
c = sqlite3.connect(hi)
c.execute("pragma journal_mode=delete"); c.execute("pragma synchronous=OFF")
c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
for d in ddl:
    c.execute(d)
c.execute("ATTACH DATABASE ? AS s", (f"file:{sn}?mode=ro",))
c.execute("ATTACH DATABASE ? AS a", (f"file:{FULL}?mode=ro",))
c.execute("ATTACH DATABASE ? AS l", (f"file:{lv}?mode=ro",))
t0 = time.time()
c.execute("""INSERT INTO main.candles_1m
             SELECT * FROM s.candles_1m c WHERE c.ts_utc < ?
               AND NOT EXISTS (SELECT 1 FROM l.candles_1m x
                                WHERE x.symbol=c.symbol AND x.ts_utc=c.ts_utc)""", (cut,))
print("candles", round(time.time() - t0, 1), c.execute("select count(*) from candles_1m").fetchone()[0], flush=True)
t0 = time.time()
c.execute("""INSERT INTO bar_receipts SELECT r.symbol, r.bar_ts, r.received_at FROM main.candles_1m x
               JOIN a.bar_receipts r ON r.symbol=x.symbol AND r.bar_ts=x.ts_utc""")
print("receipts_archive", round(time.time() - t0, 1), c.execute("select count(*) from bar_receipts").fetchone()[0], flush=True)
t0 = time.time()
c.execute("""INSERT OR REPLACE INTO bar_receipts SELECT r.* FROM s.bar_receipts r
             WHERE EXISTS (SELECT 1 FROM main.candles_1m x WHERE x.symbol=r.symbol AND x.ts_utc=r.bar_ts)""")
print("receipts_snap", round(time.time() - t0, 1), c.execute("select count(*) from bar_receipts").fetchone()[0], flush=True)
c.commit()
print("quick", c.execute("pragma quick_check").fetchone()[0])
info = {"path": hi, "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "bytes": os.path.getsize(hi), "mib": round(os.path.getsize(hi) / 1048576, 2),
        "min_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "quick_check": c.execute("pragma quick_check").fetchone()[0]}
c.close()
s["hist_new"] = info
json.dump(s, open(f"{W}/state.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(info, ensure_ascii=False))
