#!/usr/bin/env python3
"""95차 — KR 분할 사본 검증(운영 무변경). snapshot vs live_new ∪ hist_new."""
from __future__ import annotations
import json, os, sqlite3, time
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
W = "<WORKSPACE>/research/.p95_kr_split/work"
OUT = "<WORKSPACE>/research/.p95_kr_split/verify_result.json"
os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
    c.execute("pragma busy_timeout=120000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


snap = f"{W}/kr_snapshot_20261127T135752.db"
lv = f"{W}/live_new.db"
hi = f"{W}/hist_new.db"
v = {"at_kst": datetime.now(KST).isoformat(timespec="seconds")}
t0 = time.time()

a = ro(snap)
a.execute("ATTACH DATABASE ? AS l", (f"file:{lv}?mode=ro",))
a.execute("ATTACH DATABASE ? AS h", (f"file:{hi}?mode=ro",))

def stats(alias):
    n, sy, mn, mx = a.execute(
        f"select count(*), count(distinct symbol), min(ts_kst), max(ts_kst) from {alias}.candles_1m").fetchone()
    return {"n": n, "symbols": sy, "min_kst": mn, "max_kst": mx}
v["snap"] = stats("main")
v["live"] = stats("l")
v["hist"] = stats("h")
v["live"]["mib"] = round(os.path.getsize(lv) / 1048576, 2)
v["hist"]["mib"] = round(os.path.getsize(hi) / 1048576, 2)


v["live_n"], v["hist_n"], v["snap_n"] = v["live"]["n"], v["hist"]["n"], v["snap"]["n"]
v["keys_equal"] = (v["live_n"] + v["hist_n"] == v["snap_n"])

v["overlap"] = a.execute(
    "select count(*) from l.candles_1m x join h.candles_1m y on y.symbol=x.symbol and y.ts_utc=x.ts_utc").fetchone()[0]
v["missing"] = a.execute("""select count(*) from main.candles_1m m
   where not exists(select 1 from l.candles_1m x where x.symbol=m.symbol and x.ts_utc=m.ts_utc)
     and not exists(select 1 from h.candles_1m y where y.symbol=m.symbol and y.ts_utc=m.ts_utc)""").fetchone()[0]
v["extra"] = a.execute("""select count(*) from (select * from l.candles_1m union all select * from h.candles_1m) s
   where not exists(select 1 from main.candles_1m m where m.symbol=s.symbol and m.ts_utc=s.ts_utc)""").fetchone()[0]
v["symbol_count_mismatch"] = a.execute("""select count(*) from
  (select symbol, count(*) c, max(ts_utc) mx from main.candles_1m group by symbol) s
  left join (select symbol, count(*) c, max(ts_utc) mx from
     (select * from l.candles_1m union all select * from h.candles_1m) group by symbol) t
  on t.symbol=s.symbol where t.c is null or t.c<>s.c or t.mx<>s.mx""").fetchone()[0]

v["receipts"] = {
    "snap": a.execute("select count(*) from main.bar_receipts").fetchone()[0],
    "live": a.execute("select count(*) from l.bar_receipts").fetchone()[0],
    "hist": a.execute("select count(*) from h.bar_receipts").fetchone()[0],
}
v["receipts"]["split"] = v["receipts"]["live"] + v["receipts"]["hist"]
v["receipts"]["first_mismatch"] = a.execute("""select count(*) from main.bar_receipts r
  left join (select * from l.bar_receipts union all select * from h.bar_receipts) u
    on u.symbol=r.symbol and u.bar_ts=r.bar_ts
  where u.received_at is not null and u.received_at<>r.received_at""").fetchone()[0]
v["receipts"]["missing_in_split"] = a.execute("""select count(*) from main.bar_receipts r
  where not exists(select 1 from l.bar_receipts u where u.symbol=r.symbol and u.bar_ts=r.bar_ts)
    and not exists(select 1 from h.bar_receipts u where u.symbol=r.symbol and u.bar_ts=r.bar_ts)""").fetchone()[0]

v["fetch_log"] = {"snap": a.execute("select count(*) from main.fetch_log").fetchone()[0],
                  "live": a.execute("select count(*) from l.fetch_log").fetchone()[0]}
v["quick_check"] = {"snap": a.execute("pragma main.quick_check").fetchone()[0],
                    "live": a.execute("pragma l.quick_check").fetchone()[0],
                    "hist": a.execute("pragma h.quick_check").fetchone()[0]}
v["live_kept_dates"] = [r[0] for r in a.execute(
    "select distinct date(ts_utc+32400,'unixepoch') from l.candles_1m order by 1")]
v["hist_dates"] = [r[0] for r in a.execute(
    "select distinct date(ts_utc+32400,'unixepoch') from h.candles_1m order by 1")]
v["live_max_utc"] = a.execute("select max(ts_utc) from l.candles_1m").fetchone()[0]
v["snap_max_utc"] = a.execute("select max(ts_utc) from main.candles_1m").fetchone()[0]
a.close()
v["PASS"] = (v["keys_equal"] and v["overlap"] == 0 and v["missing"] == 0 and v["extra"] == 0
             and v["symbol_count_mismatch"] == 0
             and v["receipts"]["split"] == v["receipts"]["snap"]
             and v["receipts"]["first_mismatch"] == 0 and v["receipts"]["missing_in_split"] == 0
             and v["quick_check"]["live"] == "ok" and v["quick_check"]["hist"] == "ok"
             and v["live_max_utc"] == v["snap_max_utc"])
v["seconds"] = round(time.time() - t0, 1)
json.dump(v, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps(v, ensure_ascii=False, indent=1))
