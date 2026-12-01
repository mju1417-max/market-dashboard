"""95차 — 청산 연구용 1분봉 완전 수집 v2 (병렬). 출력은 research/.p95/api_bars.db (재개 가능)."""
import json, sqlite3, datetime, time, urllib.request, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from concurrent.futures import ThreadPoolExecutor
import uptrades

KST = datetime.timezone(datetime.timedelta(hours=9))
CACHE = "research/.p95/api_bars.db"
LOCK_LOCAL = None


def ts2epoch(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def api(market, to_epoch, count):
    to = datetime.datetime.fromtimestamp(to_epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    url = f"https://api.upbit.com/v1/candles/minutes/1?market={market}&to={to}&count={min(count,200)}"
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "p95-research/1.0"})
            return json.load(urllib.request.urlopen(req, timeout=25))
        except Exception as e:
            if attempt == 3:
                return None
            time.sleep(0.6 + attempt)
    return None


def task(mkt, s, e):
    got = api(mkt, e, (e - s) // 60 + 1)
    if got is None:
        return mkt, None
    rows = [(mkt, c["candle_date_time_kst"][:16], c["opening_price"], c["high_price"],
             c["low_price"], c["trade_price"], c["candle_acc_trade_volume"]) for c in got]
    return mkt, rows


def main(max_calls=100000):
    conn = sqlite3.connect(CACHE)
    conn.execute("create table if not exists bars(market text, ts_kst text, o real,h real,l real,c real, v real, primary key(market,ts_kst))")
    conn.commit()
    have = set(conn.execute("select market, ts_kst from bars"))
    uni, _, _ = uptrades.load_all()
    pop = [r for r in uptrades.closed_list(uni) if r.get("strategy") in ("GEN3", "UPBIT_GEN3") and r.get("entry_price")]
    windows = collections.defaultdict(list)
    for r in pop:
        e = ts2epoch(r["entry_ts"])
        windows[r["symbol"]].append((e, e + 120 * 60))
    tasks = []
    for m, wins in windows.items():
        wins.sort()
        merged = []
        for a, b in wins:
            if merged and a - merged[-1][1] <= 30 * 60:
                merged[-1][1] = max(merged[-1][1], b)
            else:
                merged.append([a, b])
        for a, b in merged:
            s = a - 60
            while s <= b:
                seg_end = min(b, s + 199 * 60)
                need = any((m, datetime.datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M")) not in have
                           for t in range(s, seg_end + 60, 60))
                if need:
                    tasks.append((m, s, seg_end))
                s = seg_end + 60
    print("tasks", len(tasks), flush=True)
    n = 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        for mkt, rows in ex.map(lambda t: task(*t), tasks[:max_calls]):
            n += 1
            if rows:
                conn.executemany("insert or replace into bars values(?,?,?,?,?,?,?)", rows)
                conn.commit()
            if n % 100 == 0:
                print(f"{n}/{min(len(tasks),max_calls)}", flush=True)
    print("done calls", n, "bars", conn.execute("select count(*) from bars").fetchone()[0])


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 100000)
