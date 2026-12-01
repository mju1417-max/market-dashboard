"""95차 — 청산 연구용 1분봉 완전 수집(업비트 공개 API, 읽기 전용) → research/.p95/api_bars.db

DB(upbit_1m.db)는 우선 감시·순환 수집이라 창 안 1분봉이 절반 이상 비는 경우가 있어(실측 coverage 중앙 0.525,
최악 0.008), 청산 시뮬레이션용으로 거래별 창을 업비트 API에서 직접 채운다. 거래·주문 없음.
"""
import json, sqlite3, datetime, time, urllib.request, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uptrades

KST = datetime.timezone(datetime.timedelta(hours=9))
CACHE = "research/.p95/api_bars.db"


def ts2epoch(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def db():
    c = sqlite3.connect(CACHE)
    c.execute("create table if not exists bars(market text, ts_kst text, o real,h real,l real,c real, v real, primary key(market,ts_kst))")
    c.commit()
    return c


def api(market, to_epoch, count):
    to = datetime.datetime.fromtimestamp(to_epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    url = f"https://api.upbit.com/v1/candles/minutes/1?market={market}&to={to}&count={min(count,200)}"
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "p95-research/1.0"})
            return json.load(urllib.request.urlopen(req, timeout=20))
        except Exception as e:
            if attempt == 3:
                print("FAIL", market, to_epoch, e)
                return []
            time.sleep(1.0 + attempt)
    return []


def main():
    uni, _, _ = uptrades.load_all()
    cl = uptrades.closed_list(uni)
    pop = [r for r in cl if r.get("strategy") in ("GEN3", "UPBIT_GEN3") and r.get("entry_price")]
    windows = collections.defaultdict(list)
    for r in pop:
        e = ts2epoch(r["entry_ts"])
        windows[r["symbol"]].append((e, e + 120 * 60))
    conn = db()
    have = set()
    for m, k in conn.execute("select market, ts_kst from bars"):
        have.add((m, k))
    total_calls = 0
    for mi, (m, wins) in enumerate(sorted(windows.items()), 1):
        wins.sort()
        merged = []
        for a, b in wins:
            if merged and a - merged[-1][1] <= 30 * 60:
                merged[-1][1] = max(merged[-1][1], b)
            else:
                merged.append([a, b])
        for a, b in merged:
            # 200분 단위로 절단
            s = a - 60
            while s <= b:
                seg_end = min(b, s + 199 * 60)
                need = [t for t in range(s, seg_end + 60, 60)
                        if (m, datetime.datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M")) not in have]
                if need:
                    got = api(m, seg_end, (seg_end - s) // 60 + 1)
                    total_calls += 1
                    rows = []
                    for c in got:
                        ts = c["candle_date_time_kst"][:16]
                        rows.append((m, ts, c["opening_price"], c["high_price"], c["low_price"], c["trade_price"], c["candle_acc_trade_volume"]))
                        have.add((m, ts))
                    if rows:
                        conn.executemany("insert or replace into bars values(?,?,?,?,?,?,?)", rows)
                        conn.commit()
                    time.sleep(0.12)
                s = seg_end + 60
        if mi % 25 == 0:
            print(f"{mi}/{len(windows)} markets, calls={total_calls}", flush=True)
    n = conn.execute("select count(*) from bars").fetchone()[0]
    print("bars cached", n, "api calls", total_calls)


if __name__ == "__main__":
    main()
