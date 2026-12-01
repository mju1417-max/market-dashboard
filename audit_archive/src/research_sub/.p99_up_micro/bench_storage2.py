#!/usr/bin/env python3
"""P99 파일럿 B-2: 시장 수·주기·인덱스별 증가량(1일 실측 + 선형 외삽)."""
import json, os, sqlite3, time, random

OUT = "<WORKSPACE>/research/.p99_up_micro"
COLS = "?,?,?,?,?,?,?,?,?"


def build(path, nm, every_min=1, days=1, quant=True):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=MEMORY")
    c.execute("PRAGMA synchronous=OFF")
    if quant:
        c.execute("""CREATE TABLE micro_1m(market TEXT, ts INTEGER, bar_top5_bp INTEGER,
                     bar_all_bp INTEGER, spread_bp10 INTEGER, buy_ratio_bp INTEGER,
                     trade_count INTEGER, net_buy_krw INTEGER, trade_krw INTEGER,
                     PRIMARY KEY(market, ts)) WITHOUT ROWID""")
    else:
        c.execute("""CREATE TABLE micro_1m(market TEXT, ts INTEGER, bar_top5 REAL, bar_all REAL,
                     spread_bps REAL, buy_ratio REAL, trade_count INTEGER, net_buy_krw REAL,
                     trade_krw REAL, PRIMARY KEY(market, ts)) WITHOUT ROWID""")
    rnd = random.Random(11)
    n = 0
    t0 = time.time()
    per_day = 1440 // every_min
    for d in range(days):
        base = 1795000000 + d * 86400
        rows = []
        for m in range(nm):
            mk = f"KRW-C{m:03d}"
            for k in range(per_day):
                ts = base + k * 60 * every_min
                if quant:
                    rows.append((mk, ts, rnd.randint(5000, 20000), rnd.randint(5000, 20000),
                                 rnd.randint(1, 500), rnd.randint(1, 10000),
                                 rnd.randint(0, 300), rnd.randint(-10**8, 10**8),
                                 rnd.randint(0, 10**9)))
                else:
                    rows.append((mk, ts, rnd.random() * 3, rnd.random() * 3, rnd.random() * 60,
                                 rnd.random(), rnd.randint(0, 300), rnd.random() * 1e5,
                                 rnd.random() * 1e9))
                n += 1
        c.executemany(f"INSERT INTO micro_1m VALUES({COLS})", rows)
    c.commit()
    bs = os.path.getsize(path)
    bt = time.time() - t0
    # ts 인덱스 추가 비용
    t1 = time.time()
    c.execute("CREATE INDEX idx_micro_ts ON micro_1m(ts)")
    c.commit()
    isz = os.path.getsize(path)
    it = time.time() - t1
    c.close()
    return {"nm": nm, "every_min": every_min, "days": days, "rows": n,
            "rows_per_day": nm * per_day,
            "no_index_MiB": round(bs / 1048576, 2), "with_tsidx_MiB": round(isz / 1048576, 2),
            "bytes_per_row": round(bs / n, 1), "insert_sec": round(bt, 1), "index_sec": round(it, 1),
            "MiB_per_day_no_index": round(bs / 1048576 / days, 2),
            "MiB_per_day_with_tsidx": round(isz / 1048576 / days, 2)}


def main():
    res = {}
    # 기존 1일 파일(302마켓·1분·전체)의 인덱스 비용
    p = f"{OUT}/bench_int_1d.db"
    b = os.path.getsize(p)
    c = sqlite3.connect(p); t = time.time()
    c.execute("CREATE INDEX IF NOT EXISTS idx_micro_ts ON micro_1m(ts)"); c.commit()
    a = os.path.getsize(p); c.close()
    res["one_day_302_real"] = {"MiB": round(os.path.getsize(f"{OUT}/bench_real_1d.db") / 1048576, 2),
                              "rows": 434880,
                              "bytes_per_row": round(os.path.getsize(f"{OUT}/bench_real_1d.db") / 434880, 1)}
    res["one_day_302_int"] = {"MiB": round(b / 1048576, 2), "with_tsidx_MiB": round(a / 1048576, 2),
                             "index_sec": round(time.time() - t, 1),
                             "bytes_per_row": round(b / 434880, 1)}
    # 변형: 종목 수 × 주기 격자 (1일씩 실측)
    for nm in (120, 302):
        for ev in (1, 5):
            key = f"nm{nm}_every{ev}min"
            res[key] = build(f"{OUT}/bench_{key}.db", nm, every_min=ev, days=1, quant=True)
            print(key, res[key]["no_index_MiB"], res[key]["with_tsidx_MiB"], flush=True)
    # 2일 실측으로 선형성 확인 (대표 1개)
    res["nm302_every1min_2days"] = build(f"{OUT}/bench_nm302_2d.db", 302, 1, days=2, quant=True)
    # 7일 롤링 외삽
    lin = res["one_day_302_int"]["MiB"]
    res["projection_7day_MiB"] = {
        "302mk_1min_int_no_index": round(lin * 7, 1),
        "302mk_1min_int_with_tsidx": round(res["one_day_302_int"]["with_tsidx_MiB"] * 7, 1),
        "302mk_1min_real_no_index": round(res["one_day_302_real"]["MiB"] * 7, 1),
        "120mk_1min_int_no_index": round(res["nm120_every1min"]["no_index_MiB"] * 7, 1),
        "302mk_5min_int_no_index": round(res["nm302_every5min"]["no_index_MiB"] * 7, 1),
        "120mk_5min_int_no_index": round(res["nm120_every5min"]["no_index_MiB"] * 7, 1),
    }
    with open(f"{OUT}/bench_storage2.json", "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in res.items()}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
