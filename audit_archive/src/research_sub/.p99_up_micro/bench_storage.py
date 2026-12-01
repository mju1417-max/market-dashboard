#!/usr/bin/env python3
"""P99 파일럿 B: 1분 1행 요약 테이블의 실제 DB 증가량 실측 (합성 데이터, 격리 폴더)."""
import json, os, sqlite3, time, random

OUT = "<WORKSPACE>/research/.p99_up_micro"
NM = 302          # 2026-11-27 실측 KRW 마켓 수
MIN_PER_DAY = 1440


def build(path, schema, cols_real=True, days=1, quant=False, extra_index=None):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(schema)
    rnd = random.Random(7)
    rows = []
    t0 = time.time()
    n = 0
    for d in range(days):
        base = 1795000000 + d * 86400
        for m in range(NM):
            mk = f"KRW-C{m:03d}"
            for mi in range(MIN_PER_DAY):
                ts = base + mi * 60
                if quant:
                    # int 스케일: ratio*1e4, bps*10, sats
                    rows.append((mk, ts, rnd.randint(5000, 20000), rnd.randint(5000, 20000),
                                 rnd.randint(1, 500), rnd.randint(1, 100), rnd.randint(0, 300),
                                 rnd.randint(-10**8, 10**8), rnd.randint(0, 10**9)))
                else:
                    rows.append((mk, ts, rnd.random() * 3, rnd.random() * 3, rnd.random() * 60,
                                 rnd.random(), rnd.randint(0, 300), rnd.random() * 1e5,
                                 rnd.random() * 1e9))
                n += 1
            if len(rows) > 200000:
                c.executemany(f"INSERT INTO micro_1m VALUES ({','.join('?'*9)})", rows)
                rows = []
    if rows:
        c.executemany(f"INSERT INTO micro_1m VALUES ({','.join('?'*9)})", rows)
    if extra_index:
        c.execute(extra_index)
    c.commit()
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c.close()
    sz = os.path.getsize(path)
    return {"rows": n, "bytes": sz, "MiB": round(sz / 1048576, 2), "build_sec": round(time.time() - t0, 1)}


SCHEMA_REAL = """
CREATE TABLE micro_1m(
 market TEXT NOT NULL,
 ts INTEGER NOT NULL,
 bid_ask_ratio_top5 REAL,
 bid_ask_ratio_all REAL,
 spread_bps REAL,
 buy_vol_ratio REAL,
 trade_count INTEGER,
 net_buy_krw REAL,
 trade_krw REAL,
 PRIMARY KEY(market, ts)
) WITHOUT ROWID;
"""
SCHEMA_INT = """
CREATE TABLE micro_1m(
 market TEXT NOT NULL,
 ts INTEGER NOT NULL,
 bar_top5_bp INTEGER,      -- ratio*10000 (int)
 bar_all_bp INTEGER,       -- ratio*10000
 spread_bp10 INTEGER,      -- bps*10
 buy_ratio_bp INTEGER,     -- ratio*10000
 trade_count INTEGER,
 net_buy_krw INTEGER,      -- 원 단위
 trade_krw INTEGER,        -- 원 단위
 PRIMARY KEY(market, ts)
) WITHOUT ROWID;
"""
SCHEMA_REAL_IDX = SCHEMA_REAL + "CREATE INDEX idx_micro_ts ON micro_1m(ts);"
SCHEMA_INT_IDX = SCHEMA_INT + "CREATE INDEX idx_micro_ts ON micro_1m(ts);"


def main():
    res = {"nm_markets": NM, "rows_per_day": NM * MIN_PER_DAY}
    res["real_1day"] = build(f"{OUT}/bench_real_1d.db", SCHEMA_REAL, days=1)
    res["int_1day"] = build(f"{OUT}/bench_int_1d.db", SCHEMA_INT, days=1, quant=True)
    res["real_1day_tsidx"] = build(f"{OUT}/bench_real_1d_idx.db", SCHEMA_REAL_IDX, days=1)
    res["int_1day_tsidx"] = build(f"{OUT}/bench_int_1d_idx.db", SCHEMA_INT_IDX, days=1, quant=True)
    res["int_7day"] = build(f"{OUT}/bench_int_7d.db", SCHEMA_INT, days=7, quant=True)
    res["real_7day"] = build(f"{OUT}/bench_real_7d.db", SCHEMA_REAL, days=7)
    res["per_day_MiB"] = {
        "real": round(res["real_1day"]["MiB"], 2),
        "int": round(res["int_1day"]["MiB"], 2),
        "real_tsidx": round(res["real_1day_tsidx"]["MiB"], 2),
        "int_tsidx": round(res["int_1day_tsidx"]["MiB"], 2),
    }
    res["per_row_bytes"] = {
        "real": round(res["real_1day"]["bytes"] / res["real_1day"]["rows"], 1),
        "int": round(res["int_1day"]["bytes"] / res["int_1day"]["rows"], 1),
    }
    # 참고: 현재 운영 upbit_1m.db 크기·행수
    up = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
    c = sqlite3.connect("file:" + up + "?mode=ro", uri=True)
    n, mn, mx = c.execute("select count(*),min(ts_utc),max(ts_utc) from candles_1m").fetchone()
    c.close()
    res["ops_upbit_1m"] = {"bytes": os.path.getsize(up), "MiB": round(os.path.getsize(up) / 1048576, 1),
                           "rows": n, "min_ts": mn, "max_ts": mx,
                           "bytes_per_row": round(os.path.getsize(up) / n, 1),
                           "limit_MiB": 512,
                           "headroom_MiB": round(512 - os.path.getsize(up) / 1048576, 1)}
    # 대안: 같은 데이터를 5분 1행으로 다운샘플했을 때
    res["if_5min_rows_per_day"] = NM * 288
    with open(f"{OUT}/bench_storage.json", "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
