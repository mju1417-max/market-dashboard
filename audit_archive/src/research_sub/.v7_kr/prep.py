#!/usr/bin/env python3
"""7차 KR 독립연구 — DB 1회 로드·캐시(읽기 전용)."""
import json, pickle, sqlite3, time
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
WS = "<WORKSPACE>"
DB = WS + "/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
OUT = WS + "/research/.v7_kr"

def main():
    t0 = time.time()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    data = {}
    cur = con.execute("SELECT symbol, ts_utc, ts_kst, open, high, low, close, volume FROM candles_1m ORDER BY symbol, ts_utc")
    sym = None; rows = []
    for s, tsu, tsk, o, h, l, c, v in cur:
        if s != sym:
            if sym is not None:
                data[sym] = np.array(rows, dtype="f8")
            sym = s; rows = []
        # epoch from kst string (배치 UTC 정합 확인용)
        rows.append((tsu, o, h, l, c, v))
    if sym is not None:
        data[sym] = np.array(rows, dtype="f8")
    con.close()
    # ts_kst 파싱 대신 ts_utc(유닉스) 사용 + KST 오프셋 9h
    meta = {s: {"n": int(a.shape[0])} for s, a in data.items()}
    fl = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    for s, name, mkt, lf, st, err, saved in fl.execute(
            "SELECT symbol,name,market,last_fetched_at,status,error_msg,candles_saved FROM fetch_log"):
        m = meta.setdefault(s, {"n": 0})
        m.update(name=name, market=mkt, last_fetched=lf, status=st, err=err, saved=saved)
    fl.close()
    with open(OUT + "/cache.pkl", "wb") as f:
        pickle.dump({"data": data, "meta": meta}, f, protocol=4)
    print("symbols", len(data), "bars", sum(len(a) for a in data.values()), "elapsed", round(time.time() - t0, 1))

if __name__ == "__main__":
    main()
