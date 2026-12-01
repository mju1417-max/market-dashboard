#!/usr/bin/env python3
"""운영 us_1m.db 의 크기·mtime·행수를 30초 간격으로 표본 기록(읽기 전용). 수집기 쓰기 정지 시각 실측용."""
import json, os, sqlite3, time
from datetime import datetime, timezone, timedelta
KST = timezone(timedelta(hours=9))
P = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
OUT = "<WORKSPACE>/research/.p87_track_a/live_samples.jsonl"
end = time.time() + 3 * 3600
while time.time() < end:
    now = datetime.now(KST).isoformat(timespec="seconds")
    st = os.stat(P)
    rec = {"at_kst": now, "bytes": st.st_size, "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds")}
    try:
        c = sqlite3.connect(f"file:{P}?mode=ro", uri=True, timeout=10)
        rec["rows"] = c.execute("select count(*) from candles_1m").fetchone()[0]
        rec["max_ts_kst"] = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        c.close()
    except Exception as e:
        rec["err"] = f"{type(e).__name__}: {e}"
    with open(OUT, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    time.sleep(30)
