#!/usr/bin/env python3
"""제83차 트랙A — 보고 직전 수치 재측정(US 512 위험 정정 계산, KR 위험, 부분타임스탬프 결함)."""
import sqlite3, os, json
from datetime import datetime, timezone, timedelta
from collections import Counter

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
US = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
KR = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
LIMIT = 536870912
OUT = f"{ROOT}/research/.p83_track_a"


def et_bucket(t):
    d = datetime.fromtimestamp(t, timezone.utc) - timedelta(hours=5)
    m = d.hour * 60 + d.minute
    return ("REG" if 570 <= m < 960 else "PRE" if 240 <= m < 570
            else "POST" if 960 <= m < 1200 else "OFF"), d.strftime("%Y-%m-%d")


def main():
    now = datetime.now(KST)
    res = {"kind": "p83_final_numbers", "at": now.isoformat(timespec="seconds")}
    # US
    st = os.stat(US)
    c = sqlite3.connect(f"file:{US}?mode=ro", uri=True)
    c.execute("pragma temp_store=memory")
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    per = Counter()
    for (t,) in c.execute("select ts_utc from candles_1m"):
        b, d = et_bucket(t)
        per[(d, b)] += 1
    sess = {}
    for (d, b), n in per.items():
        sess.setdefault(d, {})[b] = n
    sess_tot = {d: sum(v.values()) for d, v in sess.items()}
    unaligned = c.execute("select count(*) from candles_1m where ts_utc%60<>0").fetchone()[0]
    dupmin = c.execute("select count(*) from (select symbol, ts_utc/60 m, count(*) n from candles_1m group by symbol, m having n>1)").fetchone()[0]
    bpr = st.st_size / rows
    latest = sorted(sess_tot)[-1]
    per_session = sess_tot[latest]
    res["us"] = {
        "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
        "pct_of_512": round(st.st_size / LIMIT * 100, 2),
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
        "rows": rows, "bytes_per_row": round(bpr, 2),
        "per_et_session_total_bars": {d: sess_tot[d] for d in sorted(sess_tot)},
        "per_et_session_bucket_detail": {d: sess[d] for d in sorted(sess)},
        "latest_session_bars": per_session,
        "est_mib_per_session": round(per_session * bpr / 1048576, 2),
        "remaining_mib": round((LIMIT - st.st_size) / 1048576, 2),
        "sessions_until_512": round((LIMIT - st.st_size) / (per_session * bpr), 2),
        "partial_timestamp_rows": unaligned,
        "duplicate_minute_keys": dupmin,
        "note": "정정: 종전 '세션 간 차분 평균 56,693봉'은 성장률이 아니라 세션 변동이다. 성장률은 최신 세션 총 봉수(정규+프리+에프터)로 계산한다.",
    }
    c.close()
    # KR
    st = os.stat(KR)
    k = sqlite3.connect(f"file:{KR}?mode=ro", uri=True)
    k.execute("pragma temp_store=memory")
    krows = k.execute("select count(*) from candles_1m").fetchone()[0]
    kdays = k.execute("select substr(ts_kst,1,10) d, count(*) from candles_1m group by d order by d").fetchall()
    k.close()
    day_bars = [n for d, n in kdays if d != now.strftime("%Y-%m-%d")]
    avg_day = sum(day_bars) / len(day_bars) if day_bars else 0
    kbpr = st.st_size / krows if krows else None
    res["kr"] = {
        "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
        "pct_of_512": round(st.st_size / LIMIT * 100, 2),
        "rows": krows, "days": kdays,
        "avg_session_bars": round(avg_day, 0),
        "bytes_per_row": round(kbpr, 2) if kbpr else None,
        "est_mib_per_session": round(avg_day * kbpr / 1048576, 2) if kbpr else None,
        "remaining_mib": round((LIMIT - st.st_size) / 1048576, 2),
        "sessions_until_512": round((LIMIT - st.st_size) / (avg_day * kbpr), 2) if kbpr and avg_day else None,
        "note": "82차에서 10:17 트림 후 197.8MiB → 지금 약 280MiB. 트림 없이 4~5거래일이면 상한.",
    }
    p = f"{OUT}/final_numbers_{now.strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    print("WROTE", p)


if __name__ == "__main__":
    main()
