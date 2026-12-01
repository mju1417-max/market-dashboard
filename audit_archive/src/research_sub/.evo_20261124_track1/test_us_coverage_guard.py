#!/usr/bin/env python3
"""#1 커버리지 회귀 감시 시험 — 합성 DB 4종 + 실DB 1회(읽기 전용).

합성 케이스
  N 정상: 60분 창·직전 180분 모두 60종목/분 → OK
  S 정지:  30분 구간 봉 0(크레딧 소진 모사) → ALERT(zero_bar_run)
  P 부분복구: 최근 60분 15종목/분 vs 직전 60종목/분 → ALERT(ratio<0.6)
  H 하트비트: 봉은 정상인데 heartbeat 간격 1,800초 → ALERT(heartbeat_gap)
"""
import json
import os
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import us_coverage_guard as G   # noqa: E402

KST = timezone(timedelta(hours=9))
checks = []


def ok(name, cond, detail=""):
    checks.append((name, bool(cond), str(detail)))


def build(path, now, hours=5, syms=60, holes=(), partial_from=None, partial_syms=15):
    con = sqlite3.connect(path)
    con.execute("""CREATE TABLE candles_1m(symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL,
                   ts_kst TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, volume REAL,
                   PRIMARY KEY(symbol,ts_utc))""")
    con.execute("""CREATE TABLE fetch_log(symbol TEXT PRIMARY KEY, last_fetched_at TEXT,
                   status TEXT NOT NULL, error_msg TEXT, candles_saved INTEGER DEFAULT 0)""")
    con.execute("""CREATE TABLE bar_receipts(symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
                   received_at INTEGER NOT NULL, PRIMARY KEY(symbol,bar_ts))""")
    start = int((now // 60) * 60) - hours * 3600
    rows, recs = [], []
    for m in range(start, int((now // 60) * 60), 60):
        in_hole = any(a <= m < b for a, b in holes)
        if in_hole:
            continue
        n = partial_syms if (partial_from is not None and m >= partial_from) else syms
        for i in range(n):
            sym = "S%03d" % i
            rows.append((sym, m, datetime.fromtimestamp(m, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                         1, 1, 1, 1, 10))
            recs.append((sym, m, m + 75))
    con.executemany("INSERT OR REPLACE INTO candles_1m VALUES(?,?,?,?,?,?,?,?)", rows)
    con.executemany("INSERT OR REPLACE INTO bar_receipts VALUES(?,?,?)", recs)
    for i in range(syms):
        con.execute("INSERT OR REPLACE INTO fetch_log VALUES(?,?,?,?,?)",
                    ("S%03d" % i, datetime.fromtimestamp(now - 120, KST).isoformat(), "ok", None, 1))
    con.commit()
    con.close()


def heartbeat(path, now, gap_s=300, n=3):
    with open(path, "w", encoding="utf-8") as fh:
        for k in range(n):
            t = now - gap_s * (n - 1 - k)
            fh.write("%s\tquiet\t44s\n" % datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M:%S KST"))


def run():
    now = int(datetime(2026, 11, 24, 4, 20, tzinfo=KST).timestamp())
    tmp = tempfile.mkdtemp(prefix="uscov_")

    # N 정상
    p = os.path.join(tmp, "n.db"); h = os.path.join(tmp, "n.log")
    build(p, now); heartbeat(h, now)
    r = G.assess(p, h, now=now)
    ok("N 정상 → OK", r["verdict"] == "OK", r["alerts"] + r["warns"])
    ok("N ratio≈1", abs((r["coverage"]["ratio"] or 0) - 1.0) < 0.05, r["coverage"]["ratio"])
    ok("N cov_now=60", abs(r["coverage"]["now"] - 60) < 0.5, r["coverage"]["now"])

    # S 정지 후 부분 복구(정지 70분 전~20분 전, 최근 20분만 차 있음)
    p = os.path.join(tmp, "s.db"); h = os.path.join(tmp, "s.log")
    nm = (now // 60) * 60
    build(p, now, holes=[(nm - 70 * 60, nm - 20 * 60)]); heartbeat(h, now)
    r = G.assess(p, h, now=now, window_min=60, baseline_min=180)
    ok("S 정지 → ALERT", r["verdict"] == "ALERT", r["verdict"])
    ok("S ratio 하락 검출", (r["coverage"]["ratio"] or 9) < 0.60, r["coverage"]["ratio"])
    ok("S cov_now≈20(정지 40분 반영)", abs(r["coverage"]["now"] - 20) < 1.5, r["coverage"]["now"])

    # S3 이미 회복된 과거 정지 → 경보 없음(오탐 방지)
    p = os.path.join(tmp, "s3.db"); h = os.path.join(tmp, "s3.log")
    build(p, now, holes=[(nm - 200 * 60, nm - 170 * 60)]); heartbeat(h, now)
    r = G.assess(p, h, now=now, window_min=60, baseline_min=120)
    ok("S3 회복된 과거 정지는 OK", r["verdict"] == "OK", r["alerts"] + r["warns"])

    # S2 최근 창 안의 정지(30분 연속 0) → zero_bar_run
    p = os.path.join(tmp, "s2.db"); h = os.path.join(tmp, "s2.log")
    build(p, now, holes=[(nm - 40 * 60, nm - 10 * 60)]); heartbeat(h, now)
    r = G.assess(p, h, now=now, window_min=60, baseline_min=120)
    ok("S2 최근 정지 → zero_run 보고", r["coverage"]["zero_run_min"] >= 10, r["coverage"]["zero_run_min"])
    ok("S2 ALERT", r["verdict"] == "ALERT", r["alerts"])

    # P 부분 복구(최근 60분 15종목)
    p = os.path.join(tmp, "p.db"); h = os.path.join(tmp, "p.log")
    build(p, now, partial_from=nm - 60 * 60, partial_syms=15); heartbeat(h, now)
    r = G.assess(p, h, now=now, window_min=60, baseline_min=180)
    ok("P 부분복구 → ALERT(ratio)", any("ratio" in a for a in r["alerts"]), r["alerts"])
    ok("P cov_now≈15", abs(r["coverage"]["now"] - 15) < 1, r["coverage"]["now"])

    # H 하트비트 30분 간격
    p = os.path.join(tmp, "h.db"); h = os.path.join(tmp, "h.log")
    build(p, now); heartbeat(h, now, gap_s=1800)
    r = G.assess(p, h, now=now)
    ok("H 하트비트 공백 → ALERT", any("heartbeat" in a for a in r["alerts"]), r["alerts"])

    # I 빈 DB / 테이블 없음 → 예외 없이 cov 0 ALERT
    p = os.path.join(tmp, "e.db")
    sqlite3.connect(p).execute("CREATE TABLE candles_1m(symbol TEXT, ts_utc INTEGER)").connection.commit()
    r = G.assess(p, os.path.join(tmp, "none.log"), now=now)
    ok("I 빈 DB → ALERT", r["verdict"] == "ALERT", r["verdict"])

    # 실DB(읽기 전용) — 이번 사고의 실제 상태
    real = G.assess(G.DEFAULT_DB, G.DEFAULT_HB,
                    now=int(datetime(2026, 11, 24, 4, 24, tzinfo=KST).timestamp()))
    return r, real


def main():
    last, real = run()
    passed = sum(1 for _, c, _ in checks if c)
    for name, c, detail in checks:
        print("%s %s%s" % ("PASS" if c else "FAIL", name, "" if c else "  <- " + detail))
    print("selftest: %d/%d PASS" % (passed, len(checks)))
    out = {"checks": [{"name": n, "ok": c, "detail": d} for n, c, d in checks],
           "passed": passed, "total": len(checks), "all_pass": passed == len(checks),
           "real_db_snapshot": real}
    json.dump(out, open(os.path.join(HERE, "us_coverage_guard_selftest.json"), "w"),
              ensure_ascii=False, indent=1)
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
