#!/usr/bin/env python3
"""한국 check.sh 변경 전/후 A/B 실측 (장외에 세션 경로를 강제한 임시 상태에서만).

실제 `state/`는 건드리지 않는다. 실행마다 .tmp_krprobe/state 를 새로 만든다.
"""
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time

ROOT = "<WORKSPACE>"
PROBE = os.path.join(ROOT, ".tmp_krprobe")
SRC_DB = os.path.join(ROOT, "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db")
SRC_STATE = os.path.join(ROOT, "scheduled-actions/🇰🇷-한국주식-패턴-분석/state")
SCRIPTS = {"old": os.path.join(ROOT, "research/.m2_20261118/backup/kr_check.sh.orig"),
           "new": os.path.join(ROOT, "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh")}


def make_state(recent=False):
    state = os.path.join(PROBE, "state")
    shutil.rmtree(state, ignore_errors=True)
    os.makedirs(state, exist_ok=True)
    db = os.path.join(state, "kr_1m.db")
    c = sqlite3.connect(db)
    c.executescript("""
CREATE TABLE IF NOT EXISTS candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL, ts_kst TEXT NOT NULL,
 open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
 PRIMARY KEY (symbol, ts_utc));
CREATE TABLE IF NOT EXISTS fetch_log (symbol TEXT PRIMARY KEY, name TEXT, market TEXT, last_fetched_at TEXT,
 status TEXT NOT NULL, error_msg TEXT, candles_saved INTEGER DEFAULT 0);
""")
    c.execute("ATTACH DATABASE ? AS s", ("file:%s?mode=ro" % SRC_DB,))
    c.execute("INSERT INTO fetch_log(symbol,name,market,last_fetched_at,status,error_msg,candles_saved) "
              "SELECT symbol,name,market,last_fetched_at,status,error_msg,candles_saved FROM s.fetch_log")
    # 실제 운영 상태와 같게: 오늘 봉을 380종목, 나머지는 마지막 봉 1개만
    c.execute("""INSERT INTO candles_1m(symbol,ts_utc,ts_kst,open,high,low,close,volume)
                 SELECT c.symbol, c.ts_utc, c.ts_kst, c.open,c.high,c.low,c.close,c.volume FROM s.candles_1m c
                 JOIN (SELECT symbol, MAX(ts_utc) mx FROM s.candles_1m GROUP BY symbol) m
                   ON m.symbol=c.symbol AND m.mx=c.ts_utc""")
    c.commit()
    c.execute("DETACH DATABASE s")
    if recent:
        # 정상 순환 상태(모든 종목을 10분 전에 방문)를 흉내 — 증분 창 경로만 타게 한다
        import datetime as _dt
        now_ep = int(time.time())
        c.execute("UPDATE candles_1m SET ts_utc=? , ts_kst=?",
                  (now_ep - 600, _dt.datetime.fromtimestamp(now_ep - 600, _dt.timezone(_dt.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S")))
        c.commit()
    n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    c.close()
    for f in ("market_history.json", "surge_patterns.json", "forward_trades.json", "collector_cursor.json"):
        shutil.copy(os.path.join(SRC_STATE, f), os.path.join(state, f))
    return n


def prepare(tag):
    src = SCRIPTS[tag]
    text = open(src, encoding="utf-8").read()
    text = text.replace(
        "    in_session = (not test_postclose) and (now.weekday() < 5) and ((9, 0) <= hm <= (15, 45))",
        "    in_session = True  # PROBE")
    text = text.replace(
        "    postclose_window = test_postclose or ((now.weekday() < 5) and ((15, 46) <= hm <= (16, 15)))",
        "    postclose_window = False  # PROBE")
    assert "in_session = True  # PROBE" in text, tag
    path = os.path.join(PROBE, "probe_%s.sh" % tag)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    return path


def run(tag, recent=False):
    rows = make_state(recent=recent)
    script = prepare(tag)
    t0 = time.monotonic()
    p = subprocess.run(["sh", os.path.basename(script)], cwd=PROBE,
                       capture_output=True, text=True, timeout=90)
    el = time.monotonic() - t0
    state = os.path.join(PROBE, "state")
    cur = json.load(open(os.path.join(state, "collector_cursor.json"), encoding="utf-8"))
    hot = {}
    hp = os.path.join(state, "hot_symbols.json")
    if os.path.exists(hp):
        hot = json.load(open(hp, encoding="utf-8"))
    pend = os.path.join(state, "pending_report.json")
    rep = json.load(open(pend, encoding="utf-8")) if os.path.exists(pend) else {}
    c = sqlite3.connect(os.path.join(state, "kr_1m.db"))
    ok = c.execute("SELECT COUNT(*) FROM fetch_log WHERE last_fetched_at > ?",
                   (time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() - 300)),)).fetchone()[0]
    errs = c.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
    c.close()
    return {
        "tag": tag, "seed_rows": rows, "elapsed_s": round(el, 1), "rc": p.returncode,
        "processed_rotation": cur.get("last_batch_processed"),
        "yahoo_requests": cur.get("last_yahoo_requests"),
        "yahoo_window": cur.get("last_yahoo_window"),
        "yahoo_full": cur.get("last_yahoo_full"),
        "yahoo_429": cur.get("last_yahoo_429"),
        "naver_targets": hot.get("targets", rep.get("realtime_topup", {}).get("hot_symbols")),
        "naver_symbols": hot.get("naver_realtime_symbols"),
        "naver_seconds": hot.get("naver_seconds"),
        "naver_rows": hot.get("naver_realtime_rows"),
        "naver_errors": hot.get("naver_errors"),
        "fetch_log_refreshed_5m": ok, "fetch_log_errors": errs,
        "stdout_tail": (p.stdout or "")[-200:].replace("\n", " "),
        "stderr_tail": (p.stderr or "")[-200:].replace("\n", " "),
    }


if __name__ == "__main__":
    order = sys.argv[1:] or ["old", "new", "old", "new"]
    recent = bool(os.environ.get("KR_AB_RECENT"))
    out = []
    for tag in order:
        r = run(tag, recent=recent)
        r["mode"] = "recent" if recent else "sparse"
        out.append(r)
        print(json.dumps(r, ensure_ascii=False), flush=True)
    json.dump(out, open(os.path.join(PROBE, "ab_result.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
