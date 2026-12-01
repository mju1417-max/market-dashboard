#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p88_finalize/up_inflow_test.py — UP 분할 v2 '쓰기 잠금 + 절체 중 유입분 보존' 사본 시험.

무엇을 하나
  ① 사본 UP 라이브 옆에서 **수집기 대역(별도 프로세스)** 이 0.15초마다 새 봉을 INSERT 한다
     (실제 수집기와 같은 방식: 매번 새 연결 → 교체 뒤에는 새 파일에 쓴다).
  ② 그 사이 엔진 v2 를 preflight→backup→build→verify→swap→post→manifest 로 실행한다.
  ③ 끝난 뒤 **대역이 쓴 모든 키**가 (a) 새 라이브에 있거나 (b) 보존된 precutover 사본에 있는지,
     그리고 아카이브·라이브가 서로 겹치지 않는지 검사한다.

경계
  · 운영 state 는 건드리지 않는다. `--state-dir` 는 사본만 받는다(엔진이 운영 경로를 거부).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import sqlite3

KST = timezone(timedelta(hours=9))
SB = Path("<WORKSPACE>/research/.p88_finalize/up_sbx")
STATE = SB / "state"
LIVE = STATE / "upbit_1m.db"
ENGINE = "<WORKSPACE>/research/p88_up_split_v2.py"
MARK = SB / "writer_keys.json"


def writer(stop_after=95.0):
    """수집기 대역: 새 연결마다 한 봉씩. 키를 파일에 남긴다."""
    keys = []
    t0 = time.time()
    i = 0
    while time.time() - t0 < stop_after:
        ts = int(time.time()) // 60 * 60            # 분 단위(수집기와 같은 규칙)
        key = ("WRITER-%02d" % (i % 5), ts)
        try:
            c = sqlite3.connect(str(LIVE), timeout=1.0)
            c.execute("PRAGMA busy_timeout=1000")
            c.execute("INSERT OR IGNORE INTO candles_1m (market, ts_utc, ts_kst, open, high, low, close, "
                      "volume, trade_price) VALUES (?,?,?,?,?,?,?,?,?)",
                      (key[0], ts, datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                       1.0, 1.0, 1.0, 1.0, 1.0, 1.0))
            c.execute("INSERT OR IGNORE INTO bar_receipts (market, bar_ts, received_at) VALUES (?,?,?)",
                      (key[0], ts, int(time.time())))
            c.commit()
            c.close()
            keys.append({"key": list(key), "at": time.time(), "ok": True})
        except Exception as exc:
            keys.append({"key": list(key), "at": time.time(), "ok": False, "err": str(exc)[:80]})
        i += 1
        time.sleep(0.15)
    MARK.write_text(json.dumps(keys), encoding="utf-8")


def run(phase, extra=()):
    cmd = [sys.executable, ENGINE, "--state-dir", str(STATE), "--tag", "inflow",
           "--phase", phase, *extra]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True)
    print("== %s rc=%s %.1fs ==" % (phase, p.returncode, time.time() - t0))
    print((p.stdout or "").strip()[-800:])
    if p.returncode != 0:
        print((p.stderr or "").strip()[-800:])
        raise SystemExit("phase failed: %s" % phase)
    return p


def verify(keys):
    live = sqlite3.connect("file:%s?mode=ro" % LIVE, uri=True)
    st = json.load(open(SB / "work_inflow" / "state.json"))
    hist = st["swap"]["hist_path"]
    old = st["swap"]["old_live_kept"]
    live.execute("ATTACH DATABASE ? AS h", ("file:%s?mode=ro" % hist,))
    live.execute("ATTACH DATABASE ? AS o", ("file:%s?mode=ro" % old,))
    live_rows = live.execute("select count(*) from main.candles_1m").fetchone()[0]
    hist_rows = live.execute("select count(*) from h.candles_1m").fetchone()[0]
    old_rows = live.execute("select count(*) from o.candles_1m").fetchone()[0]
    ov = live.execute("select count(*) from main.candles_1m m join h.candles_1m x "
                      "on x.market=m.market and x.ts_utc=m.ts_utc").fetchone()[0]
    in_live = in_old = in_hist = nowhere = 0
    for k in keys:
        if not k.get("ok"):
            continue
        m, t = k["key"]
        a = live.execute("select 1 from main.candles_1m where market=? and ts_utc=?", (m, t)).fetchone()
        b = live.execute("select 1 from o.candles_1m where market=? and ts_utc=?", (m, t)).fetchone()
        c = live.execute("select 1 from h.candles_1m where market=? and ts_utc=?", (m, t)).fetchone()
        in_live += bool(a)
        in_old += bool(b)
        in_hist += bool(c)
        nowhere += (not a and not b and not c)
    res = {
        "written_ok": sum(1 for k in keys if k.get("ok")),
        "written_failed_busy": sum(1 for k in keys if not k.get("ok")),
        "keys_in_live": in_live, "keys_in_precutover_copy": in_old,
        "keys_in_archive_part": in_hist, "keys_nowhere": nowhere,
        "live_rows": live_rows, "hist_rows": hist_rows, "live_x_hist_overlap": ov,
        "precutover_rows": old_rows,
        "inflow_merge": st.get("inflow_merge"),
        "swap_lock": st.get("swap_lock"),
        "swap_seconds": st["swap"].get("swap_seconds"),
        "PASS": bool(nowhere == 0 and ov == 0 and st.get("inflow_merge", {}).get("missing_after_merge") == 0),
    }
    live.close()
    return res


def main():
    if "--writer-only" in sys.argv:
        writer(float(sys.argv[sys.argv.index("--writer-only") + 1]))
        return 0
    # ① 대역 수집기 시작(별도 프로세스)
    wp = subprocess.Popen([sys.executable, __file__, "--writer-only", "95"])
    time.sleep(2.0)
    out = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "engine": ENGINE}
    for ph in ("preflight", "backup", "build", "verify"):
        run(ph, ("--force-gate",))
    run("swap", ("--force-gate",))
    run("post")
    run("manifest")
    wp.wait(timeout=120)
    keys = json.loads(MARK.read_text())
    out["result"] = verify(keys)
    out["keys_by_phase"] = {
        "before_swap": sum(1 for k in keys if k["at"] < 0),
    }
    (SB / "inflow_test.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out["result"], ensure_ascii=False, indent=1))
    return 0 if out["result"]["PASS"] else 1


if __name__ == "__main__":
    sys.exit(main())
