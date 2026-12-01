#!/usr/bin/env python3
"""P119 1시간봉 피처 일일 최신화 실행기 — 수집(update_1h) → 필요 시 재빌드(build) → 상태 기록.

호출: `python3 research/.p119/daily_update.py` (예약 04시 종합 보고 6절 1단계에서 매일 1회)

- 동시 실행 금지: `research/.p119/.update.lock` (flock 비차단). 이미 돌고 있으면 exit 3.
- 빌드는 **DB 최신 봉이 npz 보다 앞선 시장만** 다시 만든다(신규 봉 0이면 빌드 0 — 낭비 없음).
- 상태: `research/.p119/update_status.json`(최근 회차 전문) + `update_log.jsonl`(누적 1줄).
- 종료: 0 정상 / 2 수집·빌드 실패 / 3 이미 실행 중.
- 예약 샌드박스에서는 `research/` 가 읽기전용이라 이 스크립트는 **AI 턴(04시 보고)** 에서만 돈다.
"""
import argparse
import fcntl
import json
import os
import sqlite3
import subprocess
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__)) + "/"
DB = BASE + "bars.db"
STATUS = BASE + "update_status.json"
LOG = BASE + "update_log.jsonl"
LOCK = BASE + ".update.lock"
MARKETS = ("UP", "KR", "US")


def db_last_ts():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        return {m: int(con.execute(
            "select coalesce(max(ts),0) from bars where market=? and interval='1h'", (m,)).fetchone()[0])
            for m in MARKETS}
    finally:
        con.close()


def npz_last_ts():
    out = {}
    for m in MARKETS:
        try:
            out[m] = int(json.load(open(f"{BASE}build_{m}.json"))["last_ts"])
        except Exception:
            out[m] = None
    return out


def run(cmd, timeout):
    t0 = time.time()
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=BASE)
        return dict(rc=r.returncode, sec=round(time.time() - t0, 1),
                    out=(r.stdout or "").strip()[-4000:], err=(r.stderr or "").strip()[-1500:])
    except subprocess.TimeoutExpired as e:
        return dict(rc=124, sec=round(time.time() - t0, 1), out=(e.stdout or "")[-1000:] if e.stdout else "",
                    err=f"timeout>{timeout}s")


def write_status(doc):
    tmp = STATUS + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATUS)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--skip-up", action="store_true", help="업비트 수집 생략(네트워크 점검용)")
    args = ap.parse_args()

    lockf = open(LOCK, "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("p119=busy", flush=True)
        return 3

    t0 = time.time()
    before_db, before_npz = db_last_ts(), npz_last_ts()
    doc = dict(started_iso=time.strftime("%Y-%m-%dT%H:%M:%S%z"), before_db=before_db, before_npz=before_npz)

    mkt = "KR,US" if args.skip_up else "all"
    coll = run([sys.executable, "update_1h.py", "--market", mkt], 600)
    doc["collect"] = coll
    doc["collect_json"] = None
    try:
        doc["collect_json"] = json.loads(coll["out"].splitlines()[-1])
    except Exception:
        pass
    try:
        doc["new_bars"] = {m: int((v or {}).get("new") or 0)
                           for m, v in (doc["collect_json"] or {}).get("markets", {}).items()}
    except Exception:
        doc["new_bars"] = None

    after_db = db_last_ts()
    need = [m for m in MARKETS if (after_db.get(m) or 0) > (before_npz.get(m) or 0)]
    builds = {}
    for m in need:
        builds[m] = run([sys.executable, "build.py", m], 300)
    doc["build_markets"] = need
    doc["builds"] = builds

    after_npz = npz_last_ts()
    doc["after_db"], doc["after_npz"] = after_db, after_npz
    lag_h = {m: (round((time.time() - after_npz[m]) / 3600.0, 1) if after_npz.get(m) else None) for m in MARKETS}
    doc["lag_h"] = lag_h
    ok = coll["rc"] == 0 and all(b["rc"] == 0 for b in builds.values()) and all(
        (after_npz.get(m) or 0) >= (after_db.get(m) or 0) for m in MARKETS)
    doc["ok"] = ok
    doc["sec"] = round(time.time() - t0, 1)
    doc["finished_iso"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    write_status(doc)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps({k: doc[k] for k in ("finished_iso", "ok", "sec", "before_npz", "after_npz",
                                                "lag_h", "build_markets", "new_bars")}, ensure_ascii=False) + "\n")
    try:
        os.fsync(os.open(LOG, os.O_RDONLY))
    except Exception:
        pass
    if not args.quiet:
        print(json.dumps({k: doc[k] for k in ("ok", "sec", "before_npz", "after_npz", "lag_h",
                                              "build_markets", "new_bars")}, ensure_ascii=False))
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
