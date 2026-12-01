#!/usr/bin/env python3
"""US 스캔 산출물의 **시각·원천 해시 고정** (2026-11-24 82차 트랙A).

목적: 리포트가 "언제의 어떤 원본을 읽어 만든 스캔인지"를 잃지 않게 한다.
  · 하루 1회(그날 첫 성공 회차) `us_1m.db`의 sha256·바이트·행수·최대시각을
    `state/us_scan_manifest.json`에 고정한다(원장 아님, 읽기 전용 계산).
  · 같은 파일을 쓰는 리포트·백필 산출물은 이 manifest의 date+sha를 인용한다.
  · 원본은 `mode=ro`로만 열고 아무것도 쓰지 않는다.

사용
  python3 research/us_scan_manifest.py                 # 오늘 것이 없을 때만 계산
  python3 research/us_scan_manifest.py --force         # 다시 계산
  python3 research/us_scan_manifest.py --print         # 현재 manifest 출력
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
STATE = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"
DB = STATE / "us_1m.db"
OUT = STATE / "us_scan_manifest.json"


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def sha256(path, limit_s=None):
    h = hashlib.sha256()
    t0 = time.time()
    with open(path, "rb") as fh:
        while True:
            if limit_s and time.time() - t0 > limit_s:
                return None, round(time.time() - t0, 1)
            b = fh.read(8 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest(), round(time.time() - t0, 1)


def build(limit_s=None):
    now = datetime.now(KST)
    digest, secs = sha256(DB, limit_s)
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
    con.execute("PRAGMA query_only=ON")
    bars = con.execute("select count(*) from candles_1m").fetchone()[0]
    max_ts = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    symbols = con.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    con.close()
    st = DB.stat()
    man = {
        "kind": "us_scan_manifest",
        "date_kst": now.strftime("%Y-%m-%d"),
        "computed_at": now.strftime("%Y-%m-%dT%H:%M:%S"),
        "complete": digest is not None,
        "source": {"path": str(DB), "bytes": st.st_size,
                   "mtime_kst": kst(st.st_mtime), "sha256": digest,
                   "hash_seconds": secs,
                   "note": "hash는 당일 첫 성공 회차의 원본 지문. 이후 봉이 늘면 sha는 달라진다."},
        "data": {"bars": bars, "symbols": symbols, "max_bar_kst": kst(max_ts) if max_ts else None},
    }
    return man


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--print", action="store_true")
    ap.add_argument("--limit-sec", type=float, default=None)
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    out = Path(a.out)
    today = datetime.now(KST).strftime("%Y-%m-%d")
    cur = None
    if out.exists():
        try:
            cur = json.load(open(out, encoding="utf-8"))
        except Exception:
            cur = None
    if a.print:
        print(json.dumps(cur, ensure_ascii=False))
        return 0
    if cur and cur.get("date_kst") == today and cur.get("complete") and not a.force:
        print(json.dumps({"ok": True, "skipped": "already_today", "date": today,
                          "sha256": cur["source"]["sha256"]}, ensure_ascii=False))
        return 0
    man = build(a.limit_sec)
    if not man["complete"]:
        print(json.dumps({"ok": False, "reason": "hash_timeout", "seconds": man["source"]["hash_seconds"]},
                         ensure_ascii=False))
        return 3
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, out)
    history = out.parent / "us_scan_manifest_history.jsonl"
    with open(history, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(man, ensure_ascii=False) + "\n")
    print(json.dumps({"ok": True, "date": man["date_kst"], "sha256": man["source"]["sha256"],
                      "bars": man["data"]["bars"], "hash_seconds": man["source"]["hash_seconds"]},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
