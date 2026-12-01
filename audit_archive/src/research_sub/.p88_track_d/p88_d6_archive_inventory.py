#!/usr/bin/env python3
"""88차 트랙D — 아카이브 인벤토리(크기·무결성·행수·중복 지문) 및 정리 후보 판정.

삭제는 절대 하지 않는다. 후보 목록과 근거만 만든다.
산출: research/.p88_track_d/d6_archive_inventory.json
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ARCH = {
    "US": "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive",
    "KR": "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive",
    "UP": "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/archive",
}
OUT = "<WORKSPACE>/research/.p88_track_d/d6_archive_inventory.json"
QUICK = os.environ.get("P88_QUICK") == "1"


def sha_file(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def probe(p):
    d = {"bytes": os.path.getsize(p),
         "mib": round(os.path.getsize(p) / 1048576, 2),
         "mtime_kst": datetime.fromtimestamp(os.path.getmtime(p), KST).isoformat(timespec="seconds")}
    try:
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
        c.execute("pragma busy_timeout=120000")
        tabs = [r[0] for r in c.execute("select name from sqlite_master where type='table'")]
        d["tables"] = tabs
        if "candles_1m" in tabs:
            d["rows"] = c.execute("select count(*) from candles_1m").fetchone()[0]
        if "bar_receipts" in tabs:
            d["receipts"] = c.execute("select count(*) from bar_receipts").fetchone()[0]
        if QUICK:
            d["quick_check"] = c.execute("pragma quick_check").fetchone()[0]
        c.close()
    except Exception as e:
        d["error"] = f"{type(e).__name__}: {str(e)[:160]}"
    return d


res = {"kind": "p88_archive_inventory", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
       "markets": {}}
_only = os.environ.get("P88_MARKET")
for mk, dirp in ARCH.items():
    if _only and mk != _only:
        continue
    if not os.path.isdir(dirp):
        res["markets"][mk] = {"dir": dirp, "files": [], "note": "디렉터리 없음"}
        continue
    files = []
    for name in sorted(os.listdir(dirp)):
        p = os.path.join(dirp, name)
        if not os.path.isfile(p) or not name.endswith(".db"):
            continue
        e = {"name": name, **probe(p)}
        files.append(e)
        print(mk, name, e.get("mib"), e.get("rows"), e.get("quick_check"), flush=True)
    # 같은 크기 그룹만 파일 sha 로 동일성 확인(전량 해시는 시간이 크다)
    from collections import defaultdict
    grp = defaultdict(list)
    for e in files:
        grp[e["bytes"]].append(e)
    for size, es in (grp.items() if os.environ.get("P88_HASH", "1") == "1" else []):
        if len(es) > 1:
            for e in es:
                e["file_sha256"] = sha_file(os.path.join(dirp, e["name"]))
            shas = {e["file_sha256"] for e in es}
            if len(shas) == 1:
                for e in es[1:]:
                    e["identical_to"] = es[0]["name"]
    res["markets"][mk] = {"dir": dirp, "files": files,
                          "total_bytes": sum(e["bytes"] for e in files),
                          "total_mib": round(sum(e["bytes"] for e in files) / 1048576, 1)}
_out = OUT if not _only else OUT.replace(".json", f"_{_only}.json")
json.dump(res, open(_out, "w"), ensure_ascii=False, indent=1)
for mk, m in res["markets"].items():
    print(mk, len(m["files"]), "files", m.get("total_mib"), "MiB")
