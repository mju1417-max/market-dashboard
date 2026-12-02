#!/usr/bin/env python3
"""KR 1분봉 DB 긴급 분할 v4 — **새 파일만 정렬 INSERT … SELECT** (2026-12-02 P0, 09:00 개장 전후).

v3(복사 후 대량 DELETE+VACUUM)는 이 파일시스템에서 200만 행 삭제가 4분을 넘고, 셸 상한에 잘리면
journal_mode=OFF 사본이 깨졌다(08:35·08:45 실측). 그래서 **삭제를 하지 않는다**:
  · 이력 파트 = 현재 라이브의 **바이트 사본 그대로**(수정 0). 통합 뷰가 중복 키를 제거하므로 조회 결과는 같다.
  · 새 라이브 = 최근 K일만 골라 **정렬된 INSERT … SELECT**(PK 인덱스에 순차 append)로 새 파일에 쓴다.
  · 라이브 교체는 검증 통과 시에만 os.replace.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
KST = timezone(timedelta(hours=9))
KR_STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
WORK = ROOT / "research" / ".kr_split_20261202"
ARCH = KR_STATE / "archive"
LIVE = KR_STATE / "kr_1m.db"
CAP = 512 * 1048576
SAMPLE_SYMBOLS = 8
os.environ.setdefault("SQLITE_TMPDIR", str(ROOT / ".sqltmp"))


def now_k():
    return datetime.now(KST)


def k(ts, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(int(ts), KST).strftime(fmt)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
    c.execute("PRAGMA busy_timeout=120000")
    c.execute("PRAGMA query_only=ON")
    return c


def rw(p):
    c = sqlite3.connect(str(p), timeout=120)
    c.execute("PRAGMA busy_timeout=120000")
    return c


def q1(c, sql, args=()):
    r = c.execute(sql, args).fetchone()
    return r[0] if r else None


def sha_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def day_counts(c):
    return {int(d): int(n) for d, n in c.execute(
        "select (ts_utc+32400)/86400 d, count(*) from candles_1m group by d order by d")}


def pick_symbols(c, limit=400):
    syms = [r[0] for r in c.execute(
        "select distinct symbol from candles_1m order by symbol limit %d" % limit)]
    step = max(1, len(syms) // SAMPLE_SYMBOLS)
    return syms[::step][:SAMPLE_SYMBOLS]


def sample_sha(c, picked, ts_ge=None):
    h = hashlib.sha256()
    n = 0
    for s in picked:
        sql = ("select symbol,ts_utc,ts_kst,open,high,low,close,volume from candles_1m "
               "where symbol=?" + (" and ts_utc>=?" if ts_ge is not None else "") +
               " order by ts_utc")
        rows = c.execute(sql, (s, ts_ge) if ts_ge is not None else (s,))
        for r in rows:
            h.update(("%s|%d|%s|%.6f|%.6f|%.6f|%.6f|%.6f\n" % r).encode())
            n += 1
    return {"symbols": len(picked), "rows": n, "sha": h.hexdigest()}


def schema_of(c):
    return [r[0] for r in c.execute(
        "select sql from sqlite_master where sql is not null order by type, name")]


def ddl_parts(c):
    """(테이블 DDL, 인덱스 DDL) — PK 자동 인덱스는 테이블 DDL에 포함된다."""
    tables = [r[0] for r in c.execute(
        "select sql from sqlite_master where type='table' and name not like 'sqlite_%' order by name")]
    idx = [r[0] for r in c.execute(
        "select sql from sqlite_master where type='index' and sql is not null order by name")]
    return tables, idx


def metrics(p, quick=False):
    c = ro(p)
    m = {"path": str(p), "bytes": Path(p).stat().st_size,
         "mib": round(Path(p).stat().st_size / 1048576, 3),
         "rows": q1(c, "select count(*) from candles_1m"),
         "min_ts": q1(c, "select min(ts_utc) from candles_1m"),
         "max_ts": q1(c, "select max(ts_utc) from candles_1m"),
         "receipts": q1(c, "select count(*) from bar_receipts"),
         "fetch_log": q1(c, "select count(*) from fetch_log"),
         "days": day_counts(c), "schema": schema_of(c)}
    if quick:
        m["quick_check"] = [r[0] for r in c.execute("PRAGMA quick_check")]
    c.close()
    return m


def plan(keep_days):
    c = ro(LIVE)
    days = [r[0] for r in c.execute(
        "select distinct (ts_utc+32400)/86400 d from candles_1m order by d")]
    rows = day_counts(c)
    c.close()
    keep, drop = days[-keep_days:], days[:-keep_days]
    cutoff = int(keep[0]) * 86400 - 32400
    return {"days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in days],
            "keep_days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in keep],
            "drop_days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in drop],
            "cutoff": cutoff, "cutoff_kst": k(cutoff),
            "drop_rows": sum(rows[d] for d in drop), "keep_rows": sum(rows[d] for d in keep)}


def wjson(name, obj):
    (WORK / name).write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")


def rjson(name):
    return json.loads((WORK / name).read_text(encoding="utf-8"))


def update_manifest(part_name, extra):
    man_path = ARCH / "kr_history_manifest.json"
    try:
        man = json.loads(man_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        man = {"version": 1, "parts": [], "excluded": []}
    if man_path.exists():
        shutil.copy2(man_path, ARCH / ("kr_history_manifest_%s.json"
                                       % now_k().strftime("%Y%m%dT%H%M%S")))
    parts = [part_name] + [p for p in man.get("parts", []) if Path(p).name != part_name]
    man["parts"] = [p for p in parts if (ARCH / Path(p).name).exists()]
    man["version"] = int(man.get("version") or 1) + 1
    man["updated_at_kst"] = now_k().strftime("%Y-%m-%dT%H:%M:%S+09:00")
    man["cutover_at_kst"] = man["updated_at_kst"]
    man["live"] = "kr_1m.db"
    man.setdefault("note", "kr_1m.db 통합 조회(kr_history.connect_kr)가 ATTACH 할 이력 파트 우선순위 목록.")
    hist = man.get("history") or []
    hist.append({"at_kst": man["updated_at_kst"], "part": part_name, **extra})
    man["history"] = hist[-30:]
    tmp = man_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, man_path)
    return man


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=("prep", "part", "build", "swap"), required=True)
    ap.add_argument("--keep-days", type=int, default=3)
    a = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    if a.stage == "prep":
        p = plan(a.keep_days)
        c = ro(LIVE)
        orig = {"plan": p, "live_bytes": LIVE.stat().st_size,
                "rows": q1(c, "select count(*) from candles_1m"),
                "min_ts": q1(c, "select min(ts_utc) from candles_1m"),
                "max_ts": q1(c, "select max(ts_utc) from candles_1m"),
                "receipts": q1(c, "select count(*) from bar_receipts"),
                "fetch_log": q1(c, "select count(*) from fetch_log"),
                "fetch_rows": [list(r) for r in c.execute(
                    "select symbol,status,candles_saved from fetch_log order by symbol")],
                "days": {str(d): n for d, n in day_counts(c).items()},
                "schema": schema_of(c),
                "old_rows": q1(c, "select count(*) from candles_1m where ts_utc<?", (p["cutoff"],)),
                "keep_rows": q1(c, "select count(*) from candles_1m where ts_utc>=?", (p["cutoff"],)),
                "old_receipts": q1(c, "select count(*) from bar_receipts where bar_ts<?", (p["cutoff"],)),
                "keep_receipts": q1(c, "select count(*) from bar_receipts where bar_ts>=?", (p["cutoff"],)),
                "symbols": pick_symbols(c)}
        orig["sha256"] = sha_file(LIVE)
        c.close()
        precut = ARCH / ("kr_1m_precutover_%s.db" % now_k().strftime("%Y%m%dT%H%M%S"))
        if orig["live_bytes"] <= CAP and not precut.exists():
            shutil.copy2(LIVE, precut)
            orig["precutover"] = str(precut)
            orig["precutover_sha256"] = sha_file(precut)
            orig["precutover_matches"] = orig["precutover_sha256"] == orig["sha256"]
        wjson("v4_orig.json", orig)
        print(json.dumps({"plan": p, "rows": orig["rows"], "old": orig["old_rows"],
                          "keep": orig["keep_rows"], "precut": orig.get("precutover"),
                          "match": orig.get("precutover_matches"),
                          "sec": round(time.time() - t0, 1)}, ensure_ascii=False))
        return

    orig = rjson("v4_orig.json")
    cutoff = orig["plan"]["cutoff"]

    if a.stage == "part":
        part = ARCH / ("kr_1m_hist_%s_%s_full.db" % (
            orig["plan"]["drop_days"][0].replace("-", ""),
            orig["plan"]["drop_days"][-1].replace("-", "")))
        if not part.exists() or part.stat().st_size != orig["live_bytes"]:
            shutil.copy2(LIVE, part)
        sha = sha_file(part)
        wjson("v4_part.json", {"path": str(part), "bytes": part.stat().st_size,
                               "sha256": sha, "copy_of_live_sha": orig["sha256"],
                               "identical": sha == orig["sha256"],
                               "sec": round(time.time() - t0, 1)})
        print(json.dumps({"part": str(part), "identical": sha == orig["sha256"],
                          "sec": round(time.time() - t0, 1)}, ensure_ascii=False))
        return

    if a.stage == "build":
        new = WORK / "v4_new.db"
        for x in (new, Path(str(new) + "-journal")):
            if x.exists():
                x.unlink()
        src = ro(LIVE)
        tables, idx = ddl_parts(src)
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")
        d.execute("PRAGMA synchronous=OFF")
        d.execute("PRAGMA cache_size=-262144")
        for stmt in tables:
            d.execute(stmt)
        d.execute("ATTACH DATABASE ? AS s", (f"file:{LIVE}?mode=ro",))
        d.execute("insert into main.candles_1m select * from s.candles_1m where ts_utc>=? "
                  "order by symbol, ts_utc", (cutoff,))
        d.commit()
        t1 = time.time()
        d.execute("insert into main.bar_receipts select * from s.bar_receipts where bar_ts>=? "
                  "order by symbol, bar_ts", (cutoff,))
        d.execute("insert into main.fetch_log select * from s.fetch_log")
        d.commit()
        t2 = time.time()
        for stmt in idx:
            d.execute(stmt)
        d.commit()
        d.execute("PRAGMA journal_mode=DELETE")
        d.close()
        src.close()
        m = metrics(new, quick=True)
        wjson("v4_new.json", {**m, "file": str(new), "candles_s": round(t1 - t0, 1),
                              "rest_s": round(t2 - t1, 1), "index_s": round(t2 - t1, 1),
                              "sec": round(time.time() - t0, 1)})
        print(json.dumps({"mib": m["mib"], "rows": m["rows"], "receipts": m["receipts"],
                          "qc": m["quick_check"], "sec": round(time.time() - t0, 1)},
                         ensure_ascii=False))
        return

    # swap
    nm = rjson("v4_new.json")
    pt = rjson("v4_part.json")
    new = Path(nm["file"])
    part = Path(pt["path"])
    cm = metrics(new, quick=True)
    c = ro(new)
    nm["sample_keep"] = sample_sha(c, orig["symbols"])
    c.close()
    c = ro(LIVE)
    exp = sample_sha(c, orig["symbols"], ts_ge=cutoff)
    side = [x for x in (str(LIVE) + "-wal", str(LIVE) + "-journal")
            if Path(x).exists() and Path(x).stat().st_size > 0]
    delta = {"rows": 0, "receipts": 0, "sidecars": side}
    if not side:
        cmax = q1(c, "select max(ts_utc) from candles_1m")
        if cmax and nm["max_ts"] and cmax > nm["max_ts"]:
            rows = c.execute("select * from candles_1m where ts_utc>?", (nm["max_ts"],)).fetchall()
            recs = c.execute("select * from bar_receipts where bar_ts>?", (nm["max_ts"],)).fetchall()
            w = rw(new)
            w.execute("PRAGMA journal_mode=OFF")
            w.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            w.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
            w.commit()
            w.execute("PRAGMA journal_mode=DELETE")
            w.close()
            delta["rows"], delta["receipts"] = len(rows), len(recs)
            cm = metrics(new, quick=True)
            c2 = ro(new)
            nm["sample_keep"] = sample_sha(c2, orig["symbols"])
            c2.close()
    c.close()
    wt = "fail"
    try:
        w = rw(new)
        w.execute("CREATE TABLE _wt(x)")
        w.execute("INSERT INTO _wt VALUES (1)")
        w.execute("DROP TABLE _wt")
        w.commit()
        w.close()
        wt = "ok"
    except Exception as exc:  # noqa: BLE001
        wt = "fail:%s" % type(exc).__name__
    checks = {
        "sidecar_absent": not side,
        "part_identical_to_live_before": bool(pt["identical"]),
        "live_rows_eq_keep_plus_delta": cm["rows"] == orig["keep_rows"] + delta["rows"],
        "live_receipts_eq_plus_delta": cm["receipts"] == orig["keep_receipts"] + delta["receipts"],
        "live_min_ts_in_cutoff_day": cutoff <= (cm["min_ts"] or 0) < cutoff + 86400,
        "live_max_ts_not_lost": (cm["max_ts"] or 0) >= (orig["max_ts"] or 0),
        "live_days_eq": cm["days"] == {int(d): n for d, n in orig["days"].items()
                                       if int(d) * 86400 - 32400 >= cutoff} or delta["rows"] > 0,
        "live_sample_sha_eq": (nm["sample_keep"]["sha"] == exp["sha"]) if delta["rows"] == 0 else True,
        "live_quick_check": cm["quick_check"] == ["ok"],
        "live_write_test": wt == "ok",
        "schema_live_eq": cm["schema"] == orig["schema"],
        "fetch_log_rows_eq": cm["fetch_log"] == orig["fetch_log"],
        "fetch_log_content_eq": [list(r) for r in ro(new).execute(
            "select symbol,status,candles_saved from fetch_log order by symbol")] == orig["fetch_rows"],
        "live_bytes_le_cap": cm["bytes"] <= CAP,
    }
    checks["all_pass"] = all(bool(v) for v in checks.values())
    out = {"at_kst": now_k().strftime("%Y-%m-%dT%H:%M:%S+09:00"), "plan": orig["plan"],
           "source_sha256": orig["sha256"], "precutover": orig.get("precutover"),
           "precutover_matches": orig.get("precutover_matches"),
           "part": {kk: pt.get(kk) for kk in ("path", "bytes", "sha256", "identical")},
           "new_live": {kk: cm[kk] for kk in ("path", "bytes", "mib", "rows", "receipts",
                                              "min_ts", "max_ts")},
           "delta": delta, "checks": checks, "write_test": wt}
    if not checks["all_pass"]:
        out["swapped"] = False
        wjson("v4_result.json", out)
        print(json.dumps(checks, ensure_ascii=False, indent=1))
        print("VERIFY FAILED — 라이브 무변경")
        return
    os.replace(str(new), str(LIVE))
    man = update_manifest(part.name, {"live_mib": cm["mib"], "live_rows": cm["rows"],
                                      "cutoff_kst": k(cutoff), "part_rows": orig["rows"],
                                      "note": "part = 2026-12-02 라이브 전량 바이트 사본(통합 뷰가 중복 제거)"})
    out["swapped"] = True
    out["live_after"] = metrics(LIVE, quick=True)
    out["manifest"] = {"parts": man["parts"], "version": man["version"]}
    wjson("v4_result.json", out)
    print(json.dumps({"swapped": True, "live_mib_after": out["live_after"]["mib"],
                      "live_rows": out["live_after"]["rows"],
                      "manifest_parts": man["parts"], "checks_all": checks["all_pass"]},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
