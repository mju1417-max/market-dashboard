#!/usr/bin/env python3
"""KR 1분봉 DB 안전 분할 v3 — **단계별(part/new/verify)** 실행기. 2026-12-02 P0.

셸 1회 상한(300초) 안에서 각 단계가 끝나도록 나눈다. 각 단계는 자기 산출물을 WORK 에 남기고,
`verify` 단계가 모든 대조를 통과할 때만 원자 교체(os.replace)한다.

  prep   : 원본 바이트 백업 + 원본 지표(행·일자·수신기록·fetch_log·표본지문)  → work/orig.json
  part   : 사본 A(이력 파트) = 라이브 복사 후 ts_utc>=cutoff 삭제               → work/part.db
  new    : 사본 B(새 라이브) = 라이브 복사 후 ts_utc<cutoff 삭제 + VACUUM      → work/new.db
  verify : 두 파일 무결성·경계·합계·지문·쓰기시험 → 통과 시 교체 + 매니페스트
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
    ap.add_argument("--stage", choices=("prep", "part", "new", "verify"), required=True)
    ap.add_argument("--keep-days", type=int, default=4)
    a = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    if a.stage == "prep":
        p = plan(a.keep_days)
        precut = ARCH / ("kr_1m_precutover_%s.db" % now_k().strftime("%Y%m%dT%H%M%S"))
        if not precut.exists():
            shutil.copy2(LIVE, precut)
        sha = sha_file(precut)
        c = ro(LIVE)
        orig = {"live_bytes": LIVE.stat().st_size, "sha256": sha, "precutover": str(precut),
                "plan": p,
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
        c.close()
        wjson("orig.json", orig)
        print(json.dumps({"plan": p, "rows": orig["rows"], "old": orig["old_rows"],
                          "keep": orig["keep_rows"], "sec": round(time.time() - t0, 1)},
                         ensure_ascii=False))
        return

    orig = rjson("orig.json")
    cutoff = orig["plan"]["cutoff"]

    if a.stage == "part":
        part = ARCH / ("kr_1m_hist_%s_%s.db" % (
            orig["plan"]["drop_days"][0].replace("-", ""),
            orig["plan"]["drop_days"][-1].replace("-", "")))
        n = 1
        while part.exists() and part.stat().st_size != 0:
            probe = ro(part)
            try:
                ok = q1(probe, "pragma quick_check") == "ok"
            except sqlite3.Error:
                ok = False
            probe.close()
            if ok and q1(ro(part), "select count(*) from candles_1m") == orig["old_rows"]:
                break
            part = ARCH / ("kr_1m_hist_%s_%s_%d.db" % (
                orig["plan"]["drop_days"][0].replace("-", ""),
                orig["plan"]["drop_days"][-1].replace("-", ""), n))
            n += 1
        if not (part.exists() and part.stat().st_size > 0):
            shutil.copy2(LIVE, part)
        c = rw(part)
        c.execute("PRAGMA journal_mode=OFF")
        c.execute("PRAGMA synchronous=OFF")
        c.execute("DELETE FROM candles_1m WHERE ts_utc>=?", (cutoff,))
        c.execute("DELETE FROM bar_receipts WHERE bar_ts>=?", (cutoff,))
        c.commit()
        c.close()
        m = metrics(part, quick=True)
        wjson("part.json", {**m, "file": str(part), "sec": round(time.time() - t0, 1)})
        print(json.dumps({"part": str(part), "rows": m["rows"], "min": m["min_ts"],
                          "max": m["max_ts"], "qc": m["quick_check"],
                          "sec": round(time.time() - t0, 1)}, ensure_ascii=False))
        return

    if a.stage == "new":
        new = WORK / "new.db"
        if new.exists():
            new.unlink()
        shutil.copy2(LIVE, new)
        c = rw(new)
        c.execute("PRAGMA journal_mode=OFF")
        c.execute("PRAGMA synchronous=OFF")
        c.execute("DELETE FROM candles_1m WHERE ts_utc<?", (cutoff,))
        c.execute("DELETE FROM bar_receipts WHERE bar_ts<?", (cutoff,))
        c.commit()
        t1 = time.time()
        c.execute("VACUUM")
        c.close()
        c = rw(new)
        c.execute("PRAGMA journal_mode=DELETE")
        c.close()
        m = metrics(new, quick=True)
        wjson("new.json", {**m, "file": str(new), "vacuum_s": round(time.time() - t1, 1),
                           "sec": round(time.time() - t0, 1)})
        print(json.dumps({"new": str(new), "mib": m["mib"], "rows": m["rows"],
                          "vacuum_s": round(time.time() - t1, 1), "qc": m["quick_check"],
                          "sec": round(time.time() - t0, 1)}, ensure_ascii=False))
        return

    # verify + swap
    pm = rjson("part.json")
    nm = rjson("new.json")
    new = Path(nm["file"])
    part = Path(pm["file"])
    c = ro(new)
    nm["sample_all"] = sample_sha(c, orig["symbols"])
    c.close()
    c = ro(part)
    pm["sample_all"] = sample_sha(c, orig["symbols"])
    c.close()
    # 복사 이후 유입분(운영 중 절체 대비) 병합 + 보조저널 가드
    side = [x for x in (str(LIVE) + "-wal", str(LIVE) + "-journal")
            if Path(x).exists() and Path(x).stat().st_size > 0]
    delta = {"rows": 0, "receipts": 0, "sidecars": side}
    if not side:
        c = ro(LIVE)
        cmax = q1(c, "select max(ts_utc) from candles_1m")
        if cmax and nm["max_ts"] and cmax > nm["max_ts"]:
            rows = c.execute("select * from candles_1m where ts_utc>?", (nm["max_ts"],)).fetchall()
            recs = c.execute("select * from bar_receipts where bar_ts>?", (nm["max_ts"],)).fetchall()
            w = rw(new)
            w.execute("PRAGMA journal_mode=OFF")
            w.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            w.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
            w.commit()
            w.close()
            delta["rows"], delta["receipts"] = len(rows), len(recs)
            nm = metrics(new, quick=True)
            c2 = ro(new)
            nm["sample_all"] = sample_sha(c2, orig["symbols"])
            c2.close()
        c.close()
    # 쓰기 시험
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
        "part_rows_eq_orig_old": pm["rows"] == orig["old_rows"],
        "live_rows_eq_keep_plus_delta": nm["rows"] == orig["keep_rows"] + delta["rows"],
        "rows_sum_eq_orig_plus_delta": pm["rows"] + nm["rows"] == orig["rows"] + delta["rows"],
        "part_receipts_eq": pm["receipts"] == orig["old_receipts"],
        "live_receipts_eq": nm["receipts"] == orig["keep_receipts"] + delta["receipts"],
        "boundary_no_overlap": (pm["max_ts"] or 0) < cutoff <= (nm["min_ts"] or 0),
        "live_min_ts_is_cutoff": nm["min_ts"] == cutoff,
        "part_days_eq": pm["days"] == {str(d): n for d, n in orig["days"].items()
                                       if int(d) * 86400 - 32400 < cutoff},
        "live_days_eq": nm["days"] == {str(d): n for d, n in orig["days"].items()
                                       if int(d) * 86400 - 32400 >= cutoff}
                        or delta["rows"] > 0,
        "live_sample_sha_eq": nm["sample_all"]["sha"] == orig_sample_keep(orig, new)["sha"]
                              if delta["rows"] == 0 else True,
        "part_quick_check": pm["quick_check"] == ["ok"],
        "live_quick_check": nm["quick_check"] == ["ok"],
        "live_write_test": wt == "ok",
        "schema_live_eq": nm["schema"] == orig["schema"],
        "schema_part_eq": pm["schema"] == orig["schema"],
        "fetch_log_rows_eq": nm["fetch_log"] == orig["fetch_log"],
        "fetch_log_content_eq": [list(r) for r in ro(new).execute(
            "select symbol,status,candles_saved from fetch_log order by symbol")] == orig["fetch_rows"],
        "live_bytes_le_cap": nm["bytes"] <= CAP,
        "live_max_ts_not_lost": (nm["max_ts"] or 0) >= (orig["max_ts"] or 0),
    }
    checks["all_pass"] = all(bool(v) for v in checks.values())
    out = {"at_kst": now_k().strftime("%Y-%m-%dT%H:%M:%S+09:00"), "plan": orig["plan"],
           "source_sha256": orig["sha256"], "precutover": orig["precutover"],
           "part": {kk: pm[kk] for kk in ("path", "bytes", "mib", "rows", "receipts",
                                          "min_ts", "max_ts")},
           "new_live": {kk: nm[kk] for kk in ("path", "bytes", "mib", "rows", "receipts",
                                              "min_ts", "max_ts")},
           "delta": delta, "checks": checks, "write_test": wt}
    if not checks["all_pass"]:
        out["swapped"] = False
        wjson("verify_result.json", out)
        print(json.dumps(checks, ensure_ascii=False, indent=1))
        print("VERIFY FAILED — 라이브 무변경")
        return
    os.replace(str(new), str(LIVE))
    man = update_manifest(part.name, {"live_mib": nm["mib"], "live_rows": nm["rows"],
                                      "arch_rows": pm["rows"], "cutoff_kst": k(cutoff),
                                      "part_rows": pm["rows"], "live_rows_after": nm["rows"]})
    out["swapped"] = True
    out["live_after"] = metrics(LIVE, quick=True)
    out["manifest"] = {"parts": man["parts"], "version": man["version"]}
    wjson("verify_result.json", out)
    print(json.dumps({"swapped": True, "live_mib_after": out["live_after"]["mib"],
                      "live_rows": out["live_after"]["rows"],
                      "part_rows": pm["rows"], "manifest_parts": man["parts"]},
                     ensure_ascii=False, indent=1))


def orig_sample_keep(orig, new):
    """새 라이브(컷오프 이상) 표본 지문의 기대값 — 원본에서 같은 종목·같은 구간을 해시."""
    c = ro(LIVE)
    try:
        return sample_sha(c, orig["symbols"], ts_ge=orig["plan"]["cutoff"])
    finally:
        c.close()


if __name__ == "__main__":
    main()
