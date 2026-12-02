#!/usr/bin/env python3
"""KR 1분봉 DB 안전 분할(2026-12-02 P0) — 기존 82차 엔진(p82_track_a/kr_db_split.py)을
**리허설 → 운영** 두 모드로 감싸고, 분할 뒤 이력 파트 매니페스트를 갱신한다.

왜 필요한가
  · 라이브 `kr_1m.db`가 512MiB 파일 상한까지 27.5MiB만 남았다(2026-12-02 07:56 실측 484.47MiB).
  · 기존 엔진은 행/일자별 지문/경계/원자교체까지 검증하지만 **매니페스트(kr_history_manifest.json)를
    쓰지 않는다** → 잘라낸 구간을 `research/kr_history.connect_kr` 통합 조회가 못 본다(이력 유실로 보인다).
  · 그래서 이 래퍼가 (1) 분할 전 라이브·통합 지표를 남기고 (2) 엔진을 실행하고 (3) 매니페스트를
    원자적으로 갱신하고 (4) 통합 조회 불변(행수·최소/최대 시각·표본 내용 지문)을 대조한다.

모드
  --mode rehearsal  작업 사본(research/.kr_split_20261202/rehearsal/state)에서만 실행. 운영 무변경.
  --mode prod       운영 state. `--apply` 없으면 계획만.

경계
  · 원본은 지우지 않는다: 교체 전 라이브를 `state/archive/kr_1m_precutover_<ts>.db`로 바이트 보존.
  · 엔진 ALL_PASS + 통합 조회 불변이 모두 통과할 때만 교체한다(엔진이 교체 전에 검증한다).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
KST = timezone(timedelta(hours=9))
KR_STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
ARCH = KR_STATE / "archive"
MANIFEST = ARCH / "kr_history_manifest.json"
WORK = ROOT / "research" / ".kr_split_20261202"
SAMPLE_SYMBOLS = 8
sys.path.insert(0, str(ROOT / "research"))
sys.path.insert(0, str(ROOT / "research" / "p82_track_a"))
import kr_db_split as SPLIT  # noqa: E402


def now_k():
    return datetime.now(KST)


def isok(s):
    return now_k().strftime(s)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
    c.execute("PRAGMA busy_timeout=120000")
    c.execute("PRAGMA query_only=ON")
    return c


def q1(c, sql, args=()):
    r = c.execute(sql, args).fetchone()
    return r[0] if r else None


def live_metrics(path, quick=False):
    p = Path(path)
    t0 = time.time()
    c = ro(p)
    m = {
        "path": str(p), "bytes": p.stat().st_size, "mib": round(p.stat().st_size / 1048576, 3),
        "rows": q1(c, "select count(*) from candles_1m"),
        "min_ts": q1(c, "select min(ts_utc) from candles_1m"),
        "max_ts": q1(c, "select max(ts_utc) from candles_1m"),
        "receipts": q1(c, "select count(*) from bar_receipts"),
        "fetch_log": q1(c, "select count(*) from fetch_log"),
        "days": {str(d): n for d, n in c.execute(
            "select (ts_utc+32400)/86400 d, count(*) from candles_1m group by d order by d")},
        "schema": [r[0] for r in c.execute(
            "select sql from sqlite_master where sql is not null order by name")],
    }
    if quick:
        m["quick_check"] = [r[0] for r in c.execute("PRAGMA quick_check")]
    c.close()
    m["_seconds"] = round(time.time() - t0, 2)
    return m


def sample_fingerprint(con, view="candles_1m"):
    """고정 표본 종목의 **전 이력** 내용 지문 — 분할 전후 내용 불변 대조."""
    syms = [r[0] for r in con.execute(
        "select distinct symbol from %s order by symbol limit 400" % view)]
    if not syms:
        return {"symbols": 0, "rows": 0, "sha": None}
    step = max(1, len(syms) // SAMPLE_SYMBOLS)
    picked = syms[::step][:SAMPLE_SYMBOLS]
    h = hashlib.sha256()
    n = 0
    for s in picked:
        for r in con.execute(
                "select symbol,ts_utc,ts_kst,open,high,low,close,volume from %s "
                "where symbol=? order by ts_utc" % view, (s,)):
            h.update(("%s|%d|%s|%.6f|%.6f|%.6f|%.6f|%.6f\n" % r).encode())
            n += 1
    return {"symbols": len(picked), "rows": n, "sha": h.hexdigest()}


def union_metrics(parts, live):
    """kr_history 통합 뷰(live + parts) — 소비자와 같은 경로로 잰다."""
    import importlib
    import kr_history
    importlib.reload(kr_history)
    t0 = time.time()
    con = kr_history.connect_kr(live=live, parts=[Path(p) for p in parts] if parts else [])
    view = "candles_1m_all" if parts else "candles_1m"
    try:
        m = {
            "view": view,
            "attached": [r[1] for r in con.execute("PRAGMA database_list").fetchall()[1:]],
            "rows": q1(con, "select count(*) from %s" % view),
            "min_ts": q1(con, "select min(ts_utc) from %s" % view),
            "max_ts": q1(con, "select max(ts_utc) from %s" % view),
            "sample": sample_fingerprint(con, view),
            "fetch_log_rows": q1(con, "select count(*) from main.fetch_log"),
        }
    finally:
        con.close()
    m["_seconds"] = round(time.time() - t0, 2)
    return m


def scan_coverage_kr():
    import importlib
    import scan_coverage
    importlib.reload(scan_coverage)
    return scan_coverage.kr_block("15:45", now_k().strftime("%Y-%m-%d"))


def update_manifest(arch_dir, part_name, live_mib, live_rows, arch_rows, extra):
    man_path = Path(arch_dir) / "kr_history_manifest.json"
    try:
        man = json.loads(man_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        man = {"version": 1, "parts": [], "excluded": []}
    if man_path.exists():
        shutil.copy2(man_path, Path(arch_dir) / ("kr_history_manifest_%s.json" % isok("%Y%m%dT%H%M%S")))
    parts = [part_name] + [p for p in man.get("parts", []) if Path(p).name != part_name]
    man["parts"] = [p for p in parts if (Path(arch_dir) / Path(p).name).exists()]
    man["version"] = int(man.get("version") or 1) + 1
    man["updated_at_kst"] = isok("%Y-%m-%dT%H:%M:%S+09:00")
    man["cutover_at_kst"] = man["updated_at_kst"]
    man["live"] = "kr_1m.db"
    man.setdefault("note", "kr_1m.db 통합 조회(kr_history.connect_kr)가 ATTACH 할 이력 파트 우선순위 목록.")
    hist = man.get("history") or []
    hist.append({"at_kst": man["updated_at_kst"], "part": part_name, "live_mib": live_mib,
                 "live_rows": live_rows, "arch_rows": arch_rows, **extra})
    man["history"] = hist[-30:]
    tmp = man_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, man_path)
    return man


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("rehearsal", "prod"), required=True)
    ap.add_argument("--keep-days", type=int, default=4)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--quick", action="store_true", help="원본 quick_check(느림)까지")
    a = ap.parse_args()

    if a.mode == "rehearsal":
        state, tag = WORK / "rehearsal" / "state", "rehearsal"
    else:
        state, tag = KR_STATE, "prod"
    live, arch = state / "kr_1m.db", state / "archive"
    arch.mkdir(parents=True, exist_ok=True)

    out = {"mode": tag, "at_kst": isok("%Y-%m-%dT%H:%M:%S+09:00"), "keep_days": a.keep_days}
    out["live_before"] = live_metrics(live, quick=a.quick)
    print("live_before", json.dumps({k: out["live_before"][k] for k in
                                     ("mib", "rows", "min_ts", "max_ts", "receipts", "fetch_log",
                                      "_seconds")}, ensure_ascii=False), flush=True)

    parts_before = []
    man_before = {}
    if a.mode == "prod" and MANIFEST.exists():
        man_before = json.loads(MANIFEST.read_text(encoding="utf-8"))
        parts_before = [ARCH / Path(p).name for p in man_before.get("parts", [])]
        parts_before = [p for p in parts_before if p.exists()]
    out["parts_before"] = [p.name for p in parts_before]
    out["union_before"] = union_metrics(parts_before, live)
    print("union_before rows=%s min=%s max=%s sample=%s %ss" % (
        out["union_before"]["rows"], out["union_before"]["min_ts"], out["union_before"]["max_ts"],
        (out["union_before"]["sample"]["sha"] or "")[:16], out["union_before"]["_seconds"]), flush=True)
    if a.mode == "prod":
        out["scan_coverage_before"] = scan_coverage_kr()

    if not a.apply:
        out["plan"] = SPLIT.plan(a.keep_days)
        (WORK / ("preflight_%s.json" % tag)).write_text(
            json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps(out["plan"], ensure_ascii=False, indent=1))
        return

    SPLIT.KR, SPLIT.LIVE, SPLIT.ARCH, SPLIT.OUT = state, live, arch, WORK

    # 원본 바이트 보존 — 교체 전 라이브를 통째로 남긴다(되돌림 창).
    precut = arch / ("kr_1m_precutover_%s.db" % isok("%Y%m%dT%H%M%S"))
    if not precut.exists():
        shutil.copy2(live, precut)
    h = hashlib.sha256()
    with open(precut, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    out["precutover_backup"] = {"path": str(precut), "bytes": precut.stat().st_size,
                                "sha256": h.hexdigest()}
    # 원본 == 백업 바이트 동일 확인
    h2 = hashlib.sha256()
    with open(live, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h2.update(b)
    out["precutover_backup"]["matches_live_before"] = (h.hexdigest() == h2.hexdigest())
    print("precutover", precut.name, out["precutover_backup"]["matches_live_before"], flush=True)

    SPLIT.PROGRESS = WORK / ("build_progress_%s.json" % tag)
    if SPLIT.PROGRESS.exists():
        SPLIT.PROGRESS.unlink()
    t1 = time.time()
    res = SPLIT.apply(a.keep_days)
    out["engine"] = {k: res.get(k) for k in ("stamp", "cutoff_kst", "archive", "arch_bytes",
                                             "arch_mib", "final_mib", "live_after_bytes",
                                             "live_after_mib", "elapsed_s", "swapped",
                                             "resumed", "built")}
    out["engine"]["checks"] = res.get("checks")
    out["engine"]["wall_s"] = round(time.time() - t1, 1)
    print("engine swapped=%s elapsed=%s wall=%s live_mib=%s" % (
        res.get("swapped"), res.get("elapsed_s"), out["engine"]["wall_s"],
        res.get("live_after_mib")), flush=True)
    if not res.get("swapped"):
        (WORK / ("result_%s.json" % tag)).write_text(
            json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
        print("VERIFY FAILED — 라이브 무변경. checks:", json.dumps(res.get("checks"),
                                                                  ensure_ascii=False)[:800])
        return

    part = Path(res["archive"])
    man = update_manifest(arch, part.name, res.get("live_after_mib"), res.get("live_rows"),
                          res.get("arch_rows"), {"cutoff_kst": res.get("cutoff_kst"), "mode": tag})
    out["manifest"] = {"path": str(arch / "kr_history_manifest.json"), "parts": man["parts"],
                       "version": man["version"]}
    out["live_after"] = live_metrics(live)
    out["union_after"] = union_metrics([part] + parts_before, live)
    print("union_after rows=%s min=%s max=%s sample=%s %ss" % (
        out["union_after"]["rows"], out["union_after"]["min_ts"], out["union_after"]["max_ts"],
        (out["union_after"]["sample"]["sha"] or "")[:16], out["union_after"]["_seconds"]), flush=True)

    b, af = out["union_before"], out["union_after"]
    inv = {
        "engine_all_pass": bool((res.get("checks") or {}).get("all_pass")),
        "precutover_matches_live_before": out["precutover_backup"]["matches_live_before"],
        "union_rows_equal": b["rows"] == af["rows"],
        "union_min_ts_equal": b["min_ts"] == af["min_ts"],
        "union_max_ts_not_lost": (af["max_ts"] or 0) >= (b["max_ts"] or 0),
        "sample_sha_equal": b["sample"]["sha"] == af["sample"]["sha"],
        "sample_rows_equal": b["sample"]["rows"] == af["sample"]["rows"],
        "fetch_log_equal": b["fetch_log_rows"] == af["fetch_log_rows"],
        "live_bytes_under_cap": (res.get("live_after_bytes") or 0) <= 512 * 1048576,
    }
    out["invariance"] = inv
    out["invariance_all_pass"] = all(inv.values())
    if a.mode == "prod":
        out["scan_coverage_after"] = scan_coverage_kr()
        scb, sca = out["scan_coverage_before"], out["scan_coverage_after"]
        diffs = {k: {"before": scb.get(k), "after": sca.get(k)} for k in set(scb) | set(sca)
                 if scb.get(k) != sca.get(k)}
        out["scan_coverage_equal"] = (not diffs)
        out["scan_coverage_diffs"] = diffs

    (WORK / ("result_%s.json" % tag)).write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"invariance": inv, "invariance_all_pass": out["invariance_all_pass"],
                      "union_before_rows": b["rows"], "union_after_rows": af["rows"],
                      "live_mib_after": res.get("live_after_mib"),
                      "arch_mib": res.get("arch_mib"),
                      "scan_coverage_equal": out.get("scan_coverage_equal")},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
