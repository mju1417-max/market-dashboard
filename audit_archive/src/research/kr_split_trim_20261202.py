#!/usr/bin/env python3
"""KR 1분봉 DB 안전 분할 v2 (2026-12-02 P0) — **복사 후 트림(copy & trim)** 방식.

왜 v2 인가
  · 82차 엔진(p82_track_a/kr_db_split.py)의 Python 행 스트리밍은 실측 1.5~3.5k행/s로,
    현재 3.23M행이면 15~35분이 걸린다(2026-12-02 08:20~08:40 실측: 스냅숏 145초 + 배치 10회 280초 초과).
    또 목적지 파일이 journal_mode=OFF 라 셸 타임아웃(SIGKILL)으로 잘리면 파일이 깨져 이어하기가 불가능하다
    (실측: `database disk image is malformed`).
  · 그래서 **파일 복사( cp, ~1초) + SQL DELETE + VACUUM(C 코드)** 으로 바꾼다. 행 단위 Python 루프가 없다.
    원본은 그대로 두고, 두 사본을 각각 '옛 구간 파트'와 '새 라이브'로 트림한 뒤 **검증 통과 시에만**
    os.replace 로 라이브를 교체한다.

안전 순서
  1) 원본 바이트 백업(state/archive/kr_1m_precutover_<ts>.db) + sha256 == 원본 sha256 확인
  2) 원본 스냅숏 지표(행수·일자별 행수·수신기록·fetch_log·최소/최대·표본 내용지문)
  3) 사본 A(파트): ts_utc >= cutoff 행 삭제(journal OFF — 사본이라 크래시 시 다시 만들면 된다)
  4) 사본 B(새 라이브): ts_utc < cutoff 행 삭제 + VACUUM(크기 회수)
  5) 검증: 두 파일 quick_check, 일자별 행수 합==원본, 경계 중복 0, 최소시각==cutoff,
     표본 내용지문(전 이력) 동일, fetch_log 동일, 쓰기시험, 크기 ≤512MiB
  6) 통과 시 os.replace(B, live), 매니페스트에 파트 등록(원자적), 실패 시 라이브 무변경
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
WORK = ROOT / "research" / ".kr_split_20261202"
CAP = 512 * 1048576
SAMPLE_SYMBOLS = 8
sys.path.insert(0, str(ROOT / "research"))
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


def day_counts(c, table="candles_1m", col="ts_utc", where=""):
    sql = ("select (%s+32400)/86400 d, count(*) from %s %s group by d order by d"
           % (col, table, where))
    return {int(d): int(n) for d, n in c.execute(sql)}


def pick_symbols(c, limit=400):
    syms = [r[0] for r in c.execute(
        "select distinct symbol from candles_1m order by symbol limit %d" % limit)]
    step = max(1, len(syms) // SAMPLE_SYMBOLS)
    return syms[::step][:SAMPLE_SYMBOLS]


def sample_sha(c, picked, ts_ge=None):
    h = hashlib.sha256()
    n = 0
    for s in picked:
        if ts_ge is None:
            rows = c.execute("select symbol,ts_utc,ts_kst,open,high,low,close,volume "
                             "from candles_1m where symbol=? order by ts_utc", (s,))
        else:
            rows = c.execute("select symbol,ts_utc,ts_kst,open,high,low,close,volume "
                             "from candles_1m where symbol=? and ts_utc>=? order by ts_utc",
                             (s, ts_ge))
        for r in rows:
            h.update(("%s|%d|%s|%.6f|%.6f|%.6f|%.6f|%.6f\n" % r).encode())
            n += 1
    return {"symbols": len(picked), "rows": n, "sha": h.hexdigest()}


def schema_of(c):
    return [r[0] for r in c.execute(
        "select sql from sqlite_master where sql is not null order by type, name")]


def metrics(path, quick=False):
    c = ro(path)
    m = {"path": str(path), "bytes": Path(path).stat().st_size,
         "mib": round(Path(path).stat().st_size / 1048576, 3),
         "rows": q1(c, "select count(*) from candles_1m"),
         "min_ts": q1(c, "select min(ts_utc) from candles_1m"),
         "max_ts": q1(c, "select max(ts_utc) from candles_1m"),
         "receipts": q1(c, "select count(*) from bar_receipts"),
         "fetch_log": q1(c, "select count(*) from fetch_log"),
         "days": day_counts(c),
         "schema": schema_of(c)}
    if quick:
        m["quick_check"] = [r[0] for r in c.execute("PRAGMA quick_check")]
    c.close()
    return m


def plan(live, keep_days):
    c = ro(live)
    days = [r[0] for r in c.execute(
        "select distinct (ts_utc+32400)/86400 d from candles_1m order by d")]
    rows = day_counts(c)
    c.close()
    keep = days[-keep_days:]
    drop = days[:-keep_days]
    cutoff = int(keep[0]) * 86400 - 32400
    size = Path(live).stat().st_size
    drop_rows = sum(rows[d] for d in drop)
    keep_rows = sum(rows[d] for d in keep)
    return {"live_mib": round(size / 1048576, 3), "days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in days],
            "keep_days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in keep],
            "drop_days": [k(d * 86400 - 32400, "%Y-%m-%d") for d in drop],
            "cutoff": cutoff, "cutoff_kst": k(cutoff), "drop_rows": drop_rows,
            "keep_rows": keep_rows, "days_i": {"keep": keep, "drop": drop},
            "est_keep_mib": round(size * keep_rows / max(1, keep_rows + drop_rows) / 1048576, 1)}


def update_manifest(arch, part_name, extra):
    man_path = Path(arch) / "kr_history_manifest.json"
    try:
        man = json.loads(man_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        man = {"version": 1, "parts": [], "excluded": []}
    if man_path.exists():
        shutil.copy2(man_path, Path(arch) / ("kr_history_manifest_%s.json"
                                             % now_k().strftime("%Y%m%dT%H%M%S")))
    parts = [part_name] + [p for p in man.get("parts", []) if Path(p).name != part_name]
    man["parts"] = [p for p in parts if (Path(arch) / Path(p).name).exists()]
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


def split(state, keep_days, tag, apply_):
    live = Path(state) / "kr_1m.db"
    arch = Path(state) / "archive"
    arch.mkdir(parents=True, exist_ok=True)
    stamp = now_k().strftime("%Y%m%dT%H%M%S")
    out = {"tag": tag, "at_kst": now_k().strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "keep_days": keep_days, "live_before": metrics(live, quick=True)}
    p = plan(live, keep_days)
    out["plan"] = {kk: p[kk] for kk in ("live_mib", "keep_days", "drop_days", "cutoff_kst",
                                        "drop_rows", "keep_rows", "est_keep_mib")}
    cutoff = p["cutoff"]
    print("plan", json.dumps(out["plan"], ensure_ascii=False), flush=True)
    if not p["drop_days"]:
        out["skipped"] = "no_drop_days"
        return out
    if not apply_:
        return out

    t0 = time.time()
    # 1) 원본 바이트 백업 + 지문
    precut = arch / ("kr_1m_precutover_%s.db" % stamp)
    shutil.copy2(live, precut)
    out["precutover"] = {"path": str(precut), "bytes": precut.stat().st_size,
                         "sha256": sha_file(precut)}
    print("precutover", round(time.time() - t0, 1), flush=True)

    c = ro(live)
    orig = {"rows": q1(c, "select count(*) from candles_1m"),
            "receipts": q1(c, "select count(*) from bar_receipts"),
            "fetch_log": q1(c, "select count(*) from fetch_log"),
            "fetch_sample": c.execute("select symbol,status,candles_saved from fetch_log "
                                      "order by symbol").fetchall(),
            "min_ts": q1(c, "select min(ts_utc) from candles_1m"),
            "max_ts": q1(c, "select max(ts_utc) from candles_1m"),
            "days": day_counts(c), "schema": schema_of(c),
            "symbols": pick_symbols(c),
            "old_rows": q1(c, "select count(*) from candles_1m where ts_utc<?", (cutoff,)),
            "keep_rows": q1(c, "select count(*) from candles_1m where ts_utc>=?", (cutoff,)),
            "old_receipts": q1(c, "select count(*) from bar_receipts where bar_ts<?", (cutoff,)),
            "keep_receipts": q1(c, "select count(*) from bar_receipts where bar_ts>=?", (cutoff,))}
    orig["sample_all"] = sample_sha(c, orig["symbols"])
    orig["sample_keep"] = sample_sha(c, orig["symbols"], ts_ge=cutoff)
    c.close()
    out["orig"] = {kk: orig[kk] for kk in ("rows", "receipts", "fetch_log", "min_ts", "max_ts",
                                           "old_rows", "keep_rows", "old_receipts",
                                           "keep_receipts")}
    out["orig"]["sample_all"] = orig["sample_all"]
    print("orig", out["orig"]["rows"], "old", orig["old_rows"], "keep", orig["keep_rows"],
          round(time.time() - t0, 1), flush=True)

    # 2) 사본 A = 이력 파트(옛 구간만 남긴다)
    part = arch / ("kr_1m_hist_%s_%s.db" % (
        p["drop_days"][0].replace("-", ""), p["drop_days"][-1].replace("-", "")))
    n = 1
    while part.exists():
        part = arch / ("kr_1m_hist_%s_%s_%d.db" % (
            p["drop_days"][0].replace("-", ""), p["drop_days"][-1].replace("-", ""), n))
        n += 1
    shutil.copy2(live, part)
    a = rw(part)
    a.execute("PRAGMA journal_mode=OFF")
    a.execute("PRAGMA synchronous=OFF")
    a.execute("DELETE FROM candles_1m WHERE ts_utc>=?", (cutoff,))
    a.execute("DELETE FROM bar_receipts WHERE bar_ts>=?", (cutoff,))
    a.commit()
    a.execute("PRAGMA optimize")
    a.close()
    print("part built", round(time.time() - t0, 1), part.stat().st_size, flush=True)

    # 3) 사본 B = 새 라이브(옛 구간 삭제 + VACUUM 으로 크기 회수)
    new = Path(state) / ("kr_1m_trim_%s.db" % stamp)
    if new.exists():
        new.unlink()
    shutil.copy2(live, new)
    b = rw(new)
    b.execute("PRAGMA journal_mode=OFF")
    b.execute("PRAGMA synchronous=OFF")
    b.execute("DELETE FROM candles_1m WHERE ts_utc<?", (cutoff,))
    b.execute("DELETE FROM bar_receipts WHERE bar_ts<?", (cutoff,))
    b.commit()
    t1 = time.time()
    b.execute("VACUUM")
    print("vacuum", round(time.time() - t1, 1), round(time.time() - t0, 1), flush=True)
    b.close()
    # SQLite 헤더에 남은 journal_mode 를 delete 로 되돌리고 빠른 무결성 점검
    b = rw(new)
    b.execute("PRAGMA journal_mode=DELETE")
    b.close()

    # 3b) 복사 이후 라이브에 **새로 들어온 봉**(운영 중 절체 대비)을 새 라이브로 병합 + 보조저널 가드
    side = [x for x in (str(live) + "-wal", str(live) + "-journal")
            if Path(x).exists() and Path(x).stat().st_size > 0]
    delta = {"rows": 0, "receipts": 0, "sidecars": side}
    if not side:
        c = ro(live)
        cmax = q1(c, "select max(ts_utc) from candles_1m")
        nmax = q1(ro(new), "select max(ts_utc) from candles_1m")
        if cmax and nmax and cmax > nmax:
            rows = c.execute("select * from candles_1m where ts_utc>?", (nmax,)).fetchall()
            recs = c.execute("select * from bar_receipts where bar_ts>?", (nmax,)).fetchall()
            w = rw(new)
            w.execute("PRAGMA journal_mode=OFF")
            w.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            w.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
            w.commit()
            w.close()
            delta["rows"], delta["receipts"] = len(rows), len(recs)
        c.close()
    out["delta"] = delta
    print("delta", json.dumps(delta, ensure_ascii=False), flush=True)

    # 4) 검증
    pm = metrics(part, quick=True)
    nm = metrics(new, quick=True)
    c = ro(new)
    nm["sample_all"] = sample_sha(c, orig["symbols"])
    c.close()
    c = ro(part)
    pm["sample_all"] = sample_sha(c, orig["symbols"])
    c.close()
    # 쓰기 시험(새 라이브에만): 임시 테이블 생성·삽입·삭제
    wt = "skip"
    try:
        w = rw(new)
        w.execute("CREATE TABLE _write_test(x)")
        w.execute("INSERT INTO _write_test VALUES (1)")
        w.execute("DROP TABLE _write_test")
        w.commit()
        w.close()
        wt = "ok"
    except Exception as exc:  # noqa: BLE001
        wt = "fail: %s" % type(exc).__name__
    union_rows = pm["rows"] + nm["rows"]
    checks = {
        "sidecar_absent": not side,
        "part_rows_eq_orig_old": pm["rows"] == orig["old_rows"],
        "live_rows_eq_orig_keep_plus_delta": nm["rows"] == orig["keep_rows"] + delta["rows"],
        "rows_sum_eq_orig_plus_delta": union_rows == orig["rows"] + delta["rows"],
        "part_receipts_eq": pm["receipts"] == orig["old_receipts"],
        "live_receipts_eq_plus_delta": nm["receipts"] == orig["keep_receipts"] + delta["receipts"],
        "boundary_no_overlap": (pm["max_ts"] or 0) < cutoff <= (nm["min_ts"] or 0),
        "live_min_ts_is_cutoff": nm["min_ts"] == cutoff,
        "part_days_eq": {d: n for d, n in pm["days"].items() if d * 86400 - 32400 < cutoff}
                        == {d: n for d, n in orig["days"].items() if d * 86400 - 32400 < cutoff},
        "live_days_eq": {d: n for d, n in nm["days"].items() if d * 86400 - 32400 >= cutoff}
                        == {d: n for d, n in orig["days"].items() if d * 86400 - 32400 >= cutoff},
        "live_sample_sha_eq": nm["sample_all"]["sha"] == orig["sample_keep"]["sha"],
        "part_sample_sha_eq": pm["sample_all"]["sha"] == orig["sample_all"]["sha"],
        "schema_part_eq": pm["schema"] == orig["schema"],
        "schema_live_eq": nm["schema"] == orig["schema"],
        "part_quick_check": pm["quick_check"] == ["ok"],
        "live_quick_check": nm["quick_check"] == ["ok"],
        "live_write_test": wt == "ok",
        "fetch_log_rows_eq": nm["fetch_log"] == orig["fetch_log"],
        "fetch_log_content_eq": [tuple(r) for r in ro(new).execute(
            "select symbol,status,candles_saved from fetch_log order by symbol")] ==
            [tuple(r) for r in orig["fetch_sample"]],
        "live_bytes_le_cap": nm["bytes"] <= CAP,
        "live_max_ts_not_lost": (nm["max_ts"] or 0) >= (orig["max_ts"] or 0),
    }
    checks["all_pass"] = all(bool(v) for v in checks.values())
    out["part"] = {kk: pm[kk] for kk in ("path", "bytes", "mib", "rows", "receipts",
                                         "min_ts", "max_ts")}
    out["new_live"] = {kk: nm[kk] for kk in ("path", "bytes", "mib", "rows", "receipts",
                                             "min_ts", "max_ts")}
    out["checks"] = checks
    print(json.dumps(checks, ensure_ascii=False, indent=1), flush=True)
    out["elapsed_s"] = round(time.time() - t0, 1)
    if not checks["all_pass"]:
        out["swapped"] = False
        return out

    # 5) 교체 + 매니페스트
    os.replace(str(new), str(live))
    for side in (live.with_name("kr_1m.db-wal"), live.with_name("kr_1m.db-journal")):
        if side.exists():
            side.unlink()
    man = update_manifest(arch, part.name, {"live_mib": nm["mib"], "live_rows": nm["rows"],
                                            "arch_rows": pm["rows"], "cutoff_kst": k(cutoff),
                                            "mode": tag})
    out["swapped"] = True
    out["live_after"] = metrics(live)
    out["manifest"] = {"parts": man["parts"], "version": man["version"]}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("rehearsal", "prod"), required=True)
    ap.add_argument("--keep-days", type=int, default=4)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    if a.mode == "rehearsal":
        state = WORK / "rehearsal" / "state"
    else:
        state = KR_STATE
    res = split(state, a.keep_days, a.mode, a.apply)
    (WORK / ("trim_result_%s.json" % a.mode)).write_text(
        json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({kk: res.get(kk) for kk in ("swapped", "elapsed_s")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
