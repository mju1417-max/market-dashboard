#!/usr/bin/env python3
"""p108_engine.db **통합 조회** shim — 라이브 + 아카이브 파트 (`*_all` TEMP VIEW).

배경 (2026-12-13 정욱님 승인 "p108·knowledge 분할도 착수해 줘")
  · `scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db` 는 하루 +15.4MiB 씩 커져
    12-28경 **파일 512MiB 상한**(ulimit -f)에 닿는다. 상한에 닿으면 엔진 회차가 `disk I/O error`
    로 멈춘다(2026-11-24 US 사고와 같은 형태).
  · 그래서 `research/p108_split.py` 가 **최근 21일만 라이브에 남기고** 나머지를
    `state/p108_archive/p108_engine_hist_*.db` 파트로 **무손실** 분할한다(삭제 없음).
  · 라이브 파일만 여는 기존 코드는 21일보다 긴 이력이 필요할 때 이 shim 으로
    **한 연결에서 라이브+파트를 이어** 읽는다. 잘라낸 뒤에도 조회가 끊기지 않는다.

사용
    from p108_history import connect_p108
    con = connect_p108()                      # 라이브 + 파트 ATTACH + p108_*_all 뷰
    con.execute("select count(*) from p108_samples_all").fetchone()
    con.close()

    con = connect_p108(with_archive=False)    # 라이브만(엔진과 같은 시야)

    # 이미 열려 있는 연결(엔진의 rw 연결 등)에 뷰만 붙이기
    from p108_history import attach_parts
    info = attach_parts(con)                  # {"parts":[...], "views":[...], "floor": {...}}

경계
  · 파트는 `mode=ro`(또는 ATTACH 후 `PRAGMA hN.query_only=ON`) 로만 읽는다 — 쓰기 금지.
  · 파트 목록은 `state/p108_archive/p108_history_manifest.json` 의 `parts` 가 **유일한 기준**이다
    (이름만 맞는 옛 사본·`*_precutover_*` 는 넣지 않는다 — 겹치면 행이 부풀려진다).
  · 라이브가 항상 이기고, 파트끼리는 매니페스트 앞(=최근)이 이긴다(PK 기준 NOT EXISTS 로 접는다).
  · SQLite ATTACH 기본 상한(10) 때문에 한 번에 라이브+9파트까지만 붙는다. 더 오래된 이력은
    `scan_each()` 로 파트를 하나씩 순차 조회한다(전량 보존은 유지된다).
  · 파트는 **여러 테이블**(samples·trials·candidates·census·rounds)을 일자 단위로 함께 담는다.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path

ROOT = Path("/workspace")
os.environ.setdefault("SQLITE_TMPDIR", str(ROOT / ".sqltmp"))
(ROOT / ".sqltmp").mkdir(parents=True, exist_ok=True)

STATE = "scheduled-actions/🔬-자가발전-패턴-연구/state"
LIVE_NAME = "p108_engine.db"
ARCH_DIR = "p108_archive"
MANIFEST = "p108_history_manifest.json"

MAX_PARTS = 9          # ATTACH 기본 상한 10 (main + 9)

# (테이블, 뷰, PK 컬럼) — 파트와 라이브를 PK 로 접는다.
VIEWS = [
    ("p108_samples", "p108_samples_all", ["market", "symbol", "bar_ts"]),
    ("p108_trials", "p108_trials_all", ["trial_id"]),
    ("p108_candidates", "p108_candidates_all", ["cand_id"]),
    ("p108_census", "p108_census_all", ["window_id", "family", "feature"]),
    ("p108_rounds", "p108_rounds_all", ["round_id"]),
]


def _base(base=None):
    return Path(base or ROOT)


def paths(base=None, state_dir=None):
    """`state_dir` 를 직접 주면 그것을 state 폴더로 쓴다(엔진처럼 state 경로만 아는 호출자용)."""
    state = Path(state_dir) if state_dir else (_base(base) / STATE)
    return state / LIVE_NAME, state / ARCH_DIR, state / ARCH_DIR / MANIFEST


def parts(base=None, state_dir=None):
    """매니페스트 순서(최근 우선)의 이력 파트 경로 목록. open 파트도 포함한다."""
    _live, arch, man = paths(base, state_dir)
    try:
        m = json.loads(man.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    out = []
    for p in m.get("parts") or []:
        name = p.get("file") if isinstance(p, dict) else str(p)
        q = arch / Path(name).name
        if q.exists():
            out.append(q)
    return out


def manifest(base=None, state_dir=None):
    _live, _arch, man = paths(base, state_dir)
    try:
        return json.loads(man.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _attach(con, base=None, with_archive=True, max_parts=MAX_PARTS, uri_ok=False, state_dir=None):
    """파트를 ATTACH 한다. uri_ok=True 면 `file:...?mode=ro` 로 확실히 읽기전용으로 붙는다.

    (URI 플래그 없이 열린 연결에 URI 문자열을 주면 글자 그대로의 파일명이 생기므로 시도하지 않는다.)
    """
    ps = parts(base, state_dir)[:max_parts] if with_archive else []
    attached = []
    for i, p in enumerate(ps):
        alias = "h%d" % i
        ok = False
        if uri_ok:
            try:
                con.execute("ATTACH DATABASE ? AS %s" % alias, ("file:%s?mode=ro" % p,))
                ok = con.execute("select count(*) from %s.sqlite_master" % alias).fetchone()[0] > 0
            except sqlite3.Error:
                ok = False
            if not ok:
                try:
                    con.execute("DETACH DATABASE %s" % alias)
                except sqlite3.Error:
                    pass
        if not ok:
            try:
                con.execute("ATTACH DATABASE ? AS %s" % alias, (str(p),))
                ok = True
            except sqlite3.Error:
                ok = False
        if ok:
            attached.append(p)
    return attached


def _create_views(con, n_parts, live_schema="main"):
    """라이브 우선 + 파트끼리 최근 우선 중복 제거 뷰."""
    made = []
    for table, view, pk in VIEWS:
        try:
            cols = [r[1] for r in con.execute("PRAGMA %s.table_info(%s)" % (live_schema, table))]
        except sqlite3.Error:
            continue
        if not cols:
            continue
        sel = ", ".join(cols)
        sql = ["SELECT %s FROM %s.%s" % (sel, live_schema, table)]
        prev = [live_schema]
        for i in range(n_parts):
            cond = "".join(
                " AND NOT EXISTS (SELECT 1 FROM {p}.{t} d WHERE {w})".format(
                    p=p, t=table, w=" AND ".join("d.%s=c.%s" % (k, k) for k in pk))
                for p in prev)
            sql.append("SELECT %s FROM h%d.%s c WHERE 1=1%s" % (sel, i, table, cond))
            prev.append("h%d" % i)
        try:
            con.execute("DROP VIEW IF EXISTS temp.%s" % view)
            con.execute("CREATE TEMP VIEW %s AS\n%s" % (view, "\nUNION ALL\n".join(sql)))
            made.append(view)
        except sqlite3.Error as e:
            sys.stderr.write("view %s failed: %s\n" % (view, e))
    return made


def attach_parts(con, base=None, max_parts=MAX_PARTS, with_archive=True, uri_ok=False,
                 state_dir=None):
    """이미 열린 연결에 파트를 ATTACH 하고 `*_all` TEMP VIEW 를 만든다.

    라이브 테이블 이름은 그대로 두므로 **엔진의 쓰기 경로는 바뀌지 않는다**.
    실패해도 예외를 올리지 않고 `{"error": ...}` 를 돌려준다(엔진 회차를 죽이지 않는다).
    """
    info = {"parts": [], "views": [], "with_archive": bool(with_archive)}
    try:
        ps = _attach(con, base, with_archive, max_parts, uri_ok, state_dir)
        info["parts"] = [p.name for p in ps]
        info["views"] = _create_views(con, len(ps))
        m = manifest(base, state_dir)
        info["floor"] = (m.get("archive_floor") or {})
        info["manifest_parts"] = len(m.get("parts") or [])
    except Exception as e:                       # noqa: BLE001
        info["error"] = "%s: %s" % (type(e).__name__, e)
    return info


def connect_p108(with_archive=True, max_parts=MAX_PARTS, base=None, state_dir=None):
    live, _arch, _man = paths(base, state_dir)
    if not live.exists():
        raise FileNotFoundError("live db missing: %s" % live)
    con = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    ps = _attach(con, base, with_archive, max_parts, uri_ok=True, state_dir=state_dir)
    if ps:
        _create_views(con, len(ps))
    else:
        for table, view, _pk in VIEWS:
            try:
                con.execute("CREATE TEMP VIEW %s AS SELECT * FROM main.%s" % (view, table))
            except sqlite3.Error:
                pass
    con.execute("PRAGMA query_only=ON")
    return con


def scan_each(sql, params=(), sources="all", base=None):
    """파트를 하나씩 순차 조회(ATTACH 상한을 넘는 전체 이력용). `sql` 안의 `{t}` 는 테이블명."""
    live, _arch, _man = paths(base)
    files = [live] + (parts(base) if sources == "all" else [])
    out = []
    for f in files:
        c = sqlite3.connect("file:%s?mode=ro" % f, uri=True, timeout=60)
        try:
            for table, _v, _pk in VIEWS[:1]:
                out.append((str(f), c.execute(sql.format(t=table), params).fetchall()))
        finally:
            c.close()
    return out


def report(base=None):
    live, _arch, man = paths(base)
    ps = parts(base)
    rec = {"live": str(live),
           "live_mib": round(live.stat().st_size / 1048576, 2) if live.exists() else None,
           "parts": [{"file": p.name, "mib": round(p.stat().st_size / 1048576, 2)} for p in ps],
           "parts_count": len(ps), "manifest": str(man)}
    try:
        rec["manifest_parts"] = len(manifest(base).get("parts") or [])
    except Exception:
        pass
    if live.exists():
        c = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=60)
        for table, _v, _pk in VIEWS:
            try:
                rec.setdefault("live_rows", {})[table] = c.execute(
                    "select count(*) from %s" % table).fetchone()[0]
            except sqlite3.Error:
                pass
        c.close()
    try:
        con = connect_p108(True, base=base)
        for table, view, _pk in VIEWS:
            try:
                rec.setdefault("union_rows", {})[view] = con.execute(
                    "select count(*) from %s" % view).fetchone()[0]
            except sqlite3.Error:
                pass
        con.close()
    except Exception as e:                       # noqa: BLE001
        rec["union_error"] = "%s: %s" % (type(e).__name__, e)
    if isinstance(rec.get("live_rows"), dict):
        sums = {}
        for table, _v, _pk in VIEWS:
            n = rec["live_rows"].get(table, 0)
            for p in ps:
                try:
                    c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=30)
                    n += c.execute("select count(*) from %s" % table).fetchone()[0]
                    c.close()
                except sqlite3.Error:
                    pass
            sums[table] = n
        rec["sum_live_parts"] = sums
        rec["no_overlap"] = all(rec.get("union_rows", {}).get(v) == sums[t]
                                for t, v, _pk in VIEWS)
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--base", default=None, help="격리 리허설 루트")
    a = ap.parse_args(argv)
    print(json.dumps(report(a.base), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
