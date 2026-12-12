#!/usr/bin/env python3
"""호가·마이크로구조 DB **통합 조회** shim (2026-12-12 "싹다 500언더로해서 연속되게해").

배경
  · `upbit_ob_hf.db`(호가 8초×6스냅숏/5분)와 `upbit_micro.db`(5분 1행)는 500MiB 상한을
    넘지 않게 `🗄️-3시장-db-자동분할` 액션이 **최근 3일만 라이브에 남기고** 과거를
    `state/archive/<prefix>_hist_pre<cutoff>_<stamp>.db` 파트로 무손실 분할한다.
  · 기존 연구 코드는 라이브 파일만 열기 때문에, 3일보다 긴 이력이 필요한 분석은 이 shim 으로
    **한 연결에서 라이브+파트를 이어** 읽는다. 잘라낸 뒤에도 조회가 끊기지 않는다.

사용
    from ob_history import connect_ob, connect_micro
    con = connect_ob()                 # 라이브 + 파트 ATTACH + ob_hf_all / snaps_all 뷰
    con.execute("select count(*) from ob_hf_all").fetchone()
    con.close()

    con = connect_ob(with_archive=False)   # 라이브만(수집기와 같은 시야)
    con = connect_micro()                  # micro_5m_all / micro_runs_all

경계
  · 모든 파일을 `mode=ro` 로만 열고, 뷰를 만든 뒤 `query_only=ON` 으로 잠근다(쓰기 금지).
  · 파트 목록은 `state/archive/<series>_history_manifest.json` 의 `parts` 가 유일한 기준이다
    (`*_precutover_*`·이름만 맞는 옛 사본은 넣지 않는다 — 겹치면 행이 부풀려진다).
  · 라이브가 항상 이기고, 파트끼리는 매니페스트 앞(=최근)이 이긴다(NOT EXISTS 로 접는다).
  · SQLite ATTACH 기본 상한(10) 때문에 한 번에 라이브+9파트까지만 붙인다. 그보다 오래된 이력은
    `scan_each()` 로 파트를 하나씩 순차 조회한다(전량 보존은 유지된다).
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
sys.path.insert(0, str(ROOT / "research"))

MAX_PARTS = 9          # ATTACH 기본 상한 10 (main + 9)
_ATTACHED = {}          # id(connection) -> [파트 경로]  (sqlite3.Connection 은 임의 속성을 못 붙인다)

SERIES = {
    "ob": {
        "state": "scheduled-actions/⚡-업비트-호가-고빈도-수집/state",
        "live": "upbit_ob_hf.db",
        "manifest": "ob_history_manifest.json",
        "views": [("ob_hf", "ob_hf_all", "market, ts", ["market", "ts"]),
                  ("snaps", "snaps_all", "snap_ts", ["snap_ts"])],
    },
    "micro": {
        "state": "scheduled-actions/📈-업비트-모의투자-분석/state",
        "live": "upbit_micro.db",
        "manifest": "micro_history_manifest.json",
        "views": [("micro_5m", "micro_5m_all", "market, ts", ["market", "ts"]),
                  ("micro_runs", "micro_runs_all", "run_ts", ["run_ts"])],
    },
}


def _paths(series, base=None):
    cfg = SERIES[series]
    state = Path(base or ROOT) / cfg["state"]
    return state / cfg["live"], state / "archive" / cfg["manifest"]


def parts(series, base=None):
    """매니페스트 순서(최근 우선)의 이력 파트 목록."""
    cfg = SERIES[series]
    _live, man = _paths(series, base)
    try:
        m = json.loads(man.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    out = []
    for p in m.get("parts", []):
        q = Path(p) if os.path.isabs(p) else man.parent / Path(p).name
        if q.exists():
            out.append(q)
    return out


def _attach(con, series, with_archive=True, max_parts=MAX_PARTS, base=None):
    cfg = SERIES[series]
    live, _man = _paths(series, base)
    con.execute("ATTACH DATABASE ? AS main_db", ("file:%s?mode=ro" % live,))
    ps = parts(series, base)[:max_parts] if with_archive else []
    for i, p in enumerate(ps):
        con.execute("ATTACH DATABASE ? AS h%d" % i, ("file:%s?mode=ro" % p,))
    return ps


def _create_views(con, series, n_parts):
    """라이브 우선 + 파트끼리 최근 우선 중복 제거 뷰."""
    for table, view, order, pk in SERIES[series]["views"]:
        cols = [r[1] for r in con.execute("PRAGMA main_db.table_info(%s)" % table)]
        sel = ", ".join(cols)
        new_cond = lambda alias: "".join(
            " AND NOT EXISTS (SELECT 1 FROM {p}.{t} d WHERE {w})".format(
                p=p, t=table, w=" AND ".join("d.%s=c.%s" % (k, k) for k in pk))
            for p in alias)
        sql = ["SELECT %s FROM main_db.%s" % (sel, table)]
        prev = ["main_db"]
        for i in range(n_parts):
            sql.append("SELECT %s FROM h%d.%s c WHERE 1=1%s"
                       % (sel, i, table, new_cond(prev)))
            prev.append("h%d" % i)
        try:
            con.execute("CREATE TEMP VIEW %s AS\n%s" % (view, "\nUNION ALL\n".join(sql)))
        except sqlite3.Error as e:
            sys.stderr.write("view %s failed: %s\n" % (view, e))
            raise


def connect(series, with_archive=True, max_parts=MAX_PARTS, base=None):
    live, _ = _paths(series, base)
    if not live.exists():
        raise FileNotFoundError("live db missing: %s" % live)
    con = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    ps = _attach(con, series, with_archive, max_parts, base)
    if ps:
        _create_views(con, series, len(ps))
    else:
        for table, view, order, pk in SERIES[series]["views"]:
            con.execute("CREATE TEMP VIEW %s AS SELECT * FROM main_db.%s" % (view, table))
    con.execute("PRAGMA query_only=ON")
    for i in range(len(ps)):
        try:
            con.execute("PRAGMA h%d.query_only=ON" % i)
        except sqlite3.Error:
            pass
    _ATTACHED[id(con)] = [str(p) for p in ps]
    return con


def attached_parts(con):
    return _ATTACHED.get(id(con), [])


def connect_ob(with_archive=True, max_parts=MAX_PARTS, base=None):
    return connect("ob", with_archive, max_parts, base)


def connect_micro(with_archive=True, max_parts=MAX_PARTS, base=None):
    return connect("micro", with_archive, max_parts, base)


def scan_each(series, sql, params=(), sources="all", base=None):
    """파트를 하나씩 순차 조회(ATTACH 상한을 넘는 전체 이력용). `sql` 안의 `{t}` 는 테이블명."""
    live, _ = _paths(series, base)
    files = [live] + (parts(series, base) if sources == "all" else [])
    out = []
    for f in files:
        c = sqlite3.connect("file:%s?mode=ro" % f, uri=True, timeout=60)
        try:
            for table, _v, _o, _pk in SERIES[series]["views"][:1]:
                out.append((str(f), c.execute(sql.format(t=table), params).fetchall()))
        finally:
            c.close()
    return out


def report(series, base=None):
    live, man = _paths(series, base)
    ps = parts(series, base)
    c = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=60)
    rec = {"series": series, "live": str(live), "live_mib": round(live.stat().st_size / 1048576, 2),
           "parts": [{"file": p.name, "mib": round(p.stat().st_size / 1048576, 2)} for p in ps],
           "parts_count": len(ps), "manifest": str(man)}
    for table, _v, _o, _pk in SERIES[series]["views"]:
        try:
            rec.setdefault("live_rows", {})[table] = c.execute(
                "select count(*) from %s" % table).fetchone()[0]
        except sqlite3.Error:
            pass
    c.close()
    try:
        con = connect(series, True, base=base)
        for table, view, _o, _pk in SERIES[series]["views"]:
            rec.setdefault("union_rows", {})[view] = con.execute(
                "select count(*) from %s" % view).fetchone()[0]
        rec["attached_parts"] = len(attached_parts(con))
        _ATTACHED.pop(id(con), None)
        con.close()
    except Exception as e:
        rec["union_error"] = "%s: %s" % (type(e).__name__, e)
    if isinstance(rec.get("live_rows"), dict):
        sums = {t: rec["live_rows"][t] + sum(
            sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=30)
            .execute("select count(*) from %s" % t).fetchone()[0] for p in ps)
            for t, _v, _o, _pk in SERIES[series]["views"]}
        rec["sum_live_parts"] = sums
        rec["no_overlap"] = all(rec.get("union_rows", {}).get(v) == sums[t]
                                for t, v, _o, _pk in SERIES[series]["views"])
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="all", choices=["ob", "micro", "all"])
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--base", default=None, help="격리 리허설 루트")
    a = ap.parse_args(argv)
    codes = ["ob", "micro"] if a.series == "all" else [a.series]
    for code in codes:
        print(json.dumps(report(code, a.base), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
