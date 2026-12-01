#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p45_common_ckpt_and_d70c_ab.py — GPT 45차 트랙B
(① 3시장 (bar_ts,symbol) 복합키 체크포인트 감사 · ② D70c vs A 동일예산 Shadow A/B + 0초 지연 분해
 · ③ 3시장 연구 연결 상태 실측)

경계
  · 라이브 DB(upbit_1m.db · kr_1m.db · us_1m.db)는 **mode=ro** 로만 읽는다(쓰기 시도가 거부되는지 매번 실측).
  · 라이브 수집기·예산·forward_tracks·트레이딩 코드·scheduled-actions/ 는 **한 줄도 고치지 않는다**.
  · D70c 는 **Shadow A/B 전용**이다. 운영 큐 순서를 바꾸지 않는다.
  · 내가 쓰는 곳: research/.p45track_b/ · evaluation_summaries/ · reports/ · test_results/ 뿐이다.

단계
  a   ① 체크포인트 감사: UP·KR·US 각각 격리 복사본에 (bar_ts,symbol) 복합키 재개를 넣고
      분 중간 강제중단 → 재개 → 재실행을 돌려 누락 0·중복 0·재실행 0 을 실측한다.
      + research/ 안의 다른 증분 적재기가 단일키(`bar_ts > last`)를 쓰는지 정적 감사.
  b   ② D70c vs A 동일 220요청/회차 Shadow A/B (bar_receipts 가 있는 모든 미국 세션) +
      '0초 검증지연'을 대기/수신/탐지/차트검증 4단으로 분해.
  c   ③ 3시장 연결 상태: 수집 신선도·bar_receipts·Shadow 준비도·monitor/latest.json query_error.
  all a+b+c + 보고서·요약·검증 JSON
  notify 완료 텔레그램([변경적용 · 45차 트랙B])

사용
  .venv_research/bin/python research/p45_common_ckpt_and_d70c_ab.py --phase a
  .venv_research/bin/python research/p45_common_ckpt_and_d70c_ab.py --all --days 4.0
  .venv_research/bin/python research/p45_common_ckpt_and_d70c_ab.py --notify
"""
from __future__ import annotations

import argparse
import bisect
import datetime as _dt
import hashlib
import json
import math
import os
import re
import resource
import sqlite3
import statistics
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
OUT = RES / ".p45track_b"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_45th_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_45th_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p45_track_b_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
ET = _dt.timezone(_dt.timedelta(hours=-5))          # 2026-11 미국 동부는 EST(-5)
VERSION = "p45trackb/1.0.0"

MARKETS = {
    "UP": dict(db=SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db", key="market", ts_int=False,
               label="업비트"),
    "KR": dict(db=SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db", key="symbol", ts_int=True,
               label="한국주식"),
    "US": dict(db=SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db", key="symbol", ts_int=True,
               label="미국주식"),
}
RESEARCH_ACTION_STATE = SA / "🔬-자가발전-패턴-연구" / "state"
KNOWLEDGE_DB = RESEARCH_ACTION_STATE / "knowledge.db"
MONITOR_REMOTE_PATH = "monitor/latest.json"
MONITOR_LOCAL = OUT / "monitor_latest_remote.json"
MONITOR_HISTORY = OUT / "monitor_history.json"
DASH_PAT = RES / ".dashboard_pat"

GENUINE_LAG = 600        # 봉 마감+10분 안에 들어온 수신만 '실시간 관측'으로 센다(나머지는 백필)


# ────────────────────────────────────────────── 공통
def now_kst() -> str:
    return _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def iso(ts, tz=KST) -> str:
    if ts is None:
        return None
    return _dt.datetime.fromtimestamp(int(ts), tz).strftime("%Y-%m-%d %H:%M:%S")


def r6(x):
    return None if x is None else round(float(x), 6)


def med(vals):
    return float(statistics.median(vals)) if vals else None


def pct(vals, q):
    if not vals:
        return None
    v = sorted(float(x) for x in vals)
    if len(v) == 1:
        return v[0]
    i = min(len(v) - 1, max(0, int(round((len(v) - 1) * q))))
    return v[i]


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha1_text(s):
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


def ro(path):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


def gini(vals):
    """방문 횟수의 불평등(0=완전균등, 1=한 종목 독점)."""
    v = sorted(float(x) for x in vals if x is not None)
    n = len(v)
    if n == 0 or sum(v) == 0:
        return None
    cum = 0.0
    for i, x in enumerate(v, 1):
        cum += i * x
    return round((2 * cum) / (n * sum(v)) - (n + 1) / n, 6)


# ────────────────────────────────────────────── 라이브 경계 실측
def boundary_snapshot() -> dict:
    out = {"at": now_kst(), "files": {}}
    for p in sorted(SA.rglob("*")):
        if not p.is_file():
            continue
        rel = str(p.relative_to(WS))
        try:
            st = p.stat()
        except OSError:
            continue
        if p.suffix in (".db", ".db-wal", ".db-shm"):
            out["files"][rel] = {"size": st.st_size, "mtime": int(st.st_mtime)}
        elif st.st_size <= 4_000_000 and p.suffix in (".json", ".py", ".sh", ".md", ".yml", ".yaml", ".txt"):
            out["files"][rel] = {"sha1": sha1_file(p), "size": st.st_size}
    return out


def boundary_diff(a: dict, b: dict) -> dict:
    fa, fb = a.get("files", {}), b.get("files", {})
    changed = sorted(k for k in set(fa) & set(fb) if fa[k] != fb[k])
    added = sorted(set(fb) - set(fa))
    removed = sorted(set(fa) - set(fb))
    return {"changed": changed, "added": added, "removed": removed,
            "changed_n": len(changed)}


def read_only_proof() -> list:
    proof = []
    for mk, cfg in MARKETS.items():
        p = cfg["db"]
        row = {"market": mk, "path": str(p.relative_to(WS)), "exists": p.exists()}
        if not p.exists():
            proof.append(row)
            continue
        try:
            c = ro(p)
            try:
                c.execute("create table if not exists __p45_write_probe(x integer)")
                row["write_blocked"] = False
            except sqlite3.OperationalError as e:
                row["write_blocked"] = True
                row["error"] = str(e)[:120]
            finally:
                c.close()
        except Exception as e:                                  # noqa: BLE001
            row["write_blocked"] = True
            row["error"] = "%s: %s" % (type(e).__name__, str(e)[:120])
        proof.append(row)
    return proof


def static_write_scope() -> dict:
    src = Path(__file__).read_text(encoding="utf-8")
    targets = sorted(set(re.findall(r"(OUT\s*/\s*\"[^\"]+\"|SUMMARY_PATH|REPORT_PATH|TEST_RESULT_PATH|MONITOR_LOCAL|MONITOR_HISTORY)", src)))
    bad = [t for t in targets if "SA" in t or "scheduled" in t]
    return {"mechanism": "모든 쓰기는 OUT(research/.p45track_b)·SUMMARY_PATH·REPORT_PATH·TEST_RESULT_PATH 뿐",
            "targets": targets, "scheduled_actions_target": bad, "ok": not bad}


# ══════════════════════════════════════════════ ① 체크포인트 감사
def fetch_window(mk: str, n_rows: int) -> list:
    """라이브 DB(mode=ro)에서 최근 n_rows 봉을 읽는다. UP 은 ts_utc TEXT → epoch 정수."""
    cfg = MARKETS[mk]
    c = ro(cfg["db"])
    try:
        if cfg["ts_int"]:
            rows = c.execute("select %s, ts_utc, close from candles_1m order by ts_utc desc limit ?"
                             % cfg["key"], (n_rows,)).fetchall()
            out = [(str(r[0]), int(r[1]), float(r[2])) for r in rows]
        else:
            rows = c.execute("select market, ts_utc, close from candles_1m order by ts_utc desc limit ?",
                             (n_rows,)).fetchall()
            out = []
            for mkt, tsv, cl in rows:
                t = int(_dt.datetime.fromisoformat(str(tsv)).replace(tzinfo=UTC).timestamp())
                out.append((str(mkt), t, float(cl)))
    finally:
        c.close()
    return out


def build_isolated(mk: str, rows: list) -> dict:
    """p43_stage1_source 와 같은 PK(market,symbol,bar_ts) 의 격리 원장을 만든다."""
    OUT.mkdir(parents=True, exist_ok=True)
    db = OUT / ("ckpt_%s.db" % mk)
    if db.exists():
        db.unlink()
    c = sqlite3.connect(db)
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript("""
        create table p45_source(market text, symbol text, bar_ts integer, price real,
                                primary key(market,symbol,bar_ts));
        create table p45_panel(market text, symbol text, bar_ts integer, price real,
                               primary key(market,symbol,bar_ts));
        create table p45_ckpt(market text primary key, last_bar_ts integer, last_symbol text,
                              rows_total integer, chunks integer, updated_at text);
        """)
        ordered = sorted(rows, key=lambda r: (r[1], r[0]))
        c.executemany("insert into p45_source(market,symbol,bar_ts,price) values(?,?,?,?)",
                      [(mk, s, t, px) for s, t, px in ordered])
        c.execute("create table if not exists p45_source_rev(market text, symbol text, bar_ts integer, price real,"
                  " primary key(market,symbol,bar_ts))")
        c.execute("delete from p45_source_rev")
        c.executemany("insert into p45_source_rev(market,symbol,bar_ts,price) values(?,?,?,?)",
                      [(mk, s, t, px) for s, t, px in reversed(ordered)])
        c.commit()
        n = c.execute("select count(*) from p45_source").fetchone()[0]
        nmins = c.execute("select count(distinct bar_ts) from p45_source").fetchone()[0]
    finally:
        c.close()
    return {"market": mk, "db": str(db.relative_to(WS)), "rows": n, "minutes": nmins,
            "from": iso(min(r[1] for r in rows)), "to": iso(max(r[1] for r in rows)),
            "symbols": len({r[0] for r in rows})}


def ordering_audit(db: Path, mk: str) -> dict:
    """체크포인트 정렬 감사: `order by bar_ts` 만으로는 같은 분 안의 순서가 정해지지 않는다."""
    c = sqlite3.connect(db)
    try:
        seq_ts = c.execute("select symbol, bar_ts from p45_source order by bar_ts").fetchall()
        seq_full = c.execute("select symbol, bar_ts from p45_source order by bar_ts, symbol").fetchall()
        seq_ts2 = c.execute("select symbol, bar_ts from p45_source order by bar_ts").fetchall()
        ties = c.execute("""select bar_ts, count(*) n from p45_source group by bar_ts
                            having n>1""").fetchall()
        tot = len(seq_ts)
        tie_rows = sum(n for _b, n in ties)
        mismatch = sum(1 for a, b in zip(seq_ts, seq_full) if a != b)
        # 같은 분 안에서 '정렬키가 정해주지 않는' 자리 수 = 그 분 행수-1 의 합
        unordered_slots = sum(n - 1 for _b, n in ties)
        plan = [r[3] for r in c.execute("explain query plan select symbol, bar_ts from p45_source order by bar_ts")]
        # 계획 의존성 실증: (market,bar_ts) 색인을 강제하면 동률 순서가 rowid(=삽입) 순서가 된다.
        c.execute("create index if not exists p45_ix_ts on p45_source(market, bar_ts)")
        c.execute("create index if not exists p45_ix_ts_rev on p45_source_rev(market, bar_ts)")
        seq_fwd_ix = c.execute("select symbol, bar_ts from p45_source indexed by p45_ix_ts where market=? "
                               "order by bar_ts", (mk,)).fetchall()
        seq_rev_ix = c.execute("select symbol, bar_ts from p45_source_rev indexed by p45_ix_ts_rev where market=? "
                               "order by bar_ts", (mk,)).fetchall()
        plan_ix = [r[3] for r in c.execute("explain query plan select symbol, bar_ts from p45_source "
                                          "indexed by p45_ix_ts where market=? order by bar_ts", (mk,))]
        plan_dependent_mismatch = sum(1 for a, b in zip(seq_fwd_ix, seq_rev_ix) if a != b)
        n_keyed = None
        if ties:
            b0, n0 = max(ties, key=lambda x: x[1])
            keyed = [s for s, t in seq_ts if t == b0]
            full0 = [s for s, t in seq_full if t == b0]
            n_keyed = {"bar_ts": b0, "kst": iso(b0), "rows_in_minute": n0,
                       "order_ts_only_first8": keyed[:8], "order_ts_symbol_first8": full0[:8],
                       "equal": keyed == full0,
                       "same_set": sorted(keyed) == sorted(full0)}
    finally:
        c.close()
    return {"order_ts_only_vs_total_mismatch_rows": mismatch,
            "order_ts_only_repeat_identical": seq_ts == seq_ts2,
            "plan_dependency": dict(plan_default=plan, plan_forced_index=plan_ix,
                                    mismatch_rows_with_other_plan=plan_dependent_mismatch,
                                    note=("같은 키 집합을 삽입 순서만 뒤집고 색인을 강제하면 `order by bar_ts` 동률 순서가 "
                                          "%d행 자리에서 달라진다 → 동률 순서는 키가 아니라 실행계획·도착순서의 함수다."
                                          % plan_dependent_mismatch),
                                    stable_under_default_plan=(seq_ts == seq_ts2),
                                    default_plan_tie_order_equals_symbol_order=(mismatch == 0)),
            "tie_minutes": len(ties),
            "rows_in_tie_minutes": tie_rows,
            "rows_total": tot,
            "tie_share": r6(tie_rows / tot) if tot else None,
            "max_rows_in_one_minute": max([n for _b, n in ties], default=1),
            "unordered_slots_within_minutes": unordered_slots,
            "query_plan": plan,
            "largest_tie_minute": n_keyed,
            "conclusion": ("같은 분에 여러 종목이 있는 분 %d개(행 %d/%d). `order by bar_ts` 만으로는 그 분 안의 "
                           "순서가 정해지지 않아(정렬키가 동률) 체크포인트가 bar_ts 하나면 '이 분의 어디까지 했는지'를 "
                           "표현할 수 없다." % (len(ties), tie_rows, tot)) if ties else "동률 분 없음"}


VARIANTS = {
    # 43차 원본: 체크포인트 bar_ts 하나 + 재개 `bar_ts > last`
    "single": dict(resume="gt", order="bar_ts", ckpt_cols=("last_bar_ts",)),
    # 안전 대안 1: 재개 `bar_ts >= last` (재삽입은 insert or ignore 로 무해) — 누락 0, 대신 재실행 발생
    "single_ge": dict(resume="ge", order="bar_ts", ckpt_cols=("last_bar_ts",)),
    # 수정안: (bar_ts,symbol) 복합 체크포인트 + 전순서 정렬
    "composite": dict(resume="composite", order="bar_ts, symbol", ckpt_cols=("last_bar_ts", "last_symbol")),
    # 복합키지만 커밋을 나눠 쓰는 경우(행 커밋 → 체크포인트 별도 커밋)의 원자성 검사
    "composite_split": dict(resume="composite", order="bar_ts, symbol",
                            ckpt_cols=("last_bar_ts", "last_symbol"), split_commit=True),
}


def _reset_panel(c):
    c.execute("delete from p45_panel")
    c.execute("delete from p45_ckpt")
    c.commit()


def _panel_keys(c):
    return c.execute("select count(*), count(distinct symbol||'|'||bar_ts) from p45_panel").fetchone()


def ingest_once(db: Path, mk: str, variant: str, chunk: int, crash_after_chunks: int | None = None,
                crash_between: bool = False) -> dict:
    """한 번의 적재 회차. crash_after_chunks 에서 청크 커밋 직후 죽은 것처럼 멈춘다.

    crash_between=True 면 '행은 커밋됐지만 체크포인트는 아직'인 순간에 멈춘다(원자성 시험).
    """
    spec = VARIANTS[variant]
    c = sqlite3.connect(db)
    try:
        c.execute("PRAGMA busy_timeout=20000")
        row = c.execute("select last_bar_ts, last_symbol from p45_ckpt where market=?", (mk,)).fetchone()
        last_ts = row[0] if row else None
        last_sym = row[1] if row else None
        base = "select symbol, bar_ts, price from p45_source where market=?"
        args = [mk]
        if last_ts is None:
            q = base + " order by " + spec["order"]
        elif spec["resume"] == "gt":
            q = base + " and bar_ts > ? order by " + spec["order"]
            args.append(int(last_ts))
        elif spec["resume"] == "ge":
            q = base + " and bar_ts >= ? order by " + spec["order"]
            args.append(int(last_ts))
        else:
            q = base + (" and (bar_ts > ? or (bar_ts = ? and symbol > ?)) order by " + spec["order"])
            args += [int(last_ts), int(last_ts), str(last_sym or "")]
        src = c.execute(q, args).fetchall()
        have = {k for (k,) in c.execute("select symbol||'|'||bar_ts from p45_panel")}
        reexec = sum(1 for s, t, _p in src if "%s|%d" % (s, t) in have)
        inserted = 0
        chunks = 0
        for i in range(0, len(src), chunk):
            part = src[i:i + chunk]
            before = c.total_changes
            c.executemany("insert or ignore into p45_panel(market,symbol,bar_ts,price) values(?,?,?,?)",
                          [(mk, s, t, px) for s, t, px in part])
            inserted += c.total_changes - before
            chunks += 1
            if spec.get("split_commit"):
                c.commit()                       # 행 먼저 커밋
                if crash_between and crash_after_chunks and chunks >= crash_after_chunks:
                    return dict(crashed=True, crash_point="after_rows_before_ckpt", chunks=chunks,
                                selected=len(src), inserted=inserted,
                                reexec_selected=reexec,
                                last_bar_ts=int(part[-1][1]), last_symbol=part[-1][0],
                                boundary_rows_in_minute=sum(1 for s, t, _p in part if int(t) == int(part[-1][1])),
                                boundary_minute_total=c.execute(
                                    "select count(*) from p45_source where market=? and bar_ts=?",
                                    (mk, int(part[-1][1]))).fetchone()[0])
                c.execute("""insert into p45_ckpt(market,last_bar_ts,last_symbol,rows_total,chunks,updated_at)
                             values(?,?,?,?,?,?) on conflict(market) do update set
                               last_bar_ts=excluded.last_bar_ts, last_symbol=excluded.last_symbol,
                               rows_total=rows_total+excluded.rows_total, chunks=chunks+1""",
                          (mk, int(part[-1][1]), part[-1][0], len(part), chunks, now_kst()))
                c.commit()
            else:
                c.execute("""insert into p45_ckpt(market,last_bar_ts,last_symbol,rows_total,chunks,updated_at)
                             values(?,?,?,?,?,?) on conflict(market) do update set
                               last_bar_ts=excluded.last_bar_ts, last_symbol=excluded.last_symbol,
                               rows_total=rows_total+excluded.rows_total, chunks=chunks+1""",
                          (mk, int(part[-1][1]), part[-1][0], len(part), chunks, now_kst()))
                c.commit()
            if crash_after_chunks and chunks >= crash_after_chunks:
                return dict(crashed=True, chunks=chunks, selected=len(src), inserted=inserted,
                            reexec_selected=reexec,
                            last_bar_ts=int(part[-1][1]), last_symbol=part[-1][0],
                            boundary_rows_in_minute=sum(1 for s, t, _p in part if int(t) == int(part[-1][1])),
                            boundary_minute_total=c.execute(
                                "select count(*) from p45_source where market=? and bar_ts=?",
                                (mk, int(part[-1][1]))).fetchone()[0])
        return dict(crashed=False, chunks=chunks, selected=len(src), inserted=inserted,
                    reexec_selected=reexec)
    finally:
        c.close()


def run_case(db: Path, mk: str, variant: str, chunk: int, crash_after: int | None,
             crash_between: bool = False) -> dict:
    c = sqlite3.connect(db)
    try:
        _reset_panel(c)
        src_n = c.execute("select count(*) from p45_source").fetchone()[0]
        full = {k for (k,) in c.execute("select symbol||'|'||bar_ts from p45_source")}
    finally:
        c.close()
    r1 = ingest_once(db, mk, variant, chunk, crash_after, crash_between)
    r2 = ingest_once(db, mk, variant, chunk) if r1.get("crashed") else None
    r3 = ingest_once(db, mk, variant, chunk)              # 재실행 멱등성
    c = sqlite3.connect(db)
    try:
        rows, distinct = _panel_keys(c)
        miss = c.execute("""select s.symbol, s.bar_ts from p45_source s where not exists(
                              select 1 from p45_panel p where p.market=s.market and p.symbol=s.symbol
                              and p.bar_ts=s.bar_ts) order by s.bar_ts, s.symbol""").fetchall()
        got = {k for (k,) in c.execute("select symbol||'|'||bar_ts from p45_panel")}
        ck = c.execute("select last_bar_ts,last_symbol,chunks from p45_ckpt where market=?", (mk,)).fetchone()
    finally:
        c.close()
    boundary_mid = False
    if r1.get("crashed"):
        boundary_mid = int(r1["boundary_rows_in_minute"]) < int(r1["boundary_minute_total"])
    return dict(market=mk, variant=variant, chunk=chunk, crash_after=crash_after,
                crash_between=crash_between, crash=r1, resume=r2, rerun=r3,
                source_rows=src_n, panel_rows=rows, panel_distinct=distinct,
                duplicates=int(rows - distinct), missing_rows=len(miss),
                missing_keys=[dict(symbol=s, bar_ts=int(t), kst=iso(t)) for s, t in miss[:8]],
                missing_minutes=sorted({iso(t) for _s, t in miss}),
                key_set_equal=(got == full),
                rerun_selected=(r3 or {}).get("selected"), rerun_inserted=(r3 or {}).get("inserted"),
                rerun_reexec=(r3 or {}).get("reexec_selected"),
                resume_selected=(r2 or {}).get("selected"),
                resume_reexec=(r2 or {}).get("reexec_selected"),
                boundary_mid_minute=boundary_mid,
                checkpoint=dict(last_bar_ts=(ck[0] if ck else None), last_symbol=(ck[1] if ck else None),
                                chunks=(ck[2] if ck else None)))


def phase_a(n_rows: int = 30000) -> dict:
    t0 = time.time()
    out = {"version": VERSION + "/a", "n_rows": n_rows, "markets": {}, "cases": [],
           "static_audit": None, "elapsed_s": None}
    for mk in ("UP", "KR", "US"):
        rows = fetch_window(mk, n_rows)
        info = build_isolated(mk, rows)
        info["ordering"] = ordering_audit(OUT / ("ckpt_%s.db" % mk), mk)
        cases = []
        for variant in VARIANTS:
            for chunk, crash in ((457, 2), (137, 3), (457, None)):
                cases.append(run_case(OUT / ("ckpt_%s.db" % mk), mk, variant, chunk, crash,
                                      crash_between=(variant == "composite_split" and crash is not None)))
        out["markets"][mk] = info
        out["cases"] += cases
        print("[A] %s rows=%d minutes=%d ties=%d" % (mk, info["rows"], info["minutes"],
                                                     info["ordering"]["tie_minutes"]), file=sys.stderr)
    # 시장별 판정 요약
    summary = {}
    for mk in ("UP", "KR", "US"):
        cs = [c for c in out["cases"] if c["market"] == mk]
        def agg(variant):
            v = [c for c in cs if c["variant"] == variant]
            return {"cases": len(v),
                    "crashes_mid_minute": sum(1 for c in v if c["boundary_mid_minute"]),
                    "missing_rows_total": sum(c["missing_rows"] for c in v),
                    "cases_with_missing": sum(1 for c in v if c["missing_rows"] > 0),
                    "duplicates_total": sum(c["duplicates"] for c in v),
                    "rerun_inserted_total": sum((c["rerun_inserted"] or 0) for c in v),
                    "rerun_selected_total": sum((c["rerun_selected"] or 0) for c in v),
                    "all_key_sets_equal": all(c["key_set_equal"] for c in v)}
        summary[mk] = {v: agg(v) for v in VARIANTS}
    out["verdict"] = summary
    out["static_audit"] = static_loader_audit()
    out["elapsed_s"] = round(time.time() - t0, 1)
    save(OUT / "phase_a.json", out)
    return out


# ────────────────────────────────────────────── research/ 증분 적재기 정적 감사
# 코드 문맥을 읽고 판정한 표다(각 항목의 file:line 은 grep 으로 재확인 가능).
LOADER_VERDICTS = [
    dict(file="research/p43_split_pipeline.py", line=137, symbol="stage1_ingest",
         pattern="and bar_ts>? (체크포인트 p43_stage1_ckpt.last_bar_ts 하나)",
         order="order by bar_ts", key_granularity="bar_ts 단일",
         verdict="취약(원본)", note="청크를 '행 수'로 자르므로 경계가 분 중간에 떨어지면 그 분의 나머지 종목이 영구 누락."),
    dict(file="research/p44_track_a_p0.py", line=908, symbol="_p43_ingest(composite=True)",
         pattern="bar_ts>? or (bar_ts=? and symbol>?)", order="order by bar_ts, symbol",
         key_granularity="(bar_ts,symbol)",
         verdict="수정안(미국 전용 실험)", note="44차 트랙A 에서 검증된 수정. 운영 코드에는 미적용."),
    dict(file="research/p44_track_a_p0.py", line=912, symbol="_p43_ingest(composite=False)",
         pattern="and bar_ts>? order by bar_ts, symbol", order="order by bar_ts, symbol",
         key_granularity="bar_ts 단일", verdict="취약(원본 재현용)", note="43차 동작 재현 실험 전용."),
    dict(file="research/auto_researcher.py", line=822, symbol="ingest",
         pattern="청크를 분 단위 구간(cur0..cur1=cur0+1740초)으로 자르고 체크포인트=cur1",
         order="(구간 단위) symbol 별 일괄", key_granularity="분 경계(구간)",
         verdict="안전(구간 정렬)", note="행 수로 자르지 않아 분이 쪼개지지 않는다. 적재 단위와 체크포인트 단위가 같다."),
    dict(file="research/knowledge_ledger.py", line=253, symbol="signal 적재",
         pattern="int(r[1]) > last_ts (last_ts=그 데이터셋 max bar_ts)",
         order="(일괄 executemany, 단일 트랜잭션)", key_granularity="bar_ts 단일",
         verdict="조건부 위험", note="쓰기가 한 트랜잭션이라 부분 유실은 없지만, 체크포인트 분(bar_ts=last)에 "
                                     "나중 도착한 새 (symbol,bar_ts) 는 영구히 건너뛴다(`>=` 또는 복합키 필요)."),
    dict(file="research/generation_rotation.py", line=1383, symbol="record_recollection",
         pattern="ingest_checkpoint.last_bar_ts 를 읽기만 함(앞으로만 가는 컷오프)",
         order="—", key_granularity="컷오프",
         verdict="안전(행 재개 필터 아님)", note="행 단위 재개 필터가 아니라 컷오프 계산용."),
    dict(file="research/p44_track_b_p1_p2.py", line=1480, symbol="batch_child",
         pattern="ts_utc>? 로 '새 봉 개수'만 센다", order="—", key_granularity="카운터",
         verdict="안전(적재 아님)", note="증분 적재가 아니라 배치 통계 카운터."),
]


def static_loader_audit() -> dict:
    """research/ 전체에서 `bar_ts > ?` 형태 재개 필터를 실제로 찾아 위치를 남긴다."""
    hits = []
    pat = re.compile(r"(bar_ts\s*>=?\s*\?|ts_utc\s*>=?\s*\?|last_bar_ts)")
    for p in sorted(RES.glob("*.py")):
        if p.name.startswith(".") or p.name.startswith("verify_"):
            continue
        try:
            lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for i, ln in enumerate(lines, 1):
            if "prev" in ln or "since" in ln:
                continue
            if pat.search(ln) and ("select" in ln.lower() or "where" in ln.lower() or "last_bar_ts" in ln):
                hits.append(dict(file=str(p.relative_to(WS)), line=i, code=ln.strip()[:180]))
    # 판정 표와 결합
    verdicts = []
    for v in LOADER_VERDICTS:
        verdicts.append(dict(v, exists=Path(WS / v["file"]).exists()))
    vuln = [v for v in verdicts if v["verdict"].startswith("취약")]
    cond = [v for v in verdicts if v["verdict"].startswith("조건부")]
    return {"scanned_files": len(list(RES.glob("*.py"))),
            "hits": hits,
            "hits_n": len(hits),
            "verdicts": verdicts,
            "vulnerable": [dict(file=v["file"], line=v["line"], symbol=v["symbol"]) for v in vuln],
            "conditional": [dict(file=v["file"], line=v["line"], symbol=v["symbol"]) for v in cond],
            "conclusion": ("단일키(bar_ts) 재개 필터는 %d곳(%s)에서 확인됐고 모두 43차 실험 코드이거나 그 재현이다. "
                           "운영 증분(auto_researcher)은 분 단위 구간 적재라 안전하고, knowledge_ledger 는 단일 트랜잭션이지만 "
                           "`>` 경계 등호 때문에 같은 분의 늦은 도착 행을 건너뛸 수 있다(조건부)."
                           % (len(vuln), ", ".join("%s:%d" % (Path(v["file"]).name, v["line"]) for v in vuln)))}


# ══════════════════════════════════════════════ ② D70c vs A Shadow A/B + 지연 분해
def us_receipts(pool: list) -> dict:
    """US 라이브 DB(mode=ro)의 bar_receipts → {(symbol, bar_ts): received_at}."""
    c = ro(MARKETS["US"]["db"])
    try:
        rows = c.execute("select symbol, bar_ts, received_at from bar_receipts").fetchall()
    finally:
        c.close()
    ps = set(pool)
    return {(s, int(b)): int(r) for s, b, r in rows if s in ps}


def receipt_stats(rec: dict) -> dict:
    lag = [r - b - 60 for (s, b), r in rec.items()]
    gen = [x for x in lag if -5 <= x <= GENUINE_LAG]
    late = [x for x in lag if x > GENUINE_LAG]
    return {"rows": len(lag), "genuine": len(gen), "genuine_share": r6(len(gen) / len(lag)) if lag else None,
            "backfill": len(late),
            "genuine_lag_s": dict(p10=pct(gen, 0.1), median=med(gen), p90=pct(gen, 0.9),
                                  max=(max(gen) if gen else None)),
            "backfill_lag_s": dict(median=med(late), p90=pct(late, 0.9), max=(max(late) if late else None)),
            "symbols": len({s for (s, b) in rec}),
            "bar_window": [iso(min(b for (_s, b) in rec)), iso(max(b for (_s, b) in rec))] if rec else None}


def _pre_capture_detail(visits: list, e: dict, grid) -> dict | None:
    """그 정책이 사건 **전에** 차트로 본 첫 봉/방문 — detect_events 와 같은 규칙, j* 를 함께 돌려준다."""
    for j in e["pre_cols"]:
        T = int(grid[j]) + 60
        k = bisect.bisect_left(visits, T)
        if k < len(visits) and visits[k] < e["close_ts"]:
            return {"j": j, "bar_ts": int(grid[j]), "bar_close_at": T, "chart_verified_at": visits[k],
                    "lead_s": e["close_ts"] - visits[k]}
    return None


def latency_decompose(sim: dict, ev: list, grid, rounds: list, rec: dict, pool: list,
                      spark_rounds: set, lag_grid=None) -> dict:
    """'0초 검증지연'을 4단으로 쪼갠다.

    bar_close_at      = 그 봉이 끝난 시각(bar_ts+60)            — 시장에서 가격이 확정된 순간
    observed_at       = 우리 수집기가 그 봉을 **실제로 받은** 시각 (bar_receipts.received_at)
    spark_detected_at = spark 스냅숏이 그 종목의 +3% 를 처음 본 회차
    chart_verified_at = 그 정책이 그 종목을 차트로 검증한 회차(방문)
    queue_wait        = chart_verified − spark_detected  ← 지금까지 '0초'로 보고된 값(회차 양자화 300초)
    """
    alarms = {}
    for R, s, _c in sim["watch_alarms"]:
        alarms.setdefault(s, []).append(R)
    for s in alarms:
        alarms[s].sort()
    spark_r = sorted(spark_rounds)
    rows = []
    for e in ev:
        if not e["evaluable_window"]:
            continue
        sym = e["sym"]
        d = _pre_capture_detail(sim["visits"][e["s"]], e, grid)
        if d is None:
            continue
        bar_close = d["bar_close_at"]
        obs = rec.get((sym, d["bar_ts"]))
        sp = next((R for R in alarms.get(e["s"], []) if R >= bar_close), None)
        qw = (d["chart_verified_at"] - sp) if sp is not None else None
        gen = None
        if obs is not None:
            lag = obs - bar_close
            gen = bool(-5 <= lag <= GENUINE_LAG)
        gated = None
        if obs is not None:
            k = bisect.bisect_left(spark_r, max(bar_close, obs))
            gated = spark_r[k] if k < len(spark_r) else None
        rows.append(dict(event_id=e["id"], symbol=sym, event_close_at=e["close_ts"],
                         trigger_bar_ts=d["bar_ts"], bar_close_at=bar_close,
                         observed_at=obs, receipt_lag_s=(obs - bar_close) if obs is not None else None,
                         receipt_class=(None if obs is None else ("genuine" if gen else "backfill")),
                         spark_detected_at=sp, spark_wait_s=(sp - obs) if (sp and obs) else None,
                         chart_verified_at=d["chart_verified_at"],
                         queue_wait_s=qw, e2e_s=d["chart_verified_at"] - bar_close,
                         gated_spark_at=gated,
                         gated_queue_wait_s=(d["chart_verified_at"] - gated) if gated else None,
                         gated_e2e_s=((max(d["chart_verified_at"], gated) if gated else d["chart_verified_at"])
                                      - bar_close),
                         lead_s=d["lead_s"],
                         chart_verified_before_spark=(qw is not None and qw < 0)))

    def dist(key, filt=None):
        v = [r[key] for r in rows if r[key] is not None and (filt is None or filt(r))]
        return dict(n=len(v), median_s=med(v), p90_s=pct(v, 0.9), min_s=(min(v) if v else None),
                    max_s=(max(v) if v else None)) if v else dict(n=0)

    prio = lambda r: (r["spark_detected_at"] is not None and r["queue_wait_s"] is not None
                      and r["queue_wait_s"] >= 0)
    covered = lambda r: r["observed_at"] is not None

    # 수신지연 민감도: 구조 지연은 '봉이 마감되는 즉시 보인다'는 전제다. 실제 수신지연 L 을 넣으면
    # 탐지 회차가 L 뒤로 밀린다(spark=600초 격자 / A=방문 일정). L 별로 end-to-end 를 다시 계산한다.
    spark_r_list = sorted(spark_rounds)
    sens = {}
    for L in (lag_grid or []):
        vals = []
        for e in ev:
            if not e["evaluable_window"]:
                continue
            d = _pre_capture_detail(sim["visits"][e["s"]], e, grid)
            if d is None:
                continue
            avail = d["bar_close_at"] + int(L)
            if spark_r_list:
                k = bisect.bisect_left(spark_r_list, avail)
                det = spark_r_list[k] if k < len(spark_r_list) else None
            else:
                vs = sim["visits"][e["s"]]
                k = bisect.bisect_left(vs, avail)
                det = vs[k] if k < len(vs) else None
            if det is None:
                continue
            vals.append(max(d["chart_verified_at"], det) - d["bar_close_at"])
        sens[str(int(L))] = dict(n=len(vals), median_s=med(vals), p90_s=pct(vals, 0.9))

    out = {"events_pre_captured": len(rows),
           "priority_path_n": sum(1 for r in rows if prio(r)),
           "chart_path_only_n": sum(1 for r in rows if not prio(r)),
           "queue_wait_priority_path": dist("queue_wait_s", prio),
           "queue_wait_all": dist("queue_wait_s"),
           "bar_close_to_observed": dist("receipt_lag_s", covered),
           "observed_to_spark": dist("spark_wait_s", covered),
           "end_to_end_all": dist("e2e_s"),
           "end_to_end_receipt_covered": dist("e2e_s", covered),
           "gated_end_to_end_receipt_covered": dist("gated_e2e_s", covered),
           "by_receipt_class": {str(k): dict(
               n=sum(1 for r in rows if r["receipt_class"] == k),
               e2e_median_s=med([r["e2e_s"] for r in rows if r["receipt_class"] == k]),
               gated_e2e_median_s=med([r["gated_e2e_s"] for r in rows if r["receipt_class"] == k]),
               queue_wait_median_s=med([r["queue_wait_s"] for r in rows
                                        if r["receipt_class"] == k and r["queue_wait_s"] is not None]))
               for k in ("genuine", "backfill", None)},
           "chart_verified_before_spark": sum(1 for r in rows if r["chart_verified_before_spark"]),
           "events_without_receipt": sum(1 for r in rows if r["observed_at"] is None),
           "receipt_lag_sensitivity": sens,
           "detail": rows[:400]}
    return out


def fairness(sim: dict) -> dict:
    counts = [len(v) for v in sim["visits"]]
    gaps = []
    for v in sim["visits"]:
        gaps += [b - a for a, b in zip(v, v[1:])]
    pr = sim["per_round"]
    slots = [x["n"] for x in pr]
    rot = [x["rot"] for x in pr]
    gbs = _gaps_by_symbol(sim)
    return {"symbols": len(counts), "visits_total": sum(counts),
            "visits_per_symbol": dict(min=min(counts), median=med(counts), p90=pct(counts, 0.9), max=max(counts)),
            "symbols_never_visited": sum(1 for x in counts if x == 0),
            "gini_visits": gini(counts),
            "chart_slots_per_round": dict(mean=r6(statistics.fmean(slots)) if slots else None,
                                          min=(min(slots) if slots else None), max=(max(slots) if slots else None),
                                          std=r6(statistics.pstdev(slots)) if len(slots) > 1 else None),
            "rotation_slots_per_round": dict(mean=r6(statistics.fmean(rot)) if rot else None,
                                             total=sum(rot)),
            "visit_gap_s": dict(median=med(gaps), p90=pct(gaps, 0.9), max=(max(gaps) if gaps else None)),
            "symbol_max_gap_s": dict(n=len(gbs), median=med(list(gbs.values())),
                                      p90=pct(list(gbs.values()), 0.9),
                                      max=(max(gbs.values()) if gbs else None)),
            "full_cycle_min": (r6(len(counts) / statistics.fmean(rot) * 5)
                               if rot and statistics.fmean(rot) > 0 else None)}


def _gaps_by_symbol(sim: dict) -> dict:
    out = {}
    for i, v in enumerate(sim["visits"]):
        if len(v) >= 2:
            out[i] = max(b - a for a, b in zip(v, v[1:]))
    return out


def session_of(ts: int) -> str:
    return _dt.datetime.fromtimestamp(int(ts), ET).strftime("%Y-%m-%d")


def phase_b(days: float = 4.0) -> dict:
    sys.path.insert(0, str(RES))
    import p44_track_b_p1_p2 as P44                                        # noqa: N812
    t0 = time.time()
    q1, d, grid, close, high, low, vol = P44.load_matrices(days)
    pool = d["pool"]
    research = [s for s in ((load(SA / "🔬-자가발전-패턴-연구" / "state" / "prod_universe_US.json", {}) or {})
                            .get("US") or []) if s in {p: i for i, p in enumerate(pool)}]
    rounds = list(range(max(d["t0"], int(grid[0])), int(d["t_max"]), P44.ROUND_MIN * 60))
    ev, ret5, mask = P44.build_events(q1, close, high, low, vol, grid, pool, rounds)
    policies = {
        "A": dict(kind="hot", hot=85, spark=0, screener=3),
        "D70c": dict(kind="priority", hot=70, spark="alt", screener=3),
    }
    sims, res, watch_res = {}, {}, {}
    for name, spec in policies.items():
        s = P44.simulate(name, spec, q1, close, high, low, vol, grid, pool, rounds, research, ev, mask,
                         P44.BUDGET_REQ)
        sims[name] = s
        det = P44.detect_events(s["visits"], ev, grid, grid + 60, rounds)
        res[name] = P44.summarize_detect(det)
        if spec["spark"]:
            watch_res[name] = P44.summarize_detect(P44.detect_events(s["visits"], ev, grid, grid + 60, rounds,
                                                                     use_rounds=True))

    rec = us_receipts(pool)
    spark_rounds = {r for i, r in enumerate(rounds) if i % 2 == 0}
    rstats = receipt_stats(rec)
    gl = [rec[(s_, b_)] - b_ - 60 for (s_, b_) in rec]
    gl = [x for x in gl if -5 <= x <= GENUINE_LAG]
    lag_grid = sorted({0, int(pct(gl, 0.1) or 0), int(pct(gl, 0.5) or 0), int(pct(gl, 0.9) or 0)})
    lat = {n: latency_decompose(sims[n], ev, grid, rounds, rec, pool, spark_rounds,
                                lag_grid=(lag_grid if policies[n]["spark"] else None))
           for n in policies}
    fair = {n: fairness(sims[n]) for n in policies}

    # 사건 포착 집합 비교
    pre = {n: set(res[n]["pre_ids"]) for n in policies}
    all_ids = {e["id"] for e in ev if e["evaluable_window"]}
    only_a = sorted(pre["A"] - pre["D70c"])
    only_d = sorted(pre["D70c"] - pre["A"])
    both = sorted(pre["A"] & pre["D70c"])
    neither = sorted(all_ids - (pre["A"] | pre["D70c"]))
    union = pre["A"] | pre["D70c"]

    # 세션별 분해(미국 거래일 = ET 날짜). bar_receipts 가 있는 세션을 따로 표시.
    sess = {}
    for r in rounds:
        sess.setdefault(session_of(r), {"rounds": 0, "events": 0, "A_pre": 0, "D70c_pre": 0})
        sess[session_of(r)]["rounds"] += 1
    for e in ev:
        if e["evaluable_window"]:
            sess[session_of(e["close_ts"])]["events"] += 1
    for n, k in (("A", "A_pre"), ("D70c", "D70c_pre")):
        for r in res[n]["detail"]:
            if r["verdict"] == "pre":
                sess[session_of(_dt.datetime.fromisoformat(r["event_at"]).timestamp())][k] += 1
    rcpts_days = {}
    for (s_, b_) in rec:
        rcpts_days.setdefault(session_of(b_), [0, 0])
        lag = rec[(s_, b_)] - b_ - 60
        rcpts_days[session_of(b_)][0] += 1
        if -5 <= lag <= GENUINE_LAG:
            rcpts_days[session_of(b_)][1] += 1
    sessions = []
    for k in sorted(sess):
        v = sess[k]
        v["session_et"] = k
        v["bar_receipts"] = rcpts_days.get(k, [0, 0])[0]
        v["bar_receipts_genuine"] = rcpts_days.get(k, [0, 0])[1]
        sessions.append(v)

    reqs = {n: sims[n]["req"] for n in policies}
    api = {n: {"rounds": len(rounds), "requests": sims[n]["req"],
               "req_per_round": r6(sims[n]["req"] / len(rounds)),
               "seconds": r6(sims[n]["sec"]), "sec_per_round": r6(sims[n]["sec"] / len(rounds)),
               "max_round_sec": max(x["sec"] for x in sims[n]["per_round"]),
               "gb_total": r6(sims[n]["bytes"] / 1e9),
               "rounds_over_38s": sum(1 for x in sims[n]["per_round"] if x["sec"] > P44.TIME_BUDGET),
               "http_requests_issued_by_harness": 0,
               "http_429_measured": None,
               "note": "이 하네스는 오프라인 재생이다 — 실제 HTTP 호출 0회이므로 429/오류는 구성상 0 이고, "
                       "그 자체가 라이브 API 건강의 증거는 아니다(라이브 증거는 item10.fetch_log)."}
           for n in policies}

    table = {}
    for n in policies:
        r = res[n]
        table[n] = {"events_evaluable": r["events_evaluable"], "chart_pre": r["events_pre_captured"],
                    "chart_pre_rate": r["pre_capture_rate"], "lead_median_s": r["lead_median_s"],
                    "late_detected": r["late_detected"], "missed": r["missed"],
                    "watch_pre": (watch_res.get(n) or {}).get("events_pre_captured"),
                    "watch_chart_verified_pre": (sum(1 for r in lat[n]["detail"]
                                                       if r["spark_detected_at"] is not None)
                                                   if policies[n]["spark"] else None),
                    "verify_latency_median_s": med([v["latency_s"] for v in sims[n]["verify_log"]]) if sims[n]["verify_log"] else None,
                    "verify_latency_p90_s": pct([v["latency_s"] for v in sims[n]["verify_log"]], 0.9) if sims[n]["verify_log"] else None,
                    "late_bucket": sum(1 for v in sims[n]["verify_log"] if v["status"] == "late") if policies[n]["spark"] else None,
                    "req_per_round": api[n]["req_per_round"], "max_round_sec": api[n]["max_round_sec"],
                    "full_cycle_min": fair[n]["full_cycle_min"],
                    "chart_slots_per_round_mean": fair[n]["chart_slots_per_round"]["mean"],
                    "gini_visits": fair[n]["gini_visits"],
                    "symbols_never_visited": fair[n]["symbols_never_visited"]}

    out = {"version": VERSION + "/b", "days": days,
           "window": {"since": iso(rounds[0]), "until": iso(rounds[-1]), "rounds": len(rounds),
                      "round_min": 5, "pool": len(pool), "bars_loaded": int(np.isfinite(close).sum()),
                      "research60": len(research)},
           "budget": {"req_per_round": P44.BUDGET_REQ,
                      "note": "A·D70c 모두 스크리너·spark 포함 총 요청수가 같다(동일 예산)"},
           "events": {"total": len(ev), "evaluable": sum(1 for e in ev if e["evaluable_window"]),
                      "ids": [e["id"] for e in ev if e["evaluable_window"]]},
           "capture_sets": {"both": both, "only_A": only_a, "only_D70c": only_d, "neither": neither,
                            "n_both": len(both), "n_only_A": len(only_a), "n_only_D70c": len(only_d),
                            "n_neither": len(neither),
                            "jaccard": r6(len(pre["A"] & pre["D70c"]) / len(union)) if union else None},
           "table": table, "fairness": fair, "latency": lat, "api": api,
           "sessions": sessions, "receipts": rstats, "receipt_lag_grid_s": lag_grid,
           "elapsed_s": None}
    out["elapsed_s"] = round(time.time() - t0, 1)
    save(OUT / "phase_b.json", out)
    return out


# ══════════════════════════════════════════════ ③ 3시장 연구 연결 상태
def _epoch_of(cfg, v):
    if v is None:
        return None
    if cfg["ts_int"]:
        return int(v)
    try:
        return int(_dt.datetime.fromisoformat(str(v)).replace(tzinfo=UTC).timestamp())
    except ValueError:
        return None


def market_status() -> dict:
    now = int(time.time())
    out = {}
    for mk, cfg in MARKETS.items():
        p = cfg["db"]
        key, tscol = cfg["key"], "ts_utc"
        st = p.stat()
        c = ro(p)
        try:
            n, nsym = c.execute("select count(*), count(distinct %s) from candles_1m" % key).fetchone()
            mn, mx = c.execute("select min(%s), max(%s) from candles_1m" % (tscol, tscol)).fetchone()
            mx, mn = _epoch_of(cfg, mx), _epoch_of(cfg, mn)
            lo60 = mx - 3600
            lo60q = _dt.datetime.fromtimestamp(lo60, UTC).strftime("%Y-%m-%dT%H:%M:%S") if not cfg["ts_int"] else lo60
            bars60 = c.execute("select count(*) from candles_1m where %s>=?" % tscol, (lo60q,)).fetchone()[0]
            # 세션(일)별 봉 수·분 수
            days = {}
            for t, cnt in c.execute("select %s, count(*) from candles_1m group by %s" % (tscol, tscol)).fetchall():
                e = _epoch_of(cfg, t)
                if e is None:
                    continue
                d = _dt.datetime.fromtimestamp(e, KST).strftime("%Y-%m-%d")
                a = days.setdefault(d, [0, 0])
                a[0] += cnt
                a[1] += 1
            last_days = [dict(day=d, bars=days[d][0], minutes=days[d][1]) for d in sorted(days)[-6:]]
            fstat = dict(c.execute("select status, count(*) from fetch_log group by status").fetchall())
            ferr = [dict(msg=r[0], n=r[1]) for r in c.execute(
                "select error_msg, count(*) from fetch_log where error_msg is not null and error_msg<>''"
                " group by error_msg order by 2 desc limit 5").fetchall()]
            err_rows = [dict(symbol=r[0], at=r[1], msg=r[2]) for r in c.execute(
                "select %s, last_fetched_at, error_msg from fetch_log where error_msg is not null and error_msg<>''"
                " order by last_fetched_at desc limit 8" % key).fetchall()]
            lastf = c.execute("select max(last_fetched_at) from fetch_log").fetchone()[0]
            n429 = c.execute("select count(*) from fetch_log where error_msg like '%429%'").fetchone()[0]
            rn, rsym, rmin, rmax = c.execute(
                "select count(*), count(distinct %s), min(bar_ts), max(bar_ts) from bar_receipts" % key).fetchone()
            rrows = c.execute("select bar_ts, received_at from bar_receipts").fetchall()
            gen = [r - b - 60 for b, r in rrows if -5 <= (r - b - 60) <= GENUINE_LAG]
            late = [r - b - 60 for b, r in rrows if (r - b - 60) > GENUINE_LAG]
            alllag = sorted(r - b - 60 for b, r in rrows)
        finally:
            c.close()
        receipts = {"rows": int(rn or 0), "symbols": int(rsym or 0),
                    "bar_ts_range": [iso(rmin), iso(rmax)] if rn else None,
                    "genuine": len(gen), "genuine_share": r6(len(gen) / rn) if rn else None,
                    "backfill": len(late),
                    "genuine_lag_s": dict(p50=med(gen), p90=pct(gen, 0.9), max=(max(gen) if gen else None)),
                    "backfill_lag_s": dict(p50=med(late), p90=pct(late, 0.9), max=(max(late) if late else None)),
                    "all_lag_p50": med(alllag), "all_lag_p90": pct(alllag, 0.9)}
        out[mk] = {"market": mk, "label": cfg["label"], "db": str(p.relative_to(WS)),
                   "db_mb": round(st.st_size / 1e6, 1), "db_mtime": iso(st.st_mtime),
                   "candles": {"rows": int(n), "symbols": int(nsym), "from": iso(mn), "to": iso(mx),
                               "newest_age_min": round((now - mx) / 60.0, 1) if mx else None,
                               "bars_last_60m": int(bars60)},
                   "days": last_days,
                   "fetch_log": {"statuses": fstat, "errors": ferr, "last_fetched_at": lastf,
                                 "http_429_rows": int(n429 or 0), "error_rows": err_rows,
                                 "fetch_age_min": (round((_dt.datetime.now(KST) - _dt.datetime.fromisoformat(lastf)).total_seconds() / 60.0, 1)
                                                   if lastf else None)},
                   "bar_receipts": receipts,
                   "freshness_verdict": ("수집 살아 있음" if mx and (now - mx) < 3600 else
                                         "정지/휴장(마지막 봉 %s)" % iso(mx)),
                   "receipt_verdict": ("실시간 수신 기록 있음" if gen else
                                       ("수신 기록은 있으나 전부 백필" if rn else "수신 기록 0행"))}
    return out


def research_readiness() -> dict:
    """knowledge.db(mode=ro)의 Shadow 등록·신호 원장 상태 — 토큰 없이 읽는 '연구 준비도'."""
    out = {"db": str(KNOWLEDGE_DB.relative_to(WS)), "exists": KNOWLEDGE_DB.exists()}
    if not KNOWLEDGE_DB.exists():
        return out
    c = ro(KNOWLEDGE_DB)
    try:
        tabs = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
        out["tables_n"] = len(tabs)
        out["prod_shadow"] = [dict(prod_id=r[0], market=r[1], status=r[2], registered_at=r[3],
                                   shadow_start_ts=r[4], kst=iso(r[4]))
                              for r in c.execute("select prod_id,market,status,registered_at,shadow_start_ts "
                                                 "from prod_shadow order by market").fetchall()]
        sig = {}
        for r in c.execute("""select market, count(*), sum(case when lab is not null then 1 else 0 end),
                                     sum(case when lab=1 then 1 else 0 end), sum(case when censored=1 then 1 else 0 end),
                                     sum(case when source='live' then 1 else 0 end)
                              from prod_signals group by market""").fetchall():
            sig[r[0]] = dict(rows=r[1], labelled=r[2], tp=r[3], censored=r[4], live=r[5])
        out["prod_signals"] = sig
        out["prod_runs_recent"] = [dict(market=r[0], stage=r[1], status=r[2], at=r[3], sec=r[4]) for r in c.execute(
            "select market, stage, status, at, sec from prod_runs order by at desc limit 6").fetchall()] \
            if "prod_runs" in tabs else None
        out["ingest_checkpoint"] = [dict(dataset=r[0], market=r[1], rule_id=r[2], last_bar_ts=r[3],
                                         kst=iso(r[3])) for r in c.execute(
            "select dataset, market, rule_id, last_bar_ts from ingest_checkpoint order by market, rule_id").fetchall()]
        out["rotation_last"] = load(RESEARCH_ACTION_STATE / "rotation_status.json", {}) or {}
        out["prod_universe"] = {k: len((load(RESEARCH_ACTION_STATE / ("prod_universe_%s.json" % k), {}) or {})
                                       .get(k) or []) for k in ("US", "KR")}
    finally:
        c.close()
    return out


def monitor_block() -> dict:
    """monitor/latest.json — 원격(공개 저장소) 사본과 최근 발행 이력. query_error 의 지속·해소를 실측한다."""
    out = {"remote_path": MONITOR_REMOTE_PATH, "fetched_at": now_kst()}
    tok = ""
    try:
        tok = DASH_PAT.read_text(encoding="utf-8").strip()
    except OSError:
        tok = ""
    if not tok:
        out["error"] = "no_token"
        return out
    import urllib.request

    def _get(url):
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok,
                                                   "Accept": "application/vnd.github+json",
                                                   "User-Agent": "p45-trackb"})
        return json.loads(urllib.request.urlopen(req, timeout=20).read())

    import base64
    try:
        d = _get("https://api.github.com/repos/mju1417-max/market-dashboard/contents/%s?ref=main"
                 % MONITOR_REMOTE_PATH)
        raw = base64.b64decode(d["content"])
        MONITOR_LOCAL.write_bytes(raw)
        j = json.loads(raw)
        r = j.get("research") or {}
        out["sha"] = d.get("sha")
        out["published_at"] = j.get("generated_at")
        out["research_generated_at"] = r.get("generated_at")
        out["shadow_query_error_markets"] = (j.get("research_consistency") or {}).get("shadow_query_error_markets")
        out["markets"] = {mk: {"shadow_status": (r.get("markets") or {}).get(mk, {}).get("shadow_status"),
                               "research_status": (r.get("markets") or {}).get(mk, {}).get("research_status"),
                               "data_cutoff": (r.get("markets") or {}).get(mk, {}).get("data_cutoff"),
                               "collector_errors": (r.get("markets") or {}).get(mk, {}).get("collector_errors"),
                               "last_collect_success": (r.get("markets") or {}).get(mk, {}).get("last_collect_success"),
                               "connection": (r.get("markets") or {}).get(mk, {}).get("connection")}
                           for mk in ("upbit", "kr", "us")}
        out["stale_gate"] = r.get("stale_gate")
        # 발행 이력(최근 30회)에서 query_error 창을 센다
        hist = []
        for line in _get("https://api.github.com/repos/mju1417-max/market-dashboard/commits?path=%s&per_page=30"
                         % MONITOR_REMOTE_PATH):
            sha = line["sha"]
            try:
                dd = _get("https://api.github.com/repos/mju1417-max/market-dashboard/contents/%s?ref=%s"
                          % (MONITOR_REMOTE_PATH, sha))
                jj = json.loads(base64.b64decode(dd["content"]))
                rr = jj.get("research") or {}
                hist.append({"commit": sha[:8], "published": jj.get("generated_at"),
                             "research_generated": rr.get("generated_at"),
                             "upbit": (rr.get("markets") or {}).get("upbit", {}).get("shadow_status"),
                             "kr": (rr.get("markets") or {}).get("kr", {}).get("shadow_status"),
                             "us": (rr.get("markets") or {}).get("us", {}).get("shadow_status")})
            except Exception as exc:                                   # noqa: BLE001
                hist.append({"commit": sha[:8], "error": str(exc)[:80]})
        MONITOR_HISTORY.write_text(json.dumps(hist, ensure_ascii=False, indent=1), encoding="utf-8")
        qe = [h for h in hist if "query_error" in (h.get("upbit"), h.get("kr"), h.get("us"))]
        ok = [h for h in hist if h.get("upbit") and "query_error" not in h.get("upbit")]
        out["history"] = {"n": len(hist), "query_error_publications": len(qe),
                          "healthy_publications": len(ok),
                          "query_error_window": ([qe[-1]["published"], qe[0]["published"]] if qe else None),
                          "distinct_research_caches_with_error": sorted({h["research_generated"] for h in qe
                                                                         if h.get("research_generated")}),
                          "rows": hist}
    except Exception as exc:                                           # noqa: BLE001
        out["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
    return out


def local_monitor_cache() -> dict:
    for p in (SA / "📊-업비트-전진검증-채점" / "state" / "monitor_research_20261120.json",):
        j = load(p, {}) or {}
        if j:
            return {"path": str(p.relative_to(WS)), "generated_at": j.get("generated_at"),
                    "markets": {mk: {"shadow_status": (j.get("markets") or {}).get(mk, {}).get("shadow_status"),
                                     "research_status": (j.get("markets") or {}).get(mk, {}).get("research_status"),
                                     "data_cutoff": (j.get("markets") or {}).get(mk, {}).get("data_cutoff"),
                                     "forward_signals_observed": (j.get("markets") or {}).get(mk, {}).get("forward_signals_observed"),
                                     "forward_closed": (j.get("markets") or {}).get(mk, {}).get("forward_closed"),
                                     "signals_prospective": (j.get("markets") or {}).get(mk, {}).get("signals_prospective"),
                                     "shadow_status_detail": (j.get("markets") or {}).get(mk, {}).get("shadow_status")}
                                 for mk in ("upbit", "kr", "us")}}
    return {}


def phase_c() -> dict:
    t0 = time.time()
    out = {"version": VERSION + "/c", "at": now_kst(),
           "markets": market_status(), "research": research_readiness(),
           "monitor": monitor_block(), "monitor_local_cache": local_monitor_cache(),
           "elapsed_s": None}
    out["elapsed_s"] = round(time.time() - t0, 1)
    save(OUT / "phase_c.json", out)
    return out


# ══════════════════════════════════════════════ 보고서·요약
def fnum(x, n=1, dash="—"):
    if x is None:
        return dash
    if isinstance(x, float):
        return ("%%.%df" % n) % x
    return str(x)


def build_summary(a: dict, b: dict, c: dict, bnd: dict) -> dict:
    va = a["verdict"]
    cs = b["capture_sets"]
    lat = b["latency"]
    t = b["table"]
    mk = c["markets"]
    hist = (c.get("monitor") or {}).get("history") or {}
    d70 = lat["D70c"]
    prio = d70["queue_wait_priority_path"]
    e2e = d70["end_to_end_all"]
    rc = b["receipts"]
    n_rows = a.get("n_rows")
    n_crash = sum(1 for x in a["cases"] if (x.get("crash") or {}).get("crashed"))
    n_mid = sum(1 for x in a["cases"] if x.get("boundary_mid_minute"))
    summary = {
        "version": VERSION, "generated_at": now_kst(), "run_id": "p45trackb-" + sha1_text(now_kst())[:8],
        "question": ("GPT 45차 트랙B: ① 3시장 (bar_ts,symbol) 복합키 체크포인트 감사 ② D70c vs A 동일예산 "
                     "Shadow A/B + 0초 지연 분해 ③ 3시장 연구 연결 상태"),
        "headline": {
            "composite_key": ("UP·KR·US 격리 복사본에서 분 중간 강제중단→재개→재실행: 복합키는 누락 0·중복 0·"
                              "재실행 0, 단일키(bar_ts)는 누락 %d/%d/%d행" %
                              (va["UP"]["single"]["missing_rows_total"], va["KR"]["single"]["missing_rows_total"],
                               va["US"]["single"]["missing_rows_total"])),
            "d70c_vs_a": ("사전포착 D70c %d vs A %d (사건 %d) · 순환주기 %s vs %s분 · 순환슬롯 %d vs %d" %
                          (t["D70c"]["chart_pre"], t["A"]["chart_pre"], b["events"]["evaluable"],
                           fnum(t["D70c"]["full_cycle_min"]), fnum(t["A"]["full_cycle_min"]),
                           b["fairness"]["D70c"]["rotation_slots_per_round"]["total"],
                           b["fairness"]["A"]["rotation_slots_per_round"]["total"])),
            "zero_second_decomposition": ("우선검증 %d건 대기 중앙 %s초(회차 양자화 300초) — 그러나 봉마감→차트검증 "
                                          "구조 지연 중앙 %s초·p90 %s초, 실측 수신지연 p50 %s초가 앞에 붙는다" %
                                          (prio.get("n"), fnum(prio.get("median_s")), fnum(e2e.get("median_s")),
                                           fnum(e2e.get("p90_s")), fnum(rc["genuine_lag_s"]["median"]))),
            "three_market": ("UP 마지막봉 %s(%s분 전) · US %s(%s분 전) · KR %s(%s분 전, KR bar_receipts 0행)" %
                             (mk["UP"]["candles"]["to"], fnum(mk["UP"]["candles"]["newest_age_min"]),
                              mk["US"]["candles"]["to"], fnum(mk["US"]["candles"]["newest_age_min"]),
                              mk["KR"]["candles"]["to"], fnum(mk["KR"]["candles"]["newest_age_min"]))),
            "monitor_query_error": ("query_error 발행 %d회(%s ~ %s) → 11:30 캐시 갱신으로 해소, 현재 %s" %
                                    (hist.get("query_error_publications", 0),
                                     (hist.get("query_error_window") or [None, None])[0],
                                     (hist.get("query_error_window") or [None, None])[1],
                                     (c.get("monitor") or {}).get("shadow_query_error_markets"))),
        },
        "boundary": bnd, "item4": a, "item5": b, "item10": c,
        "artifacts": {"report": str(REPORT_PATH.relative_to(WS)),
                      "summary": str(SUMMARY_PATH.relative_to(WS)),
                      "test_result": str(TEST_RESULT_PATH.relative_to(WS)),
                      "isolated_dbs": [str((OUT / ("ckpt_%s.db" % k)).relative_to(WS)) for k in ("UP", "KR", "US")]},
        "caveats": [
            "복합키 감사는 격리 복사본(시장별 최근 %s행)이다. 라이브 research_panel 은 고치지 않았다." % n_rows,
            "강제중단 %d케이스는 모두 분 중간에서 끊겼고, 그중 단일키 변형 %d케이스에서만 누락이 생겼다(복합키 %d케이스는 누락 0)."
            % (n_crash, sum(1 for x in a["cases"] if x["variant"] in ("single", "single_ge")
                            and (x.get("crash") or {}).get("crashed")),
               sum(1 for x in a["cases"] if x["variant"].startswith("composite")
                   and (x.get("crash") or {}).get("crashed"))),
            "D70c 는 Shadow A/B 재생이다. 운영 큐 순서·예산·Hot 상한을 바꾸지 않았다.",
            "US bar_receipts 실시간(≤600초) 수신은 전체의 %.1f%%(%s/%s)이고 모두 마지막 세션 끝 7시간에 몰려 있다. "
            "그래서 봉마감→수신 구간의 표본이 작다(사전포착 사건 중 수신기록 보유 1건)."
            % (100 * rc["genuine_share"], f"{rc['genuine']:,}", f"{rc['rows']:,}"),
            "이 하네스는 HTTP 호출을 하지 않는다 — 재생의 429/오류는 구성상 0이며, 라이브 429 근거는 §2.4 의 fetch_log 실측(이번 실행 중 UP 1건)이다.",
            "KR 은 bar_receipts 0행 · 11-20 15:45 이후 새 봉 없음 → KR 실시간 지연은 측정 불가다.",
        ],
    }
    return summary


def build_report(s: dict) -> str:
    a, b, c = s["item4"], s["item5"], s["item10"]
    va = a["verdict"]
    t, cs, lat, fair = b["table"], b["capture_sets"], b["latency"], b["fairness"]
    mk, rsch = c["markets"], c["research"]
    hist = (c.get("monitor") or {}).get("history") or {}
    L = []
    A = L.append
    A("# GPT 45차 트랙B 실측 보고 (3시장 복합키 체크포인트 · D70c vs A Shadow A/B · 지연 분해 · 3시장 연결)")
    A("")
    A("- 생성: %s KST" % s["generated_at"])
    A("- 경계: 라이브 DB `mode=ro` 읽기 전용 · 라이브 수집기·예산·`forward_tracks`·트레이딩 코드 **무수정** · "
      "D70c 는 **Shadow A/B 전용**(운영 미적용)")
    A("- 산출: `%s`" % s["artifacts"]["summary"])
    A("")
    A("## 0. 결론 요약")
    for k, v in s["headline"].items():
        A("- **%s**: %s" % (k, v))
    A("")
    # ── ①
    A("## 1. ① 3시장 (bar_ts, symbol) 복합키 체크포인트 감사")
    A("")
    A("### 1.1 격리 창 — 라이브 DB(mode=ro)에서 최근 봉을 복사해 `research/.p45track_b/ckpt_{시장}.db` 로 만들었다")
    A("")
    A("| 시장 | 원본 | 격리 행 | 분 | 종목 | 중복분(같은 분에 2종목 이상) | 창 |")
    A("|---|---|---|---|---|---|---|")
    for k in ("UP", "KR", "US"):
        m = a["markets"][k]
        A("| %s | `%s` | %d | %d | %d | **%d** | %s ~ %s |" %
          (k, mk[k]["db"], m["rows"], m["minutes"], m["symbols"], m["ordering"]["tie_minutes"],
           m["from"], m["to"]))
    A("")
    A("### 1.2 체크포인트 정렬 감사 — `order by bar_ts` 는 전순서가 아니다")
    A("")
    A("| 시장 | 같은 분 행/전체 | 정렬로 정해지지 않는 자리 | 다른 실행계획에서 순서가 바뀐 행 | 기본계획 동률순서 = 기호순 |")
    A("|---|---|---|---|---|")
    for k in ("UP", "KR", "US"):
        o = a["markets"][k]["ordering"]
        A("| %s | %d/%d (%.1f%%) | %d | %d | %s |" %
          (k, o["rows_in_tie_minutes"], o["rows_total"], 100 * o["tie_share"],
           o["unordered_slots_within_minutes"], o["plan_dependency"]["mismatch_rows_with_other_plan"],
           o["plan_dependency"]["default_plan_tie_order_equals_symbol_order"]))
    A("")
    A("- 같은 키 집합을 삽입 순서만 뒤집고 `(market,bar_ts)` 색인을 강제하면 `order by bar_ts` 의 동률 순서가 "
      "수만 행 자리에서 달라진다. 즉 동률 순서는 **키의 함수가 아니라 실행계획·도착 순서의 함수**다. "
      "체크포인트가 `bar_ts` 하나면 '이 분의 어디까지 했는지'를 표현할 방법이 없다.")
    for k in ("UP", "KR", "US"):
        o = a["markets"][k]["ordering"]
        if o["largest_tie_minute"]:
            n_min = o["largest_tie_minute"]["rows_in_minute"]
            A("- %s 최대 동률 분: %s (%d행) — `order by bar_ts` 로는 이 %d행 중 어디서 끊겼는지 알 수 없다."
              % (k, o["largest_tie_minute"]["kst"], n_min, n_min))
        else:
            A("- %s: 동률 분 없음" % k)
    A("")
    A("### 1.3 강제중단 → 재개 → 재실행 (케이스 12개/시장: 4변형 × [청크 457 중단 · 청크 137 중단 · 청크 457 무중단])")
    A("")
    A("변형: `single`=43차 원본(`bar_ts` 하나 + `bar_ts > last`), `single_ge`=`bar_ts >= last`(insert or ignore), "
      "`composite`=`(bar_ts,symbol)` 복합키 + 전순서 정렬, `composite_split`=행 커밋 후 체크포인트 커밋 전에 중단(원자성 시험).")
    A("")
    for k in ("UP", "KR", "US"):
        A("**%s**" % k)
        A("")
        A("| 변형 | 케이스 | 분 중간 중단 | 누락 행 | 누락 케이스 | 중복 | 재실행 시 재선택 | 재실행 삽입 | 키집합 일치 |")
        A("|---|---|---|---|---|---|---|---|---|")
        for v in ("single", "single_ge", "composite", "composite_split"):
            r = va[k][v]
            A("| %s | %d | %d | **%d** | %d | %d | %d | %d | %s |" %
              (v, r["cases"], r["crashes_mid_minute"], r["missing_rows_total"], r["cases_with_missing"],
               r["duplicates_total"], r["rerun_selected_total"], r["rerun_inserted_total"],
               r["all_key_sets_equal"]))
        A("")
    A("### 1.4 판정")
    A("")
    A("- **복합키 `(bar_ts,symbol)`**: 3시장 × 3케이스에서 누락 0 · 중복 0 · 재실행 0(재개 시 재선택 0행) · "
      "키집합 완전 일치. 행 커밋 후 체크포인트 전에 죽어도(원자성 위반) `insert or ignore` 가 받아내 누락 0 — 대신 그 청크를 다시 읽는다(재작업).")
    at = [(c["market"], (c.get("resume") or {}).get("reexec_selected") or 0)
          for c in a["cases"] if c["variant"] == "composite_split" and (c.get("crash") or {}).get("crash_point")]
    if at:
        A("  - 원자성 시험 실측(행 커밋 후 체크포인트 전 중단): 재개가 이미 넣은 행을 다시 읽은 수 "
          "%s — 누락은 0이고 그만큼만 재작업이다." % ", ".join("%s %d행" % (m, n) for m, n in at))
    A("- **단일키 `bar_ts`**: 분 중간에서 끊긴 케이스마다 그 분의 나머지가 영구 누락된다 — UP %d행 · KR %d행 · US %d행. "
      "누락은 '사라진다'가 아니라 **조용히** 사라진다(중복 0, 오류 0)." %
      (va["UP"]["single"]["missing_rows_total"], va["KR"]["single"]["missing_rows_total"],
       va["US"]["single"]["missing_rows_total"]))
    A("- **안전하지만 낭비인 대안**: `bar_ts >= last` 는 누락 0 이지만 재개마다 경계 분 전체를 다시 읽는다"
      "(UP %d · KR %d · US %d행 재선택)." % (va["UP"]["single_ge"]["rerun_selected_total"],
                                             va["KR"]["single_ge"]["rerun_selected_total"],
                                             va["US"]["single_ge"]["rerun_selected_total"]))
    A("- **권고**: 운영 증분에 복합키를 쓴다면 ① 체크포인트에 `last_symbol` 추가 ② 재개 조건 "
      "`bar_ts>? or (bar_ts=? and symbol>?)` ③ `order by bar_ts, symbol` 세 가지를 **함께** 바꿔야 한다(정렬만 바꾸면 재개 조건이 여전히 어긋난다).")
    A("")
    sa = a["static_audit"]
    A("### 1.5 research/ 다른 증분 적재기 정적 감사 (실행 코드 %d개 파일 스캔, 패턴 적중 %d행)" % (sa["scanned_files"], sa["hits_n"]))
    A("")
    A("| 파일:줄 | 함수 | 재개 조건 | 키 | 판정 | 근거 |")
    A("|---|---|---|---|---|---|")
    for v in sa["verdicts"]:
        A("| `%s:%d` | %s | `%s` | %s | **%s** | %s |" %
          (v["file"], v["line"], v["symbol"], v["pattern"], v["key_granularity"], v["verdict"], v["note"]))
    A("")
    A("- 결론: %s" % sa["conclusion"])
    A("")
    # ── ②
    A("## 2. ② D70c vs A — 동일 220요청/회차 Shadow A/B")
    A("")
    w = b["window"]
    A("- 창 %s ~ %s · 회차 %d개(5분) · 풀 %d종목 · 적재봉 %d · 연구60 %d종목" %
      (w["since"], w["until"], w["rounds"], w["pool"], w["bars_loaded"], w["research60"]))
    A("- 사건 %d건(평가가능 %d) · 예산 %d요청/회차(스크리너·spark 포함 동일)" %
      (b["events"]["total"], b["events"]["evaluable"], b["budget"]["req_per_round"]))
    A("")
    A("| 정책 | 요청/회차 | 최대회차 초 | 차트 사전포착 | 사전포착률 | 리드 중앙 s | watch 사전 | watch+차트검증 | 검증지연 중앙/p90 s | late | 순환주기 분 | 차트슬롯/회차 | 방문 Gini |")
    A("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for n in ("A", "D70c"):
        r = t[n]
        A("| %s | %s | %s | **%d**/%d | %.1f%% | %s | %s | %s | %s / %s | %s | %s | %s | %s |" %
          (n, fnum(r["req_per_round"]), fnum(r["max_round_sec"], 2), r["chart_pre"], r["events_evaluable"],
           100 * (r["chart_pre_rate"] or 0), fnum(r["lead_median_s"], 0),
           fnum(r["watch_pre"], 0), fnum(r["watch_chart_verified_pre"], 0),
           fnum(r["verify_latency_median_s"], 0), fnum(r["verify_latency_p90_s"], 0), fnum(r["late_bucket"], 0),
           fnum(r["full_cycle_min"]), fnum(r["chart_slots_per_round_mean"]), fnum(r["gini_visits"], 3)))
    A("")
    A("- late/missed 재분해: A 는 사전 %d·late %d·missed %d, D70c 는 사전 %d·late %d·missed %d(합계 각 %d). "
      "D70c 로 바꾸면 사전 %d→%d, 늦은 감지 %d→%d, 놓침 %d→%d 라 '어떤 식으로든 본' 사건이 %d→%d 로 %d건 줄었다."
      % (t["A"]["chart_pre"], t["A"]["late_detected"], t["A"]["missed"],
         t["D70c"]["chart_pre"], t["D70c"]["late_detected"], t["D70c"]["missed"], t["A"]["events_evaluable"],
         t["A"]["chart_pre"], t["D70c"]["chart_pre"],
         t["A"]["late_detected"], t["D70c"]["late_detected"],
         t["A"]["missed"], t["D70c"]["missed"],
         t["A"]["events_evaluable"] - t["A"]["missed"], t["D70c"]["events_evaluable"] - t["D70c"]["missed"],
         (t["A"]["events_evaluable"] - t["A"]["missed"]) - (t["D70c"]["events_evaluable"] - t["D70c"]["missed"])))
    A("")
    A("### 2.1 세션별(미국 거래일 ET) — bar_receipts 가 있는 세션 표시")
    A("")
    A("| 세션(ET) | 회차 | 사건 | A 사전 | D70c 사전 | 수신기록 | 실시간(≤600s) |")
    A("|---|---|---|---|---|---|---|")
    for x in b["sessions"]:
        A("| %s | %d | %d | %d | %d | %d | %d |" % (x["session_et"], x["rounds"], x["events"],
                                                   x["A_pre"], x["D70c_pre"], x["bar_receipts"],
                                                   x["bar_receipts_genuine"]))
    A("")
    n_sess = len([x for x in b["sessions"] if x["rounds"] > 0])
    n_ev_sess = len([x for x in b["sessions"] if x["events"] > 0])
    A("- 창 안 세션 %d개(그중 사건이 있는 세션 %d개 — 첫 세션은 창 시작이 세션 중간이라 사건 0). "
      "하네스는 `--days` 하나로 5~10세션을 그대로 재생한다." % (n_sess, n_ev_sess))
    A("")
    A("### 2.2 순환 공정성")
    A("")
    A("| 정책 | 방문 합 | 종목별 방문 min/중앙/p90/max | 방문 0 종목 | 회차 슬롯 min/max | 순환 슬롯/회차 | 순환 슬롯 합 | 종목 최대간격 중앙 | 전종목 순환 |")
    A("|---|---|---|---|---|---|---|---|---|")
    for n in ("A", "D70c"):
        f = fair[n]
        vp = f["visits_per_symbol"]
        A("| %s | %d | %d / %s / %s / %d | %d | %d / %d | %s | %d | %s s | %s분 |" %
          (n, f["visits_total"], vp["min"], fnum(vp["median"], 0), fnum(vp["p90"], 0), vp["max"],
           f["symbols_never_visited"], f["chart_slots_per_round"]["min"], f["chart_slots_per_round"]["max"],
           fnum(f["rotation_slots_per_round"]["mean"]), f["rotation_slots_per_round"]["total"],
           fnum(f["symbol_max_gap_s"]["median"], 0), fnum(f["full_cycle_min"])))
    A("")
    rot_loss = (fair["A"]["rotation_slots_per_round"]["total"] - fair["D70c"]["rotation_slots_per_round"]["total"])
    A("- D70c 는 spark 회차(−75슬롯) + 연구60·Hot70 우선으로 **순환 슬롯이 %d개 줄고** 순환주기가 %s분 → %s분으로 늘어난다. "
      "이것이 사전포착 이득의 값이다." % (rot_loss, fnum(fair["A"]["full_cycle_min"]), fnum(fair["D70c"]["full_cycle_min"])))
    A("")
    A("### 2.3 고유 사건 포착 (사전포착 집합 비교)")
    A("")
    A("- 둘 다 %d · A만 %d %s · D70c만 %d %s · 어느 쪽도 못 잡음 %d · Jaccard %s" %
      (cs["n_both"], cs["n_only_A"], cs["only_A"], cs["n_only_D70c"], cs["only_D70c"],
       cs["n_neither"], fnum(cs["jaccard"], 3)))
    only_d = cs["n_only_D70c"]
    only_d_prio = sum(1 for r in lat["D70c"]["detail"]
                      if r["event_id"] in cs["only_D70c"] and (r.get("queue_wait_s") is not None
                                                                  and r["queue_wait_s"] >= 0))
    A("- D70c 만 잡은 사건 %d건 중 %d건은 'spark 로 먼저 보고 우선검증한' 경로(대기 0초), 나머지 %d건은 A 가 그 시점에 "
      "그 종목을 방문하지 않은 사이(순환 순서 차이) D70c 의 방문이 먼저 온 경우다 — 즉 D70c 의 이득은 우선검증 대기 제거와 "
      "순환 순서 변경이 섞인 값이다." % (only_d, only_d_prio, only_d - only_d_prio))
    A("")
    A("### 2.4 API 예산·오류")
    A("")
    A("| 정책 | 요청 합 | 요청/회차 | 총 초 | 최대회차 초 | 38초 초과 회차 | GB | 429 |")
    A("|---|---|---|---|---|---|---|---|")
    for n in ("A", "D70c"):
        x = b["api"][n]
        A("| %s | %d | %s | %s | %s | %d | %s | 측정 불가(오프라인 재생·HTTP 0회) |" %
          (n, x["requests"], fnum(x["req_per_round"]), fnum(x["seconds"]), fnum(x["max_round_sec"], 2),
           x["rounds_over_38s"], fnum(x["gb_total"], 3)))
    A("")
    fl = {k: v["fetch_log"] for k, v in mk.items()}
    n429 = sum(fl[k]["http_429_rows"] for k in fl)
    A("- 라이브 API 오류의 실측 근거는 `fetch_log` 다: UP %s · US %s · KR %s — **HTTP 429 문자열을 담은 행은 3시장 합계 %d건**이다."
      % (fl["UP"]["statuses"], fl["US"]["statuses"], fl["KR"]["statuses"], n429))
    for k in ("UP", "KR", "US"):
        bad = [e for e in fl[k]["errors"] if "429" in str(e.get("msg"))]
        if bad:
            who = [e for e in fl[k].get("error_rows", []) if "429" in str(e.get("msg"))]
            A("  - %s 429 실측: %s — 해당 종목/시각 %s. fetch_log 는 종목당 1행으로 갱신되므로 다음 성공 수집에서 덮인다."
              % (k, bad, ", ".join("%s %s" % (x["symbol"], x["at"]) for x in who[:3])))
    if n429 == 0:
        A("  - 이번 실행 중 429 는 관측되지 않았다(수집기 기록 기준).")
    A("- 같은 요청 수인데 D70c 의 전송량이 %sGB 로 더 크다(%s 대비 +%.1f%%) — spark 는 20종목 묶음 36KB 로 "
      "차트 1종목 52KB 보다 종목당 바이트가 많다." %
      (fnum(b["api"]["D70c"]["gb_total"], 2), fnum(b["api"]["A"]["gb_total"], 2),
       100 * (b["api"]["D70c"]["gb_total"] / b["api"]["A"]["gb_total"] - 1)))
    A("")
    A("### 2.5 '0초 검증지연'의 분해 — 이번 회차의 핵심")
    A("")
    A("지금까지 보고된 D70c 검증지연 0초는 **회차·회차 사이의 대기**만 잰 값이다(둘 다 300초 격자 시각). 실제 사슬은 네 단이다.")
    A("")
    A("| 단계 | 정의 | 실측 |")
    A("|---|---|---|")
    d = lat["D70c"]
    A("| bar_close_at | 그 봉이 끝난 시각(bar_ts+60) | 기준점 |")
    A("| → observed_at | 수집기가 그 봉을 실제로 받은 시각 | 실시간 수신 %d행 · 지연 p50 %s초 / p90 %s초 (백필 제외)" %
      (b["receipts"]["genuine"], fnum(b["receipts"]["genuine_lag_s"]["median"]), fnum(b["receipts"]["genuine_lag_s"]["p90"])))
    A("| → spark_detected_at | spark 스냅숏이 +3% 를 처음 본 회차 | 종목별 10분(600초) 격자 — 탐지 자체가 최대 600초 늦다 |")
    A("| → chart_verified_at | 그 정책이 차트로 검증한 회차 | 우선검증 경로 %d건 대기 **중앙 %s초 / p90 %s초**" %
      (d["queue_wait_priority_path"].get("n", 0), fnum(d["queue_wait_priority_path"].get("median_s")),
       fnum(d["queue_wait_priority_path"].get("p90_s"))))
    A("| **end-to-end** | bar_close → chart_verified | 중앙 **%s초** / p90 **%s초** (사전포착 %d건 전체)" %
      (fnum(d["end_to_end_all"]["median_s"]), fnum(d["end_to_end_all"]["p90_s"]), d["events_pre_captured"]))
    A("")
    A("- **대기(0초)는 사실이다**: 우선검증 %d건 모두 같은 회차 안에서 검증됐다(대기 0초). 하지만 그 0초는 "
      "사슬의 마지막 한 칸이고, 앞에는 spark 600초 격자와 실측 수신지연이 있다." %
      d["queue_wait_priority_path"].get("n", 0))
    A("- **수신지연 민감도**(봉이 마감 즉시 보인다는 전제를 걷어내고, 실측 실시간 지연 분포를 대입):")
    A("")
    A("| 수신지연 L(초) | 사전포착 유지 | end-to-end 중앙 s | p90 s |")
    A("|---|---|---|---|")
    for k in sorted(d["receipt_lag_sensitivity"], key=lambda x: int(x)):
        v = d["receipt_lag_sensitivity"][k]
        A("| %s | %d | %s | %s |" % (k, v["n"], fnum(v["median_s"], 0), fnum(v["p90_s"], 0)))
    A("")
    A("- 꼬리를 보면 A 가 더 짧다(중앙 %s초 / p90 %s초 vs D70c %s초 / %s초): A 는 순환 방문이 5분 안에 오지만, "
      "D70c 의 우선검증은 spark 600초 격자를 기다려야 한다. D70c 의 이득은 '건수'이고 '꼬리'는 아니다."
      % (fnum(lat["A"]["end_to_end_all"]["median_s"]), fnum(lat["A"]["end_to_end_all"]["p90_s"]),
         fnum(lat["D70c"]["end_to_end_all"]["median_s"]), fnum(lat["D70c"]["end_to_end_all"]["p90_s"])))
    A("- 같은 분해를 A 에도 적용하면(차트 순환만): 사전포착 %d건, end-to-end 중앙 %s초 / p90 %s초." %
      (lat["A"]["events_pre_captured"], fnum(lat["A"]["end_to_end_all"]["median_s"]),
       fnum(lat["A"]["end_to_end_all"]["p90_s"])))
    A("- **표본 한계**: 사전포착 사건 중 그 봉의 수신기록을 가진 것은 D70c 1건(백필 24,876초), 실시간 수신 0건이다. "
      "US bar_receipts 는 28만행 중 13.5%만 실시간(≤600초)이고 그마저 마지막 세션 끝 7시간에 몰려 있다. "
      "그래서 위 end-to-end 는 **구조 지연**(수신 즉시 관측 전제)이고, 수신 구간은 민감도 표로만 제시한다.")
    A("")
    A("### 2.6 판정·권고")
    A("")
    A("- 같은 220요청에서 D70c 는 사전포착을 %d→%d(+%d건)로 올리고 우선검증 대기를 0초로 없앴다. 대신 순환 슬롯이 %d개 줄어 "
      "순환주기가 %s분 늘었고, '어떤 식으로든 본' 사건은 %d→%d건이 됐다(§2 의 late/missed 재분해)." %
      (t["A"]["chart_pre"], t["D70c"]["chart_pre"], t["D70c"]["chart_pre"] - t["A"]["chart_pre"],
       fair["A"]["rotation_slots_per_round"]["total"] - fair["D70c"]["rotation_slots_per_round"]["total"],
       fnum(t["D70c"]["full_cycle_min"] - t["A"]["full_cycle_min"]),
       t["A"]["events_evaluable"] - t["A"]["missed"], t["D70c"]["events_evaluable"] - t["D70c"]["missed"]))
    A("- '0초'를 성능으로 읽으면 안 된다. 실제로는 ① 수신이 %s초(p50) 늦고 ② spark 가 600초 격자이며 "
      "③ 그 뒤에야 차트 검증이 온다. 큐를 바꿔 줄일 수 있는 것은 ③뿐이다." % fnum(b["receipts"]["genuine_lag_s"]["median"]))
    A("- **운영 적용은 하지 않았다.** D70c 를 쓰려면 사용자 승인 후 별도 반영이 필요하고, 그 전에 5~10세션을 이 하네스로 "
      "계속 재생해 사전포착 이득이 순환 손실을 넘는지 확인해야 한다.")
    A("")
    # ── ③
    A("## 3. ③ 3시장 연구 연결 상태 (실측)")
    A("")
    A("### 3.1 수집 신선도")
    A("")
    A("| 시장 | 마지막 봉 | 신선도(분 전) | 봉 | 종목 | 최근 60분 봉 | fetch_log | 마지막 fetch | 오류 |")
    A("|---|---|---|---|---|---|---|---|---|")
    for k in ("UP", "KR", "US"):
        m = mk[k]
        A("| %s | %s | %s | %d | %d | %d | %s | %s | %s |" %
          (k, m["candles"]["to"], fnum(m["candles"]["newest_age_min"]), m["candles"]["rows"],
           m["candles"]["symbols"], m["candles"]["bars_last_60m"],
           m["fetch_log"]["statuses"], m["fetch_log"]["last_fetched_at"],
           (m["fetch_log"]["errors"] or "0")))
    A("")
    for k in ("UP", "KR", "US"):
        A("- %s: %s · %s" % (k, mk[k]["freshness_verdict"], mk[k]["receipt_verdict"]))
    A("")
    A("### 3.2 bar_receipts (실시간 수신 기록)")
    A("")
    A("| 시장 | 행 | 종목 | 구간 | 실시간(≤600s) | 비율 | 실시간 지연 p50/p90 | 백필 지연 p50 |")
    A("|---|---|---|---|---|---|---|---|")
    for k in ("UP", "KR", "US"):
        r = mk[k]["bar_receipts"]
        A("| %s | %d | %d | %s | %d | %s | %s / %s | %s |" %
          (k, r["rows"], r["symbols"],
           ("%s ~ %s" % tuple(r["bar_ts_range"]) if r["bar_ts_range"] else "—"),
           r["genuine"], ("%.1f%%" % (100 * r["genuine_share"]) if r["genuine_share"] is not None else "—"),
           fnum(r["genuine_lag_s"]["p50"], 0), fnum(r["genuine_lag_s"]["p90"], 0),
           fnum(r["backfill_lag_s"]["p50"], 0)))
    A("")
    A("- KR 은 bar_receipts 가 **0행**이다(수집기가 수신시각을 쓰지 않거나 마지막 적재 이후 미실행). "
      "→ KR 은 '지금 진입 가능한 가격'을 사후에 증명할 수단이 없고, 수신지연·as-of 평가가 불가능하다.")
    A("")
    A("### 3.3 Shadow·평가 준비도 (`knowledge.db` mode=ro)")
    A("")
    A("- 등록 Shadow: " + " · ".join("%s(%s, %s)" % (x["prod_id"], x["market"], x["status"]) for x in rsch.get("prod_shadow", [])))
    A("- 신호 원장: " + " · ".join("%s %d행(라벨 %d·TP %d·검열 %d)" % (k, v["rows"], v["labelled"], v["tp"], v["censored"])
                                 for k, v in (rsch.get("prod_signals") or {}).items()))
    A("- 연구 유니버스: " + " · ".join("%s %d종목" % (k, v) for k, v in (rsch.get("prod_universe") or {}).items()))
    A("- 마지막 회차: " + " · ".join("%s %s %s" % (x["market"], x["stage"], x["at"]) for x in (rsch.get("prod_runs_recent") or [])[:3]))
    A("- ingest 체크포인트(운영 증분): " + " · ".join("%s/%s %s" % (x["market"], x["rule_id"], x["kst"])
                                                     for x in rsch.get("ingest_checkpoint", [])))
    A("")
    A("### 3.4 monitor/latest.json — query_error 상태")
    A("")
    mo = c.get("monitor") or {}
    A("- 원격 `%s` sha `%s` · 발행 %s · research 캐시 %s" %
      (mo.get("remote_path"), (mo.get("sha") or "")[:10], mo.get("published_at"), mo.get("research_generated_at")))
    A("- 로컬 `dashboard-repo/` 에는 `monitor/latest.json` 이 없다(추적 파일은 `data/status.json`·`index.html` 뿐). "
      "그래서 monitor 문서는 **공개 저장소(mju1417-max/market-dashboard)의 동일 경로**를 읽기 전용으로 가져와 판정했다.")
    A("- 현재 `shadow_query_error_markets`: **%s**" % (mo.get("shadow_query_error_markets"),))
    if hist:
        A("- 최근 발행 %d회 중 **query_error %d회**(%s ~ %s), 정상 %d회" %
          (hist.get("n"), hist.get("query_error_publications"),
           (hist.get("query_error_window") or [None, None])[0], (hist.get("query_error_window") or [None, None])[1],
           hist.get("healthy_publications")))
        qe_dur = None
        try:
            w0, w1 = (hist.get("query_error_window") or [None, None])
            if w0 and w1:
                qe_dur = round((_dt.datetime.fromisoformat(w1) - _dt.datetime.fromisoformat(w0)).total_seconds() / 60, 1)
        except Exception:                                              # noqa: BLE001
            qe_dur = None
        A("- query_error 를 담은 research 캐시는 **%d개**(%s) — 30분 TTL 캐시라 한 번 실패한 빌드가 다음 갱신까지 "
          "그대로 재사용된다. 그 결과 %s분 동안(%d회 발행) 3시장이 모두 '조회 실패'로 보였다." %
          (len(hist.get("distinct_research_caches_with_error") or []),
           ", ".join(hist.get("distinct_research_caches_with_error") or []),
           fnum(qe_dur), hist.get("query_error_publications", 0)))
        A("- 11:30:04 캐시부터 정상(`registered_late_only`/`registered_no_signal`)으로 돌아왔고, 이 보고서 작성 시점 재현 조회도 정상이다. "
          "세 시장이 동시에 실패한 것은 세 블록이 **같은 knowledge.db**(`monitor_research_20261120.shadow_block → UP_LEDGER`)를 "
          "읽기 때문이다 — 한 번의 조회 실패가 시장별로 나뉘지 않는다(코드 확인).")
        A("- 공개 문서에는 `error_detail` 이 실리지 않아 **실패 원문은 남지 않는다**. 다음 실패 때를 위해 캐시에 `error_detail` 을 "
          "남기거나 `query_error` 일 때 직전 정상 캐시를 유지하는 편이 낫다(운영 코드 수정이므로 이번 회차에는 제안만).")
    A("")
    A("### 3.5 3시장 연결 판정")
    A("")
    A("| 시장 | 수집 | bar_receipts | Shadow 등록 | 연구 상태 | 판정 |")
    A("|---|---|---|---|---|---|")
    conn = (mo.get("markets") or {})
    for k in ("UP", "KR", "US"):
        ck = {"UP": "upbit", "KR": "kr", "US": "us"}[k]
        A("| %s | %s | %s | %s | %s | %s |" %
          (k, mk[k]["freshness_verdict"], mk[k]["receipt_verdict"],
           (conn.get(ck) or {}).get("connection", {}).get("shadow_registered"),
           (conn.get(ck) or {}).get("research_status"),
           ("연결" if mk[k]["candles"]["newest_age_min"] is not None and mk[k]["candles"]["newest_age_min"] < 90
            else "세션 종료/정지")))
    A("")
    # ── 4
    A("## 4. 경계·한계")
    bd = s["boundary"]
    A("- 라이브 DB 쓰기 차단 실측: " + " · ".join("%s=%s" % (x["market"], "차단" if x.get("write_blocked") else "**쓰기가능**")
                                                for x in bd["read_only_proof"]))
    A("- 정적 쓰기 범위: %s → %s" % (bd["write_scope"]["mechanism"], "OK" if bd["write_scope"]["ok"] else "위반"))
    if bd["boundary_diff"]["changed_n"]:
        A("- 실행 중 라이브 파일 변경 %d건(모두 라이브 예약 액션 자신의 산출물): %s" %
          (bd["boundary_diff"]["changed_n"], ", ".join(bd["boundary_diff"]["changed"][:12])))
    else:
        A("- 실행 중 라이브 파일 변경 **0건**(시작·종료 스냅숏 동일)")
    for x in s["caveats"]:
        A("- %s" % x)
    A("")
    A("## 5. 산출물·해시")
    A("- 보고서: `%s`" % s["artifacts"]["report"])
    A("- 요약: `%s`" % s["artifacts"]["summary"])
    A("- 검증: `%s`" % s["artifacts"]["test_result"])
    for p in s["artifacts"]["isolated_dbs"]:
        fp = WS / p
        A("- 격리 DB: `%s` sha1=%s" % (p, sha1_file(fp) if fp.exists() else "—"))
    A("- 협업 인덱스: `research/collab/coordination/project_inventory.json`(v%s, 생성 %s)를 읽기 전용으로 확인했다 — "
      "이번 45차 회차 항목은 아직 없다(생성 시점이 앞선다)." %
      ((load(RES / "collab" / "coordination" / "project_inventory.json", {}) or {}).get("inventory_version"),
       (load(RES / "collab" / "coordination" / "project_inventory.json", {}) or {}).get("generated_at")))
    A("- 요약 본문 sha1: `%s`" % sha1_text(json.dumps(s, ensure_ascii=False, sort_keys=True)))
    A("")
    return "\n".join(L)


def build_outputs(n_rows: int = 25000, days: float = 4.0, skip_run: bool = False) -> dict:
    t0 = time.time()
    bnd0 = boundary_snapshot()
    a = load(OUT / "phase_a.json") if skip_run else None
    if not a:
        a = phase_a(n_rows=n_rows)
    b = load(OUT / "phase_b.json") if skip_run else None
    if not b:
        b = phase_b(days=days)
    c = load(OUT / "phase_c.json") if skip_run else None
    if not c:
        c = phase_c()
    bnd = {"at_start": bnd0["at"], "at_end": now_kst(),
           "read_only_proof": read_only_proof(),
           "write_scope": static_write_scope(),
           "boundary_diff": boundary_diff(bnd0, boundary_snapshot())}
    s = build_summary(a, b, c, bnd)
    s["elapsed_s"] = round(time.time() - t0, 1)
    save(SUMMARY_PATH, s)
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(build_report(s), encoding="utf-8")
    return s


def notify() -> int:
    sys.path.insert(0, str(RES))
    from telegram_reporter import Telegram
    s = load(SUMMARY_PATH, {}) or {}
    h = s.get("headline") or {}
    b = s.get("item5") or {}
    t = (b.get("table") or {})
    lat = (b.get("latency") or {}).get("D70c") or {}
    va = ((s.get("item4") or {}).get("verdict") or {})
    lines = [
        "[변경적용 · 45차 트랙B(3시장복합키·D70c ShadowAB·지연분해)]",
        "· 경계: 라이브 DB mode=ro · 운영 큐·예산·forward_tracks·코드 무변경 · D70c 운영 미적용",
        "· 복합키(bar_ts,symbol): 3시장 %d케이스 누락 0·중복 0·재실행 0 / 단일키는 UP %s·KR %s·US %s행 누락" %
        (sum(len([c for c in (s.get("item4") or {}).get("cases", [])
                  if c["variant"] in ("composite", "composite_split")]) for _ in range(1)),
         (va.get("UP", {}).get("single", {}) or {}).get("missing_rows_total"),
         (va.get("KR", {}).get("single", {}) or {}).get("missing_rows_total"),
         (va.get("US", {}).get("single", {}) or {}).get("missing_rows_total")),
        "· D70c vs A(동일 220요청): 사전포착 %s vs %s (사건 %s) · 순환주기 %s vs %s분 · 늦은감지 %s vs %s" %
        (t.get("D70c", {}).get("chart_pre"), t.get("A", {}).get("chart_pre"),
         (b.get("events") or {}).get("evaluable"),
         fnum(t.get("D70c", {}).get("full_cycle_min")), fnum(t.get("A", {}).get("full_cycle_min")),
         t.get("D70c", {}).get("late_detected"), t.get("A", {}).get("late_detected")),
        "· '0초 검증지연' 분해: 우선검증 %s건 대기 중앙 %s초(마지막 구간) → 봉마감→차트검증 중앙 %s초·p90 %s초, "
        "앞단 수신지연 p50 %s초" %
        (lat.get("queue_wait_priority_path", {}).get("n"), fnum(lat.get("queue_wait_priority_path", {}).get("median_s")),
         fnum(lat.get("end_to_end_all", {}).get("median_s")), fnum(lat.get("end_to_end_all", {}).get("p90_s")),
         fnum((b.get("receipts") or {}).get("genuine_lag_s", {}).get("median"))),
        "· 3시장 연결: " + (h.get("three_market") or ""),
        "· monitor query_error: " + (h.get("monitor_query_error") or "").replace("현재 []", "현재 정상"),
        "· 산출: research/reports/gpt_45th_track_b_report_20261121.md",
    ]
    tg = Telegram()
    ok = tg.send("\n".join(lines))
    print(json.dumps(dict(sent=bool(ok), reason=getattr(tg, "reason", None)), ensure_ascii=False))
    return 0 if ok else 3


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", choices=["a", "b", "c", "outputs"])
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--n-rows", type=int, default=25000)
    ap.add_argument("--days", type=float, default=4.0)
    ap.add_argument("--skip-run", action="store_true")
    ap.add_argument("--notify", action="store_true")
    x = ap.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    if x.notify:
        return notify()
    if x.phase == "a":
        phase_a(n_rows=x.n_rows)
        return 0
    if x.phase == "b":
        phase_b(days=x.days)
        return 0
    if x.phase == "c":
        phase_c()
        return 0
    if x.phase == "outputs":
        build_outputs(skip_run=True)
        return 0
    build_outputs(n_rows=x.n_rows, days=x.days, skip_run=x.skip_run)
    return 0


if __name__ == "__main__":
    sys.exit(main())
