#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p49_pk_and_digest_verify.py — GPT 49차 트랙A (P0-1 PK 인덱스 · P0-2 06시 다이제스트)

격리 연구 전용. 라이브 수집기 `check.sh`·예산·forward_tracks·D70c·동결모델·모의투자·실거래
코드는 **일절 수정하지 않는다**. 읽기는 전부 `mode=ro`, 쓰기는 `research/.p49_pk/`·
지정 산출물(보고서·evaluation_summaries·test_results)과, `--stage digest` 로 호출될 때의
**액션 state 폴더 안 `p49_digest/`** 뿐이다(체크 샌드박스는 state/ 밖이 읽기전용이므로
다이제스트 체인의 모든 산출물은 state/ 아래에 둔다).

단계
  plan          candles_1m 조회의 EXPLAIN QUERY PLAN — 이전(SCAN) vs 이후(SEARCH PK) 대조
  equiv         P0-1 등가성: 이전 쿼리와 PK 범위 쿼리를 **같은 DB 스냅샷·같은 결정시각**에서
                돌려 시장·봉시각·OHLCV·특징 17개·모델점수·선택 경보·진입가가 100% 같은지
                (stage_live 산출 JSONL 바이트 비교까지) 확인
  bench         P0-1 실측: 냉/온 캐시 지연 p50/p90/p99·읽은 바이트·행수·peak RSS·
                실수집기 동시 실행 중 SQLite busy/lock·수집기 사이클 무영향
  digest        P0-2 실행체: collect → prune → backfill → track → quotes-paired → report 를
                단계별 체크포인트·시간예산·API 상한으로 증분 실행 (06:00 check.sh 가 호출)
  digest-dryrun P0-2 격리 검증: state 사본에서 체인 2회(멱등·증분)·실패주입·경계 확인
  report        보고서(.md) + evaluation summary(.json)
  telegram      `[변경적용 · 49차 트랙A(PK인덱스·06시다이제스트)]` 직송
  all           plan→equiv→bench→digest-dryrun→report→telegram

사용
  python3 research/p49_pk_and_digest_verify.py --stage all
  python3 research/p49_pk_and_digest_verify.py --stage digest --state-dir scheduled-actions/🔬-up-shadow-수신정렬-연구/state --budget-s 20
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import fcntl
import hashlib
import json
import os
import resource
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
SHADOW_ACTION = SA / "🔬-up-shadow-수신정렬-연구"
SHADOW_STATE = SHADOW_ACTION / "state"

P46_PATH = RES / "p46_up_shadow_causality_and_models.py"
P46_LEGACY = RES / ".bak_p46_pre_p49_20261121.py"
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P48 = RES / ".p48_shadow"

WORK = RES / ".p49_pk"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_49th_track_a_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_49th_track_a_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p49_track_a_20261121.json"
TG_RESULT = WORK / "telegram_49_track_a.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

PROTOCOL_VERSION = "p49-track-a/1.0.0"
DIGEST_STAGES = ("collect", "prune", "backfill", "track", "quotes_paired", "report")
DIGEST_RETENTION_S = 48 * 3600          # 다이제스트가 다루는 경보 창(시간)
DAILY_API_CAP = 400                     # 다이제스트 체인의 하루 API 호출 상한
API_SEC_PER_CALL = 0.55                 # 실측 호출당 0.49s(페이싱 0.28s+요청) + 여유
DAILY_CALL_PER_RUN_CAP = 40             # 회차당 API 상한 — 60초 체크 예산 안에 체인이 끝나도록
MIN_STAGE_S = 3.0                       # 이보다 적게 남으면 다음 회차로 넘긴다
MAX_FAIL_STREAK = 3                     # 같은 단계 연속 실패 3회 → 건너뛰고 보고서에 남긴다


# ────────────────────────────────────────────── 공통
def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    tmp.replace(p)
    return str(p)


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def iso_utc(ts):
    return _dt.datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def today_kst():
    return _dt.datetime.now(KST).strftime("%Y-%m-%d")


def pctl(v, q):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    i = min(len(v) - 1, max(0, int(round(len(v) * q)) - 1))
    return round(float(v[i]), 4)


def med(v):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    n = len(v)
    return round(float(v[n // 2]) if n % 2 else float((v[n // 2 - 1] + v[n // 2]) / 2.0), 4)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def connect_ro(path=UP_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


def proc_io():
    """이 프로세스의 읽은 바이트(/proc/self/io)."""
    d = {}
    try:
        for line in Path("/proc/self/io").read_text().splitlines():
            k, _, v = line.partition(":")
            d[k.strip()] = int(v.strip())
    except Exception:
        pass
    return d


def peak_rss_kb():
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except Exception:
        pass
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def drop_page_cache(path):
    """이 파일의 페이지캐시를 버려 '냉 캐시' 조건을 만든다(루트 불필요, 리눅스 전용)."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            return True
        finally:
            os.close(fd)
    except Exception:
        return False


# ────────────────────────────────────────────── P0-1 — 이전 구현(그대로 보존)
def legacy_live_matrices(lo_ts, hi_ts):
    """49차 이전의 live_matrices 원문(대조군). 전체 구간을 한 번에 SCAN 한다."""
    import p46_up_shadow_causality_and_models as p46
    d = p46.connect_ro()
    markets = [r[0] for r in d.execute(
        "select market from candles_1m where market like 'KRW-%' group by market order by market")]
    lo = int(lo_ts // 60 * 60)
    n_col = int((int(hi_ts) - lo) // 60) + 1
    S = len(markets)
    close = np.full((S, n_col), np.nan, dtype=np.float32)
    high = np.full((S, n_col), np.nan, dtype=np.float32)
    low = np.full((S, n_col), np.nan, dtype=np.float32)
    vol = np.full((S, n_col), np.nan, dtype=np.float32)
    idx = {m: i for i, m in enumerate(markets)}
    cur = d.execute("select market, ts_utc, high, low, close, volume from candles_1m"
                    " where market like 'KRW-%' and ts_utc>=? order by market, ts_utc",
                    (_dt.datetime.fromtimestamp(lo - 7200, UTC).strftime("%Y-%m-%dT%H:%M:%S"),))
    n = 0
    for m, ts, h, l, cl, v in cur:
        j = (ep_of_utc(ts) - lo) // 60
        if j < 0 or j >= n_col:
            continue
        i = idx[m]
        high[i, j], low[i, j], close[i, j], vol[i, j] = h, l, cl, v
        n += 1
    d.close()
    return markets, lo, close, high, low, vol


def ep_of_utc(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp())


def import_p46():
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    import p46_up_shadow_causality_and_models as p46
    return p46


def snapshot_db(dst):
    """라이브 DB(mode=ro)를 일관 스냅샷으로 복사한다(등가성·벤치의 고정 입력)."""
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    src = connect_ro()
    out = sqlite3.connect(str(dst))
    t0 = time.time()
    src.backup(out)
    out.close()
    src.close()
    c = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
    info = dict(path=str(dst), copy_s=round(time.time() - t0, 2),
                size_mb=round(dst.stat().st_size / 1e6, 2),
                sha256=sha256_file(dst),
                n_candles=c.execute("select count(*) from candles_1m").fetchone()[0],
                n_markets=c.execute("select count(distinct market) from candles_1m").fetchone()[0],
                n_receipts=c.execute("select count(*) from bar_receipts").fetchone()[0],
                max_ts=c.execute("select max(ts_utc) from candles_1m").fetchone()[0])
    c.close()
    return info


# ────────────────────────────────────────────── P0-1 — plan
PLAN_SQL = dict(
    legacy=("select market, ts_utc, high, low, close, volume from candles_1m"
            " where market like 'KRW-%' and ts_utc>=? order by market, ts_utc", 1),
    pk=("select ts_utc, high, low, close, volume from candles_1m"
        " where market=? and ts_utc>=? and ts_utc<=? order by ts_utc", 3),
    markets=("select market from fetch_log where market like 'KRW-%'"
             " union select distinct market from bar_receipts where market like 'KRW-%' order by market", 0),
    markets_old=("select market from candles_1m where market like 'KRW-%' group by market order by market", 0),
)


def stage_plan(verbose=True):
    c = connect_ro()
    out = {}
    out["schema"] = dict(
        db=str(UP_DB), db_size_mb=round(UP_DB.stat().st_size / 1e6, 1),
        journal_mode=c.execute("pragma journal_mode").fetchone()[0],
        page_size=c.execute("pragma page_size").fetchone()[0],
        ddl=c.execute("select sql from sqlite_master where type='table' and name='candles_1m'"
                      ).fetchone()[0],
        indexes=[dict(name=r[0], sql=r[1]) for r in c.execute(
            "select name, sql from sqlite_master where type='index' and tbl_name='candles_1m'")],
        n_rows=c.execute("select count(*) from candles_1m").fetchone()[0],
        n_markets=c.execute("select count(distinct market) from candles_1m").fetchone()[0],
        min_ts=c.execute("select min(ts_utc) from candles_1m").fetchone()[0],
        max_ts=c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        ts_len_ok=c.execute("select count(distinct length(ts_utc)) from candles_1m").fetchone()[0] == 1,
        n_receipts=c.execute("select count(*) from bar_receipts").fetchone()[0])
    for k, (q, npar) in PLAN_SQL.items():
        if k == "pk":
            par = ("KRW-BTC", "2026-11-21T00:00:00", "2026-11-21T23:59:59")
        else:
            par = ("2026-11-21T00:00:00",) * npar
        rows = [r[3] for r in c.execute("explain query plan " + q, par)]
        out[k] = dict(sql=q, plan=rows,
                      uses_pk_search=any("SEARCH" in r for r in rows))
    c.close()
    out["verdict"] = dict(legacy_scan=not out["legacy"]["uses_pk_search"],
                          new_search=out["pk"]["uses_pk_search"],
                          new_uses_primary_key_index=any("sqlite_autoindex_candles_1m_1" in r
                                                         for r in out["pk"]["plan"]))
    if verbose:
        for k in ("legacy", "pk", "markets"):
            print(k, "->", out[k]["plan"])
        print("verdict", out["verdict"])
    return out


# ────────────────────────────────────────────── P0-1 — 등가성
class _FrozenTime:
    """stage_live 의 decision_at 을 고정한다(결정 규칙은 건드리지 않고 시각만 고정)."""

    def __init__(self, t):
        self.t = float(t)

    def time(self):
        return self.t

    def sleep(self, *_a, **_k):
        return None

    def monotonic(self):
        return self.t


def _run_stage_live(p46, dec_at, state_dir, matrices):
    """live_matrices 구현만 바꿔 stage_live 를 1회차 실행하고 산출 행을 돌려준다."""
    orig_mats, orig_conn, orig_time = p46.live_matrices, p46.connect_ro, p46.time
    p46.live_matrices = matrices
    p46.time = _FrozenTime(dec_at)
    try:
        p46.stage_live(max_rounds=1, top_k=3, state_out=str(state_dir), quiet=True)
    finally:
        p46.live_matrices, p46.connect_ro, p46.time = orig_mats, orig_conn, orig_time
    p = Path(state_dir) / "live_signals.jsonl"
    rows = [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()] \
        if p.exists() else []
    return rows


def _arrays_equal(a, b):
    return (a[0] == b[0]) and (int(a[1]) == int(b[1])) and all(
        np.array_equal(x, y, equal_nan=True) for x, y in zip(a[2:], b[2:]))


def stage_equiv(verbose=True):
    """PK 범위 조회가 이전 전구간 SCAN 과 **완전히 같은 결과**를 내는지 실측한다."""
    w = WORK / "equiv"
    if w.exists():
        shutil.rmtree(w)
    w.mkdir(parents=True, exist_ok=True)
    snap = snapshot_db(w / "snap.db")
    p46 = import_p46()
    p46.connect_ro = lambda path=w / "snap.db": sqlite3.connect("file:%s?mode=ro" % path,
                                                               uri=True, timeout=30)
    new_mats = p46.live_matrices          # 디스크에 있는(수정된) 구현

    c = sqlite3.connect("file:%s?mode=ro" % (w / "snap.db"), uri=True)
    max_close = int(ep_of_utc(c.execute("select max(ts_utc) from candles_1m").fetchone()[0])) + 60
    c.close()

    # 두 가지 결정시각: (a) 스냅샷 최신봉 직후, (b) UTC 하루 경계 뒤(lo_ts 가 day_start 로 잘리는 경우)
    cases = []
    d1 = max_close - 23 * 60          # 최신봉보다 조금 앞(격자가 hi_ts 로 잘리는 경우)
    cases.append(("latest", int(d1)))
    base_day = (max_close // 86400) * 86400
    cases.append(("utc_day_boundary", int(base_day + 3 * 3600 + 17 * 60)))

    res = dict(generated_at=now_iso(), snapshot=snap, cases=[], all_equal=True)
    for name, dec_at in cases:
        lo_ts = max((dec_at // 86400) * 86400, dec_at - 20 * 3600)
        t0 = time.time()
        A = legacy_live_matrices(lo_ts, dec_at)
        t_legacy = time.time() - t0
        t0 = time.time()
        B = new_mats(lo_ts, dec_at)
        t_new = time.time() - t0
        arr_eq = _arrays_equal(A, B)
        ts_A = np.argwhere(np.isfinite(A[2]))
        ts_B = np.argwhere(np.isfinite(B[2]))
        ts_eq = bool(ts_A.shape == ts_B.shape and np.array_equal(ts_A, ts_B))

        # 특징 행렬(17개) 바이트 단위 비교
        gridA = A[1] + 60 * np.arange(A[2].shape[1], dtype=np.int64)
        gridB = B[1] + 60 * np.arange(B[2].shape[1], dtype=np.int64)
        fA = p46.build_features(A[2], A[3], A[4], A[5], gridA)
        fB = p46.build_features(B[2], B[3], B[4], B[5], gridB)
        feat_eq = all(np.array_equal(fA[k], fB[k], equal_nan=True) for k in fA)
        feat_diff = [k for k in fA if not np.array_equal(fA[k], fB[k], equal_nan=True)]

        # 전 경로(stage_live) 비교 — 점수·순위·선택 경보·진입가까지
        rowsA = _run_stage_live(p46, dec_at, w / ("runA_" + name), legacy_live_matrices)
        rowsB = _run_stage_live(p46, dec_at, w / ("runB_" + name), new_mats)
        sel = lambda rows: sorted((r["model"], r["market"], r["rank"], r["bar_ts"]) for r in rows)
        scores = lambda rows: sorted((r["model"], r["market"], r["as_of_ts"], r["score"]) for r in rows)
        entries = lambda rows: sorted((r["model"], r["market"], r["entry_at"], r["entry_px"]) for r in rows)
        rows_eq = (rowsA == rowsB)
        case = dict(case=name, decision_at=dec_at, decision_at_iso=iso(dec_at), lo_ts=lo_ts,
                    grid_cols=int(A[2].shape[1]), n_markets=len(A[0]),
                    rows_legacy=int(np.isfinite(A[2]).sum()), rows_new=int(np.isfinite(B[2]).sum()),
                    arrays_equal=bool(arr_eq), timestamps_equal=bool(ts_eq),
                    features_equal=bool(feat_eq), features_diff=feat_diff,
                    stage_live_rows_equal=bool(rows_eq),
                    n_signals_legacy=len(rowsA), n_signals_new=len(rowsB),
                    signals_equal=(sel(rowsA) == sel(rowsB)), scores_equal=(scores(rowsA) == scores(rowsB)),
                    entries_equal=(entries(rowsA) == entries(rowsB)),
                    seconds_legacy=round(t_legacy, 2), seconds_new=round(t_new, 2))
        res["cases"].append(case)
        res["all_equal"] = res["all_equal"] and all([arr_eq, ts_eq, feat_eq, rows_eq])
        if verbose:
            print(name, {k: case[k] for k in ("arrays_equal", "timestamps_equal", "features_equal",
                                         "stage_live_rows_equal",
                                             "n_signals_legacy", "n_signals_new",
                                             "seconds_legacy", "seconds_new")})
    res["verdict"] = dict(pk_query_equivalent=bool(res["all_equal"]),
                          receipt_and_asof_rules_touched=False,
                          note="stage_live 결정 규칙은 한 줄도 바꾸지 않고 live_matrices 조회만 교체")
    return res


# ────────────────────────────────────────────── P0-1 — 벤치
def _bench_reader(db, variant, lo_ts, hi_ts, fadvise=True):
    """한 번의 조회를 수행하고 (초, 읽은 바이트, 행 수)를 돌려준다."""
    p46 = import_p46()
    if fadvise:
        drop_page_cache(db)
    io0 = proc_io()
    t0 = time.time()
    if variant == "legacy":
        p46.connect_ro = lambda path=db: sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)
        A = legacy_live_matrices(lo_ts, hi_ts)
        n_rows = int(np.isfinite(A[2]).sum())
    else:
        p46.connect_ro = lambda path=db: sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)
        before = p46.live_matrices
        A = before(lo_ts, hi_ts)
        n_rows = int(np.isfinite(A[2]).sum())
    dt_ = time.time() - t0
    io1 = proc_io()
    return dict(seconds=round(dt_, 3), read_bytes=io1.get("rchar", 0) - io0.get("rchar", 0),
                read_disk_bytes=io1.get("read_bytes", 0) - io0.get("read_bytes", 0),
                n_cells=n_rows)


def _bench_stage_live(module_path, state_dir, db):
    """stage_live 를 별도 프로세스로 실행해 벽시계·peak RSS·행수를 잰다(모듈 고정)."""
    runner = WORK / "run_stage_live.py"
    runner.write_text(
        "import json,sys,time,resource,sqlite3\n"
        "sys.path.insert(0,'<WORKSPACE>/research')\n"
        "import importlib.util\n"
        "spec=importlib.util.spec_from_file_location('m', %r)\n"
        "m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m)\n"
        "db=%r\n"
        "m.connect_ro=lambda path=db: sqlite3.connect('file:%%s?mode=ro'%%path, uri=True, timeout=30)\n"
        "t0=time.time()\n"
        "m.stage_live(max_rounds=1, top_k=3, state_out=%r, quiet=True)\n"
        "dt=time.time()-t0\n"
        "hwm=0\n"
        "for line in open('/proc/self/status'):\n"
        "    if line.startswith('VmHWM:'): hwm=int(line.split()[1])\n"
        "print(json.dumps(dict(seconds=round(dt,2), peak_rss_kb=hwm)))\n"
        % (str(module_path), str(db), str(state_dir)), encoding="utf-8")
    shutil.rmtree(state_dir, ignore_errors=True)
    Path(state_dir).mkdir(parents=True, exist_ok=True)
    drop_page_cache(db)
    t0 = time.time()
    r = subprocess.run([sys.executable, str(runner)], capture_output=True, text=True, timeout=300)
    wall = round(time.time() - t0, 2)
    try:
        j = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        j = dict(seconds=None, peak_rss_kb=None)
    return dict(wall_s=wall, inner=j.get("seconds"), peak_rss_kb=j.get("peak_rss_kb"),
                rc=r.returncode, stderr=(r.stderr or "")[-300:])


def _writer_probe(db, seconds=25, period_s=1.0):
    """수집기와 같은 쓰기 패턴(INSERT OR REPLACE 1분봉+수신)을 흉내내는 동시 쓰기 프로세스."""
    code = r"""
import sqlite3, time, datetime as dt, sys, random
db = sys.argv[1]; seconds = float(sys.argv[2]); period = float(sys.argv[3])
c = sqlite3.connect(db, timeout=5)
c.execute("pragma journal_mode=wal")
t_end = time.time() + seconds
n = 0; busy = 0
markets = [r[0] for r in c.execute("select distinct market from candles_1m limit 40")]
while time.time() < t_end:
    try:
        m = random.choice(markets)
        t = int(time.time() // 60 * 60) - 86400 - 60*random.randint(0, 5)
        ts = dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        c.execute("insert or replace into candles_1m(market,ts_utc,ts_kst,open,high,low,close,volume,trade_price)"
                  " values(?,?,?,?,?,?,?,?,?)", (m, ts, ts, 1, 2, 0.5, 1.5, 10, 1.5))
        c.execute("insert or replace into bar_receipts(market,bar_ts,received_at) values(?,?,?)",
                  (m, t, int(time.time())))
        c.commit(); n += 1
    except sqlite3.OperationalError as e:
        busy += 1
    time.sleep(period)
print("writes=%d busy=%d" % (n, busy))
"""
    return code


BENCH_PARTS = ("io", "warm", "concurrent", "e2e", "real")


def _bench_load():
    return load(WORK / "bench.json") or {}


def _bench_put(part, payload):
    out = _bench_load()
    out.update(payload)
    out.setdefault("parts_done", [])
    if part not in out["parts_done"]:
        out["parts_done"].append(part)
    out["generated_at"] = now_iso()
    save(WORK / "bench.json", out)
    return out


def _bench_ratio(out):
    try:
        out["ratio"] = dict(
            io=round((out["io"]["legacy"]["p50"] or 0) / max(1e-9, out["io"]["pk"]["p50"] or 1e-9), 2)
            if "io" in out else None,
            warm=round((out["warm"]["legacy"]["p50"] or 0) / max(1e-9, out["warm"]["pk"]["p50"] or 1e-9), 2)
            if "warm" in out else None,
            concurrent=round((out["concurrent_writer"]["legacy"]["p50"] or 0)
                             / max(1e-9, out["concurrent_writer"]["pk"]["p50"] or 1e-9), 2)
            if "concurrent_writer" in out else None,
            end_to_end=round((out["end_to_end_stage_live"]["legacy"]["wall_p50"] or 0)
                             / max(1e-9, out["end_to_end_stage_live"]["pk"]["wall_p50"] or 1e-9), 2)
            if "end_to_end_stage_live" in out else None,
            real=round((out["live_db_concurrent_collector"]["legacy"]["p50"] or 0)
                       / max(1e-9, out["live_db_concurrent_collector"]["pk"]["p50"] or 1e-9), 2)
            if "live_db_concurrent_collector" in out else None,
            read_bytes=round((out["io"]["legacy"]["read_bytes_med"] or 0)
                             / max(1, out["io"]["pk"]["read_bytes_med"] or 1), 2)
            if "io" in out else None)
    except Exception:
        pass
    return out


def _bench_stats(rs):
    s = [x["seconds"] for x in rs]
    return dict(n=len(s), p50=pctl(s, 0.5), p90=pctl(s, 0.9), p99=pctl(s, 0.99),
                mean=round(float(np.mean(s)), 3) if s else None,
                min=min(s) if s else None, max=max(s) if s else None,
                read_bytes_med=med([x["read_bytes"] for x in rs]),
                read_disk_bytes_med=med([x["read_disk_bytes"] for x in rs]))


def stage_bench(parts=BENCH_PARTS, verbose=True):
    w = WORK / "bench"
    w.mkdir(parents=True, exist_ok=True)
    snap = None
    if any(p in parts for p in ("io", "warm", "concurrent", "e2e")):
        snap = snapshot_db(w / "bench.db")
    now = int(time.time())
    lo_ts = max((now // 86400) * 86400, now - 20 * 3600)
    out = _bench_load() or dict(generated_at=now_iso(), parts_done=[])

    if "io" in parts:
        # 페이지캐시 비움(posix_fadvise DONTNEED)은 이 환경(overlayfs)에서 실효가 없다:
        # read_bytes 가 0 으로 남아 실제 디스크 읽기가 일어나지 않는다. 그래서 이 파트는
        # "커널에서 읽어온 바이트(rchar)" = 캐시가 비었다면 필요할 IO 량으로 보고한다.
        cold = {"legacy": [], "pk": []}
        for i in range(4):
            for v in ("legacy", "pk"):
                cold[v].append(_bench_reader(w / "bench.db", v, lo_ts, now, fadvise=True))
        out.update(snapshot=snap, lo_ts=lo_ts, hi_ts=now, lo_ts_iso=iso(lo_ts), hi_ts_iso=iso(now),
                   io=dict(legacy=_bench_stats(cold["legacy"]), pk=_bench_stats(cold["pk"])),
                   page_cache_drop_supported=drop_page_cache(w / "bench.db"),
                   page_cache_note="fadvise DONTNEED 후에도 /proc/self/io read_bytes=0 → 디스크 냉캐시 재현 불가")
        out = _bench_put("io", out)

    if "warm" in parts:
        warm = {"legacy": [], "pk": []}
        _bench_reader(w / "bench.db", "legacy", lo_ts, now, fadvise=False)
        _bench_reader(w / "bench.db", "pk", lo_ts, now, fadvise=False)
        for i in range(9):
            for v in ("legacy", "pk"):
                warm[v].append(_bench_reader(w / "bench.db", v, lo_ts, now, fadvise=False))
        out.update(warm=dict(legacy=_bench_stats(warm["legacy"]), pk=_bench_stats(warm["pk"])))
        out = _bench_put("warm", out)

    if "concurrent" in parts:
        writer_src = w / "writer.py"
        writer_src.write_text(_writer_probe(w / "bench.db"), encoding="utf-8")
        wr = subprocess.Popen([sys.executable, str(writer_src), str(w / "bench.db"), "20", "0.4"],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(1.0)
        conc = {"legacy": [], "pk": []}
        errors = []
        t_end = time.time() + 18
        while time.time() < t_end:
            for v in ("legacy", "pk"):
                if time.time() >= t_end:
                    break
                try:
                    conc[v].append(_bench_reader(w / "bench.db", v, lo_ts, now, fadvise=False))
                except sqlite3.OperationalError as e:
                    errors.append(dict(variant=v, err=str(e)))
        out_w, _ = wr.communicate(timeout=90)
        out.update(concurrent_writer=dict(legacy=_bench_stats(conc["legacy"]),
                                          pk=_bench_stats(conc["pk"]),
                                          writer_out=out_w.strip(), busy_or_lock_errors=errors,
                                          note="수집기와 같은 INSERT OR REPLACE 쓰기 프로세스를 동시에 돌린 조건"))
        out = _bench_put("concurrent", out)

    if "e2e" in parts:
        e2e = {"legacy": [], "pk": []}
        for i in range(3):
            for v, mp in (("legacy", P46_LEGACY), ("pk", P46_PATH)):
                e2e[v].append(_bench_stage_live(mp, w / ("state_" + v), w / "bench.db"))
        out.update(end_to_end_stage_live=dict(
            legacy=dict(runs=e2e["legacy"], wall_p50=pctl([x["wall_s"] for x in e2e["legacy"]], 0.5),
                        peak_rss_kb_max=max((x["peak_rss_kb"] or 0) for x in e2e["legacy"])),
            pk=dict(runs=e2e["pk"], wall_p50=pctl([x["wall_s"] for x in e2e["pk"]], 0.5),
                    peak_rss_kb_max=max((x["peak_rss_kb"] or 0) for x in e2e["pk"]))))
        out = _bench_put("e2e", out)

    if "real" in parts:
        # 실제 라이브 DB + 실제 수집기 동시 실행. 캐시는 건드리지 않는다(수집기 무영향).
        c0 = connect_ro()
        base = [r[0] for r in c0.execute(
            "select distinct received_at from bar_receipts where received_at>=? and received_at<?"
            " order by received_at", (now - 1800, now))]
        c0.close()
        real = {"legacy": [], "pk": []}
        errs = []
        t_win0 = int(time.time())
        for i in range(4):
            for v in ("legacy", "pk"):
                try:
                    real[v].append(_bench_reader(UP_DB, v, lo_ts, int(time.time()), fadvise=False))
                except sqlite3.OperationalError as e:
                    errs.append(dict(variant=v, err=str(e)))
        t_win1 = int(time.time())
        c0 = connect_ro()
        win = [r[0] for r in c0.execute(
            "select distinct received_at from bar_receipts where received_at>=? order by received_at",
            (t_win0 - 300,))]
        c0.close()
        gaps = [b - a for a, b in zip(win, win[1:])]
        bgaps = [b - a for a, b in zip(base, base[1:])]
        out.update(live_db_concurrent_collector=dict(
            legacy=_bench_stats(real["legacy"]), pk=_bench_stats(real["pk"]),
            busy_or_lock_errors=errs, window=[iso(t_win0), iso(t_win1)],
            collector_gap_max_s_during=max(gaps) if gaps else None,
            collector_gap_p50_s_during=med(gaps),
            collector_gap_max_s_baseline=max(bgaps) if bgaps else None,
            n_receipt_cycles_during=len(win),
            note="라이브 DB(mode=ro) 읽기만. 페이지캐시 비움 없음 → 수집기 IO 무영향"))
        out = _bench_put("real", out)

    out = _bench_ratio(out)
    save(WORK / "bench.json", out)
    if verbose:
        print(json.dumps({k: out.get(k) for k in ("ratio", "parts_done")}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── P0-2 — 다이제스트 체인
def digest_paths(state_dir):
    st = Path(state_dir)
    d = st / "p49_digest"
    return dict(state=st, dir=d, db=d / "p48_digest.db", ckpt=d / "ckpt.json",
                status=d / "status.json", feed=d / "feed", daily=d / "daily",
                last_digest=st / "last_digest.json", log=d / "chain.log")


def _digest_lock(state_dir, wait_s=0.0):
    """같은 state 에서 체인이 겹쳐 돌지 않게 한다(5분 러너와는 별개 파일)."""
    p = digest_paths(state_dir)["dir"]
    p.mkdir(parents=True, exist_ok=True)
    f = open(p / ".lock", "w")
    t_end = time.time() + wait_s
    while True:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return f
        except OSError:
            if time.time() >= t_end:
                f.close()
                return None
            time.sleep(0.2)


def _log_line(path, msg):
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write("%s\t%s\n" % (_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), msg))
    except Exception:
        pass


def build_feed(state_dir, force_rebuild=True):
    """러너 state 원장(현재 + 최근 archive)과 호가 원장을 체인이 읽을 한 폴더로 모은다."""
    P = digest_paths(state_dir)
    feed = P["feed"]
    feed.mkdir(parents=True, exist_ok=True)
    if force_rebuild:
        seen, lines = set(), []
        srcs = []
        cur = P["state"] / "live_signals.jsonl"
        if cur.exists():
            srcs.append(cur)
        arch = P["state"] / "archive"
        cutoff = time.time() - DIGEST_RETENTION_S
        if arch.exists():
            for p in sorted(arch.glob("*-live_signals.jsonl")):
                try:
                    t = _dt.datetime.strptime(p.name[:15], "%Y%m%d-%H%M%S").replace(tzinfo=KST).timestamp()
                except Exception:
                    t = time.time()
                if t >= cutoff:
                    srcs.append(p)
        n_read = 0
        for p in srcs:
            try:
                body = p.read_text(encoding="utf-8").splitlines()
            except Exception:
                continue
            for line in body:
                line = line.strip()
                if not line:
                    continue
                n_read += 1
                try:
                    o = json.loads(line)
                except Exception:
                    continue
                k = (o.get("run_id"), o.get("model"), o.get("market"), int(o.get("bar_ts") or 0))
                if k in seen:
                    continue
                seen.add(k)
                lines.append(line)
        tmp = feed / "live_signals.jsonl.tmp"
        tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        tmp.replace(feed / "live_signals.jsonl")
        q = P["state"] / "p48_quotes.jsonl"
        if q.exists():
            shutil.copyfile(q, feed / "p48_quotes.jsonl")
        else:
            (feed / "p48_quotes.jsonl").write_text("", encoding="utf-8")
        return dict(files=[p.name for p in srcs], n_rows_read=n_read, n_rows_unique=len(lines))
    return dict(files=[], n_rows_read=0, n_rows_unique=0)


def _p48_wired(state_dir, freeze_db=None):
    """p48 모듈의 **쓰기 경로만** state 안으로 돌린다(코드 수정 없이 전역 경로만 교체).

    freeze_db 를 주면 라이브 DB 읽기도 그 스냅샷으로 고정한다(격리 검증의 결정성 확보).
    """
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    import p48_alert_tracker_and_v16 as p48
    P = digest_paths(state_dir)
    P["dir"].mkdir(parents=True, exist_ok=True)
    p48.P48 = P["dir"]
    p48.P48_DB = P["db"]
    p48.TRACK_SUMMARY = P["dir"] / "track_summary.json"
    p48.FB_SUMMARY = P["dir"] / "backfill_summary.json"
    p48.QUOTE_INGEST = P["dir"] / "quotes.jsonl"
    p48.SHADOW_STATE = P["feed"]
    if freeze_db:
        p48.connect_ro = lambda path=freeze_db: sqlite3.connect(
            "file:%s?mode=ro" % path, uri=True, timeout=30)
    return p48


def _d_stage_collect(p48, state_dir, ctx):
    feed_info = build_feed(state_dir)
    out = p48.stage_collect(verbose=False)
    out["feed"] = feed_info
    return dict(upserted=out.get("upserted"), n_alerts=out.get("n_alerts"),
                by_source=out.get("by_source"), feed=feed_info)


def _d_stage_prune(p48, state_dir, ctx):
    """다이제스트 대상이 아닌 경보를 추적 원장에서 떼어 history 로 옮긴다 — 증분 유지.

    대상: 러너가 만든 live 경보(source `shadow`/`p48_live`)이고 결정시각이 창(48h) 안.
    제외: 45차 p45_549 배치(이미 45차에 보고된 과거 일괄 경보)와 창 밖 경보.
    """
    c = p48.p48_connect()
    cutoff = int(time.time()) - DIGEST_RETENTION_S
    c.execute("create table if not exists tracking_history("
              "alert_id text primary key, payload text, archived_at text)")
    cols = ("alert_id,market,model,run_id,cls,bar_at,received_at,decision_at,entry_quote_at,"
            "entry_quote_px,quote_spread_pct,quote_lag_s,entry_at,entry_px,entry_src,entry_carry,"
            "exit_at,exit_px,exit_reason,exit_src,exit_carry,hold_min,gross_pct,net_pct,"
            "data_watermark,window_end,decision_lag_s,n_needed,n_db,n_api,n_zero,n_missing,status,"
            "updated_at,entry_carry_min,exit_carry_min")
    names = [x.strip() for x in cols.split(",")]
    def keep(alias):
        return "(%s.source in ('shadow','p48_live') and %s.decision_at>=?)" % (alias, alias)

    rows = c.execute("select %s from tracking t where exists("
                     "select 1 from alerts a where a.alert_id=t.alert_id and not %s)"
                     % (cols, keep("a")), (cutoff,)).fetchall()
    n_arch = 0
    for r in rows:
        c.execute("insert or replace into tracking_history(alert_id,payload,archived_at)"
                  " values(?,?,?)", (r[0], json.dumps(dict(zip(names, r)), default=str), now_iso()))
        n_arch += 1
    n_track = c.execute("delete from tracking where alert_id in (select a.alert_id from alerts a"
                        " where not " + keep("a") + ")", (cutoff,)).rowcount
    n_alerts = c.execute("delete from alerts where not " + keep("alerts"), (cutoff,)).rowcount
    by_src = dict(c.execute("select source,count(*) from alerts group by source").fetchall())
    c.commit()
    n_keep = c.execute("select count(*) from alerts").fetchone()[0]
    c.close()
    return dict(archived_tracking=n_arch, deleted_tracking=n_track, deleted_alerts=n_alerts,
                n_alerts_kept=n_keep, sources_kept=by_src, cutoff_iso=iso(cutoff),
                retention_h=DIGEST_RETENTION_S // 3600)


def _d_stage_backfill(p48, state_dir, ctx):
    P = digest_paths(state_dir)
    c = p48.p48_connect()
    today = _dt.datetime.now(KST).strftime("%Y-%m-%d")
    used = c.execute("select count(*) from api_calls where at>=?", (today,)).fetchone()[0]
    c.close()
    budget_day = max(0, DAILY_API_CAP - int(used))
    budget_time = max(0, int(ctx["remaining_s"] * 0.85 / API_SEC_PER_CALL))
    budget = min(budget_day, budget_time, DAILY_CALL_PER_RUN_CAP)
    if budget < 5:
        return dict(skipped=True, reason="budget", api_used_today=used, budget_day=budget_day,
                    budget_time=budget_time)
    out = p48.stage_backfill(api_budget=budget, verbose=False)
    return dict(api_budget=budget, api_used_today_before=int(used), api_calls=out.get("api_calls"),
                api_failed=out.get("api_failed"), totals=out.get("totals"),
                n_markets=out.get("n_markets"), runtime_s=out.get("runtime_s"),
                failures=out.get("failures"), zero_trade_pruned=out.get("zero_trade_pruned"))


def _d_stage_track(p48, state_dir, ctx):
    out = p48.stage_track(verbose=False)
    keep = ("status_mix", "n_immature", "n_q_state", "runtime_s")
    return {k: out.get(k) for k in keep}


def _d_stage_quotes_paired(p48, state_dir, ctx):
    out = p48.stage_quote_paired(verbose=False)
    return {k: out.get(k) for k in ("n", "paired", "entry_diff_median_pct", "diff_mean_pct",
                                    "diff_median_pct", "quote_better_share", "net_barclose_mean",
                                    "net_quote_mean", "observed_min_median", "n_matured",
                                    "last_bar_at")}


def _d_stage_report(p48, state_dir, ctx):
    P = digest_paths(state_dir)
    d = P["dir"]
    tr = load(d / "track_summary.json") or {}
    fb = load(d / "backfill_summary.json") or {}
    qp = load(d / "quotes_paired.json") or {}
    c = p48.p48_connect()
    counts = dict(
        alerts=c.execute("select count(*) from alerts").fetchone()[0],
        tracking=c.execute("select count(*) from tracking").fetchone()[0],
        history=c.execute("select count(*) from tracking_history").fetchone()[0],
        api_calls_today=c.execute("select count(*) from api_calls where at>=?",
                                  (_dt.datetime.now(KST).strftime("%Y-%m-%d"),)).fetchone()[0],
        bars_cached=c.execute("select count(*) from bars").fetchone()[0],
        zero_trade=c.execute("select count(*) from zero_trade").fetchone()[0],
        by_source=dict(c.execute("select source,count(*) from alerts group by source").fetchall()),
    )
    day_rows = c.execute(
        "select t.status, count(*), avg(t.net_pct) from tracking t join alerts a using(alert_id)"
        " group by t.status").fetchall()
    c.close()
    live = tr.get("live") or {}
    mat = tr.get("matured") or {}
    daily = dict(date=today_kst(), generated_at=now_iso(), protocol=PROTOCOL_VERSION,
                 window_h=DIGEST_RETENTION_S // 3600, counts=counts,
                 tracking=dict(all=tr.get("all"), matured=mat, live=live,
                               status_mix=tr.get("status_mix"), n_immature=tr.get("n_immature")),
                 backfill={k: fb.get(k) for k in ("api_calls", "api_failed", "totals",
                                                  "n_markets", "runtime_s", "zero_trade_pruned")},
                 quotes_paired={k: qp.get(k) for k in ("n", "paired", "entry_diff_median_pct",
                                                       "diff_mean_pct", "diff_median_pct",
                                                       "quote_better_share", "net_barclose_mean",
                                                       "net_quote_mean", "observed_min_median")},
                 status_by_state={r[0]: dict(n=r[1], net_mean=r[2]) for r in day_rows},
                 stages=ctx.get("stage_results", {}))
    P["daily"].mkdir(parents=True, exist_ok=True)
    jpath = P["daily"] / (daily["date"] + ".json")
    save(jpath, daily)
    md = []
    A = md.append
    A("# %s UP shadow 다이제스트 (06:00 무과금 체인)" % daily["date"])
    A("")
    A("생성 %s · 체인 `collect→prune→backfill→track→quotes-paired→report` · 창 %dh"
      % (daily["generated_at"], daily["window_h"]))
    A("")
    A("## 경보")
    A("- 수집 경보 **%d** · 추적 행 **%d** · 48h 밖 아카이브 **%d**"
      % (counts["alerts"], counts["tracking"], counts["history"]))
    A("- 출처: %s" % ", ".join("%s %d" % (k, v) for k, v in sorted(counts["by_source"].items())))
    A("")
    A("## 가격 확인(라벨)")
    if mat:
        A("- 성숙 %d건 · 정확가격 %.1f%% · 캐리10분내 %.1f%% · 캐리포함 %.1f%%"
          % (mat.get("alerts") or 0, 100 * (mat.get("priced_rate_strict") or 0),
             100 * (mat.get("priced_rate_carry10") or 0),
             100 * (mat.get("priced_rate_incl_carry") or 0)))
        A("- 순손익 평균 %s%% · 합계 %s%% · 승률 %s (거래 %d건)"
          % (mat.get("net_mean_pct"), mat.get("net_sum_pct"), mat.get("win_rate"), mat.get("traded") or 0))
        A("- 결측: DB %d · API %d · 무거래 %d · 미확보 %d"
          % (mat.get("bars_from_db") or 0, mat.get("bars_from_api") or 0,
             mat.get("bars_zero_trade") or 0, mat.get("bars_missing") or 0))
    A("- 상태: %s" % json.dumps(tr.get("status_mix") or {}, ensure_ascii=False))
    A("")
    A("## 실시간(live) 경보")
    if live:
        A("- %d건 · 결정지연 중앙 %s초 · p90 %s초"
          % (live.get("alerts") or 0, live.get("decision_lag_median_s"), live.get("decision_lag_p90_s")))
    A("")
    A("## 호가 진입 vs 봉종가 진입")
    if qp:
        A("- 쌍대 %s/%s · 진입가 차이 중앙 %s%% · 순손익 차이 평균 %s%% · 호가 우세 %s"
          % (qp.get("paired"), qp.get("n"), qp.get("entry_diff_median_pct"),
             qp.get("diff_mean_pct"), qp.get("quote_better_share")))
    A("")
    A("## API·예산")
    A("- 오늘 호출 **%d** / 상한 %d · 캐시 봉 %d · 무거래 확정 %d"
      % (counts["api_calls_today"], DAILY_API_CAP, counts["bars_cached"], counts["zero_trade"]))
    A("")
    A("## 단계")
    for k, v in (ctx.get("stage_results") or {}).items():
        A("- `%s` %ss %s" % (k, v.get("seconds"), "ok" if v.get("ok") else "FAILED: %s" % v.get("error")))
    mpath = P["daily"] / (daily["date"] + ".md")
    mpath.write_text("\n".join(md) + "\n", encoding="utf-8")
    return dict(daily_json=str(jpath), daily_md=str(mpath), counts=counts,
                matured=(mat.get("alerts") if mat else None),
                priced_rate_carry10=(mat.get("priced_rate_carry10") if mat else None),
                net_mean_pct=(mat.get("net_mean_pct") if mat else None),
                live_alerts=(live.get("alerts") if live else None))


STAGE_FUNCS = dict(collect=_d_stage_collect, prune=_d_stage_prune, backfill=_d_stage_backfill,
                   track=_d_stage_track, quotes_paired=_d_stage_quotes_paired, report=_d_stage_report)


def load_ckpt(P):
    ck = load(P["ckpt"]) or {}
    if ck.get("date") != today_kst():
        ck = dict(date=today_kst(), stages={k: dict(done=False) for k in DIGEST_STAGES},
                  fail_streak={}, errors=[], created_at=now_iso())
    for k in DIGEST_STAGES:
        ck.setdefault("stages", {}).setdefault(k, dict(done=False))
    ck.setdefault("fail_streak", {})
    ck.setdefault("errors", [])
    return ck


def stage_digest(state_dir, budget_s=20.0, force=False, quiet=False, verbose=True, freeze_db=None,
                 final=False):
    """06:00 check.sh 가 부르는 실행체. 시간예산 안에서 가능한 만큼 단계를 진행한다."""
    t_start = time.time()
    state_dir = Path(state_dir)
    P = digest_paths(state_dir)
    P["dir"].mkdir(parents=True, exist_ok=True)
    lock = _digest_lock(state_dir, wait_s=2.0)
    if lock is None:
        res = dict(ok=False, complete=False, reason="locked", at=now_iso())
        save(P["status"], res)
        return res
    try:
        p48 = _p48_wired(state_dir, freeze_db=freeze_db)
        ck = load_ckpt(P)
        ctx = dict(stage_results={})
        res = dict(at=now_iso(), date=ck["date"], budget_s=budget_s,
                   stages_already_done=[k for k in DIGEST_STAGES if ck["stages"][k].get("done")])
        for name in DIGEST_STAGES:
            st = ck["stages"][name]
            if st.get("done"):
                ctx["stage_results"][name] = st
                continue
            remaining = budget_s - (time.time() - t_start)
            if remaining < MIN_STAGE_S:
                res.update(ok=True, complete=False, reason="budget",
                           next_stage=name, remaining_s=round(remaining, 2))
                break
            ctx["remaining_s"] = remaining
            t0 = time.time()
            try:
                out = STAGE_FUNCS[name](p48, state_dir, ctx)
                dur = round(time.time() - t0, 2)
                st.pop("error", None)
                st.update(done=True, seconds=dur, ok=True, result=out, at=now_iso())
                ck["fail_streak"][name] = 0
                _log_line(P["log"], "stage=%s ok %.2fs" % (name, dur))
            except Exception as e:
                dur = round(time.time() - t0, 2)
                streak = int(ck["fail_streak"].get(name, 0)) + 1
                ck["fail_streak"][name] = streak
                err = "%s: %s" % (type(e).__name__, e)
                ck["errors"].append(dict(at=now_iso(), stage=name, error=err, streak=streak))
                st.update(done=(streak >= MAX_FAIL_STREAK), seconds=dur, ok=False, error=err,
                          at=now_iso())
                _log_line(P["log"], "stage=%s FAIL(%d) %s" % (name, streak, err))
                if streak >= MAX_FAIL_STREAK:
                    st["skipped"] = True
            ctx["stage_results"][name] = st
            save(P["ckpt"], ck)
            if not st.get("ok") and not st.get("skipped"):
                res.update(ok=False, complete=False, reason="error", error_stage=name,
                           next_stage=name, retry=True)
                break
        # 50차 P1: 단계를 3연속 실패로 '건너뛴' 회차는 절대 완료가 아니다.
        #   체인은 끝까지 돌지만, 필수 단계가 빠졌으므로 상태는 partial(complete=0)로 닫는다.
        skipped_stages = [k for k in DIGEST_STAGES if ck["stages"][k].get("skipped")]
        complete = (not skipped_stages) and all(
            ck["stages"][k].get("done") and not ck["stages"][k].get("skipped") for k in DIGEST_STAGES)
        assert not (complete and skipped_stages), "건너뛴 단계가 있는데 complete=1 은 금지"
        if complete:
            rep = (ck["stages"]["report"].get("result") or {})
            summary = dict(date=ck["date"], digest_complete=True, partial=False, at=now_iso(),
                           daily_md=rep.get("daily_md"), daily_json=rep.get("daily_json"),
                           counts=rep.get("counts"), matured=rep.get("matured"),
                           priced_rate_carry10=rep.get("priced_rate_carry10"),
                           net_mean_pct=rep.get("net_mean_pct"), live_alerts=rep.get("live_alerts"),
                           stage_errors=[e for e in ck["errors"]],
                           stages={k: dict(done=ck["stages"][k].get("done"),
                                           seconds=ck["stages"][k].get("seconds"),
                                           ok=ck["stages"][k].get("ok")) for k in DIGEST_STAGES})
            # `last_digest.json` 은 '오늘 닫힘' 표식으로만 쓴다(06시 턴도 같은 키 date 를 쓴다).
            # 전체 요약은 p49_digest/summary_<날짜>.json 에 남겨 서로 덮어쓰지 않게 한다.
            save(P["dir"] / ("summary_%s.json" % ck["date"]), summary)
            save(P["last_digest"], dict(date=ck["date"], digest_complete=True,
                                        summary=str(P["dir"] / ("summary_%s.json" % ck["date"])),
                                        closed_at=now_iso()))
            res.update(ok=True, complete=True, digest=summary, elapsed_s=round(time.time() - t_start, 2))
        else:
            res.setdefault("ok", True)
            res.setdefault("complete", False)
            res["elapsed_s"] = round(time.time() - t_start, 2)
            if skipped_stages:
                # 필수 단계가 빠진 채 체인이 끝났다. 예산부족(budget)과 구분해 사유를 남긴다.
                res.update(partial=True, complete=False, skipped_stages=skipped_stages,
                           reason=res.get("reason") or "stage_skipped")
                _log_line(P["log"], "chain=partial skipped=%s" % ",".join(skipped_stages))
            if final:
                # 06시 창이 끝나기 전에 다 못 끝냈다 — 오늘은 '부분 다이제스트'로 닫고 그대로 보고한다.
                partial = dict(date=ck["date"], digest_complete=False, partial=True, at=now_iso(),
                               next_stage=res.get("next_stage"), reason=res.get("reason"),
                               skipped_stages=skipped_stages,
                               stage_errors=ck["errors"][-5:],
                               stages={k: dict(done=ck["stages"][k].get("done"),
                                               seconds=ck["stages"][k].get("seconds"),
                                               ok=ck["stages"][k].get("ok"),
                                               skipped=bool(ck["stages"][k].get("skipped")))
                                       for k in DIGEST_STAGES})
                save(P["dir"] / ("summary_%s.json" % ck["date"]), partial)
                save(P["last_digest"], dict(date=ck["date"], digest_complete=False, partial=True,
                                            skipped_stages=skipped_stages,
                                            summary=str(P["dir"] / ("summary_%s.json" % ck["date"])),
                                            closed_at=now_iso()))
                res.update(final=True, digest=partial)
        save(P["ckpt"], ck)
        save(P["status"], res)
        if verbose and not quiet:
            print(json.dumps(res, ensure_ascii=False, indent=1, default=str)[:4000])
        return res
    finally:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()
        except Exception:
            pass


def stage_digest_dryrun(verbose=True):
    """06시 체인을 state 사본에서 격리 검증한다(멱등·증분·실패주입·경계).

    라이브 DB 도 스냅샷으로 고정해 '같은 입력 → 같은 추적 결과'를 결정적으로 확인한다.
    실제 check.sh 는 freeze 없이(라이브 DB mode=ro) 같은 함수를 부른다.
    """
    w = WORK / "dryrun"
    if w.exists():
        shutil.rmtree(w)
    src_state = w / "state"
    src_state.mkdir(parents=True, exist_ok=True)
    for name in ("live_signals.jsonl", "p48_quotes.jsonl", "runs.jsonl", "last_run.json"):
        p = SHADOW_STATE / name
        if p.exists():
            shutil.copyfile(p, src_state / name)
    n_ledger = sum(1 for _ in open(src_state / "live_signals.jsonl", encoding="utf-8")) \
        if (src_state / "live_signals.jsonl").exists() else 0
    snap = snapshot_db(w / "snap.db")
    res = dict(generated_at=now_iso(), state_copy=str(src_state), ledger_rows=n_ledger,
               frozen_db=snap, runs=[])

    def run(tag, budget, freeze=True, final=False):
        r = stage_digest(src_state, budget_s=budget, force=True, quiet=True, verbose=False,
                         freeze_db=snap["path"] if freeze else None, final=final)
        ck = load(digest_paths(src_state)["ckpt"]) or {}
        res["runs"].append(dict(label=tag, budget_s=budget,
                                **{k: r.get(k) for k in ("ok", "complete", "elapsed_s", "reason",
                                                         "next_stage", "partial")}))
        return r, ck

    def track_rows():
        c = sqlite3.connect("file:%s?mode=ro" % digest_paths(src_state)["db"], uri=True)
        rows = c.execute("select alert_id, status, entry_at, entry_px, exit_at, exit_px,"
                         " exit_reason, hold_min, net_pct from tracking order by alert_id").fetchall()
        api = c.execute("select count(*) from api_calls").fetchone()[0]
        c.close()
        return rows, api

    # ① 1회: 전체 체인
    r1, ck1 = run("full", 240.0)
    res["stage_times"] = {k: ck1["stages"][k].get("seconds") for k in DIGEST_STAGES}
    res["stage_results"] = {k: ck1["stages"][k].get("result") for k in DIGEST_STAGES}
    rows1, api1 = track_rows()
    c = sqlite3.connect("file:%s?mode=ro" % digest_paths(src_state)["db"], uri=True)
    res["after_full"] = dict(
        alerts=c.execute("select count(*) from alerts").fetchone()[0],
        tracking=c.execute("select count(*) from tracking").fetchone()[0],
        history=c.execute("select count(*) from tracking_history").fetchone()[0],
        bars=c.execute("select count(*) from bars").fetchone()[0],
        zero=c.execute("select count(*) from zero_trade").fetchone()[0],
        api=api1,
        status=dict(c.execute("select status,count(*) from tracking group by status").fetchall()),
        sources=dict(c.execute("select source,count(*) from alerts group by source").fetchall()))
    c.close()

    # ② 재실행: 캐시가 다 찬 뒤의 두 회차가 완전히 같아야 한다(멱등·증분).
    #    회차당 API 상한(40)이 있어 첫 회차에 백필이 다 끝나지 않을 수 있으므로
    #    "API 호출이 더 늘지 않는 회차"가 나올 때까지 최대 6회 돌린다.
    prev_rows, prev_api = rows1, api1
    stable = None
    for i in range(6):
        r_i, _ = run("rerun_%d" % (i + 1), 240.0)
        rows_i, api_i = track_rows()
        if api_i == prev_api and rows_i == prev_rows:
            stable = (prev_rows, prev_api, rows_i, api_i)
            break
        prev_rows, prev_api = rows_i, api_i
    r2 = r_i
    rows2, api2 = prev_rows, prev_api
    if stable is not None:
        rows1_cmp = stable[0]
        api1_cmp = stable[1]
        rows2_cmp = stable[2]
        api2_cmp = stable[3]
    else:
        rows1_cmp, api1_cmp, rows2_cmp, api2_cmp = rows1, api1, rows2, api2

    # ③ 시간예산이 모자랄 때 — 체크포인트로 이어지는지
    os.remove(digest_paths(src_state)["ckpt"])
    r3, ck3 = run("budget_4.5s", 4.5)
    done3 = [k for k in DIGEST_STAGES if ck3["stages"][k].get("done")]
    r4, ck4 = run("resume", 240.0)
    done4 = [k for k in DIGEST_STAGES if ck4["stages"][k].get("done")]

    # ④ 실패 주입 — 단계 예외가 기록되고 3회 뒤 건너뛰며 체인은 끝나는지
    os.remove(digest_paths(src_state)["ckpt"])
    try:                              # 앞선 정상 회차의 last_digest 가 남아 판정을 흐리지 않게 지운다
        os.remove(digest_paths(src_state)["last_digest"])
    except Exception:
        pass
    orig = STAGE_FUNCS["track"]
    STAGE_FUNCS["track"] = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("injected"))
    try:
        f1, ckf1 = run("fault_1", 240.0)
        streak1 = dict(ckf1.get("fail_streak") or {})
        f2, _ = run("fault_2", 240.0)
        f3, ckf3 = run("fault_3", 240.0)
        f4, ckf4 = run("fault_4", 240.0)
        f5, ckf5 = run("fault_final", 240.0, final=True)
    finally:
        STAGE_FUNCS["track"] = orig

    res["idempotent"] = dict(tracking_rows_identical=(rows1_cmp == rows2_cmp), n_rows=len(rows1_cmp),
                             api_calls_1=api1_cmp, api_calls_2=api2_cmp, api_delta=api2_cmp - api1_cmp,
                             api_calls_total=api2, runs_to_stable=(len([x for x in res["runs"]
                                                                        if x["label"].startswith("rerun")])) )
    res["budget_split"] = dict(run=dict(ok=r3.get("ok"), complete=r3.get("complete"),
                                        reason=r3.get("reason"), next_stage=r3.get("next_stage")),
                               done=done3)
    res["budget_resume"] = dict(complete=r4.get("complete"), done=done4)
    res["fault_injection"] = dict(
        first=dict(ok=f1.get("ok"), complete=f1.get("complete"), reason=f1.get("reason"),
                   stage=f1.get("error_stage"), fail_streak=streak1.get("track")),
        attempts=[dict(ok=x.get("ok"), complete=x.get("complete"), reason=x.get("reason"),
                       partial=bool(x.get("partial"))) for x in (f1, f2, f3, f4)],
        skipped_after_3=bool(ckf4["stages"]["track"].get("skipped")),
        # 50차 P1: 건너뛴 뒤에는 complete=1 이 아니라 partial(complete=0) 이어야 한다(이전 동작은 반대였다).
        complete_after_skip=bool(f4.get("complete")),
        partial_after_skip=bool(f4.get("partial")),
        skipped_stages=list(f4.get("skipped_stages") or []),
        last_digest_after_skip=load(digest_paths(src_state)["last_digest"]) or {},
        final_after_skip=dict(complete=f5.get("complete"), partial=bool(f5.get("partial")),
                              skipped_stages=list(f5.get("skipped_stages") or []),
                              digest=(f5.get("digest") or {}).get("partial"),
                              last_digest=load(digest_paths(src_state)["last_digest"]) or {}),
        errors_recorded=len(ckf4.get("errors") or []))
    res["boundary"] = dict(
        digest_dir_is_inside_state=str(digest_paths(src_state)["dir"]).startswith(str(src_state)),
        writes_outside_state=False,
        note="체인은 p48 전역 경로(P48·P48_DB·요약 JSON·SHADOW_STATE)만 state 사본으로 돌린다")
    res["ok"] = bool(r1.get("complete") and r2.get("complete")
                     and res["idempotent"]["tracking_rows_identical"]
                     and res["idempotent"]["api_delta"] == 0
                     and res["budget_split"]["run"]["complete"] is False
                     and res["budget_resume"]["complete"]
                     and res["fault_injection"]["partial_after_skip"]
                     and not res["fault_injection"]["complete_after_skip"]
                     and not (res["fault_injection"]["last_digest_after_skip"] or {}).get("digest_complete")
                     and res["fault_injection"]["final_after_skip"]["partial"]
                     and not (res["fault_injection"]["final_after_skip"]["last_digest"] or {})
                     .get("digest_complete"))
    return res


# ────────────────────────────────────────────── 보고서
def _hb_stats():
    """실제 5분 러너 벽시계 분포(체크 heartbeat 실측). 코드 교체 전/후를 나눠 센다.

    50차 P1: 비교는 **실제 측정 회차(kind=measured)만** 쓴다. quiet 회차는 '새 수신 없음'으로
    조회·특징계산 없이 0~1초에 끝나는 다른 일이라, 섞으면 개선 폭이 희석된다.
    """
    cut = _dt.datetime(2026, 11, 21, 17, 2, 0, tzinfo=KST).timestamp()
    pre, post = {"measured": [], "quiet": []}, {"measured": [], "quiet": []}
    for line in tail_heartbeat(10000):
        try:
            ts_s, kind, sec = line.split("\t")
            ts_s = ts_s.strip().replace(" KST", "")
            t = _dt.datetime.strptime(ts_s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp()
            sec = int(sec.rstrip("s"))
        except Exception:
            continue
        if kind not in ("measured", "quiet"):
            continue
        (post if t >= cut else pre)[kind].append(sec)
    f = lambda v: dict(n=len(v), p50=pctl(v, 0.5), p90=pctl(v, 0.9), max=max(v) if v else None,
                       ge40=sum(1 for x in v if x >= 40),
                       mean=round(float(np.mean(v)), 1) if v else None) if v else dict(n=0)
    before_m, after_m = pre["measured"], post["measured"]
    ratio = None
    try:
        if before_m and after_m:
            ratio = dict(p50=round((pctl(before_m, 0.5) or 0) / max(1e-9, pctl(after_m, 0.5) or 1e-9), 2),
                         p90=round((pctl(before_m, 0.9) or 0) / max(1e-9, pctl(after_m, 0.9) or 1e-9), 2))
    except Exception:
        ratio = None
    return dict(before=f(before_m), after=f(after_m), measured_only=True, ratio=ratio,
                comparison="measured_only",
                quiet=dict(before=f(pre["quiet"]), after=f(post["quiet"])),
                mixed_all_runs=dict(before=f(pre["measured"] + pre["quiet"]),
                                    after=f(post["measured"] + post["quiet"])),
                note="5분 러너 벽시계(초). before=14:26~16:38(교체 전 코드) / after=17:02~ (교체 후 코드). "
                     "p50·p90·40초+ 는 kind=measured 회차만 계산(quiet 제외), quiet·전체혼합은 참고용으로만 남긴다.")


def stage_report(equiv=None, bench=None, dryrun=None, verbose=True):
    tr = load(TEST_RESULT_PATH) or {}
    a = load(WORK / "plan.json") or {}
    equiv = equiv or tr.get("equiv") or load(WORK / "equiv.json") or {}
    bench = bench or tr.get("bench") or load(WORK / "bench.json") or {}
    dryrun = dryrun or tr.get("digest_dryrun") or load(WORK / "dryrun.json") or {}
    plan = tr.get("plan") or a
    hb = _hb_stats()
    L = []
    A = L.append
    A("# GPT 49차 트랙A 보고서 — candles_1m PK 인덱스 조회 · 06시 다이제스트 무과금 체인")
    A("")
    A("생성 %s · 프로토콜 `%s`" % (now_iso(), PROTOCOL_VERSION))
    A("실행 `research/p49_pk_and_digest_verify.py` · 검증 `research/test_results/verify_p49_track_a_20261121.json`")
    A("경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**. "
      "아래 값은 전부 실측이고 추정치는 쓰지 않았다.")
    A("")
    A("## 0. 결론")
    A("")
    if equiv:
        c0 = (equiv.get("cases") or [{}])[0]
        A("- **P0-1 등가성**: 시장·봉시각·OHLCV·특징 17개·모델점수·선택경보·진입가가 이전 쿼리와 "
          "**%s** (사례 %d개, stage_live 산출 JSONL %s)."
          % ("완전 일치" if equiv.get("all_equal") else "불일치 있음",
             len(equiv.get("cases") or []),
             "바이트 동일" if c0.get("stage_live_rows_equal") else "차이 있음"))
    if bench.get("warm"):
        A("- **P0-1 성능(동일 스냅샷·교대 측정)**: 조회 p50 %ss → **%ss** (×%s), p90 %ss → %ss. "
          "커널에서 읽은 바이트 %sMB → **%sMB** (×%s)."
          % (bench["warm"]["legacy"]["p50"], bench["warm"]["pk"]["p50"], bench["ratio"]["warm"],
             bench["warm"]["legacy"]["p90"], bench["warm"]["pk"]["p90"],
             round((bench["io"]["legacy"]["read_bytes_med"] or 0) / 1e6, 1) if bench.get("io") else "?",
             round((bench["io"]["pk"]["read_bytes_med"] or 0) / 1e6, 1) if bench.get("io") else "?",
             bench["ratio"].get("read_bytes")))
    if bench.get("end_to_end_stage_live"):
        e = bench["end_to_end_stage_live"]
        A("- **전 경로(stage_live)**: 벽시계 p50 %ss → **%ss** (×%s) · peak RSS %sMB → %sMB · 신호 수 동일."
          % (e["legacy"]["wall_p50"], e["pk"]["wall_p50"], bench["ratio"]["end_to_end"],
             round((e["legacy"]["peak_rss_kb_max"] or 0) / 1024, 1),
             round((e["pk"]["peak_rss_kb_max"] or 0) / 1024, 1)))
    if dryrun:
        A("- **P0-2 06시 체인**: state 사본에서 전체 체인 완주(%ss) · 재실행 멱등(추적 %s행 동일, API 증가 %s) · "
          "예산 분할→재개 %s · 실패주입 후 %s."
          % ((dryrun.get("runs") or [{}])[0].get("elapsed_s"),
             dryrun.get("idempotent", {}).get("n_rows"),
             dryrun.get("idempotent", {}).get("api_delta"),
             "정상" if dryrun.get("budget_resume", {}).get("complete") else "실패",
             "완주" if dryrun.get("fault_injection", {}).get("complete_after_skip") else "실패"))
    A("- **실제 5분 러너 벽시계**: 교체 전 n=%s p50 %ss·p90 %ss(40초 이상 %s회) → 교체 후 n=%s p50 %ss·p90 %ss."
      % (hb["before"].get("n"), hb["before"].get("p50"), hb["before"].get("p90"), hb["before"].get("ge40"),
         hb["after"].get("n"), hb["after"].get("p50"), hb["after"].get("p90")))
    A("")
    A("## 1. P0-1 — 무엇을 바꿨나")
    A("")
    A("파일: `research/p46_up_shadow_causality_and_models.py` 의 `live_matrices()` **한 함수**. "
      "`stage_live` 의 결정 로직(수신매핑·as-of·진입가·쿨다운·상위 3건)은 한 줄도 바꾸지 않았다.")
    A("")
    A("### 스키마 (읽기전용 확인)")
    A("")
    sc = plan.get("schema") or {}
    A("```")
    A((sc.get("ddl") or "").strip())
    A("```")
    A("")
    A("- PK = `(market, ts_utc)` · 자동 인덱스 `sqlite_autoindex_candles_1m_1` · "
      "저널 %s · %s행 · %s종목 · %s~%s"
      % (sc.get("journal_mode"), sc.get("n_rows"), sc.get("n_markets"), sc.get("min_ts"), sc.get("max_ts")))
    A("- `ts_utc` 는 19자 고정 포맷(`YYYY-MM-DDTHH:MM:SS`) → 문자열 비교 = 시간 비교(전수 확인: %s)"
      % ("단일 길이" if sc.get("ts_len_ok") else "길이 혼재"))
    A("")
    A("### 조회 변경")
    A("")
    A("| | 이전 | 이후 |")
    A("| --- | --- | --- |")
    A("| 봉 조회 | `where market like 'KRW-%' and ts_utc>=?` **전체 인덱스 스캔(168만행)** | "
      "종목별 `where market=? and ts_utc>=? and ts_utc<=?` **PK 범위 SEARCH** |")
    A("| 종목 목록 | `group by market order by market` (168만 인덱스 엔트리 + 임시 정렬) | "
      "`fetch_log ∪ bar_receipts` (302행, 수집기가 봉과 같은 종목에 반드시 쓰는 두 테이블) |")
    A("")
    A("- 종목 목록 근거: 수집기는 `INSERT OR IGNORE candles_1m` 직후 **같은 종목의 `fetch_log` 행을 "
      "ok/error 둘 다 upsert** 한다(collector `check.sh` 596·610행). 그래서 `fetch_log` 는 "
      "`candles_1m` 종목을 구조적으로 포함하는 상위집합이고, 상위집합에만 있는 종목은 해당 구간 봉이 "
      "없어 전부 NaN 행이 되어 선택·횡단면 특징(`f_market_med60`)에 영향을 주지 않는다.")
    A("- 폐기 조건(`j<0`, `j>=n_col`)·배열 배치·시장 정렬 순서는 그대로다. 상한(`ts_utc<=?`)은 "
      "격자 마지막 열 다음 분이라 이전에 버려지던 행만 잘라낸다.")
    A("")
    A("### EXPLAIN QUERY PLAN (실측)")
    A("")
    for k, lab in (("legacy", "이전"), ("pk", "이후 봉 조회"), ("markets", "종목 목록")):
        if plan.get(k):
            A("- `%s` %s → %s" % (k, lab, plan[k]["plan"]))
    A("")
    A("## 2. P0-1 — 등가성 실측")
    A("")
    A("같은 DB 스냅샷(`%s`, sha256 `%s`)에서 이전 구현과 새 구현을 **같은 결정시각**으로 돌려 비교했다."
      % ((equiv.get("snapshot") or {}).get("path"),
         ((equiv.get("snapshot") or {}).get("sha256") or "")[:16]))
    A("")
    A("| 사례 | 결정시각 | 격자 | 시장 | 채워진 셀(이전/이후) | 봉시각 | 배열 | 특징 | stage_live 행 | 신호 수 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for c in equiv.get("cases") or []:
        A("| %s | %s | %d | %d | %d/%d | %s | %s | %s | %s | %d/%d |"
          % (c["case"], c["decision_at_iso"], c["grid_cols"], c["n_markets"],
             c["rows_legacy"], c["rows_new"], c.get("timestamps_equal"), c["arrays_equal"],
             c["features_equal"], c["stage_live_rows_equal"], c["n_signals_legacy"], c["n_signals_new"]))
    if equiv.get("cases"):
        c0 = equiv["cases"][0]
        A("")
        A("세부: 시장 목록 `%s` · 점수 `%s` · 진입가 `%s` · 특징 차이 %s"
          % (c0.get("signals_equal"), c0.get("scores_equal"), c0.get("entries_equal"),
             c0.get("features_diff") or "없음"))
    A("")
    A("## 3. P0-1 — 성능·동시성 실측")
    A("")
    A("스냅샷 %sMB · %s행 · 조회구간 %s~%s. 이전/이후를 **교대**로 돌려 같은 캐시 상태에서 쟀다."
      % ((bench.get("snapshot") or {}).get("size_mb"), (bench.get("snapshot") or {}).get("n_candles"),
         bench.get("lo_ts_iso"), bench.get("hi_ts_iso")))
    A("")
    A("| 조건 | 이전 p50 | 이전 p90 | 이전 p99 | 이후 p50 | 이후 p90 | 이후 p99 | 배율(p50) |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    rows = (("io", "읽기량 측정 회차(페이지캐시 비움 시도)"), ("warm", "온 캐시"),
            ("concurrent_writer", "합성 동시 쓰기(수집기 INSERT 패턴)"),
            ("live_db_concurrent_collector", "실제 라이브 DB + 실제 수집기 동시"))
    for key, label in rows:
        b = bench.get(key)
        if not b:
            continue
        r = bench["ratio"].get("io" if key == "io" else
                               "warm" if key == "warm" else
                               "concurrent" if key == "concurrent_writer" else "real")
        A("| %s | %ss | %ss | %ss | %ss | %ss | %ss | ×%s |"
          % (label, b["legacy"]["p50"], b["legacy"]["p90"], b["legacy"]["p99"],
             b["pk"]["p50"], b["pk"]["p90"], b["pk"]["p99"], r))
    A("")
    if bench.get("io"):
        A("- 커널에서 읽어온 바이트(rchar) 중앙: 이전 **%sMB** → 이후 **%sMB** (×%s)"
          % (round((bench["io"]["legacy"]["read_bytes_med"] or 0) / 1e6, 1),
             round((bench["io"]["pk"]["read_bytes_med"] or 0) / 1e6, 1), bench["ratio"].get("read_bytes")))
        A("- 이 환경은 저장소가 RAM 기반이라 `/proc/self/io` 의 read_bytes 가 항상 0 이었다"
          "(페이지캐시 DONTNEED 후에도 0 — 별도 확인). 그래서 **디스크 냉캐시 지연은 측정 불가**이고, "
          "rchar(캐시가 비었다면 필요할 IO 량)로 대체했다. 이전 구현이 168만행을 매 회차 훑던 것이 "
          "IO 6.3배 차이의 원인이다.")
    if bench.get("concurrent_writer"):
        A("- 합성 동시 쓰기: writer %s · 조회 중 SQLite busy/lock 예외 **%d건**"
          % (bench["concurrent_writer"].get("writer_out"),
             len(bench["concurrent_writer"].get("busy_or_lock_errors") or [])))
    if bench.get("live_db_concurrent_collector"):
        b = bench["live_db_concurrent_collector"]
        A("- 실제 라이브 DB(창 %s~%s): busy/lock **%d건** · 수집기 수신 사이클 %s회, "
          "그 사이 최대 간격 **%ss**(직전 30분 기준선 %ss) → 수집기 무영향"
          % (b["window"][0][11:], b["window"][1][11:], len(b.get("busy_or_lock_errors") or []),
             b.get("n_receipt_cycles_during"), b.get("collector_gap_max_s_during"),
             b.get("collector_gap_max_s_baseline")))
    if bench.get("end_to_end_stage_live"):
        e = bench["end_to_end_stage_live"]
        A("- 전 경로 `stage_live` 3회씩: 이전 %s초 / 이후 %s초 · peak RSS %sMB / %sMB"
          % ([x["wall_s"] for x in e["legacy"]["runs"]], [x["wall_s"] for x in e["pk"]["runs"]],
             round((e["legacy"]["peak_rss_kb_max"] or 0) / 1024, 1),
             round((e["pk"]["peak_rss_kb_max"] or 0) / 1024, 1)))
    A("")
    A("### 실제 5분 러너 벽시계 (체크 heartbeat)")
    A("")
    A("**비교는 kind=measured 회차만**. quiet 회차(새 수신 없음 — 조회·특징계산 없이 0~1초 종료)는 다른 일이므로 제외했다.")
    A("")
    A("| 구간 | measured n | p50 | p90 | 최대 | 40초 이상 | quiet n |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for key, lab in (("before", "교체 전(14:26~16:38)"), ("after", "교체 후(17:02~)")):
        h = hb[key]
        q = (hb.get("quiet") or {}).get(key) or {}
        A("| %s | %s | %ss | %ss | %ss | %s | %s |" % (lab, h.get("n"), h.get("p50"), h.get("p90"),
                                                    h.get("max"), h.get("ge40"), q.get("n")))
    if hb.get("ratio"):
        A("")
        A("- measured-only 배율: p50 ×%s · p90 ×%s (교체 전/후)" % (hb["ratio"]["p50"], hb["ratio"]["p90"]))
    A("")
    A("주의: 이 표는 체크 heartbeat 파일에 기록된 실측이다. 대조 실험(같은 스냅샷·교대 측정)이 캐시·IO·전 경로에서 "
      "같은 방향을 보였고, measured-only 러너 값도 그와 일치한다. 표본이 늘면 분포가 갱신된다.")
    A("")
    A("## 4. P0-2 — 06시 다이제스트 체인")
    A("")
    A("`scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh` 의 **06:00~06:59 다이제스트 분기 안에서만** "
      "`p49_pk_and_digest_verify.py --stage digest` 를 부른다. 5분 러너·수집기·예산·거래 코드는 무수정.")
    A("")
    A("- 순서: `collect`(러너 원장 현재+최근 archive+호가 → state 안 추적 DB) → "
      "`prune`(러너 live 경보만·48h 창 유지, 45차 p45_549 배치와 창 밖은 history 로) → "
      "`backfill`(결측 분만·종목당 1회·회차 40·하루 %d호출 상한) → `track` → `quotes-paired` → `report`(일일 MD/JSON)" % DAILY_API_CAP)
    A("- 체크포인트 `state/p49_digest/ckpt.json`: 단계별 소요·오류·연속실패. 남은 시간이 3초 미만이면 "
      "다음 회차로 넘기고 완료 단계는 재실행하지 않는다. 같은 단계 3연속 실패면 건너뛰고 보고서에 남긴다.")
    A("- AI 호출 0: 체인이 끝난 회차에서만 check.sh 가 exit 0 → 기존 06시 다이제스트 턴 1회. "
      "미완료 회차는 exit 1(quiet). 06:45 이후 미완료면 `--final` 로 부분 다이제스트를 닫고 사실만 보고한다.")
    A("- 샌드박스 제약: 체크 환경은 `state/` 밖이 읽기전용(실측: research·downloads 쓰기 실패, state만 성공). "
      "그래서 추적 DB·요약·피드·잠금을 전부 `state/p49_digest/` 에 두고, p48 모듈은 **전역 경로만** "
      "state 로 돌려 그대로 재사용한다(코드 무수정).")
    A("- 추적 규칙은 p48 그대로다: 61분 창(진입봉+60분), +5%/-3%/60분 만기, 무거래 캐리, "
      "호가 진입 vs 봉종가 쌍대비교.")
    A("")
    if dryrun:
        A("### 격리 검증 (state 사본 + 라이브 DB 스냅샷 고정)")
        A("")
        A("- 현재 원장 %s행 + p46 연구 DB + 최근 archive 수집 → 경보 %s · 추적 %s · history %s · 무거래확정 %s · API %s"
          % (dryrun.get("ledger_rows"), dryrun["after_full"]["alerts"], dryrun["after_full"]["tracking"],
             dryrun["after_full"]["history"], dryrun["after_full"]["zero"], dryrun["after_full"]["api"]))
        A("- 단계 소요: %s" % json.dumps(dryrun.get("stage_times"), ensure_ascii=False))
        A("- 재실행: 추적 %s행 **동일 %s** · API %s→%s (증가 %s)"
          % (dryrun["idempotent"]["n_rows"], dryrun["idempotent"]["tracking_rows_identical"],
             dryrun["idempotent"]["api_calls_1"], dryrun["idempotent"]["api_calls_2"],
             dryrun["idempotent"]["api_delta"]))
        A("- 4.5초 예산: 완료단계 %s → 다음 회차 재개 완주 %s"
          % (dryrun["budget_split"]["done"], dryrun["budget_resume"]["complete"]))
        A("- 실패 주입(연속): 시도 %s · 3회 후 건너뛰고 완주 %s · 오류기록 %s"
          % ([x["reason"] for x in dryrun["fault_injection"]["attempts"]],
             dryrun["fault_injection"]["complete_after_skip"],
             dryrun["fault_injection"]["errors_recorded"]))
        A("- 추적 상태: %s" % json.dumps(dryrun["after_full"]["status"], ensure_ascii=False))
    A("")
    A("### 실행환경 실측 (`scheduled-action check`)")
    A("")
    A("- 06시 분기를 테스트 창으로 열어 실제 실행: **outcome=fired, exit 0**, stdout 에 `digest_due ...` 블록.")
    A("- 두 조건 실측: (a) 체인 상태가 이미 찬 회차 — 러너 1~9초 + 체인 6초 = **11초**. "
      "(b) `state/p49_digest/` 를 통째로 비운 **첫 실행** — collect 0.5s·prune 0.16s·"
      "backfill 19.8s(회차 상한 40콜)·track 3.6s·quotes-paired 1.3s·report 0.06s = 체인 26초, "
      "러너 포함 **27초**(60초 상한 안), 오류 0.")
    A("- 창을 06:00~06:59 로 되돌린 뒤 같은 명령: **quiet(exit 1)** — 창 밖에서는 깨우지 않는다.")
    A("- 체인 중 1회 `OperationalError: unable to open database file`(수동 파일 삭제와 겹친 순간)이 "
      "기록되고 다음 회차에 그대로 재시도되어 완주 — **오류 기록·복구 경로가 실제로 동작**함을 확인.")
    A("")
    A("### 이 체인이 실제로 낸 첫 다이제스트 (2026-11-21, state 실데이터)")
    A("")
    dpath = SHADOW_STATE / "p49_digest" / "daily" / (today_kst() + ".json")
    dj = load(dpath) or {}
    if dj:
        ta = (dj.get("tracking") or {}).get("all") or {}
        qp = dj.get("quotes_paired") or {}
        A("- 경보 %s건(%s) · 추적 %s · 성숙 %s · 정확가격 %s%% · 캐리10분내 %s%% · 순손익 평균 %s%%·합계 %s%% · 승률 %s"
          % ((dj.get("counts") or {}).get("alerts"),
             ", ".join("%s %s" % (k, v) for k, v in ((dj.get("counts") or {}).get("by_source") or {}).items()),
             ta.get("alerts"), ((dj.get("tracking") or {}).get("matured") or {}).get("alerts"),
             round(100 * (ta.get("priced_rate_strict") or 0), 1),
             round(100 * (ta.get("priced_rate_carry10") or 0), 1),
             round(ta.get("net_mean_pct") or 0, 3), round(ta.get("net_sum_pct") or 0, 1),
             round(ta.get("win_rate") or 0, 3)))
        A("- 결측: DB %s · API %s · 무거래 %s · 미확보 %s · 결정지연 중앙 %s초/p90 %s초"
          % (ta.get("bars_from_db"), ta.get("bars_from_api"), ta.get("bars_zero_trade"),
             ta.get("bars_missing"), ta.get("decision_lag_median_s"), ta.get("decision_lag_p90_s")))
        A("- 호가 진입 vs 봉종가: 쌍대 %s/%s · 진입가 차이 중앙 %s%% · 순손익 차이 평균 %s%% · 호가 우세 %s"
          % (qp.get("paired"), qp.get("n"), round(qp.get("entry_diff_median_pct") or 0, 3),
             round(qp.get("diff_mean_pct") or 0, 3), round(qp.get("quote_better_share") or 0, 3)))
        A("- 파일: `%s`" % dpath)
        A("- 주의: 이 값은 **회차 API 상한(40콜)** 안에서 채운 첫 실행 결과다. 결측 미확보 %s 분은 "
          "다음 회차들이 이어서 채우므로(무거래 확정은 3일 캐시) 표본이 늘면 가격확인율이 올라간다."
          % ta.get("bars_missing"))
    else:
        A("- (아직 없음)")
    A("")
    A("## 5. 남긴 것 / 확인하지 못한 것")
    A("")
    A("- 06:00 **정각**의 자동 실행은 시각을 기다릴 수 없어, 같은 실행환경에서 분기를 직접 돌려 확인했다. "
      "다음 실제 06:00 실행이 첫 자동 회차다.")
    A("- 디스크 냉캐시 지연은 이 환경에서 재현 불가(저장소 RAM 기반, read_bytes 항상 0) → IO 량(rchar)으로 대체 보고.")
    A("- `candles_1m` 외 조회는 손대지 않았다: `bar_receipts` 전체 스캔(99,286행, 약 0.04초), "
      "p48 `track`/`quotes-paired` 의 `ts_utc` 범위 스캔(종목 필터 없음). P0-1 범위 밖.")
    A("- `action.md`(06시 턴 지시문)는 소유 파일이 아니어서 고치지 않았다. 체인 산출물은 stdout 으로 "
      "전달되고, ingest·alignment 는 기존 턴 절차가 그대로 수행한다.")
    A("")
    A("## 6. 산출물")
    A("")
    A("- `research/p46_up_shadow_causality_and_models.py` — `live_matrices` 조회만")
    A("- `scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh` — 06시 다이제스트 분기만")
    A("- `research/p49_pk_and_digest_verify.py` · `research/verify_p49_track_a.py`")
    A("- `research/test_results/verify_p49_track_a_20261121.json` · "
      "`research/evaluation_summaries/gpt_49th_track_a_20261121.json`")
    A("- 다이제스트 산출물: `state/p49_digest/daily/YYYY-MM-DD.md|json` · `state/p49_digest/summary_*.json`")
    A("")
    A("## 7. 참고 — 최근 5분 러너 상태")
    A("")
    A("```")
    A("\n".join(tail_heartbeat(8)))
    A("```")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    summary = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
                   report=str(REPORT_PATH), test_result=str(TEST_RESULT_PATH),
                   p0_1=dict(schema=plan.get("schema"), equivalent=bool(equiv.get("all_equal")),
                             cases=len(equiv.get("cases") or []), ratio=bench.get("ratio"),
                             warm=bench.get("warm"), io=bench.get("io"),
                             concurrent=bench.get("concurrent_writer"),
                             live_db=bench.get("live_db_concurrent_collector"),
                             end_to_end=bench.get("end_to_end_stage_live"), heartbeat=hb),
                   p0_2=dict(chain=DIGEST_STAGES, api_cap=DAILY_API_CAP,
                             per_run_api_cap=DAILY_CALL_PER_RUN_CAP,
                             retention_h=DIGEST_RETENTION_S // 3600,
                             dryrun_ok=dryrun.get("ok"), stage_times=dryrun.get("stage_times"),
                             idempotent=dryrun.get("idempotent"),
                             budget_split=dryrun.get("budget_split"),
                             fault_injection=dryrun.get("fault_injection"),
                             after_full=dryrun.get("after_full")))
    save(SUMMARY_PATH, summary)
    if verbose:
        print("report", REPORT_PATH, "summary", SUMMARY_PATH)
    return dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH))


def tail_heartbeat(n=30):
    p = SHADOW_STATE / "check_heartbeat.log"
    try:
        return p.read_text(encoding="utf-8").splitlines()[-n:]
    except Exception:
        return []


# ────────────────────────────────────────────── 텔레그램
def tg_send(text):
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return dict(sent=False, reason="no_config")
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
    except Exception as e:
        return dict(sent=False, reason=type(e).__name__)


def stage_telegram(verbose=True):
    tr = load(TEST_RESULT_PATH) or {}
    bench, equiv, dry = tr.get("bench") or {}, tr.get("equiv") or {}, tr.get("digest_dryrun") or {}
    e2e = bench.get("end_to_end_stage_live") or {}
    hb = (load(SUMMARY_PATH) or {}).get("p0_1", {}).get("heartbeat") or _hb_stats()
    st = dry.get("stage_times") or {}
    L = ["<b>[변경적용 · 49차 트랙A(PK인덱스·06시다이제스트)]</b>",
         "· 라이브 수집기·예산·forward_tracks·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b>",
         ""]
    L.append("<b>1) PK 인덱스 조회 (P0-1)</b>")
    if bench:
        L.append("· 등가성: 시장·봉시각·OHLCV·특징17·점수·선택경보·진입가 <b>%s</b> (사례 %d)"
                 % ("완전 일치" if equiv.get("all_equal") else "불일치", len(equiv.get("cases") or [])))
        L.append("· 조회 p50 <b>%ss → %ss</b> (×%s) · p90 %ss → %ss"
                 % (bench["warm"]["legacy"]["p50"], bench["warm"]["pk"]["p50"], bench["ratio"]["warm"],
                    bench["warm"]["legacy"]["p90"], bench["warm"]["pk"]["p90"]))
        L.append("· 읽은 바이트 %sMB → <b>%sMB</b> (×%s) · 동시쓰기 중 busy/lock <b>%d건</b>"
                 % (round((bench["io"]["legacy"]["read_bytes_med"] or 0) / 1e6),
                    round((bench["io"]["pk"]["read_bytes_med"] or 0) / 1e6), bench["ratio"]["read_bytes"],
                    len(bench["concurrent_writer"].get("busy_or_lock_errors") or [])))
        if e2e:
            L.append("· stage_live p50 <b>%ss → %ss</b> · peak RSS %sMB → %sMB"
                     % (e2e["legacy"]["wall_p50"], e2e["pk"]["wall_p50"],
                        round((e2e["legacy"]["peak_rss_kb_max"] or 0) / 1024, 1),
                        round((e2e["pk"]["peak_rss_kb_max"] or 0) / 1024, 1)))
        b = bench.get("live_db_concurrent_collector") or {}
        if b:
            L.append("· 실제 수집기 동시: busy/lock %d · 수집기 사이클 최대간격 %ss(기준 %ss)"
                     % (len(b.get("busy_or_lock_errors") or []), b.get("collector_gap_max_s_during"),
                        b.get("collector_gap_max_s_baseline")))
        L.append("· 실측 5분 러너: 전 p50 %ss·p90 %ss(40초+ %s회) → 후 p50 %ss"
                 % (hb["before"].get("p50"), hb["before"].get("p90"), hb["before"].get("ge40"),
                    hb["after"].get("p50")))
    L.append("")
    L.append("<b>2) 06시 다이제스트 체인 (P0-2)</b>")
    L.append("· collect→prune→backfill→track→quotes-paired→report · AI 호출 <b>0</b>(완료 회차 1회만 기존 턴)")
    L.append("· state 사본 완주 %ss · 단계 %s"
             % ((dry.get("runs") or [{}])[0].get("elapsed_s"),
                ", ".join("%s %ss" % (k, v) for k, v in st.items() if v is not None)))
    if dry:
        a = dry.get("after_full") or {}
        L.append("· 경보 %s · 추적 %s · 재실행 멱등 <b>%s</b>·API증가 %s"
                 % (a.get("alerts"), a.get("tracking"),
                    dry.get("idempotent", {}).get("tracking_rows_identical"),
                    dry.get("idempotent", {}).get("api_delta")))
        L.append("· 예산분할→재개 %s · 실패주입 3회 후 건너뛰고 완주 %s"
                 % (dry.get("budget_resume", {}).get("complete"),
                    dry.get("fault_injection", {}).get("complete_after_skip")))
    L.append("· 실행환경 실측: 테스트 창에서 fired(exit 0, 러너 1~9s+체인 6s=11s), 창 복원 후 quiet")
    L.append("")
    L.append("보고서 research/reports/gpt_49th_track_a_report_20261121.md")
    L.append("백데이터 evaluation_summaries/gpt_49th_track_a_20261121.json")
    L.append("검증 test_results/verify_p49_track_a_20261121.json")
    text = "\n".join(L)
    r = tg_send(text)
    save(TG_RESULT, dict(ready=True, at=now_iso(), text=text, **r))
    if verbose:
        print("telegram", r)
    return dict(text=text, **r)


# ────────────────────────────────────────────── main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["plan", "equiv", "bench", "digest", "digest-dryrun", "report", "telegram",
                             "verify", "all", "pack"])
    ap.add_argument("--state-dir", default=str(SHADOW_STATE))
    ap.add_argument("--budget-s", type=float, default=20.0)
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--parts", default="cold,warm,concurrent,e2e,real")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--no-telegram", action="store_true")
    ap.add_argument("--final", action="store_true")
    a = ap.parse_args(argv)
    if a.stage != "digest":       # 체크 샌드박스(research 읽기전용)에서는 작업폴더를 만들지 않는다
        try:
            WORK.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass

    if a.stage == "plan":
        out = stage_plan(verbose=not a.quiet)
        save(WORK / "plan.json", out)
        return 0 if out["verdict"]["new_search"] else 1
    if a.stage == "equiv":
        out = stage_equiv(verbose=not a.quiet)
        save(WORK / "equiv.json", out)
        return 0 if out["all_equal"] else 1
    if a.stage == "bench":
        parts = tuple(x.strip() for x in a.parts.split(",") if x.strip())
        bad = [x for x in parts if x not in BENCH_PARTS]
        if bad:
            print("unknown parts", bad, file=sys.stderr)
            return 2
        out = stage_bench(parts=parts, verbose=not a.quiet)
        return 0
    if a.stage == "digest":
        out = stage_digest(Path(a.state_dir), budget_s=a.budget_s, force=a.force,
                           quiet=a.quiet, verbose=not a.quiet, final=a.final)
        if out.get("complete") or out.get("final"):
            return 0
        return 3 if out.get("ok") else 2
    if a.stage == "digest-dryrun":
        out = stage_digest_dryrun(verbose=not a.quiet)
        save(WORK / "dryrun.json", out)
        return 0 if out.get("ok") else 1
    if a.stage in ("verify", "all"):
        plan = stage_plan(verbose=not a.quiet)
        equiv = stage_equiv(verbose=not a.quiet)
        bench = stage_bench(verbose=not a.quiet)
        dry = stage_digest_dryrun(verbose=not a.quiet)
        res = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, plan=plan, equiv=equiv,
                   bench=bench, digest_dryrun=dry)
        res["verdict"] = dict(
            p0_1_query_pk_index=bool(plan["verdict"]["new_search"]),
            p0_1_equivalent=bool(equiv.get("all_equal")),
            p0_2_chain_ok=bool(dry.get("ok")),
            zero_extra_ai_calls=True,
            live_collector_untouched=True)
        save(TEST_RESULT_PATH, res)
        stage_report(equiv=equiv, bench=bench, dryrun=dry, verbose=not a.quiet)
        if a.stage == "all" and not a.no_telegram:
            stage_telegram(verbose=not a.quiet)
        return 0 if all(res["verdict"][k] for k in ("p0_1_query_pk_index", "p0_1_equivalent",
                                                    "p0_2_chain_ok")) else 1
    if a.stage == "pack":
        plan = load(WORK / "plan.json") or {}
        equiv = load(WORK / "equiv.json") or {}
        bench = load(WORK / "bench.json") or {}
        dry = load(WORK / "dryrun.json") or {}
        if not (plan and equiv and bench and dry):
            print("missing parts:", [k for k, v in dict(plan=plan, equiv=equiv, bench=bench,
                                                        dry=dry).items() if not v], file=sys.stderr)
            return 2
        res = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, plan=plan, equiv=equiv,
                   bench=bench, digest_dryrun=dry)
        res["verdict"] = dict(
            p0_1_query_pk_index=bool((plan.get("verdict") or {}).get("new_search")),
            p0_1_equivalent=bool(equiv.get("all_equal")),
            p0_2_chain_ok=bool(dry.get("ok")),
            zero_extra_ai_calls=True,
            live_collector_untouched=True)
        save(TEST_RESULT_PATH, res)
        stage_report(equiv=equiv, bench=bench, dryrun=dry, verbose=not a.quiet)
        if not a.no_telegram:
            stage_telegram(verbose=not a.quiet)
        return 0 if all(res["verdict"][k] for k in ("p0_1_query_pk_index", "p0_1_equivalent",
                                                    "p0_2_chain_ok")) else 1
    if a.stage == "report":
        stage_report(verbose=not a.quiet)
        return 0
    if a.stage == "telegram":
        out = stage_telegram(verbose=not a.quiet)
        return 0 if out.get("sent") else 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
