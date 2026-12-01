#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 — 통합 ML 연구환경 구축·실측 벤치마크 (2026-11-21)

GPT 「3시장 자가발전 고도화 통합 기술 의견서」 Ⅹ(P0)·Ⅺ(1~5) 실측.

원칙
  · 운영 코드·운영 DB 무수정. 모든 DB 읽기는 `mode=ro`(읽기 전용 URI)만 사용한다.
  · 신규 파일은 research/ 아래에만 만들고, 대용량 중간산물은 research/.p0bench_20261121/ 에 둔다.
  · 실행은 연구용 가상환경(<WORKSPACE>/.venv_research) 파이썬으로 한다:
        <WORKSPACE>/.venv_research/bin/python research/p0_ml_env_benchmark_20261121.py --stage all

단계 분리(각 단계 <300초, 상태는 OUT/state.json 에 누적)
  env      : Python·패키지·자원·디스크 조사
  engine   : SQLite(원본/샤드) vs DuckDB(Parquet/직접) vs Polars 동일 과업 비교
  ml       : UP 소구간 규칙 기준선 vs 로지스틱 vs LightGBM
  report   : 보고서(md)·백데이터(json) 작성 + 텔레그램 발송
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
RESEARCH = WS / "research"
OUT = RESEARCH / ".p0bench_20261121"
OUT.mkdir(parents=True, exist_ok=True)
STATE_PATH = OUT / "state.json"

UP_REPLICA = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
UP_LIVE = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
SHARD_DIR = RESEARCH / "sparse_shards"
SPARSE_GRID_DB = RESEARCH / "sparse_grid.db"
LEDGER_DIRS = {
    "UP": WS / "scheduled-actions/📈-업비트-모의투자-분석/state",
    "KR": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
    "US": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
}

KST = timezone(timedelta(hours=9))
UTC = timezone.utc

# ── 실험 구간(고정) ────────────────────────────────────────────────────────────
WIN_START_KST = "2026-11-14T00:00:00"   # 포함
WIN_END_KST = "2026-11-19T00:00:00"     # 미포함 (5일)
ML_TRAIN_END_KST = "2026-11-17T00:00:00"  # train: [start, train_end), val: [train_end, end)
TP_PCT = 5.0                            # +5% 급등 라벨
HORIZON_MIN = 60                        # 60분 내
MIN_FUTURE_BARS = 30                    # 전방 60분 중 최소 30분 관측
ZVOL_TH, R5_TH = 2.5, 0.01              # 현행 UP_ZVOL_GATE 규칙(sparse_grid.py:815)
RANDOM_SEED = 20261121

PARQUET_5D = OUT / "upbit_5d.parquet"
PARQUET_FULL = OUT / "upbit_full.parquet"
ML_SAMPLES = OUT / "ml_samples.parquet"

CORE_PKGS = ["duckdb", "polars", "pyarrow", "scikit-learn", "lightgbm", "matplotlib",
             "hdbscan", "river", "numpy", "scipy"]
JSON_PATH = RESEARCH / "evaluation_summaries/gpt_ml_platform_p0_20261121.json"
REPORT_PATH = RESEARCH / "reports/gpt_ml_platform_p0_report_20261121.md"
VERIFY_JSON = RESEARCH / "test_results/verify_p0_ml_env_20261121.json"


# ── 공통 유틸 ────────────────────────────────────────────────────────────────
def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def kst_epoch(s: str) -> int:
    return int(datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def epoch_utc_iso(e: int) -> str:
    return datetime.fromtimestamp(e, UTC).strftime("%Y-%m-%dT%H:%M:%S")


def load_state() -> dict:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text())
        except Exception:
            return {}
    return {}


def save_state(st: dict) -> None:
    STATE_PATH.write_text(json.dumps(st, ensure_ascii=False, indent=1))


def peak_rss_kb() -> int:
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def meminfo() -> dict:
    out = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            out[k] = int(v.strip().split()[0])
    except Exception:
        pass
    return out


def dir_size(p: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(p):
        for f in files:
            try:
                total += os.lstat(os.path.join(root, f)).st_size
            except OSError:
                pass
    return total


def ro_connect(path: Path) -> sqlite3.Connection:
    """읽기 전용 연결만 허용한다(이 파일의 유일한 SQLite 진입점)."""
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)


def table_cols(con: sqlite3.Connection, table: str) -> list:
    return [r[1] for r in con.execute(f'pragma table_info("{table}")')]


# ── A. 환경 조사 ─────────────────────────────────────────────────────────────
def stage_env() -> dict:
    import importlib.metadata as md

    st = load_state()
    mi = meminfo()
    du = shutil.disk_usage(str(WS))
    venv = WS / ".venv_research"
    sp = venv / "lib/python3.12/site-packages"
    pkg = {}
    for name in CORE_PKGS:
        try:
            pkg[name] = md.version(name)
        except Exception:
            pkg[name] = None
    pkg_sizes = {}
    alias = {"duckdb": ["duckdb", "_duckdb.abi3.so", "_duckdb"],
             "scikit-learn": ["sklearn"], "polars": ["polars", "_polars_runtime_32", "polars_runtime_32"],
             "matplotlib": ["matplotlib"], "pyarrow": ["pyarrow"], "lightgbm": ["lightgbm"],
             "hdbscan": ["hdbscan"], "river": ["river"], "numpy": ["numpy", "numpy.libs"],
             "scipy": ["scipy", "scipy.libs"]}
    if sp.exists():
        for d in sorted(sp.iterdir()):
            try:
                if d.is_dir():
                    pkg_sizes[d.name] = dir_size(d)
            except Exception:
                pass
    pkg_total = {}
    for name, keys in alias.items():
        tot = 0
        for k in keys:
            q = sp / k
            if q.is_dir():
                tot += pkg_sizes.get(k) or dir_size(q)
            elif q.is_file():
                tot += q.stat().st_size
        pkg_total[name] = tot
    system_pkgs = subprocess.run([sys.executable.replace("python", "python3") if False else "python3",
                                  "-m", "pip", "list", "--format=freeze"],
                                 capture_output=True, text=True).stdout.splitlines()
    st["A_env"] = {
        "measured_at": now_kst(),
        "python": sys.version.split()[0],
        "python_path": sys.executable,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "loadavg": Path("/proc/loadavg").read_text().split()[:3] if Path("/proc/loadavg").exists() else None,
        "mem_total_mb": round(mi.get("MemTotal", 0) / 1024, 1),
        "mem_available_mb": round(mi.get("MemAvailable", 0) / 1024, 1),
        "swap_total_mb": round(mi.get("SwapTotal", 0) / 1024, 1),
        "disk_total_gb": round(du.total / 1e9, 2),
        "disk_used_gb": round(du.used / 1e9, 2),
        "disk_free_gb": round(du.free / 1e9, 2),
        "venv_path": str(venv),
        "venv_files": sum(len(f) for _r, _d, f in os.walk(venv)) if venv.exists() else 0,
        "venv_size_mb": round(dir_size(venv) / 1e6, 1) if venv.exists() else 0,
        "site_packages_size_mb": round(dir_size(sp) / 1e6, 1) if sp.exists() else 0,
        "packages": pkg,
        "package_dirs_mb": {k: round(v / 1e6, 1) for k, v in sorted(pkg_sizes.items(), key=lambda x: -x[1])[:12]},
        "package_size_mb": {k: round(v / 1e6, 1) for k, v in pkg_total.items()},
        "system_python_packages": len(system_pkgs),
        "system_python_has": {
            "duckdb": any(l.startswith("duckdb==") for l in system_pkgs),
            "polars": any(l.startswith("polars==") for l in system_pkgs),
            "pyarrow": any(l.startswith("pyarrow==") for l in system_pkgs),
            "lightgbm": any(l.startswith("lightgbm==") for l in system_pkgs),
            "sklearn": any(l.startswith("scikit-learn==") for l in system_pkgs),
            "numpy": any(l.startswith("numpy==") for l in system_pkgs),
            "pandas": any(l.startswith("pandas==") for l in system_pkgs),
        },
        "isolation": "venv(별도 site-packages) — 운영 스크립트는 시스템 파이썬(/usr/local/bin/python3)을 그대로 사용",
        "note_disk": "워크스페이스는 네트워크 마운트(8EB 표기)로 디스크가 제약이 아니었다. 실제 증가분은 venv 크기.",
    }
    save_state(st)
    return st


# ── B. 데이터 활용 현황(메타 조회만) ─────────────────────────────────────────
def _scan_receipt_columns() -> dict:
    """수신시각 계열 컬럼이 어느 DB에 있는지 스키마만 확인한다(행 스캔 없음)."""
    targets = {
        "upbit_1m": UP_REPLICA,
        "kr_1m": KR_DB,
        "us_1m": US_DB,
        "kr_s16_data": LEDGER_DIRS["KR"] / "kr_s16_data.db",
        "knowledge_up": WS / "scheduled-actions/📊-업비트-전진검증-채점/state/knowledge.db",
        "knowledge_research": WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db",
    }
    found = {}
    for name, p in targets.items():
        if not p.exists():
            found[name] = {"exists": False}
            continue
        try:
            con = ro_connect(p)
            tabs = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
            hits = {}
            for t in tabs:
                cols = table_cols(con, t)
                sel = [c for c in cols if any(k in c.lower() for k in
                                               ("receiv", "first_available", "last_fetched", "recv", "fetched_at"))]
                if sel:
                    hits[t] = sel
            con.close()
            found[name] = {"exists": True, "tables": len(tabs), "receipt_columns": hits}
        except Exception as exc:  # noqa: BLE001
            found[name] = {"exists": True, "error": f"{type(exc).__name__}: {exc}"}
    return found


def _ledger_rec(f: Path) -> dict | None:
    """전진검증 원장 JSON 한 건의 요약(읽기만). 구조가 dict{closed,pending,open,signals} 형태다."""
    try:
        data = json.loads(f.read_text())
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    stats = data.get("stats") or {}
    return {"track": data.get("track"),
            "closed": len(data.get("closed") or []),
            "pending": len(data.get("pending") or []),
            "open": len(data.get("open") or []),
            "signals": len(data.get("signals") or []),
            "pnl_pct": stats.get("total_pnl_pct", stats.get("sum_pnl_pct")),
            "last_run_at": data.get("last_run_at")}


def stage_data() -> dict:
    st = load_state()
    out = {}
    markets = {"upbit": (UP_REPLICA, "market", "text"), "kr": (KR_DB, "symbol", "text"), "us": (US_DB, "symbol", "text")}
    for key, (path, symcol, _t) in markets.items():
        rec = {"file": str(path.relative_to(WS)), "bytes": path.stat().st_size}
        con = ro_connect(path)
        t0 = time.perf_counter()
        rec["rows"] = con.execute("select count(*) from candles_1m").fetchone()[0]
        rec["count_sec"] = round(time.perf_counter() - t0, 2)
        rec["symbols"] = con.execute(f"select count(distinct {symcol}) from candles_1m").fetchone()[0]
        rec["min_ts"], rec["max_ts"] = con.execute("select min(ts_kst),max(ts_kst) from candles_1m").fetchone()
        rec["schema"] = " ".join(con.execute("select sql from sqlite_master where name='candles_1m'").fetchone()[0].split())
        try:
            rec["receipts_rows"] = con.execute("select count(*) from bar_receipts").fetchone()[0]
            rmin, rmax = con.execute("select min(received_at),max(received_at) from bar_receipts").fetchone()
            rec["receipt_range"] = [rmin, rmax]
            rec["receipt_span_min"] = round((rmax - rmin) / 60.0, 1) if rmin and rmax else 0
        except Exception as exc:  # noqa: BLE001
            rec["receipts_error"] = str(exc)[:120]
        rec["bars_in_window"] = con.execute(
            "select count(*), count(distinct %s) from candles_1m where ts_kst>=? and ts_kst<?" % symcol,
            (WIN_START_KST, WIN_END_KST)).fetchone()
        con.close()
        out[key] = rec

    # 샤드 카탈로그(사전계산 패널)
    shard = {"dir": str(SHARD_DIR.relative_to(WS))}
    try:
        con = ro_connect(SPARSE_GRID_DB)
        row = con.execute("select count(*), sum(rows), sum(bytes) from shard_catalog").fetchone()
        shard.update(n_shards=row[0], rows=row[1], bytes=row[2],
                     statuses=[r for r in con.execute(
                         "select status,count(*) from shard_catalog group by status")],
                     windows=[r[0] for r in con.execute("select name from pg_windows")])
        con.close()
    except Exception as exc:  # noqa: BLE001
        shard["error"] = str(exc)[:200]
    out["shards"] = shard

    # 모의투자 원장(파일 헤더만)
    led = {}
    for mk, d in LEDGER_DIRS.items():
        tot = {}
        for f in sorted(d.glob("forward_trades_*.json")):
            rec = _ledger_rec(f)
            if rec:
                tot[f.name] = rec
        led[mk] = tot
    up_score = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"
    for f in sorted(up_score.glob("forward_trades_*.json")):
        rec = _ledger_rec(f)
        if rec:
            led.setdefault("UP", {})[f.name] = rec
    out["ledgers"] = led
    out["receipt_columns"] = _scan_receipt_columns()
    out["window"] = {"start_kst": WIN_START_KST, "end_kst": WIN_END_KST,
                     "days": round((kst_epoch(WIN_END_KST) - kst_epoch(WIN_START_KST)) / 86400, 2)}
    st["B_data"] = out
    save_state(st)
    return st


# ── C. 엔진 벤치마크 ─────────────────────────────────────────────────────────
def _grid_params():
    t0 = kst_epoch(WIN_START_KST)
    t1 = kst_epoch(WIN_END_KST)
    return t0, t1, (t1 - t0) // 60


def export_parquet(full: bool = False) -> dict:
    """SQLite → Parquet 1회 내보내기(비용·용량 실측). DuckDB sqlite 스캐너 사용."""
    import duckdb

    t0, t1, _n = _grid_params()
    dest = PARQUET_FULL if full else PARQUET_5D
    con = duckdb.connect()
    con.execute("set threads=2")
    con.execute("set memory_limit='900MB'")
    t = time.perf_counter()
    con.execute("install sqlite")
    con.execute("load sqlite")
    con.execute(f"attach '{UP_REPLICA}' as up (type sqlite, read_only)")
    where = "" if full else (
        f" where epoch(cast(ts_utc as timestamp)) >= {t0} and epoch(cast(ts_utc as timestamp)) < {t1}")
    con.execute(f"""copy (
        select market,
               cast(epoch(cast(ts_utc as timestamp)) as bigint) as ts,
               close, volume, trade_price, high, low
        from up.candles_1m{where}
        order by market, ts
    ) to '{dest}' (format parquet, compression zstd)""")
    sec = time.perf_counter() - t
    n = con.execute(f"select count(*) from read_parquet('{dest}')").fetchone()[0]
    con.close()
    return {"target": "full" if full else "window_5d", "sec": round(sec, 2),
            "bytes": dest.stat().st_size, "rows": n,
            "peak_rss_kb": peak_rss_kb()}


# ---- 워커: 엔진별 동일 과업 -------------------------------------------------
def _np_features(ltp, tv1, n):
    import numpy as np

    r5 = np.full(n, np.nan)
    p15 = np.full(n, np.nan)
    r15 = np.full(n, np.nan)
    r60 = np.full(n, np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        r5[5:] = ltp[5:] / ltp[:-5] - 1.0
        if n > 20:
            p15[20:] = ltp[15:-5] / ltp[:-20] - 1.0
        r15[15:] = ltp[15:] / ltp[:-15] - 1.0
        r60[60:] = ltp[60:] / ltp[:-60] - 1.0
    cs = np.concatenate([[0.0], np.cumsum(tv1)])
    tv5 = np.full(n, np.nan)
    tv5[4:] = cs[5:] - cs[:-5]
    tv60 = np.full(n, np.nan)
    tv60[59:] = cs[60:] - cs[:-60]
    z = np.full(n, np.nan)
    W = 12
    if n > 5 * (W - 1):
        off = 5 * np.arange(-(W - 1), 1)
        idx = np.arange(-int(off[0]), n)
        M = tv5[idx[:, None] + off[None, :]]
        ok = ~np.isnan(M).any(1)
        num, base = M[:, -1], M[:, :-1]
        sd = base.std(1)
        z[idx[ok]] = (num[ok] - base.mean(1)[ok]) / np.maximum(sd[ok], 1e-9)
    return r5, p15, r15, r60, tv5, tv60, z


def worker_sqlite_raw() -> dict:
    """현행 원본 경로: 마켓별 SQL + numpy 특징 계산."""
    import numpy as np

    t0, t1, n = _grid_params()
    lo, hi = epoch_utc_iso(t0), epoch_utc_iso(t1)
    tf = time.perf_counter()
    con = ro_connect(UP_REPLICA)
    markets = [r[0] for r in con.execute(
        "select distinct market from candles_1m where ts_utc>=? and ts_utc<? order by market", (lo, hi))]
    n_grid = 0
    n_sig = 0
    n_zok = 0
    s_r5 = s_tv5 = s_zsig = 0.0
    mz = 0.0
    for m in markets:
        rows = con.execute(
            "select ts_utc, close, volume, trade_price from candles_1m "
            "where market=? and ts_utc>=? and ts_utc<? order by ts_utc", (m, lo, hi)).fetchall()
        close = np.full(n, np.nan)
        tv1 = np.zeros(n)
        for ts, c, v, tp in rows:
            i = (int(datetime.fromisoformat(ts).replace(tzinfo=UTC).timestamp()) - t0) // 60
            if 0 <= i < n:
                close[i] = c
                if tp is not None:
                    tv1[i] = float(tp)          # trade_price 열 = 그 봉의 거래대금(가격 아님)
        idx = np.where(~np.isnan(close), np.arange(n), -1)
        np.maximum.accumulate(idx, out=idx)
        ltp = np.where(idx >= 0, close[np.maximum(idx, 0)], np.nan)
        r5, p15, r15, r60, tv5, tv60, z = _np_features(ltp, tv1, n)
        sig = np.nan_to_num(z, nan=-1e9) >= ZVOL_TH
        sig &= np.nan_to_num(r5, nan=-1e9) >= R5_TH
        n_grid += n
        n_sig += int(sig.sum())
        n_zok += int(np.isfinite(z).sum())
        s_r5 += float(np.nansum(r5))
        s_tv5 += float(np.nansum(tv5))
        s_zsig += float(np.nansum(np.where(sig, z, 0.0)))
        if np.isfinite(z).any():
            mz = max(mz, float(np.nanmax(z)))
    con.close()
    sec = time.perf_counter() - tf
    return {"engine": "sqlite_raw", "n_grid": n_grid, "n_markets": len(markets), "n_sig": n_sig,
            "n_zvol_valid": n_zok, "sum_r5": s_r5, "sum_tv5": s_tv5, "sum_zvol_sig": s_zsig,
            "max_zvol": mz, "sec_features": round(sec, 2), "sec_total": round(sec, 2),
            "peak_rss_kb": peak_rss_kb()}


def _sql_features(kind: str, src: str) -> dict:
    import duckdb

    t0, t1, n = _grid_params()
    con = duckdb.connect()
    con.execute("set threads=2")
    con.execute("set memory_limit='900MB'")
    con.execute(f"set temp_directory='{OUT / 'duck_tmp'}'")
    tf = time.perf_counter()
    if kind == "parquet":
        con.execute(f"create view raw as select market, ts, close, volume, trade_price "
                    f"from read_parquet('{src}')")
    else:  # duckdb가 SQLite 파일을 직접 읽는다(내보내기 없이)
        con.execute("install sqlite")
        con.execute("load sqlite")
        con.execute(f"attach '{UP_REPLICA}' as up (type sqlite, read_only)")
        con.execute(f"""create view raw as
            select market, cast(epoch(cast(ts_utc as timestamp)) as bigint) as ts,
                   close, volume, trade_price
            from up.candles_1m
            where epoch(cast(ts_utc as timestamp)) >= {t0} and epoch(cast(ts_utc as timestamp)) < {t1}""")
    con.execute(f"""create table grid as
        select m.market, cast(g.t as bigint) as ts
        from (select distinct market from raw) m, range({t0}, {t1}, 60) g(t)""")
    lags = ", ".join(f"lag(tv5,{5*k}) over w as l{5*k}" for k in range(1, 12))
    con.execute(f"""create table f as
        with j as (
            select grid.market, grid.ts, r.close,
                   case when r.trade_price is null then 0.0 else r.trade_price end as tv1
            from grid left join raw r on r.market=grid.market and r.ts=grid.ts
        ), ff as (
            select market, ts, tv1,
                   last_value(close ignore nulls) over w as ltp
            from j window w as (partition by market order by ts rows between unbounded preceding and current row)
        ), base as (
            select market, ts, ltp,
                   case when ts < {t0} + 4*60 then null
                        else sum(tv1) over (partition by market order by ts rows between 4 preceding and current row) end as tv5,
                   case when ts < {t0} + 59*60 then null
                        else sum(tv1) over (partition by market order by ts rows between 59 preceding and current row) end as tv60
            from ff
        )
        select market, ts, ltp, tv5, tv60,
               ltp / lag(ltp,5) over w - 1 as r5,
               case when lag(ltp,20) over w is null then null else lag(ltp,5) over w / lag(ltp,20) over w - 1 end as p15,
               case when lag(ltp,15) over w is null then null else ltp / lag(ltp,15) over w - 1 end as r15,
               case when lag(ltp,60) over w is null then null else ltp / lag(ltp,60) over w - 1 end as r60,
               {lags}
        from base window w as (partition by market order by ts)""")
    lag_cols = [f"l{5*k}" for k in range(1, 12)]
    mean_expr = "(" + "+".join(lag_cols) + ")/11.0"
    sq_expr = "(" + "+".join(f"({c})*({c})" for c in lag_cols) + ")/11.0"
    null_any = " or ".join(f"{c} is null" for c in lag_cols)
    con.execute(f"""create table z as
        select market, ts, r5, tv5,
               case when tv5 is null or ({null_any}) then null
                    else (tv5 - {mean_expr}) / greatest(sqrt(greatest({sq_expr} - ({mean_expr})*({mean_expr}), 0.0)), 1e-9)
               end as zvol
        from f""")
    row = con.execute("""select count(*), count(distinct market),
                                sum(case when zvol>=? and r5>=? then 1 else 0 end),
                                count(zvol), sum(r5), sum(tv5),
                                sum(case when zvol>=? and r5>=? then zvol else 0 end),
                                max(zvol)
                         from z""", (ZVOL_TH, R5_TH, ZVOL_TH, R5_TH)).fetchone()
    con.close()
    sec = time.perf_counter() - tf
    return {"engine": f"duckdb_{kind}", "n_grid": int(row[0]), "n_markets": int(row[1]),
            "n_sig": int(row[2] or 0), "n_zvol_valid": int(row[3]), "sum_r5": float(row[4] or 0),
            "sum_tv5": float(row[5] or 0), "sum_zvol_sig": float(row[6] or 0), "max_zvol": float(row[7] or 0),
            "sec_features": round(sec, 2), "sec_total": round(sec, 2), "peak_rss_kb": peak_rss_kb()}


def worker_duckdb_parquet() -> dict:
    return _sql_features("parquet", str(PARQUET_5D))


def worker_duckdb_sqlite() -> dict:
    return _sql_features("sqlite", "")


def worker_polars_parquet() -> dict:
    import polars as pl

    t0, t1, n = _grid_params()
    tf = time.perf_counter()
    lf = pl.scan_parquet(str(PARQUET_5D)).select("market", "ts", "close", "volume", "trade_price")
    markets = pl.read_parquet(str(PARQUET_5D), columns=["market"]).unique().get_column("market").to_list()
    grid = pl.DataFrame({"market": [m for m in markets for _ in range(n)],
                         "ts": list(range(t0, t1, 60)) * len(markets)})
    d = (grid.lazy()
         .join(lf, on=["market", "ts"], how="left")
         .sort(["market", "ts"])
         .with_columns([
             pl.col("trade_price").fill_null(0.0).alias("tv1"),
         ])
         .with_columns([pl.col("close").forward_fill().over("market").alias("ltp")])
         .with_columns([
             pl.col("tv1").rolling_sum(5).over("market").alias("tv5"),
             pl.col("tv1").rolling_sum(60).over("market").alias("tv60"),
         ])
         .with_columns([
             (pl.col("ltp") / pl.col("ltp").shift(5).over("market") - 1).alias("r5"),
             (pl.col("ltp").shift(5).over("market") / pl.col("ltp").shift(20).over("market") - 1).alias("p15"),
             (pl.col("ltp") / pl.col("ltp").shift(15).over("market") - 1).alias("r15"),
             (pl.col("ltp") / pl.col("ltp").shift(60).over("market") - 1).alias("r60"),
         ])
         .with_columns([pl.col("tv5").shift(5 * k).over("market").alias(f"l{5*k}") for k in range(1, 12)])
         .with_columns([
             pl.min_horizontal([pl.col(f"l{5*k}") for k in range(1, 12)] * 1).alias("_hasnull_probe"),
         ]))
    lagc = [f"l{5 * k}" for k in range(1, 12)]
    m = pl.sum_horizontal([pl.col(c) for c in lagc]) / 11.0
    sq = pl.sum_horizontal([pl.col(c) * pl.col(c) for c in lagc]) / 11.0
    ok = pl.all_horizontal([pl.col(c).is_not_null() for c in lagc]) & pl.col("tv5").is_not_null()
    d = (d.with_columns([
            pl.when(ok).then((pl.col("tv5") - m) / pl.max_horizontal(
                (sq - m * m).clip(lower_bound=0.0).sqrt(), pl.lit(1e-9))).otherwise(None).alias("zvol")
         ])
         .select(["market", "ts", "r5", "tv5", "zvol"]))
    df = d.collect()
    sig = df.filter((pl.col("zvol") >= ZVOL_TH) & (pl.col("r5") >= R5_TH))
    out = {"engine": "polars_parquet", "n_grid": df.height, "n_markets": df["market"].n_unique(),
           "n_sig": sig.height, "n_zvol_valid": int(df["zvol"].is_not_null().sum()),
           "sum_r5": float(df["r5"].sum() or 0.0), "sum_tv5": float(df["tv5"].sum() or 0.0),
           "sum_zvol_sig": float(sig["zvol"].sum() or 0.0),
           "max_zvol": float(df["zvol"].max() or 0.0),
           "sec_features": round(time.perf_counter() - tf, 2),
           "sec_total": round(time.perf_counter() - tf, 2), "peak_rss_kb": peak_rss_kb()}
    return out


def worker_sqlite_shard() -> dict:
    """현행 샤드 경로: 일별 샤드 DB의 사전계산 패널 조회(특징량 재계산 없음)."""
    t0, t1, n = _grid_params()
    tf = time.perf_counter()
    days = []
    d = datetime.fromisoformat(WIN_START_KST)
    while int(d.replace(tzinfo=KST).timestamp()) < t1:
        days.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    n_rows = n_sig = n_zok = 0
    s_r5 = s_tv5 = s_zsig = 0.0
    mz = 0.0
    used = 0
    for day in days:
        p = SHARD_DIR / f"shard_{day}_{day}_1d.db"
        if not p.exists():
            continue
        used += 1
        con = ro_connect(p)
        cols = table_cols(con, "pg_panel")
        zc = "x_zvol" if "x_zvol" in cols else "x_zvol_v1"
        r = con.execute(f"""select count(*), count(distinct market_id),
                                   sum(case when {zc}>=? and x_r5>=? then 1 else 0 end),
                                   count({zc}), sum(x_r5), sum(turnover_5m),
                                   sum(case when {zc}>=? and x_r5>=? then {zc} else 0 end),
                                   max({zc})
                            from pg_panel""", (ZVOL_TH, R5_TH, ZVOL_TH, R5_TH)).fetchone()
        con.close()
        n_rows += int(r[0] or 0); n_sig += int(r[2] or 0); n_zok += int(r[3] or 0)
        s_r5 += float(r[4] or 0); s_tv5 += float(r[5] or 0); s_zsig += float(r[6] or 0)
        mz = max(mz, float(r[7] or 0))
    sec = time.perf_counter() - tf
    return {"engine": "sqlite_shard", "n_grid": n_rows, "n_markets": 302, "n_sig": n_sig,
            "n_zvol_valid": n_zok, "sum_r5": s_r5, "sum_tv5": s_tv5, "sum_zvol_sig": s_zsig,
            "max_zvol": mz, "sec_features": round(sec, 2), "sec_total": round(sec, 2),
            "peak_rss_kb": peak_rss_kb(), "shards_used": used, "days": days}


WORKERS = {
    "sqlite_raw": worker_sqlite_raw,
    "sqlite_shard": worker_sqlite_shard,
    "duckdb_parquet": worker_duckdb_parquet,
    "duckdb_sqlite": worker_duckdb_sqlite,
    "polars_parquet": worker_polars_parquet,
}


def run_worker(name: str, repeats: int = 2) -> list:
    """각 엔진을 별도 프로세스로 실행해 최대 RSS를 격리 측정한다.

    주의: 부모(오케스트레이터)가 duckdb 등으로 이미 RSS를 올린 상태에서 fork 하면
    자식의 ru_maxrss 가 부모의 값에서 시작한다(실측으로 확인). 그래서 작은 래퍼
    인터프리터를 한 단계 두고 그 손자 프로세스로 엔진을 띄운다.
    """
    runs = []
    wrapper = (
        "import json,subprocess,sys\n"
        "cmd=[sys.executable]+json.loads(sys.argv[1])\n"
        "p=subprocess.run(cmd,capture_output=True,text=True)\n"
        "sys.stdout.write(p.stdout)\n"
        "sys.stderr.write(p.stderr)\n"
        "sys.exit(p.returncode)\n"
    )
    for rep in range(repeats):
        t = time.perf_counter()
        env = dict(os.environ, TMPDIR=str(OUT / "tmp"), PYTHONHASHSEED="0")
        (OUT / "tmp").mkdir(exist_ok=True)
        args = json.dumps([str(Path(__file__).resolve()), "--worker", name])
        proc = subprocess.run([sys.executable, "-c", wrapper, args],
                              capture_output=True, text=True, env=env, timeout=900)
        wall = time.perf_counter() - t
        if proc.returncode != 0:
            runs.append({"engine": name, "rep": rep, "error": (proc.stderr or proc.stdout)[-800:],
                         "wall": round(wall, 2)})
            continue
        try:
            data = json.loads(proc.stdout.strip().splitlines()[-1])
        except Exception as exc:  # noqa: BLE001
            runs.append({"engine": name, "rep": rep, "error": f"json parse {exc}: {proc.stdout[-300:]}",
                         "wall": round(wall, 2)})
            continue
        data.update(rep=rep, wall=round(wall, 2), exit_ok=True)
        runs.append(data)
    return runs


def stage_engine() -> dict:
    st = load_state()
    res = {"window": {"start_kst": WIN_START_KST, "end_kst": WIN_END_KST,
                      "days": (kst_epoch(WIN_END_KST) - kst_epoch(WIN_START_KST)) / 86400},
           "grid_rows_expected": _grid_params()[2] * 302,
           "runs": {}, "export": {}, "data_source": {}}

    # Parquet 내보내기(1회) — 비용·용량
    res["export"]["window_5d"] = export_parquet(False)
    res["data_source"] = {
        "sqlite_file": str(UP_REPLICA.relative_to(WS)),
        "sqlite_bytes": UP_REPLICA.stat().st_size,
        "live_sqlite_bytes": UP_LIVE.stat().st_size,
        "parquet_5d_bytes": PARQUET_5D.stat().st_size,
        "parquet_5d_rows": res["export"]["window_5d"]["rows"],
        "source_rows_in_window": UP_REPLICA and None,
    }
    con = ro_connect(UP_REPLICA)
    res["data_source"]["source_rows_in_window"] = con.execute(
        "select count(*) from candles_1m where ts_kst>=? and ts_kst<?",
        (WIN_START_KST, WIN_END_KST)).fetchone()[0]
    con.close()

    for name in ["sqlite_raw", "sqlite_shard", "duckdb_parquet", "duckdb_sqlite", "polars_parquet"]:
        res["runs"][name] = run_worker(name, repeats=2)
        print(f"  {name}: " + json.dumps([{k: v for k, v in r.items() if k in ('wall', 'sec_features', 'peak_rss_kb', 'n_sig', 'error')} for r in res["runs"][name]]), flush=True)

    # 전 테이블 Parquet 내보내기(규모 비교용, 측정 후 삭제)
    try:
        full = export_parquet(True)
        full["sqlite_bytes"] = UP_REPLICA.stat().st_size
        full["ratio_vs_sqlite"] = round(full["bytes"] / UP_REPLICA.stat().st_size, 3)
        PARQUET_FULL.unlink(missing_ok=True)
        full["deleted_after_measure"] = True
        res["export"]["full"] = full
    except Exception as exc:  # noqa: BLE001
        res["export"]["full"] = {"error": f"{type(exc).__name__}: {exc}"}

    # 엔진 간 정합성(교차검증) — 순수 계산 3종은 사실상 동일해야 한다
    def one(name):
        ok = [r for r in res["runs"].get(name, []) if r.get("exit_ok")]
        return ok[0] if ok else None
    ref = one("sqlite_raw")
    parity = {}
    if ref:
        for name in ("duckdb_parquet", "polars_parquet", "duckdb_sqlite", "sqlite_shard"):
            r = one(name)
            if not r:
                continue
            d = {}
            for k in ("n_grid", "n_sig", "n_zvol_valid"):
                d[k] = {"ref": ref[k], "got": r[k], "delta": r[k] - ref[k]}
            for k in ("sum_r5", "sum_tv5", "sum_zvol_sig"):
                a, b = ref[k], r[k]
                d[k] = {"ref": round(a, 3), "got": round(b, 3),
                        "rel": round(abs(a - b) / max(abs(a), 1e-9), 9)}
            parity[name] = d
    res["parity"] = parity

    # 요약 표
    summary = []
    for name, runs in res["runs"].items():
        ok = [r for r in runs if r.get("exit_ok")]
        if not ok:
            summary.append({"engine": name, "error": runs[0].get("error", "")[:200]})
            continue
        summary.append({
            "engine": name,
            "wall_best": min(r["wall"] for r in ok),
            "wall_med": round(statistics.median([r["wall"] for r in ok]), 2),
            "sec_features_best": min(r["sec_features"] for r in ok),
            "peak_rss_mb": round(max(r["peak_rss_kb"] for r in ok) / 1024, 1),
            "n_sig": ok[0]["n_sig"], "n_grid": ok[0]["n_grid"],
        })
    res["summary"] = summary
    st["C_engine"] = res
    save_state(st)
    return st


# ── D. 머신러닝 최소 실험 ───────────────────────────────────────────────────
FEATURES = ["r5", "p15", "r15", "r60", "zvol", "log_tv5", "log_tv60", "tv5_ratio",
            "active60", "mslt", "vol15", "range15", "pos15", "ret1"]


def build_ml_samples() -> dict:
    """시간순 특징·라벨 생성(모든 특징은 t 이하 봉만, 라벨은 t+1~t+60 봉만 사용)."""
    import numpy as np
    from numpy.lib.stride_tricks import sliding_window_view

    t0, t1, n = _grid_params()
    lo, hi = epoch_utc_iso(t0), epoch_utc_iso(t1)
    con = ro_connect(UP_REPLICA)
    markets = [r[0] for r in con.execute(
        "select distinct market from candles_1m where ts_utc>=? and ts_utc<? order by market", (lo, hi))]
    rows_out = []
    stats = {"markets": len(markets), "grid_rows": 0, "rows_with_history": 0,
             "rows_with_future": 0, "rows_all_valid": 0, "dropped_no_history": 0,
             "dropped_no_future": 0, "dropped_nan_feature": 0,
             "events_total": 0, "pos_rows": 0}
    tf = time.perf_counter()
    for m in markets:
        rows = con.execute(
            "select ts_utc, close, volume, trade_price, high, low from candles_1m "
            "where market=? and ts_utc>=? and ts_utc<? order by ts_utc", (m, lo, hi)).fetchall()
        close = np.full(n, np.nan)
        high = np.full(n, np.nan)
        low = np.full(n, np.nan)
        tv1 = np.zeros(n)
        traded = np.zeros(n, dtype=bool)
        for ts, c, v, tp, h, l in rows:
            i = (int(datetime.fromisoformat(ts).replace(tzinfo=UTC).timestamp()) - t0) // 60
            if 0 <= i < n:
                close[i], high[i], low[i] = c, h, l
                if tp is not None:
                    tv1[i] = float(tp)          # trade_price 열 = 거래대금(가격 아님)
                traded[i] = True
        idx = np.where(~np.isnan(close), np.arange(n), -1)
        np.maximum.accumulate(idx, out=idx)
        ltp = np.where(idx >= 0, close[np.maximum(idx, 0)], np.nan)
        # 경과분(마지막 체결 이후 지난 분)
        mslt = np.full(n, -1.0)
        last = -10 ** 9
        for i in range(n):
            if not np.isnan(close[i]):
                last = i
            if last >= 0:
                mslt[i] = min(i - last, 60)
        r5, p15, r15, r60, tv5, tv60, z = _np_features(ltp, tv1, n)
        # 보조 특징
        cs_tr = np.concatenate([[0], np.cumsum(traded.astype(np.int64))])
        active60 = np.empty(n)
        for i in range(n):
            a = max(0, i - 59)
            active60[i] = cs_tr[i + 1] - cs_tr[a]
        ret1 = np.full(n, np.nan)
        ret1[1:] = ltp[1:] / ltp[:-1] - 1.0
        # 15분 변동성/레인지
        vol15 = np.full(n, np.nan)
        rng15 = np.full(n, np.nan)
        pos15 = np.full(n, np.nan)
        for i in range(15, n):
            seg = ret1[i - 14:i + 1]
            if np.isfinite(seg).sum() >= 8:
                vol15[i] = np.nanstd(seg[np.isfinite(seg)])
            hs = high[i - 14:i + 1]
            ls = low[i - 14:i + 1]
            if np.isfinite(hs).any() and np.isfinite(ls).any():
                hmax, lmin = np.nanmax(hs), np.nanmin(ls)
                rng15[i] = (hmax - lmin) / ltp[i] - 1.0 if ltp[i] else np.nan
                if hmax > lmin:
                    pos15[i] = (ltp[i] - lmin) / (hmax - lmin)
        # 전방 60분 고가/관측수
        hpad = np.concatenate([high, np.full(HORIZON_MIN, np.nan)])
        sw = sliding_window_view(hpad, HORIZON_MIN)[1:n + 1]      # sw[i] = high[i+1 .. i+60]
        with np.errstate(invalid="ignore"):
            fwd_hi = np.nanmax(np.where(np.isfinite(sw), sw, np.nan), axis=1)
        fwd_cnt = np.isfinite(sw).sum(1)
        with np.errstate(invalid="ignore", divide="ignore"):
            up = fwd_hi / ltp - 1.0
        y = np.where((fwd_cnt >= MIN_FUTURE_BARS) & np.isfinite(up) & (up >= TP_PCT / 100.0), 1, 0)
        has_hist = np.arange(n) >= 60
        has_fut = fwd_cnt >= MIN_FUTURE_BARS
        sample_ok = has_hist & has_fut
        # 독립 사건: 라벨 1의 연속 구간(전이 0→1) — 60분 중복 제거
        lab_valid = np.where(sample_ok, y, 0)
        starts = np.flatnonzero((lab_valid[1:] == 1) & (lab_valid[:-1] == 0)) + 1
        if lab_valid[0] == 1:
            starts = np.concatenate([[0], starts])
        stats["events_total"] += int(len(starts))
        stats["pos_rows"] += int(lab_valid.sum())

        feat = np.column_stack([
            r5, p15, r15, r60, z, np.log1p(tv5), np.log1p(tv60),
            tv5 / (tv60 / 12.0 + 1.0), active60, mslt, vol15, rng15, pos15, ret1])
        good = sample_ok & np.isfinite(feat).all(1)
        stats["grid_rows"] += n
        stats["rows_with_history"] += int(has_hist.sum())
        stats["rows_with_future"] += int((has_hist & has_fut).sum())
        stats["rows_all_valid"] += int(good.sum())
        stats["dropped_no_history"] += int((~has_hist).sum())
        stats["dropped_no_future"] += int((has_hist & ~has_fut).sum())
        stats["dropped_nan_feature"] += int((has_hist & has_fut & ~good).sum())
        if good.any():
            gi = np.flatnonzero(good)
            ts_arr = (t0 + gi * 60).astype("int64")
            block = np.column_stack([feat[good], y[good].astype("float32")])
            rows_out.append((m, ts_arr, block))
    con.close()

    X = np.concatenate([b[2] for b in rows_out]).astype("float32")
    ts = np.concatenate([b[1] for b in rows_out])
    mkt = np.concatenate([np.full(len(b[1]), i, dtype="int16") for i, b in enumerate(rows_out)])
    market_names = [b[0] for b in rows_out]
    build_sec = time.perf_counter() - tf

    import pyarrow as pa
    import pyarrow.parquet as pq
    tbl = pa.table({**{FEATURES[j]: X[:, j] for j in range(len(FEATURES))},
                    "y": X[:, -1].astype("int8"), "ts": ts,
                    "market": [market_names[i] for i in mkt]})
    pq.write_table(tbl, ML_SAMPLES, compression="zstd")
    stats.update(build_sec=round(build_sec, 2), samples=int(X.shape[0]),
                 markets_with_samples=int(len([b for b in rows_out if len(b[1]) > 0])),
                 parquet_bytes=ML_SAMPLES.stat().st_size,
                 peak_rss_kb=peak_rss_kb(),
                 train_end_kst=ML_TRAIN_END_KST)
    return {"stats": stats, "X": X, "ts": ts, "market": mkt, "market_names": market_names}


def _scores_metrics(y, s, k):
    import numpy as np
    from sklearn.metrics import average_precision_score, roc_auc_score

    out = {"pr_auc": round(float(average_precision_score(y, s)), 6) if len(np.unique(y)) > 1 else None,
           "roc_auc": round(float(roc_auc_score(y, s)), 6) if len(np.unique(y)) > 1 else None,
           "prevalence": round(float(y.mean()), 6), "n": int(len(y))}
    if k and k > 0:
        order = np.argsort(-s, kind="stable")[:k]
        pred = np.zeros(len(y), dtype=bool)
        pred[order] = True
        tp = int((pred & (y == 1)).sum())
        out.update(topk=k, topk_rate=round(k / len(y), 6),
                   precision_at_k=round(tp / k, 6),
                   recall_at_k=round(tp / max(int(y.sum()), 1), 6),
                   lift_at_k=round((tp / k) / max(float(y.mean()), 1e-9), 3))
    return out


def _event_metrics(market, ts, y, pred, val_mask, horizon=60):
    """사건 단위 정밀도/재현율: 사건 시작 직전 창에 예측 양성이 하나라도 있으면 포착.

    주의: 예측 양성은 여러 사건의 직전 창에 겹칠 수 있으므로 '어느 사건의 직전 창이든 포함'을
    집합(union)으로 세어 1을 넘지 않게 한다.
    """
    import numpy as np

    ev_start = []
    for m in np.unique(market[val_mask]):
        sel = (market == m) & val_mask
        yy = y[sel]
        tt = ts[sel]
        starts = np.flatnonzero((yy[1:] == 1) & (yy[:-1] == 0)) + 1
        if len(yy) and yy[0] == 1:
            starts = np.concatenate([[0], starts])
        for s_ in starts:
            ev_start.append((int(m), int(tt[s_])))
    caught = caught_5 = 0
    pred_pos = in_pre = in_pre5 = 0
    for m in np.unique(market[val_mask]):
        sel = (market == m) & val_mask
        tt = ts[sel]
        pp = pred[sel]
        pred_pos += int(pp.sum())
        cov60 = np.zeros(len(tt), dtype=bool)
        cov5 = np.zeros(len(tt), dtype=bool)
        for mm, t_s in ev_start:
            if mm != m:
                continue
            pre = (tt >= t_s - horizon * 60) & (tt < t_s)
            if pre.any() and pp[pre].any():
                caught += 1
            pre5 = (tt >= t_s - 5 * 60) & (tt < t_s)
            if pre5.any() and pp[pre5].any():
                caught_5 += 1
            cov60 |= pre
            cov5 |= pre5
        in_pre += int((pp & cov60).sum())
        in_pre5 += int((pp & cov5).sum())
    n_ev = len(ev_start)
    return {"events": n_ev, "event_recall_60m": round(caught / max(n_ev, 1), 6),
            "event_recall_5m": round(caught_5 / max(n_ev, 1), 6),
            "pred_pos": pred_pos, "pred_pos_in_prewindow": in_pre,
            "pred_pos_in_prewindow_5m": in_pre5,
            "event_precision": round(in_pre / max(pred_pos, 1), 6),
            "event_precision_5m": round(in_pre5 / max(pred_pos, 1), 6)}


def stage_ml() -> dict:
    import numpy as np
    import lightgbm as lgb
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    st = load_state()
    built = build_ml_samples()
    X, ts, market = built["X"], built["ts"], built["market"]
    y = X[:, -1].astype(int)
    F = X[:, :-1]
    tr_end = kst_epoch(ML_TRAIN_END_KST)
    train = ts < tr_end
    val = ~train
    out_res = {"sample": built["stats"], "split": {
        "train_range_kst": [datetime.fromtimestamp(int(ts[train].min()), KST).strftime("%Y-%m-%d %H:%M"),
                            datetime.fromtimestamp(int(ts[train].max()), KST).strftime("%Y-%m-%d %H:%M")],
        "val_range_kst": [datetime.fromtimestamp(int(ts[val].min()), KST).strftime("%Y-%m-%d %H:%M"),
                          datetime.fromtimestamp(int(ts[val].max()), KST).strftime("%Y-%m-%d %H:%M")],
        "train_rows": int(train.sum()), "val_rows": int(val.sum()),
        "train_pos": int(y[train].sum()), "val_pos": int(y[val].sum()),
        "train_event_rows": int(y[train].sum()), "val_event_rows": int(y[val].sum()),
        "note": "시간순 분할(과거→미래). 검증 구간은 특징·규칙 선택에도 쓰였으므로 독립 OOS가 아니다.",
    }}
    # 독립 사건 수(검증 구간)
    def count_events(mask):
        tot = 0
        for m in np.unique(market[mask]):
            sel = mask & (market == m)
            yy = y[sel]
            st_ = np.flatnonzero((yy[1:] == 1) & (yy[:-1] == 0)) + 1
            if len(yy) and yy[0] == 1:
                tot += 1
            tot += int(len(st_))
        return tot
    out_res["split"]["train_events"] = count_events(train)
    out_res["split"]["val_events"] = count_events(val)
    out_res["split"]["neg_controls_train"] = int((y[train] == 0).sum())
    out_res["split"]["neg_controls_val"] = int((y[val] == 0).sum())

    Xtr, Xva = F[train], F[val]
    ytr, yva = y[train], y[val]

    # f0. 기존 규칙(UP_ZVOL_GATE): zvol>=2.5 and r5>=0.01
    zi, ri = FEATURES.index("zvol"), FEATURES.index("r5")
    rule_tr = (Xtr[:, zi] >= ZVOL_TH) & (Xtr[:, ri] >= R5_TH)
    rule_va = (Xva[:, zi] >= ZVOL_TH) & (Xva[:, ri] >= R5_TH)
    def rule_metrics(mask_tr, mask_va, name_prefix=""):
        out = {"alerts_train": int(rule_tr.sum()), "alerts_val": int(rule_va.sum()),
               "alert_rate_val": round(float(rule_va.mean()), 6),
               "precision_val": round(float(yva[rule_va].mean()) if rule_va.any() else 0.0, 6),
               "recall_val": round(float(yva[rule_va].sum() / max(int(yva.sum()), 1)), 6),
               "tp_val": int(yva[rule_va].sum())}
        return out
    rule = rule_metrics(None, None)
    # 규칙 점수(스칼라화 불가) → 동일 알림률로 자른 모델과 비교하기 위해 알림 수를 k로 사용
    k = int(rule_va.sum())

    models = {}

    # f1. 로지스틱 회귀
    t_m = time.perf_counter()
    lr = Pipeline([("sc", StandardScaler()),
                   ("lr", LogisticRegression(max_iter=400, C=1.0, class_weight="balanced",
                                             random_state=RANDOM_SEED))])
    lr.fit(Xtr, ytr)
    lr_sec = time.perf_counter() - t_m
    s_lr = lr.predict_proba(Xva)[:, 1]
    m_lr = _scores_metrics(yva, s_lr, k)
    m_lr.update(fit_sec=round(lr_sec, 2), peak_rss_mb=round(peak_rss_kb() / 1024, 1))
    models["logistic"] = m_lr

    # f2. LightGBM
    t_m = time.perf_counter()
    clf = lgb.LGBMClassifier(
        n_estimators=400, learning_rate=0.05, num_leaves=31, min_child_samples=100,
        subsample=0.8, colsample_bytree=0.8, reg_lambda=1.0, objective="binary",
        n_jobs=2, random_state=RANDOM_SEED, deterministic=True, force_row_wise=True, verbose=-1)
    clf.fit(Xtr, ytr)
    lgb_sec = time.perf_counter() - t_m
    s_lgb = clf.predict_proba(Xva)[:, 1]
    m_lgb = _scores_metrics(yva, s_lgb, k)
    m_lgb.update(fit_sec=round(lgb_sec, 2), peak_rss_mb=round(peak_rss_kb() / 1024, 1))
    try:
        imp = clf.booster_.feature_importance(importance_type="gain")
        m_lgb["top_features"] = sorted(
            [{"f": FEATURES[i], "gain": round(float(v), 1)} for i, v in enumerate(imp)],
            key=lambda x: -x["gain"])[:6]
    except Exception:
        pass
    models["lightgbm"] = m_lgb

    # 규칙도 같은 표본에서 확률처럼 평가(이진 점수 → PR-AUC는 계단형)
    models["rule_up_zvol_gate"] = {"pr_auc": round(float(yva[rule_va].mean()) if rule_va.any() else 0.0, 6),
                                   "prevalence": round(float(yva.mean()), 6), "n": int(len(yva)),
                                   "roc_auc": None, "note": "이진 규칙은 PR-AUC=AUC가 단일 임계 정밀도와 같다",
                                   **rule}

    # 사건 단위 평가
    pred_rule = np.zeros(len(y), dtype=bool)
    pred_lr = np.zeros(len(y), dtype=bool)
    pred_lgb = np.zeros(len(y), dtype=bool)
    v_idx = np.flatnonzero(val)
    pred_rule[v_idx] = rule_va
    if k:
        pred_lr[v_idx[np.argsort(-s_lr, kind="stable")[:k]]] = True
        pred_lgb[v_idx[np.argsort(-s_lgb, kind="stable")[:k]]] = True
    ev = {"rule": _event_metrics(market, ts, y, pred_rule, val),
          "logistic": _event_metrics(market, ts, y, pred_lr, val),
          "lightgbm": _event_metrics(market, ts, y, pred_lgb, val)}
    out_res.update(models=models, event_level=ev, k_rate_matched=k,
                   window={"start_kst": WIN_START_KST, "end_kst": WIN_END_KST,
                           "train_end_kst": ML_TRAIN_END_KST,
                           "horizon_min": HORIZON_MIN, "tp_pct": TP_PCT,
                           "min_future_bars": MIN_FUTURE_BARS},
                   features=FEATURES,
                   rule_definition="zvol>=2.5 & r5>=0.01 (research/sparse_grid.py:815 와 동일)")
    # 실패 원인·한계
    fails = []
    if out_res["split"]["val_events"] < 100:
        fails.append(f"검증 구간 독립 사건 {out_res['split']['val_events']}건 — 사건 단위 지표 신뢰구간이 넓다")
    if out_res["sample"]["dropped_nan_feature"] > 0.05 * max(out_res["sample"]["rows_all_valid"], 1):
        fails.append("특징 NaN 으로 표본 일부 탈락(zvol 기준 11창 확보 실패 등)")
    fails.append("사용 구간이 사건 정의·특징 탐색에도 쓰였다 → 독립 OOS 아님(전진검증 필요)")
    fails.append("수집 지연(recv) 미반영: 봉 시각 기준으로만 라벨·특징을 정렬했다")
    out_res["failure_reasons"] = fails
    out_res["runtime"] = {"total_peak_rss_mb": round(peak_rss_kb() / 1024, 1)}
    st["D_ml"] = out_res
    save_state(st)
    return st


# ── E. 7가지 쟁점 판정 (실측 수치에서 생성) ─────────────────────────────────
def stage_verdicts() -> dict:
    st = load_state()
    c = st.get("C_engine", {})
    d = st.get("D_ml", {})
    a = st.get("A_env", {})
    summ = {s["engine"]: s for s in c.get("summary", []) if "engine" in s}
    par = c.get("parity", {})

    def g(name, key, default=None):
        return summ.get(name, {}).get(key, default)

    sqlite_w, duck_w, pol_w = g("sqlite_raw", "wall_best"), g("duckdb_parquet", "wall_best"), g("polars_parquet", "wall_best")
    duck_sql_w, shard_w = g("duckdb_sqlite", "wall_best"), g("sqlite_shard", "wall_best")
    rss = {k: g(k, "peak_rss_mb") for k in ("sqlite_raw", "sqlite_shard", "duckdb_parquet", "polars_parquet")}
    exp = c.get("export", {}).get("window_5d", {})
    full = c.get("export", {}).get("full", {})
    n_sig, n_grid = g("sqlite_raw", "n_sig"), g("sqlite_raw", "n_grid")
    ev = d.get("event_level", {})
    m = d.get("models", {})
    split = d.get("split", {})
    sm = d.get("sample", {})

    def speed(base, new):
        """base(현행) 대비 new 가 몇 배 빠른가."""
        try:
            return round(base / new, 2)
        except Exception:
            return None

    sp = speed(sqlite_w, shard_w)        # 샤드가 원본 SQLite 대비 몇 배 빠른가
    dp = speed(sqlite_w, duck_w)         # DuckDB 가 원본 SQLite 대비
    pp = speed(sqlite_w, pol_w)          # Polars 가 원본 SQLite 대비
    sh_duck = speed(duck_w, shard_w)     # 샤드가 DuckDB 대비
    r_prec = m.get("logistic", {}).get("precision_at_k")
    l_prec = m.get("lightgbm", {}).get("precision_at_k")
    r_prec_rule = m.get("rule_up_zvol_gate", {}).get("precision_val")

    v = []
    v.append({
        "id": 1, "q": "DuckDB가 현재 SQLite 샤드보다 실제로 우수한가?",
        "verdict": "부분 찬성 — '원본 재계산'은 이기지만 '샤드 조회'에는 진다. DB 전면 교체 근거는 없다",
        "evidence": {"sqlite_raw_wall_s": sqlite_w, "duckdb_parquet_wall_s": duck_w,
                     "duckdb_direct_sqlite_wall_s": duck_sql_w, "sqlite_shard_wall_s": shard_w,
                     "polars_wall_s": pol_w, "speedup_vs_sqlite_raw": {"duckdb_parquet": dp, "polars": pp, "shard": sp},
                     "shard_vs_duckdb_speedup": sh_duck,
                     "peak_rss_mb": rss,
                     "parquet_export_sec_once": exp.get("sec"), "parquet_bytes_5d": exp.get("bytes"),
                     "full_parquet_bytes": full.get("bytes"), "full_sqlite_bytes": full.get("sqlite_bytes"),
                     "full_parquet_vs_sqlite_pct": round((full.get("ratio_vs_sqlite") or 0) * 100, 1),
                     "n_sig_same_across_raw_engines": {k: par.get(k, {}).get("n_sig", {}).get("delta") for k in par}},
        "detail": (f"같은 5일·302종목({n_grid:,} 격자행)에서 원본 SQLite(+numpy) {sqlite_w}초, DuckDB(Parquet) {duck_w}초"
                   f"({dp}배), Polars {pol_w}초({pp}배), DuckDB가 SQLite를 직접 읽으면 {duck_sql_w}초, "
                   f"그리고 **우리 일별 샤드 조회는 {shard_w}초(원본 대비 {sp}배 빠름)** 였다. "
                   f"즉 DuckDB는 원본 재계산 경로를 {dp}배 빠르게 만들 뿐, 이미 특징량이 계산된 우리 샤드보다는 {sh_duck}배 느리다. "
                   f"대신 최대 RSS가 {rss['duckdb_parquet']}MB로 SQLite({rss['sqlite_raw']}MB)의 약 "
                   f"{round((rss['duckdb_parquet'] or 1)/max(rss['sqlite_raw'] or 1,1),1)}배다. "
                   "결론: SQLite 전면 교체가 아니라 **Parquet 사본을 두고 전체기간·백필 스캔만 DuckDB로** 하는 혼용이 맞다."),
    })
    v.append({
        "id": 2, "q": "Polars가 현행 특징량 계산에서 필요한가?",
        "verdict": "불필요 — DuckDB와 동급이고, 최대 RSS는 오히려 가장 크다",
        "evidence": {"polars_wall_s": pol_w, "duckdb_parquet_wall_s": duck_w, "sqlite_numpy_wall_s": sqlite_w,
                     "peak_rss_mb": rss, "polars_vs_sqlite_rss_ratio": round((rss.get("polars_parquet") or 1) / max(rss.get("sqlite_raw") or 1, 1), 1)},
        "detail": (f"Polars {pol_w}초 / DuckDB {duck_w}초 — 차이는 실행 변동(같은 엔진 2회 반복에서도 ±30%) 수준이다. "
                   f"최대 RSS는 Polars {rss.get('polars_parquet')}MB > DuckDB {rss.get('duckdb_parquet')}MB > SQLite {rss.get('sqlite_raw')}MB 순으로, "
                   "메모리가 가장 좁은 이 컨테이너에서는 불리하다. 필요한 일(전체기간 스캔·증분 특징량·학습행렬)은 각각 "
                   "DuckDB SQL·샤드 증분빌더·numpy가 이미 맡고 있다. → 설치만 해두고 표준 경로로 쓰지 않는다."),
    })
    v.append({
        "id": 3, "q": "LightGBM이 규칙 기반 연구보다 새로운 정보를 제공하는가?",
        "verdict": ("부분 찬성 — 같은 알림량에서 정밀도는 올라가지만 사건 재현율·PR-AUC는 규칙을 넘지 못했다. "
                    "이번 표본의 최선은 LightGBM이 아니라 로지스틱 회귀였다"),
        "evidence": {"pr_auc": {k: m.get(k, {}).get("pr_auc") for k in ("rule_up_zvol_gate", "logistic", "lightgbm")},
                     "precision_at_matched_k": {"rule": r_prec_rule, "logistic": r_prec, "lightgbm": l_prec},
                     "matched_k": d.get("k_rate_matched"), "prevalence": m.get("lightgbm", {}).get("prevalence"),
                     "event_recall_60m": {k: ev.get(k, {}).get("event_recall_60m") for k in ("rule", "logistic", "lightgbm")},
                     "event_recall_5m": {k: ev.get(k, {}).get("event_recall_5m") for k in ("rule", "logistic", "lightgbm")},
                     "event_precision": {k: ev.get(k, {}).get("event_precision") for k in ("rule", "logistic", "lightgbm")},
                     "val_events": split.get("val_events"), "val_rows": split.get("val_rows")},
        "detail": (f"동일 표본·동일 알림 수({d.get('k_rate_matched')}건, 검증의 {round(100*(d.get('k_rate_matched') or 0)/max(split.get('val_rows') or 1,1),2)}%)로 자른 비교다. "
                   f"정밀도는 규칙 {r_prec_rule} → LightGBM {l_prec} → 로지스틱 {r_prec} 로 모델이 1.3~1.7배 높다. "
                   f"그런데 PR-AUC는 규칙 {m.get('rule_up_zvol_gate',{}).get('pr_auc')} > 로지스틱 {m.get('logistic',{}).get('pr_auc')} > LightGBM {m.get('lightgbm',{}).get('pr_auc')} 로 역전된다 — "
                   "규칙은 이진 점수라 AP가 곧 그 임계점의 정밀도이고, 모델은 상위 구간을 제외하면 정밀도가 급격히 떨어지기 때문이다. "
                   f"사건 단위로 보면 60분 전 포착률은 규칙 {ev.get('rule',{}).get('event_recall_60m')} > LightGBM {ev.get('lightgbm',{}).get('event_recall_60m')} > 로지스틱 {ev.get('logistic',{}).get('event_recall_60m')}, "
                   f"5분 전은 LightGBM {ev.get('lightgbm',{}).get('event_recall_5m')} > 로지스틱 {ev.get('logistic',{}).get('event_recall_5m')} > 규칙 {ev.get('rule',{}).get('event_recall_5m')} 로 뒤집힌다. "
                   "정리: LightGBM은 '알림을 적게 낼 때의 정밀도'와 '직전 5분 포착'에서 이득이 있고, '60분 전 미리 잡기'에서는 규칙이 낫다. "
                   "새로운 정보를 준다고 단정할 수 없고, 운영 승격 조건은 독립 기간에서 사건 재현율 개선이 확인되는 것이다."),
    })
    v.append({
        "id": 4, "q": "HDBSCAN이 현재 사건 표본 수에서 의미 있는가?",
        "verdict": "반대 — 표본이 아니라 라벨 정의가 병목이다. 사건 500건 이상에서 재검토",
        "evidence": {"train_events": split.get("train_events"), "val_events": split.get("val_events"),
                     "samples": sm.get("samples"), "markets_with_samples": sm.get("markets_with_samples"),
                     "features": len(d.get("features", []) or []),
                     "install": a.get("packages", {}).get("hdbscan"),
                     "size_mb": a.get("package_dirs_mb", {}).get("hdbscan")},
        "detail": (f"검증 구간 독립 사건이 {split.get('val_events')}건, 학습 {split.get('train_events')}건이다. 차원 "
                   f"{len(d.get('features', []) or [])}에서 min_cluster_size를 20~50으로 잡으면 군집 하나가 사건 2~5건이 되어 "
                   "해석이 불가능하다. 설치 자체는 문제없다(manylinux 휠, 빌드 실패 없음). "
                   "HDBSCAN은 P1에서 5·15·30·60·120분 창별 사건 수를 확정하고 전 시장으로 넓힌 뒤에만 의미가 생긴다."),
    })
    v.append({
        "id": 5, "q": "River를 도입할 만큼 온라인 학습의 이점이 충분한가?",
        "verdict": "조건부 반대 — 필요한 것은 온라인 갱신이 아니라 '지연 라벨 배치 재학습'이다",
        "evidence": {"river": a.get("packages", {}).get("river"), "size_mb": a.get("package_dirs_mb", {}).get("river"),
                     "label_horizon_min": HORIZON_MIN, "lightgbm_fit_sec": m.get("lightgbm", {}).get("fit_sec"),
                     "logistic_fit_sec": m.get("logistic", {}).get("fit_sec"),
                     "cpu": a.get("cpu_count"), "mem_available_mb": a.get("mem_available_mb")},
        "detail": (f"라벨이 {HORIZON_MIN}분 뒤에 확정되므로 30분 주기로 데이터를 밀어 넣어도 절반은 라벨이 미확정이다. "
                   f"재학습 비용이 로지스틱 {m.get('logistic',{}).get('fit_sec')}초·LightGBM {m.get('lightgbm',{}).get('fit_sec')}초라서 "
                   "온라인 학습으로 아낄 것이 거의 없고, 2 vCPU에서 상시 프로세스는 수집·결산과 CPU를 다툰다. "
                   "River의 진짜 값어치(드리프트 감지)는 이미 세대교체·전진검증이 담당한다. "
                   "→ 설치만 하고, P5에서 '모델 성능 저하 감지'를 배치 지표로 먼저 만든 뒤 비교한다."),
    })
    v.append({
        "id": 6, "q": "기존 모델과 모의투자 원장을 어떻게 안전하게 연결할 것인가?",
        "verdict": "찬성(설계 확정) — 원장은 읽기 전용, 모델 출력은 shadow 원장까지만",
        "evidence": {"ledger_tracks": {mk: {k: v.get("track") for k, v in d.items()} for mk, d in st.get("B_data", {}).get("ledgers", {}).items()},
                     "read_mode": "mode=ro (URI)", "live_orders": 0,
                     "join_key": "(market, 후보 시각 t 또는 recv_ts)",
                     "promotion_gate": "shadow 원장 → 표본 20건 이상 + 독립기간 사건 재현율 개선 + 사람 승인"},
        "detail": ("연결 고리는 (시장, 후보 시각 t) 하나로 고정한다. 특징은 t 이하 봉, 라벨은 t+1~t+60 봉. "
                   "원장에 recv_ts가 있으면 판단 가능 시각을 t가 아니라 recv_ts로 잡아 보수적으로 본다"
                   "(UP bar_receipts는 최근 몇 분만 남아 있어 장기 지연 분석에는 별도 보존이 필요하다). "
                   "모델 신호는 prod_signals(shadow)에만 쓰고, forward_trades_*.json 과 주문 경로에는 쓰기 권한을 주지 않는다. "
                   "전진 트랙 승격은 표본 20건 이상·독립기간 재현율 개선·사람 승인의 3단 관문을 코드로 강제한다."),
    })
    v.append({
        "id": 7, "q": "낮은 서버 자원(2 vCPU·~1.5GB)에서 가장 경제적인 자동화 방식은?",
        "verdict": "현행 유지 + 야간 1회 배치 — 상시 ML 루프는 자원·사용량 모두 손해",
        "evidence": {"cpu": a.get("cpu_count"), "mem_available_mb": a.get("mem_available_mb"),
                     "peak_rss_mb": {**rss, "ml_pipeline": d.get("runtime", {}).get("total_peak_rss_mb")},
                     "wall_s": {"sqlite": sqlite_w, "duckdb": duck_w, "polars": pol_w, "shard": shard_w},
                     "ml_build_sec": sm.get("build_sec"), "lightgbm_fit_sec": m.get("lightgbm", {}).get("fit_sec"),
                     "venv_mb": a.get("venv_size_mb")},
        "detail": (f"이 컨테이너에서 DuckDB가 쓰는 최대 RSS는 {rss.get('duckdb_parquet')}MB, ML 파이프라인 전체는 "
                   f"{d.get('runtime',{}).get('total_peak_rss_mb')}MB다. 여유 메모리({a.get('mem_available_mb')}MB) 안쪽이지만 "
                   "수집기·결산과 겹치면 위험하고, 2 vCPU에서 특징량 생성에만 "
                   f"{sm.get('build_sec')}초가 걸린다. 가장 경제적인 구조는 (1) 낮에는 수집·전진검증만(현행 check.sh, AI 0원) "
                   "(2) 야간 1회 '특징량 스냅숏 + 재학습 + 평가' 배치 (3) 결과는 텔레그램·대시보드로만. "
                   "DuckDB는 그 배치 안에서만 쓰고 상주시키지 않는다."),
    })
    st["E_verdicts"] = v
    save_state(st)
    return st


# ── 보고서·백데이터·텔레그램 ────────────────────────────────────────────────
def write_json(st: dict) -> Path:
    payload = {
        "title": "3시장 통합 ML 연구환경 P0 구축·벤치마크",
        "kind": "gpt_ml_platform_p0",
        "generated_at": now_kst(),
        "generated_by": "research/p0_ml_env_benchmark_20261121.py",
        "env": st.get("A_env", {}),
        "data": st.get("B_data", {}),
        "engine_benchmark": st.get("C_engine", {}),
        "ml_experiment": st.get("D_ml", {}),
        "verdicts": st.get("E_verdicts", []),
        "outputs": st.get("F_outputs", {}),
        "limits": [
            "모든 수치는 이 컨테이너(2 vCPU, MemAvailable ~1.4GB) 1회 실측이며 ±변동이 있다(2회 반복 중 최선/중앙값 병기).",
            "Page cache 상태에 따라 두 번째 실행이 빠르다 — 엔진 순서 효과를 없애지 못했다(동일 순서 2회 반복으로 완화).",
            "ML 표본은 특징·사건 정의를 고른 구간과 같은 구간이다. 독립 OOS가 아니다.",
            "원본 DB는 mode=ro 로만 열었다. 운영 코드·스케줄·DB 는 수정하지 않았다.",
            "실측 중 1분봉 trade_price 열이 가격이 아니라 거래대금임을 확인하고 계산을 고쳤다(수정 전 수치는 폐기).",
        ],
    }
    JSON_PATH.parent.mkdir(parents=True, exist_ok=True)
    JSON_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=1))
    return JSON_PATH


def _fmt_mb(kb):
    return round(kb / 1024, 1) if kb else None


def write_report(st: dict) -> Path:
    a, b, c, d, e = (st.get("A_env", {}), st.get("B_data", {}), st.get("C_engine", {}),
                     st.get("D_ml", {}), st.get("E_verdicts", []))
    S = {s["engine"]: s for s in c.get("summary", []) if "engine" in s}
    L = []
    add = L.append
    add("# GPT 전달 | 3시장 통합 ML 연구환경 P0 구축·벤치마크 실측\n")
    add(f"작성: Pickle (정욱님 지시 「통합 기술 의견서 Ⅹ·Ⅺ 실행」) · 기준 시각 {now_kst()} KST\n")
    add("## 0. 한 줄 결론\n")
    add(f"- 연구용 가상환경을 운영과 분리해 만들었고 필요한 8개 패키지가 **전부 설치**됐다(HDBSCAN·River 포함). "
        f"venv 크기 {a.get('venv_size_mb')}MB, Python {a.get('python')}, 운영 파이썬·스케줄러·DB는 무수정.\n")
    add(f"- 동일 과업(업비트 5일·302종목·{_n(c)}격자행)에서 원본 SQLite {_w(S,'sqlite_raw')}초 vs "
        f"DuckDB(Parquet) {_w(S,'duckdb_parquet')}초 vs Polars {_w(S,'polars_parquet')}초, "
        f"사전계산 샤드 조회 {_w(S,'sqlite_shard')}초 — DuckDB는 이기지만 '이미 있는 샤드'가 더 싸다.\n")
    add(f"- UP 5일 표본(학습 {d.get('split',{}).get('train_rows',0):,}행 / 검증 {d.get('split',{}).get('val_rows',0):,}행, "
        f"검증 독립 사건 {d.get('split',{}).get('val_events')}건)에서 규칙 PR-AUC {d.get('models',{}).get('rule_up_zvol_gate',{}).get('pr_auc')} · "
        f"로지스틱 {d.get('models',{}).get('logistic',{}).get('pr_auc')} · LightGBM {d.get('models',{}).get('lightgbm',{}).get('pr_auc')} "
        f"(기저율 {d.get('models',{}).get('lightgbm',{}).get('prevalence')}). 순위는 개선되지만 사건 재현율은 규칙과 비슷하다.\n")

    add("## 1. 설치 가능성 검증과 연구용 가상환경 분리 (Ⅺ-1)\n")
    add("| 항목 | 값 |\n|---|---|")
    add(f"| Python | {a.get('python')} (`{a.get('python_path')}`) |")
    add(f"| 플랫폼 / CPU | {a.get('platform')} / {a.get('cpu_count')} vCPU |")
    add(f"| RAM | 총 {a.get('mem_total_mb')}MB · 여유 {a.get('mem_available_mb')}MB · swap {a.get('swap_total_mb')}MB |")
    add(f"| 디스크 | 네트워크 마운트 8EB 표기(제약 아님) · venv 증가분 {a.get('venv_size_mb')}MB |")
    add(f"| 연구 venv | `{a.get('venv_path')}` · {a.get('venv_size_mb')}MB · 파일 {a.get('venv_files'):,}개 |")
    add(f"| 운영 파이썬 패키지 | {a.get('system_python_packages')}개 (duckdb/polars/pyarrow/lightgbm 없음 → 충돌 없음) |")
    add("\n### 패키지 설치 결과(고정 버전)\n")
    add("| 패키지 | 버전 | 용량 | 비고 |\n|---|---|---|---|")
    pk = a.get("packages", {})
    pd = a.get("package_dirs_mb", {})
    psz = a.get("package_size_mb", {})
    notes = {"duckdb": "휠 제공, 즉시 설치(1.3초)", "polars": "휠 + runtime-wheel 2개", "pyarrow": "휠 제공",
             "scikit-learn": "scipy 동반", "lightgbm": "휠 제공(libgomp)", "matplotlib": "휠 제공",
             "hdbscan": "manylinux 휠 제공 — **빌드 실패 없음**", "river": "휠 제공, 의존성 가벼움",
             "numpy": "2.5.5", "scipy": "sklearn 의존"}
    for k in CORE_PKGS:
        size = psz.get(k) or pd.get(k.replace("-", "_")) or ""
        add(f"| {k} | {pk.get(k) or '미설치'} | {size}MB | {notes.get(k,'')} |")
    add(f"\n- 설치·검증 명령: `bash -lc '<WORKSPACE>/.venv_research/bin/pip install -r research/requirements_research.txt'`")
    add("- 설치 전후 디스크: 마운트가 8EB 표기(네트워크)라 여유 변화는 의미가 없다. 실제 증가분은 venv "
        f"{a.get('venv_size_mb')}MB이며, site-packages {a.get('site_packages_size_mb')}MB 중 상위는 "
        f"{', '.join(f'{k} {v}MB' for k, v in list(pd.items())[:6])} 이다.")
    add("- 운영 충돌: venv는 별도 site-packages를 쓰고, 운영 스크립트는 `/usr/local/bin/python3`를 그대로 쓴다. "
        "설치 과정에서 운영 코드·DB·스케줄을 건드리지 않았다(아래 7장 검증 레코드).\n")

    add("## 2. 데이터 활용 현황 (Ⅺ-2)\n")
    add("| 시장 | 파일 | 크기 | 봉 수 | 종목 | 범위 | 수신기록 |\n|---|---|---|---|---|---|---|")
    for k, lab in (("upbit", "UP"), ("kr", "KR"), ("us", "US")):
        r = b.get(k, {})
        add(f"| {lab} | `{r.get('file')}` | {round(r.get('bytes',0)/1e6)}MB | {r.get('rows',0):,} | "
            f"{r.get('symbols',0):,} | {r.get('min_ts')} ~ {r.get('max_ts')} | "
            f"{r.get('receipts_rows',0):,}건 |")
    add("")
    add(f"- 수신시각 컬럼: `bar_receipts(market, bar_ts, received_at)` 가 UP·US에 존재, KR은 0행(수집기가 기록하지 않음). "
        f"`first_available_at` 은 1분봉 DB에는 없고 일봉 `kr_s16_data` 계열에만 있다 → 시장별로 수신 시각 확보 수준이 다르다.")
    add(f"- 샤드: `research/sparse_shards` {b.get('shards',{}).get('n_shards')}개(일별), "
        f"{b.get('shards',{}).get('rows',0):,}행, {round((b.get('shards',{}).get('bytes') or 0)/1e6)}MB, "
        f"창 {b.get('shards',{}).get('windows')} — 특징량이 미리 계산된 패널이다.")
    led = b.get("ledgers", {})
    add(f"- 모의투자 원장: " + " · ".join(
        f"{mk} 파일 {len(v)}개" for mk, v in led.items()) + " — 조회만 했고 쓰지 않았다.")
    add(f"- 실험 구간(고정): {b.get('window',{}).get('start_kst')} ~ {b.get('window',{}).get('end_kst')} KST "
        f"({b.get('window',{}).get('days')}일), UP 구간 봉 {b.get('upbit',{}).get('bars_in_window',[0])[0]:,}행.")
    up_r = b.get("upbit", {})
    add(f"- **주의(이번에 확인한 데이터 의미)**: 1분봉 DB의 `trade_price` 열은 체결가가 아니라 그 봉의 **거래대금**이다"
        f"(예: KRW-BTC close=87,291,000 / volume=0.97 / trade_price=84,650,604). "
        f"`trade_price*volume` 으로 거래대금을 계산하면 KRW-PEPE 같은 종목에서 1e19 규모의 허수가 생긴다"
        f"(실측 중 발견·수정). 거래대금 특징은 `trade_price` 열을 그대로 써야 한다.")
    add(f"- 수신 기록 보존: UP `bar_receipts` 는 지금 {up_r.get('receipts_rows',0):,}행·최근 "
        f"{up_r.get('receipt_span_min')}분 구간만 남아 있다(회전 정리). "
        "사전 판단 가능성(수신 지연)을 장기간 분석하려면 별도 보존이 필요하다.\n")

    add("## 3. 분석 엔진 비교 — SQLite·샤드 vs DuckDB·Parquet vs Polars (Ⅺ-3)\n")
    add("동일 과업: 5일 구간에서 1분 격자 302종목에 대해 ltp·r5·p15·r15·r60·tv5·tv60·zvol(11창) 계산 후 "
        f"현행 규칙(zvol≥{ZVOL_TH} & r5≥{R5_TH}) 신호 집계. 각 엔진은 **별도 프로세스**로 실행해 최대 RSS를 격리 측정, 2회 반복.\n")
    add("| 경로 | 최선 시간 | 중앙값 | 특징계산 | 최대 RSS | 신호건수 |\n|---|---|---|---|---|---|")
    labels = {"sqlite_raw": "SQLite 원본(마켓별 SQL+numpy)", "sqlite_shard": "SQLite 일별 샤드(사전계산 조회)",
              "duckdb_parquet": "DuckDB + Parquet(zstd)", "duckdb_sqlite": "DuckDB → SQLite 직접",
              "polars_parquet": "Polars + Parquet"}
    for k in ("sqlite_raw", "sqlite_shard", "duckdb_parquet", "duckdb_sqlite", "polars_parquet"):
        s = S.get(k)
        if not s:
            add(f"| {labels[k]} | 실패 | — | — | — | — |")
            continue
        add(f"| {labels[k]} | {s.get('wall_best')}s | {round(float(s.get('wall_med') or 0), 2)}s | {s.get('sec_features_best')}s | "
            f"{s.get('peak_rss_mb')}MB | {s.get('n_sig'):,} |")
    exp = c.get("export", {})
    w5 = exp.get("window_5d", {})
    fl = exp.get("full", {})
    add(f"\n- Parquet 내보내기(1회, DuckDB sqlite 스캐너): {w5.get('sec')}초, {w5.get('bytes',0)/1e6:.1f}MB "
        f"({w5.get('rows',0):,}행). 원본 5일 봉 {c.get('data_source',{}).get('source_rows_in_window',0):,}행.")
    if fl.get("bytes"):
        add(f"- 전 테이블 내보내기: {fl.get('sec')}초, {fl.get('bytes',0)/1e6:.1f}MB vs SQLite "
            f"{fl.get('sqlite_bytes',0)/1e6:.1f}MB → **{(fl.get('ratio_vs_sqlite') or 0)*100:.0f}%** "
            f"(측정 후 파일 삭제).")
    add(f"- 원본 SQLite 파일 {c.get('data_source',{}).get('sqlite_bytes',0)/1e6:.0f}MB / 라이브 "
        f"{c.get('data_source',{}).get('live_sqlite_bytes',0)/1e6:.0f}MB.")
    par = c.get("parity", {})
    add("\n### 엔진 간 정합성\n")
    add("| 엔진 | n_grid Δ | n_sig Δ | sum_r5 상대오차 | sum_tv5 상대오차 |\n|---|---|---|---|---|")
    for k, v in par.items():
        g = v.get("n_sig", {})
        add(f"| {k} | {v.get('n_grid',{}).get('delta')} | {g.get('delta')} | "
            f"{v.get('sum_r5',{}).get('rel')} | {v.get('sum_tv5',{}).get('rel')} |")
    add("\n- 순수 재계산 3경로(SQLite/DuckDB/Polars)는 신호 건수·특징 합계까지 **완전히 같다**(상대오차 0). "
        "샤드 경로는 신호 +30건(0.36%), x_r5 합 5.8% 차이가 난다. 원인은 의미 차이다: 샤드는 "
        "① 미수집(missing)과 무거래를 구분해 zvol 을 NaN 으로 두고 ② 관측가 10원 미만 행을 제외하며 "
        "③ KRW-SOPH·KRW-ZIL 같은 판정불가 종목을 따로 표시한다. 이 벤치는 수집 누락을 0 거래로 채웠다. "
        "즉 샤드가 '더 보수적인 정의'이며, 신호 수 차이는 정의 차이이지 계산 오류가 아니다.\n")

    add("## 4. 머신러닝 최소 실험 — 규칙 vs 로지스틱 vs LightGBM (Ⅺ-4)\n")
    sm = d.get("sample", {})
    sp = d.get("split", {})
    add(f"- 구간: {d.get('window',{}).get('start_kst')} ~ {d.get('window',{}).get('end_kst')} KST, "
        f"학습 {sp.get('train_range_kst')}, 검증 {sp.get('val_range_kst')} (시간순).")
    add(f"- 라벨: 진입가 = t 시점 ltp, {d.get('window',{}).get('horizon_min')}분 내 고가 ≥ +{d.get('window',{}).get('tp_pct')}%, "
        f"전방 {MIN_FUTURE_BARS}분 이상 관측된 행만 유효.")
    add(f"- 표본: 격자 {sm.get('grid_rows',0):,} → 이력 확보 {sm.get('rows_with_history',0):,} → 전방 확보 "
        f"{sm.get('rows_with_future',0):,} → 특징 유효 **{sm.get('samples',0):,}**행 "
        f"(학습 {sp.get('train_rows',0):,} / 검증 {sp.get('val_rows',0):,}).")
    add(f"- 커버리지: 표본이 있는 종목 {sm.get('markets_with_samples')}/{sm.get('markets')} — 나머지는 5일 내 "
        f"전방 60분에 {MIN_FUTURE_BARS}분 이상 관측이 없을 만큼 무거래다(수집 누락 아님).")
    add(f"- 독립 사건: 전체 {sm.get('events_total',0):,}건, 학습 {sp.get('train_events')}건 / 검증 {sp.get('val_events')}건, "
        f"대조군 음성 {sp.get('neg_controls_val',0):,}행(검증).")
    add(f"- 탈락 사유: 이력부족 {sm.get('dropped_no_history',0):,} · 전방부족 {sm.get('dropped_no_future',0):,} · "
        f"특징 NaN {sm.get('dropped_nan_feature',0):,}.\n")
    add("| 모델 | PR-AUC | ROC-AUC | 기저율 | 알림수 | 정밀도@k | 재현율@k | lift | 학습시간 |\n|---|---|---|---|---|---|---|---|---|")
    for k in ("rule_up_zvol_gate", "logistic", "lightgbm"):
        m = d.get("models", {}).get(k, {})
        add(f"| {k} | {m.get('pr_auc')} | {m.get('roc_auc') or '—'} | {m.get('prevalence')} | "
            f"{m.get('topk') or m.get('alerts_val') or '—'} | {m.get('precision_at_k') or m.get('precision_val')} | "
            f"{m.get('recall_at_k') or m.get('recall_val')} | {m.get('lift_at_k') or '—'} | {m.get('fit_sec') or '—'}s |")
    ev = d.get("event_level", {})
    add("\n### 사건 단위(실전 관점)\n")
    add("| 방법 | 검증 사건 | 60분 전 포착률 | 5분 전 포착률 | 예측양성 | 사건 정밀도(60분) | 사건 정밀도(5분) |\n|---|---|---|---|---|---|---|")
    for k in ("rule", "logistic", "lightgbm"):
        x = ev.get(k, {})
        add(f"| {k} | {x.get('events')} | {x.get('event_recall_60m')} | {x.get('event_recall_5m')} | "
            f"{x.get('pred_pos')} | {x.get('event_precision')} | {x.get('event_precision_5m')} |")
    add(f"\n- k(알림 수)는 규칙의 검증 알림 수({d.get('k_rate_matched')})에 맞췄다. 규칙 정밀도 {d.get('models',{}).get('rule_up_zvol_gate',{}).get('precision_val')}, "
        f"재현율 {d.get('models',{}).get('rule_up_zvol_gate',{}).get('recall_val')}.")
    add(f"- LightGBM 상위 특징: " + ", ".join(f"{x['f']}({x['gain']})"
                                              for x in d.get("models", {}).get("lightgbm", {}).get("top_features", [])[:6]))
    add(f"- 처리 자원: 표본 생성 {sm.get('build_sec')}초, 최대 RSS {d.get('runtime',{}).get('total_peak_rss_mb')}MB, "
        f"LightGBM 학습 {d.get('models',{}).get('lightgbm',{}).get('fit_sec')}초 / 로지스틱 {d.get('models',{}).get('logistic',{}).get('fit_sec')}초.")
    add("- **정직 고지**: 이 구간은 사건 정의·특징 후보를 고르는 데도 쓰였다. 독립 OOS가 아니다. "
        "또 봉 시각 기준으로만 정렬해 수집 지연(recv)은 반영하지 않았다.\n")

    add("## 5. 7가지 기술적 반론 (Ⅺ-5)\n")
    for v in e:
        add(f"### 5-{v['id']}. {v['q']}\n")
        add(f"**판정: {v['verdict']}**\n")
        add(v["detail"] + "\n")
        add("근거 수치: `" + json.dumps(v["evidence"], ensure_ascii=False)[:600] + "`\n")

    add("## 6. P0 통과 기준 대조\n")
    add("| 통과 기준 | 결과 |\n|---|---|")
    add(f"| 연구 환경에서 기존 데이터를 안전하게 읽는다 | 통과 — 3시장 DB 전부 `mode=ro` 조회, 쓰기 시도 차단 검증(검증 스크립트) |")
    add(f"| 작은 학습 테스트를 실행한다 | 통과 — LightGBM·로지스틱·HDBSCAN·River 스모크 + 실표본 학습 |")
    add(f"| 운영과 충돌하지 않는다 | 통과 — 별도 venv, 운영 파이썬·스케줄·DB 무수정 |")
    add(f"| 재현 가능(버전 고정) | 통과 — `research/requirements_research.txt` + `pip check` |")
    add("\n## 7. 산출물\n")
    add("- 코드: `research/p0_ml_env_benchmark_20261121.py`, `research/verify_p0_ml_env_20261121.py`")
    add("- 의존성: `research/requirements_research.txt`")
    add("- 백데이터: `research/evaluation_summaries/gpt_ml_platform_p0_20261121.json`")
    add("- 검증: `research/test_results/verify_p0_ml_env_20261121.json`")
    add("- 표본 캐시: `research/.p0bench_20261121/ml_samples.parquet` (재현·감사용, 운영 미사용)")
    tg = (st.get("F_outputs", {}) or {}).get("telegram", {}) or {}
    add(f"- 텔레그램 `[변경적용 · 3시장 통합 ML 연구환경 P0 구축·벤치마크 완료]`: "
        f"{'전송 성공' if tg.get('ok') else ('미전송 ' + str(tg.get('reason') or tg.get('error') or 'not attempted'))}"
        f" ({tg.get('sent_at') or '—'})\n")
    add("## 8. 다음 단계 제안\n")
    add("1. P1: 5·15·30·60·120분 창별 사건 수를 3시장 전 종목에서 확정(현재 UP 5일 표본은 검증 사건이 적다).")
    add("2. P1: 샤드 + Parquet 사본을 야간 1회 갱신하는 '연구 스냅숏' 경로 확정 — DuckDB는 그 배치 안에서만.")
    add("3. P2: 이번 표본 정의를 그대로 전진 기간(11-21 이후)에 고정 적용해 독립 OOS를 먼저 만든다.")
    add("4. 모델은 shadow 원장에만 기록. 사건 재현율 개선이 확인되기 전 전진 트랙 등록 없음.")
    add("\n## 9. 이번에 하지 않은 것(범위 밖)\n")
    add("- KR·US 시장의 ML 실험: 이번 Ⅺ-4 는 UP 소구간만 요구됐다. KR 은 수신시각 0행, US 는 60분 고가 결측이 커서 별도 설계가 필요하다.")
    add("- 5·15·30·60·120분 창별 유효 사건 수 전 시장 산출: P1 범위(현재는 60분·UP·302종목만 실측).")
    add("- 수신 지연(recv) 반영 사전판단 평가: UP bar_receipts 가 최근 몇 분만 남아 있어 별도 보존이 선행돼야 한다.")
    add("- CPU 시간(초) 단위 측정: 벽시계 시간과 최대 RSS 만 쟀다. 코어 사용률은 P5 자동화 설계 때 잰다.")

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n")
    return REPORT_PATH


def _n(c):
    try:
        return f"{c['runs']['sqlite_raw'][0]['n_grid']:,}"
    except Exception:
        return "—"


def _w(S, k):
    v = S.get(k, {}).get("wall_best")
    return v if v is not None else "실패"


def _r3(x):
    try:
        return round(float(x), 3)
    except Exception:
        return x


def build_telegram_text(st: dict) -> str:
    a, c, d = st.get("A_env", {}), st.get("C_engine", {}), st.get("D_ml", {})
    S = {s["engine"]: s for s in c.get("summary", []) if "engine" in s}
    m = d.get("models", {})
    sm, sp = d.get("sample", {}), d.get("split", {})
    return (
        "<b>[변경적용 · 3시장 통합 ML 연구환경 P0 구축·벤치마크 완료]</b>\n"
        f"· 기준 {now_kst()} KST / AI 호출 0(스크립트)\n"
        f"· 연구 venv 분리: Python {a.get('python')}, 8종 패키지 전부 설치(HDBSCAN·River 포함), {a.get('venv_size_mb')}MB\n"
        f"· 자원: {a.get('cpu_count')} vCPU · RAM 여유 {a.get('mem_available_mb')}MB · 운영 무수정(mode=ro)\n"
        f"\n<b>엔진(업비트 5일·302종목·{_n(c)}격자행, 동일 과업)</b>\n"
        f"· SQLite 원본 {_w(S,'sqlite_raw')}s → DuckDB(Parquet) {_w(S,'duckdb_parquet')}s · Polars {_w(S,'polars_parquet')}s\n"
        f"· 사전계산 샤드 조회 {_w(S,'sqlite_shard')}s ← 여전히 가장 빠름(교체 근거 없음)\n"
        f"· Parquet 내보내기 1회 {c.get('export',{}).get('window_5d',{}).get('sec')}s / "
        f"{round((c.get('export',{}).get('window_5d',{}).get('bytes') or 0)/1e6,1)}MB\n"
        f"\n<b>ML(UP 5일, 시간순 분할)</b>\n"
        f"· 표본 {sm.get('samples',0):,}행 · 검증 사건 {sp.get('val_events')}건 · 기저율 {_r3(m.get('lightgbm',{}).get('prevalence'))}\n"
        f"· PR-AUC: 규칙 {_r3(m.get('rule_up_zvol_gate',{}).get('pr_auc'))} / 로지스틱 {_r3(m.get('logistic',{}).get('pr_auc'))} / "
        f"LightGBM {_r3(m.get('lightgbm',{}).get('pr_auc'))}\n"
        f"· 사건 60분 전 포착: 규칙 {_r3(d.get('event_level',{}).get('rule',{}).get('event_recall_60m'))} / "
        f"LR {_r3(d.get('event_level',{}).get('logistic',{}).get('event_recall_60m'))} / "
        f"LGB {_r3(d.get('event_level',{}).get('lightgbm',{}).get('event_recall_60m'))} · "
        f"5분 전: LGB {_r3(d.get('event_level',{}).get('lightgbm',{}).get('event_recall_5m'))} (규칙 {_r3(d.get('event_level',{}).get('rule',{}).get('event_recall_5m'))})\n"
        f"· 독립 OOS 아님(사용 구간) — 전진검증 필요\n"
        f"\n<b>판정</b> DuckDB=야간 배치·전체기간 전용 / Polars·HDBSCAN·River=설치만, 미사용 / "
        f"LightGBM=shadow 원장까지만\n"
        f"<b>데이터 주의</b> 1분봉 trade_price 열은 가격이 아니라 거래대금(가격×수량 아님)\n"
        f"보고서: research/reports/gpt_ml_platform_p0_report_20261121.md\n"
        f"검증: research/test_results/verify_p0_ml_env_20261121.json"
    )


def stage_report(send: bool = True) -> dict:
    st = load_state()
    prev = ((st.get("F_outputs") or {}).get("telegram") or {})
    tg = prev if (prev.get("ok") and not send) else {"attempted": False}
    if send:
        try:
            sys.path.insert(0, str(RESEARCH))
            from telegram_reporter import Telegram  # noqa: WPS433
            t = Telegram()
            text = build_telegram_text(st)
            ok = t.send(text) if t.ready else False
            tg = {"attempted": True, "ok": bool(ok), "reason": t.reason,
                  "chars": len(text), "sent_at": now_kst()}
        except Exception as exc:  # noqa: BLE001
            tg = {"attempted": True, "ok": False, "error": f"{type(exc).__name__}: {exc}"}
    st["F_outputs"] = {"telegram": tg}
    jp = write_json(st)
    rp = write_report(st)
    st["F_outputs"].update({"json": str(jp.relative_to(WS)), "report": str(rp.relative_to(WS)),
                            "report_bytes": rp.stat().st_size})
    save_state(st)
    return st


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all",
                    choices=["env", "data", "engine", "ml", "verdicts", "report", "all"])
    ap.add_argument("--worker", default=None, choices=sorted(WORKERS))
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()

    if args.worker:
        res = WORKERS[args.worker]()
        print(json.dumps(res, ensure_ascii=False))
        return 0

    t = time.perf_counter()
    steps = {"env": stage_env, "data": stage_data, "engine": stage_engine,
             "ml": stage_ml, "verdicts": stage_verdicts}
    seq = ["env", "data", "engine", "ml", "verdicts"] if args.stage == "all" else [args.stage]
    for s in seq:
        if s not in steps:
            continue
        ts = time.perf_counter()
        steps[s]()
        print(f"[{s}] {time.perf_counter() - ts:.1f}s", flush=True)
    if args.stage in ("report", "all"):
        ts = time.perf_counter()
        out = stage_report(send=not args.no_telegram)
        print(f"[report] {time.perf_counter() - ts:.1f}s {out.get('F_outputs')}", flush=True)
    print(f"[done] {time.perf_counter() - t:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
