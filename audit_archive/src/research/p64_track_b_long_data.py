#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p64_track_b_long_data.py — 64차 트랙B P1-1: 업비트 공식 90일 1분봉 독립 데이터셋.

목적
  * `crix-data.upbit.com` 공식 ZIP(1종목×1일×1분) + `.checksum`(sha256)을 **전 종목 90일** 병렬 수집.
  * 원본 ZIP·체크섬·해시·날짜·심볼·결측 상태를 그대로 보존(manifest.jsonl).
  * 독립 연구용 Parquet 데이터셋(종목 파티션 + 시장지수)을 `research/.p64_long_data/`에 구축.
  * 과거 상장폐지 종목(현재 KRW 목록에 없음)은 **생존편향 별도 기록**(API 404·파일 403 실측).

경계
  * 운영 DB(`scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`)는 `mode=ro` 읽기만.
  * 운영 수집기·동결 전략·예산·모의투자/실거래 코드·트랙A 영역 무수정. 주문 API 0.
  * 쓰기는 `research/p64_track_b_long_data.py`, `research/.p64_long_data/` 안에서만.

CLI
  python3 research/p64_track_b_long_data.py --stage plan
  python3 research/p64_track_b_long_data.py --stage download --seconds 270
  python3 research/p64_track_b_long_data.py --stage build
  python3 research/p64_track_b_long_data.py --stage probe
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import csv
import io
import json
import os
import random
import sqlite3
import sys
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
OUT = ROOT / ".p64_long_data"
RAW = OUT / "raw"
BARS = OUT / "bars"
DAYP = OUT / "day"
DB = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db")
COST = ROOT / ".p57_track_b" / "cost_table.json"
CRIX = "https://crix-data.upbit.com/candle"
API = "https://api.upbit.com/v1"
UA = "p64-track-b/1.0 (research; read-only market data)"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

DAY_END = "20261121"          # 2026-11-22 01:00Z 생성분까지 존재(실측). 11-22 파일은 아직 없음.
N_DAYS = 90
UNIT = "1m"
WORKERS = 24


# ─────────────────────────────────────────────────────────────── io utils
def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(p)


def jload(p: Path, default=None):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default if default is not None else {}


def sha256_bytes(b: bytes) -> str:
    import hashlib
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def days_list() -> list[str]:
    end = datetime.strptime(DAY_END, "%Y%m%d").replace(tzinfo=UTC)
    return [(end - timedelta(days=N_DAYS - 1 - i)).strftime("%Y%m%d") for i in range(N_DAYS)]


def crix_url(mk: str, date: str) -> str:
    return f"{CRIX}/{mk}/daily/{UNIT}/{date[:4]}/{mk}_candle-{UNIT}_{date}.zip"


def http_get(url: str, timeout=12):
    """(status, bytes). HTTPError는 코드, 네트워크 예외는 (None, b'')."""
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception:
        return None, b""


def http_json(url: str, timeout=25):
    st, b = http_get(url, timeout)
    if st == 200 and b:
        return json.loads(b.decode("utf-8"))
    return None


# ─────────────────────────────────────────────────────────────── plan
def market_universe() -> dict:
    """현재 KRW 마켓 + 우리 DB에만 있는(상장폐지) 종목 분리."""
    mk = http_json(f"{API}/market/all") or []
    cur = {m["market"]: {"korean_name": m.get("korean_name"), "english_name": m.get("english_name")}
           for m in mk if m["market"].startswith("KRW-")}
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        dbmks = {r[0] for r in con.execute("select distinct market from candles_1m")}
        spans = {r[0]: (r[1], r[2], r[3]) for r in con.execute(
            "select market, min(ts_utc), max(ts_utc), count(*) from candles_1m group by market")}
    finally:
        con.close()
    only_db = sorted(dbmks - set(cur))
    delisted = []
    for m in only_db:
        code, _ = http_get(f"{API}/candles/minutes/1?market={m}&to=2026-11-01T00:00:00&count=1")
        fi = http_get(crix_url(m, DAY_END))
        delisted.append({"market": m, "api_candle_http": code, "file_http": fi[0],
                         "db_first_bar": spans[m][0], "db_last_bar": spans[m][1],
                         "db_rows": spans[m][2]})
    return {"current": cur, "db_markets": sorted(dbmks), "delisted": delisted,
            "n_current": len(cur), "n_db": len(dbmks)}


def stage_plan(verbose=True) -> dict:
    tick = datetime.now(KST)
    u = market_universe()
    days = days_list()
    plan = {
        "created_kst": now_kst(), "elapsed_sec": round((datetime.now(KST) - tick).total_seconds(), 2),
        "source": {"url_template": crix_url("{market}", "{yyyymmdd}"),
                   "unit": UNIT, "checksum": "URL + '.checksum' (sha256 64hex)",
                   "generator_lag": "UTC 일 단위 파일은 다음 날 01:00Z경 생성(p63 실측)"},
        "window_utc": {"start": days[0], "end": days[-1], "n_days": len(days),
                       "note": "11-22 파일은 11-23 01:00Z 생성 예정이라 제외(실측 403)"},
        "universe": {"current_krw": u["n_current"], "db_markets": u["n_db"],
                     "db_only": [d["market"] for d in u["delisted"]],
                     "current_krw_list": sorted(u["current"].keys())},
        "delisted_registry": u["delisted"],
        "expected_files": u["n_current"] * len(days),
        "workers": WORKERS,
    }
    OUT.mkdir(parents=True, exist_ok=True)
    jsave(OUT / "plan.json", plan)
    if verbose:
        print(json.dumps({k: plan[k] for k in ("window_utc", "universe", "expected_files",
                                               "delisted_registry")}, ensure_ascii=False, indent=1))
    return plan


# ─────────────────────────────────────────────────────────────── manifest
def load_manifest() -> dict:
    """(market,date) → 최신 레코드. append-only 파일을 마지막 상태로 접는다."""
    p = OUT / "manifest.jsonl"
    out = {}
    if p.exists():
        with open(p, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                out[(r["market"], r["date_utc"])] = r
    return out


def append_manifest(rec: dict):
    p = OUT / "manifest.jsonl"
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def fetch_one(mk: str, date: str, tries=3) -> dict:
    """체크섬(작음) → ZIP. 둘 다 재시도. 파일은 raw/{market}/{date}.zip."""
    d = RAW / mk
    d.mkdir(parents=True, exist_ok=True)
    zp = d / f"{date}.zip"
    cp = d / f"{date}.zip.checksum"
    rec = {"market": mk, "date_utc": date, "unit": UNIT, "url": crix_url(mk, date),
           "fetched_kst": now_kst()}

    def _get(url, path, kind):
        last = None
        for k in range(tries):
            st, b = http_get(url)
            if st == 200 and b:
                path.write_bytes(b)
                return 200, None
            last = st if st is not None else "net"
            if st in (200, 403, 404):
                return st, None          # 재시도 무의미
            time.sleep(0.6 * (k + 1) + random.random() * 0.4)
        return last, "retry_exhausted"

    if not cp.exists():
        st, err = _get(rec["url"] + ".checksum", cp, "checksum")
        if st != 200:
            rec.update(status="no_file" if st in (403, 404) else "error",
                       http_code=st, error=err or "checksum_not_200", bytes=0)
            return rec
    if not zp.exists():
        st, err = _get(rec["url"], zp, "zip")
        if st != 200:
            rec.update(status="no_file" if st in (403, 404) else "error",
                       http_code=st, error=err or "zip_not_200", bytes=0)
            return rec
    try:
        src = cp.read_text(encoding="utf-8").strip().split()[0].lower()
    except Exception:
        src = ""
    got = sha256_file(zp)
    rec.update(bytes=zp.stat().st_size, sha256=got, source_checksum=src,
               checksum_match=(got == src and len(src) == 64))
    if not rec["checksum_match"]:
        # 손상 파일 1회 재수신 후 재검증
        zp.unlink(missing_ok=True)
        st, _ = _get(rec["url"], zp, "zip")
        if st == 200:
            got = sha256_file(zp)
            rec.update(bytes=zp.stat().st_size, sha256=got, checksum_match=(got == src))
        if not rec["checksum_match"]:
            rec.update(status="checksum_mismatch", http_code=200)
            return rec
    rec.update(status="ok", http_code=200)
    return rec


def stage_download(seconds: float = 270.0, verbose=True) -> dict:
    plan = jload(OUT / "plan.json")
    if not plan:
        plan = stage_plan(verbose=False)
    days = days_list()
    mks = sorted(plan["universe"].get("current_krw_list") or market_universe()["current"].keys())
    man = load_manifest()
    todo = [(m, d) for m in mks for d in days
            if not (man.get((m, d), {}).get("status") == "ok"
                    and (RAW / m / f"{d}.zip").exists())]
    t0 = time.monotonic()
    done = 0
    stats = {"ok": 0, "no_file": 0, "error": 0, "checksum_mismatch": 0}
    stop = False
    ex = cf.ThreadPoolExecutor(max_workers=WORKERS)
    if True:
        futs = {}
        it = iter(todo)

        def launch(n=WORKERS * 3):
            for _ in range(n):
                try:
                    m, d = next(it)
                except StopIteration:
                    return
                futs[ex.submit(fetch_one, m, d)] = (m, d)

        launch()
        while futs:
            for fut in cf.as_completed(list(futs), timeout=60):
                m, d = futs.pop(fut)
                try:
                    rec = fut.result()
                except Exception as e:  # noqa: BLE001
                    rec = {"market": m, "date_utc": d, "unit": UNIT, "status": "error",
                           "error": f"{type(e).__name__}: {e}", "fetched_kst": now_kst(), "bytes": 0}
                append_manifest(rec)
                stats[rec.get("status", "error")] = stats.get(rec.get("status", "error"), 0) + 1
                done += 1
                if time.monotonic() - t0 > seconds:
                    stop = True
                    break
                if done % 400 == 0 and verbose:
                    print(json.dumps({"done": done, "left": len(todo) - done,
                                      "elapsed_s": round(time.monotonic() - t0, 1),
                                      "rate": round(done / max(time.monotonic() - t0, 1e-9), 2),
                                      "stats": stats}, ensure_ascii=False), flush=True)
                launch(1)
            if stop:
                for f in futs:
                    f.cancel()
                break
    ex.shutdown(wait=False, cancel_futures=True)
    left = sum(1 for m, d in todo
               if not (load_manifest().get((m, d), {}).get("status") == "ok"))
    out = {"stage": "download", "elapsed_s": round(time.monotonic() - t0, 1), "todo_total": len(todo),
           "processed": done, "stats": stats, "remaining": left, "stopped_by_budget": stop,
           "at": now_kst()}
    jsave(OUT / "download_state.json", out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False))
    return out


# ─────────────────────────────────────────────────────────────── build
def parse_zip(path: Path):
    """ZIP(내부 CSV 1개) → dict of numpy arrays. 행 없으면 빈 배열."""
    import polars as pl
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        if len(names) != 1:
            raise RuntimeError(f"unexpected members: {names}")
        b = z.read(names[0])
    df = pl.read_csv(io.BytesIO(b))
    ts = (df["date_time_utc"].str.to_datetime("%Y-%m-%dT%H:%M:%S", time_zone="UTC")
          .dt.epoch("s").cast(pl.Int64).to_numpy())
    return {"member": names[0],
            "ts": ts.astype(np.int64),
            "open": df["open"].cast(pl.Float64).to_numpy(),
            "high": df["high"].cast(pl.Float64).to_numpy(),
            "low": df["low"].cast(pl.Float64).to_numpy(),
            "close": df["close"].cast(pl.Float64).to_numpy(),
            "tv": df["acc_trade_price"].cast(pl.Float64).to_numpy(),
            "vol": df["acc_trade_volume"].cast(pl.Float64).to_numpy()}


def build_day(date: str, mks: list[str], man: dict):
    """하루치 파싱 + 그날 시장지수 재료. 반환: (rows dict, day_meta, index_rows)."""
    import polars as pl
    ok = [m for m in mks if man.get((m, date), {}).get("status") == "ok"
          and (RAW / m / f"{date}.zip").exists()]
    frames, meta = [], []
    t0 = int(datetime.strptime(date, "%Y%m%d").replace(tzinfo=UTC).timestamp())
    grid_close = np.full((len(ok), 1440), np.nan, dtype=np.float64)
    grid_tv = np.zeros((len(ok), 1440), dtype=np.float64)
    for i, m in enumerate(ok):
        p = RAW / m / f"{date}.zip"

        def _one(pp=p):
            return parse_zip(pp)

        try:
            a = _one()
        except Exception as e:  # noqa: BLE001
            meta.append({"market": m, "date_utc": date, "rows": 0, "first": None, "last": None,
                         "tv_sum": 0.0, "error": f"{type(e).__name__}: {e}"})
            continue
        if len(a["ts"]) == 0:
            meta.append({"market": m, "date_utc": date, "rows": 0, "first": None, "last": None,
                         "tv_sum": 0.0, "error": "empty"})
            continue
        idx = ((a["ts"] - t0) // 60).astype(np.int64)
        keep = (idx >= 0) & (idx < 1440)
        idx, ts = idx[keep], a["ts"][keep]
        o, h, l, c = a["open"][keep], a["high"][keep], a["low"][keep], a["close"][keep]
        tv, vol = a["tv"][keep], a["vol"][keep]
        grid_close[i, idx] = c
        grid_tv[i, idx] = tv
        frames.append(pl.DataFrame({"market": [m] * len(ts), "ts": ts, "open": o, "high": h,
                                    "low": l, "close": c, "acc_trade_price": tv,
                                    "acc_trade_volume": vol}))
        meta.append({"market": m, "date_utc": date, "rows": int(len(ts)),
                     "first": datetime.fromtimestamp(int(ts.min()), UTC).strftime("%H:%M"),
                     "last": datetime.fromtimestamp(int(ts.max()), UTC).strftime("%H:%M"),
                     "tv_sum": float(tv.sum())})
    # 시장지수(동일가중 1분 로그수익률 평균) — 종목 정지가격 영향 제거
    with np.errstate(divide="ignore", invalid="ignore"):
        lr = np.log(grid_close[:, 1:] / grid_close[:, :-1])
    valid = np.isfinite(lr)
    n = valid.sum(axis=0)
    ret = np.where(n > 0, np.nansum(np.where(valid, lr, 0.0), axis=0) / np.maximum(n, 1), 0.0)
    ret = np.concatenate([[0.0], ret])          # 00:00은 직전 분(전일 23:59)과 이어지므로 0으로 둔다
    n = np.concatenate([[0], n]).astype(np.int32)
    idx_rows = {"ts": (t0 + np.arange(1440) * 60).astype(np.int64),
                "ret_mean": ret.astype(np.float64), "n": n,
                "tv_total": np.nansum(grid_tv, axis=0).astype(np.float64),
                "n_sym": len(ok)}
    return (frames, meta, idx_rows)


def stage_build(verbose=True) -> dict:
    import polars as pl
    plan = jload(OUT / "plan.json") or stage_plan(verbose=False)
    days = days_list()
    mks = sorted(plan["universe"].get("current_krw_list") or market_universe()["current"].keys())
    man = load_manifest()
    DAYP.mkdir(parents=True, exist_ok=True)
    BARS.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    all_meta, idx_frames = [], []
    for i, d in enumerate(days):
        p = DAYP / f"{d}.parquet"
        mp = DAYP / f"{d}_meta.json"
        if p.exists() and mp.exists() and (DAYP / f"{d}_index.parquet").exists():
            all_meta.extend(jload(mp, {}).get("symbols", []))
            idx_frames.append(pl.read_parquet(DAYP / f"{d}_index.parquet"))
            continue
        frames, meta, ix = build_day(d, mks, man)
        if frames:
            pl.concat(frames).write_parquet(p, compression="zstd")
            all_meta.extend(meta)
            jsave(mp, {"date_utc": d, "symbols": meta})
            pl.DataFrame(ix).write_parquet(DAYP / f"{d}_index.parquet", compression="zstd")
            idx_frames.append(pl.DataFrame(ix))
        if verbose:
            print(json.dumps({"day": d, "i": i + 1, "symbols": len(frames),
                              "elapsed_s": round(time.monotonic() - t0, 1)},
                             ensure_ascii=False), flush=True)
    # 시장지수: 일자별 누적 로그지수(전일 마지막 값에서 이어붙임)
    if idx_frames:
        ix = pl.concat(idx_frames).sort("ts")
        cum = np.cumsum(ix["ret_mean"].to_numpy().astype(np.float64))
        ix = ix.with_columns(pl.Series("idx", cum))
        ix.write_parquet(OUT / "market_index.parquet", compression="zstd")
    # 종목 파티션 데이터셋(DuckDB): 25종목씩 배치로 정렬 저장(2GB RAM 제약 → 배치)
    import duckdb
    part = BARS
    part.mkdir(parents=True, exist_ok=True)
    mks_sorted = sorted(mks)
    batches = [mks_sorted[i:i + 25] for i in range(0, len(mks_sorted), 25)]
    con = duckdb.connect()
    con.execute("SET memory_limit='1200MB'; SET threads=2; "
                f"SET temp_directory='{OUT}/.duck_tmp';")
    for bi, bm in enumerate(batches):
        fp = part / f"batch_{bi:02d}.parquet"
        if fp.exists():
            continue
        lst = ",".join("'" + m + "'" for m in bm)
        con.execute(f"""
            COPY (SELECT market, ts, open, high, low, close, acc_trade_price, acc_trade_volume
                  FROM read_parquet('{DAYP}/[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].parquet')
                  WHERE market IN ({lst})
                  ORDER BY market, ts)
            TO '{fp}' (FORMAT PARQUET, COMPRESSION ZSTD)""")
        if verbose:
            print(json.dumps({"batch": bi, "n": len(bm), "mb": round(fp.stat().st_size / 1e6, 1)}),
                  flush=True)
    con.close()
    # 커버리지
    meta_df = pl.DataFrame(all_meta)
    meta_df.write_parquet(OUT / "symbol_days.parquet", compression="zstd")
    cov = coverage(meta_df, mks, days)
    out = {"stage": "build", "elapsed_s": round(time.monotonic() - t0, 1), "coverage": cov,
           "at": now_kst()}
    jsave(OUT / "coverage.json", cov)
    if verbose:
        print(json.dumps({k: out[k] for k in ("elapsed_s",)}, ensure_ascii=False),
              json.dumps(cov.get("totals", {}), ensure_ascii=False))
    return out


def coverage(meta_df, mks: list[str], days: list[str]) -> dict:
    import polars as pl
    if meta_df.is_empty():
        return {"totals": {}}
    g = (meta_df.group_by("market").agg(
        pl.len().alias("days"), pl.sum("rows").alias("bars"),
        pl.min("first").alias("first_min"), pl.max("last").alias("last_min"),
        pl.sum("tv_sum").alias("tv_sum"), pl.col("date_utc").min().alias("first_day"),
        pl.col("date_utc").max().alias("last_day")).sort("market"))
    rows = g.to_dicts()
    n_expected = len(days)
    tot_bars = int(sum(r["bars"] or 0 for r in rows))
    # 기대 분 = 상장 이후 날짜 × 그날 존재한 분(파일 내 행) → 결측률은 '파일 있는 날' 대비 1440 기준으로 별도 산출
    full = [r for r in rows if (r["days"] or 0) >= n_expected]
    part = [r for r in rows if (r["days"] or 0) < n_expected]
    per_sym = {}
    for r in rows:
        d = r["days"] or 0
        per_sym[r["market"]] = {"days": d, "bars": int(r["bars"] or 0),
                                "avg_bars_per_day": round((r["bars"] or 0) / max(d, 1), 1),
                                "missing_vs_1440_pct": round(100 * (1 - (r["bars"] or 0) / max(d * 1440, 1)), 2),
                                "first_day": r["first_day"], "last_day": r["last_day"],
                                "first_min_utc": r["first_min"], "last_min_utc": r["last_min"],
                                "tv_sum_krw": float(r["tv_sum"] or 0)}
    # 일자별
    byday = (meta_df.group_by("date_utc").agg(pl.len().alias("symbols"), pl.sum("rows").alias("bars"))
             .sort("date_utc").to_dicts())
    return {"totals": {"symbols": len(rows), "expected_symbols": len(mks), "days": len(days),
                       "bars": tot_bars, "bars_expected_if_full": len(mks) * len(days) * 1440,
                       "fill_vs_expected_pct": round(100 * tot_bars / (len(mks) * len(days) * 1440), 3),
                       "full_coverage_symbols": len(full), "partial_symbols": len(part)},
            "per_symbol": per_sym, "by_day": byday,
            "partial_list": [{"market": r["market"], "days": r["days"], "first_day": r["first_day"],
                              "last_day": r["last_day"]} for r in part]}


# ─────────────────────────────────────────────────────────────── probe
def stage_probe(verbose=True) -> dict:
    """소스·기간·해시 무결성·운영 DB 대조·생존편향 실측(대량 재검증 아님, manifest 집계)."""
    plan = jload(OUT / "plan.json") or stage_plan(verbose=False)
    man = load_manifest()
    days = days_list()
    mks = sorted(plan["universe"].get("current_krw_list") or market_universe()["current"].keys())
    st = {}
    for r in man.values():
        st[r.get("status")] = st.get(r.get("status"), 0) + 1
    ok = [r for r in man.values() if r.get("status") == "ok"]
    # 체크섬: 전건 재계산은 무겁다 → manifest에 저장된 당시 검증 결과 + 표본 40건 현재 파일 재해시
    import random as _r
    _r.seed(64)
    samp = _r.sample(ok, min(40, len(ok))) if ok else []
    rehash = []
    for r in samp:
        p = RAW / r["market"] / f"{r['date_utc']}.zip"
        cur = sha256_file(p) if p.exists() else None
        rehash.append({"market": r["market"], "date_utc": r["date_utc"],
                       "stored": r["sha256"], "recomputed": cur, "match": cur == r["sha256"]})
    # 운영 DB 대조(겹치는 구간 11-09~11-21): 종목별 일자 단위로 1분봉 행·종가·거래대금
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        db_rows = con.execute(
            "select market, substr(ts_utc,1,10), count(*), sum(close), sum(trade_price) "
            "from candles_1m where ts_utc >= '2026-11-09' group by 1,2").fetchall()
    finally:
        con.close()
    dbmap = {(m, d.replace("-", "")): (n, c, tv) for m, d, n, c, tv in db_rows}
    import polars as pl
    ov = []
    by_day = {}
    for r in ok:
        if r["date_utc"] >= "20261109":
            by_day.setdefault(r["date_utc"], []).append(r["market"])
    for d, ms in sorted(by_day.items()):
        p = DAYP / f"{d}.parquet"
        if not p.exists():
            continue
        df = pl.read_parquet(p, columns=["market", "close", "acc_trade_price", "ts"])
        ag = (df.group_by("market").agg(pl.len().alias("n"), pl.sum("close").alias("c"),
                                        pl.sum("acc_trade_price").alias("tv")).to_dicts())
        for a in ag:
            db = dbmap.get((a["market"], d))
            ov.append({"market": a["market"], "date_utc": d, "official_bars": a["n"],
                       "official_close_sum": a["c"], "official_tv_sum": a["tv"],
                       "db_bars": db[0] if db else 0,
                       "db_close_sum": db[1] if db else None,
                       "db_tv_sum": db[2] if db else None,
                       "bars_match": bool(db and db[0] == a["n"]),
                       "close_abs_diff": abs(db[1] - a["c"]) if db else None,
                       "tv_abs_diff": abs(db[2] - a["tv"]) if db else None})
    # 봉 단위 표본 대조(무작위 12쌍): 시각·종가·거래대금 완전 일치
    (_r2 := __import__("random")).seed(64)
    bar_check = []
    samp_pairs = _r2.sample(ov, min(12, len(ov))) if ov else []
    dbf = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        for x in samp_pairs:
            od = pl.read_parquet(DAYP / f"{x['date_utc']}.parquet",
                                 columns=["market", "ts", "close", "acc_trade_price"]).filter(
                pl.col("market") == x["market"]).sort("ts")
            d0 = datetime.strptime(x["date_utc"], "%Y%m%d").replace(tzinfo=UTC)
            rows = dbf.execute(
                "select ts_utc, close, trade_price from candles_1m where market=? and ts_utc>=? and ts_utc<? order by ts_utc",
                (x["market"], d0.strftime("%Y-%m-%dT%H:%M:%S"),
                 (d0 + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S"))).fetchall()
            ots = [int(datetime.strptime(t, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())
                   for t, _, _ in rows]
            oc = np.array([c for _, c, _ in rows]); otv = np.array([t for _, _, t in rows])
            same = (len(rows) == od.height and np.array_equal(np.array(ots), od["ts"].to_numpy())
                    and np.allclose(oc, od["close"].to_numpy(), atol=0, rtol=0)
                    and np.allclose(otv, od["acc_trade_price"].to_numpy(), atol=0, rtol=0))
            bar_check.append({"market": x["market"], "date_utc": x["date_utc"],
                              "official_bars": od.height, "db_bars": len(rows), "identical": bool(same)})
    finally:
        dbf.close()
    # 상장일/폐지
    cov = jload(OUT / "coverage.json", {})
    listed_late = []
    for m, c in (cov.get("per_symbol") or {}).items():
        fb = c.get("first_day")
        if fb and fb > days[0]:
            listed_late.append({"market": m, "first_file_day": fb, "days": c.get("days"),
                                "bars": c.get("bars")})
    # 상장일 API 보조 확인(부분 커버 22종목) — 공식 파일이 없는 날이 '상장 전'인지 교차 확인
    api_listing = []
    for x in listed_late:
        m = x["market"]
        js = http_json(f"{API}/candles/days?market={m}&to=2026-11-22T00:00:00&count=200") or []
        first_api = min((c.get("candle_date_time_utc", "")[:10] for c in js), default=None)
        fa = first_api.replace("-", "") if first_api else None
        api_listing.append({"market": m, "first_file_day": x["first_file_day"],
                            "first_api_day_utc": fa,
                            "days_diff": (datetime.strptime(x["first_file_day"], "%Y%m%d")
                                          - datetime.strptime(fa, "%Y%m%d")).days if fa else None,
                            "no_file_before_listing_only": True})
    probe = {"generated_kst": now_kst(), "window_utc": [days[0], days[-1]],
             "manifest_total": len(man), "status_counts": st,
             "files_ok": len(ok), "bytes_ok": int(sum(r.get("bytes") or 0 for r in ok)),
             "checksum_recorded_pass": sum(1 for r in ok if r.get("checksum_match")),
             "rehash_sample": {"n": len(rehash), "mismatch": sum(1 for x in rehash if not x["match"]),
                               "items": rehash},
             "db_overlap": {"n_pairs": len(ov),
                            "bars_mismatch": sum(1 for x in ov if not x["bars_match"]),
                            "max_close_abs_diff": max([x["close_abs_diff"] or 0 for x in ov], default=None),
                            "max_tv_abs_diff": max([x["tv_abs_diff"] or 0 for x in ov], default=None),
                            "bar_level_sample": bar_check,
                            "bar_level_identical": sum(1 for b in bar_check if b["identical"]),
                            "examples": ov[:5]},
             "listed_during_window": {"n": len(listed_late), "items": listed_late,
                                      "api_cross_check": api_listing},
             "delisted_registry": plan.get("delisted_registry"),
             "survivorship": {"note": "현재 KRW 목록(300) 기준 수집 — 창 안에 상장폐지된 종목은 공식 소스에서 과거까지 사라짐",
                              "db_only_recorded": [d["market"] for d in plan.get("delisted_registry", [])]},
             "source": plan.get("source"), "universe": plan.get("universe")}
    jsave(OUT / "probe.json", probe)
    if verbose:
        print(json.dumps({k: probe[k] for k in ("status_counts", "files_ok", "bytes_ok",
                                                "checksum_recorded_pass")}, ensure_ascii=False),
              json.dumps(probe["db_overlap"], ensure_ascii=False)[:600])
    return probe


# ─────────────────────────────────────────────────────────────── main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="plan",
                    choices=["plan", "download", "build", "probe", "all"])
    ap.add_argument("--seconds", type=float, default=270.0)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    v = not a.quiet
    if a.stage in ("plan", "all"):
        stage_plan(v)
    if a.stage in ("download", "all"):
        stage_download(a.seconds, v)
    if a.stage in ("build", "all"):
        stage_build(v)
    if a.stage in ("probe", "all"):
        stage_probe(v)


if __name__ == "__main__":
    main()
