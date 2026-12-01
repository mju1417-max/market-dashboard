#!/usr/bin/env python3
"""9차 통합 실측 (ops): 코드·파라미터·DB·엔진·전진장부·시스템/스택 실측.
읽기 전용. 산출: research/.pd19/ninth_ops.json
"""
import os, re, json, glob, sqlite3, time, resource, subprocess, statistics
from pathlib import Path
from datetime import datetime, timezone, timedelta

WS = Path("<WORKSPACE>")
OUT = WS / "research/.pd19"
KST = timezone(timedelta(hours=9))
UP = WS / "scheduled-actions/📈-업비트-모의투자-분석"
KR = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석"
US = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석"
res = {}


def rss_mb():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def sh(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception as e:
        return f"ERR {e}"


# ── 1. 시스템·스택
res["system"] = dict(
    nproc=int(sh("nproc") or 0),
    cpu=sh("grep -m1 'model name' /proc/cpuinfo").split(":")[-1].strip(),
    mem_total_mb=round(int(re.search(r"MemTotal:\s+(\d+)", (WS / "/proc/meminfo").read_text() if False else open("/proc/meminfo").read()).group(1)) / 1024, 1),
    mem_avail_mb=round(int(re.search(r"MemAvailable:\s+(\d+)", open("/proc/meminfo").read()).group(1)) / 1024, 1),
    python=sh("python3 -V"),
    disk_tmp=sh("df -h /tmp | tail -1"),
    disk_ws=sh("df -h <WORKSPACE> | tail -1"),
)
pkgs = {}
for p in ["numpy", "pandas", "scipy", "sklearn", "duckdb", "polars", "numba", "lightgbm",
          "stumpy", "ruptures", "river", "pyarrow", "torch", "sqlite3"]:
    try:
        m = __import__(p)
        pkgs[p] = getattr(m, "__version__", "installed")
    except Exception:
        pkgs[p] = None
res["system"]["packages"] = pkgs
res["system"]["sqlite_lib"] = sqlite3.sqlite_version

# ── 2. 파이프라인 코드·파라미터
def consts(path, names):
    t = Path(path).read_text()
    out = {}
    for n in names:
        m = re.search(rf"^{n}\s*=\s*([^\n#]+)", t, re.M)
        if m:
            out[n] = m.group(1).strip()
    return out


up_sh = UP / "check.sh"
kr_sh = KR / "check.sh"
us_sh = US / "check.sh"
res["code"] = dict(
    up_params=consts(up_sh, ["CANDLE_TIME_BUDGET_SEC", "PACE_SEC", "CANDLE_COUNT_MAX", "FULL_REFETCH_GAP_MIN", "MAX_POSITIONS"]),
    kr_params=consts(kr_sh, ["TIME_BUDGET_SEC", "NAVER_MAX", "NAVER_BUDGET_SEC", "NAVER_WORKERS", "PRIORITY_MAX"]),
    us_params=consts(us_sh, ["TIME_BUDGET_SEC", "UNIVERSE_TARGET", "UNIVERSE_MIN", "UNIVERSE_MAX", "EXTRA_MAX"]),
    sha256={str(p.relative_to(WS)): sh(f"sha256sum '{p}'")[:64] for p in
            [up_sh, kr_sh, us_sh, WS / "research/telegram_reporter.py", WS / "research/forward_tracker.py",
             WS / "research/surge_miner.py", WS / "research/strategy_lab.py", WS / "research/daily_rerun.py"]},
    mtime={str(p.relative_to(WS)): datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%d %H:%M")
           for p in [up_sh, kr_sh, us_sh, WS / "research/telegram_reporter.py"]},
)
# 하드코딩 서술 탐지
tr = (WS / "research/telegram_reporter.py").read_text().splitlines()
hits = []
for i, line in enumerate(tr, 1):
    if any(k in line for k in ("15초 예산", "37~41마켓", "약 40분", "32초 예산", "50%대", "10건 미만")):
        hits.append([i, line.strip()[:150]])
res["code"]["hardcoded_stale"] = hits
res["code"]["source_doc_line"] = next((i for i, l in enumerate(tr, 1) if l.startswith("SOURCE_DOC")), None)
res["code"]["my_view_line"] = next((i for i, l in enumerate(tr, 1) if l.startswith("MY_VIEW")), None)

# ── 3. 운영 상태(측정값)
def jin(p, d=None):
    try:
        return json.loads(Path(p).read_text())
    except Exception:
        return d


def hb(path, n=2000):
    rows = []
    for line in Path(path).read_text(errors="replace").splitlines()[-n:]:
        parts = line.split("\t")
        if len(parts) >= 3:
            rows.append((parts[0], parts[1], parts[2]))
    return rows


def latency(rows, idx):
    v = []
    for r in rows:
        t = r[idx]
        if isinstance(t, (int, float)) and t > 0:
            v.append(t)
    return dict(n=len(v), p50=round(statistics.median(v), 1) if v else None,
                p90=round(sorted(v)[int(len(v) * 0.9)] if v else 0, 1),
                mx=round(max(v), 1) if v else None)


def ledger(path):
    d = jin(path)
    if not d:
        return None
    cl = [t for t in d.get("closed", []) if t.get("status") != "no_fill" and t.get("pnl_pct") is not None]
    pnls = [float(t["pnl_pct"]) for t in cl]
    s = sum(pnls)
    comp = 1.0
    for p in pnls:
        comp *= (1 + p / 100.0)
    # 시간순 누적·최대낙폭
    cl_sorted = sorted(cl, key=lambda t: t.get("exit_ts") or t.get("resolved_at") or "")
    cum, peak, mdd = 0.0, 0.0, 0.0
    for t in cl_sorted:
        cum += float(t["pnl_pct"]); peak = max(peak, cum); mdd = min(mdd, cum - peak)
    lat = {}
    for key, col in (("recv_vs_bar", "api_recv_ts"), ("confirm_vs_bar", "signal_confirmed_at")):
        vals = []
        for t in d.get("closed", []) + d.get("open", []) + d.get("pending", []):
            a, b = t.get("signal_bar_ts"), t.get(col)
            if not a or not b:
                continue
            try:
                dt = (datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds()
                if 0 <= dt < 7200:
                    vals.append(dt)
            except Exception:
                pass
        lat[key] = dict(n=len(vals), p50=round(statistics.median(vals), 1) if vals else None,
                        p90=round(sorted(vals)[int(len(vals) * 0.9)], 1) if vals else None)
    fills = [t for t in cl if t.get("entry_ts") and t.get("signal_bar_ts")]
    fl = []
    for t in fills:
        try:
            fl.append((datetime.fromisoformat(t["entry_ts"]) - datetime.fromisoformat(t["signal_bar_ts"])).total_seconds())
        except Exception:
            pass
    return dict(track=d.get("track"), state_file=str(Path(path).name),
                started=d.get("forward_started_at"), last_run=d.get("last_run_at"), runs=d.get("run_count"),
                stats=d.get("stats"), n_closed=len(cl), sum_pnl=round(s, 3), avg_pnl=round(s / len(cl), 3) if cl else None,
                compounded_pct=round((comp - 1) * 100, 3) if cl else None,
                max_dd_pts=round(mdd, 3), wins=sum(1 for p in pnls if p > 0),
                winrate=round(100 * sum(1 for p in pnls if p > 0) / len(pnls), 1) if pnls else None,
                pf=round(sum(p for p in pnls if p > 0) / abs(sum(p for p in pnls if p < 0)), 2) if any(p < 0 for p in pnls) else None,
                first_exit=(cl_sorted[0].get("exit_ts") if cl_sorted else None),
                last_exit=(cl_sorted[-1].get("exit_ts") if cl_sorted else None),
                open=len(d.get("open", [])), pending=len(d.get("pending", [])),
                latency=lat, fill_latency_s=round(statistics.median(fl), 1) if fl else None,
                exit_reasons=(d.get("stats") or {}).get("exit_reasons"),
                no_fill=(d.get("stats") or {}).get("no_fill"))


res["state"] = dict(
    up=dict(cursor=jin(UP / "state/collector_cursor.json"), hb=hb(UP / "state/check_heartbeat.log")[-12:]),
    kr=dict(cursor=jin(KR / "state/collector_cursor.json"), hb=hb(KR / "state/check_heartbeat.log")[-12:]),
    us=dict(cursor=jin(US / "state/collector_cursor.json"), hb=hb(US / "state/check_heartbeat.log")[-12:]),
    universe=jin(US / "state/us_universe.json", {}).get("count"),
)
res["ledgers"] = {f"{p.parent.parent.name}/{p.name}": ledger(p) for p in [
    UP / "state/forward_trades.json", UP / "state/forward_trades_gen2.json", UP / "state/forward_trades_gen3.json",
    KR / "state/forward_trades.json", KR / "state/forward_trades_kr_s16.json", KR / "state/forward_trades_kr_vcp.json",
    US / "state/forward_trades.json", US / "state/forward_trades_gen16.json"]}

# ── 4. DB 구성
def dbstat(path, table, symcol, tscol):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    n = c.execute(f"select count(*) from {table}").fetchone()[0]
    ns = c.execute(f"select count(distinct {symcol}) from {table}").fetchone()[0]
    mn, mx = c.execute(f"select min({tscol}), max({tscol}) from {table}").fetchone()
    # 종목·일자별 봉 수 중앙값
    is_str = isinstance(mn, str)
    if is_str:
        q = f"select {symcol}, substr({tscol},1,10) d, count(*) n from {table} group by 1,2"
    else:
        q = f"select {symcol}, date({tscol}+32400,'unixepoch') d, count(*) n from {table} group by 1,2"
    cnt = [r[2] for r in c.execute(q)]
    per_day = {}
    qd = (f"select substr({tscol},1,10) d, count(distinct {symcol}) from {table} group by 1" if is_str
          else f"select date({tscol}+32400,'unixepoch') d, count(distinct {symcol}) from {table} group by 1")
    for r in c.execute(qd):
        per_day[r[0]] = r[1]
    c.close()
    return dict(rows=n, symbols=ns, min=mn, max=mx, sym_day_median=int(statistics.median(cnt)) if cnt else None,
                sym_day_p10=int(sorted(cnt)[int(len(cnt) * 0.1)]) if cnt else None,
                sym_day_p90=int(sorted(cnt)[int(len(cnt) * 0.9)]) if cnt else None,
                symbols_per_day=per_day)


res["db"] = dict(
    up_ops=dbstat(UP / "state/upbit_1m.db", "candles_1m", "market", "ts_kst"),
    kr_ops=dbstat(KR / "state/kr_1m.db", "candles_1m", "symbol", "ts_utc"),
    us_ops=dbstat(US / "state/us_1m.db", "candles_1m", "symbol", "ts_utc"),
    up_hist=dict(rows=sqlite3.connect(f"file:{WS/'research/history_data.db'}?mode=ro", uri=True).execute("select count(*) from upbit_1m").fetchone()[0],
                 symbols=sqlite3.connect(f"file:{WS/'research/history_data.db'}?mode=ro", uri=True).execute("select count(distinct market) from upbit_1m").fetchone()[0]),
)

# ── 5. SQLite 벤치마크
def bench():
    out = {}
    p = KR / "state/kr_1m.db"
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma temp_store=MEMORY")
    t0 = time.time(); n = c.execute("select count(*) from candles_1m").fetchone()[0]; out["count_star_s"] = round(time.time() - t0, 3)
    lo = int(datetime(2026, 11, 18, 9, 0, tzinfo=KST).timestamp())
    hi = int(datetime(2026, 11, 19, 9, 0, tzinfo=KST).timestamp())
    t0 = time.time()
    rows = c.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m where ts_utc >= ? and ts_utc < ? order by symbol,ts_utc", (lo, hi)).fetchall()
    out["day_range_query_s"] = round(time.time() - t0, 3); out["day_rows"] = len(rows)
    t0 = time.time()
    one = c.execute("select ts_utc,open,high,low,close,volume from candles_1m where symbol=? order by ts_utc", (rows[0][0],)).fetchall()
    out["one_symbol_s"] = round(time.time() - t0, 4); out["one_symbol_rows"] = len(one)
    # 200종목 일괄(N+1) vs 한 번에
    syms = sorted({r[0] for r in rows})[:200]
    t0 = time.time()
    tot = 0
    for s in syms:
        tot += len(c.execute("select ts_utc,open,high,low,close,volume from candles_1m where symbol=? and ts_utc >= ? order by ts_utc", (s, lo)).fetchall())
    out["n_plus_1_200sym_s"] = round(time.time() - t0, 3); out["n_plus_1_rows"] = tot
    t0 = time.time()
    tot2 = len(c.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m where ts_utc >= ? and symbol in (%s) order by symbol,ts_utc" % ",".join("?" * len(syms)), (lo, *syms)).fetchall())
    out["single_query_200sym_s"] = round(time.time() - t0, 3); out["single_query_rows"] = tot2
    out["peak_rss_mb"] = rss_mb()
    c.close()
    return out


res["bench"] = bench()

# ── 6. 엔진 인벤토리(자동 실행 여부)
def auto_run(name):
    hits = []
    for sh_path in glob.glob(str(WS / "scheduled-actions/*/check.sh")):
        if name in Path(sh_path).read_text():
            hits.append(Path(sh_path).parent.name)
    return hits


res["engines"] = {}
for f in ["surge_miner.py", "strategy_lab.py", "daily_rerun.py", "forward_tracker.py",
          "forward_tracker_kr_s16.py", "forward_tracker_kr_vcp.py", "history_collect.py", "history_miner.py",
          "history_daily_surge.py", "history_daily_lab.py", "kr_alpha_collect.py", "kr_alpha_strategies.py",
          "backtest_strategies.py", "export_dashboard_json.py", "telegram_reporter.py", "push_dashboard_api.py"]:
    p = WS / "research" / f
    if not p.exists():
        continue
    txt = p.read_text(errors="replace")
    res["engines"][f] = dict(
        defs=len(re.findall(r"^def ", txt, re.M)),
        creates_tables=sorted(set(re.findall(r"CREATE TABLE (?:IF NOT EXISTS )?(\w+)", txt))),
        writes_jsonlen=len(re.findall(r"json\.dump|\.write_text", txt)),
        auto_run=auto_run(f),
        mtime=datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%d %H:%M"),
        lines=len(txt.splitlines()),
    )
# 일일 재탐색 산출
res["daily"] = dict(
    latest_md=[str(p.relative_to(WS)) for p in sorted((WS / "research/.daily").glob("*_latest.md"))],
    history=[json.loads(l) for l in (WS / "research/.daily/history.jsonl").read_text().splitlines()],
)

json.dump(res, open(OUT / "ninth_ops.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: res[k] for k in ("system", "code", "bench")}, ensure_ascii=False, indent=1)[:4000])
print("ledgers ok:", list(res["ledgers"]))
print("db up_ops", res["db"]["up_ops"]["rows"], res["db"]["up_ops"]["symbols"], res["db"]["up_ops"]["min"], res["db"]["up_ops"]["max"])
print("db kr", res["db"]["kr_ops"]["rows"], res["db"]["kr_ops"]["symbols"], res["db"]["kr_ops"]["min"], res["db"]["kr_ops"]["max"], res["db"]["kr_ops"]["sym_day_median"])
print("db us", res["db"]["us_ops"]["rows"], res["db"]["us_ops"]["symbols"], res["db"]["us_ops"]["min"], res["db"]["us_ops"]["max"], res["db"]["us_ops"]["sym_day_median"])
print("us sym/day", res["db"]["us_ops"]["symbols_per_day"])
print("up hist", res["db"]["up_hist"])
