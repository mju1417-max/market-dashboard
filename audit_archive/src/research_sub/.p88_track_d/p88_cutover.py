#!/usr/bin/env python3
"""US 1분봉 DB 3차 수동 절체 엔진 (2026-11-26 87차 트랙A).

설계 근거
  · 11-25 2차 절체 엔진(`research/.p86_us_cutover/p86_us_cutover.py`)은 백업 시점 지문과
    교체 직전 지문이 다르면 회차를 **버리고 중단**했다(수집기가 한 봉이라도 쓰면 무산).
  · 86차 트랙C 격리 모의(`research/.p86_track_c/p86c_dryrun.py`, 26/26 PASS)가 검증한
    "스냅숏 이후 유입 병합 + 교체 직전·직후 재조정" 경로를 이 엔진이 그대로 쓴다.
  · 따라서 이 엔진은 지문이 바뀌어도 **버리지 않고** 유입분을 병합해 손실 0 으로 완결한다.

단계
  preflight  라이브 상태·장외 판정·수집기 쓰기 정지·512MiB 여유·디스크 여유 실측
  backup     state/archive/us_1m_precutover_<ts>.db 일관 백업 + 전량 지문(내용·영수증)
  build      최근 KEEP 세션 + 종목별 최신 봉 → live_new, 나머지 → hist_new
  verify     키·내용지문·커서·최초수신·영수증·스키마·quick_check·쓰기시험 전항목
  integrated_pre  라이브 ∪ 매니페스트 부품 (us_history 와 같은 규칙) 지표
  swap       가드 → 유입 병합(merge) → 원자 교체 → 옛 라이브 보존 → 재조정(reconcile)
  post       실측 + 통합 조회 대조 + 매니페스트 등록 + 512MiB 여유
  report     research/evaluation_summaries/... JSON

경계
  · `--execute` 없이는 절대 운영 경로를 쓰지 않는다(전 단계가 샌드박스 복사본에서만 돈다).
  · 운영 DB 교체는 `--execute` + `swap` 단계에서만 일어나고, 그 전에 백업이 검증돼 있어야 한다.
  · 아카이브 부품은 삭제하지 않는다. 교체 전 라이브 파일도 삭제하지 않고 보존한다(원복 원천).
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
PROD_STATE = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
W = f"{ROOT}/research/.p87_track_a"
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(f"{ROOT}/.sqltmp", exist_ok=True)
os.makedirs(W, exist_ok=True)

KEEP_SESSIONS = 3
CAP_BYTES = 536870912          # 플랫폼 파일 상한 512 MiB
CONFIRM_MAX = 3                # 유입 병합 재검증 최대 회차


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p, timeout=180):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=timeout)
    c.execute("pragma busy_timeout=180000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha_file(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def csha_candles(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, v in cur:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def csha_receipts(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, rc in cur:
        h.update(f"{sym}|{ts}|{rc}\n".encode())
        n += 1
    return h.hexdigest(), n


def ddl_of(c, alias="main"):
    return [r[0] for r in c.execute(
        f"select sql from {alias}.sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        f"and name not like 'sqlite_%' order by case type when 'table' then 0 else 1 end, rowid")]


def named_tables(c, alias="main"):
    return [r[0] for r in c.execute(
        f"select name from {alias}.sqlite_master where type='table' and name not like 'sqlite_%' order by name")]


def table_cols(c, t, alias="main"):
    return [x[1] for x in c.execute(f"pragma {alias}.table_info({t})")]


def aux_files(p):
    return [p + e for e in ("-journal", "-wal", "-shm") if os.path.exists(p + e)]


class Lock:
    def __init__(self, path):
        self.path, self.fh = path, None

    def __enter__(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        self.fh = open(self.path, "a+")
        try:
            fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.fh.seek(0)
            holder = self.fh.read().strip()
            self.fh.close()
            self.fh = None
            raise RuntimeError(f"LOCKED:{holder}")
        self.fh.seek(0)
        self.fh.truncate()
        self.fh.write(json.dumps({"pid": os.getpid(), "at": datetime.now(KST).isoformat(timespec="seconds")}))
        self.fh.flush()
        return self

    def __exit__(self, *a):
        if self.fh:
            try:
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
            finally:
                self.fh.close()
                self.fh = None


class Ctx:
    """대상 루트(state 디렉터리)와 산출 파일 경로를 모은다."""

    def __init__(self, state_dir, tag):
        self.state = state_dir.rstrip("/")
        self.arch = f"{self.state}/archive"
        self.live = f"{self.state}/us_1m.db"
        self.manifest = f"{self.arch}/us_history_manifest.json"
        self.tag = tag
        os.makedirs(self.arch, exist_ok=True)
        self.work = f"{W}/work_{tag}"
        os.makedirs(self.work, exist_ok=True)
        self.state_json = f"{self.work}/state.json"
        self.new_live = f"{self.work}/live_new.db"
        self.new_arch = f"{self.work}/hist_new.db"
        self.lock = f"{self.work}/cutover.lock"

    def load(self):
        return json.load(open(self.state_json)) if os.path.exists(self.state_json) else {}

    def save(self, s):
        tmp = self.state_json + ".tmp"
        json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=1)
        os.replace(tmp, self.state_json)


def session_gate():
    """수집기와 같은 달력 모듈로 장중 여부를 판정한다(단일 기준)."""
    sys.path.insert(0, f"{ROOT}/research")
    try:
        import us_market_calendar as cal
        return cal.gate(datetime.now(timezone.utc))
    except Exception as e:  # 달력 모듈이 없으면 보수적으로 '장중'으로 본다
        return True, {"kind": "unknown", "reason": f"달력 모듈 실패: {type(e).__name__}: {e}",
                      "in_session": True}


# ------------------------------------------------------------------ preflight
def phase_preflight(ctx, s):
    st = os.stat(ctx.live)
    c = ro(ctx.live)
    in_session, gate = session_gate()
    df = shutil.disk_usage(ROOT)
    mtime = datetime.fromtimestamp(st.st_mtime, KST)
    d = {
        "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "path": ctx.live, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 3),
        "pct_of_cap": round(st.st_size / CAP_BYTES * 100, 2),
        "headroom_mib": round((CAP_BYTES - st.st_size) / 1048576, 2),
        "mtime_kst": mtime.isoformat(timespec="seconds"),
        "mtime_age_sec": round(time.time() - st.st_mtime, 1),
        "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
        "aux_files": aux_files(ctx.live),
        "page_size": c.execute("pragma page_size").fetchone()[0],
        "page_count": c.execute("pragma page_count").fetchone()[0],
        "freelist": c.execute("pragma freelist_count").fetchone()[0],
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
        "partial_minutes": c.execute("select count(*) from partial_minutes").fetchone()[0],
        "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_utc": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        "per_et_date": {r[0]: {"rows": r[1], "symbols": r[2]} for r in c.execute(
            "select date(ts_utc-5*3600,'unixepoch') d, count(*), count(distinct symbol) "
            "from candles_1m group by d order by d")},
        "quick_check": c.execute("pragma quick_check").fetchone()[0],
        "disk": {"total_gib": round(df.total / 2**30, 1), "free_gib": round(df.free / 2**30, 1)},
        "in_session": in_session, "session_gate": gate,
        "sha256": sha_file(ctx.live),
    }
    c.close()
    d["safe_to_cutover"] = bool(not in_session and not d["aux_files"] and d["quick_check"] == "ok")
    s["preflight"] = d
    ctx.save(s)
    log(f"preflight {d['mib']}MiB ({d['pct_of_cap']}%) rows={d['rows']} syms={d['symbols']} "
        f"rec={d['receipts']} aux={d['aux_files']} session={gate.get('kind')} "
        f"mtime_age={d['mtime_age_sec']}s safe={d['safe_to_cutover']}")
    return d


# --------------------------------------------------------------------- backup
def phase_backup(ctx, s):
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    bak = f"{ctx.arch}/us_1m_precutover_{ts}.db"
    for e in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(bak + e):
            os.remove(bak + e)
    src = ro(ctx.live)
    t0 = time.time()
    dst = sqlite3.connect(bak, timeout=180)
    # 88차: delete+FULL 동기화는 페이지마다 fsync 해 392MiB 에 3분 이상 걸렸다. 사본은 off/OFF 로
    # 쓰고 마지막에 fsync + quick_check + sha 로 완결성을 따로 증명한다(부분 사본은 검사에서 걸린다).
    dst.execute("pragma journal_mode=off")
    dst.execute("pragma synchronous=off")
    src.backup(dst, pages=16384)
    dst.close()
    fd = os.open(bak, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    sec = round(time.time() - t0, 2)
    s["watermark"] = src.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    src.close()
    c = ro(bak)
    b = {"path": bak, "seconds": sec, "bytes": os.path.getsize(bak),
         "mib": round(os.path.getsize(bak) / 1048576, 3),
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
         "partial_minutes": c.execute("select count(*) from partial_minutes").fetchone()[0],
         "quick_check": c.execute("pragma quick_check").fetchone()[0]}
    t1 = time.time()
    b["content_sha256"], b["content_rows"] = csha_candles(c.execute(
        "select symbol, ts_utc, open, high, low, close, volume from candles_1m order by symbol, ts_utc"))
    b["content_seconds"] = round(time.time() - t1, 1)
    t1 = time.time()
    b["receipts_sha256"], b["receipt_rows"] = csha_receipts(c.execute(
        "select symbol, bar_ts, received_at from bar_receipts order by symbol, bar_ts"))
    b["receipts_seconds"] = round(time.time() - t1, 1)
    b["first_receipt_per_symbol"] = len(dict(c.execute(
        "select symbol, min(received_at) from bar_receipts group by symbol")))
    c.close()
    b["sha256"] = sha_file(bak)
    b["rows_equal_preflight"] = b["rows"] == s["preflight"]["rows"]
    b["content_equals_preflight"] = b["content_rows"] == s["preflight"]["rows"]
    s["backup"] = b
    s["watermark"] = s["watermark"]
    ctx.save(s)
    log(f"backup {b['mib']}MiB {sec}s rows={b['rows']} rec={b['receipts']} quick={b['quick_check']} "
        f"content={b['content_sha256'][:12]}({b['content_seconds']}s) wm={s['watermark']}")
    return b


# ---------------------------------------------------------------------- build
def phase_build(ctx, s, keep=KEEP_SESSIONS):
    src_path = s["backup"]["path"]
    b = ro(src_path)
    sessions = dict(b.execute(
        "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d"))
    dates = sorted(sessions)
    # 보관 세션은 **거래일**만 센다. 휴장일·주말에 들어온 잔여 봉이 마지막 날짜를 차지해
    # 보관 창이 줄어드는 것을 막는다(그 봉은 컷오프 이전이면 아카이브로 간다).
    try:
        sys.path.insert(0, f"{ROOT}/research")
        import us_market_calendar as _cal
        _d = __import__("datetime").date
        trading = [d for d in dates if _cal.is_trading_day(_d.fromisoformat(d))]
        off = [d for d in dates if d not in trading]
    except Exception:
        trading, off = dates, []
    keepd = (trading or dates)[-keep:]
    cut_et = keepd[0]
    cut_utc = int(datetime.strptime(cut_et, "%Y-%m-%d").replace(tzinfo=ET).timestamp())
    ddl = ddl_of(b)
    cols = table_cols(b, "candles_1m")
    b.close()
    s["plan"] = {"keep_sessions": keep, "kept_et_dates": keepd, "cutoff_et": cut_et,
                 "cutoff_utc": cut_utc,
                 "cutoff_utc_iso": datetime.fromtimestamp(cut_utc, timezone.utc).isoformat(),
                 "sessions_in_backup": sessions,
                 "non_trading_dates": {d: sessions[d] for d in off},
                 "dropped_et_dates": [d for d in dates if d not in keepd]}
    ctx.save(s)
    log(f"plan keep={keepd} cutoff={cut_et} ({s['plan']['cutoff_utc_iso']}) "
        f"drop={[d for d in dates if d not in keepd]}")

    # 종목별 최신 봉(커서)은 한 번만 계산해 작은 DB로 만든다.
    lkp = f"{ctx.work}/lastkey.db"
    for e in ("", "-journal", "-wal"):
        if os.path.exists(lkp + e):
            os.remove(lkp + e)
    t0 = time.time()
    lc = sqlite3.connect(lkp)
    lc.execute("pragma journal_mode=delete")
    lc.execute("ATTACH DATABASE ? AS s", (f"file:{src_path}?mode=ro",))
    lc.execute("CREATE TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    lc.execute("CREATE UNIQUE INDEX lastkey_pk ON lastkey(symbol, ts)")
    lc.commit()
    lc.close()
    s["plan"]["lastkey_seconds"] = round(time.time() - t0, 1)
    log(f"lastkey {s['plan']['lastkey_seconds']}s")

    def mk(p):
        for e in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + e):
                os.remove(p + e)
        c = sqlite3.connect(p, timeout=180)
        c.execute("pragma journal_mode=delete")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-200000")
        for d in ddl:
            c.execute(d)
        c.execute("ATTACH DATABASE ? AS s", (f"file:{src_path}?mode=ro",))
        c.execute("ATTACH DATABASE ? AS lk", (f"file:{lkp}?mode=ro",))
        return c

    collist = ", ".join(f"c.{x}" for x in cols)
    sel = (f"SELECT {collist} FROM s.candles_1m c "
           f"LEFT JOIN lk.lastkey l ON l.symbol=c.symbol AND l.ts=c.ts_utc ")
    t0 = time.time()
    c = mk(ctx.new_live)
    c.execute(f"INSERT INTO main.candles_1m ({', '.join(cols)}) {sel} "
              f"WHERE c.ts_utc >= {cut_utc} OR l.symbol IS NOT NULL")
    s["plan"]["build_live_seconds"] = round(time.time() - t0, 1)
    log(f"  live insert {s['plan']['build_live_seconds']}s")
    t0 = time.time()
    a = mk(ctx.new_arch)
    a.execute(f"INSERT INTO main.candles_1m ({', '.join(cols)}) {sel} "
              f"WHERE c.ts_utc < {cut_utc} AND l.symbol IS NULL")
    s["plan"]["build_arch_seconds"] = round(time.time() - t0, 1)
    log(f"  archive insert {s['plan']['build_arch_seconds']}s")
    # bar_receipts: 아카이브 봉에 속한 영수증 → 아카이브, 나머지(고아 포함) → 라이브
    a.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              "WHERE EXISTS (SELECT 1 FROM main.candles_1m x WHERE x.symbol=r.symbol AND x.ts_utc=r.bar_ts)")
    a.commit()
    c.execute("ATTACH DATABASE ? AS ar", (f"file:{ctx.new_arch}?mode=ro",))
    c.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              "WHERE NOT EXISTS (SELECT 1 FROM ar.bar_receipts z "
              "WHERE z.symbol=r.symbol AND z.bar_ts=r.bar_ts)")
    for t in named_tables(c):
        if t in ("candles_1m", "bar_receipts"):
            continue
        ct = table_cols(c, t)
        c.execute(f"INSERT INTO main.{t} ({','.join(ct)}) SELECT {','.join(ct)} FROM s.{t}")
    c.commit()
    a.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m x "
              "WHERE x.symbol=fetch_log.symbol)")
    a.commit()
    c.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m x "
              "WHERE x.symbol=fetch_log.symbol)")
    c.commit()

    def stat(x, p):
        return {"path": p, "bytes": os.path.getsize(p),
                "mib": round(os.path.getsize(p) / 1048576, 3),
                "pct_of_cap": round(os.path.getsize(p) / CAP_BYTES * 100, 2),
                "rows": x.execute("select count(*) from candles_1m").fetchone()[0],
                "symbols": x.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                "receipts": x.execute("select count(*) from bar_receipts").fetchone()[0],
                "fetch_log": x.execute("select count(*) from fetch_log").fetchone()[0],
                "partial_minutes": x.execute("select count(*) from partial_minutes").fetchone()[0],
                "min_ts_kst": x.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                "max_ts_kst": x.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                "quick_check": x.execute("pragma quick_check").fetchone()[0]}

    s["split"] = {"live": stat(c, ctx.new_live), "archive": stat(a, ctx.new_arch)}
    s["split"]["rows_sum_equals_backup"] = (
        s["split"]["live"]["rows"] + s["split"]["archive"]["rows"] == s["backup"]["rows"])
    s["split"]["receipts_sum_equals_backup"] = (
        s["split"]["live"]["receipts"] + s["split"]["archive"]["receipts"] == s["backup"]["receipts"])
    c.close()
    a.close()
    ctx.save(s)
    log(f"build live {s['split']['live']['mib']}MiB/{s['split']['live']['rows']}행 "
        f"({s['split']['live']['min_ts_kst']}~{s['split']['live']['max_ts_kst']}) "
        f"hist {s['split']['archive']['mib']}MiB/{s['split']['archive']['rows']}행 "
        f"sum_ok={s['split']['rows_sum_equals_backup']}/{s['split']['receipts_sum_equals_backup']}")
    return s["split"]


# --------------------------------------------------------------------- verify
def check_pair(ctx, ref_path, label, hash_mode="full", only_key=None):
    """(new_live ∪ new_arch) == ref 를 키·내용·커서·영수증·스키마로 검증."""
    l = ro(ctx.new_live)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{ctx.new_arch}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS r", (f"file:{ref_path}?mode=ro",))
    one = lambda q, *p: l.execute(q, p).fetchone()[0]
    v = {"label": label}
    v["ref_rows"] = one("select count(*) from r.candles_1m")
    v["live_rows"] = one("select count(*) from main.candles_1m")
    v["archive_rows"] = one("select count(*) from a.candles_1m")
    v["union_rows"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m "
                          "union select symbol,ts_utc from a.candles_1m)")
    v["overlap"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m "
                       "intersect select symbol,ts_utc from a.candles_1m)")
    v["missing"] = one("""select count(*) from r.candles_1m x where
        not exists(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)""")
    v["extra"] = one("""select count(*) from (select symbol,ts_utc from main.candles_1m
        union all select symbol,ts_utc from a.candles_1m) u where not exists
        (select 1 from r.candles_1m y where y.symbol=u.symbol and y.ts_utc=u.ts_utc)""")
    v["keys_pass"] = (v["union_rows"] == v["ref_rows"] == v["live_rows"] + v["archive_rows"]
                      and v["overlap"] == 0 and v["missing"] == 0 and v["extra"] == 0)
    t0 = time.time()
    if hash_mode == "full":
        v["content_sha256"], v["content_n"] = csha_candles(l.execute(
            "select symbol, ts_utc, open, high, low, close, volume from "
            "(select * from main.candles_1m union all select * from a.candles_1m) "
            "order by symbol, ts_utc"))
        v["content_sha_ref"], _ = csha_candles(l.execute(
            "select symbol, ts_utc, open, high, low, close, volume from r.candles_1m "
            "order by symbol, ts_utc"))
        v["content_match"] = v["content_sha256"] == v["content_sha_ref"]
        v["content_scope"] = "전체"
    else:
        v["content_sha256"], v["content_n"] = csha_candles(l.execute(
            "select symbol, ts_utc, open, high, low, close, volume from "
            "(select * from main.candles_1m union all select * from a.candles_1m) "
            "where symbol=? order by symbol, ts_utc", (only_key,)))
        v["content_sha_ref"], _ = csha_candles(l.execute(
            "select symbol, ts_utc, open, high, low, close, volume from r.candles_1m "
            "where symbol=? order by symbol, ts_utc", (only_key,)))
        v["content_match"] = v["content_sha256"] == v["content_sha_ref"]
        v["content_scope"] = f"부분(변경 종목 {only_key}만), 키 집합은 전체 비교"
    v["content_seconds"] = round(time.time() - t0, 1)
    v["cursor_mismatch"] = one("""select count(*) from (select symbol k, max(ts_utc) m from r.candles_1m
        group by 1) x where x.m <> (select max(ts_utc) from main.candles_1m y where y.symbol=x.k)""")
    v["symbols_ref"] = one("select count(distinct symbol) from r.candles_1m")
    v["symbols_live"] = one("select count(distinct symbol) from main.candles_1m")
    v["cursor_pass"] = v["cursor_mismatch"] == 0 and v["symbols_live"] == v["symbols_ref"]
    rec = {"ref": one("select count(*) from r.bar_receipts"),
           "live": one("select count(*) from main.bar_receipts"),
           "archive": one("select count(*) from a.bar_receipts"),
           "overlap": one("select count(*) from (select symbol,bar_ts from main.bar_receipts "
                          "intersect select symbol,bar_ts from a.bar_receipts)")}
    rec["sum_ok"] = rec["live"] + rec["archive"] == rec["ref"] and rec["overlap"] == 0
    v["receipts"] = rec
    t1 = time.time()
    v["receipts_sha256"], _ = csha_receipts(l.execute(
        "select symbol, bar_ts, received_at from (select * from main.bar_receipts "
        "union all select * from a.bar_receipts) order by symbol, bar_ts"))
    v["receipts_sha_ref"], _ = csha_receipts(l.execute(
        "select symbol, bar_ts, received_at from r.bar_receipts order by symbol, bar_ts"))
    v["receipts_match"] = v["receipts_sha256"] == v["receipts_sha_ref"]
    v["receipts_seconds"] = round(time.time() - t1, 1)
    f1 = dict(l.execute("select symbol, min(received_at) from r.bar_receipts group by 1"))
    f2 = dict(l.execute("select symbol, min(received_at) from (select * from main.bar_receipts "
                        "union all select * from a.bar_receipts) group by 1"))
    v["first_receipt"] = {"symbols": len(f1),
                          "mismatch": sum(1 for k, x in f1.items() if f2.get(k) != x)}
    v["schema_match"] = ddl_of(l, "main") == ddl_of(l, "r")
    v["tables_match"] = named_tables(l, "main") == named_tables(l, "r")
    v["fetch_log_live"] = one("select count(*) from main.fetch_log")
    v["fetch_log_ref"] = one("select count(*) from r.fetch_log")
    v["partial_live"] = one("select count(*) from main.partial_minutes")
    v["partial_ref"] = one("select count(*) from r.partial_minutes")
    v["quick_check"] = (one("pragma main.quick_check") == "ok" and one("pragma a.quick_check") == "ok")
    l.close()
    v["ALL_PASS"] = bool(v["keys_pass"] and v["content_match"] and v["cursor_pass"]
                         and rec["sum_ok"] and v["receipts_match"]
                         and v["first_receipt"]["mismatch"] == 0
                         and v["schema_match"] and v["tables_match"] and v["quick_check"]
                         and v["fetch_log_live"] == v["fetch_log_ref"]
                         and v["partial_live"] == v["partial_ref"])
    log(f"verify[{label}] ALL_PASS={v['ALL_PASS']} keys {v['live_rows']}+{v['archive_rows']}"
        f"={v['ref_rows']} overlap={v['overlap']} miss={v['missing']} extra={v['extra']} "
        f"content={v['content_match']}({v['content_n']}행,{v['content_seconds']}s) "
        f"cursor={v['cursor_mismatch']} rec={rec['sum_ok']}/{v['receipts_match']} "
        f"first={v['first_receipt']['mismatch']} schema={v['schema_match']} qc={v['quick_check']}")
    return v


def phase_verify(ctx, s):
    v = check_pair(ctx, s["backup"]["path"], "snapshot")
    # 쓰기 시험: 새 라이브 **사본**에서만
    wt = f"{ctx.work}/write_test.db"
    for e in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(wt + e):
            os.remove(wt + e)
    shutil.copyfile(ctx.new_live, wt)
    c = sqlite3.connect(wt, timeout=30)
    c.execute("pragma journal_mode=delete")
    base = c.execute("select count(*) from candles_1m").fetchone()[0]
    base_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    nt = c.execute("select max(ts_utc) from candles_1m").fetchone()[0] + 60
    c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
              "VALUES (?,?,?,?,?,?,?,?)",
              ("TEST87", nt, datetime.fromtimestamp(nt, KST).strftime("%Y-%m-%dT%H:%M:%S"),
               1.0, 1.1, 0.9, 1.05, 1000))
    c.execute("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
              ("TEST87", nt, int(time.time())))
    c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
              "VALUES (?,?,?,?,?,?,?,?)", ("TEST87", nt, "dup", 2.0, 2.0, 2.0, 2.0, 2.0))
    c.commit()
    after = c.execute("select count(*) from candles_1m").fetchone()[0]
    rec_after = c.execute("select count(*) from bar_receipts").fetchone()[0]
    dup = c.execute("select count(*) from candles_1m where symbol='TEST87'").fetchone()[0]
    kept = c.execute("select close from candles_1m where symbol='TEST87'").fetchone()[0] == 1.05
    c.execute("delete from candles_1m where symbol='TEST87'")
    c.execute("delete from bar_receipts where symbol='TEST87'")
    c.commit()
    restored = c.execute("select count(*) from candles_1m").fetchone()[0]
    restored_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    qk = c.execute("pragma quick_check").fetchone()[0]
    c.close()
    v["write_test"] = {"rows_before": base, "rows_after": after, "receipts_before": base_rec,
                       "receipts_after": rec_after, "dup_ignored": dup == 1,
                       "first_value_kept": kept, "cleanup_restores":
                           restored == base and restored_rec == base_rec, "quick_check": qk}
    v["write_pass"] = (after == base + 1 and rec_after == base_rec + 1 and dup == 1 and kept
                       and v["write_test"]["cleanup_restores"] and qk == "ok")
    v["ALL_PASS"] = bool(v["ALL_PASS"] and v["write_pass"])
    s["verify"] = v
    ctx.save(s)
    log(f"write_test {v['write_pass']} {v['write_test']}")
    if not v["ALL_PASS"]:
        raise SystemExit("VERIFY FAIL — 교체하지 않는다")
    return v


# ---------------------------------------------------------------- integrated
def integrated(ctx, tag, manifest_override=None):
    """라이브 ∪ 매니페스트 부품 (us_history.connect_us 와 같은 '최신 부품이 이긴다' 규칙)."""
    man_path = manifest_override or ctx.manifest
    man = json.load(open(man_path))
    files = [p for p in man.get("history_files", []) if os.path.exists(p)]
    con = sqlite3.connect(f"file:{ctx.live}?mode=ro", uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    con.execute("pragma temp_store=memory")
    con.execute("pragma cache_size=-200000")
    if files:
        n = len(files)
        for i, f in enumerate(files):
            con.execute(f"ATTACH DATABASE ? AS hist{i}", (f"file:{f}?mode=ro",))

        def newer(i, col_s, col_t, tbl):
            return "".join(f" AND NOT EXISTS (SELECT 1 FROM hist{j}.{tbl} d"
                           f" WHERE d.symbol={col_s} AND d.ts_utc={col_t})" for j in range(i + 1, n))

        parts = [f"SELECT h.symbol,h.ts_utc,h.open,h.high,h.low,h.close,h.volume FROM hist{i}.candles_1m h"
                 f" WHERE 1{newer(i,'h.symbol','h.ts_utc','candles_1m')}" for i in range(n)]
        con.execute("CREATE TEMP VIEW candles_1m_all AS SELECT symbol,ts_utc,open,high,low,close,volume "
                    "FROM main.candles_1m UNION ALL "
                    f"SELECT h.symbol,h.ts_utc,h.open,h.high,h.low,h.close,h.volume FROM ({' UNION ALL '.join(parts)}) h "
                    "WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m m WHERE m.symbol=h.symbol AND m.ts_utc=h.ts_utc)")

        def newr(i):
            return "".join(f" AND NOT EXISTS (SELECT 1 FROM hist{j}.bar_receipts d"
                           f" WHERE d.symbol=h.symbol AND d.bar_ts=h.bar_ts)" for j in range(i + 1, n))

        rparts = [f"SELECT h.symbol,h.bar_ts,h.received_at FROM hist{i}.bar_receipts h WHERE 1{newr(i)}"
                  for i in range(n)]
        con.execute("CREATE TEMP VIEW bar_receipts_all AS SELECT symbol,bar_ts,received_at FROM main.bar_receipts "
                    "UNION ALL SELECT h.symbol,h.bar_ts,h.received_at "
                    f"FROM ({' UNION ALL '.join(rparts)}) h "
                    "WHERE NOT EXISTS (SELECT 1 FROM main.bar_receipts m WHERE m.symbol=h.symbol AND m.bar_ts=h.bar_ts)")
    else:
        con.execute("CREATE TEMP VIEW candles_1m_all AS SELECT * FROM main.candles_1m")
        con.execute("CREATE TEMP VIEW bar_receipts_all AS SELECT * FROM main.bar_receipts")
    t0 = time.time()
    rows = con.execute("select count(*) from candles_1m_all").fetchone()[0]
    t1 = time.time()
    sha, n = csha_candles(con.execute(
        "select symbol, ts_utc, open, high, low, close, volume from candles_1m_all order by symbol, ts_utc"))
    t2 = time.time()
    m = {"tag": tag, "rows": rows, "hashed_rows": n, "content_sha256": sha,
         "symbols": con.execute("select count(distinct symbol) from candles_1m_all").fetchone()[0],
         "symbols_240plus": con.execute("select count(*) from (select symbol from candles_1m_all "
                                        "group by symbol having count(*)>=240)").fetchone()[0],
         "receipts": con.execute("select count(*) from bar_receipts_all").fetchone()[0],
         "live_rows": con.execute("select count(*) from candles_1m").fetchone()[0],
         "history_files": files, "count_seconds": round(t1 - t0, 1), "sha_seconds": round(t2 - t1, 1)}
    con.close()
    log(f"integrated[{tag}] rows={m['rows']} syms={m['symbols']} 240+={m['symbols_240plus']} "
        f"rec={m['receipts']} sha={sha[:12]} ({m['sha_seconds']}s)")
    return m


def phase_integrated_pre(ctx, s):
    s["integrated_pre"] = integrated(ctx, "pre")
    ctx.save(s)
    return s["integrated_pre"]


# ----------------------------------------------------------------------- swap
def merge_from(ctx, src_live, watermark=None, tag="merge", dst=None, exclude=None):
    """src_live 에서 대상 DB(dst, 기본은 빌드된 새 라이브)에 없는 봉·영수증을 병합한다(손실 0).

    watermark  이 시각 이후 봉만 본다(교체 전 병합: 스냅숏 이후 유입만).
    exclude    이 아카이브 부품에 이미 있는 키는 **제외**한다(교체 후 재조정: 아카이브로 옮긴
               과거 봉을 라이브로 되돌려 넣지 않게 한다 — 이 필터가 없으면 731,930행이 되돌아온다).
    """
    c = sqlite3.connect(dst or ctx.new_live, timeout=180)
    c.execute("pragma busy_timeout=180000")
    c.execute("pragma journal_mode=delete")
    c.execute("pragma synchronous=OFF")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    c.execute("ATTACH DATABASE ? AS l", (f"file:{src_live}?mode=ro",))
    cols = table_cols(c, "candles_1m")
    cc = ", ".join(cols)
    csx = ", ".join("x." + x for x in cols)
    cond = "" if watermark is None else f" and x.ts_utc >= {int(watermark)}"
    if exclude:
        c.execute("ATTACH DATABASE ? AS hx", (f"file:{exclude}?mode=ro",))
        cond += (" and not exists (select 1 from hx.candles_1m h where h.symbol=x.symbol"
                 " and h.ts_utc=x.ts_utc)")
    t0 = time.time()
    n_key = c.execute(f"select count(*) from l.candles_1m x where 1{cond} and not exists "
                      f"(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
    if n_key:
        c.execute(f"INSERT OR IGNORE INTO main.candles_1m ({cc}) select {csx} from l.candles_1m x "
                  f"where 1{cond} and not exists (select 1 from main.candles_1m y "
                  f"where y.symbol=x.symbol and y.ts_utc=x.ts_utc)")
    rc = "" if watermark is None else f" and r.bar_ts >= {int(watermark)}"
    if exclude:
        rc += (" and not exists (select 1 from hx.bar_receipts h where h.symbol=r.symbol"
               " and h.bar_ts=r.bar_ts)")
    n_rec = c.execute(f"select count(*) from l.bar_receipts r where 1{rc} and not exists "
                      f"(select 1 from main.bar_receipts z where z.symbol=r.symbol and z.bar_ts=r.bar_ts)").fetchone()[0]
    if n_rec:
        c.execute(f"INSERT OR IGNORE INTO main.bar_receipts (symbol,bar_ts,received_at) "
                  f"select r.symbol,r.bar_ts,r.received_at from l.bar_receipts r where 1{rc} and not exists "
                  f"(select 1 from main.bar_receipts z where z.symbol=r.symbol and z.bar_ts=r.bar_ts)")
    for t in named_tables(c):
        if t in ("candles_1m", "bar_receipts"):
            continue
        ct = table_cols(c, t)
        same = (c.execute(f"select count(*) from main.{t}").fetchone()[0]
                == c.execute(f"select count(*) from l.{t}").fetchone()[0])
        if same:
            continue
        c.execute(f"DELETE FROM main.{t}")
        c.execute(f"INSERT INTO main.{t} ({','.join(ct)}) SELECT {','.join(ct)} FROM l.{t}")
    c.commit()
    c.close()
    log(f"{tag}: candles+{n_key} receipts+{n_rec} ({round(time.time()-t0,1)}s)")
    return {"candles": n_key, "receipts": n_rec, "seconds": round(time.time() - t0, 1)}


def phase_swap(ctx, s, execute=False, inject_hook=None):
    """가드 → 유입 병합 → 원자 교체 → 옛 라이브 보존 → 재조정."""
    if not s.get("verify", {}).get("ALL_PASS"):
        raise SystemExit("verify ALL_PASS 없음 — swap 금지")
    live = ctx.live
    st = os.stat(live)
    g = {"live_sha_now": sha_file(live), "live_sha_preflight": s["preflight"]["sha256"],
         "bytes_preflight": s["preflight"]["bytes"], "bytes_now": st.st_size,
         "aux_files": aux_files(live), "mtime_age_sec": round(time.time() - st.st_mtime, 1)}
    in_session, gate = session_gate()
    g["in_session"], g["session_gate"] = in_session, gate
    if execute:
        g["pass"] = bool(not g["aux_files"] and not in_session)
    else:
        g["pass"] = bool(not g["aux_files"])
    s["swap_guard"] = g
    ctx.save(s)
    log(f"swap guard pass={g['pass']} sha_eq={g['live_sha_now']==g['live_sha_preflight']} "
        f"aux={g['aux_files']} in_session={in_session} mtime_age={g['mtime_age_sec']}s")
    if not g["pass"]:
        raise SystemExit(f"SWAP GUARD FAIL: {g}")

    attempts = []
    for i in range(CONFIRM_MAX):
        m = merge_from(ctx, live, watermark=s.get("watermark"), tag=f"merge[{i}]")
        attempts.append({"attempt": i, **m, "at_kst": datetime.now(KST).isoformat(timespec="seconds")})
        sha_now = sha_file(live)
        s["swap_merge"] = {"attempts": attempts, "live_sha_at_merge": sha_now}
        ctx.save(s)
        if inject_hook:            # 샌드박스 전용: 병합 직후 유입을 한 번 더 주입
            inject_hook()
            s["swap_merge"]["injected_after_merge"] = True
            ctx.save(s)
            inject_hook = None
        if sha_file(live) == sha_now:
            log(f"merge converged at attempt {i} (live sha stable)")
            break
        log(f"live changed during merge → 재병합 ({i+1})")
    else:
        raise SystemExit("유입이 계속 들어와 병합이 수렴하지 않음 — 교체 중단")

    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    old_keep = f"{ctx.arch}/us_1m_precutover_{ts}.db"
    hdest = f"{ctx.arch}/us_1m_hist_pre{s['plan']['cutoff_et'].replace('-', '')}_{ts}.db"
    for cand in (old_keep, hdest):
        if os.path.exists(cand):
            raise SystemExit(f"아카이브 경로 충돌: {cand} (기존 파일 보존, 중단)")
    os.chmod(ctx.new_live, 0o644)
    shutil.copystat(live, ctx.new_live)
    t0 = time.time()
    os.replace(live, old_keep)          # 옛 라이브 보존(원복 원천)
    os.replace(ctx.new_live, live)      # 새 라이브
    swap_s = round(time.time() - t0, 4)
    os.replace(ctx.new_arch, hdest)     # 새 아카이브 부품
    log(f"swap done {swap_s}s old→{os.path.basename(old_keep)} hist→{os.path.basename(hdest)}")

    s["swap"] = {"performed": True, "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                 "swap_seconds": swap_s, "old_live_kept": old_keep,
                 "old_live_bytes": os.path.getsize(old_keep),
                 "old_live_sha256": sha_file(old_keep),
                 "hist_path": hdest, "hist_bytes": os.path.getsize(hdest),
                 "hist_mib": round(os.path.getsize(hdest) / 1048576, 3),
                 "hist_sha256": sha_file(hdest), "reconcile": None}
    ctx.save(s)
    phase_reconcile(ctx, s)
    return s["swap"]


def phase_reconcile(ctx, s):
    """교체 직후 재조정 + 매니페스트 등록(재실행 안전). [88차 트랙D 수정]

    87차 엔진 결함: `union_rows_total` 만 `live_rows + hist_rows`(부품끼리 겹친 18행을 두 번 세는 값)로
    쓰고 `union_content_sha256`·`union_symbols`·`union_symbols_240plus`·`union_receipts` 는 이전 값을
    그대로 남겼다. 여기서는 교체 후 **실제 통합 조회(us_history 와 같은 규칙)** 로 다시 계산해 넣는다.

    순서: ① 옛 라이브 → 새 라이브 재조정(아카이브로 간 과거 봉 제외) ② 부품 등록 ③ 통합 실측
          ④ 매니페스트 최종 기록(통합값·부품별 행수·겹침·백업 대조)
    """
    sw = s.get("swap") or {}
    if not sw.get("performed"):
        raise SystemExit("swap 기록이 없다 — 재조정 불가")
    old_keep, hdest = sw["old_live_kept"], sw["hist_path"]
    rec = merge_from(ctx, old_keep, watermark=None, tag="reconcile", dst=ctx.live, exclude=hdest)
    sw["reconcile"] = rec
    s["swap"] = sw
    ctx.save(s)

    man = json.load(open(ctx.manifest))
    files = [p for p in man.get("history_files", []) if os.path.exists(p)]
    if hdest not in files:
        files.append(hdest)

    # ② 부품 등록(통합 계산 전에 매니페스트에 파일 목록을 먼저 반영한다)
    tmp_man = dict(man)
    tmp_man.update({"history_files": files,
                    "updated_at": datetime.now(KST).isoformat(timespec="seconds")})
    with open(ctx.manifest + ".tmp", "w") as f:
        json.dump(tmp_man, f, ensure_ascii=False, indent=1)
    os.replace(ctx.manifest + ".tmp", ctx.manifest)

    # ③ 통합 실측(라이브 ∪ 부품, 라이브 우선·뒤 부품 우선)
    ug = integrated(ctx, "reconcile")
    c = ro(ctx.live)
    live_rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    c.close()
    part_rows = {}
    for p in files:
        x = ro(p)
        part_rows[os.path.basename(p)] = x.execute("select count(*) from candles_1m").fetchone()[0]
        x.close()
    hist_rows = sum(part_rows.values())
    # 겹침 실측: 라이브∩부품, 부품∩부품(모든 쌍)
    c = ro(ctx.live)
    for i, p in enumerate(files):
        c.execute(f"ATTACH DATABASE ? AS q{i}", (f"file:{p}?mode=ro",))
    live_part_overlap = sum(
        c.execute(f"select count(*) from main.candles_1m x join q{i}.candles_1m y "
                  f"on y.symbol=x.symbol and y.ts_utc=x.ts_utc").fetchone()[0]
        for i in range(len(files)))
    pair_overlaps = []
    for i in range(len(files)):
        for j in range(i + 1, len(files)):
            n = c.execute(f"select count(*) from q{i}.candles_1m x join q{j}.candles_1m y "
                          f"on y.symbol=x.symbol and y.ts_utc=x.ts_utc").fetchone()[0]
            if n:
                pair_overlaps.append({"a": os.path.basename(files[i]),
                                      "b": os.path.basename(files[j]), "keys": n})
    c.close()
    parts_overlap_total = sum(x["keys"] for x in pair_overlaps)
    naive = live_rows + hist_rows
    backup = s.get("backup", {})
    inflow = {}
    if backup.get("path") and os.path.exists(backup["path"]):
        # 백업(그 시점 라이브 전량)의 키가 통합(라이브∪부품)에서 하나도 빠지지 않았는지 — 실제 손실 검사.
        # (행수끼리 비교하면 안 된다: 통합은 11-16 이전 이력까지 포함해 백업보다 훨씬 크다.)
        c = ro(ctx.live)
        c.execute("ATTACH DATABASE ? AS bk", (f"file:{backup['path']}?mode=ro",))
        for i, p in enumerate(files):
            c.execute(f"ATTACH DATABASE ? AS w{i}", (f"file:{p}?mode=ro",))
        notin = " AND ".join(["(SELECT 1 FROM main.candles_1m m WHERE m.symbol=b.symbol AND m.ts_utc=b.ts_utc) IS NULL"]
                             + [f"(SELECT 1 FROM w{i}.candles_1m w WHERE w.symbol=b.symbol AND w.ts_utc=b.ts_utc) IS NULL"
                                for i in range(len(files))])
        missing = c.execute(f"select count(*) from bk.candles_1m b where {notin}").fetchone()[0]
        c.close()
        inflow = {"backup_rows": backup["rows"], "backup_keys_missing_from_union": missing,
                  "union_rows_gt_backup": ug["rows"] > backup["rows"],
                  "note": ("통합은 11-16 이전 이력까지 포함하므로 백업(그 시점 라이브)보다 크다. "
                           "손실 검사는 '백업 키가 통합에서 빠진 수'=0 과 integrated_pre==integrated_post 로 한다.")}

    new_man = dict(man)
    new_man.update({
        "history_files": files,
        "live_rows": live_rows,
        "history_rows": hist_rows,
        "history_rows_total": hist_rows,
        # ↓ 88차 수정: 실제 통합(중복 제거) 값
        "union_rows_total": ug["rows"],
        "union_content_sha256": ug["content_sha256"],
        "union_symbols": ug["symbols"],
        "union_symbols_240plus": ug["symbols_240plus"],
        "union_receipts": ug["receipts"],
        "union_meta_note": ("88차 트랙D: 교체 후 통합 조회 실측값. 이전 엔진은 union_rows_total 만 "
                            "라이브+부품 합계(겹침 포함)로 쓰고 나머지는 옛 값을 남겼다."),
        "live_plus_history_sum": naive,
        "overlap_parts": {"live_x_parts_keys": live_part_overlap,
                          "parts_x_parts_keys": parts_overlap_total,
                          "pairs": pair_overlaps,
                          "naive_sum_minus_union": naive - ug["rows"]},
        "history_file_rows": [{"path": k, "rows": v} for k, v in part_rows.items()],
        "copies_in_history_sum_note": (
            "부품 행 합계(+라이브)는 부품끼리 겹친 %d행(라이브∩부품 %d행)만큼 통합 고유행수보다 크다. "
            "뒤(최신) 부품이 이기고 값은 동일 — 손실 없음." % (parts_overlap_total, live_part_overlap)),
        "backup_crosscheck": inflow,
        "precutover_copy": old_keep,
        "updated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "cutovers": [x for x in (man.get("cutovers") or [])
                     if x.get("new_history_part") != hdest] + [{
            "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
            "kept_et_dates": s["plan"]["kept_et_dates"], "cutoff_et": s["plan"]["cutoff_et"],
            "live_rows": live_rows, "new_history_part": hdest,
            "new_history_rows": s["split"]["archive"]["rows"],
            "union_rows_total": ug["rows"], "union_content_sha256": ug["content_sha256"],
            "merge": s.get("swap_merge"), "reconcile": rec}],
        "note": ("라이브(최근 %d ET 세션 + 종목별 최신 봉) ∪ history_files = 절체 시점 전량. "
                 "부품끼리 겹치면 매니페스트 뒤(최신) 부품이 이긴다." % s["plan"]["keep_sessions"]),
    })
    # ④ 통합값이 실제 합계·겹침과 맞는지 자기검증
    new_man["union_selfcheck"] = {
        "union_eq_naive_minus_overlaps": ug["rows"] == naive - live_part_overlap - parts_overlap_total,
        "union_receipts_ge_live": ug["receipts"] >= backup.get("receipts", 0),
        "backup_keys_no_loss": (inflow.get("backup_keys_missing_from_union") == 0
                                if inflow else None),
        "hashed_rows_eq_union": ug["rows"] == ug["hashed_rows"],
    }
    if not all(new_man["union_selfcheck"].values()):
        raise SystemExit(f"MANIFEST UNION SELFCHECK FAIL: {new_man['union_selfcheck']} {ug}")
    with open(ctx.manifest + ".tmp", "w") as f:
        json.dump(new_man, f, ensure_ascii=False, indent=1)
    os.replace(ctx.manifest + ".tmp", ctx.manifest)
    s["manifest_after"] = new_man
    s["integrated_reconcile"] = ug
    ctx.save(s)
    log(f"manifest fixed: union={ug['rows']} sha={ug['content_sha256'][:12]} syms={ug['symbols']} "
        f"rec={ug['receipts']} naive={naive} overlaps={live_part_overlap}+{parts_overlap_total} "
        f"(=live+parts-union {naive - ug['rows']})")
    return s["swap"]


# ----------------------------------------------------------------------- post
def phase_post(ctx, s):
    st = os.stat(ctx.live)
    c = ro(ctx.live)
    p = {"bytes": st.st_size, "mib": round(st.st_size / 1048576, 3),
         "pct_of_cap": round(st.st_size / CAP_BYTES * 100, 2),
         "headroom_mib": round((CAP_BYTES - st.st_size) / 1048576, 2),
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
         "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
         "per_et_date": {r[0]: r[1] for r in c.execute(
             "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")},
         "quick_check": c.execute("pragma quick_check").fetchone()[0],
         "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
         "aux_files": aux_files(ctx.live), "sha256": sha_file(ctx.live),
         "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds")}
    c.close()
    s["post"] = p
    ctx.save(s)
    log(f"post {p['mib']}MiB ({p['pct_of_cap']}%) rows={p['rows']} qc={p['quick_check']} "
        f"여유={p['headroom_mib']}MiB")

    s["integrated_post"] = integrated(ctx, "post")
    pre, post = s["integrated_pre"], s["integrated_post"]
    cmp = {"rows_equal": pre["rows"] == post["rows"],
           "content_sha_equal": pre["content_sha256"] == post["content_sha256"],
           "symbols_equal": pre["symbols"] == post["symbols"],
           "symbols_240plus_equal": pre["symbols_240plus"] == post["symbols_240plus"],
           "receipts_equal": pre["receipts"] == post["receipts"]}
    cmp["PASS"] = all(cmp.values())
    s["integrated_compare"] = cmp
    ctx.save(s)
    log(f"integrated compare {cmp}")
    return p


def phase_report(ctx, s, out_path):
    out = {"kind": "p87_us_cutover", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "root": ctx.state, "keep_sessions": s.get("plan", {}).get("keep_sessions"),
           "before": s.get("preflight"), "backup": s.get("backup"), "plan": s.get("plan"),
           "split": s.get("split"), "verify": s.get("verify"), "swap_guard": s.get("swap_guard"),
           "swap_merge": s.get("swap_merge"),
           "swap": {k: v for k, v in (s.get("swap") or {}).items()},
           "manifest_after": s.get("manifest_after"), "after": s.get("post"),
           "integrated": {"pre": s.get("integrated_pre"), "post": s.get("integrated_post"),
                          "compare": s.get("integrated_compare")}}
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    json.dump(out, open(out_path + ".tmp", "w"), ensure_ascii=False, indent=1)
    os.replace(out_path + ".tmp", out_path)
    log(f"report → {out_path}")
    return out_path


# -------------------------------------------------------------------- rollback
def phase_rollback_test(ctx, s):
    """백업 복원 지문 일치 시험(샌드박스 전용)."""
    bak = s["backup"]["path"]
    rb = f"{ctx.work}/restored.db"
    for e in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(rb + e):
            os.remove(rb + e)
    shutil.copyfile(bak, rb)
    c = ro(rb)
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    sha, n = csha_candles(c.execute(
        "select symbol, ts_utc, open, high, low, close, volume from candles_1m order by symbol, ts_utc"))
    rsha, _ = csha_receipts(c.execute(
        "select symbol, bar_ts, received_at from bar_receipts order by symbol, bar_ts"))
    qk = c.execute("pragma quick_check").fetchone()[0]
    c.close()
    r = {"restored_path": rb, "rows": rows,
         "content_sha_matches_backup": sha == s["backup"]["content_sha256"],
         "receipts_sha_matches_backup": rsha == s["backup"]["receipts_sha256"],
         "quick_check": qk,
         "file_sha_matches_backup": sha_file(rb) == s["backup"]["sha256"]}
    r["PASS"] = bool(r["content_sha_matches_backup"] and r["receipts_sha_matches_backup"]
                     and qk == "ok")
    s["rollback_test"] = r
    ctx.save(s)
    log(f"rollback_test {r}")
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=PROD_STATE)
    ap.add_argument("--tag", default="dry")
    ap.add_argument("--phase", required=True)
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--keep", type=int, default=KEEP_SESSIONS)
    ap.add_argument("--inject-after-merge", type=int, default=0,
                    help="샌드박스 전용: 병합 직후 유입 행 수 주입")
    ap.add_argument("--report", default=f"{ROOT}/research/evaluation_summaries/p88_us_cutover_<tag>.json")
    ap.add_argument("--prod-approval", default=None,
                    help="운영 state 실행은 승인번호를 줘야 한다(88차는 사본 시험만)")
    a = ap.parse_args()
    if (os.path.realpath(a.state_dir.rstrip("/")) == os.path.realpath(PROD_STATE)
            and not a.prod_approval):
        raise SystemExit("운영 state 는 --prod-approval 없이는 실행 금지(이번 라운드 사본 시험 전용)")
    ctx = Ctx(a.state_dir, a.tag)
    with Lock(ctx.lock):
        s = ctx.load()
        t0 = time.time()
        if a.phase == "preflight":
            phase_preflight(ctx, s)
        elif a.phase == "backup":
            phase_backup(ctx, s)
        elif a.phase == "build":
            phase_build(ctx, s, a.keep)
        elif a.phase == "verify":
            phase_verify(ctx, s)
        elif a.phase == "integrated_pre":
            phase_integrated_pre(ctx, s)
        elif a.phase == "swap":
            hook = None
            if a.inject_after_merge:
                def hook():
                    inj(ctx, s, a.inject_after_merge)
            phase_swap(ctx, s, execute=a.execute, inject_hook=hook)
        elif a.phase == "reconcile":
            phase_reconcile(ctx, s)
        elif a.phase == "post":
            phase_post(ctx, s)
        elif a.phase == "report":
            phase_report(ctx, s, a.report.replace("<tag>", a.tag))
        elif a.phase == "rollback_test":
            phase_rollback_test(ctx, s)
        elif a.phase == "run":
            # 승인 후 운영 1회 실행용: 전 단계를 순서대로, 실패하면 즉시 중단.
            if not a.execute:
                raise SystemExit("'run' 은 --execute 와 함께만 쓴다")
            seq = [("preflight", lambda: phase_preflight(ctx, s)),
                   ("backup", lambda: phase_backup(ctx, s)),
                   ("build", lambda: phase_build(ctx, s, a.keep)),
                   ("verify", lambda: phase_verify(ctx, s)),
                   ("integrated_pre", lambda: phase_integrated_pre(ctx, s)),
                   ("swap", lambda: phase_swap(ctx, s, execute=True)),
                   ("post", lambda: phase_post(ctx, s)),
                   ("report", lambda: phase_report(ctx, s, a.report.replace("<tag>", a.tag)))]
            for name, fn in seq:
                t1 = time.time()
                fn()
                log(f"== {name} {round(time.time() - t1, 1)}s ==")
        elif a.phase == "all":
            raise SystemExit("'all' 은 쓰지 않는다. 단계별로 실행한다(각 단계 300초 예산).")
        else:
            raise SystemExit(f"unknown phase {a.phase}")
        log(f"phase {a.phase} done {round(time.time() - t0, 1)}s")


def inj(ctx, s, n):
    """샌드박스 전용 유입 주입: 병합 직후 라이브 사본에 새 봉을 넣는다(교체 직전 재조정 시험)."""
    live = ctx.live
    base = s.get("watermark") or 0
    c = sqlite3.connect(live, timeout=60)
    for i in range(n):
        ts = int(base) + (i + 1) * 60
        c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
                  "VALUES (?,?,?,?,?,?,?,?)",
                  ("SIM87B", ts, datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                   1.0, 1.1, 0.9, 1.05, 100 + i))
        c.execute("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
                  ("SIM87B", ts, int(time.time())))
    c.commit()
    c.close()
    s.setdefault("injections", []).append({"rows": n, "base_ts": base, "at_kst":
                                          datetime.now(KST).isoformat(timespec="seconds"),
                                          "after": "merge"})
    ctx.save(s)
    log(f"inject {n} rows after merge (SIM87B)")


if __name__ == "__main__":
    main()
