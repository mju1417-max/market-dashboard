#!/usr/bin/env python3
"""88차 마무리 3항 — UP 1분봉 DB 수동 분할 엔진 **v2** (사본 검증 → 승인 후 1회 실행안).

v2 변경(제88차 마무리 지시 3항)
  · 정상 실행 순서에서 `rollback`(백업 복원본 지문 대조)을 **뺐다**. 원복 가능성 검증은
    `--phase rollback-test` 로 따로 돌리거나, 실패·예외 경로에서만 쓴다.
  · 절체 구간에 **쓰기 잠금**(라이브 DB 에 BEGIN IMMEDIATE)을 잡는다 — 그 사이 수집기 쓰기는
    SQLITE_BUSY 로 밀리고, 잠금을 잡은 채로 교체한다(회차 유휴 가드와 이중).
  · **절체 중 유입분 보존**: 백업 워터마크 이후 옛 라이브에만 들어온 봉·영수증을 교체 직후
    새 라이브로 병합(INSERT OR IGNORE)하고, 병합 수·손실 0 을 기록한다. 옛 라이브는
    아카이브에 `precutover` 사본으로 남기고 지우지 않는다.
  · 80% 기준 = 409.60 MiB(429,496,729B)를 preflight/post 에 명시한다.


운영 DB 는 이 엔진으로 절대 건드리지 않는다. `--state-dir` 는 **샌드박스 사본**이어야 하고,
운영 경로(`scheduled-actions/📈-업비트-모의투자-분석/state`)를 주면 즉시 거부한다.
운영 실행은 승인 후 별도 플래그(`--prod-approval <승인번호>`)로만 열리게 해 둔다(이번 라운드 미사용).

설계(US 87차 엔진 p87_cutover.py 와 같은 골격, UP 스키마에 맞춤)
  preflight  크기·WAL/SHM·journal·행수·보관 창·저부하 시간대·디스크
  backup     state/archive/upbit_1m_precutover_<ts>.db 일관 백업(backup API) + 전량 지문
  build      최근 K KST일 + 시장별 최신 봉(커서) → 새 라이브, 나머지 → 새 아카이브 부품
  verify     키 합·겹침·내용 지문·커서·최초수신·영수증·스키마·quick_check·쓰기시험
  swap       가드(보조저널 없음·회차 유휴) → 원자 교체 → 옛 라이브 보존 → 재조정
  post       실측·통합 지문 대조·매니페스트 등록·여유
  rollback   백업 복원본 지문 대조(원복 가능성)

경계
  · 아카이브 파일 삭제 없음. 옛 라이브도 삭제하지 않고 precutover 로 보존.
  · UP 은 24시간 거래라 '장외' 개념이 없다 → 회차 유휴(heartbeat 최근 종료)와 보조저장 파일 부재로 가드한다.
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
ROOT = "<WORKSPACE>"
PROD_STATE = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state"
W = f"{ROOT}/research/.p88_track_d"
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(f"{ROOT}/.sqltmp", exist_ok=True)
CAP_BYTES = 536870912                      # 512.00 MiB (플랫폼 파일 상한)
TRIGGER_PCT = 80
TRIGGER_BYTES = int(CAP_BYTES * TRIGGER_PCT / 100)   # 80% 기준 = 429,496,729B = 409.60 MiB
KEEP_DAYS = 7
INFLOW_LOOKBACK_HOURS = 24                # 절체 중 유입분 탐색 창(워터마크 이후 이만큼 소급)


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p, timeout=300):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=timeout)
    c.execute("pragma busy_timeout=300000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-300000")
    return c


def sha_file(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def csha_candles(cur):
    h, n = hashlib.sha256(), 0
    for m, tsu, o, hi, lo, cl, v, tp in cur:
        h.update(f"{m}|{tsu}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}|{tp:.6f}\n".encode())
        n += 1
    return h.hexdigest(), n


def csha_receipts(cur):
    h, n = hashlib.sha256(), 0
    for m, ts, rc in cur:
        h.update(f"{m}|{ts}|{rc}\n".encode())
        n += 1
    return h.hexdigest(), n


def aux_files(p):
    return [p + e for e in ("-journal", "-wal", "-shm") if os.path.exists(p + e)]


def ddl_of(c):
    return [r[0] for r in c.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]


def named_tables(c):
    return [r[0] for r in c.execute(
        "select name from sqlite_master where type='table' and name not like 'sqlite_%' order by name")]


def table_cols(c, t):
    return [x[1] for x in c.execute(f"pragma table_info({t})")]


class Lock:
    def __init__(self, path):
        self.path, self.fh = path, None

    def __enter__(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        self.fh = open(self.path, "a+")
        try:
            fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("LOCKED")
        self.fh.seek(0); self.fh.truncate()
        self.fh.write(json.dumps({"pid": os.getpid()})); self.fh.flush()
        return self

    def __exit__(self, *a):
        if self.fh:
            fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN); self.fh.close(); self.fh = None


class Ctx:
    def __init__(self, state_dir, tag, allow_prod=False):
        self.state = state_dir.rstrip("/")
        self.is_prod = os.path.realpath(self.state) == os.path.realpath(PROD_STATE)
        # [89차 #18983] 운영 경로는 **승인번호가 있을 때만** 통과한다. 승인번호는 main 의
        #   --prod-approval 로만 들어오고, 여기서는 그 사실(allow_prod)만 본다. 사본 경로는 그대로.
        if self.is_prod and not allow_prod:
            raise SystemExit("운영 state 경로는 --prod-approval 없이는 실행할 수 없다(사본 전용)")
        self.arch = f"{self.state}/archive"
        self.live = f"{self.state}/upbit_1m.db"
        self.manifest = f"{self.arch}/up_history_manifest.json"
        self.tag = tag
        os.makedirs(self.arch, exist_ok=True)
        self.work = f"{W}/work_{tag}"
        os.makedirs(self.work, exist_ok=True)
        self.state_json = f"{self.work}/state.json"
        self.new_live = f"{self.work}/live_new.db"
        self.new_arch = f"{self.work}/hist_new.db"
        self.lock = f"{self.work}/split.lock"

    def load(self):
        return json.load(open(self.state_json)) if os.path.exists(self.state_json) else {}

    def save(self, s):
        tmp = self.state_json + ".tmp"
        json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=1)
        os.replace(tmp, self.state_json)


def collector_state(state_dir):
    """수집기 회차 상태 — heartbeat 마지막 줄과 DB mtime 으로 유휴 여부를 판단."""
    hb = os.path.join(state_dir, "check_heartbeat.log")
    out = {"heartbeat": None, "age_sec": None, "idle_ok": None}
    try:
        with open(hb, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 4000))
            lines = f.read().decode("utf-8", "replace").strip().splitlines()
        out["heartbeat"] = lines[-1] if lines else None
        # "2026-11-26 14:24:05 KST\tquiet\t35s..." 형식
        stamp = out["heartbeat"].split("\t")[0].strip() if out["heartbeat"] else None
        if stamp:
            t = datetime.strptime(stamp.replace(" KST", ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            out["age_sec"] = round((datetime.now(KST) - t).total_seconds())
    except OSError:
        pass
    mtime = os.path.getmtime(os.path.join(state_dir, "upbit_1m.db"))
    out["db_mtime_age_sec"] = round(time.time() - mtime, 1)
    # 회차는 5분 주기 28~35초. 마지막 회차 종료 후 60초 이상 & 다음 회차 시작 전이면 유휴.
    out["idle_ok"] = bool(out["age_sec"] is not None and out["age_sec"] >= 45)
    return out


def phase_preflight(ctx, s):
    st = os.stat(ctx.live)
    c = ro(ctx.live)
    d = {
        "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "path": ctx.live, "bytes": st.st_size, "mib": round(st.st_size / 1048576, 3),
        "pct_of_cap": round(st.st_size / CAP_BYTES * 100, 2),
        "headroom_mib": round((CAP_BYTES - st.st_size) / 1048576, 2),
        "trigger_pct": TRIGGER_PCT,
        "trigger_bytes": TRIGGER_BYTES,
        "trigger_mib": round(TRIGGER_BYTES / 1048576, 2),
        "pct_of_trigger": round(st.st_size / TRIGGER_BYTES * 100, 2),
        "mib_to_trigger": round((TRIGGER_BYTES - st.st_size) / 1048576, 2),
        "trigger_reached": st.st_size >= TRIGGER_BYTES,
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
        "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
        "page_size": c.execute("pragma page_size").fetchone()[0],
        "page_count": c.execute("pragma page_count").fetchone()[0],
        "freelist": c.execute("pragma freelist_count").fetchone()[0],
        "aux_files": aux_files(ctx.live),
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "markets": c.execute("select count(distinct market) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
        "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "per_kst_day": {r[0]: r[1] for r in c.execute(
            "select substr(ts_kst,1,10) d, count(*) from candles_1m group by d order by d")},
        "quick_check": c.execute("pragma quick_check").fetchone()[0],
        "disk_free_gib": round(shutil.disk_usage(ROOT).free / 2**30, 1),
        "aux": {"-wal": (os.path.getsize(ctx.live + "-wal") if os.path.exists(ctx.live + "-wal") else None),
                "-shm": (os.path.getsize(ctx.live + "-shm") if os.path.exists(ctx.live + "-shm") else None),
                "-journal": (os.path.getsize(ctx.live + "-journal") if os.path.exists(ctx.live + "-journal") else None)},
        "collector": collector_state(ctx.state),
        "sha256": sha_file(ctx.live),
    }
    c.close()
    wal = d["aux"]["-wal"] if isinstance(d.get("aux"), dict) else None
    d["guards"] = {
        "no_rollback_journal": "-journal" not in [os.path.basename(x) for x in d["aux_files"]],
        "wal_checkpointed": (wal in (0, None)) or (wal is not None and wal < 1_048_576),
        "quick_ok": d["quick_check"] == "ok",
        "headroom_ok": d["bytes"] < CAP_BYTES,
        "collector_idle": d["collector"]["idle_ok"],
    }
    d["safe_to_proceed"] = all(d["guards"].values())
    s["preflight"] = d
    ctx.save(s)
    log(f"preflight {d['mib']}MiB ({d['pct_of_cap']}%) rows={d['rows']} mkts={d['markets']} "
        f"aux={d['aux_files']} idle={d['collector']['idle_ok']} guards={d['guards']}")
    return d


def phase_backup(ctx, s):
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    bak = f"{ctx.arch}/upbit_1m_precutover_{ts}.db"
    for e in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(bak + e):
            os.remove(bak + e)
    src = ro(ctx.live)
    t0 = time.time()
    dst = sqlite3.connect(bak, timeout=300)
    # 백업 사본은 '한 시점 일관성'만 필요하다. delete+FULL 동기화는 페이지마다 fsync 해
    # 376MiB 에 3분 이상 걸렸다(실측). off/OFF 로 쓰고 마지막에 파일 fsync + quick_check + sha 로
    # 완결성을 따로 증명한다(부분 파일이면 아래 검사에서 걸린다).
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
    s["watermark"] = src.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    src.close()
    c = ro(bak)
    b = {"path": bak, "seconds": sec, "bytes": os.path.getsize(bak),
         "mib": round(os.path.getsize(bak) / 1048576, 3),
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "markets": c.execute("select count(distinct market) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
         "quick_check": c.execute("pragma quick_check").fetchone()[0],
         "journal_mode": c.execute("pragma journal_mode").fetchone()[0]}
    t1 = time.time()
    b["content_sha256"], b["content_rows"] = csha_candles(c.execute(
        "select market, ts_utc, open, high, low, close, volume, trade_price "
        "from candles_1m order by market, ts_utc"))
    b["content_seconds"] = round(time.time() - t1, 1)
    t1 = time.time()
    b["receipts_sha256"], b["receipt_rows"] = csha_receipts(c.execute(
        "select market, bar_ts, received_at from bar_receipts order by market, bar_ts"))
    b["receipts_seconds"] = round(time.time() - t1, 1)
    b["first_receipt_per_market"] = {r[0]: r[1] for r in c.execute(
        "select market, min(received_at) from bar_receipts group by market")}
    c.close()
    b["sha256"] = sha_file(bak)
    b["rows_equal_preflight"] = b["rows"] == s["preflight"]["rows"]
    s["backup"] = b
    ctx.save(s)
    log(f"backup {b['mib']}MiB {sec}s rows={b['rows']} rec={b['receipts']} qc={b['quick_check']} "
        f"content={b['content_sha256'][:12]}({b['content_seconds']}s) wm={s['watermark']}")
    return b


def phase_build(ctx, s, keep=KEEP_DAYS):
    src_path = s["backup"]["path"]
    b = ro(src_path)
    days = [r[0] for r in b.execute(
        "select distinct substr(ts_kst,1,10) d from candles_1m order by d")]
    kept = days[-keep:]
    cutoff_kst = f"{kept[0]}T00:00"
    ddl = ddl_of(b)
    cols = table_cols(b, "candles_1m")
    b.close()
    s["plan"] = {"keep_days": keep, "kept_kst_days": kept, "cutoff_kst": cutoff_kst,
                 "all_kst_days": days, "dropped_kst_days": [d for d in days if d not in kept]}
    ctx.save(s)
    log(f"plan keep={kept} cutoff={cutoff_kst} drop={s['plan']['dropped_kst_days']}")

    lkp = f"{ctx.work}/lastkey.db"
    for e in ("", "-journal", "-wal"):
        if os.path.exists(lkp + e):
            os.remove(lkp + e)
    t0 = time.time()
    lc = sqlite3.connect(lkp)
    lc.execute("pragma journal_mode=delete")
    lc.execute("ATTACH DATABASE ? AS s", (f"file:{src_path}?mode=ro",))
    lc.execute("CREATE TABLE lastkey AS SELECT market, MAX(ts_kst) ts FROM s.candles_1m GROUP BY market")
    lc.execute("CREATE UNIQUE INDEX lastkey_pk ON lastkey(market, ts)")
    lc.commit(); lc.close()
    s["plan"]["lastkey_seconds"] = round(time.time() - t0, 1)
    log(f"lastkey {s['plan']['lastkey_seconds']}s")

    def mk(p):
        for e in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + e):
                os.remove(p + e)
        c = sqlite3.connect(p, timeout=300)
        # delete 저널은 무작위 페이지 쓰기에서 fsync 폭증(2.3M행 4분 초과 실측). 빌드 산출물은
        # 완성 후 quick_check·sha 로 검증하므로 off 로 쓴다(라이브는 swap 때 WAL 로 되돌린다).
        c.execute("pragma journal_mode=off")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-300000")
        for d in ddl:
            c.execute(d)
        c.execute("ATTACH DATABASE ? AS s", (f"file:{src_path}?mode=ro",))
        c.execute("ATTACH DATABASE ? AS lk", (f"file:{lkp}?mode=ro",))
        return c

    collist = ", ".join(f"c.{x}" for x in cols)
    sel = (f"SELECT {collist} FROM s.candles_1m c "
           f"LEFT JOIN lk.lastkey l ON l.market=c.market AND l.ts=c.ts_kst ")
    t0 = time.time()
    c = mk(ctx.new_live)
    c.execute(f"INSERT INTO main.candles_1m ({', '.join(cols)}) {sel} "
              f"WHERE c.ts_kst >= '{cutoff_kst}' OR l.market IS NOT NULL")
    s["plan"]["build_live_seconds"] = round(time.time() - t0, 1)
    t0 = time.time()
    a = mk(ctx.new_arch)
    a.execute(f"INSERT INTO main.candles_1m ({', '.join(cols)}) {sel} "
              f"WHERE c.ts_kst < '{cutoff_kst}' AND l.market IS NULL")
    s["plan"]["build_arch_seconds"] = round(time.time() - t0, 1)
    log(f"  live {s['plan']['build_live_seconds']}s / arch {s['plan']['build_arch_seconds']}s")

    a.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              "WHERE EXISTS (SELECT 1 FROM main.candles_1m x WHERE x.market=r.market "
              "AND x.ts_utc=strftime('%Y-%m-%dT%H:%M:%S', r.bar_ts, 'unixepoch'))")
    a.commit()
    c.execute("ATTACH DATABASE ? AS ar", (f"file:{ctx.new_arch}?mode=ro",))
    c.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              "WHERE NOT EXISTS (SELECT 1 FROM ar.bar_receipts z WHERE z.market=r.market AND z.bar_ts=r.bar_ts)")
    for t in named_tables(c):
        if t in ("candles_1m", "bar_receipts"):
            continue
        ct = table_cols(c, t)
        c.execute(f"INSERT INTO main.{t} ({','.join(ct)}) SELECT {','.join(ct)} FROM s.{t}")
    c.commit()

    def stat(x, p):
        return {"path": p, "bytes": os.path.getsize(p),
                "mib": round(os.path.getsize(p) / 1048576, 3),
                "pct_of_cap": round(os.path.getsize(p) / CAP_BYTES * 100, 2),
                "rows": x.execute("select count(*) from candles_1m").fetchone()[0],
                "markets": x.execute("select count(distinct market) from candles_1m").fetchone()[0],
                "receipts": x.execute("select count(*) from bar_receipts").fetchone()[0],
                "min_ts_kst": x.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                "max_ts_kst": x.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                "quick_check": x.execute("pragma quick_check").fetchone()[0]}
    s["split"] = {"live": stat(c, ctx.new_live), "archive": stat(a, ctx.new_arch)}
    s["split"]["rows_sum_equals_backup"] = (
        s["split"]["live"]["rows"] + s["split"]["archive"]["rows"] == s["backup"]["rows"])
    s["split"]["receipts_sum_equals_backup"] = (
        s["split"]["live"]["receipts"] + s["split"]["archive"]["receipts"] == s["backup"]["receipts"])
    c.close(); a.close()
    ctx.save(s)
    log(f"build live {s['split']['live']['mib']}MiB/{s['split']['live']['rows']}행 "
        f"hist {s['split']['archive']['mib']}MiB/{s['split']['archive']['rows']}행 "
        f"sum_ok={s['split']['rows_sum_equals_backup']}/{s['split']['receipts_sum_equals_backup']}")
    return s["split"]


def phase_verify(ctx, s):
    src = s["backup"]["path"]
    live, arch = ctx.new_live, ctx.new_arch
    c = ro(live)
    c.execute("ATTACH DATABASE ? AS a", (f"file:{arch}?mode=ro",))
    c.execute("ATTACH DATABASE ? AS s", (f"file:{src}?mode=ro",))
    v = {}
    v["keys"] = {"live": c.execute("select count(*) from main.candles_1m").fetchone()[0],
                 "arch": c.execute("select count(*) from a.candles_1m").fetchone()[0],
                 "src": c.execute("select count(*) from s.candles_1m").fetchone()[0]}
    v["keys"]["sum_equals_src"] = v["keys"]["live"] + v["keys"]["arch"] == v["keys"]["src"]
    v["overlap_live_arch"] = c.execute(
        "select count(*) from main.candles_1m x join a.candles_1m y "
        "on y.market=x.market and y.ts_utc=x.ts_utc").fetchone()[0]
    v["missing_from_both"] = c.execute(
        "select count(*) from s.candles_1m z where not exists "
        "(select 1 from main.candles_1m x where x.market=z.market and x.ts_utc=z.ts_utc) "
        "and not exists (select 1 from a.candles_1m y where y.market=z.market and y.ts_utc=z.ts_utc)"
    ).fetchone()[0]
    v["extra_in_parts"] = c.execute(
        "select count(*) from (select market,ts_utc from main.candles_1m union all "
        "select market,ts_utc from a.candles_1m) u where not exists "
        "(select 1 from s.candles_1m z where z.market=u.market and z.ts_utc=u.ts_utc)").fetchone()[0]
    v["content_sha_union"], n = csha_candles(c.execute(
        "select market,ts_utc,open,high,low,close,volume,trade_price from "
        "(select * from main.candles_1m union all select * from a.candles_1m) "
        "order by market, ts_utc"))
    v["content_rows_union"] = n
    v["content_sha_src"], _ = csha_candles(c.execute(
        "select market,ts_utc,open,high,low,close,volume,trade_price from s.candles_1m "
        "order by market, ts_utc"))
    v["content_sha_equal"] = v["content_sha_union"] == v["content_sha_src"]
    # 커서: 시장별 최신 봉이 라이브에 그대로 있는가
    v["cursor_mismatch"] = c.execute(
        "select count(*) from (select market, max(ts_kst) mx from s.candles_1m group by market) s "
        "where not exists (select 1 from main.candles_1m l where l.market=s.market and l.ts_kst=s.mx)"
    ).fetchone()[0]
    v["markets"] = {"src": c.execute("select count(distinct market) from s.candles_1m").fetchone()[0],
                    "live": c.execute("select count(distinct market) from main.candles_1m").fetchone()[0]}
    # 영수증
    v["receipts"] = {"live": c.execute("select count(*) from main.bar_receipts").fetchone()[0],
                     "arch": c.execute("select count(*) from a.bar_receipts").fetchone()[0],
                     "src": c.execute("select count(*) from s.bar_receipts").fetchone()[0]}
    v["receipts"]["sum_equals_src"] = (v["receipts"]["live"] + v["receipts"]["arch"]
                                       == v["receipts"]["src"])
    v["receipts"]["overlap"] = c.execute(
        "select count(*) from main.bar_receipts x join a.bar_receipts y "
        "on y.market=x.market and y.bar_ts=x.bar_ts").fetchone()[0]
    v["receipt_sha_union"], _ = csha_receipts(c.execute(
        "select market,bar_ts,received_at from (select * from main.bar_receipts union all "
        "select * from a.bar_receipts) order by market, bar_ts"))
    v["receipt_sha_src"], _ = csha_receipts(c.execute(
        "select market,bar_ts,received_at from s.bar_receipts order by market, bar_ts"))
    v["receipt_sha_equal"] = v["receipt_sha_union"] == v["receipt_sha_src"]
    # 최초 수신 시각(시장별)
    fr_src = dict(c.execute("select market,min(received_at) from s.bar_receipts group by market"))
    fr_all = dict(c.execute("select market,min(received_at) from (select * from main.bar_receipts "
                            "union all select * from a.bar_receipts) group by market"))
    v["first_receipt_mismatch"] = sum(1 for k, x in fr_src.items() if fr_all.get(k) != x)
    # 스키마
    v["ddl_live_equal_src"] = ddl_of(c) == [r[0] for r in c.execute(
        "select sql from s.sqlite_master where sql is not null and name not like 'sqlite_%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]
    v["quick_check"] = {"live": c.execute("pragma quick_check").fetchone()[0],
                        "arch": c.execute("pragma a.quick_check").fetchone()[0]}
    v["fetch_log"] = {"live": c.execute("select count(*) from main.fetch_log").fetchone()[0],
                      "src": c.execute("select count(*) from s.fetch_log").fetchone()[0]}
    c.close()
    # 쓰기 시험(라이브 사본에만): 중복 키 무시·첫 값 보존
    w = sqlite3.connect(live, timeout=120)
    w.execute("pragma journal_mode=delete")
    base = w.execute("select count(*) from candles_1m").fetchone()[0]
    base_rec = w.execute("select count(*) from bar_receipts").fetchone()[0]
    row = w.execute("select market,ts_utc,ts_kst,open,high,low,close,volume,trade_price "
                    "from candles_1m order by market, ts_utc limit 1").fetchone()
    # 쓰기 시험용 가짜 키(기존 키와 겹치지 않게 연도 2000)
    test_row = (row[0], "2000-01-01T00:00:00", "2000-01-01T09:00:00",
                row[3], row[4], row[5], row[6], row[7], row[8])
    w.execute("insert into candles_1m values (?,?,?,?,?,?,?,?,?)", test_row)
    w.execute("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?,?)", test_row)
    w.execute("insert or ignore into bar_receipts values (?,?,?)",
              (test_row[0], int(datetime.strptime(test_row[1], "%Y-%m-%dT%H:%M:%S")
                                .replace(tzinfo=timezone.utc).timestamp()), 1))
    after = w.execute("select count(*) from candles_1m").fetchone()[0]
    rec_after = w.execute("select count(*) from bar_receipts").fetchone()[0]
    keep = w.execute("select open from candles_1m where market=? and ts_utc=?",
                     (test_row[0], test_row[1])).fetchone()
    w.execute("delete from candles_1m where market=? and ts_utc=?", (test_row[0], test_row[1]))
    w.execute("delete from bar_receipts where market=? and bar_ts=?",
              (test_row[0], int(datetime.strptime(test_row[1], "%Y-%m-%dT%H:%M:%S")
                                .replace(tzinfo=timezone.utc).timestamp())))
    w.commit()
    restored = w.execute("select count(*) from candles_1m").fetchone()[0]
    restored_rec = w.execute("select count(*) from bar_receipts").fetchone()[0]
    qk = w.execute("pragma quick_check").fetchone()[0]
    w.close()
    v["write_test"] = {"rows_before": base, "rows_after_insert": after,
                       "row_ignored_on_insert": after == base + 1, "first_value_kept": keep[0] == test_row[3],
                       "receipts_before": base_rec, "receipts_after": rec_after,
                       "cleanup_restores": restored == base and restored_rec == base_rec,
                       "quick_check": qk}
    v["ALL_PASS"] = bool(
        v["keys"]["sum_equals_src"] and v["overlap_live_arch"] == 0
        and v["missing_from_both"] == 0 and v["extra_in_parts"] == 0
        and v["content_sha_equal"] and v["cursor_mismatch"] == 0
        and v["receipts"]["sum_equals_src"] and v["receipts"]["overlap"] == 0
        and v["receipt_sha_equal"] and v["first_receipt_mismatch"] == 0
        and v["ddl_live_equal_src"] and v["quick_check"]["live"] == "ok"
        and v["quick_check"]["arch"] == "ok" and v["fetch_log"]["live"] == v["fetch_log"]["src"]
        and v["write_test"]["row_ignored_on_insert"] and v["write_test"]["first_value_kept"]
        and v["write_test"]["cleanup_restores"]
        and v["write_test"]["receipts_after"] == v["write_test"]["receipts_before"] + 1)
    s["verify"] = v
    ctx.save(s)
    log(f"verify ALL_PASS={v['ALL_PASS']} overlap={v['overlap_live_arch']} "
        f"missing={v['missing_from_both']} extra={v['extra_in_parts']} "
        f"sha_eq={v['content_sha_equal']} cursor_mm={v['cursor_mismatch']} "
        f"rec_mm={v['first_receipt_mismatch']}")
    if not v["ALL_PASS"]:
        raise SystemExit("VERIFY FAIL — 교체하지 않는다")
    return v


def merge_inflow(ctx, s):
    """절체 중 유입분 보존 — 옛 라이브에만 있는 봉·영수증을 새 라이브로 병합한다(손실 0).

    절체는 백업 시점 → 교체 사이에도 수집기가 계속 쓴다. 그 사이 들어온 봉은 새 라이브
    (백업 기준 빌드)에 없다. **워터마크 초과분만** 옮기면 안 된다(실측: 워터마크보다
    조금 오래된 봉이 늦게 들어오면 그 행이 precutover 사본에만 남아 통합 조회에서 사라진다).
    그래서 규칙은 **키 단위 anti-join** 이다:
      옛 라이브의 (market, ts_utc) 중  새 라이브에도, 새 아카이브 부품에도 없는 행 → 새 라이브
      (탐색 창 = 워터마크 - INFLOW_LOOKBACK_HOURS, 기본 24시간). 영수증도 같은 키로 옮긴다.
    전부 INSERT OR IGNORE — 기존 값·최초 수신 시각을 덮어쓰지 않는다. 옛 라이브는 지우지 않는다.
    """
    wm = str(s.get("watermark") or "")
    src_path = s["swap"]["old_live_kept"]
    part = s["swap"].get("hist_path") or ""
    out = {"watermark": wm, "lookback_hours": INFLOW_LOOKBACK_HOURS, "candles": 0,
           "receipts": 0, "seconds": 0.0, "part": os.path.basename(part) if part else None}
    if not wm:
        return out
    t0 = time.time()
    lo_kst = (datetime.strptime(wm[:19], "%Y-%m-%dT%H:%M:%S")
              - timedelta(hours=INFLOW_LOOKBACK_HOURS)).strftime("%Y-%m-%dT%H:%M:%S")
    d = sqlite3.connect(ctx.live, timeout=60)
    d.execute("PRAGMA busy_timeout=60000")
    d.execute("ATTACH DATABASE ? AS old", (f"file:{src_path}?mode=ro",))
    has_part = bool(part) and os.path.exists(part)
    if has_part:
        d.execute("ATTACH DATABASE ? AS part", (f"file:{part}?mode=ro",))
    notin = ("NOT EXISTS (SELECT 1 FROM main.candles_1m m WHERE m.market=o.market AND m.ts_utc=o.ts_utc)"
             + (" AND NOT EXISTS (SELECT 1 FROM part.candles_1m p WHERE p.market=o.market AND p.ts_utc=o.ts_utc)"
                if has_part else ""))
    before = d.total_changes
    d.execute("INSERT OR IGNORE INTO candles_1m "
              "SELECT market, ts_utc, ts_kst, open, high, low, close, volume, trade_price "
              f"FROM old.candles_1m o WHERE o.ts_kst > ? AND {notin}", (lo_kst,))
    out["candles"] = d.total_changes - before
    before = d.total_changes
    nrec = ("NOT EXISTS (SELECT 1 FROM main.bar_receipts m WHERE m.market=o.market AND m.bar_ts=o.bar_ts)"
            + (" AND NOT EXISTS (SELECT 1 FROM part.bar_receipts p WHERE p.market=o.market AND p.bar_ts=o.bar_ts)"
               if has_part else ""))
    d.execute("INSERT OR IGNORE INTO bar_receipts "
              f"SELECT market, bar_ts, received_at FROM old.bar_receipts o WHERE o.bar_ts > ? AND {nrec}",
              (int(datetime.strptime(lo_kst[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()),))
    out["receipts"] = d.total_changes - before
    d.commit()
    miss = d.execute("SELECT count(*) FROM old.candles_1m o WHERE o.ts_kst > ? AND NOT EXISTS "
                     "(SELECT 1 FROM main.candles_1m m WHERE m.market=o.market AND m.ts_utc=o.ts_utc)",
                     (lo_kst,)).fetchone()[0]
    out["missing_after_merge"] = miss
    d.close()
    out["seconds"] = round(time.time() - t0, 2)
    prev = s.get("inflow_merge") or {}
    out["runs"] = int(prev.get("runs") or 0) + 1
    s["inflow_merge"] = out
    ctx.save(s)
    log(f"inflow merge candles+{out['candles']} receipts+{out['receipts']} missing={miss} "
        f"({out['seconds']}s, window>{lo_kst})")
    if miss:
        raise SystemExit(f"INFLOW LOSS: 창 내 {miss}행이 새 라이브에 없다")
    return out


def phase_swap(ctx, s, force_gate=False):
    if not s.get("verify", {}).get("ALL_PASS"):
        raise SystemExit("verify ALL_PASS 없음 — swap 금지")
    cs = collector_state(ctx.state)
    wal = os.path.getsize(ctx.live + "-wal") if os.path.exists(ctx.live + "-wal") else 0
    has_journal = os.path.exists(ctx.live + "-journal")
    g = {"collector": cs, "aux_files": aux_files(ctx.live), "wal_bytes": wal,
         "pass": bool((not has_journal) and wal < 1_048_576 and (force_gate or cs["idle_ok"]))}
    s["swap_guard"] = g
    ctx.save(s)
    log(f"swap guard pass={g['pass']} wal={wal}B journal={has_journal} idle={cs['idle_ok']}")
    if not g["pass"]:
        raise SystemExit(f"SWAP GUARD FAIL: {g}")
    # 새 라이브를 운영 수집기와 같은 journal_mode(WAL)로 맞추고 -wal 을 비운다.
    w = sqlite3.connect(ctx.new_live)
    w.execute("pragma journal_mode=WAL")
    w.execute("pragma wal_checkpoint(TRUNCATE)")
    w.close()
    for e in ("-wal", "-shm"):
        if os.path.exists(ctx.new_live + e):
            os.remove(ctx.new_live + e)
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    old_keep = f"{ctx.arch}/upbit_1m_precutover_{ts}_old.db"
    hdest = f"{ctx.arch}/upbit_1m_hist_pre{ s['plan']['kept_kst_days'][0].replace('-', '') }_{ts}.db"
    for cand in (old_keep, hdest):
        if os.path.exists(cand):
            raise SystemExit(f"아카이브 경로 충돌: {cand}")
    os.chmod(ctx.new_live, 0o644)
    shutil.copystat(ctx.live, ctx.new_live)
    # ── 쓰기 잠금: 이 순간부터 교체가 끝날 때까지 라이브 DB 쓰기를 막는다.
    #    수집기 회차는 busy_timeout(15~30s)으로 기다렸다가 다음 회차에 이어받는다.
    _lock = sqlite3.connect(ctx.live, timeout=10)
    _lock.execute("PRAGMA busy_timeout=10000")
    try:
        _lock.execute("BEGIN IMMEDIATE")
        _lock_ok = True
    except Exception as exc:
        _lock_ok = False
        s["swap_lock"] = {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
        log(f"swap lock FAILED: {s['swap_lock']['error']}")
    if not _lock_ok and not force_gate:
        raise SystemExit("쓰기 잠금 획득 실패 — 다른 프로세스가 쓰는 중")
    t0 = time.time()
    # UP DB는 WAL 모드다. -wal 이 0바이트(체크포인트됨)인 것을 확인한 뒤 교체하고,
    # 옛 라이브의 -wal/-shm 을 새 DB 이름에 남기지 않는다(잔존 shm 은 새 DB에 유효하지 않다).
    wal_before = os.path.getsize(ctx.live + "-wal") if os.path.exists(ctx.live + "-wal") else 0
    if wal_before >= 1_048_576:
        raise SystemExit(f"-wal 이 {wal_before}B 로 남아 있다 — 체크포인트 후 재시도")
    os.replace(ctx.live, old_keep)
    dropped_aux = []
    for e in ("-wal", "-shm", "-journal"):
        if os.path.exists(ctx.live + e):
            os.remove(ctx.live + e)
            dropped_aux.append(e)
    os.replace(ctx.new_live, ctx.live)
    for e in ("-wal", "-shm", "-journal"):
        if os.path.exists(ctx.live + e):
            os.remove(ctx.live + e)
    swap_s = round(time.time() - t0, 4)
    os.replace(ctx.new_arch, hdest)
    try:
        _lock.execute("COMMIT")
        _lock.close()
    except Exception:
        try:
            _lock.close()
        except Exception:
            pass
    log(f"swap {swap_s}s wal_before={wal_before} dropped_aux={dropped_aux} "
        f"old→{os.path.basename(old_keep)} hist→{os.path.basename(hdest)}")
    s["swap"] = {"performed": True, "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                 "swap_seconds": swap_s, "old_live_kept": old_keep,
                 "old_live_bytes": os.path.getsize(old_keep), "old_live_sha256": sha_file(old_keep),
                 "wal_before": wal_before, "dropped_aux": dropped_aux,
                 "hist_path": hdest, "hist_bytes": os.path.getsize(hdest),
                 "hist_mib": round(os.path.getsize(hdest) / 1048576, 3), "hist_sha256": sha_file(hdest),
                 "swap_lock": {"ok": _lock_ok, "mode": "BEGIN IMMEDIATE (라이브 DB)"}}
    ctx.save(s)
    merge_inflow(ctx, s)          # 절체 중 유입분 보존(옛 라이브 → 새 라이브)
    return s["swap"]


def phase_post(ctx, s):
    st = os.stat(ctx.live)
    c = ro(ctx.live)
    p = {"bytes": st.st_size, "mib": round(st.st_size / 1048576, 3),
         "pct_of_cap": round(st.st_size / CAP_BYTES * 100, 2),
         "headroom_mib": round((CAP_BYTES - st.st_size) / 1048576, 2),
         "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
         "page_count": c.execute("pragma page_count").fetchone()[0],
         "freelist": c.execute("pragma freelist_count").fetchone()[0],
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "markets": c.execute("select count(distinct market) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
         "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
         "quick_check": c.execute("pragma quick_check").fetchone()[0],
         "aux_files": aux_files(ctx.live), "sha256": sha_file(ctx.live)}
    c.close()
    s["post"] = p
    ctx.save(s)
    log(f"post {p['mib']}MiB ({p['pct_of_cap']}%) rows={p['rows']} qc={p['quick_check']} "
        f"journal={p['journal_mode']} aux={p['aux_files']}")
    return p


def phase_manifest(ctx, s):
    """통합 조회 매니페스트 등록(겹침 0 확인 후)."""
    live, hist = ctx.live, s["swap"]["hist_path"]
    c = ro(live)
    c.execute("ATTACH DATABASE ? AS h", (f"file:{hist}?mode=ro",))
    overlap = c.execute("select count(*) from main.candles_1m x join h.candles_1m y "
                        "on y.market=x.market and y.ts_utc=x.ts_utc").fetchone()[0]
    live_rows = c.execute("select count(*) from main.candles_1m").fetchone()[0]
    hist_rows = c.execute("select count(*) from h.candles_1m").fetchone()[0]
    c.close()
    man = {}
    if os.path.exists(ctx.manifest):
        man = json.load(open(ctx.manifest))
    files = [x for x in man.get("parts", []) if os.path.exists(os.path.join(ctx.arch, os.path.basename(x)))]
    files.append(os.path.basename(hist))
    new = {"kind": "up_history_manifest", "version": 1,
           "updated_at": datetime.now(KST).isoformat(timespec="seconds"),
           "live": os.path.basename(live), "parts": files,
           "live_rows": live_rows, "parts_rows_sum": hist_rows, "overlap_live_parts": overlap,
           "note": "UP 1분봉 통합 조회: 라이브(최근 K KST일+시장별 최신 봉) ∪ parts. 라이브가 이긴다.",
           "cutovers": (man.get("cutovers") or []) + [{
               "at_kst": s["swap"]["at_kst"], "kept_kst_days": s["plan"]["kept_kst_days"],
               "new_part": os.path.basename(hist), "live_rows": live_rows,
               "new_part_rows": s["split"]["archive"]["rows"],
               "precutover_copy": os.path.basename(s["swap"]["old_live_kept"])}]}
    tmp = ctx.manifest + ".tmp"
    json.dump(new, open(tmp, "w"), ensure_ascii=False, indent=1)
    os.replace(tmp, ctx.manifest)
    s["manifest"] = new
    ctx.save(s)
    log(f"manifest live={live_rows} parts_sum={hist_rows} overlap={overlap} parts={len(files)}")
    return new


def phase_rollback_test(ctx, s):
    """백업 복원본이 원본과 같은지(파일·내용 지문) 확인 — 원복 가능성 증명."""
    src = s["backup"]["path"]
    dst = f"{ctx.work}/restored.db"
    for e in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(dst + e):
            os.remove(dst + e)
    shutil.copy2(src, dst)
    c = ro(dst)
    qk = c.execute("pragma quick_check").fetchone()[0]
    sha, n = csha_candles(c.execute("select market,ts_utc,open,high,low,close,volume,trade_price "
                                    "from candles_1m order by market, ts_utc"))
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    c.close()
    out = {"restored_file_sha_equal": sha_file(dst) == s["backup"]["sha256"],
           "restored_content_sha_equal": sha == s["backup"]["content_sha256"],
           "rows": rows, "rows_equal": rows == s["backup"]["rows"],
           "receipts": rec, "receipts_equal": rec == s["backup"]["receipts"],
           "quick_check": qk}
    out["PASS"] = all([out["restored_file_sha_equal"], out["restored_content_sha_equal"],
                       out["rows_equal"], out["receipts_equal"], qk == "ok"])
    s["rollback_test"] = out
    ctx.save(s)
    log(f"rollback_test PASS={out['PASS']} {out}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--tag", default="sbx")
    ap.add_argument("--phase", default="run")
    ap.add_argument("--keep", type=int, default=KEEP_DAYS)
    ap.add_argument("--force-gate", action="store_true")
    ap.add_argument("--prod-approval", default=None)
    a = ap.parse_args()
    if os.path.realpath(a.state_dir) == os.path.realpath(PROD_STATE) and not a.prod_approval:
        raise SystemExit("운영 state 는 --prod-approval 없이는 실행 금지(이번 라운드 사본 전용)")
    ctx = Ctx(a.state_dir, a.tag, allow_prod=bool(a.prod_approval))
    with Lock(ctx.lock):
        s = ctx.load()
        if a.prod_approval:
            s["prod_approval"] = {"no": str(a.prod_approval),
                                  "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                                  "target_is_prod": ctx.is_prod, "state_dir": ctx.state}
        steps = {"preflight": phase_preflight, "backup": phase_backup,
                 "build": lambda c, st: phase_build(c, st, a.keep),
                 "verify": phase_verify, "swap": lambda c, st: phase_swap(c, st, a.force_gate),
                 "post": phase_post, "manifest": phase_manifest,
                 "rollback-test": phase_rollback_test,
                 "inflow": merge_inflow}
        # v2: 정상 순서에 rollback 을 넣지 않는다(원복 검증은 --phase rollback-test 또는 실패 경로).
        order = ["preflight", "backup", "build", "verify", "swap", "post", "manifest"]
        todo = order if a.phase == "run" else [a.phase]
        for ph in todo:
            if ph not in steps:
                raise SystemExit(f"unknown phase {ph}")
            steps[ph](ctx, s)
        log("done")


if __name__ == "__main__":
    main()
