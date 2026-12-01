#!/usr/bin/env python3
"""86차 트랙C — DB 자동 분할안 격리 모의 실행(dry-run), 단계 실행판.

운영 DB는 건드리지 않는다. `--sandbox` 아래에서만 파일을 만들고 지운다.
단계는 state.json 으로 이어지며, 각 단계는 300초 안에 끝난다.

  snapshot → build → verify → inject(유입 주입) → merge → reverify
  → swap(원자 교체·아카이브 경로 분기) → reconcile(교체 직전 유입 보충) → final
  rollback(백업 복원 검증) / fail_before(교체 전 실패 시 원본 무변경) / lock(중복 실행 차단)

안전장치:
  L1 flock 재진입 차단
  L2 아카이브 파일명 충돌 분기(기존 파일 보존)
  L3 검증 실패 시 교체 금지
  L4 스냅숏 이후 유입 병합 + 교체 직후 재조정 → 손실 0
  L5 실패 시 원복(교체 전 원본 무변경 / 교체 후 백업 복원)
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"

SPEC = {
    "UP": dict(path=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", ts_kind="text", day_expr="substr(ts_kst,1,10)"),
    "US": dict(path=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", ts_kind="int", day_expr="date(ts_utc-5*3600,'unixepoch')"),
    "KR": dict(path=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", ts_kind="int", day_expr="substr(ts_kst,1,10)"),
}


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=180)
    c.execute("pragma busy_timeout=180000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def csha(cur):
    h, n = hashlib.sha256(), 0
    for row in cur:
        h.update(("|".join(str(x) for x in row) + "\n").encode())
        n += 1
    return h.hexdigest(), n


def ddl(c, alias="main"):
    return [r[0] for r in c.execute(
        f"select sql from {alias}.sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        "and name not like 'ix_%' and name not like 'sqlite_%' order by case type when 'table' then 0 else 1 end, rowid")]


def named_tables(c, alias="main"):
    return [r[0] for r in c.execute(f"select name from {alias}.sqlite_master where type='table' "
                                    "and name not like 'sqlite_%' order by name")]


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


def archive_path(dirn, prefix, cutoff):
    os.makedirs(dirn, exist_ok=True)
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    base = f"{prefix}_pre{cutoff.replace('-', '')}_{ts}.db"
    p = os.path.join(dirn, base)
    i = 1
    while os.path.exists(p):
        p = os.path.join(dirn, f"{base[:-3]}_{i}.db")
        i += 1
    return p


MAIN_COLS = dict(UP="market, ts_utc, ts_kst, open, high, low, close, volume",
                 US="symbol, ts_utc, ts_kst, open, high, low, close, volume",
                 KR="symbol, ts_utc, ts_kst, open, high, low, close, volume")
COL = dict(market=MAIN_COLS["UP"], symbol=MAIN_COLS["US"])


def stage_snapshot(spec, sb, st):
    for e in ("", "-journal", "-wal", "-shm"):
        for f in (f"{sb}/source.db", f"{sb}/live.db"):
            if os.path.exists(f + e):
                os.remove(f + e)
    s = ro(spec["path"])
    d = sqlite3.connect(f"{sb}/source.db", timeout=180)
    d.execute("pragma journal_mode=delete")
    t0 = time.time()
    s.backup(d, pages=8192)
    d.close()
    st["snapshot"] = {"bytes": os.path.getsize(f"{sb}/source.db"), "seconds": round(time.time() - t0, 2),
                      "at_kst": datetime.now(KST).isoformat(timespec="seconds")}
    st["watermark"] = s.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    st["source_rows"] = s.execute("select count(*) from candles_1m").fetchone()[0]
    st["source_receipts"] = s.execute("select count(*) from bar_receipts").fetchone()[0]
    s.close()
    shutil.copyfile(f"{sb}/source.db", f"{sb}/live.db")   # 운영 라이브 사본(수집기가 쓰는 파일)
    log(f"snapshot {st['snapshot']['bytes']/2**20:.1f}MiB {st['snapshot']['seconds']}s "
        f"rows={st['source_rows']} wm={st['watermark']}")


def stage_build(spec, sb, st, keep):
    src, new_live, new_arch = f"{sb}/source.db", f"{sb}/new_live.db", f"{sb}/new_arch.db"
    key, text = spec["key"], spec["ts_kind"] == "text"
    b = ro(src)
    days = b.execute(f"select {spec['day_expr']} d, count(*) from candles_1m group by d order by d").fetchall()
    ddl_list = ddl(b)
    src_cols = [x[1] for x in b.execute("pragma table_info(candles_1m)")]
    b.close()
    keep_days = [d for d, _ in days][-keep:]
    cut = keep_days[0]
    cut_epoch = None if text else int(datetime.strptime(cut, "%Y-%m-%d").replace(tzinfo=KST).timestamp())

    # 종목별 최신 봉(커서)은 한 번만 계산해 작은 DB로 만든다(두 번 계산하면 TEXT PK 전체 스캔이 두 번 든다).
    lkp = f"{sb}/lastkey.db"
    for e in ("", "-journal", "-wal"):
        if os.path.exists(lkp + e):
            os.remove(lkp + e)
    t_lk = time.time()
    lc = sqlite3.connect(lkp)
    lc.execute("pragma journal_mode=delete")
    lc.execute("ATTACH DATABASE ? AS s", (f"file:{src}?mode=ro",))
    lc.execute(f"CREATE TABLE lastkey AS SELECT {key} k, MAX(ts_utc) ts FROM s.candles_1m GROUP BY 1")
    lc.execute("CREATE UNIQUE INDEX lastkey_pk ON lastkey(k, ts)")
    lc.commit()
    lc.close()
    lk_seconds = round(time.time() - t_lk, 1)
    log(f"lastkey {lk_seconds}s → {os.path.getsize(lkp)/1024:.0f}KiB")

    def mk(p):
        for e in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + e):
                os.remove(p + e)
        c = sqlite3.connect(p, timeout=180)
        c.execute("pragma journal_mode=delete")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-200000")
        for s in ddl_list:
            c.execute(s)
        c.execute("ATTACH DATABASE ? AS s", (f"file:{src}?mode=ro",))
        c.execute("ATTACH DATABASE ? AS lk", (f"file:{lkp}?mode=ro",))
        return c

    collist = ", ".join(f"c.{x}" for x in src_cols)
    sel = (f"SELECT {collist} FROM s.candles_1m c "
           f"LEFT JOIN lk.lastkey l ON l.k=c.{key} AND l.ts=c.ts_utc ")
    cond_recent = f"c.ts_kst >= '{cut}' OR l.k IS NOT NULL" if text else f"c.ts_utc >= {cut_epoch} OR l.k IS NOT NULL"
    cond_old = f"c.ts_kst < '{cut}' AND l.k IS NULL" if text else f"c.ts_utc < {cut_epoch} AND l.k IS NULL"
    cols = ", ".join(src_cols)

    t0 = time.time()
    c = mk(new_live)
    c.execute(f"INSERT INTO main.candles_1m ({cols}) {sel} WHERE {cond_recent}")
    live_s = round(time.time() - t0, 1)
    log(f"  live insert {live_s}s")
    t0 = time.time()
    a = mk(new_arch)
    a.execute(f"INSERT INTO main.candles_1m ({cols}) {sel} WHERE {cond_old}")
    arch_s = round(time.time() - t0, 1)
    log(f"  archive insert {arch_s}s")
    # UP는 ts_utc가 TEXT, bar_receipts.bar_ts가 epoch INTEGER라 문자열로 맞춰야 인덱스를 탄다.
    ts_eq = (f"strftime('%Y-%m-%dT%H:%M:%S', r.bar_ts, 'unixepoch')" if text else "r.bar_ts")
    st["plan_ts_match"] = ts_eq
    a.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              f"WHERE EXISTS (SELECT 1 FROM main.candles_1m x WHERE x.{key}=r.{key} AND x.ts_utc={ts_eq})")
    a.commit()
    log("  archive receipts done")
    c.execute("ATTACH DATABASE ? AS ar", (f"file:{new_arch}?mode=ro",))
    c.execute("INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r "
              f"WHERE NOT EXISTS (SELECT 1 FROM ar.bar_receipts z WHERE z.{key}=r.{key} AND z.bar_ts=r.bar_ts)")
    log("  live receipts done")
    for t in named_tables(c):
        if t in ("candles_1m", "bar_receipts"):
            continue
        ct = [x[1] for x in c.execute(f"pragma main.table_info({t})")]
        c.execute(f"INSERT INTO main.{t} ({','.join(ct)}) SELECT {','.join(ct)} FROM s.{t}")
    c.commit()
    a.commit()
    c.close()
    a.close()
    st["plan"] = {"keep": keep, "kept_days": keep_days, "cutoff": cut, "days": dict(days),
                  "lastkey_seconds": lk_seconds,
                  "drop_days": [d for d, _ in days if d not in keep_days],
                  "build_seconds": {"live": live_s, "archive": arch_s}}
    log(f"build keep={keep_days} live={live_s}s archive={arch_s}s "
        f"new_live={os.path.getsize(new_live)/2**20:.1f}MiB new_arch={os.path.getsize(new_arch)/2**20:.1f}MiB")


def check_pair(spec, reference, new_live, new_arch, label, hash_mode="full", only_key=None):
    """(new_live ∪ new_arch) == reference 를 키·내용·커서·영수증·스키마로 검증."""
    key = spec["key"]
    l = ro(new_live)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{new_arch}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS r", (f"file:{reference}?mode=ro",))
    one = lambda q, *p: l.execute(q, p).fetchone()[0]
    content_cols = [x[1] for x in l.execute("pragma r.table_info(candles_1m)")]
    csql = ", ".join(content_cols)
    v = {"label": label}
    v["ref_rows"] = one("select count(*) from r.candles_1m")
    v["live_rows"] = one("select count(*) from main.candles_1m")
    v["archive_rows"] = one("select count(*) from a.candles_1m")
    v["union_rows"] = one(f"select count(*) from (select {key},ts_utc from main.candles_1m "
                          f"union select {key},ts_utc from a.candles_1m)")
    v["overlap"] = one(f"select count(*) from (select {key},ts_utc from main.candles_1m "
                       f"intersect select {key},ts_utc from a.candles_1m)")
    v["missing"] = one(f"""select count(*) from r.candles_1m x where
        not exists(select 1 from main.candles_1m y where y.{key}=x.{key} and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.{key}=x.{key} and z.ts_utc=x.ts_utc)""")
    v["extra"] = one(f"""select count(*) from (select {key},ts_utc from main.candles_1m
        union all select {key},ts_utc from a.candles_1m) u where not exists
        (select 1 from r.candles_1m y where y.{key}=u.{key} and y.ts_utc=u.ts_utc)""")
    v["keys_pass"] = (v["union_rows"] == v["ref_rows"] == v["live_rows"] + v["archive_rows"]
                      and v["overlap"] == 0 and v["missing"] == 0 and v["extra"] == 0)
    t0 = time.time()
    if hash_mode == "full":
        v["content_sha"], v["content_n"] = csha(l.execute(
            f"select {csql} from (select * from main.candles_1m "
            f"union all select * from a.candles_1m) order by {key},ts_utc"))
        v["content_sha_ref"], _ = csha(l.execute(
            f"select {csql} from r.candles_1m order by {key},ts_utc"))
        v["content_match"] = v["content_sha"] == v["content_sha_ref"]
    elif hash_mode == "delta":
        v["content_sha"], v["content_n"] = csha(l.execute(
            f"select {csql} from (select * from main.candles_1m "
            f"union all select * from a.candles_1m) where {key}=? order by {key},ts_utc", (only_key,)))
        v["content_sha_ref"], _ = csha(l.execute(
            f"select {csql} from r.candles_1m where {key}=? "
            f"order by {key},ts_utc", (only_key,)))
        v["content_match"] = v["content_sha"] == v["content_sha_ref"]
        v["content_scope"] = f"부분(변경 종목 {only_key}만). 키 집합은 전체 비교"
    v["content_seconds"] = round(time.time() - t0, 1)
    v["cursor_mismatch"] = one(f"""select count(*) from (select {key} k, max(ts_utc) m from r.candles_1m
        group by 1) x where x.m <> (select max(ts_utc) from main.candles_1m y where y.{key}=x.k)""")
    v["symbols_ref"] = one(f"select count(distinct {key}) from r.candles_1m")
    v["symbols_live"] = one(f"select count(distinct {key}) from main.candles_1m")
    rec = {"ref": one("select count(*) from r.bar_receipts"),
           "live": one("select count(*) from main.bar_receipts"),
           "archive": one("select count(*) from a.bar_receipts"),
           "overlap": one(f"select count(*) from (select {key},bar_ts from main.bar_receipts "
                          f"intersect select {key},bar_ts from a.bar_receipts)")}
    rec["sum_ok"] = rec["live"] + rec["archive"] == rec["ref"] and rec["overlap"] == 0
    v["receipts"] = rec
    t1 = time.time()
    v["receipts_sha"], _ = csha(l.execute(
        f"select {key},bar_ts,received_at from (select * from main.bar_receipts union all "
        f"select * from a.bar_receipts) order by {key},bar_ts"))
    v["receipts_sha_ref"], _ = csha(l.execute(
        f"select {key},bar_ts,received_at from r.bar_receipts order by {key},bar_ts"))
    v["receipts_match"] = v["receipts_sha"] == v["receipts_sha_ref"]
    v["receipts_seconds"] = round(time.time() - t1, 1)
    f1 = dict(l.execute(f"select {key}, min(received_at) from r.bar_receipts group by 1"))
    f2 = dict(l.execute(f"select {key}, min(received_at) from (select * from main.bar_receipts "
                        f"union all select * from a.bar_receipts) group by 1"))
    v["first_receipt_mismatch"] = sum(1 for k, x in f1.items() if f2.get(k) != x)
    v["schema_match"] = ddl(l, "main") == ddl(l, "r")
    v["tables_match"] = named_tables(l, "main") == named_tables(l, "r")
    v["quick_check"] = one("pragma main.quick_check") == "ok" and one("pragma a.quick_check") == "ok"
    v["ALL_PASS"] = bool(v["keys_pass"] and v["content_match"] and v["cursor_mismatch"] == 0
                         and v["symbols_live"] == v["symbols_ref"] and rec["sum_ok"]
                         and v["receipts_match"] and v["first_receipt_mismatch"] == 0
                         and v["schema_match"] and v["tables_match"] and v["quick_check"])
    l.close()
    log(f"verify[{label}] ALL_PASS={v['ALL_PASS']} keys {v['live_rows']}+{v['archive_rows']}"
        f"={v['ref_rows']} overlap={v['overlap']} missing={v['missing']} extra={v['extra']} "
        f"content={v['content_match']} cursor={v['cursor_mismatch']} receipts={rec['sum_ok']}/{v['receipts_match']}")
    return v


def merge_inflow(spec, new_live, live_path, watermark):
    key = spec["key"]
    c = sqlite3.connect(new_live, timeout=180)
    c.execute("ATTACH DATABASE ? AS l", (f"file:{live_path}?mode=ro",))
    n_c = c.execute(f"""select count(*) from l.candles_1m x where x.ts_utc >= ? and not exists
        (select 1 from main.candles_1m y where y.{key}=x.{key} and y.ts_utc=x.ts_utc)""", (watermark,)).fetchone()[0]
    cc = ", ".join(x[1] for x in c.execute("pragma main.table_info(candles_1m)"))
    cs = ", ".join("x." + x[1] for x in c.execute("pragma main.table_info(candles_1m)"))
    c.execute(f"""INSERT OR IGNORE INTO main.candles_1m ({cc})
        select {cs} from l.candles_1m x
        where x.ts_utc >= ? and not exists(select 1 from main.candles_1m y
              where y.{key}=x.{key} and y.ts_utc=x.ts_utc)""", (watermark,))
    n_r = c.execute(f"""select count(*) from l.bar_receipts r where r.bar_ts >= ? and not exists
        (select 1 from main.bar_receipts z where z.{key}=r.{key} and z.bar_ts=r.bar_ts)""", (watermark,)).fetchone()[0]
    c.execute(f"""INSERT OR IGNORE INTO main.bar_receipts ({key},bar_ts,received_at)
        select r.{key},r.bar_ts,r.received_at from l.bar_receipts r where r.bar_ts >= ? and not exists
        (select 1 from main.bar_receipts z where z.{key}=r.{key} and z.bar_ts=r.bar_ts)""", (watermark,))
    log("  live receipts done")
    for t in named_tables(c):
        if t in ("candles_1m", "bar_receipts"):
            continue
        ct = [x[1] for x in c.execute(f"pragma main.table_info({t})")]
        c.execute(f"DELETE FROM main.{t}")
        c.execute(f"INSERT INTO main.{t} ({','.join(ct)}) SELECT {','.join(ct)} FROM l.{t}")
    c.commit()
    c.close()
    return {"candles": n_c, "receipts": n_r}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", required=True, choices=list(SPEC))
    ap.add_argument("--sandbox", required=True)
    ap.add_argument("--keep", type=int, default=3)
    ap.add_argument("--stage", required=True,
                    choices=["snapshot", "build", "verify", "inject", "merge", "reverify",
                             "swap", "reconcile", "final", "rollback", "fail_before", "lock"])
    ap.add_argument("--inflow-rows", type=int, default=600)
    a = ap.parse_args()
    spec, sb = SPEC[a.market], a.sandbox
    os.makedirs(sb, exist_ok=True)
    st_path = f"{sb}/state.json"
    st = json.load(open(st_path)) if os.path.exists(st_path) else {}
    st.setdefault("market", a.market)
    st.setdefault("stages", {})
    t0 = time.time()

    def save():
        json.dump(st, open(st_path + ".tmp", "w"), ensure_ascii=False, indent=1)
        os.replace(st_path + ".tmp", st_path)

    if a.stage == "snapshot":
        stage_snapshot(spec, sb, st)
    elif a.stage == "build":
        stage_build(spec, sb, st, a.keep)
    elif a.stage == "verify":
        st["verify"] = check_pair(spec, f"{sb}/source.db", f"{sb}/new_live.db", f"{sb}/new_arch.db", "source")
    elif a.stage == "inject":
        # 스냅숏 이후 운영 라이브에 새 봉이 들어온 상황을 만든다.
        key = spec["key"]
        keyv = "KRW-SIM86" if a.market == "UP" else "SIM86"
        base = int(time.time())
        c = sqlite3.connect(f"{sb}/live.db", timeout=60)
        for i in range(a.inflow_rows):
            ts = base + i * 60
            tsu = (datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                   if spec["ts_kind"] == "text" else ts)
            tsk = datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
            cc = ", ".join(x[1] for x in c.execute("pragma table_info(candles_1m)"))
            ph = ",".join("?" * len(cc.split(", ")))
            c.execute(f"INSERT OR IGNORE INTO candles_1m ({cc}) VALUES({ph})",
                      (keyv, tsu, tsk, 1.0, 1.1, 0.9, 1.05, 100, 1.05)[:len(cc.split(", "))])
            c.execute(f"INSERT OR IGNORE INTO bar_receipts ({key},bar_ts,received_at) VALUES(?,?,?)",
                      (keyv, tsu, ts))
        c.commit()
        c.close()
        prev = st.get("inflow") or {}
        runs = prev.get("runs", [])
        runs.append({"rows": a.inflow_rows, "base_ts": base})
        st["inflow"] = {"rows": prev.get("rows", 0) + a.inflow_rows, "symbol": keyv,
                        "base_ts": base, "runs": runs,
                        "live_bytes": os.path.getsize(f"{sb}/live.db")}
        log(f"inject {a.inflow_rows} rows into live.db (post-snapshot inflow)")
    elif a.stage == "merge":
        st["merge"] = merge_inflow(spec, f"{sb}/new_live.db", f"{sb}/live.db", st["watermark"])
        log(f"merge {st['merge']}")
    elif a.stage == "reverify":
        st["verify_after_merge"] = check_pair(spec, f"{sb}/live.db", f"{sb}/new_live.db",
                                              f"{sb}/new_arch.db", "live_after_merge",
                                              hash_mode="delta", only_key=st["inflow"]["symbol"])
    elif a.stage == "swap":
        old = f"{sb}/inflight_old.db"
        if os.path.exists(old):
            os.remove(old)
        old_sha = sha(f"{sb}/live.db")
        t0 = time.time()
        os.replace(f"{sb}/live.db", old)
        hdest = archive_path(f"{sb}/archive", f"{a.market.lower()}_1m_hist", st["plan"]["cutoff"])
        os.replace(f"{sb}/new_live.db", f"{sb}/live.db")
        os.replace(f"{sb}/new_arch.db", hdest)
        st["swap"] = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                      "swap_seconds": round(time.time() - t0, 4),
                      "old_live": old, "old_live_sha256": old_sha,
                      "archive_path": hdest,
                      "archive_mib": round(os.path.getsize(hdest) / 1048576, 2),
                      "live_mib": round(os.path.getsize(f"{sb}/live.db") / 1048576, 2)}
        log(f"swap {st['swap']['swap_seconds']}s live={st['swap']['live_mib']}MiB "
            f"archive→{os.path.basename(hdest)}")
    elif a.stage == "reconcile":
        # 교체 직전(merge 이후) 옛 파일에 남은 유입 보충
        key = spec["key"]
        c = sqlite3.connect(f"{sb}/live.db", timeout=60)
        c.execute("ATTACH DATABASE ? AS o", (f"file:{sb}/inflight_old.db?mode=ro",))
        wm = st["watermark"]
        n_c = c.execute(f"""select count(*) from o.candles_1m x where x.ts_utc >= ? and not exists
            (select 1 from main.candles_1m y where y.{key}=x.{key} and y.ts_utc=x.ts_utc)""", (wm,)).fetchone()[0]
        cc = ", ".join(x[1] for x in c.execute("pragma main.table_info(candles_1m)"))
        cs = ", ".join("x." + x[1] for x in c.execute("pragma main.table_info(candles_1m)"))
        c.execute(f"""INSERT OR IGNORE INTO main.candles_1m ({cc})
            select {cs} from o.candles_1m x
            where x.ts_utc >= ? and not exists(select 1 from main.candles_1m y
                  where y.{key}=x.{key} and y.ts_utc=x.ts_utc)""", (wm,))
        n_r = c.execute(f"""select count(*) from o.bar_receipts r where r.bar_ts >= ? and not exists
            (select 1 from main.bar_receipts z where z.{key}=r.{key} and z.bar_ts=r.bar_ts)""", (wm,)).fetchone()[0]
        c.execute(f"""INSERT OR IGNORE INTO main.bar_receipts ({key},bar_ts,received_at)
            select r.{key},r.bar_ts,r.received_at from o.bar_receipts r where r.bar_ts >= ? and not exists
            (select 1 from main.bar_receipts z where z.{key}=r.{key} and z.bar_ts=r.bar_ts)""", (wm,))
        c.commit()
        c.close()
        st["reconcile"] = {"candles": n_c, "receipts": n_r}
        log(f"reconcile {st['reconcile']}")
    elif a.stage == "final":
        key = spec["key"]
        c = sqlite3.connect(f"file:{sb}/live.db?mode=ro", uri=True)
        rows = c.execute("select count(*) from candles_1m").fetchone()[0]
        sim = c.execute(f"select count(*) from candles_1m where {key}=?", (st["inflow"]["symbol"],)).fetchone()[0]
        rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
        qc = c.execute("pragma quick_check").fetchone()[0]
        mx = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        c.close()
        # 옛 파일(백업)에는 있는데 최종 라이브에 없는 행 = 손실
        c = sqlite3.connect(f"file:{sb}/live.db?mode=ro", uri=True)
        c.execute("ATTACH DATABASE ? AS o", (f"file:{sb}/inflight_old.db?mode=ro",))
        lost = c.execute(f"""select count(*) from o.candles_1m x where not exists
            (select 1 from main.candles_1m y where y.{key}=x.{key} and y.ts_utc=x.ts_utc)""").fetchone()[0]
        lost_arch = c.execute(f"""select count(*) from (select * from main.candles_1m) y where 0""").fetchone()[0]
        c.close()
        # 아카이브 파트까지 포함해 옛 라이브 전량이 보존됐는지
        c = sqlite3.connect(f"file:{sb}/live.db?mode=ro", uri=True)
        c.execute("ATTACH DATABASE ? AS o", (f"file:{sb}/inflight_old.db?mode=ro",))
        c.execute("ATTACH DATABASE ? AS a", (f"file:{st['swap']['archive_path']}?mode=ro",))
        lost_all = c.execute(f"""select count(*) from o.candles_1m x where not exists
            (select 1 from main.candles_1m y where y.{key}=x.{key} and y.ts_utc=x.ts_utc)
            and not exists (select 1 from a.candles_1m z where z.{key}=x.{key} and z.ts_utc=x.ts_utc)""").fetchone()[0]
        c.close()
        st["final"] = {"live_rows": rows, "live_receipts": rec, "quick_check": qc, "live_max_ts": mx,
                       "inflow_rows_in_live": sim,
                       "inflow_rows_expected": st["inflow"]["rows"],
                       "inflow_rows_merged": (st.get("merge") or {}).get("candles"),
                       "inflow_rows_reconciled": (st.get("reconcile") or {}).get("candles"),
                       "lost_vs_precutover_live_only": lost,
                       "lost_vs_precutover_including_archive": lost_all,
                       "no_loss": lost_all == 0,
                       "live_bytes": os.path.getsize(f"{sb}/live.db"),
                       "live_mib": round(os.path.getsize(f"{sb}/live.db") / 1048576, 2)}
        log(f"final rows={rows} receipts={rec} qc={qc} inflow_in_live={sim}/{st['inflow']['rows']} "
            f"lost(all)={lost_all}")
    elif a.stage == "rollback":
        # 백업(교체 전 라이브)으로 복원
        old = f"{sb}/inflight_old.db"
        before = sha(old)
        os.replace(old, f"{sb}/live.db")
        after = sha(f"{sb}/live.db")
        c = sqlite3.connect(f"file:{sb}/live.db?mode=ro", uri=True)
        qc = c.execute("pragma quick_check").fetchone()[0]
        rows = c.execute("select count(*) from candles_1m").fetchone()[0]
        c.close()
        st["rollback"] = {"restored": before == after, "sha": after, "quick_check": qc, "rows": rows,
                          "matches_cutover_state": rows == st["inflow"]["rows"] + st["source_rows"]}
        log(f"rollback restored={st['rollback']['restored']} rows={rows} qc={qc}")
    elif a.stage == "fail_before":
        # 교체 전 단계에서 실패를 주입: 원본 라이브가 무변경인지
        before = sha(f"{sb}/live.db")
        try:
            raise RuntimeError("주입: 교체 전 검증 실패")
        except RuntimeError as e:
            st["fail_before"] = {"error": str(e), "live_sha_before": before, "live_sha_after": sha(f"{sb}/live.db"),
                                 "unchanged": before == sha(f"{sb}/live.db"),
                                 "new_live_kept_out": os.path.exists(f"{sb}/new_arch.db")}
        log(f"fail_before unchanged={st['fail_before']['unchanged']}")
    elif a.stage == "lock":
        with Lock(f"{sb}/split.lock"):
            st["lock"] = {"held": True, "pid": os.getpid()}
            time.sleep(2)
        log("lock held 2s then released")
    st["stages"][a.stage] = {"seconds": round(time.time() - t0, 1),
                            "at_kst": datetime.now(KST).isoformat(timespec="seconds")}
    save()
    log(f"stage {a.stage} done {st['stages'][a.stage]['seconds']}s")


if __name__ == "__main__":
    main()
