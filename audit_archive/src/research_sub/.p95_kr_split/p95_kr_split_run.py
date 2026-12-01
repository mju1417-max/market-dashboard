#!/usr/bin/env python3
"""제95차 트랙A — KR 1분봉 DB 절체(장마감 후). snap → build → verify → replace → manifest → post.

사용
    python3 research/.p95_kr_split/p95_kr_split_run.py all          # 실행(장외 창에서만)
    python3 research/.p95_kr_split/p95_kr_split_run.py snap         # 사전 스냅숏만
    ALLOW_MARKET=1 ... all                                          # 장중 강제(비권장)


경계
  · 운영 kr_1m.db 는 스냅숏·대조에서만 읽는다(mode=ro). 쓰기는 마지막 os.replace 2회뿐.
  · 절체 전 원본 바이트는 state/archive/kr_1m_precutover_<ts>.db 로 그대로 보존한다.
  · 08:30 KST 를 넘기면(개장 전 창 종료) 아무것도 바꾸지 않고 중단한다.
"""
from __future__ import annotations
import hashlib, json, os, sqlite3, sys, time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
DB = f"{ACT}/kr_1m.db"
ARCH = f"{ACT}/archive"
FULL = f"{ARCH}/kr_1m_full_20261110_20261123.db"
W = f"{ROOT}/research/.p95_kr_split/work"
STATE = f"{W}/state.json"
KEEP_SESSIONS = int(os.environ.get("KEEP_SESSIONS","3"))
DEADLINE = os.environ.get("P95_DEADLINE", "2026-11-28T08:30:00+09:00")
MANIFEST = f"{ARCH}/kr_history_manifest.json"
ALLOW_MARKET = os.environ.get("ALLOW_MARKET") == "1"


def in_market_window(now=None):
    """KR 정규장(09:00~15:35) 안이면 True. 장외에만 교체한다."""
    now = now or datetime.now(KST)
    hm = now.hour * 60 + now.minute
    return 9 * 60 <= hm <= 15 * 60 + 35
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(W, exist_ok=True)


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=120)
    c.execute("pragma busy_timeout=120000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def csha(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, v in cur:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def load():
    return json.load(open(STATE))


def save(s):
    tmp = STATE + ".tmp"
    json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


def ddl_of(c):
    return [r[0] for r in c.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]


def preflight(s):
    st = os.stat(DB)
    live = ro(DB)
    d = {
        "now_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
        "journal": os.path.exists(DB + "-journal"), "wal": os.path.exists(DB + "-wal"),
        "shm": os.path.exists(DB + "-shm"),
        "journal_mode": live.execute("pragma journal_mode").fetchone()[0],
        "quick_check": live.execute("pragma quick_check").fetchone()[0],
        "rows": live.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": live.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": live.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": live.execute("select count(*) from fetch_log").fetchone()[0],
        "min_kst": live.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_kst": live.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "in_market_hours": in_market_window(),
    }
    live.close()
    try:
        _c2 = ro(DB)
        d["max_rowid"] = int(_c2.execute("SELECT COALESCE(MAX(rowid),0) FROM candles_1m").fetchone()[0])
        _c2.close()
    except sqlite3.Error:
        d["max_rowid"] = None
    d["sha256"] = sha(DB)
    d["within_deadline"] = datetime.now(KST) < datetime.fromisoformat(DEADLINE)
    d["gate_pass"] = (not d["journal"] and not d["wal"] and d["quick_check"] == "ok"
                      and d["within_deadline"] and (ALLOW_MARKET or not d["in_market_hours"]))
    s["preflight"] = d
    save(s)
    log(f"preflight {d['mib']}MiB journal={d['journal']} wal={d['wal']} quick={d['quick_check']} "
        f"마지막쓰기={d['mtime_kst']} gate={d['gate_pass']}")
    return d


def snap(s):
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    full = f"{W}/kr_snapshot_{ts}.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(full + ext):
            os.remove(full + ext)
    src = ro(DB)
    t0 = time.time()
    d = sqlite3.connect(full)
    src.backup(d, pages=4096)
    d.execute("pragma journal_mode=delete")
    d.close()
    src.close()
    sec = round(time.time() - t0, 2)
    c = ro(full)
    r = c.execute("select count(*) from candles_1m").fetchone()[0]
    sy = c.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    rc = c.execute("select count(*) from bar_receipts").fetchone()[0]
    q = c.execute("pragma quick_check").fetchone()[0]
    t0 = time.time()
    fp, n = csha(c.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m order by symbol,ts_utc"))
    fps = round(time.time() - t0, 1)
    s["snapshot"] = {"path": full, "seconds": sec, "bytes": os.path.getsize(full),
                     "mib": round(os.path.getsize(full) / 1048576, 2), "rows": r, "symbols": sy,
                     "receipts": rc, "quick_check": q, "fingerprint": fp, "fp_seconds": fps,
                     "sha256": sha(full),
                     "live_mtime_after_snap": datetime.fromtimestamp(os.stat(DB).st_mtime, KST).isoformat(timespec="seconds")}
    s["snapshot"]["ddl"] = ddl_of(c)
    c.close()
    save(s)
    log(f"snap {s['snapshot']['mib']}MiB {sec}s rows={r} receipts={rc} fp={fp[:12]} ({fps}s)")


def build(s, only=None):
    sn = s["snapshot"]["path"]
    b = ro(sn)
    dates = [r[0] for r in b.execute("select distinct date(ts_utc+32400,'unixepoch') d from candles_1m order by d")]
    keep = dates[-KEEP_SESSIONS:]
    cut = int(datetime.strptime(keep[0], "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    s["plan"] = {"kept_kst_dates": keep, "cutoff_kst_epoch": cut,
                 "cutoff_kst": datetime.fromtimestamp(cut, KST).isoformat(),
                 "dropped_dates": [d for d in dates if d not in keep],
                 "keep_sessions": KEEP_SESSIONS, "sessions": dates}
    ddl = s["snapshot"]["ddl"]
    lv = f"{W}/live_new.db"
    hi = f"{W}/hist_new.db"
    for p in (lv, hi):
        for ext in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + ext):
                os.remove(p + ext)

    def mk(p):
        c = sqlite3.connect(p)
        c.execute("pragma journal_mode=delete")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-200000")
        for d in ddl:
            c.execute(d)
        return c

    # live: 최근 3세션 + 종목별 최신 봉(수집 커서 보존)
    if only in (None,'hist'):
        s.setdefault('plan', s.get('plan') or {})
    t0 = time.time()
    c = mk(lv)
    c.execute("ATTACH DATABASE ? AS s", (f"file:{sn}?mode=ro",))
    c.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    c.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    c.execute("""INSERT INTO main.candles_1m
                 SELECT c2.symbol,c2.ts_utc,c2.ts_kst,c2.open,c2.high,c2.low,c2.close,c2.volume
                   FROM s.candles_1m c2 LEFT JOIN temp.lastkey k
                     ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
                  WHERE c2.ts_utc >= ? OR k.symbol IS NOT NULL""", (cut,))
    c.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
                 JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
    c.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    c.execute("DROP TABLE IF EXISTS temp.lastkey")
    c.commit()
    s["live_new"] = {"path": lv, "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
                     "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                     "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
                     "bytes": os.path.getsize(lv), "mib": round(os.path.getsize(lv) / 1048576, 2),
                     "min_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                     "max_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                     "quick_check": c.execute("pragma quick_check").fetchone()[0],
                     "seconds": round(time.time() - t0, 1)}
    c.close()
    log(f"live_new {s['live_new']['rows']}행 {s['live_new']['mib']}MiB {s['live_new']['seconds']}s")

    # hist: 잘라낸 구간(최근 3세션 이전) — 스냅숏(라이브) 값 우선, 영수증은 기존 아카이브에서 보존
    t0 = time.time()
    h = mk(hi)
    h.execute("ATTACH DATABASE ? AS s", (f"file:{sn}?mode=ro",))
    h.execute("ATTACH DATABASE ? AS a", (f"file:{FULL}?mode=ro",))
    h.execute("ATTACH DATABASE ? AS l", (f"file:{lv}?mode=ro",))
    # live_new 이 종목별 최신 봉으로 이미 들고 있는 키는 hist 에서 뺀다(분할은 서로소).
    h.execute("""INSERT INTO main.candles_1m
                 SELECT * FROM s.candles_1m c WHERE c.ts_utc < ?
                   AND NOT EXISTS (SELECT 1 FROM l.candles_1m x
                                    WHERE x.symbol=c.symbol AND x.ts_utc=c.ts_utc)""", (cut,))
    # 영수증(최초 수신시각)은 기존 아카이브에서 보존, 라이브 스냅숏 영수증이 있으면 그 값이 이긴다.
    h.execute("""INSERT INTO bar_receipts SELECT r.* FROM a.bar_receipts r
                 WHERE EXISTS (SELECT 1 FROM main.candles_1m x
                                WHERE x.symbol=r.symbol AND x.ts_utc=r.bar_ts)""")
    h.execute("""INSERT OR REPLACE INTO bar_receipts SELECT r.* FROM s.bar_receipts r
                 WHERE EXISTS (SELECT 1 FROM main.candles_1m x
                                WHERE x.symbol=r.symbol AND x.ts_utc=r.bar_ts)""")
    h.commit()
    s["hist_new"] = {"path": hi, "rows": h.execute("select count(*) from candles_1m").fetchone()[0],
                     "symbols": h.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                     "receipts": h.execute("select count(*) from bar_receipts").fetchone()[0],
                     "bytes": os.path.getsize(hi), "mib": round(os.path.getsize(hi) / 1048576, 2),
                     "min_kst": h.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                     "max_kst": h.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                     "quick_check": h.execute("pragma quick_check").fetchone()[0],
                     "seconds": round(time.time() - t0, 1)}
    h.close()
    save(s)
    log(f"hist_new {s['hist_new']['rows']}행 {s['hist_new']['mib']}MiB {s['hist_new']['seconds']}s")


def verify(s):
    sn = s["snapshot"]["path"]
    lv = s["live_new"]["path"]
    hi = s["hist_new"]["path"]
    v = {}
    a = ro(sn)
    a.execute("ATTACH DATABASE ? AS l", (f"file:{lv}?mode=ro",))
    a.execute("ATTACH DATABASE ? AS h", (f"file:{hi}?mode=ro",))
    # 1) 키 보존: live_new ∪ hist_new = snapshot
    v["snap_keys"] = a.execute("select count(*) from main.candles_1m").fetchone()[0]
    v["split_keys"] = a.execute("select count(*) from l.candles_1m").fetchone()[0] + \
                      a.execute("select count(*) from h.candles_1m").fetchone()[0]
    v["overlap_live_hist"] = a.execute(
        "select count(*) from l.candles_1m x join h.candles_1m y on y.symbol=x.symbol and y.ts_utc=x.ts_utc").fetchone()[0]
    v["missing_in_split"] = a.execute("""select count(*) from main.candles_1m m
        where not exists(select 1 from l.candles_1m x where x.symbol=m.symbol and x.ts_utc=m.ts_utc)
          and not exists(select 1 from h.candles_1m y where y.symbol=m.symbol and y.ts_utc=m.ts_utc)""").fetchone()[0]
    v["extra_in_split"] = a.execute("""select count(*) from l.candles_1m x
        where not exists(select 1 from main.candles_1m m where m.symbol=x.symbol and m.ts_utc=x.ts_utc)""").fetchone()[0] + \
        a.execute("""select count(*) from h.candles_1m y
        where not exists(select 1 from main.candles_1m m where m.symbol=y.symbol and m.ts_utc=y.ts_utc)""").fetchone()[0]
    # 2) 내용 지문 일치
    t0 = time.time()
    fp_l, _ = csha(a.execute("select symbol,ts_utc,open,high,low,close,volume from l.candles_1m order by symbol,ts_utc"))
    fp_h, _ = csha(a.execute("select symbol,ts_utc,open,high,low,close,volume from h.candles_1m order by symbol,ts_utc"))
    v["fp_live"], v["fp_hist"], v["fp_seconds"] = fp_l, fp_h, round(time.time() - t0, 1)
    v["fp_snapshot"] = s["snapshot"]["fingerprint"]
    v["fp_equal"] = False  # 아래에서 정렬 병합 지문으로 판정
    # 병합 지문: (symbol,ts) 순 정렬 스트림
    t0 = time.time()
    hh = hashlib.sha256(); n = 0
    for row in a.execute("""select symbol,ts_utc,open,high,low,close,volume from (
              select * from l.candles_1m union all select * from h.candles_1m
            ) order by symbol, ts_utc"""):
        hh.update(f"{row[0]}|{row[1]}|{row[2]:.6f}|{row[3]:.6f}|{row[4]:.6f}|{row[5]:.6f}|{row[6]:.4f}\n".encode())
        n += 1
    v["fp_split_merged"], v["fp_merge_rows"], v["fp_merge_seconds"] = hh.hexdigest(), n, round(time.time() - t0, 1)
    v["fp_equal"] = (v["fp_split_merged"] == v["fp_snapshot"])
    # 3) 종목별 행수 불일치
    v["symbol_count_mismatch"] = a.execute("""select count(*) from (
        select symbol, count(*) c from main.candles_1m group by symbol) s
        left join (select symbol, count(*) c from (
            select * from l.candles_1m union all select * from h.candles_1m) group by symbol) t
        on t.symbol=s.symbol where t.c is null or t.c<>s.c""").fetchone()[0]
    # 4) 종목별 최신 커서(MAX ts_utc)
    v["cursor_mismatch"] = a.execute("""select count(*) from (
        select symbol, max(ts_utc) m from main.candles_1m group by symbol) s
        left join (select symbol, max(ts_utc) m from (
            select * from l.candles_1m union all select * from h.candles_1m) group by symbol) t
        on t.symbol=s.symbol where t.m is null or t.m<>s.m""").fetchone()[0]
    v["symbols_snapshot"] = a.execute("select count(distinct symbol) from main.candles_1m").fetchone()[0]
    v["symbols_split"] = a.execute("select count(distinct symbol) from (select * from l.candles_1m union all select * from h.candles_1m)").fetchone()[0]
    # 5) 영수증(최초 수신시각) 보존
    v["receipts_snapshot"] = a.execute("select count(*) from main.bar_receipts").fetchone()[0]
    v["receipts_live"] = a.execute("select count(*) from l.bar_receipts").fetchone()[0]
    v["receipts_hist"] = a.execute("select count(*) from h.bar_receipts").fetchone()[0]
    v["receipts_split"] = v["receipts_live"] + v["receipts_hist"]
    v["receipt_first_mismatch"] = a.execute("""select count(*) from main.bar_receipts r
        left join (select * from l.bar_receipts union all select * from h.bar_receipts) u
          on u.symbol=r.symbol and u.bar_ts=r.bar_ts
        where u.received_at is not null and u.received_at<>r.received_at""").fetchone()[0]
    # 잘라낸 구간 영수증은 라이브에 원래 없었다 → 아카이브에서 보존했는지
    v["trimmed_receipts_from_archive"] = a.execute(
        "select count(*) from h.bar_receipts").fetchone()[0]
    # 6) 스키마
    v["schema_live_equal"] = ddl_of(a) == ddl_of(ro(lv)) == ddl_of(ro(hi))
    v["schema_snapshot_equal"] = ddl_of(a) == s["snapshot"]["ddl"]
    a.close()
    ok = (v["split_keys"] == v["snap_keys"] and v["overlap_live_hist"] == 0
          and v["missing_in_split"] == 0 and v["extra_in_split"] == 0
          and v["fp_equal"] and v["symbol_count_mismatch"] == 0 and v["cursor_mismatch"] == 0
          and v["receipts_split"] == v["receipts_snapshot"] and v["receipt_first_mismatch"] == 0
          and v["schema_live_equal"] and v["schema_snapshot_equal"])
    v["PASS"] = ok
    s["verify_split"] = v
    save(s)
    log(f"verify keys {v['split_keys']}/{v['snap_keys']} overlap={v['overlap_live_hist']} "
        f"missing={v['missing_in_split']} fp_equal={v['fp_equal']} cursor_mism={v['cursor_mismatch']} "
        f"receipts {v['receipts_split']}/{v['receipts_snapshot']} PASS={ok}")
    return ok


def union_count(c, extra_where=""):
    q = """select count(*), coalesce(sum(n),0) from (
            select 1 n from main.candles_1m x
            union all select 1 from hist.candles_1m h
             where not exists(select 1 from main.candles_1m m where m.symbol=h.symbol and m.ts_utc=h.ts_utc))"""
    return c.execute(q).fetchone()[0]


def replace(s):
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    pre = f"{ARCH}/kr_1m_precutover_{ts}.db"
    # 마지막 가드: 원본이 스냅숏 이후 바뀌지 않았는지
    st = os.stat(DB)
    guard = {"mtime": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
             "bytes": st.st_size, "journal": os.path.exists(DB + "-journal"),
             "wal": os.path.exists(DB + "-wal"),
             "within_deadline": datetime.now(KST) < datetime.fromisoformat(DEADLINE)}
    # 95차: 512MiB 상한에 닿아 **쓰기가 실패하는 상태**에서는 라운드마다 mtime 만 갱신된다(행은 불변).
    #   → mtime 이 달라도 ① 크기 동일 ② 행수·최대 rowid 가 스냅숏과 동일 이면 교체를 허용한다.
    rows_now = rowid_now = None
    if True:
        try:
            c = ro(DB)
            rows_now, rowid_now = c.execute(
                "select count(*), coalesce(max(rowid),0) from candles_1m").fetchone()
            c.close()
        except sqlite3.Error as exc:
            guard["row_check_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:80])
    snap_rows = s["snapshot"].get("rows")
    snap_rowid = s["snapshot"].get("max_rowid")
    guard.update(rows_now=rows_now, rowid_now=rowid_now, snapshot_rows=snap_rows, snapshot_rowid=snap_rowid)
    same_data = (rows_now is not None and snap_rows is not None and rows_now == snap_rows
                 and (snap_rowid is None or rowid_now == snap_rowid))
    guard["mtime_stable"] = (guard["mtime"] == s["preflight"]["mtime_kst"])
    guard["same_data_despite_mtime"] = bool(same_data and not guard["mtime_stable"])
    guard["pass"] = (guard["bytes"] == s["preflight"]["bytes"]
                     and not guard["journal"] and not guard["wal"] and guard["within_deadline"]
                     and (guard["mtime_stable"] or same_data))
    s["replace_guard"] = guard
    if not guard["pass"]:
        s["replaced"] = False
        save(s)
        log(f"REPLACE ABORT {guard}")
        return False
    t0 = time.time()
    os.replace(DB, pre)                    # 원본 바이트 그대로 보존
    os.replace(f"{W}/live_new.db", DB)     # 새 라이브 원자 교체
    dur = round(time.time() - t0, 4)
    _dr = s["plan"]["dropped_dates"]
    hdest = (f"{ARCH}/kr_1m_hist_{(_dr[0] if _dr else 'na').replace('-','')}"
             f"_{(_dr[-1] if _dr else 'na').replace('-','')}_{ts}.db")
    os.replace(f"{W}/hist_new.db", hdest)
    s["replaced"] = True
    # 매니페스트: 새 hist 파트를 최우선으로, 기존 parts 는 뒤에 유지
    try:
        man = json.load(open(MANIFEST))
    except (OSError, ValueError):
        man = {"version": 1, "live": "kr_1m.db", "parts": [], "excluded": []}
    newpart = os.path.basename(hdest)
    parts = [newpart] + [p for p in man.get("parts", []) if os.path.basename(p) != newpart]
    man.update({"version": man.get("version", 1), "updated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                "cutover_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                "live": "kr_1m.db", "parts": parts})
    tmp = MANIFEST + ".tmp"
    json.dump(man, open(tmp, "w"), ensure_ascii=False, indent=1)
    os.replace(tmp, MANIFEST)
    s["manifest"] = {"path": MANIFEST, "parts": parts}
    s["replace"] = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                    "precutover_path": pre, "precutover_sha256": s["preflight"]["sha256"],
                    "hist_path": hdest, "hist_mib": s["hist_new"]["mib"],
                    "seconds": dur}
    save(s)
    log(f"replaced in {dur}s pre={pre} hist={hdest}")
    return True


def post(s):
    st = os.stat(DB)
    c = ro(DB)
    p = {"bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
         "pct_of_512mib": round(st.st_size / 536870912 * 100, 2),
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
         "min_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
         "max_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
         "quick_check": c.execute("pragma quick_check").fetchone()[0],
         "journal": os.path.exists(DB + "-journal"), "wal": os.path.exists(DB + "-wal"),
         "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
         "sha256": sha(DB)}
    p["remaining_mib_to_cap"] = round((536870912 - st.st_size) / 1048576, 2)
    p["sessions_headroom"] = round((536870912 - st.st_size) / 1048576 / 80.0, 2)
    c.close()
    s["post"] = p
    save(s)
    log(f"post {p['mib']}MiB ({p['pct_of_512mib']}%) rows={p['rows']} quick={p['quick_check']} "
        f"여유={p['remaining_mib_to_cap']}MiB≈{p['sessions_headroom']}세션")


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    s = load() if os.path.exists(STATE) else {}
    t0 = time.time()
    if step in ("all", "preflight"):
        if not preflight(s)["gate_pass"]:
            log("GATE FAIL — 중단")
            sys.exit(2)
    if step in ("all", "snap"):
        snap(s)
    if step in ("all", "build"):
        build(s)
    if step in ("all", "verify"):
        if not verify(s):
            log("VERIFY FAIL — 교체하지 않음")
            sys.exit(3)
    if step == "manifest":
        pass
    if step in ("all", "replace"):
        if not replace(s):
            sys.exit(4)
    if step in ("all", "post"):
        post(s)
    log(f"done {step} in {round(time.time()-t0,1)}s")
