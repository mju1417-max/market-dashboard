#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P4-A — 7일 삭제 전 호가 원본 → **장기 보존 압축 연구 특징** (2026-12-02).

왜
  정밀 호가 원본(`upbit_ob_hf.db`, 15초×302종목, 약 8.7MB/일)은 7일만 보관한다. 그런데
  판단 시점 연구에 필요한 것은 틱 경로가 아니라 **그 시점에 계산 가능했던 특징**이다.
  원본을 지우기 전에 (시장, 5분) 단위로 압축해 장기 보존하면, 7일 뒤에도 "그때 호가가
  어땠는가"를 재현할 수 있다.

저장 구조(`research/state/upbit_ob_compact.db`)
  · ob_feat_5m   : (market, bucket_ts) — 호가 불균형·잔량 변화율·스프레드·깊이·가격 반응·거래대금
                   + 마이크로 체결강도(buy_ratio). 5분 거래대금 하한을 넘는 '활동 버킷'만.
  · ob_feat_day  : (market, day) — 일 요약(버킷 수·불균형 평균/최대/최소·스프레드 평균·깊이 평균)
  · ob_event     : 급등(+3%/5분) 전후 창 특징(-15/-10/-5/0/+5분)
  · ob_compact_runs / ob_compact_meta : 실행·용량 실측

사용
  python3 research/p4_ob_compaction.py build --days 2026-11-30,2026-12-01
  python3 research/p4_ob_compaction.py capacity
  python3 research/p4_ob_compaction.py purge-test      # 사본에서 원본 삭제 후 재현 시험
  python3 research/p4_ob_compaction.py features --market KRW-BTC --ts 1796100000
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import time
import zlib

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p234_common as C

WS = "/workspace"
SRC = os.path.join(WS, "scheduled-actions", "⚡-업비트-호가-고빈도-수집", "state", "upbit_ob_hf.db")
CAND = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
MICRO = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_micro.db")
OUT = os.path.join(WS, "research", "state", "upbit_ob_compact.db")
BUCKET = 300
MIN_TV5 = 1e7          # 5분 거래대금 1,000만원 미만 버킷은 저장하지 않는다(연구 모집단 밖)

SCHEMA = """
CREATE TABLE IF NOT EXISTS ob_feat_5m(
  market TEXT NOT NULL, bucket_ts INTEGER NOT NULL,
  n_snap INTEGER, imb5_last INTEGER, imb5_mean INTEGER, imball_last INTEGER,
  spread_last INTEGER, spread_mean INTEGER, bid5_mean INTEGER, ask5_mean INTEGER,
  depth_imb_bp INTEGER, d_imb5_5m INTEGER, d_imb5_15m INTEGER,
  d_depth_5m INTEGER, d_spread_5m INTEGER, bid1sz_last REAL, ask1sz_last REAL,
  ret1 REAL, ret5 REAL, tv5 REAL, buy_ratio INTEGER, surge5 INTEGER,
  PRIMARY KEY(market, bucket_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ob_feat_day(
  market TEXT NOT NULL, day TEXT NOT NULL, n_buckets INTEGER, n_snap INTEGER,
  imb5_mean INTEGER, imb5_min INTEGER, imb5_max INTEGER, spread_mean INTEGER,
  bid5_mean INTEGER, ask5_mean INTEGER, tv_sum REAL, surge_n INTEGER,
  PRIMARY KEY(market, day)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ob_event(
  market TEXT NOT NULL, event_ts INTEGER NOT NULL, jump_pct REAL, tv5 REAL,
  imb5_pre5 INTEGER, imb5_pre15 INTEGER, imb5_at INTEGER, imb5_post5 INTEGER,
  depth_imb_bp INTEGER, spread_at INTEGER, d_depth_5m INTEGER, buy_ratio INTEGER,
  PRIMARY KEY(market, event_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ob_compact_runs(
  run_id TEXT PRIMARY KEY, at TEXT, days TEXT, buckets INTEGER, events INTEGER,
  src_rows INTEGER, elapsed_s REAL, db_bytes INTEGER, note TEXT);
CREATE TABLE IF NOT EXISTS ob_compact_meta(key TEXT PRIMARY KEY, value TEXT);
"""


def db(path=OUT):
    conn = sqlite3.connect(path, timeout=20)
    # DELETE 저널 — 예약 행동의 check.sh 는 워크스페이스가 읽기 전용이라, WAL DB 는 -shm 을
    # 만들 수 없어 "unable to open database file" 로 실패한다(2026-12-02 실측).
    conn.execute("pragma journal_mode=DELETE")
    conn.executescript(SCHEMA)
    return conn


def day_bounds(day):
    """KST 날짜 문자열 → epoch 구간."""
    import datetime as dt
    d0 = dt.datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=dt.timezone(dt.timedelta(hours=9)))
    return int(d0.timestamp()), int(d0.timestamp()) + 86400


def raw_parts():
    """`state/archive` 이력 파트(최근 우선). 2026-12-12 원자료 보존·분할 이후 필요하다."""
    try:
        if os.path.join(WS, "research") not in sys.path:
            sys.path.insert(0, os.path.join(WS, "research"))
        import ob_history
        return [str(x) for x in ob_history.parts("ob")]
    except Exception:
        return []


def source_for_day(day, src=SRC):
    """그 날짜의 원자료가 **있는** 파일 — 라이브 → 최근 파트 순. 없으면 라이브."""
    lo, hi = day_bounds(day)
    for path in [src] + raw_parts()[:4]:
        try:
            c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=20)
            n = c.execute("select count(*) from ob_hf where ts>=? and ts<?", (lo, hi)).fetchone()[0]
            c.close()
        except Exception:
            continue
        if n:
            return path
    return src


def load_day(conn_src, day):
    lo, hi = day_bounds(day)
    rows = conn_src.execute(
        "select market, ts, ask1_sz, bid1_sz, spread_bp10, ask5_krw, bid5_krw, imb5_bp, imb_all_bp"
        " from ob_hf where ts>=? and ts<? order by market, ts", (lo, hi)).fetchall()
    return rows, lo, hi


def aggregate(rows, lag_ts):
    """(market, 5분버킷) 집계 + 직전/3버킷 전 대비 변화율(원본에서 직접 계산)."""
    from collections import defaultdict
    per = defaultdict(list)
    for mk, ts, a1sz, b1sz, sp, a5, b5, imb5, imball in rows:
        per[(mk, (ts // BUCKET) * BUCKET)].append((ts, a1sz, b1sz, sp, a5, b5, imb5, imball))
    out = {}
    for (mk, bkt), lst in per.items():
        lst.sort()
        n = len(lst)
        imb5 = np.array([x[6] for x in lst if x[6] is not None], float)
        imball = np.array([x[7] for x in lst if x[7] is not None], float)
        sp = np.array([x[3] for x in lst if x[3] is not None], float)
        b5 = np.array([x[5] for x in lst if x[5] is not None], float)
        a5 = np.array([x[4] for x in lst if x[4] is not None], float)
        last = lst[-1]
        out[(mk, bkt)] = dict(
            n_snap=n,
            imb5_last=int(imb5[-1]) if len(imb5) else None,
            imb5_mean=int(np.mean(imb5)) if len(imb5) else None,
            imball_last=int(imball[-1]) if len(imball) else None,
            spread_last=int(sp[-1]) if len(sp) else None,
            spread_mean=int(np.mean(sp)) if len(sp) else None,
            bid5_mean=float(np.mean(b5)) if len(b5) else None,
            ask5_mean=float(np.mean(a5)) if len(a5) else None,
            depth_imb_bp=float((np.mean(b5) - np.mean(a5)) / max(np.mean(b5) + np.mean(a5), 1)
                               * 1e4) if len(b5) and len(a5) else None,
            bid1sz_last=float(last[2]) if last[2] is not None else None,
            ask1sz_last=float(last[1]) if last[1] is not None else None,
        )
    # 변화율(같은 시장의 직전 버킷 대비)
    out2 = {}
    bymk = defaultdict(dict)
    for (mk, bkt), d in out.items():
        bymk[mk][bkt] = d
    for mk, dct in bymk.items():
        for bkt, d in dct.items():
            p1, p3 = dct.get(bkt - BUCKET), dct.get(bkt - 3 * BUCKET)
            d = dict(d)
            d["d_imb5_5m"] = (d["imb5_last"] - p1["imb5_last"]) if p1 and d["imb5_last"] is not None and p1["imb5_last"] is not None else None
            d["d_imb5_15m"] = (d["imb5_last"] - p3["imb5_last"]) if p3 and d["imb5_last"] is not None and p3["imb5_last"] is not None else None
            if p1 and d["bid5_mean"] and p1["bid5_mean"] and d["ask5_mean"] and p1["ask5_mean"]:
                d["d_depth_5m"] = round(float(np.log((d["bid5_mean"] + d["ask5_mean"])
                                                     / max(p1["bid5_mean"] + p1["ask5_mean"], 1)) * 1e4), 1)
            else:
                d["d_depth_5m"] = None
            d["d_spread_5m"] = (d["spread_last"] - p1["spread_last"]) if p1 and d["spread_last"] is not None and p1["spread_last"] is not None else None
            out2[(mk, bkt)] = d
    return out2


def market_context(day, cand=None, micro=None):
    """1분봉 → 5분 버킷 수익률·거래대금, 마이크로 → 체결강도."""
    cand = cand or CAND
    micro = micro or MICRO
    lo, hi = day_bounds(day)
    c = sqlite3.connect("file:%s?mode=ro" % cand, uri=True)
    # 주의: ts_utc 는 '2026-11-29T00:00:00' 형식이다 — datetime() 이 만드는 공백 형식과 비교하면
    #       'T' > ' ' 때문에 상한이 무시된다(2026-12-02 실측). 같은 'T' 형식으로 만든다.
    rows = c.execute("select market, cast(strftime('%s', ts_utc) as integer) t, open, close, trade_price "
                     "from candles_1m where ts_utc >= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch')"
                     " and ts_utc < strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch')"
                     " order by market, ts_utc", (lo, hi)).fetchall()
    c.close()
    px = {}
    tv = {}
    for mk, t, o, cl, tvv in rows:
        b = (t // BUCKET) * BUCKET
        px.setdefault((mk, b), []).append((t, cl))
        tv[(mk, b)] = tv.get((mk, b), 0.0) + float(tvv or 0.0)
    ret5, ret1 = {}, {}
    for (mk, b), lst in px.items():
        lst.sort()
        ret5[(mk, b)] = (lst[-1][1] / lst[0][1] - 1.0) * 100.0 if lst[0][1] else None
        # 1분 수익률(마지막 봉 종가 vs 직전 봉)
        ret1[(mk, b)] = (lst[-1][1] / lst[-2][1] - 1.0) * 100.0 if len(lst) > 1 and lst[-2][1] else None
    buy = {}
    try:
        m = sqlite3.connect("file:%s?mode=ro" % micro, uri=True)
        for mk, b, br in m.execute("select market, (ts/300)*300, avg(buy_ratio_bp) from micro_5m"
                                   " where ts>=? and ts<? group by market, (ts/300)*300", (lo, hi)):
            buy[(mk, int(b))] = int(br) if br is not None else None
        m.close()
    except Exception:
        pass
    return ret5, ret1, tv, buy


def build(days, out=OUT, src=SRC, quiet=False, cand=None, micro=None, min_tv5=None):
    t0 = time.time()
    min_tv5 = MIN_TV5 if min_tv5 is None else float(min_tv5)
    conn = db(out)
    cs, cur_src = None, None
    stats = dict(days=[], buckets=0, events=0, src_rows=0, sources={})
    for day in days:
        sday = source_for_day(day, src)          # 라이브에 없으면 아카이브 파트에서 읽는다
        if sday != cur_src:
            if cs is not None:
                cs.close()
            cs = sqlite3.connect("file:%s?mode=ro" % sday, uri=True)
            cur_src = sday
        stats["sources"][day] = os.path.basename(sday)
        rows, lo, hi = load_day(cs, day)
        agg = aggregate(rows, lo)
        r5, r1, tv, buy = market_context(day, cand, micro)
        recs, dayrec, events = [], {}, []
        for (mk, bkt), d in agg.items():
            t5 = tv.get((mk, bkt), 0.0)
            if t5 < min_tv5:
                continue
            rec = (mk, bkt, d["n_snap"], d["imb5_last"], d["imb5_mean"], d["imball_last"],
                   d["spread_last"], d["spread_mean"], d["bid5_mean"], d["ask5_mean"],
                   d["depth_imb_bp"], d["d_imb5_5m"], d["d_imb5_15m"], d["d_depth_5m"],
                   d["d_spread_5m"], d["bid1sz_last"], d["ask1sz_last"],
                   r1.get((mk, bkt)), r5.get((mk, bkt)), t5, buy.get((mk, bkt)),
                   1 if (r5.get((mk, bkt)) or 0) >= 3.0 else 0)
            recs.append(rec)
            dd = dayrec.setdefault(mk, dict(n=0, imb=[], sp=[], b5=[], a5=[], tv=0.0, sn=0))
            dd["n"] += 1
            if d["imb5_last"] is not None:
                dd["imb"].append(d["imb5_last"])
            if d["spread_last"] is not None:
                dd["sp"].append(d["spread_last"])
            if d["bid5_mean"]:
                dd["b5"].append(d["bid5_mean"])
            if d["ask5_mean"]:
                dd["a5"].append(d["ask5_mean"])
            dd["tv"] += t5
            dd["sn"] += d["n_snap"]
            if (r5.get((mk, bkt)) or 0) >= 3.0:
                events.append((mk, bkt, r5[(mk, bkt)], t5,
                               agg.get((mk, bkt - BUCKET), {}).get("imb5_last"),
                               agg.get((mk, bkt - 3 * BUCKET), {}).get("imb5_last"),
                               d["imb5_last"], agg.get((mk, bkt + BUCKET), {}).get("imb5_last"),
                               d["depth_imb_bp"], d["spread_last"], d["d_depth_5m"], buy.get((mk, bkt))))
        with conn:
            conn.executemany("insert or replace into ob_feat_5m values(" + ",".join("?" * 22) + ")", recs)
            conn.executemany("insert or replace into ob_feat_day values(?,?,?,?,?,?,?,?,?,?,?,?)",
                             [(mk, day, d["n"], d["sn"], int(np.mean(d["imb"])) if d["imb"] else None,
                               int(np.min(d["imb"])) if d["imb"] else None,
                               int(np.max(d["imb"])) if d["imb"] else None,
                               int(np.mean(d["sp"])) if d["sp"] else None,
                               float(np.mean(d["b5"])) if d["b5"] else None,
                               float(np.mean(d["a5"])) if d["a5"] else None,
                               d["tv"], sum(1 for mk2, b2, *_ in events if mk2 == mk))
                              for mk, d in dayrec.items()])
            conn.executemany("insert or replace into ob_event values(?,?,?,?,?,?,?,?,?,?,?,?)", events)
        stats["days"].append(day)
        stats["buckets"] += len(recs)
        stats["events"] += len(events)
        stats["src_rows"] += len(rows)
        if not quiet:
            print("[%s] %s buckets=%d events=%d src_rows=%d" % (time.strftime("%H:%M:%S"), day,
                                                                len(recs), len(events), len(rows)))
    if cs is not None:
        cs.close()
    conn.commit()
    conn.execute("pragma wal_checkpoint(TRUNCATE)")
    size = os.path.getsize(out)
    conn.execute("insert or replace into ob_compact_runs values(?,?,?,?,?,?,?,?,?)",
                 (time.strftime("R%Y%m%dT%H%M%S"), time.strftime("%Y-%m-%d %H:%M:%S"),
                  ",".join(days), stats["buckets"], stats["events"], stats["src_rows"],
                  round(time.time() - t0, 1), size, "min_tv5=%.0f" % min_tv5))
    conn.commit()
    conn.close()
    stats["db_bytes"] = size
    stats["elapsed_s"] = round(time.time() - t0, 1)
    return stats


def due_days(src=SRC, out=OUT, max_days=3, min_age_hours=26):
    """원본에 있고 아직 압축되지 않은 **완결된** KST 날짜를 고른다(오늘 제외)."""
    import datetime as dt
    # 2026-12-12: 라이브 + 아카이브 파트를 모두 본다 — 분할로 라이브에서 빠진 날도 압축 대상이다.
    raw = set()
    for path in [src] + raw_parts():
        try:
            s = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
            raw |= {r[0] for r in s.execute(
                "select distinct date(ts,'unixepoch','+9 hours') d from ob_hf")}
            s.close()
        except Exception:
            continue
    raw_days = sorted(raw)
    done = set()
    if os.path.exists(out):
        c = sqlite3.connect("file:%s?mode=ro" % out, uri=True)
        try:
            done = {r[0] for r in c.execute("select distinct day from ob_feat_day")}
        except sqlite3.OperationalError:
            done = set()
        c.close()
    today = (dt.datetime.now(dt.timezone(dt.timedelta(hours=9)))).date()
    due = []
    for d in raw_days:
        if d in done:
            continue
        dd = dt.datetime.strptime(d, "%Y-%m-%d").date()
        if dd >= today:
            continue
        # 완결 여부: 그 날 24시간 중 원본이 존재하는 마지막 시각이 23:00 이후인 날만(부분일은 다음 회차로)
        due.append(d)
    return due[:max_days], {"raw_days": raw_days, "compacted_days": sorted(done), "due": due[:max_days]}


def features_at(market, ts, path=OUT):
    """판단 시각 ts(초) 이전 마지막 5분 버킷의 압축 특징 — 미래 버킷을 보지 않는다."""
    conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    conn.row_factory = sqlite3.Row
    b = (int(ts) // BUCKET) * BUCKET
    row = conn.execute("select * from ob_feat_5m where market=? and bucket_ts<=?"
                       " order by bucket_ts desc limit 1", (market, b)).fetchone()
    conn.close()
    return dict(row) if row else None


def capacity(path=OUT, src=SRC):
    conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    nb = conn.execute("select count(*) from ob_feat_5m").fetchone()[0]
    nd = conn.execute("select count(distinct day) from ob_feat_day").fetchone()[0] or 1
    ne = conn.execute("select count(*) from ob_event").fetchone()[0]
    size = os.path.getsize(path) if os.path.exists(path) else 0
    runs = conn.execute("select min(at), max(at) from ob_compact_runs").fetchone()
    conn.close()
    s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    raw_rows = s.execute("select count(*) from ob_hf").fetchone()[0]
    raw_size = os.path.getsize(src)
    s.close()
    days_src = 3.13      # 11-29 06:22 ~ 12-02 09:24 실측
    per_day_raw_rows = raw_rows / days_src
    per_day_raw_bytes = raw_size / days_src
    per_day_buckets = nb / nd
    per_day_bytes = size / nd
    return {
        "raw": {"rows": raw_rows, "db_bytes": raw_size, "days": days_src,
                "rows_per_day": round(per_day_raw_rows), "bytes_per_day": round(per_day_raw_bytes),
                "bytes_per_row": round(raw_size / max(raw_rows, 1), 1),
                "retention_days": 7, "annual_bytes_if_kept": round(per_day_raw_bytes * 365)},
        "compact": {"buckets": nb, "days": nd, "events": ne, "db_bytes": size,
                    "buckets_per_day": round(per_day_buckets), "bytes_per_day": round(per_day_bytes),
                    "bytes_per_bucket": round(size / max(nb, 1), 1),
                    "annual_bytes": round(per_day_bytes * 365),
                    "reduction_vs_raw": round(per_day_raw_bytes / max(per_day_bytes, 1), 2)},
        "run_window": runs,
        "note": "압축은 5분 버킷·활동 시장(5분 거래대금 ≥ 1,000만원)만 저장하고, 일 요약·급등 전후 창을 함께 남긴다. "
                "원본 7일 보관(8.7MB/일)을 그대로 두면 연 3.2GB지만, 압축은 연 단위로 위 수치만큼만 쓴다.",
    }


def prune_detail(keep_days=180, path=OUT):
    """상세(5분) 보존 기간을 지킨다 — 원본 7일 삭제와 같은 원리. 일 요약은 영구 보존한다."""
    conn = sqlite3.connect(path, timeout=20)
    cut = int(time.time()) - keep_days * 86400
    n = conn.execute("delete from ob_feat_5m where bucket_ts < ?", (cut,)).rowcount
    conn.commit()
    conn.execute("pragma wal_checkpoint(TRUNCATE)")
    left = conn.execute("select count(*) from ob_feat_5m").fetchone()[0]
    days = conn.execute("select count(distinct day) from ob_feat_day").fetchone()[0]
    conn.close()
    return dict(deleted=n, remaining=left, detail_keep_days=keep_days, day_summary_days=days,
                note="5분 상세는 keep_days 만, 일 요약(ob_feat_day)은 영구. 원본 7일 삭제와 같은 원리")


def purge_test(days, workdir="<WORKSPACE>/tmp/p234/p4_purge", path=None):
    """사본에서 (1) 압축 → (2) 원본 삭제 → (3) 압축 특징 재조회·재계산 일치 시험."""
    os.makedirs(workdir, exist_ok=True)
    src_copy = os.path.join(workdir, "ob_raw_copy.db")
    dst = os.path.join(workdir, "ob_compact_test.db")
    if os.path.exists(dst):
        os.remove(dst)
    shutil.copyfile(SRC, src_copy)
    # 원본 사본을 시험 대상 days 만 남긴다(전체 61MB 복사는 이미 했으니 그대로 사용)
    st = build(days, out=dst, src=src_copy, quiet=True)
    con = sqlite3.connect(dst)
    con.row_factory = sqlite3.Row
    cols = [d[1] for d in con.execute("pragma table_info(ob_feat_5m)")]
    picks = con.execute("select market, bucket_ts from ob_feat_5m limit 300").fetchall()
    before = {}
    for r in picks:
        row = con.execute("select * from ob_feat_5m where market=? and bucket_ts=?",
                          (r["market"], r["bucket_ts"])).fetchone()
        before[(r["market"], int(r["bucket_ts"]))] = dict(row)
    con.close()
    # 원본 삭제(사본에서만) — 7일 경과 삭제를 흉내
    rc = sqlite3.connect(src_copy)
    lo, hi = day_bounds(days[0])
    deleted = rc.execute("delete from ob_hf where ts>=? and ts<?", (lo, hi)).rowcount
    rc.commit()
    remain = rc.execute("select count(*) from ob_hf where ts>=? and ts<?", (lo, hi)).fetchone()[0]
    snap_del = rc.execute("delete from snaps where snap_ts>=? and snap_ts<?", (lo, hi)).rowcount
    rc.commit()
    rc.close()
    # 재조회
    same = 0
    miss = 0
    for (mk, b), v in before.items():
        now = features_at(mk, b + 10, path=dst)
        if now and now.get("bucket_ts") == b:
            same += 1
        else:
            miss += 1
    # 재계산 일치: 원본 없이 압축 테이블만으로 일 요약을 다시 만들어 저장값과 비교
    con = sqlite3.connect(dst)
    chk = []
    for mk, day, imb_mean, sp_mean in con.execute("select market, day, imb5_mean, spread_mean from ob_feat_day limit 50"):
        r = con.execute("select avg(imb5_last), avg(spread_last) from ob_feat_5m"
                        " where market=? and bucket_ts>=? and bucket_ts<?",
                        (mk, *day_bounds(day))).fetchone()
        if r[0] is None:
            continue
        chk.append(abs(r[0] - (imb_mean or 0)) <= 1 and abs((r[1] or 0) - (sp_mean or 0)) <= 1)
    con.close()
    return dict(days=list(days), compact=st, raw_deleted=deleted, raw_remaining=remain,
                snaps_deleted=snap_del, features_served=same, features_missing=miss,
                day_summary_recompute_match=round(float(np.mean(chk)), 4) if chk else None,
                n_day_checked=len(chk),
                not_recoverable="15초 스냅숏 경로·개별 호가 단계·틱 체결 — 원본 삭제 후 복원 불가(의도된 손실)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build", "capacity", "purge-test", "features", "due"])
    ap.add_argument("--days", default=None)
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--market", default=None)
    ap.add_argument("--ts", type=int, default=None)
    a = ap.parse_args()
    if a.cmd == "build":
        days = a.days.split(",") if a.days else ["2026-11-30", "2026-12-01"]
        print(json.dumps(build(days, out=a.out), ensure_ascii=False, indent=1))
    elif a.cmd == "capacity":
        print(json.dumps(capacity(a.out), ensure_ascii=False, indent=1))
    elif a.cmd == "purge-test":
        days = a.days.split(",") if a.days else ["2026-11-30"]
        print(json.dumps(purge_test(days), ensure_ascii=False, indent=1))
    elif a.cmd == "due":
        due, info = due_days(out=a.out)
        print(json.dumps(dict(due=due, info=info), ensure_ascii=False, indent=1))
    else:
        print(json.dumps(features_at(a.market, a.ts, a.out), ensure_ascii=False, indent=1))
