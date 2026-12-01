#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_split_pipeline.py — 43차 P1-B/P1-C: 적재·특징·평가 **4단계 분리** 격리 실험
+ 신규 데이터의 시간순(rolling/expanding) 편입 정책 설계.

왜
  지금 한 회차(예산 24초)가 적재 → 특징/라벨 → 평가 → 저장을 한 프로세스에서 하다 보니
  적재가 예산을 다 써서 평가가 시작도 못 한다(US rotate: 11.2초 적재 / 0.12초 평가).
  그래서 단계를 나누고, 각 단계가 **자기 컷오프·체크포인트·원장**을 갖는 구조를 격리 DB 에서 검증한다.

4단계
  ① 증분 적재 + 컷오프/체크포인트  : source → research_panel (insert or ignore), 진행 위치 저장
  ② 특징/라벨 갱신                : ①이 넣은 행만, **컷오프까지만** 보고 라벨 계산(전방 창이 컷오프를
                                     넘으면 label=null 로 **검열(censored)**)
  ③ 별도 회차 평가                : 동결 스냅숏(컷오프)에서 272 격자 평가, DEV/VAL/OOS 블록을 섞지 않음
  ④ 중복방지·재개 원장            : (market, stage, cutoff) 고유키 + 상태. 강제중단 후 재개해도 중복 0

정책(시간순 편입)
  · DEV = 확장 창(첫 날 ~ VAL 시작 전날)
  · VAL = DEV 바로 뒤 최근 K일(문턱·게이트 조정용, OOS 로 세지 않음)
  · OOS = VAL 뒤에 완결된 날(각 날은 OOS 로 **한 번만**)
  · 경계 embargo 1일: 라벨(60분)과 사건 독립(30분)을 위해 블록 사이 하루를 비운다.
  · 새 날 D 가 완결되면: D > OOS끝 이면 OOS 대기열에 들어가고, VAL 은 K일 창으로 밀리며,
    DEV 는 VAL 에서 밀려난 날을 흡수해 확장한다. **DEV 에 들어간 날은 다시 OOS 가 되지 않는다.**

사용
  python3 research/p43_split_pipeline.py --json research/test_results/p43_split_pipeline.json
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import shutil
import sqlite3
import statistics
import sys
import time
import datetime as _dt
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
OUT = WS / "research" / ".p43split"
PROD = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KST = _dt.timezone(_dt.timedelta(hours=9))
MARKET = "US"
FCOLS = ["f%d" % i for i in range(18)]

# 운영 격자(auto_researcher.build_grid)와 같은 정의: 6 + 14 + 6*14 + 6*C(8,2) = 272
ANCHORS = ["ret5_1", "ret5_2", "zret5_2", "zvol_25", "volr_3", "pct_917"]
CONTEXTS = ["vcon_10", "vcon_12", "dh_1", "dh_2", "upf_7", "tv5_10", "tv5_20",
            "prior15_0", "prior15_pos", "ret60_3", "rfo_10", "rp_8", "zret15_1", "ret15_05"]
STRUCTURAL = ["vcon_10", "dh_1", "upf_7", "tv5_10", "prior15_0", "ret60_3", "rfo_10", "rp_8"]
COND = {
    "ret5_1": (0, ">=", 0.01), "ret5_2": (0, ">=", 0.02), "zret5_2": (4, ">=", 2.0),
    "zvol_25": (8, ">=", 2.5), "volr_3": (7, ">=", 3.0), "pct_917": (6, ">=", 0.917),
    "vcon_10": (9, "<=", 1.0), "vcon_12": (9, "<=", 1.2), "dh_1": (11, ">=", -0.01),
    "dh_2": (11, ">=", -0.02), "upf_7": (14, ">=", 0.7), "tv5_10": (15, ">=", 0.10),
    "tv5_20": (15, ">=", 0.20), "prior15_0": (16, "<=", 0.0), "prior15_pos": (16, ">=", 0.0),
    "ret60_3": (3, "<=", 0.03), "rfo_10": (13, "<=", 0.10), "rp_8": (10, ">=", 0.8),
    "zret15_1": (5, ">=", 1.0), "ret15_05": (1, ">=", 0.005),
}


def build_grid():
    g = [[a] for a in ANCHORS] + [[c] for c in CONTEXTS]
    g += [[a, c] for a in ANCHORS for c in CONTEXTS]
    g += [[a, c1, c2] for a in ANCHORS for c1, c2 in itertools.combinations(STRUCTURAL, 2)]
    return [sorted(x) for x in g]


GRID = build_grid()
GRID_HASH = hashlib.sha1(json.dumps(GRID, sort_keys=True).encode()).hexdigest()[:16]


def now():
    return _dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def copy_ledger():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True, exist_ok=True)
    dst = OUT / "knowledge.db"
    src = sqlite3.connect(f"file:{PROD}?mode=ro", uri=True)
    try:
        o = sqlite3.connect(dst)
        try:
            src.backup(o)
        finally:
            o.close()
    finally:
        src.close()
    return dst


def ensure(dst):
    c = sqlite3.connect(dst)
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript("""
        create table if not exists p43_stage1_source(
          market text, symbol text, bar_ts integer, day_i integer, payload text,
          primary key(market,symbol,bar_ts));
        create table if not exists p43_stage1_ckpt(
          market text primary key, cutoff integer, last_bar_ts integer, rows_total integer,
          chunks integer, updated_at text);
        create table if not exists p43_stage2_labeled(
          market text, symbol text, bar_ts integer, feature_cutoff integer,
          ret5 real, lab integer, fwd_max real, censored integer,
          primary key(market,symbol,bar_ts));
        create table if not exists p43_stage3_eval(
          market text, cutoff integer, block text, cell integer, conds text,
          n_sel integer, precision real, primary key(market,cutoff,block,cell));
        create table if not exists p43_stage_ledger(
          market text, stage integer, cutoff integer, status text, rows integer,
          digest text, started_at text, finished_at text,
          primary key(market,stage,cutoff));
        """)
        c.commit()
    finally:
        c.close()


def stage1_ingest(dst, cutoff, chunk_seconds=600, simulate_crash=False):
    """① 증분 적재: source → panel, insert or ignore(중복 0), 체크포인트·청크."""
    c = sqlite3.connect(dst)
    try:
        c.execute("PRAGMA busy_timeout=20000")
        ck = c.execute("select cutoff,last_bar_ts,rows_total,chunks from p43_stage1_ckpt where market=?",
                       (MARKET,)).fetchone()
        start = ck[1] if ck else None
        q = ("select market,symbol,bar_ts,day_i,payload from p43_stage1_source"
             " where market=? and bar_ts<=? " + ("and bar_ts>?" if start is not None else "") +
             " order by bar_ts")
        args = [MARKET, cutoff] + ([start] if start is not None else [])
        src = c.execute(q, args).fetchall()
        ins = 0
        chunks = 0
        for i in range(0, len(src), chunk_seconds):
            part = src[i:i + chunk_seconds]
            for r in part:
                pay = json.loads(r[4])
                c.execute("""insert or ignore into research_panel(market,symbol,bar_ts,day,day_i,tod,price,
                               f0,f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f15,f16,f17,lab,
                               panel_version,inserted_at)
                             values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                          (r[0], r[1], r[2], pay["day"], r[3], pay["tod"], pay["price"],
                           *[pay.get(k) for k in FCOLS], pay["lab"], pay["panel_version"],
                           pay["inserted_at"]))
                ins += 1
            chunks += 1
            c.execute("""insert into p43_stage1_ckpt(market,cutoff,last_bar_ts,rows_total,chunks,updated_at)
                         values(?,?,?,?,?,?)
                         on conflict(market) do update set cutoff=excluded.cutoff,
                           last_bar_ts=excluded.last_bar_ts, rows_total=rows_total+excluded.rows_total,
                           chunks=p43_stage1_ckpt.chunks+1, updated_at=excluded.updated_at""",
                      (MARKET, cutoff, part[-1][2], len(part), chunks, now()))
            c.commit()
            if simulate_crash and chunks == 2:
                return dict(crashed=True, chunks=chunks, inserted=ins,
                            last_bar_ts=part[-1][2], note="2번째 청크 뒤 강제중단 시뮬레이션")
        rows = c.execute("select count(*), count(distinct symbol||'|'||bar_ts) from research_panel where market=?",
                         (MARKET,)).fetchone()
        return dict(crashed=False, chunks=chunks, inserted=ins, candidate_rows=len(src),
                    panel_rows=rows[0], panel_distinct=rows[1], cutoff=cutoff,
                    checkpoint=c.execute("select cutoff,last_bar_ts,rows_total,chunks from p43_stage1_ckpt"
                                         " where market=?", (MARKET,)).fetchone())
    finally:
        c.close()


def stage2_features(dst, cutoff, since_ts, fwd_bars=60):
    """② 특징/라벨: ①이 넣은 구간(since_ts~cutoff)만, 컷오프까지만 보고 라벨.

    전방 60봉이 컷오프를 넘어 모자라면 label=null(censored) — 미래를 채워 넣지 않는다.
    """
    c = sqlite3.connect(dst)
    try:
        c.execute("PRAGMA busy_timeout=20000")
        rows = c.execute("""select symbol, bar_ts, price from research_panel
                            where market=? and bar_ts>=? and bar_ts<=? order by symbol, bar_ts""",
                         (MARKET, since_ts, cutoff)).fetchall()
        by = {}
        for s, ts, px in rows:
            by.setdefault(s, []).append((int(ts), float(px or 0)))
        labeled, censored = 0, 0
        out = []
        fwd_ts_used = []
        for s, arr in by.items():
            n = len(arr)
            for i in range(n):
                ts, px = arr[i]
                ret5 = (arr[i][1] / arr[i - 5][1] - 1.0) if i >= 5 and arr[i - 5][1] > 0 else None
                j_end = min(n - 1, i + fwd_bars)
                horizon_inside = (i + fwd_bars) < n
                hi = (max(x[1] for x in arr[i + 1:j_end + 1]) / px - 1.0) if (j_end > i and px > 0) else None
                last_fwd_ts = arr[j_end][0] if j_end > i else None
                if hi is None or not horizon_inside or not (ts >= since_ts):
                    lab = None
                    censored += 1
                else:
                    lab = 1 if hi >= 0.05 else 0
                out.append((MARKET, s, ts, cutoff, ret5, lab, hi, 0 if horizon_inside else 1))
                fwd_ts_used.append(last_fwd_ts if lab is not None else None)
                labeled += 1
        c.executemany("""insert or replace into p43_stage2_labeled
                        (market,symbol,bar_ts,feature_cutoff,ret5,lab,fwd_max,censored)
                        values(?,?,?,?,?,?,?,?)""", out)
        c.commit()
        mx = c.execute("select max(bar_ts), count(*) from p43_stage2_labeled where market=? and censored=0",
                       (MARKET,)).fetchone()
        used = [x for x in fwd_ts_used if x is not None]
        return dict(rows=labeled, censored=censored, labeled=max(0, labeled - censored),
                    max_labeled_bar_ts=mx[0],
                    max_forward_bar_ts_used=(max(used) if used else None),
                    cutoff_respected=bool((not used) or max(used) <= cutoff),
                    note=("라벨은 그 종목의 **컷오프 이전 봉**만으로 계산한다. 컷오프 뒤 봉이 모자라 "
                          "전방 60봉을 채울 수 없으면 lab=null(censored)로 둔다 — 미래를 채워 넣지 않는다."))
    finally:
        c.close()


def blocks_of(c):
    """현재 분할(DEV/HOLD)과 holdout_history 를 읽어 3블록 정책을 **실제 날짜로** 만든다."""
    meta = dict(c.execute("select key, value from research_meta where market=? and key in"
                          " ('dev_day_i_start','dev_day_i_end','hold_day_i_start','hold_day_i_end',"
                          "  'split_cycle','split_version','holdout_history')", (MARKET,)).fetchall())
    dev0, dev1 = int(meta["dev_day_i_start"]), int(meta["dev_day_i_end"])
    h0, h1 = int(meta["hold_day_i_start"]), int(meta["hold_day_i_end"])
    hist = json.loads(meta.get("holdout_history") or "[]")
    days = [r[0] for r in c.execute("select distinct day_i from research_panel where market=? order by day_i",
                                    (MARKET,))]
    val_n = 1  # 검증 블록 길이(일)
    embargo = 1
    val_hi = h0 - embargo
    val = [d for d in days if val_hi - val_n <= d < val_hi] if val_hi - val_n >= min(days) else []
    dev = [d for d in days if d < (min(val) - embargo if val else val_hi)]
    oos = [d for d in days if d >= h0]
    embargo_days = [d for d in days if d not in dev and d not in val and d not in oos]
    return dict(meta=meta, days=days, dev=dev, val=val, oos=oos, embargo_days=embargo_days,
                holdout_history=hist,
                embargo_note=("경계 embargo 1일: 라벨 전방 60분·사건 독립 30분을 넘기려면 하루를 비우는 것이 "
                              "가장 보수적이다(분 단위 경계는 후속)."))


def stage3_eval(dst, cutoff, blocks, budget_per_day=40, cooldown=1800):
    """③ 별도 회차 평가: 동결 스냅숏(bar_ts≤cutoff)에서 272 격자. 블록별로 따로 센다."""
    c = sqlite3.connect(dst)
    try:
        c.execute("PRAGMA temp_store=MEMORY")
        rows = c.execute("""select day_i, bar_ts, symbol, f0,f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f15,f16,f17,
                                   lab, net_d0
                            from research_panel where market=? and bar_ts<=? and lab is not null
                            order by bar_ts""", (MARKET, cutoff)).fetchall()
    finally:
        c.close()
    if not rows:
        return dict(cells=0, note="평가할 행 없음")
    day = np.array([r[0] for r in rows], dtype=np.int64)
    ts = np.array([r[1] for r in rows], dtype=np.int64)
    sym = np.array([r[2] for r in rows])
    F = np.array([[r[3 + i] if r[3 + i] is not None else np.nan for i in range(18)] for r in rows],
                 dtype=np.float64)
    lab = np.array([r[21] if r[21] is not None else 0 for r in rows], dtype=np.int64)
    net = np.array([r[22] if r[22] is not None else np.nan for r in rows], dtype=np.float64)
    day_is_in = {"DEV": np.isin(day, blocks["dev"]), "VAL": np.isin(day, blocks["val"]),
                 "OOS": np.isin(day, blocks["oos"])}
    dig = hashlib.sha1(np.ascontiguousarray(np.vstack([F.T, lab.astype(np.float64)])).tobytes()
                       + str(cutoff).encode()).hexdigest()[:16]
    out = dict(cutoff=cutoff, rows=len(rows), digest=dig, grid=len(GRID), grid_hash=GRID_HASH,
               blocks={k: len(v) for k, v in day_is_in.items()},
               block_days={"DEV": [min(blocks["dev"]), max(blocks["dev"])] if blocks["dev"] else None,
                           "VAL": [min(blocks["val"]), max(blocks["val"])] if blocks["val"] else None,
                           "OOS": [min(blocks["oos"]), max(blocks["oos"])] if blocks["oos"] else None},
               by_block={})
    # FIFO 선택(운영 평가기와 같은 규칙: 일별 예산 + 종목 쿨다운)
    for block, mask_b in day_is_in.items():
        idx = np.where(mask_b)[0]
        if len(idx) == 0:
            out["by_block"][block] = dict(rows=0, cells=0)
            continue
        cells = []
        for ci, conds in enumerate(GRID):
            m = np.ones(len(idx), dtype=bool)
            for cn in conds:
                col, op, thr = COND[cn]
                x = F[idx, col]
                m &= (x >= thr) if op == ">=" else (x <= thr)
            sel = idx[m]
            # 일별 예산·쿨다운
            chosen, hist, cur, used = [], {}, None, 0
            for i in sel:
                d = int(day[i])
                if d != cur:
                    cur, used = d, 0
                if used >= budget_per_day:
                    continue
                s = str(sym[i])
                h = hist.get(s)
                if h is not None and int(ts[i]) - h < cooldown:
                    continue
                hist[s] = int(ts[i])
                chosen.append(i)
                used += 1
            if not chosen:
                cells.append((ci, 0, None))
                continue
            ch = np.array(chosen)
            prec = float(lab[ch].mean()) if len(ch) else None
            cells.append((ci, len(ch), (round(prec, 4) if prec == prec else None)))
        precs = [x[2] for x in cells if x[2] is not None]
        out["by_block"][block] = dict(
            rows=int(len(idx)), cells=len(cells), cells_with_selection=sum(1 for x in cells if x[1]),
            precision_mean=(round(statistics.mean(precs), 4) if precs else None),
            precision_max=(round(max(precs), 4) if precs else None),
            base_rate=round(float(lab[idx].mean()), 4) if len(idx) else None,
            net_mean=(round(float(np.nanmean(net[idx])), 4) if len(idx) else None))
        # 저장(블록×셀)
        c = sqlite3.connect(dst)
        try:
            c.executemany("""insert or replace into p43_stage3_eval
                             (market,cutoff,block,cell,conds,n_sel,precision) values(?,?,?,?,?,?,?)""",
                          [(MARKET, cutoff, block, ci, ",".join(GRID[ci]), n, p)
                           for (ci, n, p) in cells])
            c.commit()
        finally:
            c.close()
    # 시간 분리 검증
    out["blocks_disjoint"] = bool(
        not (set(blocks["dev"]) & set(blocks["val"])) and
        not (set(blocks["val"]) & set(blocks["oos"])) and
        not (set(blocks["dev"]) & set(blocks["oos"])))
    out["time_ordered"] = bool(
        (not blocks["dev"] or not blocks["val"] or max(blocks["dev"]) < min(blocks["val"])) and
        (not blocks["val"] or not blocks["oos"] or max(blocks["val"]) < min(blocks["oos"])))
    return out


def ledger_mark(dst, stage, cutoff, status, rows=None, digest=None):
    c = sqlite3.connect(dst)
    try:
        c.execute("""insert into p43_stage_ledger(market,stage,cutoff,status,rows,digest,started_at,finished_at)
                     values(?,?,?,?,?,?,?,?)
                     on conflict(market,stage,cutoff) do update set status=excluded.status,
                       rows=excluded.rows, digest=excluded.digest, finished_at=excluded.finished_at""",
                  (MARKET, stage, cutoff, status, rows, digest, now(),
                   now() if status in ("done", "failed") else None))
        c.commit()
    finally:
        c.close()


def ledger_state(dst, cutoff):
    c = sqlite3.connect(dst)
    try:
        rows = c.execute("select stage,status,rows,digest from p43_stage_ledger where market=? and cutoff=?"
                         " order by stage", (MARKET, cutoff)).fetchall()
        tot = c.execute("select count(*), count(distinct stage||'|'||cutoff) from p43_stage_ledger"
                        " where market=?", (MARKET,)).fetchone()
        return dict(rows=rows, total=tot[0], distinct=tot[1], duplicates=tot[0] - tot[1])
    finally:
        c.close()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None)
    ap.add_argument("--cutoff-hours", type=float, default=4.0,
                    help="마지막 거래일에서 '아직 적재 안 된' 구간 길이(시간)")
    a = ap.parse_args(argv)
    t0 = time.time()
    dst = copy_ledger()
    ensure(dst)
    doc = dict(version="p43_split_pipeline/1.0.0", generated_at=now(), market=MARKET,
               isolated=str(dst.relative_to(WS)), grid=len(GRID), grid_hash=GRID_HASH,
               boundary="운영 원장은 backup API 로 읽기만, 실험은 전부 격리 사본에서")

    # ── 준비: 마지막 거래일의 뒷부분을 '아직 적재 안 된' 구간으로 떼어 source 에 넣는다
    c = sqlite3.connect(dst)
    try:
        last_day = c.execute("select max(day_i) from research_panel where market=?", (MARKET,)).fetchone()[0]
        max_ts = c.execute("select max(bar_ts) from research_panel where market=? and day_i=?",
                           (MARKET, last_day)).fetchone()[0]
        cutoff = int(max_ts)                                  # ①적재·③평가 컷오프(지금 들어온 마지막 봉)
        since = int(max_ts) - int(a.cutoff_hours * 3600)      # '새로 들어온 구간' 시작
        rows = c.execute("""select market,symbol,bar_ts,day_i,json_object('day',day,'tod',tod,'price',price,
                                   'f0',f0,'f1',f1,'f2',f2,'f3',f3,'f4',f4,'f5',f5,'f6',f6,'f7',f7,'f8',f8,
                                   'f9',f9,'f10',f10,'f11',f11,'f12',f12,'f13',f13,'f14',f14,'f15',f15,
                                   'f16',f16,'f17',f17,'lab',lab,'panel_version',panel_version,
                                   'inserted_at',inserted_at)
                            from research_panel where market=? and bar_ts>?""", (MARKET, since)).fetchall()
        c.executemany("insert or replace into p43_stage1_source values(?,?,?,?,?)", rows)
        c.execute("delete from research_panel where market=? and bar_ts>?", (MARKET, since))
        c.commit()
        doc["setup"] = dict(last_day=last_day, cutoff=cutoff, new_from=since, detached_rows=len(rows),
                            panel_rows_after=c.execute("select count(*) from research_panel where market=?",
                                                       (MARKET,)).fetchone()[0],
                            detached_span_hours=round((max_ts - since) / 3600.0, 2),
                            meaning="컷오프 이전 봉만 패널에 있고, 새로 들어온 구간은 source 에 있다(적재 전 상태).")
    finally:
        c.close()

    # ── ④ 강제중단 → 재개 시뮬레이션(적재 2청크 뒤 중단)
    ledger_mark(dst, 1, cutoff, "running")
    crash = stage1_ingest(dst, cutoff, chunk_seconds=400, simulate_crash=True)
    ledger_mark(dst, 1, cutoff, "interrupted", rows=crash.get("inserted"))
    resume = stage1_ingest(dst, cutoff, chunk_seconds=400)
    ledger_mark(dst, 1, cutoff, "done", rows=resume.get("inserted"), digest=None)
    idem = stage1_ingest(dst, cutoff, chunk_seconds=400)   # 같은 컷오프 재실행 → 0행
    doc["stage1"] = dict(crash=crash, resume=resume, idempotent_rerun=idem,
                         idempotent=bool(idem.get("inserted") == 0),
                         no_duplicates=bool(resume.get("panel_rows") == resume.get("panel_distinct")))
    ledger_mark(dst, 2, cutoff, "done")
    s2 = stage2_features(dst, cutoff, since_ts=since)
    doc["stage2"] = s2

    c = sqlite3.connect(dst)
    try:
        blocks = blocks_of(c)
    finally:
        c.close()
    ledger_mark(dst, 3, cutoff, "running")
    s3 = stage3_eval(dst, cutoff, blocks)
    ledger_mark(dst, 3, cutoff, "done", rows=s3.get("rows"), digest=s3.get("digest"))
    doc["stage3"] = s3
    doc["stage4"] = dict(ledger=ledger_state(dst, cutoff),
                         no_duplicate_ledger_rows=bool(ledger_state(dst, cutoff)["duplicates"] == 0))

    # ── 정책 설계(시간순 편입)
    c = sqlite3.connect(dst)
    try:
        blocks2 = blocks_of(c)
    finally:
        c.close()
    doc["policy"] = dict(
        blocks=dict(DEV=dict(days=[min(blocks2["dev"]), max(blocks2["dev"])], n=len(blocks2["dev"])),
                    VAL=dict(days=([min(blocks2["val"]), max(blocks2["val"])] if blocks2["val"] else None),
                             n=len(blocks2["val"])),
                    OOS=dict(days=([min(blocks2["oos"]), max(blocks2["oos"])] if blocks2["oos"] else None),
                             n=len(blocks2["oos"]))),
        current_split=blocks2["meta"],
        rules=[
            "한 날(day_i)은 DEV·VAL·OOS 중 **정확히 한 블록**에만 속한다.",
            "DEV = 확장 창(첫 날 ~ VAL 시작 전날). 오래된 표본을 버리지 않는다.",
            "VAL = DEV 바로 뒤 최근 K일(기본 1일, 2일 이상 쌓이면 2일). 문턱·게이트 조정에만 쓰고 OOS 로 세지 않는다.",
            "OOS = VAL 뒤에 **완결된** 날들. 각 날은 OOS 로 한 번만 평가한다(holdout_history 로 이력 관리).",
            "경계 embargo: DEV|VAL, VAL|OOS 사이에 1일을 비운다(라벨 60분·사건 독립 30분 누출 차단).",
            "새 날 D 가 완결되면: D > VAL끝이면 OOS 대기열로. VAL 이 밀리면 밀려난 날은 DEV 로 흡수(확장).",
            "한 번 DEV 로 들어간 날은 다시 VAL/OOS 가 되지 않는다(미래→과거 누출 금지).",
            "평가 결과는 (cutoff, split_cycle, run_key)로 원장에 남기고, OOS 는 주기당 1회만 소비한다.",
        ],
        migration_to_existing=(
            "현재 운영은 DEV(확장) + HOLD(최근 1~2일, holdout_history 로 재사용 금지) 2블록이다. "
            "3블록으로 가려면 HOLD 바로 앞 1일을 VAL 로 떼어내기만 하면 된다(DEV 끝 = VAL 시작−1, HOLD = OOS). "
            "split_version 을 split/3.0.0 으로 올리고, 기존 run_key·입력 지문 경로는 그대로 둔다."),
        new_data_policy=(
            "새 봉이 들어와도 그 날이 **완결(익일 00:00 이후 + 라벨 전방 60봉 확보)** 되기 전에는 어떤 블록도 "
            "바꾸지 않는다. 완결된 날만 OOS 대기열에 들어가고, 그 전까지 평가는 같은 동결 스냅숏을 재사용한다."),
        reasons=["DEV/VAL/OOS 를 섞으면 성능 추정이 낙관적으로 오염된다(같은 날을 학습·평가에 쓰는 누출).",
                 "확장 DEV 는 표본을 늘리지만 국면 변화에 둔해진다 → VAL 을 굴려 최근 국면 성능을 따로 본다.",
                 "OOS 는 '한 번만' 써야 최종 성능 추정이 정직하다(반복 평가는 사실상 학습이 된다)."])
    doc["checks"] = dict(
        stage1_idempotent=bool(doc["stage1"]["idempotent"]),
        stage1_no_duplicates=bool(doc["stage1"]["no_duplicates"]),
        resume_after_crash=bool(doc["stage1"]["crash"].get("crashed") and not doc["stage1"]["resume"].get("crashed")),
        stage2_cutoff_respected=bool(s2["cutoff_respected"]),
        stage2_censored_recorded=bool(s2["censored"] > 0),
        stage3_grid_272=bool(len(GRID) == 272),
        stage3_blocks_disjoint=bool(s3.get("blocks_disjoint")),
        stage3_time_ordered=bool(s3.get("time_ordered")),
        stage3_all_blocks_evaluated=bool(all((s3["by_block"].get(b, {}) or {}).get("rows", 0) > 0
                                             for b in ("DEV", "VAL", "OOS"))),
        stage4_no_duplicate_ledger=bool(doc["stage4"]["no_duplicate_ledger_rows"]),
        policy_blocks_disjoint=bool(not (set(blocks2["dev"]) & set(blocks2["val"])) and
                                    not (set(blocks2["val"]) & set(blocks2["oos"]))),
    )
    doc["elapsed_s"] = round(time.time() - t0, 1)
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    print(json.dumps(doc["checks"], ensure_ascii=False))
    print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk in ("rows", "cells", "precision_mean", "base_rate")}
                      for k, v in s3.get("by_block", {}).items()}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
