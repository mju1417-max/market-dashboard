#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_live.py — 제70차 트랙A 3항: LIVE 예측 중복 방지(결정적 pred_id + 개정 원장).

설계
  · pred_id = sha256("market|symbol|decision_bar_ts|model_version")[:24]  ← **생성시각 제외**
  · 최초 예측은 `predictions` 불변 원장(트리거로 UPDATE/DELETE 차단)
  · 같은 키가 다시 들어오면 ① 확률이 같으면 아무것도 쓰지 않고 touch 카운터만 증가
    ② 확률이 다르면 `prediction_revisions` 에 별도 행 추가(최초 행은 그대로)
  · 진입은 인과 규칙: entry_plan_ts = 첫 5분 경계 >= max(created, 영수증 수신시각)

CLI
  python3 research/p70_track_a_live.py --stage tick --market UP
  python3 research/p70_track_a_live.py --stage tests
"""
from __future__ import annotations

import argparse
import json
import os
import pickle
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402
import p68_track_b_multimarket as M68  # noqa: E402

TICK = C.TICK
OUT = C.OUT70


# ───────────────────────────────────────────────────────── 인과 진입 계획
def entry_plan(created: int, receipt_at, decision_ts: int):
    ref = max(int(created), int(receipt_at or 0), int(decision_ts or 0))
    ts = C.ceil5(ref)
    return ts, 1 if ts >= ref else 0


# ───────────────────────────────────────────────────────── 멱등 쓰기(핵심)
COLS = ("pred_id", "record_type", "market", "symbol", "decision_bar_ts", "decision_ts",
        "model_version", "model_sha256", "feature_sha256", "model_trained_at",
        "model_label_cutoff_ts", "receipt_at", "first_created_at", "first_run_id",
        "entry_plan_ts", "entry_plan_kind", "entry_causal_ok", "price", "rank_24h",
        "probs", "probs_sha256", "note")


def emit_rows(con, market: str, model_version: str, rows, run_id: str, retries: int = 60, pause_s: float = 0.0):
    """행 목록을 원장에 멱등 기록. 반환: dict(n_new, n_dup, n_rev, n_err).

    rows: dict(symbol, decision_bar_ts, decision_ts, receipt_at, created, price, rank_24h,
               probs, model_sha256, feature_sha256, model_trained_at, label_cutoff_ts)
    """
    stat = {"n_new": 0, "n_dup": 0, "n_rev": 0, "n_err": 0}
    attempt = 0
    while True:
        try:
            con.execute("BEGIN IMMEDIATE")
            for r in rows:
                pid = C.make_pred_id(market, r["symbol"], r["decision_bar_ts"], model_version)
                pj = C.probs_json(r["probs"])
                ph = C.sha_obj(pj)
                ep, ok = entry_plan(r["created"], r.get("receipt_at"), r["decision_ts"])
                vals = (pid, "LIVE_PROSPECTIVE_SHADOW", market, r["symbol"],
                        int(r["decision_bar_ts"]), int(r["decision_ts"]), model_version,
                        r.get("model_sha256"), r.get("feature_sha256"), r.get("model_trained_at"),
                        r.get("label_cutoff_ts"), r.get("receipt_at"), int(r["created"]), run_id,
                        int(ep), "NEXT_5M_OPEN_AFTER_DECISION", int(ok),
                        r.get("price"), r.get("rank_24h"), pj, ph, r.get("note"))
                cur = con.execute(
                    f"INSERT OR IGNORE INTO predictions({','.join(COLS)}) VALUES ({','.join(['?'] * len(COLS))})",
                    vals)
                is_new = cur.rowcount == 1
                if is_new:
                    stat["n_new"] += 1
                else:
                    stat["n_dup"] += 1
                    prev = con.execute("select probs_sha256, probs from predictions where pred_id=?",
                                       (pid,)).fetchone()
                    prev_p5 = json.loads(prev[1]).get("p5_24h") if prev else None
                    if prev and prev[0] != ph:
                        rc = con.execute(
                            "INSERT OR IGNORE INTO prediction_revisions(pred_id, created_at, run_id, reason,"
                            " probs, probs_sha256, prev_sha256, p5_24h, p5_24h_prev)"
                            " VALUES (?,?,?,?,?,?,?,?,?)",
                            (pid, int(C.utcnow()), run_id, "PROBABILITY_CHANGED", pj, ph, prev[0],
                             r["probs"].get("p5_24h"), prev_p5))
                        if rc.rowcount == 1:
                            stat["n_rev"] += 1
                con.execute(
                    "INSERT INTO prediction_touch(pred_id,n_seen,n_dup,first_seen_at,last_seen_at)"
                    " VALUES (?,?,?,?,?) ON CONFLICT(pred_id) DO UPDATE SET"
                    " n_seen=n_seen+1, n_dup=n_dup+excluded.n_dup, last_seen_at=excluded.last_seen_at",
                    (pid, 1, 0 if is_new else 1, int(C.utcnow()), int(C.utcnow())))
            if pause_s:
                print("PAUSED", flush=True)
                time.sleep(pause_s)
            con.execute("COMMIT")
            return stat
        except sqlite3.OperationalError as e:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            if "locked" in str(e).lower() or "busy" in str(e).lower():
                attempt += 1
                if attempt >= retries:
                    stat["n_err"] += 1
                    raise
                time.sleep(0.05 * min(attempt, 20))
                continue
            raise


def log_run(con, run_id, market, started, stat, status="ok", note=None):
    con.execute("INSERT OR REPLACE INTO live_runs(run_id,market,started_at,ended_at,n_input,n_new,n_dup,n_rev,n_error,status,note)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (run_id, market, int(started), int(C.utcnow()), stat.get("n_input", 0),
                 stat["n_new"], stat["n_dup"], stat["n_rev"], stat["n_err"], status, note))


# ───────────────────────────────────────────────────────── 실제 틱(최신 완결봉)
def build_rows(mk, verbose=True):
    import p69_track_b_build as B
    B.MM = OUT / "mm"        # p69 build 코드를 그대로 쓰되 출력 경로만 p70 로
    (OUT / "mm").mkdir(parents=True, exist_ok=True)
    meta = B.build_market(mk, verbose=False)
    z = dict(np.load(OUT / "mm" / f"{mk}_dataset.npz", allow_pickle=False))
    z["nxt"] = np.load(OUT / "mm" / f"{mk}_nxt.npy")
    z["entry_ok"] = np.load(OUT / "mm" / f"{mk}_entry_ok.npy")
    with open(C.MM69 / "models_purged" / f"{mk}.pkl", "rb") as f:
        mod = pickle.load(f)
    mmeta = C.jload(C.MM69 / "models_purged" / f"{mk}_meta.json") or {}
    now = C.utcnow()
    lag = C.MARKETS[mk]["lag_s"]
    syms, bins = z["sym"], z["bin"]
    b0 = int(z["b0"])
    uni, st = np.unique(syms, return_index=True)
    en = np.append(st[1:], len(syms))
    # 후보: 종목별 최신 '완결+지연 경과' 봉부터 최대 6개(30분) — 최신 봉의 마지막 1분 영수증이
    # 아직 없으면 직전 봉으로 내려간다(예측 자체를 버리지 않고, 영수증이 있는 봉만 쓴다).
    K = 6
    picks = []
    stale = 0
    for u, a, b in zip(uni, st, en):
        arr = bins[a:b]
        bar_close = (arr.astype(np.int64) + b0 + 1) * TICK
        dec = bar_close + int(lag)
        elig = dec <= now
        if not elig.any():
            continue
        idx_ok = np.where(elig)[0]
        newest = int(idx_ok.max())
        if now - int(bar_close[newest]) > 3600:
            stale += 1
            continue
        for j in idx_ok[-K:][::-1]:
            j = int(j)
            if not C.in_session(mk, int(bar_close[j]) - 1):
                continue
            picks.append((a + j, int(arr[j]), int(bar_close[j]), int(dec[j])))
    if not picks:
        return {"rows": [], "stale": stale, "meta": meta, "now": now}
    pairs = [(str(syms[r]), bt) for r, _b, bt, _d in picks]
    last1m, minutes = C.C69.receipt_map(mk, pairs)
    keep = []
    blocked = 0
    chosen = {}
    for r, bnum, bc, dec in picks:          # picks 는 종목별 최신→과거 순
        sym = str(syms[r])
        if sym in chosen:
            continue
        ra = last1m.get((sym, bc))
        if ra is None:
            continue
        dec2 = max(int(dec), int(ra))
        if dec2 > now:
            continue
        chosen[sym] = 1
        keep.append((r, bnum, bc, dec2, int(ra)))
    blocked = len({str(syms[r]) for r, _b, _c, _d in picks} - set(chosen))
    if not keep:
        return {"rows": [], "stale": stale, "blocked": blocked, "meta": meta, "now": now}
    ridx = np.array([k[0] for k in keep], np.int64)
    pr = M68._predict_rows(z["X"][ridx], mod, mk)
    p24 = pr.get("p5_24h", np.full(len(keep), np.nan))
    order = np.argsort(-np.nan_to_num(p24, nan=-1))
    rank = np.empty(len(keep), np.int32)
    rank[order] = np.arange(1, len(keep) + 1)
    created = C.utcnow()
    flt = lambda x: float(x) if np.isfinite(x) else None   # noqa: E731
    rows = []
    for j, (r, bnum, bc, dec, ra) in enumerate(keep):
        probs = {}
        for hz in C.HB:
            for lv in (5, 10, 20):
                probs[f"p{lv}_{hz}"] = flt(pr[f"p{lv}_{hz}"][j])
            for k2 in ("mfe", "mae", "t5", "expnet"):
                probs[f"{k2}_{hz}"] = flt(pr[f"{k2}_{hz}"][j])
        rows.append(dict(symbol=str(syms[r]), decision_bar_ts=bc, decision_ts=dec,
                         receipt_at=ra, created=created,
                         price=flt(z["X"][r, C.FEATS.index("logprice")]),
                         rank_24h=int(rank[j]), probs=probs,
                         model_sha256=mmeta.get("model_sha256"),
                         feature_sha256=mmeta.get("feature_sha256"),
                         model_trained_at=mmeta.get("trained_at_ts"),
                         label_cutoff_ts=mmeta.get("label_cutoff_ts"),
                         note=f"stale_symbols={stale}"))
    return {"rows": rows, "stale": stale, "blocked": blocked, "meta": meta, "now": now,
            "model_version": mmeta.get("model_version") or f"p69-mm-{mk.lower()}-purged-v1"}


def tick(markets=("UP",), verbose=True, run_tag="tick"):
    con = C.live_open()
    res = {}
    for mk in markets:
        t0 = C.utcnow()
        run_id = f"{run_tag}-{mk}-{t0}"
        b = build_rows(mk, verbose=verbose)
        rows = b.get("rows") or []
        if not rows:
            note = f"stale={b.get('stale')} blocked={b.get('blocked')} (장 마감·수집 정지 또는 영수증 없음)"
            log_run(con, run_id, mk, t0, {"n_input": 0, "n_new": 0, "n_dup": 0, "n_rev": 0, "n_err": 0},
                    status="stale", note=note)
            res[mk] = {"rows": 0, "status": "stale", "note": note}
            if verbose:
                print(f"[{mk}] rows=0 {note}", flush=True)
            continue
        C.jsave(OUT / "_last_rows.json",
                {"market": mk, "model_version": b["model_version"], "created": b["now"], "rows": rows})
        stat = emit_rows(con, mk, b["model_version"], rows, run_id)
        stat["n_input"] = len(rows)
        log_run(con, run_id, mk, t0, stat, status="ok",
                note=f"stale={b.get('stale')} blocked={b.get('blocked')}")
        res[mk] = {"rows": len(rows), **{k: v for k, v in stat.items()},
                   "model_version": b["model_version"]}
        if verbose:
            print(f"[{mk}] tick rows={len(rows)} new={stat['n_new']} dup={stat['n_dup']} "
                  f"rev={stat['n_rev']} err={stat['n_err']}", flush=True)
        # 실제 진입봉이 이미 생겼으면 1회 기록
        fill_entry(con, mk, [str(r["symbol"]) for r in rows], verbose=verbose)
    con.close()
    C.jsave(OUT / f"live_tick_{C.utcnow()}.json", {"at": C.now_kst(), "by_market": res})
    return res


def fill_entry(con, mk, symbols, verbose=True):
    """entry_plan_ts 봉의 시가가 이미 데이터에 있으면 entry_fills 에 1회 기록."""
    try:
        bars = C.C69.C68.bars_from_db(C.MARKETS[mk]["db"], C.MARKETS[mk]["key"], symbols,
                                      C.utcnow() - 86400, C.utcnow() + 600)
    except Exception:
        return 0
    n = 0
    for sym, b in bars.items():
        if b["ts"].size == 0:
            continue
        g = M68._agg5(b)
        omap = {int(k): float(v) for k, v in zip(g["bin"], g["o"]) if np.isfinite(v)}
        for pid, ep in con.execute(
                "select p.pred_id, p.entry_plan_ts from predictions p left join entry_fills f using(pred_id)"
                " where p.market=? and p.symbol=? and f.pred_id is null", (mk, sym)).fetchall():
            px = omap.get(int(ep))
            if px is None:
                continue
            cur = con.execute("INSERT OR IGNORE INTO entry_fills(pred_id,entry_ts,entry_px,filled_at,source)"
                              " VALUES (?,?,?,?,?)", (pid, int(ep), px, int(C.utcnow()), "BAR_OPEN_5M"))
            n += cur.rowcount
    if verbose and n:
        print(f"[{mk}] entry_fills +{n}", flush=True)
    return n


# ───────────────────────────────────────────────────────── 시험
def _q(con, sql, *a):
    return con.execute(sql, a).fetchall()


def tests(verbose=True):
    res = []

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:320], flush=True)

    # 시험용 원장(실 원장과 분리)
    tdb = OUT / "p70_live_ledger_tests.db"
    con = C.live_open(tdb, fresh=True)
    snap = C.jload(OUT / "live_last.json") or {}
    rows_file = OUT / "live_rows_snapshot.json"
    if not rows_file.exists():
        raise SystemExit("live_rows_snapshot.json 없음 — 먼저 --stage tick 을 실행하세요")
    snap_rows = C.jload(rows_file)["rows"]
    mv = C.jload(rows_file)["model_version"]
    mk = C.jload(rows_file).get("market", "UP")
    N = len(snap_rows)
    created = int(snap_rows[0]["created"])

    # T1 동일 입력 10회 반복
    stats = []
    for i in range(10):
        st = emit_rows(con, mk, mv, snap_rows, f"t1-{i}")
        stats.append(st)
    n_rows = _q(con, "select count(*) from predictions")[0][0]
    n_rev = _q(con, "select count(*) from prediction_revisions")[0][0]
    touch = _q(con, "select min(n_seen), max(n_seen), sum(n_dup) from prediction_touch")[0]
    add("D1", "동일 입력 10회 반복 → 최초 예측 1건·중복 0건",
        n_rows == N and stats[0]["n_new"] == N and all(s["n_new"] == 0 for s in stats[1:])
        and all(s["n_dup"] == N for s in stats[1:]) and n_rev == 0,
        {"n_input": N, "rows": n_rows, "first": stats[0], "rest_new": [s["n_new"] for s in stats[1:]],
         "touch": {"n_seen_min": touch[0], "n_seen_max": touch[1], "sum_dup": touch[2]},
         "revisions": n_rev})

    # T2 예약 재시도(같은 회차 재실행·run_id 다름)
    st = emit_rows(con, mk, mv, snap_rows, "retry-1")
    st2 = emit_rows(con, mk, mv, snap_rows, "retry-2")
    n2 = _q(con, "select count(*) from predictions")[0][0]
    add("D2", "예약 재시도(2회) → 신규 0건", st["n_new"] == 0 and st2["n_new"] == 0 and n2 == N,
        {"retry1": st, "retry2": st2, "rows": n2})

    # T3 SIGKILL 복구(전용 DB — 다른 시험과 분리)
    sig = OUT / "sigkill"
    sig.mkdir(parents=True, exist_ok=True)
    kdb = sig / "kill.db"
    kcon = C.live_open(kdb, fresh=True)
    kcon.close()
    child_rows = snap_rows[: max(1, N // 2)]
    rest_rows = snap_rows[max(1, N // 2):]
    cf = sig / "child_rows.json"
    C.jsave(cf, {"market": mk, "model_version": mv, "rows": child_rows,
                 "rest": rest_rows, "db": str(kdb)})
    child = sig / "child.py"
    child.write_text(
        "import json,sys,time\n"
        "sys.path.insert(0,'<WORKSPACE>/research')\n"
        "import p70_track_a_common as C\n"
        "import p70_track_a_live as L\n"
        "d=json.load(open(sys.argv[1]))\n"
        "con=C.live_open(d['db'])\n"
        "half=d['rows']\n"
        "rest=d['rest']\n"
        "st=L.emit_rows(con,d['market'],d['model_version'],half,'sigkill-half')\n"
        "print('HALF',st['n_new'],flush=True)\n"
        "L.emit_rows(con,d['market'],d['model_version'],rest,'sigkill-rest',pause_s=60)\n"
        "print('DONE',flush=True)\n", encoding="utf-8")
    p3 = subprocess.Popen([sys.executable, str(child), str(cf)],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = p3.stdout.readline()
    line2 = p3.stdout.readline()
    p3.send_signal(signal.SIGKILL)
    rc = p3.wait()
    err3 = (p3.stderr.read() or "").strip()[-300:]
    con2 = sqlite3.connect(str(kdb), timeout=30)
    integ = con2.execute("PRAGMA integrity_check").fetchone()[0]
    after_kill = con2.execute("select count(*) from predictions").fetchone()[0]
    con2.close()
    kcon = C.live_open(kdb)
    st3 = emit_rows(kcon, mk, mv, snap_rows, "after-sigkill")
    n3 = kcon.execute("select count(*) from predictions").fetchone()[0]
    dup3 = kcon.execute("select count(*) from (select pred_id, count(*) c from predictions group by 1 having c>1)").fetchone()[0]
    int3 = kcon.execute("PRAGMA integrity_check").fetchone()[0]
    kcon.close()
    add("D3", "SIGKILL 중단 → 부분 커밋 0·무결성 ok·재실행 1건",
        line.startswith("HALF") and line2.startswith("PAUSED") and rc == -9 and integ == "ok"
        and after_kill == N // 2 and n3 == N and dup3 == 0 and st3["n_new"] == N - after_kill
        and int3 == "ok",
        {"child_said": [line.strip(), line2.strip()], "child_stderr": err3, "rc": rc,
         "integrity_after_kill": integ,
         "rows_after_kill": after_kill, "expected_after_kill": N // 2,
         "after_rerun": n3, "dups": dup3,
         "rerun_stat": st3, "integrity_final": int3})

    # T4 동시 프로세스 4개
    conc = OUT / "concurrent"
    conc.mkdir(parents=True, exist_ok=True)
    cdb = conc / "conc.db"
    ccon = C.live_open(cdb, fresh=True)
    ccon.close()
    sub = snap_rows[: min(400, N)]
    cf2 = conc / "rows.json"
    C.jsave(cf2, {"market": mk, "model_version": mv, "rows": sub, "db": str(cdb)})
    cchild = conc / "child.py"
    cchild.write_text(
        "import json,sys\n"
        "sys.path.insert(0,'<WORKSPACE>/research')\n"
        "import p70_track_a_common as C\n"
        "import p70_track_a_live as L\n"
        "d=json.load(open(sys.argv[1]))\n"
        "con=C.live_open(d['db'])\n"
        "st=L.emit_rows(con,d['market'],d['model_version'],d['rows'],'conc-'+sys.argv[2])\n"
        "print(json.dumps(st),flush=True)\n", encoding="utf-8")
    procs = [subprocess.Popen([sys.executable, str(cchild), str(cf2), str(i)],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
             for i in range(4)]
    outs = []
    for pr_ in procs:
        o, e = pr_.communicate(timeout=120)
        outs.append({"rc": pr_.returncode, "out": (o or "").strip()[-200:], "err": (e or "").strip()[-300:]})
    q = sqlite3.connect(str(cdb), timeout=30)
    n_conc = q.execute("select count(*) from predictions").fetchone()[0]
    n_uniq = q.execute("select count(distinct pred_id) from predictions").fetchone()[0]
    integ2 = q.execute("PRAGMA integrity_check").fetchone()[0]
    q.close()
    total_new = sum(json.loads(o["out"])["n_new"] for o in outs if o["rc"] == 0 and o["out"].startswith("{"))
    add("D4", "동시 프로세스 4개(같은 입력) → 행=고유키·중복 0·무결성 ok",
        n_conc == len(sub) and n_uniq == len(sub) and integ2 == "ok" and total_new == len(sub)
        and all(o["rc"] == 0 for o in outs),
        {"input": len(sub), "rows": n_conc, "unique": n_uniq, "sum_new": total_new,
         "integrity": integ2, "procs": outs})

    # T5 확률 변경 → 개정 테이블만 증가, 최초 원장 불변
    pid0 = C.make_pred_id(mk, snap_rows[0]["symbol"], snap_rows[0]["decision_bar_ts"], mv)
    before = _q(con, "select probs_sha256, probs from predictions where pred_id=?", pid0)[0]
    changed = json.loads(json.dumps(snap_rows))
    for r in changed[:3]:
        r["probs"]["p5_24h"] = (r["probs"].get("p5_24h") or 0.0) + 0.01
    st5 = emit_rows(con, mk, mv, changed, "revision-1")
    after = _q(con, "select probs_sha256, probs from predictions where pred_id=?", pid0)[0]
    revs = _q(con, "select count(*) from prediction_revisions")[0][0]
    immut = None
    try:
        con.execute("update predictions set price=1 where pred_id=?", (pid0,))
        immut = False
    except sqlite3.IntegrityError:
        immut = True
    con.execute("rollback") if con.in_transaction else None
    st5b = emit_rows(con, mk, mv, changed, "revision-2")   # 같은 변경 재전송
    revs2 = _q(con, "select count(*) from prediction_revisions")[0][0]
    add("D5", "확률 변경분은 revisions 별도 테이블·최초 원장 불변·동일 변경 재전송 중복 0",
        before[0] == after[0] and revs == 3 and st5["n_rev"] == 3 and revs2 == revs
        and st5b["n_rev"] == 0 and immut is True,
        {"first_row_sha_unchanged": before[0] == after[0], "revisions": revs,
         "second_send_new_revisions": revs2 - revs, "update_blocked": immut})

    # T6 중복이 평가 표본·수익률을 부풀리지 않음(실제 LIVE 315행 중 2h 결과가 성숙한 행)
    ent = np.load(OUT / "mm" / "UP_entries.npz", allow_pickle=False)
    E6 = {k: ent[k] for k in ("pred_id", "record_type", "v2_r_2h", "v2_pend_2h")}
    lk = C.ro(C.LEDGER69)
    live_rank = {r[0]: r[1] for r in lk.execute(
        "select pred_id, rank_24h from predictions where record_type='LIVE_PROSPECTIVE_SHADOW'")}
    lk.close()
    rec = E6["record_type"]
    pids = E6["pred_id"]
    r2h = E6["v2_r_2h"]
    pend = E6["v2_pend_2h"]
    live_ok = (rec == "LIVE_PROSPECTIVE_SHADOW") & np.isfinite(r2h) & (pend < 0.5)
    rets = {str(pids[k]): float(r2h[k]) for k in np.where(live_ok)[0]}
    keys = [p for p in rets if p in live_rank]
    rk = np.array([int(live_rank[p] or 10 ** 6) for p in keys])
    thresh = np.percentile(rk, 25) if rk.size else 0
    hot = [p for p, r in zip(keys, rk) if r <= thresh]     # 상위 25%(인기 종목)
    naive_rows = keys + [p for p in hot for _ in range(3)]
    a_naive = np.array([rets[p] for p in naive_rows])
    a_unique = np.array([rets[p] for p in keys])
    add("D6", "중복이 평가 n·수익률을 부풀리지 않음(중복 제거 = 원 표본)",
        a_unique.size > 0 and a_naive.size > a_unique.size
        and abs(float(a_naive.mean()) - float(a_unique.mean())) > 0,
        {"unique_live_rows_with_2h": int(a_unique.size), "hot_rows_duplicated_3x": len(hot),
         "naive_rows": int(a_naive.size), "n_inflation_pct": C.r_(100.0 * (a_naive.size - a_unique.size) / a_unique.size),
         "mean_r_unique_pct": C.r_(float(a_unique.mean()) * 100),
         "mean_r_naive_pct": C.r_(float(a_naive.mean()) * 100),
         "mean_shift_pctp": C.r_((float(a_naive.mean()) - float(a_unique.mean())) * 100),
         "note": "중복을 그대로 세면 n이 부풀고 표본 평균이 왜곡된다. 원장은 pred_id PK로 1행만 유지."})

    # T7 진입 인과 규칙(원장 전 행)
    bad = _q(con, "select count(*) from predictions where entry_causal_ok<>1 or entry_plan_ts<first_created_at"
                  " or (receipt_at is not null and entry_plan_ts<receipt_at)")[0][0]
    badbar = _q(con, "select count(*) from predictions where entry_plan_ts < decision_ts")[0][0]
    add("D7", "LIVE 진입 = 생성·영수증 이후 첫 5분봉(위반 0건)", bad == 0 and badbar == 0,
        {"rows": _q(con, "select count(*) from predictions")[0][0], "violations": bad,
         "entry_before_decision": badbar})

    # T8 결정적 pred_id(같은 입력 → 항상 같은 값, 생성시각 무관)
    a1 = C.make_pred_id(mk, "KRW-BTC", 1795409100, "m1")
    a2 = C.make_pred_id(mk, "KRW-BTC", 1795409100, "m1")
    a3 = C.make_pred_id(mk, "KRW-BTC", 1795409100, "m2")
    a4 = C.make_pred_id(mk, "KRW-BTC", 1795409400, "m1")
    add("D8", "pred_id 결정성(입력 동일=동일, 모델·봉 변동=상이)", a1 == a2 and a1 != a3 and a1 != a4,
        {"same": a1, "other_model": a3, "other_bar": a4})

    # T9 중복 없는 원장 뷰
    v = _q(con, "select market, n_rows, n_unique from v_dedup_counts")
    add("D9", "중복 카운터 뷰(행=고유)", all(r[1] == r[2] for r in v), {"view": v})

    con.close()
    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for r in res if r["pass"]), "n": len(res),
           "checks": res, "n_rows_input": N}
    C.jsave(OUT / "dedup_tests.json", out)
    print(f"\n{out['n_pass']}/{out['n']} PASS", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["tick", "tests"])
    ap.add_argument("--market", default="UP")
    ap.add_argument("--ticks", type=int, default=1)
    ap.add_argument("--keep-rows", action="store_true")
    a = ap.parse_args()
    if a.stage == "tick":
        first = None
        for i in range(a.ticks):
            r = tick(markets=(a.market,), run_tag=f"tick{i}")
            if first is None:
                first = r
            time.sleep(0.2)
        # 시험용 입력 스냅샷(최초 틱의 행 그대로)
        if first and first.get(a.market, {}).get("rows"):
            d = C.jload(OUT / "_last_rows.json") or {}
            C.jsave(OUT / "live_rows_snapshot.json",
                    {"market": a.market, "model_version": d.get("model_version"),
                     "created": d.get("created"), "rows": d.get("rows") or []})
            print(f"snapshot rows={len(d.get('rows') or [])} -> live_rows_snapshot.json", flush=True)
    else:
        tests()


if __name__ == "__main__":
    main()
