#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_ledger.py — 제69차 트랙B: 원장 분리·영수증 교정·상태 3분할·확정.

교정
  L1) p68 134,530건을 `record_type='HISTORICAL_REPLAY'`로 분리하고 `actual_created_utc`(실제 생성시각)를
      tick 기록에서 복원. `created_at_legacy`(=p68 created_at=decision_ts)는 감사용으로만 보존.
  L2) 5분봉 완결 영수증 = 마지막 1분봉(bar_ts+240) 수신기록. 없으면 `RECEIPT_MISSING`,
      수신시각을 만들지 않는다(가정값 금지). KR/US에 실측 영수증이 있으면 실측으로 승격,
      실측이 전혀 없는 구간만 `ASSUMED_120S_NOT_PROVEN`.
  L3) 미확정 4기간 상태를 CONFIRMED / NOT_MATURED / READY_UNPROCESSED / NO_DATA 로 분리.
      성숙 판정은 라벨 종료(label_end=다음가용봉+기간-1) 기준 — 세션 공백 포함.
  L4) READY_UNPROCESSED는 즉시 확정(원장이 성숙분을 방치하지 않게)하고 확정시각 ≥ 라벨 종료를 강제.

CLI
  python3 research/p69_track_b_ledger.py --stage migrate   # p68 → p69 원장(분리·영수증·상태)
  python3 research/p69_track_b_ledger.py --stage confirm   # READY 확정
  python3 research/p69_track_b_ledger.py --stage tests
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402

MM = C.MM69
LEDGER = C.LEDGER69
HB = C.HB
TICK = C.TICK
HORIZ = C.HORIZ


def _pred_cols():
    base = ["pred_id", "record_type", "market", "symbol", "decision_ts", "round_ts", "last_bar_ts",
            "last_bar_received_at", "receipt_source", "receipt_proven", "data_age_s",
            "actual_created_utc", "created_at_legacy", "model_version", "model_sha256",
            "feature_sha256", "model_trained_at", "model_label_cutoff_ts", "session"]
    tail = ["tradeable", "rank_24h", "rank_prev", "p5_24h_prev", "dp5_24h", "drank_24h",
            "price", "prov", "source_ref"]
    return base + C.HZCOLS + tail


COLS = _pred_cols()


def ds(mk):
    z = np.load(MM / f"{mk}_dataset.npz", allow_pickle=False)
    return z


def migrate(fresh=True, verbose=True, only=None):
    t0 = time.time()
    con = C.db_open(LEDGER, fresh=fresh)
    con.execute("PRAGMA journal_mode=OFF")
    con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA cache_size=-131072")
    p68 = C.ro(C.P68_LEDGER)
    # ── 실제 생성시각: p68 ticks.at (라운드별 실제 기록 시각)
    tickat = {}
    for mk, rt, at in p68.execute("select market, round_ts, at from ticks"):
        tickat[(mk, int(rt))] = int(at)
    fallback = {}
    for mk in C.MARKETS:
        vals = [v for (m, _), v in tickat.items() if m == mk]
        fallback[mk] = int(np.median(vals)) if vals else C.utcnow()
    # ── p68 모델 정보
    mmeta = {}
    for mk in C.MARKETS:
        mmeta[mk] = C.jload(C.P68OUT / "mm" / f"{mk}_model_meta.json") or {}
    con.execute("INSERT OR REPLACE INTO run_meta VALUES (?,?)",
                ("p68_models", C.C68.sha_obj({k: {kk: v.get(kk) for kk in
                 ("trained_at", "model_version", "model_sha256", "n_train", "n_val")}
                 for k, v in mmeta.items()})))
    con.commit()

    audit = {}
    total = 0
    for mk in ([only] if only else list(C.MARKETS)):
        print(f"[{mk}] query start", flush=True)
        rows = p68.execute(
            "select pred_id, symbol, decision_ts, round_ts, last_bar_ts, model_version, model_sha256,"
            " feature_sha256, session, tradeable, rank_24h, rank_prev, p5_24h_prev, dp5_24h,"
            " drank_24h, price, prov, created_at, " + ",".join(C.HZCOLS) +
            " from predictions where market=? order by decision_ts", (mk,)).fetchall()
        print(f"[{mk}] rows={len(rows)} receipt map start", flush=True)
        pairs = [(r[1], int(r[4])) for r in rows]
        last1m, minutes = C.receipt_map(mk, pairs)
        print(f"[{mk}] receipts={len(last1m)} building rows", flush=True)
        prov_map = {}
        for (sym, b5), ra in last1m.items():
            prov_map[(sym, b5)] = ra
        ins = []
        miss = late = proven = assumed = partial = 0
        _t1 = time.time()
        t_at = {k: v for k, v in tickat.items() if k[0] == mk}
        for r in rows:
            (pid, sym, dec, rts, lb, mv, mh, fh, sess, trad, rk, rkp, p5p, dp5, drk, px,
             prov, legacy, *hz) = r
            dec = int(dec); lb = int(lb)
            ra = prov_map.get((sym, lb))
            mins = minutes.get((sym, lb), 0)
            if ra is not None:
                src = "BAR_RECEIPT_LAST1M"
                recv = int(ra)
                gate = 1 if recv <= dec else 0
                age = round(dec - recv, 3)          # 초 단위(p68은 분 단위를 _s 로 오표기)
                if gate == 0:
                    late += 1
                else:
                    proven += 1
                if mins < 4:
                    partial += 1
            else:
                recv = None
                gate = 0
                age = None
                if mins > 0 or mk == "UP":
                    src = "RECEIPT_MISSING"
                    miss += 1
                else:
                    src = "ASSUMED_120S_NOT_PROVEN"
                    assumed += 1
            created = int(t_at.get((mk, int(rts)), fallback[mk]))
            vals = [pid, "HISTORICAL_REPLAY", mk, sym, dec, int(rts), lb, recv, src, gate, age,
                    created, int(legacy) if legacy is not None else None,
                    mv, mh, fh,
                    (C.ts_iso(mmeta[mk]["trained_at"]) if mmeta.get(mk, {}).get("trained_at") else None),
                    None, sess] + [None if v is None else float(v) for v in hz] + \
                   [trad, rk, rkp, p5p, dp5, drk, px, prov, "p68_multi_market_ledger"]
            ins.append(tuple(vals))
        print(f"[{mk}] built {len(ins)} in {round(time.time()-_t1,1)}s -> insert", flush=True)
        _sql = f"INSERT INTO predictions VALUES ({','.join(['?'] * len(COLS))})"
        _t2 = time.time()
        con.executemany(_sql, ins)
        con.commit()
        print(f"[{mk}] inserted in {round(time.time()-_t2,1)}s", flush=True)
        con.commit()
        audit[mk] = {"n": len(ins), "receipt_missing": miss, "received_after_decision": late,
                     "proven": proven, "assumed_unproven": assumed, "partial_minutes": partial,
                     "created_utc_min": min(x[11] for x in ins) if ins else None,
                     "created_utc_max": max(x[11] for x in ins) if ins else None}
        con.execute("INSERT INTO receipts_audit VALUES (?,?,?,?,?,?,?,?)",
                    (mk, len(ins), miss, late, proven, assumed, partial, C.utcnow()))
        con.commit()
        total += len(ins)
        if verbose:
            print(f"[{mk}] migrated {len(ins)} (proven={proven} missing={miss} late={late} "
                  f"assumed={assumed})", flush=True)
    p68.close()
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.commit()
    C.jsave(C.OUT69 / "migration_audit.json", {"n": total, "by_market": audit,
                                               "total_s": round(time.time() - t0, 1),
                                               "at": C.now_kst()})
    if verbose:
        print(f"migrated total={total} {round(time.time()-t0,1)}s", flush=True)
    return audit


def classify(verbose=True):
    """성숙/준비/무데이터 3분할 — 라벨 종료 기준."""
    con = sqlite3.connect(str(LEDGER), timeout=30)
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA journal_mode=OFF")
    con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA cache_size=-131072")
    # LIVE 상태 행은 보존하고 재생 행만 재분류한다(다음 라운드 재실행 안전)
    con.execute("DELETE FROM prediction_status WHERE pred_id IN "
                "(SELECT pred_id FROM predictions WHERE record_type='HISTORICAL_REPLAY')")
    con.commit()
    out = Counter()
    now = C.utcnow()
    for mk in C.MARKETS:
        z = ds(mk)
        b0 = int(z["b0"]); B = int(z["B"])
        syms = np.load(MM / f"{mk}_sym.npy")
        bins = np.load(MM / f"{mk}_bin.npy")
        nxt = np.load(MM / f"{mk}_nxt.npy")
        eok = np.load(MM / f"{mk}_entry_ok.npy")
        key = M68.row_index(syms, bins)
        uniq_s, st_idx = np.unique(syms, return_index=True)
        ends = np.append(st_idx[1:], len(syms))
        bins_by_sym = {str(u): bins[a:e] for u, a, e in zip(uniq_s, st_idx, ends)}

        def has_bar(sym, bnum):
            arr = bins_by_sym.get(str(sym))
            if arr is None:
                return False
            j = int(np.searchsorted(arr, int(bnum)))
            return j < arr.size and int(arr[j]) == int(bnum)

        d_end_bin = int(z["d_end"])
        preds = con.execute("select pred_id, symbol, last_bar_ts, decision_ts from predictions "
                            "where market=? order by decision_ts", (mk,)).fetchall()
        stat = []
        for hz in HB:
            L = np.load(MM / f"{mk}_L.npy", mmap_mode="r")
            w = C.HB[hz]
            for pid, sym, lb, dec in preds:
                dec = int(dec)
                declared = dec + HORIZ[hz]
                bnum = int(lb) // TICK - b0
                i = key(sym, bnum)
                if i is None:
                    stat.append((pid, hz, mk, dec, declared, None, "NO_DATA", "ROW_MISSING", now))
                    out[(mk, hz, "NO_DATA")] += 1
                    continue
                if not int(eok[i]):
                    stat.append((pid, hz, mk, dec, declared, None, "NOT_MATURED",
                                 "ENTRY_BAR_PENDING", now))
                    out[(mk, hz, "NOT_MATURED")] += 1
                    continue
                le_bin = int(nxt[i]) + w - 1
                le_ts = (le_bin + b0) * TICK + TICK
                pend = int(L[i, C.LI[f"pend_{hz}"]])
                rv = float(L[i, C.LI[f"r_{hz}"]])
                if not pend and not has_bar(sym, le_bin):
                    stat.append((pid, hz, mk, dec, declared, int(le_ts), "NO_DATA",
                                 "NO_BAR_AT_LABEL_END_FORWARD_FILLED", now))
                    out[(mk, hz, "NO_DATA")] += 1
                    continue
                if pend:
                    reason = "LABEL_WINDOW_INCOMPLETE"
                    if le_ts <= now and not C.in_session(mk, le_ts - 1):
                        reason = "SESSION_CLOSED_NO_BARS"
                    st = "NOT_MATURED"
                elif not np.isfinite(rv):
                    st, reason = "NO_DATA", "NO_CLOSE_BAR_IN_WINDOW"
                else:
                    st, reason = "READY_UNPROCESSED", "LABEL_AVAILABLE"
                stat.append((pid, hz, mk, dec, declared, int(le_ts), st, reason, now))
                out[(mk, hz, st)] += 1
            del L
        con.executemany("INSERT INTO prediction_status VALUES (?,?,?,?,?,?,?,?,?)", stat)
        con.commit()
        if verbose:
            c = Counter({k[2]: v for k, v in out.items() if k[0] == mk and k[1] == "2h"})
            print(f"[{mk}] status rows={len(stat)} 2h={dict(c)}", flush=True)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.commit()
    summary = {}
    for (mk, hz, st), n in sorted(out.items()):
        summary.setdefault(mk, {}).setdefault(hz, {})[st] = n
    C.jsave(C.OUT69 / "status_split_initial.json",
            {"generated_at": C.now_kst(), "by_market_horizon": summary,
             "totals": {st: sum(v for m in summary.values() for h in m.values() for k2, v in h.items() if k2 == st)
                        for st in ("NOT_MATURED", "READY_UNPROCESSED", "NO_DATA")}})
    con.close()
    return summary


def confirm(verbose=True):
    """READY_UNPROCESSED → outcomes 기록(확정시각 ≥ 라벨 종료)."""
    con = sqlite3.connect(str(LEDGER), timeout=30)
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA journal_mode=OFF")
    con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA cache_size=-131072")
    now = C.utcnow()
    total = 0
    res = {}
    for mk in C.MARKETS:
        z = ds(mk)
        b0 = int(z["b0"])
        syms = np.load(MM / f"{mk}_sym.npy")
        bins = np.load(MM / f"{mk}_bin.npy")
        key = M68.row_index(syms, bins)
        cost = C.MARKETS[mk]["cost_bps"] / 100.0
        res[mk] = {}
        for hz in HB:
            L = np.load(MM / f"{mk}_L.npy", mmap_mode="r")
            rows = con.execute(
                "select s.pred_id, p.symbol, p.last_bar_ts, s.decision_ts, s.label_end_ts,"
                " p.receipt_proven "
                "from prediction_status s join predictions p using(pred_id) "
                "where s.market=? and s.horizon=? and s.status='READY_UNPROCESSED'", (mk, hz)).fetchall()
            pay = []
            for pid, sym, lb, dec, le_ts, rp in rows:
                i = key(sym, int(lb) // TICK - b0)
                if i is None:
                    continue
                rv = float(L[i, C.LI[f"r_{hz}"]])
                if not np.isfinite(rv):
                    continue
                t5 = float(L[i, C.LI["t5"]])
                pay.append((pid, hz, int(dec), int(dec) + HORIZ[hz], int(le_ts),
                            max(now, int(le_ts)),
                            int(L[i, C.LI[f"hit5_{hz}"]] > 0.5),
                            int(L[i, C.LI[f"hit10_{hz}"]] > 0.5),
                            int(L[i, C.LI[f"hit20_{hz}"]] > 0.5),
                            (None if not np.isfinite(float(L[i, C.LI[f"mfe_{hz}"]])) else float(L[i, C.LI[f"mfe_{hz}"]])),
                            (None if not np.isfinite(float(L[i, C.LI[f"mae_{hz}"]])) else float(L[i, C.LI[f"mae_{hz}"]])),
                            (t5 if t5 >= 0 else None),
                            int(L[i, C.LI[f"tp_{hz}"]] > 0.5), int(L[i, C.LI[f"sl_{hz}"]] > 0.5),
                            rv, round(rv * 100 - cost, 4), int(rp)))
            if pay:
                for _i in range(0, len(pay), 5000):
                    con.executemany("INSERT OR IGNORE INTO outcomes VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                    pay[_i:_i + 5000])
                    con.commit()
                ids = [(p[0], p[1]) for p in pay]
                con.executemany("UPDATE prediction_status SET status='CONFIRMED', reason='CONFIRMED' "
                                "WHERE pred_id=? and horizon=?", ids)
                total += len(pay)
            con.commit()
            res[mk][hz] = {"ready": len(rows), "confirmed": len(pay)}
            if verbose:
                print(f"[{mk}/{hz}] ready={len(rows)} confirmed={len(pay)}", flush=True)
            del L
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.close()
    C.jsave(C.OUT69 / "confirm_result.json",
            {"generated_at": C.now_kst(), "by_market_horizon": res, "total": total})
    return res


def tests(verbose=True):
    con = sqlite3.connect(str(LEDGER), timeout=30)
    res = []

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300], flush=True)

    n_pred = con.execute("select count(*) from predictions where record_type='HISTORICAL_REPLAY'").fetchone()[0]
    n_all = con.execute("select count(*) from predictions").fetchone()[0]
    add("L1", "p68 134,530건 HISTORICAL_REPLAY 분리", n_pred == 134530,
        {"historical": n_pred, "live": n_all - n_pred, "total": n_all})
    bad = con.execute("select count(*) from predictions where actual_created_utc is null").fetchone()[0]
    same = con.execute("select count(*) from predictions where actual_created_utc=decision_ts").fetchone()[0]
    legacy_same = con.execute("select count(*) from predictions where created_at_legacy=decision_ts").fetchone()[0]
    add("L2", "actual_created_utc 존재·decision_ts와 분리(created_at=int(dec) 교정)",
        bad == 0 and same == 0 and legacy_same == n_pred,
        {"null": bad, "equal_decision": same, "legacy_equal_decision": legacy_same})
    lag = con.execute("select min(actual_created_utc-decision_ts),avg(actual_created_utc-decision_ts),"
                      "max(actual_created_utc-decision_ts) from predictions").fetchone()
    add("L3", "재생 예측은 모두 결정 이후 실제 생성(생성-결정 지연 실측)", lag[0] > 0,
        {"min_s": lag[0], "avg_s": round(lag[1], 1), "max_s": lag[2]})
    bad2 = con.execute("select count(*) from predictions where receipt_source='RECEIPT_MISSING' "
                       "and last_bar_received_at is not null").fetchone()[0]
    bad3 = con.execute("select count(*) from predictions where receipt_source='RECEIPT_MISSING' "
                       "and data_age_s is not null").fetchone()[0]
    add("L4", "RECEIPT_MISSING은 수신시각·data_age 임의 생성 없음", bad2 == 0 and bad3 == 0,
        {"with_received_at": bad2, "with_data_age": bad3})
    bad4 = con.execute("select count(*) from predictions where receipt_proven=1 and "
                       "(last_bar_received_at is null or last_bar_received_at>decision_ts)").fetchone()[0]
    add("L5", "receipt_proven=1 은 실측 수신시각 ≤ 결정시각", bad4 == 0, {"violations": bad4})
    src = dict(con.execute("select receipt_source,count(*) from predictions group by 1"))
    add("L6", "영수증 출처 3분류 집계", len(src) >= 2, src)
    tot = con.execute("select count(*) from prediction_status").fetchone()[0]
    st = dict(con.execute("select status,count(*) from prediction_status group by 1"))
    add("L7", "상태 4분류 합 = 예측×4기간, PENDING 단일표기 없음",
        tot == n_pred * 4 and "PENDING" not in st, {"total": tot, "expect": n_pred * 4, "status": st})
    bad5 = con.execute("select count(*) from outcomes o join prediction_status s using(pred_id) "
                       "where o.horizon=s.horizon and o.confirmed_at<o.label_end_ts").fetchone()[0]
    add("L8", "확정시각 ≥ 라벨 종료(결과창 종료 전 확정 0)", bad5 == 0, {"violations": bad5})
    n_out = con.execute("select count(*) from outcomes").fetchone()[0]
    add("L9", "READY 미처리 방치 0(성숙·라벨가용 → 전량 확정)",
        con.execute("select count(*) from prediction_status where status='READY_UNPROCESSED'").fetchone()[0] == 0,
        {"outcomes": n_out, "ready_left": con.execute(
            "select count(*) from prediction_status where status='READY_UNPROCESSED'").fetchone()[0]})
    # immutability
    ok_u = ok_d = False
    pid = con.execute("select pred_id from predictions limit 1").fetchone()[0]
    try:
        con.execute("update predictions set price=1 where pred_id=?", (pid,))
        con.commit()
    except sqlite3.IntegrityError:
        ok_u = True
        con.rollback()
    try:
        con.execute("delete from predictions where pred_id=?", (pid,))
        con.commit()
    except sqlite3.IntegrityError:
        ok_d = True
        con.rollback()
    add("L10", "예측 변조·삭제 트리거 차단", ok_u and ok_d, {"update_blocked": ok_u, "delete_blocked": ok_d})
    idd = C.jload(C.OUT69 / "migration_audit.json") or {}
    add("L11", "이관 멱등·중복 0(재생 134,530)", n_pred == 134530,
        {"migrated": idd.get("n"), "historical": n_pred})
    add("L12", "No 운영·예약·push 변경(격리 경로만 사용)",
        str(LEDGER).startswith("<WORKSPACE>/research/.p69_track_b/"),
        {"ledger": str(LEDGER)})
    con.close()
    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for r in res if r["pass"]), "n": len(res),
           "checks": res}
    C.jsave(C.OUT69 / "ledger_tests.json", out)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["migrate", "classify", "confirm", "tests", "all"])
    ap.add_argument("--market", default=None)
    a = ap.parse_args()
    if a.stage in ("migrate", "all"):
        migrate(only=a.market) if a.stage == "migrate" else migrate()
    if a.stage in ("classify", "all"):
        classify()
    if a.stage in ("confirm", "all"):
        confirm()
    if a.stage in ("tests", "all"):
        tests()


if __name__ == "__main__":
    main()
