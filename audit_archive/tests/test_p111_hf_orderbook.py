#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P111 회귀시험 — 15초 호가 변화량 피처의 정의·결측·**미래 불변성**과 P108 연결.

왜 이 시험이 필요한가
  호가 고빈도(15초) 피처는 판단 시각 T 이후의 스냅숏을 하나라도 쓰면 라벨을 훔친다.
  P108 엔진의 다른 재료(1분봉·마이크로·바이낸스)와 달리 **스냅숏 버스트가 45초/5분**이라
  \"최근 60초 창\"이 존재하지 않는 구간이 있어, 지평을 15/45/300초로 나눴다. 이 시험은
  (1) 지평별 계산이 손계산과 일치하는지, (2) 스냅숏이 없을 때 0으로 메우지 않는지,
  (3) **T 이후 스냅숏을 교란해도 T 시점 피처가 비트 단위로 같은지**(원천 DB 사본 + 엔진 경로),
  (4) 결측이 많은 피처의 센서스 기저율이 커버 구간 안에서 계산되는지를 고정한다.

실행:  python3 research/tests/test_p111_hf_orderbook.py            (전체)
       python3 research/tests/test_p111_hf_orderbook.py --no-e2e   (엔진 왕복 생략)
종료 코드 0 = PASS, 1 = FAIL.  운영 DB 는 mode=ro 로만 열고, 쓰기는 tmp/ 사본에만 한다.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import struct
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "/workspace"
sys.path.insert(0, os.path.join(WS, "research"))
import p108_hf_orderbook_feed as HFF  # noqa: E402
import p108_engine as E              # noqa: E402

TMP = os.path.join(WS, "tmp", "p111_hf_test")
RESULT = {"test": "p111_hf_orderbook", "at": datetime.now(timezone(timedelta(hours=9)))
          .strftime("%Y-%m-%d %H:%M:%S"), "checks": {}, "fails": []}


def ok(name, detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name} {bits}")


def fail(name, msg):
    RESULT["fails"].append(f"{name}: {msg}")
    RESULT["checks"][name] = dict(status="FAIL", detail=str(msg)[:800])
    print(f"  [FAIL] {name}: {msg}")


def bitwise(a, b) -> bool:
    """NaN 패턴까지 같은지(float64 비트 비교)."""
    a = np.ascontiguousarray(np.asarray(a, dtype=np.float64))
    b = np.ascontiguousarray(np.asarray(b, dtype=np.float64))
    if a.shape != b.shape:
        return False
    return a.tobytes() == b.tobytes()


def _synth(rows):
    """rows = [(ts, bid5, ask5, imb_bp, spr10, ask1, bid1)] → 시계열 배열."""
    a = np.array(rows, dtype=np.float64)
    ts = a[:, 0].astype(np.int64)
    return (ts, a[:, 1], a[:, 2], a[:, 3], a[:, 4],
            (a[:, 5] + a[:, 6]) / 2.0)


# ---------------------------------------------------------------- T1 정의
def t1_math() -> bool:
    print("T1 지평별 정의 — 손계산 대조 (15/45/300초)")
    base = 1795900000
    rows = [
        (base + 0,   100.0, 200.0, 1000.0, 50.0, 100.0, 99.0),
        (base + 15,  110.0, 180.0, 1100.0, 40.0, 101.0, 100.0),
        (base + 30,  121.0, 162.0, 1200.0, 30.0, 102.0, 101.0),
        (base + 45,  133.1, 145.8, 1300.0, 20.0, 103.0, 102.0),
        (base + 300, 146.41, 131.22, 1400.0, 10.0, 104.0, 103.0),
    ]
    ts, bid5, ask5, imb, spr, mid = _synth(rows)
    f = HFF._features_one(ts, bid5, ask5, imb, spr, mid)
    idx = {n: i for i, n in enumerate(HFF.FHF)}
    exp = {}
    # _15 : 직전 스냅숏 (Δ15)
    exp[("hf_bid_delta_15", 1)] = np.log(110 / 100)
    exp[("hf_ask_delta_15", 1)] = np.log(180 / 200)
    exp[("hf_imb_delta_15", 1)] = (1100 - 1000) / 100.0
    exp[("hf_spread_delta_bp_15", 1)] = 40.0 - 50.0
    exp[("hf_mid_drift_bp_15", 1)] = (100.5 / 99.5 - 1.0) * 1e4
    # _45 : 버스트 시작(Δ30) — t=30 은 r=0 과 Δ30, t=45 는 r=15 과 Δ30
    exp[("hf_bid_delta_45", 2)] = np.log(121 / 100)
    exp[("hf_bid_delta_45", 3)] = np.log(133.1 / 110)
    # _300 : 직전 버스트 (Δ255)
    exp[("hf_bid_delta_300", 4)] = np.log(146.41 / 133.1)
    exp[("hf_ask_delta_300", 4)] = np.log(131.22 / 145.8)
    exp[("hf_imb_delta_300", 4)] = (1400 - 1300) / 100.0
    exp[("hf_spread_delta_bp_300", 4)] = 10.0 - 20.0
    exp[("hf_mid_drift_bp_300", 4)] = (103.5 / 102.5 - 1.0) * 1e4
    bad = []
    for (name, i), want in exp.items():
        got = float(f[i, idx[name]])
        if not (abs(got - want) <= 1e-9 * max(1.0, abs(want))):
            bad.append(dict(feature=name, row=i, got=got, want=want))
    # 존재하지 않아야 하는 값(지평 이전 스냅숏 없음)
    must_nan = [("hf_bid_delta_15", 0), ("hf_bid_delta_45", 0), ("hf_bid_delta_45", 1),
                ("hf_bid_delta_300", 1), ("hf_bid_delta_300", 3)]
    nan_bad = [dict(feature=n, row=i, got=float(f[i, idx[n]])) for n, i in must_nan
               if not np.isnan(f[i, idx[n]])]
    # hf_snap_n : (t-300, t] — t=300 에서 15/30/45/300 = 4개
    snapn = float(f[4, idx["hf_snap_n"]])
    good = not bad and not nan_bad and snapn == 4.0
    if good:
        ok("T1", dict(checked=len(exp), must_nan=len(must_nan), snap_n_at_t300=snapn))
    else:
        fail("T1", json.dumps(dict(mismatch=bad[:4], unexpected_value=nan_bad[:4],
                                   snap_n=snapn), ensure_ascii=False))
    return good


# ---------------------------------------------------------------- T2 결측·노후
def t2_missing_and_stale() -> bool:
    print("T2 결측 규칙 — 스냅숏 없으면 NaN(0 으로 메우지 않음), 판단 시각 노후 상한")
    base = 1795900000
    # 600초 떨어진 고립 스냅숏 1개 + 정상 버스트
    rows = [(base + 0, 100.0, 200.0, 1000.0, 50.0, 100.0, 99.0),
            (base + 600, 110.0, 180.0, 1100.0, 40.0, 101.0, 100.0),
            (base + 615, 121.0, 162.0, 1200.0, 30.0, 102.0, 101.0)]
    ts, bid5, ask5, imb, spr, mid = _synth(rows)
    f = HFF._features_one(ts, bid5, ask5, imb, spr, mid)
    iso_all_nan = bool(np.all(np.isnan(f[1, :-1])))      # 고립 스냅숏: 3지평 전부 NaN
    frame = pd.DataFrame({"market": "KRW-T", "ts": ts, "avail": ts})
    for i, name in enumerate(HFF.FHF):
        frame[name] = f[:, i]
    idx = HFF.HFIndex(frame)
    # 판단 시각: 스냅숏 직후 / 360초 이내 / 초과 / 스냅숏 이전
    j = np.array([ts[0] + 1, ts[0] + 360, ts[0] + 361, ts[0] - 1], dtype=np.int64)
    x, snap, lag = idx.asof("KRW-T", j)
    got_row0 = bool(np.allclose(x[0, :-1], f[0, :-1], equal_nan=True))
    in_win = snap[1] == ts[0]
    out_win = (snap[2] == 0) and np.isnan(x[2]).all()
    before = (snap[3] == 0) and np.isnan(x[3]).all()
    no_lookahead = bool(np.all(snap <= j))
    good = iso_all_nan and got_row0 and in_win and out_win and before and no_lookahead
    if good:
        ok("T2", dict(isolated_nan=iso_all_nan, asof_exact=got_row0, within_360=bool(in_win),
                      beyond_360_dropped=bool(out_win), before_first_dropped=bool(before)))
    else:
        fail("T2", json.dumps(dict(isolated_nan=iso_all_nan, asof_exact=got_row0,
                                   within_360=bool(in_win), beyond_360=bool(out_win),
                                   before_first=bool(before),
                                   snap=snap.tolist(), lag=[None if np.isnan(v) else v for v in lag]),
                              ensure_ascii=False))
    return good


# ---------------------------------------------------------------- T3 DB 사본 교란
def t3_future_perturbation() -> bool:
    print("T3 미래 스냅숏 교란 불변성 — 원천 DB 사본(운영 DB 무수정)")
    src = HFF.HF_DB
    if not os.path.exists(src):
        fail("T3", "upbit_ob_hf.db 없음")
        return False
    os.makedirs(TMP, exist_ok=True)
    cp = os.path.join(TMP, "ob_perturbed.db")
    shutil.copyfile(src, cp)
    frame0, meta0 = HFF.load_hf_frame(lookback_s=None, db=src)
    if frame0 is None:
        fail("T3", f"원천 로드 실패: {meta0.get('error')}")
        return False
    T = int(np.quantile(frame0.ts.values, 0.55))
    con = sqlite3.connect(cp)
    con.execute("update ob_hf set bid5_krw=bid5_krw*3.0, ask5_krw=ask5_krw*0.25,"
                " bid1=bid1+7, imb_all_bp=-imb_all_bp, spread_bp10=spread_bp10+123"
                " where ts > ?", (T,))
    n_fut = con.execute("select count(*) from ob_hf where ts > ?", (T,)).fetchone()[0]
    con.commit()
    con.close()
    frame1, _ = HFF.load_hf_frame(lookback_s=None, db=cp)
    if frame1 is None:
        fail("T3", "교란 사본 로드 실패")
        return False
    rng = np.random.default_rng(7)
    mkts = sorted(frame0.market.unique())
    pick = [mkts[i] for i in rng.choice(len(mkts), size=min(25, len(mkts)), replace=False)]
    same = 0
    checked = 0
    future_touched = 0
    for mk in pick:
        ts = np.sort(frame0[frame0.market == mk].ts.values.astype(np.int64))
        if len(ts) < 5:
            continue
        j_past = ts[ts <= T]
        if len(j_past) == 0:
            continue
        a, sa, _ = HFF.HFIndex(frame0).asof(mk, j_past)
        b, sb, _ = HFF.HFIndex(frame1).asof(mk, j_past)
        checked += 1
        same += int(bitwise(a, b) and np.array_equal(sa, sb))
        # 교란 민감도: T 이후 스냅숏을 판단 시각으로 쓰면 값이 달라져야 한다
        j_fut = ts[ts > T + HFF.HF_MAX_AGE_S]
        if len(j_fut):
            c, _, _ = HFF.HFIndex(frame0).asof(mk, j_fut)
            d, _, _ = HFF.HFIndex(frame1).asof(mk, j_fut)
            future_touched += int(not bitwise(c, d))
    good = (checked >= 10 and same == checked and future_touched >= 5 and n_fut > 0)
    detail = dict(T=int(T), markets_checked=checked, past_bitwise_identical=f"{same}/{checked}",
                  future_sensitive=f"{future_touched}", perturbed_rows=int(n_fut),
                  sensitivity_required=">=5")
    if good:
        ok("T3", detail)
    else:
        fail("T3", json.dumps(detail, ensure_ascii=False))
    return good


# ---------------------------------------------------------------- T5 센서스 기저율
def t5_census_sparse_base() -> bool:
    print("T5 센서스 — 결측 많은 피처의 lift 가 커버 구간 안에서 계산되는가(회귀)")
    rng = np.random.default_rng(3)
    n = 3000
    cov = 300                                   # HF 커버 행 수
    df = pd.DataFrame({f"f{i}": rng.normal(size=n) for i in range(len(E.F1M))})
    for i in range(len(E.FMX)):
        df[f"m{i}"] = rng.normal(size=n)
    for i in range(len(E.FHF)):
        df[f"h{i}"] = np.nan
    lab5 = np.zeros(n, dtype=np.int64)
    # 커버 구간: h0 이 크면 이벤트(양성 20%), 비커버 구간은 5% 기저
    lab5 = (rng.random(n) < 0.05).astype(np.int64)
    h0 = np.full(n, np.nan)
    ev = rng.random(cov) < 0.5
    h0[:cov] = np.where(ev, 3.0, -3.0)
    lab5[:cov] = ev.astype(np.int64)
    df["h0"] = h0
    df["lab5"] = lab5
    cen = E.census(df, "hf", "unit")
    hf0 = next((x for x in cen if x["feature"] in HFF.FHF), None)
    good = bool(hf0 and hf0["n_obs"] == cov and hf0["base_obs"] is not None
                and abs(hf0["base_obs"] - float(lab5[:cov].mean())) < 1e-3
                and hf0["lift"] > 1.5)
    detail = dict(feature=(hf0 or {}).get("feature"), n_obs=(hf0 or {}).get("n_obs"),
                  base_obs=(hf0 or {}).get("base_obs"), lift=(hf0 or {}).get("lift"),
                  auc=(hf0 or {}).get("auc"), sensible="lift>1.5 & base=커버 내 기저율")
    if good:
        ok("T5", detail)
    else:
        fail("T5", json.dumps(detail, ensure_ascii=False))
    return good


# ---------------------------------------------------------------- T4 엔진 왕복
def _copy_state(dst):
    src = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state")
    os.makedirs(dst, exist_ok=True)
    for f in ("p108_engine.db", "p108_binance.db"):
        p = os.path.join(src, f)
        if os.path.exists(p):
            shutil.copyfile(p, os.path.join(dst, f))


def _rewind_ckpt(state, minutes):
    con = sqlite3.connect(os.path.join(state, "p108_engine.db"))
    cut = int(time.time() - minutes * 60)
    con.execute("update p108_ckpt set last_bar_ts=?", (cut,))
    # 2026-12-01: 운영 원장의 전 구간 훑기 커서가 끝에 머물러(32시간 교착) 복사본 첫 회차가
    # 주기 닫기만 하고 표본을 안 만든다. 수리된 엔진 기준 상태(주기 닫힘 직후)로 놓고 시작한다.
    con.execute("update p108_meta set value='' where key='full_cursor'")
    con.execute("update p108_meta set value=? where key='last_full_load'", (str(time.time()),))
    con.commit()
    con.close()


def _read_hf_samples(state, since):
    con = sqlite3.connect(f"file:{os.path.join(state, 'p108_engine.db')}?mode=ro", uri=True)
    hcols = ",".join(f"h{i}" for i in range(len(E.FHF)))
    rows = con.execute(f"select symbol, bar_ts, delay_s, hf_ts, hf_lag_s, {hcols}"
                       " from p108_samples where bar_ts>=?", (since,)).fetchall()
    con.close()
    out = {}
    for r in rows:
        out[(r[0], int(r[1]))] = dict(delay=r[2], hf_ts=r[3], lag=r[4], h=[r[5 + i] for i in range(len(E.FHF))])
    return out


def _run_engine(state, hf_db, budget=22):
    env = dict(os.environ)
    env["P108_HF_DB"] = hf_db
    p = subprocess.run([sys.executable, os.path.join(WS, "research", "p108_engine.py"),
                        "--state", state, "--budget", str(budget), "--batch", "4", "--batches", "1",
                        "--shell-budget", str(budget + 14),
                        "--quiet"], capture_output=True, text=True, env=env, timeout=180)
    tail = (p.stdout or "").strip().splitlines()[-1:] or [""]
    return p.returncode, tail[0][:300]


def t4_engine_end_to_end(rewind_min=150, T_offset_min=100) -> bool:
    print("T4 엔진 왕복 — T 이후 스냅숏을 교란한 사본으로 적재해도 T 이전 표본 피처 불변")
    src = HFF.HF_DB
    if not os.path.exists(src):
        fail("T4", "upbit_ob_hf.db 없음")
        return False
    os.makedirs(TMP, exist_ok=True)
    cp = os.path.join(TMP, "ob_e2e_perturbed.db")
    shutil.copyfile(src, cp)
    now = int(time.time())
    T = now - T_offset_min * 60
    con = sqlite3.connect(cp)
    con.execute("update ob_hf set bid5_krw=bid5_krw*3.0, ask5_krw=ask5_krw*0.25,"
                " bid1=bid1+7, imb_all_bp=-imb_all_bp, spread_bp10=spread_bp10+123"
                " where ts > ?", (T,))
    n_fut = con.execute("select count(*) from ob_hf where ts > ?", (T,)).fetchone()[0]
    con.commit()
    con.close()
    since = now - rewind_min * 60
    outs = {}
    for tag, db in (("A", src), ("B", cp)):
        st = os.path.join(TMP, f"state_{tag}")
        if os.path.isdir(st):
            shutil.rmtree(st)
        _copy_state(st)
        _rewind_ckpt(st, rewind_min)
        rc, line = _run_engine(st, db)
        outs[tag] = dict(rc=rc, line=line, rows=_read_hf_samples(st, since - 120))
    a, b = outs["A"]["rows"], outs["B"]["rows"]
    common = [k for k in a if k in b and a[k]["hf_ts"] is not None]
    past, fut = [], []
    for k in common:
        j = k[1] + 60 + int(round((a[k]["delay"] or 0)))
        (past if j <= T else fut).append(k)
    same_past = sum(1 for k in past if bitwise(a[k]["h"], b[k]["h"]))
    diff_fut = sum(1 for k in fut if not bitwise(a[k]["h"], b[k]["h"]))
    ts_same = sum(1 for k in past if a[k]["hf_ts"] == b[k]["hf_ts"])
    # 2026-12-01: 청산 지평이 P113(120분 시간청산)으로 늘면서, 성숙 표본의 판단 시각은
    #   항상 T(=now-100분)보다 과거다(라벨 확정까지 120분 필요). 교란 구간 판단 표본은
    #   구조적으로 생기지 않는다 — 미래 민감도는 T3(피처 수준 교란)가 대신 검증한다.
    good = bool(len(past) >= 50 and same_past == len(past) and ts_same == len(past)
                and outs["A"]["rc"] == 0 and outs["B"]["rc"] == 0)
    detail = dict(T=T, perturbed_rows=int(n_fut), samples_compared=len(common),
                  past_rows=len(past), past_bitwise_identical=f"{same_past}/{len(past)}",
                  past_snap_ts_identical=f"{ts_same}/{len(past)}",
                  future_rows=len(fut), future_changed=f"{diff_fut}/{len(fut)}",
                  runA=outs["A"]["line"][:120], runB=outs["B"]["line"][:120])
    if good:
        ok("T4", detail)
    else:
        fail("T4", json.dumps(detail, ensure_ascii=False))
    return good


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-e2e", action="store_true")
    a = ap.parse_args(argv)
    os.makedirs(TMP, exist_ok=True)
    print(f"P111 15초 호가 변화량 회귀시험 — {RESULT['at']}")
    res = [("T1", t1_math()), ("T2", t2_missing_and_stale()), ("T3", t3_future_perturbation()),
           ("T5", t5_census_sparse_base())]
    if not a.no_e2e:
        res.append(("T4", t4_engine_end_to_end()))
    RESULT["overall"] = "PASS" if all(x[1] for x in res) and not RESULT["fails"] else "FAIL"
    print(f"\n종합: {RESULT['overall']}")
    for k, v in res:
        print(f"  {k}: {'PASS' if v else 'FAIL'}")
    with open(os.path.join(TMP, "result.json"), "w", encoding="utf-8") as f:
        json.dump(RESULT, f, ensure_ascii=False, indent=1)
    print(f"결과 파일: {os.path.relpath(os.path.join(TMP, 'result.json'), WS)}")
    return 0 if RESULT["overall"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
