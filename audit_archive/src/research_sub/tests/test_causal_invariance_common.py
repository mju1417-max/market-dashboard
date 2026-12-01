#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""3시장 공통 회귀시험 — 인과(causal) 24h 고점과 GEN3 신호의 불변성·일치.

사용자님 2026-11-28 14:53 KST 지시 3항의 실행:
  "판단 시각까지 마감되고 최초 수신된 봉으로만 고점을 계산하십시오. 미래 봉을 절단하거나 변경하고
   과거 시각의 지연 수신 봉을 추가해도 과거 판단이 바뀌지 않는지 검사하십시오. 동일 수신 로그에서
   연구 코드와 Shadow 의 특징값·신호 ID·시각이 일치해야 합니다. 이 검사를 3시장 연구의 공통
   회귀시험으로 연결하십시오."

검사 항목
  T1  미래 봉 **절단** / **값 변경** → 과거(≤ cut) 24h 고점·disc·(−15%) 신호집합 불변 (3시장)
      · 대조군: look-ahead 버그가 있던 `p101_core2.roll_max_end` 는 같은 시험에서 **실패해야** 한다
        (시험이 실제로 사후정보를 잡아낸다는 증거).
  T2  과거 시각의 **지연 수신 봉 추가** → 그 봉이 도착하기 전 판단은 불변, 도착 이후에만 반영.
      · 영수증(bar_receipts) 시각을 늦춘 경우 / 없던 봉을 나중에 끼워 넣은 경우 둘 다.
  T3  **연구 코드와 Shadow 일치** — 같은 수신 로그에서 신호 ID·시각·특징값이 같아야 한다.
      · Shadow 상태(gen3_2x2 runner replay) ↔ 공용 원시함수 ↔ 운영 GEN3 평가기(forward_tracker)
        ↔ 24h 고점 완전탐색(파이썬 max) 네 경로를 맞대 본다.

실행:  python3 research/tests/test_causal_invariance_common.py            (전체)
       python3 research/tests/test_causal_invariance_common.py --quick     (T3 축소)
종료 코드 0 = PASS, 1 = FAIL.  DB 는 전부 mode=ro, 출력은 tmp/ 아래에만 쓴다.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
import traceback

import numpy as np

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
sys.path.insert(0, os.path.join(WS, "research", ".p101"))
import gen3_causal_common as G  # noqa: E402

UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
UP_DB_RO = os.path.join(UP_STATE, "upbit_1m.replica.db")
GRID = os.path.join(WS, "research", ".p100")
RUNNER_DIR = os.path.join(WS, "scheduled-actions",
                          "🔬-gen3-2x2-할인15-보유24h-shadow", "runner")
TMP = os.path.join(WS, "tmp", "gen3_2x2_invariance")
RESULT = {"test": "causal_invariance_common", "generated_at": G.iso_kst(),
          "checks": {}, "fails": []}


def fail(name: str, msg: str) -> None:
    RESULT["fails"].append(f"{name}: {msg}")
    print(f"  [FAIL] {name}: {msg}")


def ok(name: str, detail: dict) -> None:
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name} {bits}")


def bitwise_equal(a, b) -> bool:
    a = np.ascontiguousarray(a)
    b = np.ascontiguousarray(b)
    if a.shape != b.shape or a.dtype != b.dtype:
        return False
    return a.tobytes() == b.tobytes()


# ---------------------------------------------------------------- T1
def load_grid(mkt: str, n_sym: int):
    f = np.load(os.path.join(GRID, f"grid_{mkt}.npz"))
    syms = [str(s) for s in f["symbols"]]
    keep = np.asarray(f["keep"])
    ts = np.asarray(f["ts"], np.int64)
    # 보유 봉이 많은 종목부터 고른다(시험이 의미 있으려면 창이 채워져야 한다)
    cnt = keep.sum(axis=0)
    order = np.argsort(-cnt)[:max(n_sym * 3, n_sym)]
    picked = [int(j) for j in order if cnt[j] >= 2200][:n_sym]
    out = []
    for j in picked:
        out.append(dict(symbol=syms[j], ts=ts,
                        high=np.asarray(f["high"])[:, j].astype(np.float64),
                        low=np.asarray(f["low"])[:, j].astype(np.float64),
                        close=np.asarray(f["close"])[:, j].astype(np.float64),
                        tv=np.asarray(f["tv"])[:, j].astype(np.float64),
                        keep=keep[:, j].astype(bool)))
    return out


def hi_disc(ts, high, close, keep):
    """마감·관측된 봉만으로 직전 24h 고점·disc. (그리드 = 당시 알려진 봉만 있음)"""
    hi, cnt = G.hi24_series(ts, high, keep)
    with np.errstate(invalid="ignore", divide="ignore"):
        disc = np.where((hi > 0) & keep, close / hi - 1.0, np.nan) * 100.0
    return hi, cnt, disc


def signal_set(ts, disc, keep, thr=-15.0, cooldown=1800, upto=None):
    m = keep & np.isfinite(disc) & (disc <= thr)
    idx = np.flatnonzero(m)
    if upto is not None:
        idx = idx[ts[idx] < upto]
    ep = G.cooldown_keep([int(t) for t in ts[idx]], cooldown)
    return [int(x) for x in ep]


def t1_future_invariance(n_sym: int, markets=("UP", "KR", "US")) -> bool:
    print("T1 미래 봉 절단·값 변경 불변성 (3시장)")
    all_ok = True
    try:
        from p101_core2 import roll_max_end as buggy  # 대조군(구현 보존, 실행만)
    except Exception:
        buggy = None
    for mkt in markets:
        rng = np.random.default_rng(11)
        agg = dict(symbols=0, hi_tr=0, hi_co=0, disc_tr=0, disc_co=0, sig_tr=0, sig_co=0,
                   bug_detected=0, bug_tested=0)
        for s in load_grid(mkt, n_sym):
            ts, high, close, keep = s["ts"], s["high"], s["close"], s["keep"]
            n = len(ts)
            cut = int(n * 0.62)
            if cut < 1600 or n - cut < 200:
                continue
            hi0, _, d0 = hi_disc(ts, high, close, keep)
            # (1) 미래 절단
            hi1, _, d1 = hi_disc(ts[:cut], high[:cut], close[:cut], keep[:cut])
            # (2) 미래 값 변경(관측 유지, 값만 난수)
            hc = high.copy()
            cc = close.copy()
            hc[cut:] = rng.uniform(0.01, 1e7, size=n - cut)
            cc[cut:] = rng.uniform(0.01, 1e7, size=n - cut)
            hi2, _, d2 = hi_disc(ts, hc, cc, keep)
            p = slice(0, cut)
            agg["symbols"] += 1
            agg["hi_tr"] += int(bitwise_equal(hi0[p], hi1[:cut]))
            agg["hi_co"] += int(bitwise_equal(hi0[p], hi2[:cut]))
            agg["disc_tr"] += int(bitwise_equal(d0[p], d1[:cut]))
            agg["disc_co"] += int(bitwise_equal(d0[p], d2[:cut]))
            cut_ep = int(ts[cut])
            agg["sig_tr"] += int(signal_set(ts[:cut], d1, keep[:cut]) == signal_set(ts, d0, keep, upto=cut_ep))
            agg["sig_co"] += int(signal_set(ts, d2, keep, upto=cut_ep) == signal_set(ts, d0, keep, upto=cut_ep))
            # 대조군: 같은 시험을 버그 함수로
            if buggy is not None:
                hb = np.where(keep, high, -np.inf)
                hi_b = buggy(hb, 1440)
                hi_b2 = buggy(np.where(keep, hc, -np.inf), 1440)
                db = np.where(hi_b > 0, close / hi_b - 1.0, np.nan)
                db2 = np.where(hi_b2 > 0, cc / hi_b2 - 1.0, np.nan)
                agg["bug_tested"] += 1
                if not (bitwise_equal(hi_b[p], np.nan_to_num(hi_b2[:cut], nan=-7.0)) and
                        np.allclose(np.nan_to_num(db[p], nan=-7), np.nan_to_num(db2[:cut], nan=-7))):
                    agg["bug_detected"] += 1
        n = agg["symbols"]
        good = (n > 0 and agg["hi_tr"] == n and agg["hi_co"] == n
                and agg["disc_tr"] == n and agg["disc_co"] == n
                and agg["sig_tr"] == n and agg["sig_co"] == n)
        if good:
            ok(f"T1/{mkt}", dict(symbols=n, hi_trunc=f"{agg['hi_tr']}/{n}",
                                 hi_corrupt=f"{agg['hi_co']}/{n}",
                                 disc_trunc=f"{agg['disc_tr']}/{n}",
                                 disc_corrupt=f"{agg['disc_co']}/{n}",
                                 signals=f"{agg['sig_tr']}/{n},{agg['sig_co']}/{n}",
                                 buggy_control=f"{agg['bug_detected']}/{agg['bug_tested']}"))
        else:
            all_ok = False
            fail(f"T1/{mkt}", json.dumps(agg, ensure_ascii=False))
        if agg["bug_tested"] and agg["bug_detected"] == 0:
            print(f"  [주의] T1/{mkt}: 대조군(roll_max_end)이 잡히지 않음 — 시험 민감도 확인 필요")
    return all_ok


# ---------------------------------------------------------------- T2
def _open_up_db():
    for p in (UP_DB, UP_DB_RO):
        if os.path.exists(p):
            return sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    raise RuntimeError("upbit_1m.db 없음")


def _bars(con, market, lo_ep, hi_ep):
    rows = con.execute("select ts_utc,high,close from candles_1m where market=? and ts_utc>=? "
                       "and ts_utc<=? order by ts_utc",
                       (market, G.utc_str(lo_ep), G.utc_str(hi_ep))).fetchall()
    ts = np.array([G.parse_utc(r[0]) for r in rows], np.int64)
    high = np.array([float(r[1]) for r in rows])
    close = np.array([float(r[2]) for r in rows])
    return ts, high, close


def _recv(con, market, ts):
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts where market=? "
                           "and bar_ts>=? and bar_ts<=?", (market, int(ts[0]), int(ts[-1]))).fetchall()
    except sqlite3.Error:
        rows = []
    d = {int(a): int(b) for a, b in rows}
    return np.array([d.get(int(t), -1) for t in ts], np.int64)


def _hi_at(ts, high, recv, i, t_dec):
    """완전탐색(파이썬 max) — 공용 함수와 독립된 경로."""
    lo = int(ts[i]) - 1440 * 60
    hi_lim = int(ts[i]) - 60
    best = None
    n = 0
    for j in range(len(ts)):
        t = int(ts[j])
        if not (lo <= t <= hi_lim):
            continue
        if t + 60 > t_dec:
            continue
        if recv[j] >= 0 and recv[j] > t_dec:
            continue
        n += 1
        if best is None or high[j] > best:
            best = float(high[j])
    return best, n


def t2_delayed_receipt() -> bool:
    print("T2 지연 수신 봉 추가 — 과거 판단 불변")
    con = _open_up_db()
    all_ok = True
    try:
        detail = {}
        for market in ("KRW-BTC", "KRW-XRP", "KRW-ENSO", "KRW-ARDR", "KRW-SOL"):
            ts, high, close = _bars(con, market, G.parse_utc("2026-11-26T00:00:00"),
                                    G.parse_utc("2026-11-28T06:00:00"))
            if len(ts) < 1200:
                continue
            recv = _recv(con, market, ts)
            # 신호가 있었던 지점을 하나 고른다(없으면 중앙값)
            idx_sig = None
            for i in range(len(ts) - 200, 1500, -50):
                if 0 < close[i] / max(high[max(0, i - 1440):i].max(), 1e-9) - 1.0 <= -0.10:
                    idx_sig = i
                    break
            i = idx_sig if idx_sig is not None else len(ts) // 2
            t_dec = int(ts[i]) + 60 + 1800
            base_hi, base_n = _hi_at(ts, high, recv, i, t_dec)
            # (a) 영수증 시각을 늦춘 경우 — 창 안의 봉 하나를 t_dec 이후 도착으로 바꾼다
            j = None
            for k in range(i - 1, max(0, i - 1440), -1):
                if 0 <= recv[k] <= t_dec:
                    j = k
                    break
            ok_a = ok_b = ok_c = True
            if j is not None:
                recv2 = recv.copy()
                recv2[j] = t_dec + 600
                hi_a, n_a = _hi_at(ts, high, recv2, i, t_dec)
                hi_a2, n_a2 = _hi_at(ts, high, recv2, i, t_dec + 3600)
                # 지연 전 판단은 그 봉을 쓰지 않았어야 한다
                lo = int(ts[i]) - 1440 * 60
                hi_lim = int(ts[i]) - 60
                eligible_before = (lo <= int(ts[j]) <= hi_lim) and (int(ts[j]) + 60 <= t_dec) \
                    and (recv[j] <= t_dec)
                ok_a = (n_a == base_n - (1 if eligible_before else 0))
                # 도착 이후 판단에서는 다시 보여야 한다
                ok_a2 = (n_a2 == base_n)
                # (c) 전달된 판단 시각 기준 값이 공용 함수와 일치
                s = G.causal_hi24(ts, high, recv2, i, t_dec)
                ok_c = (abs((s["hi24"] or -1) - (hi_a or -2)) < 1e-9)
            else:
                ok_a2 = True
            # (b) 없던 봉을 나중에 끼워 넣는 경우 — 창 안의 끊긴 분(없으면 분 중간)
            gap = None
            for k in range(i - 1, max(0, i - 1440), -1):
                if int(ts[k]) - int(ts[k - 1]) > 60:
                    gap = k
                    break
            hi_b = None
            if gap is not None:
                t_new = int(ts[gap - 1]) + 60
            else:
                gap = max(2, i - 120)
                t_new = int(ts[gap - 1]) - 30      # 분 중간(구조 시험용 — 시간 비교는 유효)
            t_add = t_dec + 900                    # 판단 시각보다 15분 늦게 도착
            ts2 = np.insert(ts, gap, t_new)
            h2 = np.insert(high, gap, float(np.max(high)) * 10.0)   # 창 최고가를 뒤집는 값
            recv3 = np.insert(recv, gap, -1)
            recv3[gap] = t_add
            i2 = i if gap > i else i + 1
            hi_before, n_before = _hi_at(ts2, h2, recv3, i2, t_dec)
            hi_after, n_after = _hi_at(ts2, h2, recv3, i2, t_add + 60)
            ok_b = (abs((hi_before or -1) - (base_hi or -2)) < 1e-9 and n_before == base_n)
            hi_b = hi_after
            ok_b = bool(ok_b and hi_after is not None and (base_hi is None or hi_after > base_hi))
            good = bool(ok_a and ok_a2 and ok_b and ok_c)
            detail[market] = dict(i=i, t_dec=G.utc_str(t_dec), base_hi=base_hi, base_n=base_n,
                                  recv_delay_ok=bool(ok_a), after_arrival_ok=bool(ok_a2),
                                  inserted_bar_ok=bool(ok_b), common_fn_match=bool(ok_c),
                                  inserted_hi=hi_b)
            if not good:
                all_ok = False
                fail(f"T2/{market}", json.dumps(detail[market], ensure_ascii=False))
        if detail and all_ok:
            ok("T2", dict(markets=len(detail), **{"detail": detail}))
        elif not detail:
            fail("T2", "표본 없음")
            all_ok = False
    finally:
        con.close()
    return all_ok


# ---------------------------------------------------------------- T3
def _grid_or_db_slice(con, market, days=3):
    hi_ep = None
    row = con.execute("select max(ts_utc) from candles_1m where market=?", (market,)).fetchone()
    if not row or not row[0]:
        return None
    hi_ep = G.parse_utc(row[0])
    ts, high, close = _bars(con, market, hi_ep - days * 86400 - 1500 * 60, hi_ep)
    if len(ts) < 200:
        return None
    rows = con.execute("select ts_utc,open,low,volume from candles_1m where market=? and ts_utc>=? "
                       "and ts_utc<=? order by ts_utc",
                       (market, G.utc_str(int(ts[0])), G.utc_str(int(ts[-1])))).fetchall()
    o = np.array([float(r[1]) for r in rows])
    low = np.array([float(r[2]) for r in rows])
    vol = np.array([float(r[3] or 0.0) for r in rows])
    return dict(ts=ts, open=o, high=high, low=low, close=close, vol=vol, recv=_recv(con, market, ts))


def t3_research_shadow_agreement(quick: bool) -> bool:
    print("T3 연구 코드 ↔ Shadow 특징값·신호 ID·시각 일치")
    os.makedirs(TMP, exist_ok=True)
    state_dir = os.path.join(TMP, "state")
    if os.path.isdir(state_dir):
        import shutil
        shutil.rmtree(state_dir)
    for f in ("gen3_2x2_shadow.json", "retro_seed.json"):
        p = os.path.join(state_dir, f)
        if os.path.exists(p):
            os.remove(p)
    sys.path.insert(0, RUNNER_DIR)
    try:
        import gen3_2x2_shadow as S
    except Exception as exc:
        fail("T3", f"runner import 실패: {exc}")
        return False
    t0 = time.time()
    try:
        out = S.replay(state_dir, days=3)
    except Exception:
        fail("T3", "replay 실패\n" + traceback.format_exc()[-800:])
        return False
    rep_sec = round(time.time() - t0, 1)
    seed = json.load(open(os.path.join(state_dir, "retro_seed.json"), encoding="utf-8"))
    rows = seed["obs"]
    if not rows:
        fail("T3", "Shadow 관측 행 0건")
        return False
    # 신호 ID·시각 규약
    bad_id = [r["id"] for r in rows
              if r["id"] != G.signal_id(r["market"], r["signal_epoch"])
              or r["signal_bar_ts"] != G.utc_str(r["signal_epoch"])
              or r["bar_close_epoch"] != r["signal_epoch"] + 60
              or r["decision_epoch"] < r["bar_close_epoch"]
              or (r["receipt_epoch"] and r["decision_epoch"] < r["receipt_epoch"])]
    # 같은 수신 로그에서 공용 원시함수로 독립 재계산 → 특징값·시각 일치
    con = _open_up_db()
    by_market = {}
    for r in rows:
        by_market.setdefault(r["market"], []).append(r)
    picked = sorted(by_market)
    if quick:
        picked = picked[:20]
    stats = dict(markets=0, signals=0, feature_match=0, id_match=0, prod_match=0, prod_checked=0,
                 hi_bruteforce_match=0, hi_checked=0, mismatches=[])
    try:
        import forward_tracker as FT
        for m in picked:
            sl = _grid_or_db_slice(con, m, days=3)
            if sl is None:
                continue
            rec = sl["recv"]
            ref = G.evaluate_gen3_signals(sl["ts"], sl["open"], sl["high"], sl["low"], sl["close"],
                                          sl["vol"], rec, int(sl["ts"][-1]) + 60, market=m)
            ref_by_id = {x["id"]: x for x in ref}
            got = [r for r in by_market[m]]
            stats["markets"] += 1
            # 그 시장의 신호 집합 자체가 같은가(Shadow replay ⊂ 공용 함수, 같은 3일 구간)
            lo_ep = min(r["signal_epoch"] for r in got)
            shadow_ids = {r["id"] for r in got if r["signal_epoch"] >= lo_ep}
            ref_ids = {k for k, v in ref_by_id.items() if v["signal_epoch"] >= lo_ep}
            if shadow_ids != ref_ids:
                stats["mismatches"].append(dict(market=m, kind="id_set",
                                                shadow_only=sorted(shadow_ids - ref_ids)[:3],
                                                ref_only=sorted(ref_ids - shadow_ids)[:3]))
            for r in got:
                stats["signals"] += 1
                ref_r = ref_by_id.get(r["id"])
                if ref_r is None:
                    continue
                same = (abs(r["pos"] - round(ref_r["intraday_pos"], 4)) < 1e-9
                        and abs(r["ret60"] - round(ref_r["ret_60m_pct"], 3)) < 1e-9
                        and abs(r["to60"] - round(ref_r["turnover_60m_krw"], 0)) < 1e-6
                        and (r["hi24"] is None) == (ref_r["hi24"] is None)
                        and (r["hi24"] is None or abs(r["hi24"] - round(ref_r["hi24"], 8)) < 1e-9)
                        and (r["disc_pct"] is None) == (ref_r["disc_pct"] is None)
                        and (r["disc_pct"] is None or abs(r["disc_pct"] - round(ref_r["disc_pct"], 4)) < 1e-9)
                        and r["signal_bar_ts"] == ref_r["signal_bar_ts"])
                stats["feature_match"] += int(same)
                stats["id_match"] += int(r["id"] == ref_r["id"])
                if not same:
                    stats["mismatches"].append(dict(market=m, id=r["id"],
                                                    shadow=dict(pos=r["pos"], ret60=r["ret60"],
                                                                to60=r["to60"], hi24=r["hi24"],
                                                                disc=r["disc_pct"]),
                                                    ref=dict(pos=round(ref_r["intraday_pos"], 4),
                                                             ret60=round(ref_r["ret_60m_pct"], 3),
                                                             to60=round(ref_r["turnover_60m_krw"], 0),
                                                             hi24=ref_r["hi24"],
                                                             disc=ref_r["disc_pct"])))
                # 24h 고점 완전탐색 대조(표본)
                if stats["hi_checked"] < 60 and (stats["signals"] % 7 == 0):
                    i = int(np.searchsorted(sl["ts"], r["signal_epoch"]))
                    bf, bfn = _hi_at(sl["ts"], sl["high"], rec, i, int(sl["ts"][-1]) + 60)
                    stats["hi_checked"] += 1
                    stats["hi_bruteforce_match"] += int(
                        (bf is None and r["hi24"] is None) or
                        (bf is not None and r["hi24"] is not None and abs(bf - r["hi24"]) < 1e-8))
            # 운영 GEN3 평가기(forward_tracker)와 특징값 대조(표본)
            bars = [(int(sl["ts"][k]), sl["open"][k], sl["high"][k], sl["low"][k],
                     sl["close"][k], sl["vol"][k], sl["close"][k]) for k in range(len(sl["ts"]))]
            for r in got[:40]:
                i = int(np.searchsorted(sl["ts"], r["signal_epoch"]))
                f = FT.eval_upbit_gen3(bars, i, {"symbol": m, "pos_max": 0.15,
                                                 "ret60_max": -1.5, "turnover_min": 1e7})
                stats["prod_checked"] += 1
                same = (f is not None
                        and abs(f["intraday_pos"] - r["pos"]) < 1e-4
                        and abs(f["ret_60m_pct"] - r["ret60"]) < 1e-3
                        and abs(f["turnover_60m_krw"] - r["to60"]) < 1.0)
                stats["prod_match"] += int(same)
                if not same:
                    stats["mismatches"].append(dict(market=m, id=r["id"], kind="prod", prod=f))
    finally:
        con.close()
    good = (not bad_id and not stats["mismatches"]
            and stats["signals"] > 0
            and stats["feature_match"] == stats["signals"]
            and stats["prod_checked"] > 0 and stats["prod_match"] == stats["prod_checked"]
            and stats["hi_bruteforce_match"] == stats["hi_checked"])
    summary = dict(shadow_rows=len(rows), markets=stats["markets"], signals=stats["signals"],
                   feature_match=f"{stats['feature_match']}/{stats['signals']}",
                   id_match=f"{stats['id_match']}/{stats['signals']}",
                   prod_match=f"{stats['prod_match']}/{stats['prod_checked']}",
                   hi_bruteforce=f"{stats['hi_bruteforce_match']}/{stats['hi_checked']}",
                   bad_id=len(bad_id), mismatches=len(stats["mismatches"]), replay_sec=rep_sec)
    if good:
        ok("T3", summary)
    else:
        fail("T3", json.dumps({**summary, "mismatch_sample": stats["mismatches"][:3]},
                             ensure_ascii=False)[:1500])
    RESULT["checks"].setdefault("T3", {})["details"] = summary
    return good


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--skip-t3", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    os.makedirs(TMP, exist_ok=True)
    print(f"공통 인과 회귀시험 — {G.iso_kst()}  (python {sys.version.split()[0]})")
    results = []
    with np.errstate(invalid="ignore", divide="ignore"):
        results.append(("T1", t1_future_invariance(8 if a.quick else 12)))
        results.append(("T2", t2_delayed_receipt()))
        if not a.skip_t3:
            results.append(("T3", t3_research_shadow_agreement(a.quick)))
    RESULT["elapsed_sec"] = round(time.time() - t0, 1)
    RESULT["overall"] = "PASS" if all(x[1] for x in results) and not RESULT["fails"] else "FAIL"
    print(f"\n종합: {RESULT['overall']}  ({RESULT['elapsed_sec']}s)")
    for k, v in results:
        print(f"  {k}: {'PASS' if v else 'FAIL'}")
    json.dump(RESULT, open(os.path.join(TMP, "result.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(f"결과 파일: {os.path.relpath(os.path.join(TMP, 'result.json'), WS)}")
    return 0 if RESULT["overall"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
