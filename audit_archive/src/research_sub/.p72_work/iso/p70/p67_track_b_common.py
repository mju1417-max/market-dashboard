#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_common.py — 제67차 트랙B 공용 엔진(읽기 전용 데이터 접근 + 5분 자산곡선).

경계: p64/p65/p66 스크립트·패널·원장·운영 수집기·동결전략·모의투자/실거래 코드는 **읽기/임포트만**.
쓰기는 `research/.p67_track_b/` 및 p67 산출물 경로에만 한다.

핵심 규칙(사전 고정)
  · 사건(event) = C1_p5_72h NEW 1건(종목별 360분 쿨다운). 점수 문턱 0.861486(VAL p95, p65 고정).
  · 진입 시점 정보집합: 결정 빈 d 종료 직후 주문. 체결은 결정 이후 **처음 거래가 있는 5분봉의 시가**.
    - 기본 사건: p65 패널의 entry_px = 빈 d+1 시가(첫 체결)  → 빈 d+1 진입.
    - 체결 공백 사건: 빈 d+1 에 거래가 없어 entry_px 가 없다. 이때도 **당시엔 알 수 없으므로 주문은 나간다**.
      결정 후 최초 거래 5분봉 시가에 체결(지연체결), 최대 60분 대기 후 미체결 취소(사전 고정).
  · 비용: 종목별 트랙A base bps(왕복 1회). net% = 수익률% − bps/100. 엔진은 진입 시 전액 비용 차감.
  · 청산: (a) 24h 종가, (b) 72h TP+10%/SL−5% 선도달(1분 고가/저가), 그 외 72h 종가.
  · 청산 미확정(PENDING)·데이터 종료 초과 포지션은 기말 5분 종가로 평가해 자산곡선에 남긴다(별도 집계).
"""
from __future__ import annotations

import glob
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p66_track_b_tracker as T  # noqa: E402  (읽기 전용 임포트)

ROOT = Path("<WORKSPACE>/research")
OUT67 = ROOT / ".p67_track_b"
P66 = ROOT / ".p66_track_b"
P65B = ROOT / ".p65_track_b"
DATA = ROOT / ".p64_long_data"
KST = timezone(timedelta(hours=9))
CUT = 0.861486            # VAL p95 (p65 사전 고정)
CAPITAL = 100.0
TICK = 5
N5 = 25920
LAST_BIN = N5 - 1
COOLDOWN_MIN = 360
MAX_WAIT_MIN = 60         # 지연체결 최대 대기(사전 고정)
SPLITS = ("DEV", "VAL", "OOS", "RETRO")
SPLIT_LABEL = {"DEV": "DEV(학습·in-sample)", "VAL": "VAL(문턱 산출·semi-in-sample)",
               "OOS": "OOS(재사용 2026-10-24~11-05)", "RETRO": "RETRO(개발 사용 2026-11-09~11-21)"}
STRATS = {"24h_close": {"exit_off": 288, "label": "24시간 종가청산"},
          "72h_tp10sl5": {"exit_off": 864, "label": "72시간 TP+10%/SL−5%"}}

# 사전 특징(추천 성공/실패·놓친 급등 비교용) — 패널에 존재하는 사전값만
FEATS = ["ret5", "ret15", "ret30", "ret60", "rng15", "rng30", "rng60", "rngz",
         "ltv15", "ltv60", "tvz24", "accel", "supdist30", "disthi60", "ma15", "fill60", "corr60",
         "ret120", "ret360", "ret1440", "ret4320", "rng1440", "rng4320",
         "cpr60_1440", "cpr1440_4320", "boxpos1440", "boxpos4320", "disthi1440", "disthi4320",
         "supdist1440", "supdist4320", "ma1440", "ma4320", "ltv1440", "ltv4320", "tvacc72",
         "vol1440", "volacc", "fill1440", "fill4320",
         "rs_pct60", "rs_pct1440", "excess60", "excess1440",
         "mkt_ret60", "mkt_ret1440", "mkt_vol1440", "breadth5", "regime_z",
         "logprice", "hour_sin", "hour_cos"]


def now_kst() -> str:
    return datetime.now(KST).replace(microsecond=0).isoformat()


def kst(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), KST).replace(microsecond=0).isoformat()


def r_(x, d=4):
    return T.r_(x, d)


def jsave(path: Path, obj) -> Path:
    return T.jsave(path, obj)


def jload(path: Path, default=None):
    return T.jload(path, default)


# ─────────────────────────────────────────────────────────────── 패널/가격
def load_panel(splits=SPLITS, feats=False):
    cols = list(T.panel_cols())
    if feats:
        cols += [c for c in FEATS if c not in cols]
    return T.load_panel(splits=splits, cols=cols)


def load_close5():
    C, mks = T.load_close5()
    return np.asarray(C, dtype=np.float64), mks


def _f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if np.isfinite(v) else None


def _strat24(S, i, e):
    pend = int(S["pend_24h"][i]) if "pend_24h" in S else 0
    r = _f(S["r_24h"][i])
    if pend or r is None:
        return {"pend": 1, "ret_pct": None, "exit_bin": None, "kind": "PENDING"}
    return {"pend": 0, "ret_pct": r * 100, "exit_bin": e + 288, "kind": "TIME_24H"}


def _strat72(S, i, e):
    pend = int(S["pend_72h"][i]) if "pend_72h" in S else 0
    out = _f(S["out_tp10sl5"][i])
    t10 = int(S["t10"][i]) if np.isfinite(S["t10"][i]) else -1
    tsl = int(S["t_sl5"][i]) if np.isfinite(S["t_sl5"][i]) else -1
    if pend or out is None:
        return {"pend": 1, "ret_pct": None, "exit_bin": None, "kind": "PENDING"}
    if t10 >= 0 and (tsl < 0 or t10 < tsl):
        return {"pend": 0, "ret_pct": out * 100, "exit_bin": e + t10, "kind": "TP", "exit_px_mult": 1.10}
    if tsl >= 0:
        return {"pend": 0, "ret_pct": out * 100, "exit_bin": e + tsl, "kind": "SL", "exit_px_mult": 0.95}
    return {"pend": 0, "ret_pct": out * 100, "exit_bin": e + 864, "kind": "TIME_72H"}


def events_all(S, cut=CUT):
    """전 구간 C1 NEW 사건 → 사건 dict(패널 부가정보 포함)."""
    items, _ = T.c1_events(S, cut=cut, windows=SPLITS)
    out = {sp: [] for sp in SPLITS}
    for it in items:
        i = int(it["i"])
        e = int(it["bin"]) + 1
        mfe = _f(S["mfe_72h"][i])
        mae = _f(S["mae_72h"][i])
        rec = {
            "market": str(it["market"]), "split": str(it["split"]), "ts": int(it["ts"]),
            "bin": int(it["bin"]), "entry_bin": e, "score": round(float(it["score"]), 6),
            "gidx": int(it["gidx"]), "i": i,
            "entry_px": _f(S["entry_px"][i]), "cost_bps": _f(S["cost_base"][i]),
            "cost_stress_bps": _f(S["cost_stress"][i]),
            "fill_ok": int(S["fill_ok"][i]) if "fill_ok" in S else 1,
            "slot": int(S["slot"][i]),
            "s24": _strat24(S, i, e), "s72": _strat72(S, i, e),
            "mfe72_pct": r_(mfe * 100, 4) if mfe is not None else None,
            "mae72_pct": r_(mae * 100, 4) if mae is not None else None,
            "r24_pct": r_(_f(S["r_24h"][i]) * 100, 4) if _f(S["r_24h"][i]) is not None else None,
            "r72_pct": r_(_f(S["r_72h"][i]) * 100, 4) if _f(S["r_72h"][i]) is not None else None,
            "pend24": int(S["pend_24h"][i]), "pend72": int(S["pend_72h"][i]),
            "p_up5_72h": r_(_f(S["p5_72h"][i]), 6),
            "feats": {c: _f(S[c][i]) for c in FEATS if c in S},
        }
        out[rec["split"]].append(rec)
    for sp in out:
        out[sp].sort(key=lambda x: (x["bin"], x["market"]))
    return out


# ─────────────────────────────────────────────────────────────── 원자료(1분봉) 부분 읽기
def read_bars(markets, t_from, t_to):
    """지정 종목·시간구간의 1분봉만 읽는다(읽기 전용)."""
    import polars as pl
    want = list(set(map(str, markets)))
    acc = {}
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        df = pl.read_parquet(fp, columns=["market", "ts", "open", "high", "low", "close"])
        sub = df.filter((pl.col("market").is_in(want)) &
                        (pl.col("ts") >= int(t_from)) & (pl.col("ts") <= int(t_to)))
        del df
        if sub.height == 0:
            continue
        for m, g in sub.group_by("market"):
            mk = str(m[0])
            g = g.sort("ts")
            d = acc.setdefault(mk, {k: [] for k in ("ts", "open", "high", "low", "close")})
            for c in d:
                d[c].append(g[c].to_numpy())
    out = {}
    for mk, d in acc.items():
        arr = {c: np.concatenate(v) for c, v in d.items()}
        o = np.argsort(arr["ts"])
        out[mk] = {c: v[o] for c, v in arr.items()}
    return out


def bins_from_bars(b):
    """1분봉 → 5분봉(패널과 동일 규칙). 반환: (첫 빈 번호, o, h, l, c)."""
    ts = b["ts"].astype(np.int64)
    bb = (((ts - T.MIN0) // 60) // TICK).astype(np.int64)
    lo, hi = int(bb.min()), int(bb.max())
    n = hi - lo + 1
    o = np.full(n, np.nan)
    h = np.full(n, -np.inf)
    l = np.full(n, np.inf)
    c = np.full(n, np.nan)
    for k in range(ts.size):
        j = bb[k] - lo
        if not np.isfinite(o[j]):
            o[j] = b["open"][k]
        if b["high"][k] > h[j]:
            h[j] = b["high"][k]
        if b["low"][k] < l[j]:
            l[j] = b["low"][k]
        c[j] = b["close"][k]
    return lo, o, np.where(np.isfinite(h), h, np.nan), np.where(np.isfinite(l), l, np.nan), c


def outcome_from_fill(b, k, entry_px):
    """지연체결 라벨 — 체결 1분봉 k 의 시가를 진입가로, 24h=1,440분·72h=4,320분 창을 1분 고/저로 계산.

    패널의 정상 사건과 같은 정의(창 길이·+10%/−5% 선도달·기간말 종가)를 1분 해상도로 적용한다.
    """
    ts = b["ts"].astype(np.int64)
    n = ts.size
    k = int(k)
    if k < 0 or k >= n:
        return None
    h, l, c = b["high"], b["low"], b["close"]
    k24 = min(k + 1440 - 1, n - 1)
    k72 = min(k + 4320 - 1, n - 1)
    fill_min = (int(ts[k]) - T.MIN0) // 60
    fill_bin = (int(ts[k]) - T.MIN0) // 300
    pend24 = (fill_min + 1440 - 1) > (LAST_BIN * 5 + 4)
    pend72 = (fill_min + 4320 - 1) > (LAST_BIN * 5 + 4)
    hi = np.nanmax(h[k:k72 + 1])
    lo_ = np.nanmin(l[k:k72 + 1])
    mfe = hi / entry_px - 1 if np.isfinite(hi) else np.nan
    mae = lo_ / entry_px - 1 if np.isfinite(lo_) else np.nan
    seg_h, seg_l = h[k:k72 + 1], l[k:k72 + 1]
    t10m = int(np.argmax(seg_h >= entry_px * 1.10)) if np.any(seg_h >= entry_px * 1.10) else -1
    tslm = int(np.argmax(seg_l <= entry_px * 0.95)) if np.any(seg_l <= entry_px * 0.95) else -1
    r24 = c[k24] / entry_px - 1 if np.isfinite(c[k24]) else np.nan
    r72 = c[k72] / entry_px - 1 if np.isfinite(c[k72]) else np.nan
    t10 = int((fill_min + t10m) // 5 - fill_bin) if t10m >= 0 else -1     # 빈 오프셋으로 환산
    tsl = int((fill_min + tslm) // 5 - fill_bin) if tslm >= 0 else -1

    def _bin_off(min_off):
        return int((fill_min + min_off) // 5 - fill_bin)

    if pend72 or not np.isfinite(r72):
        s72 = {"pend": 1, "ret_pct": None, "exit_bin": None, "kind": "PENDING"}
    elif t10 >= 0 and (tsl < 0 or t10m < tslm):
        s72 = {"pend": 0, "ret_pct": 10.0, "exit_bin": fill_bin + max(t10, 0), "kind": "TP", "exit_px_mult": 1.10}
    elif tsl >= 0:
        s72 = {"pend": 0, "ret_pct": -5.0, "exit_bin": fill_bin + max(tsl, 0), "kind": "SL", "exit_px_mult": 0.95}
    else:
        s72 = {"pend": 0, "ret_pct": r72 * 100, "exit_bin": fill_bin + _bin_off(4320 - 1), "kind": "TIME_72H"}
    s24 = ({"pend": 1, "ret_pct": None, "exit_bin": None, "kind": "PENDING"}
           if (pend24 or not np.isfinite(r24))
           else {"pend": 0, "ret_pct": r24 * 100, "exit_bin": fill_bin + _bin_off(1440 - 1), "kind": "TIME_24H"})
    return {"mfe72_pct": r_(mfe * 100 if np.isfinite(mfe) else None, 4),
            "mae72_pct": r_(mae * 100 if np.isfinite(mae) else None, 4),
            "r24_pct": r_(r24 * 100 if np.isfinite(r24) else None, 4),
            "r72_pct": r_(r72 * 100 if np.isfinite(r72) else None, 4),
            "t10": t10, "t_sl5": tsl, "s24": s24, "s72": s72}


def resolve_delayed_fills(events, verbose=True):
    """체결 공백 사건(fill_ok=0)에 지연체결 규칙 적용 → fill_bin·fill_px·라벨 재계산.

    규칙(사전 고정): 결정 후 60분 이내, 5분봉 경계에서 시작하는 최초 거래봉의 시가 체결.
    그런 봉이 없으면 미체결 취소.
    """
    todo = [x for sp in SPLITS for x in events[sp] if x.get("fill_ok", 1) == 0]
    if not todo:
        return {"n": 0, "delayed": 0, "cancelled": 0}
    mks = sorted({x["market"] for x in todo})
    t_lo = min(x["ts"] for x in todo) - 3600
    t_hi = max(x["ts"] for x in todo) + 72 * 3600
    bars = read_bars(mks, t_lo, t_hi)
    n_delay = n_cancel = 0
    delays = []
    for x in todo:
        b = bars.get(x["market"])
        x["orig_entry_bin"] = int(x["entry_bin"])
        x["orig_entry_px"] = x.get("entry_px")
        x["orig_s24"] = dict(x["s24"])
        x["orig_s72"] = dict(x["s72"])
        if b is None or b["ts"].size == 0:
            x["fill_status"] = "NO_BAR"
            x["data_end_gap_h"] = None
            n_cancel += 1
            continue
        after = np.where(b["ts"] >= x["ts"])[0]
        x["data_end_gap_h"] = r_(float((b["ts"][-1] - x["ts"]) / 3600), 2) if b["ts"].size else None
        if after.size == 0:
            x["fill_status"] = "NO_FUTURE_BAR"
            n_cancel += 1
            continue
        k = int(after[0])
        gap_s = int(b["ts"][k] - x["ts"])
        fb = (int(b["ts"][k]) - T.MIN0) // 300
        x["first_trade_gap_min"] = r_(gap_s / 60, 1)
        if gap_s > MAX_WAIT_MIN * 60:
            x["fill_status"] = "CANCELLED_WAIT"
            n_cancel += 1
            continue
        px = float(b["open"][k])
        x["fill_ok"] = 1
        x["fill_status"] = "DELAYED"
        x["entry_bin"] = int(fb)
        x["entry_px"] = px
        x["fill_delay_min"] = r_(gap_s / 60, 1)
        oc = outcome_from_fill(b, k, px)
        if oc:
            for k_ in ("mfe72_pct", "mae72_pct", "r24_pct", "r72_pct"):
                x[k_] = oc[k_]
            x["s24"], x["s72"] = oc["s24"], oc["s72"]
            x["t10"], x["t_sl5"] = oc["t10"], oc["t_sl5"]
        n_delay += 1
        delays.append(gap_s / 60)
    if verbose:
        print(json.dumps({"delayed_fills": n_delay, "cancelled": n_cancel,
                          "delay_min": {"min": min(delays) if delays else None,
                                        "median": float(np.median(delays)) if delays else None,
                                        "max": max(delays) if delays else None}},
                         ensure_ascii=False))
    return {"n": len(todo), "delayed": n_delay, "cancelled": n_cancel,
            "delay_min_median": r_(float(np.median(delays)), 2) if delays else None,
            "delay_min_max": max(delays) if delays else None}


# ─────────────────────────────────────────────────────────────── 5분 자산곡선 엔진
def _mdd(eq):
    if eq.size == 0:
        return None
    peak = np.maximum.accumulate(eq)
    with np.errstate(invalid="ignore", divide="ignore"):
        dd = eq / peak - 1.0
    v = np.nanmin(dd)
    return float(v * 100) if np.isfinite(v) else None


def _daily_returns(bs, eq, capital):
    if bs.size < 2:
        return np.array([])
    day = (bs * 5) // 1440
    last_of_day = {}
    for i, d in enumerate(day):
        last_of_day[int(d)] = i
    idx = [last_of_day[k] for k in sorted(last_of_day)]
    vals = np.concatenate([[capital], eq[idx]])
    return (np.diff(vals) / vals[:-1]) * 100


def simulate_5m(ev, C, slot_of, strategy, slots, capital=CAPITAL, cost_mult=1.0,
                block_same_market=True, include_pending_orders=True, start_bin=None, end_bin=None,
                priority="score", sizing_lag=0, return_curve=False):
    """시간순 포트폴리오 엔진 — 5분 단위 자산곡선(현금 + 보유 평가액 + 미해결 포지션).

    include_pending_orders=True  (67차 수정)
      · 진입 시점에는 청산가능 여부를 알 수 없으므로 모든 주문을 슬롯·자본에 반영.
        체결 공백은 resolve_delayed_fills 의 지연체결 entry_bin/entry_px 사용.
      · 청산 미확정(PENDING)·데이터 종료 초과는 포지션을 닫지 않고 기말 5분 종가로 평가.
    include_pending_orders=False (66차 방식)
      · 청산 결과가 확정된 사건만 진입(미래정보 사용) + 체결공백 사건 제외.
    """
    cfg = STRATS[strategy]
    orders = [x for x in ev if x["fill_ok"] or include_pending_orders]
    if start_bin is None:
        start_bin = min(int(x.get("orig_entry_bin") or x["entry_bin"]) for x in orders) - 1
    if end_bin is None:
        end_bin = min(LAST_BIN, max(int(x["entry_bin"]) for x in orders) + cfg["exit_off"] + 2)
    start_bin = max(0, int(start_bin))
    end_bin = min(LAST_BIN, int(end_bin))

    def px(si, b):
        b = min(max(b, 0), LAST_BIN)
        v = C[si, b]
        return float(v) if np.isfinite(v) else np.nan

    cash = capital
    realized_pnl = 0.0
    open_pos = []
    held = {}
    trades = []
    skipped_slot = skipped_dup = skipped_cash = 0
    skipped_ev = []
    dup_ev = []
    by_bin = {}
    n_unfilled = 0
    for x in orders:
        if not x["fill_ok"]:
            n_unfilled += 1
            continue
        st = x["s24"] if strategy == "24h_close" else x["s72"]
        if not include_pending_orders:
            if st.get("ret_pct") is None:
                continue
            if x.get("fill_status") == "DELAYED":
                continue            # 66차는 체결공백 사건 자체를 포트폴리오에서 뺐다
        by_bin.setdefault(int(x["entry_bin"]), []).append(x)
    eq_curve, rp_curve, bin_list = [], [], []
    seq = 0
    max_used = 0
    for t in range(start_bin, end_bin + 1):
        # 1) 만기 청산
        still = []
        for p in open_pos:
            if p["exit_bin"] is not None and p["exit_bin"] <= t:
                exit_val = p["qty"] * p["exit_px"]
                cash += exit_val
                realized_pnl += exit_val - p["cost_basis"]
                p["realized"] = exit_val - p["cost_basis"]
                p["actual_exit_bin"] = t
                trades.append(p)
                held[p["market"]] = held.get(p["market"], 1) - 1
                if held[p["market"]] <= 0:
                    held.pop(p["market"], None)
            else:
                still.append(p)
        open_pos = still
        # 2) 이번 빈 신규 주문(같은 회차는 점수 높은 순)
        for x in sorted(by_bin.get(t, []), key=lambda z: (-z["score"], z["market"])):
            st = x["s24"] if strategy == "24h_close" else x["s72"]
            if len(open_pos) >= slots:
                skipped_slot += 1
                skipped_ev.append(_net_of(st, x, cost_mult))
                continue
            if block_same_market and x["market"] in held:
                skipped_dup += 1
                dup_ev.append(_net_of(st, x, cost_mult))
                continue
            eq_prev = cash + sum(p["qty"] * _px_or(p, px, t - sizing_lag) for p in open_pos)
            want = eq_prev / slots
            take = min(want, cash)
            if take <= 1e-9:
                skipped_cash += 1
                continue
            epx = x.get("entry_px")
            if epx is None or not np.isfinite(epx) or epx <= 0:
                n_unfilled += 1
                continue
            epx = float(epx)
            qty = take / epx
            fee = take * float(x["cost_bps"]) / 1e4 * cost_mult
            cash -= take + fee
            p = {"market": x["market"], "slot": int(x["slot"]), "entry_bin": t, "entry_px": epx,
                 "qty": qty, "sleeve": take, "fee": fee, "cost_basis": take + fee, "seq": seq,
                 "kind": st.get("kind"), "score": x["score"], "ev_ret_pct": st.get("ret_pct"),
                 "exit_bin": None, "exit_px": None, "delayed": x.get("fill_status") == "DELAYED"}
            seq += 1
            if st.get("ret_pct") is None or st.get("exit_bin") is None:
                p["kind"] = "PENDING"
            else:
                p["exit_bin"] = min(max(int(st["exit_bin"]), t + 1), LAST_BIN)
                mult = st.get("exit_px_mult")
                p["exit_px"] = epx * mult if mult else epx * (1.0 + float(st["ret_pct"]) / 100.0)
                if p["exit_bin"] > end_bin:
                    p["kind"] = "OPEN_AT_END"
                    p["exit_bin"] = None
                    p["exit_px"] = None
            open_pos.append(p)
            held[x["market"]] = held.get(x["market"], 0) + 1
            max_used = max(max_used, len(open_pos))
        # 3) 자산 평가
        mtm = cash + sum(p["qty"] * _px_or(p, px, t) for p in open_pos)
        eq_curve.append(mtm)
        rp_curve.append(capital + realized_pnl)
        bin_list.append(t)
    # 기말 미해결 포지션(MTM 마감)
    unresolved = 0
    for p in open_pos:
        endpx = _px_or(p, px, end_bin)
        p["realized"] = p["qty"] * endpx - p["cost_basis"]
        p["actual_exit_bin"] = end_bin
        p["kind"] = "UNRESOLVED"
        trades.append(p)
        unresolved += 1
    eq = np.array(eq_curve, dtype=float)
    rp = np.array(rp_curve, dtype=float)
    bs = np.array(bin_list, dtype=int)
    daily = _daily_returns(bs, eq, capital)
    rng = np.random.default_rng(67)
    boot = (np.array([np.mean(rng.choice(daily, size=daily.size, replace=True)) for _ in range(2000)])
            if daily.size > 1 else np.array([0.0]))
    nets = np.array([p["realized"] / p["cost_basis"] * 100 for p in trades]) if trades else np.array([])
    max_conc = max_used
    return {
        "strategy": strategy, "slots": slots, "include_pending_orders": include_pending_orders,
        "n_orders": len(orders), "n_taken": len(trades), "n_unresolved": unresolved,
        "n_delayed_filled": len([x for x in orders if x.get("fill_status") == "DELAYED" and x["fill_ok"]]),
        "n_unfilled_cancelled": n_unfilled,
        "n_skipped_slot": skipped_slot, "n_skipped_dup": skipped_dup, "n_skipped_cash": skipped_cash,
        "fill_rate_of_orders": r_(len(trades) / max(len(orders), 1)),
        "final_equity": r_(float(eq[-1]) if eq.size else None),
        "total_net_pct": r_(float(eq[-1] - capital) if eq.size else None),
        "mdd_mtm_pct": r_(_mdd(eq)), "mdd_realized_pct": r_(_mdd(rp)),
        "daily_ret_mean_pct": r_(float(daily.mean()) if daily.size else None),
        "daily_ret_std_pct": r_(float(daily.std()) if daily.size else None),
        "boot_ci95_daily": [r_(float(np.percentile(boot, 2.5))), r_(float(np.percentile(boot, 97.5)))],
        "share_days_positive": r_(float((daily > 0).mean()) if daily.size else None),
        "n_days": int(daily.size),
        "trade_net_mean_pct": r_(float(nets.mean()) if nets.size else None),
        "trade_net_median_pct": r_(float(np.median(nets)) if nets.size else None),
        "trade_win_rate": r_(float((nets > 0).mean()) if nets.size else None),
        "skipped_event_net_mean_pct": r_(float(np.mean(skipped_ev)) if skipped_ev else None),
        "n_skipped_event": len(skipped_ev),
        "dup_blocked_net_mean_pct": r_(float(np.mean(dup_ev)) if dup_ev else None),
        "n_dup_blocked": len(dup_ev),
        "max_concurrent": max_conc,
        "curve_bins": int(bs.size), "curve_start_bin": int(bs[0]) if bs.size else None,
        "curve_end_bin": int(bs[-1]) if bs.size else None,
        "n_days_curve": int(len(set(((bs * 5) // 1440).tolist()))) if bs.size else 0,
        **({"curve": {"kst": [kst(T.MIN0 + int(b) * 300) for b in bs],
                       "equity": [round(float(v), 6) for v in eq],
                       "realized": [round(float(v), 6) for v in rp],
                       "step_bins": 1}} if return_curve else {}),
    }


def _px_or(p, px, t):
    v = px(p["slot"], t)
    return v if np.isfinite(v) else p["entry_px"]


def _net_of(st, x, cost_mult):
    if st.get("ret_pct") is None:
        return np.nan
    return float(st["ret_pct"]) - float(x["cost_bps"]) / 100.0 * cost_mult


def _max_concurrent(trades, start_bin, end_bin):
    if not trades:
        return 0
    ev = []
    for p in trades:
        ev.append((p["entry_bin"], 1))
        ev.append((p.get("actual_exit_bin") or end_bin, -1))
    ev.sort(key=lambda z: (z[0], -z[1]))
    cur = best = 0
    for _, d in ev:
        cur += d
        best = max(best, cur)
    return int(best)
