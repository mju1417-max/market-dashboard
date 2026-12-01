#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 과업2 과거 재생: '후보 생성' 병목을 겨냥한 가속 전조 후보 vs 기존 GEN3.
   - 같은 후보군(업비트 302종목 1분봉), 같은 진입/청산/비용 규약, 같은 알림 예산(하루 20건 FIFO).
   - 판정: 고유 급등 사전포착률 · 실제 선행시간 · 진입 가능률 · 목표(+3%) 도달률 · 비용 차감 손익.
읽기 전용. 산출: .p101c/replay_<tag>.json
"""
from __future__ import annotations
import json, sqlite3, sys, datetime, statistics, itertools
from pathlib import Path
import numpy as np

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KST = datetime.timezone(datetime.timedelta(hours=9))
SINCE = "2026-11-25T00:00:00"
UNTIL = "2026-11-28T19:40:00"
COST = 0.1999          # 왕복 비용 %p (수수료 0.05+슬리피지 0.05 편도)
TARGET = 3.0
HOLD_SEC = 3600
BUDGET_DAY = 20
COOLDOWN = 1800
IS_END = "2026-11-27T00:00:00"   # IS: 11-25~26, OOS: 11-27~28 19:40


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load(tag="r1"):
    lo, hi = ep(SINCE), ep(UNTIL)
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    lo_utc = datetime.datetime.fromtimestamp(lo, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_utc = datetime.datetime.fromtimestamp(hi, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = {}
    for mk, ts_kst, o, h, l, c, v in con.execute(
            "SELECT market, ts_kst, open, high, low, close, volume FROM candles_1m"
            " WHERE ts_utc>=? AND ts_utc<=? ORDER BY market, ts_utc", (lo_utc, hi_utc)):
        bars.setdefault(mk, []).append((ep(ts_kst), float(o), float(h), float(l), float(c), float(v)))
    rcv = {}
    for sym, bts, rat in con.execute(
            "SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<=?",
            (lo - 7200, hi + 7200)):
        rcv[(sym, int(bts))] = int(rat)
    return bars, rcv


def feats_for(sym, arr):
    """online_evaluator.compute_feats 재사용 — i in [60, L-1)."""
    import online_evaluator as OE
    ts = np.array([x[0] for x in arr], dtype=np.int64)
    o = np.array([x[1] for x in arr], dtype=np.float64)
    h = np.array([x[2] for x in arr], dtype=np.float64)
    l = np.array([x[3] for x in arr], dtype=np.float64)
    c = np.array([x[4] for x in arr], dtype=np.float64)
    v = np.array([x[5] for x in arr], dtype=np.float64)
    tv = c * v
    idx = np.arange(60, len(arr) - 1)
    if len(idx) < 1:
        return None
    F, S = OE.compute_feats("UP", ts, o, h, l, c, v, tv, idx)
    return dict(idx=idx, F=F, ts=ts, o=o, h=h, l=l, c=c, tv=tv)


def simulate(fe, sym, rcv, F_idx):
    """후보 봉 i → 다음 봉 시가 진입, 60분 뒤 종가 청산(같은 규약)."""
    ts, o, h, l, c = fe["ts"], fe["o"], fe["h"], fe["l"], fe["c"]
    out = []
    for k, i in enumerate(F_idx):
        t = int(ts[i])
        if ts[i + 1] - ts[i] > 120:           # 다음 봉 부재 = 체결 불가
            entry_ok, entry_px, exit_px, pnl, mfe, fill_ts = False, None, None, None, None, None
            nxt = None
        else:
            entry_ok = True
            nxt = i + 1
            entry_px = float(o[i + 1])
        rec = dict(sym=sym, i=int(i), ts=t, px=float(c[i]), signal_ts=t,
                   receipt=rcv.get((sym, t)), entry_ok=entry_ok)
        if entry_ok:
            j = nxt
            while j + 1 < len(ts) and ts[j + 1] <= t + HOLD_SEC and ts[j + 1] - ts[j] <= 120:
                j += 1
            exit_px = float(c[j])
            mfe = (float(h[nxt:j + 1].max()) / entry_px - 1.0) * 100.0
            rec.update(entry_px=entry_px, exit_ts=int(ts[j]), exit_px=exit_px,
                       pnl=round((exit_px / entry_px - 1.0) * 100.0 - COST, 4),
                       mfe=round(mfe, 4), hit_target=bool(mfe >= TARGET),
                       hold_sec=int(ts[j] - ts[nxt]))
        out.append(rec)
    return out


def budget(cands, budget=BUDGET_DAY, cooldown=COOLDOWN):
    """하루 예산 FIFO + 종목 쿨다운 — 통과분만 남긴다."""
    kept, per_day, last_sym = [], {}, {}
    for r in sorted(cands, key=lambda x: x["signal_ts"]):
        day = iso(r["signal_ts"])[:10]
        if per_day.get(day, 0) >= budget:
            continue
        if r["sym"] in last_sym and r["signal_ts"] - last_sym[r["sym"]] < cooldown:
            continue
        # 거래 가능성: 신호 시점 유동성(60분 거래대금) 하한은 기존 규칙과 동일하게 두지 않는다
        per_day[day] = per_day.get(day, 0) + 1
        last_sym[r["sym"]] = r["signal_ts"]
        kept.append(r)
    return kept


def main(tag="r1", grid=True):
    events = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    bars, rcv = load()
    F_all = {}
    for sym, arr in bars.items():
        fe = feats_for(sym, arr)
        if fe is not None:
            F_all[sym] = fe
    print("feats symbols", len(F_all))
    names = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio", "z_vol",
             "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac",
             "tv5_share", "prior15", "ret1_sum5"]

    def gen(rule):
        out = []
        for sym, fe in F_all.items():
            F = fe["F"]
            m = rule(F, names)
            if not m.any():
                continue
            idxs = fe["idx"][m]
            out.extend(simulate(fe, sym, rcv, idxs))
        return out

    def rule_factory(a_lo, a_hi, vmin, rpos, zmin=None):
        def f(F, nm):
            d = {k: F[:, i] for i, k in enumerate(nm)}
            m = (d["ret5"] >= a_lo) & (d["ret5"] < a_hi) & (d["vol_ratio"] >= vmin) & (d["range_pos"] >= rpos)
            if zmin is not None:
                m = m & (d["z_ret5"] >= zmin)
            return m
        return f

    grid_out = []
    if grid:
        for a_lo, vmin, rpos in itertools.product([0.008, 0.012, 0.016], [2.0, 3.0, 5.0], [0.6, 0.75]):
            base = rule_factory(a_lo, 0.05, vmin, rpos)
            cands = gen(base)
            kept = budget(cands)
            for seg, (s0, s1) in (("IS", (ep(SINCE), ep(IS_END))), ("OOS", (ep(IS_END), ep(UNTIL)))):
                k = [r for r in kept if s0 <= r["signal_ts"] < s1]
                trade = [r for r in k if r["entry_ok"] and r.get("pnl") is not None]
                pre = 0
                for e in events:
                    if not (s0 <= e["start_ts"] < s1):
                        continue
                    if any(r["receipt"] and r["receipt"] <= e["start_ts"] and r["signal_ts"] < e["start_ts"]
                           for r in k if r["sym"] == e["symbol"]):
                        pre += 1
                nev = sum(1 for e in events if s0 <= e["start_ts"] < s1)
                grid_out.append(dict(params=dict(ret5_lo=a_lo, vol_ratio=vmin, range_pos=rpos),
                                     seg=seg, n_kept=len(k), n_trades=len(trade),
                                     pnl_mean=round(float(np.mean([r["pnl"] for r in trade])), 4) if trade else None,
                                     hit3=round(sum(1 for r in trade if r["hit_target"]) / len(trade), 4) if trade else None,
                                     events=nev, pre_captured=pre,
                                     pre_rate=round(pre / nev, 4) if nev else None))
                print(grid_out[-1])
    (OUT / ("replay_%s.json" % tag)).write_text(json.dumps(dict(events_file="events2_r1.json",
        cost_pct=COST, target_pct=TARGET, hold_sec=HOLD_SEC, budget=BUDGET_DAY,
        is_end=IS_END, grid=grid_out), ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "r1", grid=(len(sys.argv) < 3))
