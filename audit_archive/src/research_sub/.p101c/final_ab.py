#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 최종 A/B (수신 시각 기준 진입 — look-ahead 제거).

  A 기존: GEN3 전진 원장 신호(원장 decision/signal_bar/first_received 그대로).
  B 개선: 1분봉 가속 전조 후보 P101C_UP_ACCEL_PRE_R1 (동결 조건).
  공통: 업비트 302종목 1분봉 · 하루 20건 FIFO · 종목 30분 쿨다운 ·
        진입 = (신호봉 마감, 실제 수신) 중 늦은 시각 이후 첫 봉 시가 · 청산 = 진입 60분 뒤 종가 ·
        왕복 비용 0.1999% · 목표 +3% 도달은 기록만.
산출: .p101c/final_ab.json
"""
from __future__ import annotations
import json, sqlite3, sys, datetime
from pathlib import Path
import numpy as np
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
G3 = ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
KST = datetime.timezone(datetime.timedelta(hours=9))
COST = 0.1999
BUDGET, COOLDOWN = 20, 1800
IS0, IS1, OS1 = "2026-11-25T00:00:00", "2026-11-27T00:00:00", "2026-11-28T19:40:00"


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load():
    lo, hi = ep("2026-11-24T00:00:00"), ep("2026-11-29T12:00:00")
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    l = datetime.datetime.fromtimestamp(lo, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    h = datetime.datetime.fromtimestamp(hi, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars, rcv = {}, {}
    for mk, ts_kst, o, hh, ll, c, v in con.execute(
            "SELECT market, ts_kst, open, high, low, close, volume FROM candles_1m WHERE ts_utc>=? AND ts_utc<=?"
            " ORDER BY market, ts_utc", (l, h)):
        bars.setdefault(mk, []).append((ep(ts_kst), float(o), float(hh), float(ll), float(c), float(v)))
    for sym, bts, rat in con.execute("SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<=?",
                                     (lo - 7200, hi + 7200)):
        rcv[(sym, int(bts))] = int(rat)
    for k in bars:
        bars[k].sort()
    return bars, rcv


def trade(arr, ready_ts, signal_bar_ts):
    """ready_ts(수신 이후) 첫 봉 시가 진입 → 60분 뒤 종가. 봉 없으면 미체결."""
    nxt = [x for x in arr if x[0] >= ready_ts]
    if not nxt:
        return dict(fillable=False, why="no_bar_after_receipt")
    b = nxt[0]
    if b[0] - signal_bar_ts > 900:
        return dict(fillable=False, why="valid_window(900s)")
    entry, k0 = b[1], arr.index(b)
    seen = [x for x in arr[k0:] if x[0] <= b[0] + 3600]
    if len(seen) < 2:
        return dict(fillable=False, why="hold_not_matured")
    exit_px = seen[-1][4]
    hi = max(x[2] for x in seen)
    lo = min(x[3] for x in seen)
    return dict(fillable=True, entry_ts=b[0], entry_px=entry, exit_ts=seen[-1][0], exit_px=exit_px,
                mfe=round((hi / entry - 1) * 100, 4), mae=round((lo / entry - 1) * 100, 4),
                hit_target=bool((hi / entry - 1) * 100 >= 3.0),
                pnl=round((exit_px / entry - 1) * 100 - COST, 4),
                delay_from_signal=b[0] - signal_bar_ts)


def budget(rows):
    per, last, kept = {}, {}, []
    for r in sorted(rows, key=lambda x: x["signal_ts"]):
        d = iso(r["signal_ts"])[:10]
        if per.get(d, 0) >= BUDGET:
            continue
        if r["sym"] in last and r["signal_ts"] - last[r["sym"]] < COOLDOWN:
            continue
        per[d] = per.get(d, 0) + 1
        last[r["sym"]] = r["signal_ts"]
        kept.append(r)
    return kept


def stats(rows):
    fill = [r for r in rows if r.get("fillable")]
    p = [r["pnl"] for r in fill if r.get("pnl") is not None]
    base = dict(n_signals=len(rows), n_fillable=len(fill),
                fillable_rate=round(len(fill) / len(rows), 4) if rows else None,
                n_no_bar=sum(1 for r in rows if r.get("why") == "no_bar_after_receipt"),
                n_expired=sum(1 for r in rows if r.get("why") == "valid_window(900s)"))
    if not p:
        return dict(**base, n=0)
    sd = float(np.std(p, ddof=1)) if len(p) > 1 else 0.0
    ci = 1.96 * sd / np.sqrt(len(p)) if len(p) > 1 else None
    d = dict(**base, n=len(p), mean=round(float(np.mean(p)), 4),
                ci_low=round(float(np.mean(p)) - ci, 4) if ci else None,
                ci_high=round(float(np.mean(p)) + ci, 4) if ci else None,
                win=round(float(np.mean([x > 0 for x in p])), 4),
                hit3=round(float(np.mean([r["hit_target"] for r in rows if r.get("pnl") is not None])), 4),
                mfe_p50=round(float(np.median([r["mfe"] for r in rows if r.get("mfe") is not None])), 4),
                mae_p50=round(float(np.median([r["mae"] for r in rows if r.get("mae") is not None])), 4),
                delay_p50=int(np.median([r["delay_from_signal"] for r in fill])))
    return d


def capture(kept, events, s0, s1):
    pre = dur = post = none = 0
    leads = []
    for e in events:
        if not (s0 <= e["start_ts"] < s1):
            continue
        hit = [r for r in kept if r["sym"] == e["symbol"] and r.get("receipt")
               and e["start_ts"] - 3600 <= r["signal_ts"] < e["start_ts"] and r["receipt"] <= e["start_ts"]]
        during = [r for r in kept if r["sym"] == e["symbol"]
                  and e["start_ts"] <= r["signal_ts"] <= e["end_ts"] and r.get("receipt")
                  and r["receipt"] <= e["end_ts"] + 900]
        after = [r for r in kept if r["sym"] == e["symbol"] and r["signal_ts"] > e["end_ts"]]
        if hit:
            pre += 1
            leads.append((e["start_ts"] - max(h["receipt"] for h in hit)) / 60.0)
        elif during:
            dur += 1
        elif after:
            post += 1
        else:
            none += 1
    n = pre + dur + post + none
    return dict(events=n, pre=pre, during=dur, post=post, none=none,
                pre_rate=round(pre / n, 4) if n else None,
                lead_p50_min=round(float(np.median(leads)), 1) if leads else None)


def main():
    import replay as RP
    bars, rcv = load()
    ev = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    # ── A: GEN3 원장
    doc = json.loads(G3.read_text(encoding="utf-8"))
    g3 = []
    for key in ("closed", "open", "pending"):
        for r in (doc.get(key) or []):
            sb = r.get("signal_bar_epoch")
            if not sb:
                continue
            sb = int(sb)
            if not (ep(IS0) <= sb <= ep(OS1)):
                continue
            rec = r.get("first_received_epoch") or r.get("api_recv_ts")
            rec = int(rec) if isinstance(rec, (int, float)) else ep(rec) if rec else None
            g3.append(dict(sym=r["symbol"], signal_ts=sb, receipt=rec or (sb + 60),
                           ready=max(sb + 60, rec or 0), src="gen3"))
    g3k = budget(g3)
    for r in g3k:
        t = trade(bars.get(r["sym"]) or [], r["ready"], r["signal_ts"])
        r.update(t)
    # ── B: P101C 가속 전조
    NAMES = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio", "z_vol",
             "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac",
             "tv5_share", "prior15", "ret1_sum5"]
    b = []
    for sym, arr in bars.items():
        fe = RP.feats_for(sym, arr)
        if fe is None:
            continue
        F = fe["F"]
        d = {k: F[:, i] for i, k in enumerate(NAMES)}
        m = (d["ret5"] >= 0.016) & (d["ret5"] < 0.05) & (d["vol_ratio"] >= 5.0) & (d["range_pos"] >= 0.75)
        if not m.any():
            continue
        for i in fe["idx"][m]:
            t = int(fe["ts"][i])
            if not (ep(IS0) <= t <= ep(OS1)):
                continue
            rec = rcv.get((sym, t))
            b.append(dict(sym=sym, signal_ts=t, receipt=rec, ready=max(t + 60, rec or 0), src="p101c",
                          score=float(d["vol_ratio"][fe["idx"][m][list(fe["idx"][m]).index(i)]]) if False else 0.0))
    bk = budget(b)
    for r in bk:
        t = trade(bars.get(r["sym"]) or [], r["ready"], r["signal_ts"])
        r.update(t)
    out = dict(cost_pct=COST, budget=BUDGET, arms={})
    for name, kept in (("A_gen3", g3k), ("B_p101c", bk)):
        v = dict(signals=len(kept))
        for seg, (s0, s1) in (("IS", (ep(IS0), ep(IS1))), ("OOS", (ep(IS1), ep(OS1)))):
            sub = [r for r in kept if s0 <= r["signal_ts"] < s1]
            v[seg] = dict(trade=stats(sub), capture=capture(kept, ev, s0, s1), n_signals=len(sub))
        out["arms"][name] = v
        print(name, json.dumps(v, ensure_ascii=False)[:800])
    (OUT / "final_ab.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
