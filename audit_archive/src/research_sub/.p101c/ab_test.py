#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 A/B: (A) 기존 GEN3 전조 후보 vs (B) 1분봉 가속 전조 후보.
   같은 후보군(302종목)·같은 진입/청산·비용 규약·같은 알림 예산(하루 20건).
   예산 방식 두 가지: FIFO / 점수 상위.
"""
from __future__ import annotations
import json, sys, datetime
from pathlib import Path
import numpy as np
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
OUT = ROOT / "research" / ".p101c"
KST = datetime.timezone(datetime.timedelta(hours=9))
COST = 0.1999
BUDGET = 20
COOLDOWN = 1800
IS0, IS1 = "2026-11-25T00:00:00", "2026-11-27T00:00:00"
OS1 = "2026-11-28T19:40:00"


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def pick(cands, kind="fifo", budget=BUDGET, cooldown=COOLDOWN):
    per, last, kept = {}, {}, []
    order = (sorted(cands, key=lambda x: x["signal_ts"]) if kind == "fifo"
             else sorted(cands, key=lambda x: (-x["score"], x["signal_ts"])))
    for r in order:
        day = iso(r["signal_ts"])[:10]
        if per.get(day, 0) >= budget:
            continue
        if r["sym"] in last and r["signal_ts"] - last[r["sym"]] < cooldown:
            continue
        per[day] = per.get(day, 0) + 1
        last[r["sym"]] = r["signal_ts"]
        kept.append(r)
    kept.sort(key=lambda x: x["signal_ts"])
    return kept


def stats(rows):
    p = [r["pnl"] for r in rows if r.get("pnl") is not None]
    if not p:
        return dict(n=0)
    sd = float(np.std(p, ddof=1)) if len(p) > 1 else 0.0
    ci = 1.96 * sd / np.sqrt(len(p)) if len(p) > 1 else None
    return dict(n=len(p), mean=round(float(np.mean(p)), 4),
                ci_low=round(float(np.mean(p)) - ci, 4) if ci else None,
                ci_high=round(float(np.mean(p)) + ci, 4) if ci else None,
                win=round(float(np.mean([x > 0 for x in p])), 4),
                hit3=round(float(np.mean([bool(r.get("hit_target")) for r in rows if r.get("pnl") is not None])), 4),
                mfe_p50=round(float(np.median([r["mfe"] for r in rows if r.get("mfe") is not None])), 4))


def main():
    import replay as RP
    events = json.loads((OUT / "events2_r1.json").read_text(encoding="utf-8"))["events"]
    bars, rcv = RP.load()
    F_all = {}
    for sym, arr in bars.items():
        fe = RP.feats_for(sym, arr)
        if fe is not None:
            F_all[sym] = fe
    NAMES = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio", "z_vol",
             "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac",
             "tv5_share", "prior15", "ret1_sum5"]

    def gen(a_lo, a_hi, vmin, rpos):
        out = []
        for sym, fe in F_all.items():
            F = fe["F"]
            d = {k: F[:, i] for i, k in enumerate(NAMES)}
            m = (d["ret5"] >= a_lo) & (d["ret5"] < a_hi) & (d["vol_ratio"] >= vmin) & (d["range_pos"] >= rpos)
            if not m.any():
                continue
            pos = np.where(m)[0]                      # fe["idx"] 안의 위치
            sig = RP.simulate(fe, sym, rcv, fe["idx"][m])
            for r, p_ in zip(sig, pos):
                r["score"] = float(d["vol_ratio"][p_]) * float(d["ret5"][p_])
                out.append(r)
        return out

    def precap(kept, s0, s1):
        got = 0
        nev = 0
        used = 0
        for e in events:
            if not (s0 <= e["start_ts"] < s1):
                continue
            nev += 1
            hit = [r for r in kept if r["sym"] == e["symbol"] and r["signal_ts"] < e["start_ts"]
                   and r["receipt"] and r["receipt"] <= e["start_ts"]]
            if hit:
                got += 1
                used += e["start_ts"] - max(h["receipt"] for h in hit)
        return dict(events=nev, pre=got, rate=round(got / nev, 4) if nev else None,
                    lead_p50_min=round(np.median([0]) / 60, 1) if not got else None,
                    lead_sum_sec=used)

    def precap_lead(kept, s0, s1):
        leads = []
        nev = 0
        got = 0
        for e in events:
            if not (s0 <= e["start_ts"] < s1):
                continue
            nev += 1
            hit = [r for r in kept if r["sym"] == e["symbol"]
                   and e["start_ts"] - 3600 <= r["signal_ts"] < e["start_ts"]
                   and r["receipt"] and r["receipt"] <= e["start_ts"]]
            if hit:
                got += 1
                leads.append((e["start_ts"] - max(h["receipt"] for h in hit)) / 60.0)
        return dict(events=nev, pre=got, rate=round(got / nev, 4) if nev else None,
                    lead_p50_min=round(float(np.median(leads)), 1) if leads else None,
                    lead_min_min=round(float(np.min(leads)), 1) if leads else None)

    out = {"cost_pct": COST, "budget": BUDGET, "variants": {}, "gen3": {}}
    # GEN3 기준선 — 같은 사건 집합에서 사전포착 여부 + 원장 손익
    gen3 = json.loads((ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
                       / "forward_trades_gen3.json").read_text(encoding="utf-8"))
    closed = [r for r in (gen3.get("closed") or []) if r.get("pnl_pct") is not None
              and r.get("signal_bar_epoch") and ep(IS0) <= int(r["signal_bar_epoch"]) <= ep(OS1)]
    g3sig = []
    for key in ("closed", "open", "pending"):
        for r in (gen3.get(key) or []):
            if r.get("decision_epoch"):
                g3sig.append(dict(sym=r["symbol"], signal_ts=int(r["decision_epoch"]),
                                  receipt=r.get("first_received_epoch"), entry_ok=False, score=0.0))
    out["gen3"]["ledger_closed"] = dict(
        n=len(closed), mean=round(float(np.mean([r["pnl_pct"] for r in closed])), 4) if closed else None,
        win=round(float(np.mean([r["pnl_pct"] > 0 for r in closed])), 4) if closed else None)
    out["gen3"]["pre_capture"] = {}
    g3_fifo = pick(g3sig, "fifo")
    out["gen3"]["signals_raw"] = len(g3sig)
    out["gen3"]["signals_budget20"] = len(g3_fifo)
    for seg, (s0, s1) in (("IS", (ep(IS0), ep(IS1))), ("OOS", (ep(IS1), ep(OS1)))):
        out["gen3"]["pre_capture"][seg] = precap_lead(g3_fifo, s0, s1)
        out["gen3"][seg + "_n_signals"] = len([r for r in g3_fifo if s0 <= r["signal_ts"] < s1])
    print("GEN3:", out["gen3"])

    for (a_lo, vmin, rpos) in [(0.016, 5.0, 0.75), (0.012, 3.0, 0.75), (0.008, 2.0, 0.6), (0.02, 5.0, 0.8)]:
        cands = gen(a_lo, 0.05, vmin, rpos)
        print("rule", a_lo, vmin, rpos, "raw signals", len(cands))
        for kind in ("fifo", "score"):
            kept = pick(cands, kind)
            v = dict(params=dict(ret5_lo=a_lo, vol_ratio=vmin, range_pos=rpos), budget_kind=kind)
            for seg, (s0, s1) in (("IS", (ep(IS0), ep(IS1))), ("OOS", (ep(IS1), ep(OS1)))):
                sub = [r for r in kept if s0 <= r["signal_ts"] < s1]
                v[seg] = dict(trade=stats(sub), capture=precap_lead(kept, s0, s1))
            out["variants"]["%.3f_%.1f_%.2f_%s" % (a_lo, vmin, rpos, kind)] = v
            print(json.dumps({k: v[k] for k in ("params", "budget_kind", "IS", "OOS")}, ensure_ascii=False)[:600])
    (OUT / "ab_101c.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
