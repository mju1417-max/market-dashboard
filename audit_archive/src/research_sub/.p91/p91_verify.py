#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 3단계: 시간순 OOS 검증 + 기존 전략 포착/누락 해부 + Shadow 연결 판정.

순서(사전등록)
  ① candidates_IS.json 의 IS 상위 규칙을 그대로 얼린다(조건·청산·예산·쿨다운).
  ② verify_spec_20261127.json 에 **평가 기준을 먼저** 써 넣는다(타임스탬프).
  ③ 그 다음에만 OOS 구간(dstr >= oos_start)을 1회 평가한다.
  ④ 판정: P1(정밀도 상승·단측 이항 p<0.05) · P2(건당 순손익>0) · P3(표본 n>=12)
       P1∧P2∧P3 = shadow 등록 / P2만 = 보류 / ¬P2 = 기각. 실전 승격 기준(성숙 200·10블록·CI하한>0)은 불변.
산출: research/.p91/verify_spec_20261127.json, verification.json, capture.json
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
EXITS = ["TP2/SL3 h60", "TP3/SL3 h60", "TP5/SL3 h60", "TP5/SL3 h120", "보유60분 종가", "TP2/SL1.5 h60", "TP3/SL1.5 h60"]
FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
SPLIT = {"UP": dict(is_end="2026-11-22", oos_start="2026-11-23"),
         "KR": dict(is_end="2026-11-23", oos_start="2026-11-24"),
         "US": dict(is_end="2026-11-20", oos_start="2026-11-23")}
BUDGET, COOLDOWN = 20, 1800
TOPK = 3


def log(*a):
    print(*a, flush=True)


def day_labels(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def load(mkt):
    d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
    out = {k: d[k] for k in d.files}
    out["dstr"] = day_labels(out["day"])
    out["FF"] = np.concatenate([out["F"], out["X"], out["rs60"][:, None], out["rs15"][:, None],
                                out["breadth"][:, None]], 1)
    out["FN2"] = FN + XN + ["rs60", "rs15", "breadth"]
    return out


def select_production(rows, sym, ts, day, budget=BUDGET, cd=COOLDOWN):
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) == 0:
        return rows
    key = sym[rows].astype(np.int64) * 10_000_000 + (ts[rows] // cd)
    _, first = np.unique(key, return_index=True)
    rows = rows[np.sort(first)]
    rows = rows[np.lexsort((ts[rows], day[rows]))]
    d = day[rows]
    start = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[start, len(rows)])
    ranks = np.arange(len(rows)) - np.repeat(start, lens)
    return rows[ranks < budget]


def binom_p(k, n, p0):
    if n == 0 or p0 <= 0:
        return 1.0
    from scipy.stats import binom
    return float(binom.sf(k - 1, n, p0))


def boot_ci(net_rows_by_day, rng, n_boot=2000):
    arrs = [a[np.isfinite(a)] for a in net_rows_by_day if len(a)]
    arrs = [a for a in arrs if len(a)]
    if len(arrs) < 2:
        return None
    ms = []
    for _ in range(n_boot):
        pick = [arrs[int(rng.integers(0, len(arrs)))] for _ in range(len(arrs))]
        ms.append(float(np.concatenate(pick).mean()))
    ms.sort()
    return [round(ms[int(0.025 * len(ms))], 4), round(ms[int(0.975 * len(ms)) - 1], 4)]


def eval_rule(P, conds, mask_extra=None):
    FF = P["FF"]
    col = {n: i for i, n in enumerate(P["FN2"])}
    m = np.ones(len(FF), bool) if mask_extra is None else mask_extra.copy()
    for c, op, thr in conds:
        v = FF[:, col[c]]
        m &= (v >= thr) if op == ">=" else (v <= thr)
    return m


def rule_metrics(P, mask, exit_name, base_rates, sel_m=None):
    sym, ts, day, dstr = P["sym"], P["ts"], P["day"], P["dstr"]
    m = mask if sel_m is None else (mask & sel_m)
    rows = np.flatnonzero(m)
    sel = select_production(rows, sym, ts, day)
    sel = sel[m[sel]]
    if len(sel) == 0:
        return dict(n=0)
    e = EXITS.index(exit_name)
    o = dict(n=int(len(sel)), days=int(len(np.unique(dstr[sel]))),
             n_per_day=round(len(sel) / max(len(np.unique(dstr[sel])), 1), 2),
             symbols=int(len(np.unique(sym[sel]))))
    for j, K in enumerate(KS):
        o[f"precision_+{K}"] = round(float(P["lab"][sel, j].mean()), 4)
        o[f"lift_+{K}"] = round(float(P["lab"][sel, j].mean() / max(base_rates[j], 1e-9)), 3)
        o[f"p_+{K}"] = binom_p(int(P["lab"][sel, j].sum()), len(sel), base_rates[j])
    net = P["net"][sel, e]
    o["mean_net"] = round(float(np.nanmean(net)), 4)
    o["median_net"] = round(float(np.nanmedian(net)), 4)
    o["win_rate"] = round(float(np.nanmean(net > 0)), 4)
    days = np.unique(dstr[sel])
    pbd = [net[dstr[sel] == d_] for d_ in days]
    o["pos_days"] = int(sum(1 for a in pbd if np.nanmean(a) > 0))
    o["ci95_net"] = boot_ci(pbd, np.random.default_rng(11))
    o["per_day"] = {str(d_): dict(n=int((dstr[sel] == d_).sum()), mean_net=round(float(np.nanmean(net[dstr[sel] == d_])), 3))
                    for d_ in days}
    o["exit"] = exit_name
    return o


def capture_analysis(P, mkt, K=3):
    """기존 전략이 잡은 사건 / 놓친 사건 — 사건 anchor 기준 60분 내 진입이 있으면 포착."""
    dstr = P["dstr"]
    events = []
    mask = P["lab"][:, KS.index(K)] == 1
    idx = np.flatnonzero(mask)
    idx = idx[np.lexsort((P["ts"][idx], P["sym"][idx]))]
    last = {}
    for i in idx:
        s = int(P["sym"][i])
        if int(P["ts"][i]) - last.get(s, -10 ** 12) >= 7200:
            events.append(int(i))
            last[s] = int(P["ts"][i])
    events = np.array(events, dtype=np.int64)
    entries = load_entries(mkt)
    by_sym = {}
    for s, ep in entries:
        by_sym.setdefault(s, []).append(ep)
    cap = []
    for i in events:
        s = str(P["symbols"][int(P["sym"][i])]) if "symbols" in P else str(int(P["sym"][i]))
        arr = sorted(by_sym.get(s, []))
        t = int(P["ts"][i])
        hits = [x for x in arr if t - 3600 <= x <= t + 300]
        cap.append(1 if hits else 0)
    cap = np.array(cap)
    lead = []
    for i, c in zip(events, cap):
        if not c:
            continue
        s = str(P["symbols"][int(P["sym"][i])]) if "symbols" in P else str(int(P["sym"][i]))
        t = int(P["ts"][i])
        pre = [t - x for x in by_sym.get(s, []) if t - 3600 <= x <= t]
        if pre:
            lead.append(min(pre) / 60.0)
    out = dict(market=mkt, K=K, n_events=int(len(events)),
               n_captured=int(cap.sum()), capture_rate=round(float(cap.mean()), 4) if len(cap) else None,
               lead_median_min=round(float(np.median(lead)), 1) if lead else None,
               n_entry_records=len(entries),
               event_pre_state=dict(
                   captured=dict(ret15_med=round(float(np.median(P["F"][events[cap == 1], 1] * 100)), 3) if (cap == 1).any() else None,
                                 ret60_med=round(float(np.median(P["F"][events[cap == 1], 3] * 100)), 3) if (cap == 1).any() else None,
                                 range_pos_med=round(float(np.median(P["F"][events[cap == 1], 10])), 3) if (cap == 1).any() else None),
                   missed=dict(ret15_med=round(float(np.median(P["F"][events[cap == 0], 1] * 100)), 3) if (cap == 0).any() else None,
                               ret60_med=round(float(np.median(P["F"][events[cap == 0], 3] * 100)), 3) if (cap == 0).any() else None,
                               range_pos_med=round(float(np.median(P["F"][events[cap == 0], 10])), 3) if (cap == 0).any() else None)))
    return out


def load_entries(mkt):
    """(symbol, entry_epoch) 목록 — UP 은 GEN3·ZVOL 전진 원장, KR/US 는 prod_signals."""
    out = []
    if mkt == "UP":
        base = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
        for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
            p = os.path.join(base, f)
            if not os.path.exists(p):
                continue
            d = json.load(open(p))
            for b in ("pending", "open", "closed"):
                for t in d.get(b) or []:
                    ep = t.get("entry_ts_epoch") or t.get("signal_confirmed_epoch") or t.get("signal_bar_epoch")
                    if ep and t.get("symbol"):
                        out.append((str(t["symbol"]), int(ep)))
        arch = os.path.join(base, "forward_trades_closed_archive.jsonl")
        if os.path.exists(arch):
            for line in open(arch):
                line = line.strip()
                if not line:
                    continue
                try:
                    o = json.loads(line)
                except Exception:
                    continue
                ep = o.get("entry_ts_epoch") or o.get("signal_confirmed_epoch")
                if ep and o.get("symbol"):
                    out.append((str(o["symbol"]), int(ep)))
    else:
        p = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            for sym_, bt in con.execute("select symbol, bar_ts from prod_signals where market=?", (mkt,)):
                out.append((str(sym_), int(bt) + 120))
        finally:
            con.close()
    return out


def core_rule_key(conds):
    return json.dumps(conds, sort_keys=True)


def main(argv):
    cand = json.load(open(os.path.join(OUT, "candidates_IS.json")))
    # ① IS 상위 규칙 얼리기 — 조건 중복 제거, n/day 0.5~20, days>=3
    frozen = {}
    for mkt, v in cand.items():
        picks, seen = [], set()
        for r in (v.get("selected") or []) + (json.load(open(os.path.join(OUT, f"discovery_{mkt}.json")))["top"]):
            if r["n_per_day"] < 0.5 or r["n_per_day"] > 20 or r["days"] < 3:
                continue
            conds = r["conds"]
            key = core_rule_key(conds) + "|" + r["best_exit"]
            # 조건집합이 사실상 같은 규칙(임계만 미세 차이)은 하나만
            shape = json.dumps([[c[0], c[1]] for c in conds])
            if key in seen or any(s == shape for s in seen):
                continue
            seen.add(key)
            seen.add(shape)
            picks.append(dict(conds=conds, exit=r["best_exit"], is_net=r["best_net"], is_precision=r["precision"],
                              is_n=int(r["n"]), is_days=r["days"], is_ci=r.get("ci95", {}).get(r["best_exit"]),
                              is_pos_days=r["best_pos_days"], names=r.get("names")))
            if len(picks) >= TOPK:
                break
        frozen[mkt] = picks
    spec = dict(
        created_at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        protocol=("사전등록: IS 상위 규칙만 OOS로 넘긴다. 조건·청산·예산(20건/일 FIFO)·종목 30분 쿨다운 고정. "
                  "OOS는 1회만 평가하고, 평가 후 조건·임계·청산을 바꾸지 않는다."),
        splits=SPLIT,
        verdict_rule=dict(P1="OOS 정밀도(+3%) > OOS 기준율, 단측 이항 p<0.05",
                          P2="OOS 건당 순손익(같은 청산·비용 반영) > 0",
                          P3="OOS 표본 n >= 12",
                          decision="P1&P2&P3 → shadow 등록(관측 전용, 승격 없음) / P2만 → 보류 / ¬P2 → 기각"),
        live_promotion_unchanged=dict(min_labelled=200, min_blocks=10, ci_lower_gt=0, live_enabled=False),
        rules=frozen)
    json.dump(spec, open(os.path.join(OUT, "verify_spec_20261127.json"), "w"), ensure_ascii=False, indent=1, default=str)
    log("사전등록 저장:", os.path.join(OUT, "verify_spec_20261127.json"))

    # ③ OOS 평가
    out = dict(spec_created_at=spec["created_at"], evaluated_at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               verdict_rule=spec["verdict_rule"], markets={})
    for mkt, rules in frozen.items():
        P = load(mkt)
        dstr = P["dstr"]
        sp = SPLIT[mkt]
        is_m = dstr <= sp["is_end"]
        oos_m = dstr >= sp["oos_start"]
        base_oos = [float(P["lab"][oos_m, j].mean()) for j in range(3)]
        base_is = [float(P["lab"][is_m, j].mean()) for j in range(3)]
        out["markets"][mkt] = dict(oos_days=sorted(set(dstr[oos_m])), oos_rows=int(oos_m.sum()),
                                   base_rate_oos={f"+{K}%": round(base_oos[j], 4) for j, K in enumerate(KS)},
                                   base_rate_is={f"+{K}%": round(base_is[j], 4) for j, K in enumerate(KS)},
                                   results=[])
        for r in rules:
            mask = eval_rule(P, r["conds"])
            ism = rule_metrics(P, mask, r["exit"], base_is, sel_m=is_m)
            oo = rule_metrics(P, mask, r["exit"], base_oos, sel_m=oos_m)
            p1 = (oo.get("n", 0) > 0 and oo.get(f"p_+3", 1) < 0.05 and oo.get(f"precision_+3", 0) > base_oos[1])
            p2 = oo.get("mean_net", -1) > 0
            p3 = oo.get("n", 0) >= 12
            verdict = "shadow" if (p1 and p2 and p3) else ("보류" if p2 else "기각")
            reason = []
            if not p1:
                reason.append(f"OOS 정밀도 미달(p={oo.get('p_+3')}, prec={oo.get('precision_+3')} vs base {round(base_oos[1],4)})")
            if not p2:
                reason.append(f"OOS 순손익 음수({oo.get('mean_net')})")
            if not p3:
                reason.append(f"OOS 표본 부족(n={oo.get('n')})")
            out["markets"][mkt]["results"].append(dict(conds=r["conds"], exit=r["exit"], names=r.get("names"),
                                                       IS=ism, OOS=oo, P1=bool(p1), P2=bool(p2), P3=bool(p3),
                                                       verdict=verdict, reason=reason))
            log(f"[{mkt}] {verdict:5s} IS {ism.get('mean_net')} → OOS {oo.get('mean_net')} "
                f"(n={oo.get('n')}, prec+3={oo.get('precision_+3')}, p={oo.get('p_+3')}) {r['conds']}")
        # 포착/누락 해부(UP GEN3·ZVOL, KR/US prod_signals)
        P2_ = P
        out["markets"][mkt]["capture"] = capture_analysis(P2_, mkt)
        log(f"[{mkt}] 기존 전략 포착률 {out['markets'][mkt]['capture']['capture_rate']}")
    json.dump(out, open(os.path.join(OUT, "verification.json"), "w"), ensure_ascii=False, indent=1, default=str)
    ck = json.load(open(os.path.join(OUT, "checkpoint.json")))
    ck["verify"] = dict(at=out["evaluated_at"],
                        verdicts={m: [r["verdict"] for r in v["results"]] for m, v in out["markets"].items()})
    ck["next"] = "register"
    json.dump(ck, open(os.path.join(OUT, "checkpoint.json"), "w"), ensure_ascii=False, indent=1)
    log(json.dumps(ck["verify"], ensure_ascii=False))


if __name__ == "__main__":
    main(sys.argv)
