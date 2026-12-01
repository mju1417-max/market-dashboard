#!/usr/bin/env python3
"""P120 3단계 — Walk-Forward 점수로 개발 구간 선택 → OOS 1회 평가 → 5대 게이트 + 기존 공식 비교.

선택 규칙(개발 구간만 사용, OOS 미열람)
 - 후보: 모델 5종 × 상위 p%(1·2·5·10·20) × 선택방식 2종(일별 횡단면 순위 / 학습창 절대 임계값) × 청산설계 4종
 - 점수: 개발 전반·후반 두 구간 평균의 최솟값(부호 안정성)
게이트: ① OOS 비용차감 평균>0 ② 일 블록 95% CI 하한>0 ③ 상위 5일 제외>0
        ④ 5슬롯 FIFO 포트폴리오(모델 점수 순) >0 ⑤ 미래봉 교란 불변성 PASS
"""
import json
import sys
import time

import numpy as np

import lib120 as P
import lib118 as L18
import lib119 as L19

PS = (1, 2, 5, 10, 20)
MODES = ("rank", "abs")
PRIMARY = ("rank",)   # 1차 채택 방식: 일별 횡단면 상위 p%(점수 분포 이동에 강함)

RULES = {
    ("daily", "KR"): [("KR_DROPGAP_M", [("r5", "<=", -0.075), ("rs5", ">=", -0.03), ("gap1", ">=", 0.01)], 10, 0.05),
                      ("KR_DROPGAP_S", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)], 10, 0.05),
                      ("KR_BREAK60", [("hh60", ">=", -0.005), ("vratio5", ">=", 1.2), ("c_ma20", ">", 0.0)], 10, 0.05)],
    ("daily", "US"): [("US_DROPGAP", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)], 10, 0.05)],
    ("daily", "UP"): [("UP_BREAK60", [("hh60", ">=", -0.03), ("vratio5", ">=", 1.6), ("c_ma20", ">", 0.0),
                                      ("idx_ma60", ">", 0.0)], 5, 0.05)],
    ("hourly", "KR"): [("KR_INDEX_DIP", [("idx_r24", "<=", -0.0354), ("rng24", ">=", 0.214)], 72, 0.10),
                       ("KR_BREAKOUT", [("hh120", ">=", -0.005), ("vr6_24", ">=", 2.5)], 72, 0.10),
                       ("KR_PARABOLIC", [("rng24", ">=", 0.214), ("hh24", ">=", -0.0046)], 72, 0.10)],
    ("hourly", "US"): [("US_SELLOFF", [("idx_dd20", "<=", -0.0514), ("r24", "<=", -0.0673)], 72, 0.10)],
    ("hourly", "UP"): [],
}


def prep(ds, mk):
    d = P.load_daily(mk) if ds == "daily" else P.load_hourly(mk)
    base = np.isfinite(d["F"]).sum(axis=1) >= int(0.6 * d["F"].shape[1])
    cost = P.COST[mk]
    nets = {}
    for (H, TP) in P.DESIGNS[ds]:
        pay, hit, ok, mfe, term = P.payoff(ds, d, H, TP)
        nets[(H, TP)] = dict(pay=pay, hit=hit, ok=ok)
    if ds == "daily":
        fill = P.fill_ok_daily(d, base)
    else:
        fill = P.fill_ok_hourly(d, P.hourly_volume(mk), base)
    return d, base, fill, cost, nets


def rank_pct(sc, day, base):
    """같은 날 횡단면 순위 백분위(0~1). 일별 상위 p% 선택에 쓴다."""
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(day, kind="stable")
    ds = day[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ds)) + 1, len(ds)]
    sub = np.asarray(sc)[o]
    bm = base[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        m = bm[a:b]
        v = sub[a:b][m]
        v = v[np.isfinite(v)]
        if len(v) < 5:
            continue
        r = np.argsort(np.argsort(v, kind="stable"), kind="stable").astype(np.float32)
        tmp = np.full(b - a, np.nan, np.float32)
        idx = np.flatnonzero(m)
        fin = np.isfinite(sub[a:b][m])
        tmp[idx[fin]] = r / max(len(v) - 1, 1)
        out[o[a:b]] = tmp
    return out


def eval_daily(d, mask, H, TP, cost, extra_cost=0.0):
    gross, eks, valid, hit = L18.outcomes(d["E"], d["HI"], d["LO"], d["CL"], d["OP"], H, TP, None)
    net = gross - cost - extra_cost
    m = mask & valid & np.isfinite(net)
    th = P.thin_daily(m, eks, d["sym"], d["day"])
    idx = np.flatnonzero(th)
    n = len(d["day"])
    j = np.minimum(idx + np.maximum(eks[idx].astype(int), 1), n - 1)
    same = d["sym"][j] == d["sym"][idx]
    exit_day = np.where(same, d["day"][j], d["day"][idx])
    return dict(net=net[idx], day=d["day"][idx], exit_day=exit_day, hit=hit[idx], idx=idx)


def eval_hourly(d, mask, H, TP, cost, extra_cost=0.0):
    idx = np.flatnonzero(mask)
    idx = P.episodes(idx, d["sym"], d["ts"], H)
    net, eks, ets = L19.exact(idx, d, H, int(round(TP * 100)), None, cost + extra_cost)
    ok = ~np.isnan(net)
    idx, net, ets = idx[ok], net[ok], ets[ok]
    return dict(net=net, day=(d["ts"][idx] // 86400), exit_day=(ets // 86400),
                entry_ts=d["ts"][idx], exit_ts=ets, idx=idx, hit=None)


def evaluate(ds, d, mask, H, TP, cost, extra_cost=0.0):
    return (eval_daily if ds == "daily" else eval_hourly)(d, mask, H, TP, cost, extra_cost)


def gate_summary(ds, d, r, key):
    days = r["day"]
    s = P.summ(r["net"], days, r.get("hit"))
    if s["n"] > 5:
        d0 = np.unique(np.r_[days, r["exit_day"]])
        s["portfolio"] = P.portfolio5(days, r["exit_day"], r["net"], key[r["idx"]], days=d0)
        s["portfolio_liq"] = P.portfolio5(days, r["exit_day"], r["net"],
                                          np.nan_to_num(d["F"][r["idx"], d["feats"].index(
                                              "liq20" if ds == "daily" else "d_liq20")]), days=d0)
    s["quarterly"] = P.quarterly(r["net"], days)
    return s


def main(mk, ds):
    t0 = time.time()
    d, base, fill, cost, nets = prep(ds, mk)
    wf = np.load(P.BASE + f"wf_{ds}_{mk}.npz")
    meta = json.load(open(P.BASE + f"wf_{ds}_{mk}.json"))
    day = (d["day"] if ds == "daily" else (d["ts"] // 86400)).astype(np.int32)
    split_day = meta["split_day"]
    dev_m = day < split_day
    oos_m = day >= split_day
    liq = np.nan_to_num(d["F"][:, d["feats"].index("liq20" if ds == "daily" else "d_liq20")], nan=0.0)
    blocks = meta["blocks"]
    rank = {m: rank_pct(wf[m], day, base & np.isfinite(wf[m])) for m in meta["models"]}

    def sel_mask(model, p, mode):
        if mode == "rank":
            return base & np.isfinite(rank[model]) & (rank[model] >= 1 - p / 100.0)
        sc = wf[model]
        m = np.zeros(len(sc), bool)
        for e in meta["thr"][model]:
            b = blocks[e["block"]]
            m |= (day >= b["start"]) & (day < b["end"]) & (sc >= e["q"][str(p)])
        return m & base

    out = dict(market=mk, dataset=ds, cost=cost, split_day=int(split_day), label=meta["label"],
               designs=[list(x) for x in P.DESIGNS[ds]],
               base_rate=dict(dev=meta["base_rate_dev"], oos=meta["base_rate_oos"]),
               blocks=[{k: b[k] for k in ("bi", "tag", "k", "start", "end", "train_rows",
                                          "block_rows", "skipped")} for b in blocks],
               models={}, grid=[], picks=[], oos=[], controls=[], rules=[])

    from sklearn.metrics import roc_auc_score
    H0, TP0 = P.LABEL[ds]
    pay, hit, ok, mfe, term = P.payoff(ds, d, H0, TP0)
    for model in meta["models"]:
        sc = wf[model]
        good = np.isfinite(sc) & base & ok
        try:
            auc_dev = float(roc_auc_score(hit[good & dev_m], sc[good & dev_m]))
            auc_oos = float(roc_auc_score(hit[good & oos_m], sc[good & oos_m]))
        except ValueError:
            auc_dev = auc_oos = None
        out["models"][model] = dict(
            auc_dev=auc_dev, auc_oos=auc_oos,
            corr_oos=float(np.corrcoef(sc[good & oos_m], pay[good & oos_m])[0, 1]),
            sel_rate_oos={str(p): float(sel_mask(model, p, "abs")[oos_m].mean()) for p in (1, 2, 5)})

    # ---------- 개발 구간 그리드
    dev_days = np.unique(day[dev_m & np.isfinite(wf[meta["models"][0]])])
    half = dev_days[len(dev_days) // 2]
    devA = dev_m & (day <= half)
    devB = dev_m & (day > half)
    for model in meta["models"]:
        for mode in MODES:
            for p in PS:
                sm = sel_mask(model, p, mode) & fill
                for (H, TP) in P.DESIGNS[ds]:
                    z = nets[(H, TP)]
                    net = z["pay"] - cost
                    m = sm & z["ok"] & np.isfinite(net)
                    a, b = net[m & devA], net[m & devB]
                    if len(a) < 20 or len(b) < 20:
                        continue
                    out["grid"].append(dict(model=model, mode=mode, p=p, H=H, TP=TP,
                                            nA=int(len(a)), nB=int(len(b)),
                                            mA=float(a.mean()), mB=float(b.mean()),
                                            score=float(min(a.mean(), b.mean()))))
        print(f"  grid {model} {round(time.time() - t0, 1)}s", flush=True)

    min_n = 100 if ds == "daily" else 120
    picks = []
    for model in meta["models"]:
        rows = [g for g in out["grid"] if g["model"] == model and g["mode"] in PRIMARY
                and g["nA"] >= min_n and g["nB"] >= min_n]
        if not rows:
            continue
        best = max(rows, key=lambda g: g["score"])
        picks.append(dict(model=model, mode=best["mode"], p=best["p"], H=best["H"], TP=best["TP"],
                          devA=best["mA"], devB=best["mB"], score=best["score"],
                          dev_n=best["nA"] + best["nB"]))
    picks.sort(key=lambda x: -x["score"])
    out["picks"] = picks

    # ---------- OOS 1회 평가
    for c in picks:
        m = sel_mask(c["model"], c["p"], c["mode"]) & fill & oos_m
        r = evaluate(ds, d, m, c["H"], c["TP"], cost)
        s = gate_summary(ds, d, r, wf[c["model"]])
        s.update({k: c[k] for k in ("model", "mode", "p", "H", "TP", "devA", "devB")})
        g = dict(G1=bool(s["n"] > 0 and s["mean"] > 0),
                 G2=bool(s["n"] > 5 and s["ci_lo"] is not None and s["ci_lo"] > 0),
                 G3=bool(s["mean_ex_top5"] is not None and s["mean_ex_top5"] > 0),
                 G4=bool(s.get("portfolio") and s["portfolio"]["ret"] > 0),
                 G5=None)
        s["gates"] = g
        s["pass4"] = all(v for v in g.values() if v is not None)
        out["oos"].append(s)
        print(f"  OOS {c['model']} {c['mode']} p{c['p']} H{c['H']}TP{c['TP']}: n={s['n']} "
              f"mean={s['mean']:+.4f} CI[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}] "
              f"ex5={(s['mean_ex_top5'] or 0):+.4f} port={(s.get('portfolio') or {}).get('ret', 0):+.1%} "
              f"port_liq={(s.get('portfolio_liq') or {}).get('ret', 0):+.1%} pass4={s['pass4']}", flush=True)

    if picks:
        c = picks[0]
        m = sel_mask(c["model"], c["p"], c["mode"]) & fill & oos_m
        r = evaluate(ds, d, m, c["H"], c["TP"], cost)
        det = {}
        det["cost_plus_30bp"] = P.summ(r["net"] - 0.003, r["day"])
        rs = evaluate(ds, d, m, c["H"], c["TP"], cost, extra_cost=0.003)
        det["strict_plus_30bp"] = P.summ(rs["net"], rs["day"])
        z = nets[(c["H"], c["TP"])]
        bn = np.where(z["ok"] & base, z["pay"] - cost, np.nan)
        okb = np.isfinite(bn)
        ud, inv = np.unique(day[okb], return_inverse=True)
        dm = np.bincount(inv, weights=bn[okb]) / np.maximum(np.bincount(inv), 1)
        mp = {int(ud[i]): dm[i] for i in range(len(ud))}
        ex = np.array([r["net"][i] - mp.get(int(r["day"][i]), np.nan) for i in range(len(r["net"]))])
        e = P.summ(ex, r["day"])
        det["excess"] = dict(n=e.get("n"), mean=e.get("mean"), ci_lo=e.get("ci_lo"), ci_hi=e.get("ci_hi"))
        det["symbols"] = int(len(np.unique(d["sym"][r["idx"]])))
        det["top_symbols"] = sorted([(str(d["names"][s]), int((d["sym"][r["idx"]] == s).sum()))
                                     for s in np.unique(d["sym"][r["idx"]])], key=lambda x: -x[1])[:8]
        det["loss_tail"] = dict(p05=float(np.percentile(r["net"], 5)), p01=float(np.percentile(r["net"], 1)),
                                worst=float(r["net"].min()),
                                frac_le_10=float((r["net"] <= -0.10).mean()))
        out["detail"] = det

    # ---------- 단일 특징 통제(같은 방식·같은 p%를 단일 특징으로)
    for f in ("atr14" if ds == "daily" else "atr24",
              "hh60" if ds == "daily" else "hh120",
              "r20" if ds == "daily" else "r24",
              "vratio5" if ds == "daily" else "vr6_24",
              "liq20" if ds == "daily" else "d_liq20"):
        col = d["F"][:, d["feats"].index(f)]
        rp = rank_pct(col, day, base & np.isfinite(col))
        for p in (1, 2, 5):
            m = fill & base & np.isfinite(rp) & (rp >= 1 - p / 100.0) & oos_m
            r = evaluate(ds, d, m, P.LABEL[ds][0], P.LABEL[ds][1], cost)
            s = P.summ(r["net"], r["day"], r.get("hit"))
            out["controls"].append(dict(feature=f, mode="rank", p=p, n=s.get("n"), mean=s.get("mean"),
                                        ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
                                        mean_ex_top5=s.get("mean_ex_top5"), win=s.get("win_rate")))

    # ---------- 기존 P118/P119 공식 대비
    for nm, conds, H, TP in RULES.get((ds, mk), []):
        rm = P.rule_mask(d["F"], conds, d["feats"]) & base
        r = evaluate(ds, d, rm & fill & oos_m, H, TP, cost)
        s = gate_summary(ds, d, r, liq)
        s.update(rule=nm, H=H, TP=TP, kind="rule")
        out["rules"].append(s)
        print(f"  RULE {nm}: n={s.get('n')} mean={(s.get('mean') or 0):+.4f} "
              f"CI[{(s.get('ci_lo') or 0):+.4f},{(s.get('ci_hi') or 0):+.4f}]", flush=True)
        if picks:
            c = picks[0]
            sm = sel_mask(c["model"], c["p"], c["mode"])
            ri = evaluate(ds, d, rm & sm & fill & oos_m, H, TP, cost)
            si = gate_summary(ds, d, ri, wf[c["model"]])
            si.update(rule=nm + f" ∩ {c['model']} 상위{c['p']}%", H=H, TP=TP, kind="intersect")
            out["rules"].append(si)
            sc = wf[c["model"]]
            sub = rm & base & dev_m & np.isfinite(sc)
            if sub.sum() > 50:
                med = float(np.median(sc[sub]))
                rh = rm & (sc >= med)
                rh_r = evaluate(ds, d, rh & fill & oos_m, H, TP, cost)
                sh = gate_summary(ds, d, rh_r, sc)
                sh.update(rule=nm + f" ∩ {c['model']} ≥개발 중앙값", H=H, TP=TP, kind="rule+model_median")
                out["rules"].append(sh)

    out["seconds"] = round(time.time() - t0, 1)
    json.dump(out, open(P.BASE + f"eval_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[eval {ds} {mk}] done {out['seconds']}s", flush=True)


if __name__ == "__main__":
    for arg in (sys.argv[1:] or ["daily:KR", "daily:US", "daily:UP",
                                 "hourly:KR", "hourly:US", "hourly:UP"]):
        ds, mk = arg.split(":")
        main(mk, ds)
