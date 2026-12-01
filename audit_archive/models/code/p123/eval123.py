#!/usr/bin/env python3
"""P123 2단계 — 진화 후보를 개발구간에서만 선택하고 OOS는 1회만 평가.

두 가지 선택 방식을 모두 평가한다(둘 다 개발구간만 사용).
  ts  : 같은 봉 시각 횡단면 상위 p%  (P121 방식 — 같은 날 늦은 봉 정보가 새지 않는다)
  abs : 개발구간 점수 분포의 상위 p% 절대 임계값 (P120 'abs' 방식 — 시장국면형 점수에 맞음)

사용: python3 eval123.py KR [--src nt --suffix _nt]
출력: research/.p123/eval_{MK}{suffix}.json, formula_ledger.jsonl(append)
"""
import argparse
import ast
import glob
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import lib123 as L
import gp_symbolic as G
import lib120 as P

BASE = "<WORKSPACE>/research/.p123/"
P120 = "<WORKSPACE>/research/.p120/"
P121 = "<WORKSPACE>/research/.p121/"
MIN_DEV = 80
MODES = ("ts", "abs")


def load_cands(mk, src=None):
    best = {}
    for f in sorted(glob.glob(BASE + f"evolve_{mk}*.json")):
        if src and src not in os.path.basename(f):
            continue
        for c in json.load(open(f))["candidates"]:
            c = dict(c)
            c["src"] = os.path.basename(f)
            if c["expr_raw"] not in best or c["fit"] > best[c["expr_raw"]]["fit"]:
                best[c["expr_raw"]] = c
    return sorted(best.values(), key=lambda c: -c["fit"])


def pick_p(devs):
    cand = [(p, min(devs[p]["dev1"].get("mean", -9) if devs[p]["dev1"].get("n", 0) >= MIN_DEV else -9,
                    devs[p]["dev2"].get("mean", -9) if devs[p]["dev2"].get("n", 0) >= MIN_DEV else -9))
            for p in devs]
    cand.sort(key=lambda x: -x[1])
    return cand[0][0], cand


def eval_formula(ctx, sc, name, family="gp", mode="ts", detail=True):
    d = ctx["d"]
    base, fill, day, ts = ctx["base"], ctx["fill"], ctx["day"], d["ts"]
    sp = ctx["split"]
    H, TP = L.DESIGN
    cost = ctx["cost"]
    dev1_day, cut_day = sp["mid"] // 86400, sp["cut"] // 86400
    rank = None
    if mode == "ts":
        rank = L.rank_ts(sc, ts, base & np.isfinite(sc))
    else:
        d1 = np.flatnonzero(sp["dev1"] & base & np.isfinite(sc))
    out = dict(name=name, family=family, mode=mode, design=[H, TP], p_grid={}, chosen=None)
    devs, masks, thr = {}, {}, {}
    for p in L.PS:
        if mode == "ts":
            m = L.select_mask(rank, p, base, fill)
        else:
            thr[p] = float(np.nanquantile(sc[d1], 1.0 - p / 100.0))
            m = base & fill & np.isfinite(sc) & (sc >= thr[p])
        masks[p] = m
        r1 = L.eval_sel(ctx, m & (day < dev1_day), H, TP)
        r2 = L.eval_sel(ctx, m & (day >= dev1_day) & (day < cut_day), H, TP)
        s1, s2 = P.summ(r1["net"], r1["day"]), P.summ(r2["net"], r2["day"])
        devs[p] = dict(dev1=s1, dev2=s2)
        out["p_grid"][str(p)] = dict(
            dev1=dict(n=s1.get("n"), mean=s1.get("mean"), ci_lo=s1.get("ci_lo"), win=s1.get("win_rate")),
            dev2=dict(n=s2.get("n"), mean=s2.get("mean"), ci_lo=s2.get("ci_lo"), win=s2.get("win_rate")))
    p, ranked = pick_p(devs)
    out["chosen"] = dict(p=p, mode=mode, dev1=out["p_grid"][str(p)]["dev1"],
                         dev2=out["p_grid"][str(p)]["dev2"], dev_score=ranked[0][1],
                         thr=(thr.get(p) if mode == "abs" else None))
    m = masks[p] & (day >= cut_day)
    r = L.eval_sel(ctx, m, H, TP)
    s = L.summary(ctx, r)
    s["p"] = p
    s["mode"] = mode
    out["oos"] = s
    out["oos"]["blocks"] = L.blocks(r, 3)
    out["oos"]["n_sel"] = int(m.sum())
    if s.get("n", 0) > 0:
        import eval120 as E
        r2 = E.eval_hourly(d, m, H, TP, cost + 0.003)
        out["oos_strict30"] = P.summ(r2["net"], r2["day"])
        z = ctx["nets"][(H, TP)]
        bn = np.where(z["ok"] & base, z["pay"] - cost, np.nan)
        okb = np.isfinite(bn)
        ud, inv = np.unique(day[okb], return_inverse=True)
        dmv = np.bincount(inv, weights=bn[okb]) / np.maximum(np.bincount(inv), 1)
        mp = {int(u): dv for u, dv in zip(ud, dmv)}
        ex = np.array([r["net"][i] - mp.get(int(r["day"][i]), np.nan) for i in range(len(r["net"]))])
        e = P.summ(ex, r["day"])
        out["excess"] = dict(n=e.get("n"), mean=e.get("mean"), ci_lo=e.get("ci_lo"), ci_hi=e.get("ci_hi"))
        out["symbols"] = int(len(np.unique(d["sym"][r["idx"]])))
        out["per_day"] = s.get("per_day")
        liq = np.nan_to_num(d["F"][r["idx"], d["feats"].index("d_liq20")], nan=0.0)
        out["top_symbols"] = sorted([(str(d["names"][s2]), int((d["sym"][r["idx"]] == s2).sum()))
                                     for s2 in np.unique(d["sym"][r["idx"]])], key=lambda x: -x[1])[:6]
        out["liq_share_top"] = float(np.sort(liq)[-max(1, len(liq) // 5):].sum() / max(liq.sum(), 1e-9))
        if detail:
            out["plateau"] = {}
            for (H2, TP2) in L.PLATEAU:
                rr = L.eval_sel(ctx, m, H2, TP2)
                s2 = P.summ(rr["net"], rr["day"])
                out["plateau"][f"H{H2}_TP{int(TP2*100)}"] = dict(n=s2.get("n"), mean=s2.get("mean"),
                                                                 ci_lo=s2.get("ci_lo"), win=s2.get("win_rate"))
    return out


def status_of(rec):
    o = rec.get("oos") or {}
    g = L.gates(o, inv_pass=True)
    if o.get("n", 0) == 0:
        return "fail", g, ["no_trades"]
    reasons = [k for k, cond in (("mean<=0", not g["G1"]), ("ci_lo<=0", not g["G2"]),
                                 ("ex_top5<=0", not g["G3"]), ("portfolio<=0", not g["G4"])) if cond]
    if all(g.values()):
        return "oos_pass", g, reasons
    if g["G1"] and g["G3"]:
        return "borderline", g, reasons
    return "fail", g, reasons


# ---------------------------------------------------------------- controls
def _design(ctx, rows):
    F, d = ctx["d"]["F"], ctx["d"]
    med, iqr = ctx["std"]
    X = np.empty((len(rows), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo, hi = np.searchsorted(rows, s), np.searchsorted(rows, e)
        if hi <= lo:
            continue
        xb = L.transform(F, med, iqr, s, e)
        X[lo:hi] = xb[rows[lo:hi] - s]
    return X


def ridge_score(ctx, rows_dev, alpha=300.0):
    from sklearn.linear_model import Ridge
    F, d = ctx["d"]["F"], ctx["d"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    X = _design(ctx, rows_dev)
    y = z["pay"][rows_dev] - ctx["cost"]
    mdl = Ridge(alpha=alpha).fit(X, y)
    coef, b = mdl.coef_.copy(), float(mdl.intercept_)
    n = F.shape[0]
    out = np.empty(n, np.float32)
    for s in range(0, n, L.CHUNK):
        e = min(s + L.CHUNK, n)
        xb = L.transform(F, ctx["std"][0], ctx["std"][1], s, e)
        out[s:e] = xb @ coef + b
    return out, dict(intercept=b, top=[(d["feats"][i], float(coef[i])) for i in np.argsort(-np.abs(coef))[:8]])


def poly_lasso_score(ctx, sample, topk=6):
    from sklearn.linear_model import LassoCV
    F, d = ctx["d"]["F"], ctx["d"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    med, iqr = ctx["std"]
    Xs = _design(ctx, sample)
    y = z["pay"][sample] - ctx["cost"]
    ok = np.isfinite(y)
    cors = np.array([abs(np.corrcoef(Xs[ok, j], y[ok])[0, 1]) if np.std(Xs[ok, j]) > 1e-9 else 0.0
                     for j in range(F.shape[1])])
    top = list(np.argsort(-cors)[:topk])
    pairs = [(a, b) for i, a in enumerate(top) for b in top[i:]]
    feats = d["feats"]

    def build(Xb):
        return np.stack([Xb[:, j] for j in top] + [Xb[:, a] * Xb[:, b] for (a, b) in pairs], axis=1)

    Zs = build(Xs)
    ok2 = ok & np.isfinite(Zs).all(axis=1)
    mdl = LassoCV(cv=3, alphas=np.logspace(-6, -1, 16), random_state=0, max_iter=3000).fit(Zs[ok2], y[ok2])
    w, b0 = mdl.coef_, float(mdl.intercept_)
    n = F.shape[0]
    out = np.empty(n, np.float32)
    for s in range(0, n, L.CHUNK):
        e = min(s + L.CHUNK, n)
        xb = L.transform(F, med, iqr, s, e)
        out[s:e] = build(xb) @ w + b0
    terms = [dict(term=feats[top[i]], coef=float(w[i])) for i in range(len(top))]
    terms += [dict(term=f"{feats[a]}*{feats[b]}", coef=float(w[len(top) + k])) for k, (a, b) in enumerate(pairs)]
    terms = sorted([t for t in terms if abs(t["coef"]) > 1e-9], key=lambda t: -abs(t["coef"]))
    return out, dict(intercept=b0, alpha=float(mdl.alpha_), n_terms=len(terms), terms=terms[:12],
                     features_used=[feats[j] for j in top])


def baseline_rows(mk):
    out = {}
    try:
        e = json.load(open(P120 + f"eval_hourly_{mk}.json"))
        out["p120_models"] = [({k: s.get(k) for k in ("model", "mode", "p", "H", "TP", "n", "mean",
                                                      "ci_lo", "ci_hi", "mean_ex_top5", "win_rate", "pass4")}
                               | {"portfolio": (s.get("portfolio") or {}).get("ret")}) for s in e.get("oos", [])]
        out["p120_rules"] = [({k: s.get(k) for k in ("rule", "kind", "H", "TP", "n", "mean",
                                                     "ci_lo", "ci_hi", "mean_ex_top5", "win_rate")}
                              | {"portfolio": (s.get("portfolio") or {}).get("ret")}) for s in e.get("rules", [])]
    except Exception as ex:  # noqa: BLE001
        out["p120_models"] = f"unavailable: {ex}"
    if mk == "US":
        try:
            f = json.load(open(P121 + "final121.json"))
            out["p121_us"] = [({k: r.get(k) for k in ("name", "p", "dip", "H", "TP")}
                               | {f"oos_{kk}": (r.get("oos") or {}).get(kk) for kk in ("n", "mean", "ci_lo", "mean_ex_top5")}
                               | {"oos_port": ((r.get("oos") or {}).get("portfolio") or {}).get("ret")}) for r in f]
        except Exception as ex:  # noqa: BLE001
            out["p121_us"] = f"unavailable: {ex}"
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market", choices=list(L.MARKETS))
    ap.add_argument("--topn", type=int, default=10)
    ap.add_argument("--skip-controls", action="store_true")
    ap.add_argument("--src", default="")
    ap.add_argument("--suffix", default="")
    a = ap.parse_args()
    t0 = time.time()
    mk = a.market
    ctx = L.prep(mk)
    d, F, base, sp = ctx["d"], ctx["d"]["F"], ctx["base"], ctx["split"]
    day = ctx["day"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    med, iqr = L.std_fit(F, np.flatnonzero(sp["dev1"] & base & z["ok"]))
    ctx["std"] = (med, iqr)

    cands = load_cands(mk, a.src or None)
    print(f"[{mk}] candidates pooled={len(cands)} cut={sp['cut']} mid={sp['mid']}", flush=True)

    kept, vecs, records, score_by_name = [], [], [], {}
    for c in cands:
        if len(kept) >= a.topn:
            break
        tree = ast.literal_eval(c["tree"])
        sc = L.score_all(F, med, iqr, tree, G.ev)
        if np.nanstd(sc) < 1e-9:
            continue
        if vecs:
            cmax = max(abs(float(np.corrcoef(sc, v)[0, 1])) for v in vecs)
            if cmax > 0.97:
                print(f"  drop(dup {cmax:.3f}) {c['expr_raw'][:70]}", flush=True)
                continue
        vecs.append(sc)
        score_by_name[c["expr_raw"]] = sc
        c["tree_obj"] = tree
        kept.append(c)
        print(f"  eval #{len(kept)} fit={c['fit']:+.5f} {c['expr_raw'][:88]}", flush=True)
        for mode in MODES:
            rec = eval_formula(ctx, sc, c["expr_raw"], "gp", mode=mode, detail=True)
            rec.update(fit_train=c["fit"], nodes=c["nodes"], depth=c["depth"], vars=c["vars"],
                       src=c["src"], tree=c["tree"])
            st, g, reasons = status_of(rec)
            rec.update(status=st, gates=g, reasons=reasons)
            records.append(rec)
            o = rec["oos"]
            print(f"    [{mode}] p{rec['chosen']['p']} dev1={rec['chosen']['dev1']['mean']:+.4f} "
                  f"dev2={rec['chosen']['dev2']['mean']:+.4f} | OOS n={o.get('n')} "
                  f"mean={(o.get('mean') or 0):+.4f} CI[{(o.get('ci_lo') or 0):+.4f},{(o.get('ci_hi') or 0):+.4f}] "
                  f"ex5={(o.get('mean_ex_top5') or 0):+.4f} port={(o.get('portfolio') or {}).get('ret', 0):+.1%} {st}",
                  flush=True)

    # ---- GP 결합(개발구간만): Ridge 결합 + 순위 평균 앙상블
    blend_recs = []
    top = sorted(records, key=lambda r: -r["fit_train"])[:5]
    names_top = list(dict.fromkeys(r["name"] for r in top))
    rows_dev = np.flatnonzero(sp["dev1"] & base & z["ok"])
    if len(names_top) >= 2:
        from sklearn.linear_model import Ridge as _Ridge
        for mode in MODES:
            S = np.stack([score_by_name[n] for n in names_top], axis=1)
            sd = S[rows_dev].std(axis=0)
            sd = np.where(sd > 1e-9, sd, 1.0)
            Zs = S / sd
            y = z["pay"][rows_dev] - ctx["cost"]
            mdl = _Ridge(alpha=1.0).fit(Zs[rows_dev], y)
            blend_sc = (Zs @ mdl.coef_ + mdl.intercept_).astype(np.float32)
            rec = eval_formula(ctx, blend_sc, "GP-blend(Ridge,top5)", "gp_blend", mode=mode, detail=False)
            st, g, rr = status_of(rec)
            rec.update(status=st, gates=g, reasons=rr, members=names_top,
                       coef=[float(x) for x in mdl.coef_], intercept=float(mdl.intercept_))
            blend_recs.append(rec)
            print(f"  BLEND ridge[{mode}]: p{rec['chosen']['p']} dev1={rec['chosen']['dev1']['mean']:+.4f} "
                  f"dev2={rec['chosen']['dev2']['mean']:+.4f} OOS={(rec['oos'].get('mean') or 0):+.4f} "
                  f"CI[{(rec['oos'].get('ci_lo') or 0):+.4f}] {st}", flush=True)
            rk = np.mean([L.rank_ts(score_by_name[n], d["ts"], base & np.isfinite(score_by_name[n]))
                          for n in names_top], axis=0).astype(np.float32)
            if mode == "ts":
                rec2 = eval_formula(ctx, rk, "GP-ens(rank mean top5)", "gp_ens", mode="ts", detail=False)
                st2, g2, r22 = status_of(rec2)
                rec2.update(status=st2, gates=g2, reasons=r22, members=names_top)
                blend_recs.append(rec2)
                print(f"  BLEND rank[ts]: p{rec2['chosen']['p']} OOS={(rec2['oos'].get('mean') or 0):+.4f} "
                      f"CI[{(rec2['oos'].get('ci_lo') or 0):+.4f}] {st2}", flush=True)

    controls, singles = {}, []
    if not a.skip_controls:
        rng = np.random.default_rng(5)
        rsub = np.sort(rows_dev[rng.choice(len(rows_dev), min(120000, len(rows_dev)), replace=False)])
        try:
            sc, info = ridge_score(ctx, rows_dev)
            for mode in MODES:
                rec = eval_formula(ctx, sc, "Ridge(34피처,alpha=300)", "control_linear", mode=mode, detail=False)
                st, g, rr = status_of(rec)
                rec.update(status=st, gates=g, reasons=rr, info=info)
                controls[f"ridge_{mode}"] = rec
                print(f"  CONTROL ridge[{mode}]: OOS={(rec['oos'].get('mean') or 0):+.4f} "
                      f"CI[{(rec['oos'].get('ci_lo') or 0):+.4f}] p{rec['chosen']['p']} {st}", flush=True)
        except Exception as ex:  # noqa: BLE001
            controls["ridge"] = f"failed: {ex}"
        try:
            sc, info = poly_lasso_score(ctx, rsub)
            for mode in MODES:
                rec = eval_formula(ctx, sc, "Lasso(상위6피처+상호작용)", "control_poly", mode=mode, detail=False)
                st, g, rr = status_of(rec)
                rec.update(status=st, gates=g, reasons=rr, info=info)
                controls[f"lasso_{mode}"] = rec
                print(f"  CONTROL lasso[{mode}]: OOS={(rec['oos'].get('mean') or 0):+.4f} "
                      f"CI[{(rec['oos'].get('ci_lo') or 0):+.4f}] p{rec['chosen']['p']} {st}", flush=True)
        except Exception as ex:  # noqa: BLE001
            controls["lasso"] = f"failed: {ex}"
        for fname in ("idx_r120", "idx_dd20", "d_ret20", "c_ma120", "atr24", "d_liq20"):
            j = d["feats"].index(fname)
            for sgn in (1, -1):
                sc = (sgn * F[:, j]).astype(np.float32)
                if np.nanstd(sc) < 1e-9:
                    continue
                for mode in MODES:
                    rec = eval_formula(ctx, sc, f"{'-' if sgn < 0 else ''}{fname}", "single", mode=mode, detail=False)
                    st, g, rr = status_of(rec)
                    rec.update(status=st, gates=g, reasons=rr, sign=sgn, nodes=1, depth=0, vars=[fname])
                    singles.append(rec)
        singles.sort(key=lambda r: -r["chosen"]["dev_score"])
        print("  SINGLE best:", [(r["name"], r["mode"], round(r["chosen"]["dev_score"], 4),
                                  round(r["oos"].get("mean") or 0, 4), r["status"]) for r in singles[:5]], flush=True)

    gp = [r for r in records]
    gp.sort(key=lambda r: -r["chosen"]["dev_score"])
    primary = gp[0]["name"] if gp else None
    out = dict(market=mk, dataset="hourly_1h", design=list(L.DESIGN), cost=ctx["cost"], modes=list(MODES),
               split=dict(cut=int(sp["cut"]), mid=int(sp["mid"]),
                          dev_span=[int(x) for x in sp["dev_span"]], oos_span=[int(x) for x in sp["oos_span"]]),
               base_rate=dict(dev=float(z["hit"][sp["dev"] & base & z["ok"]].mean()),
                              oos=float(z["hit"][sp["oos"] & base & z["ok"]].mean())),
               primary=primary, cands=records, blends=blend_recs, controls=controls,
               singles=singles, baselines=baseline_rows(mk), seconds=round(time.time() - t0, 1))
    L.jwrite(BASE + f"eval_{mk}{a.suffix}.json", out)

    ledger = BASE + "formula_ledger.jsonl"
    seen, id_base = set(), {}
    if os.path.exists(ledger):
        for ln in open(ledger):
            try:
                row = json.loads(ln)
                seen.add((row.get("market"), row.get("mode"), row.get("expr_raw")))
                mk0 = row.get("market")
                tail = str(row.get("id", "0")).split("-")[-1]
                if tail.isdigit():
                    id_base[mk0] = max(id_base.get(mk0, 0), int(tail))
            except Exception:  # noqa: BLE001
                pass
    n_new = 0
    with open(ledger, "a") as fh:
        for i, r in enumerate(records + blend_recs, 1):
            key = (mk, r["mode"], r["name"])
            if key in seen:
                continue
            fid = f"SYM-{mk}-{id_base.get(mk, 0) + n_new + 1:03d}"
            row = dict(id=fid, market=mk, dataset="1h", expr=r["name"], expr_raw=r["name"],
                       tree=r.get("tree"), nodes=r.get("nodes"), depth=r.get("depth"), vars=r.get("vars"),
                       mode=r["mode"], design=f"H{H}·TP{int(TP*100)}", cost=ctx["cost"], p=r["chosen"]["p"],
                       thr=r["chosen"].get("thr"),
                       train=dict(n=r["chosen"]["dev1"].get("n"), mean=r["chosen"]["dev1"].get("mean"),
                                  ci_lo=r["chosen"]["dev1"].get("ci_lo"), win=r["chosen"]["dev1"].get("win")),
                       valid=dict(n=r["chosen"]["dev2"].get("n"), mean=r["chosen"]["dev2"].get("mean"),
                                  ci_lo=r["chosen"]["dev2"].get("ci_lo"), win=r["chosen"]["dev2"].get("win")),
                       oos={k: r["oos"].get(k) for k in ("n", "mean", "ci_lo", "ci_hi", "win_rate",
                                                          "mean_ex_top5", "median", "pf", "days")},
                       oos_portfolio=(r["oos"].get("portfolio") or {}),
                       oos_blocks=[{k: b.get(k) for k in ("block", "n", "mean", "ci_lo", "win", "day_from", "day_to")}
                                   for b in r["oos"].get("blocks", [])],
                       status=r["status"], gates=r["gates"], reasons=r["reasons"],
                       parent_id=None, source="P123-GP", created="2026-12-01")
            fh.write(json.dumps(row, ensure_ascii=False, default=float) + "\n")
            n_new += 1
    print(f"[{mk}] ledger +{n_new}; {out['seconds']}s", flush=True)


if __name__ == "__main__":
    main()
