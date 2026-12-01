#!/usr/bin/env python3
"""Z-score / 파형유사도(KNN) / 시퀀스 vs ACCEL — IS·OOS + 하루 오경보 예산 5·10·20 평가."""
import sys, json, time
import numpy as np
sys.path.insert(0, "<WORKSPACE>/research/.pd19")
OUT = "<WORKSPACE>/research/.pd19"

CFG = {
 "KR": dict(noise=1000.0, floor=5e7, sess=["reg"],
            IS=["2026-11-11", "2026-11-12", "2026-11-13"],
            OOS=["2026-11-16", "2026-11-17", "2026-11-18"], wave_look="feat_only"),
 "US": dict(noise=1.0, floor=1e5, sess=["reg"],
            IS=["2026-11-11", "2026-11-12", "2026-11-13"],
            OOS=["2026-11-16", "2026-11-17", "2026-11-18"], wave_look="feat_only"),
 "UP": dict(noise=10.0, floor=1e9, sess=["24h"],
            IS=["2026-10-19", "2026-10-20", "2026-10-21", "2026-10-22", "2026-10-23",
                "2026-10-24", "2026-10-25", "2026-10-26", "2026-10-27", "2026-10-28",
                "2026-10-29", "2026-10-30", "2026-10-31", "2026-11-01", "2026-11-02", "2026-11-03"],
            OOS=["2026-11-04", "2026-11-05", "2026-11-06", "2026-11-07", "2026-11-08",
                 "2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
                 "2026-11-14", "2026-11-15", "2026-11-16", "2026-11-17", "2026-11-18"], wave_look="feat_only"),
}

def auc(score, y):
    if len(score) < 50 or y.sum() == 0 or y.sum() == len(y): return None
    r = np.empty(len(score)); r[np.argsort(score, kind="mergesort")] = np.arange(1, len(score)+1)
    n1 = y.sum(); n0 = len(y)-n1
    return float((r[y].sum()-n1*(n1+1)/2)/(n1*n0))

def shift(arr, d, valid):
    out = np.full(len(arr), np.nan, dtype=np.float64)
    out[d:] = arr[:-d]
    out[~valid] = np.nan
    return out

def seq_flags(Z, sym, ts, price):
    f = Z["feats"]; tvr = f[:, 7].astype(np.float64); r5 = f[:, 0].astype(np.float64)
    zv = f[:, 8].astype(np.float64)
    n = len(ts)
    dsym = np.empty(n, dtype=bool); dsym[1:] = sym[1:] == sym[:-1]
    dts = np.empty(n, dtype=bool); dts[1:] = (ts[1:]-ts[:-1]) == 60
    cont = dsym & dts
    cont[0] = False
    # 연속 구간 내 위치
    brk = np.where(~cont)[0]
    seg_start = np.zeros(n, dtype=np.int64)
    for b in brk:
        seg_start[b:] = b
    pos = np.arange(n) - seg_start
    spike = (tvr >= 3.0) & (r5 >= 0.010)
    kstar = np.zeros(n, dtype=np.int64) - 1
    kzv = np.zeros(n); kprice = np.zeros(n)
    for d in range(5, 31):
        v = pos >= d
        sp = shift(spike.astype(np.float64), d, v) == 1.0
        take = sp & (kstar < 0)
        if take.any():
            kstar[take] = d
            kzv[take] = np.nan_to_num(shift(zv, d, v))[take]
            kprice[take] = np.nan_to_num(shift(price, d, v))[take]
    has = kstar > 0
    stall = has & (price/np.maximum(kprice, 1e-12) - 1.0 <= 0.015) & (price/np.maximum(kprice, 1e-12) - 1.0 >= -0.020)
    reaccel = has & (r5 >= 0.006) & (price > kprice)
    seq3 = has & stall & reaccel
    seq2 = has & reaccel
    score = np.where(seq3, np.maximum(kzv, 0)+8.0*r5, 0.0)
    return seq3, seq2, score

def wave_scores(Tf, Ts, Xf, Xs, k=5):
    """코사인 유사도 KNN(k=5 평균) — 특징 공간 + 파형 공간 결합."""
    Tf = Tf/np.maximum(np.linalg.norm(Tf, axis=1, keepdims=True), 1e-9)
    Ts = Ts/np.maximum(np.linalg.norm(Ts, axis=1, keepdims=True), 1e-9)
    out_c = np.zeros(len(Xf), dtype=np.float32); out_s = np.zeros(len(Xf), dtype=np.float32)
    step = 4000
    Xfn = Xf/np.maximum(np.linalg.norm(Xf, axis=1, keepdims=True), 1e-9)
    Xsn = Xs/np.maximum(np.linalg.norm(Xs, axis=1, keepdims=True), 1e-9)
    kk = min(k, len(Tf))
    for a in range(0, len(Xf), step):
        b = min(a+step, len(Xf))
        cf = Xfn[a:b] @ Tf.T
        cs = Xsn[a:b] @ Ts.T
        comb = 0.5*cf+0.5*cs
        if kk > 1:
            idx = np.argpartition(-comb, kk-1, axis=1)[:, :kk]
            out_c[a:b] = np.take_along_axis(comb, idx, 1).mean(1)
            idx2 = np.argpartition(-cs, kk-1, axis=1)[:, :kk]
            out_s[a:b] = np.take_along_axis(cs, idx2, 1).mean(1)
        else:
            out_c[a:b] = comb.max(1); out_s[a:b] = cs.max(1)
    return out_c, out_s

def select(sig_idx, score, day, sym, ts, budget):
    """일자별 상위 budget개, 종목당 30분 쿨다운."""
    out = []
    for d in np.unique(day):
        cand = sig_idx[day[sig_idx] == d]
        if len(cand) == 0: continue
        order = cand[np.argsort(-score[cand])]
        last = {}
        got = 0
        for i in order:
            if got >= budget: break
            s = int(sym[i]); t = int(ts[i])
            L = last.get(s)
            if L is not None and abs(t-L) < 1800: continue
            last[s] = t; out.append(i); got += 1
    return np.array(out, dtype=np.int64)

def evaluate(mkt):
    cfg = CFG[mkt]
    _z = np.load(f"{OUT}/{mkt}.npz"); Z = {k: _z[k] for k in _z.files}; del _z
    meta = json.load(open(f"{OUT}/{mkt}_meta.json"))
    labels = meta["day_labels"]; daylab = np.array(labels)
    sym, ts, day, price = Z["sym"], Z["ts"], Z["day"], Z["price"]
    TV60 = Z["feats"][:, 12]
    base = (price >= cfg["noise"]) & (TV60 >= np.log1p(cfg["floor"])) & np.isin(Z["sess"], cfg["sess"])
    f = Z["feats"]
    is_per = np.isin(daylab[day], cfg["IS"]); oos_per = np.isin(daylab[day], cfg["OOS"])
    out = dict(market=mkt, n_cand=int(len(ts)), n_is=int((base & is_per).sum()), n_oos=int((base & oos_per).sum()),
               is_days=cfg["IS"], oos_days=cfg["OOS"], methods={}, base={})

    tp = Z["fwd_max"] >= 0.05
    tpc = Z["fwd_cmax"] >= 0.05
    out["base"]["is_precision"] = float(tp[base & is_per].mean()) if (base & is_per).any() else None
    out["base"]["oos_precision"] = float(tp[base & oos_per].mean()) if (base & oos_per).any() else None
    out["base"]["is_precision_close"] = float(tpc[base & is_per].mean()) if (base & is_per).any() else None
    out["base"]["oos_precision_close"] = float(tpc[base & oos_per].mean()) if (base & oos_per).any() else None

    # 사건
    ev_ok = np.isin(daylab[Z["ev_day"]], cfg["IS"]+cfg["OOS"])
    ev_t = Z["ev_ts"][ev_ok]; ev_s = Z["ev_sym"][ev_ok]; ev_d = Z["ev_day"][ev_ok]
    # 포착가능 사건: 직전 60분 내 후보가 존재
    det = np.zeros(len(ev_t), dtype=bool)
    bs = np.where(base)[0]
    order = np.lexsort((ts[bs], sym[bs])); bs = bs[order]
    from collections import defaultdict
    by_sym = defaultdict(list)
    for j in bs: by_sym[int(sym[j])].append(int(ts[j]))
    for k in range(len(ev_t)):
        arr = by_sym.get(int(ev_s[k]), [])
        if not arr: continue
        a = np.searchsorted(np.array(arr), int(ev_t[k])-3600, "right")
        b = np.searchsorted(np.array(arr), int(ev_t[k]), "left")
        det[k] = b > a
    out["events"] = dict(total=int(len(ev_t)), detectable=int(det.sum()),
                         is_detectable=int(det[np.isin(daylab[ev_d], cfg["IS"])].sum()),
                         oos_detectable=int(det[np.isin(daylab[ev_d], cfg["OOS"])].sum()))

    r5 = f[:, 0]; prior15 = f[:, 16]; z_ret5 = f[:, 4]; volr = f[:, 7]; zv = f[:, 8]; pct = f[:, 6]
    range_pos = f[:, 10]
    methods = {}
    methods["ACCEL"] = ((r5 >= 0.02) & (r5 >= 2*prior15) & base, r5.astype(np.float64))
    methods["ACCEL+Z2"] = ((r5 >= 0.02) & (r5 >= 2*prior15) & (z_ret5 >= 2.0) & base, z_ret5.astype(np.float64))
    methods["Z2.0"] = ((z_ret5 >= 2.0) & (r5 > 0) & base, z_ret5.astype(np.float64))
    methods["Z2.5"] = ((z_ret5 >= 2.5) & (r5 > 0) & base, z_ret5.astype(np.float64))
    methods["Z3.0"] = ((z_ret5 >= 3.0) & (r5 > 0) & base, z_ret5.astype(np.float64))
    methods["Z2.5+V1.5"] = ((z_ret5 >= 2.5) & (volr >= 1.5) & base, (z_ret5+volr).astype(np.float64))
    methods["ZVOL2.5"] = ((zv >= 2.5) & (r5 >= 0.01) & base, zv.astype(np.float64))
    methods["ZP95+HIGH"] = ((pct >= 11/12) & (z_ret5 >= 1.0) & (range_pos >= 0.8) & base, z_ret5.astype(np.float64))
    seq3, seq2, seqs = seq_flags(Z, sym, ts, price)
    methods["SEQ3"] = (seq3 & base, seqs)
    methods["SEQ2"] = (seq2 & base, seqs)
    _accel_mask = methods["ACCEL"][0]

    # 파형 유사도 템플릿 (IS 이벤트의 15분 전 시점)
    is_ev = np.where(np.isin(daylab[ev_d], cfg["IS"]))[0]
    feat_cols = list(range(18))
    ISm = base & is_per
    mu = np.nanmedian(f[ISm][:, feat_cols], 0); sd = np.nanpercentile(f[ISm][:, feat_cols], 75, 0)-np.nanpercentile(f[ISm][:, feat_cols], 25, 0)
    sd = np.maximum(sd, 1e-6)
    def zf(X): return np.clip((X[:, feat_cols]-mu)/sd, -5, 5)
    tf, tsh = [], []
    for k in is_ev:
        cand = np.where((sym == ev_s[k]) & (np.abs(ts-(int(ev_t[k])-900)) <= 600) & base)[0]
        if len(cand) == 0: continue
        j = cand[np.argmin(np.abs(ts[cand]-(int(ev_t[k])-900)))]
        tf.append(zf(f[j:j+1])[0]); tsh.append(Z["shape"][j])
    out["wave_templates"] = len(tf)
    if len(tf) >= 10:
        Tf = np.array(tf, dtype=np.float32); Ts = np.array(tsh, dtype=np.float32)
        ridx = np.arange(len(Tf)) if len(Tf) <= 2500 else np.random.RandomState(7).choice(len(Tf), 2500, replace=False)
        Tf, Ts = Tf[ridx], Ts[ridx]
        Xf = zf(f)  # 전체 후보(예산은 base로 제한)
        wsc, wsh = wave_scores(Tf, Ts, Xf, Z["shape"])
        methods["WAVE_K5"] = (base, wsc.astype(np.float64))
        methods["WAVE_SHAPE"] = (base, wsh.astype(np.float64))
        methods["WAVE_T0.75"] = (base & (wsc >= 0.75), wsc.astype(np.float64))
        methods["ACCELxWAVE"] = (_accel_mask, wsc.astype(np.float64))
        methods["Z2.5VxWAVE"] = (methods["Z2.5+V1.5"][0], wsc.astype(np.float64))
    else:
        wsc = np.zeros(len(ts))

    for name, (mask, score) in methods.items():
        rec = {"n_is": int((mask & is_per).sum()), "n_oos": int((mask & oos_per).sum())}
        for per, pd_ in [("IS", is_per), ("OOS", oos_per)]:
            m = mask & pd_
            rec[per+"_auc"] = auc(score[m], tp[m].astype(bool))
            rec[per+"_base"] = float(tp[m].mean()) if m.any() else None
            # 임계값 그대로(예산 없음)
            rec[per+"_raw"] = dict(n=int(m.sum()), tp=int(tp[m].sum()),
                                   prec15=float(((Z["t_t5"][m] >= 15) & tp[m]).mean()) if m.any() else None,
                                   prec=float(tp[m].mean()) if m.any() else None,
                                   per_day=float(m.sum()/len(cfg[per]) if cfg[per] else 0))
        nd = {"IS": len(cfg["IS"]), "OOS": len(cfg["OOS"])}
        for per, pd_ in [("IS", is_per), ("OOS", oos_per)]:
            for B in (5, 10, 20):
                idx = select(np.where(mask & pd_)[0], score, day, sym, ts, B)
                if len(idx) == 0:
                    rec[f"{per}_B{B}"] = dict(n=0); continue
                hits = tp[idx]
                ev_hit = 0
                ev_tot = 0
                sel_mask = det & np.isin(daylab[ev_d], cfg[per])
                for s in np.unique(sym[idx]):
                    et = np.sort(ev_t[sel_mask & (ev_s == s)])
                    if len(et) == 0: continue
                    st = np.sort(ts[idx][sym[idx] == s])
                    for e in et:
                        ev_tot += 1
                        j = np.searchsorted(st, e)
                        if j > 0 and e-st[j-1] <= 3600: ev_hit += 1
                rec[f"{per}_B{B}"] = dict(n=int(len(idx)), n_per_day=round(len(idx)/nd[per], 2),
                                          tp=int(hits.sum()), prec=float(hits.mean()),
                                          lift=float(hits.mean()/rec[per+"_base"]) if rec[per+"_base"] else None,
                                          lift_mkt=float(hits.mean()/out["base"][per.lower()+"_precision"]) if out["base"][per.lower()+"_precision"] else None,
                                          ev_hit=int(ev_hit), ev_tot=int(ev_tot),
                                          recall=float(ev_hit/ev_tot) if ev_tot else None,
                                          lead_med=float(np.median(Z["t_t5"][idx][hits])) if hits.any() else None,
                                          fwd_mean=float(Z["fwd_max"][idx].mean()),
                                          prec_close=float(tpc[idx].mean()), tp_close=int(tpc[idx].sum()),
                                          prec15=float(((Z["t_t5"][idx] >= 15) & hits).mean()),
                                          ignited=float((f[idx, 3] >= 0.03).mean()),
                                          uniq_surge=int(len(set(zip(sym[idx][hits].tolist(),
                                              ((ts[idx][hits]//3600)).tolist())))))
        out["methods"][name] = rec
    # 순열검정: OOS 예산10, 같은 종목·같은 날 임의 시점 500회
    nulls = {}
    rng = np.random.RandomState(11)
    grp = {}
    for j in bs:
        grp.setdefault((int(sym[j]), int(day[j])), []).append(j)
    grp = {k: np.array(v) for k, v in grp.items()}
    for name, (mask, score) in methods.items():
        if name not in out["methods"]: continue
        idx = select(np.where(mask & oos_per)[0], score, day, sym, ts, 10)
        if len(idx) < 5: continue
        obs = float(tp[idx].mean())
        hits = 0
        for rep in range(500):
            s = 0
            for j in idx:
                g = grp.get((int(sym[j]), int(day[j])))
                if g is None or len(g) == 0: continue
                s += bool(tp[rng.choice(g)])
            if s/len(idx) >= obs: hits += 1
        nulls[name] = dict(obs=obs, p=round((hits+1)/501, 4))
    out["perm"] = nulls
    return out

if __name__ == "__main__":
    res = {}
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        t0 = time.time(); res[m] = evaluate(m); print(f"{m} eval {time.time()-t0:.0f}s", flush=True)
    json.dump(res, open(f"{OUT}/results.json", "w"), ensure_ascii=False, indent=1)
    print("saved", f"{OUT}/results.json")
