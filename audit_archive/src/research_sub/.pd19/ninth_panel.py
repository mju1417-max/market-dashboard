#!/usr/bin/env python3
"""9차 통합 실측 (panel): 2.2 사후 상위N vs 시간순 온라인 선택, 2.3 분모·사건 원장,
2.4 후보 배정 감사표, 7 UP ACCEL∩ZVOL · KR ACCEL×WAVE IS/OOS · US 사건 매칭.
읽기 전용. 산출: research/.pd19/ninth_panel.json
"""
import sys, json, time, collections
import numpy as np
sys.path.insert(0, "<WORKSPACE>/research/.pd19")
import pd_eval as E

OUT = "<WORKSPACE>/research/.pd19"


def load(mkt):
    z = np.load(f"{OUT}/{mkt}.npz")
    Z = {k: z[k] for k in z.files}
    meta = json.load(open(f"{OUT}/{mkt}_meta.json"))
    return Z, meta


def cd_select(sig_idx, score, day, sym, ts, budget):
    """기존(사후) 방식: 일자별 점수 내림차순 상위 budget. 종목당 30분 쿨다운."""
    out = []
    for d in np.unique(day[sig_idx]):
        cand = sig_idx[day[sig_idx] == d]
        order = cand[np.argsort(-score[cand], kind="mergesort")]
        last, got = {}, 0      # 원 구현 그대로(마지막 선택과만 비교) — 결함 재현용
        for i in order:
            if got >= budget:
                break
            s, t = int(sym[i]), int(ts[i])
            if s in last and abs(t - last[s]) < 1800:
                continue
            last[s] = t; out.append(i); got += 1
    return np.array(out, dtype=np.int64)


def cd_select_fix(sig_idx, score, day, sym, ts, budget):
    """쿨다운을 '모든 기존 선택'과 비교(원 구현은 마지막 선택과만 비교 → 위반)."""
    out = []
    for d in np.unique(day[sig_idx]):
        cand = sig_idx[day[sig_idx] == d]
        order = cand[np.argsort(-score[cand], kind="mergesort")]
        hist = collections.defaultdict(list)
        got = 0
        for i in order:
            if got >= budget:
                break
            s_, t_ = int(sym[i]), int(ts[i])
            if any(abs(t_ - x) < 1800 for x in hist[s_]):
                continue
            hist[s_].append(t_); out.append(i); got += 1
    return np.array(out, dtype=np.int64)


def fifo_select(sig_idx, day, sym, ts, budget):
    """시간순 FIFO: 하루 예산을 먼저 온 신호부터 소진(실시간 가능)."""
    out = []
    for d in np.unique(day[sig_idx]):
        cand = sig_idx[day[sig_idx] == d]
        cand = cand[np.argsort(ts[cand], kind="mergesort")]
        last, got = collections.defaultdict(list), 0
        for i in cand:
            if got >= budget:
                break
            s, t = int(sym[i]), int(ts[i])
            if any(abs(t - x) < 1800 for x in last[s]):
                continue
            last[s].append(t); out.append(i); got += 1
    return np.array(out, dtype=np.int64)


def thr_select(sig_idx, score, day, sym, ts, thr):
    """고정 임계값(IS에서 B/일이 되도록 맞춘 값) — 실시간 가능, 일자 상한 없음."""
    out = []
    for d in np.unique(day[sig_idx]):
        cand = sig_idx[(day[sig_idx] == d)]
        cand = cand[np.argsort(ts[cand], kind="mergesort")]
        last = collections.defaultdict(list)
        for i in cand:
            if not (score[i] >= thr):
                continue
            s, t = int(sym[i]), int(ts[i])
            if any(abs(t - x) < 1800 for x in last[s]):
                continue
            last[s].append(t); out.append(i)
    return np.array(out, dtype=np.int64)


def online_rank(sig_idx, score, day, sym, ts, budget):
    """온라인 순위: 그 시점까지 관측한 신호의 상위 budget번째 점수를 문턱으로 즉시 발화."""
    import heapq
    out = []
    for d in np.unique(day[sig_idx]):
        cand = sig_idx[day[sig_idx] == d]
        cand = cand[np.argsort(ts[cand], kind="mergesort")]
        heap = []          # 상위 budget개(최소힙)
        last = collections.defaultdict(list)
        for i in cand:
            s_, sc = -float(score[i]), float(score[i])
            if len(heap) < budget:
                heapq.heappush(heap, s_)
                fire = True
            else:
                fire = sc > -heap[0]
                if fire:
                    heapq.heapreplace(heap, s_)
            if not fire:
                continue
            s, t = int(sym[i]), int(ts[i])
            if any(abs(t - x) < 1800 for x in last[s]):
                continue
            last[s].append(t); out.append(i)
    return np.array(out, dtype=np.int64)


def ev_cover(sel, ev_ts, ev_sym, ev_sel, ts, sym, horizon=3600):
    """선택 신호가 덮은 고유 사건 (정확한 분모: ev_sel 전체)."""
    covered = np.zeros(len(ev_ts), dtype=bool)
    leads = {}
    by_sym = collections.defaultdict(list)
    for i in sel:
        by_sym[int(sym[i])].append((int(ts[i]), int(i)))
    for s in by_sym:
        by_sym[s].sort()
    for k in range(len(ev_ts)):
        if not ev_sel[k]:
            continue
        arr = by_sym.get(int(ev_sym[k]))
        if not arr:
            continue
        e = int(ev_ts[k])
        best = None
        for t, i in arr:
            if t <= e and e - t <= horizon:
                best = (t, i)
            elif t > e:
                break
        if best:
            covered[k] = True
            leads[k] = (e - best[0]) // 60
    return covered, leads


def stats(idx, mask_period, tp, tp_close, t_t5, Z, base_rate):
    if len(idx) == 0:
        return dict(n=0)
    hits = tp[idx]
    return dict(n=int(len(idx)), tp=int(hits.sum()), prec=round(float(hits.mean()), 4),
                prec_close=round(float(tp_close[idx].mean()), 4),
                prec15=round(float(((t_t5[idx] >= 15) & hits).mean()), 4),
                prec15_given_hit=round(float((t_t5[idx][hits] >= 15).mean()), 4) if hits.any() else None,
                lead_med=float(np.median(t_t5[idx][hits])) if hits.any() else None,
                ignited=round(float((Z["feats"][idx, 3] >= 0.03).mean()), 4))


def market(mkt):
    t0 = time.time()
    Z, meta = load(mkt)
    cfg = E.CFG[mkt]
    labels = np.array(meta["day_labels"])
    sym, ts, day, price = Z["sym"], Z["ts"], Z["day"], Z["price"]
    f = Z["feats"]; TV60 = f[:, 12]
    sess_ok = np.isin(Z["sess"], cfg["sess"])
    price_ok = price >= cfg["noise"]
    liq_ok = TV60 >= np.log1p(cfg["floor"])
    base = price_ok & liq_ok & sess_ok
    is_per = np.isin(labels[day], cfg["IS"]); oos_per = np.isin(labels[day], cfg["OOS"])
    in_split = is_per | oos_per
    out = dict(market=mkt, n_cand=int(len(ts)), cfg=dict(noise=cfg["noise"], floor=cfg["floor"], sess=cfg["sess"]),
               n_days=dict(is_n=len(cfg["IS"]), oos_n=len(cfg["OOS"]), total=len(labels)),
               n_is=int((base & is_per).sum()), n_oos=int((base & oos_per).sum()))
    # 2.4 후보 배정 감사표
    acc = dict(total=int(len(ts)),
               drop_session=int((~sess_ok).sum()),
               drop_price=int((sess_ok & ~price_ok).sum()),
               drop_liq=int((sess_ok & price_ok & ~liq_ok).sum()),
               drop_day=int((base & ~in_split).sum()),
               assigned_is=int((base & is_per).sum()), assigned_oos=int((base & oos_per).sum()))
    acc["check"] = acc["total"] - (acc["drop_session"] + acc["drop_price"] + acc["drop_liq"] + acc["drop_day"]) == acc["assigned_is"] + acc["assigned_oos"]
    acc["unassigned"] = acc["total"] - acc["assigned_is"] - acc["assigned_oos"]
    # 세션별 드롭(세션 라벨)
    ses = collections.Counter()
    for k in np.unique(Z["sess"]):
        ses[str(k)] = int(((Z["sess"] == k) & in_split & price_ok & liq_ok).sum())
    acc["base_by_session"] = dict(ses)
    out["account"] = acc

    tp = Z["fwd_max"] >= 0.05; tpc = Z["fwd_cmax"] >= 0.05
    r5 = f[:, 0]; prior15 = f[:, 16]; zv = f[:, 8]
    accel = (r5 >= 0.02) & (r5 >= 2 * prior15) & base
    zvol = (zv >= 2.5) & (r5 >= 0.01) & base
    # 파형 점수 (KR·US 필요)
    wsc = None
    if mkt in ("KR", "US"):
        ev_d = Z["ev_day"]; ev_s = Z["ev_sym"]; ev_t = Z["ev_ts"]
        is_ev = np.where(np.isin(labels[ev_d], cfg["IS"]))[0]
        ISm = base & is_per
        mu = np.nanmedian(f[ISm], 0); sd = np.nanpercentile(f[ISm], 75, 0) - np.nanpercentile(f[ISm], 25, 0)
        sd = np.maximum(sd, 1e-6)
        zf = lambda X: np.clip((X - mu) / sd, -5, 5)
        tf, tsh = [], []
        for k in is_ev:
            cand = np.where((sym == ev_s[k]) & (np.abs(ts - (int(ev_t[k]) - 900)) <= 600) & base)[0]
            if len(cand) == 0:
                continue
            j = cand[np.argmin(np.abs(ts[cand] - (int(ev_t[k]) - 900)))]
            tf.append(zf(f[j:j + 1])[0]); tsh.append(Z["shape"][j])
        out["wave_templates"] = len(tf)
        if len(tf) >= 10:
            Tf = np.array(tf, dtype=np.float32); Ts = np.array(tsh, dtype=np.float32)
            Xf = zf(f)
            wsc, wsh = E.wave_scores(Tf, Ts, Xf, Z["shape"])
            wsc = wsc.astype(np.float64)
    methods = dict(ACCEL=(accel, r5.astype(np.float64)), ZVOL=(zvol, zv.astype(np.float64)),
                   ACCEL_ZVOL=(accel & zvol, r5.astype(np.float64)))
    if wsc is not None:
        methods["ACCELxWAVE"] = (accel, wsc)
        methods["WAVE_K5"] = (base, wsc)

    # 사건
    ev_ok = np.isin(labels[Z["ev_day"]], cfg["IS"] + cfg["OOS"])
    ev_t = Z["ev_ts"][ev_ok]; ev_s = Z["ev_sym"][ev_ok]; ev_d = Z["ev_day"][ev_ok]; ev_m = Z["ev_move"][ev_ok]
    ev_is = np.isin(labels[ev_d], cfg["IS"]); ev_oos = np.isin(labels[ev_d], cfg["OOS"])
    # 포착가능(직전 60분 후보 존재)
    bs = np.where(base)[0]
    by_sym = collections.defaultdict(list)
    for j in bs:
        by_sym[int(sym[j])].append(int(ts[j]))
    for s in by_sym:
        by_sym[s].sort()
    det = np.zeros(len(ev_t), dtype=bool)
    for k in range(len(ev_t)):
        arr = by_sym.get(int(ev_s[k]))
        if not arr:
            continue
        a = np.searchsorted(arr, int(ev_t[k]) - 3600, "right"); b = np.searchsorted(arr, int(ev_t[k]), "left")
        det[k] = b > a
    out["events"] = dict(total=int(len(ev_t)), is_n=int(ev_is.sum()), oos_n=int(ev_oos.sum()),
                         detectable=int(det.sum()), is_det=int((det & ev_is).sum()), oos_det=int((det & ev_oos).sum()))
    # ── 2.2 사후 vs 온라인
    sel_out = {}
    for name, (mask, score) in methods.items():
        rec = {"signal_days": None, "sel": {}}
        for per, pd_ in (("IS", is_per), ("OOS", oos_per)):
            sig = np.where(mask & pd_)[0]
            rec[f"{per}_n_sig"] = int(len(sig))
            rec[f"{per}_sig_per_day"] = round(len(sig) / max(len(cfg[per]), 1), 2)
            # IS 분위 문턱 (예산 B/일 → IS 신호 중 B*n_days 번째 점수)
            for B in (5, 10, 20):
                q = min(len(sig), B * len(cfg[per]))
                thr = float(np.sort(score[sig])[::-1][q - 1]) if q > 0 and len(sig) else 0.0
                sels = {
                    "ex_post": cd_select(sig, score, day, sym, ts, B),
                    "ex_post_fix": cd_select_fix(sig, score, day, sym, ts, B),
                    "fifo": fifo_select(sig, day, sym, ts, B),
                    "online_rank": online_rank(sig, score, day, sym, ts, B),
                }
                if per == "OOS":
                    sels["thr_is"] = thr_select(sig, score, day, sym, ts, thr)
                for how, idx in sels.items():
                    st = stats(idx, pd_, tp, tpc, Z["t_t5"], Z, out.get("base_rate"))
                    st["per_day"] = round(len(idx) / max(len(cfg[per]), 1), 2)
                    if per == "OOS":
                        mdet = det & ev_oos
                        cov, leads = ev_cover(idx, ev_t, ev_s, mdet, ts, sym)
                        st["cov_detectable"] = int(cov[mdet].sum()); st["recall_det"] = round(float(cov[mdet].mean()), 4)
                        cov_all, _ = ev_cover(idx, ev_t, ev_s, ev_oos, ts, sym)
                        st["recall_all"] = round(float(cov_all[ev_oos].mean()), 4)
                        st["covered_id"] = [int(x) for x in np.where(cov[mdet])[0]]
                        # 원 보고서( pd_eval.py )의 재현율 계산식을 그대로 적용
                        ev_hit = ev_tot = 0
                        for s_ in np.unique(sym[idx]):
                            et = np.sort(ev_t[mdet & (ev_s == s_)])
                            if len(et) == 0:
                                continue
                            stt = np.sort(ts[idx][sym[idx] == s_])
                            for e in et:
                                ev_tot += 1
                                j = np.searchsorted(stt, e)
                                if j > 0 and e - stt[j - 1] <= 3600:
                                    ev_hit += 1
                        st["legacy_recall"] = round(ev_hit / ev_tot, 4) if ev_tot else None
                        st["legacy_hits"] = [ev_hit, ev_tot]
                    st["thr"] = round(thr, 4) if how == "thr_is" else None
                    if how in ("ex_post", "thr_is") and len(idx):
                        dd = collections.OrderedDict()
                        for d in np.unique(day[idx]):
                            m = day[idx] == d
                            dd[str(labels[d])] = [int(m.sum()), int(tp[idx][m].sum())]
                        st["by_day"] = dd
                    rec["sel"][f"{per}_B{B}_{how}"] = st
        sel_out[name] = rec
    out["selection"] = sel_out
    # ── 고유 사건 원장 (OOS, ACCEL vs ACCELxWAVE)
    out["ledger"] = {}
    for name in ("ACCEL", "ACCELxWAVE", "ZVOL"):
        if name not in methods:
            continue
        mask, score = methods[name]
        sig = np.where(mask & oos_per)[0]
        for B in (5, 10):
            idx = cd_select_fix(sig, score, day, sym, ts, B)
            mdet = det & ev_oos
            cov, leads = ev_cover(idx, ev_t, ev_s, mdet, ts, sym)
            cov_all, _ = ev_cover(idx, ev_t, ev_s, ev_oos, ts, sym)
            out["ledger"][f"{name}_B{B}"] = dict(
                n_sel=int(len(idx)), covered=int(cov[mdet].sum()), det=int(mdet.sum()),
                sel_ledger=[[int(sym[i]), int(ts[i]), bool(tp[i])] for i in idx],
                all=int(ev_oos.sum()), recall_det=round(float(cov[mdet].mean()), 4), recall_all=round(float(cov_all[ev_oos].mean()), 4),
                events=[[int(ev_s[k]), int(ev_t[k]), round(float(ev_m[k]), 4), bool(cov[k]), int(leads[k]) if k in leads else None]
                        for k in np.where(ev_oos)[0]])
    # ── 7. ACCEL∩ZVOL (기간 전체)
    beide = accel & zvol
    out["overlap"] = dict(
        accel=int(accel.sum()), zvol=int(zvol.sum()), both=int(beide.sum()),
        jaccard=round(float(beide.sum() / max((accel | zvol).sum(), 1)), 4),
        pct_of_accel=round(float(beide.sum() / max(accel.sum(), 1)), 4),
        prec_accel=round(float(tp[accel].mean()), 4), prec_zvol=round(float(tp[zvol].mean()), 4),
        prec_both=round(float(tp[beide].mean()), 4) if beide.any() else None,
        prec_accel_not_zvol=round(float(tp[accel & ~zvol].mean()), 4),
    )
    out["build_s"] = round(time.time() - t0, 1)
    return out


if __name__ == "__main__":
    res = {}
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        res[m] = market(m)
        a = res[m]["account"]; o = res[m]["overlap"]
        print(m, "account", a["check"], a["unassigned"], "overlap", o["both"], o["jaccard"], flush=True)
        for k in ("ACCEL_B10_ex_post", "ACCEL_B10_fifo", "ACCEL_B10_online_rank", "ACCEL_B10_thr_is"):
            v = res[m]["selection"]["ACCEL"]["sel"].get("OOS_" + k)
            if v:
                print("   ", k, v.get("n"), v.get("per_day"), v.get("prec"), v.get("prec15"), v.get("recall_det"), flush=True)
    json.dump(res, open(f"{OUT}/ninth_panel.json", "w"), ensure_ascii=False, indent=1)
    print("saved")
