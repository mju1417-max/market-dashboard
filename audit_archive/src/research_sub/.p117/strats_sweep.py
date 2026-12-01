#!/usr/bin/env python3
"""P117 — 고전/세계 투자기법 10종: dev 파라미터 스윕 → dev 최고 1개 고정 → OOS 1회."""
import numpy as np, json, sys, time
sys.path.insert(0, "<WORKSPACE>/research/.p117")
import build117 as B
from lib117 import (load, split, EXITS, gross, episode_ids, first_per_ep, summ, boot, fifo,
                    COST, COST_LO, COST_HI, LI)

FN = B.FN
IDX = {n: i for i, n in enumerate(FN)}


def col(F, n):
    return F[:, IDX[n]]


def pct(F, dev, n, p):
    x = col(F, n)[dev]
    x = x[np.isfinite(x)]
    return float(np.percentile(x, p))


def variants(mkt, F, dev):
    """(라벨, mask, params) 목록. 임계값은 전부 dev 분위에서 결정(스케일 비의존)."""
    c = {n: col(F, n) for n in FN}
    V = []
    # ① 래리 윌리엄스 변동성 돌파
    for k in (0.3, 0.5, 0.8, 1.2):
        V.append((f"S01_ORk{k}", (c["bo_k"] >= k) & (c["or15_pct"] > 0.2), {"k": k, "ref": "or15"}))
    for k in (0.1, 0.2, 0.3, 0.5):
        V.append((f"S01_PDk{k}", (c["ret_from_open"] / np.maximum(c["prev_day_range"], 1e-9) >= k) &
                  (c["prev_day_range"] > 0) & (c["ret_from_open"] > 0), {"k": k, "ref": "prevday_range"}))
    for k in (0.5, 0.8):
        V.append((f"S01_ORk{k}_vol", (c["bo_k"] >= k) & (c["v_spike"] >= 1.5) & (c["or15_pct"] > 0.2),
                  {"k": k, "ref": "or15+volspike"}))
    # ② 볼린저 스퀴즈 돌파
    for q in (10, 20, 30):
        zq = pct(F, dev, "bb_sd_z", q)
        for bt in (0.8, 1.0):
            V.append((f"S02_sq{q}_bb{bt}", (c["bb_sd_z"] <= zq) & (c["bb_pos"] >= bt),
                      {"sq_pct": q, "sq_z": round(zq, 3), "bb_pos": bt}))
    # ③ 과매도 평균회귀 (RSI/볼린저)
    for q in (5, 10, 20):
        rq = pct(F, dev, "rsi14", q)
        for b in (-1.0, -0.5, 0.0):
            V.append((f"S03_rsi{q}_bb{b}", (c["rsi14"] <= rq) & (c["bb_pos"] <= b),
                      {"rsi_pct": q, "rsi": round(rq, 2), "bb_pos": b}))
    V.append((f"S03_rsi10_only", (c["rsi14"] <= pct(F, dev, "rsi14", 10)) & (c["ret5"] < 0),
              {"rsi_pct": 10, "bb": None}))
    # ④ 돈치안/N봉 신고가
    for nm in ("don20", "don60"):
        for thr in (0.0, 0.3):
            V.append((f"S04_{nm}_{thr}", c[nm] >= thr, {"N": nm, "thr": thr}))
    V.append(("S04_don20_vol", (c["don20"] >= 0) & (c["v_spike"] >= 1.5), {"N": "don20", "vol": 1.5}))
    # ⑤ VWAP·거래량 급증 수급 돌파
    for v in (1.5, 2.0, 3.0):
        V.append((f"S05_vs{v}", (c["v_spike"] >= v) & (c["vwap_dist"] >= 0), {"v_spike": v, "vwap": 0}))
    V.append(("S05_vs2_vr20", (c["v_spike"] >= 2) & (c["vol_ratio20"] >= 2) & (c["vwap_dist"] >= 0),
              {"v_spike": 2, "vol_ratio20": 2}))
    # ⑥ 2차 모멘텀 가속
    s = c["ret_from_open"] * c["ret60"] / 100
    for q in (80, 90, 95):
        tq = float(np.percentile(s[dev], q))
        V.append((f"S06_prod_q{q}", (s >= tq) & (c["ret_from_open"] > 0) & (c["ret60"] > 0),
                  {"q": q, "thr": round(tq, 4)}))
    V.append(("S06_accel", (c["accel"] >= pct(F, dev, "accel", 90)) & (c["ret60"] > 0) & (c["up_frac20"] > 0.5),
              {"field": "accel_p90"}))
    # ⑦ 이동평균 정배열 눌림목
    for q in (20, 40):
        tq = pct(F, dev, "ret5", q)
        V.append((f"S07_pull{q}", (c["ma_align"] >= 2) & (c["ma20_r"] > 0) & (c["ret5"] <= tq),
                  {"pull_pct": q, "ret5_thr": round(tq, 3)}))
    V.append(("S07_align2_ma20", (c["ma_align"] >= 2) & (c["ma20_r"] > 0) & (c["C_gt_ma20"] if "C_gt_ma20" in IDX else (c["ma5_r"] > 0)),
              {"ma_align": 2}))
    # ⑧ 캔들 패턴 (장대양봉·밑꼬리)
    for b in (1.0, 1.5, 2.0):
        for w in (0.25, 0.4):
            V.append((f"S08_body{b}_w{w}", (c["body_z"] >= b) & (c["wick_lo"] >= w) & (c["body_pct"] > 0),
                      {"body_z": b, "wick_lo": w}))
    V.append(("S08_hammer", (c["wick_lo"] >= 0.5) & (c["px_rng_z"] >= 1.5) & (c["ret1"] < 0),
              {"type": "lower_wick_reversal"}))
    # ⑨ 상대강도/지수 디커플링
    for z in (1.0, 1.5, 2.0):
        V.append((f"S09_z{z}", (c["z_ret60_cs"] >= z) & (c["ret15"] > 0), {"z": z}))
    for q in (90, 95):
        tq = pct(F, dev, "idx_rel60", q)
        V.append((f"S09_rel_q{q}", (c["idx_rel60"] >= tq) & (c["ret15"] > 0), {"q": q, "thr": round(tq, 3)}))
    # ⑩ 저변동 횡보 후 첫 급등
    for q in (20, 30):
        rq = pct(F, dev, "range60", q)
        for nm in ("don60", "don20"):
            V.append((f"S10_rng{q}_{nm}", (c["range60"] <= rq) & (c[nm] >= 0),
                      {"range60_pct": q, "range60": round(rq, 3), "brk": nm}))
    V.append(("S10_sq_break", (c["bb_sd_z"] <= -1.0) & (c["bb_pos"] >= 1.0) & (c["range60"] <= pct(F, dev, "range60", 40)),
              {"sq": -1.0, "brk": "bb"}))
    return V


def quick(L, idx, spec, cost):
    """지표 빠른 계산(CI 없음): 신호 전체·에피소드 중복 제거 평균."""
    g = np.full(len(idx), np.nan)
    hold = spec[3]
    if spec[0] == "tp":
        tp, sl = spec[1], spec[2]
        ktp = L[idx, LI[f"ktp{tp}"]]
        ksl = L[idx, LI[f"ksl{sl}"]] if sl else np.full(len(idx), 300, np.int16)
        ret_h = L[idx, LI[f"ret{hold}"]] * 100
        tp_hit = (ktp < hold) & (ktp < ksl)
        sl_hit = (ksl < hold) & ~tp_hit
        g = np.where(tp_hit, float(tp), np.where(sl_hit, -float(sl or 0), ret_h))
    else:
        d = spec[1]
        ktr = L[idx, LI[f"ktr{d}"]]
        g = np.where(ktr < hold, L[idx, LI[f"xtr{d}"]] * 100, L[idx, LI[f"ret{hold}"]] * 100)
    ok = np.isfinite(g)
    if hold == 240:
        ok &= (L[idx, LI["trunc240"]] < 0.5)
    return g, ok


def run(mkt):
    t0 = time.time()
    F, L, sym, day, ts = load(mkt)
    dev, oos, dl = split(mkt, day)
    ep = episode_ids(sym, ts)
    np.save(f"<WORKSPACE>/research/.p117/{mkt.lower()}_ep.npy", ep)
    cost = COST[mkt]
    V = variants(mkt, F, dev)
    print(mkt, "variants", len(V), "rows", len(F), "dev", int(dev.sum()), "oos", int(oos.sum()), flush=True)
    out = []
    for name, mask, params in V:
        di = np.flatnonzero(mask & dev)
        if len(di) < 30:
            continue
        best = None
        for exname, spec in EXITS:
            g, ok = quick(L, di, spec, cost)
            net = g[ok] - cost
            if len(net) < 30:
                continue
            m = net.mean()
            if best is None or m > best[0]:
                best = (m, exname, spec, len(net))
        if best is None:
            continue
        out.append({"strategy": name, "params": params, "dev_best_exit": best[1],
                    "dev_best_net": round(float(best[0]), 4), "dev_n_sig": int(best[3]),
                    "dev_sig_n": int(len(di))})
    out.sort(key=lambda r: -r["dev_best_net"])
    json.dump(out, open(f"<WORKSPACE>/research/.p117/{mkt.lower()}_devsweep.json", "w"), ensure_ascii=False, indent=1)
    print("sweep", len(out), "t", round(time.time() - t0, 1))
    for r in out[:5]:
        print("  ", r["strategy"], r["dev_best_exit"], r["dev_best_net"], r["dev_n_sig"])


if __name__ == "__main__":
    run(sys.argv[1])
