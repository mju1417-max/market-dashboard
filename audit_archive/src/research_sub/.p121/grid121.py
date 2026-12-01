#!/usr/bin/env python3
"""P121 2단계 — 개발 구간 그리드 → 후보 선택 → OOS 1회 평가 → 5대 게이트.

후보 공간(개발 구간에서만 선택)
  모델 12종 = P120 5종 + 설계정합 신경망/트리 7종 + 앙상블 3종
  × 상위 p%(1·2·5, 봉 단위 횡단면) × 청산설계(48h·TP5, 48h·TP10, 72h·TP5, 72h·TP10)
  × 시장조건(없음 / idx_r24 ≤ −2% / ≤ −3% / ≤ −4%)
선택: 모델별로 (a) 무조건 최선 1개, (b) 시장급락 조건부 최선 1개.
  점수 = 개발 전반·후반 평균의 최솟값, 각 반쪽 ≥100건·합계 ≥300건 요구(12일짜리 표본 배제).
평가: OOS 1회. 게이트 ①평균>0 ②일블록 CI하한>0 ③상위5일 제외>0 ④5슬롯>0 ⑤불변성 PASS
"""
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402

PS = (1, 2, 5)
DESIGN_SETS = [(48, 0.05), (48, 0.10), (72, 0.05), (72, 0.10)]
DIPS = (None, -0.02, -0.03, -0.04)
MIN_HALF, MIN_TOTAL = 100, 300


def main(rolling=False):
    t0 = time.time()
    ctx = Q.prep()
    d, base, fill, day, ts = ctx["d"], ctx["base"], ctx["fill"], ctx["day"], ctx["ts"]
    feats = d["feats"]
    FI = {f: i for i, f in enumerate(feats)}
    wf_new = np.load(Q.BASE + "wf121_US.npz")
    wf_old = np.load(P.BASE + "wf_hourly_US.npz")
    meta_new = json.load(open(Q.BASE + "wf121_US.json"))
    meta_old = json.load(open(P.BASE + "wf_hourly_US.json"))
    split = meta_new["split_day"]
    dev = day < split
    oos = day >= split

    raw = {}
    for m in meta_old["models"]:
        raw[m] = wf_old[m]
    for m in meta_new["models"]:
        raw[m] = wf_new[m]
    keep_models = None
    if rolling:
        wf_r = np.load(Q.BASE + "wf121r_US.npz")
        for m in wf_r.files:
            raw[m] = wf_r[m]
        keep_models = list(wf_r.files)
    rank = {}
    for m, sc in raw.items():
        if keep_models and m not in keep_models:
            continue
        rank[m] = Q.rank_by(ts, sc, base & np.isfinite(sc))
    if not rolling:
        rank["ens_clf"] = Q.rank_by(ts, (np.nan_to_num(rank["mlp_clf"]) + np.nan_to_num(rank["hgb_clf"])) / 2, base)
        rank["ens_alpha"] = Q.rank_by(ts, (np.nan_to_num(rank["mlp_alpha"]) + np.nan_to_num(rank["hgb_alpha"])) / 2, base)
        rank["ens45"] = Q.rank_by(ts, (np.nan_to_num(rank["hgb45"]) + np.nan_to_num(rank["hgb_clf"])) / 2, base)
    models = list(rank)
    dipv = d["F"][:, FI["idx_r24"]]
    liq = np.nan_to_num(d["F"][:, FI["d_liq20"]], nan=0.0)
    tag = "rolling" if rolling else "expanding"

    def pick_mask(model, p, dip):
        m = base & fill & np.isfinite(rank[model]) & (rank[model] >= 1 - p / 100.0)
        if dip is not None:
            m &= np.isfinite(dipv) & (dipv <= dip)
        return m

    from sklearn.metrics import roc_auc_score
    out = dict(market="US", dataset="hourly", cost=ctx["cost"], split_day=int(split), family=tag,
               designs=[list(x) for x in DESIGN_SETS], dips=list(DIPS), models={},
               grid=[], picks=[], oos=[], controls=[])

    # ---------- 예측력 진단
    H0, TP0 = 72, 0.10
    pay0, hit0, ok0, _, _ = P.payoff("hourly", d, H0, TP0)
    for m in models:
        sc = raw.get(m)
        if sc is None:
            continue
        good = np.isfinite(sc) & base & ok0
        try:
            a_dev = float(roc_auc_score(hit0[good & dev], sc[good & dev]))
            a_oos = float(roc_auc_score(hit0[good & oos], sc[good & oos]))
        except ValueError:
            a_dev = a_oos = None
        out["models"][m] = dict(auc_dev=a_dev, auc_oos=a_oos)

    # ---------- 개발 그리드
    devdays = np.unique(day[dev & np.isfinite(rank[models[0]])])
    half = devdays[len(devdays) // 2]
    devA = dev & (day <= half)
    devB = dev & (day > half)
    net_cache = {}
    for (H, TP) in DESIGN_SETS:
        pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
        net_cache[(H, TP)] = (pay - ctx["cost"], ok)
    for m in models:
        for p in PS:
            for dip in DIPS:
                sm = pick_mask(m, p, dip)
                for (H, TP) in DESIGN_SETS:
                    net, ok = net_cache[(H, TP)]
                    msk = sm & ok & np.isfinite(net)
                    a, b = net[msk & devA], net[msk & devB]
                    if len(a) < 10 or len(b) < 10:
                        continue
                    out["grid"].append(dict(model=m, p=p, dip=dip, H=H, TP=TP,
                                            nA=int(len(a)), nB=int(len(b)),
                                            mA=float(a.mean()), mB=float(b.mean()),
                                            score=float(min(a.mean(), b.mean())),
                                            n=int(len(a) + len(b))))
    print(f"  grid rows {len(out['grid'])} {round(time.time() - t0, 1)}s", flush=True)

    # ---------- 후보 선택 (개발 구간만)
    def best(rows):
        rows = [r for r in rows if r["nA"] >= MIN_HALF and r["nB"] >= MIN_HALF and r["n"] >= MIN_TOTAL]
        if not rows:
            return None
        r = max(rows, key=lambda x: x["score"])
        r = dict(r)
        r["devA"], r["devB"] = r["mA"], r["mB"]
        r["family"] = "conditional" if r["dip"] is not None else "unconditional"
        return r

    picks = []
    for m in models:
        base_rows = [r for r in out["grid"] if r["model"] == m]
        for fam in ("unconditional", "conditional"):
            cand = [r for r in base_rows if (r["dip"] is None) == (fam == "unconditional")]
            b = best(cand)
            if b:
                picks.append(b)
    picks.sort(key=lambda r: -r["score"])
    out["picks"] = picks

    # ---------- OOS 1회 평가
    inv = json.load(open(Q.BASE + "invariance_hourly_US.json")) if __import__("os").path.exists(
        Q.BASE + "invariance_hourly_US.json") else {"PASS": None}
    for c in picks:
        m = pick_mask(c["model"], c["p"], c["dip"]) & oos
        r = Q.sample(ctx, m, c["H"], c["TP"])
        s = Q.summary(ctx, r, np.nan_to_num(raw.get(c["model"], liq)))
        s.update({k: c[k] for k in ("model", "p", "dip", "H", "TP", "family", "devA", "devB")})
        s["dev_score"] = c["score"]
        s["gates"] = Q.gates(s, inv["PASS"])
        s["pass4"] = all(v for k, v in s["gates"].items() if k != "G5")
        s["pass5"] = all(v for v in s["gates"].values() if v is not None)
        out["oos"].append(s)
        print(f"  OOS {c['model']:10s} p{c['p']} dip={c['dip']} H{c['H']}TP{c['TP']}: n={s['n']} "
              f"mean={s['mean']:+.4f} CI[{s['ci_lo']:+.4f},{s['ci_hi']:+.4f}] "
              f"ex5={(s['mean_ex_top5'] or 0):+.4f} port={(s.get('portfolio') or {}).get('ret', 0):+.1%}", flush=True)

    # ---------- 통제: 시장급락 시 모델 없이 전 종목 / 단일 특징 순위
    if rolling:
        out["seconds"] = round(time.time() - t0, 1)
        json.dump(out, open(Q.BASE + "eval121r_US.json", "w"), ensure_ascii=False, indent=1, default=float)
        print(f"[eval121r] done {out['seconds']}s picks={len(picks)}", flush=True)
        return
    for dip in DIPS[1:]:
        for (H, TP) in DESIGN_SETS:
            net, ok = net_cache[(H, TP)]
            msk = base & fill & ok & np.isfinite(net) & oos & np.isfinite(dipv) & (dipv <= dip)
            s = P.summ(net[msk], day[msk])
            out["controls"].append(dict(kind="dip_all", dip=dip, H=H, TP=TP, **{
                k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate", "days")}))
    for f in ("atr24", "hh120", "r24", "vr6_24", "d_liq20", "idx_r24"):
        col = d["F"][:, FI[f]]
        rp = Q.rank_by(ts, col, base & np.isfinite(col))
        for p in (1, 2, 5):
            msk = base & fill & np.isfinite(rp) & (rp >= 1 - p / 100.0) & oos
            r = Q.sample(ctx, msk, H0, TP0)
            s = P.summ(r["net"], r["day"])
            out["controls"].append(dict(kind="feat", feature=f, p=p, H=H0, TP=TP0, **{
                k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_hi", "mean_ex_top5", "win_rate")}))

    out["seconds"] = round(time.time() - t0, 1)
    json.dump(out, open(Q.BASE + "eval121_US.json", "w"), ensure_ascii=False, indent=1, default=float)
    print(f"[eval121] done {out['seconds']}s picks={len(picks)}", flush=True)


if __name__ == "__main__":
    main(rolling=bool(len(sys.argv) > 1 and sys.argv[1] == "rolling"))
