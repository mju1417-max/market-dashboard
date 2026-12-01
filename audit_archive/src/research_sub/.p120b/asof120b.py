#!/usr/bin/env python3
"""P120b — 선택(selection) 단계의 '그 시점 기준' 인과성 실측.

특징·모델은 P120에서 이미 절단 불변성 PASS를 받았다(invariance_{ds}_{mk}.json, max_rel_err 0.0).
그러나 P120의 **선택**은 같은 날(day) 횡단면으로 순위를 매겼고, 1시간봉에서는 그날 뒤쪽 봉의
점수가 앞 봉의 순위에 섞인다. 이 스크립트는 그 누수를 **직접 계량**한다.

측정 A — as-of 선택 일치율
  표본 하루에 대해, 봉 순번 k 의 신호가
    (1) 그날 전체 풀(뒤 봉 포함)에서 상위 p%로 뽑히는가  ← P120 방식
    (2) 그 시점까지의 풀(같은 시각 이하만)에서 상위 p%로 뽑히는가  ← 실시간으로 알 수 있는 것
  (1)만 만족하고 (2)는 만족하지 않는 비율 = **뒤 봉 덕에 뽑힌 신호**.
  일봉은 하루 1봉이라 두 풀이 같다 → 100% 일치해야 한다(대조).

측정 B — 그날 안 봉 순번 분포
  일 단위 선택이 뒤쪽 봉을 선호하는지(평균 순번·후반 비율) 확인.

산출: research/.p120b/asof_{ds}_{mk}.json
"""
import gc
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p120")
sys.path.insert(0, "<WORKSPACE>/research/.p120b")
import lib120 as P          # noqa: E402

BASE = "<WORKSPACE>/research/.p120b/"
MODELS = ("mlp_alpha", "hgb_clf", "mlp_clf")
PS = (1, 2)


def asof(ds, mk, n_days=120, seed=5):
    d = P.load_daily(mk) if ds == "daily" else P.load_hourly(mk)
    wf = np.load(P.BASE + f"wf_{ds}_{mk}.npz")
    base = np.isfinite(d["F"]).sum(axis=1) >= int(0.6 * d["F"].shape[1])
    day = (d["day"] if ds == "daily" else (d["ts"] // 86400)).astype(np.int64)
    key = day if ds == "daily" else np.asarray(d["ts"]).astype(np.int64)
    out = dict(dataset=ds, market=mk, models={}, n_days=0)
    ud = np.unique(day)
    rng = np.random.default_rng(seed)
    pick = np.sort(rng.choice(ud[len(ud) // 2:], size=min(n_days, len(ud) // 2), replace=False))
    out["n_days"] = int(len(pick))
    for model in MODELS:
        if model not in wf.files:
            continue
        sc = wf[model]
        ok = base & np.isfinite(sc)
        pct = {p: dict(n_full=0, n_asof=0, n_sel_full=0, n_sel_asof=0, n_both=0,
                       frac_full_not_asof=None, frac_asof_not_full=None) for p in PS}
        ordinal_info = dict(sel_ordinal_mean=None, all_ordinal_mean=None,
                            sel_frac_back_half=None, all_frac_back_half=None)
        sel_ord, all_ord, sel_last, all_last = [], [], [], []
        for dd in pick:
            rows = np.flatnonzero((day == dd) & ok)
            if len(rows) < 20:
                continue
            rows = rows[np.argsort(key[rows], kind="stable")]
            ks = np.unique(key[rows])
            vi = np.searchsorted(ks, key[rows])          # 봉 순번
            tot = len(rows)
            for p in PS:
                thr = 1 - p / 100.0
                v = sc[rows]
                r_full = np.argsort(np.argsort(v, kind="stable"), kind="stable") / max(tot - 1, 1)
                sel_full = r_full >= thr
                sel_asf = np.zeros(tot, bool)
                for k in range(len(ks)):
                    m = vi <= k
                    if m.sum() < 5:
                        continue
                    vv = v[m]
                    r = np.argsort(np.argsort(vv, kind="stable"), kind="stable") / (m.sum() - 1)
                    sel_k = r >= thr
                    cur = (vi == k)
                    sel_asf[cur] = sel_k[cur[m]]
                a = pct[p]
                a["n_full"] += int(sel_full.sum())
                a["n_asof"] += int(sel_asf.sum())
                a["n_both"] += int((sel_full & sel_asf).sum())
                a["n_sel_full"] += tot
                a["n_sel_asof"] += tot
            if ds == "hourly":
                v = sc[rows]
                r_full = np.argsort(np.argsort(v, kind="stable"), kind="stable") / max(tot - 1, 1)
                s = r_full >= 0.99
                sel_ord.append(vi[s].astype(float))
                all_ord.append(vi.astype(float))
                half = len(ks) / 2.0
                sel_last.append((vi[s] >= half).astype(float))
                all_last.append((vi >= half).astype(float))
        for p in PS:
            a = pct[p]
            if a["n_full"]:
                a["frac_full_not_asof"] = round((a["n_full"] - a["n_both"]) / a["n_full"], 4)
            if a["n_asof"]:
                a["frac_asof_not_full"] = round((a["n_asof"] - a["n_both"]) / a["n_asof"], 4)
        if sel_ord:
            ordinal_info.update(
                sel_ordinal_mean=float(np.concatenate(sel_ord).mean()),
                all_ordinal_mean=float(np.concatenate(all_ord).mean()),
                sel_frac_back_half=float(np.concatenate(sel_last).mean()),
                all_frac_back_half=float(np.concatenate(all_last).mean()))
            ordinal_info["sel_n"] = int(sum(len(x) for x in sel_ord))
        out["models"][model] = dict(pct=pct, ordinal=ordinal_info)
        print(f"[asof {ds}:{mk}] {model} " + json.dumps(out["models"][model], ensure_ascii=False),
              flush=True)
    json.dump(out, open(BASE + f"asof_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1)
    del d, wf
    gc.collect()
    return out


if __name__ == "__main__":
    for a in (sys.argv[1:] or ["hourly:KR", "hourly:US", "hourly:UP", "daily:KR", "daily:US", "daily:UP"]):
        ds, mk = a.split(":")
        asof(ds, mk)
