#!/usr/bin/env python3
"""P120 봉 단위 인과 재검증 (2026-12-01).

목적
 - P120의 선택(selection) 단계가 `day`(같은 날) 횡단면으로 상위 p%를 골랐다.
   1시간봉에서는 같은 날 안의 여러 봉(09시·10시 … 14시)이 한 줄로 세워지므로,
   **앞 봉의 순위가 뒤 봉의 정보로 결정되는 미래참조**가 생긴다(P123이 최초 보고).
 - 이 스크립트는 WF 점수(wf_{ds}_{mk}.npz, 재사용)만 그대로 쓰고
   **선택만 봉 단위(같은 ts) 횡단면**으로 바꿔 OOS를 다시 계산한다.
   → 피처·모델·체결·비용·청산은 P120과 100% 동일하고, 바뀐 것은 선택 단위 하나뿐이다.
 - 일봉은 (종목, 날짜)가 1봉이므로 '봉 단위'와 '일 단위'가 같다. 그 사실을 수치로 확인해
   "일봉에는 누수가 없었다"를 증명하고, 1시간봉에서만 차이가 나는 것을 보인다.

산출: research/.p120b/rev_{ds}_{mk}.json
"""
import gc
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p120")
import lib120 as P          # noqa: E402
import eval120 as E         # noqa: E402

BASE = "<WORKSPACE>/research/.p120b/"
PS = (1, 2, 5, 10, 20)
MODES = ("day", "ts", "abs")


# ------------------------------------------------------------------ 순위
def rank_pct_keys(sc, keys, base):
    """keys 가 같은 행끼리만 백분위 0~1 (P120 eval120.rank_pct 와 같은 규칙: 최소 5, r/(N-1))."""
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(keys, kind="stable")
    ks = keys[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
    sub = np.asarray(sc)[o]
    bm = base[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        m = bm[a:b]
        if m.sum() < 5:
            continue
        idx = np.flatnonzero(m)
        v = sub[a:b][m]
        v = v[np.isfinite(v)]
        if len(v) < 5:
            continue
        r = np.argsort(np.argsort(v, kind="stable"), kind="stable").astype(np.float32)
        fin = np.isfinite(sub[a:b][m])
        tmp = np.full(b - a, np.nan, np.float32)
        tmp[idx[fin]] = r / max(len(v) - 1, 1)
        out[o[a:b]] = tmp
    return out


# ------------------------------------------------------------------ 준비
def build(ds, mk):
    t0 = time.time()
    d, base, fill, cost, nets = E.prep(ds, mk)
    wf = np.load(P.BASE + f"wf_{ds}_{mk}.npz")
    meta = json.load(open(P.BASE + f"wf_{ds}_{mk}.json"))
    day = (d["day"] if ds == "daily" else (d["ts"] // 86400)).astype(np.int32)
    key_day = day.astype(np.int64)
    key_ts = (np.asarray(d["day"]).astype(np.int64) if ds == "daily"
              else np.asarray(d["ts"]).astype(np.int64))
    ranks = {}
    for m in meta["models"]:
        ok = base & np.isfinite(wf[m])
        ranks[m] = dict(day=rank_pct_keys(wf[m], key_day, ok),
                        ts=rank_pct_keys(wf[m], key_ts, ok))
    print(f"[build {ds}:{mk}] {time.time()-t0:.1f}s rows={len(day)} models={len(meta['models'])}", flush=True)
    return dict(ds=ds, mk=mk, d=d, base=base, fill=fill, cost=cost, nets=nets, wf=wf, meta=meta,
                day=day, key_day=key_day, key_ts=key_ts, ranks=ranks, split=meta["split_day"],
                t_build=round(time.time() - t0, 1))


# ------------------------------------------------------------------ 선택 마스크
def sel_mask(ctx, model, p, mode, extra=()):
    m = ctx["base"] & np.isfinite(ctx["wf"][model])
    if mode in ("day", "ts"):
        r = ctx["ranks"][model][mode]
        m = m & np.isfinite(r) & (r >= 1 - p / 100.0)
    elif mode == "abs":
        sc = ctx["wf"][model]
        m = np.zeros(len(sc), bool)
        blocks = ctx["meta"]["blocks"]
        for e in ctx["meta"]["thr"][model]:
            b = blocks[e["block"]]
            m |= (ctx["day"] >= b["start"]) & (ctx["day"] < b["end"]) & (sc >= e["q"][str(p)])
        m &= ctx["base"]
    else:
        raise ValueError(mode)
    if extra:
        m &= P.rule_mask(ctx["d"]["F"], list(extra), ctx["d"]["feats"])
    return m


# ------------------------------------------------------------------ 평가
def evaluate(ctx, mask, H, TP, extra_cost=0.0):
    ds, d = ctx["ds"], ctx["d"]
    r = E.evaluate(ds, d, mask, H, TP, ctx["cost"], extra_cost)
    return r


def stats(ctx, mask, H, TP, model, extra_cost=0.0, with_port=True):
    r = evaluate(ctx, mask, H, TP, extra_cost)
    liq = np.nan_to_num(ctx["d"]["F"][:, ctx["d"]["feats"].index(
        "liq20" if ctx["ds"] == "daily" else "d_liq20")], nan=0.0)
    s = E.gate_summary(ctx["ds"], ctx["d"], r, np.nan_to_num(ctx["wf"][model]))
    out = dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
               win_rate=s.get("win_rate"), days=s.get("days"), per_day=s.get("per_day"),
               mean_ex_top5=s.get("mean_ex_top5"), pf=s.get("pf"), median=s.get("median"),
               avg_win=s.get("avg_win"), avg_loss=s.get("avg_loss"),
               p05=s.get("p05"), worst=s.get("worst"),
               frac_le10=float((r["net"] <= -0.10).mean()) if s.get("n") else None,
               portfolio=(s.get("portfolio") or None))
    if with_port:
        out["portfolio_liq"] = s.get("portfolio_liq")
    out["quarterly"] = s.get("quarterly")
    return out, r


def strict(ctx, mask, H, TP):
    r = evaluate(ctx, mask, H, TP, 0.003)
    s = P.summ(r["net"], r["day"])
    return dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"))


def excess(ctx, r, H, TP):
    z = ctx["nets"][(H, TP)]
    bn = np.where(z["ok"] & ctx["base"], z["pay"] - ctx["cost"], np.nan)
    okb = np.isfinite(bn)
    ud, inv = np.unique(ctx["day"][okb], return_inverse=True)
    dm = np.bincount(inv, weights=bn[okb]) / np.maximum(np.bincount(inv), 1)
    mp = {int(ud[i]): dm[i] for i in range(len(ud))}
    ex = np.array([r["net"][i] - mp.get(int(r["day"][i]), np.nan) for i in range(len(r["net"]))])
    s = P.summ(ex, r["day"])
    return dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"))


# ------------------------------------------------------------------ 후보
CANDS = [
    # P120 final120.json 등록 후보
    dict(id="A", ds="hourly", mk="KR", model="mlp_alpha", p=1, H=72, TP=0.10,
         conds=[("idx_r24", "<=", -0.0354), ("rng24", ">=", 0.214)], shadow="KR_INDEXDIP_MLP_A"),
    dict(id="B", ds="hourly", mk="KR", model="mlp_alpha", p=1, H=72, TP=0.10, conds=[]),
    dict(id="C", ds="daily", mk="KR", model="hgb_clf", p=1, H=10, TP=0.10, conds=[]),
    dict(id="D", ds="daily", mk="KR", model="hgb_clf", p=1, H=10, TP=0.10,
         conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
    dict(id="E", ds="daily", mk="US", model="hgb_clf", p=2, H=10, TP=0.10, conds=[], shadow="US_HGB_E"),
    # P120 §4 pass4 부속 통과 후보
    dict(id="K1", ds="hourly", mk="KR", model="mlp_clf", p=5, H=72, TP=0.10, conds=[]),
    dict(id="K2", ds="daily", mk="KR", model="mlp_clf", p=1, H=10, TP=0.10, conds=[]),
    dict(id="K3", ds="daily", mk="KR", model="mlp_reg", p=5, H=10, TP=0.10, conds=[]),
    dict(id="K4", ds="daily", mk="KR", model="mlp_alpha", p=5, H=10, TP=0.10, conds=[]),
    dict(id="K5", ds="daily", mk="KR", model="hgb_alpha", p=1, H=10, TP=0.10, conds=[]),
    dict(id="U1", ds="daily", mk="US", model="mlp_clf", p=1, H=10, TP=0.10, conds=[]),
    dict(id="U2", ds="daily", mk="US", model="hgb_alpha", p=20, H=10, TP=0.10, conds=[]),
    dict(id="U3", ds="daily", mk="US", model="mlp_alpha", p=20, H=10, TP=0.10, conds=[]),
    dict(id="U4", ds="hourly", mk="US", model="mlp_alpha", p=1, H=72, TP=0.10, conds=[]),
    dict(id="U5", ds="hourly", mk="US", model="hgb_clf", p=1, H=72, TP=0.10, conds=[]),
    dict(id="P1", ds="daily", mk="UP", model="hgb_clf", p=2, H=10, TP=0.10, conds=[]),
    dict(id="P2", ds="daily", mk="UP", model="mlp_alpha", p=5, H=10, TP=0.10, conds=[]),
    dict(id="P3", ds="hourly", mk="UP", model="hgb_alpha", p=1, H=24, TP=0.05, conds=[]),
]

# P118/P119 단독 규칙 (순위 선택이 없으므로 누수와 무관 — 대조군)
RULES = {
    ("hourly", "KR"): [("KR_INDEX_DIP", [("idx_r24", "<=", -0.0354), ("rng24", ">=", 0.214)], 72, 0.10)],
    ("daily", "KR"): [("KR_DROPGAP_S", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)], 10, 0.05)],
    ("daily", "US"): [("US_DROPGAP", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)], 10, 0.05)],
}


# ------------------------------------------------------------------ 누수 실측
def leak_report(ctx, model, p):
    """일 단위 선택셋 vs 봉 단위 선택셋 — 1시간봉에서 '뒤 봉 덕에 뽑힌' 신호 수."""
    sd = sel_mask(ctx, model, p, "day")
    st = sel_mask(ctx, model, p, "ts")
    only_day = int((sd & ~st).sum())
    only_ts = int((st & ~sd).sum())
    both = int((sd & st).sum())
    n = max(int(sd.sum()), 1)
    return dict(p=p, model=model, n_day=int(sd.sum()), n_ts=int(st.sum()),
                both=both, only_day=only_day, only_ts=only_ts,
                frac_day_not_ts=round(only_day / n, 4))


def stats_slice(ctx, full_mask, H, TP, model, part="oos"):
    """final120.stats 와 같은 방식: 전체 구간으로 평가한 뒤 day 로 잘라 OOS/개발을 본다.

    P120 보고값을 재현하기 위한 경로다(dev 신호가 OOS 첫 신호를 억제하는 경계 효과가 남는다).
    """
    r = evaluate(ctx, full_mask, H, TP)
    keep = (r["day"] >= ctx["split"]) if part == "oos" else (r["day"] < ctx["split"])
    r2 = {k: (v[keep] if isinstance(v, np.ndarray) and len(v) == len(r["net"]) else v)
          for k, v in r.items()}
    s = E.gate_summary(ctx["ds"], ctx["d"], r2, np.nan_to_num(ctx["wf"][model]))
    return dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
                win_rate=s.get("win_rate"), days=s.get("days"), mean_ex_top5=s.get("mean_ex_top5"),
                pf=s.get("pf"), portfolio=(s.get("portfolio") or None))


# ------------------------------------------------------------------ 메인
def run(ds, mk, do_grid=True):
    ctx = build(ds, mk)
    d, meta, split = ctx["d"], ctx["meta"], ctx["split"]
    oos_m = ctx["day"] >= split
    dev_m = ctx["day"] < split
    t0 = time.time()
    out = dict(market=mk, dataset=ds, cost=ctx["cost"], split_day=int(split),
               label=meta["label"], designs=[list(x) for x in P.DESIGNS[ds]],
               base_rate=dict(dev=meta["base_rate_dev"], oos=meta["base_rate_oos"]),
               rows=int(len(ctx["day"])), build_seconds=ctx["t_build"])

    # 1) 일봉에서 '봉 단위 == 일 단위' 인지 확인
    uniq_check = {}
    if ds == "daily":
        pairs = np.stack([ctx["d"]["sym"].astype(np.int64), ctx["day"].astype(np.int64)], 1)
        upairs = np.unique(pairs, axis=0)
        uniq_check = dict(pairs=int(len(pairs)), unique_pairs=int(len(upairs)),
                          duplicate_rows=int(len(pairs) - len(upairs)),
                          same_key=bool(np.array_equal(ctx["key_day"], ctx["key_ts"])))
    out["daily_key_check"] = uniq_check

    # 2) 선택 단위에 따른 선택셋 차이(누수 크기)
    out["leak"] = {m: [leak_report(ctx, m, p) for p in (1, 2, 5)]
                   for m in meta["models"]}

    # 3) 후보 재평가: day(원 P120) / ts(봉 단위 인과) / abs(개발분포 절대임계)
    cand_rows = []
    for c in CANDS:
        if (c["ds"], c["mk"]) != (ds, mk):
            continue
        row = dict(c)
        for mode in MODES:
            m = sel_mask(ctx, c["model"], c["p"], mode, c["conds"]) & ctx["fill"]
            row[f"{mode}_oos_p120slice"] = stats_slice(ctx, m, c["H"], c["TP"], c["model"], "oos")
            for part, msk in (("dev", m & dev_m), ("oos", m & oos_m)):
                st, r = stats(ctx, msk, c["H"], c["TP"], c["model"])
                row[f"{mode}_{part}"] = st
                if part == "oos" and st.get("n"):
                    row[f"{mode}_oos_strict"] = strict(ctx, msk, c["H"], c["TP"])
                    row[f"{mode}_oos_excess"] = excess(ctx, r, c["H"], c["TP"])
        cand_rows.append(row)
        print(f"  [{mk} {ds}] {c['id']} {c['model']} p{c['p']}: "
              f"day OOS {fmt(row.get('day_oos'))} | ts OOS {fmt(row.get('ts_oos'))}", flush=True)
    out["candidates"] = cand_rows

    # 4) 개발구간 그리드(선택 단위별) → 모델별 개발 최선 → OOS 1회
    if do_grid:
        dev_days = np.unique(ctx["day"][dev_m & np.isfinite(ctx["wf"][meta["models"][0]])])
        half = dev_days[len(dev_days) // 2]
        devA = dev_m & (ctx["day"] <= half)
        devB = dev_m & (ctx["day"] > half)
        grid = {m: [] for m in meta["models"]}
        min_n = 100 if ds == "daily" else 120
        for model in meta["models"]:
            for mode in ("day", "ts"):
                for p in PS:
                    sm = sel_mask(ctx, model, p, mode) & ctx["fill"]
                    for (H, TP) in P.DESIGNS[ds]:
                        z = ctx["nets"][(H, TP)]
                        net = z["pay"] - ctx["cost"]
                        mm = sm & z["ok"] & np.isfinite(net)
                        a, b = net[mm & devA], net[mm & devB]
                        if len(a) < 20 or len(b) < 20:
                            continue
                        grid[model].append(dict(model=model, mode=mode, p=p, H=H, TP=TP,
                                                nA=int(len(a)), nB=int(len(b)),
                                                mA=float(a.mean()), mB=float(b.mean()),
                                                score=float(min(a.mean(), b.mean()))))
            print(f"  grid {model} {round(time.time()-t0,1)}s", flush=True)
        picks = {mode: [] for mode in ("day", "ts")}
        for mode in ("day", "ts"):
            for model in meta["models"]:
                rows = [g for g in grid[model] if g["mode"] == mode and g["nA"] >= min_n and g["nB"] >= min_n]
                if not rows:
                    continue
                best = max(rows, key=lambda g: g["score"])
                m = sel_mask(ctx, model, best["p"], mode) & ctx["fill"] & oos_m
                st, r = stats(ctx, m, best["H"], best["TP"], model)
                st.update(dict(model=best["model"], mode=mode, p=best["p"], H=best["H"],
                               TP=best["TP"], devA=best["mA"], devB=best["mB"],
                               score=best["score"]))
                picks[mode].append(st)
                print(f"  PICK[{mode}] {model} p{best['p']} H{best['H']}TP{best['TP']}: "
                      f"devmin={best['score']:+.4f} OOS {fmt(st)}", flush=True)
        out["picks"] = picks
        out["grid_n"] = {m: len(g) for m, g in grid.items()}
        out["grid"] = {m: g for m, g in grid.items()}

    # 5) 대조군 규칙(순위 없음 — 누수 무관)
    rules = []
    for nm, conds, H, TP in RULES.get((ds, mk), []):
        rm = P.rule_mask(d["F"], conds, d["feats"]) & ctx["base"] & ctx["fill"] & oos_m
        model = meta["models"][0]
        st, r = stats(ctx, rm, H, TP, model)
        st.update(rule=nm, H=H, TP=TP)
        rules.append(st)
        print(f"  RULE {nm}: OOS {fmt(st)}", flush=True)
    out["rules"] = rules

    out["seconds"] = round(time.time() - t0, 1)
    json.dump(out, open(BASE + f"rev_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1, default=float)
    print(f"[rev {ds}:{mk}] done {out['seconds']}s", flush=True)
    del ctx
    gc.collect()
    return out


def fmt(s):
    if not s or not s.get("n"):
        return "n=0"
    p = s.get("portfolio") or {}
    return (f"n={s['n']} m={s['mean']:+.4f} CI[{s.get('ci_lo') or 0:+.4f},{s.get('ci_hi') or 0:+.4f}] "
            f"win={(s.get('win_rate') or 0):.3f} ex5={(s.get('mean_ex_top5') or 0):+.4f} "
            f"port={(p.get('ret') or 0):+.1%} mdd={(p.get('mdd') or 0):+.1%}")


if __name__ == "__main__":
    args = sys.argv[1:] or ["hourly:KR", "daily:KR", "daily:US", "hourly:US", "daily:UP", "hourly:UP"]
    for a in args:
        ds, mk = a.split(":")
        run(ds, mk)
