#!/usr/bin/env python3
"""P120b — A 후보(및 E) 봉 단위 인과 조건에서의 상세: 플래토·3분할·종목 분포."""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p120")
sys.path.insert(0, "<WORKSPACE>/research/.p120b")
import lib120 as P          # noqa: E402
import rev120 as R          # noqa: E402

BASE = "<WORKSPACE>/research/.p120b/"
RULE_A = [("idx_r24", "<=", -0.0354), ("rng24", ">=", 0.214)]


def main():
    out = {}
    # ---------------- A (KR 1h)
    ctx = R.build("hourly", "KR")
    oos = ctx["day"] >= ctx["split"]
    rule = P.rule_mask(ctx["d"]["F"], RULE_A, ctx["d"]["feats"]) & ctx["base"] & ctx["fill"] & oos
    s_rule, _ = R.stats(ctx, rule, 72, 0.10, "mlp_alpha")
    plat = []
    for p in (1, 2, 5):
        for TP in (0.05, 0.10):
            for H in (24, 48, 72):
                m = R.sel_mask(ctx, "mlp_alpha", p, "ts", RULE_A) & ctx["fill"] & oos
                s, _ = R.stats(ctx, m, H, TP, "mlp_alpha", with_port=False)
                plat.append(dict(p=p, H=H, TP=TP, n=s.get("n"), mean=s.get("mean"),
                                 ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"), ex5=s.get("mean_ex_top5")))
    # 3분할(부호 안정성)
    m = R.sel_mask(ctx, "mlp_alpha", 1, "ts", RULE_A) & ctx["fill"] & oos
    r = R.evaluate(ctx, m, 72, 0.10)
    days = np.unique(r["day"])
    parts = []
    for i in range(3):
        a, b = days[int(len(days) * i / 3)], days[int(len(days) * (i + 1) / 3)] if i < 2 else days[-1] + 1
        k = (r["day"] >= a) & (r["day"] < b)
        x = r["net"][k]
        parts.append(dict(i=i + 1, n=int(k.sum()), mean=float(x.mean()) if k.sum() else None,
                          win=float((x > 0).mean()) if k.sum() else None))
    # 종목 분포
    idx = r["idx"]
    syms = ctx["d"]["sym"][idx]
    names = ctx["d"]["names"]
    u, c = np.unique(syms, return_counts=True)
    top = sorted([(str(names[s]), int(n)) for s, n in zip(u, c)], key=lambda x: -x[1])[:10]
    out["A"] = dict(rule_alone=s_rule, plateau=plat, split3=parts,
                    n_symbols=int(len(u)), top_symbols=top,
                    per_symbol_mean=float(np.mean(c)),
                    trade_days=int(len(days)))
    print("A rule alone:", R.fmt(s_rule))
    for x in plat:
        print("  plat p%d H%d TP%d: n=%s mean=%+.4f CI[%.4f,%.4f] ex5=%+.4f" %
              (x["p"], x["H"], round(x["TP"] * 100), x["n"], x["mean"] or 0, x["ci_lo"] or 0,
               x["ci_hi"] or 0, x["ex5"] or 0))
    print("  split3:", parts)
    print("  symbols:", len(u), top[:5])
    del ctx
    # ---------------- E (US daily) — ts==day 이므로 P120 값을 그대로 쓰되 3분할만 확인
    ctx = R.build("daily", "US")
    oos = ctx["day"] >= ctx["split"]
    m = R.sel_mask(ctx, "hgb_clf", 2, "ts") & ctx["fill"] & oos
    r = R.evaluate(ctx, m, 10, 0.10)
    days = np.unique(r["day"])
    parts = []
    for i in range(3):
        a = days[int(len(days) * i / 3)]
        b = days[int(len(days) * (i + 1) / 3)] if i < 2 else days[-1] + 1
        k = (r["day"] >= a) & (r["day"] < b)
        x = r["net"][k]
        parts.append(dict(i=i + 1, n=int(k.sum()), mean=float(x.mean()) if k.sum() else None,
                          win=float((x > 0).mean()) if k.sum() else None))
    out["E"] = dict(split3=parts)
    print("E split3:", parts)
    json.dump(out, open(BASE + "detail_A_E.json", "w"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main()
