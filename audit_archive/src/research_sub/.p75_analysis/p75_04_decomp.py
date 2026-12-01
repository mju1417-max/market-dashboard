#!/usr/bin/env python3
"""P75 4단계 — 기존 전략/원장 성과 분해 + 소수 대형수익 의존성 검정.

입력(모두 읽기 전용):
  out/ledger_trades.parquet        (7개 전진 원장 closed)
  research/.p62_causal/executed_ledger.json (동결 전략 403건)
출력: out/decomp.json
"""
import json, os, math
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
rng = np.random.default_rng(20261123)


def boot_ci(x, n=2000):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], dtype=float)
    if len(x) < 3:
        return (None, None)
    m = rng.choice(x, size=(n, len(x)), replace=True).mean(axis=1)
    return (float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5)))


def stats(x):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], dtype=float)
    if not len(x):
        return dict(n=0)
    lo, hi = boot_ci(x)
    return dict(n=int(len(x)), mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                sd=round(float(x.std(ddof=1)), 4) if len(x) > 1 else None,
                sum=round(float(x.sum()), 3), win_rate=round(float((x > 0).mean()), 4),
                ci95=[None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)],
                best=round(float(x.max()), 3), worst=round(float(x.min()), 3))


def drop_top(x, k):
    x = np.sort(np.asarray([v for v in x if v is not None and np.isfinite(v)], dtype=float))[::-1]
    return x[k:]


def topk_dependency(rows, key="pnl_pct", label=""):
    x = np.array([r[key] for r in rows if r.get(key) is not None], dtype=float)
    if len(x) < 5:
        return dict(label=label, n=int(len(x)), note="표본 부족")
    out = dict(label=label, n=int(len(x)), full=stats(x), sum_full=round(float(x.sum()), 3))
    for k in (1, 3, 5):
        y = drop_top(x, k)
        s = stats(y)
        out[f"drop_top{k}"] = dict(n=s["n"], mean=s["mean"], ci95=s["ci95"],
                                   sum=round(float(y.sum()), 3),
                                   mean_shift=round(s["mean"] - float(x.mean()), 4) if s["n"] else None)
    # 종목 단위: 상위 1~2개 종목 제외
    by_sym = {}
    for r in rows:
        if r.get(key) is None:
            continue
        by_sym.setdefault(r.get("symbol"), []).append(r[key])
    order = sorted(by_sym.items(), key=lambda kv: -sum(kv[1]))
    for k in (1, 2):
        drop_syms = {s for s, _ in order[:k]}
        y = np.array([v for s, vs in by_sym.items() if s not in drop_syms for v in vs], dtype=float)
        if len(y) >= 3:
            s = stats(y)
            out[f"drop_top{k}_symbol"] = dict(symbols=[s0 for s0, _ in order[:k]], n=s["n"],
                                              mean=s["mean"], ci95=s["ci95"],
                                              sum=round(float(y.sum()), 3))
    # 집중도
    contrib = sorted([(s, sum(v)) for s, v in by_sym.items()], key=lambda kv: -kv[1])
    tot = sum(abs(v) for _, v in contrib) or 1.0
    out["concentration"] = dict(
        n_symbols=len(contrib),
        top1_symbol=contrib[0][0], top1_share=round(contrib[0][1] / tot, 4),
        top3_share=round(sum(v for _, v in contrib[:3]) / tot, 4),
        top5_share=round(sum(v for _, v in contrib[:5]) / tot, 4),
        hhi=round(sum((v / tot) ** 2 for _, v in contrib), 4),
    )
    pos = sum(v for _, v in contrib if v > 0) or 1.0
    out["concentration"]["top1_share_of_gross_profit"] = round(
        max(0.0, contrib[0][1]) / pos, 4)
    return out


def by_group(rows, keyfn, key="pnl_pct"):
    g = {}
    for r in rows:
        if r.get(key) is None:
            continue
        g.setdefault(keyfn(r), []).append(r)
    return {str(k): stats([x[key] for x in v]) | {"symbols": len({x.get("symbol") for x in v})}
            for k, v in sorted(g.items(), key=lambda kv: str(kv[0]))}


# ── 1. 전진 원장 ────────────────────────────────────────────────
lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
rows = lt.to_dicts()
for r in rows:
    ts = r.get("signal_ts") or r.get("entry_ts")
    hh = None
    if ts:
        try:
            hh = int(ts[11:13])
        except Exception:
            hh = None
    if hh is None and r.get("kst_minute_of_day") is not None:
        hh = int(r["kst_minute_of_day"] // 60)
    r["hour"] = hh
    # 거래비용 2수준: 기록(기본) = roundtrip_cost_pct, 보수 = +0.8%p (업비트 실호가·슬리피지)
    base_cost = r.get("cost_pct") or 0.2
    r["pnl_cons"] = None if r["pnl_pct"] is None else r["pnl_pct"] - (1.0 - base_cost)

decomp = {"generated_kst": "2026-11-23T19:30:00+09:00",
          "note": "전진 원장 closed + p62 동결전략 403건. 비용: 기본=원장 기록, 보수=왕복 1.0%",
          "ledger": {}, "p62": {}}

groups = {}
for r in rows:
    groups.setdefault(r["track"], []).append(r)
for tr, rs in groups.items():
    closed = [r for r in rs if r["pnl_pct"] is not None]
    d = dict(track=tr, market=rs[0]["market"], n_rows=len(rs), n_closed=len(closed),
             basic=stats([r["pnl_pct"] for r in closed]),
             conservative=stats([r["pnl_cons"] for r in closed]),
             by_hour=by_group(closed, lambda r: r["hour"] if r["hour"] is not None else "NA"),
             topk=topk_dependency(closed, label=tr))
    # 변동성·거래대금·지연 분해(값이 있는 트랙만)
    if any(r.get("day_range_pct") is not None for r in closed):
        vals = sorted({r["day_range_pct"] for r in closed if r.get("day_range_pct") is not None})
        if len(vals) >= 10:
            qs = np.percentile([r["day_range_pct"] for r in closed if r.get("day_range_pct") is not None],
                               [20, 40, 60, 80])
            def bucket(r):
                v = r.get("day_range_pct")
                if v is None:
                    return "NA"
                b = sum(v > q for q in qs)
                return f"Q{b+1}"
            d["by_day_range"] = by_group(closed, bucket)
    if any(r.get("turnover_60m") for r in closed):
        tv = sorted([r["turnover_60m"] for r in closed if r.get("turnover_60m")])
        if len(tv) >= 10:
            qs = np.percentile(tv, [20, 40, 60, 80])
            def tb(r):
                v = r.get("turnover_60m")
                if not v:
                    return "NA"
                return f"Q{sum(v > q for q in qs)+1}"
            d["by_turnover"] = by_group(closed, tb)
    if any(r.get("recv_lag_sec") is not None for r in closed):
        def lagb(r):
            v = r.get("recv_lag_sec")
            if v is None:
                return "NA"
            if v <= 60: return "<=60s"
            if v <= 180: return "60-180s"
            if v <= 300: return "180-300s"
            if v <= 600: return "300-600s"
            return ">600s"
        d["by_recv_lag"] = by_group(closed, lagb)
    if any(r.get("exit_reason") for r in closed):
        d["by_exit_reason"] = by_group(closed, lambda r: r.get("exit_reason") or "NA")
    decomp["ledger"][tr] = d

# 전체 전진 원장 합산
allc = [r for r in rows if r["pnl_pct"] is not None]
decomp["ledger_ALL"] = dict(n_closed=len(allc), basic=stats([r["pnl_pct"] for r in allc]),
                            conservative=stats([r["pnl_cons"] for r in allc]),
                            topk=topk_dependency(allc, label="ALL_FORWARD"),
                            by_hour=by_group(allc, lambda r: r["hour"] if r["hour"] is not None else "NA"))

# ── 2. p62 동결 전략 403건 ──────────────────────────────────────
p62 = json.load(open(f"{ROOT}/research/.p62_causal/executed_ledger.json"))
p62 = [r for r in p62 if r.get("net_full_pct") is not None]
pc = []
for r in p62:
    g = r.get("g") or {}
    pc.append(dict(symbol=r["mk"], pnl=r["net_full_pct"], pnl_light=r["net_light_pct"],
                   gross=r["net_gross_pct"], h=r["h"], block=r["block"], hour=int(r["entry_at_kst"][11:13]),
                   dt_min=r.get("dt_min"), p_watch=r.get("p_watch"), **{k: g.get(k) for k in g},
                   mfe=r.get("mfe_pct"), mae=r.get("mae_pct"), day=r.get("day"), offset=r.get("offset")))
for h in (15, 30, 60, 120):
    sub = [r for r in pc if r["h"] == h]
    decomp["p62"][f"h{h}"] = dict(all=stats([r["pnl"] for r in sub]),
                                   by_block=by_group(sub, lambda r: r["block"], key="pnl"),
                                   topk=topk_dependency([{"pnl_pct": r["pnl"], "symbol": r["symbol"]} for r in sub],
                                                        label=f"p62_h{h}"))
# h30 세부 분해
sub30 = [r for r in pc if r["h"] == 30]
decomp["p62"]["h30_detail"] = dict(
    by_hour=by_group(sub30, lambda r: r["hour"], key="pnl"),
    by_tvx=by_group(sub30, lambda r: "tvx<1.5" if (r.get("tvx") or 0) < 1.5 else ("1.5-3" if r["tvx"] < 3 else ">=3"), key="pnl"),
    by_dt=by_group(sub30, lambda r: "dt<30" if (r.get("dt_min") or 0) < 30 else ("30-60" if r["dt_min"] < 60 else ">=60"), key="pnl"),
    by_disthi=by_group(sub30, lambda r: "disthi>-0.5%" if (r.get("disthi60") or 0) > -0.005 else ("-0.5~-2%" if r["disthi60"] > -0.02 else "<=-2%"), key="pnl"),
    by_pwatch=by_group(sub30, lambda r: "p<0.1" if (r.get("p_watch") or 0) < 0.1 else ("0.1-0.2" if r["p_watch"] < 0.2 else ">=0.2"), key="pnl"),
)
json.dump(decomp, open(f"{OUT}/decomp.json", "w"), ensure_ascii=False, indent=1)

# 요약 출력
for tr, d in decomp["ledger"].items():
    if d["n_closed"]:
        b = d["basic"]
        print(f"{tr:14s} n={d['n_closed']:4d} mean={b.get('mean')} ci={b.get('ci95')} WR={b.get('win_rate')} "
              f"top1={d['topk'].get('drop_top1', {}).get('mean')} top3={d['topk'].get('drop_top3', {}).get('mean')} "
              f"top5={d['topk'].get('drop_top5', {}).get('mean')}")
print("ALL", decomp["ledger_ALL"]["basic"])
for h in (15, 30, 60, 120):
    s = decomp["p62"][f"h{h}"]["all"]
    print(f"p62 h{h}: n={s['n']} mean={s['mean']} ci={s['ci95']} WR={s['win_rate']}")
