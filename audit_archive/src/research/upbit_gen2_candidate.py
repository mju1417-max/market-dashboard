#!/usr/bin/env python3
"""upbit_gen2_candidate.py — 업비트 2세대 추천안(UPBIT_GEN2) 후보 확정용 채점

1차(refine)에서 A·B·Test 세 구간 모두 플러스였던 구조:
  '시장 60분 상승비율 붕괴 + 그 시점에 가장 많이 빠진 종목' (역추세 낙폭과대 매수)
고정 문턱으로 배포 가능한 형태로 다시 채점한다: breadth60 <= 0.08, ret_60 <= X, (선택) log_to60 <= Y.
보유 30/60/120분, 비용 0.10/0.20/0.30/0.50%, 그리고 30분 버킷(사건) 단위 군집 t까지 낸다.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone, timedelta

import numpy as np

import upbit_gen2_probe as U

KST = timezone(timedelta(hours=9))
ROOT = U.ROOT


def main():
    D = U.load()
    C, O, H, L, V, G, mn = D["C"], D["O"], D["H"], D["L"], D["V"], D["G"], D["mn"]
    F, day_str, day, mod = U.features(D)
    minute_epoch = (mn + np.arange(G)) * 60
    ns = C.shape[0]
    dev = np.repeat(day_str[None, :], ns, axis=0)
    region = np.where(dev < U.DAY_B, "A", np.where(dev < U.DAY_T, "B", "T"))
    base = np.isfinite(F["to60"]) & (F["to60"] >= U.MIN_TURN) & np.isfinite(O) & np.isfinite(C)
    base[:, -45:] = False

    def dedupe(idx):
        if len(idx) == 0:
            return idx
        sym, gi = idx // G, idx % G
        order = np.lexsort((gi, sym))
        idx, sym, gi = idx[order], sym[order], gi[order]
        brk = np.r_[0, np.flatnonzero(np.diff(sym) != 0) + 1, len(sym)]
        keep = []
        for a, b in zip(brk[:-1], brk[1:]):
            last = -10 ** 9
            for j in range(a, b):
                if gi[j] - last >= 30:
                    keep.append(idx[j])
                    last = gi[j]
        return np.array(keep, dtype=np.int64)

    def run(mask, minutes, fee=U.FEE):
        idx = dedupe(np.flatnonzero(mask.ravel()))
        pol = dict(key="t", kind="time", min=minutes)
        sym, gi, ei, net = U.sim_policy(C, O, H, L, None, None, idx, pol)
        good = np.isfinite(net)
        net, sym, gi = net[good], sym[good], gi[good]
        if len(net) == 0:
            return dict(n=0)
        net = net + U.FEE - fee
        r = region[sym, gi]
        b = minute_epoch[gi] // 1800
        out = dict(n=int(len(net)), ev=round(float(net.mean()), 3), win=round(float((net > 0).mean()), 3),
                   pf=round(float(net[net > 0].sum() / -net[net < 0].sum()), 2) if (net < 0).any() else None)
        for reg in ("A", "B", "T"):
            x = net[r == reg]
            if len(x) == 0:
                out[reg] = dict(n=0)
                continue
            ub = np.unique(b[r == reg])
            bm = np.array([x[b[r == reg] == u].mean() for u in ub])
            sd = bm.std(ddof=1) if len(bm) > 1 else 0
            out[reg] = dict(n=int(len(x)), ev=round(float(x.mean()), 3), win=round(float((x > 0).mean()), 3),
                            buckets=int(len(ub)),
                            t_bucket=round(float(bm.mean() / (sd / np.sqrt(len(bm)))), 2) if len(bm) > 2 and sd > 0 else None)
        ub = np.unique(b)
        bm = np.array([net[b == u].mean() for u in ub])
        sd = bm.std(ddof=1) if len(bm) > 1 else 0
        out["all"] = dict(n=int(len(net)), ev=round(float(net.mean()), 3),
                          buckets=int(len(ub)),
                          t_bucket=round(float(bm.mean() / (sd / np.sqrt(len(bm)))), 2) if len(bm) > 2 and sd > 0 else None,
                          win_days=int(len(np.unique(dev[sym, gi]))))
        return out

    rows = []
    for bth in (0.05, 0.08, 0.12):
        for r60 in (-0.5, -1.0, -2.0, -3.0):
            for lto in (8.0, 99.0):
                cond = (F["breadth60"] <= bth) & (F["ret_60"] <= r60) & (F["log_to60"] <= lto)
                mask = base & np.nan_to_num(cond, nan=0).astype(bool)
                row = dict(breadth_max=bth, ret60_max=r60, log_to60_max=lto,
                           holds={m: run(mask, m) for m in (30, 60, 120)},
                           n_rows=int(mask.sum()))
                rows.append(row)
    rows.sort(key=lambda x: -((x["holds"][60].get("all") or {}).get("ev", -9)))
    print("## 후보 규칙 (60분 보유, 비용 0.10%) — 전체 EV 순")
    print("   breadth  ret60   log_to | n    ev    승률  A(ev/버킷)      B(ev/버킷)      T(ev/버킷)")
    for r in rows[:10]:
        s = r["holds"][60]
        if not s.get("n"):
            continue
        def f(z):
            if not z or not z.get("n"):
                return "n=0"
            return f"{z['ev']:+.2f}/{z.get('buckets')}"
        print(f"   <={r['breadth_max']:.2f}  <={r['ret60_max']:+.1f}  <={r['log_to60_max']:.1f} | {s['all']['n']:5d} {s['all']['ev']:+.2f} "
              f"{s['win']*100:4.0f}%  A {f(s['A']):14s} B {f(s['B']):10s} T {f(s['T'])}")

    best = rows[0]
    print(f"\n## 최고 후보 상세: breadth60<={best['breadth_max']} & ret60<={best['ret60_max']} & log_to60<={best['log_to60_max']}")
    for m, s in best["holds"].items():
        if not s.get("n"):
            continue
        print(f"   {m:3d}분: 전체 n={s['n']} ev{s['ev']:+.2f} 승{s['win']*100:.0f}% PF{s['pf']} 버킷{s['all']['buckets']} t_b{s['all']['t_bucket']}"
              f" | A n={s['A'].get('n')} ev{s['A'].get('ev')} 버킷{s['A'].get('buckets')} t_b{s['A'].get('t_bucket')}"
              f" | B n={s['B'].get('n')} ev{s['B'].get('ev')}"
              f" | T n={s['T'].get('n')} ev{s['T'].get('ev')}")
    print("\n## 비용 민감도 (60분 보유)")
    cond = (F["breadth60"] <= best["breadth_max"]) & (F["ret_60"] <= best["ret60_max"]) & (F["log_to60"] <= best["log_to60_max"])
    mask = base & np.nan_to_num(cond, nan=0).astype(bool)
    fees = {}
    for fee in (0.10, 0.15, 0.20, 0.30, 0.50):
        s = run(mask, 60, fee=fee)
        fees[fee] = s.get("all", {}).get("ev")
        print(f"   왕복 {fee:.2f}%: 전체 ev {s['all']['ev']:+.2f} | A {s['A'].get('ev')} B {s['B'].get('ev')} T {s['T'].get('ev')}")

    (ROOT / "research" / "upbit_gen2_candidate.json").write_text(json.dumps(
        dict(generated_at=datetime.now(KST).isoformat(), rows=rows[:20], best=best, fees=fees),
        ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    print("\n저장 research/upbit_gen2_candidate.json")


if __name__ == "__main__":
    sys.exit(main())
