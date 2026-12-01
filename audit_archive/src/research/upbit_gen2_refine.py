#!/usr/bin/env python3
"""upbit_gen2_refine.py — 업비트 2세대 후보 정교화: 시장폭 붕괴 눌림매수 계열의 문턱·보유·비용 민감도

1차 결과(research/upbit_gen2_probe.json)에서 유일하게 A/B/Test 모두 방향이 유지된 계열은
'시장 60분 상승비율이 무너진 뒤, 당일 레인지 중하단 종목을 사는' 역추세 눌림매수였다.
이 스크립트는 그 계열만 놓고
  · 문턱 조합을 Train(11-15~17)에서만 고르고 Test(11-18)에 그대로 적용
  · 보유 15/30/60/120/240분 비교
  · 왕복 비용 0.10/0.20/0.30/0.50% 민감도
  · '덜 빠진 종목 우선'(상대강도) 대 '고르게 사기' 비교
를 계산한다. 진입은 신호분 t의 5분 뒤 open, 종목별 30분 쿨다운.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone, timedelta
from itertools import product

import numpy as np

import upbit_gen2_probe as U

KST = timezone(timedelta(hours=9))
ROOT = U.ROOT
FEE = 0.10


def main():
    D = U.load()
    C, O, H, L, V, G, mn = D["C"], D["O"], D["H"], D["L"], D["V"], D["G"], D["mn"]
    F, day_str, day, mod = U.features(D)
    minute_epoch = (mn + np.arange(G)) * 60
    ns = C.shape[0]
    dev = np.repeat(day_str[None, :], ns, axis=0)
    region = np.where(dev < U.DAY_B, "A", np.where(dev < U.DAY_T, "B", "T"))
    train = region != "T"
    base = np.isfinite(F["to60"]) & (F["to60"] >= U.MIN_TURN) & np.isfinite(O) & np.isfinite(C)
    base[:, -45:] = False

    def dedupe(idx):
        if len(idx) == 0:
            return idx
        sym = idx // G
        gi = idx % G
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

    def ev(idx, minutes):
        pol = dict(key="t", kind="time", min=minutes)
        sym, gi, ei, net = U.sim_policy(C, O, H, L, None, None, idx, pol)
        good = np.isfinite(net)
        net, sym, gi = net[good], sym[good], gi[good]
        if len(net) == 0:
            return dict(n=0)
        pos = net[net > 0].sum()
        neg = -net[net < 0].sum()
        return dict(n=int(len(net)), ev=round(float(net.mean()), 3),
                    win=round(float((net > 0).mean()), 3),
                    pf=round(float(pos / neg), 2) if neg > 0 else None,
                    n_buckets=int(len(np.unique(minute_epoch[gi] // 1800))),
                    n_sym=int(len(np.unique(sym))))

    # ── 1) 문턱 조합 탐색 (Train에서만 선택) ──
    grid = []
    for bth, ipos, lto in product((0.02, 0.05, 0.08, 0.12, 0.20, 1.01),
                                  (0.4, 0.6, 0.8, 1.01),
                                  (7.5, 8.0, 8.5, 99.0)):
        cond = (F["breadth60"] <= bth) & (F["intraday_pos"] <= ipos) & (F["log_to60"] <= lto)
        m = base & np.nan_to_num(cond, nan=0).astype(bool)
        mt = m & train
        idx = dedupe(np.flatnonzero(mt.ravel()))
        if len(idx) < 120:
            continue
        s60 = ev(idx, 60)
        s120 = ev(idx, 120)
        grid.append(dict(breadth_max=bth, intraday_pos_max=ipos, log_to60_max=lto,
                         train60=s60, train120=s120, keep=mt.sum()))
    grid.sort(key=lambda g: -(g["train120"]["ev"] if g["train120"]["n"] else -9))
    print("## Train(11-15~17) 상위 12개 문턱 조합 (120분 보유, 비용 0.10%)")
    for g in grid[:12]:
        print(f"  breadth<={g['breadth_max']:.2f} ipos<={g['intraday_pos_max']:.2f} log_to<={g['log_to60_max']:.1f}"
              f" | train60 n={g['train60']['n']} ev{g['train60']['ev']:+.2f} 버킷{g['train60']['n_buckets']}"
              f" | train120 n={g['train120']['n']} ev{g['train120']['ev']:+.2f} 승{g['train120']['win']*100:.0f}% PF{g['train120']['pf']}")

    # ── 2) 상위 조합의 Test 성적 + 비용·보유 민감도 ──
    top = grid[0]
    conds = [("최고 train120", top),
             ("train60 최고", max(grid, key=lambda g: g["train60"]["ev"] if g["train60"]["n"] >= 200 else -9)),
             ("엔진 근사(breadth<=.085 ipos<=.63 log_to<=8.06)",
              dict(breadth_max=0.085, intraday_pos_max=0.63, log_to60_max=8.06))]
    detail = []
    for label, g in conds:
        cond = (F["breadth60"] <= g["breadth_max"]) & (F["intraday_pos"] <= g["intraday_pos_max"]) & (F["log_to60"] <= g["log_to60_max"])
        m = base & np.nan_to_num(cond, nan=0).astype(bool)
        idx_all = dedupe(np.flatnonzero(m.ravel()))
        sym, gi = idx_all // G, idx_all % G
        reg = region[sym, gi]
        row = dict(label=label, thresholds={k: g[k] for k in ("breadth_max", "intraday_pos_max", "log_to60_max")},
                   holds={}, fees={}, by_region={})
        for minutes in (15, 30, 60, 120, 240):
            pol = dict(key="t", kind="time", min=minutes)
            s_sym, s_gi, s_ei, net = U.sim_policy(C, O, H, L, None, None, idx_all, pol)
            good = np.isfinite(net)
            net, r_ = net[good], region[s_sym[good], s_gi[good]]
            def st(mask):
                x = net[mask]
                if len(x) == 0:
                    return dict(n=0)
                return dict(n=int(len(x)), ev=round(float(x.mean()), 3), win=round(float((x > 0).mean()), 3),
                            pf=round(float(x[x > 0].sum() / -x[x < 0].sum()), 2) if (x < 0).any() else None)
            row["holds"][minutes] = dict(all=st(np.ones(len(net), bool)),
                                         A=st(r_ == "A"), B=st(r_ == "B"), T=st(r_ == "T"))
        # 비용 민감도 (60분 보유)
        pol60 = dict(key="t", kind="time", min=60)
        s_sym, s_gi, s_ei, net60 = U.sim_policy(C, O, H, L, None, None, idx_all, pol60)
        good = np.isfinite(net60)
        net60, r_ = net60[good], region[s_sym[good], s_gi[good]]
        for fee in (0.10, 0.20, 0.30, 0.50):
            g_net = net60 + FEE - fee    # gross 로 되돌린 뒤 새 비용
            row["fees"][fee] = dict(all=round(float(g_net.mean()), 3),
                                    T=round(float(g_net[r_ == "T"].mean()), 3) if (r_ == "T").any() else None)
        row["by_region"] = {k: row["holds"][60][k] for k in ("A", "B", "T")}
        detail.append(row)

    print("\n## 상위 조합 상세 (보유 분 민감도, 비용 0.10%)")
    for row in detail:
        print(f"\n  ● {row['label']} {row['thresholds']}")
        for minutes, v in row["holds"].items():
            a, b, t = v["A"], v["B"], v["T"]
            fmt = lambda z: f"n={z['n']} ev{z['ev']:+.2f}" if z and z.get("n") else "n=0"
            print(f"     {minutes:3d}분  A {fmt(a)} | B {fmt(b)} | T {fmt(t)}")
        print("     비용민감도(60분): " + " | ".join(f"{f:.2f}%: 전체{v['all']:+.2f} T{v['T']}" for f, v in row["fees"].items()))

    # ── 3) 상대강도 선택 vs 고르게 사기 (급락 분 안에서) ──
    crash = base & (F["breadth60"] <= 0.08) & np.isfinite(F["ret_60"])
    sel = []
    for label, cond in (("고르게(조건 전체)", np.ones_like(crash) | True),
                        ("덜 빠진 상위 50%(ret60 상위)", F["ret_60"] >= np.nanpercentile(F["ret_60"][crash], 50)),
                        ("많이 빠진 하위 50%", F["ret_60"] <= np.nanpercentile(F["ret_60"][crash], 50)),
                        ("당일 상단(intraday_pos>=0.7)", F["intraday_pos"] >= 0.7),
                        ("당일 하단(intraday_pos<=0.3)", F["intraday_pos"] <= 0.3)):
        m = crash & np.nan_to_num(cond, nan=0).astype(bool)
        idx = dedupe(np.flatnonzero(m.ravel()))
        pol = dict(key="t", kind="time", min=60)
        s_sym, s_gi, s_ei, net = U.sim_policy(C, O, H, L, None, None, idx, pol)
        good = np.isfinite(net)
        r_ = region[s_sym[good], s_gi[good]]
        x = net[good]
        sel.append((label, dict(n=int(len(x)),
                                ev=round(float(x.mean()), 3),
                                A=round(float(x[r_ == "A"].mean()), 3) if (r_ == "A").any() else None,
                                B=round(float(x[r_ == "B"].mean()), 3) if (r_ == "B").any() else None,
                                T=round(float(x[r_ == "T"].mean()), 3) if (r_ == "T").any() else None,
                                nA=int((r_ == "A").sum()), nB=int((r_ == "B").sum()), nT=int((r_ == "T").sum()))))
    print("\n## 급락 분(breadth60<=0.08) 안에서 종목 선택 방식 비교 (60분 보유)")
    for label, s in sel:
        print(f"   {label}: 전체 n={s['n']} ev{s['ev']:+.2f} | A({s['nA']}) {s['A']} B({s['nB']}) {s['B']} T({s['nT']}) {s['T']}")

    (ROOT / "research" / "upbit_gen2_refine.json").write_text(json.dumps(
        dict(generated_at=datetime.now(KST).isoformat(), fee=FEE,
             grid=[{k: v for k, v in g.items() if not isinstance(v, np.generic)} for g in grid],
             detail=detail, selection=sel), ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    print("\n저장 research/upbit_gen2_refine.json")


if __name__ == "__main__":
    sys.exit(main())
