#!/usr/bin/env python3
"""upbit_gen2_probe.py — 업비트 2세대 후보 독립 검증 + 추가 가설 탐색 (읽기 전용)

surge_miner.py(g16 엔진)가 낸 업비트 후보를 **엔진과 무관한 코드 경로**로 원본 DB에서
다시 계산해 확인하고(독립 검증), 엔진 범위 밖 가설(더 긴 보유, 눌림/돌파/압축)을
같은 규칙(5분 지연 진입 · 왕복 0.10% 차감)으로 채점한다.

설계
 - 분 단위 격자를 만들고 결측 분은 직전 관측값으로 forward-fill (surge_miner와 같은 방식,
   단 코드는 완전히 새로 작성). 거래량 결측분은 0.
 - 3분할: Train A(11-15~11-16) / Train B(11-17) / Test(11-18). 규칙 선택에는 A·B만 사용.
 - 진입 = 신호분 t의 5분 뒤(t+5) 격자 open, 청산 = 정책별(30/60/120/240분 고정, +5/-3 등).
 - 종목별 30분 쿨다운(중복 신호 제거) 후 성과 집계.
 - 추가로 '군집 보정 t'를 낸다: 신호가 같은 30분 버킷에 몰리면 표본이 독립이 아니므로,
   30분 버킷 평균을 단위로 t를 다시 계산한다.
"""
from __future__ import annotations

import json
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = ROOT / "research" / "upbit_gen2_probe.json"
KST = timezone(timedelta(hours=9))
FEE = 0.10          # 왕복 비용(%) — 수수료 0.05%×2
DELAY = 5           # 진입 지연(분)
MIN_TURN = 10_000_000   # 후보 최소 60분 거래대금(원) — surge_miner와 동일
COOLDOWN = 1800

DAY_A = "2026-11-15"
DAY_B = "2026-11-17"
DAY_T = "2026-11-18"


def load():
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    syms = [r[0] for r in conn.execute("SELECT DISTINCT market FROM candles_1m ORDER BY market")]
    rows = conn.execute(
        "SELECT market, CAST(strftime('%s', ts_utc) AS INTEGER) AS t, open, high, low, close, volume "
        "FROM candles_1m ORDER BY market, ts_utc").fetchall()
    conn.close()
    sidx = {s: i for i, s in enumerate(syms)}
    ns = len(syms)
    t = np.array([r[1] for r in rows], dtype=np.int64)
    mn = int(t.min() // 60)
    mx = int(t.max() // 60)
    G = mx - mn + 1
    C = np.full((ns, G), np.nan, np.float32)
    O = np.full((ns, G), np.nan, np.float32)
    H = np.full((ns, G), np.nan, np.float32)
    L = np.full((ns, G), np.nan, np.float32)
    V = np.zeros((ns, G), np.float32)
    si = np.array([sidx[r[0]] for r in rows], dtype=np.int32)
    gi = (t // 60 - mn).astype(np.int32)
    O[si, gi] = [r[2] for r in rows]
    H[si, gi] = [r[3] for r in rows]
    L[si, gi] = [r[4] for r in rows]
    C[si, gi] = [r[5] for r in rows]
    V[si, gi] = [r[6] for r in rows]
    obs = np.zeros((ns, G), bool)
    obs[si, gi] = True
    del rows, si, gi, t
    # forward-fill close/open/high/low; volume stays 0 on missing minutes
    for M in (O, H, L, C):
        idx = np.where(obs, np.arange(G)[None, :], -1)
        np.maximum.accumulate(idx, axis=1, out=idx)
        first = np.argmax(obs, axis=1)
        bad = idx < 0
        idx[bad] = first[np.broadcast_to(np.arange(ns)[:, None], idx.shape)][bad]
        M[:] = M[np.arange(ns)[:, None], idx]
    return dict(syms=syms, mn=mn, G=G, O=O, H=H, L=L, C=C, V=V, obs=obs)


def roll_sum(A, k):
    """sum over the last k grid minutes (inclusive), NaN-free (volume style)."""
    cs = np.concatenate([np.zeros((A.shape[0], 1), A.dtype), np.cumsum(A, axis=1)], axis=1)
    out = np.full_like(A, np.nan)
    out[:, k - 1:] = cs[:, k:] - cs[:, :-k]
    return out


def roll_mean_bool(B, k):
    return roll_sum(B.astype(np.float32), k) / k


def features(D):
    C, O, H, L, V, G, mn = D["C"], D["O"], D["H"], D["L"], D["V"], D["G"], D["mn"]
    ns = C.shape[0]
    minute_epoch = (mn + np.arange(G)) * 60
    kst = minute_epoch + 32400
    mod = (kst // 60) % 1440
    day = (kst // 86400).astype(np.int64)
    day_str = np.array([datetime.fromtimestamp(x, KST).strftime("%Y-%m-%d")
                        for x in (kst // 86400 * 86400)], dtype="U10")
    F = {}
    F["to60"] = roll_sum(np.nan_to_num(C, nan=0.0).astype(np.float64) * V, 60).astype(np.float32)
    F["log_to60"] = np.log10(np.maximum(F["to60"], 0) + 1.0).astype(np.float32)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["ret_5"] = (C / shift(C, 5) - 1.0) * 100.0
        F["ret_15"] = (C / shift(C, 15) - 1.0) * 100.0
        F["ret_30"] = (C / shift(C, 30) - 1.0) * 100.0
        F["ret_60"] = (C / shift(C, 60) - 1.0) * 100.0
        F["ret_120"] = (C / shift(C, 120) - 1.0) * 100.0
    # 당일 고저 대비 위치 (당일 누적)
    dh = np.full_like(H, np.nan)
    dl = np.full_like(L, np.nan)
    for d in np.unique(day):
        m = day == d
        dh[:, m] = np.maximum.accumulate(H[:, m], axis=1)
        dl[:, m] = np.minimum.accumulate(L[:, m], axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["intraday_pos"] = (C - dl) / (dh - dl)
        F["dd_hi60"] = (C / roll_max(H, 60) - 1.0) * 100.0
        F["up_lo60"] = (C / roll_min(L, 60) - 1.0) * 100.0
        F["atr_pct"] = roll_mean(np.maximum(H - L, 0.0), 60) / C * 100.0
        F["atr_ratio"] = roll_mean(np.maximum(H - L, 0.0), 5) / roll_mean(np.maximum(H - L, 0.0), 60)
        F["range_comp"] = roll_max(H, 5) - roll_min(L, 5)
    F["range_comp"] = F["range_comp"] / (roll_max(H, 60) - roll_min(L, 60))
    F["bull_ratio_15"] = roll_mean_bool(C > O, 15)
    F["green_5"] = roll_sum((C > O).astype(np.float32), 5)
    F["vol_acc_5"] = roll_mean(V, 5) / np.maximum(roll_mean(V, 60), 1e-9)
    F["vol_acc_15"] = roll_mean(V, 15) / np.maximum(roll_mean(V, 60), 1e-9)
    F["to_acc"] = F["to60"] / np.maximum(shift(F["to60"], 60), 1e-9)
    vwap60 = roll_sum(np.nan_to_num(C, nan=0.0) * V, 60) / np.maximum(roll_sum(V, 60), 1e-9)
    F["vwap_dev"] = (C / vwap60 - 1.0) * 100.0
    F["quiet_ratio"] = roll_mean_bool(V == 0, 60)
    F["hour_kst"] = np.broadcast_to((mod // 60).astype(np.float32), C.shape)
    # 시장 방향: 60분 상승비율(breadth60)과 30·60분 중앙 수익률
    liquid = np.isfinite(F["to60"]) & (F["to60"] >= MIN_TURN * 0.10)
    up60 = np.where(liquid & np.isfinite(F["ret_60"]), F["ret_60"] > 0, np.nan)
    with np.errstate(invalid="ignore"):
        F["breadth60"] = np.nanmean(up60, axis=0).astype(np.float32)
        F["medret30"] = np.nanmedian(F["ret_30"], axis=0).astype(np.float32)
        F["medret60"] = np.nanmedian(F["ret_60"], axis=0).astype(np.float32)
        F["nsym"] = np.sum(np.isfinite(up60), axis=0).astype(np.float32)
    return F, day_str, day, mod


def shift(A, k):
    out = np.full_like(A, np.nan)
    out[:, k:] = A[:, :-k]
    return out


def roll_max(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full_like(A, np.nan)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).max(axis=2)
    return out


def roll_min(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full_like(A, np.nan)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).min(axis=2)
    return out


def roll_mean(A, k):
    from numpy.lib.stride_tricks import sliding_window_view
    out = np.full_like(A, np.nan)
    out[:, k - 1:] = sliding_window_view(A, k, axis=1).mean(axis=2)
    return out


def sim_policy(C, O, H, L, ts_flat, sym_flat, idx, policy):
    """idx: flat indices of signal cells (sym*G+gi). Returns net % array."""
    G = C.shape[1]
    sym = idx // G
    gi = idx % G
    Lg = G
    entry_i = gi + DELAY
    ok = entry_i < Lg - 1
    sym, gi = sym[ok], gi[ok]
    entry_i = entry_i[ok]
    E = O[sym, entry_i]
    net = np.full(len(sym), np.nan)
    good = np.isfinite(E) & (E > 0)
    if policy["kind"] == "time":
        k = policy["min"]
        xi = np.minimum(entry_i + k, Lg - 1)
        px = C[sym, xi]
        net[good] = (px[good] / E[good] - 1.0) * 100.0 - FEE
        return sym, gi, entry_i, net
    tp, sl, k = policy["tp"], policy["sl"], policy["min"]
    for j in range(len(sym)):
        if not good[j]:
            continue
        s, e = sym[j], entry_i[j]
        path_h = H[s, e:e + k]
        path_l = L[s, e:e + k]
        if len(path_h) == 0:
            continue
        tpH = (path_h / E[j] - 1.0) * 100.0
        slL = (path_l / E[j] - 1.0) * 100.0
        hit_tp = np.where(tpH >= tp)[0]
        hit_sl = np.where(slL <= sl)[0]
        if len(hit_sl) and (not len(hit_tp) or hit_sl[0] <= hit_tp[0]):
            net[j] = sl - FEE     # 봉 내 동시 도달 시 손절 우선(보수적)
        elif len(hit_tp):
            net[j] = tp - FEE
        else:
            net[j] = (C[s, e + len(path_h) - 1] / E[j] - 1.0) * 100.0 - FEE
    return sym, gi, entry_i, net


def stats(net, sym, gi, day_str, minute_epoch):
    net = net[np.isfinite(net)]
    if len(net) == 0:
        return None
    win = float((net > 0).mean())
    ev = float(net.mean())
    se = float(net.std(ddof=1) / np.sqrt(len(net))) if len(net) > 1 else float("nan")
    pos = net[net > 0].sum()
    neg = -net[net < 0].sum()
    # 군집 보정: 같은 30분 버킷 평균을 단위로 t
    bucket = minute_epoch // 1800
    ub = np.unique(bucket[np.isfinite(net)])
    bm = np.array([net[bucket == b].mean() for b in ub]) if len(ub) else np.array([])
    t_cl = float(bm.mean() / (bm.std(ddof=1) / np.sqrt(len(bm)))) if len(bm) > 2 and bm.std(ddof=1) > 0 else None
    return dict(n=int(len(net)), win=round(win, 4), ev=round(ev, 4),
                t=round(ev / se, 2) if se and se > 0 else None,
                pf=round(pos / neg, 2) if neg > 0 else None,
                n_sym=int(len(np.unique(sym))), n_minutes=int(len(np.unique(gi))),
                n_buckets=int(len(ub)), ev_bucket=round(float(bm.mean()), 4) if len(bm) else None,
                t_bucket=round(t_cl, 2) if t_cl else None,
                med=round(float(np.median(net)), 4),
                mfe_like_max=round(float(net.max()), 2), min=round(float(net.min()), 2))


def main():
    t0 = time.time()
    D = load()
    C, O, H, L, V, G, mn = D["C"], D["O"], D["H"], D["L"], D["V"], D["G"], D["mn"]
    F, day_str, day, mod = features(D)
    minute_epoch = (mn + np.arange(G)) * 60
    print(f"봉 {int(D['obs'].sum()):,} · 종목 {len(D['syms'])} · 분 {G:,} · {time.time()-t0:.1f}s")

    ns = C.shape[0]
    dev = np.repeat(day_str[None, :], ns, axis=0)
    region = np.where(dev < DAY_B, "A", np.where(dev < DAY_T, "B", "T"))
    base = np.isfinite(F["to60"]) & (F["to60"] >= MIN_TURN) & np.isfinite(O) & np.isfinite(C)
    gi_all = np.arange(G)

    def cells(mask):
        idx = np.flatnonzero(mask.ravel())
        return idx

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
                if gi[j] - last >= COOLDOWN // 60:
                    keep.append(idx[j])
                    last = gi[j]
        return np.array(keep, dtype=np.int64)

    def evaluate(name, cond, policies, regions=("A", "B", "T")):
        mask = base & cond
        out = {}
        for reg in regions:
            m = mask & (region == reg)
            m = m.copy()
            # 신호 후 35분 여유
            m[:, -40:] = False
            idx = dedupe(cells(m))
            if len(idx) == 0:
                out[reg] = {"n": 0}
                continue
            idx_reg = idx
            for pol in policies:
                sym, gi, ei, net = sim_policy(C, O, H, L, None, None, idx_reg, pol)
                good = np.isfinite(net)
                st = stats(net[good], sym[good], gi[good], None, minute_epoch[gi[good]] if good.any() else np.array([]))
                out.setdefault(reg, {})[pol["key"]] = st
        res = dict(rule=name, by_region=out)
        return res

    policies30 = [dict(key="fix30", kind="time", min=30),
                  dict(key="fix60", kind="time", min=60),
                  dict(key="fix120", kind="time", min=120),
                  dict(key="tp5_sl3_60", kind="tp_sl", tp=5.0, sl=-3.0, min=60),
                  dict(key="tp3_sl15_60", kind="tp_sl", tp=3.0, sl=-1.5, min=60)]

    results = []
    # ── 엔진 후보 규칙 (surge_miner upbit, fee 0.10) ──
    r1 = ((F["intraday_pos"] <= 0.6276) & (F["log_to60"] <= 8.0557) & (F["breadth60"] <= 0.0846))
    r2 = ((F["bull_ratio_15"] <= 0.0667) & (F["hour_kst"] <= 19) & (F["breadth60"] <= 0.0846))
    results.append(evaluate("ENGINE#1 intraday_pos<=0.628 & log_to60<=8.056 & breadth60<=0.085", r1, policies30))
    results.append(evaluate("ENGINE#2 bull_ratio15<=0.067 & hour<=19 & breadth60<=0.085", r2, policies30))

    # ── 내 가설 (엔진 범위 밖: 더 긴 보유·시장급락 반등·압축 돌파) ──
    hyps = [
        ("H1 시장급락 반등(breadth60<=0.08 & ret60>=-3) 30~120분", (F["breadth60"] <= 0.08) & (F["ret_60"] >= -3.0)),
        ("H2 시장급락+조용한코인(breadth60<=0.08 & log_to60<=8.1 & intraday_pos<=0.7)",
         (F["breadth60"] <= 0.08) & (F["log_to60"] <= 8.1) & (F["intraday_pos"] <= 0.7)),
        ("H3 시장중앙30분<=-0.5 급락반등", (F["medret30"] <= -0.5)),
        ("H4 압축돌파(atr_ratio>=1.5 & to_acc>=2 & ret_15>=0.5)",
         (F["atr_ratio"] >= 1.5) & (F["to_acc"] >= 2.0) & (F["ret_15"] >= 0.5)),
        ("H5 거래대금급증+고점돌파(to_acc>=3 & dd_hi60>=-0.5 & ret_60>=1)",
         (F["to_acc"] >= 3.0) & (F["dd_hi60"] >= -0.5) & (F["ret_60"] >= 1.0)),
        ("H6 VWAP 아래 눌림(vwap_dev<=-1 & ret_60>=-5 & breadth60>=0.4)",
         (F["vwap_dev"] <= -1.0) & (F["ret_60"] >= -5.0) & (F["breadth60"] >= 0.4)),
        ("H7 저변동 조용한코인 돌파(quiet_ratio>=0.3 & vol_acc_15>=3 & ret_15>=1)",
         (F["quiet_ratio"] >= 0.3) & (F["vol_acc_15"] >= 3.0) & (F["ret_15"] >= 1.0)),
        ("H8 급등 직후 눌림목(ret_60>=5 & ret_15<=-1 & breadth60>=0.3)",
         (F["ret_60"] >= 5.0) & (F["ret_15"] <= -1.0) & (F["breadth60"] >= 0.3)),
    ]
    for nm, cond in hyps:
        results.append(evaluate(nm, cond, policies30))

    # 기준선(baseline): 모든 후보 진입
    results.append(evaluate("BASE 모든 후보 진입", np.ones_like(base) | True, policies30))

    OUT.write_text(json.dumps(dict(generated_at=datetime.now(KST).isoformat(),
                                   fee=FEE, delay=DELAY, day_split=dict(A=DAY_A, B=DAY_B, T=DAY_T),
                                   results=results), ensure_ascii=False, indent=1))

    for r in results:
        print("\n## " + r["rule"])
        for reg in ("A", "B", "T"):
            blk = r["by_region"].get(reg, {})
            if not blk or "n" not in blk and not isinstance(blk, dict):
                print(f"  {reg}: 없음")
                continue
            line = [f"  {reg}:"]
            for pk, st in blk.items():
                if not st:
                    continue
                line.append(f"{pk} n={st['n']} 승{st['win']*100:.0f}% ev{st['ev']:+.2f} "
                            f"t{st['t']} PF{st['pf']} 버킷{st['n_buckets']}회 t_b{st['t_bucket']}")
            print(" | ".join(line))
    print(f"\n저장 {OUT} ({time.time()-t0:.1f}s)")


if __name__ == "__main__":
    sys.exit(main())
