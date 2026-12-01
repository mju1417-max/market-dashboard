#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 라벨·표본 행 생성(단계 1) + 특성 패널 적재(단계 2) + 조립.

사용
  python3 p101_panel.py rows   UP90
  python3 p101_panel.py feat   UP90 0 16
  python3 p101_panel.py feat   UP90 16 32
  python3 p101_panel.py feat   UP90 32 48
  python3 p101_panel.py assemble UP90
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p101_core as C  # noqa: E402

MAX_NEG = 250_000
SEED = 5


def p(*a, **k):
    k.pop('flush', None)
    print(*a, **k, flush=True)


def stage_rows(mkt, H=60, th=5.0, neg_th=2.0, max_neg=MAX_NEG, seed=SEED):
    t0 = time.time()
    p(f"[{mkt}] 적재", flush=True)
    g = C.load(mkt)
    lab = C.labels(g, H)
    lab240 = C.labels(g, 240)
    cost = g.cost
    v = lab["valid"]
    mfe = lab["mfe"]
    pos = (mfe >= th + cost) & v
    neg = (mfe < neg_th) & v
    # 라벨 오염 방지: 양성 행 ±3분 이내는 음성에서 제외
    near = pos.copy()
    for k in (1, 2, 3):
        near[:, k:, :] |= pos[:, :-k, :]
        near[:, :-k, :] |= pos[:, k:, :]
    neg &= ~near
    n_pos, n_neg = int(pos.sum()), int(neg.sum())
    rng = np.random.default_rng(seed)
    pf = min(1.0, max_neg / max(n_neg, 1))
    ns = g.NS
    ri, rt, rs = np.nonzero(neg)          # day, tod, symbol
    if pf < 1.0:
        sel = rng.random(len(ri)) < pf
        ri, rt, rs = ri[sel], rt[sel], rs[sel]
    po, pt, ps = np.nonzero(pos)
    Dd = np.concatenate([po, ri]).astype(np.int64)          # day index
    To = np.concatenate([pt, rt]).astype(np.int64)          # tod
    Cc = np.concatenate([ps, rs]).astype(np.int64)          # symbol col
    R = (Dd * ns + To)
    y = np.concatenate([np.ones(len(po), np.int8), np.zeros(len(ri), np.int8)])
    w = np.concatenate([np.ones(len(po), np.float32),
                        np.full(len(ri), 1.0 / max(pf, 1e-9), np.float32)])
    gR, gC = To, Cc
    lab_out = {}
    for nm, lb in (("60", lab), ("240", lab240)):
        for key in ("mfe", "mae", "ret"):
            lab_out[f"{key}{nm}"] = lb[key][Dd, gR, gC]
    np.savez_compressed(os.path.join(HERE, f"rows_{mkt}.npz"),
                        R=R, C=Cc, day=Dd, y=y, w=w, names=C.FEATURES,
                        **lab_out)
    info = dict(mkt=mkt, days=[int(g.days[0]), int(g.days[-1])], ndays=int(g.D),
                symbols=int(g.S), nslot=int(g.NS), cost=float(g.cost),
                pos=n_pos, neg_pop=n_neg, neg_sampled=int(len(ri)), p_neg=round(float(pf), 6),
                base_rate=round(n_pos / max(n_pos + n_neg, 1), 6),
                valid_frac=round(float(v.mean()), 4),
                mean_mfe_pos=round(float(np.nanmean(mfe[pos])), 3),
                mean_ret_pos=round(float(np.nanmean(lab["ret"][pos])), 3),
                mean_mfe_neg=round(float(np.nanmean(mfe[neg])), 3),
                seconds=round(time.time() - t0, 1))
    json.dump(info, open(os.path.join(HERE, f"rows_{mkt}_info.json"), "w"),
              ensure_ascii=False, indent=1)
    p(f"[{mkt}] rows 완료 {info}")


def stage_feat(mkt, k0, k1):
    t0 = time.time()
    g = C.load(mkt)
    z = np.load(os.path.join(HERE, f"rows_{mkt}.npz"))
    R, Cc, Dd = z["R"], z["C"], z["day"]
    names = [str(x) for x in z["names"]]
    gR = R % g.NS
    ks = list(range(k0, min(k1, len(names))))
    X = np.empty((len(R), len(ks)), np.float32)
    # 정렬: 행 인덱스 순서를 유지하기 위해 fancy index gather
    for i, k in enumerate(ks):
        nm = names[k]
        a = C.feat(g, nm)
        X[:, i] = a[Dd, gR, Cc]
        del a
        if hasattr(g, "_bars"):
            g._bars = {}
        p(f"  [{mkt}] {k+1}/{len(names)} {nm} ({time.time()-t0:.0f}s)", flush=True)
    np.save(os.path.join(HERE, f"X_{mkt}_{k0}.npy"), X)
    p(f"[{mkt}] feat {k0}-{ks[-1]} 완료 {X.shape} ({time.time()-t0:.0f}s)")


def stage_assemble(mkt):
    z = np.load(os.path.join(HERE, f"rows_{mkt}.npz"))
    names = [str(x) for x in z["names"]]
    parts = []
    k = 0
    while os.path.exists(os.path.join(HERE, f"X_{mkt}_{k}.npy")):
        parts.append(np.load(os.path.join(HERE, f"X_{mkt}_{k}.npy")))
        k += 16
    X = np.concatenate(parts, axis=1)
    assert X.shape[1] == len(names), (X.shape, len(names))
    out = {key: z[key] for key in z.files}
    out["X"] = X
    np.savez(os.path.join(HERE, f"panel_{mkt}.npz"), **out)
    p(f"[{mkt}] panel {X.shape} 저장")




def stage_rows_uniform(mkt, H=60, th=5.0, pfrac=0.10, seed=9):
    """전체 유효행에서 **균등** 표집(가중치 1/p) — PnL 추정이 편향되지 않는 패널."""
    t0 = time.time()
    g = C.load(mkt)
    lab = C.labels(g, H)
    lab240 = C.labels(g, 240)
    cost = g.cost
    v = lab["valid"]
    rng = np.random.default_rng(seed)
    d, t, s = np.nonzero(v)
    sel = rng.random(len(d)) < pfrac
    d, t, s = d[sel], t[sel], s[sel]
    R = d.astype(np.int64) * g.NS + t
    y = ((lab["mfe"][d, t, s] >= th + cost)).astype(np.int8)
    lab_out = {}
    for nm, lb in (("60", lab), ("240", lab240)):
        for key in ("mfe", "mae", "ret"):
            lab_out[f"{key}{nm}"] = lb[key][d, t, s]
    np.savez_compressed(os.path.join(HERE, f"rowsu_{mkt}.npz"),
                        R=R, C=s.astype(np.int64), day=d.astype(np.int64),
                        y=y, w=np.full(len(R), 1.0 / pfrac, np.float32), names=C.FEATURES,
                        **lab_out)
    info = dict(mkt=mkt, p=pfrac, n=int(len(R)), pos=int(y.sum()),
                base_rate=round(float(y.mean()), 6), cost=float(cost),
                days=[int(g.days[0]), int(g.days[-1])], ndays=int(g.D), symbols=int(g.S),
                seconds=round(time.time() - t0, 1))
    json.dump(info, open(os.path.join(HERE, f"rowsu_{mkt}_info.json"), "w"), ensure_ascii=False, indent=1)
    p(f"[{mkt}] uniform rows {info}")


def stage_feat_uniform(mkt, k0, k1):
    stage_feat_generic(mkt, k0, k1, "rowsu")


def stage_feat_generic(mkt, k0, k1, prefix):
    t0 = time.time()
    g = C.load(mkt)
    z = np.load(os.path.join(HERE, f"{prefix}_{mkt}.npz"))
    R, Cc, Dd = z["R"], z["C"], z["day"]
    names = [str(x) for x in z["names"]]
    gR = R % g.NS
    ks = list(range(k0, min(k1, len(names))))
    X = np.empty((len(R), len(ks)), np.float32)
    for i, k in enumerate(ks):
        a = C.feat(g, names[k])
        X[:, i] = a[Dd, gR, Cc]
        del a
        if hasattr(g, "_bars"):
            g._bars = {}
        p(f"  [{mkt}/{prefix}] {k+1}/{len(names)} {names[k]} ({time.time()-t0:.0f}s)", flush=True)
    np.save(os.path.join(HERE, f"X{prefix}_{mkt}_{k0}.npy"), X)
    p(f"[{mkt}/{prefix}] feat {k0}-{ks[-1]} 완료 {X.shape} ({time.time()-t0:.0f}s)")


def stage_assemble_uniform(mkt):
    z = np.load(os.path.join(HERE, f"rowsu_{mkt}.npz"))
    names = [str(x) for x in z["names"]]
    parts, k = [], 0
    while os.path.exists(os.path.join(HERE, f"Xrowsu_{mkt}_{k}.npy")):
        parts.append(np.load(os.path.join(HERE, f"Xrowsu_{mkt}_{k}.npy")))
        k += 16
    X = np.concatenate(parts, axis=1)
    assert X.shape[1] == len(names), (X.shape, len(names))
    out = {key: z[key] for key in z.files}
    out["X"] = X
    np.savez(os.path.join(HERE, f"panelu_{mkt}.npz"), **out)
    p(f"[{mkt}] uniform panel {X.shape} 저장")


if __name__ == "__main__":
    cmd = sys.argv[1]
    mkt = sys.argv[2]
    if cmd == "rows":
        stage_rows(mkt)
    elif cmd == "feat":
        stage_feat(mkt, int(sys.argv[3]), int(sys.argv[4]))
    elif cmd == "assemble":
        stage_assemble(mkt)
    elif cmd == "rowsu":
        stage_rows_uniform(mkt)
    elif cmd == "featu":
        stage_feat_uniform(mkt, int(sys.argv[3]), int(sys.argv[4]))
    elif cmd == "assembleu":
        stage_assemble_uniform(mkt)
