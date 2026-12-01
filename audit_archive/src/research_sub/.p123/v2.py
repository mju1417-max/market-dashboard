#!/usr/bin/env python3
"""P123v2 — 다중 시간대·레짐 결합 기호 회귀 엔진 (P123 고도화).

구조 (2단계 규칙)
  ① 레짐·유동성 **조건 게이트**(condgate.search) — P119/P120 OOS 규칙 형태를 계승하되
     임계값은 dev1 에서 적합, dev2 로 확인. OOS 는 보지 않는다.
  ② 그 안에서 GP 수식이 **봉 시각별 횡단면 랭킹**으로 상위 q%를 고른다(p=5·20 동시 통과 요구).
  두 단계를 합친 규칙이 v1(전 종목 단일 랭킹)보다 나은지 같은 후보로 A/B 채점한다.

캐시 단계(회차당 12초 예산에 맞춰 쪼갬)
  core   — 1h npz 로드 + 확장피처(51) + 체결필터 + 설계손익 + 분할  → core_{mk}.npz
  dev    — 조건 필터 탐색(dev1/dev2) + 진화용 dev 팩(필터행+배경표본)   → filt_{mk}.json, dev2_{mk}.npz
  gate   — OOS 행 변환 + 필터 마스크                                 → gate2_{mk}.npz

모든 캐시는 --state 아래에만 쓴다. research/.p123 은 읽기 전용 재료.
"""
import ast
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
sys.path.insert(0, "<WORKSPACE>/research/.p120")

import condgate as CG     # noqa: E402
import feat2              # noqa: E402
import gp_symbolic as G   # noqa: E402
import lib120 as P        # noqa: E402
import lib123 as L        # noqa: E402

H = 72
TP = 10                      # %
PS2 = (5, 20)                # 필터 안 랭킹 선택률(%)
PS1 = (2, 5)                 # 비교용: 전 종목 랭킹 선택률(%)
KFILT = 3                    # 시장별로 보관하는 조건 필터 수
MIN_EFFECT = 0.0010
POP = 260
MAX_DEV_FILT = 45_000
MAX_DEV_BG = 25_000
NB = 1000


def jload(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def jwrite(p, obj):
    tmp = str(p) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, default=float)
    os.replace(tmp, str(p))


def paths(S, mk):
    c = os.path.join(S, "cache")
    return dict(core=os.path.join(c, f"core_{mk}.npz"), dev=os.path.join(c, f"dev2_{mk}.npz"),
                gate=os.path.join(c, f"gate2_{mk}.npz"), filt=os.path.join(S, f"filt_{mk}.json"),
                gp=os.path.join(S, f"gp2_{mk}.json"))


# ======================================================================= build
def build_core(mk, S, soft, log=None):
    t0 = time.time()
    if time.time() > soft - 7.5:
        return dict(stage="core", ok=False, reason="budget")
    z = np.load(f"<WORKSPACE>/research/.p119/feat_{mk}.npz", allow_pickle=True)
    d = {k: z[k] for k in ("F", "ts", "sym", "day", "entry", "mfe", "mae", "term",
                           "valid", "close", "high", "low", "open", "value")}
    d["o"], d["h"], d["l"], d["c"] = d["open"], d["high"], d["low"], d["close"]
    F = d["F"]
    base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
    vol = P.hourly_volume(mk)
    if len(vol) != len(d["c"]):
        raise RuntimeError(f"volume/feature misalign: vol={len(vol)} npz={len(d['c'])}")
    fill = P.fill_ok_hourly(d, vol, base)
    pay, _hit, ok = P.payoff_hourly(d, H, TP)[:3]
    sp = P.split_hourly(d["ts"])
    F2, names = feat2.append(F, d)
    day = (d["ts"] // 86400).astype(np.int32)
    liq = np.nan_to_num(F2[:, names.index("d_liq20")], nan=0.0).astype(np.float32)
    out = paths(S, mk)["core"]
    tmp = out + ".tmp.npz"
    np.savez(tmp, F2=F2, names=np.array(names), sym=d["sym"], ts=d["ts"], day=day,
             o=d["o"], h=d["h"], l=d["l"], c=d["c"], base=base, fill=fill, ok=ok, pay=pay,
             liq=liq, dev1=sp["dev1"], dev2=sp["dev2"], oos=sp["oos"],
             cost=np.float64(P.COST[mk]), cut=np.int64(sp["cut"]), mid=np.int64(sp["mid"]))
    os.replace(tmp, out)
    if log:
        log(f"core {mk} rows={len(day)} sec={time.time()-t0:.1f}")
    return dict(stage="core", ok=True, sec=round(time.time() - t0, 2), rows=int(len(day)))


def _load_core(mk, S):
    z = np.load(paths(S, mk)["core"], allow_pickle=True)
    c = {k: z[k] for k in z.files if k != "names"}
    c["names"] = [str(x) for x in z["names"]]
    return c


def build_dev(mk, S, soft, log=None):
    """조건 필터 탐색 + 진화용 dev 팩."""
    t0 = time.time()
    if time.time() > soft - 5.5:
        return dict(stage="dev", ok=False, reason="budget")
    c = _load_core(mk, S)
    F2, names = c["F2"], c["names"]
    base, ok, pay = c["base"], c["ok"], c["pay"]
    cost = float(c["cost"])
    dev1 = c["dev1"] & base & ok
    dev2 = c["dev2"] & base & ok
    res = CG.search(F2, names, c["sym"], c["ts"], pay, cost, c["day"], dev1, dev2, H=H)
    filters = []
    for r in res["best"][:KFILT]:
        filters.append(dict(conds=[list(x) for x in r["conds"]],
                            dev1=r["dev1"], dev2=r["dev2"], score=r.get("score")))
    # 필터가 없으면 배경표본만으로도 진화는 계속한다(비교·안전).
    filt_meta = dict(market=mk, built_at=int(time.time()), filters=filters,
                     n_pool=res["n_pool"], n_singles=res["n_singles"], n_pairs=res["n_pairs"])
    jwrite(paths(S, mk)["filt"], filt_meta)

    # dev 팩 — 필터 행 전부 + 배경 표본
    dev_rows = np.flatnonzero(dev1 | dev2)
    med, iqr = L.std_fit(F2, np.flatnonzero(dev1))
    prim = np.zeros(len(dev_rows), bool)
    if filters:
        cs = [(f, op, thr) for f, op, thr in filters[0]["conds"]]
        prim = CG.apply(F2, names, dev_rows, cs)
    feas = dev_rows[prim]
    bg = dev_rows[~prim]
    rng = np.random.default_rng(17)
    if len(feas) > MAX_DEV_FILT:
        feas = feas[rng.choice(len(feas), MAX_DEV_FILT, replace=False)]
    if len(bg) > MAX_DEV_BG:
        bg = bg[rng.choice(len(bg), MAX_DEV_BG, replace=False)]
    keep = np.sort(np.concatenate([feas, bg]))
    X = _transform_rows(F2, med, iqr, keep)
    pos = np.arange(len(keep))
    ud, inv = np.unique(c["day"][keep], return_inverse=True)
    dm = np.bincount(inv, weights=(pay[keep] - cost)) / np.maximum(np.bincount(inv), 1)
    ex = (pay[keep] - cost - dm[inv]).astype(np.float32)
    mflt = np.isin(keep, feas, assume_unique=True)
    ts = c["ts"][keep]
    gid_all = _group_ids(ts)
    gid_flt = _group_ids(ts[mflt])
    np.savez(paths(S, mk)["dev"], X=X, ex=ex, day=c["day"][keep], ts=ts, sym=c["sym"][keep],
             mflt=mflt, gid_all=gid_all, gid_flt=gid_flt, med=med, iqr=iqr,
             meta=np.array(json.dumps(dict(market=mk, built_at=int(time.time()), cost=cost,
                                           n=int(len(keep)), n_flt=int(mflt.sum())))))
    if log:
        log(f"dev {mk} filt={len(filters)} rows={len(keep)} flt={int(mflt.sum())} sec={time.time()-t0:.1f}")
    return dict(stage="dev", ok=True, sec=round(time.time() - t0, 2), filters=len(filters),
                dev_rows=int(len(keep)), dev_filtered=int(mflt.sum()))


def _group_ids(ts):
    """ts 값별 그룹 번호(0..G-1).

    같은 봉 시각 → 같은 그룹. 진화 적합도에서 횡단면 표준화에 쓴다(시점 누수 없음).
    """
    if len(ts) == 0:
        return np.zeros(0, np.int32)
    u, inv = np.unique(ts, return_inverse=True)
    return inv.astype(np.int32)


def _transform_rows(F2, med, iqr, rows):
    """정렬된 행 인덱스 rows 만 표준화한다(메모리 보호 — 청크 단위)."""
    out = np.empty((len(rows), F2.shape[1]), np.float32)
    for s in range(0, len(F2), 400_000):
        e = min(s + 400_000, len(F2))
        lo, hi = np.searchsorted(rows, s), np.searchsorted(rows, e)
        if hi <= lo:
            continue
        out[lo:hi] = L.transform(F2, med, iqr, s, e)[rows[lo:hi] - s]
    return out


def build_gate(mk, S, soft, log=None):
    """OOS 행 변환 + 필터 마스크."""
    t0 = time.time()
    if time.time() > soft - 4.0:
        return dict(stage="gate", ok=False, reason="budget")
    c = _load_core(mk, S)
    F2, names = c["F2"], c["names"]
    base = c["base"]
    oos = np.flatnonzero(c["oos"] & base)
    dev1 = c["dev1"] & base & c["ok"]
    med, iqr = L.std_fit(F2, np.flatnonzero(dev1))
    X = _transform_rows(F2, med, iqr, oos)
    fm = {}
    if time.time() > soft - 2.5:
        return dict(stage="gate", ok=False, reason="budget")
    filt = jload(paths(S, mk)["filt"]) or {}
    for i, f in enumerate(filt.get("filters") or []):
        cs = [(a, b, c2) for a, b, c2 in f["conds"]]
        fm[f"filt{i}"] = CG.apply(F2, names, oos, cs).astype(np.uint8)
    meta = dict(market=mk, built_at=int(time.time()), n=int(len(oos)),
                cut=int(c["cut"]), mid=int(c["mid"]), cost=float(c["cost"]),
                n_filt={k: int(v.sum()) for k, v in fm.items()})
    gout = paths(S, mk)["gate"]
    np.savez(gout + ".tmp.npz", X=X, sym=c["sym"][oos], ts=c["ts"][oos], day=c["day"][oos],
             o=c["o"][oos], h=c["h"][oos], l=c["l"][oos], c=c["c"][oos],
             base=base[oos], fill=c["fill"][oos], ok=c["ok"][oos], pay=c["pay"][oos],
             liq=c["liq"][oos], **fm, meta=np.array(json.dumps(meta)))
    os.replace(gout + ".tmp.npz", gout)
    try:
        os.remove(paths(S, mk)["core"])
    except Exception:
        pass
    if log:
        log(f"gate {mk} rows={len(oos)} sec={time.time()-t0:.1f}")
    return dict(stage="gate", ok=True, sec=round(time.time() - t0, 2), oos=int(len(oos)),
                n_filt=meta["n_filt"])


def build_next(mk, S, soft, stage, log=None):
    """다음에 필요한 캐시 단계 하나만 수행한다(시간이 모자라면 다음 회차로)."""
    if stage in (None, "none") or not os.path.exists(paths(S, mk)["core"]):
        if not os.path.exists(paths(S, mk)["core"]):
            return build_core(mk, S, soft, log)
    if not os.path.exists(paths(S, mk)["filt"]) or not os.path.exists(paths(S, mk)["dev"]):
        return build_dev(mk, S, soft, log)
    if not os.path.exists(paths(S, mk)["gate"]):
        return build_gate(mk, S, soft, log)
    return dict(stage="done", ok=True, sec=0.0)


# ======================================================================= gp fitness
def z_by_group(s, gid, ng):
    """같은 봉 시각(그룹) 안에서의 횡단면 z점수. 그룹 표준편차가 0에 가까우면 완만하게 눌러 폭주를 막는다."""
    ok = np.isfinite(s)
    w = ok.astype(np.float32)
    s2 = np.where(ok, s, 0.0)
    cnt = np.bincount(gid, weights=w, minlength=ng)
    sm = np.bincount(gid, weights=s2 * w, minlength=ng)
    sq = np.bincount(gid, weights=(s2 * s2) * w, minlength=ng)
    mu = np.divide(sm, np.maximum(cnt, 1))
    var = np.divide(sq, np.maximum(cnt, 1)) - mu * mu
    sd = np.sqrt(np.maximum(var, 1e-12))
    z = (s - mu[gid]) / np.maximum(sd[gid], 1e-6)
    return np.clip(np.nan_to_num(z, nan=0.0), -10.0, 10.0)


def top_idx(x, q, min_k=40):
    n = len(x)
    if n == 0:
        return np.zeros(0, int)
    k = int(min(n, max(min_k, round(q * n))))
    return np.argpartition(x, n - k)[n - k:]


def top_mean(x, q, min_k=40):
    idx = top_idx(x, q, min_k)
    return float(np.mean(x[idx])) if len(idx) else np.nan


def fitness_pair(tree, cols_all, ex_all, gid_all, ng_all, cols_flt, ex_flt, gid_flt, ng_flt,
                 base_all, base_flt, qg=0.02, qf=0.20, pen=1.2e-4):
    """수식 하나를 두 목표로 채점: ① 전종목 횡단면 상위 2% 선택의 초과수익 ② 필터 안 상위 20%.

    두 값 모두 **무작위 점수 기준선 대비 개선폭**이다(스케일 정규화). 큰 쪽이 적합도.
    """
    try:
        sa = G.ev(tree, cols_all)
        if np.isscalar(sa):
            return None
        sa = np.asarray(sa, np.float32)
        if len(sa) != len(ex_all) or float(np.nanstd(sa)) < 1e-9:
            return None
        if np.isfinite(sa).mean() < 0.995:
            return None
        za = z_by_group(sa, gid_all, ng_all)
        dg = float(np.mean(ex_all[top_idx(za, qg)])) - base_all
        df = np.nan
        if cols_flt is not None and len(ex_flt) > 200:
            sf = np.asarray(G.ev(tree, cols_flt), np.float32)
            if not np.isscalar(sf) and len(sf) == len(ex_flt) and float(np.nanstd(sf)) >= 1e-9:
                zf = z_by_group(sf, gid_flt, ng_flt)
                df = float(np.mean(ex_flt[top_idx(zf, qf)])) - base_flt
        penv = pen * max(0, G.nodes(tree) - 3)
        dfv = df if np.isfinite(df) else -9e9
        fit = max(dg, dfv) - penv
        return dict(fit=float(fit), d_global=float(dg), d_filt=float(df),
                    nodes=int(G.nodes(tree)))
    except (FloatingPointError, ValueError, IndexError, ZeroDivisionError):
        return None


def _baseline(cols_all, ex_all, gid_all, ng_all, cols_flt, ex_flt, gid_flt, ng_flt, qg, qf):
    """무작위 점수 3개의 상위 선택 평균 초과수익 — 적합도 기준선."""
    rng = np.random.default_rng(4242)
    ga, gf = [], []
    for _ in range(3):
        s = rng.normal(size=len(ex_all)).astype(np.float32)
        ga.append(float(np.mean(ex_all[top_idx(z_by_group(s, gid_all, ng_all), qg)])))
        if cols_flt is not None and len(ex_flt) > 200:
            s2 = rng.normal(size=len(ex_flt)).astype(np.float32)
            gf.append(float(np.mean(ex_flt[top_idx(z_by_group(s2, gid_flt, ng_flt), qf)])))
    return (float(np.mean(ga)), float(np.mean(gf)) if gf else 0.0)


# ======================================================================= evolve
def evolve(mk, S, soft, log=None):
    dp = paths(S, mk)["dev"]
    if not os.path.exists(dp):
        return dict(gens=0, reason="dev_pack_missing")
    t0 = time.time()
    pk = np.load(dp)
    X, ex = pk["X"], pk["ex"].astype(np.float64)
    mflt = pk["mflt"]
    gid_all, gid_flt = pk["gid_all"], pk["gid_flt"]
    ng_all = int(gid_all.max()) + 1 if len(gid_all) else 1
    ng_flt = int(gid_flt.max()) + 1 if len(gid_flt) else 1
    meta = json.loads(str(pk["meta"]))
    nfeat = X.shape[1]
    cols_all = [np.ascontiguousarray(X[:, i]) for i in range(nfeat)]
    cols_flt = [np.ascontiguousarray(X[mflt, i]) for i in range(nfeat)] if mflt.sum() > 200 else None
    ex_flt = ex[mflt]
    base_all, base_flt = _baseline(cols_all, ex, gid_all, ng_all, cols_flt, ex_flt,
                                  gid_flt, ng_flt, 0.02, 0.20)
    ck_path = paths(S, mk)["gp"]
    ck = jload(ck_path) or {}
    pack_id = f'{meta["built_at"]}:{meta["n"]}:{meta["n_flt"]}'
    same = ck.get("pack_id") == pack_id
    if ck.get("pop") and same:
        try:
            pop = [ast.literal_eval(x) for x in ck["pop"]]
            fit = np.array(ck.get("fit") or [], float)
            if len(fit) != len(pop):
                fit = np.full(len(pop), -np.inf)
        except Exception:
            pop, fit = [], np.array([], float)
    else:
        pop, fit = [], np.array([], float)
    rng0 = np.random.default_rng(1)
    seeded_from = None
    seed_hall = []
    if not pop:
        # v1 체크포인트(단일 1시간봉 GP)가 있으면 개체군·명예의 전당을 이어받는다.
        # v1 수식은 x0..x33(기본 34피처)만 쓰므로 확장 51피처 팩에서도 그대로 유효하다.
        v1 = jload(os.path.join(S, f"gp_{mk}.json")) or {}
        cands = []
        for h in v1.get("hall") or []:
            try:
                t = ast.literal_eval(h["tree"])
                if G.depth(t) <= 4 and G.nodes(t) <= 24:
                    cands.append(t)
            except Exception:
                continue
        for t in v1.get("pop") or []:
            try:
                t2 = ast.literal_eval(t)
                if G.depth(t2) <= 4 and G.nodes(t2) <= 24:
                    cands.append(t2)
            except Exception:
                continue
        if cands:
            seeded_from = f"v1(gen={v1.get('gen')})"
            pop = cands[:POP]
            while len(pop) < POP:
                pop.append(G.simplify(G.random_tree(rng0, nfeat, 4)))
            fit = np.full(len(pop), -np.inf)
            seed_hall = [dict(expr=G.to_str(t, [f"x{k}" for k in range(nfeat)]), tree=repr(t),
                              fit=0.0, d_global=None, d_filt=None, nodes=int(G.nodes(t)), gen=0)
                         for t in cands[:40]]
        else:
            pop = [G.simplify(G.random_tree(rng0, nfeat, 4)) for _ in range(POP)]
            fit = np.full(len(pop), -np.inf)
    gen0 = int(ck.get("gen", 0)) if same else 0
    hall = list(ck.get("hall") or []) if same else list(seed_hall)
    rng = np.random.default_rng(1000 + gen0)
    cache = {}
    info = {}

    def score(t, key):
        v = cache.get(key)
        if v is None:
            v = fitness_pair(t, cols_all, ex, gid_all, ng_all, cols_flt, ex_flt,
                             gid_flt, ng_flt, base_all, base_flt)
            cache[key] = v
        return v

    for i in range(len(pop)):
        if not np.isfinite(fit[i]):
            v = score(pop[i], repr(pop[i]))
            fit[i] = v["fit"] if v else -np.inf
            if v:
                info[repr(pop[i])] = v
    gens = 0
    hist = []
    while time.time() < soft and gens < 400:
        gt = time.time()
        for i in range(len(pop)):
            if np.isfinite(fit[i]):
                continue
            v = score(pop[i], repr(pop[i]))
            fit[i] = v["fit"] if v else -np.inf
            if v:
                info[repr(pop[i])] = v
        order = np.argsort(-fit)
        pop = [pop[j] for j in order]
        fit = fit[order]
        hs = {h["expr"]: h for h in hall}
        for j in order[:30]:
            if not np.isfinite(fit[j]):
                continue
            e = G.to_str(pop[j], [f"x{k}" for k in range(nfeat)])
            v = info.get(repr(pop[j])) or score(pop[j], repr(pop[j])) or {}
            if e not in hs or hs[e].get("fit", -9e9) < fit[j]:
                hs[e] = dict(expr=e, tree=repr(pop[j]), fit=float(fit[j]),
                             d_global=v.get("d_global"), d_filt=v.get("d_filt"),
                             nodes=int(G.nodes(pop[j])), gen=int(gen0 + gens + 1))
        hall = sorted(hs.values(), key=lambda h: -h["fit"])[:200]
        elite = pop[:8]
        nxt, nfit = list(elite), list(fit[:8])
        while len(nxt) < len(pop):
            if rng.random() < 0.05:
                nxt.append(G.simplify(G.random_tree(rng, nfeat, 4)))
                nfit.append(-np.inf)
                continue
            cnd = rng.integers(0, len(pop), 5)
            a = pop[int(cnd[np.argmax(fit[cnd])])]
            t = a
            if rng.random() < 0.55:
                c2 = rng.integers(0, len(pop), 5)
                t = G.simplify(G.crossover(rng, t, pop[int(c2[np.argmax(fit[c2])])], 4))
            if rng.random() < 0.40:
                t = G.simplify(G.mutate(rng, t, nfeat, 4))
            nxt.append(t)
            nfit.append(-np.inf)
        pop, fit = nxt, np.array(nfit, float)
        gens += 1
        hist.append(round(time.time() - gt, 3))
    out = dict(market=mk, gen=gen0 + gens, gens=gens, runs=int(ck.get("runs", 0)) + 1,
               gen_life=int(ck.get("gen_life", 0)) + gens,
               pop=[repr(t) for t in pop], fit=[float(x) for x in fit], hall=hall,
               pack_id=pack_id, seed=seeded_from,
               gen_sec=(round(float(np.median(hist)), 3) if hist else None),
               baseline=dict(global_=base_all, filt=base_flt),
               best=float(np.max(fit)) if len(fit) and np.isfinite(fit).any() else None,
               saved_at=int(time.time()))
    jwrite(ck_path, out)
    if log:
        log(f"evolve {mk} gens={gens} best={out['best']} sec={time.time()-t0:.1f}")
    return dict(gens=gens, gen_total=out["gen"], gen_life=out["gen_life"], best=out["best"],
                hall=hall, gen_sec=out["gen_sec"], sec=round(time.time() - t0, 2),
                baseline=out["baseline"], seed=seeded_from)


# ======================================================================= gate eval
def _stats(net, days, trials=1):
    x = np.asarray(net, float)
    k = ~np.isnan(x)
    x = x[k]
    if len(x) < 5:
        return dict(n=int(len(x)))
    mean, lo, hi = CG.boot_ci(x, days[k], n_boot=NB)
    # 다중비교 보정 CI(참고용) — 본선 CI 가 양수일 때만 계산(예산 절약)
    lo_adj = None
    if lo is not None and lo > 0:
        a_adj = max(0.05 / max(1, int(trials)), 1e-4)
        lo_adj = CG.boot_ci(x, days[k], n_boot=NB, alpha=a_adj)[1]
    u, inv = np.unique(days[k], return_inverse=True)
    contrib = np.bincount(inv, weights=x)
    drop = set(np.argsort(contrib)[-5:].tolist()) if len(u) > 5 else set()
    keep = ~np.isin(inv, list(drop))
    gains = x[x > 0].sum()
    losses = -x[x < 0].sum()
    return dict(n=int(len(x)), mean=float(mean), ci_lo=lo, ci_lo_adj=lo_adj, ci_hi=hi,
                win=float((x > 0).mean()), days=int(len(u)), median=float(np.median(x)),
                mean_ex_top5=float(np.mean(x[keep])) if keep.sum() else None,
                pf=float(gains / losses) if losses > 0 else None)


def _blocks(days, net, nblk=3):
    if len(net) == 0:
        return []
    q = np.quantile(days, np.linspace(0, 1, nblk + 1))
    out = []
    for k in range(nblk):
        lo = int(np.floor(q[k])) + (0 if k == 0 else 1)
        hi = int(np.floor(q[k + 1]))
        m = (days >= lo) & (days <= hi)
        if not m.any():
            continue
        x = np.asarray(net)[m]
        out.append(dict(block=k, n=int(len(x)), mean=float(np.mean(x)),
                        win=float(np.mean(x > 0)),
                        day_from=str(np.datetime64(lo, "D")), day_to=str(np.datetime64(hi, "D"))))
    return out


def _gates(s, inv_ok, trunc_ok, mean_floor=MIN_EFFECT):
    bl = s.get("blocks") or []
    return dict(G1=bool(s.get("n") and (s.get("mean") or -1) > 0),
                G2=bool((s.get("n") or 0) > 30 and s.get("ci_lo") is not None and s["ci_lo"] > 0),
                G3=bool(s.get("mean_ex_top5") is not None and s["mean_ex_top5"] > 0),
                G4=bool(len(bl) >= 2 and all((x.get("mean") or -1) > 0 for x in bl)),
                G5=bool(inv_ok and trunc_ok),
                G6=bool((s.get("mean") or -1) >= mean_floor))


def _run_selection(idx_all, mask, sym, ts, d, pc, pay, cost, liq, days_ts, trials=1):
    """선택 마스크 → 에피소드 중복제거 → 경로 재생 → 통계."""
    import lib119 as L19
    sel = np.flatnonzero(mask)
    if len(sel) < 40:
        return dict(n=int(len(sel)), note="sel_too_small")
    idx = P.episodes(sel, sym, ts, H)
    net, _eks, ets = L19.exact(idx, d, H, TP, None, cost)
    ok = ~np.isnan(net)
    idx, net, ets = idx[ok], net[ok], ets[ok]
    if len(net) < 30:
        return dict(n=int(len(net)), note="too_few")
    days = ts[idx] // 86400
    s = _stats(net, days, trials)
    port = P.portfolio5(days, ets // 86400, net, liq[idx]) if s.get("n", 0) > 5 else None
    s["blocks"] = _blocks(days, net)
    s["portfolio"] = None if port is None else dict(ret=port["ret"], mdd=port["mdd"], trades=port["trades"])
    s["sel"] = int(mask.sum())
    s["symbols"] = int(len(np.unique(sym[idx])))
    return s


def evaluate(gpk, cols, tree, cost, inv_ok, filt_meta, filt_only, trials_30d=1):
    """후보 수식 1개 — ① 필터∧수식 랭킹(q=5·20) ② 전종목 랭킹(p=2·5) 비교 채점."""
    ts, base, fill = gpk["ts"], gpk["base"].astype(bool), gpk["fill"].astype(bool)
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        sc = G.ev(tree, cols)
    if np.isscalar(sc):
        return dict(error="constant")
    sc = np.asarray(sc, np.float32)
    if len(sc) != len(ts) or float(np.nanstd(sc)) < 1e-9:
        return dict(error="degenerate")
    fin = np.isfinite(sc)
    d = dict(sym=gpk["sym"], ts=ts, o=gpk["o"], h=gpk["h"], l=gpk["l"], c=gpk["c"])
    # 수식 랭킹의 미래봉 절단 불변성(중간 시점에서 잘라도 이전 랭킹 동일)
    tmid = int(np.median(ts))
    keep = ts <= tmid
    tr_diff = None
    try:
        rk_full = L.rank_ts(sc, ts, base & fin)
        rk_tr = L.rank_ts(sc[keep], ts[keep], (base & fin)[keep])
        a, b = rk_full[keep], rk_tr
        ok = np.isfinite(a) & np.isfinite(b)
        tr_diff = float(np.max(np.abs(a[ok] - b[ok]))) if ok.any() else None
        tr_nan = int((np.isfinite(a) != np.isfinite(b)).sum())
    except Exception:
        tr_diff, tr_nan = None, 1
    trunc_ok = (tr_diff == 0.0 and tr_nan == 0)
    out = dict(filter_path=[], global_path={}, trunc_diff=tr_diff, trunc_nan=tr_nan,
               filter_only=filt_only)
    # ---- ① 필터 ∧ 랭킹
    for k, f in enumerate(filt_meta.get("filters") or []):
        key = f"filt{k}"
        if key not in gpk.files:
            continue
        fm = gpk[key].astype(bool) & base & fill & fin
        rk = L.rank_ts(sc, ts, fm)
        fo = (filt_only or {}).get(key) or {}
        for q in PS2:
            m = fm & np.isfinite(rk) & (rk >= 1.0 - q / 100.0)
            s = _run_selection(None, m, d["sym"], ts, d, None, gpk["pay"], cost, gpk["liq"], None,
                               trials=trials_30d)
            if s.get("mean") is None:
                out["filter_path"].append(dict(filter=k, q=q, stats=s))
                continue
            s["gates"] = _gates(s, inv_ok, trunc_ok)
            s["pass"] = all(s["gates"].values())
            s["delta_vs_filter"] = (s["mean"] - fo["mean"]) if fo.get("mean") is not None else None
            s["beats_filter"] = bool(s["delta_vs_filter"] is not None and s["delta_vs_filter"] > -0.0005)
            s["conds"] = f.get("conds")
            s["_sel"] = np.flatnonzero(m).tolist() if int(m.sum()) <= 8000 else []
            out["filter_path"].append(dict(filter=k, q=q, stats=s))
    # ---- ② 전종목 랭킹 (v1 동일 정의 — 같은 수식의 비교군)
    rk = L.rank_ts(sc, ts, base & fill & fin)
    for p in PS1:
        m = base & fill & fin & np.isfinite(rk) & (rk >= 1.0 - p / 100.0)
        s = _run_selection(None, m, d["sym"], ts, d, None, gpk["pay"], cost, gpk["liq"], None,
                           trials=trials_30d)
        if s.get("mean") is None:
            out["global_path"][str(p)] = s
            continue
        s["gates"] = _gates(s, inv_ok, trunc_ok)
        s["pass"] = all(s["gates"].values())
        out["global_path"][str(p)] = s
    # ---- 판정
    fpass = [v for v in out["filter_path"] if (v.get("stats") or {}).get("pass")]
    fpass_beat = [v for v in fpass if (v.get("stats") or {}).get("beats_filter")]
    gpass = [p for p, v in out["global_path"].items() if v.get("pass")]
    out["filter_pass"] = [dict(filter=v["filter"], q=v["q"]) for v in fpass]
    out["filter_pass_beats"] = [dict(filter=v["filter"], q=v["q"]) for v in fpass_beat]
    out["global_pass"] = gpass
    # 대표 선택 집합(중복 규칙 판정용) — 통과·통과+개선 후보 중 ci_lo 최대
    cands = [v for v in out["filter_path"] if (v.get("stats") or {}).get("pass")]
    if cands:
        bsel = max(cands, key=lambda v: (v["stats"].get("ci_lo") or -9))
        out["best_sel"] = bsel["stats"].pop("_sel", [])
        out["best_filter"], out["best_q"] = bsel["filter"], bsel["q"]
    else:
        bs = [v for v in out["filter_path"] if (v.get("stats") or {}).get("_sel")]
        if bs:
            bsel = max(bs, key=lambda v: (v["stats"].get("ci_lo") or -9))
            out["best_sel"] = bsel["stats"].pop("_sel", [])
    for v in out["filter_path"]:
        (v.get("stats") or {}).pop("_sel", None)
    if fpass_beat:
        out["status"] = "promoted"
        out["promoted_path"] = "filter+formula"
    elif len(gpass) == len(PS1):
        out["status"] = "promoted"
        out["promoted_path"] = "formula_only"
    elif fpass or gpass:
        out["status"] = "oos_pass"
    elif any((v.get("stats") or {}).get("gates", {}).get("G1")
             and (v.get("stats") or {}).get("gates", {}).get("G3") for v in out["filter_path"]):
        out["status"] = "borderline"
    else:
        out["status"] = "fail"
    return out


def filter_only_stats(gpk, filt_meta, cost, inv_ok):
    """필터 단독 성과(수식 없음) — 후보가 필터 대비 값을 더하는지 비교하는 기준선."""
    ts, base, fill = gpk["ts"], gpk["base"].astype(bool), gpk["fill"].astype(bool)
    d = dict(sym=gpk["sym"], ts=ts, o=gpk["o"], h=gpk["h"], l=gpk["l"], c=gpk["c"])
    out = {}
    for k in range(len(filt_meta.get("filters") or [])):
        key = f"filt{k}"
        if key not in gpk.files:
            continue
        m = gpk[key].astype(bool) & base & fill & np.isfinite(gpk["pay"])
        s = _run_selection(None, m, d["sym"], ts, d, None, gpk["pay"], cost, gpk["liq"], None)
        if s.get("mean") is not None:
            s["gates"] = _gates(s, inv_ok, True)
            s["pass"] = all(s["gates"].values())
        out[key] = s
    return out


def load_gate(mk, S):
    p = paths(S, mk)["gate"]
    if not os.path.exists(p):
        return None
    z = np.load(p, allow_pickle=True)
    return z


# ======================================================================= invariance
def feature_invariance(mk, n_sym=2, seed=11, cut_tail=520):
    """확장피처 절단 불변성 — 종목 시계열의 **마지막 520봉을 잘라** 다시 계산해도 앞부분이 같아야 한다.

    (P119 원칙: 봉 t 의 특징은 t 종가까지의 값만 쓴다. 미래 520봉이 바뀌어도 과거 특징은 불변)
    """
    import sqlite3

    import lib119 as L19
    t0 = time.time()
    con = sqlite3.connect(f"file:{L19.DB}?mode=ro", uri=True)
    try:
        idxmap = L19.index_map(con, mk)
        names = [r[0] for r in con.execute(
            "select distinct symbol from bars where market=? and interval='1h' "
            "and symbol not like '^%' order by symbol", (mk,))]
        rng = np.random.default_rng(seed)
        pick = [names[i] for i in rng.choice(len(names), min(n_sym, len(names)), replace=False)]
        d = L19.load(mk, "1h", con, symbols=pick)
    finally:
        con.close()
    worst, mism, checked = 0.0, 0, 0
    for si in range(len(d["names"])):
        sel = np.flatnonzero(d["sym"] == si)
        if len(sel) < cut_tail + 200:
            continue
        cut = len(sel) - cut_tail
        sub = {k: (v[sel] if isinstance(v, np.ndarray) and len(v) == len(d["sym"]) else v)
               for k, v in d.items()}
        sub["sym"] = np.zeros(len(sel), np.int32)
        tr = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(sel) else v)
              for k, v in sub.items()}
        tr["sym"] = sub["sym"][:cut]
        Ff, _ = L19.compute(sub, idxmap)
        Ft, _ = L19.compute(tr, idxmap)
        Af, _ = feat2.append(Ff, sub)
        At, _ = feat2.append(Ft, tr)
        m = min(len(At), cut) - 3
        if m <= 60:
            continue
        A, B = At[30:m], Af[30:m]
        ok = np.isfinite(A) & np.isfinite(B)
        mism += int((np.isfinite(A) != np.isfinite(B)).sum())
        if ok.sum() < 1000:
            continue
        rel = np.abs(A[ok] - B[ok]) / np.maximum(np.abs(B[ok]), 1e-6)
        worst = max(worst, float(np.nanmax(rel)))
        checked += 1
    return dict(market=mk, symbols_checked=checked, cut_tail=cut_tail, max_rel_err=worst,
                nan_mismatch=int(mism), at=int(time.time()),
                PASS=bool(checked > 0 and worst < 1e-4 and mism == 0),
                sec=round(time.time() - t0, 2))


def get_invariance(mk, S, deadline, ttl=24 * 3600, force=False):
    p = os.path.join(S, f"inv2_{mk}.json")
    cur = jload(p)
    if cur and not force and (time.time() - float(cur.get("at", 0))) < ttl:
        return cur
    if time.time() + 1.5 > deadline:
        return cur
    try:
        cur = feature_invariance(mk)
        jwrite(p, cur)
    except Exception as e:  # noqa: BLE001
        cur = dict(PASS=False, reason=f"error: {str(e)[:120]}", at=int(time.time()))
    return cur


def filter_only_cached(mk, S, gpk, filt, cost, inv_ok, ttl=6 * 3600):
    """필터 단독 성과는 게이트팩이 같으면 재계산하지 않는다(회차 예산 보호)."""
    p = os.path.join(S, f"fo_{mk}.json")
    try:
        pack_id = float(json.loads(str(gpk["meta"]))["built_at"])
    except Exception:
        pack_id = 0.0
    cur = jload(p)
    if cur and abs(float(cur.get("pack_id", -1)) - pack_id) < 1 and (time.time() - float(cur.get("at", 0))) < ttl:
        return cur.get("stats") or {}
    stats = filter_only_stats(gpk, filt, cost, inv_ok)
    jwrite(p, dict(pack_id=pack_id, at=int(time.time()), stats=stats))
    return stats
