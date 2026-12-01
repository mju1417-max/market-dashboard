#!/usr/bin/env python3
"""P123 — 기호 회귀(GP) 자가발전 증분 실행기 (예약 체크 편입용).

`🔬 자가발전 패턴 연구` 회차 하나 안에서 정해진 벽시계 예산만 쓰고 끝난다.
상태·원장·캐시는 **모두 `--state` 아래(예약 샌드박스의 state/)** 에만 쓴다.
`research/.p123` 은 읽기 전용 재료로만 쓴다(코드·npz·원장 시드).

회차 동작(15분 주기, 3시장 순환)
  1) 캐시 갱신 — 개발표본 팩(cache/dev_MK.npz) + OOS 게이트 팩(cache/gate_MK.npz).
     20시간마다 1회, 예산이 8초 이상 남았을 때만. 실패하면 기존 캐시로 계속 간다.
  2) 승격 게이트 — 아직 안 본 명예의 전당 후보를 회차당 최대 3개까지 OOS 로 채점.
     통과 기준: OOS 평균>0 · 일(day) 블록 부트스트랩 95% CI 하한>0 · 상위5일 제외>0 ·
     시간순 3블록 모두>0 · 미래봉 절단 불변성(수식 채점 + 특징 재계산) PASS.
     두 선택률(p=2·5) 을 **둘 다** 통과해야 승격이다(사후 선택 금지).
  3) 진화 — 남은 예산만큼 세대를 진행하고 체크포인트(개체군·적합도·명예의 전당)를 이어받는다.

출력: stdout 1줄 JSON(하트비트용). 항상 exit 0.

사용:
  python3 research/p123_selfevolve.py --state <action>/state/p123 --budget 12
  python3 research/p123_selfevolve.py --state ... --status
"""
import argparse
import ast
import json
import os
import sys
import time

sys.dont_write_bytecode = True

import numpy as np

R_P123 = "<WORKSPACE>/research/.p123"
R_P119 = "<WORKSPACE>/research/.p119"
R_P120 = "<WORKSPACE>/research/.p120"
for _p in (R_P123, R_P119, R_P120):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import gp_symbolic as G  # noqa: E402

MARKETS = ("KR", "US", "UP")
DESIGN = (72, 0.10)          # 72시간 보유 · 목표 +10% (P120/P121 라벨과 동일)
PS = (2, 5)                  # 선택률 두 개를 모두 통과해야 승격(사후 선택 금지)
COST = {"KR": 0.0025, "US": 0.0015, "UP": 0.0045}
MAX_GATE = 3
MAX_NEW_ROWS = 5
POP = 300
SUB = 120_000
CACHE_TTL = float(os.environ.get("P123_CACHE_TTL_SEC", 20 * 3600))
INV_TTL = float(os.environ.get("P123_INV_TTL_SEC", 24 * 3600))
BUILD_MIN = 8.0              # 캐시 재생성에 필요한 최소 잔여 예산(초)
SAVE_RESERVE = 1.0           # 회차 끝 저장·출력용 예약(초)


# ---------------------------------------------------------------- io helpers
def now_iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%S+09:00", time.localtime(ts if ts else time.time()))


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d
    except Exception:
        return default


def jwrite(path, obj):
    tmp = str(path) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, default=float)
    os.replace(tmp, str(path))


def append_jsonl(path, rows):
    if not rows:
        return 0
    with open(path, "a", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False, default=float) + "\n")
    return len(rows)


def count_lines(path):
    try:
        with open(path, "rb") as f:
            return sum(1 for ln in f if ln.strip())
    except Exception:
        return 0


def seed_ledger(state_dir):
    """기존 research/.p123/formula_ledger.jsonl(92행)을 초기 시드로 한 번만 복사한다."""
    dst = os.path.join(state_dir, "ledger.jsonl")
    if os.path.exists(dst):
        return False
    src = os.path.join(R_P123, "formula_ledger.jsonl")
    tmp = dst + ".tmp"
    n = 0
    try:
        with open(src, encoding="utf-8") as fi, open(tmp, "w", encoding="utf-8") as fo:
            for ln in fi:
                if ln.strip():
                    fo.write(ln if ln.endswith("\n") else ln + "\n")
                    n += 1
        os.replace(tmp, dst)
    except Exception:
        try:
            open(dst, "a").close()
        except Exception:
            pass
    return n > 0


def ledger_id_seq(state_dir):
    """원장의 마지막 SYM-{MK}-{NNN} 번호를 시장별로 이어받는다."""
    seq = {}
    path = os.path.join(state_dir, "ledger.jsonl")
    try:
        with open(path, encoding="utf-8") as f:
            for ln in f:
                if '"id"' not in ln:
                    continue
                try:
                    row = json.loads(ln)
                except Exception:
                    continue
                i = str(row.get("id", ""))
                if not i.startswith("SYM-"):
                    continue
                parts = i.split("-")
                if len(parts) < 3:
                    continue
                mk, tail = parts[1], parts[-1]
                if tail.isdigit():
                    seq[mk] = max(seq.get(mk, 0), int(tail))
    except Exception:
        pass
    return seq


# ---------------------------------------------------------------- ranking
def rank_ts(sc, ts, valid, min_n=5):
    """같은 봉 시각(ts) 안에서만 횡단면 백분위 순위(0~1). 같은 날 늦은 봉 정보가 새지 않는다."""
    out = np.full(len(sc), np.nan, np.float32)
    if len(sc) == 0:
        return out
    o = np.argsort(ts, kind="stable")
    ks = ts[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
    sub = np.asarray(sc)[o]
    vm = valid[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        m = vm[a:b]
        if m.sum() < min_n:
            continue
        v = sub[a:b][m]
        fin = np.isfinite(v)
        if fin.sum() < min_n:
            continue
        r = np.argsort(np.argsort(v[fin], kind="stable"), kind="stable").astype(np.float32)
        tmp = np.full(b - a, np.nan, np.float32)
        idx = np.flatnonzero(m)
        tmp[idx[fin]] = r / max(fin.sum() - 1, 1)
        out[o[a:b]] = tmp
    return out


def blocks3(days, net, nblk=3):
    """OOS 진입일을 시간순 nblk 구간으로 나눈 블록 통계(겹침 없이)."""
    if len(net) == 0:
        return []
    q = np.quantile(days, np.linspace(0.0, 1.0, nblk + 1))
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


# ---------------------------------------------------------------- cache build
def build_packs(mk, state_dir, sub, soft_deadline):
    """개발표본 팩 + OOS 게이트 팩 생성. 시간이 모자라면 있는 것까지만 남기고 돌아간다."""
    import lib123 as L

    cache = os.path.join(state_dir, "cache")
    os.makedirs(cache, exist_ok=True)
    t0 = time.time()
    info = dict(ok=False, sec=0.0)
    if time.time() + 4.5 > soft_deadline:
        info["reason"] = "budget"
        return info
    ctx = L.prep(mk)
    d, F, sp = ctx["d"], ctx["d"]["F"], ctx["split"]
    z = ctx["nets"][DESIGN]
    base, day, ts = ctx["base"], ctx["day"], d["ts"]
    cost = float(ctx["cost"])
    rows = np.flatnonzero(sp["dev1"] & base & z["ok"])
    if len(rows) < 20_000:
        info["reason"] = f"dev_rows={len(rows)}"
        return info
    step = max(1, len(rows) // sub)
    sample = rows[::step][:sub]
    med, iqr = L.std_fit(F, rows)
    X = np.empty((len(sample), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo, hi = np.searchsorted(sample, s), np.searchsorted(sample, e)
        if hi <= lo:
            continue
        X[lo:hi] = L.transform(F, med, iqr, s, e)[sample[lo:hi] - s]
    net = z["pay"][sample] - cost
    okd = np.isfinite(z["pay"][rows])
    ud, inv = np.unique(day[rows][okd], return_inverse=True)
    dm = np.bincount(inv, weights=(z["pay"][rows][okd] - cost)) / np.maximum(np.bincount(inv), 1)
    dmap = {int(u): float(v) for u, v in zip(ud, dm)}
    sd = day[sample]
    ex = np.array([net[i] - dmap.get(int(sd[i]), np.nan) for i in range(len(sd))], np.float64)
    ex = np.nan_to_num(ex, nan=-1.0)
    meta = dict(market=mk, built_at=int(time.time()), built_iso=now_iso(),
                sub=int(sub), dev_rows=int(len(rows)), sample=int(len(sample)),
                cut=int(sp["cut"]), mid=int(sp["mid"]), cost=cost, pop=POP)
    tmp = os.path.join(cache, f"dev_{mk}.npz.tmp.npz")
    np.savez(tmp, X=X, ex=ex, day=sd, med=med, iqr=iqr,
             meta=np.array(json.dumps(meta, ensure_ascii=False)))
    os.replace(tmp, os.path.join(cache, f"dev_{mk}.npz"))
    info.update(dev=True, dev_rows=int(len(rows)), sample=int(len(sample)), dev_sec=round(time.time() - t0, 2))

    oos = np.flatnonzero(sp["oos"] & base)
    if len(oos) < 20_000 or time.time() + 1.5 > soft_deadline:
        info.update(ok=True, gate=False, sec=round(time.time() - t0, 2), reason="gate_budget")
        return info
    Xo = np.empty((len(oos), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo, hi = np.searchsorted(oos, s), np.searchsorted(oos, e)
        if hi <= lo:
            continue
        Xo[lo:hi] = L.transform(F, med, iqr, s, e)[oos[lo:hi] - s]
    tmp2 = os.path.join(cache, f"gate_{mk}.npz.tmp.npz")
    np.savez(tmp2, X=Xo, sym=d["sym"][oos], ts=ts[oos], o=d["o"][oos], h=d["h"][oos],
             l=d["l"][oos], c=d["c"][oos], base=base[oos], fill=ctx["fill"][oos],
             ok=z["ok"][oos], pay=z["pay"][oos],
             liq=np.nan_to_num(F[oos, d["feats"].index("d_liq20")], nan=0.0),
             meta=np.array(json.dumps(meta, ensure_ascii=False)))
    os.replace(tmp2, os.path.join(cache, f"gate_{mk}.npz"))
    info.update(ok=True, gate=True, oos_rows=int(len(oos)), sec=round(time.time() - t0, 2))
    return info


# ---------------------------------------------------------------- invariance
def feature_invariance(mk, n_sym=3, seed=11):
    """미래봉 절단 불변성(특징 수준) — 종목 표본을 60%에서 잘라 재계산해 비교한다."""
    import sqlite3

    import lib119 as L19

    t0 = time.time()
    con = sqlite3.connect(f"file:{L19.DB}?mode=ro", uri=True)
    try:
        idxmap = L19.index_map(con, mk)
        names = [r[0] for r in con.execute(
            "select distinct symbol from bars where market=? and interval='1h' "
            "and symbol not like '^%' order by symbol", (mk,))]
        if not names:
            return dict(PASS=False, reason="no_symbols", sec=round(time.time() - t0, 2))
        rng = np.random.default_rng(seed)
        pick = [names[i] for i in rng.choice(len(names), min(n_sym, len(names)), replace=False)]
        d = L19.load(mk, "1h", con, symbols=pick)
    finally:
        con.close()
    worst = 0.0
    viol = 0
    checked = 0
    for si in range(len(d["names"])):
        sel = np.flatnonzero(d["sym"] == si)
        if len(sel) < 300:
            continue
        sub = {k: (v[sel] if isinstance(v, np.ndarray) and len(v) == len(d["sym"]) else v)
               for k, v in d.items()}
        sub["sym"] = np.zeros(len(sel), np.int32)
        Ffull, _ = L19.compute(sub, idxmap)
        cut = int(len(sel) * 0.6)
        tr = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(sel) else v)
              for k, v in sub.items()}
        tr["sym"] = sub["sym"][:cut]
        Ftr, _ = L19.compute(tr, idxmap)
        m = min(len(Ftr), cut) - 3
        if m <= 60:
            continue
        A, B = Ftr[30:m], Ffull[30:m]
        ok = np.isfinite(A) & np.isfinite(B)
        if ok.sum() < 1000:
            continue
        rel = np.abs(A[ok] - B[ok]) / np.maximum(np.abs(B[ok]), 1e-6)
        worst = max(worst, float(np.nanmax(rel)))
        checked += 1
        perm = cut + rng.permutation(len(sel) - cut)
        pert = {k: (v.copy() if isinstance(v, np.ndarray) and len(v) == len(sel) else v)
                for k, v in sub.items()}
        for k in ("o", "h", "l", "c", "v", "val", "ts"):
            pert[k][cut:] = sub[k][perm]
        Fp, _ = L19.compute(pert, idxmap)
        A2, B2 = Fp[30:cut], Ffull[30:cut]
        ok2 = np.isfinite(A2) & np.isfinite(B2)
        if ok2.sum() and np.nanmax(np.abs(A2[ok2] - B2[ok2])) > 1e-5:
            viol += 1
    out = dict(market=mk, symbols_checked=int(checked), max_rel_err=worst,
               perturb_violations=int(viol), at=int(time.time()), at_iso=now_iso(),
               PASS=bool(checked > 0 and worst < 1e-4 and viol == 0),
               sec=round(time.time() - t0, 2))
    return out


def get_invariance(mk, state_dir, deadline, force=False):
    """캐시된 특징 불변성 결과를 돌려준다. 만료됐고 시간이 있으면 새로 잰다."""
    path = os.path.join(state_dir, f"inv_{mk}.json")
    cur = load_json(path)
    fresh = bool(cur) and (time.time() - float(cur.get("at", 0))) < INV_TTL
    if fresh and not force:
        return cur
    if time.time() + 1.2 > deadline:
        return cur
    try:
        cur = feature_invariance(mk)
        jwrite(path, cur)
    except Exception as e:  # noqa: BLE001
        cur = dict(PASS=False, reason=f"error: {str(e)[:120]}", at=int(time.time()))
    return cur


# ---------------------------------------------------------------- gate
# ---------------------------------------------------------------- stats
MIN_EFFECT = 0.0010          # 승격 최소 실효 크기(비용 차감 후 거래당 +0.10%)


def boot_ci(net, days, alpha=0.05, n_boot=2000, seed=7):
    """일(day) 단위 블록 부트스트랩 평균 신뢰구간 — 같은 날 거래의 상관을 보존한다."""
    x = np.asarray(net, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return (np.nan, np.nan, np.nan)
    u, inv = np.unique(days, return_inverse=True)
    sums = np.zeros(len(u))
    cnts = np.zeros(len(u))
    np.add.at(sums, inv, x)
    np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(u)
    means = np.empty(n_boot)
    for b in range(n_boot):
        s = rng.integers(0, m, m)
        c = cnts[s].sum()
        means[b] = sums[s].sum() / c if c else np.nan
    lo, hi = np.nanpercentile(means, [100.0 * alpha / 2.0, 100.0 * (1.0 - alpha / 2.0)])
    return (float(np.mean(x)), float(lo), float(hi))


def stats(net, days, trials_30d=1):
    """OOS 통계 + 95% CI + 다중비교 보정 CI(참고용) + 상위 5일 제외 평균."""
    x = np.asarray(net, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if days.size and days.max() > 1e9:
        days = days.astype(np.int64) // 86400
    if len(x) == 0:
        return dict(n=0)
    mean, lo, hi = boot_ci(x, days, alpha=0.05)
    a_adj = max(0.05 / max(1, int(trials_30d)), 1e-4)
    _, lo_adj, _ = boot_ci(x, days, alpha=a_adj)
    u, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(u))
    np.add.at(contrib, inv, x)
    drop = set(np.argsort(contrib)[-5:].tolist()) if len(u) > 5 else set()
    keep = ~np.isin(inv, list(drop))
    ex5 = float(np.mean(x[keep])) if keep.sum() else None
    gains = x[x > 0].sum()
    losses = -x[x < 0].sum()
    return dict(n=int(len(x)), mean=float(mean), ci_lo=lo, ci_hi=hi,
                ci_lo_adj=lo_adj, win_rate=float((x > 0).mean()),
                mean_ex_top5=ex5, median=float(np.median(x)), days=int(len(u)),
                pf=float(gains / losses) if losses > 0 else None)


def evaluate_on_pack(pk, cols, d, tree, cost, inv_feat, trials_30d=1):
    """OOS 팩에서 수식 하나를 채점한다(선택률 p=2·5 둘 다)."""
    import lib119 as L19
    import lib120 as P

    ts, base, fill = pk["ts"], pk["base"], pk["fill"]
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        sc = G.ev(tree, cols)
    if np.isscalar(sc):
        return dict(error="constant")
    sc = np.asarray(sc, np.float32)
    if len(sc) != len(ts) or float(np.nanstd(sc)) < 1e-9:
        return dict(error="degenerate")
    rk = rank_ts(sc, ts, base & np.isfinite(sc))
    # (a) 수식 수준 미래봉 절단 불변성: 절반 시점에서 잘라도 그 이전 순위가 그대로여야 한다
    tmid = int(np.median(ts))
    keep = ts <= tmid
    rk_tr = rank_ts(sc[keep], ts[keep], (base & np.isfinite(sc))[keep])
    a, b = rk[keep], rk_tr
    okm = np.isfinite(a) & np.isfinite(b)
    trunc_diff = float(np.max(np.abs(a[okm] - b[okm]))) if okm.any() else None
    nb_bad = int((np.isfinite(a) != np.isfinite(b)).sum())
    out = dict(p={}, trunc_diff=trunc_diff, trunc_nan_mismatch=nb_bad)
    for p in PS:
        m = base & fill & np.isfinite(rk) & (rk >= 1.0 - p / 100.0)
        n_sel = int(m.sum())
        if n_sel < 50:
            out["p"][str(p)] = dict(n=0, mean=None, note=f"sel={n_sel}")
            continue
        idx = P.episodes(np.flatnonzero(m), d["sym"], d["ts"], DESIGN[0])
        net, _eks, ets = L19.exact(idx, d, DESIGN[0], int(round(DESIGN[1] * 100)), None, cost)
        ok = ~np.isnan(net)
        idx, net, ets = idx[ok], net[ok], ets[ok]
        if len(net) < 30:
            out["p"][str(p)] = dict(n=int(len(net)), mean=None, note="too_few")
            continue
        days = (ts[idx] // 86400)
        s = stats(net, days, trials_30d)
        port = P.portfolio5(days, (ets // 86400), net, pk["liq"][idx]) if s.get("n", 0) > 5 else None
        s["blocks"] = blocks3(days, net)
        s["portfolio"] = None if port is None else dict(ret=port["ret"], mdd=port["mdd"], trades=port["trades"])
        s["sel"] = n_sel
        s["symbols"] = int(len(np.unique(d["sym"][idx])))
        out["p"][str(p)] = {k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_hi", "ci_lo_adj", "win_rate",
                                                 "mean_ex_top5", "median", "pf", "days", "blocks", "portfolio",
                                                 "sel", "symbols")}
    # 게이트
    status_p = {}
    for p in PS:
        s = out["p"].get(str(p)) or {}
        bl = s.get("blocks") or []
        g = dict(G1=bool(s.get("n") and (s.get("mean") or -1) > 0),
                 G2=bool((s.get("n") or 0) > 30 and s.get("ci_lo") is not None and s["ci_lo"] > 0),
                 G3=bool(s.get("mean_ex_top5") is not None and s["mean_ex_top5"] > 0),
                 G4=bool(len(bl) >= 2 and all((x.get("mean") or -1) > 0 for x in bl)),
                 G5=bool(inv_feat.get("PASS") and trunc_diff == 0.0 and nb_bad == 0),
                 G6=bool((s.get("mean") or -1) >= MIN_EFFECT))
        s["gates"] = g
        s["pass"] = all(g.values())
        status_p[str(p)] = s
    passed = [p for p in PS if status_p[str(p)].get("pass")]
    borderline = [p for p in PS if status_p[str(p)].get("gates", {}).get("G1")
                  and status_p[str(p)].get("gates", {}).get("G3")]
    if len(passed) == len(PS):
        out["status"] = "promoted"
    elif passed:
        out["status"] = "oos_pass"
    elif borderline:
        out["status"] = "borderline"
    else:
        out["status"] = "fail"
    out["pass_ps"] = passed
    out["mean_best"] = max([(status_p[str(p)].get("mean") or -9e9) for p in PS])
    return out


def gate_round(mk, state_dir, cands, budget_deadline, soft_deadline, mkst, state, ledger_path):
    """명예의 전당 후보 일부를 OOS 로 채점하고 승격을 기록한다."""
    gp = os.path.join(state_dir, "cache", f"gate_{mk}.npz")
    if not os.path.exists(gp):
        return dict(n=0, reason="gate_pack_missing")
    inv = get_invariance(mk, state_dir, soft_deadline)
    t0 = time.time()
    pk = np.load(gp)
    cols = [np.ascontiguousarray(pk["X"][:, i]) for i in range(pk["X"].shape[1])]
    d = dict(sym=pk["sym"], ts=pk["ts"], o=pk["o"], h=pk["h"], l=pk["l"], c=pk["c"])
    cost = float(COST[mk])
    try:
        pack_id = json.loads(str(pk["meta"]))["built_at"]
    except Exception:
        pack_id = 0
    # 중복 수식(상관 0.97↑) 제거용 지문 — 같은 시험을 두 번 쓰지 않는다.
    fp_path = os.path.join(state_dir, f"fp_{mk}.json")
    fp = load_json(fp_path) or {}
    if fp.get("pack_id") != pack_id:
        fp = dict(pack_id=pack_id, rows=[])
    fp_rows = fp.setdefault("rows", [])
    fp_idx = np.random.default_rng(12345).choice(len(pk["ts"]), min(2000, len(pk["ts"])), replace=False)
    # OOS 구간·데이터 나이 — 같은 OOS 를 며칠짜리 데이터로 몇 번 셈했는지 기록에 남긴다.
    oos_from = int(d["ts"].min())
    oos_to = int(d["ts"].max())
    data_age = round((time.time() - oos_to) / 86400.0, 1)
    gated = mkst.setdefault("gated", {})
    seq = state.setdefault("id_seq", {})
    # 다중비교 추적 — 최근 30일 게이트 시험 수(값이 클수록 우연 통과가 늘어난다).
    trials = [float(t) for t in (state.setdefault("trials", {}).get(mk) or [])]
    trials = [t for t in trials if time.time() - t < 30 * 86400]
    rows = []
    promoted = []
    n_done = 0
    for cand in cands:
        if n_done >= MAX_GATE or time.time() > budget_deadline:
            break
        expr = cand.get("expr") or ""
        if not expr or expr in gated:
            continue
        try:
            tree = ast.literal_eval(cand["tree"])
        except Exception:
            gated[expr] = "bad_tree"
            continue
        fid = "SYM-%s-%03d" % (mk, int(seq.get(mk, 0)) + 1)
        # 같은 가족(상관 0.97↑)은 이미 본 시험이므로 건너뛴다.
        v = None
        try:
            with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
                raw = np.asarray(G.ev(tree, cols), np.float32)[fp_idx]
            v = np.argsort(np.argsort(raw, kind="stable"), kind="stable").astype(np.float32)
            cmax = 0.0
            for r in fp_rows:
                rv = np.asarray(r.get("r") or [], np.float32)
                if len(rv) == len(v) and np.std(rv) > 1e-9 and np.std(v) > 1e-9:
                    c = abs(float(np.corrcoef(v, rv)[0, 1]))
                    if c > cmax:
                        cmax = c
            if cmax > 0.97:
                gated[expr] = "dup_rank(%.2f)" % cmax
                continue
        except Exception:
            v = None
        trials.append(time.time())
        try:
            res = evaluate_on_pack(pk, cols, d, tree, cost, inv or {}, trials_30d=len(trials))
        except Exception as e:  # noqa: BLE001
            res = dict(error=f"{type(e).__name__}: {str(e)[:120]}", status="error")
        n_done += 1
        seq[mk] = int(seq.get(mk, 0)) + 1
        gated[expr] = res.get("status", "error")
        row = dict(id=fid, market=mk, dataset="1h", family="gp", stage="gate", mode="ts",
                   expr=expr, tree=cand.get("tree"), nodes=cand.get("nodes"),
                   design="H72h·TP+10% (1시간봉, 다음 봉 시가 진입, 손절 없음, 비용 차감)",
                   cost=cost, fit=cand.get("fit"), gen=cand.get("gen"),
                   p=dict((str(p), dict(n=(res.get("p", {}).get(str(p)) or {}).get("n"),
                                        mean=(res.get("p", {}).get(str(p)) or {}).get("mean"),
                                        ci_lo=(res.get("p", {}).get(str(p)) or {}).get("ci_lo"),
                                        ci_lo_adj=(res.get("p", {}).get(str(p)) or {}).get("ci_lo_adj"),
                                        ex5=(res.get("p", {}).get(str(p)) or {}).get("mean_ex_top5"),
                                        port=((res.get("p", {}).get(str(p)) or {}).get("portfolio") or {}).get("ret"),
                                        gates=(res.get("p", {}).get(str(p)) or {}).get("gates")))
                      for p in PS),
                   oos=res.get("p"), blocks=(res.get("p", {}).get("2") or {}).get("blocks"),
                   status=res.get("status"), pass_ps=res.get("pass_ps"), error=res.get("error"),
                   trials_30d=len(trials),
                   oos_window=dict(from_iso=str(np.datetime64(oos_from, "s")),
                                   to_iso=str(np.datetime64(oos_to, "s")), age_days=data_age),
                   trunc_diff=res.get("trunc_diff"), trunc_nan_mismatch=res.get("trunc_nan_mismatch"),
                   inv_feature=dict(PASS=(inv or {}).get("PASS"), max_rel_err=(inv or {}).get("max_rel_err"),
                                    symbols=(inv or {}).get("symbols_checked")),
                   source="P123-selfevolve", created=now_iso())
        rows.append(row)
        if v is not None and len(fp_rows) < 150:
            fp_rows.append(dict(expr=expr, r=[round(float(x), 4) for x in v]))
        if res.get("status") == "promoted":
            promoted.append(row)
    append_jsonl(ledger_path, rows)
    if promoted:
        append_jsonl(os.path.join(state_dir, "promoted.jsonl"), promoted)
    state.setdefault("trials", {})[mk] = trials[-3000:]
    try:
        jwrite(fp_path, fp)
    except Exception:
        pass
    # gated 사전 무한 증가 방지
    if len(gated) > 600:
        for k in list(gated.keys())[: len(gated) - 600]:
            del gated[k]
    return dict(n=len(rows), promoted=len(promoted), sec=round(time.time() - t0, 2),
                inv=("PASS" if (inv or {}).get("PASS") else "pending"),
                status={r["id"]: r["status"] for r in rows})


# ---------------------------------------------------------------- evolve
def evolve_round(mk, state_dir, soft_deadline, gen_cap=400):
    """개발표본 팩에서 세대를 이어 진행한다(체크포인트 이어받기)."""
    dp = os.path.join(state_dir, "cache", f"dev_{mk}.npz")
    if not os.path.exists(dp):
        return dict(gens=0, reason="dev_pack_missing")
    t0 = time.time()
    pk = np.load(dp)
    X, ex = pk["X"], pk["ex"]
    meta = json.loads(str(pk["meta"]))
    nfeat = X.shape[1]
    cols = [np.ascontiguousarray(X[:, i]) for i in range(nfeat)]
    ck_path = os.path.join(state_dir, f"gp_{mk}.json")
    ck = load_json(ck_path) or {}
    pack_id = f'{meta["built_at"]}:{meta["sample"]}'
    same_pack = ck.get("pack_id") == pack_id
    if ck.get("pop") and same_pack:
        try:
            pop = [ast.literal_eval(x) for x in ck["pop"]]
            fit = np.array(ck.get("fit") or [], float)
            if len(fit) != len(pop):
                fit = np.full(len(pop), -np.inf)
        except Exception:
            pop, fit = [], np.array([], float)
    else:
        pop, fit = [], np.array([], float)
    if not pop:
        rng0 = np.random.default_rng(1)
        pop = [G.simplify(G.random_tree(rng0, nfeat, 4)) for _ in range(POP)]
        fit = np.full(len(pop), -np.inf)
    gen0 = int(ck.get("gen", 0)) if same_pack else 0
    hall = list(ck.get("hall") or []) if same_pack else []
    rng = np.random.default_rng(1000 + gen0)
    cache = {}
    for i in range(len(pop)):
        if not np.isfinite(fit[i]):
            key = repr(pop[i])
            f = cache.get(key)
            if f is None:
                f = G.fitness(pop[i], cols, ex)[0]
                cache[key] = f
            fit[i] = f
    gens = 0
    hist = []
    while time.time() < soft_deadline and gens < gen_cap:
        gt = time.time()
        newfit = np.full(len(pop), -np.inf)
        for i in range(len(pop)):
            if np.isfinite(fit[i]):
                newfit[i] = fit[i]
                continue
            key = repr(pop[i])
            f = cache.get(key)
            if f is None:
                f = G.fitness(pop[i], cols, ex)[0]
                cache[key] = f
            newfit[i] = f
        fit = newfit
        order = np.argsort(-fit)
        pop = [pop[j] for j in order]
        fit = fit[order]
        hs = {h["expr"]: h for h in hall}
        for j in order[:30]:
            if not np.isfinite(fit[j]):
                continue
            e = G.to_str(pop[j], ["x%d" % k for k in range(nfeat)])
            if e not in hs or hs[e]["fit"] < fit[j]:
                hs[e] = dict(expr=e, tree=repr(pop[j]), fit=float(fit[j]),
                             gen=int(gen0 + gens + 1), nodes=int(G.nodes(pop[j])))
        hall = sorted(hs.values(), key=lambda h: -h["fit"])[:40]
        elite = pop[:8]
        ef = fit[:8]
        nxt = list(elite)
        nfit = list(ef)
        while len(nxt) < len(pop):
            if rng.random() < 0.05:
                nxt.append(G.simplify(G.random_tree(rng, nfeat, 4)))
                nfit.append(-np.inf)
                continue
            def pick():
                c = rng.integers(0, len(pop), 5)
                return int(c[np.argmax(fit[c])])
            t = pop[pick()]
            if rng.random() < 0.55:
                t = G.simplify(G.crossover(rng, t, pop[pick()], 4))
            if rng.random() < 0.40:
                t = G.simplify(G.mutate(rng, t, nfeat, 4))
            nxt.append(t)
            nfit.append(-np.inf)
        pop, fit = nxt, np.array(nfit, float)
        gens += 1
        hist.append(round(time.time() - gt, 3))
    if gens:
        # 마지막 세대의 개체는 다음 회차에서 다시 잰다(-inf 유지) — 오차 누적 방지
        pass
    gen_total = gen0 + gens
    out = dict(market=mk, gen=gen_total, gens=gens, runs=int(ck.get("runs", 0)) + 1,
               gen_life=int(ck.get("gen_life", 0)) + gens,
               pop=[repr(t) for t in pop], fit=[float(x) for x in fit], hall=hall,
               pack_id=pack_id, gen_sec=(round(float(np.median(hist)), 3) if hist else None),
               best=float(np.max(fit)) if len(fit) and np.isfinite(fit).any() else None,
               saved_at=int(time.time()), saved_iso=now_iso())
    jwrite(ck_path, out)
    return dict(gens=gens, gen_total=gen_total, gen_life=out["gen_life"], sec=round(time.time() - t0, 2),
                gen_sec=out["gen_sec"], best=out["best"], hall=hall)


def new_candidates(mk, state_dir, hall, mkst):
    """아직 채점하지 않은 명예의 전당 후보를 적합도 순으로 고른다."""
    gated = mkst.setdefault("gated", {})
    rec = []
    for h in sorted(hall or [], key=lambda x: -x.get("fit", -9e9)):
        e = h.get("expr") or ""
        if e and e not in gated and np.isfinite(h.get("fit", np.nan)) and h["fit"] > 0:
            rec.append(h)
    return rec


def record_candidates(mk, state, ledger_path, hall, mkst):
    """새 후보(개발구간 적합도만)를 원장에 남긴다. 회차당 MAX_NEW_ROWS 행."""
    seq = state.setdefault("id_seq", {})
    seen = mkst.setdefault("recorded", {})
    rows = []
    for h in sorted(hall or [], key=lambda x: -x.get("fit", -9e9)):
        if len(rows) >= MAX_NEW_ROWS:
            break
        e = h.get("expr") or ""
        if not e or e in seen:
            continue
        seq[mk] = int(seq.get(mk, 0)) + 1
        seen[e] = 1
        rows.append(dict(id="SYM-%s-%03d" % (mk, seq[mk]), market=mk, dataset="1h", family="gp",
                         stage="candidate", mode="ts", expr=e, tree=h.get("tree"),
                         nodes=h.get("nodes"), gen=h.get("gen"), fit=h.get("fit"),
                         design="H72h·TP+10% (1시간봉, 다음 봉 시가 진입, 손절 없음, 비용 차감)",
                         cost=COST[mk], p=None, oos=None, status="candidate",
                         source="P123-selfevolve", created=now_iso()))
    append_jsonl(ledger_path, rows)
    if len(seen) > 800:
        for k in list(seen.keys())[: len(seen) - 800]:
            del seen[k]
    return len(rows)


# ================================================================ v2 (다중시간대·레짐 결합)
BUILD_MIN_V2 = {"need_core": 9.5, "need_dev": 7.0, "need_gate": 7.5}


def _v2():
    import v2 as _m
    return _m


def v2_cache_stage(S, mk, V2=None):
    V2 = V2 or _v2()
    P = V2.paths(S, mk)
    if not os.path.exists(P["core"]) and not (os.path.exists(P["dev"]) and os.path.exists(P["gate"])):
        return "need_core"
    if not (os.path.exists(P["dev"]) and os.path.exists(P["filt"])):
        return "need_dev"
    if not os.path.exists(P["gate"]):
        return "need_gate"
    return "done"


def v2_new_candidates(hall, gated):
    rec = []
    for h in sorted(hall or [], key=lambda x: -x.get("fit", -9e9)):
        e = h.get("expr") or ""
        if e and e not in gated and np.isfinite(h.get("fit", np.nan)) and h["fit"] > 0:
            rec.append(h)
    return rec


def run_v2(mk, S, state, args, soft, info):
    V2 = _v2()
    mkst = state["mk"].setdefault(mk, {})
    v = state.setdefault("v2", {}).setdefault(mk, {})
    P = V2.paths(S, mk)
    src = os.path.join(R_P119, f"feat_{mk}.npz")
    try:
        src_m = int(os.stat(src).st_mtime)
    except Exception:
        src_m = 0
    if args.rebuild:
        for p in (P["core"], P["dev"], P["gate"], P["filt"]):
            try:
                os.remove(p)
            except Exception:
                pass
        v["src_mtime"] = None
    stage = v2_cache_stage(S, mk, V2)
    info["cache"] = stage
    need = (stage != "done") or int(v.get("src_mtime") or -1) != src_m
    if need and not args.evolve_only:
        need_sec = BUILD_MIN_V2.get(stage, 6.0)
        if (soft - time.time()) >= need_sec:
            b = V2.build_next(mk, S, soft, v.get("stage"))
            info["build"] = b
            stage = v2_cache_stage(S, mk, V2)
            if stage == "done":
                v["src_mtime"] = src_m
                v["built_at"] = int(time.time())
                v["stage"] = "done"
                info["cache"] = "built:done"
            else:
                v["stage"] = b.get("stage")
                info["cache"] = f"building:{b.get('stage')}"
        else:
            info["cache"] = f"stale({stage},budget)"

    if stage == "done" and not args.evolve_only and (soft - time.time()) > 2.5:
        inv_missing = not os.path.exists(os.path.join(S, f"inv2_{mk}.json"))
        if inv_missing and (soft - time.time()) < 6.5:
            info["gate"] = dict(n=0, promoted=0, reason="invariance_budget")
        else:
            g = v2_gate_round(mk, S, v, state, soft)
            info["gate"] = {k: g.get(k) for k in ("n", "promoted", "sec", "inv", "reason", "status")}
            if g.get("promoted"):
                state["promoted"] = int(state.get("promoted", 0)) + int(g["promoted"])
    if (not args.gate_only and time.time() < soft
            and os.path.exists(os.path.join(S, "cache", f"dev2_{mk}.npz"))):
        ev = V2.evolve(mk, S, soft)
        info.update(gens=ev.get("gens"), gen_total=ev.get("gen_total"),
                    gen_life=ev.get("gen_life"), gen_sec=ev.get("gen_sec"), best=ev.get("best"),
                    reason=ev.get("reason"), seeded=ev.get("seed"))
        if ev.get("hall"):
            info["ledger_new"] = record_candidates_v2(mk, S, state, v, ev["hall"])
    info["filters"] = len((V2.jload(P["filt"]) or {}).get("filters") or [])


def v2_gate_round(mk, S, v, state, soft):
    """명예의 전당 후보를 ① 필터∧수식 ② 전종목 수식으로 채점하고 승격을 기록"""
    V2 = _v2()
    t0 = time.time()
    gpk = V2.load_gate(mk, S)
    if gpk is None:
        return dict(n=0, reason="gate_pack_missing")
    filt = V2.jload(V2.paths(S, mk)["filt"]) or {}
    if not (filt.get("filters")):
        return dict(n=0, reason="no_filters")
    ck = V2.jload(V2.paths(S, mk)["gp"]) or {}
    hall = ck.get("hall") or []
    inv = V2.get_invariance(mk, S, soft)
    inv_ok = bool((inv or {}).get("PASS"))
    X = gpk["X"]
    cols = [np.ascontiguousarray(X[:, i]) for i in range(X.shape[1])]
    meta = json.loads(str(gpk["meta"]))
    cost = float(meta["cost"])
    fo = V2.filter_only_cached(mk, S, gpk, filt, cost, inv_ok)
    gated = v.setdefault("gated", {})
    seq = state.setdefault("id_seq", {})
    trials = [float(t) for t in (state.setdefault("trials", {}).get(mk) or [])]
    trials = [t for t in trials if time.time() - t < 30 * 86400]
    ledger_path = os.path.join(S, "ledger.jsonl")
    fp_path = os.path.join(S, f"fp_{mk}.json")
    fp = load_json(fp_path) or {}
    pack_id = meta.get("built_at", 0)
    if fp.get("pack_id") != pack_id:
        fp = dict(pack_id=pack_id, rows=[])
    fp_rows = fp.setdefault("rows", [])
    fp_idx = np.random.default_rng(12345).choice(len(gpk["ts"]), min(2000, len(gpk["ts"])), replace=False)
    rows, promoted, n_done = [], [], 0
    deadline = soft - 1.5
    ts = gpk["ts"]
    for cand in v2_new_candidates(hall, gated):
        if n_done >= MAX_GATE or time.time() > deadline:
            break
        expr = cand.get("expr") or ""
        if not expr or expr in gated:
            continue
        try:
            tree = ast.literal_eval(cand["tree"])
        except Exception:
            gated[expr] = "bad_tree"
            continue
        # 중복 수식(상관 0.97↑) 제거
        vv = None
        try:
            with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
                raw = np.asarray(G.ev(tree, cols), np.float32)[fp_idx]
            vv = np.argsort(np.argsort(raw, kind="stable"), kind="stable").astype(np.float32)
            cmax = 0.0
            for r in fp_rows:
                rv = np.asarray(r.get("r") or [], np.float32)
                if len(rv) == len(vv) and np.std(rv) > 1e-9 and np.std(vv) > 1e-9:
                    cmax = max(cmax, abs(float(np.corrcoef(vv, rv)[0, 1])))
            if cmax > 0.97:
                gated[expr] = "dup_rank(%.2f)" % cmax
                continue
        except Exception:
            vv = None
        trials.append(time.time())
        try:
            res = V2.evaluate(gpk, cols, tree, cost, inv_ok, filt, fo, trials_30d=len(trials))
        except Exception as e:  # noqa: BLE001
            res = dict(error=f"{type(e).__name__}: {str(e)[:120]}", status="error")
        n_done += 1
        seq[mk] = int(seq.get(mk, 0)) + 1
        fid = "SYM-%s-%03d" % (mk, int(seq.get(mk, 0)))
        gated[expr] = res.get("status", "error")
        # 승격 중복(같은 선택 집합) 판정 — 서로 다른 수식이 사실상 같은 규칙이면 1건만 승격한다.
        if res.get("status") == "promoted":
            sig = set(res.get("best_sel") or [])
            dup = None
            for s0 in v.setdefault("sigs", []):
                old = set(s0.get("idx") or [])
                if not sig or not old:
                    continue
                jac = len(sig & old) / max(len(sig | old), 1)
                if jac >= 0.7:
                    dup = (s0.get("id"), jac)
                    break
            if dup:
                res["status"] = "dup_promoted"
                res["dup_of"] = dup[0]
                res["jaccard"] = round(float(dup[1]), 4)
            else:
                v["sigs"].append(dict(id=fid, idx=sorted(sig), filter=res.get("best_filter"),
                                      q=res.get("best_q")))
        row = v2_row(mk, fid, cand, res, inv, len(trials), cost, filt, fo, meta)
        rows.append(row)
        if vv is not None and len(fp_rows) < 150:
            fp_rows.append(dict(expr=expr, r=[round(float(x), 4) for x in vv]))
        if res.get("status") == "promoted":
            promoted.append(row)
    append_jsonl(ledger_path, rows)
    if promoted:
        append_jsonl(os.path.join(S, "promoted.jsonl"), promoted)
    state.setdefault("trials", {})[mk] = trials[-3000:]
    try:
        jwrite(fp_path, fp)
    except Exception:
        pass
    if len(gated) > 600:
        for k in list(gated.keys())[: len(gated) - 600]:
            del gated[k]
    if len(v.get("sigs") or []) > 200:
        v["sigs"] = v["sigs"][-200:]
    return dict(n=len(rows), promoted=len(promoted), sec=round(time.time() - t0, 2),
                inv=("PASS" if inv_ok else "pending"), reason=None,
                status={r["id"]: r["status"] for r in rows})


def v2_row(mk, fid, cand, res, inv, trials_n, cost, filt, fo, meta):
    """v2 원장 행 — 필터 경로·전종목 경로·필터 단독 기준선을 함께 남긴다."""
    def clean(s, keys):
        return {k: (s or {}).get(k) for k in keys}
    fkeys = ("n", "mean", "ci_lo", "ci_hi", "win", "days", "mean_ex_top5", "pf",
             "portfolio", "blocks", "sel", "symbols")
    fp = []
    for x in res.get("filter_path") or []:
        s = x.get("stats") or {}
        fp.append(dict(filter=x.get("filter"), q=x.get("q"), conds=x.get("conds"),
                       **clean(s, fkeys), gates=s.get("gates"), pass_=s.get("pass"),
                       delta_vs_filter=s.get("delta_vs_filter"), beats_filter=s.get("beats_filter")))
    gp = {k: clean(v, fkeys + ("gates",)) for k, v in (res.get("global_path") or {}).items()}
    for k, v in (res.get("global_path") or {}).items():
        gp[k]["pass_"] = v.get("pass")
    best = None
    for x in fp:
        if x.get("mean") is None:
            continue
        key = (bool(x.get("pass_")), x.get("ci_lo") or -9)
        if best is None or key > best[0]:
            best = (key, x)
    fonly = {k: clean(s, ("n", "mean", "ci_lo", "mean_ex_top5", "days", "win", "pass"))
             for k, s in (fo or {}).items()}
    return dict(id=fid, market=mk, dataset="1h", family="gp", version=2, engine="v2",
                stage="gate", mode="ts-filter-cond", expr=cand.get("expr"), tree=cand.get("tree"),
                nodes=cand.get("nodes"), fit=cand.get("fit"), fit_global=cand.get("d_global"),
                fit_filter=cand.get("d_filt"), gen=cand.get("gen"),
                design="H72h·TP+10% (1시간봉, 다음 봉 시가 진입, 손절 없음, 비용 차감)",
                cost=cost, filters=[f.get("conds") for f in filt.get("filters") or []],
                filter_path=fp, global_path=gp, filter_only=fonly, best=best[1] if best else None,
                status=res.get("status"), promoted_path=res.get("promoted_path"),
                dup_of=res.get("dup_of"), jaccard=res.get("jaccard"),
                best_sel_n=len(res.get("best_sel") or []),
                filter_pass=res.get("filter_pass"), filter_pass_beats=res.get("filter_pass_beats"),
                global_pass=res.get("global_pass"), error=res.get("error"),
                trunc_diff=res.get("trunc_diff"), trunc_nan_mismatch=res.get("trunc_nan_mismatch"),
                inv_feature=dict(PASS=(inv or {}).get("PASS"), max_rel_err=(inv or {}).get("max_rel_err"),
                                 nan_mismatch=(inv or {}).get("nan_mismatch"),
                                 symbols=(inv or {}).get("symbols_checked")),
                trials_30d=trials_n,
                oos_window=dict(from_iso=str(np.datetime64(int(meta.get("cut", 0)), "s")),
                                to_iso=str(np.datetime64(int(meta.get("built_at", 0)), "s"))),
                n_filt=meta.get("n_filt"), source="P123v2-selfevolve", created=now_iso())


def record_candidates_v2(mk, S, state, v, hall):
    seq = state.setdefault("id_seq", {})
    seen = v.setdefault("recorded", {})
    ledger_path = os.path.join(S, "ledger.jsonl")
    rows = []
    for h in sorted(hall or [], key=lambda x: -x.get("fit", -9e9)):
        if len(rows) >= MAX_NEW_ROWS:
            break
        e = h.get("expr") or ""
        if not e or e in seen:
            continue
        seq[mk] = int(seq.get(mk, 0)) + 1
        seen[e] = 1
        rows.append(dict(id="SYM-%s-%03d" % (mk, seq[mk]), market=mk, dataset="1h", family="gp",
                         version=2, engine="v2", stage="candidate", mode="ts-filter-cond",
                         expr=e, tree=h.get("tree"), nodes=h.get("nodes"), gen=h.get("gen"),
                         fit=h.get("fit"), fit_global=h.get("d_global"), fit_filter=h.get("d_filt"),
                         design="H72h·TP+10% (1시간봉, 다음 봉 시가 진입, 손절 없음, 비용 차감)",
                         cost=COST[mk], p=None, oos=None, status="candidate",
                         source="P123v2-selfevolve", created=now_iso()))
    append_jsonl(ledger_path, rows)
    if len(seen) > 800:
        for k in list(seen.keys())[: len(seen) - 800]:
            del seen[k]
    return len(rows)


def _finalize(S, state, mk, info, t_start=None):
    info["ledger"] = count_lines(os.path.join(S, "ledger.jsonl"))
    info["promoted_rows"] = count_lines(os.path.join(S, "promoted.jsonl"))
    if t_start:
        info["sec"] = round(time.time() - t_start, 2)
    info.setdefault("at", now_iso())
    state["last"] = {k: info.get(k) for k in ("market", "round", "engine", "cache", "gens",
                                              "gen_total", "gate", "ledger", "sec", "error")}
    try:
        jwrite(os.path.join(S, "state.json"), state)
        jwrite(os.path.join(S, "last_round.json"), info)
    except Exception as e:  # noqa: BLE001
        info["error"] = (info.get("error") or "") + f" | state-save: {type(e).__name__}"
    print(json.dumps(info, ensure_ascii=False, default=float))


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True, help="쓰기 가능한 상태 폴더(예약 샌드박스의 state/p123)")
    ap.add_argument("--budget", type=float, default=12.0, help="이 실행에 쓸 벽시계 초")
    ap.add_argument("--market", default="auto", choices=("auto",) + MARKETS)
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--rebuild", action="store_true", help="캐시를 강제로 다시 만든다")
    ap.add_argument("--gate-only", action="store_true")
    ap.add_argument("--evolve-only", action="store_true")
    ap.add_argument("--sub", type=int, default=SUB)
    ap.add_argument("--engine", default="v2", choices=("v1", "v2"),
                    help="v2=다중시간대·레짐 결합(기본) / v1=기존 단일 1시간봉 GP")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    t0 = time.time()
    S = args.state.rstrip("/")
    os.makedirs(os.path.join(S, "cache"), exist_ok=True)
    seeded = seed_ledger(S)
    ledger_path = os.path.join(S, "ledger.jsonl")
    state_path = os.path.join(S, "state.json")
    state = load_json(state_path) or {}
    state["version"] = max(int(state.get("version") or 1), 2)
    state.setdefault("round", 0)
    state.setdefault("mk", {})
    state.setdefault("id_seq", ledger_id_seq(S))

    if args.status:
        out = {}
        for mk in MARKETS:
            st = state["mk"].get(mk, {})
            ck = load_json(os.path.join(S, f"gp_{mk}.json")) or {}
            ck2 = load_json(os.path.join(S, f"gp2_{mk}.json")) or {}
            ft = load_json(os.path.join(S, f"filt_{mk}.json")) or {}
            v2st = (state.get("v2") or {}).get(mk, {})
            out[mk] = dict(gen=ck.get("gen"), gen_life=ck.get("gen_life"), best=ck.get("best"),
                           built=st.get("built_at"),
                           gate_pack=os.path.exists(os.path.join(S, "cache", f"gate_{mk}.npz")),
                           gated=len(st.get("gated") or {}), recorded=len(st.get("recorded") or {}),
                           trials_30d=len((state.get("trials") or {}).get(mk) or []),
                           v2=dict(stage=v2_cache_stage(S, mk),
                                   gen=ck2.get("gen"), best=ck2.get("best"),
                                   filters=[f.get("conds") for f in ft.get("filters") or []],
                                   gated=len(v2st.get("gated") or {}),
                                   recorded=len(v2st.get("recorded") or {}),
                                   baseline=ck2.get("baseline")))
        out["ledger_rows"] = count_lines(ledger_path)
        out["promoted_rows"] = count_lines(os.path.join(S, "promoted.jsonl"))
        print(json.dumps(out, ensure_ascii=False, default=float, indent=1))
        return

    budget = max(2.0, float(args.budget))
    soft = t0 + max(budget - SAVE_RESERVE, 0.8)
    mk = args.market if args.market in MARKETS else MARKETS[state["round"] % 3]
    state["round"] = int(state["round"]) + 1
    mkst = state["mk"].setdefault(mk, {})
    info = dict(market=mk, round=state["round"], budget=round(budget, 1), engine=args.engine,
                seed_rows=bool(seeded), cache="none", gens=0, gen_total=None, gate=None,
                ledger=0, error=None)

    if args.engine == "v2":
        try:
            run_v2(mk, S, state, args, soft, info)
        except Exception as e:  # noqa: BLE001
            info["error"] = f"v2: {type(e).__name__}: {str(e)[:200]}"
        _finalize(S, state, mk, info, t0)
        return

    try:
        # ① 캐시 갱상 — 원천(npz)이 바뀌었을 때만 다시 만든다(예산 8초 이상일 때).
        built_at = float(mkst.get("built_at") or 0)
        dev_p = os.path.join(S, "cache", f"dev_{mk}.npz")
        gate_p = os.path.join(S, "cache", f"gate_{mk}.npz")
        src = os.path.join(R_P119, f"feat_{mk}.npz")
        try:
            src_m = int(os.stat(src).st_mtime)
        except Exception:
            src_m = 0
        src_changed = src_m != int(mkst.get("src_mtime") or -1)
        sub_changed = int(mkst.get("sub") or 0) != int(args.sub)
        stale_force = (time.time() - built_at) > 7 * 86400      # 안전 갱신
        need_build = bool(args.rebuild or not os.path.exists(dev_p) or not os.path.exists(gate_p)
                          or src_changed or sub_changed or stale_force)
        if need_build and (soft - time.time()) >= BUILD_MIN and int(mkst.get("build_skip", 0)) <= 0 \
                and not args.evolve_only:
            try:
                b = build_packs(mk, S, args.sub, soft)
                info["cache"] = "built" if b.get("ok") else "build-failed"
                info["build"] = b
                if b.get("ok"):
                    mkst["built_at"] = int(time.time())
                    mkst["cost"] = COST[mk]
                    mkst["src_mtime"] = src_m
                    mkst["sub"] = int(args.sub)
                    mkst["build_skip"] = 0
                else:
                    mkst["build_skip"] = 2
            except Exception as e:  # noqa: BLE001
                info["cache"] = "build-error"
                info["error"] = f"build: {type(e).__name__}: {str(e)[:160]}"
                mkst["build_skip"] = 3
        else:
            if need_build:
                mkst["build_skip"] = max(0, int(mkst.get("build_skip", 0)) - 1)
                info["cache"] = "stale(budget)"
            else:
                info["cache"] = "fresh"
        mkst["cost"] = float(mkst.get("cost") or COST[mk])

        # ② 승격 게이트 — 체크포인트의 명예의 전당에서 미채점 후보
        ck = load_json(os.path.join(S, f"gp_{mk}.json")) or {}
        hall = ck.get("hall") or []
        cands = new_candidates(mk, S, hall, mkst)
        if cands and not args.evolve_only:
            gate_deadline = soft - 2.0 if not args.gate_only else soft
            g = gate_round(mk, S, cands, gate_deadline, soft, mkst, state, ledger_path)
            info["gate"] = {k: g.get(k) for k in ("n", "promoted", "sec", "inv", "reason")}
            if g.get("status"):
                info["gate"]["ids"] = g["status"]
            if g.get("promoted"):
                state["promoted"] = int(state.get("promoted", 0)) + int(g["promoted"])

        # ③ 진화 — 남은 예산
        if not args.gate_only:
            ev = evolve_round(mk, S, soft)
            info.update(gens=ev.get("gens"), gen_total=ev.get("gen_total"), gen_life=ev.get("gen_life"),
                        gen_sec=ev.get("gen_sec"), best=ev.get("best"),
                        reason=ev.get("reason"))
            if ev.get("hall"):
                info["ledger_new"] = record_candidates(mk, state, ledger_path, ev["hall"], mkst)
    except Exception as e:  # noqa: BLE001
        info["error"] = f"{type(e).__name__}: {str(e)[:200]}"

    info["ledger"] = count_lines(ledger_path)
    info["promoted_rows"] = count_lines(os.path.join(S, "promoted.jsonl"))
    info["sec"] = round(time.time() - t0, 2)
    info["at"] = now_iso()
    state["last"] = {k: info.get(k) for k in ("market", "round", "engine", "cache", "gens",
                                              "gen_total", "gate", "ledger", "sec", "error")}
    state["mk"][mk] = mkst
    try:
        jwrite(state_path, state)
        jwrite(os.path.join(S, "last_round.json"), info)
    except Exception as e:  # noqa: BLE001
        info["error"] = (info.get("error") or "") + f" | state-save: {type(e).__name__}"
    print(json.dumps(info, ensure_ascii=False, default=float))


if __name__ == "__main__":
    main()
