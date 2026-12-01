#!/usr/bin/env python3
"""P123 공용 라이브러리 — 기호 회귀 공식의 3시장 1시간봉 스윙 검증.

재사용(읽기전용)
 - P119 lib119: 1h 특징 34개 정의·exact 체결 재생
 - P120 lib120: 로드·분할·체결필터·손익 라벨·통계·5슬롯 FIFO
 - P120 eval120: 일별 횡단면 순위·hourly 평가·게이트 요약
"""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p119")
sys.path.insert(0, "<WORKSPACE>/research/.p120")
import lib119 as L19  # noqa: E402
import lib120 as P   # noqa: E402
import eval120 as E  # noqa: E402

BASE = "<WORKSPACE>/research/.p123/"
MARKETS = ("KR", "US", "UP")
DESIGN = (72, 0.10)                     # 주 설계: 72시간·TP+10% (P120/P121 라벨과 동일)
PLATEAU = [(48, 0.05), (72, 0.05), (48, 0.10)]
PS = (1, 2, 5)
CHUNK = 250_000


def prep(mk):
    """시장 1개 로드 + 기본 마스크 + 체결필터 + 설계 손익. (기존 DB는 mode=ro로만 읽는다.)"""
    d = P.load_hourly(mk)
    d["feats"] = list(d["feats"])
    F = d["F"]
    base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
    # 정렬 가드 — 체결필터용 거래량은 DB 에서 따로 읽는다. `bars.db` 에 새 봉이 먼저 들어가고
    # feat npz 는 아직 예전일 때(일일 최신화의 수십 초 창) 두 길이가 어긋나면 fill 이 한 칸씩 밀린다.
    # 그린 캐시는 조용히 틀린 판정을 내므로, 어긋나면 여기서 멈춰 이번 캐시를 만들지 않는다(다음 회차 재시도).
    vol = P.hourly_volume(mk)
    if len(vol) != len(d["c"]):
        raise RuntimeError(f"volume/feature misalign: vol={len(vol)} npz={len(d['c'])} (P119 정신화 중)")
    fill = P.fill_ok_hourly(d, vol, base)
    nets = {}
    for (H, TP) in [DESIGN] + PLATEAU:
        pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
        nets[(H, TP)] = dict(pay=pay, hit=hit, ok=ok)
    sp = P.split_hourly(d["ts"])
    day = (d["ts"] // 86400).astype(np.int32)
    return dict(mk=mk, d=d, base=base, fill=fill, nets=nets, cost=P.COST[mk], split=sp, day=day)


def std_fit(F, rows, nmax=60000, seed=3):
    """개발 구간 표본에서 중앙값·IQR 고정(전체 데이터 통계 금지)."""
    rng = np.random.default_rng(seed)
    r = rows if len(rows) <= nmax else rng.choice(rows, nmax, replace=False)
    sub = F[r]
    med = np.nanmedian(sub, axis=0)
    iqr = np.nanpercentile(sub, 75, axis=0) - np.nanpercentile(sub, 25, axis=0)
    iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
    med = np.where(np.isfinite(med), med, 0.0)
    return med.astype(np.float32), iqr.astype(np.float32)


def transform(F, med, iqr, a, b):
    x = (F[a:b].astype(np.float32) - med) / iqr
    x = np.nan_to_num(x, nan=0.0, posinf=8.0, neginf=-8.0)
    return np.clip(x, -8.0, 8.0, out=x)


def score_all(F, med, iqr, tree, ev, chunk=CHUNK):
    """전 구간 수식 출력. 표준화는 개발구간 값으로 고정한 뒤 청크 단위(메모리 보호)."""
    n = F.shape[0]
    out = np.empty(n, np.float32)
    for a in range(0, n, chunk):
        b = min(a + chunk, n)
        X = transform(F, med, iqr, a, b)
        cols = [X[:, i] for i in range(X.shape[1])]
        s = ev(tree, cols)
        if np.isscalar(s):
            out[a:b] = np.float32(s)
        else:
            out[a:b] = np.asarray(s, np.float32)
    return out


def rank_all(sc, day, valid):
    return E.rank_pct(sc, day, valid)


def rank_ts(sc, ts, valid, min_n=5):
    """같은 봉 시각(ts) 안에서만 횡단면 순위(0~1). 같은 날 늦은 봉의 미래 정보가 새지 않는다."""
    out = np.full(len(sc), np.nan, np.float32)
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


def select_mask(rank, p, base, fill):
    return base & fill & np.isfinite(rank) & (rank >= 1.0 - p / 100.0)


def eval_sel(ctx, mask, H, TP):
    return E.eval_hourly(ctx["d"], mask, H, TP, ctx["cost"])


def summary(ctx, r, key=None):
    if key is None:
        key = np.nan_to_num(ctx["d"]["F"][:, ctx["d"]["feats"].index("d_liq20")], nan=0.0)
    return E.gate_summary("hourly", ctx["d"], r, key)


def part_net(r, ctx, part):
    """구간 필터: dev1 / dev2 / dev / oos."""
    sp, day = ctx["split"], r["day"]
    if part == "dev1":
        m = day < sp["mid"] // 86400
    elif part == "dev2":
        m = (day >= sp["mid"] // 86400) & (day < sp["cut"] // 86400)
    elif part == "dev":
        m = day < sp["cut"] // 86400
    else:
        m = day >= sp["cut"] // 86400
    return {k: (v[m] if isinstance(v, np.ndarray) and len(v) == len(r["net"]) else v) for k, v in r.items()}


def blocks(r, nblk=3):
    """OOS 진입일을 시간순 nblk개로 나눠 블록별 통계(연속 시간 블록)."""
    if len(r["net"]) == 0:
        return []
    d = r["day"]
    qs = np.quantile(d, np.linspace(0, 1, nblk + 1))
    out = []
    for k in range(nblk):
        lo, hi = qs[k], qs[k + 1]
        m = (d >= lop(lo, k)) & (d <= hi)
        sub = {kk: (v[m] if isinstance(v, np.ndarray) and len(v) == len(r["net"]) else v)
               for kk, v in r.items()}
        s = P.summ(sub["net"], sub["day"])
        s["block"] = k
        s["day_from"] = str(np.datetime64(int(lop(lo, k)), "D"))
        s["day_to"] = str(np.datetime64(int(hi), "D"))
        out.append(s)
    return out


def lop(lo, k):
    # 경계일 겹침 방지: 이전 블록 끝일은 다음 블록에서 제외
    return int(np.floor(lo)) if k == 0 else int(np.floor(lo)) + 1


def gates(s, inv_pass=True):
    g = dict(G1=bool(s.get("n", 0) > 0 and (s.get("mean") or -1) > 0),
             G2=bool(s.get("n", 0) > 5 and s.get("ci_lo") is not None and s["ci_lo"] > 0),
             G3=bool(s.get("mean_ex_top5") is not None and s["mean_ex_top5"] > 0),
             G4=bool((s.get("portfolio") or {}).get("ret", -1) > 0),
             G5=bool(inv_pass))
    return g


def jwrite(path, obj):
    json.dump(obj, open(path, "w"), ensure_ascii=False, indent=1, default=float)
