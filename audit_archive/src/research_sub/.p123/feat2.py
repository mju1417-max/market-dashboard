#!/usr/bin/env python3
"""P123v2 — 1시간봉 34피처 위에 **다중 시간대·시장 맥락 파생 피처**를 인과적으로 얹는다.

원칙
 - 모든 파생값은 t봉 종가까지의 값만 쓴다. 4h/48h/120h 모멘텀, 변동성 레짐,
   압축·확장, 지수 대비 상대강도, 유동성 레짐, 횡단면 폭(breadth), 시간대 위상.
 - 시장 횡단면 값(breadth)은 **같은 봉 시각 ts 안에서만** 집계한다(같은 날 늦은 봉 정보 누수 없음).
 - 절단 불변성: 종목 배열을 뒤에서 잘라 재계산해도 앞부분 값이 같아야 한다(봉 단위 인과성).

사용
  import feat2
  F2, names2 = feat2.extend(F, d)     # F: lib119 34피처, d: lib119/120 로드 dict
"""
import numpy as np

BASE_NAMES = [
    "r1", "r3", "r6", "r12", "r24", "r72",
    "vol24", "atr24", "rng24", "vr6_24", "vr24_120",
    "hh24", "hh120", "c_ma24", "c_ma120", "ma24_120", "pos24", "upfrac24",
    "d_ret1", "d_ret5", "d_ret20", "d_gap", "d_dd20", "d_hh60", "d_rs5", "d_liq20",
    "d_sq5_20", "d_up10",
    "idx_r24", "idx_r120", "idx_ma20_60", "idx_dd20", "idx_ma60",
    "tod",
]

EXTRA_NAMES = [
    "r4",           # 4시간 모멘텀
    "r48",          # 48시간 모멘텀
    "r120",         # 120시간(5거래일) 모멘텀
    "mtf_align",    # 6/12/24/72봉 모멘텀 방향 일치도 (-1~1)
    "accel",        # 단기(r12) - 장기(r24)/2 : 모멘텀 가속
    "volreg",       # vol24 / 120봉 평균 vol24 의 로그 : 변동성 레짐
    "squeeze",      # rng24 / 120봉 평균 rng24 : 레인지 압축·확장
    "rs24",         # r24 - idx_r24 : 지수 대비 1일 상대강도
    "rs_slope",     # rs24 - 12봉 전 rs24 : 상대강도 기울기
    "liq_z",        # log10(24봉 평균 거래대금) - 120봉 평균 : 유동성 레짐
    "pos120",       # (c - 120봉 최저) / (120봉 최고 - 최저)
    "trend_stack",  # c>ma24, c>ma120, ma24>ma120 개수(-1.5~1.5)
    "tod_sin",      # 시간대 위상
    "tod_cos",
    "dist_hh24",    # 직전 봉의 24봉 고점 대비 현재가 (돌파 신선도)
    "breadth24",    # 같은 ts에서 r24>0 인 종목 비율 (시장 폭)
    "breadth_z",    # breadth24 - 120 ts 평균
]
NAMES2 = BASE_NAMES + EXTRA_NAMES


def _rmean(a, n):
    """lib119 와 같은 규칙의 이동평균(NaN 허용)."""
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def _rmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def _rmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def _back(x, k):
    out = np.full(len(x), np.nan)
    if len(x) > k:
        out[k:] = x[:-k]
    return out


def extend(F, d, breadth=True):
    """F(34) 위에 EXTRA_NAMES 17개를 붙여 (F2, NAMES2) 를 돌려준다."""
    F = np.asarray(F, np.float32)
    n = F.shape[0]
    if F.shape[1] != len(BASE_NAMES):
        raise ValueError(f"unexpected base feature width {F.shape[1]}")
    c = np.asarray(d["c"], float)
    h = np.asarray(d["h"], float)
    l = np.asarray(d["l"], float)
    val = np.asarray(d.get("value", d.get("val")), float)
    ts = np.asarray(d["ts"], np.int64)
    sym = np.asarray(d["sym"], np.int32)
    E = np.full((n, len(EXTRA_NAMES)), np.nan, np.float32)
    FI = {k: i for i, k in enumerate(BASE_NAMES)}

    # ---- 시장 폭(breadth): 같은 ts 안에서만 집계 — 인과적
    if breadth:
        r24 = F[:, FI["r24"]]
        up = np.where(np.isfinite(r24), (r24 > 0).astype(np.float64), np.nan)
        o = np.argsort(ts, kind="stable")
        ks = ts[o]
        bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
        br = np.full(len(ts), np.nan, np.float32)
        for a, b in zip(bnd[:-1], bnd[1:]):
            v = up[o[a:b]]
            v = v[np.isfinite(v)]
            if len(v) >= 5:
                br[o[a:b]] = float(np.mean(v))
        # ts 축에서 120봉 평균(봉 시각 순서)
        brs = br[o]
        brz = np.full(len(brs), np.nan)
        m = _rmean(brs.astype(float), 120)
        with np.errstate(invalid="ignore"):
            brz = (brs - m).astype(np.float32)
        E[:, EXTRA_NAMES.index("breadth24")] = br
        tmp = np.full(len(br), np.nan, np.float32)
        tmp[o] = brz
        E[:, EXTRA_NAMES.index("breadth_z")] = tmp

    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    i_r4, i_r48, i_r120, i_align = (EXTRA_NAMES.index(k) for k in ("r4", "r48", "r120", "mtf_align"))
    i_acc, i_vreg, i_sq, i_rs24, i_rss = (EXTRA_NAMES.index(k) for k in ("accel", "volreg", "squeeze", "rs24", "rs_slope"))
    i_liqz, i_pos120, i_stack = (EXTRA_NAMES.index(k) for k in ("liq_z", "pos120", "trend_stack"))
    i_tsin, i_tcos, i_dhh = (EXTRA_NAMES.index(k) for k in ("tod_sin", "tod_cos", "dist_hh24"))

    for a, b in zip(starts, ends):
        m = b - a
        if m < 30:
            continue
        cc, hh, ll, vv, tt = c[a:b], h[a:b], l[a:b], val[a:b], ts[a:b]
        with np.errstate(divide="ignore", invalid="ignore"):
            for k, col in ((4, i_r4), (48, i_r48), (120, i_r120)):
                x = np.full(m, np.nan)
                if m > k:
                    x[k:] = cc[k:] / cc[:-k] - 1
                E[a:b, col] = x
            # 다중 시간대 방향 일치도
            sg = np.zeros(m, float)
            cnt = np.zeros(m, float)
            for k in ("r6", "r12", "r24", "r72"):
                x = F[a:b, FI[k]].astype(float)
                ok = np.isfinite(x)
                sg[ok] += np.sign(x[ok])
                cnt[ok] += 1
            E[a:b, i_align] = np.where(cnt > 0, sg / np.maximum(cnt, 1), np.nan)
            # 모멘텀 가속
            E[a:b, i_acc] = F[a:b, FI["r12"]] - 0.5 * F[a:b, FI["r24"]]
            # 변동성 레짐·압축
            v24 = F[a:b, FI["vol24"]].astype(float)
            with np.errstate(invalid="ignore", divide="ignore"):
                E[a:b, i_vreg] = np.log(np.maximum(v24, 1e-9) / np.maximum(_rmean(v24, 120), 1e-9))
                E[a:b, i_sq] = F[a:b, FI["rng24"]] / np.maximum(_rmean(F[a:b, FI["rng24"]].astype(float), 120), 1e-9)
            # 지수 대비 상대강도 + 기울기
            rs = F[a:b, FI["r24"]].astype(float) - F[a:b, FI["idx_r24"]].astype(float)
            E[a:b, i_rs24] = rs
            E[a:b, i_rss] = rs - _back(rs, 12)
            # 유동성 레짐(로그 거래대금 z)
            lq = np.log10(_rmean(vv, 24) + 1.0)
            E[a:b, i_liqz] = lq - _rmean(lq, 120)
            # 120봉 위치
            hi, lo = _rmax(hh, 120), _rmin(ll, 120)
            E[a:b, i_pos120] = (cc - lo) / np.maximum(hi - lo, 1e-12)
            # 추세 스택
            E[a:b, i_stack] = ((F[a:b, FI["c_ma24"]] > 0).astype(float)
                               + (F[a:b, FI["c_ma120"]] > 0).astype(float)
                               + (F[a:b, FI["ma24_120"]] > 0).astype(float) - 1.5)
            # 시간대 위상
            tod = (tt % 86400) / 86400.0
            E[a:b, i_tsin] = np.sin(2 * np.pi * tod).astype(np.float32)
            E[a:b, i_tcos] = np.cos(2 * np.pi * tod).astype(np.float32)
            # 직전 봉의 24봉 고점 대비(돌파 신선도)
            prev_max = np.full(m, np.nan)
            if m > 24:
                prev_max[1:] = _rmax(hh, 24)[:-1]
            E[a:b, i_dhh] = cc / prev_max - 1
    return np.ascontiguousarray(E), list(EXTRA_NAMES)


def append(F, d):
    E, names = extend(F, d)
    return np.ascontiguousarray(np.hstack([np.asarray(F, np.float32), E])), list(BASE_NAMES) + names
