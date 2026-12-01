#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101 core v2 — 데이터에서 '실제 상승 구간(rally)'을 먼저 뽑고, 그 직전 궤적과 청산 궤적을
데이터 분포에서 역추출한다. 전 과정 읽기 전용.

정의(가설이 아니라 가격 계열 자체에서 정의)
  · rally  : 5분 표본 종가 기준 zigzag(반전 확인 d%)에서 저점→고점 상승률 ≥ R% 인 구간.
              저점은 '그 시점에 살 수 있었던 지점', 고점은 '실제로 가격이 꺾인 지점'.
  · 진입   : 저점 + 5분 이후 첫 실제 봉 종가(수신·집행 지연). 10분 내 미체결이면 제외.
  · 청산   : 고정 보유 / 손절+트레일링 / 고점 대비 되돌림 — 모두 실제 봉 high·low 로만.
  · 대조군 : rally 저점·상승구간 밖의 5분 시점 표본(비폭등 시점).
"""
from __future__ import annotations

import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
P100 = os.path.join(os.path.dirname(HERE), ".p100")
COST = {"UP90": 0.1999, "UP": 0.1999, "UPL": 0.1999, "KR": 0.2999, "US": 0.1999}
HOR = {"UP90": 1440, "UP": 1440, "UPL": 1440, "KR": 1440, "US": 1440}   # 최대 관측 지평(분)

FEATS = ["r5", "r15", "r60", "r240", "vol60", "rng15", "rng_ratio", "pos_day",
         "dist_hi1440", "tv_accel", "tv_z", "up_ratio60", "ma_gap240", "rel_m60", "nbar60"]


def roll_max_end(x, w):
    """y[i] = max(x[i-w+1..i]) (1D)."""
    n = len(x)
    pad = (-n) % w
    xp = np.concatenate([np.full(pad, -np.inf), x]) if pad else x
    m = len(xp) // w
    b = xp.reshape(m, w)
    pref = np.maximum.accumulate(b, axis=1)
    suff = np.maximum.accumulate(b[:, ::-1], axis=1)[:, ::-1]
    prev = np.concatenate([np.full((m, 1), -np.inf), pref[:, :-1]], axis=1)[:, -1:]
    return np.maximum(suff, prev).ravel()[pad:]


def roll_min_end(x, w):
    return -roll_max_end(-x, w)


class Mkt:
    def __init__(self, mkt):
        self.mkt = mkt
        d = np.load(os.path.join(P100, f"grid_{mkt}.npz"), mmap_mode="r")
        self.d = d
        self.syms = [str(s) for s in d["symbols"]]
        self.nslot = int(d["nslot"])
        self.t0 = int(d["t0"])
        self.T = int(d["close"].shape[0])
        self.S = len(self.syms)
        days = d["days"].astype(np.int64)
        rep = np.repeat(days, self.nslot)
        tod = np.tile(np.arange(self.nslot, dtype=np.int64), len(days)) + self.t0
        self.cal = (rep * 1440 + tod).astype(np.int64)
        self.cost = COST[mkt]
        self.hor = HOR[mkt]
        self.days = days
        self.n_days = len(days)
        self.split_day = int(days[0] + round(self.n_days * 0.60))   # IS/OOS 경계(시간순)

    # ── 종목 1개 로드
    def sym(self, s):
        d = self.d
        return dict(close=np.asarray(d["close"][:, s], np.float64),
                    high=np.asarray(d["high"][:, s], np.float64),
                    low=np.asarray(d["low"][:, s], np.float64),
                    tv=np.asarray(d["tv"][:, s], np.float64),
                    keep=np.asarray(d["keep"][:, s]),
                    cal=self.cal)

    # ── 특징: 전 격자 시점에 대해 계산(그 시점 이하 데이터만)
    def feats(self, o, market_r=None):
        C, H, L, V, K, cal = o["close"], o["high"], o["low"], o["tv"], o["keep"], o["cal"]
        n = len(C)
        # ffill 최대 60분(그 이상 벌어지면 결측) — 벡터화
        pos_i = np.where(K, np.arange(n), -1)
        last = np.maximum.accumulate(pos_i)
        age = np.arange(n) - last
        ok = (last >= 0) & (age <= 60)
        Cf = np.where(ok, C[np.maximum(last, 0)], np.nan)
        F = {}
        for h, k in ((5, "r5"), (15, "r15"), (60, "r60"), (240, "r240")):
            F[k] = np.full(n, np.nan)
            F[k][h:] = (Cf[h:] / Cf[:-h] - 1.0) * 100.0
        r1 = np.full(n, np.nan)
        r1[1:] = (Cf[1:] / Cf[:-1] - 1.0) * 100.0
        r1 = np.where(K, r1, np.nan)
        Hn = np.where(K, H, np.nan)
        Ln = np.where(K, L, np.nan)
        Hf = np.where(np.isfinite(Hn), Hn, -np.inf)
        Lf = np.where(np.isfinite(Ln), Ln, np.inf)
        hi15 = roll_max_end(Hf, 15); lo15 = roll_min_end(Lf, 15)
        hi60 = roll_max_end(Hf, 60); lo60 = roll_min_end(Lf, 60)
        hi720 = roll_max_end(Hf, 720); lo720 = roll_min_end(Lf, 720)
        hi1440 = roll_max_end(Hf, 1440)
        F["rng15"] = (hi15 - lo15) / Cf * 100.0
        F["rng_ratio"] = ((hi60 - lo60) / Cf) / np.maximum((hi720 - lo720) / Cf, 1e-9)
        F["dist_hi1440"] = (Cf / hi1440 - 1.0) * 100.0
        # 당일 레인지 내 위치
        day = cal // 1440
        pos = np.full(n, np.nan)
        edges = np.flatnonzero(np.r_[True, day[1:] != day[:-1]])
        ends = np.r_[edges[1:], n]
        for a, b in zip(edges, ends):
            seg_h = np.where(np.isfinite(Hn[a:b]), Hn[a:b], -np.inf)
            seg_l = np.where(np.isfinite(Ln[a:b]), Ln[a:b], np.inf)
            rh = np.maximum.accumulate(seg_h)
            rl = np.minimum.accumulate(seg_l)
            with np.errstate(invalid="ignore"):
                pos[a:b] = np.where(np.isfinite(rh) & np.isfinite(rl),
                                    (Cf[a:b] - rl) / np.maximum(rh - rl, 1e-9) * 100.0, np.nan)
        F["pos_day"] = pos
        # 60분 실현변동성(1분 로그수익률 표준편차, %)
        sq = np.nan_to_num(np.where(K, r1, 0.0), nan=0.0) ** 2
        cnt = K.astype(np.float64)
        cs = np.concatenate([[0.0], np.cumsum(sq)])
        cc = np.concatenate([[0.0], np.cumsum(cnt)])
        F["vol60"] = np.full(n, np.nan)
        F["nbar60"] = np.full(n, np.nan)
        F["vol60"][60:] = np.sqrt((cs[61:] - cs[1:-60]) / np.maximum(cc[61:] - cc[1:-60], 1))
        F["nbar60"][60:] = cc[61:] - cc[1:-60]
        # 거래대금 가속·z
        vs = np.where(K, V, 0.0)
        cv = np.concatenate([[0.0], np.cumsum(vs)])
        t60 = np.full(n, np.nan); t720 = np.full(n, np.nan)
        t60[60:] = cv[61:] - cv[1:-60]
        t720[720:] = cv[721:] - cv[1:-720]
        F["tv_accel"] = t60 / np.maximum(t720 / 12.0, 1.0)
        F["tv_z"] = np.log1p(t60) - np.log1p(np.maximum(t720 / 24.0, 0.0))
        # 상승 분 비율
        up = np.where(K, (r1 > 0).astype(float), 0.0)
        cu = np.concatenate([[0.0], np.cumsum(up)])
        F["up_ratio60"] = np.full(n, np.nan)
        F["up_ratio60"][60:] = (cu[61:] - cu[1:-60]) / np.maximum(cc[61:] - cc[1:-60], 1)
        # 240분 이동평균 괴리
        csum = np.concatenate([[0.0], np.cumsum(np.where(K, Cf, 0.0))])
        nsum = np.concatenate([[0.0], np.cumsum(cnt)])
        m240 = np.full(n, np.nan)
        m240[240:] = (csum[241:] - csum[1:-240]) / np.maximum(nsum[241:] - nsum[1:-240], 1)
        F["ma_gap240"] = (Cf / m240 - 1.0) * 100.0
        if market_r is not None:
            F["rel_m60"] = F["r60"] - market_r
        else:
            F["rel_m60"] = np.full(n, np.nan)
        return {k: np.asarray(F[k], np.float64) for k in FEATS}

    # ── zigzag rally 추출 (5분 표본, 반전 확인 d)
    def rallies(self, o, d_pct=2.5, min_rise=3.0, step=5, min_bars=3):
        K, C, cal = o["keep"], o["close"], o["cal"]
        rows = np.flatnonzero(K)
        if len(rows) < 200:
            return []
        # 5분 표본: cal 기준 5분 격자에 가장 가까운 실제 봉
        r5 = rows[np.searchsorted(cal[rows], (cal[rows] // 5) * 5 + 0)]
        uniq = np.unique(r5)
        idx = uniq
        c = C[idx]
        n = len(idx)
        if n < 30:
            return []
        ext_i, ext_p = 0, c[0]
        direction = 0            # 1=상승중, -1=하락중
        legs = []
        low_i, low_p = 0, c[0]
        high_i, high_p = 0, c[0]
        for i in range(1, n):
            p = c[i]
            if direction >= 0:
                if p > high_p:
                    high_i, high_p = i, p
                if p <= high_p * (1 - d_pct / 100.0):
                    if high_i > low_i:
                        rise = (high_p / low_p - 1.0) * 100.0
                        legs.append((int(idx[low_i]), int(idx[high_i]), float(low_p), float(high_p),
                                     float(rise), int(idx[high_i] - idx[low_i])))
                    direction = -1
                    low_i, low_p = i, p
            else:
                if p < low_p:
                    low_i, low_p = i, p
                if p >= low_p * (1 + d_pct / 100.0):
                    direction = 1
                    high_i, high_p = i, p
        return [l for l in legs if l[4] >= min_rise]

    # ── 진입가: t+5분 이후 첫 실제 봉 (t+10분까지)
    def entry_at(self, o, t):
        K, C, cal = o["keep"], o["close"], o["cal"]
        tgt = cal[t] + 5
        j = int(np.searchsorted(cal, tgt, side="left"))
        if j >= len(cal) or not K[j]:
            j2 = np.flatnonzero(K[j:j + 6])
            if len(j2) == 0:
                return None
            j = j + int(j2[0])
        if cal[j] - cal[t] > 10:
            return None
        return j, float(C[j])

    # ── 보유 시뮬레이션 (실제 봉만 사용)
    def simulate(self, o, e_idx, policy, hor=None):
        """policy: dict(kind=..., ...) — fixed / sl / trail / sl_trail / tp_sl
        반환: 순수익 %p (비용 차감), 청산까지 경과분, 청산 사유"""
        K, C, H, L, cal = o["keep"], o["close"], o["high"], o["low"], o["cal"]
        hor = self.hor if hor is None else hor
        e = C[e_idx]
        t_end = cal[e_idx] + hor
        j1 = int(np.searchsorted(cal, t_end, side="right"))
        bars = np.flatnonzero(K[e_idx + 1:j1]) + e_idx + 1
        kind = policy["kind"]
        sl = policy.get("sl")
        tr = policy.get("trail")
        tp = policy.get("tp")
        fixed_h = policy.get("hold")
        if kind == "fixed":
            tgt = cal[e_idx] + fixed_h
            j = int(np.searchsorted(cal, tgt, side="left"))
            cand = np.flatnonzero(K[j:j1]) if j < j1 else np.array([], int)
            x_idx = (j + int(cand[0])) if len(cand) else (bars[-1] if len(bars) else e_idx)
            return (float(C[x_idx]) / e - 1.0) * 100.0 - self.cost, int(cal[x_idx] - cal[e_idx]), "fixed"
        peak = e
        for b in bars:
            h, l = H[b], L[b]
            if sl is not None and l <= e * (1 + sl / 100.0):
                # 같은 봉에서 트레일 터치도 가능 → 보수적으로 손절 우선
                lvl = e * (1 + sl / 100.0)
                return (lvl / e - 1.0) * 100.0 - self.cost, int(cal[b] - cal[e_idx]), "sl"
            if tp is not None and h >= e * (1 + tp / 100.0):
                lvl = e * (1 + tp / 100.0)
                return (lvl / e - 1.0) * 100.0 - self.cost, int(cal[b] - cal[e_idx]), "tp"
            if tr is not None and peak > e:
                lvl = peak * (1 - tr / 100.0)
                if lvl > e * (1 + sl / 100.0) if sl is not None else True:
                    if l <= lvl:
                        return (lvl / e - 1.0) * 100.0 - self.cost, int(cal[b] - cal[e_idx]), "trail"
            peak = max(peak, h)
        x_idx = bars[-1] if len(bars) else e_idx
        return (float(C[x_idx]) / e - 1.0) * 100.0 - self.cost, int(cal[x_idx] - cal[e_idx]), "horizon"


def bootstrap_ci(x, n=3000, seed=7):
    """일 블록 부트스트랩 대신 이 함수는 값 배열을 그대로 리샘플(일 블록은 호출부에서 구성)."""
    x = np.asarray(x, np.float64)
    x = x[np.isfinite(x)]
    if len(x) < 5:
        return np.nan, np.nan, np.nan
    rng = np.random.default_rng(seed)
    m = rng.choice(x, size=(n, len(x)), replace=True).mean(axis=1)
    return float(x.mean()), float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5))
