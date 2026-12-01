#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/panel39_common.py — 39차 연구 공통 패널(읽기 전용 1분봉 → 5분 판단격자 패널).

무엇을 하나
  · 3시장 pre-DEV 동결 유니버스(150종목) 1분봉에서 **5분 격자 판단행**을 만든다.
    판단행 조건: 60분 이전까지 1분 연속(ts[i]-ts[i-60]==3600) · 정규세션(UP은 24h) · 유동/가격 하한.
  · 기존 18특징(f0~f17, `online_evaluator.compute_feats` 그대로) + 신규 N1~N9 후보특징을 계산한다.
    모든 특징은 i 시점까지의 값만 쓴다(미래정보 0).
  · 라벨은 **사전선행(pre-onset)**: i 이후 60분 안에 독립 급등 사건이 '시작'하고, i가 진행 중 급등창
    안에 있지 않은 행. lead_min = 사건 시작까지 분. 겹침 병합 사건 정의는 38차 감사와 동일.
  · 사건 MFE·순손익을 H=60/120/240분 × 진입지연 0/5분으로 미리 계산한다(TP +5%/SL −3%/시간청산).
  · 데이터 프레임은 31차 predev와 같은 컷오프(2026-11-20T22:31 KST)로 동결한다(이후 봉 미사용).

경계
  · 운영 DB는 `mode=ro` 로만 읽는다. 쓰기는 캐시(.p39/panel_{market}.npz) 하나.
  · 여기서 만든 패널은 연구 기록이며 실거래·승격에 쓰지 않는다.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import online_evaluator as OE                      # noqa: E402  특징 정의 단일 출처
from market_common import FEATURE_NAMES, FEE, SessionCalendar, binom_sf   # noqa: E402
from market_adapters import ADAPTERS               # noqa: E402

PANEL_VERSION = "p39/1.0.0"
CACHE = RES / ".p39"
KST = dt.timezone(dt.timedelta(hours=9))

# 데이터 프레임: 31차 predev(2026-11-21 03:55 생성)와 동일하게 동결
FRAME = {
    "UP": dict(until_epoch=1795181507, days=["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-14",
                                             "2026-11-15", "2026-11-16", "2026-11-17", "2026-11-18",
                                             "2026-11-19", "2026-11-20"],
               split=dict(dev=["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-14", "2026-11-15", "2026-11-16"],
                          val=["2026-11-17", "2026-11-18"],
                          oos=["2026-11-19", "2026-11-20"])),
    "KR": dict(until_epoch=1795181490, days=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
                                             "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19",
                                             "2026-11-20"],
               split=dict(dev=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16"],
                          val=["2026-11-17", "2026-11-18"],
                          oos=["2026-11-19", "2026-11-20"])),
    "US": dict(until_epoch=1795181551, days=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
                                             "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19"],
               split=dict(dev=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13"],
                          val=["2026-11-16", "2026-11-17"],
                          oos=["2026-11-18", "2026-11-19"])),
}
THR = 0.05                 # 사건 정의: +5%
EV_H = 60                  # 사건 관측 지평(분)
HORIZONS = (60, 120, 240)  # 순손익 측정 지평
DELAYS = (0, 5)            # 진입 지연(분)
TP, SL = 0.05, 0.03

NFEAT_NAMES = ["n1_atr_ratio", "n1_atr_expand", "n2_price_per_turnover", "n3_tv_persist",
               "n4_tv_accel", "n5_compress_frac", "n6_trend_pos", "n6_trend_align",
               "n7_breadth30", "n7_breadth_delta", "n8_open30", "n8_close30",
               "n9_log_tv60", "n9_amihud", "h3_clv_w15", "h3_clv_sum5"]


# ───────────────────────────────────────────────── 데이터
def universe(market: str) -> dict:
    p = RES / "reports" / f"universe_predev_{market}_150_20261121.json"
    return json.loads(p.read_text(encoding="utf-8"))


def _connect(p) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("PRAGMA busy_timeout=20000")
    return c


def _session_end(ts, sess, day, max_gap):
    n = len(ts)
    end = np.full(n, n, dtype=np.int64)
    brk = np.where((np.diff(ts) > max_gap) | (sess[1:] != sess[:-1]) | (day[1:] != day[:-1]))[0]
    starts = np.concatenate([[0], brk + 1])
    ends = np.concatenate([brk + 1, [n]])
    for s, e in zip(starts, ends):
        end[s:e] = e
    return end


# ───────────────────────────────────────────────── 사건(38차 정의 그대로)
def symbol_events(ts: np.ndarray, h: np.ndarray, c: np.ndarray, thr: float = THR,
                  H: int = EV_H) -> list[tuple[int, int]]:
    """(시작인덱스, 마지막후보인덱스) 독립 사건 목록. 전방 H분 고가 ≥ 종가×(1+thr), 겹침 병합."""
    n = len(ts)
    if n < H + 2:
        return []
    sw = np.lib.stride_tricks.sliding_window_view(h, H + 1)      # sw[i]=h[i..i+H]
    fwd = sw[1:, 1:].max(axis=1)                                  # t=0..n-H-1
    ok = (ts[H:] - ts[:-H]) == H * 60                              # t+H 가 정확히 H분 뒤
    hit = ok[: len(fwd)] & (fwd >= c[: len(fwd)] * (1.0 + thr))
    idx = np.flatnonzero(hit)
    if len(idx) == 0:
        return []
    out, start, prev = [], idx[0], idx[0]
    for i in idx[1:]:
        if ts[i] - ts[prev] <= H * 60:
            prev = i
            continue
        out.append((int(start), int(prev)))
        start = prev = i
    out.append((int(start), int(prev)))
    return out


# ───────────────────────────────────────────────── N1~N9 (모두 i 시점까지)
def _atr(prev_c, h, l, i, w):
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    cs = np.concatenate([[0.0], np.cumsum(tr)])
    a = np.maximum(i - w + 1, 0)
    return (cs[i + 1] - cs[a]) / np.maximum(i + 1 - a, 1)


def n_features(mkt, ts, o, h, l, c, v, tv, i, compress_thr=0.7):
    """N1~N9 후보 특징. 반환 (행렬, 이름, 진단dict). 미래값 미사용."""
    i = np.asarray(i, dtype=np.int64)
    prev_c = np.concatenate([[c[0]], c[:-1]])
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    cs_tr = np.concatenate([[0.0], np.cumsum(tr)])
    pv = np.concatenate([[0.0], np.cumsum(tv)])

    def atr_k(k, shift=0):
        j = i - shift
        a = np.maximum(j - k + 1, 0)
        return (cs_tr[j + 1] - cs_tr[a]) / np.maximum(j + 1 - a, 1)

    atr5, atr60 = atr_k(5), atr_k(60)
    atr5_prev = atr_k(5, 5)
    n1_ratio = atr5 / np.maximum(atr60, 1e-12)
    n1_expand = atr5 / np.maximum(atr5_prev, 1e-12)

    def tv5(shift=0):
        j = i - shift
        return pv[j + 1] - pv[np.maximum(j - 4, 0)]

    tv5_0, tv5_5, tv5_10, tv5_15 = tv5(0), tv5(5), tv5(10), tv5(15)
    tv5_hist = np.stack([tv5(5 * k) for k in range(1, 13)], 1)      # 이전 12개 5분 블록
    med = np.median(tv5_hist, axis=1)
    vol_ratio = tv5_0 / np.maximum(med, 1e-9)
    ret5 = c[i] / np.maximum(c[i - 5], 1e-12) - 1.0
    n2 = np.abs(ret5) * 100.0 / np.maximum(vol_ratio, 0.1)

    n3 = ((tv5_0 > tv5_5).astype(int) + (tv5_5 > tv5_10).astype(int) + (tv5_10 > tv5_15).astype(int))

    n4 = (np.log1p(tv5_0) - 2.0 * np.log1p(tv5_5) + np.log1p(tv5_10))

    # N5: 최근 60분(12개 5분점) 안에서 가격압축(atr5/atr60 ≤ q) 비율 + 압축 에피소드 수
    cmp_hist = np.stack([atr_k(5, 5 * k) / np.maximum(atr_k(60, 5 * k), 1e-12) for k in range(0, 12)], 1)
    # 압축 = 단기(5분) 변동성이 60분 변동성의 70% 이하 — 절대 기준(데이터 분위 아님, 사전 등록)
    is_c = cmp_hist <= compress_thr
    n5_frac = is_c.mean(1)

    # N6: 5/15/30/60/120/240분 수익률 부호 정렬 (연속성 없으면 제외)
    signs = []
    for k in (5, 15, 30, 60, 120, 240):
        j = i - k
        ok = (j >= 0) & ((ts[i] - ts[np.maximum(j, 0)]) == 60 * k)
        r = c[i] / np.maximum(c[np.maximum(j, 0)], 1e-12) - 1.0
        signs.append(np.where(ok, np.sign(r), 0.0))
    S = np.stack(signs, 1)
    avail = np.maximum((S != 0).sum(1), 1)
    n6_pos = (S > 0).sum(1)
    n6_align = np.abs(S.sum(1)) / avail

    # N8: 세션 시각
    cal = SessionCalendar(mkt)
    tod, _ = cal._local(ts[i])
    if mkt == "US":
        open_min, close_min = 570, 960
    elif mkt == "KR":
        open_min, close_min = 540, 930
    else:
        open_min, close_min = 0, 1440
    n8_open30 = ((tod >= open_min) & (tod < open_min + 30)).astype(float)
    n8_close30 = ((tod > close_min - 30) & (tod <= close_min)).astype(float)

    # N9: 유동성·추정 슬리피지(Amihud 근사) — 미래값 아님, 과거 60분 평균
    r1 = np.zeros(len(c))
    r1[1:] = np.diff(np.log(np.maximum(c, 1e-12)))
    cs_absr = np.concatenate([[0.0], np.cumsum(np.abs(r1))])
    a60 = np.maximum(i - 59, 0)
    n9_log_tv60 = np.log1p(pv[i + 1] - pv[a60])
    n9_amihud = (cs_absr[i + 1] - cs_absr[a60]) / np.maximum(pv[i + 1] - pv[a60], 1e-9) * 1e9

    # H3 매수압력 대리지표: CLV=((C-L)-(H-C))/(H-L), 거래대금 가중 15분 누적
    rng_ = np.maximum(h - l, 1e-12)
    clv = ((c - l) - (h - c)) / rng_
    i15 = np.stack([i - k for k in range(0, 15)], 1)
    tv15 = tv[np.clip(i15, 0, None)]
    w = np.maximum(tv15, 0)
    clv_w15 = (clv[np.clip(i15, 0, None)] * w).sum(1) / np.maximum(w.sum(1), 1e-9)
    i5 = np.stack([i - k for k in range(0, 5)], 1)
    clv_sum5 = clv[np.clip(i5, 0, None)].sum(1)
    M = np.stack([n1_ratio, n1_expand, n2, n3.astype(float), n4, n5_frac, n6_pos.astype(float),
                  n6_align, np.full(len(i), np.nan), np.full(len(i), np.nan),      # N7은 교차단면 후 채움
                  n8_open30, n8_close30, n9_log_tv60, n9_amihud, clv_w15, clv_sum5], 1).astype(np.float32)
    return M, NFEAT_NAMES, dict(compress_threshold_absolute=float(compress_thr))


# ───────────────────────────────────────────────── 전방 지평 통계
def _fwd_stats(ts, h, l, c, rows, block_end, H, delay, fee, tp=TP, sl=SL):
    """행별 전방 H분 성과. 진입 = c[i+1+delay], TP/SL/시간청산. (fmax, mfe_entry, net, code)"""
    k = len(rows)
    fmax = np.full(k, np.nan, np.float32)
    mfe = np.full(k, np.nan, np.float32)
    mae = np.full(k, np.nan, np.float32)
    net = np.full(k, np.nan, np.float32)
    code = np.full(k, "", dtype=object)
    be = block_end[rows]
    ent_i = rows + 1 + delay
    valid = (ent_i < be) & (rows + H < be)
    if not valid.any():
        return fmax, mfe, mae, net, code
    r = rows[valid]
    e = c[r + 1 + delay]
    off = np.arange(1 + delay, H + 1)
    hi = h[r[:, None] + off]
    lo = l[r[:, None] + off]
    fmax[valid] = (hi.max(1) / c[r] - 1.0).astype(np.float32)
    mfe[valid] = (hi.max(1) / e - 1.0).astype(np.float32)
    mae[valid] = (lo.min(1) / e - 1.0).astype(np.float32)
    hit_tp = hi >= (e * (1 + tp))[:, None]
    hit_sl = lo <= (e * (1 - sl))[:, None]
    itp = np.where(hit_tp.any(1), hit_tp.argmax(1), 10 ** 6)
    isl = np.where(hit_sl.any(1), hit_sl.argmax(1), 10 ** 6)
    g = np.where(itp < isl, tp, np.where(isl < 10 ** 6, -sl, c[r + H] / e - 1.0))
    cd = np.where(itp < isl, "tp", np.where(isl < 10 ** 6, "sl", "time"))
    net[valid] = (g * 100.0 - fee * 100.0).astype(np.float32)
    code[valid] = cd
    return fmax, mfe, mae, net, code


# ───────────────────────────────────────────────── 패널 빌드
def build_panel(market: str, verbose: bool = True) -> dict:
    fr = FRAME[market]
    days, until = fr["days"], fr["until_epoch"]
    uni = universe(market)
    syms = list(uni["symbols"])
    adapter = ADAPTERS[market]()
    cal = SessionCalendar(market)
    keep_sess = "24h" if market == "UP" else "reg"
    max_gap = 120 if market == "UP" else 180
    t0 = time.time()
    bars = adapter.load_bars(syms, days)
    if verbose:
        print(f"  [{market}] load {len(bars)} symbols {time.time()-t0:.1f}s", flush=True)

    cols = {k: [] for k in ("ts", "sym", "day", "tod", "price", "lead_min", "ev_start",
                            "lab", "lab60", "lab15", "lead15", "hot15", "censored", "censored60")}
    feats_l, nfeat_l = [], []
    fwd = {f"fmax{H}": [] for H in HORIZONS}
    fwd.update({f"mfe{H}": [] for H in HORIZONS})
    fwd.update({f"net{H}_d{d}": [] for H in HORIZONS for d in DELAYS})
    fwd.update({f"code{H}_d{d}": [] for H in HORIZONS for d in DELAYS})
    sysmap, names = {}, []
    diag = {}
    day_bars = {}                                            # 유니버스 일별 봉 수(데이터 품질 판정)
    for sym, a in bars.items():
        ts, o, h, l, c, v, tv = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"]
        if len(ts) < 121:
            continue
        if ts.max() > until:                                    # 프레임 컷오프 준수
            m = ts <= until
            ts, o, h, l, c, v, tv = ts[m], o[m], h[m], l[m], c[m], v[m], tv[m]
            if len(ts) < 121:
                continue
        sess = cal.session_of(ts)
        day = cal.day_key(ts)
        for d in day:
            day_bars[str(d)] = day_bars.get(str(d), 0) + 1
        blk = _session_end(ts, sess, day, max_gap)
        grid = np.arange(len(ts))
        # 60분 연속 이력 + 5분 격자 + 세션 + 가격/유동 하한
        cont = np.zeros(len(ts), dtype=bool)
        cont[60:] = (ts[60:] - ts[:-60]) == 3600
        mask = cont & ((ts % 300) == 0) & (sess == keep_sess)
        r1 = np.zeros(len(ts))
        r1[1:] = np.abs(np.diff(np.log(np.maximum(c, 1e-12))))
        mask &= r1 <= 0.25
        vz = (v == 0).astype(np.int8)
        cz = np.concatenate([[0], np.cumsum(vz)])
        lo10 = np.maximum(grid - 9, 0)
        mask &= (cz[grid + 1] - cz[lo10]) <= 2
        pv = np.concatenate([[0.0], np.cumsum(tv)])
        a60 = np.maximum(grid - 59, 0)
        to60 = pv[grid + 1] - pv[a60]
        mask &= c >= adapter.price_floor
        mask &= to60 >= adapter.turnover_floor
        if market == "KR":                                      # 가격제한폭 근접 봉 제외(근사)
            dint, _ = OE.day_tod("KR", ts)
            starts = np.where(np.concatenate([[True], dint[1:] != dint[:-1]]))[0]
            dsys = starts[np.searchsorted(starts, grid, "right") - 1]
            mask &= np.abs(c / np.maximum(c[dsys], 1e-12) - 1.0) <= 0.29
        idx = grid[mask]
        if len(idx) == 0:
            continue
        F, _ = OE.compute_feats(market, ts, o, h, l, c, v, tv, idx)
        N, _, nd = n_features(market, ts, o, h, l, c, v, tv, idx)
        diag.setdefault("n_meta", nd)
        ev = symbol_events(ts, h, c)
        # 실제 상승 개시(mv): 직전 15봉 최저 종가보다 +2% 위로 처음 돌파한 분
        sw15 = np.lib.stride_tricks.sliding_window_view(c, 16)
        prior_min = sw15[:-1, :15].min(1)                      # i=16..n-1 의 직전 15봉 최저
        mv_cand = np.zeros(len(ts), dtype=bool)
        mv_cand[16:] = c[16:] >= prior_min * 1.02
        evs = np.array([ts[s] for s, _ in ev], dtype=np.int64) if ev else np.zeros(0, np.int64)
        evends = np.array([ts[e] for _, e in ev], dtype=np.int64) if ev else np.zeros(0, np.int64)

        # 상승 개시 시각 목록(사건별 1개)
        mvs = []
        for s_i, e_i in ev:
            hi_i = min(e_i + 90, len(ts) - 1)
            cand = np.flatnonzero(mv_cand[s_i:hi_i + 1])
            mvs.append(int(ts[s_i + cand[0]]) if len(cand) else int(ts[s_i]))
        # 사전선행 라벨: i 이후 60분 내 새 사건 시작, i가 진행 중 급등창 안이면 제외
        n = len(idx)
        lab = np.zeros(n, np.int8)
        lead = np.full(n, np.nan, np.float32)
        evst = np.zeros(n, np.int64)
        hot = np.zeros(n, dtype=bool)
        if len(evs):
            pos = np.searchsorted(evs, ts[idx], side="right") - 1
            for kk in range(n):
                p = pos[kk]
                if p >= 0 and evs[p] <= ts[idx[kk]] < evs[p] + EV_H * 60:
                    hot[kk] = True
            nxt_pos = np.searchsorted(evs, ts[idx], side="right")
            # lab15: 실제 상승 개시까지 1~15분 남은 행(임박). 진행 중(개시 이후 30분)은 제외
            mv_arr = np.array(sorted(mvs), dtype=np.int64) if mvs else np.zeros(0, np.int64)
            if len(mv_arr):
                lab15 = np.zeros(n, np.int8)
                lead15 = np.full(n, np.nan, np.float32)
                hot15 = np.zeros(n, dtype=bool)
                for kk in range(n):
                    t = ts[idx[kk]]
                    q0 = np.searchsorted(mv_arr, t, side="right")
                    if q0 > 0 and t < mv_arr[q0 - 1] + 30 * 60 and t >= mv_arr[q0 - 1]:
                        hot15[kk] = True
                        continue
                    if q0 < len(mv_arr) and 0 < mv_arr[q0] - t <= 15 * 60:
                        lab15[kk] = 1
                        lead15[kk] = (mv_arr[q0] - t) / 60.0
            for kk in range(n):
                if hot[kk]:
                    continue
                q = nxt_pos[kk]
                if q < len(evs):
                    d = evs[q] - ts[idx[kk]]
                    if 0 < d <= EV_H * 60:
                        lab[kk] = 1
                        lead[kk] = d / 60.0
                        evst[kk] = evs[q]
        # 전방 관측 가능 여부 — 라벨 0의 신뢰 조건(15분 라벨 기준, 60분은 lab60 검증용)
        fwd_ok = np.zeros(n, dtype=bool)
        fwd_ok15 = np.zeros(n, dtype=bool)
        for kk in range(n):
            j = idx[kk] + EV_H
            fwd_ok[kk] = (j < len(ts)) and (ts[j] - ts[idx[kk]] == EV_H * 60)
            j15 = idx[kk] + 15
            fwd_ok15[kk] = (j15 < len(ts)) and (ts[j15] - ts[idx[kk]] == 15 * 60)

        cols["ts"].append(ts[idx].astype(np.int64))
        cols["sym"].append(np.full(n, len(names), np.int32))
        cols["day"].append(day[idx].astype(object))
        tod, _ = cal._local(ts[idx])
        cols["tod"].append(tod.astype(np.int16))
        cols["price"].append(c[idx].astype(np.float64))
        cols["lead_min"].append(lead)
        cols["lab15"].append(lab15 if len(mvs) else np.zeros(n, np.int8))
        cols["lead15"].append(lead15 if len(mvs) else np.full(n, np.nan, np.float32))
        cols["hot15"].append(hot15 if len(mvs) else np.zeros(n, dtype=bool))
        cols["ev_start"].append(evst)
        cols["lab"].append(lab)          # (구) 60분 사전선행 — 사건 데이터셋 검증용
        cols["lab60"].append(lab)
        cols["censored"].append(~fwd_ok15)
        cols["censored60"].append(~fwd_ok)
        feats_l.append(F.astype(np.float32))
        nfeat_l.append(N)
        be = blk[idx]
        for H in HORIZONS:
            fm, mfe, _mae, _net, _cd = _fwd_stats(ts, h, l, c, idx, blk, H, 0, FEE[market])
            fwd[f"fmax{H}"].append(fm)
            fwd[f"mfe{H}"].append(mfe)
            for d in DELAYS:
                if d == 0:
                    fwd[f"net{H}_d{d}"].append(_net)
                    fwd[f"code{H}_d{d}"].append(_cd)
                else:
                    _fm, _mfe, _mae2, n2, cd2 = _fwd_stats(ts, h, l, c, idx, blk, H, d, FEE[market])
                    fwd[f"net{H}_d{d}"].append(n2)
                    fwd[f"code{H}_d{d}"].append(cd2)
        names.append(sym)

    P = {k: np.concatenate(v) for k, v in cols.items()}
    P["feats"] = np.concatenate(feats_l)
    P["nfeats"] = np.concatenate(nfeat_l)
    for k, v in fwd.items():
        if k.startswith("code"):
            P[k] = np.concatenate(v).astype(object)
        else:
            P[k] = np.concatenate(v)
    P["sym_names"] = names
    P["market"] = market
    P["version"] = PANEL_VERSION
    P["frame"] = dict(until_epoch=until, days=days, split=fr["split"])
    P["universe"] = dict(hash=uni.get("universe_hash"), n=len(syms), cutoff_kst=uni.get("cutoff_kst"))
    P["n_meta"] = diag.get("n_meta", {})

    # N7 시장 확산도: 같은 ts의 유니버스 종목 ret30 부호 비율 + 30분 전 대비 변화
    i30 = FEATURE_NAMES.index("ret30")
    P = add_breadth(P, i30)
        # 기본 라벨은 임박 개시(15분), 구 60분 라벨은 lab60로 보존한다.
    P["lab"] = P["lab15"]
    P["lead_min"] = P["lead15"]
    splits = np.zeros(len(P["ts"]), dtype=np.int8)          # 0=밖, 1=DEV, 2=VAL, 3=OOS
    for k, key in enumerate(("dev", "val", "oos"), start=1):
        s = set(fr["split"][key])
        splits |= np.array([int(str(d) in s) * k for d in P["day"]], dtype=np.int8)
    # 데이터 품질 규칙(사전 등록, 라벨과 무관): 유니버스 일별 봉 수가 중앙값의 65% 미만인 날은
    # 부분 수집일로 보고 모든 평가에서 제외한다(38차 F11 데이터 결손 대응).
    day_cov = {d: day_bars.get(d, 0) for d in sorted(day_bars)}
    med = float(np.median(list(day_cov.values()))) if day_cov else 0.0
    excluded = sorted([d for d, n in day_cov.items() if med > 0 and n < 0.65 * med])
    if excluded:
        ex = set(excluded)
        splits = np.where(np.array([str(d) in ex for d in P["day"]], dtype=bool), 0, splits).astype(np.int8)
    P["split"] = splits
    P["day_coverage"] = {d: round(n / med, 3) for d, n in day_cov.items()} if med else {}
    P["excluded_days"] = excluded
    P["excluded_by_split"] = {k: sorted(set(fr["split"][k]) & set(excluded)) for k in ("dev", "val", "oos")}
    P["elapsed_s"] = round(time.time() - t0, 1)
    if verbose:
        print(f"  [{market}] panel rows={len(P['ts'])} syms={len(names)} "
              f"cases={int((P['lab']==1).sum())} {P['elapsed_s']}s", flush=True)
    return P


def add_breadth(P: dict, i30: int) -> dict:
    """N7: 같은 분·유니버스 종목의 ret30>0 비율(breadth30)과 30분 전 대비 변화."""
    ts = P["ts"]
    r30 = P["feats"][:, i30].astype(np.float64)
    order = np.argsort(ts, kind="stable")
    uniq, inv = np.unique(ts, return_inverse=True)
    sums = np.zeros(len(uniq))
    cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, np.where(np.isfinite(r30), (r30 > 0).astype(float), 0.0))
    np.add.at(cnts, inv, np.isfinite(r30).astype(float))
    br = np.where(cnts >= 5, sums / np.maximum(cnts, 1), np.nan)
    b = br[inv]
    prev = {int(t): br[k - 6] if k >= 6 and (uniq[k] - uniq[k - 6]) == 1800 else np.nan
            for k, t in enumerate(uniq)}
    bprev = np.array([prev.get(int(t), np.nan) for t in ts])
    P["nfeats"][:, NFEAT_NAMES.index("n7_breadth30")] = b.astype(np.float32)
    P["nfeats"][:, NFEAT_NAMES.index("n7_breadth_delta")] = (b - bprev).astype(np.float32)
    P["n7_coverage"] = float(np.isfinite(b).mean())
    return P


# ───────────────────────────────────────────────── 캐시
def _cache_path(market: str) -> Path:
    return CACHE / f"panel_{market}_{PANEL_VERSION.replace('/', '_')}.npz"


def save_panel(P: dict, market: str) -> Path:
    CACHE.mkdir(parents=True, exist_ok=True)
    p = _cache_path(market)
    arrs = {}
    for k, v in P.items():
        if isinstance(v, np.ndarray):
            arrs[k] = v
    np.savez_compressed(p, **arrs)
    meta = {k: v for k, v in P.items() if not isinstance(v, (np.ndarray,))}
    meta["n_rows"] = int(len(P["ts"]))
    (CACHE / f"panel_{market}_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
    return p


def load_or_build(market: str, rebuild: bool = False) -> dict:
    p = _cache_path(market)
    if p.exists() and not rebuild:
        z = np.load(p, allow_pickle=True)
        P = {k: z[k] for k in z.files}
        mp = CACHE / f"panel_{market}_meta.json"
        if mp.exists():
            P.update(json.loads(mp.read_text(encoding="utf-8")))
        return P
    P = build_panel(market)
    save_panel(P, market)
    return P


# ───────────────────────────────────────────────── 공용 측정
def wilson(k: int, n: int, z: float = 1.959964) -> tuple[float, float]:
    if n <= 0:
        return (float("nan"), float("nan"))
    ph = k / n
    d = 1 + z * z / n
    c = ph + z * z / (2 * n)
    r = z * np.sqrt(ph * (1 - ph) / n + z * z / (4 * n * n))
    return ((c - r) / d, (c + r) / d)


def fisher_p(a: int, b: int, cc: int, d: int) -> float:
    """2×2 정확검정(양측) — scipy 없이 초기하 합."""
    from math import comb
    n1, n2, k = a + b, cc + d, a + cc
    N = n1 + n2
    if n1 <= 0 or n2 <= 0 or k <= 0 or k > N or N <= 0:
        return 1.0
    def pmf(x):
        return comb(n1, x) * comb(n2, k - x) / comb(N, k)
    p0 = pmf(a)
    tot = 0.0
    lo = max(0, k - n2)
    hi = min(k, n1)
    for x in range(lo, hi + 1):
        p = pmf(x)
        if p <= p0 * (1 + 1e-9):
            tot += p
    return min(1.0, tot)


def select_fifo(mask: np.ndarray, P: dict, budget: int = 10, cd: int = 1800) -> np.ndarray:
    """마스크 행을 시각순 FIFO(일 예산·종목 쿨다운)로 고른다. 운영 선택 규칙과 동일."""
    idx = np.where(mask)[0]
    if len(idx) == 0:
        return idx
    order = idx[np.argsort(P["ts"][idx], kind="stable")]
    last, used, cur, out = {}, 0, None, []
    for i in order:
        d = str(P["day"][i])
        if d != cur:
            cur, used = d, 0
        s = int(P["sym"][i])
        t = int(P["ts"][i])
        if t - last.get(s, -10 ** 12) < cd:
            continue
        if used >= budget:
            continue
        last[s] = t
        used += 1
        out.append(int(i))
    return np.array(out, dtype=np.int64)


def eval_rule(mask: np.ndarray, P: dict, part: int, net_key: str = "net60_d0") -> dict:
    """구간(1=DEV,2=VAL,3=OOS) 규칙 성과: 표본·정밀도·기저율·lift·순손익·양수일."""
    sel_all = mask & (P["split"] == part)
    sel = select_fifo(sel_all & (~P["censored"]), P)
    base_m = (P["split"] == part) & (~P["censored"])
    base = float((P["lab"][base_m] == 1).mean()) if base_m.any() else float("nan")
    if len(sel) == 0:
        return dict(n=0, hits=0, precision=None, base_rate=round(base, 4) if np.isfinite(base) else None,
                    lift=None, p=None, net_mean=None, win=None, pos_days=0, n_days=0,
                    n_events=int((P["lab"][base_m] == 1).sum()))
    hits = int((P["lab"][sel] == 1).sum())
    prec = hits / len(sel)
    net = P[net_key][sel].astype(np.float64)
    net = net[np.isfinite(net)]
    days = P["day"][sel]
    pos_days = len({str(d) for d, v in zip(days, net) if v > 0})
    return dict(n=int(len(sel)), hits=hits, precision=round(prec, 4),
                base_rate=round(base, 4) if np.isfinite(base) else None,
                lift=round(prec / base, 3) if np.isfinite(base) and base > 0 else None,
                p=(float("%.4g" % binom_sf(hits, len(sel), base)) if np.isfinite(base) and base > 0 else None),
                net_mean=round(float(net.mean()), 4) if len(net) else None,
                win=round(float((net > 0).mean()), 4) if len(net) else None,
                pos_days=pos_days, n_days=len(set(str(d) for d in days)),
                n_events=int((P["lab"][base_m] == 1).sum()))


def featdict(P: dict) -> dict:
    d = {n: P["feats"][:, i].astype(np.float64) for i, n in enumerate(FEATURE_NAMES)}
    d.update({n: P["nfeats"][:, i].astype(np.float64) for i, n in enumerate(NFEAT_NAMES)})
    return d


if __name__ == "__main__":
    mk = sys.argv[1] if len(sys.argv) > 1 else "UP"
    P = load_or_build(mk, rebuild="--rebuild" in sys.argv)
    print(mk, "rows", len(P["ts"]), "syms", len(P["sym_names"]),
          "cases", int((P["lab"] == 1).sum()),
          "split", {k: int((P["split"] == k).sum()) for k in (1, 2, 3)},
          "censored", int(P["censored"].sum()))
    print("cases/day", {d: int(((P["lab"] == 1) & (P["day"] == d)).sum())
                        for d in sorted(set(str(x) for x in P["day"]))})
