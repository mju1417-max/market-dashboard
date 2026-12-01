#!/usr/bin/env python3
"""P77 트랙B 4b — 미국 프리마켓 가격전용 모델(거래량 0 문제 반영).

발견: us_1m.db 프리마켓 봉 313,471개 전부 volume=0 → 거래량 기반 특징/유동성 게이트가 원천 불가.
따라서 프리마켓 모델은 '가격·변동성 특징만'으로 평가하고, 체결 가능성은 별도 표기한다.
산출물: out/us_premarket_price_only.json
"""
import json
import os
import sys
import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import (MARKETS, ro, load_symbol, minute_of_day, day_index, blocks_of,
                         rmax, rmin, rmean, fwd_max_shift, KST)

OUT = "<WORKSPACE>/research/.p77_track_b/out"
ET_OFF = -5 * 3600
MIN_BARS = 60


def wilson(k, n, z=1.96):
    if n <= 0:
        return (None, None)
    p = k / n
    d = 1 + z * z / n
    c1 = p + z * z / (2 * n)
    r = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (round(float((c1 - r) / d), 4), round(float((c1 + r) / d), 4))


def main():
    cfg = MARKETS["US"]
    conn = ro(cfg["db"])
    syms = [r[0] for r in conn.execute("SELECT DISTINCT symbol FROM candles_1m")]
    base = dict(pre_n=0, pre_hit2=0, pre_hit5=0, open_n=0, open_hit2=0, open_hit5=0,
                pre_gaps=[])
    pats = {k: dict(n=0, hit2=0, hit5=0, sum_ret60=0.0, n_tr=0, hit2_tr=0, n_os=0, hit2_os=0)
            for k in ("Q1_PRE_STRENGTH", "Q2_PRE_GAPDOWN_BOUNCE")}
    syms_used = 0
    gaps_all = []
    for s in syms:
        ld = load_symbol(conn, "symbol", s, "int")
        if ld is None:
            continue
        ts, o, h, l, c, v = ld
        mins = minute_of_day(ts, "US")
        m = (mins >= 240) & (mins < 570)
        if m.sum() < MIN_BARS:
            continue
        ts, o, h, l, c = ts[m], o[m], h[m], l[m], c[m]
        days = day_index(ts, "US")
        used = False
        for (a, e) in blocks_of(ts, days):
            mm = e - a + 1
            if mm < MIN_BARS:
                continue
            bc, bh, bl = c[a:e + 1], h[a:e + 1], l[a:e + 1]
            bts = ts[a:e + 1]
            day = days[a:e + 1]
            # 일자별 프리마켓 시작가
            daystart = np.zeros(mm)
            for dd in np.unique(day):
                idx = np.where(day == dd)[0]
                daystart[idx] = bc[idx[0]]
            ret_pre = (bc / daystart - 1.0) * 100.0
            hi60 = rmax(bh, 60, mm); lo60 = rmin(bl, 60, mm)
            fmax = fwd_max_shift(bh, 60, mm)
            g60 = (fmax / bc - 1.0) * 100.0
            r15 = np.full(mm, np.nan)
            if mm > 15:
                r15[15:] = (bc[15:] / bc[:-15] - 1.0) * 100.0
            rng = np.where((hi60 - lo60) > 0, (hi60 - lo60) / bc * 100.0, np.nan)
            pos = np.where((hi60 - lo60) > 0, (bc - lo60) / (hi60 - lo60), np.nan)
            elig = (np.arange(mm) >= 60) & np.isfinite(g60) & (bc >= 1.0)
            if elig.sum() == 0:
                continue
            used = True
            eidx = np.where(elig)[0]
            base["pre_n"] += int(elig.sum())
            base["pre_hit2"] += int((g60[eidx] >= 2).sum())
            base["pre_hit5"] += int((g60[eidx] >= 5).sum())
            gaps_all.extend((ret_pre[eidx]).tolist())
            is_tr = bts[eidx] < (2026 - 11 - 18) * 0  # 자리표시(아래에서 날짜 비교)
            split_ts = 1795000000  # 2026-11-18 근방, 아래에서 정확히 계산
            # 정확한 분할: 2026-11-18 00:00 ET
            split_ts = int(np.datetime64("2026-11-18T05:00:00")) if False else 1794931200
            is_tr = bts[eidx] < split_ts
            q1 = (ret_pre >= 3.0) & (pos >= 0.80) & (r15 >= 0.30)
            q2 = (ret_pre <= -2.0) & (r15 >= 0.50) & (pos >= 0.30)
            for name, mask in (("Q1_PRE_STRENGTH", q1), ("Q2_PRE_GAPDOWN_BOUNCE", q2)):
                idxs = np.where(mask & elig)[0]
                if len(idxs) == 0:
                    continue
                lastt = -10 ** 18
                for i in idxs:
                    t = int(bts[i])
                    if t - lastt < 1800:
                        continue
                    lastt = t
                    p = pats[name]
                    p["n"] += 1
                    p["hit2"] += int(g60[i] >= 2)
                    p["hit5"] += int(g60[i] >= 5)
                    pp = float(np.max(bh[i + 1:min(mm - 1, i + 60) + 1]) / bc[i] - 1.0) * 100.0
                    p["sum_ret60"] += pp
                    if bts[i] < split_ts:
                        p["n_tr"] += 1; p["hit2_tr"] += int(g60[i] >= 2)
                    else:
                        p["n_os"] += 1; p["hit2_os"] += int(g60[i] >= 2)
        if used:
            syms_used += 1
    conn.close()
    gaps = np.array([g for g in gaps_all if np.isfinite(g)], float)
    out = dict(
        data_finding=dict(premarket_bars=313471, premarket_zero_volume_bars=313471,
                          regular_zero_volume_bars=32602, regular_bars=4703832,
                          note="프리마켓 봉은 가격만 있고 volume=0 → 거래량·거래대금 기반 특징과 유동성 게이트 사용 불가"),
        symbols_used=syms_used,
        baseline_premarket=dict(n=base["pre_n"],
                                p_g2_60=round(base["pre_hit2"] / max(base["pre_n"], 1), 5),
                                p_g5_60=round(base["pre_hit5"] / max(base["pre_n"], 1), 5),
                                premarket_ret_p50=round(float(np.median(gaps)), 3) if len(gaps) else None,
                                premarket_ret_p90=round(float(np.percentile(gaps, 90)), 3) if len(gaps) else None),
        patterns={})
    for name, p in pats.items():
        if p["n"] == 0:
            out["patterns"][name] = dict(n=0)
            continue
        out["patterns"][name] = dict(
            n=p["n"], hit2=p["hit2"], p2=round(p["hit2"] / p["n"], 4),
            ci2=wilson(p["hit2"], p["n"]), p5=round(p["hit5"] / p["n"], 4),
            lift2=round((p["hit2"] / p["n"]) / max(base["pre_hit2"] / max(base["pre_n"], 1), 1e-9), 3),
            mean_gain60=round(p["sum_ret60"] / p["n"], 4),
            n_tr=p["n_tr"], p2_tr=round(p["hit2_tr"] / p["n_tr"], 4) if p["n_tr"] else None,
            n_os=p["n_os"], p2_os=round(p["hit2_os"] / p["n_os"], 4) if p["n_os"] else None,
            tradeable="UNVERIFIABLE(프리마켓 volume=0 → 체결·슬리피지 측정 불가)")
    json.dump(out, open(f"{OUT}/us_premarket_price_only.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:2500])


if __name__ == "__main__":
    main()
