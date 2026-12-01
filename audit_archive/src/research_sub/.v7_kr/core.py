#!/usr/bin/env python3
"""7차 KR — 신호·사건·특징 생성 코어 (eval6 규칙 완전 재현 + 개선 사건정의)."""
import bisect, json, pickle, math
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
COOLDOWN = 1800
FLOOR = 5e7
NOISE = 1000.0
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1 = DAYS6[:3]
H2 = DAYS6[3:]


def day_of(t):
    return datetime.fromtimestamp(t + 9 * 3600, timezone.utc).strftime("%Y-%m-%d")


def tod_min(t):
    d = datetime.fromtimestamp(t + 9 * 3600, timezone.utc)
    return d.hour * 60 + d.minute


def session_ok(t):
    m = tod_min(t)
    return 540 <= m <= 930


def rule_idx(rule, ts, o, h, l, c, v, dense_only=True):
    """eval6와 동일 규칙. dense_only=False면 밀집도 요구 제거(데이터 손실 분해용)."""
    n = len(ts)
    if n < 62:
        return np.array([], dtype=np.int64)
    i = np.arange(60, n)
    dense = (ts[i] - ts[i - 60]) == 3600
    pv = np.concatenate([[0.0], np.cumsum(v)])   # eval6와 동일: 거래량(주식수) 기준
    vol60 = (pv[i] - pv[i - 60]) / 60.0
    ok = (c[i] > 0) & (c[i - 60] > 0)
    if dense_only:
        ok &= dense & (vol60 > 0)
    if rule == "ACCEL":
        ret5 = c[i] / c[i - 5] - 1.0
        prior15 = c[i - 5] / c[i - 20] - 1.0
        ok &= (ret5 >= 0.02) & (ret5 >= 2.0 * prior15)
    elif rule == "S3":
        ok &= (c[i] / c[i - 60] - 1.0) >= 0.03
        ok &= (c[i - 2] / c[i - 12] - 1.0) <= -0.005
        ok &= (c[i] / c[i - 2] - 1.0) >= 0.006
        if dense_only:
            ok &= ((v[i - 1] + v[i]) / 2.0) >= 2.5 * vol60
    elif rule == "VOL3X":
        vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
        if dense_only:
            ok &= vol5 >= 3.0 * vol60
    return i[ok]


def to_signals(ts, c, v, idx, session=True):
    if len(idx) == 0:
        return []
    pv = np.concatenate([[0.0], np.cumsum(c * v)])
    turn = pv[idx] - pv[np.maximum(idx - 60, 0)]
    out, last = [], None
    for k, i in enumerate(idx):
        t = int(ts[i])
        if last is not None and t - last < COOLDOWN:
            continue
        if session and not session_ok(t):
            continue
        if turn[k] < FLOOR:
            continue
        out.append((i, t))
        last = t
    return out


def features(ts, o, h, l, c, v, i, prev_close, day_open):
    t = int(ts[i])
    pv = c * v
    d0 = np.searchsorted(ts, ts[i] - 86400, "left")
    # 당일 시작 인덱스
    dm = tod_min(t)
    sod = i
    while sod > 0 and tod_min(int(ts[sod - 1])) <= dm and (ts[i] - ts[sod - 1]) < 12 * 3600 and day_of(int(ts[sod - 1])) == day_of(t):
        sod -= 1
    seg = slice(sod, i + 1)
    hi = float(np.max(h[seg])); lo = float(np.min(l[seg]))
    vw = float(np.sum(pv[seg]) / max(np.sum(v[seg]), 1e-9))
    cov60 = int(np.sum((ts[max(0, i - 120):i + 1] >= ts[i] - 3600)))
    def rback(k):
        j = i - k
        return float(c[j]) if j >= 0 else None
    prior60 = (c[i] / c[i - 60] - 1.0) if (ts[i] - ts[i - 60]) == 3600 else None
    ret5 = c[i] / c[i - 5] - 1.0
    prior15 = c[i - 5] / c[i - 20] - 1.0
    vol60 = float(np.sum(v[max(0, i - 59):i + 1]))
    vol5 = float(np.sum(v[i - 4:i + 1]))
    return dict(
        ts=t, sym_day=day_of(t), tod=dm,
        ret5=round(float(ret5) * 100, 3), prior15=round(float(prior15) * 100, 3),
        prior60=None if prior60 is None else round(float(prior60) * 100, 3),
        vol5_over_vol60=round(vol5 / max(vol60, 1e-9) * 12, 2),
        close=float(c[i]), day_high=hi, day_low=lo,
        dist_high_pct=round((c[i] / hi - 1.0) * 100, 3),
        above_day_open=bool(c[i] >= day_open), above_vwap=bool(c[i] >= vw),
        vwap=round(vw, 2), gap_pct=None if not prev_close else round((day_open / prev_close - 1.0) * 100, 3),
        cov60=cov60, bars_today=int(i - sod + 1), idx=int(i))


def extract_events_robust(ts, c, noise=NOISE, tol=300):
    """+5% (60분 전 대비, tol초 허용). open_gap/resume 분리, 30분 쿨다운."""
    n = len(ts)
    ev, last = [], None
    day_first = {}
    for k in range(n):
        day_first.setdefault(day_of(int(ts[k])), k)
    dlist = sorted(day_first)
    last_close = {}
    for pos, d in enumerate(dlist):
        k0 = day_first[d]
        k1 = day_first[dlist[pos + 1]] - 1 if pos + 1 < len(dlist) else n - 1
        last_close[d] = (k0, k1, float(c[k1]))
    pc = {}
    for pos, d in enumerate(dlist):
        pc[d] = last_close[dlist[pos - 1]][2] if pos else None
    first_idx = {k0 for k0, k1, cc in last_close.values()}
    resume = 0
    for i in range(1, n):
        if c[i] <= 0 or c[i] < noise:
            continue
        if i in first_idx:
            g = pc[day_of(int(ts[i]))]
            if g and c[i] / g - 1.0 >= 0.05:
                ev.append(dict(ts=int(ts[i]), kind="open_gap", ref_ts=None,
                               move_pct=round(float(c[i] / g - 1.0) * 100, 2), dense60=False))
            continue
        if ts[i] - ts[i - 1] > 600:      # 장중 데이터 공백 재개 → 실사건 아님
            resume += 1
            continue
        j = int(np.searchsorted(ts, ts[i] - 3600 + tol, "right")) - 1
        if j < 0 or ts[j] < ts[i] - 3600 - 300 or c[j] <= 0:
            continue
        if c[i] / c[j] - 1.0 < 0.05:
            continue
        if last is not None and ts[i] - last < COOLDOWN:
            continue
        last = int(ts[i])
        ev.append(dict(ts=int(ts[i]), kind="intraday", ref_ts=int(ts[j]),
                       move_pct=round(float(c[i] / c[j] - 1.0) * 100, 2),
                       dense60=bool(i >= 60 and (ts[i] - ts[i - 60]) == 3600)))
    return ev


def extract_events_eval6(ts, c, noise=NOISE):
    """eval6 원본과 동일(정확히 -360/-300/-240분 봉 존재 요구)."""
    n = len(ts)
    if n < 7:
        return [], []
    idx_of = {int(t): k for k, t in enumerate(ts)}
    ev, gap, last_ev = [], [], None
    for i in range(1, n):
        if ts[i] - ts[i - 1] > 600:
            prev = c[i - 1]
            if prev > 0 and c[i] / prev - 1.0 >= 0.05 and c[i] >= noise:
                gap.append(int(ts[i]))
            continue
        if c[i] <= 0 or c[i] < noise:
            continue
        ref = None
        for back in (360, 300, 240):
            j = idx_of.get(int(ts[i]) - back)
            if j is not None and c[j] > 0:
                ref = c[j]
                break
        if ref is None:
            continue
        if c[i] / ref - 1.0 < 0.05:
            continue
        if last_ev is not None and ts[i] - last_ev < COOLDOWN:
            continue
        last_ev = int(ts[i])
        evl60 = i >= 60 and (ts[i] - ts[i - 60]) == 3600
        evl15 = i >= 15 and (ts[i] - ts[i - 15]) == 900
        ev.append((int(ts[i]), {"d60": bool(evl60), "d15": bool(evl15)}))
    return ev, gap


def build():
    with open(OUT + "/cache.pkl", "rb") as f:
        cache = pickle.load(f)
    data, meta = cache["data"], cache["meta"]
    rules = ["ACCEL", "S3", "VOL3X"]
    derived = {"sig": {r: {} for r in rules}, "sig_px": {r: {} for r in rules},
               "ev_strict": {}, "ev_robust": {}, "ev6": {}, "meta": meta, "coverage": {}}
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64)
        o, h, l, c, v = a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5]
        prev_close = None
        day_first = {}
        for k in range(len(ts)):
            d = day_of(int(ts[k]))
            if d not in day_first:
                day_first[d] = (k, prev_close)
            prev_close = float(c[k]) if not (k + 1 < len(ts) and day_of(int(ts[k + 1])) == d) else prev_close
        # prev_close by day
        dc = {}
        last_by_day = {}
        for k in range(len(ts)):
            last_by_day[day_of(int(ts[k]))] = float(c[k])
        dorder = sorted(last_by_day)
        for pos, d in enumerate(dorder):
            dc[d] = last_by_day[dorder[pos - 1]] if pos else None
        derived["ev_strict"][sym] = extract_events_robust(ts, c, tol=0)
        derived["ev_robust"][sym] = extract_events_robust(ts, c, tol=300)
        ev6, gap6 = extract_events_eval6(ts, c)
        derived["ev6"][sym] = {"ev": ev6, "gap": gap6}
        # 커버리지
        cov = {}
        for k in range(len(ts)):
            d = day_of(int(ts[k]))
            cov[d] = cov.get(d, 0) + 1
        derived["coverage"][sym] = cov
        for r in rules:
            idx = rule_idx(r, ts, o, h, l, c, v)
            sg = []
            for i, t in to_signals(ts, c, v, idx):
                d = day_of(t)
                f = features(ts, o, h, l, c, v, i, dc.get(d), float(o[day_first[d][0]]))
                f["kind"] = r
                sg.append(f)
            derived["sig"][r][sym] = sg
            pidx = rule_idx(r, ts, o, h, l, c, v, dense_only=False)
            derived["sig_px"][r][sym] = [int(ts[i]) for i in pidx]
        derived["meta"][sym]["days"] = cov
    with open(OUT + "/derived.pkl", "wb") as f:
        pickle.dump(derived, f, protocol=4)
    out = {"symbols": len(data)}
    for r in rules:
        n = sum(len(v) for v in derived["sig"][r].values())
        out[r] = {"signals": n, "by_day": {}}
        for sym, sg in derived["sig"][r].items():
            for f in sg:
                out[r]["by_day"][f["sym_day"]] = out[r]["by_day"].get(f["sym_day"], 0) + 1
        out[r]["px_only_candidates"] = sum(len(v) for v in derived["sig_px"][r].values())
    out["events_robust"] = sum(len(v) for v in derived["ev_robust"].values())
    out["events6"] = {"ev": sum(len(v["ev"]) for v in derived["ev6"].values()),
                      "d60": sum(1 for v in derived["ev6"].values() for e in v["ev"] if e[1]["d60"]),
                      "d15": sum(1 for v in derived["ev6"].values() for e in v["ev"] if e[1]["d15"]),
                      "gap": sum(len(v["gap"]) for v in derived["ev6"].values())}
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    build()
