#!/usr/bin/env python3
"""표준 온라인 평가기 v1 — research/online_evaluator.py

9차(2026-11-19)에서 드러난 두 결함을 원천 차단하는 **유일한 표준 평가기**.
  결함① 종목 쿨다운이 '마지막 선택 1건'과만 비교 → 전수 이력(모든 기선정 시각) 비교로 대체.
  결함② 재현율 분모가 '신호가 나온 종목의 사건'으로 잘림 → 시장 단위 공통 분모 고정.

설계 고정(바꾸려면 VERSION을 올린다)
1. 후보·신호·선택은 t 시점까지 관측된 값만 사용(트레일링 피처). 미래 60분 판정은 라벨로만 쓰고,
   라벨이 관측 불가한 시점(데이터 끝·구간 끝·결측)은 `censored`로 두어 선택에는 참여하되
   정밀도 분모에서 제외한다. 미래 60분 존재 여부로 후보를 사전 제외하지 않는다(패널 꼬리 60봉 포함).
2. 온라인 선택만 제공: fifo(시간순·일일 예산), threshold(IS 고정 문턱), rank(온라인 순위 heap).
   사후 점수 상위 N 선택은 **구현하지 않는다**(정보 누출).
3. 재현율 = 덮은 사건 / 공통 분모(포착가능 사건). 분모는 시장당 1회 계산해 모든 규칙·설정에 동일 적용.
4. 매매 시뮬: 신호봉 t, t+d분 봉 종가 진입(d=0/1/3/5/10), 이후 60분 내 고가 +5% 익절 /
   저가 -3% 손절(동일 봉 동시 통과 시 손절 우선), 미달 시 60분 종가 청산.
   왕복비용 upbit 0.20% / kr 0.41% / us 0.20%.
읽기 전용: 운영 DB는 mode=ro로만 연다(쓰기 0건). 운영 코드·스케줄러 무수정.

사용: python3 research/online_evaluator.py [--market UP] [--rules ACCEL,ZVOL2.5]
산출: research/online_eval_20261119.json
"""
import sys, os, json, time, sqlite3, hashlib, inspect, bisect, heapq, collections, datetime
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as swv

WS = "<WORKSPACE>"
PD19 = f"{WS}/research/.pd19"
VERSION = "online_evaluator/1.0.0"
OUT_JSON = f"{WS}/research/online_eval_20261119.json"

DB = {
    "UP": (f"{WS}/research/history_data.db", "upbit_1m"),
    "KR": (f"{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "candles_1m"),
    "US": (f"{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "candles_1m"),
}
CFG = {
    "KR": dict(noise=1000.0, floor=5e7, sess=["reg"],
               IS=["2026-11-11", "2026-11-12", "2026-11-13"],
               OOS=["2026-11-16", "2026-11-17", "2026-11-18"]),
    "US": dict(noise=1.0, floor=1e5, sess=["reg"],
               IS=["2026-11-11", "2026-11-12", "2026-11-13"],
               OOS=["2026-11-16", "2026-11-17", "2026-11-18"]),
    "UP": dict(noise=10.0, floor=1e9, sess=["24h"],
               IS=["2026-10-19", "2026-10-20", "2026-10-21", "2026-10-22", "2026-10-23",
                   "2026-10-24", "2026-10-25", "2026-10-26", "2026-10-27", "2026-10-28",
                   "2026-10-29", "2026-10-30", "2026-10-31", "2026-11-01", "2026-11-02", "2026-11-03"],
               OOS=["2026-11-04", "2026-11-05", "2026-11-06", "2026-11-07", "2026-11-08",
                    "2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
                    "2026-11-14", "2026-11-15", "2026-11-16", "2026-11-17", "2026-11-18"]),
}
FEE = {"UP": 0.0020, "KR": 0.0041, "US": 0.0020}
TP, SL, HOLD = 0.05, 0.03, 60
DELAYS = (0, 1, 3, 5, 10)
BUDGETS = (5, 10, 20)
CD_PRIMARY, CD_ALT = 1800, 3600
CH = 50000
FAIL_CODES = ("chase_high", "low_liq", "sl_first", "censored", "no_surge")

# wave_rule이 매 실행마다 다시 만드는 템플릿을 밖에서 읽기 위한 진단 사전(결과 무영향).
WAVE_DEBUG = {}


# ───────────────────────────────────────────────────── 데이터(읽기 전용)
def connect(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("pragma temp_store=MEMORY")
    c.execute("pragma cache_size=-80000")
    return c


def _arr(rows):
    a = np.array(rows, dtype=np.float64)
    cl, v = a[:, 4], a[:, 5]
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3], c=cl, v=v,
                tv=(a[:, 6] if a.shape[1] > 6 else cl * v))


def load_bars(mkt):
    path, _ = DB[mkt]
    c = connect(path)
    if mkt == "UP":
        q = "select market,ts,open,high,low,close,volume,trade_value from upbit_1m order by market,ts"
    else:
        q = "select symbol,ts_utc,open,high,low,close,volume from candles_1m order by symbol,ts_utc"
    out, cur, rows = {}, None, []
    for r in c.execute(q):
        s = r[0]
        if s != cur:
            if cur is not None:
                out[cur] = _arr(rows)
            cur, rows = s, []
        rows.append(r[1:])
    if cur is not None:
        out[cur] = _arr(rows)
    c.close()
    return out


def segments(ts, maxgap=90):
    n = len(ts)
    if n == 0:
        return []
    br = np.where(np.diff(ts) > maxgap)[0]
    b = np.concatenate([[-1], br, [n - 1]])
    return [(int(b[k] + 1), int(b[k + 1] + 1)) for k in range(len(b) - 1)]


def day_tod(mkt, ts):
    ts = np.asarray(ts, dtype=np.int64)
    if mkt == "US":
        x = ts - 5 * 3600
        d = x // 86400
        tod = (x % 86400) // 60
        d = d - (tod < 240).astype(np.int64)
    else:
        x = ts + 9 * 3600
        d = x // 86400
        tod = (x % 86400) // 60
    return d, tod.astype(np.int16)


def sess_of(mkt, tod):
    if mkt == "KR":
        return np.where((tod >= 540) & (tod <= 930), "reg", "out").astype("U3")
    if mkt == "US":
        return np.where((tod >= 240) & (tod < 570), "pre",
                        np.where((tod >= 570) & (tod <= 960), "reg",
                                 np.where((tod > 960) & (tod <= 1200), "aft", "out"))).astype("U3")
    return np.full(len(tod), "24h", dtype="U3")


def day_label(dint):
    return datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc).__add__(
        datetime.timedelta(days=int(dint))).strftime("%Y-%m-%d")


# ───────────────────────────────────────────────────── 트레일링 피처(미래값 0)
def compute_feats(mkt, ts, o, h, l, c, v, tv, i):
    """.pd19/pd_build.build_segment의 트레일링 피처·파형을 임의 60<=i<L에서 재현."""
    i = np.asarray(i, dtype=np.int64)
    if len(i) == 0:
        return np.zeros((0, 18), np.float32), np.zeros((0, 31), np.float32)
    L = len(ts)
    r1 = np.diff(np.log(np.maximum(c, 1e-12)))
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    pv1 = np.concatenate([[0.0], np.cumsum(r1)])
    pv2 = np.concatenate([[0.0], np.cumsum(r1 * r1)])
    ret = lambda k: c[i] / np.maximum(c[i - k], 1e-12) - 1.0
    ret5, ret15, ret30, ret60 = ret(5), ret(15), ret(30), ret(60)
    prior15 = c[i - 5] / np.maximum(c[i - 20], 1e-12) - 1.0
    idx5 = i[:, None] - 5 * np.arange(0, 12)[None, :]
    r5m = c[idx5] / np.maximum(c[idx5 - 5], 1e-12) - 1.0
    b5 = r5m[:, 1:]
    z_ret5 = (r5m[:, 0] - b5.mean(1)) / np.maximum(b5.std(1), 1e-4)
    pct = (r5m < r5m[:, [0]]).sum(1) / 12.0
    r15m = np.stack([c[i - 15 * k] / np.maximum(c[i - 15 * k - 15], 1e-12) - 1.0 for k in range(4)], 1)
    b15 = r15m[:, 1:]
    z_ret15 = (r15m[:, 0] - b15.mean(1)) / np.maximum(b15.std(1), 1e-3)
    tv5m = pv[idx5 + 1] - pv[idx5 - 4]
    bt = tv5m[:, 1:]
    vol_ratio = tv5m[:, 0] / np.maximum(np.median(bt, 1), 1e-9)
    z_vol = (tv5m[:, 0] - bt.mean(1)) / np.maximum(bt.std(1), 1e-9)

    def stdw(w):
        a = np.maximum(i - w, 0)
        n = np.maximum(i - a, 1)
        m = (pv1[i] - pv1[a]) / n
        return np.sqrt(np.maximum((pv2[i] - pv2[a]) / n - m * m, 0.0))
    vcontract = stdw(15) / np.maximum(stdw(60), 1e-6)
    Wh = swv(h, 60)[i - 59].max(1)
    Wl = swv(l, 60)[i - 59].min(1)
    range_pos = (c[i] - Wl) / np.maximum(Wh - Wl, 1e-9)
    dist_high60 = c[i] / np.maximum(Wh, 1e-12) - 1.0
    log_tv60 = np.log1p(pv[i + 1] - pv[i - 59])
    dint, _ = day_tod(mkt, ts)
    starts = np.where(np.concatenate([[True], dint[1:] != dint[:-1]]))[0]
    dsys = starts[np.searchsorted(starts, np.arange(L), "right") - 1]
    ret_from_open = c[i] / np.maximum(c[dsys[i]], 1e-12) - 1.0
    cs_up = np.concatenate([[0.0], np.cumsum((r1 > 0).astype(float))])
    lo = np.maximum(i - 10, 0)
    up_frac = (cs_up[i] - cs_up[lo]) / np.maximum(i - lo, 1)
    tv5_share = tv5m[:, 0] / np.maximum(pv[i + 1] - pv[i - 59], 1e-9)
    ret1_sum5 = pv1[i] - pv1[i - 5]
    feats = np.stack([ret5, ret15, ret30, ret60, z_ret5, z_ret15, pct, vol_ratio, z_vol,
                      vcontract, range_pos, dist_high60, log_tv60, ret_from_open,
                      up_frac, tv5_share, prior15, ret1_sum5], 1).astype(np.float32)
    lp = np.log(np.maximum(c[i[:, None] - np.arange(30, -1, -1)[None, :]], 1e-12))
    m = lp.mean(1, keepdims=True)
    s = lp.std(1, keepdims=True)
    shape = ((lp - m) / np.maximum(s, 1e-9)).astype(np.float32)
    return feats, shape


# ───────────────────────────────────────────────────── 후보 테이블
def build_candidates(mkt, Z, meta, bars, selfcheck_n=300):
    cfg = CFG[mkt]
    names = meta["symbols"]
    labels = list(meta["day_labels"])
    lab2idx = {x: k for k, x in enumerate(labels)}
    sym = Z["sym"].astype(np.int32)
    ts = Z["ts"].astype(np.int64)
    day = Z["day"].astype(np.int32)
    n_panel = len(ts)
    feats = Z["feats"].astype(np.float32)
    shape = Z["shape"].astype(np.float32)
    tod = Z["tod"].astype(np.int16)
    price = np.asarray(Z["price"], dtype=np.float64)
    sess = Z["sess"].copy()
    lab = np.where(Z["fwd_max"] >= TP, 1, 0).astype(np.int8)
    lab60 = lab.copy()                     # 9차 규악(60봉 창) 라벨 — 비교용 보조 지표
    lab_close = np.where(Z["fwd_cmax"] >= TP, 1, 0).astype(np.int8)

    # (1) 패널 라벨 관측성: 전방 60봉이 같은 구간에서 연속인가
    cens = np.zeros(n_panel, dtype=bool)
    for si in np.unique(sym):
        sel = np.where(sym == si)[0]
        a = bars[names[int(si)]]
        bts = a["ts"]
        k = np.minimum(np.searchsorted(bts, ts[sel]), max(len(bts) - 1, 0))
        ok = (bts[k] == ts[sel])
        kk = k + HOLD
        ok &= (kk < len(bts))
        ok[ok] &= (bts[kk[ok]] - bts[k[ok]] == 60 * HOLD)
        cens[sel] = ~ok
    lab[cens] = -1
    lab_close[cens] = -1

    # (2) 꼬리 60봉(패널이 미래 60분 때문에 잘라낸 구간) = 라벨 미관측(censored) 후보
    ex = dict(sym=[], ts=[], day=[], price=[], feats=[], shape=[], sess=[], tod=[])
    n_tail_scan = 0
    for si, nm in enumerate(names):
        a = bars[nm]
        bts, bc = a["ts"], a["c"]
        for (s0, e0) in segments(bts):
            Ls = e0 - s0
            if Ls < 122:
                continue
            i = np.arange(max(60, Ls - HOLD), Ls)
            n_tail_scan += len(i)
            pv = np.concatenate([[0.0], np.cumsum(a["tv"][s0:e0])])
            tv60 = pv[i + 1] - pv[i - 59]
            dint, tod_i = day_tod(mkt, bts[s0:e0][i])
            ss = sess_of(mkt, tod_i)
            keep = (bc[s0:e0][i] >= cfg["noise"]) & (tv60 >= cfg["floor"])
            if mkt != "UP":
                keep &= ss == cfg["sess"][0]
            if not keep.any():
                continue
            ik = i[keep]
            ft, sh = compute_feats(mkt, bts[s0:e0], a["o"][s0:e0], a["h"][s0:e0], a["l"][s0:e0],
                                   bc[s0:e0], a["v"][s0:e0], a["tv"][s0:e0], ik)
            di = []
            for d_ in dint[keep]:
                lb = day_label(d_)
                if lb not in lab2idx:
                    lab2idx[lb] = len(labels)
                    labels.append(lb)
                di.append(lab2idx[lb])
            ex["sym"].append(np.full(len(ik), si, np.int32))
            ex["ts"].append(bts[s0:e0][ik].astype(np.int64))
            ex["day"].append(np.array(di, np.int32))
            ex["price"].append(bc[s0:e0][ik])
            ex["feats"].append(ft)
            ex["shape"].append(sh)
            ex["sess"].append(ss[keep])
            ex["tod"].append(tod_i[keep].astype(np.int16))
    n_extra = 0
    if ex["ts"]:
        n_extra = int(sum(len(x) for x in ex["ts"]))
        sym = np.concatenate([sym] + ex["sym"])
        ts = np.concatenate([ts] + ex["ts"])
        day = np.concatenate([day] + ex["day"])
        price = np.concatenate([price] + ex["price"])
        feats = np.concatenate([feats] + ex["feats"])
        shape = np.concatenate([shape] + ex["shape"])
        sess = np.concatenate([sess] + ex["sess"])
        tod = np.concatenate([tod] + ex["tod"])
        lab = np.concatenate([lab, np.full(n_extra, -1, np.int8)])
        lab60 = np.concatenate([lab60, np.full(n_extra, -1, np.int8)])
        lab_close = np.concatenate([lab_close, np.full(n_extra, -1, np.int8)])
    labels = np.array(labels)
    base = (price >= cfg["noise"]) & (feats[:, 12] >= np.log1p(cfg["floor"])) & np.isin(sess, cfg["sess"])

    # 자기검증: 패널 표본 행의 피처를 원시 봉에서 재계산 → npz와 대조
    chk = dict(n=0, max_abs_diff=None, ok=None)
    #   피처 10(range_pos)은 패널이 깨끗할 때만 대조에 포함한다(2026-11-19 P0-2).
    #   수리 전 패널은 저가 60봉 창에 max()를 써서 86%가 0~1 밖이었다 → 그때는 제외.
    _rp = feats[:n_panel, 10].astype(np.float64)
    _rp_ok = float(np.nanmean((_rp >= -1e-6) & (_rp <= 1 + 1e-6))) if len(_rp) else 0.0
    include_range_pos = _rp_ok >= 0.99
    rng = np.random.RandomState(19)
    cand = np.where(base[:n_panel])[0]
    if len(cand):
        pick = cand[rng.choice(len(cand), min(selfcheck_n, len(cand)), replace=False)]
        for si in np.unique(sym[pick]):
            rows = pick[sym[pick] == si]
            a = bars[names[int(si)]]
            bts = a["ts"]
            for (s0, e0) in segments(bts):
                sel = rows[(ts[rows] >= bts[s0]) & (ts[rows] <= bts[e0 - 1])]
                if len(sel) == 0:
                    continue
                k = np.searchsorted(bts[s0:e0], ts[sel])
                ft, sh = compute_feats(mkt, bts[s0:e0], a["o"][s0:e0], a["h"][s0:e0], a["l"][s0:e0],
                                       a["c"][s0:e0], a["v"][s0:e0], a["tv"][s0:e0], k)
                # col10(range_pos)은 패널이 오염된 경우에만 대조에서 제외한다
                dd = np.abs(ft - feats[sel]).copy()
                if not include_range_pos:
                    dd[:, 10] = 0.0
                d = float(max(np.nanmax(dd), np.nanmax(np.abs(sh - shape[sel]))))
                chk["n"] += int(len(sel))
                chk["max_abs_diff"] = d if chk["max_abs_diff"] is None else max(chk["max_abs_diff"], d)
    chk["ok"] = (chk["max_abs_diff"] is not None and chk["max_abs_diff"] < 1e-3)
    chk["range_pos_included"] = bool(include_range_pos)
    chk["excluded_col"] = (None if include_range_pos else
                          "range_pos(col10): 패널 저가 60봉 창이 max()로 계산된 오염본")
    chk["range_pos_invalid_rows"] = int((np.abs(feats[:n_panel, 10]) > 1.5).sum())
    return dict(sym=sym, ts=ts, day=day, tod=tod, price=price, feats=feats, shape=shape, sess=sess,
                lab=lab, lab60=lab60, lab_close=lab_close, base=base, labels=labels,
                n_panel=n_panel, n_extra=n_extra, n_tail_scan=n_tail_scan, selfcheck=chk)


# ───────────────────────────────────────────────────── 규칙(동결)
def rule_accel(C):
    f, base = C["feats"], C["base"]
    r5, p15 = f[:, 0].astype(np.float64), f[:, 16].astype(np.float64)
    return (r5 >= 0.02) & (r5 >= 2 * p15) & base, r5


def rule_zvol25(C):
    f, base = C["feats"], C["base"]
    zv, r5 = f[:, 8].astype(np.float64), f[:, 0].astype(np.float64)
    return (zv >= 2.5) & (r5 >= 0.01) & base, zv


RULES = {
    "ACCEL": dict(fn=rule_accel, params=dict(r5_min=0.02, ratio=2.0), desc="5분 +2% & 5분수익>=2×직전15분"),
    "ZVOL2.5": dict(fn=rule_zvol25, params=dict(z_vol_min=2.5, r5_min=0.01), desc="거래대금 Z>=2.5 & 5분 +1%"),
    "ACCELxWAVE": dict(fn=None, params=dict(k=5, basis="ACCEL 신호 × IS 사건 파형 kNN cosine"),
                       desc="ACCEL 마스크를 IS 사건 파형 kNN(k=5) 점수로 순위화"),
}


def wave_scores(Tf, Ts, Xf, Xs, k=5):
    Tf = Tf / np.maximum(np.linalg.norm(Tf, axis=1, keepdims=True), 1e-9)
    Ts = Ts / np.maximum(np.linalg.norm(Ts, axis=1, keepdims=True), 1e-9)
    out = np.zeros(len(Xf), dtype=np.float32)
    kk = min(k, len(Tf))
    for a in range(0, len(Xf), CH):
        b = min(a + CH, len(Xf))
        Xn = Xf[a:b] / np.maximum(np.linalg.norm(Xf[a:b], axis=1, keepdims=True), 1e-9)
        Sn = Xs[a:b] / np.maximum(np.linalg.norm(Xs[a:b], axis=1, keepdims=True), 1e-9)
        comb = 0.5 * (Xn @ Tf.T) + 0.5 * (Sn @ Ts.T)
        if kk > 1:
            idx = np.argpartition(-comb, kk - 1, axis=1)[:, :kk]
            out[a:b] = np.take_along_axis(comb, idx, 1).mean(1)
        else:
            out[a:b] = comb.max(1)
    return out


def wave_rule(C, mkt, Z):
    cfg = CFG[mkt]
    f, base = C["feats"], C["base"]
    sym, ts, labels = C["sym"], C["ts"], C["labels"]
    ev_s, ev_t, ev_d = Z["ev_sym"], Z["ev_ts"], Z["ev_day"]
    is_ev = np.where(np.isin(labels[ev_d], cfg["IS"]))[0]
    is_per = np.isin(labels[C["day"]], cfg["IS"])
    ISm = base & is_per
    mu = np.nanmedian(f[ISm], 0)
    sd = np.maximum(np.nanpercentile(f[ISm], 75, 0) - np.nanpercentile(f[ISm], 25, 0), 1e-6)

    def zf(X):
        return np.clip((X - mu) / sd, -5, 5)
    tf, tsh = [], []
    for k in is_ev:
        cand = np.where((sym == ev_s[k]) & (np.abs(ts - (int(ev_t[k]) - 900)) <= 600) & base)[0]
        if len(cand) == 0:
            continue
        j = cand[np.argmin(np.abs(ts[cand] - (int(ev_t[k]) - 900)))]
        tf.append(zf(f[j:j + 1])[0])
        tsh.append(C["shape"][j])
    if len(tf) < 10:
        return None, len(tf)
    Tf = np.array(tf, dtype=np.float32)
    Ts = np.array(tsh, dtype=np.float32)
    n = len(ts)
    wsc = np.zeros(n, dtype=np.float32)
    for a in range(0, n, CH):
        b = min(a + CH, n)
        wsc[a:b] = wave_scores(Tf, Ts, zf(f[a:b]), C["shape"][a:b])
    mask, _ = rule_accel(C)
    # 동결 템플릿 추출용 진단 훅(2026-11-19): 계산 결과는 그대로 두고, 실시간
    # 전진검증 트랙(`US_WAVE_RANK`)이 **평가와 완전히 같은** 템플릿·mu/sd를
    # 얼릴 수 있도록 이번 실행의 내부값만 복사해 둔다.
    WAVE_DEBUG.update(dict(mu=mu, sd=sd, Tf=Tf, Ts=Ts, score=wsc.astype(np.float64),
                           mask=mask, is_per=is_per, labels=labels,
                           is_oos=np.isin(labels[C["day"]], cfg["OOS"]),
                           lab=C["lab"],
                           ts=C["ts"], sym=C["sym"], n_templates=len(tf)))
    return (mask, wsc.astype(np.float64)), len(tf)


def code_hash(rn):
    r = RULES[rn]
    src = inspect.getsource(r["fn"]) if r["fn"] is not None else inspect.getsource(wave_rule)
    h = hashlib.sha256()
    h.update(src.encode())
    h.update(json.dumps(r["params"], sort_keys=True).encode())
    h.update(json.dumps(dict(TP=TP, SL=SL, HOLD=HOLD), sort_keys=True).encode())
    return h.hexdigest()[:16]


# ───────────────────────────────────────────────────── 온라인 선택
def cd_ok(hist, s, t, cd):
    arr = hist.get(s)
    if not arr:
        return True
    j = bisect.bisect_left(arr, t)
    if j < len(arr) and arr[j] - t < cd:
        return False
    if j > 0 and t - arr[j - 1] < cd:
        return False
    return True


def sel_fifo(idx, day, ts, sym, budget, cd):
    if len(idx) == 0:
        return np.array([], np.int64)
    order = idx[np.lexsort((ts[idx], day[idx]))]
    out, hist, cur, used = [], {}, None, 0
    for i in order:
        d = int(day[i])
        if d != cur:
            cur, used = d, 0
        if used >= budget:
            continue
        s, t = int(sym[i]), int(ts[i])
        if not cd_ok(hist, s, t, cd):
            continue
        hist.setdefault(s, []).append(t)
        out.append(int(i))
        used += 1
    return np.array(out, np.int64)


def sel_threshold(idx, score, day, ts, sym, thr, cd):
    if len(idx) == 0:
        return np.array([], np.int64)
    order = idx[np.lexsort((ts[idx], day[idx]))]
    out, hist = [], {}
    for i in order:
        if not (score[i] >= thr):
            continue
        s, t = int(sym[i]), int(ts[i])
        if not cd_ok(hist, s, t, cd):
            continue
        hist.setdefault(s, []).append(t)
        out.append(int(i))
    return np.array(out, np.int64)


def sel_rank(idx, score, day, ts, sym, budget, cd):
    if len(idx) == 0:
        return np.array([], np.int64)
    order = idx[np.lexsort((ts[idx], day[idx]))]
    out, hist, heap, cur = [], {}, [], None
    for i in order:
        d = int(day[i])
        if d != cur:
            cur, heap = d, []
        sc = float(score[i])
        if len(heap) < budget:
            heapq.heappush(heap, sc)
            fire = True
        else:
            fire = sc > heap[0]
            if fire:
                heapq.heapreplace(heap, sc)
        if not fire:
            continue
        s, t = int(sym[i]), int(ts[i])
        if not cd_ok(hist, s, t, cd):
            continue
        hist.setdefault(s, []).append(t)
        out.append(int(i))
    return np.array(out, np.int64)


def cooldown_violations(sel, ts, sym, cd):
    by = collections.defaultdict(list)
    for i in sel:
        by[int(sym[i])].append(int(ts[i]))
    n = 0
    for arr in by.values():
        a = np.sort(np.array(arr, dtype=np.int64))
        if len(a) < 2:
            continue
        j = np.searchsorted(a, a + cd, "left")
        n += int((j - np.arange(len(a)) - 1).sum())
    return n


def thr_from_is(sig_is, score, n_is_days, B):
    if len(sig_is) == 0:
        return None
    q = min(len(sig_is), max(B * n_is_days, 1))
    return float(np.sort(score[sig_is])[::-1][q - 1])


# ───────────────────────────────────────────────────── 사건·공통 분모
def eval_events(mkt, Z, C):
    cfg = CFG[mkt]
    ev_t = Z["ev_ts"].astype(np.int64)
    ev_s = Z["ev_sym"].astype(np.int32)
    ev_d = Z["ev_day"].astype(np.int32)
    ev_m = Z["ev_move"].astype(np.float64)
    dense = Z["ev_dense"].astype(bool)
    lab_d = C["labels"][ev_d]
    per = np.where(np.isin(lab_d, cfg["IS"]), "IS",
                   np.where(np.isin(lab_d, cfg["OOS"]), "OOS", "OUT"))
    in_per = per != "OUT"
    bast = collections.defaultdict(list)
    for i in np.where(C["base"])[0]:
        bast[int(C["sym"][i])].append(int(C["ts"][i]))
    for s in bast:
        bast[s].sort()
    det = np.zeros(len(ev_t), bool)
    for k in range(len(ev_t)):
        arr = bast.get(int(ev_s[k]))
        if not arr:
            continue
        a = bisect.bisect_right(arr, int(ev_t[k]) - 3600)
        b = bisect.bisect_left(arr, int(ev_t[k]))
        det[k] = b > a
    evalc = in_per & dense & det          # 공통 분모(규칙 무관)
    return dict(t=ev_t, s=ev_s, d=ev_d, m=ev_m, dense=dense, per=per, in_per=in_per,
                det=det, evalc=evalc, cens_ev=in_per & ~evalc)


def cover(sel, ts, sym, ev, mask):
    by = collections.defaultdict(list)
    for i in sel:
        by[int(sym[i])].append(int(ts[i]))
    for s in by:
        by[s].sort()
    cov = np.zeros(len(ev["t"]), bool)
    ours = {}
    for k in np.where(mask)[0]:
        arr = by.get(int(ev["s"][k]))
        if not arr:
            continue
        e = int(ev["t"][k])
        j = bisect.bisect_right(arr, e) - 1
        if j >= 0 and e - arr[j] <= 3600:
            cov[k] = True
            ours[k] = arr[j]
    return cov, ours


# ───────────────────────────────────────────────────── 매매 시뮬
def sim_detail(bars, names, sel, ts, sym, mkt, delays):
    """idx -> {d: (net%, code, hold, entry_ts)}. 규칙: t+d 종가 진입, 60분 내 +5%/-3% 손절우선."""
    fee = FEE[mkt] * 100.0
    out = collections.defaultdict(dict)
    cens = {}
    for d in delays:
        cens[d] = 0
        for i in sel:
            a = bars[names[int(sym[i])]]
            bts, bh, bl, bc = a["ts"], a["h"], a["l"], a["c"]
            k = int(np.searchsorted(bts, int(ts[i])))
            if k >= len(bts) or bts[k] != int(ts[i]):
                cens[d] += 1
                continue
            ke = k + d
            if ke + HOLD >= len(bts) or bts[ke] - bts[k] != 60 * d or bts[ke + HOLD] - bts[ke] != 60 * HOLD:
                cens[d] += 1
                continue
            ent = bc[ke]
            hh, ll = bh[ke + 1:ke + HOLD + 1], bl[ke + 1:ke + HOLD + 1]
            it = np.nonzero(hh >= ent * (1 + TP))[0]
            isl = np.nonzero(ll <= ent * (1 - SL))[0]
            ktp = int(it[0]) + 1 if len(it) else 10 ** 6
            ksl = int(isl[0]) + 1 if len(isl) else 10 ** 6
            if ktp < ksl:
                gross, code, hold = TP * 100, "tp", ktp
            elif ksl < ktp:
                gross, code, hold = -SL * 100, "sl", ksl
            else:                       # 둘 다 미도달(또는 동일 봉 동시 → 손절 우선은 위 분기에서)
                gross, code, hold = (bc[ke + HOLD] / ent - 1) * 100, "time", HOLD
            out[int(i)][d] = (gross - fee, code, hold, int(bts[ke]))
    return out, cens


def sim_stats(det, d):
    rows = [(v[d][0], v[d][1], v[d][2]) for v in det.values() if d in v]
    if not rows:
        return dict(n=0)
    net = np.array([r[0] for r in rows])
    c = collections.Counter(r[1] for r in rows)
    return dict(n=len(net), mean_net=round(float(net.mean()), 4), median_net=round(float(np.median(net)), 4),
                win=round(float((net > 0).mean()), 4), tp=round(c.get("tp", 0) / len(rows), 4),
                sl=round(c.get("sl", 0) / len(rows), 4), time=round(c.get("time", 0) / len(rows), 4),
                hold_med=float(np.median([r[2] for r in rows])),
                net_p10=round(float(np.percentile(net, 10)), 3), net_p90=round(float(np.percentile(net, 90)), 3))


def fail_code_of(C, i, code, mkt):
    if C["lab"][i] < 0:
        return "censored"
    if C["feats"][i, 12] < np.log1p(CFG[mkt]["floor"]):
        return "low_liq"
    ignited = C["feats"][i, 3] >= 0.03
    if code == "sl":
        return "sl_first" if not ignited else "chase_high"
    if code == "time":
        return "chase_high" if ignited else "no_surge"
    return None


# ───────────────────────────────────────────────────── 시장 평가
def run_market(mkt, rules):
    t0 = time.time()
    cfg = CFG[mkt]
    z = np.load(f"{PD19}/{mkt}.npz")
    Z = {k: z[k] for k in z.files}
    meta = json.load(open(f"{PD19}/{mkt}_meta.json"))
    names = meta["symbols"]
    bars = load_bars(mkt)
    missing = [n for n in names if n not in bars]
    assert not missing, f"패널 종목이 DB에 없음: {missing[:5]}"
    drift = [n for n in bars if n not in set(names)]     # 패널 이후 DB에 추가된 종목(연구 대상 밖)
    C = build_candidates(mkt, Z, meta, bars)
    labels = C["labels"]
    is_per = np.isin(labels[C["day"]], cfg["IS"])
    oos_per = np.isin(labels[C["day"]], cfg["OOS"])
    in_split = is_per | oos_per
    ev = eval_events(mkt, Z, C)
    out = dict(market=mkt, n_cand_panel=C["n_panel"], n_cand_tail=C["n_extra"],
               db_symbol_drift=len(drift), db_symbol_drift_names=drift[:20],
               n_tail_scanned=C["n_tail_scan"], n_censored=int((C["lab"] < 0).sum()),
               n_base=int(C["base"].sum()), n_base_is=int((C["base"] & is_per).sum()),
               n_base_oos=int((C["base"] & oos_per).sum()), selfcheck=C["selfcheck"],
               fee_round_trip_pct=FEE[mkt] * 100, tp=TP, sl=SL, hold_min=HOLD,
               events=dict(total=int(ev["in_per"].sum()), dense=int((ev["in_per"] & ev["dense"]).sum()),
                           detectable=int(ev["evalc"].sum()),
                           detectable_det_only=int((ev["in_per"] & ev["det"]).sum()),
                           detectable_is=int((ev["evalc"] & (ev["per"] == "IS")).sum()),
                           detectable_oos=int((ev["evalc"] & (ev["per"] == "OOS")).sum()),
                           det_only_is=int(((ev["in_per"] & ev["det"]) & (ev["per"] == "IS")).sum()),
                           det_only_oos=int(((ev["in_per"] & ev["det"]) & (ev["per"] == "OOS")).sum()),
                           censored=int(ev["cens_ev"].sum())),
               rules={}, event_rows=[], signals={})
    for rn in rules:
        t1 = time.time()
        if rn == "ACCELxWAVE":
            rw, n_tpl = wave_rule(C, mkt, Z)
            if rw is None:
                out["rules"][rn] = dict(error="wave_templates<10", wave_templates=n_tpl)
                continue
            mask, score = rw
            extra = dict(wave_templates=n_tpl)
        else:
            mask, score = RULES[rn]["fn"](C)
            extra = {}
        sig = np.where(mask & in_split)[0]
        rec = dict(rule_id=rn, params=RULES[rn]["params"], desc=RULES[rn]["desc"],
                   code_hash=code_hash(rn), n_signal=int(len(sig)),
                   n_signal_is=int((mask & is_per).sum()), n_signal_oos=int((mask & oos_per).sum()),
                   n_signal_censored=int((mask & in_split & (C["lab"] < 0)).sum()),
                   configs={}, **extra)
        prim = {}
        tasks = []
        for per, pdm, nd in (("IS", is_per, len(cfg["IS"])), ("OOS", oos_per, len(cfg["OOS"]))):
            sidx = np.where(mask & pdm)[0]
            for B in BUDGETS:
                for how in ("fifo", "rank"):
                    tasks.append((per, nd, B, how, CD_PRIMARY, None, sidx, pdm))
                if per == "OOS":
                    thr = thr_from_is(np.where(mask & is_per)[0], score, len(cfg["IS"]), B)
                    if thr is not None:
                        tasks.append((per, nd, B, "threshold", CD_PRIMARY, thr, sidx, pdm))
            tasks.append((per, nd, 10, "fifo", CD_ALT, None, sidx, pdm))
        for (per, nd, B, how, cd, thr, sidx, pdm) in tasks:
            if how == "fifo":
                sel = sel_fifo(sidx, C["day"], C["ts"], C["sym"], B, cd)
            elif how == "rank":
                sel = sel_rank(sidx, score, C["day"], C["ts"], C["sym"], B, cd)
            else:
                sel = sel_threshold(sidx, score, C["day"], C["ts"], C["sym"], thr, cd)
            lab_s = C["lab"][sel]
            known = lab_s >= 0
            cov, _ = cover(sel, C["ts"], C["sym"], ev, ev["evalc"])
            cov_loose, _ = cover(sel, C["ts"], C["sym"], ev, ev["det"] & ev["in_per"])
            dp = ev["evalc"] & (ev["per"] == per)
            dpl = ev["in_per"] & ev["det"] & (ev["per"] == per)
            covp = cov & dp
            key = f"{per}|{how}|B{B}|cd{cd // 60}m"
            nl = int(known.sum())
            ncv = int((~known).sum())
            st = dict(n=int(len(sel)), per_day=round(len(sel) / nd, 2), method=how, budget=B,
                      cooldown_sec=cd, period=per,
                      cooldown_violations=int(cooldown_violations(sel, C["ts"], C["sym"], cd)),
                      labeled=nl, censored_selected=ncv,
                      tp=int((lab_s == 1).sum()),
                      precision=round(float(lab_s[known].mean()), 4) if known.any() else None,
                      precision_worst=round(float((lab_s == 1).sum() / (nl + ncv)), 4) if (nl + ncv) else None,
                      precision_best=round(float(((lab_s == 1).sum() + ncv) / (nl + ncv)), 4) if (nl + ncv) else None,
                      tp_close=int((C["lab_close"][sel][known] == 1).sum()),
                      precision_close=round(float(C["lab_close"][sel][known].mean()), 4) if known.any() else None,
                      n_60row=int((C["lab60"][sel] >= 0).sum()),
                      precision_60row=round(float(C["lab60"][sel][C["lab60"][sel] >= 0].mean()), 4)
                      if (C["lab60"][sel] >= 0).any() else None,
                      covered=int(covp.sum()), denom=int(dp.sum()),
                      recall_common_den=round(float(covp.sum() / max(int(dp.sum()), 1)), 4),
                      covered_det=int((cov_loose & dpl).sum()), denom_det=int(dpl.sum()),
                      recall_det=round(float((cov_loose & dpl).sum() / max(int(dpl.sum()), 1)), 4),
                      denom_all=int(ev["evalc"].sum()),
                      thr=round(thr, 4) if thr is not None else None)
            det, cens = sim_detail(bars, names, sel, C["ts"], C["sym"], mkt,
                                   DELAYS if (how == "fifo" and B == 10 and cd == CD_PRIMARY) else (0,))
            st["ev"] = {f"d{d}": dict(sim_stats(det, d), censored=cens[d]) for d in
                        (DELAYS if (how == "fifo" and B == 10 and cd == CD_PRIMARY) else (0,))}
            rec["configs"][key] = st
            if how == "fifo" and B == 10 and cd == CD_PRIMARY:
                prim[per] = (sel, det, cov)
        # 주 설정(양 기간 fifo B10 cd30) 합친 선택·포착
        sel_all, det_all = [], {}
        cov_all = np.zeros(len(ev["t"]), bool)
        for per, (sel_p, det_p, cov_p) in prim.items():
            dp = ev["per"] == per
            cov_all |= (cov_p & dp)
            det_all.update(det_p)
            sel_all.extend(int(x) for x in sel_p)
        prim_sel = (np.array(sel_all, np.int64), det_all, cov_all)
        _ours = cover(np.array(sel_all, np.int64), C["ts"], C["sym"], ev, ev["evalc"])[1]
        rec["event_capture"] = [[names[int(ev["s"][k])], int(ev["t"][k]), int(cov_all[k]),
                                 int((ev["t"][k] - _ours[k]) // 60) if k in _ours else None]
                                for k in np.where(ev["evalc"])[0]]
        # P0-3(2026-11-19): 사전 포착 성공은 **decision_at(신호봉 마감 = bar_ts+60) 이후에
        #   시작한 사건**만 인정한다. 같은 분(0분)·직전 봉에 시작한 사건은 확정 전에 이미
        #   움직인 사후 추격이므로 strict에서 0으로 센다. 기존 event_capture는 그대로 보존한다.
        rec["event_capture_strict"] = [
            [names[int(ev["s"][k])], int(ev["t"][k]),
             int(bool(cov_all[k]) and (int(ev["t"][k]) - int(_ours[k])) > 60),
             int((ev["t"][k] - _ours[k]) // 60) if k in _ours else None]
            for k in np.where(ev["evalc"])[0]]
        # 실패 원인·패턴(주 설정 기준: 원시 신호 전체 + 선택분)
        rec["failures"] = failure_summary(C, sig, mkt, prim_sel)
        # 원장 적재용 신호(IS/OOS 전체 신호, 라벨·선택 여부)
        sel_set = set(int(x) for x in sel_all)
        out["signals"][rn] = [[names[int(C["sym"][i])], int(C["ts"][i]), int(C["lab"][i]),
                               1 if int(i) in sel_set else 0,
                               round(float(score[i]), 4) if np.isfinite(score[i]) else None,
                               str(labels[C["day"][i]])]
                              for i in sig]
        out["rules"][rn] = rec
        rec["build_s"] = round(time.time() - t1, 1)
        c0 = rec["configs"].get("OOS|fifo|B10|cd30m", {})
        print(f"  {mkt} {rn}: sig={len(sig)} tpl={extra.get('wave_templates')} "
              f"OOS_B10 prec={c0.get('precision')} rec={c0.get('recall_common_den')} "
              f"ev0={c0.get('ev', {}).get('d0', {}).get('mean_net')} viol={c0.get('cooldown_violations')} "
              f"{time.time() - t1:.1f}s", flush=True)
        if rn == "ACCEL" and prim_sel is not None:
            sel, det, cov = prim_sel
            _ours = cover(sel, C["ts"], C["sym"], ev, ev["evalc"])[1]
            for k in np.where(ev["evalc"])[0]:
                nets = {}
                ev_code = None
                if cov[k]:
                    # 덮은 신호(=선택)의 순손익
                    arr = [(int(C["ts"][i]), i) for i in sel if int(C["sym"][i]) == int(ev["s"][k])
                           and int(C["ts"][i]) <= int(ev["t"][k]) and int(ev["t"][k]) - int(C["ts"][i]) <= 3600]
                    i0 = max(arr)[1] if arr else None
                    if i0 is not None and i0 in det:
                        nets = {f"d{d}": round(float(det[i0][d][0]), 4) for d in DELAYS if d in det[i0]}
                        ev_code = fail_code_of(C, i0, det[i0][0][1], mkt)
                out["event_rows"].append(dict(
                    symbol=names[int(ev["s"][k])], event_ts=int(ev["t"][k]),
                    day=str(labels[ev["d"][k]]), move=round(float(ev["m"][k]), 4),
                    detectable=True, captured=bool(cov[k]),
                    lead_min=int((ev["t"][k] - _ours[k]) // 60) if k in _ours else None,
                    net=nets, code=(ev_code if cov[k] else None),
                    outcome=("success" if cov[k] else "not_captured")))
    out["build_s"] = round(time.time() - t0, 1)
    return out


def failure_summary(C, sig, mkt, prim):
    ok = sig[C["lab"][sig] >= 0]
    codes = collections.Counter()
    cb = {}
    if prim is not None:
        for i, v in prim[1].items():
            cb[i] = fail_code_of(C, i, v[0][1], mkt) if 0 in v else None
    for i in ok:
        if C["lab"][i] == 1:
            continue
        c = cb.get(int(i))
        if c is None:
            ignited = C["feats"][i, 3] >= 0.03
            c = "chase_high" if ignited else "no_surge"
        codes[c] += 1
    dims = collections.defaultdict(lambda: [0, 0])
    for i in ok:
        good = C["lab"][i] == 1
        ign = C["feats"][i, 3] >= 0.03
        for dim, b in (("ignited60", ">=3%" if ign else ("0~3%" if C["feats"][i, 3] > 0 else "<0")),
                       ("hour", str(int(C["tod"][i]) // 60)),
                       ("z_vol", ">=2.5" if C["feats"][i, 8] >= 2.5 else "<2.5")):
            d = dims[f"{dim}|{b}"]
            d[0] += 1
            d[1] += 0 if good else 1
    return dict(n_labeled=int(len(ok)), codes=dict(codes),
                dims={k: dict(n=v[0], fail=v[1], rate=round(v[1] / v[0], 4) if v[0] else None)
                      for k, v in sorted(dims.items())})


# ─────────────────────────────────────── 사전포착 6지표(18차 P0-2)
KNOWLEDGE = f"{WS}/research/knowledge.db"
PRECAP_BUDGET, PRECAP_CD = 10, 1800          # event_capture 적재 기준(주 설정)
SCORE_STATE = f"{WS}/scheduled-actions/📊-업비트-전진검증-채점/state"


def live_receive_lags(market="UP"):
    """전진 장부에 **실측**된 (봉 마감 → first_received) 지연(초) 분포.

    재생 원장(`event_capture`)에는 first_received_at 자체가 없다 → 실시간 구간에서만 잰다.
    verified_live = first_received_exact=1 & 지연 ≤360초. 지연 관측(delayed)은 분리해 센다.
    """
    import glob as _glob
    pats = {"UP": [f"{SCORE_STATE}/forward_trades*.json"],
            "US": [f"{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades*.json"],
            "KR": [f"{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades*.json"]}.get(
                market, [f"{SCORE_STATE}/forward_trades*.json"])
    ver, dly, per = [], [], {}
    for p in sorted(sum((_glob.glob(x) for x in pats), [])):
        try:
            d = json.load(open(p))
        except Exception:
            continue
        track = d.get("track") or p.split("/")[-1]
        for b in ("pending", "open", "closed"):
            for t in d.get(b) or []:
                sb, fr = t.get("signal_bar_epoch"), t.get("first_received_epoch")
                if sb is None or fr is None:
                    continue
                lag = float(fr) - (float(sb) + 60.0)          # 봉 마감 기준
                if lag < 0:
                    lag = 0.0
                rec = per.setdefault(track, [])
                rec.append(lag)
                if t.get("first_received_exact") and lag <= 360:
                    ver.append(lag)
                else:
                    dly.append(lag)

    def st(v):
        if not v:
            return dict(n=0)
        v = sorted(v)
        return dict(n=len(v), mean=round(sum(v) / len(v), 1), p10=round(v[int(len(v) * .1)], 1),
                    median=round(v[len(v) // 2], 1), p90=round(v[int(len(v) * .9)], 1), max=round(v[-1], 1))

    return dict(verified_live=st(ver), delayed_observation=st(dly),
                verified_live_raw=[round(x, 1) for x in ver],
                per_track={k: st(v) for k, v in sorted(per.items())},
                note="지연=first_received_epoch-(signal_bar_epoch+60). 장부에 실측된 값만")


def precapture_metrics(market="UP", rules=("ACCEL", "ZVOL2.5"), draws=2000, seed=20261120):
    """동일 OOS 분모에서 사전포착을 **6가지 기준으로 분리** 산출(18차 P0-2).

      m1 bar_close_at  : 이론 상한. 사건이 신호봉 마감(ts+60) **이후** 시작(lead≥1)
      m2 first_received: 실제 데이터가 손에 들어온 시각 기준. 재생 원장엔 실측이 없어
                         **실시간 실측 지연분포로 시뮬레이션**하고 `measured=False`로 표시한다
      m3 decision_at   : 체결 결정 시각 기준(사건이 결정 **이후** 시작, lead≥2) — 엄격
      m4/m5/m6         : 사건 시작 5/10/20분 이상 **전** 포착(lead≥5/10/20)
    """
    import random
    rnd = random.Random(seed)
    oos = set(CFG[market]["OOS"])
    c = sqlite3.connect("file:%s?mode=ro" % KNOWLEDGE, uri=True)
    lags = live_receive_lags(market)
    pool = lags.get("verified_live_raw") or []       # 실측 표본을 그대로 복원추출(bootstrap)
    out = dict(market=market, denominator_days=CFG[market]["OOS"], rules={},
               live_lags=lags, generated_at=time.strftime("%Y-%m-%d %H:%M:%S"))
    for rid in rules:
        rows = c.execute(
            "select symbol, event_ts, captured, lead_min from event_capture"
            " where market=? and rule_id=? and budget=? and cooldown_sec=?",
            (market, rid, PRECAP_BUDGET, PRECAP_CD)).fetchall()
        _kst = datetime.timezone(datetime.timedelta(hours=9))
        o = [r for r in rows
             if datetime.datetime.fromtimestamp(r[1], _kst).strftime("%Y-%m-%d") in oos]
        n = len(o)
        cap = [r for r in o if r[2]]
        m1 = [r for r in cap if (r[3] or 0) >= 1]
        m3 = [r for r in cap if (r[3] or 0) >= 2]
        exc = [dict(symbol=r[0], event_kst=datetime.datetime.fromtimestamp(r[1], _kst).strftime("%Y-%m-%d %H:%M"),
                    lead_min=r[3],
                    reason=("사건이 신호봉 안에서 시작(lead=0) — 봉 마감 전" if (r[3] or 0) == 0 else
                            "사건이 결정 시각(봉 마감)과 같은 분에 시작(lead=1) — '이후'가 아님"))
               for r in cap if (r[3] or 0) < 2]
        # m2: 실측 지연분포로 시뮬레이션 (lead*60 > 60 + lag)
        sim = []
        if pool:
            for _ in range(draws):
                lg = rnd.choice(pool)
                sim.append(sum(1 for r in cap if (r[3] or 0) * 60 > 60 + lg))
        det = {}
        for name, lg in (("p10", lags["verified_live"].get("p10")),
                         ("median", lags["verified_live"].get("median")),
                         ("p90", lags["verified_live"].get("p90"))):
            if lg is not None and lags["verified_live"].get("n"):
                det[name] = sum(1 for r in cap if (r[3] or 0) * 60 > 60 + lg)
        out["rules"][rid] = dict(
            n_oos=n, captured=len(cap), captured_pct=round(100.0 * len(cap) / n, 1) if n else None,
            m1_bar_close_at=len(m1), m1_pct=round(100.0 * len(m1) / n, 1) if n else None,
            m2_first_received_sim=(dict(mean=round(sum(sim) / len(sim), 2),
                                        p10=sorted(sim)[int(len(sim) * .1)],
                                        p90=sorted(sim)[int(len(sim) * .9)]) if sim else None),
            m2_first_received_deterministic=det, m2_measured=False,
            m3_decision_at=len(m3), m3_pct=round(100.0 * len(m3) / n, 1) if n else None,
            m4_lead5=sum(1 for r in cap if (r[3] or 0) >= 5),
            m5_lead10=sum(1 for r in cap if (r[3] or 0) >= 10),
            m6_lead20=sum(1 for r in cap if (r[3] or 0) >= 20),
            lead_hist=dict(sorted(collections.Counter(r[3] for r in cap).items())),
            excluded_events=exc, excluded_n=len(exc),
            note="m2는 실측 지연분포 기반 시뮬레이션([unmeasured] 실제 event-level first_received)")
    c.close()
    return out


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default="ALL")
    ap.add_argument("--rules", default="")
    ap.add_argument("--out", default=OUT_JSON)
    ap.add_argument("--precapture", action="store_true",
                    help="P0-2 사전포착 6지표만 산출(가벼움·재계산 없음)")
    ap.add_argument("--precapture-json", default=f"{WS}/research/precapture_metrics_20261120.json")
    a = ap.parse_args()
    if a.precapture:
        doc = dict(meta=dict(version=VERSION, generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
                             source="research/knowledge.db event_capture(mode=ro) + 전진 장부 실측 지연"),
                   markets={m: precapture_metrics(m) for m in (["UP", "KR", "US"] if a.market == "ALL"
                                                               else [a.market])})
        json.dump(doc, open(a.precapture_json, "w"), ensure_ascii=False, indent=1)
        for m, dm in doc["markets"].items():
            for rid, r in dm["rules"].items():
                print("%s %-8s OOS %d | bar_close %d | first_recv(sim) %s | decision %d | >=5 %d >=10 %d >=20 %d | 제외 %d"
                      % (m, rid, r["n_oos"], r["m1_bar_close_at"], r["m2_first_received_sim"],
                         r["m3_decision_at"], r["m4_lead5"], r["m5_lead10"], r["m6_lead20"],
                         r["excluded_n"]))
        print("saved", a.precapture_json)
        sys.exit(0)
    mkts = ["UP", "KR", "US"] if a.market == "ALL" else [a.market]
    rules = [x for x in a.rules.split(",") if x] or list(RULES.keys())
    res = dict(meta=dict(version=VERSION, generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
                         fees=FEE, tp=TP, sl=SL, hold=HOLD, delays=list(DELAYS), budgets=list(BUDGETS),
                         cooldown_primary=CD_PRIMARY, cooldown_alt=CD_ALT, markets=mkts, rules=rules,
                         cfg={m: CFG[m] for m in mkts},
                         source=f"{PD19}/*.npz + 운영 DB mode=ro",
                         rules_frozen={r: dict(params=RULES[r]["params"], desc=RULES[r]["desc"],
                                               code_hash=code_hash(r)) for r in rules}),
               markets={}, checks={})
    for m in mkts:
        print(f"[{m}] start", flush=True)
        res["markets"][m] = run_market(m, rules)
        o = res["markets"][m]
        viol = sum(v["cooldown_violations"] for r in o["rules"].values() for v in r.get("configs", {}).values())
        dens = set(v["denom_all"] for r in o["rules"].values() for v in r.get("configs", {}).values())
        res["checks"][m] = dict(cooldown_violations_total=int(viol),
                                denominators_identical=bool(len(dens) == 1), denominator=sorted(dens),
                                selfcheck_ok=o["selfcheck"]["ok"],
                                selfcheck_max_diff=o["selfcheck"]["max_abs_diff"],
                                n_configs=int(sum(len(r.get("configs", {})) for r in o["rules"].values())))
        print(f"[{m}] done viol={viol} denom={sorted(dens)} {o['build_s']}s", flush=True)
    json.dump(res, open(a.out, "w"), ensure_ascii=False, indent=1)
    print("saved", a.out)
