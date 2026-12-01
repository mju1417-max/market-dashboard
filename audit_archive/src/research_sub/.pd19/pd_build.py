#!/usr/bin/env python3
"""Z-score/파형유사도/시퀀스 발굴 — 후보·피처·라벨·사건 생성 (시장별 1회).

산출: <WORKSPACE>/research/.pd19/{MKT}.npz + {MKT}_meta.json
  cand: sym, ts, day, tod, sess, price, feats(F), shape(31), fwd_max, fwd_close, t_t5
  ev:   ev_ts, ev_sym, ev_day, ev_move
읽기 전용(mode=ro)만 사용. 운영 코드·DB 무수정.
"""
import sys, json, time, os, argparse
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as swv
sys.path.insert(0, "<WORKSPACE>/research/.pd19")
import panel as P

OUT = "<WORKSPACE>/research/.pd19"
LEGACY_RANGE_POS = False   # 감사 재현용: 수정 전(max() 저가창) 패널을 같은 데이터로 다시 만든다
FN = ["ret5","ret15","ret30","ret60","z_ret5","z_ret15","pct_ret5","vol_ratio","z_vol",
      "vcontract","range_pos","dist_high60","log_tv60","ret_from_open","up_frac","tv5_share",
      "prior15","ret1_sum5"]
CH = 80000

def day_tod(mkt, ts):
    """벡터화된 (세션일 정수, 분단위 시각)."""
    ts = np.asarray(ts, dtype=np.int64)
    if mkt == "US":
        x = ts - 5*3600
        day = x // 86400
        tod = (x % 86400) // 60
        pre = tod < 240           # 04:00 ET 이전은 전일 세션
        day = day - pre.astype(np.int64)
    else:
        x = ts + 9*3600
        day = x // 86400
        tod = (x % 86400) // 60
    return day, tod.astype(np.int16)

def chunk_max(W, idx):
    out = np.empty(len(idx))
    for a in range(0, len(idx), CH):
        b = min(a+CH, len(idx))
        out[a:b] = W[idx[a:b]].max(1)
    return out

def chunk_min(W, idx):
    """60봉 최저가(창 최소). 2026-11-19 수리: 저가 배열에는 max()가 아니라 min()이다.

    `LEGACY_RANGE_POS=True`(감사 재현 전용)면 수정 전과 똑같이 max()를 쓴다 — 오염 패널과
    깨끗한 패널을 **같은 데이터**로 비교해 버그의 영향만 분리하기 위해서다.
    """
    out = np.empty(len(idx))
    fn = np.max if LEGACY_RANGE_POS else np.min
    for a in range(0, len(idx), CH):
        b = min(a+CH, len(idx))
        out[a:b] = fn(W[idx[a:b]], axis=1)
    return out

def chunk_argmax_hit(W, idx, thr):
    off = np.full(len(idx), -1, dtype=np.int16)
    for a in range(0, len(idx), CH):
        b = min(a+CH, len(idx))
        blk = W[idx[a:b]] >= thr[a:b, None]
        any_ = blk.any(1)
        off[a:b] = np.where(any_, blk.argmax(1)+1, -1)
    return off

def build_segment(mkt, ts, o, h, l, c, v, tv):
    L = len(ts)
    if L < 122:
        return None
    i = np.arange(60, L-60)
    r1 = np.diff(np.log(np.maximum(c, 1e-12)))
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    pv1 = np.concatenate([[0.0], np.cumsum(r1)])
    pv2 = np.concatenate([[0.0], np.cumsum(r1*r1)])

    def ret(k):
        return c[i]/np.maximum(c[i-k], 1e-12) - 1.0
    ret5, ret15, ret30, ret60 = ret(5), ret(15), ret(30), ret(60)
    prior15 = c[i-5]/np.maximum(c[i-20], 1e-12) - 1.0

    idx5 = i[:, None] - 5*np.arange(0, 12)[None, :]
    r5m = c[idx5]/np.maximum(c[idx5-5], 1e-12) - 1.0
    base = r5m[:, 1:]
    z_ret5 = (r5m[:, 0]-base.mean(1))/np.maximum(base.std(1), 1e-4)
    pct = (r5m < r5m[:, [0]]).sum(1)/12.0

    r15m = np.stack([c[i-15*k]/np.maximum(c[i-15*k-15], 1e-12)-1.0 for k in range(0, 4)], 1)
    b15 = r15m[:, 1:]
    z_ret15 = (r15m[:, 0]-b15.mean(1))/np.maximum(b15.std(1), 1e-3)

    tv5m = pv[idx5+1]-pv[idx5-4]
    bt = tv5m[:, 1:]
    vol_ratio = tv5m[:, 0]/np.maximum(np.median(bt, 1), 1e-9)
    z_vol = (tv5m[:, 0]-bt.mean(1))/np.maximum(bt.std(1), 1e-9)

    def stdw(w):
        a = np.maximum(i-w, 0); b = i
        n = np.maximum(b-a, 1)
        m = (pv1[b]-pv1[a])/n
        return np.sqrt(np.maximum((pv2[b]-pv2[a])/n - m*m, 0.0))
    vcontract = stdw(15)/np.maximum(stdw(60), 1e-6)

    Wh = swv(h, 60); Wl = swv(l, 60)
    maxh60 = chunk_max(Wh, i-59); minl60 = chunk_min(Wl, i-59)
    range_pos = (c[i]-minl60)/np.maximum(maxh60-minl60, 1e-9)
    dist_high60 = c[i]/np.maximum(maxh60, 1e-12) - 1.0
    log_tv60 = np.log1p(pv[i+1]-pv[i-59])

    dcode, tod = day_tod(mkt, ts)
    starts = np.where(np.concatenate([[True], dcode[1:] != dcode[:-1]]))[0]
    dstart = starts[np.searchsorted(starts, np.arange(L), "right")-1]
    day_open = c[dstart]
    ret_from_open = c/np.maximum(day_open, 1e-12) - 1.0

    cs_up = np.concatenate([[0.0], np.cumsum((r1 > 0).astype(float))])
    up_frac = (cs_up[i]-cs_up[np.maximum(i-10, 0)])/np.maximum(i-np.maximum(i-10, 0), 1)
    tv5_share = tv5m[:, 0]/np.maximum(pv[i+1]-pv[i-59], 1e-9)
    ret1_sum5 = pv1[i]-pv1[i-5]

    feats = np.stack([ret5, ret15, ret30, ret60, z_ret5, z_ret15, pct, vol_ratio, z_vol,
                      vcontract, range_pos, dist_high60, log_tv60, ret_from_open[i],
                      up_frac, tv5_share, prior15, ret1_sum5], 1).astype(np.float32)

    lp = np.log(np.maximum(c[i[:, None] - np.arange(30, -1, -1)[None, :]], 1e-12))
    m = lp.mean(1, keepdims=True); s = lp.std(1, keepdims=True)
    shape = ((lp-m)/np.maximum(s, 1e-9)).astype(np.float32)

    Wf = swv(h, 60)
    fwd_max = chunk_max(Wf, i+1)/c[i]-1.0
    fwd_cmax = (chunk_max(swv(c, 60), i+1)/c[i]-1.0).astype(np.float32)
    t5 = chunk_argmax_hit(Wf, i+1, c[i]*1.05)
    fwd_close = (c[i+60]/c[i]-1.0).astype(np.float32)

    ts_c = ts[i].astype(np.int64)
    sess = np.array([P.session(mkt, int(t)) for t in ts_c]) if False else None
    todn = tod[i]
    if mkt == "KR":
        sess = np.where((todn >= 540) & (todn <= 930), "reg", "out")
    elif mkt == "US":
        sess = np.where((todn >= 240) & (todn < 570), "pre",
               np.where((todn >= 570) & (todn <= 960), "reg",
               np.where((todn > 960) & (todn <= 1200), "aft", "out")))
    else:
        sess = np.full(len(i), "24h")

    # 사건: 60분 전 종가 대비 +5% 첫 봉(±300초 허용), 갭재개 제외, 60분 쿨다운
    j = np.searchsorted(ts, ts-360, "right")-1
    gapok = np.concatenate([[True], ~(ts[1:]-ts[:-1] > 600)])
    near = np.zeros(L, dtype=bool)
    m2 = j >= 0
    near[m2] = np.abs((ts[m2]-ts[j[m2]])-360) <= 300
    refc = np.where(m2, c[np.maximum(j, 0)], np.nan)
    move = c/np.maximum(refc, 1e-12) - 1.0
    cand_ev = np.where(m2 & gapok & near & (move >= 0.05))[0]
    ev = []; last = -10**9
    for k in cand_ev:
        t = int(ts[k])
        if t-last < 3600: continue
        last = t; ev.append(k)
    ev_idx = np.array(ev, dtype=np.int64)
    dense = np.zeros(L, dtype=bool)
    k = np.arange(60, L)
    dense[k] = (ts[k]-ts[k-60]) == 3600

    return dict(i=i, ts=ts_c, day=dcode[i], tod=todn, sess=sess, price=c[i],
                feats=feats, shape=shape, fwd_max=fwd_max.astype(np.float32), fwd_cmax=fwd_cmax,
                fwd_close=fwd_close, t_t5=t5,
                ev_ts=ts[ev_idx] if len(ev_idx) else np.array([], dtype=np.int64),
                ev_move=move[ev_idx] if len(ev_idx) else np.array([]),
                ev_day=dcode[ev_idx] if len(ev_idx) else np.array([], dtype=np.int64),
                ev_dense=dense[ev_idx] if len(ev_idx) else np.array([], dtype=bool))

def main(mkt):
    t0 = time.time()
    data = P.load_market(mkt)
    print(f"{mkt}: symbols={len(data)} load={time.time()-t0:.1f}s", flush=True)
    cols = {k: [] for k in ["sym","ts","day","tod","sess","price","feats","shape","fwd_max","fwd_cmax","fwd_close","t_t5"]}
    evc = {k: [] for k in ["ev_ts","ev_sym","ev_day","ev_move","ev_dense"]}
    names = sorted(data)
    dayset = set()
    for si, sym in enumerate(names):
        a = data[sym]
        for (s, e) in P.segments(a["ts"]):
            r = build_segment(mkt, a["ts"][s:e], a["o"][s:e], a["h"][s:e], a["l"][s:e],
                              a["c"][s:e], a["v"][s:e], a["tv"][s:e])
            if r is None: continue
            dayset.update(np.unique(r["day"]).tolist())
            n = len(r["i"])
            cols["sym"].append(np.full(n, si, dtype=np.int32))
            for k in ["ts","day","tod","sess","price","feats","shape","fwd_max","fwd_cmax","fwd_close","t_t5"]:
                cols[k].append(r[k])
            if len(r["ev_ts"]):
                evc["ev_ts"].append(r["ev_ts"])
                evc["ev_sym"].append(np.full(len(r["ev_ts"]), si, dtype=np.int32))
                evc["ev_day"].append(r["ev_day"])
                evc["ev_move"].append(r["ev_move"])
                evc["ev_dense"].append(r["ev_dense"])
        if si and si % 800 == 0:
            print(f"  {si}/{len(names)} {time.time()-t0:.0f}s", flush=True)
    day_names = sorted(dayset)
    remap = {d: k for k, d in enumerate(day_names)}
    cat = lambda k, dt: np.concatenate(cols[k]).astype(dt) if cols[k] else np.array([], dtype=dt)
    cand = dict(sym=cat("sym", np.int32), ts=cat("ts", np.int64), tod=cat("tod", np.int16),
                sess=cat("sess", "U3"), price=cat("price", np.float64), feats=cat("feats", np.float32),
                shape=cat("shape", np.float32), fwd_max=cat("fwd_max", np.float32),
                fwd_cmax=cat("fwd_cmax", np.float32),
                fwd_close=cat("fwd_close", np.float32), t_t5=cat("t_t5", np.int16))
    dvals = cat("day", np.int64)
    cand["day"] = np.array([remap[int(d)] for d in dvals], dtype=np.int32) if len(dvals) else np.array([], dtype=np.int32)
    ev = {}
    for k, dt in [("ev_ts", np.int64), ("ev_sym", np.int32), ("ev_day", np.int64), ("ev_move", np.float32), ("ev_dense", bool)]:
        v = np.concatenate(evc[k]) if evc[k] else np.array([], dtype=dt)
        ev[k] = v.astype(dt)
    ev["ev_day"] = np.array([remap[int(d)] for d in ev["ev_day"]], dtype=np.int32) if len(ev["ev_day"]) else np.array([], dtype=np.int32)
    np.savez_compressed(f"{OUT}/{mkt}.npz", **cand, **ev)
    # 세션일 라벨 문자열
    labels = []
    for d in day_names:
        import datetime
        if mkt == "US":
            labels.append(datetime.datetime(1970,1,1, tzinfo=datetime.timezone.utc).__add__(datetime.timedelta(days=int(d))).strftime("%Y-%m-%d"))
        else:
            labels.append(datetime.datetime(1970,1,1, tzinfo=datetime.timezone.utc).__add__(datetime.timedelta(days=int(d))).strftime("%Y-%m-%d"))
    meta = dict(market=mkt, day_labels=labels, feats=FN, symbols=names,
                n_cand=int(len(cand["ts"])), n_ev=int(len(ev["ev_ts"])), build_s=round(time.time()-t0, 1))
    json.dump(meta, open(f"{OUT}/{mkt}_meta.json", "w"))
    print(f"{mkt} done cand={meta['n_cand']} ev={meta['n_ev']} days={len(day_names)} {time.time()-t0:.0f}s", flush=True)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("market", choices=["UP", "KR", "US"])
    ap.add_argument("--out", default=None, help="산출 디렉터리(기본 .pd19)")
    ap.add_argument("--legacy-range-pos", action="store_true",
                    help="감사 재현: 수정 전(max() 저가창) 패널을 같은 데이터로 생성")
    _a = ap.parse_args()
    if _a.out:
        OUT = _a.out
    os.makedirs(OUT, exist_ok=True)
    LEGACY_RANGE_POS = bool(_a.legacy_range_pos)
    print("OUT=%s legacy_range_pos=%s" % (OUT, LEGACY_RANGE_POS), flush=True)
    main(_a.market)
