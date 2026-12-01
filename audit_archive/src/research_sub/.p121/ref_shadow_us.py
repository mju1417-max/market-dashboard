#!/usr/bin/env python3
"""P121 Z Shadow — 참조(독립 구현) 신호·손익 계산.

목적: `scheduled-actions/🇺🇸-us-시간봉-신경망-shadow` 러너가 만드는 신호·손익을
      **연구 라이브러리(lib119.compute 특징 · lib119.exact 경로재생)** 로 독립 계산해
      `state/parity_ref.json` 에 동결한다. 러너 selftest 가 같은 창을 자기 코드로 재생해
      신호 id 0건 차이·손익 평균 오차 0 을 확인한다.

규칙(러너와 동일 — 봉 마감 시점 누적 일별 횡단면 상위 1%)
  ① 점수 = p121_us1h_alpha4810 (34특징, x=(f−median)/iqr, clip[−8,8], NaN→0, predict×target_scale)
  ② 하루(UTC) 안에서, 그 봉 시각까지의 봉들 점수로 백분위 pct = r/(N−1) (최소 50행)
  ③ pct ≥ 0.99 · 신호봉 몸통 < +25% · 가격 ≥ $1
  ④ 에피소드(같은 종목 72h 첫 신호만) → 체결 필터(갭 +5% 초과·가격고정·거래량 20% 미만)
  ⑤ 진입 = 신호봉 다음 봉 시가 · TP +10% 지정가(고가 터치 시 max(시,목표)) · 손절 없음
     · 청산 = 신호 시각 +72h 를 품은 봉 종가 · 왕복 비용 0.15%
출력: state/parity_ref.json (+ research/.p121/shadowrule_B.json 요약)
"""
import json
import sqlite3
import sys

import numpy as np

P119 = "<WORKSPACE>/research/.p119/"
P121 = "<WORKSPACE>/research/.p121/"
OUT_STATE = ("<WORKSPACE>/scheduled-actions/🇺🇸-us-시간봉-신경망-shadow/state/parity_ref.json")
OUT_SUM = P121 + "shadowrule_B.json"
H, TP, COST = 72, 0.10, 0.0015
PCT, MIN_N, MAXGAP, MAXBAR, VOLFRAC, MIN_PX = 0.99, 50, 0.05, 0.25, 0.2, 1.0


def main():
    import joblib
    z = np.load(P119 + "feat_US.npz", allow_pickle=True)
    F, ts, sym, day = z["F"], z["ts"].astype(np.int64), z["sym"], z["day"]
    o, h, l, c = z["open"].astype(np.float64), z["high"].astype(np.float64), \
        z["low"].astype(np.float64), z["close"].astype(np.float64)
    names = z["names"]
    con = sqlite3.connect("file:%s?mode=ro" % (P119 + "bars.db"), uri=True)
    v = np.array([r[0] if r[0] is not None else 0.0 for r in
                  con.execute("select volume from bars where market='US' and interval='1h' "
                              "order by symbol, ts").fetchall()], np.float64)
    con.close()
    assert len(v) == len(c)

    mdl = joblib.load(P121 + "models/p121_us1h_alpha4810.joblib")
    X = F.astype(np.float32) - np.asarray(mdl["median"], np.float32)
    X = X / np.asarray(mdl["iqr"], np.float32)
    X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
    sc = mdl["model"].predict(X).astype(np.float64) * float(mdl["target_scale"])

    base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
    ok = base & np.isfinite(sc)

    # ---- 봉 마감 시점 누적 일별 백분위
    pct = np.full(len(sc), np.nan, np.float32)
    o_ = np.argsort(ts, kind="stable")
    ds = day[o_]
    bnd = np.r_[0, np.flatnonzero(np.diff(ds) != 0) + 1, len(ds)]
    for a, b in zip(bnd[:-1], bnd[1:]):
        sl = o_[a:b]
        sts = ts[sl]
        ub = np.r_[0, np.flatnonzero(np.diff(sts) != 0) + 1, len(sl)]
        pool_sc, pool_live = [], False
        for k in range(len(ub) - 1):
            a2, b2 = ub[k], ub[k + 1]
            cur = sl[a2:b2]
            add = cur[ok[cur]]
            if add.size:
                pool_sc.append(sc[add])
            if not pool_sc:
                continue
            sv = np.sort(np.concatenate(pool_sc))
            if len(sv) < MIN_N:
                continue
            x = sc[cur]
            fin = np.isfinite(x)
            if not fin.any():
                continue
            r = np.searchsorted(sv, x[fin], side="left") + np.searchsorted(sv, x[fin], side="right") - 1
            pct[cur[fin]] = (r / 2.0) / max(len(sv) - 1, 1)

    # ---- 후보
    sel = ok & np.isfinite(pct) & (pct >= PCT) & (c / o - 1 < MAXBAR) & (c >= MIN_PX)
    idx = np.flatnonzero(sel)
    # 에피소드: 같은 종목 72h 첫 신호만
    keep = []
    for s in np.unique(sym[idx]):
        ii = idx[sym[idx] == s]
        ii = ii[np.argsort(ts[ii])]
        last = -10 ** 18
        for i in ii:
            if ts[i] - last >= H * 3600:
                keep.append(int(i))
                last = int(ts[i])
    idx = np.array(sorted(keep), np.int64)
    n_sel = int(len(idx))

    # ---- 체결 필터 (lib120.fill_ok_hourly 와 같은 식)
    nxt = np.minimum(np.arange(len(c)) + 1, len(c) - 1)
    same = (np.arange(len(c)) + 1 < len(c)) & (sym[nxt] == sym)
    with np.errstate(invalid="ignore", divide="ignore"):
        gap = o[nxt] / c - 1
        lock = (o[nxt] == h[nxt]) & (h[nxt] == l[nxt])
        vshort = v[nxt] < VOLFRAC * v
    fillok = same[idx] & np.isfinite(gap[idx]) & (gap[idx] <= MAXGAP) & ~lock[idx] & ~vshort[idx] \
        & (v[nxt[idx]] > 0) & (o[nxt[idx]] >= MIN_PX)
    idx_fill = idx[fillok]

    # ---- 손익 (참조 구현: 종목별 경로재생 — 러너와 다른 구조로 짠 독립 코드)
    net, exit_ts = ref_payoff(idx_fill, sym, ts, o, h, l, c, H, TP, COST)
    good = ~np.isnan(net)
    idx_f, net, exit_ts = idx_fill[good], net[good], exit_ts[good]

    split_day = json.load(open(P121 + "wf121_US.json"))["split_day"]
    res = dict(rule="US_1H_HGB_Z", spec=dict(H=H, TP=TP, cost=COST, pct=PCT, min_n=MIN_N,
                                             maxgap=MAXGAP, maxbar=MAXBAR, volfrac=VOLFRAC,
                                             min_px=MIN_PX,
                                             model="research/.p121/models/p121_us1h_alpha4810.joblib",
                                             ranking="same-UTC-day cumulative cross-section percentile"),
               n_selected=n_sel, n_filled=int(len(idx_f)), split_day=int(split_day))
    for tag, msk in (("all", np.ones(len(idx_f), bool)),
                     ("dev", day[idx_f] < split_day),
                     ("oos", day[idx_f] >= split_day)):
        r = dict(idx=idx_f[msk], net=net[msk], exit_ts=exit_ts[msk], day=day[idx_f[msk]])
        res[tag] = P_summarize(r)
    # 최근 120거래일 창 — 러너 selftest 재현 대상
    ud = np.unique(day)
    anchor = int(ud[-min(120, len(ud))])
    msk = day[idx_f] >= anchor
    r = dict(idx=idx_f[msk], net=net[msk], exit_ts=exit_ts[msk], day=day[idx_f[msk]])
    res["last120"] = P_summarize(r)
    res["last120"]["anchor_day"] = int(anchor)
    res["last120"]["anchor_iso"] = str(np.datetime64(anchor, "D"))
    pos = np.flatnonzero(msk)
    res["last120"]["signals"] = [
        dict(id="US_1H_HGB_Z|%s|%d" % (str(names[sym[i]]), int(ts[i])), symbol=str(names[sym[i]]),
             sig_ts=int(ts[i]), sig_day=int(day[i]), score=round(float(sc[i]), 6),
             pct=round(float(pct[i]), 6), close=round(float(c[i]), 6),
             entry=round(float(o[i + 1]), 6), exit_ts=int(exit_ts[k]), net=round(float(net[k]), 8))
        for k, i in zip(pos, r["idx"])]
    res["last120"]["signals"].sort(key=lambda x: x["sig_ts"])
    res["selftest_check"] = dict(n=len(r["idx"]), mean=float(np.mean(r["net"])) if len(r["net"]) else None)
    res["parity_upto"] = int(ts.max())

    json.dump(res, open(OUT_STATE, "w"), ensure_ascii=False, indent=1)
    json.dump({k: res[k] for k in ("rule", "spec", "n_selected", "n_filled", "split_day",
                                   "all", "dev", "oos")}, open(OUT_SUM, "w"),
              ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("n_selected", "n_filled", "all", "dev", "oos",
                                          "selftest_check")}, ensure_ascii=False, indent=1)[:3000])


def ref_payoff(idx, sym, ts, o, h, l, c, H, TP, cost):
    """신호 idx 별 경로재생 — 진입=다음 봉 시가 · TP 지정가 · 손절 없음 · 신호+72h 봉 종가.
    청산봉이 진입봉보다 앞서면(데이터 공백) 진입봉 종가로 청산한다."""
    net = np.full(len(idx), np.nan)
    ext = np.zeros(len(idx), np.int64)
    for s in np.unique(sym[idx]):
        bars = np.flatnonzero(sym == s)
        base, end = int(bars[0]), int(bars[-1]) + 1
        sel = np.flatnonzero(sym[idx] == s)
        ii = idx[sel]
        for n_, i in enumerate(ii):
            i = int(i)
            j = i + 1
            if j >= end:
                continue
            e = float(o[j])
            if not np.isfinite(e) or e <= 0:
                continue
            dl = int(ts[i]) + H * 3600
            last = int(np.searchsorted(ts[base:end], dl, side="right")) - 1 + base
            if last < j:
                last = j
            tgt = e * (1.0 + TP)
            px, kx = None, last
            for k in range(j, last + 1):
                if float(h[k]) >= tgt:
                    px, kx = (float(o[k]) if float(o[k]) > tgt else tgt), k
                    break
            if px is None:
                px = float(c[last])
            net[sel[n_]] = px / e - 1.0 - cost
            ext[sel[n_]] = int(ts[kx])
    return net, ext


def P_summarize(r):
    import lib120 as P
    s = P.summ(r["net"], r["day"])
    if s.get("n", 0) > 5:
        days = np.unique(np.r_[r["day"], r["exit_ts"] // 86400])
        s["portfolio"] = P.portfolio5(r["day"], r["exit_ts"] // 86400, r["net"],
                                      np.zeros(len(r["net"])), days=days)
    return {k: s.get(k) for k in ("n", "mean", "ci_lo", "ci_hi", "win_rate", "median", "mean_ex_top5",
                                  "pf", "days", "per_day", "p05", "worst", "portfolio")}


if __name__ == "__main__":
    sys.path.insert(0, "<WORKSPACE>/research/.p119")
    sys.path.insert(0, "<WORKSPACE>/research/.p120")
    main()
