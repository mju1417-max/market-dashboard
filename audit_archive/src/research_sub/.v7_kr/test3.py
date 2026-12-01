#!/usr/bin/env python3
"""7차 KR — 데이터 결측/지연 정량, 규칙 단계별 신호 손실 분해, KR_S3 실패 원인."""
import json, pickle
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]
COOLDOWN, FLOOR = 1800, 5e7


def day_of(t):
    return datetime.fromtimestamp(t + 9 * 3600, timezone.utc).strftime("%Y-%m-%d")


def tod(t):
    d = datetime.fromtimestamp(t + 9 * 3600, timezone.utc)
    return d.hour * 60 + d.minute


def stages(rule, ts, o, h, l, c, v):
    """A 가격조건(연속성 무시) → B +60분 연속·거래량조건 → C +세션 → D +거래대금 → E +쿨다운."""
    n = len(ts)
    if n < 62:
        return [0, 0, 0, 0, 0]
    i = np.arange(60, n)
    dense = (ts[i] - ts[i - 60]) == 3600
    pv = np.concatenate([[0.0], np.cumsum(v)])
    vol60 = (pv[i] - pv[i - 60]) / 60.0
    okp = (c[i] > 0) & (c[i - 60] > 0)
    if rule == "ACCEL":
        ret5 = c[i] / c[i - 5] - 1.0
        prior15 = c[i - 5] / c[i - 20] - 1.0
        okp &= (ret5 >= 0.02) & (ret5 >= 2.0 * prior15)
    elif rule == "S3":
        okp &= (c[i] / c[i - 60] - 1.0) >= 0.03
        okp &= (c[i - 2] / c[i - 12] - 1.0) <= -0.005
        okp &= (c[i] / c[i - 2] - 1.0) >= 0.006
    elif rule == "VOL3X":
        vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
        okp &= vol5 >= 3.0 * vol60
    A = int(okp.sum())
    okb = okp & dense & (vol60 > 0)
    if rule == "S3":
        okb &= ((v[i - 1] + v[i]) / 2.0) >= 2.5 * vol60
    B = int(okb.sum())
    idx = i[okb]
    C = int(sum(1 for x in idx if 540 <= tod(int(ts[x])) <= 930))
    pvcm = np.concatenate([[0.0], np.cumsum(c * v)])
    turn = pvcm[idx] - pvcm[np.maximum(idx - 60, 0)]
    D = int(sum(1 for k, x in enumerate(idx) if 540 <= tod(int(ts[x])) <= 930 and turn[k] >= FLOOR))
    E, last = 0, None
    for k, x in enumerate(idx):
        t = int(ts[x])
        if not (540 <= tod(t) <= 930) or turn[k] < FLOOR:
            continue
        if last is not None and t - last < COOLDOWN:
            continue
        E += 1; last = t
    return [A, B, C, D, E]


def main():
    with open(OUT + "/cache.pkl", "rb") as f:
        cache = pickle.load(f)
    data, meta = cache["data"], cache["meta"]
    res = {"data_quality": {}, "signal_stages": {}, "kr_s3": {}}

    # ---- 커버리지 ----
    daybars = {}; day_syms = {}
    bars_per = []
    last_tod = []
    gaps = {1: 0, 2: 0, 3: 0, 4: 0, "5+": 0}
    dense_minutes = {}
    dense_syms = {}
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64)
        cur = None; cnt = 0
        for k in range(len(ts)):
            d = day_of(int(ts[k]))
            if d != cur:
                if cur:
                    bars_per.append(cnt)
                cur = d; cnt = 1
            else:
                cnt += 1
            daybars[d] = daybars.get(d, 0) + 1
            day_syms.setdefault(d, set()).add(sym)
            if k and day_of(int(ts[k - 1])) == d:
                g = int((ts[k] - ts[k - 1]) // 60)
                if g <= 4:
                    gaps[g] = gaps.get(g, 0) + 1
                else:
                    gaps["5+"] += 1
        bars_per.append(cnt)
        last_tod.append((day_of(int(ts[-1])), tod(int(ts[-1]))))
        # dense60 symbol-minutes
        if len(ts) >= 61:
            dense = (ts[60:] - ts[:-60]) == 3600
            for k in np.where(dense)[0]:
                d = day_of(int(ts[k + 60]))
                dense_minutes[d] = dense_minutes.get(d, 0) + 1
                dense_syms.setdefault(d, set()).add(sym)
    bars_per = np.array(bars_per)
    res["data_quality"]["coverage_by_day"] = {
        d: {"bars": daybars[d], "symbols": len(day_syms[d]), "bars_per_symbol": round(daybars[d] / len(day_syms[d]), 1)}
        for d in sorted(daybars)}
    res["data_quality"]["bars_per_symbol_day"] = {
        "n": int(len(bars_per)), "p10": int(np.percentile(bars_per, 10)), "median": int(np.median(bars_per)),
        "p90": int(np.percentile(bars_per, 90)), "max": int(bars_per.max()),
        "share_ge350": round(100 * float((bars_per >= 350).mean()), 1),
        "share_lt60": round(100 * float((bars_per < 60).mean()), 1)}
    end_before_1500 = sum(1 for d, m in last_tod if m < 900)
    end_before_1530 = sum(1 for d, m in last_tod if m < 930)
    res["data_quality"]["session_end"] = {
        "symbol_days": len(last_tod),
        "last_bar_before_15:00_pct": round(100 * end_before_1500 / len(last_tod), 1),
        "last_bar_before_15:30_pct": round(100 * end_before_1530 / len(last_tod), 1),
        "note": "수집기가 15:00 이후 봉을 사실상 만들지 않음 → 15:00~15:30(종가 동시호가) 구간 신호·사건 모두 관측 불가"}
    res["data_quality"]["inter_bar_minutes"] = {str(k): v for k, v in gaps.items()}
    res["data_quality"]["dense60_universe"] = {
        d: {"dense60_symbol_minutes": dense_minutes.get(d, 0), "symbols_with_dense60": len(dense_syms.get(d, set())),
            "share_of_symbols_pct": round(100 * len(dense_syms.get(d, set())) / max(len(day_syms[d]), 1), 1)}
        for d in sorted(daybars)}
    # fetch_log 상태
    st = {}
    for s, m in meta.items():
        k = m.get("status", "none"); st[k] = st.get(k, 0) + 1
    res["data_quality"]["fetch_log"] = {
        "status_counts": st, "symbols_in_log": len(meta),
        "last_fetched_stale_examples": sorted([(m.get("last_fetched"), s) for s, m in meta.items() if m.get("last_fetched")])[:3],
        "note": "fetch_log.last_fetched_at은 2026-11-18 13:15:45에 대량 고정 → 최종 갱신 지연(봉은 14:59까지 존재)"}

    # ---- 규칙 단계별 손실 ----
    tot = {r: [0, 0, 0, 0, 0] for r in ("ACCEL", "S3", "VOL3X")}
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64)
        for r in tot:
            st_ = stages(r, ts, a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5])
            tot[r] = [x + y for x, y in zip(tot[r], st_)]
    for r, v in tot.items():
        res["signal_stages"][r] = {
            "A_price_conditions": v[0], "B_plus_dense60_and_volume": v[1],
            "C_plus_session": v[2], "D_plus_turnover_5e7": v[3], "E_plus_cooldown": v[4],
            "data_loss_pct_of_A": round(100 * (v[0] - v[1]) / max(v[0], 1), 2),
            "liquidity_loss_pct_of_B": round(100 * (v[1] - v[3]) / max(v[1], 1), 2),
            "dedupe_loss_pct_of_D": round(100 * (v[3] - v[4]) / max(v[3], 1), 1)}

    # ---- KR_S3 전진기록 ----
    d = json.load(open("<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades.json"))
    closed = d.get("closed", [])
    trades = []
    for t in closed:
        sb = t.get("signal_bar_ts"); ar = t.get("api_recv_ts"); et = t.get("entry_ts")
        def sec(a, b):
            if not a or not b: return None
            f = "%Y-%m-%dT%H:%M:%S"
            return int((datetime.strptime(b[:19], f) - datetime.strptime(a[:19], f)).total_seconds())
        trades.append({
            "id": t["id"], "symbol": t["symbol"], "signal_bar_ts": sb, "api_recv_ts": ar, "entry_ts": et,
            "detect_delay_s": sec(sb, ar), "entry_delay_s": sec(sb, et),
            "signal_bar_close": t.get("signal_bar_close"), "entry_price": t.get("entry_price"),
            "slippage_vs_signal_pct": round(100 * (t["entry_price"] / t["signal_bar_close"] - 1), 2) if t.get("signal_bar_close") else None,
            "pnl_pct": t.get("pnl_pct"), "mfe_pct": t.get("mfe_pct"), "mae_pct": t.get("mae_pct"),
            "exit_reason": t.get("exit_reason"), "metrics": t.get("metrics"),
            "liquidity_turnover_60m": t.get("liquidity_turnover_60m")})
    res["kr_s3"] = {
        "stats": d.get("stats"), "forward_started_at": d.get("forward_started_at"),
        "trades": trades,
        "diagnosis": {
            "same_symbol_repeat": len({t["symbol"] for t in trades}) == 1 and len(trades) > 1,
            "detect_delay_s": [t["detect_delay_s"] for t in trades],
            "entry_slippage_pct": [t["slippage_vs_signal_pct"] for t in trades],
            "signal_close_to_mfe_pct": [round(t["mfe_pct"] + (t["slippage_vs_signal_pct"] or 0), 2) for t in trades],
        }}

    # ---- S3 구조적 커버리지: 사건 중 '3% 상승 후 0.5% 눌림' 형태 비율 ----
    with open(OUT + "/derived.pkl", "rb") as f:
        der = pickle.load(f)
    ev = {s: sorted(e["ts"] for e in lst if e["kind"] == "intraday") for s, lst in der["ev_strict"].items()}
    n_ev = 0; n_shape = 0; n_shape_sig = 0
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64); c = a[:, 4]
        evs = [e for e in ev.get(sym, []) if day_of(e) in DAYS6]
        for e in evs:
            n_ev += 1
            j0 = int(np.searchsorted(ts, e - 5400, "left")); j1 = int(np.searchsorted(ts, e, "right"))
            if j1 - j0 < 8:
                continue
            cc = c[j0:j1]; tt = ts[j0:j1]
            ok = False
            for k in range(len(cc)):
                # 60분 전 대비 +3%
                j60 = int(np.searchsorted(tt, tt[k] - 3600, "right")) - 1
                if j60 < 0 or cc[j60] <= 0 or cc[k] / cc[j60] - 1 < 0.03:
                    continue
                # 이후 0.5% 이상 눌림
                fwd = cc[k:]
                if (fwd.min() / cc[k] - 1) <= -0.005:
                    ok = True; break
            if ok:
                n_shape += 1
    res["kr_s3"]["structural_coverage"] = {
        "events": n_ev, "events_with_3pct_run_then_pullback": n_shape,
        "share_pct": round(100 * n_shape / max(n_ev, 1), 1),
        "note": "S3가 겨냥하는 '60분 +3% → 0.5% 눌림 → 재반등' 형태가 실제 사건의 몇 %에서 나타나는지(거친 근사)"}

    with open(OUT + "/dq.json", "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:6000])


if __name__ == "__main__":
    main()
