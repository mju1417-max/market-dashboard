#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100_arms.py — P1 역추출 관측 팔(추가 플래그만). P100 R2 규칙은 건드리지 않는다.

2026-12-02 연구 `research/reports/upbit_p1_p5_research_20261202.md` 결과를 **관측 전용**으로 계승한다.
  · P1-B(감시 중 규칙 미충족 급등 204건) vs 비급등 대조군의 차별 특징:
    이미 60분 저점에서 +3% 이상 떠 있고(range_pos·dist_low60), 5분 거래대금이 60분의 10% 이상을 차지하는
    "확장+거래집중" 상태. DEV→OOS 리프트 2.61→2.50, 단일 dist_low60≥5.4% 는 3.54→3.48(안정).
  · 이 파일은 그 상태를 **진입 전에 알 수 있었는지**를 전진 표본에 기록만 한다.
    진입 차단·주문·추천·원장 수정 없음. 실패해도 tick 의 기존 R2 경로에 영향이 없도록 tick 쪽에서 감싼다.

규칙(2026-12-02 08:40 KST 고정 — 바꾸지 않는다)
  arm_ext     : range_pos >= 0.60  이고 dist_low60 >= 3.0%     (P1-B 확장상태)
  arm_ext_vol : arm_ext 이고 tv5_share >= 0.10                  (확장+거래집중)
  arm_dlow5   : dist_low60 >= 5.4%                              (단일 최고 리프트)
특징은 판단 시각 t 에 **수신된 마지막 봉(ts<=t-60)** 만 쓴다(미래 정보 없음).
"""
from __future__ import annotations

import calendar

import numpy as np

ARMS = {
    "arm_ext": [("range_pos", ">=", 0.60), ("dist_low60", ">=", 3.0)],
    "arm_ext_vol": [("range_pos", ">=", 0.60), ("dist_low60", ">=", 3.0), ("tv5_share", ">=", 0.10)],
    "arm_dlow5": [("dist_low60", ">=", 5.4)],
}
VERSION = "p1-arms/1.0.0"
WINDOW_SEC = 3900      # 판단 시각 -65분 ~ 판단 시각(60분 창 + 여유)
MAX_AGE_SEC = 900      # 마지막 봉이 15분보다 오래되면 결측(수집기 순환 조회 주기 고려)
MIN_BARS_60 = 40       # 60분 창에 40봉 이상(조밀)일 때만 평가 — 희소하면 기준 자체가 달라진다


def _ep(s: str) -> int:
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def _utc(ep: int) -> str:
    import time
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(int(ep)))


def scan_step(cons, scan: dict, now: int, max_symbols: int = 250, cost: float = 0.506,
              horizon_min: int = 60, dedupe_sec: int = 3600, keep: int = 800) -> dict:
    """P1-B 전조 상태(확장+거래집중) 전진 관측 — 경보만 기록하고 주문·발송은 없다.

    1) 오래된 경보의 60분 성과를 1분봉으로 채움(진입=경보+60초 첫 봉 시가, 청산=+60분 종가)
    2) 최근 10분 안에 수집기가 관측한 종목 중, 최근 60분 내 경보가 없던 종목만 평가
    3) 경보는 최대 keep 건 유지(오래된 것부터 버림)
    """
    out = dict(settled=0, new=0, scanned=0, evaluable=0, errors=0)
    alerts = scan.setdefault("alerts", [])
    # 1) settle
    for a in alerts:
        if a.get("net_hold") is not None or a.get("state") == "unsettled_drop":
            continue
        if now - int(a["at"]) < (horizon_min + 3) * 60:
            continue
        try:
            v = symbol_feats(cons, a["symbol"], int(a["at"]) + (horizon_min + 2) * 60)
            if v is None or v.get("feat_age_sec") is None:
                a["state"] = "unsettled_drop"
                continue
            # 진입가: 경보 후 첫 봉 시가, 청산가: 진입 후 60분 종가 → symbol_feats 로는 종가만 얻어 근사
            import sqlite3  # noqa: F401
            con = cons[-1][0]
            rows = con.execute(
                "select ts_utc, open, close, high from candles_1m where market=? and ts_utc>=? and ts_utc<=? "
                "order by ts_utc", (a["symbol"], _utc(int(a["at"]) + 60), _utc(int(a["at"]) + (horizon_min + 3) * 60))).fetchall()
            if not rows:
                a["state"] = "unsettled_drop"
                continue
            entry = float(rows[0][1])
            exit_px = float(rows[-1][2])
            mx = max(float(r[3]) for r in rows)
            gross = (exit_px / entry - 1.0) * 100.0 if entry > 0 else None
            if gross is None:
                a["state"] = "unsettled_drop"
                continue
            a["entry_px"] = entry
            a["ret_hold"] = round(gross, 4)
            a["mfe"] = round((mx / entry - 1.0) * 100.0, 4)
            a["net_hold"] = round(gross - cost, 4)
            a["net_tp5"] = round((5.0 if (mx / entry - 1.0) * 100.0 >= 5.0 else gross) - cost, 4)
            a["state"] = "settled"
            out["settled"] += 1
        except Exception:
            out["errors"] += 1
    # 2) scan
    try:
        import time as _t
        kst_lo = _t.strftime("%Y-%m-%dT%H:%M:%S", _t.gmtime(now + 9 * 3600 - 900))
        syms = [r[0] for r in cons[-1][0].execute(
            "select market from fetch_log where latest_kst>=? order by market", (kst_lo,)).fetchall()]
    except Exception:
        syms = []
    last_by_sym = {}
    for a in alerts:
        last_by_sym[a["symbol"]] = max(last_by_sym.get(a["symbol"], 0), int(a["at"]))
    for mk in syms[:max_symbols]:
        if now - last_by_sym.get(mk, 0) < dedupe_sec:
            continue
        try:
            v = symbol_feats(cons, mk, now)
        except Exception:
            out["errors"] += 1
            continue
        out["scanned"] += 1
        if v is None:
            continue
        out["evaluable"] += 1
        fl = eval_arms(v)
        if not any(bool(x) for x in fl.values()):
            continue
        alerts.append(dict(symbol=mk, at=int(now), arms=[k for k, x in fl.items() if x],
                           vals={k: (round(x, 5) if isinstance(x, float) else x) for k, x in v.items()},
                           net_hold=None, net_tp5=None, state="open", version=VERSION))
        out["new"] += 1
    if len(alerts) > keep:
        scan["alerts"] = alerts[-keep:]
    scan["last_at"] = int(now)
    return out


def scan_stats(scan: dict) -> dict:
    rows = [a for a in (scan or {}).get("alerts", []) if a.get("net_hold") is not None]
    if not rows:
        return dict(n=0)
    x = np.array([a["net_hold"] for a in rows], float)
    tp = np.array([a["net_tp5"] for a in rows], float)
    return dict(n=int(len(x)), mean_net_hold=round(float(x.mean()), 4), mean_net_tp5=round(float(tp.mean()), 4),
                win_rate=round(float((x > 0).mean()) * 100, 2),
                hit5=round(float(np.mean([a.get("mfe", 0) >= 5 for a in rows])), 4),
                by_arm={k: int(sum(1 for a in rows if k in (a.get("arms") or []))) for k in ARMS},
                open=int(sum(1 for a in (scan or {}).get("alerts", []) if a.get("state") == "open")))


_VALS = None


def symbol_feats(cons, market: str, dec_epoch: int):
    """판단 시각 dec 에 수신 가능한 마지막 봉 기준 특징(1분봉만 사용)."""
    if not isinstance(cons, (list, tuple)):
        cons = [(cons, "")]
    lo, hi = _utc(int(dec_epoch) - WINDOW_SEC), _utc(int(dec_epoch))
    tss, hs, ls, cs, tvs = [], [], [], [], []
    for con, _ in cons:
        try:
            rows = con.execute(
                "select ts_utc, high, low, close, trade_price from candles_1m "
                "where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
                (market, lo, hi)).fetchall()
        except Exception:
            continue
        if rows:
            tss.append(np.array([_ep(r[0]) for r in rows], np.int64))
            hs.append(np.array([float(r[1]) for r in rows]))
            ls.append(np.array([float(r[2]) for r in rows]))
            cs.append(np.array([float(r[3]) for r in rows]))
            tvs.append(np.array([float(r[4]) for r in rows]))
    if not tss:
        return None
    t = np.concatenate(tss)
    h = np.concatenate(hs)
    l = np.concatenate(ls)
    c = np.concatenate(cs)
    tv = np.concatenate(tvs)
    order = np.argsort(t, kind="stable")
    t, h, l, c, tv = t[order], h[order], l[order], c[order], tv[order]
    keep = t <= int(dec_epoch) - 60
    t, h, l, c, tv = t[keep], h[keep], l[keep], c[keep], tv[keep]
    if len(t) < 5:
        return None
    i = len(t) - 1
    if int(dec_epoch) - (int(t[i]) + 60) > MAX_AGE_SEC:
        return None
    w = t >= (int(t[i]) - 3600)
    if w.sum() < MIN_BARS_60:
        return None          # 희소 표본은 60분 창 특징이 연구 기준(조밀 60봉)과 달라진다 → 평가 제외
    hi60, lo60 = float(h[w].max()), float(l[w].min())
    tv60 = float(tv[w].sum())
    w5 = t >= (int(t[i]) - 300)
    tv5 = float(tv[w5].sum()) if w5.any() else 0.0
    if n := int(w5.sum()):
        tv5 = tv5 * 5.0 / n  # 5분 창 봉 수 보정(결번 시 같은 분당 속도로 환산)
    k = int(np.searchsorted(t, int(t[i]) - 3600, "right")) - 1
    ret60 = (float(c[i]) / float(c[k]) - 1.0) * 100.0 if k >= 0 and c[k] > 0 else float("nan")
    return dict(range_pos=(float(c[i]) - lo60) / max(hi60 - lo60, 1e-12),
                dist_low60=(float(c[i]) / max(lo60, 1e-12) - 1.0) * 100.0,
                ret60=ret60, tv5_share=(tv5 / tv60) if tv60 > 0 else float("nan"),
                feat_ts=int(t[i]), feat_age_sec=int(dec_epoch) - (int(t[i]) + 60),
                n_bars_60=int(w.sum()))


def eval_arms(vals: dict) -> dict:
    out = {}
    for name, conds in ARMS.items():
        ok = True
        for col, op, thr in conds:
            x = vals.get(col)
            if x is None or (isinstance(x, float) and not np.isfinite(x)):
                ok = None
                break
            if not ((x >= thr) if op == ">=" else (x <= thr)):
                ok = False
                break
        out[name] = ok
    return out


def fill(obs_list: list, cons, max_n: int = 60) -> dict:
    """관측 행에 팔 플래그를 붙인다. 이미 붙은 행은 건너뛴다(멱등)."""
    done = err = skip = 0
    for o in obs_list[:max_n]:
        if o.get("arm_flags") is not None:
            continue
        dec = o.get("feat_asof_epoch") or o.get("decision_epoch")
        mk = o.get("symbol")
        if not dec or not mk:
            o["arm_state"] = "no_epoch"
            o["arm_flags"] = {}
            skip += 1
            continue
        try:
            v = symbol_feats(cons, mk, int(dec))
        except Exception:
            err += 1
            continue
        if v is None:
            o["arm_state"] = "no_bars"
            o["arm_flags"] = {}        # 재시도 금지(사후 재계산 = 미래참조 위험)
            skip += 1
            continue
        o["arm_vals"] = {k: (None if (isinstance(x, float) and not np.isfinite(x)) else x)
                         for k, x in v.items()}
        o["arm_flags"] = eval_arms(v)
        o["arm_state"] = "ok"
        o["arm_version"] = VERSION
        done += 1
    return dict(filled=done, skipped=skip, errors=err)


def stats(obs_list: list) -> dict:
    """전진 표본의 팔별 관측 통계(진입 차단 없음 — 플래그별 실현 손익 비교)."""
    rows = [o for o in obs_list if isinstance(o.get("arm_flags"), dict)
            and o.get("pnl_pct") is not None and o.get("status") == "closed"]
    if not rows:
        return dict(n=0, arms={})
    allp = np.array([r["pnl_pct"] for r in rows], float)
    out = {}
    for name in ARMS:
        sel = np.array([bool(r["arm_flags"].get(name)) for r in rows], float)
        m = sel == 1
        if m.sum() == 0:
            out[name] = dict(n=0)
            continue
        x = allp[m]
        pos, neg = x[x > 0].sum(), -x[x < 0].sum()
        out[name] = dict(n=int(m.sum()), mean_pct=round(float(x.mean()), 4),
                         win_rate=round(float((x > 0).mean()) * 100, 2),
                         pf=(round(float(pos / neg), 3) if neg > 0 else None),
                         delta_vs_all=round(float(x.mean() - allp.mean()), 4),
                         share=round(float(m.mean()), 4))
    return dict(n=int(len(rows)), all_mean_pct=round(float(allp.mean()), 4), arms=out)
