#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C 코어 — 진입(C_new/상한해제) · 청산(TP2/SL1.5/120) · 청산변형(5분무반응/N1/결합)
· 가설1 내부관찰→눌림·회복 확인 · 급등 사건(+5%).

사전 고정 정의(이 파일 상단이 계약이다 — 81차 지시서 4항)
  · 신호봉 i, 가용 = ts[i]+60
  · C_new 진입: 확인봉(종가>신호봉 종가) **다음 봉 시가**, 신호봉 종가 대비 상한 +0.5%,
    신호 가용 후 300초 이내. 미충족 = 미체결(거래 0건).
  · CHASE: 같은 확인 규칙에서 **상한을 풀고**(무제한) 체결 — '이미 오른 종목 추격' 대조군.
  · 청산 TP2/SL1.5/120: 같은 봉에서 TP·SL 동시 터치 시 SL 우선(보수).
  · 라벨 fmax120/fmin120은 진입가 대비 120분 창. 창이 세션종료/자료말단/거래공백이면
    CENSORED/NOT_MATURED/SPARSE로 분리하고, OK만 학습·분모에 쓴다.
  · 비용은 `gross% - cost%p` 1회. 2배 비용 민감도 = `gross - 2*cost`(해석적).
"""
from __future__ import annotations

import numpy as np

LIMIT_PCT = 0.5
VALID_SEC = 300
H120 = 120
TP, SL = 2.0, 1.5

# 가설1 사전 고정
H1_MAXWAIT_MIN = 15      # 내부 관찰 후 확인 대기 상한(분)
H1_PULL_PCT = 0.3        # 짧은 눌림 최소 깊이(%)
H1_FLOOR_VS_SIG = -0.5   # 회복 시 신호봉 종가 대비 허용 하한(%)

# 청산 변형 사전 고정
NR_MIN, NR_RET = 5, 0.2  # 5분 무반응: 5분 시점 수익률 < +0.2% → 그 종가 청산


def _bounds(ts, entry_ts, H, sess_end, data_end):
    target_end = entry_ts + H * 60
    if data_end is not None and data_end < target_end:
        status = "NOT_MATURED"
    elif sess_end is not None and sess_end < target_end:
        status = "CENSORED"
    else:
        status = "OK"
    obs_end = target_end if sess_end is None else min(target_end, sess_end)
    last_ts = obs_end - 60
    k = int(np.searchsorted(ts, last_ts, side="right") - 1)
    return k, status


def confirm_new(ts, o, c, i, cap_pct=LIMIT_PCT, max_wait=VALID_SEC):
    i0 = int(ts[i]); avail = i0 + 60
    cap = float(c[i]) * (1.0 + cap_pct / 100.0) if cap_pct is not None else np.inf
    n = ts.size
    reason = "NO_CONFIRM"
    for j in range(i + 1, n):
        if int(ts[j] + 60) - avail > max_wait:
            break
        if not (c[j] > c[i]):
            continue
        m = j + 1
        if m >= n:
            reason = "NO_NEXT_BAR"
            break
        if int(ts[m] + 60) - avail > max_wait:
            reason = "NO_TIME_LEFT_AFTER_CONFIRM"
            break
        px = float(o[m])
        if not (np.isfinite(px) and px > 0):
            reason = "BAD_PRICE"
            continue
        if px > cap:
            reason = "CAP_EXCEEDED"
            break
        return dict(filled=True, m=int(m), entry_ts=int(ts[m] + 60), entry_px=px,
                    wait_sec=int(ts[m] + 60 - avail), reason="OPEN_AFTER_CONFIRM",
                    cap=float(cap) if np.isfinite(cap) else None)
    return dict(filled=False, m=None, entry_ts=None, entry_px=None, wait_sec=None,
                reason=reason, cap=float(cap) if np.isfinite(cap) else None)


def exit_tpsl(ts, h, l, c, entry_ts, entry_px, sess_end, data_end, tp=TP, sl=SL, H=H120):
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    k, status = _bounds(ts, entry_ts, H, sess_end, data_end)
    if k < j0:
        return dict(gross=np.nan, exit_ts=np.nan, exit_idx=None, hold=np.nan, reason="NO_DATA",
                    status="NO_DATA", ambiguous=False)
    lo_sl = entry_px * (1.0 - sl / 100.0)
    hi_tp = entry_px * (1.0 + tp / 100.0)
    sl_hit = np.flatnonzero(l[j0:k + 1] <= lo_sl)
    tp_hit = np.flatnonzero(h[j0:k + 1] >= hi_tp)
    a = int(sl_hit[0]) if sl_hit.size else 10 ** 9
    b = int(tp_hit[0]) if tp_hit.size else 10 ** 9
    if a == b and a != 10 ** 9:
        return dict(gross=-sl, exit_ts=int(ts[j0 + a] + 60), exit_idx=int(j0 + a),
                    hold=float(ts[j0 + a] + 60 - entry_ts) / 60.0, reason="AMBIGUOUS_ORDER",
                    status=status, ambiguous=True)
    if a == 10 ** 9 and b == 10 ** 9:
        return dict(gross=(float(c[k]) / entry_px - 1.0) * 100.0, exit_ts=int(ts[k] + 60),
                    exit_idx=int(k), hold=float(ts[k] + 60 - entry_ts) / 60.0,
                    reason="SESSION_END" if status == "CENSORED" else "TIME",
                    status=status, ambiguous=False)
    if a <= b:
        return dict(gross=-sl, exit_ts=int(ts[j0 + a] + 60), exit_idx=int(j0 + a),
                    hold=float(ts[j0 + a] + 60 - entry_ts) / 60.0, reason="SL",
                    status=status, ambiguous=False)
    return dict(gross=tp, exit_ts=int(ts[j0 + b] + 60), exit_idx=int(j0 + b),
                hold=float(ts[j0 + b] + 60 - entry_ts) / 60.0, reason="TP",
                status=status, ambiguous=False)


def _px_at(ts, o, c, j):
    """j봉 다음 봉 시가(없거나 300초 넘게 벌어지면 종가)."""
    if j + 1 < ts.size and int(ts[j + 1] - ts[j]) <= 300:
        return float(o[j + 1]), int(ts[j] + 60)
    return float(c[j]), int(ts[j] + 60)


def sim_from_bar(ts, o, h, l, c, i, sess_end, data_end, cap_pct=LIMIT_PCT, delay_bar=0):
    """신호봉 i → 진입 → 120분 창 통계 + 기본 청산."""
    cf = confirm_new(ts, o, c, i, cap_pct=cap_pct)
    out = dict(filled=0, fill_reason=cf["reason"], entry_ts=np.nan, entry_px=np.nan,
               wait_sec=np.nan, cap=cf["cap"] if cf["cap"] is not None else np.nan,
               h120_ok=0, h120_status="NO_FILL", h120_fmax=np.nan, h120_fmin=np.nan,
               h120_fret=np.nan, ret5=np.nan, k5_ok=0, gross=np.nan, exit_ts=np.nan,
               hold=np.nan, exit_reason="NO_FILL", exit_status="NO_FILL", ambig=0,
               t_up1=np.nan, t_up2=np.nan, t_dn1=np.nan, t_dn1_5=np.nan, race="NO_FILL",
               exit_idx=-1, entry_idx=-1)
    if not cf["filled"]:
        return out
    m = cf["m"] + int(delay_bar)
    if m >= ts.size:
        out["fill_reason"] = "DELAY_NO_BAR"
        return out
    entry_ts = int(ts[m] + 60)
    entry_px = float(o[m])
    if not (np.isfinite(entry_px) and entry_px > 0):
        out["fill_reason"] = "DELAY_BAD_PRICE"
        return out
    out.update(filled=1, fill_reason=cf["reason"] if delay_bar == 0 else "DELAYED",
               entry_ts=entry_ts, entry_px=entry_px, wait_sec=cf["wait_sec"],
               entry_idx=int(m))
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    k, status = _bounds(ts, entry_ts, H120, sess_end, data_end)
    if k < j0:                     # 창 안에 관측 봉이 없음(진입 직후 거래 공백)
        status = "NO_DATA"
    out.update(h120_ok=int(status == "OK"), h120_status=status)
    if k >= j0:
        n = k - j0 + 1
        out["h120_fmax"] = float((np.max(h[j0:k + 1]) / entry_px - 1.0) * 100.0)
        out["h120_fmin"] = float((np.min(l[j0:k + 1]) / entry_px - 1.0) * 100.0)
        out["h120_fret"] = float((c[k] / entry_px - 1.0) * 100.0)
        if status == "OK" and n < max(3, H120 // 2):
            out["h120_ok"] = 0
            out["h120_status"] = "SPARSE"
        hh, ll, tt = h[j0:k + 1], l[j0:k + 1], ts[j0:k + 1]
        for th, key in ((1.0, "t_up1"), (2.0, "t_up2")):
            hit = np.flatnonzero(hh >= entry_px * (1 + th / 100.0))
            out[key] = float(tt[hit[0]] + 60 - entry_ts) / 60.0 if hit.size else np.nan
        for th, key in ((1.0, "t_dn1"), (1.5, "t_dn1_5")):
            hit = np.flatnonzero(ll <= entry_px * (1 - th / 100.0))
            out[key] = float(tt[hit[0]] + 60 - entry_ts) / 60.0 if hit.size else np.nan
        t2, ta = out["t_up2"], out["t_dn1_5"]
        if np.isfinite(t2) and np.isfinite(ta):
            out["race"] = "TP_FIRST" if t2 < ta else "SL_FIRST"
        elif np.isfinite(t2):
            out["race"] = "TP_ONLY"
        elif np.isfinite(ta):
            out["race"] = "SL_ONLY"
        else:
            out["race"] = "NEITHER"
        k5, _ = _bounds(ts, entry_ts, NR_MIN, sess_end, data_end)
        if k5 >= j0:
            out["ret5"] = float((c[k5] / entry_px - 1.0) * 100.0)
            out["k5_ok"] = int(k5 - j0 + 1 >= 4)
    ex = exit_tpsl(ts, h, l, c, entry_ts, entry_px, sess_end, data_end)
    out.update(gross=ex["gross"], exit_ts=ex["exit_ts"], hold=ex["hold"],
               exit_reason=ex["reason"], exit_status=ex["status"], ambig=int(ex["ambiguous"]),
               exit_idx=ex["exit_idx"] if ex["exit_idx"] is not None else -1)
    return out


def exit_variants(ts, o, h, l, c, base, n1_mask, sess_end, data_end):
    """기본 청산 대비 3변형: 5분무반응 / N1 보유중 전량청산 / 결합.

    모두 **같은 진입**을 쓰고 청산만 바꾼다. 조기 청산 뒤 기준 청산까지의 최대 상승(놓친 상승)을 함께 낸다.
    """
    out = dict(x5_gross=np.nan, x5_exit_ts=np.nan, x5_fg=np.nan,
               xn_gross=np.nan, xn_exit_ts=np.nan, xn_fg=np.nan, xn_n50=np.nan,
               xc_gross=np.nan, xc_exit_ts=np.nan, xc_fg=np.nan, xc_kind="BASE")
    if base.get("filled", 0) != 1 or not np.isfinite(base.get("gross", np.nan)):
        return out
    entry_ts, entry_px = base["entry_ts"], base["entry_px"]
    kb = int(base["exit_idx"])
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    if kb < j0:
        return out
    g_base = float(base["gross"])
    out.update(x5_gross=g_base, x5_exit_ts=base["exit_ts"],
               xn_gross=g_base, xn_exit_ts=base["exit_ts"], xn_n50=g_base,
               xc_gross=g_base, xc_exit_ts=base["exit_ts"], xc_kind="BASE")

    # ── 5분 무반응
    k5, _ = _bounds(ts, entry_ts, NR_MIN, sess_end, data_end)
    if k5 >= j0 and base["hold"] > NR_MIN and np.isfinite(base.get("ret5", np.nan)):
        if base["ret5"] < NR_RET:
            px = float(c[k5])
            out["x5_gross"] = float((px / entry_px - 1.0) * 100.0)
            out["x5_exit_ts"] = int(ts[k5] + 60)
            if kb > k5:
                out["x5_fg"] = float((np.max(h[k5 + 1:kb + 1]) / px - 1.0) * 100.0)

    # ── N1 보유 중 발생 → 다음 봉 시가 전량 청산(50% 축소도 병기)
    if n1_mask is not None and kb > j0:
        seg = np.flatnonzero(n1_mask[j0:kb])       # j0..kb-1 (kb는 기본 청산봉 → 제외, 보수적)
        if seg.size:
            j = int(j0 + seg[0])
            px, xts = _px_at(ts, o, c, j)
            gn = float((px / entry_px - 1.0) * 100.0)
            out["xn_gross"] = gn
            out["xn_exit_ts"] = xts
            # 50% 축소: 비례 수수료 모형에서 매도대금 동일 → 추가비용 0
            out["xn_n50"] = 0.5 * gn + 0.5 * g_base
            if kb > j:
                out["xn_fg"] = float((np.max(h[j + 1:kb + 1]) / px - 1.0) * 100.0)

    # ── 결합: 먼저 발생한 트리거
    xs = []
    if np.isfinite(out["xn_exit_ts"]) and out["xn_gross"] != g_base:
        xs.append((int(out["xn_exit_ts"]), out["xn_gross"], out["xn_fg"], "N1"))
    if np.isfinite(out["x5_exit_ts"]) and out["x5_exit_ts"] != base["exit_ts"]:
        xs.append((int(out["x5_exit_ts"]), out["x5_gross"], out["x5_fg"], "5NR"))
    if xs:
        xs.sort(key=lambda t: t[0])
        _, g, fg, kind = xs[0]
        out.update(xc_gross=float(g), xc_exit_ts=xs[0][0], xc_fg=fg, xc_kind=kind)
    return out


def h1_search(ts, o, h, l, c, i, sess_end, data_end, max_wait=H1_MAXWAIT_MIN):
    """가설1 — 내부 관찰(i) 후 '짧은 눌림 → 회복' 확인봉(j)에서만 사용자 발송.

    반환: watch_ts(내부 관찰), alert_ts(사용자 발송), pull_depth(%), wait_min,
          그리고 j 이후 C_new(상한 +0.5%)·상한해제 두 가지 체결 결과.
    """
    c0 = float(c[i])
    n = ts.size
    watch_ts = int(ts[i] + 60)
    out = dict(h1_watch_ts=watch_ts, h1_alert_ts=np.nan, h1_wait_min=np.nan, h1_pull=np.nan,
               h1_confirmed=0, h1_alert_idx=-1)
    lo = np.inf
    pull = False
    jend = min(i + max_wait, n - 1)
    for j in range(i + 1, jend + 1):
        lo = min(lo, float(l[j]))
        if lo <= c0 * (1.0 - H1_PULL_PCT / 100.0):
            pull = True
        if pull and c[j] > h[j - 1] and c[j] >= c0 * (1.0 + H1_FLOOR_VS_SIG / 100.0):
            out.update(h1_alert_ts=int(ts[j] + 60), h1_wait_min=float(ts[j] + 60 - watch_ts) / 60.0,
                       h1_pull=float((c0 - lo) / c0 * 100.0), h1_confirmed=1, h1_alert_idx=int(j))
            a = sim_from_bar(ts, o, h, l, c, j, sess_end, data_end, cap_pct=LIMIT_PCT)
            b = sim_from_bar(ts, o, h, l, c, j, sess_end, data_end, cap_pct=None)
            for k in ("filled", "fill_reason", "entry_ts", "entry_px", "wait_sec", "gross",
                      "exit_ts", "hold", "exit_reason", "exit_idx", "h120_ok", "h120_status",
                      "h120_fmax", "h120_fmin", "h120_fret", "ret5", "t_up2", "t_dn1_5", "race"):
                out["h1_" + k] = a[k]
            out["h1_fill_reason"] = a["fill_reason"]
            out["h1_gross_nocap"] = b["gross"]
            out["h1_filled_nocap"] = b["filled"]
            out["h1_exit_ts_nocap"] = b["exit_ts"]
            c2 = sim_from_bar(ts, o, h, l, c, j, sess_end, data_end, delay_bar=2)
            out["h1_d2_filled"] = c2["filled"]
            out["h1_d2_gross"] = c2["gross"]
            out["h1_d2_exit_ts"] = c2["exit_ts"]
            return out
    # 미확인: 기준(직접 발송) 대비 얼마를 놓쳤는지 측정용으로 15분 뒤 상태 기록
    if i + max_wait < n:
        out["h1_late_ret"] = float((c[min(i + max_wait, n - 1)] / c0 - 1.0) * 100.0)
    return out


def surge_events(ts, o, h, c, days, f, market, price_floor, turnover_floor,
                 ths=(2.0, 3.0, 5.0), cooldown=3600, hmax=30):
    """+2/+3/+5% 급등 사건(전방 30분, 에피소드 첫 봉, 쿨다운) — 79차 정의 재현.

    gain30 = max(high[i+1..i+30]) / open[i+1] - 1.
    """
    n = ts.size
    if n < hmax + 2:
        return []
    W = np.lib.stride_tricks.sliding_window_view(h, hmax).max(axis=1)       # W[s]=max(h[s:s+30])
    hi30 = np.full(n, np.nan)
    if n > hmax:
        hi30[:n - hmax] = W[1:n - hmax + 1]                                 # max(h[i+1:i+31]) = 30봉
    nxt_ok = np.zeros(n, bool)
    nxt_ok[:-1] = np.diff(ts) <= 300
    ref = np.full(n, np.nan)
    ref[:-1] = o[1:]
    with np.errstate(invalid="ignore", divide="ignore"):
        g30 = (hi30 / ref - 1.0) * 100.0
    end = np.searchsorted(ts, ts + hmax * 60, side="right")
    cnt = end - (np.arange(n) + 1)
    ok_win = (cnt >= 5) & nxt_ok & np.isfinite(g30)
    tv = f["turnover_60"]
    rel30 = f.get("rel30", np.full(n, np.nan))
    elig = (np.isfinite(tv) & (tv >= turnover_floor) & (c >= price_floor)
            & (np.arange(n) >= 240))
    out = []
    for th in ths:
        cand = np.flatnonzero(ok_win & (g30 >= th))
        lastt = -10 ** 18
        for i in cand:
            t = int(ts[i])
            if t - lastt < cooldown:
                continue
            lastt = t
            out.append(dict(market=market, symbol="", ts=t, day=int(days[i]), th=float(th),
                            gain30=float(g30[i]), entry_px=float(ref[i]), elig=int(elig[i]),
                            ret_30=float(f["ret_30"][i]) if np.isfinite(f["ret_30"][i]) else np.nan,
                            rel30=float(rel30[i]) if np.isfinite(rel30[i]) else np.nan))
    return out
