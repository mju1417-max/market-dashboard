#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C 코어 — 3시장 후보 스캔(C_new 진입) + 결과 라벨/손익.

경계
  · 원천 DB(upbit_1m/kr_1m/us_1m)는 `mode=ro` + `PRAGMA query_only=ON`만 사용한다.
  · 78차 엔진(`research/.p78_work/`)은 import만 — 파일 수정 없음.
  · 산출물은 `research/.p80_track_c/` 아래에만 쓴다.

핵심
  · 진입 규칙 C_new(79차 트랙B 확정): 신호봉 종가보다 높은 **확인봉**의 **다음 봉 시가**로 진입,
    신호봉 종가 대비 상한 +0.5%, 신호 가용(ts+60) 후 300초 이내. 미충족은 미체결.
  · 라벨 fmax120 = 진입가 기준 120분 창 내 최대 고가 상승률. 창이 세션종료/자료말단/거래공백으로
    완결되지 않으면(CENSORED/NOT_MATURED/SPARSE) '오르지 않음'으로 분류하지 않고 분리한다.
  · 비용은 항상 1회만: gross% - cost%p (UP/US 0.20, KR 0.41).
"""
from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C  # noqa: E402  (읽기 전용 import)

ROOT = "<WORKSPACE>"
COST = {"UP": 0.20, "KR": 0.41, "US": 0.20}
FLOOR = {"UP": 1.0e8, "KR": 5.0e7, "US": 1.0e5}
PRICE_FLOOR = {"UP": 10.0, "KR": 1000.0, "US": 1.0}
COOLDOWN = 1800
VALID_SEC = 300
LIMIT_PCT = 0.5
H120 = 120
TP, SL = 2.0, 1.5
FEATS = C.FEATURE_COLS
MIN_HIST = C.MIN_HIST
CUTOFF = C.CUTOFF_TS

# ── P81 트랙B 패치(2026-11-24) ────────────────────────────────────────────────
# 1) P81_US_DB        : US 원천 DB 경로 고정(고정 스냅샷 사본)
# 2) P81_US_RECV_CUTOFF: 해당 epoch초 이전에 '수신'된 봉만 보이도록 재구성
#                        (bar_receipts.received_at <= 값). 미지정이면 필터 없음.
P81_US_DB = os.environ.get("P81_US_DB", "")
_RECV = os.environ.get("P81_US_RECV_CUTOFF", "")
RECV_CUTOFF = int(_RECV) if _RECV else None
if P81_US_DB:
    C.MARKETS["US"]["db"] = P81_US_DB


def _load_sym_recv(conn, cfg, sym, cutoff):
    """p78_common.load_symbol_sqlite와 동일 규칙 + 수신시각 필터.

    bar_receipts에 수신기록이 있는 봉은 received_at<=RECV_CUTOFF인 것만 쓰고,
    수신기록이 없는 봉은 '당시 관측 여부 미확인'이지만 보존한다(삭제하지 않음).
    """
    rows = conn.execute(
        f"SELECT c.ts_utc, c.open, c.high, c.low, c.close, c.volume "
        f"FROM candles_1m c LEFT JOIN bar_receipts r "
        f"ON r.symbol = c.symbol AND r.bar_ts = c.ts_utc "
        f"WHERE c.{cfg['key']} = ? AND (r.received_at IS NULL OR r.received_at <= ?) "
        f"ORDER BY c.ts_utc", (sym, RECV_CUTOFF)).fetchall()
    if len(rows) < 2:
        return None
    parse = C.parse_ts
    kind = cfg["ts_kind"]
    ts = np.fromiter((parse(r[0], kind) for r in rows), dtype=np.int64, count=len(rows))
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    ts, o, h, l, c, v = C._clean(ts, o, h, l, c, v)
    if ts.size < 2:
        return None
    if cutoff is not None:
        m = ts <= cutoff
        ts, o, h, l, c, v = ts[m], o[m], h[m], l[m], c[m], v[m]
        if ts.size < 2:
            return None
    return ts, o, h, l, c, v


# ─────────────────────────────────────────────── 데이터 공급
def iter_bars(market: str, shard=None):
    """(symbol, dict(...)) 순차 공급. shard=(k,n) → 파일(UP)/종목(KR,US) n분할 중 k번째만."""
    cfg = C.MARKETS[market]
    if market == "UP":
        files = sorted(f for f in os.listdir(C.ARCHIVE_DIR) if f.endswith(".parquet"))
        if shard:
            files = [f for i, f in enumerate(files) if i % shard[1] == shard[0]]
        want = set(files)
        for fn, store in C.iter_archive_batches(cutoff=CUTOFF):
            if fn not in want:
                continue
            for s, d in store.items():
                yield s, d
        return
    mode = "regular" if market == "US" else "full"
    conn = C.ro(cfg["db"])
    syms = [r[0] for r in conn.execute(
        f"SELECT DISTINCT {cfg['key']} FROM candles_1m ORDER BY {cfg['key']}")]
    if shard:
        syms = [s for i, s in enumerate(syms) if i % shard[1] == shard[0]]
    for s in syms:
        if RECV_CUTOFF is not None and market == "US":
            ld = _load_sym_recv(conn, cfg, s, CUTOFF)
        else:
            ld = C.load_symbol_sqlite(conn, cfg["key"], s, cfg["ts_kind"], CUTOFF)
        if ld is None:
            continue
        ts, o, h, l, c, v = ld
        m, mins = C.session_mask(ts, market, mode)
        if m.sum() < MIN_HIST + 2:
            continue
        ts, o, h, l, c, v = ts[m], o[m], h[m], l[m], c[m], v[m]
        yield s, dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=c * v,
                      mins=mins[m], days=C.day_index(ts, market))
    conn.close()


# ─────────────────────────────────────────────── 1단계: 시장 중앙값(as-of, 1분 격자)
def market_index(market: str):
    t0, t1 = None, None
    day_last = {}
    for s, d in iter_bars(market):
        lo, hi = int(d["ts"][0]), int(d["ts"][-1])
        t0 = lo if t0 is None else min(t0, lo)
        t1 = hi if t1 is None else max(t1, hi)
        for dy, t in zip(d["days"], d["ts"]):
            dy = int(dy); t = int(t)
            if t > day_last.get(dy, 0):
                day_last[dy] = t
    n_min = (t1 - t0) // 60 + 2
    col = 0
    mat = None
    for s, d in iter_bars(market):
        ts, c = d["ts"], d["c"]
        j = np.searchsorted(ts, ts - 1800, side="right") - 1
        ok = j >= 0
        jj = np.where(ok, j, 0)
        stale = np.where(ok, ts - ts[jj], 10 ** 9) > 1800 + 300
        good = ok & (~stale)
        r = np.full(ts.size, np.nan, dtype=np.float32)
        r[good] = ((c[good] / c[jj[good]] - 1.0) * 100.0).astype(np.float32)
        if mat is None:
            mat = np.full((n_min, 512), np.nan, dtype=np.float32)
        if col >= mat.shape[1]:
            newm = np.full((n_min, mat.shape[1] + 256), np.nan, dtype=np.float32)
            newm[:, :mat.shape[1]] = mat
            del mat
            mat = newm
        gi = np.clip((ts - t0) // 60, 0, n_min - 1).astype(np.int64)
        mat[gi[good], col] = r[good]
        col += 1
    mat = mat[:, :col]
    S = np.sort(mat, axis=1)
    cnt = np.isfinite(mat).sum(axis=1)
    med = np.full(n_min, np.nan, dtype=np.float32)
    okc = cnt >= 20
    mid = cnt[okc] // 2
    med[okc] = S[okc, mid]
    del S, mat
    sess = {}
    if market != "UP":
        nominal_end_min = C.SESSIONS[market]["regular" if market == "US" else "full"][1]
        off = C.MARKETS[market]["offset"]
        for dy, t in day_last.items():
            nom = dy * 86400 + nominal_end_min * 60 - off
            sess[dy] = min(nom, t + 60)
    return dict(t0=int(t0), n_min=int(n_min), med=med, nsym=int(col), sess=sess,
                day_last=day_last)


# ─────────────────────────────────────────────── 2단계: 후보·진입·결과
def _bounds(ts, entry_ts, H, sess_end, data_end):
    """(마지막 완결봉 인덱스, 창 상태) — p78_common._win_bounds와 동일 규칙."""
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


def confirm_new(ts, o, c, i):
    """C_new: 확인봉(종가>신호봉 종가) 다음 봉 시가, 상한 +0.5%, 유효 300초."""
    i0 = int(ts[i]); avail = i0 + 60
    cap = float(c[i]) * (1.0 + LIMIT_PCT / 100.0)
    n = ts.size
    reason = "NO_CONFIRM"
    for j in range(i + 1, n):
        avail_j = int(ts[j] + 60)
        if avail_j - avail > VALID_SEC:
            break
        if not (c[j] > c[i]):
            continue
        m = j + 1
        if m >= n:
            reason = "NO_NEXT_BAR"
            break
        if int(ts[m] + 60) - avail > VALID_SEC:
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
                    wait_sec=int(ts[m] + 60 - avail), reason="OPEN_AFTER_CONFIRM", cap=cap)
    return dict(filled=False, m=None, entry_ts=None, entry_px=None, wait_sec=None,
                reason=reason, cap=cap)


def _exit_tpsl(ts, h, l, c, entry_ts, entry_px, sess_end, data_end, tp=TP, sl=SL, H=H120):
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    k, status = _bounds(ts, entry_ts, H, sess_end, data_end)
    if k < j0:
        return dict(net=np.nan, exit_ts=np.nan, hold=np.nan, reason=status, status=status,
                    ambiguous=False)
    lo_sl = entry_px * (1.0 - sl / 100.0)
    hi_tp = entry_px * (1.0 + tp / 100.0)
    sl_hit = np.flatnonzero(l[j0:k + 1] <= lo_sl)
    tp_hit = np.flatnonzero(h[j0:k + 1] >= hi_tp)
    a = int(sl_hit[0]) if sl_hit.size else 10 ** 9
    b = int(tp_hit[0]) if tp_hit.size else 10 ** 9
    if a == b and a != 10 ** 9:
        return dict(net=-sl, exit_ts=int(ts[j0 + a] + 60),
                    hold=float(ts[j0 + a] + 60 - entry_ts) / 60.0, reason="AMBIGUOUS_ORDER",
                    status=status, ambiguous=True)
    if a == 10 ** 9 and b == 10 ** 9:
        return dict(net=(float(c[k]) / entry_px - 1.0) * 100.0, exit_ts=int(ts[k] + 60),
                    hold=float(ts[k] + 60 - entry_ts) / 60.0,
                    reason="SESSION_END" if status == "CENSORED" else "TIME",
                    status=status, ambiguous=False)
    if a <= b:
        return dict(net=-sl, exit_ts=int(ts[j0 + a] + 60),
                    hold=float(ts[j0 + a] + 60 - entry_ts) / 60.0, reason="SL",
                    status=status, ambiguous=False)
    return dict(net=tp, exit_ts=int(ts[j0 + b] + 60),
                hold=float(ts[j0 + b] + 60 - entry_ts) / 60.0, reason="TP",
                status=status, ambiguous=False)


def sim(ts, o, h, l, c, i, sess_end, data_end, delay_bar=0, want_5min=True):
    """신호 i → C_new 진입(+delay_bar 봉 지연) → 120분 창 결과·청산손익(비용 전 %)."""
    cf = confirm_new(ts, o, c, i)
    out = dict(filled=0, fill_reason=cf["reason"], entry_ts=None, entry_px=None,
               wait_sec=None, cap=cf["cap"])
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
               entry_ts=entry_ts, entry_px=entry_px, wait_sec=cf["wait_sec"])
    # 창 결과
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    k, status = _bounds(ts, entry_ts, H120, sess_end, data_end)
    out.update(h120_ok=int(status == "OK"), h120_status=status)
    if k >= j0:
        n = k - j0 + 1
        out["h120_obs"] = int(n)
        out["h120_fmax"] = float((np.max(h[j0:k + 1]) / entry_px - 1.0) * 100.0)
        out["h120_fmin"] = float((np.min(l[j0:k + 1]) / entry_px - 1.0) * 100.0)
        out["h120_fret"] = float((c[k] / entry_px - 1.0) * 100.0)
        if status == "OK" and n < max(3, H120 // 2):
            out["h120_ok"] = 0
            out["h120_status"] = "SPARSE"
        # 최초 도달
        hh, ll, tt = h[j0:k + 1], l[j0:k + 1], ts[j0:k + 1]
        for th, key in ((1.0, "t_up1"), (2.0, "t_up2")):
            hit = np.flatnonzero(hh >= entry_px * (1 + th / 100.0))
            out[key] = float(tt[hit[0]] + 60 - entry_ts) / 60.0 if hit.size else np.nan
        for th, key in ((1.0, "t_dn1"), (1.5, "t_dn1_5")):
            hit = np.flatnonzero(ll <= entry_px * (1 - th / 100.0))
            out[key] = float(tt[hit[0]] + 60 - entry_ts) / 60.0 if hit.size else np.nan
        t2, ta = out.get("t_up2", np.nan), out.get("t_dn1_5", np.nan)
        if np.isfinite(t2) and np.isfinite(ta):
            out["race"] = "TP_FIRST" if t2 < ta else "SL_FIRST"
        elif np.isfinite(t2):
            out["race"] = "TP_ONLY"
        elif np.isfinite(ta):
            out["race"] = "SL_ONLY"
        else:
            out["race"] = "NEITHER"
        k5, _ = _bounds(ts, entry_ts, 5, sess_end, data_end)
        if k5 >= j0:
            out["ret5"] = float((c[k5] / entry_px - 1.0) * 100.0)
            out["fmax5"] = float((np.max(h[j0:k5 + 1]) / entry_px - 1.0) * 100.0)
            out["k5_ok"] = int(k5 - j0 + 1 >= 4)
        else:
            out["ret5"] = np.nan; out["fmax5"] = np.nan; out["k5_ok"] = 0
    else:
        out.update(h120_obs=0, h120_fmax=np.nan, h120_fmin=np.nan, h120_fret=np.nan,
                   t_up1=np.nan, t_up2=np.nan, t_dn1=np.nan, t_dn1_5=np.nan,
                   race="NO_DATA", ret5=np.nan, fmax5=np.nan, k5_ok=0)
    ex = _exit_tpsl(ts, h, l, c, entry_ts, entry_px, sess_end, data_end)
    out.update(gross=ex["net"], exit_ts=ex["exit_ts"], hold=ex["hold"],
               exit_reason=ex["reason"], exit_status=ex["status"], ambig=int(ex["ambiguous"]))
    # 5분 무반응 청산 실험(사전 고정: 5분 시점 수익률 < +0.2%면 그 종가로 청산)
    # 5분 이전에 이미 TP/SL로 청산된 거래는 그 청산을 그대로 쓴다(사후 덮어쓰기 금지).
    if want_5min:
        hold = out.get("hold", np.nan)
        already = np.isfinite(hold) and hold <= 5.0
        if (not already) and np.isfinite(out.get("ret5", np.nan)) and out["ret5"] < 0.2:
            k5, _ = _bounds(ts, entry_ts, 5, sess_end, data_end)
            out["gross_5nr"] = float(out["ret5"])
            out["exit5_ts"] = int(ts[k5] + 60)
        else:
            out["gross_5nr"] = out.get("gross", np.nan)
            out["exit5_ts"] = out.get("exit_ts", np.nan)
    return out


def scan_candidates(market: str, mi, chunk_rows=5000, shard=None):
    """후보 스캔 → 리스트(dict) 청크 yield. family: B_GEN3 / P* / N1 / REL30."""
    floor, pfloor = FLOOR[market], PRICE_FLOOR[market]
    t0, med = mi["t0"], mi["med"]
    sess_map = mi["sess"]
    rows = []

    def emit(d, f, i, family, extra=None):
        r = dict(symbol=d["_sym"], market=market, ts=int(d["ts"][i]), day=int(d["days"][i]),
                 family=family, sig_close=float(d["c"][i]))
        for k in FEATS:
            v = f[k][i]
            r[k] = float(v) if np.isfinite(v) else np.nan
        r["rel30"] = r["ret_30"] - (float(med[np.clip((r["ts"] - t0) // 60, 0, med.size - 1)])
                                    if np.isfinite(med[np.clip((r["ts"] - t0) // 60, 0, med.size - 1)])
                                    else np.nan)
        if extra:
            r.update(extra)
        rows.append(r)

    for s, d in iter_bars(market, shard=shard):
        d["_sym"] = s
        ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
        m = ts.size
        f = C.features(d)
        gi = np.clip((ts - t0) // 60, 0, med.size - 1)
        m30 = med[gi].astype(np.float32)
        f["mkt_med30"] = m30
        f["rel30"] = f["ret_30"] - m30
        tv = c * v
        ar = np.arange(m)
        recency = np.zeros(m, bool); recency[1:] = (np.diff(ts) <= 300)
        span_ok = np.ones(m, bool)
        ii = ar[MIN_HIST:]
        span_ok[ii] = (ts[ii] - ts[ii - MIN_HIST]) <= 3 * 86400
        elig = ((ar >= MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                & (f["turnover_60"] >= floor) & (c >= pfloor) & (ar + 1 < m))
        if not elig.any():
            continue
        data_end = int(ts[-1] + 60)
        masks = C.pattern_masks(f, c, floor, None)
        masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                           & (f["turnover_60"] >= 1e7) & (c >= pfloor))
        masks["N1_LOWVOL_INFLOW"] = (
            np.isfinite(f["rng_60"]) & (f["rng_60"] <= 1.20) & (f["tv_z2"] >= 3.0)
            & (f["ret_5"] >= 0.3) & (f["ma20_gap"] >= 0.0) & (f["ret_60"] <= 3.0)
            & (f["close_pos_5"] >= 0.6))
        masks["REL30"] = (np.isfinite(f["rel30"]) & (f["ret_30"] >= 0.5) & (f["rng_15"] >= 0.8))
        for fam, mask in masks.items():
            idxs = np.flatnonzero(mask & elig)
            lastp = -10 ** 18
            for i in idxs:
                t = int(ts[i])
                if t - lastp < COOLDOWN:
                    continue
                lastp = t
                dy = int(d["days"][i])
                sess_end = sess_map.get(dy) if sess_map else None
                res = sim(ts, o, h, l, c, i, sess_end, data_end)
                extra = {"score": float(f["rel30"][i]) if np.isfinite(f["rel30"][i]) else np.nan}
                extra.update({("x_" + k): vv for k, vv in res.items()})
                if fam == "B_GEN3":
                    r2 = sim(ts, o, h, l, c, i, sess_end, data_end, delay_bar=2, want_5min=False)
                    extra["x2_filled"] = r2["filled"]
                    extra["x2_gross"] = r2.get("gross", np.nan)
                    extra["x2_exit_ts"] = r2.get("exit_ts", np.nan)
                    extra["x2_entry_px"] = r2.get("entry_px") if r2.get("entry_px") else np.nan
                emit(d, f, i, fam, extra)
        if len(rows) >= chunk_rows:
            yield _norm(rows)
            rows = []
    if rows:
        yield _norm(rows)


STR_FIELDS = ("symbol", "market", "family", "x_fill_reason", "x_h120_status", "x_race",
              "x_exit_reason", "x_exit_status")
ALL_FIELDS = tuple(FEATS) + ("symbol", "market", "ts", "day", "family", "sig_close", "score",
    "x_filled", "x_fill_reason", "x_entry_ts", "x_entry_px", "x_wait_sec", "x_cap",
    "x_h120_ok", "x_h120_status", "x_h120_obs", "x_h120_fmax", "x_h120_fmin", "x_h120_fret",
    "x_t_up1", "x_t_up2", "x_t_dn1", "x_t_dn1_5", "x_race", "x_ret5", "x_fmax5", "x_k5_ok",
    "x_gross", "x_exit_ts", "x_hold", "x_exit_reason", "x_exit_status", "x_ambig",
    "x_gross_5nr", "x_exit5_ts", "x2_filled", "x2_gross", "x2_exit_ts", "x2_entry_px")


def _norm(rows):
    """열 타입·집합 통일: 문자열은 그대로, 나머지는 float(None→NaN). 누락 열은 채운다."""
    for r in rows:
        for k in ALL_FIELDS:
            if k not in r:
                r[k] = "" if k in STR_FIELDS else float("nan")
        for k, v in r.items():
            if isinstance(v, str):
                continue
            try:
                r[k] = float(v) if v is not None else float("nan")
            except (TypeError, ValueError):
                r[k] = str(v)
    return rows
