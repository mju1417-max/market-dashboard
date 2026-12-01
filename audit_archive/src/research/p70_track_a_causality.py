#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_causality.py — 제70차 트랙A 2항: 진입가격 시간적 인과성 재검증.

무엇을 하나
  ① p69 원장·데이터셋에서 **재생·LIVE 모든 예측**의 4개 시각을 분리한다
     (`entry_ts`, `decision_ts`, `actual_created_utc`, `quote_received_at`).
  ② 시간 역행(entry_ts < decision_ts, LIVE는 entry_ts < actual_created_utc) 체결을 **전수 검출**한다.
  ③ 인과 진입 규칙(entry = decision 이후 첫 가용 5분봉 시가)으로 라벨을 다시 계산해
     UP·KR·US 성능표를 동일 규칙으로 재산출한다(수정 전/후 비용·수익·승률·MDD).

라벨 3변형(차이의 원인을 분해하기 위해)
  V0 = p69 그대로        : MFE/MAE 창은 판단봉(i) 기준, 수익·적중은 다음봉(nxt) 기준
  V1 = 앵커만 교정        : 모든 라벨 창을 진입봉(nxt) 기준 (진입가는 p69와 동일 = 역행 그대로)
  V2 = 인과 진입(이번 교정): 진입봉 = decision_ts 이후 첫 가용 5분봉, 라벨 창도 그 봉 기준

읽기: p69 원장·데이터셋·수집기 1분봉(모두 mode=ro). 쓰기: research/.p70_track_a/ 만.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402
import p68_track_b_multimarket as M68  # noqa: E402

TICK = C.TICK
HB = C.HB
OUT = C.OUT70


# ───────────────────────────────────────────────────────── 공통 유틸
def first_hit_at(hf, lf, j, w, thr, is_max):
    """j 이후(j+1..j+w) 첫 조건 도달까지의 빈 수(≤w). p69 `_first_hit` 와 같은 정의."""
    if j is None or j < 0:
        return -1
    a = int(j) + 1
    b = min(int(j) + 1 + int(w), hf.size)
    if b <= a:
        return -1
    seg = hf[a:b] if is_max else lf[a:b]
    with np.errstate(invalid="ignore"):
        ok = seg >= thr if is_max else seg <= thr
    if not ok.any():
        return -1
    return int(np.argmax(ok)) + 1


def _fwd_max(x, w):
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([x, np.full(w - 1, np.nan)])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        return np.nanmax(sw, axis=1)


def _fwd_min(x, w):
    from numpy.lib.stride_tricks import sliding_window_view
    pad = np.concatenate([x, np.full(w - 1, np.nan)])
    sw = sliding_window_view(pad, w)
    with np.errstate(all="ignore"):
        return np.nanmin(sw, axis=1)


VKEYS = ["r", "pend", "hit5", "hit10", "hit20", "tp", "sl", "mfe", "mae", "t5"]


def row_labels(hf, lf, cff_s, fmax, fmin, anchor, entry, B, d_end, variant_anchor_mfe=False):
    """한 예측행의 4기간 라벨. anchor=진입봉 인덱스(없으면 -1)."""
    out = {}
    j = int(anchor) if anchor is not None else -1
    for hz, w in HB.items():
        mfe = mae = r = np.nan
        pend = 1
        if j >= 0 and np.isfinite(entry):
            mi = int(j) if variant_anchor_mfe else int(j)
            if mi < B:
                m = fmax[hz][mi] / entry - 1.0
                n = fmin[hz][mi] / entry - 1.0
                mfe = float(m) if np.isfinite(m) else np.nan
                mae = float(n) if np.isfinite(n) else np.nan
            le = int(j) + w - 1
            pend = 1 if le > d_end else 0
            if le < B:
                rv = cff_s[le] / entry - 1.0
                r = float(rv) if np.isfinite(rv) else np.nan
        out[f"mfe_{hz}"] = mfe
        out[f"mae_{hz}"] = mae
        out[f"r_{hz}"] = r
        out[f"pend_{hz}"] = pend
    return out


def hits_for(hf, lf, anchor, entry, w_max=864):
    if anchor is None or anchor < 0 or not np.isfinite(entry):
        return dict(t5=-1, t10=-1, t20=-1, tsl=-1)
    return dict(t5=first_hit_at(hf, lf, anchor, w_max, entry * 1.05, True),
                t10=first_hit_at(hf, lf, anchor, w_max, entry * 1.10, True),
                t20=first_hit_at(hf, lf, anchor, w_max, entry * 1.20, True),
                tsl=first_hit_at(hf, lf, anchor, w_max, entry * 0.95, False))


def hz_hits(t, w):
    """(t5→기간별 hit/tp/sl) p69 와 같은 정의."""
    out = {}
    for hz in HB:
        ww = HB[hz]
        t5, t10, t20, tsl = t["t5"], t["t10"], t["t20"], t["tsl"]
        out[f"hit5_{hz}"] = 1 if (t5 >= 0) else 0          # offset 은 호출부에서 w 와 비교
        out[f"hit5ofs_{hz}"] = int(t5)
        out[f"hit10ofs_{hz}"] = int(t10)
        out[f"hit20ofs_{hz}"] = int(t20)
        out[f"slofs_{hz}"] = int(tsl)
    return out


# ───────────────────────────────────────────────────────── 1) p69 원장 4시각 분리·역행 검출
def audit(verbose=True):
    con = C.ro(C.LEDGER69)
    res = {}
    detail = {}
    for mk in C.MARKETS:
        z = np.load(C.MM69 / f"{mk}_dataset.npz", allow_pickle=False)
        b0 = int(z["b0"])
        syms = np.load(C.MM69 / f"{mk}_sym.npy")
        bins = np.load(C.MM69 / f"{mk}_bin.npy")
        nxt = np.load(C.MM69 / f"{mk}_nxt.npy")
        key = M68.row_index(syms, bins)
        rows = con.execute(
            "select pred_id, symbol, last_bar_ts, decision_ts, actual_created_utc,"
            " last_bar_received_at, receipt_proven, receipt_source, record_type"
            " from predictions where market=? order by decision_ts", (mk,)).fetchall()
        per = {"HISTORICAL_REPLAY": [], "LIVE_PROSPECTIVE_SHADOW": []}
        for pid, sym, lb, dec, ac, ra, rp, src, rt in rows:
            i = key(sym, int(lb) // TICK - b0)
            ets = (int(nxt[i]) + b0) * TICK if (i is not None and int(nxt[i]) >= 0) else None
            ref = int(ac) if rt == "LIVE_PROSPECTIVE_SHADOW" else int(dec)
            de = d_end_now if rt == "LIVE_PROSPECTIVE_SHADOW" else d_end
            rec = dict(pid=pid, sym=sym, lb=int(lb), dec=int(dec), created=int(ac), receipt=ra,
                       entry_ts=ets, receipt_proven=int(rp), receipt_src=src,
                       bar_close=(int(lb) + TICK))
            per[rt].append(rec)
        out = {}
        for rt, recs in per.items():
            if not recs:
                out[rt] = {"n": 0}
                continue
            ets = np.array([r["entry_ts"] if r["entry_ts"] is not None else -1 for r in recs], np.int64)
            dec = np.array([r["dec"] for r in recs], np.int64)
            cre = np.array([r["created"] for r in recs], np.int64)
            rac = np.array([(-1 if r["receipt"] is None else int(r["receipt"])) for r in recs], np.int64)
            has = ets >= 0
            rev_dec = has & (ets < dec)
            rev_cre = has & (ets < cre)
            rev_rec = has & (rac >= 0) & (ets < rac)
            gap = (dec - ets)[rev_dec]
            gcre = (cre - ets)[rev_cre]
            out[rt] = {
                "n": len(recs), "with_entry": int(has.sum()),
                "entry_before_decision": int(rev_dec.sum()),
                "entry_before_decision_pct": C.r_(100.0 * rev_dec.sum() / max(int(has.sum()), 1), 2),
                "entry_before_created": int(rev_cre.sum()),
                "entry_before_created_pct": C.r_(100.0 * rev_cre.sum() / max(int(has.sum()), 1), 2),
                "entry_before_receipt": int(rev_rec.sum()),
                "gap_s_decision": {"min": int(gap.min()) if gap.size else None,
                                   "p50": float(np.median(gap)) if gap.size else None,
                                   "max": int(gap.max()) if gap.size else None},
                "gap_s_created": {"min": int(gcre.min()) if gcre.size else None,
                                  "p50": float(np.median(gcre)) if gcre.size else None,
                                  "max": int(gcre.max()) if gcre.size else None},
                "created_minus_decision_s": {"min": int((cre - dec).min()), "p50": float(np.median(cre - dec)),
                                            "max": int((cre - dec).max())},
                "quote_receipt_coverage": C.r_(100.0 * float((rac >= 0).mean()), 2),
            }
        res[mk] = out
        detail[mk] = per
        if verbose:
            print(f"[audit {mk}] " + " | ".join(
                f"{rt}: n={v['n']} rev_dec={v.get('entry_before_decision')} "
                f"rev_created={v.get('entry_before_created')}" for rt, v in out.items()), flush=True)
    con.close()
    tot = {}
    for mk, d in res.items():
        for rt in ("HISTORICAL_REPLAY", "LIVE_PROSPECTIVE_SHADOW"):
            k = rt
            tot.setdefault(k, {"n": 0, "with_entry": 0, "entry_before_decision": 0,
                               "entry_before_created": 0, "entry_before_receipt": 0})
            for f in ("n", "with_entry", "entry_before_decision", "entry_before_created", "entry_before_receipt"):
                tot[k][f] += d[rt].get(f, 0) or 0
    out = {"generated_at": C.now_kst(), "by_market": res, "totals": tot,
           "rule": {"replay": "entry_ts >= decision_ts", "live": "entry_ts >= actual_created_utc 및 호가 수신 이후"},
           "entry_source": "p69 원장 last_bar_ts → p69 데이터셋 nxt(다음 가용 5분봉) 시가 시각"}
    C.jsave(OUT / "entry_causality_audit.json", out)
    return out


# ───────────────────────────────────────────────────────── 2) 인과 라벨 재계산
def build_entries(mk, verbose=True):
    t0 = time.monotonic()
    cfg = C.MARKETS[mk]
    W = C.WINDOWS[mk]
    z = np.load(C.MM69 / f"{mk}_dataset.npz", allow_pickle=False)
    b0 = int(z["b0"]); B = int(z["B"]); d_end = int(z["d_end"])
    syms_ds = np.load(C.MM69 / f"{mk}_sym.npy")
    bins_ds = np.load(C.MM69 / f"{mk}_bin.npy")
    nxt_ds = np.load(C.MM69 / f"{mk}_nxt.npy")
    rkey = M68.row_index(syms_ds, bins_ds)

    con = C.ro(C.LEDGER69)
    prows = con.execute(
        "select pred_id, symbol, last_bar_ts, decision_ts, actual_created_utc, last_bar_received_at,"
        " record_type from predictions where market=? order by decision_ts", (mk,)).fetchall()
    con.close()

    lag = cfg["lag_s"]
    by_sym = {}
    for k, r in enumerate(prows):
        by_sym.setdefault(str(r[1]), []).append((k, r))

    universe = sorted({str(r[1]) for r in prows})
    t_from = C.ts_iso(W["build_from"])
    t_to = max(C.data_end(mk), C.utcnow()) + 600
    bars = C.C69.C68.bars_from_db(cfg["db"], cfg["key"], universe, t_from, t_to)
    # p69 데이터셋의 격자(B)는 13:20 에 고정되어 있다. LIVE 행의 라벨 창이 지금 데이터까지
    # 닿도록 격자를 **현재 마지막 봉까지 확장**한다(재생 행의 d_end 는 p69 값 그대로 쓴다).
    B0 = int(B)
    B_now = B0 - 1
    for _b in bars.values():
        if _b["ts"].size:
            B_now = max(B_now, int(int(_b["ts"][-1] // TICK) * TICK // TICK - b0))
    B = max(B0, B_now + 1)

    sess_all = np.array([C.in_session(mk, int(t)) for t in (np.arange(B) + b0) * TICK + TICK], bool)
    N = len(prows)
    out = {k: np.full(N, np.nan, np.float64) for k in
           ("entry_ts_o", "entry_px_o", "entry_ts_c", "entry_px_c", "bar_close_ts",
            "entry_shift_s", "gap_o_bars", "gap_c_bars")}
    for k in ("nxt_o", "nxt_c"):
        out[k] = np.full(N, -1, np.int64)
    lab = {}
    for v in ("v0", "v1", "v2"):
        for hz in HB:
            for f in VKEYS:
                lab[f"{v}_{f}_{hz}"] = np.full(N, np.nan, np.float64)
    lab["v0_t5"] = np.full(N, -1, np.int64)
    lab["v1_t5"] = np.full(N, -1, np.int64)
    lab["v2_t5"] = np.full(N, -1, np.int64)
    for v in ("v0", "v1", "v2"):
        for k2 in ("t10", "t20", "tsl"):
            lab[f"{v}_{k2}"] = np.full(N, -1, np.int64)
    lab["nxt_ds_match"] = np.zeros(N, np.int8)

    d_end_now = int(d_end)
    for _b in bars.values():
        if _b["ts"].size:
            _bin = int((_b["ts"][-1] // TICK) * TICK)
            d_end_now = max(d_end_now, int(_bin // TICK - b0))
    missing_sym = 0
    for sym, items in by_sym.items():
        b = bars.get(sym)
        if b is None or b["ts"].size == 0:
            missing_sym += len(items)
            continue
        g = M68._agg5(b)
        i0 = (g["bin"] // TICK - b0).astype(np.int64)
        ok = (i0 >= 0) & (i0 < B)
        if not ok.any():
            continue
        o = np.full(B, np.nan); h = np.full(B, np.nan); l = np.full(B, np.nan); c = np.full(B, np.nan)
        o[i0[ok]] = g["o"][ok]; h[i0[ok]] = g["h"][ok]
        l[i0[ok]] = g["l"][ok]; c[i0[ok]] = g["c"][ok]
        has_s = np.isfinite(c) & sess_all
        hf = np.where(has_s, h, -np.inf)
        lf = np.where(has_s, l, np.inf)
        cff_s = M68._ff(np.where(has_s, c, np.nan))
        idx_has = np.where(has_s)[0]
        fmax = {hz: _fwd_max(hf, w) for hz, w in HB.items()}
        fmin = {hz: _fwd_min(lf, w) for hz, w in HB.items()}
        open_ts = (idx_has + b0) * TICK
        for k, r in items:
            pid, _, lb, dec, ac, ra, rt = r
            i = int(lb) // TICK - b0
            out["bar_close_ts"][k] = (int(lb) + TICK)
            ref = int(ac) if rt == "LIVE_PROSPECTIVE_SHADOW" else int(dec)
            de = d_end_now if rt == "LIVE_PROSPECTIVE_SHADOW" else d_end
            # p69 규칙: 다음 가용 봉(≤12칸)
            if idx_has.size:
                p = int(np.searchsorted(idx_has, i, side="right"))
                jo = int(idx_has[p]) if p < idx_has.size else -1
                jo = jo if (jo > i and jo - i <= 12) else -1
                # 인과 규칙: 개장시각 >= 기준시각(decision 또는 created) 첫 가용 봉
                q = int(np.searchsorted(open_ts, ref, side="left"))
                jc = int(idx_has[q]) if q < idx_has.size else -1
                jc = jc if (jc > i and jc - i <= 12) else -1
            else:
                jo = jc = -1
            out["nxt_o"][k] = jo; out["nxt_c"][k] = jc
            if jo >= 0:
                out["entry_ts_o"][k] = (jo + b0) * TICK
                out["entry_px_o"][k] = o[jo]
            if jc >= 0:
                out["entry_ts_c"][k] = (jc + b0) * TICK
                out["entry_px_c"][k] = o[jc]
            if jo >= 0 and jc >= 0:
                out["entry_shift_s"][k] = int((jc - jo) * TICK)
                out["gap_o_bars"][k] = jo - i
                out["gap_c_bars"][k] = jc - i
            # p69 데이터셋 nxt 와 일치 검사(샘플 아님: 전수)
            jds = rkey(sym, i)
            if jds is not None and int(nxt_ds[jds]) == jo:
                lab["nxt_ds_match"][k] = 1
            # ── 라벨 3변형
            eo = float(o[jo]) if jo >= 0 else np.nan
            ec = float(o[jc]) if jc >= 0 else np.nan
            for v, anchor, entry in (("v0", (i if False else jo), eo), ("v1", jo, eo), ("v2", jc, ec)):
                # V0/V1 은 진입봉 앵커 차이(mfe/mae 만 i 기준이 V0)
                if v == "v0":
                    # p69 그대로: MFE/MAE 는 판단봉(i) 창
                    for hz, w in HB.items():
                        lab[f"v0_mfe_{hz}"][k] = (fmax[hz][i] / eo - 1.0) if (np.isfinite(eo) and i < B) else np.nan
                        lab[f"v0_mae_{hz}"][k] = (fmin[hz][i] / eo - 1.0) if (np.isfinite(eo) and i < B) else np.nan
                        le = (jo + w - 1) if jo >= 0 else -1
                        lab[f"v0_pend_{hz}"][k] = 1.0 if (jo < 0 or le > de) else 0.0
                        lab[f"v0_r_{hz}"][k] = (cff_s[le] / eo - 1.0) if (0 <= le < B and np.isfinite(eo)) else np.nan
                else:
                    rl = row_labels(hf, lf, cff_s, fmax, fmin, anchor, entry, B, de)
                    for hz in HB:
                        lab[f"{v}_mfe_{hz}"][k] = rl[f"mfe_{hz}"]
                        lab[f"{v}_mae_{hz}"][k] = rl[f"mae_{hz}"]
                        lab[f"{v}_r_{hz}"][k] = rl[f"r_{hz}"]
                        lab[f"{v}_pend_{hz}"][k] = float(rl[f"pend_{hz}"])
                t = hits_for(hf, lf, anchor if v != "v0" else i, entry)
                # V0 는 p69 처럼 판단봉(i) 에서 첫 도달 탐색
                lab[f"{v}_t5"][k] = t["t5"]; lab[f"{v}_t10"][k] = t["t10"]
                lab[f"{v}_t20"][k] = t["t20"]; lab[f"{v}_tsl"][k] = t["tsl"]
                for hz, w in HB.items():
                    t5, t10, t20, tsl = t["t5"], t["t10"], t["t20"], t["tsl"]
                    lab[f"{v}_hit5_{hz}"][k] = 1.0 if (t5 >= 0 and t5 <= w) else 0.0
                    lab[f"{v}_hit10_{hz}"][k] = 1.0 if (t10 >= 0 and t10 <= w) else 0.0
                    lab[f"{v}_hit20_{hz}"][k] = 1.0 if (t20 >= 0 and t20 <= w) else 0.0
                    tp = (t5 >= 0 and t5 <= w) and ((tsl < 0) or (t5 < tsl))
                    sl = (tsl >= 0 and tsl <= w) and ((t5 < 0) or (tsl <= t5))
                    lab[f"{v}_tp_{hz}"][k] = 1.0 if tp else 0.0
                    lab[f"{v}_sl_{hz}"][k] = 1.0 if sl else 0.0
        if verbose and (len(by_sym) > 20):
            pass
    meta = {"market": mk, "n_pred": N, "missing_symbol_bars": missing_sym,
            "d_end_replay_bin": int(d_end), "d_end_live_bin": int(d_end_now),
            "nxt_matches_p69": int(lab["nxt_ds_match"].sum()),
            "elapsed_s": round(time.monotonic() - t0, 1), "built_at": C.now_kst(),
            "rule": "causal entry = first 5m bar with open_ts >= decision_ts(재생)/actual_created_utc(LIVE), gap<=12 bars"}
    OUT.mkdir(parents=True, exist_ok=True)
    MM = OUT / "mm"
    MM.mkdir(exist_ok=True)
    np.savez_compressed(MM / f"{mk}_entries.npz",
                        pred_id=np.array([r[0] for r in prows], dtype=str),
                        symbol=np.array([str(r[1]) for r in prows], dtype=str),
                        last_bar_ts=np.array([int(r[2]) for r in prows], np.int64),
                        decision_ts=np.array([int(r[3]) for r in prows], np.int64),
                        created=np.array([int(r[4]) for r in prows], np.int64),
                        receipt=np.array([(-1 if r[5] is None else int(r[5])) for r in prows], np.int64),
                        record_type=np.array([str(r[6]) for r in prows], dtype=str),
                        **{k: v for k, v in out.items()}, **lab)
    C.jsave(MM / f"{mk}_entries_meta.json", meta)
    if verbose:
        print(f"[entries {mk}] n={N} nxt_match={meta['nxt_matches_p69']} "
              f"shift_p50={np.median(out['entry_shift_s'][np.isfinite(out['entry_shift_s'])]) if np.isfinite(out['entry_shift_s']).any() else None} "
              f"shift_max={np.nanmax(out['entry_shift_s']) if np.isfinite(out['entry_shift_s']).any() else None} "
              f"{meta['elapsed_s']}s", flush=True)
    return meta


# ───────────────────────────────────────────────────────── 3) 성능표 재산출
def _gross_mdd(net_pct):
    """신호 발생 순서(시간순) 누적 순손익(%)의 최대낙폭 — 고점 대비 최대 하락(%p).

    top-1% 신호는 서로 겹치므로(보유기간 중복) 복리 곱셈은 의미가 없다. 여기서는
    '신호 1건당 동일비중' 순차 누적손익의 낙폭을 쓴다(신호열 기준 프록시).
    """
    if net_pct.size == 0:
        return None
    cum = np.cumsum(net_pct)
    peak = np.maximum.accumulate(np.concatenate([[0.0], cum]))[1:]
    return float((cum - peak).min())


def _daily_mdd(dec_ts, net_pct):
    """일별 동일비중 바스켓(그날 top-k 신호 평균 순손익) 복리 곡선의 최대낙폭(%)."""
    if net_pct.size == 0:
        return None, 0
    day = (np.asarray(dec_ts, np.int64) + 9 * 3600) // 86400
    ud = np.unique(day)
    m = np.array([net_pct[day == d].mean() for d in ud])
    eq = np.cumprod(1.0 + m / 100.0)
    peak = np.maximum.accumulate(np.concatenate([[1.0], eq]))[1:]
    return float((eq / peak - 1.0).min() * 100.0), int(ud.size)


def _compound_mdd(net_pct):
    if net_pct.size == 0:
        return None
    eq = np.cumprod(1.0 + net_pct / 100.0)
    peak = np.maximum.accumulate(np.concatenate([[1.0], eq]))[1:]
    return float((eq / peak - 1.0).min() * 100.0)


def perf(mk, verbose=True, only_hz=None):
    ent = np.load(OUT / "mm" / f"{mk}_entries.npz", allow_pickle=False)
    # npz 접근은 매번 압축을 푼다 → 전부 1회만 읽어 지역 변수로 고정
    E = {k: ent[k] for k in ent.files}
    z = np.load(C.MM69 / f"{mk}_dataset.npz", allow_pickle=False)
    X = z["X"]
    syms_ds = np.load(C.MM69 / f"{mk}_sym.npy")
    bins_ds = np.load(C.MM69 / f"{mk}_bin.npy")
    b0 = int(z["b0"])
    rkey = M68.row_index(syms_ds, bins_ds)
    uni, st = np.unique(syms_ds, return_index=True)
    en = np.append(st[1:], len(syms_ds))
    bmap = {str(u): bins_ds[a:b] for u, a, b in zip(uni, st, en)}
    cost = C.MARKETS[mk]["cost_bps"] / 100.0
    test_start = C.ts_iso(C.PURGE[mk]["test_start"])

    import pickle
    with open(C.MM69 / "models_purged" / f"{mk}.pkl", "rb") as f:
        mod = pickle.load(f)

    rec = E["record_type"]
    dec_all = E["decision_ts"]
    sym_all = E["symbol"]
    lb_all = E["last_bar_ts"]
    sel = np.where((rec == "HISTORICAL_REPLAY") & (dec_all >= test_start))[0]
    idx = np.empty(sel.size, np.int64)
    for a, k in enumerate(sel):
        i = rkey(str(sym_all[k]), int(lb_all[k]) // TICK - b0)
        idx[a] = -1 if i is None else i
    keep = idx >= 0
    ks, idx = sel[keep], idx[keep]
    Xr = X[idx]
    out = {"market": mk, "n_replay_rows": int(ks.size), "n_rows_missing_feature": int((~keep).sum()),
           "test_start": C.kst(test_start), "cost_bps": C.MARKETS[mk]["cost_bps"], "by_horizon": {}}
    if verbose:
        print(f"[perf {mk}] rows={ks.size} X={Xr.shape}", flush=True)

    def p5(hz):
        m = mod["models"].get(f"p5_{hz}")
        if m is None:
            return np.full(idx.size, np.nan)
        raw = m.predict_proba(Xr)[:, 1]
        iso = mod["models"].get(f"p5_{hz}_iso")
        return iso.predict(raw) if iso is not None else raw

    sym_of = np.array([str(sym_all[k]) for k in ks], dtype=str)
    dec_of = dec_all[ks].astype(np.int64)
    shift_of = E["entry_shift_s"][ks]
    for hz in ([only_hz] if only_hz else list(HB)):
        p = p5(hz)
        row = {}
        valid = {}
        w = HB[hz]
        for v in ("v0", "v1", "v2"):
            j = E[f"nxt_{'o' if v in ('v0', 'v1') else 'c'}"][ks]
            r = E[f"{v}_r_{hz}"][ks]
            pend = E[f"{v}_pend_{hz}"][ks]
            hit5 = E[f"{v}_hit5_{hz}"][ks]
            lbl_end = np.where(j >= 0, j + w - 1, -1)
            real = np.zeros(ks.size, bool)
            for a in range(ks.size):
                le = int(lbl_end[a])
                if le < 0:
                    continue
                arr = bmap.get(str(sym_of[a]))
                if arr is None:
                    continue
                q = int(np.searchsorted(arr, le))
                real[a] = q < arr.size and int(arr[q]) == le
            ok = (j >= 0) & (pend < 0.5) & np.isfinite(r) & real & np.isfinite(p)
            valid[v] = ok
            nn = int(ok.sum())
            if nn == 0:
                row[v] = {"n": 0}
                continue
            pp, rr, yy = p[ok], r[ok], hit5[ok]
            order = np.argsort(-pp)
            kk = max(10, int(0.01 * nn))
            top = order[:min(kk, nn)]
            net = rr * 100.0 - cost
            torder = np.argsort(dec_of[ok][top], kind="stable")
            sh = shift_of[ok]
            row[v] = {"n": nn, "base_hit5_pct": C.r_(100.0 * float(yy.mean())),
                      "auc": C.r_(C.auc(pp, yy)),
                      "topk": int(min(kk, nn)),
                      "topk_precision_pct": C.r_(100.0 * float(yy[top].mean())),
                      "topk_net_pct": C.r_(float(net[top].mean())),
                      "topk_gross_pct": C.r_(float(rr[top].mean() * 100)),
                      "topk_winrate_pct": C.r_(100.0 * float((rr[top] > 0).mean())),
                      "topk_mdd_daily_pct": C.r_(_daily_mdd(dec_of[ok][top][torder], net[top][torder])[0], 2),
                      "topk_mdd_days": _daily_mdd(dec_of[ok][top][torder], net[top][torder])[1],
                      "topk_mdd_cumsum_pctp": C.r_(_gross_mdd(net[top][torder]), 2),
                      "all_net_pct": C.r_(float(net.mean())),
                      "mean_entry_shift_s": C.r_(float(np.nanmean(sh))) if np.isfinite(sh).any() else None}
        both = valid["v1"] & valid["v2"]
        if both.sum() > 0:
            d = E[f"v2_r_{hz}"][ks][both] - E[f"v1_r_{hz}"][ks][both]
            row["paired_v1_v2"] = {"n": int(both.sum()),
                                   "mean_delta_r_pct": C.r_(float(np.nanmean(d) * 100)),
                                   "median_delta_r_pct": C.r_(float(np.nanmedian(d) * 100)),
                                   "winrate_v1_pct": C.r_(100.0 * float((E[f"v1_r_{hz}"][ks][both] > 0).mean())),
                                   "winrate_v2_pct": C.r_(100.0 * float((E[f"v2_r_{hz}"][ks][both] > 0).mean())),
                                   "hit5_v1_pct": C.r_(100.0 * float(E[f"v1_hit5_{hz}"][ks][both].mean())),
                                   "hit5_v2_pct": C.r_(100.0 * float(E[f"v2_hit5_{hz}"][ks][both].mean()))}
        # 영수증 증명 부분표본: 진입 시각이 '영수증 수신 이후'인 행만(호가 수신 전 진입 배제)
        rec_at = E["receipt"][ks]
        proof = valid["v2"] & (rec_at >= 0) & (E["entry_ts_c"][ks] >= rec_at)
        if proof.sum() >= 10:
            pp, rr, yy = p[proof], E[f"v2_r_{hz}"][ks][proof], E[f"v2_hit5_{hz}"][ks][proof]
            order = np.argsort(-pp)
            kk = max(10, int(0.01 * proof.sum()))
            top = order[:min(kk, pp.size)]
            net = rr * 100.0 - cost
            row["receipt_proven_subset"] = {
                "n": int(proof.sum()), "topk": int(min(kk, pp.size)),
                "topk_net_pct": C.r_(float(net[top].mean())),
                "topk_precision_pct": C.r_(100.0 * float(yy[top].mean())),
                "topk_winrate_pct": C.r_(100.0 * float((rr[top] > 0).mean())),
                "all_net_pct": C.r_(float(net.mean()))}
        row["dropped_by_causal_entry"] = int((valid["v1"] & ~valid["v2"]).sum())
        out["by_horizon"][hz] = row
        if verbose:
            print(f"[perf {mk}/{hz}] " + " | ".join(
                f"{v}: n={row[v].get('n')} net={row[v].get('topk_net_pct')} "
                f"prec={row[v].get('topk_precision_pct')} win={row[v].get('topk_winrate_pct')} "
                f"mddD={row[v].get('topk_mdd_daily_pct')}" for v in ("v0", "v1", "v2")), flush=True)
    return out


def live_check(verbose=True):
    """p69 LIVE 315행: 인과 규칙 위반 건수와 '인과 진입봉 실재' 확인."""
    con = C.ro(C.LEDGER69)
    res = {}
    for mk in C.MARKETS:
        rows = con.execute("select count(*) from predictions where market=? and record_type='LIVE_PROSPECTIVE_SHADOW'",
                           (mk,)).fetchone()[0]
        res[mk] = {"n": rows}
    con.close()
    ent_files = {mk: np.load(OUT / "mm" / f"{mk}_entries.npz", allow_pickle=False) for mk in C.MARKETS}
    tot = {"n": 0, "viol_entry_before_created": 0, "viol_entry_before_receipt": 0,
           "causal_entry_missing": 0, "causal_entry_exists": 0}
    by = {}
    for mk, ent in ent_files.items():
        rec = np.array([str(x) for x in ent["record_type"]], dtype=str)
        m = rec == "LIVE_PROSPECTIVE_SHADOW"
        if not m.any():
            by[mk] = {"n": 0}
            continue
        ets_o = ent["entry_ts_o"][m]; cre = ent["created"][m]; rac = ent["receipt"][m]
        ets_c = ent["entry_ts_c"][m]
        viol_c = int(((ets_o > 0) & (ets_o < cre)).sum())
        viol_r = int(((ets_o > 0) & (rac >= 0) & (ets_o < rac)).sum())
        miss_c = int((ets_c <= 0).sum())
        by[mk] = {"n": int(m.sum()), "viol_entry_before_created": viol_c,
                  "viol_entry_before_receipt": viol_r,
                  "causal_entry_missing": miss_c,
                  "causal_entry_exists": int(m.sum()) - miss_c,
                  "entry_plan_shift_s_p50": C.r_(float(np.median((ets_c - ets_o)[ets_c > 0])) ) if (ets_c > 0).any() else None}
        for k in ("n", "viol_entry_before_created", "viol_entry_before_receipt",
                  "causal_entry_missing", "causal_entry_exists"):
            tot[k] += by[mk][k]
    out = {"generated_at": C.now_kst(), "by_market": by, "totals": tot}
    C.jsave(OUT / "live_entry_check.json", out)
    if verbose:
        print(f"[live_check] {tot}", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["audit", "entries", "perf", "live", "all"])
    ap.add_argument("--market", default=None)
    ap.add_argument("--hz", default=None)
    a = ap.parse_args()
    mkts = [a.market] if a.market else list(C.MARKETS)
    if a.stage in ("audit", "all"):
        audit()
    if a.stage in ("entries", "all"):
        for mk in mkts:
            build_entries(mk)
    if a.stage in ("perf", "all"):
        p = OUT / "perf_before_after.json"
        res = C.jload(p) or {"markets": {}}
        res.setdefault("markets", {})
        res["generated_at"] = C.now_kst()
        for mk in mkts:
            one = perf(mk, only_hz=a.hz)
            slot = res["markets"].setdefault(mk, {})
            slot.update({k: v for k, v in one.items() if k != "by_horizon"})
            slot.setdefault("by_horizon", {}).update(one["by_horizon"])
        C.jsave(p, res)
    if a.stage in ("live", "all"):
        live_check()


if __name__ == "__main__":
    main()
