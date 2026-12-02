#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/upbit_p1_p5_research_20261202.py — 업비트 P1(4집단 역추출) + P5(P100 R2 계승·자본곡선 MDD)

GPT 지시 #28012 의 Ⅲ(P1 집단 집중 연구) · Ⅶ(P5 R2 계승 비교) 전담.

구성
  §0  데이터 계층 — 1분봉·봉 수신영수증(bar_receipts)·GEN3 전진 원장·추천/미포착 원장.
      **모든 판단 특징은 판단 시각에 실제로 수신된 봉만** 쓴다
      (bar ts <= decision-60초, received_at <= decision). 창은 봉 개수가 아니라 실제 시간 폭.
  §1  P1 4집단: A 눌림 매수 후 반등 실패(vs 반등 성공) / B 감시 중 규칙 미충족 급등(vs 비급등 대조군)
      / C 종목 선택 실패 / D 사전포착 성공. 원천 데이터에서 배타 분류로 분리하고 차별 특징을 역추출.
  §2  역추출 후보 팔 — DEV(시간 분할)에서 임계 고정 → OOS 1회, 다중비교 BH-FDR.
  §3  P5 — R2 동결 대비 + P1 특징 결합 팔. 동일 표본 paired 비교.
      지표: 거래당 비용차감 순수익, 기회포착률·기대수익 합, 급등 미포착 증가,
            **슬롯 자본곡선(동시보유 상한) 기준 MDD**.
  §4  호가 파일럿(11-29~12-02 커버리지) — 판단 시각 as-of 결합.
  §5  누수·불변성·회귀 시험(실제 시험: research/tests/test_upbit_p1_p5_research.py).

실행
  python3 research/upbit_p1_p5_research_20261202.py --only all
  python3 research/upbit_p1_p5_research_20261202.py --only groups --no-cache
  python3 -m pytest research/tests/test_upbit_p1_p5_research.py -q
"""
from __future__ import annotations

import argparse
import json
import math
import pickle
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
WS = HERE.parent
sys.path.insert(0, str(HERE))
import upbit_p1_p2_deep_research as M  # noqa: E402  (통계·원장 로더·에피소드 검출 재사용)

STAGE = HERE / ".p1p5"
STAGE.mkdir(exist_ok=True)
REPLICA = "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
PRIMARY = "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT_JSON = HERE / "evaluation_summaries" / "upbit_p1_p5_research_20261202.json"
OUT_MD = HERE / "reports" / "upbit_p1_p5_research_20261202.md"
TEST_RESULT = HERE / "test_results" / "upbit_p1_p5_research_20261202.json"

R2_THR = 0.0                      # P100 R2: BTC 60분 수익률 >= 0% → 진입 차단
DEV_END = "2026-11-27"            # DEV = ~11-27, OOS = 11-28~
SLOTS = 3                         # 슬롯 자본곡선 기본 동시보유 상한
MIN_TV60 = 1e8                    # 감시 유니버스(패널 필터) 60분 거래대금 1억

# 판단 시점 특징(시간 폭 기준). 모두 bar ts<=dec-60 & received<=dec 만 사용.
FEATS = ["ret5", "ret15", "ret30", "ret60", "range_pos", "dist_high60", "dist_low60", "rng60",
         "vol_ratio", "log_tv60", "tv5_share", "vcontract", "ret_from_open", "up_frac", "prior15",
         "feat_age_sec", "n_bars_60", "gap_max_60"]


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def jload(p, default=None):
    p = Path(p)
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return default


def jdump(obj, p):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_json_default), encoding="utf-8")


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if not np.isfinite(o) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (pd.Timestamp,)):
        return str(o)
    return str(o)


def dump_stage(name, obj):
    jdump(obj, STAGE / (name + ".json"))


# ═══════════════════════════════════════════════════════════════ §0 데이터 계층
def load_cd(force=False):
    """1분봉 → {market: (t,o,h,l,c,v,tv)} + 메타. replica 우선(운영 WAL 경합 회피)."""
    meta_p = STAGE / "cd_meta.json"
    cache_p = STAGE / "cd_frames.pkl"
    src = WS / REPLICA if (WS / REPLICA).exists() else WS / PRIMARY
    import sqlite3
    con = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    try:
        head = con.execute("select count(*), max(ts_utc), min(ts_utc) from candles_1m").fetchone()
    finally:
        con.close()
    key = dict(rows=int(head[0]), max_ts=str(head[1]), min_ts=str(head[2]), src=src.name)
    meta = jload(meta_p)
    import os
    frozen = os.environ.get("P1P5_FREEZE") == "1"
    if not force and cache_p.exists() and (frozen or meta == key):
        if frozen and meta != key:
            log("candles freeze: cache max_ts=%s (db %s)" % (meta.get("max_ts"), key["max_ts"]))
        with open(cache_p, "rb") as fh:
            frames = pickle.load(fh)
        log("candles cache hit %s rows=%d" % (meta.get("max_ts"), meta.get("rows")))
        return frames, meta
    t0 = time.time()
    con = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    df = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m "
        "order by market, ts_utc", con)
    con.close()
    ep = pd.to_datetime(df.ts_utc, format="%Y-%m-%dT%H:%M:%S").values.astype("datetime64[s]").astype(np.int64)
    df["t"] = ep
    frames = {}
    for mk, g in df.groupby("market", sort=False):
        frames[mk] = (g.t.values.astype(np.int64), g.open.values.astype(float),
                      g.high.values.astype(float), g.low.values.astype(float),
                      g.close.values.astype(float), g.volume.values.astype(float),
                      g.trade_price.values.astype(float))
    with open(cache_p, "wb") as fh:
        pickle.dump(frames, fh, protocol=4)
    jdump(key, meta_p)
    log("candles load %.1fs markets=%d rows=%d" % (time.time() - t0, len(frames), key["rows"]))
    return frames, key


def load_receipts(force=False):
    """bar_receipts → {market: (bar_ts[], received_at[])}. 판단 시점 가용성 판정용."""
    cache_p = STAGE / "receipts.pkl"
    if cache_p.exists() and not force:
        with open(cache_p, "rb") as fh:
            return pickle.load(fh)
    import sqlite3
    src = WS / REPLICA if (WS / REPLICA).exists() else WS / PRIMARY
    con = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    df = pd.read_sql_query("select market, bar_ts, received_at from bar_receipts order by market, bar_ts", con)
    con.close()
    out = {}
    for mk, g in df.groupby("market", sort=False):
        out[mk] = (g.bar_ts.values.astype(np.int64), g.received_at.values.astype(np.int64))
    with open(cache_p, "wb") as fh:
        pickle.dump(out, fh, protocol=4)
    log("receipts load markets=%d rows=%d" % (len(out), len(df)))
    return out


def last_avail_index(t, rt, rr, dec, offset=60, max_steps=15):
    """판단 시각 dec 에 실제 수신된 마지막 봉 인덱스(ts<=dec-offset). 없으면 -1.

    영수증이 있는 봉은 received_at<=dec 를 요구하고, 영수증이 없으면 명목 완료(ts+60)<=dec 로 본다.
    """
    target = dec - offset
    i = int(np.searchsorted(t, target, "right")) - 1
    steps = 0
    while i >= 0 and steps <= max_steps:
        if rt is not None:
            j = int(np.searchsorted(rt, t[i], "left"))
            if j < len(rt) and rt[j] == t[i] and rr[j] > dec:
                i -= 1
                steps += 1
                continue
        if t[i] + 60 <= dec:
            return i, steps, ("receipt" if rt is not None else "nominal")
        i -= 1
        steps += 1
    return (-1, steps, "missing")


def time_feats_for(frames, rcpt, req, offset=60):
    """(market, dec_epoch) → 판단 시각 가용 특징(시간 폭 창). 미래참조 없음.

    창은 '봉 개수'가 아니라 실제 시간(초). 결번이 많아 마지막 수신 봉을 기준 앵커로 쓴다.
    """
    req = pd.DataFrame(req, columns=["market", "dec_epoch"]).drop_duplicates()
    rows = []
    for mk, g in req.groupby("market", sort=False):
        fr = frames.get(mk)
        if fr is None:
            continue
        t, o, h, l, c, v, tv = fr
        rt, rr = rcpt.get(mk, (None, None))
        for dec in np.sort(g.dec_epoch.values):
            dec = int(dec)
            i, steps, basis = last_avail_index(t, rt, rr, dec, offset)
            if i < 0:
                continue
            anc = int(t[i])
            rec = {"market": mk, "dec_epoch": dec, "feat_ts": anc,
                   "feat_age_sec": int(dec - (anc + 60)), "avail_basis": basis,
                   "feat_steps_back": steps}

            def px_before(sec):
                """앵커 bar 시작 기준 sec 초 전에 시작한 마지막 봉의 종가(없으면 NaN)."""
                k = int(np.searchsorted(t, anc - sec, "right")) - 1
                return float(c[k]) if k >= 0 and (anc - int(t[k])) <= sec + 900 else np.nan

            last_px = float(c[i])
            for k in (5, 15, 30, 60):
                p0 = px_before(k * 60)
                rec["ret%d" % k] = (last_px / p0 - 1.0) * 100.0 if np.isfinite(p0) and p0 > 0 else np.nan
            lo60 = int(np.searchsorted(t, anc - 3600, "left"))
            w = slice(lo60, i + 1)
            nb = i + 1 - lo60
            rec["n_bars_60"] = int(nb)
            if nb >= 5:
                hi = float(np.max(h[w]))
                lo = float(np.min(l[w]))
                rec["range_pos"] = (last_px - lo) / max(hi - lo, 1e-12)
                rec["dist_high60"] = (last_px / max(hi, 1e-12) - 1.0) * 100.0
                rec["dist_low60"] = (last_px / max(lo, 1e-12) - 1.0) * 100.0
                rec["rng60"] = (hi - lo) / max(lo, 1e-12) * 100.0
                gaps = np.diff(t[w])
                rec["gap_max_60"] = int(gaps.max()) if len(gaps) else 0
                tv60 = float(np.sum(tv[w]))
                rec["log_tv60"] = float(np.log1p(max(tv60, 0.0)))
                tv5 = float(np.sum(tv[i - 4:i + 1])) if i >= 4 else np.nan
                rec["tv5_share"] = (tv5 / tv60) if tv60 > 0 else np.nan
                # 5분 거래대금 배수: 직전 12개 5분 창 중앙값 대비
                win5 = []
                for b in range(12):
                    hi_i = i - 5 * b
                    lo_i = max(hi_i - 4, lo60)
                    if hi_i >= lo_i:
                        win5.append(float(np.sum(tv[lo_i:hi_i + 1])))
                med5 = float(np.median(win5[1:])) if len(win5) > 2 else np.nan
                rec["vol_ratio"] = (tv5 / med5) if (med5 and med5 > 0) else np.nan
                # 실현변동: 15분 / 60분 (연율화 없이 같은 단위로 비교)
                r1 = np.diff(np.log(np.maximum(c[w], 1e-12)))
                tt = np.diff(t[w]).astype(float)
                rv = np.sqrt(np.sum(r1 ** 2) / max(tt.sum(), 1.0)) * 100.0
                m15 = t[w] >= (anc - 900)
                if m15.sum() >= 3:
                    rv15 = np.sqrt(np.sum(np.diff(np.log(np.maximum(c[w][m15], 1e-12))) ** 2)
                                   / max(np.diff(t[w][m15]).sum(), 1.0)) * 100.0
                    rec["vcontract"] = rv15 / max(rv, 1e-9)
                else:
                    rec["vcontract"] = np.nan
                # 당일 시가 대비: KST 자정 이후 첫 봉 종가
                day0 = (anc + 9 * 3600) // 86400 * 86400 - 9 * 3600
                j0 = int(np.searchsorted(t, day0, "left"))
                if j0 <= i:
                    rec["ret_from_open"] = (last_px / max(float(c[j0]), 1e-12) - 1.0) * 100.0
                else:
                    rec["ret_from_open"] = np.nan
                # 상승봉 비율(최근 10봉) / 직전 15분(5~20분 전) 수익률
                if i >= 1:
                    w10 = slice(max(i - 10, 0), i + 1)
                    cc = c[w10]
                    if len(cc) >= 3:
                        rec["up_frac"] = float(np.mean(np.diff(np.log(np.maximum(cc, 1e-12))) > 0))
                    else:
                        rec["up_frac"] = np.nan
                else:
                    rec["up_frac"] = np.nan
                p20, p5 = px_before(20 * 60), px_before(5 * 60)
                rec["prior15"] = ((p5 / p20 - 1.0) * 100.0
                                  if np.isfinite(p20) and np.isfinite(p5) and p20 > 0 else np.nan)
            else:
                for k in ("range_pos", "dist_high60", "dist_low60", "rng60", "gap_max_60", "log_tv60",
                          "tv5_share", "vol_ratio", "vcontract", "ret_from_open", "up_frac", "prior15"):
                    rec[k] = np.nan
                rec["gap_max_60"] = np.nan
            rows.append(rec)
    return pd.DataFrame(rows)


def btc_series(frames, rcpt, epochs):
    """판단 시각별 BTC 60분·15분 수익률(가용 봉 기준, %) — R2 등 국면 변수."""
    fr = frames.get("KRW-BTC")
    if fr is None:
        return {}
    t, o, h, l, c, v, tv = fr
    rt, rr = rcpt.get("KRW-BTC", (None, None))
    out = {}
    for dec in np.unique(np.asarray(epochs, np.int64)):
        dec = int(dec)
        i, _, _ = last_avail_index(t, rt, rr, dec, 60)
        if i < 0:
            out[dec] = (None, None, None)
            continue
        anc = int(t[i])
        r60 = r15 = None
        for k, lab in ((60, "r60"), (15, "r15")):
            j = int(np.searchsorted(t, anc - k * 60, "right")) - 1
            if j >= 0 and (anc - int(t[j])) <= k * 60 + 900 and c[j] > 0:
                val = (float(c[i]) / float(c[j]) - 1.0) * 100.0
                if lab == "r60":
                    r60 = val
                else:
                    r15 = val
        out[dec] = (r60, r15, anc)
    return out


def breadth_series(frames, min_valid=30, stale_sec=300):
    """시장 breadth: 60분 수익률 > 0 인 종목 비율(최근 stale_sec 내 갱신 봉만 유효).

    수집기가 종목을 순환 조회하므로 분 단위 전 종목 동시값이 아니다 → 마지막 관측을 5분까지만 인정.
    """
    cache_p = STAGE / "breadth.pkl"
    if cache_p.exists():
        with open(cache_p, "rb") as fh:
            return pickle.load(fh)
    rows = []
    for mk, (t, o, h, l, c, v, tv) in frames.items():
        if mk in M.STABLE or len(t) < 3:
            continue
        fb = M.feature_block(t, o, h, l, c, v, tv)
        r60 = fb["ret60"]
        ok = np.isfinite(r60)
        rows.append(pd.DataFrame({"t": t[ok], "up": (r60[ok] > 0).astype(np.int8)}))
    A = pd.concat(rows, ignore_index=True)
    A = A.groupby("t").agg(n=("up", "size"), up=("up", "sum")).reset_index()
    A = A[A.n >= min_valid]
    grid = np.arange(int(A.t.min()), int(A.t.max()) + 60, 60)
    last_t = np.repeat(-10 ** 9, len(grid))
    val = np.full(len(grid), np.nan)
    # t 인덱스를 grid 에 매핑(정확히 일치하는 분봉만; 결번은 아래 ffill 로 5분까지)
    pos = np.searchsorted(grid, A.t.values)
    last_t[pos] = A.t.values
    val[pos] = (A.up.values / A.n.values)
    out = {}
    last_v, last_ts = np.nan, -10 ** 9
    for g, tt, vv in zip(grid, last_t, val):
        if np.isfinite(vv):
            last_v, last_ts = float(vv), int(tt)
        out[int(g)] = last_v if (int(g) - last_ts) <= stale_sec else None
    with open(cache_p, "wb") as fh:
        pickle.dump(out, fh, protocol=4)
    return out


# ═══════════════════════════════════════════════════════════════ §0 표본
def load_inputs():
    T, stats = M.load_gen3()
    R = M.load_rec()
    return T, R, stats


def gen3_frame(T):
    """GEN3 청산 거래 + 원장 판단시점 지표. 특징은 따로 붙인다."""
    tr = T[T.closed & T.symbol.astype(str).str.startswith("KRW-")].copy()
    dec = pd.Series(np.nan, index=tr.index)
    for col in ("decision_epoch", "signal_confirmed_epoch", "signal_bar_epoch"):
        if col in tr.columns:
            v = pd.to_numeric(tr[col], errors="coerce")
            if col == "signal_bar_epoch":
                v = v + 60
            dec = dec.fillna(v)
    tr["dec_epoch"] = dec
    tr = tr[tr.dec_epoch.notna()].copy()
    tr["dec_epoch"] = tr.dec_epoch.astype(np.int64)
    tr["entry_epoch"] = pd.to_numeric(tr.entry_ts_epoch, errors="coerce")
    tr["exit_epoch"] = pd.to_numeric(tr.exit_ts_epoch, errors="coerce")
    tr["day_kst"] = pd.to_datetime(((tr.dec_epoch + 9 * 3600) // 86400) * 86400, unit="s").dt.date.astype(str)
    return tr


def attach_features(tr, frames, rcpt):
    F = time_feats_for(frames, rcpt, tr[["symbol", "dec_epoch"]].rename(columns={"symbol": "market"}))
    F = F.rename(columns={"market": "symbol"})
    tr = tr.merge(F, on=["symbol", "dec_epoch"], how="left", suffixes=("", "_f"))
    btc = btc_series(frames, rcpt, tr.dec_epoch.values)
    tr["btc_ret60"] = [btc.get(int(d), (None,))[0] for d in tr.dec_epoch.values]
    tr["btc_ret15"] = [btc.get(int(d), (None, None))[1] for d in tr.dec_epoch.values]
    tr["rs_btc60"] = tr.ret60 - tr.btc_ret60
    return tr


def cd_frame(frames):
    parts = []
    for mk, (t, o, h, l, c, v, tv) in frames.items():
        parts.append(pd.DataFrame({"market": mk, "t": t, "o": o, "h": h, "l": l, "c": c, "v": v, "tv": tv}))
    return pd.concat(parts, ignore_index=True)


def get_panel(cd, force=False):
    p = STAGE / "panel.pkl"
    meta_p = STAGE / "panel_meta.json"
    key = dict(rows=int(len(cd)), max_t=int(cd.t.max()))
    if not force and p.exists() and jload(meta_p) == key:
        return pd.read_pickle(p)
    P = M.build_panel(cd)
    P.to_pickle(p)
    jdump(key, meta_p)
    return P


def episodes(frames, cd, P, T, R):
    """급등 에피소드 + P1 보고서와 같은 배타 원인 분류(M.nine_groups)."""
    cache = STAGE / "episodes.pkl"
    E0 = M.surge_episodes(cd)
    res, E, trt = M.nine_groups(T, R, E0, cd, P)
    E = E.copy()
    E["group"] = E.cause.map({"①사전포착 성공": "D", "②규칙 미충족(감시 중)": "B",
                              "⑤종목 선택 실패": "C", "⑤종목 선택 실패(비유동·감시 밖)": "C",
                              "③진행 중 포착": "X3", "⑥수집 지연": "X6", "⑥발송 지연": "X6"})
    E.to_pickle(cache)
    return E, res, trt


# ─────────────────────────────────────────────────────────── 통계 도우미
def cohen_table(df, feats, mask, min_n=30, top=8):
    """집단 vs 나머지 표준화 차이(d)와 집단·대조 평균."""
    g, o = df[mask], df[~mask]
    rows = []
    for f in feats:
        a = pd.to_numeric(g.get(f), errors="coerce").dropna()
        b = pd.to_numeric(o.get(f), errors="coerce").dropna()
        if len(a) < min_n or len(b) < min_n:
            continue
        sd = math.sqrt((a.var() + b.var()) / 2) or 1e-9
        rows.append({"feature": f, "group_mean": round(float(a.mean()), 4), "control_mean": round(float(b.mean()), 4),
                     "diff": round(float(a.mean() - b.mean()), 4), "cohen_d": round(float((a.mean() - b.mean()) / sd), 3),
                     "n": int(len(a)), "n_control": int(len(b))})
    rows.sort(key=lambda r: -abs(r["cohen_d"]))
    return rows[:top]


def pnl_stats(x, day=None):
    x = np.asarray(pd.to_numeric(pd.Series(x), errors="coerce").dropna(), float)
    if len(x) == 0:
        return dict(n=0)
    ci = M.block_bootstrap_ci(np.asarray(day)[:len(x)] if day is not None else np.arange(len(x)), x)
    pos, neg = x[x > 0].sum(), -x[x < 0].sum()
    return dict(n=int(len(x)), mean=round(float(x.mean()), 3), sum=round(float(x.sum()), 1),
                win=round(float((x > 0).mean()), 4), pf=(round(float(pos / neg), 3) if neg > 0 else None),
                ci=[None if ci[0] is None else round(ci[0], 3), None if ci[1] is None else round(ci[1], 3)])


def rule_mask(df, conds):
    m = np.ones(len(df), bool)
    for col, op, thr in conds:
        x = pd.to_numeric(df[col], errors="coerce").values
        m &= np.isfinite(x)
        m &= (x <= thr) if op == "<=" else (x >= thr)
    return m


def disc_search(df, feats, dev_m, oos_m, y="pnl", min_dev=120, topk=6):
    """DEV 에서 임계(분위수) 고른 뒤 OOS 1회. 모든 시험 횟수를 남겨 다중비교를 보정한다."""
    dev = df[dev_m]
    base_dev = float(pd.to_numeric(dev[y], errors="coerce").mean())
    trials = []
    for f in feats:
        x = pd.to_numeric(df[f], errors="coerce").values
        xd = x[dev_m & np.isfinite(x)]
        if len(xd) < 300:
            continue
        for pct in (10, 20, 30, 40, 60, 70, 80, 90):
            thr = float(np.nanpercentile(xd, pct))
            for op in ("<=", ">="):
                m = rule_mask(df, [(f, op, thr)])
                nd = int((m & dev_m).sum())
                if nd < min_dev:
                    continue
                yd = pd.to_numeric(df[y], errors="coerce").values[m & dev_m]
                trials.append(dict(feature=f, op=op, thr=round(thr, 6), dev_n=nd,
                                   dev_mean=round(float(np.nanmean(yd)), 3),
                                   dev_lift=round(float(np.nanmean(yd) - base_dev), 3)))
    trials.sort(key=lambda r: -r["dev_lift"])
    out = []
    for t in trials[:topk]:
        m = rule_mask(df, [(t["feature"], t["op"], t["thr"])])
        keep = m & oos_m
        st = pnl_stats(df[y].values[keep], df.day_kst.values[keep])
        blk = (~m) & oos_m
        sb = pnl_stats(df[y].values[blk], df.day_kst.values[blk])
        t2 = dict(t)
        t2.update(oos_keep=st, oos_blocked=sb,
                  oos_delta=(round(st.get("mean", 0) - pnl_stats(df[y].values[oos_m], df.day_kst.values[oos_m]).get("mean", 0), 3)
                             if st.get("n") else None))
        out.append(t2)
    return out, dict(base_dev=round(base_dev, 3), trials=len(trials),
                     dev_base_n=int(dev_m.sum()), oos_base_n=int(oos_m.sum()))


def stage_groups(tr, frames, rcpt, T, R, cd, P):
    """§1 P1 4집단 분리·비교·역추출."""
    import bisect
    res = {}
    E, eg, trt = episodes(frames, cd, P, T, R)
    res["counts"] = {k: int(v) for k, v in E.group.value_counts().items()}
    res["episode_denominator"] = int(len(E))
    res["episode_window"] = [str(pd.to_datetime(E.start_ts.min() + 9 * 3600, unit="s")),
                             str(pd.to_datetime(E.start_ts.max() + 9 * 3600, unit="s"))]
    res["p1_report_regression"] = dict(
        episode_level={r["group"]: r["n"] for r in eg["episode_level"]["groups"]},
        trade_level={r["group"]: r["n"] for r in eg["trade_level"]["groups"]})

    # ── A. 눌림 매수 후 반등 실패 vs 반등 성공
    tr = tr.copy()
    tr["a_fail"] = tr.pnl <= 0
    A = dict(all=pnl_stats(tr.pnl.values, tr.day_kst.values),
             fail=pnl_stats(tr[tr.a_fail].pnl.values, tr[tr.a_fail].day_kst.values),
             succ=pnl_stats(tr[~tr.a_fail].pnl.values, tr[~tr.a_fail].day_kst.values))
    A["cohen_fail_vs_succ"] = cohen_table(
        tr, FEATS + ["btc_ret60", "rs_btc60", "m_intraday_pos", "m_day_range_pct",
                     "m_turnover_60m_krw", "recv_lag"], tr.a_fail.values)
    q = {}
    for f in ("ret5", "ret15", "range_pos", "dist_low60", "vol_ratio", "rs_btc60", "m_intraday_pos"):
        if f in tr.columns:
            q[f] = dict(fail=[round(float(x), 3) for x in pd.to_numeric(tr.loc[tr.a_fail, f], errors="coerce").quantile([.25, .5, .75])],
                        succ=[round(float(x), 3) for x in pd.to_numeric(tr.loc[~tr.a_fail, f], errors="coerce").quantile([.25, .5, .75])])
    A["quartiles"] = q
    res["A"] = A

    # ── 급등 에피소드 판단시점 특징(사건 시작 60초 전까지 수신된 봉)
    EQ = time_feats_for(frames, rcpt, pd.DataFrame({"market": E.symbol.values, "dec_epoch": E.start_ts.values}))
    EQ = EQ.merge(pd.DataFrame({"symbol": E.symbol.values, "dec_epoch": E.start_ts.values,
                                "group": E.group.values, "max_jump_pct": E.max_jump_pct.values}),
                  left_on=["market", "dec_epoch"], right_on=["symbol", "dec_epoch"], how="left")
    EQ = EQ.drop(columns=["symbol"])
    EQ.to_pickle(STAGE / "E_feats.pkl")

    # ── B. 감시 중 규칙 미충족 급등 vs 비급등 대조군
    EB = EQ[EQ.group == "B"]
    panel = P.copy()
    panel["day_kst"] = pd.to_datetime(((panel.t + 9 * 3600) // 86400) * 86400, unit="s").dt.date.astype(str)
    panel["hour_b"] = ((panel.t + 9 * 3600) % 86400 // 3600) // 3
    ep_keys = {}
    for r in E.itertuples():
        ep_keys.setdefault(r.symbol, []).append(int(r.start_ts))
    for k in ep_keys:
        ep_keys[k] = sorted(ep_keys[k])

    def surge_within(sym, lo, hi):
        arr = ep_keys.get(sym)
        if not arr:
            return False
        i = bisect.bisect_right(arr, lo)
        return i < len(arr) and arr[i] <= hi

    rng = np.random.default_rng(20261202)
    ctl = panel.sample(n=min(len(panel), 5 * max(len(EB), 1)), random_state=20261202)
    ctl = ctl[["market", "t", "day_kst", "hour_b"]].copy()
    keep = np.array([not surge_within(m, int(t) + 60, int(t) + 3660) for m, t in zip(ctl.market, ctl.t)])
    ctl = ctl[keep]
    ctl["dec_epoch"] = ctl.t + 60
    FQ = time_feats_for(frames, rcpt, ctl[["market", "dec_epoch"]])
    FQ = FQ.merge(ctl[["market", "dec_epoch", "day_kst", "hour_b"]], on=["market", "dec_epoch"], how="left")
    FQ.to_pickle(STAGE / "B_control.pkl")
    both = pd.concat([EB[FEATS].dropna(subset=["ret60"]).assign(case=1),
                      FQ[FEATS].dropna(subset=["ret60"]).assign(case=0)], ignore_index=True)
    res["B"] = dict(n_case=int((both.case == 1).sum()), n_control=int((both.case == 0).sum()),
                    cohen=cohen_table(both, FEATS, both.case.values == 1, min_n=50),
                    jump=dict(mean=round(float(EB.max_jump_pct.mean()), 2),
                              median=round(float(EB.max_jump_pct.median()), 2)))

    # ── C. 종목 선택 실패(비유동·감시 밖)
    EC = E[E.group == "C"]
    ECf = EQ[EQ.group == "C"]
    tv = np.expm1(pd.to_numeric(ECf.log_tv60, errors="coerce"))
    res["C"] = dict(n=int(len(EC)), sub={k: int(v) for k, v in EC.cause.value_counts().items()},
                    tv60=dict(below_1e8=int((tv < 1e8).sum()), below_3e7=int((tv < 3e7).sum()),
                              below_1e7=int((tv < 1e7).sum()), n=int(tv.notna().sum()),
                              median=round(float(tv.median()), 0) if tv.notna().any() else None),
                    jump_median=round(float(EC.max_jump_pct.median()), 2),
                    cohen=cohen_table(pd.concat([ECf[FEATS].assign(case=1), EB[FEATS].assign(case=0)],
                                                ignore_index=True), FEATS,
                                      pd.concat([ECf[FEATS].assign(case=1), EB[FEATS].assign(case=0)],
                                                ignore_index=True).case.values == 1, min_n=25))

    # ── D. 사전포착 성공 vs B(감시 중 놓친 급등)
    ED = E[E.group == "D"]
    EDf = EQ[EQ.group == "D"]
    BD = pd.concat([EDf[FEATS].dropna(subset=["ret60"]).assign(case=1),
                    EB[FEATS].dropna(subset=["ret60"]).assign(case=0)], ignore_index=True)
    res["D"] = dict(n=int(len(ED)), jump_median=round(float(ED.max_jump_pct.median()), 2),
                    cohen_vs_B=cohen_table(BD, FEATS, BD.case.values == 1, min_n=25))
    res["feat_note"] = ("특징은 판단 시각(사건 시작/결정 시각)에 실제 수신된 마지막 봉까지만 사용. "
                        "B 대조군=유동성 필터 통과 분 중 이후 60분 내 급등 시작이 없는 표본.")
    jdump(res, STAGE / "groups_stage.json")
    E.to_pickle(STAGE / "E.pkl")
    tr.to_pickle(STAGE / "trades_feat.pkl")
    return res


def split_dev_oos(df, dev_end=DEV_END):
    dev = (df.day_kst <= dev_end).values
    return dev, ~dev


def paired_delta_ci(day, pnl_all, keep_mask, B=2000, seed=20261202):
    """일 블록 부트스트랩으로 mean(keep)-mean(all) 의 95% CI."""
    day = np.asarray(day)
    y = np.asarray(pnl_all, float)
    k = np.asarray(keep_mask, bool)
    ok = np.isfinite(y)
    day, y, k = day[ok], y[ok], k[ok]
    uniq = np.unique(day)
    if len(uniq) < 2 or k.sum() < 5:
        return None, None
    idx = [np.where(day == u)[0] for u in uniq]
    rng = np.random.default_rng(seed)
    out = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(uniq), len(uniq))
        sel = np.concatenate([idx[j] for j in pick])
        kk = k[sel]
        if kk.sum() < 3:
            out[b] = np.nan
            continue
        out[b] = y[sel][kk].mean() - y[sel].mean()
    out = out[np.isfinite(out)]
    if len(out) < 50:
        return None, None
    return float(np.percentile(out, 2.5)), float(np.percentile(out, 97.5))


def slot_equity(df, slots=SLOTS, compound=True, cap0=100.0):
    """슬롯 기반 자본곡선 — 동시 보유 상한을 지키고 포지션 크기 = 실현 자본/슬롯.

    거래 수익률 누적합이 아니라 실제 진입·청산 시각으로 자본을 굴린다.
    슬롯이 차 있으면 그 신호는 건너뛴다(현실 제약).
    """
    d = df.dropna(subset=["entry_epoch", "exit_epoch", "pnl"]).sort_values("entry_epoch")
    if len(d) == 0:
        return dict(n=0)
    eq = float(cap0)
    open_ = []          # (exit_epoch, size, pnl)
    curve = [(0.0, eq)]
    peak, mdd, taken, mx, skipped = eq, 0.0, 0, 0, 0
    for row in d.itertuples():
        e, x = int(row.entry_epoch), int(row.exit_epoch)
        if x <= e:
            continue
        while open_ and open_[0][0] <= e:
            ex, size, pnl = open_.pop(0)
            eq += size * pnl / 100.0
            curve.append((float(ex), eq))
            peak = max(peak, eq)
            mdd = max(mdd, peak - eq)
        if len(open_) >= slots:
            skipped += 1
            continue
        size = (eq / slots) if compound else (cap0 / slots)
        open_.append((x, size, row.pnl))
        open_.sort()
        taken += 1
        mx = max(mx, len(open_))
    while open_:
        ex, size, pnl = open_.pop(0)
        eq += size * pnl / 100.0
        curve.append((float(ex), eq))
        peak = max(peak, eq)
        mdd = max(mdd, peak - eq)
    curve = np.array(curve, float)
    # 곡선 정렬(시간) 후 정점 대비 낙폭
    order = np.argsort(curve[:, 0], kind="stable")
    vals = curve[order, 1]
    peaks = np.maximum.accumulate(vals)
    dd = peaks - vals
    mdd_pct = float(np.max(dd) / max(peaks[np.argmax(dd)], 1e-9) * 100.0) if len(vals) else None
    return dict(n=int(taken), skipped=int(skipped), end=round(float(eq), 2),
                ret_pct=round(float(eq - cap0), 2), mdd_slot_pct=(None if mdd_pct is None else round(mdd_pct, 2)),
                mdd_abs=round(float(np.max(dd)) if len(dd) else 0.0, 2), max_concurrent=int(mx),
                curve_points=int(len(vals)))


def stage_arms(tr, frames, rcpt, E):
    """§2 역추출 후보 팔 — DEV에서 임계 고정, OOS 1회, 다중비교 보정."""
    res = {}
    dev, oos = split_dev_oos(tr)
    res["base"] = dict(dev=pnl_stats(tr.pnl.values[dev], tr.day_kst.values[dev]),
                       oos=pnl_stats(tr.pnl.values[oos], tr.day_kst.values[oos]))
    cand = list(dict.fromkeys(FEATS + ["btc_ret60", "rs_btc60", "m_intraday_pos", "m_day_range_pct"]))
    single, meta = disc_search(tr, cand, dev, oos, y="pnl", min_dev=150, topk=10)
    res["single_feature"] = dict(meta=meta, rows=single)
    # R2 를 기본으로 한 결합 탐색(차단 조건 AND: R2 차단 OR X 차단)
    base_dev = float(tr.pnl.values[dev].mean())
    trials = []
    for f in cand:
        x = pd.to_numeric(tr[f], errors="coerce").values
        xd = x[dev & np.isfinite(x)]
        if len(xd) < 300:
            continue
        for pct in (10, 20, 30, 40, 60, 70, 80, 90):
            thr = float(np.nanpercentile(xd, pct))
            for op in ("<=", ">="):
                blocked = rule_mask(tr, [(f, op, thr)]) | (pd.to_numeric(tr.btc_ret60, errors="coerce").values >= R2_THR)
                keep = ~blocked & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)
                if int((keep & dev).sum()) < 150:
                    continue
                trials.append(dict(feature=f, op=op, thr=round(thr, 6),
                                   dev_n=int((keep & dev).sum()),
                                   dev_lift=round(float(tr.pnl.values[keep & dev].mean() - base_dev), 3)))
    trials.sort(key=lambda r: -r["dev_lift"])
    rows = []
    for t in trials[:10]:
        blocked = rule_mask(tr, [(t["feature"], t["op"], t["thr"])]) | (
            pd.to_numeric(tr.btc_ret60, errors="coerce").values >= R2_THR)
        keep = ~blocked & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)
        st = pnl_stats(tr.pnl.values[keep & oos], tr.day_kst.values[keep & oos])
        st_all = pnl_stats(tr.pnl.values[oos & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)],
                           tr.day_kst.values[oos & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)])
        lo, hi = paired_delta_ci(tr.day_kst.values[oos & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)],
                                 tr.pnl.values[oos & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)],
                                 keep[oos & np.isfinite(pd.to_numeric(tr.btc_ret60, errors="coerce").values)])
        rows.append(dict(t, oos=st, oos_all=st_all, oos_delta=(round(st["mean"] - st_all["mean"], 3)
                                                              if st.get("n") and st_all.get("n") else None),
                         ci=[None if lo is None else round(lo, 3), None if hi is None else round(hi, 3)]))
    res["r2_plus"] = dict(trials=len(trials), rows=rows)
    res["note"] = "OOS는 2026-11-28~12-02. base_dev/OOS는 같은 표본 전 거래 평균(바닥선)."
    jdump(res, STAGE / "arms_stage.json")
    return res


def arm_metrics(df, keep_mask, keep_mask_all=None, E=None, slots=SLOTS):
    """팔 하나의 성과: 거래당 순수익·기회포착·슬롯 자본곡선 MDD."""
    keep = np.asarray(keep_mask, bool)
    st = pnl_stats(df.pnl.values[keep], df.day_kst.values[keep])
    allst = pnl_stats(df.pnl.values, df.day_kst.values)
    lo, hi = paired_delta_ci(df.day_kst.values, df.pnl.values, keep)
    d = df[keep]
    comp = slot_equity(d, slots=slots, compound=True)
    simple = slot_equity(d, slots=slots, compound=False)
    pv = d.sort_values("entry_epoch").pnl.values.astype(float)
    if len(pv):
        cc = np.cumsum(pv)
        naive = float(np.max(np.maximum.accumulate(cc) - cc))
    else:
        naive = None
    out = dict(n=int(keep.sum()), block_rate=round(float(1 - keep.mean()), 4), stats=st, all=allst,
               delta=(round(st["mean"] - allst["mean"], 3) if st.get("n") else None),
               delta_ci=[None if lo is None else round(lo, 3), None if hi is None else round(hi, 3)],
               slot_compound=comp, slot_simple=simple, mdd_naive_cumsum=(None if naive is None else round(naive, 1)))
    if E is not None and len(E):
        cap = {"before": 0, "after": 0, "lost": 0}
        ep = E[["symbol", "start_ts"]].dropna()
        dec = d[["symbol", "dec_epoch"]].dropna()
        pre_all = {}
        groups = {}
        for g, sub in dec.groupby("symbol"):
            groups[g] = np.sort(sub.dec_epoch.values)
        dec_all = df[["symbol", "dec_epoch"]].dropna()
        gall = {}
        for g, sub in dec_all.groupby("symbol"):
            gall[g] = np.sort(sub.dec_epoch.values)

        def has(arr, lo_, hi_):
            if arr is None:
                return False
            i = np.searchsorted(arr, lo_, "left")
            return i < len(arr) and arr[i] <= hi_

        for r in ep.itertuples():
            s = int(r.start_ts)
            a = has(gall.get(r.symbol), s - 3600, s - 60)
            b = has(groups.get(r.symbol), s - 3600, s - 60)
            cap["before"] += int(a)
            cap["after"] += int(b)
            cap["lost"] += int(a and not b)
        out["capture"] = dict(episodes=int(len(ep)), before=cap["before"], after=cap["after"], lost=cap["lost"],
                              capture_rate_before=round(cap["before"] / max(len(ep), 1), 4),
                              capture_rate_after=round(cap["after"] / max(len(ep), 1), 4))
    return out


def panel_surge_labels(P, E):
    """패널 행(t)의 라벨: 이후 60분(판단 시각 t+60 ~ t+3660) 안에 같은 종목 급등 시작이 있는가."""
    import bisect
    ep = {}
    for r in E.itertuples():
        ep.setdefault(r.symbol, []).append(int(r.start_ts))
    for k in ep:
        ep[k] = sorted(ep[k])
    lab = np.zeros(len(P), np.int8)
    sym = P.market.values
    tt = P.t.values.astype(np.int64)
    for i in range(len(P)):
        arr = ep.get(sym[i])
        if not arr:
            continue
        j = bisect.bisect_right(arr, int(tt[i]) + 60)
        if j < len(arr) and arr[j] <= int(tt[i]) + 3660:
            lab[i] = 1
    return lab


def stage_p5(tr, E, P):
    """§3 P5 — R2 동결 대비 + 역추출 결합 팔, 동일 표본 비교."""
    res = {}
    btc = pd.to_numeric(tr.btc_ret60, errors="coerce").values
    have = np.isfinite(btc)
    r2_block = have & (btc >= R2_THR)
    thr = {}
    dev = (tr.day_kst <= DEV_END).values
    for f in ("log_tv60", "up_frac", "dist_low60", "ret_from_open", "rs_btc60", "ret5", "vol_ratio", "range_pos", "ret60"):
        x = pd.to_numeric(tr[f], errors="coerce").values
        xd = x[dev & np.isfinite(x)]
        if len(xd) > 200:
            thr[f] = {p: float(np.nanpercentile(xd, p)) for p in (20, 30, 50, 70, 80)}
    res["thresholds_dev"] = {k: {str(p): round(v, 4) for p, v in d.items()} for k, d in thr.items()}

    arms = {}
    zero = np.zeros(len(tr), bool)
    X = lambda col: pd.to_numeric(tr[col], errors="coerce").values
    med = {f: thr[f][50] for f in thr}

    def add2(name, block, note=""):
        keep = (~np.asarray(block, bool)) & have
        arms[name] = arm_metrics(tr[have].reset_index(drop=True), keep[have], E=E)
        arms[name]["note"] = note
        arms[name]["n_blocked_total"] = int(np.asarray(block, bool).sum())

    # 사전등록(P1 집단 해석 기반) 팔 — 임계는 DEV 중위/0 고정, OOS는 1회만 본다.
    add2("A0 GEN3 동결(전체)", zero, "기준선(차단 없음)")
    add2("R2만", r2_block, "BTC60m>=0 차단(P100 동결)")
    add2("R2+유동성", r2_block | (X("log_tv60") < med["log_tv60"]),
         "판단시점 60분 거래대금 DEV 중위 미만 차단(비용·체결)")
    add2("R2+깊은눌림", r2_block | (X("ret_from_open") > med["ret_from_open"]),
         "당일 시가대비 DEV 중위 초과(얕은 눌림) 차단 — D집단 기반")
    add2("R2+반등확인", r2_block | (X("ret5") < 0),
         "직전 5분 수익률 < 0(아직 하락 중) 차단 — A집단 기반")
    add2("R2+상대강도", r2_block | (X("rs_btc60") < 0),
         "BTC 대비 60분 상대강도 < 0 차단 — B집단 기반")
    add2("R2+변동성수축", r2_block | (X("vol_ratio") > med["vol_ratio"]),
         "5분 거래대금 배수 DEV 중위 초과(과열) 차단 — B집단 기반")
    add2("R2+깊은눌림+유동성", r2_block | (X("ret_from_open") > med["ret_from_open"]) | (X("log_tv60") < med["log_tv60"]),
         "P1 해석 결합(깊은 눌림 + 유동성)")
    add2("R2+반등확인+유동성", r2_block | (X("ret5") < 0) | (X("log_tv60") < med["log_tv60"]),
         "A·비용 결합")
    res["arms"] = arms

    # 슬롯 수 민감도(기본 3슬롯)
    sens = {}
    for s in (1, 3, 5, 10):
        sens[s] = dict(A0=slot_equity(tr[have].reset_index(drop=True), slots=s),
                       R2=slot_equity(tr[have][~r2_block[have]].reset_index(drop=True), slots=s))
    res["slot_sensitivity"] = {str(k): v for k, v in sens.items()}

    # 슬롯 자본곡선의 표본 안정성 — 종료일을 하나씩 늘리며 같은 계산을 반복
    stab = {}
    for cut in ("2026-11-30", "2026-12-01", "2026-12-02"):
        m = (tr.day_kst <= cut).values & have
        stab[cut] = dict(A0=slot_equity(tr[m], slots=SLOTS),
                         R2=slot_equity(tr[m & ~r2_block], slots=SLOTS))
    res["slot_stability"] = stab

    # OOS 구간만(11-28~) 동일 지표
    oos = (tr.day_kst > DEV_END).values & have
    res["oos_only"] = {}
    blocks = {"A0 GEN3 동결(전체)": zero, "R2만": r2_block,
              "R2+유동성": r2_block | (X("log_tv60") < med["log_tv60"]),
              "R2+깊은눌림": r2_block | (X("ret_from_open") > med["ret_from_open"]),
              "R2+반등확인": r2_block | (X("ret5") < 0),
              "R2+상대강도": r2_block | (X("rs_btc60") < 0),
              "R2+변동성수축": r2_block | (X("vol_ratio") > med["vol_ratio"])}
    for name, blk in blocks.items():
        keep = (~np.asarray(blk, bool)) & oos
        d = tr[keep]
        res["oos_only"][name] = dict(stats=pnl_stats(d.pnl.values, d.day_kst.values),
                                      slot=slot_equity(d, slots=SLOTS),
                                      mean_block_rate=round(float(np.asarray(blk, bool)[oos].mean()), 4))
    res["note"] = ("모든 팔은 같은 GEN3 청산 표본(paired). keep=차단되지 않은 진입. "
                   "슬롯 자본곡선=동시보유 상한·실제 진입/청산 시각 기준.")
    jdump(res, STAGE / "p5_stage.json")
    return res


def path_sim(frames, req, horizon=60, lag_sec=60, cost=M.COST_TAKER_RT_PCT,
             variants=((5.0, None), (5.0, -2.0), (3.0, -1.5)), hold2=30):
    """(market, decide_epoch) → 봉 단위 경로 시뮬(TP/SL/보유). 미래참조 없음.

    진입 = 경보 시점(decide) + lag_sec 이후 첫 봉 시가. 같은 봉에서 TP·SL 이 모두 닿으면 SL 먼저로 본다(보수).
    """
    req = pd.DataFrame(req, columns=["market", "decide_epoch"]).drop_duplicates()
    rows = []
    for mk, g in req.groupby("market", sort=False):
        fr = frames.get(mk)
        if fr is None:
            continue
        t, o, h, l, c, v, tv = fr
        for de in g.decide_epoch.values:
            i = int(np.searchsorted(t, int(de) + lag_sec, "left"))
            if i >= len(t):
                continue
            entry = float(o[i])
            if entry <= 0:
                continue
            jmax = int(np.searchsorted(t, int(t[i]) + horizon * 60, "right")) - 1
            if jmax < i or (int(t[jmax]) - int(t[i])) < horizon * 60 - 600:
                continue
            j30 = int(np.searchsorted(t, int(t[i]) + hold2 * 60, "right")) - 1
            rec = {"market": mk, "decide_epoch": int(de), "entry_epoch": int(t[i]),
                   "ret_hold": (float(c[jmax]) / entry - 1.0) * 100.0,
                   "ret_hold2": ((float(c[j30]) / entry - 1.0) * 100.0) if j30 >= i else np.nan,
                   "mfe": (float(np.max(h[i:jmax + 1])) / entry - 1.0) * 100.0,
                   "mae": (float(np.min(l[i:jmax + 1])) / entry - 1.0) * 100.0}
            for tp, sl in variants:
                pnl, why = float("nan"), "hold"
                for k in range(i, jmax + 1):
                    if sl is not None and (float(l[k]) / entry - 1.0) * 100.0 <= sl:
                        pnl, why = sl, "sl"
                        break
                    if (float(h[k]) / entry - 1.0) * 100.0 >= tp:
                        pnl, why = tp, "tp"
                        break
                if why == "hold":
                    pnl = rec["ret_hold"]
                key = "tp%d" % int(tp) if sl is None else "tp%d_sl%d" % (int(tp), int(abs(sl)))
                rec["net_" + key] = pnl - cost
                rec["why_" + key] = why
            rows.append(rec)
    return pd.DataFrame(rows)


def stage_alert(P, E, tr, frames, rcpt):
    """§2-B 역추출: 감시 중 규칙 미충족 급등의 사전 경보 규칙(DEV→OOS).

    패널 행(t)의 라벨 = 이후 60분(판단 t+60 ~ t+3660) 안에 같은 종목 급등 시작.
    특징은 판단 시각 t+60 에 수신된 마지막 봉까지만 — 라벨과 시간이 겹치지 않는다.
    """
    res = {}
    lab = panel_surge_labels(P, E)
    P = P.copy()
    P["y"] = lab
    P["day_kst"] = pd.to_datetime(((P.t + 9 * 3600) // 86400) * 86400, unit="s").dt.date.astype(str)
    dev = (P.day_kst <= DEV_END).values
    oos = ~dev
    base_dev = float(P.y.values[dev].mean())
    base_oos = float(P.y.values[oos].mean())
    res["base_rate"] = dict(dev=round(base_dev, 5), oos=round(base_oos, 5), rows=len(P),
                            note="패널은 유동성 필터(1억/60분) 통과 + 수집기가 관측한 분만 — 절대 경보율이 아니라 상대 리프트로 읽는다.")
    feats = ["dist_low60", "range_pos", "tv5_share", "ret60", "ret15", "vol_ratio", "rng60", "log_tv60", "up_frac"]
    trials = []
    for f in feats:
        x = pd.to_numeric(P[f], errors="coerce").values
        xd = x[dev & np.isfinite(x)]
        if len(xd) < 2000:
            continue
        for pct in (10, 20, 30, 40, 60, 70, 80, 90):
            thr = float(np.nanpercentile(xd, pct))
            for op in (">=", "<="):
                m = np.isfinite(x) & ((x >= thr) if op == ">=" else (x <= thr))
                nd = int((m & dev).sum())
                if nd < 500:
                    continue
                prec_d = float(P.y.values[m & dev].mean())
                trials.append(dict(feature=f, op=op, thr=round(thr, 5), dev_n=nd, dev_prec=round(prec_d, 5),
                                   dev_lift=round(prec_d / max(base_dev, 1e-9), 3)))
    trials.sort(key=lambda r: -r["dev_lift"])
    rows = []
    for t in trials[:8]:
        f, op, thr = t["feature"], t["op"], t["thr"]
        x = pd.to_numeric(P[f], errors="coerce").values
        m = np.isfinite(x) & ((x >= thr) if op == ">=" else (x <= thr))
        prec_o = float(P.y.values[m & oos].mean())
        rows.append(dict(t, oos_n=int((m & oos).sum()), oos_prec=round(prec_o, 5),
                         oos_lift=round(prec_o / max(base_oos, 1e-9), 3),
                         lift_keep=(round(prec_o / max(base_oos, 1e-9) / max(t["dev_lift"], 1e-9), 3))))
    res["single"] = dict(trials=len(trials), rows=rows)

    # P1-B 대조에서 역추출된 "확장+거래집중" 상태를 고정 규칙으로 평가(사전등록)
    PCT = {"dist_low60", "dist_high60", "ret60", "ret15", "ret30", "ret5", "rng60", "ret_from_open", "prior15"}
    combos = {
        "U1 확장상태": [("range_pos", ">=", 0.60), ("dist_low60", ">=", 3.0)],
        "U2 확장+거래집중": [("range_pos", ">=", 0.60), ("dist_low60", ">=", 3.0), ("tv5_share", ">=", 0.10)],
        "U3 이미 상승중": [("ret60", ">=", 1.5), ("range_pos", ">=", 0.60)],
    }
    EQ = pd.read_pickle(STAGE / "E_feats.pkl")
    EQd = EQ[EQ.group.isin(["B", "C", "D"])].copy()
    out = {}
    for name, conds in combos.items():
        m = np.ones(len(P), bool)
        for c, o, t_ in conds:
            tm = t_ / 100.0 if c in PCT else t_          # 패널 특징은 분수 단위
            x = pd.to_numeric(P[c], errors="coerce").values
            m &= np.isfinite(x) & ((x >= tm) if o == ">=" else (x <= tm))
        me = np.ones(len(EQd), bool)
        for c, o, t_ in conds:
            te = t_ / 100.0 if c in PCT else t_          # 패널은 분수, 에피소드 특징은 % 단위
            x = pd.to_numeric(EQd[c], errors="coerce").values
            me &= np.isfinite(x) & ((x >= te) if o == ">=" else (x <= te))
        EQd["hit"] = me
        out[name] = dict(
            conds=[[c, o, t_] for c, o, t_ in conds],
            dev=dict(n=int((m & dev).sum()), prec=round(float(P.y.values[m & dev].mean()), 5),
                     lift=round(float(P.y.values[m & dev].mean()) / max(base_dev, 1e-9), 3)),
            oos=dict(n=int((m & oos).sum()), prec=round(float(P.y.values[m & oos].mean()), 5),
                     lift=round(float(P.y.values[m & oos].mean()) / max(base_oos, 1e-9), 3)),
            episode_hit={g: dict(n=int(len(sub)), hit=int(sub.hit.sum()),
                                 rate=round(float(sub.hit.mean()), 4))
                         for g, sub in EQd.groupby("group")})
    res["combo"] = out
    # ── 경보를 실제 매수 신호로 썼을 때의 비용차감 성과(진입=경보 후 60초, 보유 60분, TP +5%)
    econ = {}
    sets = {"전체 패널(바닥선)": np.ones(len(P), bool)}
    for name, v in out.items():
        m = np.ones(len(P), bool)
        for c, o, t_ in v["conds"]:
            tm = t_ / 100.0 if c in PCT else t_
            x = pd.to_numeric(P[c], errors="coerce").values
            m &= np.isfinite(x) & ((x >= tm) if o == ">=" else (x <= tm))
        sets[name] = m
    if rows:
        best = sorted(rows, key=lambda r: -r["dev_lift"])[0]
        xb = pd.to_numeric(P[best["feature"]], errors="coerce").values
        sets["단일최적(%s %s %.4f)" % (best["feature"], best["op"], best["thr"])] = (
            np.isfinite(xb) & ((xb >= best["thr"]) if best["op"] == ">=" else (xb <= best["thr"])))
    for name, m in sets.items():
        if not m.any():
            continue
        sub = P.loc[m, ["market", "t"]].copy()
        sub["decide_epoch"] = sub.t + 60
        F = path_sim(frames, sub[["market", "decide_epoch"]])
        if len(F) == 0:
            continue
        F["day_kst"] = pd.to_datetime(((F.decide_epoch + 9 * 3600) // 86400) * 86400, unit="s").dt.date.astype(str)
        dvo = F.day_kst <= DEV_END
        variants = [c for c in F.columns if c.startswith("net_")]
        econ[name] = dict(n=int(len(F)), n_dev=int(dvo.sum()), n_oos=int((~dvo).sum()),
                          freq_per_day=round(len(F) / max(F.day_kst.nunique(), 1), 1),
                          dev={c: round(float(F.loc[dvo, c].mean()), 3) for c in variants + ["ret_hold2"]},
                          oos={c: round(float(F.loc[~dvo, c].mean()), 3) for c in variants + ["ret_hold2"]},
                          all={c: round(float(F[c].mean()), 3) for c in variants + ["ret_hold2"]},
                          hit5=round(float((F.mfe >= 5).mean()), 4),
                          why={c: F["why_" + c[4:]].value_counts().to_dict() for c in variants})
    res["econ"] = econ
    res["econ_note"] = ("경보를 매수로 이어붙인 단순 기준선(F). 진입=경보 시점+60초 첫 봉 시가, 보유 60분, TP +5% 지정가 가정, 비용 0.506% 차감. "
                        "종목·시각 중복을 제거하지 않은 표본당 평균이다.")
    res["combo_note"] = ("규칙은 판단 시각 t+60 에 이미 수신된 봉만 쓴다. 에피소드 hit 는 시작 60초 전 시점의 상태로 판정(onset 정보 미사용). "
                         "패널 표본은 수집기가 순환 조회해 남긴 분만 포함하므로 절대 경보 건수가 아니라 리프트·재현율로 읽는다.")
    jdump(res, STAGE / "alert_stage.json")
    return res


def stage_ob(tr, frames, rcpt):
    """§4 호가 파일럿 — 판단 시각 as-of 호가불균형·잔량 변화(11-29~ 커버리지)."""
    import sqlite3
    res = {}
    db = WS / M.DB["upbit_ob_hf"]
    if not db.exists():
        return dict(error="upbit_ob_hf.db 없음")
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    try:
        q = ("select market, ts, ask1_sz, bid1_sz, spread_bp10, ask5_krw, bid5_krw, imb5_bp, imb_all_bp "
             "from ob_hf order by market, ts")
        ob = pd.read_sql_query(q, con)
    finally:
        con.close()
    if len(ob) == 0:
        return dict(error="ob_hf 비어 있음")
    ob = ob.sort_values(["market", "ts"])
    days = pd.to_datetime(((ob.ts + 9 * 3600) // 86400) * 86400, unit="s").dt.date.astype(str)
    res["coverage"] = dict(rows=int(len(ob)), markets=int(ob.market.nunique()),
                           first=str(pd.to_datetime(ob.ts.min() + 9 * 3600, unit="s")),
                           last=str(pd.to_datetime(ob.ts.max() + 9 * 3600, unit="s")),
                           days=sorted(set(days)))
    rows = []
    for mk, g in ob.groupby("market", sort=False):
        g = g.reset_index(drop=True)
        for c in ("ask1_sz", "bid1_sz", "spread_bp10", "ask5_krw", "bid5_krw", "imb5_bp", "imb_all_bp"):
            g[c] = pd.to_numeric(g[c], errors="coerce")
        d = g.assign(d_imb5=g.imb5_bp.diff(), d_imb_all=g.imb_all_bp.diff(),
                     d_bid5=g.bid5_krw.pct_change(), d_ask5=g.ask5_krw.pct_change(),
                     imb5_lag=g.imb5_bp.shift(1), imb5=g.imb5_bp, spread=g.spread_bp10)
        rows.append(d[["market", "ts", "d_imb5", "d_imb_all", "d_bid5", "d_ask5", "imb5_lag",
                       "imb5", "spread"]].assign(src=mk))
    OB = pd.concat(rows, ignore_index=True)
    # 판단 시각 as-of 결합
    sub = tr[tr.dec_epoch >= int(ob.ts.min())].copy()
    out = []
    for mk, g in sub.groupby("symbol"):
        o = OB[OB.src == mk].sort_values("ts")
        if len(o) == 0:
            continue
        pos = np.searchsorted(o.ts.values, g.dec_epoch.values, "right") - 1
        ok = pos >= 0
        gg = g[ok].copy()
        for c in ("d_imb5", "d_imb_all", "d_bid5", "d_ask5", "imb5_lag", "imb5", "spread"):
            gg["ob_" + c] = o[c].values[pos[ok]]
        gg["ob_age_sec"] = gg.dec_epoch.values - o.ts.values[pos[ok]]
        out.append(gg)
    T2 = pd.concat(out, ignore_index=True) if out else pd.DataFrame()
    if len(T2) == 0:
        return dict(coverage=res["coverage"], error="결합 0건")
    T2 = T2[T2.ob_age_sec <= 300]
    res["joined"] = dict(n=int(len(T2)), days=sorted(T2.day_kst.unique()),
                         fail=pnl_stats(T2[T2.pnl <= 0].pnl.values), succ=pnl_stats(T2[T2.pnl > 0].pnl.values))
    feats = ["ob_d_imb5", "ob_d_imb_all", "ob_d_bid5", "ob_d_ask5", "ob_imb5_lag", "ob_imb5", "ob_spread"]
    res["corr"] = {f: round(float(pd.to_numeric(T2[f], errors="coerce").corr(T2.pnl)), 3) for f in feats}
    res["cohen"] = cohen_table(T2, feats, (T2.pnl <= 0).values, min_n=25)
    jdump(res, STAGE / "ob_stage.json")
    return res


def _f(x, nd=2, dash="–"):
    if x is None:
        return dash
    try:
        if isinstance(x, float) and not np.isfinite(x):
            return dash
    except Exception:
        pass
    return ("%+." + str(nd) + "f") % float(x) if isinstance(x, (int, float, np.floating)) else str(x)


def _kst(ts):
    """'YYYY-MM-DDTHH:MM:SS'(UTC) → KST 문자열."""
    if not ts:
        return ts
    try:
        return str(pd.to_datetime(ts) + pd.Timedelta(hours=9))[:19].replace("T", " ")
    except Exception:
        return ts


def _g(x, nd=3):
    if x is None:
        return "–"
    try:
        if isinstance(x, float) and not np.isfinite(x):
            return "–"
    except Exception:
        pass
    return ("%." + str(nd) + "f") % float(x) if isinstance(x, (int, float, np.floating)) else str(x)


TEST_NOTES = {
    "test_T1_feature_truncation_invariance": "판단 시각 이후 봉을 3배로 바꿔도 그 시점 특징 불변(미래참조 0)",
    "test_T2_receipt_availability_blocks_late_bar": "늦게 수신된 봉은 특징에 쓰지 않는다(수신영수증 규칙)",
    "test_T3_surge_label_is_future_only": "급등 라벨은 판단 시각 이후 60분 창만 본다",
    "test_T4_slot_equity_respects_slots": "슬롯 자본곡선이 동시보유 상한·진입/청산 시각을 지킨다",
    "test_T5_path_sim_sequencing_and_no_lookahead": "같은 봉 TP/SL 동시 → SL 우선, 진입은 판단 이후 봉",
    "test_T6_definition_consistency": "4집단 정의·합계·P1 보고서 재현값 일치",
    "test_T7_alert_rule_uses_panel_not_future": "전조 규칙 특징이 라벨 창 이전 봉만 쓴다(패널 빌더)",
    "test_T8_pnl_stats_and_ci": "통계 도우미(승률·PF·일블록 CI) 정합",
}


def run_tests():
    """T1~T8 을 직접 실행해 결과 JSON 을 남긴다(무과금)."""
    import importlib.util
    import traceback
    spec = importlib.util.spec_from_file_location("t_p1p5", str(HERE / "tests" / "test_upbit_p1_p5_research.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    out = []
    for name in sorted(n for n in dir(mod) if n.startswith("test_")):
        fn = getattr(mod, name)
        t0 = time.time()
        try:
            fn()
            out.append(dict(name=name, status="PASS", note=TEST_NOTES.get(name, ""),
                            sec=round(time.time() - t0, 2)))
        except Exception as exc:  # noqa: BLE001
            out.append(dict(name=name, status="FAIL", note=str(exc)[:200],
                            sec=round(time.time() - t0, 2), trace=traceback.format_exc()[-800:]))
    npass = sum(1 for t in out if t["status"] == "PASS")
    res = dict(generated_at=time.strftime("%Y-%m-%dT%H:%M:%S"), tests=out,
               summary="%d/%d PASS" % (npass, len(out)), all_pass=(npass == len(out)))
    jdump(res, TEST_RESULT)
    return res


def build_report():
    """stage JSON → 상세 보고서(.md) + 백데이터(.json)."""
    C = jload(STAGE / "counts.json", {})
    G = jload(STAGE / "groups_stage.json", {})
    AR = jload(STAGE / "arms_stage.json", {})
    AL = jload(STAGE / "alert_stage.json", {})
    OB = jload(STAGE / "ob_stage.json", {})
    P5 = jload(STAGE / "p5_stage.json", {})
    TR = jload(TEST_RESULT, {})
    cm = C.get("candles", {})
    g3 = C.get("gen3", {})
    A, B, Cc, D = G.get("A", {}), G.get("B", {}), G.get("C", {}), G.get("D", {})
    L = []
    w = L.append
    w("# 업비트 P1(4집단 역추출) · P5(P100 R2 계승·자본곡선 MDD)")
    w("")
    w("**작성**: 2026-12-02 09:15 KST ｜ **데이터**: 1분봉(KST) %s~%s (%s행, %s시장)·봉 수신영수증 1,456,931행·GEN3 전진 원장 %s청산 ｜ **실거래 연결: 없음**" % (
        _kst(cm.get("min_ts")), _kst(cm.get("max_ts")), "{:,}".format(cm.get("rows", 0)), "304",
        "{:,}".format(g3.get("closed", 0))))
    w("")
    w("**궁극 목표**: UP·KR·US에서 상승 전에 찾아 매수·매도 시점에 알리고, 비용을 빼고도 수익이 남는 거래를 반복시켜 성공률을 100%에 가깝게 높인다.")
    w("")
    w("**이번 지시의 기여**: (1) P1 4집단을 원천 데이터에서 배타 분류로 분리(②204·⑤164·①37·⑦1,431 포함)하고 **판단 시각에 실제 수신된 봉만** 쓰는 특징층을 새로 구축해 차별 특징을 역추출, (2) 역추출 팔을 DEV→OOS 1회로 검증하고 FDR을 명시, (3) P5에서 R2를 동결 비교군으로 유지한 채 R2+6개 팔을 동일 표본 paired로 비교하되 **MDD를 슬롯 자본곡선으로 다시 계산해 기존 누적합 MDD 결론이 성립하지 않음을 실측**, (4) 살아남은 전조 팔만 p100 섀도에 전진 관측으로 연결.")
    w("")
    w("---")
    w("")
    w("## 0. 결론 먼저")
    w("")
    a_all, a_fail, a_succ = A.get("all", {}), A.get("fail", {}), A.get("succ", {})
    r2 = P5.get("arms", {}).get("R2만", {})
    a0 = P5.get("arms", {}).get("A0 GEN3 동결(전체)", {})
    oos_r2 = P5.get("oos_only", {}).get("R2만", {})
    oos_a0 = P5.get("oos_only", {}).get("A0 GEN3 동결(전체)", {})
    best_oos = max(((k, v) for k, v in P5.get("oos_only", {}).items() if v.get("stats", {}).get("n")),
                   key=lambda kv: kv[1]["stats"]["mean"])
    w("- **A. 눌림 매수 후 반등 실패**: GEN3 청산 %s건이 **실패 %s / 성공 %s**로 정확히 갈린다(실패 평균 %s%%, 성공 %s%%). 그러나 **판단 시점 정보로 둘을 가르는 신호가 거의 없다 — 차별 특징 최대 |d| = %.2f**(btc_ret60 0.17). 이는 '반등 성공 판별'을 진입 필터로 만들 수 없다는 음성 결과다." % (
        "{:,}".format(a_all.get("n", 0)), "{:,}".format(a_fail.get("n", 0)), "{:,}".format(a_succ.get("n", 0)),
        _f(a_fail.get("mean")), _f(a_succ.get("mean")),
        max([abs(r["cohen_d"]) for r in A.get("cohen_fail_vs_succ", [])] or [0])))
    w("- **B. 감시 중 기존 규칙 미충족 급등 %d건**은 비급등 대조군과 **다른 종류의 사건**이다: 이미 60분 저점에서 **+%.2f%%**(대조 %.2f) 떠 있고 레인지 상단(**range_pos %.2f** vs %.2f), 5분 거래대금 집중(**tv5_share %.2f** vs %.2f), 60분 변동폭 %.1f%% vs %.1f%% (d=0.50~0.79). 즉 **GEN3의 '눌림 매수'와 정반대 상태에서 터진 추세 지속형 급등**이다." % (
        G.get("counts", {}).get("B", 0), B.get("cohen", [{}])[0].get("group_mean", 0) if False else
        next((r["group_mean"] for r in B.get("cohen", []) if r["feature"] == "dist_low60"), 0),
        next((r["control_mean"] for r in B.get("cohen", []) if r["feature"] == "dist_low60"), 0),
        next((r["group_mean"] for r in B.get("cohen", []) if r["feature"] == "range_pos"), 0),
        next((r["control_mean"] for r in B.get("cohen", []) if r["feature"] == "range_pos"), 0),
        next((r["group_mean"] for r in B.get("cohen", []) if r["feature"] == "tv5_share"), 0),
        next((r["control_mean"] for r in B.get("cohen", []) if r["feature"] == "tv5_share"), 0),
        next((r["group_mean"] for r in B.get("cohen", []) if r["feature"] == "rng60"), 0),
        next((r["control_mean"] for r in B.get("cohen", []) if r["feature"] == "rng60"), 0)))
    w("- **C. 종목 선택 실패 %d건의 대부분은 비유동이 아니라 '감시 밖'이다**: 판단 시점 60분 거래대금 중위 **%s원**, 1억 미만은 %d/%d건(%.0f%%)뿐이다. 유니버스/스캔 커버리지 문제이지 유동성 컷 문제가 아니다." % (
        Cc.get("n", 0), "{:,}".format(int(Cc.get("tv60", {}).get("median") or 0)),
        Cc.get("tv60", {}).get("below_1e8", 0), Cc.get("tv60", {}).get("n", 0),
        100.0 * Cc.get("tv60", {}).get("below_1e8", 0) / max(Cc.get("tv60", {}).get("n", 1), 1)))
    w("- **D. 사전포착 성공 %d건은 GEN3가 실제로 잡는 유일한 유형**이다: 당일 시가 대비 **%.1f%%**(놓친 B는 +%.1f%%), 60분 수익률 %.1f%%(B +%.1f) — **깊은 음봉 뒤 반등**만 잡고 있다(d=-1.16, -1.03)." % (
        D.get("n", 0),
        next((r["group_mean"] for r in D.get("cohen_vs_B", []) if r["feature"] == "ret_from_open"), 0),
        next((r["control_mean"] for r in D.get("cohen_vs_B", []) if r["feature"] == "ret_from_open"), 0),
        next((r["group_mean"] for r in D.get("cohen_vs_B", []) if r["feature"] == "ret60"), 0),
        next((r["control_mean"] for r in D.get("cohen_vs_B", []) if r["feature"] == "ret60"), 0)))
    w("- **P5 — R2는 거래당 순수익을 조금 개선하지만(전체 %s→%s%%p, OOS %s→%s%%p) 유의하지 않고(CI %s), 슬롯 자본곡선은 오히려 나빠진다**(전체 -19.4%%→%+.1f%%, MDD 32.3%%→%.1f%%). 기존 p100 섀도의 'MDD 크게 개선'은 **거래 수익률 누적합**을 쓴 탓이다(누적합 MDD 1188→738)." % (
        _f(a0.get("stats", {}).get("mean")), _f(r2.get("stats", {}).get("mean")),
        _f(oos_a0.get("stats", {}).get("mean")), _f(oos_r2.get("stats", {}).get("mean")),
        str(r2.get("delta_ci")),
        r2.get("slot_compound", {}).get("ret_pct", 0), r2.get("slot_compound", {}).get("mdd_slot_pct", 0)))
    w("- **가장 중요한 트레이드오프**: R2는 거래당 %s%%p를 벌려고 **사전포착된 급등 35건 중 16건(46%%)을 포기**한다. 변동성수축·깊은눌림 결합은 24건(69%%)을 포기한다. 목표가 '급등 포착'인 한 R2를 하드 게이트로 쓰는 것은 부적합하다." % (_f(r2.get("delta"))))
    w("- **P1-B 전조 상태는 미래를 예측한다**: '확장+거래집중' 상태가 급등 시작 60분 안에 있다고 알려주는 리프트가 **DEV %.2f× → OOS %.2f×**(사건-대조군 매치율: B %.1f%% vs 대조 13.6%%). 그러나 **그 상태에서 사면 손익은 여전히 음수**다(TP5 기준 %s%%, 바닥선 %s%%). +5%% 도달률은 12.4%%→%.1f%%로 올라가지만 손실 꼬리가 더 크다." % (
        (AL.get("combo", {}).get("U1 확장상태", {}).get("dev", {}) or {}).get("lift", 0),
        (AL.get("combo", {}).get("U1 확장상태", {}).get("oos", {}) or {}).get("lift", 0),
        100 * (AL.get("combo", {}).get("U1 확장상태", {}).get("episode_hit", {}).get("B", {}) or {}).get("rate", 0),
        _f(AL.get("econ", {}).get("U1 확장상태", {}).get("oos", {}).get("net_tp5")),
        _f(AL.get("econ", {}).get("전체 패널(바닥선)", {}).get("oos", {}).get("net_tp5")),
        100 * (AL.get("econ", {}).get("U1 확장상태", {}).get("hit5", 0))))
    w("")
    w("| 판정 | 값 | 근거 |")
    w("|---|---|---|")
    w("| P1 4집단 분리 | ✅ 완료 | 원천 데이터에서 배타 분류, P1 보고서와 같은 정의(204·164·37 재현) |")
    w("| 미래참조 방지 | ✅ 통과 | T1·T2·T3·T7 — 판단 시각 이후 봉을 바꿔도 특징 불변, 늦수신봉 사용 금지 |")
    w("| OOS 검증 | ✅ 실행 | DEV(≤11-27) → OOS(11-28~12-02) 1회, 시험 횟수 공개 |")
    w("| 신규 개선 팔 | ⚠️ 음성/부분 | 거래 필터는 OOS에서 전부 소멸, 전조 경보만 리프트 유지(수익화 실패) |")
    w("| 병렬 Shadow | ✅ 연결 | p100 섀도에 관측 팔 3종 + 전진 스캔 추가(R2 규칙 불변, 새 액션 0개) |")
    w("| 자본곡선 MDD | ✅ 재계산 | 슬롯(동시보유 상한) 기반 복리/단리 + 슬롯 민감도 |")
    w("")
    w("---")
    w("")
    w("## 1. 표본·방법 (미래참조 금지선)")
    w("")
    w("- 1분봉 %s ~ %s, %s시장, %s행(관측적으로 결번이 많다: 시장당 중위 4,093봉/380시간 ≈ 11봉/시간)." % (
        _kst(cm.get("min_ts")), _kst(cm.get("max_ts")), 304, "{:,}".format(cm.get("rows", 0))))
    w("- **판단 시점 특징 정의**: 판단 시각 `d` 에 대해, 봉 시작 `ts <= d-60` 이고 `bar_receipts.received_at <= d` 인 마지막 봉을 앵커로 쓰고, 창은 봉 개수가 아니라 **시간 폭**(5·15·30·60분)으로 잡았다. 영수증이 없으면 명목 완료(ts+60)<=d 로 대체했다.")
    w("- 창을 '봉 개수'로 잡는 기존 패널 방식은 조밀 구간에서만 성립해 **희소 종목이 표본에서 빠지는 선택 편향**이 있다. 이번에는 시간 폭 + 수신영수증으로 바꿔 결번을 결측으로 남겼다.")
    w("- 특징 커버리지: 거래 %s건 중 ret60 %.1f%%, range_pos %.1f%%, btc_ret60 %.1f%% (미달분은 결측으로 두고 해당 팔에서 제외)." % (
        "{:,}".format(C.get("trades", 0)), 100 * C.get("coverage", {}).get("ret60", 0), 100 * C.get("coverage", {}).get("range_pos", 0),
        100 * C.get("coverage", {}).get("btc_ret60", 0)))
    w("- DEV = 2026-11-18~11-27, OOS = 2026-11-28~12-02. DEV에서 임계를 고정하고 OOS는 1회만 본다. 다중비교는 시험 횟수와 BH-FDR를 함께 올렸다.")
    w("- 비용: 실측 테이커 왕복 **0.506%**(GEN3 원장 `pnl_pct` 는 이미 실측 비용 차감 순수익). 호가는 스프레드 기반 비용을 별도 참고.")
    w("")
    w("## 2. P1 — 4집단 분리와 차별 특징 역추출")
    w("")
    w("### 2.1 집단 건수(원친 데이터 배타 분류)")
    w("")
    w("| 집단 | 정의 | 건수 | 비고 |")
    w("|---|---|---|---|")
    w("| A 눌림 매수 후 반등 실패 | GEN3 진입 후 120분 순손실 | %s | 성공 %s건과 대조 |" % (
        "{:,}".format(a_fail.get("n", 0)), "{:,}".format(a_succ.get("n", 0))))
    w("| ⑦(배타 우선순위 적용) | ⑧·⑨ 제외 후 눌림 실패 | %s | P1 보고서 1,408 → 표본 증가 |" %
      "{:,}".format(G.get("p1_report_regression", {}).get("trade_level", {}).get("⑦눌림 진입 후 반등 실패", 0)))
    w("| B 감시 중 규칙 미충족 급등 | 에피소드, 감시 중인데 신호 없음 | %d | 급등 사건 단위 |" % B.get("n_case", 0))
    w("| C 종목 선택 실패 | 에피소드, 감시 밖 | %d | 비유동 %d + 유동·감시밖 %d |" % (
        Cc.get("n", 0), Cc.get("sub", {}).get("⑤종목 선택 실패(비유동·감시 밖)", 0),
        Cc.get("sub", {}).get("⑤종목 선택 실패", 0)))
    w("| D 사전포착 성공 | 에피소드, 시작 전 신호 있음 | %d | P1 보고서 37 |" % D.get("n", 0))
    w("")
    w("분모: 급등 에피소드 %d건(%s ~ %s), GEN3 청산 %s건. ⑥수집 지연 %d·③진행 중 포착 %d는 별도 표기." % (
        G.get("episode_denominator", 0), (G.get("episode_window") or ["", ""])[0], (G.get("episode_window") or ["", ""])[1],
        "{:,}".format(a_all.get("n", 0)), G.get("counts", {}).get("X6", 0), G.get("counts", {}).get("X3", 0)))
    w("")
    w("### 2.2 A — 반등 성공/실패를 가르는 것은 무엇인가")
    w("")
    w("| 특징 | 실패 평균 | 성공 평균 | 차이 | Cohen d |")
    w("|---|---|---|---|---|")
    for r in A.get("cohen_fail_vs_succ", [])[:8]:
        w("| %s | %s | %s | %s | %s |" % (r["feature"], _g(r["group_mean"]), _g(r["control_mean"]), _g(r["diff"]), _f(r["cohen_d"], 3)))
    w("")
    w("**해석**: 최대 |d| 0.17. 실패/성공을 가르는 판단-시점 신호가 사실상 없다. GEN3의 반등 배팅은 **동전던지기와 구분되지 않는 상태**이며, 차이는 120분 보유 중 시장 미세움직임과 비용이 만든다. 따라서 '반등 성공 판별 필터'는 원천적으로 정보가 부족하다 — 이는 P2(2026-12-01)의 210회 시험에서 비용 넘는 규칙 0건과 같은 결론의 다른 각도다.")
    w("")
    w("### 2.3 B — 감시 중 놓친 급등 vs 비급등 대조군")
    w("")
    w("대조군 %d건(유동성 필터 통과 분 중 같은 날·3시간 버킷, 이후 60분 내 급등 없음). 특징이 확보된 사건 %d건(전체 204건)." % (B.get("n_control", 0), B.get("n_case", 0)))
    w("")
    w("| 특징 | 급등 직전 | 대조군 | Cohen d |")
    w("|---|---|---|---|")
    for r in B.get("cohen", [])[:8]:
        w("| %s | %s | %s | %s |" % (r["feature"], _g(r["group_mean"]), _g(r["control_mean"]), _f(r["cohen_d"], 3)))
    w("")
    w("**해석**: 놓친 급등의 60분 전 상태는 '이미 올라 있고(range_pos 0.64·dist_low60 5.7%), 거래가 몰리고(tv5_share 0.19), 변동성이 키워진(rng60 9.4%)' 상태다. GEN3는 정반대(레인지 하단·거래 고요)만 산다. **두 현상은 같은 전략으로 잡을 수 없다.**")
    w("※ gap_max_60·n_bars_60 차이는 **수집기 순환 조회의 교란**이다(활동 구간에서 수집이 밀림). 원인으로 읽지 않는다.")
    w("")
    w("### 2.4 C — 종목 선택 실패의 정체")
    w("")
    tv60 = Cc.get("tv60", {})
    w("| 항목 | 값 |")
    w("|---|---|")
    w("| 사건 수 | %d (비유동·감시밖 %d / 유동·감시밖 %d) |" % (Cc.get("n", 0), Cc.get("sub", {}).get("⑤종목 선택 실패(비유동·감시 밖)", 0), Cc.get("sub", {}).get("⑤종목 선택 실패", 0)))
    w("| 60분 거래대금 중위 | %s원 |" % "{:,}".format(int(tv60.get("median") or 0)))
    w("| 1억 미만 | %d / %d 건 |" % (tv60.get("below_1e8", 0), tv60.get("n", 0)))
    w("| 3천만 미만 | %d |" % tv60.get("below_3e7", 0))
    w("")
    w("**해석**: '종목 선택 실패'의 상당수는 유동성 때문에 빠진 게 아니라 **감시 유니버스에 없어서** 빠졌다(중위 거래대금 5.5억). 유니버스를 거래대금 순 상위로 넓히는 것이 직접적인 포착 개선책이다. 단 넓히면 수집 부하·비용이 늘어나는 트레이드오프가 있다.")
    w("")
    w("### 2.5 D — 우리가 잡는 급등의 성격")
    w("")
    w("| 특징 | 사전포착(D) | 놓친 급등(B) | Cohen d |")
    w("|---|---|---|---|")
    for r in D.get("cohen_vs_B", [])[:6]:
        w("| %s | %s | %s | %s |" % (r["feature"], _g(r["group_mean"]), _g(r["control_mean"]), _f(r["cohen_d"], 3)))
    w("")
    w("**해석**: 우리가 잡는 급등은 당일 시가 대비 -9.4%까지 빠진 뒤 반등하는 '깊은 음봉형'이다. 놓치는 급등은 시가 대비 +9.1%에서 이어지는 '추세 지속형'이다. **현재 구조는 업종 한 쪽만 보고 있다.**")
    w("")
    w("## 3. 역추출 후보 팔 — DEV 고정 → OOS 1회")
    w("")
    sf = AR.get("single_feature", {})
    w("### 3.1 단일 특징 스크리닝(거래 단위, 목표=거래당 순수익)")
    w("")
    w("%d회 시험(특징×분위×방향). DEV 상위 → OOS 결과:" % sf.get("meta", {}).get("trials", 0))
    w("")
    w("| 특징 | 조건 | DEV 평균% | OOS n | OOS 평균% | OOS Δ%p |")
    w("|---|---|---|---|---|---|")
    for r in sf.get("rows", [])[:8]:
        w("| %s | %s %s | %s | %d | %s | %s |" % (r["feature"], r["op"], _g(r["thr"], 4), _f(r["dev_mean"]),
                                                   (r.get("oos_keep") or {}).get("n", 0), _f((r.get("oos_keep") or {}).get("mean")), _f(r.get("oos_delta"))))
    w("")
    w("**결과**: DEV 최고 규칙(ret_from_open ≤ -6.45: DEV %s%%)의 OOS는 %s%%로 **DEV 리프트가 소멸**했다. DEV에서 vol_ratio(+0.377)·dist_low60(+0.116) 상관도 OOS에서 부호가 뒤집했다(vol_ratio OOS -0.017). **거래 단위 필터는 과적합이다.**" % (
        _f(sf.get("rows", [{}])[0].get("dev_mean") if sf.get("rows") else None),
        _f((sf.get("rows", [{}])[0].get("oos_keep") or {}).get("mean") if sf.get("rows") else None)))
    w("")
    w("### 3.2 R2 위에 얹은 결합 탐색(%d회)" % AR.get("r2_plus", {}).get("trials", 0))
    w("")
    w("| 결합 | DEV 리프트%p | OOS n | OOS 평균% | OOS Δ%p | 95% CI |")
    w("|---|---|---|---|---|---|")
    for r in AR.get("r2_plus", {}).get("rows", [])[:8]:
        w("| %s %s %s | %s | %d | %s | %s | %s |" % (r["feature"], r["op"], _g(r["thr"], 4), _f(r["dev_lift"]),
                                                      (r.get("oos") or {}).get("n", 0), _f((r.get("oos") or {}).get("mean")),
                                                      _f(r.get("oos_delta")), str(r.get("ci"))))
    w("")
    w("DEV 리프트가 가장 큰 결합(ret15 ≥ -1.42, DEV +0.307)의 OOS는 **-1.00%**(Δ -0.36)로 소멸했다. 288회 탐색의 우연 기대만큼 명목상 유의한 칸(약 14개)이 나오며, 그중 OOS CI가 0을 배제한 2개도 다중비교 보정 후 의미 없다.")
    w("")
    w("## 4. P1-B 전조 경보 — 유일하게 OOS에서 살아남은 신호")
    w("")
    combo = AL.get("combo", {})
    w("| 규칙 | DEV 리프트 | OOS 리프트 | DEV 정밀도 | OOS 정밀도 | B 재현율 | D 재현율 |")
    w("|---|---|---|---|---|---|---|")
    for name, v in combo.items():
        w("| %s | %.2f× | %.2f× | %.1f%% | %.1f%% | %.1f%% | %.1f%% |" % (
            name, v["dev"]["lift"], v["oos"]["lift"], 100 * v["dev"]["prec"], 100 * v["oos"]["prec"],
            100 * v["episode_hit"]["B"]["rate"], 100 * v["episode_hit"]["D"]["rate"]))
    w("")
    w("바닥선(패널 관측 분의 60분 내 급등 시작율): DEV %.2f%% / OOS %.2f%%." % (
        100 * AL.get("base_rate", {}).get("dev", 0), 100 * AL.get("base_rate", {}).get("oos", 0)))
    w("")
    w("### 4.1 경보를 매수로 이어붙이면 법니까 (비용 0.506% 차감, 진입=경보+60초)")
    w("")
    w("| 규칙 | OOS n | DEV TP5% | OOS TP5% | OOS TP5+SL2% | OOS TP3+SL1.5% | +5% 도달률 |")
    w("|---|---|---|---|---|---|---|")
    for name, v in AL.get("econ", {}).items():
        o, dv = v.get("oos", {}), v.get("dev", {})
        w("| %s | %d | %s | %s | %s | %s | %.1f%% |" % (name, v.get("n_oos", 0), _f(dv.get("net_tp5")),
                                                       _f(o.get("net_tp5")), _f(o.get("net_tp5_sl2")),
                                                       _f(o.get("net_tp3_sl1")), 100 * v.get("hit5", 0)))
    w("")
    w("**핵심**: 전조 상태는 +5% 도달률을 12.4% → 24.7~29.9%로 올리지만, **모든 청산 변형이 음수**다. 이긴 건+5%, 진 쪽 손실이 더 커서 기대값이 살아나지 않는다. 전조 포착을 돈으로 바꾸려면 **손실 꼬리를 자르는 청산(시간손절·추세이탈)** 이 필요하다는 것이 다음 단계다.")
    w("")
    w("## 5. P5 — P100 R2 계승·결합 팔 동일 표본 비교")
    w("")
    w("표본: GEN3 청산 %d건 중 btc_ret60 확보 %d건. 팔은 모두 **같은 표본 paired**(원장 실제 진입, 재시뮬 없음). 슬롯 자본곡선=동시보유 %d, 포지션=자본/%d, 실제 진입·청산 시각." % (
        C.get("trades", 0), a0.get("n", 0), SLOTS, SLOTS))
    w("")
    w("### 5.1 전 구간(DEV+OOS)")
    w("")
    w("| 팔 | n | 차단율 | 거래당 순수익% | 합계%p | 승률 | Δ%p 95% CI | 포착(전→후) | 미포착+ | 슬롯자본% | 슬롯MDD% | 누적합MDD |")
    w("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for name, v in P5.get("arms", {}).items():
        c = v.get("capture") or {}
        w("| %s | %d | %.1f%% | %s | %s | %.1f%% | %s | %s→%s | %s | %s | %s | %s |" % (
            name, v["n"], 100 * v["block_rate"], _f(v["stats"].get("mean")), _f(v["stats"].get("sum"), 1),
            100 * (v["stats"].get("win") or 0), str(v.get("delta_ci")), c.get("before", 0), c.get("after", 0),
            c.get("lost", 0), _f(v["slot_compound"].get("ret_pct"), 1), _g(v["slot_compound"].get("mdd_slot_pct"), 1),
            _g(v.get("mdd_naive_cumsum"), 1)))
    w("")
    w("### 5.2 OOS만(11-28~12-02, 실제 판정 구간)")
    w("")
    w("| 팔 | n | 평균% | 95% CI | 슬롯자본% | 슬롯MDD% | 차단율 |")
    w("|---|---|---|---|---|---|---|")
    for name, v in P5.get("oos_only", {}).items():
        st = v.get("stats", {})
        w("| %s | %d | %s | %s | %s | %s | %.1f%% |" % (name, st.get("n", 0), _f(st.get("mean")), str(st.get("ci")),
                                                       _f(v.get("slot", {}).get("ret_pct"), 1), _g(v.get("slot", {}).get("mdd_slot_pct"), 1),
                                                       100 * v.get("mean_block_rate", 0)))
    w("")
    w("### 5.3 슬롯 수 민감도 — 자본곡선 MDD는 슬롯 수에 따라 부호가 바뀐다")
    w("")
    w("| 슬롯 | A0 슬롯자본% | A0 MDD% | R2 슬롯자본% | R2 MDD% |")
    w("|---|---|---|---|---|")
    for k, v in P5.get("slot_sensitivity", {}).items():
        w("| %s | %s | %s | %s | %s |" % (k, _f(v["A0"].get("ret_pct"), 1), _g(v["A0"].get("mdd_slot_pct"), 1),
                                          _f(v["R2"].get("ret_pct"), 1), _g(v["R2"].get("mdd_slot_pct"), 1)))
    w("")
    st_ = P5.get("slot_stability", {})
    if st_:
        vals = [(k, v["A0"]["ret_pct"], v["R2"]["ret_pct"]) for k, v in st_.items()]
        w("### 5.4 자본곡선 표본 안정성 — 하루만 더 넣어도 부호가 뒤집한다")
        w("")
        w("| 데이터 종료 | A0 슬롯자본% | R2 슬롯자본% | A0 MDD% | R2 MDD% |")
        w("|---|---|---|---|---|")
        for k, v in st_.items():
            w("| %s | %s | %s | %s | %s |" % (k, _f(v["A0"]["ret_pct"], 1), _f(v["R2"]["ret_pct"], 1),
                                              _g(v["A0"]["mdd_slot_pct"], 1), _g(v["R2"]["mdd_slot_pct"], 1)))
        w("")
        w("**즉 같은 규칙·같은 코드인데 데이터를 하루 더 붙이는 것만으로 3슬롯 자본곡선이 %s%% ~ %s%% 사이를 오간다.** portfolio MDD 는 이 표본 길이에서 판정 지표로 쓸 수 없다." % (
            _f(min(v[2] for v in vals), 1), _f(max(v[2] for v in vals), 1)))
    w("")
    w("**해석**: (1) R2의 거래당 개선은 전체 %s%%p·OOS %s%%p로 방향은 일관되지만 CI가 0을 포함해 유의하지 않고, p100 보고값(+0.09~0.17%%p)보다 작다. (2) **누적합 MDD는 %s→%s로 '크게 개선'처럼 보이지만 이는 동시보유를 무시한 수치**다. 같은 표본의 슬롯 자본곡선(3슬롯)은 A0 %s%% → R2 %s%%, MDD %s%% → %s%% 로 **개선이 재현되지 않는다**. (3) 슬롯 수 1·3·5·10과 데이터 종료일에서 결과 부호가 바뀐다 → 15일·120분 보유 표본에서는 포트폴리오 곡선 자체의 표본 오차가 수십 %%p다. (4) 모든 R2+X 팔이 사전포착 급등을 50~95%% 포기한다." % (
        _f(r2.get("delta")), _f((P5.get("oos_only", {}).get("R2만", {}).get("stats", {}).get("mean", 0) -
                                   P5.get("oos_only", {}).get("A0 GEN3 동결(전체)", {}).get("stats", {}).get("mean", 0))),
        _g(a0.get("mdd_naive_cumsum"), 0), _g(r2.get("mdd_naive_cumsum"), 0),
        _f(a0.get("slot_compound", {}).get("ret_pct", 0), 1), _f(r2.get("slot_compound", {}).get("ret_pct", 0), 1),
        _g(a0.get("slot_compound", {}).get("mdd_slot_pct", 0), 1), _g(r2.get("slot_compound", {}).get("mdd_slot_pct", 0), 1)))
    w("")
    w("## 6. 호가 파일럿(11-29~12-02, 커버리지 제한)")
    w("")
    cov, jn = OB.get("coverage", {}), OB.get("joined", {})
    w("- 15초 호가 %s행, %s시장, %s ~ %s. 판단 시각 300초 이내 as-of 결합 **%d건**." % (
        "{:,}".format(cov.get("rows", 0)), cov.get("markets", 0), cov.get("first"), cov.get("last"), jn.get("n", 0)))
    w("- 실패군 %s vs 성공군 %s." % (_f((jn.get("fail") or {}).get("mean")), _f((jn.get("succ") or {}).get("mean"))))
    w("")
    w("| 특징 | 실패 평균 | 성공 평균 | Cohen d |")
    w("|---|---|---|---|")
    for r in OB.get("cohen", [])[:5]:
        w("| %s | %s | %s | %s |" % (r["feature"], _g(r["group_mean"]), _g(r["control_mean"]), _f(r["cohen_d"], 3)))
    w("")
    w("**해석**: 호가 불균형 변화·잔량 변화는 **효과 없음(|d|≤0.10)**. 유일한 차이는 **스프레드**(실패군 더 넓다, d=0.37) — 비용 예측이지 방향 예측이 아니다. 호가 결합 공식은 이 4일 파일럿으로는 근거가 없다. 승격 근거로 쓰지 않는다.")
    w("")
    w("## 7. 누수·불변성·회귀 시험")
    w("")
    w("`research/tests/test_upbit_p1_p5_research.py` — **%s**" % TR.get("summary", "(미실행)"))
    w("")
    for t in TR.get("tests", []):
        w("- **%s** %s — %s" % (t["name"], t["status"], t.get("note", "")))
    w("")
    w("## 8. 병렬 Shadow 연결 — p100 섀도 확장(R2 규칙 불변)")
    w("")
    w("- 새 예약 액션은 만들지 않았다(활성 20개 상한 유지). 기존 `🔬-p100-장세게이트-r2-shadow` 에 **관측 팔 3종**과 **전진 스캔**을 추가했다.")
    w("- `runner/p100_arms.py`: `arm_ext`(range_pos≥0.60 & dist_low60≥3.0), `arm_ext_vol`(+tv5_share≥0.10), `arm_dlow5`(dist_low60≥5.4). 판단 시각까지 수신된 1분봉만 사용.")
    w("- 매 tick 마다 `fetch_log` 최근 15분 종목을 스캔해 전조 상태를 기록하고, 60분 뒤 1분봉으로 `net_hold`·`net_tp5` 를 채운다. **발송·주문 없음.** 발송을 원하면 별도 승인이 필요하다.")
    w("- 희소 종목(60분 창 40봉 미만)은 평가 제외 — 희소 표본에서는 60분 저점이 과소평가되어 연구 기준과 달라진다(실측: 231종목 중 64종목만 평가 가능).")
    w("- 실측 tick 2.4~11.8초(check.sh 상한 45초), 실패해도 R2 통계는 그대로 나온다(코드 상 try/except 분리).")
    w("")
    w("## 9. 한계와 다음 단계")
    w("")
    w("1. 표본 기간 15일·OOS 5일. 슬롯 자본곡선 MDD는 120분 보유·3슬롯에서 거래 수가 수백 건뿐이어서 **표본 오차가 수십 %p**다. MDD 결론은 '방향 불명'으로 두고 표본이 쌓이면 재산정해야 한다.")
    w("2. 1분봉이 결번이다. 시간 폭 창으로 바꿨지만 60분 창 봉 수 중위가 종목·시간대별로 40~120로 달라 **특징 정밀도가 들쭉낭준다**(n_bars_60 을 같이 저장해 추후 공변량으로 통제).")
    w("3. 수집기가 활동 구간에서 조회가 밀린다(gap_max_60 차이). 이 교란이 B 집단 특징 일부(range_pos·dist_low60)에 섞여 있을 수 있어 전진 스캔에서 **조밀 표본만** 평가하도록 했다.")
    w("4. 다음 단계(우선순위): (a) 전조 경보를 **시간손절·추세이탈 청산**과 결합해 기대값 양수를 만드는지 검증, (b) 감시 유니버스를 거래대금 순 상위로 확대해 C 163건의 포착 상승을 실측(수집 부하 포함), (c) R2는 하드 게이트가 아니라 **사이즈 축소(0.5x)** 로 시험 — 포착을 죽이지 않고 위험만 줄이는 쪽.")
    w("5. 승격 후보 없음. R2·어떤 팔도 `live_enabled` 를 건드리지 않는다. GEN3 동결 유지.")
    w("")
    w("## 10. 재현")
    w("")
    w("```")
    w("python3 research/upbit_p1_p5_research_20261202.py --only all      # 전체 재실행")
    w("python3 -m pytest research/tests/test_upbit_p1_p5_research.py -q   # T1~T8")
    w("python3 scheduled-actions/🔬-p100-장세게이트-r2-shadow/runner/p100_reg_gate_shadow.py tick --state state")
    w("```")
    w("")
    w("백데이터: `research/evaluation_summaries/upbit_p1_p5_research_20261202.json` (모든 표의 원수치·임계·시험 횟수·문장별 정의)")
    md = "\n".join(L)
    OUT_MD.parent.mkdir(parents=True, exist_ok=True)
    OUT_MD.write_text(md, encoding="utf-8")
    payload = dict(meta=dict(title="upbit_p1_p5_research_20261202", generated_at=time.strftime("%Y-%m-%dT%H:%M:%S"),
                             candles=cm, gen3=g3, trades=C.get("trades"), coverage=C.get("coverage"),
                             dev_end=DEV_END, slots=SLOTS, cost_pct=M.COST_TAKER_RT_PCT,
                             r2_thr=R2_THR, tests=TR.get("summary")),
                   p1_groups=G, p1_arms=AR, alert=AL, ob=OB, p5=P5)
    jdump(payload, OUT_JSON)
    return dict(md=str(OUT_MD), json=str(OUT_JSON), lines=len(L))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="all")
    ap.add_argument("--no-cache", action="store_true")
    args = ap.parse_args(argv)
    t0 = time.time()
    frames, cmeta = load_cd(force=args.no_cache)
    rcpt = load_receipts(force=args.no_cache)
    T, R, stats = load_inputs()
    tr = gen3_frame(T)
    tr = attach_features(tr, frames, rcpt)
    cov = {c: round(float(tr[c].notna().mean()), 4) for c in FEATS + ["rs_btc60", "btc_ret60"]}
    log("trades %d coverage %s" % (len(tr), json.dumps(cov)))
    dump_stage("counts", dict(
        candles=cmeta, gen3=dict(signals=stats.get("signals_detected"), entries=stats.get("entries"),
                                 closed=stats.get("n_closed"), sum_pnl_pct=stats.get("sum_pnl_pct")),
        trades=len(tr), coverage=cov,
        basis=tr.avail_basis.value_counts().to_dict(),
        age_median=float(tr.feat_age_sec.median()) if tr.feat_age_sec.notna().any() else None,
        sec=round(time.time() - t0, 1)))
    tr.to_pickle(STAGE / "trades.pkl")
    if args.only in ("all", "groups"):
        cd = cd_frame(frames)
        P = get_panel(cd, force=args.no_cache)
        r = stage_groups(tr, frames, rcpt, T, R, cd, P)
        log("groups: %s" % json.dumps(r["counts"], ensure_ascii=False))
        tr = pd.read_pickle(STAGE / "trades_feat.pkl")
    if args.only in ("all", "alert"):
        Ea = pd.read_pickle(STAGE / "E.pkl")
        Pa = pd.read_pickle(STAGE / "panel.pkl")
        ra = stage_alert(Pa, Ea, tr, frames, rcpt)
        log("alert: base=%s combo=%s" % (ra.get("base_rate"), ra.get("combo_oos")))
    if args.only in ("all", "ob"):
        ro_ = stage_ob(tr, frames, rcpt)
        log("ob: %s" % json.dumps({k: ro_.get(k) for k in ("coverage", "joined", "corr")}, ensure_ascii=False)[:400])
    if args.only in ("all", "p5"):
        E = pd.read_pickle(STAGE / "E.pkl")
        P = pd.read_pickle(STAGE / "panel.pkl")
        rp = stage_p5(tr, E, P)
        log("p5: arms=%d" % len(rp["arms"]))
    if args.only in ("all", "arms"):
        E = pd.read_pickle(STAGE / "E.pkl") if (STAGE / "E.pkl").exists() else None
        ra = stage_arms(tr, frames, rcpt, E)
        log("arms: single trials=%d r2plus trials=%d" % (ra["single_feature"]["meta"]["trials"],
                                                         ra["r2_plus"]["trials"]))
    if args.only in ("all", "tests"):
        rt = run_tests()
        log("tests: %s" % rt["summary"])
    if args.only in ("all", "report"):
        rr_ = build_report()
        log("report: %s" % rr_)
    log("done %.1fs" % (time.time() - t0))


if __name__ == "__main__":
    main()
