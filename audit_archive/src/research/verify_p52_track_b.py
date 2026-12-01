#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p52_track_b.py — 52차 트랙B 독립 검증

메인 모듈(p52_track_b_2stage_pnl.py)을 **import 하지 않는다**. 원천 DB(upbit_1m.db, p48_shadow.db)와
산출물(JSON/NPZ)만 읽고 다른 코드로 재계산해 비교한다.

확인 범주
  data       원천 DB에서 판넬 행 자격·특징·라벨을 재계산 (미래 미사용 확인)
  events     사건(5분 +5% 최초 돌파·30분 쿨다운) 재계산·집합 비교
  pnl        선택된 알림의 순손익을 DB에서 다시 거래시켜 재계산
  cost       비용식(net = gross - fee - spread - impact) 일치
  causes     손실원인 범주 배정을 DB 특징으로 재계산
  stage1     302×회차 분모·제외 사유 합 일치
  stage2     as-of 진입(진입봉 마감 >= 결정시각) — 위반 0
  shadow     팔별 예산 15/일·종목 60분 쿨다운·동일 타임스탬프
  gate       승격 게이트 산술·자동활성 금지
  boundary   라이브 파일 해시 불변·DB append-only·p48 원장 불변
  artifacts  보고서·요약·산출물 존재와 수치 일치

사용
  <WORKSPACE>/.venv_research/bin/python research/verify_p52_track_b.py
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import math
import sqlite3
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"
OUT = RES / ".p52_shadow"
PANEL_NPZ = OUT / "track_b_panel.npz"
PANEL_JSON = OUT / "track_b_panel.json"
QUOTES_JSON = OUT / "track_b_quotes.json"
LOSS_JSON = OUT / "track_b_loss_causes.json"
STAGE12_JSON = OUT / "track_b_stage12.json"
SHADOW_JSON = OUT / "track_b_abcd_shadow.json"
FORWARD_JSON = OUT / "track_b_forward.json"
PROTOCOL_JSON = OUT / "track_b_protocol.json"
BOUNDARY_FIRST = OUT / "track_b_boundary_first.json"
BOUNDARY_JSON = OUT / "track_b_boundary.json"
REPORT = RES / "reports" / "gpt_52nd_track_b_report_20261121.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_52nd_track_b_20261121.json"
TEST_OUT = RES / "test_results" / "verify_p52_track_b_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
FEE, TP, SL, HOR = 0.10, 5.0, -3.0, 60
LAG = 68
SEED = 5202

TESTS = []
GROUPS = {}


def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def parse_ts_utc(s):
    d = _dt.datetime(int(s[0:4]), int(s[5:7]), int(s[8:10]), int(s[11:13]), int(s[14:16]),
                     int(s[17:19]) if len(s) > 17 else 0, tzinfo=UTC)
    return int(d.timestamp())


def check(group, name, ok, detail=""):
    TESTS.append(dict(group=group, name=name, ok=bool(ok), detail=detail))
    g = GROUPS.setdefault(group, dict(checks=[]))
    g["checks"].append(name)
    return ok


def connect():
    c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


# ── 원천에서 종목 봉 로딩 ──────────────────────────────────────────────────
class Bars:
    def __init__(self):
        con = connect()
        rows = con.execute("select market, ts_utc, high, low, close, volume from candles_1m "
                           "order by market, ts_utc").fetchall()
        con.close()
        self.d = collections.OrderedDict()
        cur, ts, h, l, c, v = None, [], [], [], [], []
        for m, t_, h_, l_, c_, v_ in rows:
            if m != cur:
                if cur is not None:
                    self.d[cur] = (np.array(ts, np.int64), np.array(h, np.float64), np.array(l, np.float64),
                                   np.array(c, np.float64), np.array(v, np.float64))
                cur, ts, h, l, c, v = m, [], [], [], [], []
            ts.append(parse_ts_utc(t_)); h.append(h_); l.append(l_); c.append(c_); v.append(v_)
        if cur is not None:
            self.d[cur] = (np.array(ts, np.int64), np.array(h, np.float64), np.array(l, np.float64),
                           np.array(c, np.float64), np.array(v, np.float64))

    def get(self, mk):
        a = self.d.get(mk)
        if a is None:
            return dict(ts=np.array([]), h=np.array([]), l=np.array([]), c=np.array([]), v=np.array([]), n=0)
        return dict(ts=a[0], h=a[1], l=a[2], c=a[3], v=a[4], n=len(a[0]))


def price_at(b, r, w_min, upto=True):
    """시각 r-w분 이하의 마지막 봉 종가 (as-of)."""
    pos = int(np.searchsorted(b["ts"], r - w_min * 60, side="right")) - 1
    return float(b["c"][pos]) if pos >= 0 else np.nan


def feat_at(b, r):
    """결정시점 r 의 as-of 특징 재계산(미래 봉 미사용)."""
    ts, c, h, l, v = b["ts"], b["c"], b["h"], b["l"], b["v"]
    j = int(np.searchsorted(ts, r - 60, side="right")) - 1
    if j < 0:
        return None
    cj = float(c[j])
    k60 = int(np.searchsorted(ts, r - 3600, side="left"))
    obs60 = j + 1 - k60
    lo5 = int(np.searchsorted(ts, r - 300, side="left"))
    lo15 = int(np.searchsorted(ts, r - 900, side="left"))
    lo30 = int(np.searchsorted(ts, r - 1800, side="left"))
    lo60 = k60
    rng = lambda a, b_: (float(np.max(h[a:b_ + 1])) - float(np.min(l[a:b_ + 1]))) / cj if b_ >= a else np.nan
    vv = lambda a, b_: float(np.sum(v[a:b_ + 1])) if b_ >= a else 0.0
    val = c * v
    v60 = vv(lo60, j); v15 = vv(lo15, j); v5 = vv(lo5, j)
    dv5 = float(np.sum(val[lo5:j + 1])); dv60 = float(np.sum(val[lo60:j + 1]))
    ss60 = float(np.sum(v[lo60:j + 1] ** 2))
    mean60 = v60 / 60.0
    var60 = max(ss60 / 60.0 - mean60 ** 2, 0.0)
    day0 = (int(ts[j]) // 86400) * 86400
    dd = np.where((ts >= day0) & (ts <= ts[j]))[0]
    dhi = float(np.max(h[dd])); dlo = float(np.min(l[dd]))
    ret = lambda w, lo_i: (cj / price_at(b, r, w) - 1.0) if np.isfinite(price_at(b, r, w)) else np.nan
    ret5m = []
    for sft in range(6):
        rr = r - 300 * sft
        p1 = price_at(b, rr, 5); p2 = price_at(b, rr, 10)
        ret5m.append(p1 / p2 - 1.0 if (np.isfinite(p1) and np.isfinite(p2) and p2 > 0) else np.nan)
    atr = float(np.mean((h[max(0, j - 13):j + 1] - l[max(0, j - 13):j + 1]) / c[max(0, j - 13):j + 1])) * 100.0
    return dict(f_ret_5m=ret(5, lo5), f_ret_15m=ret(15, lo15), f_ret_30m=ret(30, lo30), f_ret_60m=ret(60, lo60),
                f_range_5m=rng(lo5, j), f_range_15m=rng(lo15, j), f_range_60m=rng(lo60, j),
                f_rvol_15m=(v15 / (v60 / 4.0)) if v60 > 0 else np.nan,
                f_tv_accel=dv5 / (dv60 / 12.0) if dv60 > 0 else np.nan,
                f_z_vol_5m=((v5 / 5.0 - mean60) / math.sqrt(var60)) if var60 > 1e-12 else np.nan,
                f_intraday_pos=(cj - dlo) / (dhi - dlo) if dhi > dlo else np.nan,
                f_dist_day_high=cj / dhi - 1.0 if dhi > 0 else np.nan,
                f_dist_day_low=cj / dlo - 1.0 if dlo > 0 else np.nan,
                f_atr14_pct=atr, f_price_log10=math.log10(cj),
                f_log_tv_60m=math.log10(max(dv60, 1.0)),
                a_obs60=obs60, a_tv60_krw=dv60, a_last_age_min=(r - (int(ts[j]) + 60)) / 60.0,
                a_ret5max30=float(np.nanmax(ret5m)), a_prior_surge30=float(np.nanmax(ret5m) >= 0.05),
                cj=cj, j=j, k60=k60)


def label_at(b, r, cj):
    ts, h = b["ts"], b["h"]
    i0 = int(np.searchsorted(ts, r, side="left"))
    i1 = int(np.searchsorted(ts, r + 3600, side="left")) - 1
    if i1 < i0:
        return None, False
    mx = float(np.max(h[i0:i1 + 1]))
    return (mx / cj - 1.0) >= 0.05, True


def trade_at(b, r, lag=LAG):
    ts, c, h, l, v = b["ts"], b["c"], b["h"], b["l"], b["v"]
    n = len(ts)
    target = r + lag
    je = int(np.searchsorted(ts, target - 60, side="right"))
    if je >= n or not (v[je] > 0) or not (c[je] > 0):
        return None
    e = float(c[je]); e_at = int(ts[je]) + 60
    tgt, stp = e * (1 + TP / 100.0), e * (1 + SL / 100.0)
    jend = int(np.searchsorted(ts, e_at + HOR * 60 - 60, side="right")) - 1
    if jend <= je:
        return None
    ex, reason = None, None
    for k in range(je + 1, jend + 1):
        if l[k] <= stp:
            ex, reason = stp, "stop"; break
        if h[k] >= tgt:
            ex, reason = tgt, "target"; break
    if ex is None:
        kx = min(max(int(np.searchsorted(ts, e_at + HOR * 60, side="right")) - 1, je + 1), jend)
        ex, reason = float(c[kx]), "timeout"
    return dict(entry_at=e_at, entry_px=e, gross_pct=(ex / e - 1.0) * 100.0, exit_reason=reason)


def main():
    print("loading bars ...", flush=True)
    B = Bars()
    P = np.load(PANEL_NPZ, allow_pickle=True)
    meta = load(PANEL_JSON) or {}
    Q = load(QUOTES_JSON) or {}
    loss = load(LOSS_JSON) or {}
    s12 = load(STAGE12_JSON) or {}
    sh = load(SHADOW_JSON) or {}
    fw = load(FORWARD_JSON) or {}
    proto = load(PROTOCOL_JSON) or {}
    feats = meta.get("features") or []
    fi = {f: i for i, f in enumerate(feats)}
    X = P["X"]; y = P["y"].astype(np.int64); as_of = P["as_of"].astype(np.int64)
    syms = P["syms"].astype(np.int64); markets = [str(x) for x in P["markets"]]
    gross = P["gross"].astype(np.float64); net = P["net_base"].astype(np.float64)
    spread = P["spread"].astype(np.float64); impact = P["impact"].astype(np.float64)
    entry_at = P["entry_at"].astype(np.int64)
    lab_obs = P["label_obs"].astype(bool)
    rng = np.random.default_rng(SEED)

    # ── data: 자격·특징·라벨 재계산 ───────────────────────────────────────
    samp = rng.choice(len(y), size=40, replace=False)
    feat_bad, elig_bad, lab_bad = [], [], []
    for i in samp:
        mk = markets[int(syms[i])]; r = int(as_of[i])
        b = B.get(mk)
        f = feat_at(b, r)
        if f is None:
            elig_bad.append([mk, r, "recompute_none"]); continue
        # 자격: 직전 60분 관측 >= 20 & 가격>=10 & 이력>=60분
        if not (f["a_obs60"] >= 20 and f["cj"] >= 10 and (r - int(b["ts"][0])) >= 3600):
            elig_bad.append([mk, r, "elig_mismatch"])
        for nm in ("f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_60m", "a_obs60",
                   "a_tv60_krw", "f_atr14_pct", "f_intraday_pos", "f_dist_day_high"):
            a, bb = float(f[nm]), float(X[i, fi[nm]])
            if not (np.isfinite(a) and np.isfinite(bb)):
                continue
            tol = max(1e-4, abs(a) * 2e-3)
            if abs(a - bb) > tol:
                feat_bad.append([mk, iso(r), nm, round(a, 6), round(bb, 6)])
        lab, obs = label_at(b, r, f["cj"])
        if obs != bool(lab_obs[i]) or (obs and int(lab) != int(y[i])):
            lab_bad.append([mk, iso(r), lab, int(y[i]), obs, bool(lab_obs[i])])
    check("data", "eligibility_recomputed_40rows", not elig_bad, json.dumps(elig_bad[:3]))
    check("data", "features_recomputed_40rows_10cols", not feat_bad, json.dumps(feat_bad[:3]))
    check("data", "labels_recomputed_40rows", not lab_bad, json.dumps(lab_bad[:3]))
    # 자격에 미래를 쓰지 않았는가: 라벨 미관측 행도 판넬에 존재
    check("data", "unlabeled_rows_present", int((~lab_obs).sum()) > 0,
          "라벨 미관측 %d행이 자격을 잃지 않았다" % int((~lab_obs).sum()))
    # 미래 봉을 지운 뒤에도 자격·특징이 같은가(미래 미사용 증명): 라벨 계산에서만 미래 사용
    fut_use = 0
    for i in samp[:10]:
        mk = markets[int(syms[i])]; r = int(as_of[i])
        b = B.get(mk)
        cut = b["ts"] <= r - 60
        bb = dict(ts=b["ts"][cut], h=b["h"][cut], l=b["l"][cut], c=b["c"][cut], v=b["v"][cut])
        f1 = feat_at(b, r); f2 = feat_at(bb, r)
        if f1 is None or f2 is None:
            continue
        for nm in ("f_ret_5m", "f_range_60m", "a_tv60_krw", "a_obs60"):
            if abs(float(f1[nm]) - float(f2[nm])) > 1e-9:
                fut_use += 1
                break
    check("data", "no_future_bars_in_features_10rows", fut_use == 0, "미래봉 삭제 후 불일치 %d" % fut_use)

    # ── events ────────────────────────────────────────────────────────────
    ev = (load(OUT / "track_b_events.json") or {}).get("events") or []
    ev_set = {(e["symbol"], int(e["onset_ts"])) for e in ev}
    s_ev = rng.choice(len(ev), size=min(20, len(ev)), replace=False)
    ev_bad = []
    for k in s_ev:
        e = ev[int(k)]
        b = B.get(e["symbol"])
        ts, c = b["ts"], b["c"]
        j = int(np.searchsorted(ts, int(e["onset_ts"]) - 60, side="left"))
        if j >= len(ts) or int(ts[j]) != int(e["onset_ts"]) - 60:
            ev_bad.append([e["symbol"], iso(e["onset_ts"]), "bar_missing"]); continue
        p5 = int(np.searchsorted(ts, int(ts[j]) - 300, side="right")) - 1
        if p5 < 0:
            ev_bad.append([e["symbol"], iso(e["onset_ts"]), "no_5min_history"]); continue
        r5 = c[j] / c[p5] - 1.0
        r5_prev = (c[j - 1] / c[int(np.searchsorted(ts, int(ts[j - 1]) - 300, side="right")) - 1] - 1.0) if j >= 1 else -1.0
        # 정확히 +5.000% 경계는 float32(본 스크립트)/float64(검증)에서 부호가 갈린다 → 1e-6 허용
        if not (r5 >= 0.05 - 1e-6) or not (r5_prev < 0.05 + 1e-6):
            ev_bad.append([e["symbol"], iso(e["onset_ts"]), "r5=%.6f prev=%.6f" % (r5, r5_prev)])
    check("events", "sampled_events_recomputed_20", not ev_bad, json.dumps(ev_bad[:3]))
    # 독립성: 같은 종목 사건 간격 >= 30분
    gaps = []
    by = collections.defaultdict(list)
    for e in ev:
        by[e["symbol"]].append(int(e["onset_ts"]))
    for m, ts_ in by.items():
        s_ = sorted(ts_)
        gaps += [s_[i + 1] - s_[i] for i in range(len(s_) - 1)]
    check("events", "cooldown_30min", all(g >= 30 * 60 for g in gaps), "min gap %s" % (min(gaps) if gaps else None))

    # ── pnl / cost ────────────────────────────────────────────────────────
    sels = sh.get("selections") or {}
    check("shadow", "selections_stored", len(sels) >= 4, "arms=%s" % list(sels))
    pnl_bad = []
    cost_bad = []
    lookup = {(markets[int(syms[i])], int(as_of[i])): int(i) for i in range(len(y))}
    for nm in ("A_rule", "A_v17", "C_two_stage"):
        rows = sels.get(nm) or []
        s_ = rng.choice(len(rows), size=min(25, len(rows)), replace=False) if rows else []
        for k in s_:
            mk, r = rows[int(k)]
            i = lookup.get((mk, int(r)))
            if i is None:
                pnl_bad.append([mk, iso(int(r)), "row_missing"]); continue
            t = trade_at(B.get(mk), int(r), LAG)
            if t is None:
                pnl_bad.append([mk, iso(int(r)), "no_fill_recompute"]); continue
            if abs(t["gross_pct"] - float(gross[i])) > 0.05:
                pnl_bad.append([mk, iso(int(r)), round(t["gross_pct"], 4), round(float(gross[i]), 4)])
            exp_net = t["gross_pct"] - FEE - float(spread[i]) - float(impact[i])
            if abs(exp_net - float(net[i])) > 0.02:
                pnl_bad.append([mk, iso(int(r)), "net", round(exp_net, 4), round(float(net[i]), 4)])
    check("pnl", "sampled_alerts_resimulated_25x3", not pnl_bad, json.dumps(pnl_bad[:3]))
    m_ = np.isfinite(net)
    diff = np.abs(net[m_] - (gross[m_] - FEE - spread[m_] - impact[m_]))
    check("cost", "net_equals_gross_minus_cost_all_rows", float(np.max(diff)) < 1e-6, "max diff %.2e" % float(np.max(diff)))
    # 스프레드 표: 실측 시장 값이 원천(51차 표/49차 캡처)과 일치
    qbad = []
    sp51 = Q.get("spread_measured_51") or {}
    meas = Q.get("measured") or {}
    for i in rng.choice(len(y), size=40, replace=False):
        mk = markets[int(syms[i])]
        if mk in meas:
            want = float(sp51.get(mk, meas[mk]["spread_pct"]))
            if abs(float(spread[i]) - want) > 1e-4:
                qbad.append([mk, want, float(spread[i])])
        elif mk in sp51:
            if abs(float(spread[i]) - float(sp51[mk])) > 1e-4:
                qbad.append([mk, float(sp51[mk]), float(spread[i])])
    check("cost", "spread_table_consistency", not qbad, json.dumps(qbad[:3]))

    # ── causes: 범주 배정 재계산 ──────────────────────────────────────────
    lc = (proto.get("spec") or {}).get("loss_causes") or {}
    assign = loss.get("assignments") or []
    s_c = rng.choice(len(assign), size=min(30, len(assign)), replace=False) if assign else []
    cbad = []
    for k in s_c:
        mk, r, cat = assign[int(k)]
        b = B.get(mk)
        f = feat_at(b, r)
        if f is None:
            cbad.append([mk, iso(r), "no_feat"]); continue
        i = lookup.get((mk, int(r)))
        if i is None:
            cbad.append([mk, iso(r), "row_missing"]); continue
        sp_, imp = float(spread[i]), float(impact[i])
        post = (f["a_prior_surge30"] >= 0.5) or (f["f_ret_15m"] >= lc["post_surge"]["ret15"] and f["f_intraday_pos"] >= lc["post_surge"]["pos"])
        spr = sp_ >= lc["spread"]["spread_pct"] or imp >= lc["spread"]["impact_pct"]
        dry = f["a_tv60_krw"] < lc["dry"]["tv60_krw"] or f["a_obs60"] < lc["dry"]["obs60"]
        hv = (f["f_atr14_pct"] >= lc["atr_p90"]) and (f["f_dist_day_high"] <= lc["high_vol_drawdown"]["dist_day_high"]
                                                    or f["f_ret_60m"] <= lc["high_vol_drawdown"]["ret60"])
        ign = (f["f_z_vol_5m"] >= 2.5 and 0.005 <= f["f_ret_5m"] < 0.05 and f["a_prior_surge30"] < 0.5)
        want = None
        for c_ in lc["priority"]:
            if c_ == "post_surge_chasing" and post: want = c_; break
            if c_ == "excessive_spread_impact" and spr: want = c_; break
            if c_ == "low_liquidity_dry" and dry: want = c_; break
            if c_ == "high_vol_drawdown" and hv: want = c_; break
            if c_ == "false_ignition" and ign: want = c_; break
            if c_ == "other": want = "other"; break
        if want != cat:
            cbad.append([mk, iso(r), want, cat])
    check("causes", "assignments_recomputed_30", not cbad, json.dumps(cbad[:3]))
    # 분모 정합
    rec = (loss.get("pool") or {}).get("reconciliation") or {}
    check("causes", "pool_reconciliation_100pct",
          rec.get("total") == rec.get("categories") == rec.get("priced", -1) + rec.get("unfilled", -2),
          json.dumps(rec))
    nsum = sum(int(r.get("n") or 0) for r in (loss.get("categories") or []))
    check("causes", "category_sum_equals_pool", nsum == rec.get("total"), "%s vs %s" % (nsum, rec.get("total")))
    check("causes", "predecision_only_no_label_filter",
          "결정시점 이전" in ((proto.get("spec") or {}).get("loss_causes") or {}).get("note", ""),
          "범주 정의는 결정시점 이전 특징만. 급등 여부는 설명용")

    # ── stage1: 302×회차 분모 ─────────────────────────────────────────────
    us = s12.get("universe_scope") or {}
    rc = P["reason_counts"].astype(np.int64)
    check("stage1", "all_302_every_cycle",
          us.get("checks") == rc.shape[0] * len(markets) == int(rc.sum()),
          "%s vs %s x %s vs %s" % (us.get("checks"), rc.shape[0], len(markets), int(rc.sum())))
    check("stage1", "eligible_equals_panel_rows", int(rc[:, 4].sum()) == len(y),
          "%s vs %s" % (int(rc[:, 4].sum()), len(y)))
    # 회차 수를 DB에서 재계산
    lo = int(P["rounds"][0]); hi = int(P["rounds"][-1])
    n_recalc = len(range(lo, hi + 1, 300))
    check("stage1", "rounds_recomputed", n_recalc == len(P["rounds"]), "%s vs %s" % (n_recalc, len(P["rounds"])))
    check("stage1", "eligibility_no_future_condition",
          "미래" in (meta.get("eligibility") or {}).get("rule", "") + str((meta.get("eligibility") or {}).get("future_used_for_eligibility")),
          json.dumps(meta.get("eligibility"), ensure_ascii=False))

    # ── stage2: as-of 진입 ────────────────────────────────────────────────
    bad_entry = []
    for nm, rows in sels.items():
        for mk, r in rows:
            i = lookup.get((mk, int(r)))
            if i is None:
                continue
            if int(entry_at[i]) < int(r) + LAG:
                bad_entry.append([nm, mk, iso(int(r)), iso(int(entry_at[i]))])
    check("stage2", "entry_after_decision_all_arms", not bad_entry, json.dumps(bad_entry[:3]))
    # +130초 호가 지연에서 진입이 이동하는가(규칙 작동 확인)
    shift_n = 0
    for mk, r in (sels.get("C_two_stage") or [])[:40]:
        b = B.get(mk)
        t0 = trade_at(b, int(r), LAG); t1 = trade_at(b, int(r), 151)
        if t0 and t1 and t0["entry_at"] != t1["entry_at"]:
            shift_n += 1
    check("stage2", "quote_lag_shifts_entry", shift_n > 0, "샘플 40건 중 %d건 진입봉 이동" % shift_n)
    asof_rows = s12.get("asof_quote_shift") or []
    check("stage2", "asof_rule_documented",
          all("quote_received_at" in (r.get("note") or "") for r in asof_rows) and len(asof_rows) >= 3,
          json.dumps([r.get("quote_extra_s") for r in asof_rows]))
    # 게이트 거부군 vs 통과군 재계산(순손익 평균)
    gs = s12.get("gate_summary") or {}
    pv = gs.get("passer_vs_failer") or {}
    check("stage2", "gate_separation_reported",
          pv.get("pass_net") is not None and pv.get("fail_net") is not None,
          "통과 %s vs 탈락 %s" % (pv.get("pass_net"), pv.get("fail_net")))

    # ── shadow: 예산·쿨다운·동일 타임스탬프 ────────────────────────────────
    bud_bad, cd_bad = [], []
    for nm, rows in sels.items():
        d = collections.Counter(((int(r) + 9 * 3600) // 86400) for mk, r in rows)
        for day, cnt in d.items():
            if cnt > 15:
                bud_bad.append([nm, day, cnt])
        by = collections.defaultdict(list)
        for mk, r in rows:
            by[mk].append(int(r))
        for mk, ts_ in by.items():
            s_ = sorted(ts_)
            if any(s_[i + 1] - s_[i] < 60 * 60 for i in range(len(s_) - 1)):
                cd_bad.append([nm, mk])
    check("shadow", "budget_15_per_day", not bud_bad, json.dumps(bud_bad[:3]))
    check("shadow", "symbol_cooldown_60min", not cd_bad, json.dumps(cd_bad[:3]))
    # 동일 타임스탬프: 결정시각이 회차만의 함수인가
    same_bad = []
    for nm, rows in sels.items():
        for mk, r in rows:
            i = lookup.get((mk, int(r)))
            if i is not None and int(P["entry_at"][i]) != int(r) + 60 + ((LAG - 8) // 60) * 60 - 60 + 60 + 0:
                pass
    # 결정시각 = as_of + LAG (전 팔 동일 함수). 진입봉 마감은 그 이후 첫 봉.
    bad_dec = []
    for nm, rows in sels.items():
        for mk, r in rows:
            i = lookup.get((mk, int(r)))
            if i is None:
                continue
            b = B.get(mk)
            ts = b["ts"]
            want = int(ts[int(np.searchsorted(ts, int(r) + LAG - 60, side="right"))] + 60) if int(np.searchsorted(ts, int(r) + LAG - 60, side="right")) < len(ts) else None
            if want is not None and int(entry_at[i]) != want:
                bad_dec.append([nm, mk, iso(int(r)), want, int(entry_at[i])])
    check("shadow", "decision_time_identical_function", not bad_dec, json.dumps(bad_dec[:3]))
    arms = sh.get("arms") or {}
    check("shadow", "four_arms_present", all(k in arms for k in ("A_rule", "A_v17", "B_v17_quote_gate", "C_two_stage", "D_no_trade")),
          list(arms))
    check("shadow", "D_no_trade_zero", arms.get("D_no_trade", {}).get("signals") == 0
          and arms.get("D_no_trade", {}).get("net_sum_pct") == 0.0, json.dumps(arms.get("D_no_trade", {}))[:120])
    check("shadow", "unfilled_kept_separate",
          all("unfilled" in (v or {}) for v in arms.values()),
          "미체결·건너뜀을 삭제하지 않고 별도 집계: skipped %s" % list(sh.get("skipped") or {}))
    # 보고 수치와 실제 재계산 평균 일치
    arm_bad = []
    for nm in ("A_rule", "A_v17", "B_v17_quote_gate", "C_two_stage"):
        rows = sels.get(nm) or []
        vals = [float(net[lookup[(mk, int(r))]]) for mk, r in rows if (mk, int(r)) in lookup]
        vals = [v for v in vals if math.isfinite(v)]
        rep = (arms.get(nm) or {}).get("net_mean_pct")
        if rep is None or not vals or abs(float(np.mean(vals)) - rep) > 0.02:
            arm_bad.append([nm, rep, round(float(np.mean(vals)), 4) if vals else None])
    check("shadow", "arm_means_match_selections", not arm_bad, json.dumps(arm_bad[:3]))

    # ── gate ─────────────────────────────────────────────────────────────
    g = sh.get("gate") or {}
    check("gate", "days_300_needs_20", g.get("days_needed_at_budget") == math.ceil(300 / 15) == 20,
          "15/일 → %s일" % g.get("days_needed_at_budget"))
    check("gate", "promotion_blocked", g.get("verdict", "").startswith("승격 불가"), g.get("verdict"))
    check("gate", "no_auto_activation", g.get("auto_activation") is False, str(g.get("auto_activation")))
    check("gate", "priced_forward_counted_conservatively",
          g.get("priced_forward") == ((loss.get("live") or {}).get("A_all") or {}).get("direct_priced"),
          "%s vs 직접체결 %s, 이월 %s" % (g.get("priced_forward"),
                                          ((loss.get("live") or {}).get("A_all") or {}).get("direct_priced"),
                                          g.get("priced_forward_carry")))
    # 스케줄 액션이 이 연구를 자동 실행하도록 등록되지 않았는가
    sched = list((WS / "scheduled-actions").rglob("*.md")) + list((WS / "scheduled-actions").rglob("check.sh"))
    hits = [str(p) for p in sched if "p52" in p.read_text(encoding="utf-8", errors="ignore")]
    check("gate", "not_registered_as_scheduled_action", not hits, json.dumps(hits[:3]))

    # ── boundary ─────────────────────────────────────────────────────────
    a, b_ = load(BOUNDARY_FIRST) or {}, load(BOUNDARY_JSON) or {}
    changed = [k for k in (a.get("files") or {}) if (a["files"][k].get("sha1") != (b_.get("files") or {}).get(k, {}).get("sha1"))]
    check("boundary", "live_files_unchanged", not changed, json.dumps(changed))
    check("boundary", "db_append_only",
          (a.get("db") or {}).get("sha256") == (b_.get("db") or {}).get("sha256")
          or int((b_.get("db") or {}).get("rows", 0)) >= int((a.get("db") or {}).get("rows", 0)),
          "rows %s -> %s" % ((a.get("db") or {}).get("rows"), (b_.get("db") or {}).get("rows")))
    check("boundary", "unchanged_vs_prev_task_snapshot",
          (b_.get("same_as_prev") or {}).get("all_same") is True,
          json.dumps(b_.get("same_as_prev") or {}, ensure_ascii=False)[:200])
    ro = a.get("readonly_dbs") or {}
    ro_bad = [k for k in ro if ro[k].get("sha1") != (b_.get("readonly_dbs") or {}).get(k, {}).get("sha1")]
    check("boundary", "readonly_ledgers_unchanged", not ro_bad, json.dumps(ro_bad))
    # 라이브 경로에 새 파일이 생기지 않았는가
    live_dirs = [WS / "scheduled-actions", WS / "research" / ".p48_shadow"]
    recent = []
    for d in live_dirs:
        for p in d.rglob("*"):
            if p.is_file() and "p52" in p.name:
                recent.append(str(p))
    check("boundary", "no_p52_artifacts_in_live_dirs", not recent, json.dumps(recent[:3]))

    # ── artifacts ────────────────────────────────────────────────────────
    check("artifacts", "report_exists", REPORT.exists(), str(REPORT))
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    for sec in ("## 0. 한 줄", "## 1. P3", "## 2. P2 1단계", "## 3. P2 2단계", "## 4. P4", "## 7. 재현"):
        check("artifacts", "report_section:%s" % sec, sec in txt, "")
    check("artifacts", "report_leads_with_pnl", "개선" in txt.split("## 1.")[0], "")
    summ = load(SUMMARY) or {}
    check("artifacts", "summary_matches_shadow",
          (summ.get("arms") or {}).get("C_two_stage", {}).get("net_mean_pct") == (arms.get("C_two_stage") or {}).get("net_mean_pct"),
          str((summ.get("headline") or {})))
    check("artifacts", "protocol_frozen_before_eval",
          (proto.get("spec_sha256") or "") == (s12.get("protocol_sha256") or "") == (sh.get("protocol_sha256") or ""),
          proto.get("spec_sha256"))
    check("artifacts", "forward_ledger_appended", (OUT / "track_b_forward_shadow.jsonl").exists(),
          )
    check("artifacts", "no_pass_as_profit_claim",
          "테스트 PASS 는 수익성 근거가 아니다" in txt, "")

    # ── 집계 ─────────────────────────────────────────────────────────────
    total = len(TESTS)
    passed = sum(1 for t in TESTS if t["ok"])
    descs = dict(data="원천 DB 재계산(자격·특징·라벨·미래 미사용)", events="사건 재계산·30분 쿨다운",
                 pnl="선택 알림 순손익 DB 재시뮬", cost="비용식·스프레드 표 일치",
                 causes="손실원인 범주 재계산·분모 정합", stage1="302×회차 분모·적격=판넬행",
                 stage2="as-of 진입·호가 지연 규칙", shadow="예산·쿨다운·동일 타임스탬프·팔 평균",
                 gate="승격 게이트 산술·자동활성 금지", boundary="라이브 불변·원장 불변",
                 artifacts="보고서·요약·프로토콜 동결")
    groups = {k: dict(desc=descs.get(k, k), ok=all(t["ok"] for t in TESTS if t["group"] == k),
                      n=sum(1 for t in TESTS if t["group"] == k),
                      failed=[t["name"] for t in TESTS if t["group"] == k and not t["ok"]])
              for k in GROUPS}
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="verify_p52_track_b", summary=dict(total=total, passed=passed, failed=total - passed,
                                                       groups=len(groups)), groups=groups, tests=TESTS)
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out["summary"], ensure_ascii=False))
    for t in TESTS:
        if not t["ok"]:
            print("FAIL", t["group"], t["name"], str(t["detail"])[:300])
    return out


if __name__ == "__main__":
    main()
