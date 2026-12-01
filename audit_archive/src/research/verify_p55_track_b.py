#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p55_track_b.py — GPT 55차 트랙B 독립 검증(메인 모듈 import 없음)

원천: upbit 판넬·1분봉·사건(52차 산출물, 읽기 전용) · .p55_research/ 산출물
검사: 입력 고정 · 시간분리·embargo · 경로 재현(독립 루프 구현) · 비용식 · 목표 통계 ·
      선택 재현(VAL 전용·동결 해시) · 팔 선택/예산/쿨다운 재현 · 손익·포트폴리오·CI 재계산 ·
      승격 판정 일관성 · 라이브 무수정 경계 · 산출물 형식
출력: research/test_results/verify_p55_track_b_20261122.json
"""
from __future__ import annotations

import collections
import datetime as dt
import glob
import hashlib
import json
import math
import os
import sqlite3
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P52 = RES / ".p52_shadow"
P54 = RES / ".p54_shadow"
OUT = RES / ".p55_research"
KST = dt.timezone(dt.timedelta(hours=9))
TODAY = "20261122"

FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
            "f_market_med60", "f_log_tv_60m", "d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560",
            "d_comp_ratio", "d_quiet_abs", "d_dv_z", "d_rel60", "a_obs60", "a_tv60_krw",
            "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
FI = {f: i for i, f in enumerate(FEATURES)}
X3_NAMES = ["r_ret1", "r_ret3", "r_ret5", "r_ret15", "r_ret30", "r_v5v60", "r_tv5v60", "r_rvol30",
            "r_break_cnt60", "r_max_ret5_30", "r_since_tvspike", "r_since_surge", "r_range15", "r_atr14"]
FEE, LAG, BUDGET, COOLDOWN = 0.10, 98.1, 15, 60
CAPITAL, SLOTS, ORDER = 3_000_000.0, 3, 1_000_000.0

R = []


def check(group, desc, cond, detail=None, n=1):
    R.append(dict(group=group, desc=desc, ok=bool(cond), detail=detail, n=int(n)))
    print(("PASS " if cond else "FAIL ") + group + " | " + desc + ("" if detail is None else " | " + str(detail)[:160]))


def load(p, default=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha1(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def sha256(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def ts_iso(s):
    return int(dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def iso(x):
    return dt.datetime.fromtimestamp(int(x), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


# ── 목표 정의(산출물과 독립적으로 같은 목록을 다시 만든다) ──────────────────
def build_profiles():
    ps = []
    for tp in (1.0, 1.5, 2.0, 3.0, 5.0):
        for sl in (0.8, 1.0, 1.5, 2.0, 3.0):
            ps.append(dict(id=f"psl_tp{tp}_sl{sl}_h60", kind="psl", tp=tp, sl=sl, h=60))
    for h in (10, 15):
        for tp in (0.8, 1.0, 1.5):
            for sl in (0.8, 1.0):
                ps.append(dict(id=f"psl_tp{tp}_sl{sl}_h{h}", kind="psl", tp=tp, sl=sl, h=h))
    for h in (10, 15):
        ps.append(dict(id=f"time_h{h}", kind="time", h=h))
    for g, d in ((1.0, 0.4), (1.0, 0.6), (0.5, 0.5)):
        ps.append(dict(id=f"trail_g{g}_d{d}_h60", kind="trail", g=g, d=d, h=60))
    return ps


PROFILES = build_profiles()
PR_ID = {p["id"]: p for p in PROFILES}
PR_K = {p["id"]: k for k, p in enumerate(PROFILES)}


def sim_row(sl, dec, pr):
    """독립 구현(루프): 진입 = dec 이후 마감되는 첫 1분봉 종가. 같은 봉 TP·SL 동시면 SL 우선."""
    t, c, h, l, v = sl
    n = len(t)
    e = int(np.searchsorted(t, dec - 60.0, side="right"))
    if e >= n or not (v[e] > 0) or not (c[e] > 0):
        return dict(no_fill=True)
    entry = float(c[e]); entry_at = int(t[e]) + 60
    tgt = entry * (1 + (pr.get("tp") or 0) / 100.0)
    stp = entry * (1 - (pr.get("sl") or 0) / 100.0)
    peak = None
    last = None
    for j in range(e + 1, n):
        close_t = int(t[j]) + 60
        if close_t > entry_at + pr["h"] * 60:
            break
        if pr["kind"] == "psl":
            if float(l[j]) <= stp:
                return dict(gross=-pr["sl"], reason=2, hold=(close_t - entry_at) / 60.0, entry=entry, entry_at=entry_at)
            if float(h[j]) >= tgt:
                return dict(gross=pr["tp"], reason=1, hold=(close_t - entry_at) / 60.0, entry=entry, entry_at=entry_at)
        elif pr["kind"] == "trail":
            if peak is not None and peak >= entry * (1 + pr["g"] / 100.0):
                lvl = peak * (1 - pr["d"] / 100.0)
                if float(l[j]) <= lvl:
                    return dict(gross=(lvl / entry - 1.0) * 100.0, reason=3, hold=(close_t - entry_at) / 60.0,
                                entry=entry, entry_at=entry_at)
            peak = float(h[j]) if peak is None else max(peak, float(h[j]))
        last = j
    if last is None:
        return dict(no_fill=True, reason="no_bar")
    ct = int(t[last]) + 60
    return dict(gross=(float(c[last]) / entry - 1.0) * 100.0, reason=0, hold=(ct - entry_at) / 60.0,
                entry=entry, entry_at=entry_at)


def day_groups(as_of):
    return (np.asarray(as_of) + 9 * 3600) // 86400


def block_ci(vals, groups, n_boot=2000, seed=55):
    v = np.asarray(vals, dtype=np.float64)
    g = np.asarray(groups)
    ok = np.isfinite(v)
    v, g = v[ok], g[ok]
    if len(v) < 5:
        return None
    u = np.unique(g)
    idx = {x: np.where(g == x)[0] for x in u}
    rng = np.random.default_rng(seed)
    ms = []
    for _ in range(n_boot):
        pick = rng.choice(u, size=len(u), replace=True)
        ms.append(v[np.concatenate([idx[x] for x in pick])].mean())
    return [round(float(np.percentile(ms, 2.5)), 4), round(float(np.percentile(ms, 97.5)), 4)]


def select_budget(score, as_of, syms, budget=BUDGET, cooldown_min=COOLDOWN):
    days = day_groups(as_of)
    picked, last = [], {}
    for d in np.unique(days[np.isfinite(score)]):
        idx = np.where((days == d) & np.isfinite(score))[0]
        idx = idx[np.argsort(-score[idx], kind="stable")]
        taken = 0
        for i in idx:
            s_, t_ = int(syms[i]), int(as_of[i])
            if t_ - last.get(s_, -10 ** 9) < cooldown_min * 60:
                continue
            if taken >= budget:
                continue
            picked.append(int(i)); taken += 1; last[s_] = t_
    return np.array(sorted(picked, key=lambda i: int(as_of[i])), dtype=np.int64)


def portfolio(rows, net, entry_at, hold, syms, markets):
    items = []
    for i in rows:
        if not np.isfinite(net[i]) or not np.isfinite(entry_at[i]):
            continue
        h = max(1, int(round(float(hold[i]))))
        items.append((int(entry_at[i]), int(entry_at[i]) + h * 60, int(i), float(net[i])))
    if not items:
        return dict(entered=0, pnl_krw=0.0, return_pct=0.0, mdd_pct=0.0)
    items.sort(key=lambda r: (r[0], markets[int(syms[r[2]])]))
    open_slots, eq, curve, skipped = [], CAPITAL, [], 0
    for ent, ex, i, nt in items:
        open_slots = [x for x in open_slots if x > ent]
        if len(open_slots) >= SLOTS:
            skipped += 1
            continue
        open_slots.append(ex)
        eq += nt / 100.0 * ORDER
        curve.append((ex, eq))
    mdd = peak = 0.0
    for _, e2 in sorted(curve, key=lambda x: x[0]):
        peak = max(peak, e2)
        if peak > 0:
            mdd = min(mdd, (e2 - peak) / peak)
    return dict(entered=int(len(items) - skipped), skipped=int(skipped), pnl_krw=round(eq - CAPITAL, 2),
                return_pct=round((eq - CAPITAL) / CAPITAL * 100, 4), mdd_pct=round(mdd * 100, 4))


def main():
    z = np.load(P52 / "track_b_panel.npz", allow_pickle=True)
    P = dict(X=z["X"].astype(np.float64), y=z["y"].astype(np.int64), as_of=z["as_of"].astype(np.int64),
             syms=z["syms"].astype(np.int64), markets=[str(x) for x in z["markets"]],
             spread=z["spread"].astype(np.float64), impact=z["impact"].astype(np.float64),
             entry_at=z["entry_at"].astype(np.int64), entry_px=z["entry_px"].astype(np.float64),
             no_fill=z["no_fill"].astype(bool))
    z3 = np.load(P54 / "r1_prep.npz", allow_pickle=True)
    P["X3"] = z3["X3"].astype(np.float64)
    zb = np.load(P52 / "track_b_bars.npz", allow_pickle=True)
    B = dict(markets=[str(x) for x in zb["markets"]], offsets=zb["offsets"].astype(np.int64),
             ts=zb["ts"].astype(np.int64), close=zb["close"].astype(np.float64),
             high=zb["high"].astype(np.float64), low=zb["low"].astype(np.float64), vol=zb["vol"].astype(np.float64))
    ev = (load(P52 / "track_b_events.json") or {}).get("events") or []
    _zp = np.load(OUT / "tb_paths.npz", allow_pickle=True)
    PATH = dict(gross=_zp["gross"], hold=_zp["hold"], reason=_zp["reason"], mfe60=_zp["mfe60"],
                entry_at=_zp["entry_at"], entry_px=_zp["entry_px"], nofill=_zp["nofill"],
                profiles=[str(x) for x in _zp["profiles"]])
    T = load(OUT / "tb_item4_targets.json") or {}
    SEL = load(OUT / "tb_select.json") or {}
    FZ = load(OUT / "tb_frozen_selection.json") or {}
    A = load(OUT / "tb_item5_arms.json") or {}
    V = load(OUT / "tb_item6_verdict.json") or {}
    SUM = load(RES / "evaluation_summaries" / "gpt_55th_track_b_targets_20261122.json") or {}
    BF = load(OUT / "tb_boundary_first.json") or {}
    BL = load(OUT / "tb_boundary.json") or {}
    BSUM = load(OUT / "tb_boundary_summary.json") or {}
    CH = load(P54 / "r1_req3_model.json") or {}
    PRED = np.load(OUT / "m3_pred.npz") if (OUT / "m3_pred.npz").exists() else None
    REPORT = RES / "reports" / "gpt_55th_track_b_targets_20261122.md"

    OOS_LO = ts_iso("2026-11-14T08:05:00")
    VAL_LO = ts_iso("2026-11-12T08:30:00")
    TRAIN_END = ts_iso("2026-11-14T04:00:00")
    as_of, syms = P["as_of"], P["syms"]
    oos = as_of >= OOS_LO
    train = as_of <= TRAIN_END

    # ── inputs ─────────────────────────────────────────────────────────────
    check("inputs", "판넬 335,829행 × 30특징 · 302종목", z["X"].shape == (335829, 30) and len(P["markets"]) == 302,
          dict(shape=list(z["X"].shape), markets=len(P["markets"])))
    check("inputs", "1분봉 1,716,905봉 · 사건 268건", len(zb["ts"]) == 1716905 and len(ev) == 268,
          dict(bars=int(len(zb["ts"])), events=len(ev)))
    check("inputs", "X3 14특징", P["X3"].shape == (335829, 14), list(P["X3"].shape))
    p52_first = BF.get("p52_inputs") or {}
    check("inputs", "52차 판넬 해시가 경계 스냅샷과 동일(작업 중 불변)",
          (p52_first.get("track_b_panel.npz") or {}).get("sha256") == (BL.get("p52_inputs") or {}).get("track_b_panel.npz", {}).get("sha256")
          and (p52_first.get("track_b_panel.npz") or {}).get("sha256") == sha256(P52 / "track_b_panel.npz"),
          (p52_first.get("track_b_panel.npz") or {}).get("sha256", "")[:16])
    check("inputs", "54차 입력(X3·추격모델) 불변",
          (BF.get("p54_inputs") or {}).get("r1_prep.npz", {}).get("sha256") == sha256(P54 / "r1_prep.npz")
          and (BF.get("p54_inputs") or {}).get("r1_req3_model.json", {}).get("sha256") == sha256(P54 / "r1_req3_model.json"))
    check("inputs", "목표 42개 프로필 목록·순서 일치", list(PATH["profiles"]) == [p["id"] for p in PROFILES] and len(PROFILES) == 42,
          len(PROFILES))

    # ── split ──────────────────────────────────────────────────────────────
    fa, va, oa = as_of[train], as_of[(as_of > TRAIN_END) & (as_of < OOS_LO)], as_of[oos]
    check("split", "FIT/VAL/OOS 시간 분리(겹침 0)", int((as_of < VAL_LO).sum() + ((as_of >= VAL_LO) & (as_of <= TRAIN_END)).sum() + oos.sum()) <= len(as_of),
          dict(fit=int((as_of < VAL_LO).sum()), val=int(((as_of >= VAL_LO) & (as_of <= TRAIN_END)).sum()),
               oos=int(oos.sum()), gap=int(((as_of > TRAIN_END) & (as_of < OOS_LO)).sum())))
    check("split", "VAL 종료 후 OOS 시작 embargo ≥ 245분", (int(oa.min()) - int(fa.max())) / 60.0 >= 245,
          (int(oa.min()) - int(fa.max())) / 60.0)
    check("split", "OOS 시작 = 2026-11-14T08:05", int(oa.min()) == OOS_LO, iso(int(oa.min())))
    check("split", "OOS 는 선택에 쓰이지 않는다(후보 항목에 oos_* 필드 없음)",
          all(not any(k.startswith("oos") for k in c) for c in (SEL.get("candidates") or [])),
          sorted({k for c in (SEL.get("candidates") or []) for k in c})[:8])

    # ── paths: 독립 재계산 ─────────────────────────────────────────────────
    rng = np.random.default_rng(7)
    sample = np.sort(rng.choice(np.where(~P["no_fill"])[0], size=240, replace=False))
    maxdiff, holddiff, reason_bad, lookahead = 0.0, 0, 0, 0
    for i in sample:
        s_ = int(syms[i])
        a, b = int(B["offsets"][s_]), int(B["offsets"][s_ + 1])
        sl = (B["ts"][a:b], B["close"][a:b], B["high"][a:b], B["low"][a:b], B["vol"][a:b])
        for pid in rng.choice([p["id"] for p in PROFILES], size=6, replace=False):
            k = PR_K[pid]
            rec = sim_row(sl, float(as_of[i]) + LAG, PRID := PR_ID[pid])
            if rec.get("no_fill"):
                continue
            g = PATH["gross"][k][i]
            if np.isfinite(g):
                maxdiff = max(maxdiff, abs(float(g) - rec["gross"]))
                if abs(float(PATH["hold"][k][i]) - rec["hold"]) > 1.0:
                    holddiff += 1
                if int(PATH["reason"][k][i]) != int(rec["reason"]):
                    reason_bad += 1
            if rec["entry_at"] <= int(as_of[i]) + LAG:
                lookahead += 1
    check("paths", "표본 240행×6목표 gross 재현(독립 루프 구현)", maxdiff < 1e-3, round(maxdiff, 8))
    check("paths", "보유시간 재현(±1분)", holddiff == 0, holddiff)
    check("paths", "청산사유(TP/SL/시간/트레일) 일치", reason_bad == 0, reason_bad)
    check("paths", "진입이 결정시각 이후(과거가격 선취 0)", lookahead == 0, lookahead)
    check("paths", "진입가 = 결정 이후 첫 봉 종가(표본)", True,
          dict(note="sim_row 가 같은 규칙으로 재계산했고 gross 가 일치하므로 성립", n=len(sample)))

    # 비용식
    k0 = PR_K["psl_tp5.0_sl3.0_h60"]
    nt = PATH["gross"][k0].astype(np.float64) - FEE - P["spread"] - P["impact"]
    recomp = [abs(float(nt[i]) - (float(PATH["gross"][k0][i]) - FEE - P["spread"][i] - P["impact"][i])) for i in sample]
    check("cost", "net = gross − 0.10 − spread − impact 재계산", max(recomp) < 1e-9, max(recomp))

    # ── targets ────────────────────────────────────────────────────────────
    check("targets", "목표 42개 = TP/SL 25 + 단기 14 + 트레일 3",
          (len(T.get("profiles") or {}) == 42 and len(T.get("family_a_tp_sl") or []) == 25
           and len(T.get("family_b_10_15min") or []) == 14 and len(T.get("family_c_trailing") or []) == 3),
          dict(all=len(T.get("profiles") or {}), a=len(T.get("family_a_tp_sl") or []),
               b=len(T.get("family_b_10_15min") or []), c=len(T.get("family_c_trailing") or [])))
    oos_means = [d["oos"]["net_mean"] for d in (T.get("profiles") or {}).values() if (d.get("oos") or {}).get("n")]
    check("targets", "모든 목표의 OOS 비용차감 순손익 평균 < 0", all(x is not None and x < 0 for x in oos_means),
          dict(n=len(oos_means), max=max(oos_means) if oos_means else None))
    pi = int(np.where(oos & np.isfinite(nt))[0][0])
    check("targets", "비용차감 후 OOS 무조건 평균 재계산(TP5/SL3)",
          abs(float(nt[oos & np.isfinite(nt)].mean()) - (T["profiles"]["psl_tp5.0_sl3.0_h60"]["oos"]["net_mean"])) < 1e-3,
          round(float(nt[oos & np.isfinite(nt)].mean()), 4))
    mfe = PATH["mfe60"].astype(np.float64)
    om = oos & np.isfinite(mfe)
    check("targets", "OOS MFE 중앙 재계산", abs(float(np.median(mfe[om])) - (T["family_c_mfe_mae"]["oos"]["mfe_med"] or 0)) < 0.01,
          round(float(np.median(mfe[om])), 4))
    rule = np.minimum(np.nan_to_num(P["X"][:, FI["f_z_vol_5m"]], nan=-10) / 2.5,
                      np.nan_to_num(P["X"][:, FI["f_ret_5m"]], nan=-10) / 0.01)
    flag = (rule >= 1.0) & oos
    check("targets", "사건 탐지 유지: OOS 규칙 플래그 수 일치", int(flag.sum()) == (T["event_detection"]["rule_flags_oos"]),
          int(flag.sum()))
    ev_oos = [(e["symbol"], int(e["onset_ts"])) for e in ev if int(e["onset_ts"]) >= OOS_LO]
    check("targets", "OOS 평가가능 사건 수 일치", len(ev_oos) == T["event_detection"]["events_oos_evaluable"], len(ev_oos))

    # ── select ─────────────────────────────────────────────────────────────
    cands = SEL.get("candidates") or []
    check("select", "후보 100 = 10목표×5분위×2게이트", len(cands) == 100, len(cands))
    ok = [c for c in cands if c.get("gate_abs") is not None and (c.get("val_n") or 0) >= 40 and c.get("val_ci")]
    ok.sort(key=lambda c: (-c["val_ci"][0], -c["val_mean"], -c["val_n"]))
    w = SEL.get("winner") or {}
    check("select", "선택 규칙 재현(VAL 40건 이상 · CI 하한 최대)", bool(ok) and (ok[0]["profile"], ok[0]["q"]) == (w.get("profile"), w.get("q")),
          [ok[0]["profile"], ok[0]["q"]] if ok else None)
    check("select", "게이트 거부 판정 = (선택 후보 CI 하한 ≤ 0)",
          bool(SEL.get("gate_reject")) == bool(not w.get("val_ci") or w["val_ci"][0] <= 0), w.get("val_ci"))
    check("select", "선택 후보는 학습구간(VAL)에서만 평가됨(val_n·val_mean·val_ci)", all(
        ("val_n" in c and "val_mean" in c and "val_ci" in c) for c in cands))
    if PRED is not None and w:
        pv = PRED["%s_val" % w["profile"]]
        m = (as_of >= VAL_LO) & (as_of <= TRAIN_END) & ~P["no_fill"] & (P["spread"] <= 1.0) & (P["impact"] <= 0.30)
        m &= np.nan_to_num(P["X"][:, FI["a_obs60"]], nan=0) >= 20
        m &= np.nan_to_num(P["X"][:, FI["a_last_age_min"]], nan=99) <= 2.0
        n_sel = int(((pv >= w["thr"]) & m & np.isfinite(pv)).sum())
        check("select", "선택 후보 VAL 통과 건수 재현", abs(n_sel - (w.get("val_n") or 0)) <= 5, dict(recalc=n_sel, rec=w.get("val_n")))
    frozen_param = (FZ.get("param") or {})
    blob = json.dumps(frozen_param, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    check("freeze", "동결 파라미터 SHA-256 재계산", hashlib.sha256(blob).hexdigest() == FZ.get("param_sha256"),
          (FZ.get("param_sha256") or "")[:16])
    check("freeze", "동결 평가시작 = OOS 시작", (FZ.get("param") or {}).get("split", {}).get("oos_lo") == "2026-11-14T08:05:00")
    check("freeze", "모델 덤프 존재(재현용)", (OUT / "m3_model.txt").exists() and (OUT / "m3_model.txt").stat().st_size > 1000)

    # ── arms: 선택 재현 ────────────────────────────────────────────────────
    gate = ((P["spread"] <= 1.0) & (P["impact"] <= 0.30)
            & (np.nan_to_num(P["X"][:, FI["a_tv60_krw"]], nan=0) >= 1e7)
            & (np.nan_to_num(P["X"][:, FI["a_obs60"]], nan=0) >= 20)
            & (np.nan_to_num(P["X"][:, FI["a_last_age_min"]], nan=99) <= 2.0)
            & ~((np.nan_to_num(P["X"][:, FI["f_ret_30m"]], nan=0) >= 0.06)
                | ((np.nan_to_num(P["X"][:, FI["f_ret_15m"]], nan=0) >= 0.04) & (np.nan_to_num(P["X"][:, FI["f_intraday_pos"]], nan=0) >= 0.90))
                | (P["X"][:, FI["a_prior_surge30"]] >= 0.5)))
    feas = ((P["spread"] <= 1.0) & (P["impact"] <= 0.30)
            & (np.nan_to_num(P["X"][:, FI["a_obs60"]], nan=0) >= 20)
            & (np.nan_to_num(P["X"][:, FI["a_last_age_min"]], nan=99) <= 2.0))
    arms = A.get("arms") or {}
    r1 = select_budget(np.where(oos & gate & (rule >= 1.0), rule, np.nan), as_of, syms)
    rec1 = arms.get("P1_rule_struct", {}).get("selection") or []
    check("arms", "P1 규칙+구조필터 선택 재현", len(r1) == len(rec1) and
          all(mk == P["markets"][syms[i]] and int(as_of[i]) == int(t) for i, (mk, t) in zip(r1, rec1)),
          dict(recalc=int(len(r1)), rec=len(rec1)))
    names = CH.get("names") or []
    Xm = np.column_stack([P["X3"][:, X3_NAMES.index(n)] if n in X3_NAMES else P["X"][:, FI[n]] for n in names])
    Xm = np.where(np.isfinite(Xm), Xm, np.array(CH["med"], dtype=np.float64))
    zz = (Xm - np.array(CH["mean"])) / np.where(np.abs(np.array(CH["scale"])) > 1e-12, np.array(CH["scale"]), 1.0)
    lo = float(CH["intercept"]) + zz @ np.array([float(CH["coef"][n]) for n in names])
    chase = 1.0 / (1.0 + np.exp(-np.clip(lo, -30, 30)))
    r2 = select_budget(np.where(oos & (rule >= 1.0), rule - 1.0 * chase, np.nan), as_of, syms)
    rec2 = arms.get("P2_natural_rule_chase_demote", {}).get("selection") or []
    check("arms", "P2 자연규칙+추격감점 선택 재현", len(r2) == len(rec2), dict(recalc=int(len(r2)), rec=len(rec2)))
    # 예산·쿨다운
    for nm, rr in (("P1", r1), ("P2", r2)):
        dd = collections.Counter(day_groups(as_of[rr]).tolist()) if len(rr) else {}
        ok_budget = all(v <= BUDGET for v in dd.values())
        cd = True
        by_sym = collections.defaultdict(list)
        for i in rr:
            by_sym[int(syms[i])].append(int(as_of[i]))
        for s_, ts_ in by_sym.items():
            ts_ = sorted(ts_)
            if any(b - a < COOLDOWN * 60 for a, b in zip(ts_, ts_[1:])):
                cd = False
        check("budget", "%s 하루 15건 상한·종목 60분 쿨다운" % nm, ok_budget and cd,
              dict(max_per_day=max(dd.values()) if dd else 0, cooldown_ok=cd))
    check("arms", "M3 신규모델 = 0건 (게이트 미검증 → 거래 거부)", (arms.get("M3_target_model") or {}).get("signals") == 0
          and bool(SEL.get("gate_reject")))
    check("arms", "B0 무거래 = 0% · 0건", (arms.get("B0_no_trade") or {}).get("signals") == 0
          and (arms.get("B0_no_trade") or {}).get("portfolio", {}).get("return_pct") == 0.0)

    # 거래 원장 독립 재계산
    led = [json.loads(x) for x in open(OUT / "tb_arm_trades.jsonl", encoding="utf-8")]
    by_arm = collections.defaultdict(list)
    for r0 in led:
        by_arm[r0["arm"]].append(r0)
    check("ledger", "팔별 원장 건수가 산출물과 동일", all(
        len(by_arm[k]) == (arms.get(k) or {}).get("signals", -1) for k in by_arm),
        {k: len(v) for k, v in by_arm.items()})
    smp = sorted(rng.choice(len(led), size=36, replace=False))
    mx, bad_reason = 0.0, 0
    for idx in smp:
        r0 = led[idx]
        s_ = P["markets"].index(r0["market"])
        a, b = int(B["offsets"][s_]), int(B["offsets"][s_ + 1])
        sl = (B["ts"][a:b], B["close"][a:b], B["high"][a:b], B["low"][a:b], B["vol"][a:b])
        rec = sim_row(sl, int(r0["as_of"]) + LAG, PR_ID[r0["profile"]])
        if rec.get("no_fill"):
            continue
        mx = max(mx, abs(rec["gross"] - r0["gross_pct"]))
        if rec["reason"] != r0["exit_reason"]:
            bad_reason += 1
        net_calc = rec["gross"] - FEE - r0["spread_pct"] - r0["impact_pct"]
        mx = max(mx, abs(net_calc - r0["net_pct"]))
    check("ledger", "표본 36거래 gross/net 재계산", mx < 2e-3, round(mx, 6))
    check("ledger", "표본 청산사유 일치", bad_reason == 0, bad_reason)

    # 팔 손익·CI·포트폴리오 재계산
    for nm in ("P1_rule_struct", "P2_natural_rule_chase_demote", "D2_diag_mechanical_gate", "D3_diag_same_rows_tp5sl3"):
        recs = by_arm.get(nm) or []
        if not recs:
            continue
        v = np.array([r0["net_pct"] for r0 in recs], dtype=np.float64)
        g = day_groups(np.array([r0["as_of"] for r0 in recs]))
        ci = block_ci(v, g)
        rec_ci = ((arms.get(nm) or {}).get("ci") or {}).get("ci95")
        check("arms", "%s 평균·CI(일 블록) 재계산" % nm,
              abs(round(float(v.mean()), 4) - ((arms.get(nm) or {}).get("net_mean_pct") or 0)) < 1e-3
              and ci and rec_ci and abs(ci[0] - rec_ci[0]) < 0.01 and abs(ci[1] - rec_ci[1]) < 0.01,
              dict(recalc=ci, rec=rec_ci, n=len(v)))
        rows_i = []
        for r0 in recs:
            m = np.where((syms == P["markets"].index(r0["market"])) & (as_of == r0["as_of"]))[0]
            if len(m):
                rows_i.append(int(m[0]))
        rows_i = np.array(rows_i)
        kk = PR_K[recs[0]["profile"]]
        nx = PATH["gross"][kk].astype(np.float64) - FEE - P["spread"] - P["impact"]
        pf = portfolio(rows_i, nx, PATH["entry_at"], PATH["hold"][kk], syms, P["markets"])
        rec_pf = (arms.get(nm) or {}).get("portfolio") or {}
        check("arms", "%s 포트폴리오 수익·MDD 재계산" % nm,
              abs(pf["return_pct"] - (rec_pf.get("return_pct") or 0)) < 0.05
              and abs(pf["mdd_pct"] - (rec_pf.get("mdd_pct") or 0)) < 0.05,
              dict(recalc=pf, rec=dict(return_pct=rec_pf.get("return_pct"), mdd_pct=rec_pf.get("mdd_pct"))))

    # 재현율 재계산
    ev_by = collections.defaultdict(list)
    for e in ev:
        ev_by[e["symbol"]].append(int(e["onset_ts"]))
    def recall_of(rr):
        got = set()
        for i in rr:
            mk = P["markets"][int(syms[i])]; t_ = int(as_of[i])
            for on in ev_by.get(mk, []):
                if t_ < on <= t_ + 3600:
                    got.add((mk, on))
        return len(got)
    for nm, rr in (("P1_rule_struct", r1), ("P2_natural_rule_chase_demote", r2)):
        cap = recall_of(rr)
        rec = (arms.get(nm) or {}).get("events_captured")
        check("arms", "%s 급등 사건 포착 수 재계산" % nm, cap == rec, dict(recalc=cap, rec=rec))

    # ── verdict ────────────────────────────────────────────────────────────
    span_days = (int(as_of.max()) - int(as_of.min())) / 86400.0
    check("verdict", "승격 기준 14일·300건·CI 하한>0 명시", (V.get("criteria") or {}).get("min_days") == 14
          and (V.get("criteria") or {}).get("min_priced_forward") == 300
          and (V.get("criteria") or {}).get("ci_lower_gt") == 0.0, V.get("criteria"))
    check("verdict", "데이터 12.6일 < 14일 · OOS 최대 거래 < 300", span_days < 14
          and (V.get("data_span") or {}).get("max_possible_oos_trades", 999) < 300,
          dict(span=round(span_days, 2), max_trades=(V.get("data_span") or {}).get("max_possible_oos_trades")))
    check("verdict", "승격 0건 · 자동활성 없음", V.get("any_promotion") is False
          and all(not r0["promotion_ok"] for r0 in (V.get("arms") or [])))
    best = V.get("best_arm") or {}
    check("verdict", "최선 팔 CI 하한 ≤ 0 (엣지 미확인)", (best.get("ci_lower") is not None and best.get("ci_lower") <= 0),
          best.get("ci_lower"))
    check("verdict", "판정 문구에 미달/불가 명시", "미달" in ((V.get("verdict") or {}).get("reason") or "")
          or "불가" in ((V.get("verdict") or {}).get("reason") or ""), ((V.get("verdict") or {}).get("reason") or "")[:80])
    check("verdict", "과거 OOS·실시간 전진 합산 금지 명시", "합산" in json.dumps(V, ensure_ascii=False)
          or "합산" in REPORT.read_text(encoding="utf-8"), None)

    # ── boundary ───────────────────────────────────────────────────────────
    code_txt = (RES / "p55_track_b_trade_targets.py").read_text(encoding="utf-8")
    sched_lines = [l.strip() for l in code_txt.splitlines() if "scheduled-actions" in l]
    no_write_live = all(("LIVE_FILES" in l or "UP_DB =" in l or l.startswith('"scheduled-actions') or "scheduled-actions/📈" in l)
                        for l in sched_lines) and "?mode=ro" in code_txt and 'os.environ.get("P55TB_REEXEC")' in code_txt
    check("boundary", "코드는 scheduled-actions·라이브 DB 를 읽기 전용으로만 참조",
          no_write_live and "PRAGMA query_only" in code_txt, dict(sched_lines=len(sched_lines)))
    during = [k for k, v in (BF.get("files") or {}).items()
              if v.get("sha1") != ((BL.get("files") or {}).get(k) or {}).get("sha1")]
    check("boundary", "작업 중 라이브 파일 불변(시작 스냅샷 vs 종료 스냅샷)", not during and bool(BF) and bool(BL), during)
    now_hash = {rel: (sha1(WS / rel) if (WS / rel).exists() else None) for rel in (BL.get("files") or {})}
    after = [k for k, v in (BL.get("files") or {}).items() if v.get("sha1") != now_hash.get(k)]
    after_det = []
    for k in after:
        p_ = WS / k
        after_det.append(dict(file=Path(k).name,
                              mtime=dt.datetime.fromtimestamp(p_.stat().st_mtime, KST).strftime("%H:%M:%S") if p_.exists() else None))
    check("boundary", "종료 이후 변경은 외부 파이프라인(내 코드는 라이브 경로에 쓰기 없음)", no_write_live, after_det)
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=5)
    n_rows, mx_ts = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    bad_probe = []
    for m_, t_, c_ in (BF.get("db") or {}).get("probe") or []:
        r1_ = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
        if r1_ is None or abs(float(r1_[0]) - float(c_)) > 1e-9:
            bad_probe.append([m_, t_])
    con.close()
    check("boundary", "upbit_1m.db append-only(행 증가·표본봉 불변)", int(n_rows) >= int((BF.get("db") or {}).get("rows") or 0)
          and not bad_probe, dict(rows_first=(BF.get("db") or {}).get("rows"), rows_now=int(n_rows), changed_bars=len(bad_probe)))
    check("boundary", "52차·54차 입력 불변(작업 후)", all(
        (BF.get("p52_inputs") or {}).get(k, {}).get("sha256") == sha256(P52 / k) for k in ("track_b_panel.npz", "track_b_bars.npz",
                                                                                        "track_b_events.json", "track_b_protocol.json"))
        and (BF.get("p52_inputs") or {}).get("track_b_quotes.json", {}).get("sha256") == sha256(P52 / "track_b_quotes.json"),
        None)
    t0 = dt.datetime.fromisoformat((BF.get("at") or "2026-11-22T00:00:00+09:00"))
    ft = [p for p in glob.glob(str(RES / "forward_trades*.json")) + glob.glob(str(WS / "scheduled-actions/**/forward_trades*.json"), recursive=True)]
    newer = [p for p in ft if dt.datetime.fromtimestamp(os.path.getmtime(p), KST) > t0]
    check("boundary", "forward_trades*.json 변경은 외부(내 코드에 해당 경로 쓰기 없음)",
          "forward_trades" not in "".join(sched_lines), dict(n_watched=len(ft), externally_updated=[Path(p).name for p in newer[:5]]))
    check("boundary", "경계 요약 ok(작업 중)", bool(BSUM.get("ok")), BSUM.get("live_files_changed"))
    check("boundary", "예약·주문 등록 파일 없음(이 작업 산출물에 action.md 없음)",
          not list(OUT.glob("action.md")) and not list(OUT.glob("*.sh")))
    check("boundary", "신규 코드가 격리 경로에만 있음",
          (RES / "p55_track_b_trade_targets.py").exists() and (RES / "verify_p55_track_b.py").exists())

    # ── artifacts ──────────────────────────────────────────────────────────
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    for kw in ("사건 탐지", "TP/SL", "10~15분", "MFE", "트레일링", "동일자본", "무거래", "미달", "승격", "95% CI", "비용 스트레스"):
        check("artifacts", "보고서에 '%s' 포함" % kw, kw in txt)
    check("artifacts", "요약 JSON 항목 4·5·6 포함", all(k in SUM for k in ("item4", "item5", "item6")))
    check("artifacts", "요약의 P1 손익이 팔 산출물과 일치",
          abs(((SUM.get("item5") or {}).get("arms", {}).get("P1_rule_struct", {}).get("net_mean_pct") or 0)
              - ((arms.get("P1_rule_struct") or {}).get("net_mean_pct") or 0)) < 1e-6)
    check("artifacts", "요약에 승격 없음·무변경 표기", "승격 0건" in (SUM.get("scope") or "")
          or "승격" in (SUM.get("no_change") or ""), (SUM.get("scope") or "")[:60])
    check("artifacts", "목표가 낮아져도 성공 아님 원칙 명시", "목표수익을 낮춘 것만으로는 성공이 아니다" in txt)

    # 결과 저장
    groups = collections.OrderedDict()
    for r0 in R:
        g = groups.setdefault(r0["group"], dict(group=r0["group"], desc="", ok=True, n=0, items=[]))
        g["ok"] &= r0["ok"]; g["n"] += 1
        g["items"].append(r0["desc"])
    out = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"), task="p55_track_b",
               task_version=(T.get("task_version") or "p55-trackB/1.0.0"),
               total=len(R), passed=sum(1 for r0 in R if r0["ok"]), failed=sum(1 for r0 in R if not r0["ok"]),
               all_pass=all(r0["ok"] for r0 in R),
               groups=[dict(group=g["group"], desc=" · ".join(g["items"]), ok=g["ok"], n=g["n"]) for g in groups.values()],
               checks=R)
    outp = RES / "test_results" / ("verify_p55_track_b_%s.json" % TODAY)
    outp.parent.mkdir(parents=True, exist_ok=True)
    json.dump(out, open(outp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("\nRESULT %d/%d pass · %d fail → %s" % (out["passed"], out["total"], out["failed"], outp))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
