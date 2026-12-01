#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p54_r1.py — 추가10요구 R1 산출물 독립 검증

p54 스크립트를 import 하지 않고, 원자료(.p52_shadow 판넬·1분봉·사건·손실원장)와
p54 산출물(.p54_shadow/r1_*)만으로 수치를 다시 계산해 대조한다.

검증 항목
  V01 라이브 파일 16개 해시 불변(시작 스냅샷 대비)
  V02 재사용 원자료 무변경(해시·mtime)
  V03 요구2 참조행 누수 가드(as_of <= T-h*60, 위반 0)
  V04 사건 독립 재탐지(1분봉에서 5분 +5% 교차·30분 쿨다운 재현)
  V05 요구3 특징 독립 재계산(1/5/15분 수익률, 60분 거래대금비)
  V06 요구2 복합 포착률·오탐률 재계산(z 파라미터·문턱 그대로)
  V07 요구3 필터 재적용(계수·문턱 그대로, 52차 497 풀)
  V08 요구4 예산·쿨다운 규칙(일 15건·종목 60분) 준수
  V09 요구4 세 팔 손익 재계산(판넬 net_base)
  V10 요구7 국면 라벨 as-of 재계산(24시간 롤링이 과거만 사용)
  V11 비용식 항등식(net = gross - 수수료 - 스프레드 - 호가충격)
  V12 메타 학습 라벨 완결성(as_of+120분+90분 <= train_end, 라벨 관측)
  V13 요구3 '급등 전부 제거' 금지 조건(재현율 후 > 0)
  V14 MDD 재계산(규칙 팔, 시간순 누적)
  V15 텔레그램 전송 기록

사용
  <WORKSPACE>/.venv_research/bin/python research/verify_p54_r1.py
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import sys
from pathlib import Path

import numpy as np

_VENV_LIB = "<WORKSPACE>/.venv_research/lib"
if os.environ.get("P54V_REEXEC") != "1" and os.path.isdir(_VENV_LIB) and _VENV_LIB not in (os.environ.get("LD_LIBRARY_PATH") or ""):
    _env = dict(os.environ)
    _env["P54V_REEXEC"] = "1"
    _env["LD_LIBRARY_PATH"] = _VENV_LIB + ((":" + _env["LD_LIBRARY_PATH"]) if _env.get("LD_LIBRARY_PATH") else "")
    os.execve(sys.executable, [sys.executable] + sys.argv, _env)

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P52 = RES / ".p52_shadow"
OUT = RES / ".p54_shadow"
KST = _dt.timezone(_dt.timedelta(hours=9))

FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
            "f_market_med60", "f_log_tv_60m", "d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560",
            "d_comp_ratio", "d_quiet_abs", "d_dv_z", "d_rel60", "a_obs60", "a_tv60_krw",
            "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
TRAIN_END = 1794605400
OOS_LO = 1794611100
HORIZON = 60
SURGE = 0.05
LIVE_FILES = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p45_shadow/up_shadow_research.db",
]


def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p):
    h = hashlib.sha256()
    try:
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


class Checks:
    def __init__(self):
        self.rows = []

    def add(self, cid, name, ok, detail, n=None):
        self.rows.append(dict(id=cid, name=name, result="PASS" if ok else "FAIL",
                              ok=bool(ok), n=n, detail=detail))
        print(("[%s] " % ("PASS" if ok else "FAIL")) + cid + " " + name + " — " + str(detail)[:300],
              flush=True)


def main():
    C = Checks()
    prep = load(OUT / "r1_prep.json") or {}
    p2 = load(OUT / "r1_req2_patterns.json") or {}
    p3 = load(OUT / "r1_req3_filter.json") or {}
    p4 = load(OUT / "r1_req4_meta.json") or {}
    p7 = load(OUT / "r1_req7_regime.json") or {}
    sel = load(OUT / "r1_selections.json") or {}
    model3 = load(OUT / "r1_req3_model.json") or {}
    tg = load(OUT / "r1_telegram.json") or {}
    b0 = load(OUT / "r1_boundary_first.json") or {}

    z = np.load(P52 / "track_b_panel.npz", allow_pickle=True)
    P = dict(X=z["X"], y=z["y"].astype(np.int64), label_obs=z["label_obs"].astype(bool),
             as_of=z["as_of"].astype(np.int64), syms=z["syms"].astype(np.int64), ridx=z["ridx"].astype(np.int64),
             rounds=z["rounds"].astype(np.int64), gross=z["gross"], exit_code=z["exit_code"].astype(np.int64),
             entry_at=z["entry_at"].astype(np.int64), no_fill=z["no_fill"].astype(bool),
             markets=[str(x) for x in z["markets"]], spread=z["spread"].astype(np.float64),
             impact=z["impact"].astype(np.float64), net_base=z["net_base"].astype(np.float64),
             net_meas=z["net_meas"].astype(np.float64), net_worst=z["net_worst"].astype(np.float64))
    ev_json = load(P52 / "track_b_events.json") or {}
    events = ev_json.get("events") or []
    pz = np.load(OUT / "r1_prep.npz", allow_pickle=True)
    X3 = pz["X3"]
    X3_NAMES = [str(x) for x in pz["names"]]
    XL = np.concatenate([P["X"], X3], axis=1)
    F = FEATURES + X3_NAMES

    # ── V01 라이브 파일 해시
    now = {rel: sha256_file(WS / rel) for rel in LIVE_FILES}
    prev = {k: (v or {}).get("sha256") for k, v in (b0.get("files") or {}).items()}
    changed = [k for k in LIVE_FILES if prev.get(k) is not None and now.get(k) != prev.get(k)]
    C.add("V01", "라이브 파일 16개 해시 불변", len(changed) == 0,
          "변경 %s" % (changed or "없음"), n=len(LIVE_FILES))

    # ── V02 원자료 무변경
    src = prep.get("source") or {}
    ok2 = sha256_file(P52 / "track_b_panel.npz") == src.get("panel_sha256") and \
          sha256_file(P52 / "track_b_events.json") == src.get("events_sha256")
    C.add("V02", "재사용 원자료(판넬·사건) 해시 불변", ok2,
          "panel=%s events=%s" % (str(sha256_file(P52 / 'track_b_panel.npz'))[:12], str(sha256_file(P52 / 'track_b_events.json'))[:12]))

    # ── V03 요구2 참조행 누수 가드
    refs = load(OUT / "r1_req2_refrows.json") or {}
    viol, tot = 0, 0
    worst = None
    for h, rows in refs.items():
        for r in rows:
            tot += 1
            lim = int(r["onset"]) - int(h) * 60
            if int(r["as_of"]) > lim:
                viol += 1
                worst = (h, r["sym"], int(r["as_of"]), lim)
    C.add("V03", "요구2 참조행 as_of <= T-h*60", viol == 0,
          "참조행 %d · 위반 %d %s" % (tot, viol, worst or ""), n=tot)

    # ── V04 사건 독립 재탐지
    bz = np.load(P52 / "track_b_bars.npz", allow_pickle=True)
    bm = [str(x) for x in bz["markets"]]
    offs = bz["offsets"].astype(np.int64)
    bts = bz["ts"].astype(np.int64)
    bcl = bz["close"].astype(np.float32)   # p52 는 float32 종가로 5분 수익률을 계산한다 — 경계 재현을 위해 동일 정밀도
    bhi, blo = bz["high"].astype(np.float64), bz["low"].astype(np.float64)
    bvo = bz["vol"].astype(np.float32)
    redet = set()
    for s, m in enumerate(bm):
        a, b = int(offs[s]), int(offs[s + 1])
        if b - a < 10:
            continue
        ts, c, v = bts[a:b], bcl[a:b], bvo[a:b]
        n = len(ts)
        prev5 = np.full(n, np.nan)
        for k in range(n):
            j = int(np.searchsorted(ts, ts[k] - 300, side="right")) - 1
            if j >= 0 and c[j] > 0:
                prev5[k] = c[k] / c[j] - 1.0
        cur5 = prev5
        prior = np.concatenate([[np.nan], cur5[:-1]])
        on = np.where((np.nan_to_num(cur5, nan=-1.0) >= SURGE) &
                      (np.nan_to_num(prior, nan=-1.0) < SURGE) & (c >= 10.0) & (v > 0))[0]
        kept = []
        for k in on.tolist():
            if kept and ts[k] - ts[kept[-1]] < 30 * 60:
                continue
            kept.append(k)
        for k in kept:
            redet.add((m, int(ts[k]) + 60))
    js = {(e["symbol"], int(e["onset_ts"])) for e in events}
    inter = redet & js
    C.add("V04", "사건 독립 재탐지(1분봉→5분 +5% 교차·30분 쿨다운)", len(inter) == len(js) == len(redet),
          "json %d · 재탐지 %d · 일치 %d · 누락 %d · 초과 %d" % (len(js), len(redet), len(inter),
                                                             len(js - redet), len(redet - js)), n=len(js))

    # ── V05 요구3 특징 독립 재계산(샘플 60행)
    rng = np.random.default_rng(7)
    samples = rng.choice(len(P["y"]), size=min(60, len(P["y"])), replace=False)
    sym_of = P["syms"]
    errs = {"r_ret1": 0.0, "r_ret5": 0.0, "r_ret15": 0.0, "r_tv5v60": 0.0}
    checked = 0
    for i in samples:
        s = int(sym_of[i])
        a, b = int(offs[s]), int(offs[s + 1])
        ts, c, v = bts[a:b], bcl[a:b], bvo[a:b]
        j = int(np.searchsorted(ts, int(P["as_of"][i]) - 60, side="right")) - 1
        if j < 1:
            continue

        def px(w):
            k = int(np.searchsorted(ts, int(P["as_of"][i]) - w * 60, side="right")) - 1
            return c[k] if k >= 0 else None

        for nm, w in (("r_ret1", 1), ("r_ret5", 5), ("r_ret15", 15)):
            pp = px(w)
            if pp is None or pp <= 0:
                continue
            mine = c[j] / pp - 1.0
            errs[nm] = max(errs[nm], abs(mine - float(X3[i, X3_NAMES.index(nm)])))
        lo5 = int(np.searchsorted(ts, int(P["as_of"][i]) - 300, side="left"))
        lo60 = int(np.searchsorted(ts, int(P["as_of"][i]) - 3600, side="left"))
        val = c * v
        v5 = v[lo5:j + 1].sum(); v60 = v[lo60:j + 1].sum()
        tv5 = val[lo5:j + 1].sum(); tv60 = val[lo60:j + 1].sum()
        if tv60 > 0:
            errs["r_tv5v60"] = max(errs["r_tv5v60"], abs(tv5 / (tv60 / 12.0) - float(X3[i, X3_NAMES.index("r_tv5v60")])))
        checked += 1
    ok5 = all(v_ < 5e-6 for v_ in errs.values())
    C.add("V05", "요구3 특징 독립 재계산(수익률·거래대금비)", ok5,
          "표본 %d · 최대오차 %s" % (checked, {k: "%.2e" % v_ for k, v_ in errs.items()}), n=checked)

    # ── V06 요구2 복합 포착률·오탐률 재계산
    mism = []
    for h in ("60", "30", "15", "5"):
        r = (p2.get("per_horizon") or {}).get(h) or {}
        c = r.get("composite") or {}
        zp = c.get("z_params") or []
        rows = [x for x in (refs.get(h) or []) if int(x["as_of"]) >= OOS_LO]
        if not rows or not zp:
            continue
        idx = np.array([x["row"] for x in rows], dtype=np.int64)
        # 대조군: 저장된 참조행과 같은 회차의 비사건 행(다음 60분 사건 없음) — 판넬만으로 재구성
        ons = {}
        for e in events:
            ons.setdefault(e["symbol"], []).append(int(e["onset_ts"]))
        rounds_of = {int(x["ridx"]): None for x in []}  # placeholder
        same_rounds = {int(P["ridx"][i]) for i in idx}
        ctrl = []
        for rr in same_rounds:
            cand = np.where(P["ridx"] == rr)[0]
            for i in cand:
                m = P["markets"][int(P["syms"][i])]
                t0 = int(P["as_of"][i])
                if any(t0 < o <= t0 + 3600 for o in ons.get(m, [])):
                    continue
                ctrl.append(i)
        ctrl = np.setdiff1d(np.array(sorted(set(ctrl)), dtype=np.int64), idx)
        ctrl = ctrl[P["as_of"][ctrl] >= OOS_LO]
        Z = np.zeros((len(idx), len(zp)))
        Zc = np.zeros((len(ctrl), len(zp)))
        for t, pr in enumerate(zp):
            j = F.index(pr["feature"])
            Z[:, t] = np.clip(pr["sgn"] * (np.where(np.isfinite(XL[idx, j]), XL[idx, j], pr["mu"]) - pr["mu"]) / pr["sd"], -4, 4)
            Zc[:, t] = np.clip(pr["sgn"] * (np.where(np.isfinite(XL[ctrl, j]), XL[ctrl, j], pr["mu"]) - pr["mu"]) / pr["sd"], -4, 4)
        cap = float(np.mean(Z.mean(1) >= c.get("threshold")))
        fpr = float(np.mean(Zc.mean(1) >= c.get("threshold"))) if len(ctrl) else float("nan")
        dcap = abs(cap - (c.get("capture_oos") or 0))
        dfpr = abs(fpr - (c.get("fpr_oos") or 0))
        mism.append(dict(h=h, cap_recalc=round(cap, 4), cap_saved=c.get("capture_oos"),
                         fpr_recalc=round(fpr, 4), fpr_saved=c.get("fpr_oos"),
                         dcap=round(dcap, 4), dfpr=round(dfpr, 4), ctrl=int(len(ctrl))))
    ok6 = bool(mism) and max(max(m["dcap"], m["dfpr"]) for m in mism) < 0.02
    C.add("V06", "요구2 복합 포착/오탐 재계산(±2%p 이내)", ok6, json.dumps(mism, ensure_ascii=False)[:400])

    # ── V07 요구3 필터 재적용
    loss = load(P52 / "track_b_loss_causes.json") or {}
    key = {(m, int(a)): c_ for m, a, c_ in (loss.get("assignments") or [])}
    mk_i = {m: i for i, m in enumerate(P["markets"])}
    row_of = {}
    for i in range(len(P["y"])):
        row_of[(int(P["syms"][i]), int(P["as_of"][i]))] = i
    pool = sorted({row_of.get((mk_i[m], a)) for (m, a) in key if row_of.get((mk_i[m], a)) is not None})
    pool = np.array(pool, dtype=np.int64)
    coef = model3.get("coef") or {}
    med = np.array(model3.get("med") or [], dtype=np.float64)
    mean_ = np.array(model3.get("mean") or [], dtype=np.float64)
    scale_ = np.array(model3.get("scale") or [], dtype=np.float64)
    names3 = model3.get("names") or X3_NAMES
    cols = [X3_NAMES.index(nm) for nm in names3]
    Xm = np.where(np.isfinite(X3[pool][:, cols]), X3[pool][:, cols], med)
    zsc = (Xm - mean_) / np.where(scale_ != 0, scale_, 1.0)
    w = np.array([coef[nm] for nm in names3])
    p = 1.0 / (1.0 + np.exp(-(zsc @ w + float(model3.get("intercept") or 0.0))))
    keep = pool[p >= float(model3.get("th") or 0)]
    saved = ((p3.get("pools") or {}).get("p52_pool_497") or {}).get("after") or {}
    nets = P["net_base"][keep]
    nets = nets[np.isfinite(nets)]
    ok7 = (len(keep) == saved.get("signals")) and abs(float(nets.mean()) - (saved.get("net_mean_pct") or 0)) < 1e-3
    C.add("V07", "요구3 필터 재적용(497풀·계수/문턱 그대로)", ok7,
          "풀 %d · 유지 %d(저장 %s) · 순손익 %s(저장 %s)" % (len(pool), len(keep), saved.get("signals"),
                                                     round(float(nets.mean()), 4), saved.get("net_mean_pct")), n=len(pool))

    # ── V08 요구4 예산·쿨다운
    def budget_ok(idx, budget=15, cd=60):
        idx = np.asarray(idx, dtype=np.int64)
        if len(idx) == 0:
            return False, "빈 선택"
        days = (P["as_of"][idx] + 9 * 3600) // 86400
        over = 0
        for d in np.unique(days):
            if int((days == d).sum()) > budget:
                over += 1
        gaps_bad = 0
        for s in np.unique(P["syms"][idx]):
            t = np.sort(P["as_of"][idx][P["syms"][idx] == s])
            if len(t) > 1 and np.min(np.diff(t)) < cd * 60:
                gaps_bad += 1
        return (over == 0 and gaps_bad == 0), "일 초과 %d · 쿨다운 위반 종목 %d" % (over, gaps_bad)

    b_details = {}
    ok8 = True
    for k in ("rule", "lgbm", "candidate", "detector_meta"):
        idx = np.array(sel.get(k) or [], dtype=np.int64)
        ok_, det = budget_ok(idx, budget=15 if k != "candidate" else 60, cd=60 if k != "candidate" else 30)
        b_details[k] = det
        ok8 &= ok_
    C.add("V08", "요구4 예산(15/일)·쿨다운(60분) 준수", ok8, b_details)

    # ── V09 요구4 세 팔 손익 재계산
    det = {}
    ok9 = True
    for k, arm in (("rule", "rule_only"), ("lgbm", "lightgbm_only"), ("detector_meta", "detector_meta")):
        idx = np.array(sel.get(k) or [], dtype=np.int64)
        v = P["net_base"][idx]
        v = v[np.isfinite(v)]
        saved = (p4.get("arms") or {}).get(arm) or {}
        m = float(v.mean()) if len(v) else None
        d = abs((m or 0) - (saved.get("net_mean_pct") or 0))
        det[k] = dict(n=len(idx), mean=round(m, 4) if m is not None else None, saved=saved.get("net_mean_pct"),
                      diff=round(d, 6))
        ok9 &= d < 1e-3
    C.add("V09", "요구4 세 팔 순손익 재계산", ok9, det)

    # ── V10 요구7 국면 as-of 재계산
    fi = {f: i for i, f in enumerate(FEATURES)}
    N = len(P["rounds"])
    med_tv = np.full(N, np.nan)
    btc60 = np.full(N, np.nan)
    btc_i = P["markets"].index("KRW-BTC")
    for r in range(N):
        rows = np.where(P["ridx"] == r)[0]
        if len(rows) == 0:
            continue
        med_tv[r] = np.nanmedian(P["X"][rows, fi["a_tv60_krw"]])
        s_ = rows[P["syms"][rows] == btc_i]
        if len(s_):
            btc60[r] = P["X"][s_[0], fi["f_ret_60m"]]
    # 전방채움 없이, '그 시점까지'만 쓰는 롤링 중앙값으로 24시간 국면 재현
    def roll_med_past(a, w=288):
        out = np.full(len(a), np.nan)
        for k in range(len(a)):
            seg = a[max(0, k - w + 1):k + 1]
            seg = seg[np.isfinite(seg)]
            if len(seg) >= 20:
                out[k] = np.median(seg)
        return out
    base = roll_med_past(med_tv)
    ratio = np.where(base > 0, med_tv / base, np.nan)
    reg = np.where(~np.isfinite(ratio), "unknown",
                   np.where(ratio >= 1.20, "tv_expansion",
                            np.where(ratio <= 0.80, "tv_contraction", "tv_normal")))
    saved_counts = (((p7.get("dims") or {}).get("turnover") or {}).get("counts") or {})
    recalc = {str(k): int(v_) for k, v_ in zip(*np.unique(reg, return_counts=True))}
    dmax = max(abs(recalc.get(k, 0) - saved_counts.get(k, 0)) for k in set(recalc) | set(saved_counts))
    # as-of 증명: 라운드 k 의 기저값은 med_tv[:k+1] 만으로 재계산한 값과 일치해야 한다(샘플 40개)
    bad_asof = 0
    for k in np.linspace(20, N - 1, 40).astype(int):
        seg = med_tv[max(0, k - 287):k + 1]
        seg = seg[np.isfinite(seg)]
        if len(seg) < 20:
            continue
        if not np.isfinite(base[k]) or abs(base[k] - np.median(seg)) > 1e-6:
            bad_asof += 1
    C.add("V10", "요구7 회전 국면 라벨 as-of 재계산(과거만 롤링)", dmax == 0 and bad_asof == 0,
          "회차별 라벨 불일치 최대 %d · as-of 위반 %d · 재계산 %s (저장 %s)" % (dmax, bad_asof, recalc, saved_counts))

    # ── V11 비용식 항등식
    idx = rng.choice(np.where(np.isfinite(P["net_base"]))[0], size=min(5000, np.isfinite(P["net_base"]).sum()), replace=False)
    lhs = P["net_base"][idx]
    rhs = P["gross"][idx] - 0.10 - P["spread"][idx] * 1.0 - P["impact"][idx]
    err = float(np.nanmax(np.abs(lhs - rhs)))
    C.add("V11", "비용식 항등식 net=gross-0.10-spread×1.0-impact", err < 1e-6, "최대오차 %.2e · 표본 %d" % (err, len(idx)), n=len(idx))

    # ── V12 메타 라벨 완결성
    trm = np.where(P["as_of"] <= TRAIN_END - (120 * 60 + 60 * 60 + 30 * 60))[0]
    meta_ok = P["label_obs"][trm] & np.isfinite(P["net_base"][trm]) & ~P["no_fill"][trm]
    n_meta = int(meta_ok.sum())
    saved_n = (p4.get("leak_guard") or {}).get("meta_rows")
    max_asof = int(P["as_of"][trm].max())
    C.add("V12", "메타 학습 라벨 완결성(가드 재계산)", n_meta == saved_n and max_asof <= TRAIN_END - 120 * 60,
          "재계산 %d · 저장 %s · 최대 as_of %s (train_end %s)" % (n_meta, saved_n, iso(max_asof), iso(TRAIN_END)), n=n_meta)

    # ── V13 급등 전부 제거 금지
    rows = []
    ok13 = True
    for k, v in (p3.get("pools") or {}).items():
        rec = (v.get("after") or {}).get("recall")
        ev = (v.get("after") or {}).get("events_captured")
        rows.append(dict(pool=k, after_recall=rec, events=ev))
        if not v.get("n") or (ev or 0) <= 0:
            ok13 = False
    C.add("V13", "요구3 '급등 전부 제거' 아님(재현율 후 > 0)", ok13, rows)

    # ── V14 MDD 재계산
    idx = np.array(sel.get("rule") or [], dtype=np.int64)
    order = idx[np.argsort(P["as_of"][idx])]
    eq = np.cumsum(P["net_base"][order][np.isfinite(P["net_base"][order])])
    dd = eq - np.maximum.accumulate(eq)
    saved_mdd = ((p4.get("arms") or {}).get("rule_only") or {}).get("mdd") or {}
    ok14 = abs(float(dd.min()) - (saved_mdd.get("mdd_pp") or 0)) < 1e-3
    C.add("V14", "MDD 재계산(규칙 팔·시간순)", ok14, "재계산 %s · 저장 %s" % (round(float(dd.min()), 4), saved_mdd.get("mdd_pp")))

    # ── V15 텔레그램
    C.add("V15", "텔레그램 전송 기록", bool(tg.get("sent")), dict(sent=tg.get("sent"), reason=tg.get("reason")))

    passed = sum(1 for r in C.rows if r["ok"])
    out = dict(generated_at=_dt.datetime.now(KST).isoformat(timespec="seconds"),
               suite="verify_p54_r1", model_version=prep.get("model_version"),
               checks=C.rows, passed=passed, failed=len(C.rows) - passed, total=len(C.rows),
               note="PASS 수는 승격 근거가 아니다. 이 파일은 산출물 재계산 가능성·경계 준수를 확인한 기록이다.")
    p = RES / "test_results" / "verify_p54_r1_20261121.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=lambda o: int(o) if isinstance(o, (np.integer,)) else float(o) if isinstance(o, (np.floating,)) else bool(o) if isinstance(o, (np.bool_,)) else str(o)), encoding="utf-8")
    print("\n" + json.dumps(dict(passed=passed, failed=len(C.rows) - passed, total=len(C.rows)), ensure_ascii=False))
    print("saved", p)
    return 0 if passed == len(C.rows) else 1


if __name__ == "__main__":
    sys.exit(main())
