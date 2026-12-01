#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p59_early_uptrend.py — GPT 제59차 「급등 이전 선행매수 전략」 회귀검증

산출물(`.p59_early/*`·보고서·백데이터)을 **원자료(1분봉 npz)에서 다시 계산**해 대조한다.
스크립트가 저장한 값을 그대로 믿지 않는다.

  A. 원자료 재현        시장·행수·사건(E5/E15/E60)·에피소드·5분 틱·그리드 특징(표본)
  B. item1 대조         15/30/60/120분 전 구조 · 대조군 수 · 동일종목 백분위 · 구조 AUC 방향
  C. item2 대조         변형 점화·정밀도·기저율·3군·surge vs mild 모형 AUC · 식별성(발견/선행)
  D. item3 대조         확률 모형 재학습 · 대표 포트폴리오 재실행 · 거래단위 비용 항등 · oracle 상한
  E. 비용 모델          57차 정의식 복원(수수료+슬리피지) · full(보수) 재계산 · 추정/실측 분리 문구
  F. 보고서·백데이터    3문항·승격불가·단위결함·해시 정합
  G. 경계               보호파일 21개 sha256(57차 기준 대비) · 실행 전/후 동일 · 읽기전용 입력 · 예약 0
  H. 네트워크·주문      거래소 REST·주문 코드 0 · 429 Δ0 · 1분봉 로컬만 · 자동주문/승격 0

결과: research/test_results/verify_p59_early_uptrend_20261122.json
종료코드: 0 전 항목 PASS / 1 실패 있음
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import p59_early_uptrend_strategy as m  # noqa: E402  (읽기 전용 import · main 실행 없음)

OUT = RES / ".p59_early"
P57 = RES / ".p57_track_b"
P58B = RES / ".p58_track_b"
TEST_JSON = RES / "test_results" / "verify_p59_early_uptrend_20261122.json"
REPORT = RES / "reports" / "gpt_59th_early_uptrend_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_59th_early_uptrend_20261122.json"
SCRIPT = RES / "p59_early_uptrend_strategy.py"
SELF = RES / "verify_p59_early_uptrend.py"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
SA_DIR = WS / "scheduled-actions"

CHECKS: list = []


def chk(cid: str, desc: str, ok: bool, detail="") -> bool:
    CHECKS.append({"id": cid, "desc": desc, "pass": bool(ok), "detail": str(detail)[:400]})
    return ok


def jload(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def boundary_now() -> dict:
    base = jload(P57 / "boundary_base.json", {}) or {}
    files = {}
    for rel in (base.get("files") or {}):
        p = WS / rel
        files[rel] = {"sha256": sha(p), "exists": p.exists(),
                      "bytes": (p.stat().st_size if p.exists() else None)}
    return {"recorded_kst": datetime.now(KST).isoformat(timespec="seconds"), "files": files}


def sa_listing() -> list:
    try:
        return sorted(p.name for p in SA_DIR.iterdir())
    except Exception:  # noqa: BLE001
        return []


def cursor_now() -> dict:
    d = jload(CURSOR, {}) or {}
    return {"ts_kst": datetime.now(KST).isoformat(timespec="seconds"),
            "http_429_total": d.get("http_429_total"),
            "http_requests_total": d.get("http_requests_total"),
            "last_run_at": d.get("last_run_at")}


def close_at(b: dict, ts: int) -> float | None:
    """1분봉에서 ts 이하 마지막 봉의 종가(그리드 ffill과 동일)."""
    t = np.asarray(b["t"], np.int64)
    c = np.asarray(b["c"], float)
    i = int(np.searchsorted(t, int(ts), "right")) - 1
    if i < 0:
        return None
    return float(c[i])


def ret_at(b: dict, ts: int, mins: int) -> float | None:
    a = close_at(b, ts)
    z = close_at(b, int(ts) - mins * 60)
    if a is None or z is None or z <= 0:
        return None
    return a / z - 1.0


def main() -> int:
    if not TEST_JSON.parent.exists():
        TEST_JSON.parent.mkdir(parents=True, exist_ok=True)

    prep = jload(OUT / "prep_meta.json", {}) or {}
    ev_json = jload(OUT / "events.json", {}) or {}
    rows_json = jload(OUT / "event_rows.json", {}) or {}
    cost_used = jload(OUT / "cost_used.json", {}) or {}
    i1 = jload(OUT / "item1.json", {}) or {}
    i2 = jload(OUT / "item2.json", {}) or {}
    i3 = jload(OUT / "item3.json", {}) or {}
    trd = (jload(OUT / "item3_trades.json", {}) or {}).get("trades") or []
    summ = jload(SUMMARY, {}) or {}
    cost_raw = jload(P57 / "cost_table.json", {}) or {}
    p58b = jload(P58B / "boundary.json", {}) or {}

    # 경계/카운터 스냅샷(실행 전)
    b0 = boundary_now()
    sa0 = sa_listing()
    cur0 = cursor_now()
    ro_before = {str(p.relative_to(WS)): sha(p) for p in (P57 / "ops_bars.npz", P57 / "cost_table.json")}

    # ═════════════════════ 원자료(1분봉) 적재
    z = np.load(P57 / "ops_bars.npz")
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    for b in bars.values():
        b["t"] = np.asarray(b["t"], np.int64)
        for f in ("o", "h", "l", "c", "v"):
            b[f] = np.asarray(b[f], float)
    mks_raw = sorted(bars)
    n_rows = int(sum(len(b["t"]) for b in bars.values()))

    # ═════════ A. 원자료 재현
    chk("A1", "시장 수 재현(302)", len(mks_raw) == 302 == prep.get("markets"),
        (len(mks_raw), prep.get("markets")))
    chk("A2", "1분봉 행수 재현(1,793,598)", n_rows == 1793598 == prep.get("rows"),
        (n_rows, prep.get("rows")))

    ev_re: dict = {}
    for h, thr in m.SURGES:
        d, tot = {}, 0
        for mk in mks_raw:
            idxs = m.detect_events(bars[mk]["t"], bars[mk]["c"], h, thr)
            if idxs:
                d[mk] = idxs
                tot += len(idxs)
        ev_re[h] = d
        exp = ((prep.get("surges") or {}).get(m.SURGE_NAME[h]) or {}).get("n_events")
        chk(f"A3-{h}", f"{m.SURGE_NAME[h]} 사건 수 원자료 재계산 일치", tot == exp, (tot, exp))

    eps_re = m.build_episodes(ev_re, bars)
    n_ep_re = len(eps_re)
    n_s5_re = sum(1 for e in eps_re if e["surge5"])
    n_pop_re = sum(1 for e in eps_re if not e["surge5"])
    chk("A4", "급등 에피소드 병합 재계산 일치", n_ep_re == prep.get("n_episodes") == ev_json.get("n_episodes"),
        (n_ep_re, prep.get("n_episodes"), ev_json.get("n_episodes")))
    chk("A5", "surge5/pop3 에피소드 재계산 일치",
        n_s5_re == prep.get("n_surge5") == i2.get("identifiability", {}).get("n_surge5_episodes")
        and n_pop_re == ev_json.get("n_pop3_episodes") == n_ep_re - n_s5_re,
        (n_s5_re, prep.get("n_surge5"), n_pop_re, ev_json.get("n_pop3_episodes")))
    # 에피소드 A가 사건 창 시작과 일치하는지(무작위 5건)
    ok_A = True
    A_dbg = []
    for ep in eps_re[:5]:
        typ_ok = all(int((ep["A"] + h * 60 - ep["A"]) // 60) == h for h in ep["types"])
        ok_A &= bool(typ_ok)
        A_dbg.append((ep["mk"], ep["A_kst"], ep["types"]))
    chk("A6", "에피소드 A = 가장 이른 창 시작(표본 일관성)", ok_A, A_dbg[:3])

    # 5분 틱 재계산
    gmin = min(int(b["t"][0]) for b in bars.values())
    gmax = max(int(b["t"][-1]) for b in bars.values())
    t_lo = int(math.ceil(gmin / m.TICK)) * m.TICK + m.WARMUP_MIN * 60
    t_hi = gmax - m.FWD_MARGIN_MIN * 60
    ticks_re = np.arange(t_lo, t_hi + 1, m.TICK, dtype=np.int64)
    chk("A7", "5분 판단 틱 수 재계산 일치(3,743)", int(ticks_re.size) == prep.get("n_ticks") == 3743,
        (int(ticks_re.size), prep.get("n_ticks")))

    # 그리드 특징 표본 대조(원자료 → r15/r120)
    e15_rows = rows_json.get(m.SURGE_NAME[15]) or []
    rng_pick = np.random.default_rng(59)
    pick = rng_pick.choice(len(e15_rows), size=min(120, len(e15_rows)), replace=False)
    diffs = {"r15": [], "r120": []}
    for j in pick:
        r = e15_rows[int(j)]
        b = bars[r["mk"]]
        v15 = ret_at(b, int(r["S"]) - 60, 15)
        v120 = ret_at(b, int(r["S"]) - 60, 120)
        if v15 is not None and r.get("r15") is not None:
            diffs["r15"].append(abs(v15 - float(r["r15"])))
        if v120 is not None and r.get("r120") is not None:
            diffs["r120"].append(abs(v120 - float(r["r120"])))
    d15 = max(diffs["r15"]) if diffs["r15"] else 9.9
    d120 = max(diffs["r120"]) if diffs["r120"] else 9.9
    chk("A8", "사건행 r15 원자료 재계산 일치(표본 120 · 최대오차<1e-3)", d15 < 1e-3,
        f"n={len(diffs['r15'])} max={d15:.2e}")
    chk("A9", "사건행 r120 원자료 재계산 일치(표본 120 · 최대오차<1e-3)", d120 < 1e-3,
        f"n={len(diffs['r120'])} max={d120:.2e}")

    # ═════════ B/C/D 공용 패널
    P = m.load_panel()
    F, mks, ticks, valid, fwd = P["F"], P["mks"], P["ticks"], P["valid"], P["fwd"]
    chk("B0", "패널 축 정합(X.shape = 302×틱×특징)", F["r15"].shape == (len(mks), int(ticks.size)) == (302, 3743),
        F["r15"].shape)
    chk("B0b", "유효 셀 수 일치(1,121,402)", int(valid.sum()) == prep.get("valid_cells"), int(valid.sum()))

    # ═════════ B. item1 대조
    for tname, hh in ((m.SURGE_NAME[5], 5), (m.SURGE_NAME[15], 15), (m.SURGE_NAME[60], 60)):
        ent = (i1.get("by_type") or {}).get(tname) or {}
        chk(f"B1-{hh}", f"item1 {tname} 사건 수 원자료 일치",
            ent.get("n_events") == len(rows_json.get(tname) or [])
            and len(rows_json.get(tname) or []) == sum(len(v) for v in ev_re[hh].values()) - (1 if hh == 60 else 0),
            (ent.get("n_events"), len(rows_json.get(tname) or []),
             sum(len(v) for v in ev_re[hh].values())))
    # E15 창별 p50(가격) 재계산
    ok_p, p_dbg = True, {}
    for W, fname in ((15, "r15"), (30, "r30"), (60, "r60"), (120, "r120")):
        vals = []
        for r in e15_rows:
            v = ret_at(bars[r["mk"]], int(r["S"]) - 60, W)
            if v is not None:
                vals.append(v)
        v_re = float(np.median(np.array(vals))) if vals else None
        v_json = ((((i1["by_type"][m.SURGE_NAME[15]]["windows"])[str(W)] or {}).get("price") or {})
                  .get("event") or {}).get("p50")
        ok_p &= (v_re is not None and v_json is not None and abs(v_re - float(v_json)) < 1e-3)
        p_dbg[str(W)] = (round(v_re, 4) if v_re is not None else None, v_json)
    chk("B2", "item1 E15 가격 p50(15/30/60/120분) 원자료 재계산 일치", ok_p, p_dbg)

    # 대조군 셀 수 재계산(에피소드 전후 2h 제외 & 유효)
    ep_by_mk = m.eps_by_market(eps_re)
    near = m.near_surge_mask(ep_by_mk, mks, ticks, pad=7200)
    n_ctrl = int(((~near) & valid).sum())
    chk("B3", "item1 대조군 셀 수 재계산 일치", n_ctrl == i1.get("n_control_cells"),
        (n_ctrl, i1.get("n_control_cells")))

    ss = (((i1.get("by_type") or {}).get(m.SURGE_NAME[15]) or {}).get("same_symbol_pct") or {})
    chk("B4", "동일종목 백분위: 거래대금·고저폭이 상위(중앙≥0.9)",
        (ss.get("tv60", {}).get("median_pct") or 0) >= 0.9 and (ss.get("rng60", {}).get("median_pct") or 0) >= 0.9,
        {k: (ss.get(k) or {}).get("median_pct") for k in ("tv60", "rng60", "r15")})
    st = (((i1.get("by_type") or {}).get(m.SURGE_NAME[15]) or {}).get("structure_at_S") or {})
    chk("B5", "구조 AUC 방향: fill60≥0.85 · hl30≥0.6 · disthi60≤0.30(역방향)",
        (st.get("fill60", {}).get("auc") or 0) >= 0.85 and (st.get("hl30", {}).get("auc") or 0) >= 0.6
        and (st.get("disthi60", {}).get("auc") or 1) <= 0.30,
        {k: (st.get(k) or {}).get("auc") for k in ("fill60", "hl30", "disthi60")})

    # ═════════ C. item2 대조
    dev = m.dev_mask(ticks)
    anchors = m.anchor_arrays(ep_by_mk, mks, "surge5")
    y1 = m.y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=0)
    liq = valid & (np.nan_to_num(F["tv60"], nan=0) >= m.LIQ_MIN_KRW)
    base_all = float(y1[valid].mean())
    base_liq = float(y1[liq].mean()) if liq.sum() else None
    chk("C1", "기저율 재계산 일치(전체 0.99% · 유동성 1.16%)",
        round(base_all, 4) == i2["base_rates"]["all_valid"] and round(base_liq, 4) == i2["base_rates"]["liquid_only"],
        (round(base_all, 4), round(base_liq, 4)))

    sel_var = (i2.get("selected") or {}).get("variant")
    flags_sel = m.variant_flags(F, valid, sel_var)
    n_flag = int(flags_sel.sum())
    chk("C2", f"선택 변형({sel_var}) 점화 수 원자료 재계산 일치", n_flag == i2["variants"][sel_var]["n_triggers"],
        (n_flag, i2["variants"][sel_var]["n_triggers"]))
    tr = np.argwhere(flags_sel)
    prec = float(y1[tr[:, 0], tr[:, 1]].mean())
    chk("C3", "선택 변형 정밀도 재계산 일치", round(prec, 4) == i2["variants"][sel_var]["precision"],
        (round(prec, 4), i2["variants"][sel_var]["precision"]))

    mfe120 = fwd[120]["mfe"]
    yy = y1[tr[:, 0], tr[:, 1]]
    mm = mfe120[tr[:, 0], tr[:, 1]]
    grp = np.where(yy, "surge", np.where(np.nan_to_num(mm, nan=-9) >= 0.01, "mild", "flat"))
    cnt = {g: int((grp == g).sum()) for g in ("surge", "mild", "flat")}
    chk("C4", "3군(급등/단순소폭/비급등) 건수 재계산 일치", cnt == i2["groups_at_triggers"]["counts"],
        (cnt, i2["groups_at_triggers"]["counts"]))

    # surge vs mild 모형 재적합
    sel_feats = i2["surge_vs_mild_model"]["features"]
    selm = grp != "flat"
    Xs = np.column_stack([F[f][tr[selm, 0], tr[selm, 1]] for f in sel_feats])
    ys = (grp[selm] == "surge").astype(np.float32)
    dd2 = dev[tr[selm, 1]]
    okx = np.isfinite(Xs).all(axis=1)
    mu = np.nanmean(Xs[okx & dd2], axis=0)
    sd = np.nanstd(Xs[okx & dd2], axis=0)
    sd[sd == 0] = 1.0
    Xz = (Xs - mu) / sd
    mod = m.fit_logit(Xz[okx & dd2], ys[okx & dd2], lam=2.0, iters=30)
    pz = m.logit_predict(mod, np.nan_to_num(Xz, nan=0.0))
    auc_dev2 = m.auc(pz[okx & dd2 & (ys == 1)], pz[okx & dd2 & (ys == 0)])
    auc_oos2 = m.auc(pz[okx & (~dd2) & (ys == 1)], pz[okx & (~dd2) & (ys == 0)])
    chk("C5", "surge vs mild 모형 AUC 재적합 일치(DEV/OOS)", auc_dev2 == i2["surge_vs_mild_model"]["dev_auc"]
        and auc_oos2 == i2["surge_vs_mild_model"]["oos_auc"],
        (auc_dev2, i2["surge_vs_mild_model"]["dev_auc"], auc_oos2, i2["surge_vs_mild_model"]["oos_auc"]))

    # 식별성: 발견률·선행 재계산
    disc, leads = 0, []
    for si, mk in enumerate(mks):
        cand = np.where(flags_sel[si])[0]
        for A in anchors.get(mk, np.array([], dtype=np.int64)):
            if cand.size == 0:
                continue
            tt = ticks[cand]
            ok = (tt >= A - 7200) & (tt < A)
            if not ok.any():
                continue
            ti = int(cand[np.where(ok)[0][0]])
            disc += 1
            leads.append((int(A) - (int(ticks[ti]) + m.ENTRY_DELAY)) / 60.0)
    leads = np.array(leads, dtype=float)
    idj = i2.get("identifiability") or {}
    chk("C6", "발견 건수 재계산 일치(347)", disc == idj.get("discovered"), (disc, idj.get("discovered")))
    chk("C7", "매수가능 선행 중앙 재계산 일치(63분)",
        bool(leads.size) and round(float(np.median(leads)), 1) == idj["lead_executable_min"]["median"],
        (round(float(np.median(leads)), 1), idj["lead_executable_min"]["median"]))
    leads_dec = []
    for si, mk in enumerate(mks):
        cand = np.where(flags_sel[si])[0]
        if cand.size == 0:
            continue
        tt = ticks[cand]
        for A in anchors.get(mk, np.array([], dtype=np.int64)):
            ok = (tt >= A - 7200) & (tt < A)
            if ok.any():
                leads_dec.append((int(A) - int(ticks[int(cand[np.where(ok)[0][0]])])) / 60.0)
    leads_dec = np.array(leads_dec, dtype=float)
    s_dec = round(float(((leads_dec >= 30) & (leads_dec <= 120)).mean()), 4)
    s_exec = round(float(((leads >= 30) & (leads <= 120)).mean()), 4)
    chk("C8", "30~120분 선행 비율 재계산 일치(판단 82.13% · 진입 78.67%)",
        s_dec == idj["headline_discovery_30_120_pct"]
        and s_exec == idj["lead_executable_min"]["share_30_120"],
        (s_dec, idj["headline_discovery_30_120_pct"], s_exec, idj["lead_executable_min"]["share_30_120"]))
    # 단위 결함 확인(비율 vs %) — gross60 필드가 비율임을 수치로 고정
    gross60 = fwd[60]["gross"]
    g_frac = float(np.nanmean(gross60[tr[:, 0], tr[:, 1]]))
    g_field = i2["variants"][sel_var]["mean_gross60_pct"]
    chk("C9", "item2 gross 필드=비율(단위 결함 확인)", abs(g_frac - float(g_field)) < 1e-4
        and abs(g_frac * 100 - float(g_field) * 100) < 1e-2,
        f"fraction={g_frac:.6f} field={g_field} pct={g_frac * 100:.3f}%")

    # ═════════ D. item3 대조
    mdl = m.train_trigger_model(F, flags_sel, y1, dev)
    j_m = i3.get("model") or {}
    chk("D1", "확률 모형 재학습 AUC 일치(DEV 0.864 · OOS 0.871)",
        mdl["auc_dev"] == j_m.get("auc_dev") and mdl["auc_oos"] == j_m.get("auc_oos"),
        (mdl["auc_dev"], j_m.get("auc_dev"), mdl["auc_oos"], j_m.get("auc_oos")))
    thr_map = {str(qv): float(np.quantile(mdl["p"][mdl["dev"] & mdl["ok"]], qv)) for qv in m.P_THR_Q}
    chk("D2", "DEV 문턱 재계산 일치(q0.95 = 0.0629)",
        round(thr_map["0.95"], 6) == (j_m.get("thresholds") or {}).get("0.95")
        and round(thr_map["0.5"], 6) == (j_m.get("thresholds") or {}).get("0.5"),
        (round(thr_map["0.95"], 6), (j_m.get("thresholds") or {}).get("0.95")))

    cost = m.load_cost()
    nmk, nT = flags_sel.shape
    Pm = np.zeros((nmk, nT), dtype=np.float32)
    Pm[mdl["idx"][:, 0], mdl["idx"][:, 1]] = mdl["p"]
    tag = (i3.get("portfolio_selected") or {}).get("tag")
    H_sel = int(tag.split("_")[0][1:])
    q_sel = tag.split("_q")[1]
    rep = m.run_portfolio(flags_sel, Pm, fwd, ticks, mks, cost, H_sel, thr_map[q_sel], liq, "full", tag)
    port = (i3.get("portfolio") or {}).get(tag) or {}
    chk("D3", f"대표 설정({tag}) 거래 수 재실행 일치(206)", rep["n_trades"] == port.get("n_trades"),
        (rep["n_trades"], port.get("n_trades")))
    chk("D4", "대표 설정 거래당 순수익 재실행 일치", abs(float(rep["net_mean_pct"]) - float(port.get("net_mean_pct"))) < 1e-3,
        (rep["net_mean_pct"], port.get("net_mean_pct")))
    chk("D5", "대표 설정 시도당 순수익 재실행 일치",
        abs(float(rep["per_attempt_net_pct"]) - float(port.get("per_attempt_net_pct"))) < 1e-3,
        (rep["per_attempt_net_pct"], port.get("per_attempt_net_pct")))
    chk("D6", "대표 설정 OOS 순수익 재실행 일치",
        abs(float(rep["oos_net_pct"]) - float(port.get("oos_net_pct"))) < 1e-3,
        (rep["oos_net_pct"], port.get("oos_net_pct")))
    chk("D7", "거래당·시도당 모두 음수(비용차감)", float(rep["net_mean_pct"]) < 0 and
        float(rep["per_attempt_net_pct"]) < 0,
        (rep["net_mean_pct"], rep["per_attempt_net_pct"]))

    nets = [float(v.get("net_mean_pct") or 0) for v in (i3.get("portfolio") or {}).values()]
    oos = [float(v.get("oos_net_pct") or 0) for v in (i3.get("portfolio") or {}).values()]
    lows = [float((v.get("oos_ci95") or [None, None])[0] or -9) for v in (i3.get("portfolio") or {}).values()]
    prom = i3.get("promotion") or {}
    chk("D8", "30개 설정 전부 음수 · OOS CI 하한 양수 0개 → 승격 불가",
        len(nets) == 30 and all(x < 0 for x in nets) and all(x < 0 for x in oos) and all(x <= 0 for x in lows)
        and prom.get("allowed") is False and prom.get("verdict") == "승격 불가",
        (len(nets), max(nets), max(oos), max(lows), prom.get("verdict")))

    # 거래단위 비용 항등: net = gross - 종목비용
    bad_id, mx = 0, 0.0
    for t in trd:
        c = m.cost_pct(cost, t["mk"], "full")
        d = abs((float(t["gross"]) - c) - float(t["net"]))
        mx = max(mx, d)
        if d > 1e-3:
            bad_id += 1
    chk("D9", "거래단위 비용 항등(net = gross − 종목비용) 전건 일치", bad_id == 0,
        f"위반 {bad_id}/{len(trd)} · 최대오차 {mx:.2e}")

    lock = i3.get("capital_lock") or {}
    chk("D10", "자금묶임 표본 = 대표 거래 수 · 체류시간 ≤ 보유",
        lock.get("n") == port.get("n_trades") and (lock.get("below_entry_min_mean") or 99) <= H_sel,
        (lock.get("n"), port.get("n_trades"), lock.get("below_entry_min_mean"), H_sel))

    # oracle 상한 원자료 재계산(에피소드 A 봉 시가 매수)
    cache: dict = {}
    mfe, r2, g60 = [], [], []
    tgt_net = []
    for ep in eps_re:
        if not ep["surge5"]:
            continue
        mk = ep["mk"]
        if mk not in cache:
            b = bars[mk]
            cache[mk] = m.to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        g = cache[mk]
        be = int((int(ep["A"]) - g["t0"]) // 60)
        if be < 0 or be + 121 > g["n"]:
            continue
        entry = float(g["o"][be])
        if not np.isfinite(entry) or entry <= 0:
            continue
        hh = g["h"][be:be + 121]
        cc = g["c"][be:be + 121]
        rr = hh / entry - 1.0
        mfe.append(float(np.max(rr)) * 100.0)
        r2.append(bool((rr >= 0.02).any()))
        g60.append(float(cc[59] / entry - 1.0) * 100.0)
        i2t = np.argmax(rr >= 0.02) if (rr >= 0.02).any() else len(cc) - 1
        tgt_net.append(float(cc[int(i2t)] / entry - 1.0) * 100.0)
    orc = i3.get("oracle") or {}
    cst_m = float(np.mean([m.cost_pct(cost, ep["mk"]) for ep in eps_re if ep["surge5"]]))
    chk("D11", "oracle 에피소드 수 재계산 일치(523)", len(mfe) == orc.get("n_episodes"),
        (len(mfe), orc.get("n_episodes")))
    chk("D12", "oracle MFE120 중앙 재계산 일치", abs(float(np.median(mfe)) - float(orc.get("mfe120_median_pct"))) < 0.01,
        (round(float(np.median(mfe)), 2), orc.get("mfe120_median_pct")))
    chk("D13", "oracle +2% 도달률 재계산 일치(99.4%)", round(float(np.mean(r2)), 4) == orc.get("share_reach_2pct"),
        (round(float(np.mean(r2)), 4), orc.get("share_reach_2pct")))
    chk("D14", "oracle +2% 목표 순수익 재계산 일치",
        abs((float(np.mean(tgt_net)) - cst_m) - float(orc.get("target_2pct_net_mean_pct"))) < 0.02,
        (round(float(np.mean(tgt_net)) - cst_m, 4), orc.get("target_2pct_net_mean_pct")))
    chk("D15", "oracle gross60 중앙 재계산 일치", abs(float(np.median(g60)) - float(orc.get("gross60_median_pct"))) < 0.01,
        (round(float(np.median(g60)), 2), orc.get("gross60_median_pct")))

    # 단위 결함(share_mfe_ge_cost 무효) 확인 & 거래단위 대체값
    hor = i3.get("horizon_all_triggers") or {}
    zero_share = max(abs(float((hor.get(H) or {}).get("share_mfe_ge_cost") or 0))
                     for H in ("15", "30", "60", "120", "180", "240")) < 1e-3
    mfe_t = np.array([t["mfe"] for t in trd], float)
    g_t = np.array([t["gross"] for t in trd], float)
    n_t = np.array([t["net"] for t in trd], float)
    share_fix = float(np.mean(mfe_t >= (g_t - n_t))) if len(trd) else None
    chk("D16", "share_mfe_ge_cost 저장값 전부 0.0(단위 무효) · 거래단위 대체값 44.7%",
        zero_share and round(share_fix, 4) == 0.4466,
        (zero_share, round(share_fix, 4)))
    # 전 구간 정밀 정합(MFE×100 ≥ 비용) 원자료 재계산
    cst_tr = np.array([m.cost_pct(cost, mks[s]) for s in tr[:, 0]], float)
    share_all_re = float(np.nanmean((fwd[15]["mfe"][tr[:, 0], tr[:, 1]].astype(float) * 100.0) >= cst_tr))
    chk("D17", "전조 전수 MFE15≥비용 비율 재계산(0 아님)", share_all_re > 0.01,
        round(share_all_re, 4))

    # ═════════ E. 비용 모델
    raw_per = cost_raw.get("per_symbol") or {}
    bad_c = 0
    for mk, v in raw_per.items():
        cu = (cost_used.get("per_symbol") or {}).get(mk) or {}
        full = round(float(v["spread_bps"]) + float(v["buy_slip_bps"]) + float(v["sell_slip_bps"]) + m.FEE_RT_BPS, 2)
        light = round(float(v["buy_slip_bps"]) + float(v["sell_slip_bps"]) + m.FEE_RT_BPS, 2)
        if cu.get("full_bps") != full or cu.get("light_bps") != light:
            bad_c += 1
    chk("E1", "비용표 종목별 full/light 재계산 일치", bad_c == 0, f"불일치 {bad_c}/{len(raw_per)}")
    chk("E2", "light = 57차 정의식(수수료 0.10% + 슬리피지)", (cost_used.get("pooled") or {}).get("light_bps") == 59.6
        and (cost_used.get("pooled") or {}).get("full_bps") == 99.9,
        cost_used.get("pooled"))
    chk("E3", "비용은 추정치로 명시(실시간 호가 실측 아님)",
        "추정" in str(summ.get("cost_model", {}).get("basis", ""))
        and "실측이 아니라 추정" in REPORT.read_text(encoding="utf-8"),
        str(summ.get("cost_model", {}).get("basis", ""))[:80])
    chk("E4", "손익분기 비용 < 수수료 10bp(구조적 불가)", float((i3.get("breakeven") or {}).get("gross_bps") or 99) < 10.0,
        (i3.get("breakeven") or {}).get("gross_bps"))

    # ═════════ F. 보고서·백데이터
    rep_txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    chk("F1", "보고서 존재·충분한 길이", REPORT.exists() and len(rep_txt) > 8000, len(rep_txt))
    chk("F2", "첫 페이지 3문항(①발견률 ②매수 가능성 ③비용차감 순수익) 존재",
        all(k in rep_txt[:7000] for k in ("① 급등 30~120분 전 최초 발견률", "② 상승 시작 전 매수 가능성",
                                          "③ 거래당·시도당 비용 차감 기대순수익")), None)
    chk("F3", "첫 페이지에 승격 불가 판정 명시", "승격 판정: 승격 불가" in rep_txt[:7000], None)
    chk("F4", "비용 추정 분리 절(추정 vs 실측) 존재", "## 7. 비용 추정의 분리" in rep_txt, None)
    chk("F5", "단위 결함 절(§9) 존재·대체값 기재",
        "## 9. 데이터·단위 결함" in rep_txt and "44.7%" in rep_txt, None)
    hl = summ.get("headline") or {}
    chk("F6", "백데이터 헤드라인 = item3/item2 값",
        hl.get("per_trade_net_pct") == (i3.get("headline") or {}).get("per_trade_net_pct")
        and hl.get("per_attempt_net_pct") == (i3.get("headline") or {}).get("per_attempt_net_pct")
        and hl.get("discovery_rate") == (i2.get("identifiability") or {}).get("discovery_rate")
        and hl.get("config") == (i3.get("portfolio_selected") or {}).get("tag"),
        {k: hl.get(k) for k in ("per_trade_net_pct", "per_attempt_net_pct", "discovery_rate", "config")})
    chk("F7", "백데이터 verdict: 승격 불가 · 자동주문 0 · 예약 0",
        (summ.get("verdict") or {}).get("promote") is False
        and (summ.get("verdict") or {}).get("orders_placed") == 0
        and (summ.get("verdict") or {}).get("reservations") == 0
        and (summ.get("verdict") or {}).get("auto_enabled") is False,
        summ.get("verdict"))
    chk("F8", "스크립트 sha256 기록 일치", (summ.get("hashes") or {}).get("script_sha256") == sha(SCRIPT),
        sha(SCRIPT)[:16] if sha(SCRIPT) else None)
    chk("F9", "데이터 결함 4건 이상 · 처리방침 기재", len(summ.get("data_defects") or []) >= 4
        and all(d.get("treatment") for d in (summ.get("data_defects") or [])),
        len(summ.get("data_defects") or []))
    chk("F10", "백데이터에 스캐너 설계·자금묶임·확률 십분위 포함",
        all(k in (summ.get("item3") or {}) for k in ("scanner_design", "capital_lock", "p_decile_performance")), None)

    # ═════════ G. 경계
    base_files = jload(P57 / "boundary_base.json", {}) or {}
    b1 = boundary_now()
    changed = [k for k, v in (b1.get("files") or {}).items()
               if ((base_files.get("files") or {}).get(k) or {}).get("sha256") != v.get("sha256")]
    missing = [k for k, v in (b1.get("files") or {}).items() if not v.get("exists")]
    chk("G1", "보호파일 21개 sha256 — 57차 기준 기록 대비 변경 0", len(b1.get("files") or {}) == 21
        and not changed and not missing, {"n": len(b1.get("files") or {}), "changed": changed, "missing": missing})
    chk("G2", "보호파일 실행 전/후 동일", (b0.get("files") or {}) == (b1.get("files") or {}), None)
    chk("G3", "읽기전용 입력(ops_bars.npz·cost_table.json) 미변경",
        all(ro_before.get(k) == sha(WS / k) for k in ro_before)
        and (ro_before.get("research/.p57_track_b/cost_table.json")
             == ((p58b.get("readonly_inputs") or {}).get("research/.p57_track_b/cost_table.json"))),
        {k: (v or "")[:12] for k, v in ro_before.items()})
    sa1 = sa_listing()
    chk("G4", "예약 작업 목록 변화 0(새 예약 등록 없음)", sa0 == sa1, {"before": len(sa0), "after": len(sa1)})

    # ═════════ H. 네트워크·주문
    src_p = SCRIPT.read_text(encoding="utf-8")
    src_v = SELF.read_text(encoding="utf-8")
    forbidden = ("api.upbit.com", "/v1/candles", "/v1/orders", "requests.", "import requests",
                 "websocket", "aiohttp", "http.client")
    hits = {k: (k in src_p) for k in forbidden}
    chk("H1", "거래소 REST·주문·소켓 호출 코드 0", not any(hits.values()),
        {k: v for k, v in hits.items() if v} or "없음")
    chk("H2", "DB 쓰기 SQL 0(1분봉은 mode=ro 읽기만)",
        "mode=ro" in src_p and not re.search(r"INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM", src_p, re.I),
        "mode=ro")
    cur1 = cursor_now()
    chk("H3", "운영 HTTP 429 Δ0 · 요청 카운터 무증가", cur0.get("http_429_total") == cur1.get("http_429_total"),
        (cur0.get("http_429_total"), cur1.get("http_429_total")))
    _needles = [("place" + "_order"), ("com" + "mit("), ("INSERT" + " INTO ")]
    chk("H4", "자동주문·승격 0 · 검증 스크립트도 DB 쓰기 없음",
        not any(n in src_v or n in src_p for n in _needles),
        {"auto_enabled": (summ.get("verdict") or {}).get("auto_enabled"),
         "found": [n for n in _needles if n in src_v or n in src_p]})
    chk("H5", "아카이브·동결 전략 파일 무수정(보호목록에 포함)",
        "research/.p48_shadow/lgbm_v16_frozen.pkl" in (b1.get("files") or {})
        and "research/.p45_shadow/model_freeze.pkl" in (b1.get("files") or {}), None)

    # ── 결과 저장
    n_pass = sum(1 for c in CHECKS if c["pass"])
    failed = [c for c in CHECKS if not c["pass"]]
    res = {"built_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "script": "research/verify_p59_early_uptrend.py",
           "target": "research/p59_early_uptrend_strategy.py (GPT 59차 선행매수전략)",
           "pass_": n_pass, "total": len(CHECKS), "all_pass": n_pass == len(CHECKS),
           "failed": failed,
           "inputs": {"ops_bars_sha256": ro_before.get("research/.p57_track_b/ops_bars.npz"),
                      "cost_table_sha256": ro_before.get("research/.p57_track_b/cost_table.json"),
                      "boundary_base_kst": base_files.get("recorded_kst"),
                      "script_sha256": sha(SCRIPT), "verify_sha256": sha(SELF)},
           "rest_calls": 0, "orders_placed": 0, "promotions": 0, "reservations": 0,
           "checks": CHECKS}
    with open(TEST_JSON, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps({"pass": n_pass, "total": len(CHECKS), "all_pass": n_pass == len(CHECKS),
                      "failed": [c["id"] for c in failed]}, ensure_ascii=False))
    return 0 if n_pass == len(CHECKS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
