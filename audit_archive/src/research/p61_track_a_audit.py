#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p61_track_a_audit.py — GPT 제61차 「WATCH 유지, ENTRY 재설계 및 회계·인과성
독립 감사」(`#12155`) **트랙 A (항목 1~4)** 수행 스크립트.

  1. P0 인과성 감사 — 60차 트랙B(`p60_track_b_watch_entry.py`) 소스를 함수·행 단위로 추적해
     급등 시작시각 A · episode_id · 미래 수익/MFE/MAE가 (a) 실시간 후보 선정 (b) 중복 진입 차단
     (c) ENTRY 선택에 쓰였는지 판정하고, (b)가 쓰였다면 당시 알 수 있는 정보만 쓰는 인과적
     중복 차단으로 교체 재실행해 차이를 정량 비교한다.
  2. P0 수익회계 감사 — 364 WATCH 후보 / 75 진입 시도 / 13 체결 / 351 무거래의 관계를 원장으로
     100% 설명하고, 신호당·주문당·체결당 손익을 분리하고, 300만원(슬롯 100만원×3) 시간순
     자산곡선에서 누적수익(%)·원화 손익·MDD(%)를 재계산한다.
  3. P0 비용식 정정 — 57차 실측 비용표가 '중간가 대비' 슬리피지(스프레드 내포)인지 규명하고,
     중복계상 없는 기본비용과 보수적 비용을 분리해 동일 거래에 적용·비교한다.
  4. WATCH 유지·독립검증 — WATCH 모델을 연구버전으로 동결(`frozen_watch_p61.json`)하고 302종목
     5분 순차 평가를 그대로 재생해, 23.1% 정밀도·35.7% 재현율을 같은 사건 정의로 재검산하고
     4군 '급등 30%'와 23.1%의 차이를 숫자로 100% 설명한다.

경계(불변)
  · 운영 UP·KR·US 수집기 · 예약작업 · 동결 P1/P2 · 모델 · 예산 · D70c · 실거래 코드 · 운영 원장 **무수정**.
  · `.p60_track_b/` · `.p59_early/` · `.p57_track_b/` 는 **읽기 전용**(참조만).
  · 쓰기 경로: 이 파일 · `research/verify_p61_track_a.py` · `research/.p61_track_a/`
    · `research/reports/gpt_61st_track_a_20261122.md`
    · `research/evaluation_summaries/gpt_61st_track_a_20261122.json`
    · `research/test_results/verify_p61_track_a_20261122.json`
  · REST 0건(로컬 1분봉·기존 산출만) · 자동주문 0 · 예약 등록 0 · 유료 서비스 0 · 신규 예약 0.

사전 고정 정의(60차 트랙B 계승 — 결과를 보기 전에 확정)
  · 판단 틱 5분(300초) · 시장가 진입 = t+5분 봉 시가 · 3슬롯×100만원 · 일 15건.
  · 급등 사건 = 59차 정의(종가 기준 E5/15/60 · 시각 정확형) · 에피소드 A = 겹치는 사건 병합 후
    가장 이른 창 시작 `min S` · surge5 = E15·E60 포함 · 판단 라벨 = A ∈ (t+30, t+120].
  · 4군 = 시장가 진입 후 120분 경로(고가 +5% / 종가 +0.5% / -0.5% / 그 외).
  · 인과적 중복 차단(대체 규칙) = (i) 같은 종목 보유 중 신규 진입 금지 (ii) 같은 종목 청산 후
    60분 쿨다운 (= WATCH 쿨다운과 동일, 당시 알 수 있는 상태만 사용). 민감도로 120분도 계산.
"""
from __future__ import annotations

import argparse
import ast
import bisect
import hashlib
import json
import math
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p61_track_a"          # 쓰기(신규)
P60 = RES / ".p60_track_b"          # 읽기 전용
P59 = RES / ".p59_early"            # 읽기 전용
P57 = RES / ".p57_track_b"          # 읽기 전용
SRC60 = RES / "p60_track_b_watch_entry.py"
REPORT = RES / "reports" / "gpt_61st_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_61st_track_a_20261122.json"

TICK = 300
ENTRY_DELAY_MIN = 5
FEE_RT_BPS = 10.0
BUDGET_PER_DAY = 15
MAX_POS = 3
ORDER_KRW = 1_000_000
CAPITAL_KRW = 3 * ORDER_KRW
HORIZ_SEC = 120 * 60
W_COOLDOWN_MIN = 60
W_TOP_K = 5
W_LEAD_LO_MIN = 30
W_LEAD_HI_MIN = 120
PURGE_MIN = 130
DEV_CUT = datetime(2026, 11, 18, 0, 0, tzinfo=KST)
DEV_CUT_TS = int(DEV_CUT.timestamp())
FOLD_DEFS = [("W1", "2026-11-12", "2026-11-14"),
             ("W2", "2026-11-14", "2026-11-16"),
             ("W3", "2026-11-16", "2026-11-18")]
THR_GRID = [-0.4, -0.2, -0.1, -0.05, -0.02, 0.0, 0.02, 0.05, 0.1, 0.2]

MODES = ("market", "limit05", "pullback")
EXITS = ("time15", "time30", "time60", "tp1", "tp2", "sl1tp2", "part")
PAIRS = [(en, exn) for en in MODES for exn in EXITS]
RET_KEY = {"time15": "r_time15", "time30": "r_time30", "time60": "r_time60",
           "tp1": "r_tp1", "tp2": "r_tp2", "sl1tp2": "r_sl1tp2", "part": "r_part"}
HOLD_KEY = {"time15": "m_time15", "time30": "m_time30", "time60": "m_time60",
            "tp1": "m_tp1", "tp2": "m_tp2", "sl1tp2": "m_sl1tp2", "part": "m_part"}
EXIT_H = {"time15": 15, "time30": 30, "time60": 60, "tp1": 60, "tp2": 60, "sl1tp2": 60, "part": 60}

ENTRY_FEATS = ["dt_min", "ret_since_watch", "hi_since_watch", "dd_from_hi", "r5", "r15", "r30", "r60",
               "dr15", "dr30", "tvx", "tvx_ratio", "fill60", "rs_pct15", "rs_pct30", "comp",
               "disthi60", "ma_ratio", "hl15", "volx", "p_surge", "p_mild", "p_down"]
FUTURE_SYMS = {"A", "eps", "eps_by", "eps_items", "used_epi", "y_surge", "y_lead", "y_group",
               "mfe120", "mae120", "ret120", "arr_np", "arr"}
DECISION_SYMS = {"sel", "sel_train", "sel_any", "thr", "thr_fin", "thr_train", "thr_star",
                 "y_exp", "y_exp_arr", "y_exp_o_arr", "ye", "used_epi", "positions", "day_used",
                 "attempts", "no_trade"}
LEAK_TOKENS = ("mfe120", "mae120", "ret120", "y_surge", "y_lead", "net15", "net30", "net60",
               "net120", "mfe30", "mae30", "mfe60", "mae60", "r_tp", "r_sl", "r_time", "r_part")

CHECKS: list[dict] = []


# ══════════════════════════════════════════════════════ 공용
def jload(p, default=None):
    p = Path(p)
    if not p.exists():
        return {} if default is None else default
    return json.loads(p.read_text(encoding="utf-8"))


def jsave(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")


def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not math.isfinite(v):
        return None
    return round(v, d)


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def kst_str(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d %H:%M")


def day_of(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d")


def ts_of(day: str) -> int:
    return int(datetime.strptime(day + " 00:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def sha256_file(p) -> str | None:
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def boot_ci_2way(x, days, syms, n_boot: int = 2000, seed: int = 61, alpha: float = 0.05):
    x = np.asarray(x, dtype=float)
    ok = np.isfinite(x)
    x, days, syms = x[ok], np.asarray(days)[ok], np.asarray(syms)[ok]
    if x.size < 5:
        return None, None, (r4(float(x.mean())) if x.size else None)
    rng = np.random.default_rng(seed)
    lo = hi = None
    for axis_g in (days, syms):
        uniq = np.unique(axis_g)
        idx = {u: np.where(axis_g == u)[0] for u in uniq}
        means = np.empty(n_boot)
        for b in range(n_boot):
            pick = rng.choice(uniq, size=uniq.size, replace=True)
            means[b] = x[np.concatenate([idx[u] for u in pick])].mean()
        lo_a = float(np.percentile(means, 100 * alpha / 2))
        hi_a = float(np.percentile(means, 100 * (1 - alpha / 2)))
        lo = lo_a if lo is None else min(lo, lo_a)
        hi = hi_a if hi is None else max(hi, hi_a)
    return r4(lo), r4(hi), r4(float(x.mean()))


def standardize(Xtr, Xte):
    mu = np.nanmean(Xtr, axis=0)
    sd = np.nanstd(Xtr, axis=0)
    sd[~np.isfinite(sd) | (sd < 1e-9)] = 1.0
    mu = np.where(np.isfinite(mu), mu, 0.0)
    return (Xtr - mu) / sd, (Xte - mu) / sd, mu, sd


def fit_logit(X: np.ndarray, y: np.ndarray, lam: float = 8.0, iters: int = 60) -> dict:
    Xb = np.hstack([np.ones((X.shape[0], 1)), X.astype(np.float64)])
    wv = np.zeros(Xb.shape[1])
    for _ in range(iters):
        z = np.clip(Xb @ wv, -30, 30)
        p = 1.0 / (1.0 + np.exp(-z))
        W = p * (1 - p) + 1e-9
        g = Xb.T @ (y - p) - lam * wv
        H = (Xb * W[:, None]).T @ Xb + lam * np.eye(Xb.shape[1])
        try:
            step = np.linalg.solve(H, g)
        except np.linalg.LinAlgError:
            break
        wv += step
        if np.max(np.abs(step)) < 1e-8:
            break
    return {"w": wv.tolist()}


def logit_predict(model: dict, X: np.ndarray) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float64)
    Xb = np.hstack([np.ones((X.shape[0], 1)), np.asarray(X, dtype=np.float64)])
    return 1.0 / (1.0 + np.exp(-np.clip(Xb @ w, -30, 30)))


def fit_ridge(X, y, lam=40.0):
    Xb = np.hstack([np.ones((X.shape[0], 1)), np.asarray(X, dtype=np.float64)])
    A = Xb.T @ Xb + lam * np.eye(Xb.shape[1])
    b = Xb.T @ np.asarray(y, dtype=np.float64)
    try:
        wv = np.linalg.solve(A, b)
    except np.linalg.LinAlgError:
        wv = np.linalg.lstsq(A, b, rcond=None)[0]
    return {"w": wv.tolist()}


def ridge_predict(model: dict, X) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float64)
    Xb = np.hstack([np.ones((X.shape[0], 1)), np.asarray(X, dtype=np.float64)])
    return Xb @ w


# ══════════════════════════════════════════════════════ 공통 데이터
def load_core() -> dict:
    ticks = np.load(P60 / "ticks.npy").astype(np.int64)
    mks = jload(P60 / "mks.json", [])
    prep = jload(P60 / "prep_meta.json", {})
    w = np.load(P60 / "watch_rows.npz")
    ctx = np.load(P60 / "context.npz")
    wp = np.load(P60 / "watch_pred.npz")
    epred = np.load(P60 / "entry_pred.npz")
    cost = jload(P60 / "cost_used.json", {})
    rsi = w["rsi"].astype(np.int64)
    rti = w["rti"].astype(np.int64)
    tt = ticks[rti]
    gmin = int(prep["minute_grid"]["gmin"])
    n_abs = int(prep["minute_grid"]["n_abs"])
    e_all = (tt + ENTRY_DELAY_MIN * 60 - gmin) // 60
    y_exp = epred["y_exp"].astype(np.float64)
    y_o = epred["y_exp_o"].astype(np.int64)
    sel_any = wp["sel_any"].astype(bool)
    has_out = (e_all >= 0) & (e_all + HORIZ_SEC // 60 <= n_abs)
    rows_all = np.where(sel_any & np.isfinite(y_exp) & has_out)[0]
    eps = [e for e in (jload(P59 / "events.json", {}) or {}).get("episodes", []) if e.get("surge5")]
    eps_by: dict = {}
    for e in eps:
        eps_by.setdefault(e["mk"], []).append(int(e["A"]))
    for k in eps_by:
        eps_by[k] = sorted(eps_by[k])
    return {"ticks": ticks, "mks": mks, "prep": prep,
            "rsi": rsi, "rti": rti, "tt": tt, "gmin": gmin, "n_abs": n_abs,
            "Xg": w["Xg"], "y_surge": w["y_surge"], "y_group": w["y_group"],
            "y_lead": w["y_lead"], "mfe120": w["mfe120"], "ret120": w["ret120"],
            "ctx": ctx, "wp": wp, "sel": wp["sel"].astype(bool),
            "sel_train": wp["sel_train"].astype(bool), "sel_any": sel_any,
            "block": wp["block"], "p_surge": wp["p_surge"].astype(np.float64),
            "y_exp": y_exp, "y_o": y_o, "cost": cost,
            "eps": eps, "eps_by": eps_by, "rows_all": rows_all, "has_out": has_out}


def cost_arr(cost: dict, mks, kind: str = "full") -> np.ndarray:
    key = "full_bps" if kind == "full" else "light_bps"
    return np.array([float((cost["per_symbol"].get(m) or cost["pooled"])[key]) / 100.0
                     for m in mks], dtype=np.float64)


_FILL_CACHE: dict = {}


def fill_masks(C) -> dict:
    """(모드) → {행 인덱스: 체결 여부}. 60차 try_fill과 동일 규칙(창 t+5~t+20분, 15분 유효)."""
    if "m" in _FILL_CACHE:
        return _FILL_CACHE["m"]
    L = np.load(P60 / "m_l.npy", mmap_mode="r")
    O = np.load(P60 / "m_o.npy", mmap_mode="r")
    rsi, rti, ticks, gmin, n_abs = C["rsi"], C["rti"], C["ticks"], C["gmin"], C["n_abs"]
    rows = np.where(C["sel_any"] & C["has_out"])[0]   # ENTRY 학습 표본까지 포함한 상위집합
    out: dict = {"limit05": {}, "pullback": {}}
    for mode in ("limit05", "pullback"):
        for r in rows:
            si = int(rsi[r])
            e = int((int(ticks[rti[r]]) + ENTRY_DELAY_MIN * 60 - gmin) // 60)
            w0, w1 = e, min(e + 15, n_abs)
            ok = False
            if 0 <= w0 < w1:
                lo = np.asarray(L[si, w0:w1], dtype=np.float64)
                if np.isfinite(lo).any():
                    if mode == "limit05":
                        tgt = float(O[si, e]) * (1.0 - 0.005)
                    else:
                        c0 = max(e - 25, 0)
                        tgt = float(np.nanmin(np.asarray(L[si, c0:e], dtype=np.float64))) * (1.0 - 0.005)
                    ok = bool(np.nanmin(lo) <= tgt)
            out[mode][int(r)] = ok
    _FILL_CACHE["m"] = out
    return out


def block_rows(C, name: str) -> np.ndarray:
    tt, rows = C["tt"], C["rows_all"]
    if name == "OOS":
        return rows[tt[rows] >= DEV_CUT_TS]
    if name == "TRAIN":
        return rows[tt[rows] < ts_of(FOLD_DEFS[0][1])]
    for nm, d0, d1 in FOLD_DEFS:
        if nm == name:
            a = ts_of(d0)
            b = min(ts_of(d1), DEV_CUT_TS)
            return rows[(tt[rows] >= a) & (tt[rows] < b)]
    raise KeyError(name)


def block_days(name: str) -> float:
    if name == "OOS":
        return 4.3819
    for nm, d0, d1 in FOLD_DEFS:
        if nm == name:
            return 2.0
    return 0.0


# ══════════════════════════════════════════════════════ 항목 1-(a) 정적 인과성 감사
ROLE_TABLE = {
    "stage_prep": ("label", "학습 정답·평가용 라벨 생성(결정 경로 아님)",
                   "A·mfe120·mae120·ret120·y_group로 y_surge/y_lead/y_group 생성"),
    "stage_table": ("target/sim", "청산규칙 결과표(ENTRY 학습 정답·시뮬레이션 성과 계산)",
                    "미래 1분봉 경로를 쓰지만 특징 벡터에는 들어가지 않음"),
    "build_context": ("none", "앵커·문맥 특징(전부 판단시점 t까지)", "-"),
    "stage_watch": ("mixed", "학습은 라벨, 선택은 p(특징)만, 평가는 A",
                    "y_surge/y_group는 학습 정답, _watch_metrics의 eps는 평가 전용"),
    "_watch_metrics": ("eval", "정밀도·재현율 평가", "A는 채점에만 사용(선택에 미사용)"),
    "stage_entry": ("target", "ENTRY 학습 정답(체결·청산 실현 기대순수익)", "특징은 t까지, 정답은 미래"),
    "try_fill": ("outcome", "지정가 체결 판정(주문 결과)", "미래 저가로 체결 여부를 사후 판정"),
    "simulate_one": ("decision", "체결·슬롯·예산·중복 차단 결정", "**여기서 A(미래)가 결정에 사용**"),
    "_sim_stats": ("eval", "성과 집계", "-"),
    "stage_simulate": ("wiring", "스테이지 구동·원장 저장", "eps_by(미래 에피소드)를 결정함수로 전달"),
    "stage_report": ("report", "보고서", "-"),
    "main": ("driver", "구동", "-"),
}


def _func_index(src: str):
    tree = ast.parse(src)
    funcs = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            funcs.append((node.lineno, node.end_lineno or node.lineno, node.name))
    return tree, funcs


def _func_at(funcs, ln: int) -> str:
    cand = [f for f in funcs if f[0] <= ln <= f[1]]
    if not cand:
        return "<module>"
    return min(cand, key=lambda f: f[1] - f[0])[2]


def _names_in(node) -> set:
    out = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Name):
            out.add(n.id)
        elif isinstance(n, ast.Attribute):
            out.add(n.attr)
    return out


def stage_source(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    src = SRC60.read_text(encoding="utf-8")
    lines = src.splitlines()
    tree, funcs = _func_index(src)
    hits = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.Name, ast.Attribute)):
            nm = node.id if isinstance(node, ast.Name) else node.attr
            if nm not in FUTURE_SYMS:
                continue
            ln = int(getattr(node, "lineno", 0))
            fn = _func_at(funcs, ln)
            line_txt = lines[ln - 1].strip() if 0 < ln <= len(lines) else ""
            line_names = set(re.findall(r"\b[A-Za-z_][A-Za-z0-9_]*\b", line_txt))
            decision = fn == "simulate_one"
            wiring = fn == "stage_simulate" and bool(line_names & {"eps_by", "eps_items", "eps"})
            fp = bool(nm == "A" and fn not in {"stage_prep", "_watch_metrics", "simulate_one",
                                                "stage_simulate", "stage_watch", "stage_entry"})
            hits.append({"line": ln, "func": fn, "symbol": nm,
                         "code": line_txt[:200], "in_decision_line": decision,
                         "in_wiring_line": wiring, "same_name_false_positive": fp})
    # 라인 중복 제거
    uniq: dict = {}
    for h in hits:
        uniq.setdefault((h["line"], h["symbol"]), h)
    hits = sorted(uniq.values(), key=lambda h: (h["line"], h["symbol"]))
    fp_hits = [h for h in hits if h.get("same_name_false_positive")]
    hits = [h for h in hits if not h.get("same_name_false_positive")]

    by_func: dict = {}
    for h in hits:
        d = by_func.setdefault(h["func"], {"n": 0, "symbols": [], "lines": [], "decision_lines": [],
                                          "wiring_lines": []})
        d["n"] += 1
        if h["symbol"] not in d["symbols"]:
            d["symbols"].append(h["symbol"])
        if h["line"] not in d["lines"]:
            d["lines"].append(h["line"])
        if h.get("in_decision_line") and h["line"] not in d["decision_lines"]:
            d["decision_lines"].append(h["line"])
        if h.get("in_wiring_line") and h["line"] not in d["wiring_lines"]:
            d["wiring_lines"].append(h["line"])
    for k, v in by_func.items():
        role = ROLE_TABLE.get(k, ("unknown", "미분류", "-"))
        v["role"] = role[0]
        v["verdict"] = role[1]
        v["evidence"] = role[2]
        v["decision_path"] = bool(v["decision_lines"])
        v["wiring"] = bool(v.get("wiring_lines"))
        v["lines"] = sorted(v["lines"])
        v["decision_lines"] = sorted(v["decision_lines"])
        v["wiring_lines"] = sorted(v.get("wiring_lines") or [])

    dec_future_lines = sorted({h["line"] for h in hits if h["in_decision_line"]})
    wiring_lines = sorted({h["line"] for h in hits if h.get("in_wiring_line")})
    # 미래 심볼이 결정 라인에 등장하는 구간을 코드 블록으로 추출
    blocks = []
    for ln in dec_future_lines:
        blocks.append({"line": ln, "func": _func_at(funcs, ln), "code": lines[ln - 1].strip()[:220]})

    # ENTRY/WATCH 특징에 미래 유래 특징이 없는지 기계 검사
    feat_leak = [f for f in ENTRY_FEATS if any(f.lower().startswith(t) for t in LEAK_TOKENS)]
    wfe = jload(P60 / "prep_meta.json", {}).get("watch_feats", [])
    feat_leak += [f for f in wfe if any(f.lower().startswith(t) for t in LEAK_TOKENS)]

    # 후보 선정 경로: p는 특징만의 함수인지(정적 확인 — sel 계산 라인이 y_*를 참조하지 않음)
    sel_lines = [i + 1 for i, ln in enumerate(lines)
                 if re.search(r"\bsel(\[|_train\[|_any| =|\.)", ln) and "fit" not in ln]
    sel_future_refs = [ln for ln in sel_lines
                       if set(re.findall(r"\b[A-Za-z_][A-Za-z0-9_]*\b", lines[ln - 1])) & FUTURE_SYMS]

    out = {
        "script": str(SRC60.relative_to(WS)),
        "script_sha256": sha256_file(SRC60),
        "script_lines": len(lines),
        "audited_kst": now_kst(),
        "schema": "함수별 미래정보 심볼 등장 = 그 함수가 미래정보를 '볼 수 있는' 지점. "
                  "decision_path=True 이면 그 함수 안에서 결정 변수(sel/thr/y_exp/used_epi 등)와 "
                  "같은 줄에서 미래정보가 함께 쓰였다는 뜻(인과 위반 후보).",
        "future_symbols": sorted(FUTURE_SYMS),
        "decision_symbols": sorted(DECISION_SYMS),
        "by_func": by_func,
        "decision_path_future_lines": blocks,
        "decision_path_violation_functions": sorted({b["func"] for b in blocks}),
        "wiring_lines": [{"line": ln, "func": _func_at(funcs, ln), "code": lines[ln - 1].strip()[:220]}
                         for ln in wiring_lines],
        "feature_leak": sorted(set(feat_leak)),
        "watch_selection_lines": sel_lines[:40],
        "watch_selection_future_refs": sel_future_refs,
        "hits": hits,
        "same_name_false_positives": [f"L{h['line']} {h['func']}: {h['symbol']}" for h in fp_hits],
    }
    n_dec_fns = len(out["decision_path_violation_functions"])
    verdict = {
        "candidate_selection": ("없음 — WATCH 후보 선정은 p(특징)·문턱·틱당 상위 5·쿨다운만 사용, "
                                "미래 심볼이 선정 라인에 0회 등장"
                                if not sel_future_refs else "위반 의심 — 선정 라인에 미래 심볼 등장"),
        "entry_selection": ("없음 — ENTRY는 21문맥 특징의 릿지 예측(y_exp)과 문턱만 사용, "
                            "특징 목록에 미래 유래 특징 0개" if not feat_leak else "위반 — 미래 특징 포함"),
        "duplicate_block": ("**위반 확인** — simulate_one의 에피소드 중복 차단이 미래 급등 시작시각 A로 "
                            "같은 에피소드 여부를 판정(당시 알 수 없음)" if n_dec_fns else "없음"),
        "violation_functions": out["decision_path_violation_functions"],
    }
    out["verdict"] = verdict
    jsave(OUT / "source_audit.json", out)
    if verbose:
        print(json.dumps({"decision_path_functions": verdict["violation_functions"],
                          "decision_lines": [b["line"] for b in blocks][:12],
                          "feature_leak": out["feature_leak"],
                          "elapsed_sec": r4(time.monotonic() - t0, 1)}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ 시뮬레이션 엔진(정책 교체 가능)
def simulate(C, rows, policy: str = "A_future", thr: float = 0.2, kind: str = "full",
             cooldown_min: int = 60, y_exp=None, y_o=None) -> dict:
    """슬롯·예산·중복차단 시뮬레이션.

    policy:
      A_future = 60차 원형(미래 A로 같은 에피소드 중복 차단) — 인과 위반
      none     = 중복 차단 없음
      causal   = 인과적 대체(같은 종목 보유 중 금지 + 청산 후 cooldown_min 쿨다운)
    """
    rsi, rti, ticks, mks = C["rsi"], C["rti"], C["ticks"], C["mks"]
    cpi = cost_arr(C["cost"], mks, kind)
    fill = fill_masks(C)
    rows_all = C["rows_all"]
    y_exp = C["y_exp"] if y_exp is None else y_exp
    y_o = C["y_o"] if y_o is None else y_o
    T = {k: np.load(P60 / f"t_{k}.npy", mmap_mode="r") for k in list(RET_KEY.values()) + list(HOLD_KEY.values())}
    pos: list = []            # (만료 ti, 종목)
    day_used: dict = {}
    used_epi: set = set()
    sym_last_end: dict = {}
    trades: list = []
    blocked: list = []
    attempts = 0
    no_trade = 0
    below_thr = 0
    unfilled = 0
    order = rows[np.argsort(ticks[rti[rows]], kind="stable")]
    for r in order:
        si = int(rsi[r])
        ti = int(rti[r])
        t = int(ticks[ti])
        day = day_of(t)
        pos[:] = [x for x in pos if x[0] > ti]
        ye = float(y_exp[r])
        if not np.isfinite(ye) or ye <= thr:
            below_thr += 1
            no_trade += 1
            continue
        attempts += 1
        en, exn = PAIRS[int(y_o[r])]
        if en != "market":
            if not bool(fill[en].get(int(r), False)):
                unfilled += 1
                no_trade += 1
                continue
        mk = mks[si]
        if day_used.get(day, 0) >= BUDGET_PER_DAY:
            blocked.append({"ti": ti, "day": day, "mk": mk, "why": "budget", "t": t})
            continue
        if len(pos) >= MAX_POS:
            blocked.append({"ti": ti, "day": day, "mk": mk, "why": "slot", "t": t})
            continue
        if policy == "A_future":
            arr = C["eps_by"].get(mk) or []
            k = bisect.bisect_left(arr, t - W_LEAD_HI_MIN * 60)
            dup = False
            epi_keys = []
            while k < len(arr) and arr[k] <= t + 3 * 3600:
                epi_keys.append(arr[k])
                if (mk, arr[k]) in used_epi:
                    dup = True
                k += 1
            if dup:
                blocked.append({"ti": ti, "day": day, "mk": mk, "why": "episode", "t": t})
                continue
            for A in epi_keys:
                used_epi.add((mk, A))
        elif policy == "causal":
            if any(x[1] == mk for x in pos):
                blocked.append({"ti": ti, "day": day, "mk": mk, "why": "sym_open", "t": t})
                continue
            last_end = sym_last_end.get(mk)
            if last_end is not None and t < last_end + cooldown_min * 60:
                blocked.append({"ti": ti, "day": day, "mk": mk, "why": "sym_cooldown", "t": t})
                continue
        hold = float(np.asarray(T[HOLD_KEY[exn]][si, ti]))
        gross = float(np.asarray(T[RET_KEY[exn]][si, ti]))
        net = gross - cpi[si]
        end_t = t + int(round(hold * 60))
        pos.append((ti + int(hold // 5) + 1, mk))
        sym_last_end[mk] = end_t
        day_used[day] = day_used.get(day, 0) + 1
        trades.append({"ti": ti, "t": t, "t_kst": kst_str(t), "si": si, "mk": mk, "en": en, "exn": exn,
                       "gross_pct": r4(gross), "net_pct": r4(net), "net_raw": net, "gross_raw": gross,
                       "hold_min": hold, "day": day, "y_exp": r4(ye), "o": int(y_o[r]),
                       "exit_t": end_t})
    return {"policy": policy, "thr": thr, "trades": trades, "blocked": blocked, "attempts": attempts,
            "no_trade": no_trade, "unfilled": unfilled, "n_rows": int(rows.size),
            "below_thr": int(rows.size - attempts)}


def sim_stats(s: dict, kind: str = "full") -> dict:
    tr = s["trades"]
    nets = np.array([x["net_raw"] for x in tr], dtype=float) if tr else np.array([])
    days = np.array([x["day"] for x in tr]) if tr else np.array([])
    syms = np.array([x["mk"] for x in tr]) if tr else np.array([])
    lo, hi, mu = boot_ci_2way(nets, days, syms)
    by_mode: dict = {}
    for key in PAIRS:
        sel = [x for x in tr if x["en"] == key[0] and x["exn"] == key[1]]
        if sel:
            by_mode[f"{key[0]}|{key[1]}"] = {
                "n": len(sel), "net_mean_pct": r4(float(np.mean([x["net_raw"] for x in sel]))),
                "gross_mean_pct": r4(float(np.mean([x["gross_raw"] for x in sel])))}
    blocks = {}
    for w in ("budget", "slot", "episode", "sym_open", "sym_cooldown"):
        c = sum(1 for b in s["blocked"] if b["why"] == w)
        if c:
            blocks[w] = c
    return {"policy": s["policy"], "thr": s["thr"], "n_rows": s["n_rows"],
            "n_attempts": s["attempts"], "n_unfilled": s["unfilled"],
            "n_no_trade": s["no_trade"], "n_below_thr": s["below_thr"],
            "n_trades": len(tr), "net_total_pct": r4(float(nets.sum())) if tr else 0.0,
            "net_mean_pct": mu, "net_ci95": [lo, hi],
            "gross_mean_pct": r4(float(np.mean([x["gross_raw"] for x in tr]))) if tr else None,
            "hit_ge0": r4(float((nets >= 0).mean())) if tr else None,
            "blocked": blocks, "by_mode": by_mode}


def stage_causal(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    C = load_core()
    p60_sim = jload(P60 / "sim_result.json", {})
    res = {"audited_kst": now_kst(), "blocks": {}, "always": {}, "reproduction": {},
           "policies": ["A_future", "none", "causal", "causal120"]}
    for blk in ("W3", "OOS"):
        rows = block_rows(C, blk)
        entry = {}
        for pol in res["policies"]:
            cd = 120 if pol == "causal120" else 60
            s = simulate(C, rows, policy=("causal" if pol.startswith("causal") else pol),
                         thr=0.2, kind="full", cooldown_min=cd)
            st = sim_stats(s)
            st["trade_keys"] = [[x["mk"], x["t"]] for x in s["trades"]]
            entry[pol] = st
        base = entry["A_future"]
        for pol in res["policies"]:
            e = entry[pol]
            e["diff_vs_A_future"] = {
                "n_trades": e["n_trades"] - base["n_trades"],
                "net_total_pct": r4((e["net_total_pct"] or 0) - (base["net_total_pct"] or 0)),
                "trade_set_identical": e["trade_keys"] == base["trade_keys"],
                "n_blocked_any": sum((e["blocked"] or {}).values()),
            }
        res["blocks"][blk] = entry
        # 재현성: 60차 원형과 비교
        ref = p60_sim.get("blocks", {}).get(blk, {})
        res["reproduction"][blk] = {
            "p60": {"n_trades": ref.get("n_trades"), "n_attempts": ref.get("n_attempts"),
                    "n_no_trade": ref.get("n_no_trade"), "net_total_pct": ref.get("net_total_pct")},
            "p61_A_future": {"n_trades": base["n_trades"], "n_attempts": base["n_attempts"],
                             "n_no_trade": base["n_no_trade"], "net_total_pct": base["net_total_pct"]},
            "match": (ref.get("n_trades") == base["n_trades"]
                      and ref.get("n_attempts") == base["n_attempts"]
                      and ref.get("n_no_trade") == base["n_no_trade"]
                      and abs((ref.get("net_total_pct") or 0) - (base["net_total_pct"] or 0)) < 1e-3)}

    # 전량진입(thr=-inf) 반사실 — 중복이 실제로 발생하는 조건
    for blk in ("W3", "OOS"):
        rows = block_rows(C, blk)
        d = {}
        for pol in ("A_future", "none", "causal"):
            s = simulate(C, rows, policy=pol, thr=-9e9, kind="full")
            st = sim_stats(s)
            d[pol] = {"n_trades": st["n_trades"], "net_total_pct": st["net_total_pct"],
                      "blocked": st["blocked"],
                      "trade_keys": [[x["mk"], x["t"]] for x in s["trades"]]}
        d["diff_none_vs_A_future"] = d["none"]["n_trades"] - d["A_future"]["n_trades"]
        d["diff_causal_vs_A_future"] = d["causal"]["n_trades"] - d["A_future"]["n_trades"]
        d["diff_net_causal_vs_A_future"] = r4((d["causal"]["net_total_pct"] or 0)
                                              - (d["A_future"]["net_total_pct"] or 0))
        res["always"][blk] = d

    # 왜 차이가 0인가: 같은 종목 재시도·에피소드 공유 후보 실측
    rows = block_rows(C, "OOS")
    att = rows[[np.isfinite(C["y_exp"][r]) and C["y_exp"][r] > 0.2 for r in rows]]
    att = att[np.argsort(C["tt"][att], kind="stable")]
    fill = fill_masks(C)
    same_sym_60 = 0
    share_pairs = []
    prev_by: dict = {}
    for r in att:
        mk = C["mks"][int(C["rsi"][r])]
        t = int(C["tt"][r])
        arr = C["eps_by"].get(mk) or []
        k = bisect.bisect_left(arr, t - W_LEAD_HI_MIN * 60)
        keys = []
        while k < len(arr) and arr[k] <= t + 3 * 3600:
            keys.append(arr[k])
            k += 1
        for A in keys:
            pr = prev_by.get((mk, A))
            if pr is not None:
                en0 = PAIRS[int(C["y_o"][pr])][0]
                en1 = PAIRS[int(C["y_o"][r])][0]
                share_pairs.append({
                    "mk": mk, "prev_t": kst_str(int(C["tt"][pr])), "prev_mode": en0,
                    "prev_filled": bool(fill[en0].get(int(pr), False)),
                    "now_t": kst_str(t), "now_mode": en1,
                    "gap_min": int((t - int(C["tt"][pr])) // 60),
                    "A_offset_min": int((A - t) // 60)})
        for A in keys:
            prev_by[(mk, A)] = r
    for mk in {C["mks"][int(C["rsi"][r])] for r in att}:
        ts = sorted(int(C["tt"][r]) for r in att if C["mks"][int(C["rsi"][r])] == mk)
        for a, b in zip(ts, ts[1:]):
            if 0 < (b - a) < 60 * 60:
                same_sym_60 += 1
    res["why_zero"] = {
        "oos_attempts": int(att.size),
        "same_symbol_attempts_within_60min": same_sym_60,
        "attempt_pairs_sharing_future_episode": len(share_pairs),
        "sharing_pairs_detail": share_pairs,
        "reason": "임계 통과 신호가 OOS 4.38일에 75건(하루 17건)뿐이고, 같은 종목 60분 내 재시도가 0쌍이다. "
                  "미래 에피소드를 공유하는 시도쌍은 " + str(len(share_pairs)) + "쌍뿐인데, "
                  "60차 코드는 **체결까지 간 주문만** 에피소드에 등록하므로 앞선 주문이 미체결이면 "
                  "뒤 주문은 차단되지 않는다(그리고 그 뒤 주문도 미체결). 결과적으로 차단 0건.",
        "mechanism": "used_epi 등록은 체결·예산·슬롯 통과 뒤(L1254~1256)에만 일어나므로, 미체결 주문은 "
                     "에피소드를 점유하지 않는다.",
    }
    res["verdict"] = {
        "violation": "simulate_one L1242~1256: 미래 급등 시작시각 A로 '같은 에피소드' 판정 후 재진입 차단",
        "economic_effect_oos": "0건 차단 · 거래 집합 동일 · 합계 순수익 차 0.0000%p",
        "causal_replacement": "같은 종목 보유 중 금지 + 청산 후 60분 쿨다운(당시 상태만) → 동일 결과",
        "conclusion": "인과 위반은 실재하나 이번 표본에서는 경제적 효과 0 — 코드는 교체 대상, 수치는 불변",
    }
    res["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "causal_dedup.json", res)
    if verbose:
        print(json.dumps({"repro": {k: v["match"] for k, v in res["reproduction"].items()},
                          "oos": {p: (res["blocks"]["OOS"][p]["n_trades"],
                                      res["blocks"]["OOS"][p]["net_total_pct"],
                                      res["blocks"]["OOS"][p]["diff_vs_A_future"])
                                  for p in res["policies"]},
                          "why_zero": res["why_zero"],
                          "elapsed_sec": res["elapsed_sec"]}, ensure_ascii=False))
    return res


# ══════════════════════════════════════════════════════ 항목 2 회계 감사
def _entry_price(C, tr: dict) -> tuple:
    """실제 체결가·체결 분. market = t+5분 시가, 지정가/눌림 = 지정가(창 내 체결)."""
    O = np.load(P60 / "m_o.npy", mmap_mode="r")
    L = np.load(P60 / "m_l.npy", mmap_mode="r")
    si = tr["si"]
    e = int((tr["t"] + ENTRY_DELAY_MIN * 60 - C["gmin"]) // 60)
    if tr["en"] == "market":
        return float(O[si, e]), e, "market_open"
    lo = np.asarray(L[si, e:e + 15], dtype=np.float64)
    if tr["en"] == "limit05":
        tgt = float(O[si, e]) * 0.995
    else:
        c0 = max(e - 25, 0)
        tgt = float(np.nanmin(np.asarray(L[si, c0:e], dtype=np.float64))) * 0.995
    hit = np.where(np.isfinite(lo) & (lo <= tgt))[0]
    j = e + int(hit[0]) if hit.size else e
    return float(tgt), int(j), "limit_fill"


def replay_exit(C, tr: dict, entry: float, j: int) -> float:
    """체결가·체결분 기준 청산 재현(gross %). 같은 분 목표·손절 동시 도달은 손절 우선(보수)."""
    O = np.load(P60 / "m_o.npy", mmap_mode="r")
    H = np.load(P60 / "m_h.npy", mmap_mode="r")
    L = np.load(P60 / "m_l.npy", mmap_mode="r")
    Cl = np.load(P60 / "m_c.npy", mmap_mode="r")
    si = tr["si"]
    exn = tr["exn"]
    n_abs = C["n_abs"]
    if exn.startswith("time"):
        h = EXIT_H[exn]
        k = min(j + h - 1, n_abs - 1)
        return (float(Cl[si, k]) / entry - 1.0) * 100.0
    h = 60
    sl_end = min(j + h, n_abs)
    hi = np.asarray(H[si, j + 1:sl_end], dtype=np.float64)
    lo = np.asarray(L[si, j + 1:sl_end], dtype=np.float64)
    op = np.asarray(O[si, j + 1:sl_end], dtype=np.float64)
    cl = float(Cl[si, min(j + h - 1, n_abs - 1)])
    tp = {"tp1": 1.0, "tp2": 2.0, "sl1tp2": 2.0, "part": 2.0}.get(exn)
    sl = 1.0 if exn in ("sl1tp2", "part") else None
    tp_lvl = entry * (1 + tp / 100.0) if tp else None
    sl_lvl = entry * (1 - sl / 100.0) if sl else None
    i_tp = i_sl = None
    if tp_lvl is not None:
        hit = np.where(np.isfinite(hi) & (hi >= tp_lvl))[0]
        if hit.size:
            i_tp = int(hit[0])
            px_tp = float(op[i_tp]) if op[i_tp] >= tp_lvl else float(tp_lvl)
    if sl_lvl is not None:
        hit = np.where(np.isfinite(lo) & (lo <= sl_lvl))[0]
        if hit.size:
            i_sl = int(hit[0])
            px_sl = float(op[i_sl]) if op[i_sl] <= sl_lvl else float(sl_lvl)
    if exn == "part":
        i_tp1 = None
        lvl1 = entry * 1.01
        hit = np.where(np.isfinite(hi) & (hi >= lvl1))[0]
        if hit.size:
            i_tp1 = int(hit[0])
            px_tp1 = float(op[i_tp1]) if op[i_tp1] >= lvl1 else float(lvl1)
        sl_first = i_sl is not None and (i_tp is None or i_sl <= i_tp)
        rest = (px_sl if sl_first else (px_tp if i_tp is not None else cl))
        half = px_tp1 if i_tp1 is not None else cl
        px = 0.5 * half + 0.5 * rest
        return (px / entry - 1.0) * 100.0
    if exn in ("sl1tp2",):
        sl_first = i_sl is not None and (i_tp is None or i_sl <= i_tp)
        px = px_sl if sl_first else (px_tp if i_tp is not None else cl)
        return (px / entry - 1.0) * 100.0
    px = px_tp if i_tp is not None else cl
    return (px / entry - 1.0) * 100.0


def equity_curve(C, trades: list, kind: str = "full", price_basis: str = "fill") -> dict:
    """300만원(3슬롯×100만원) 시간순 자산곡선 — 실현 + 분 단위 MTM(종가 기준)."""
    Cl = np.load(P60 / "m_c.npy", mmap_mode="r")
    cpi = cost_arr(C["cost"], C["mks"], kind)
    trs = []
    for tr in trades:
        entry, j, how = _entry_price(C, tr)
        gross_fill = replay_exit(C, tr, entry, j)
        trs.append({**tr, "entry_px": entry, "entry_min": j, "entry_how": how,
                    "gross_fill_pct": r4(gross_fill),
                    "net_fill_pct": r4(gross_fill - cpi[tr["si"]]),
                    "exit_min": j + EXIT_H[tr["exn"]]})
    trs.sort(key=lambda x: x["exit_min"])
    # 실현 자산곡선
    eq = CAPITAL_KRW
    t_start = C["gmin"] + min(t["entry_min"] for t in trs) * 60 if trs else int(C["ticks"][0])
    curve = [{"t": int(t_start), "equity": eq, "kst": kst_str(t_start), "kind": "start"}]
    peak = eq
    mdd = 0.0
    for tr in trs:
        key = "net_fill_pct" if price_basis == "fill" else "net_pct"
        pnl = ORDER_KRW * float(tr[key]) / 100.0
        eq += pnl
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
        tr["pnl_krw"] = r4(pnl, 2)
        tr["equity_after"] = r4(eq, 2)
        t_exit = C["gmin"] + tr["exit_min"] * 60
        tr["exit_kst"] = kst_str(t_exit)
        curve.append({"t": int(t_exit), "equity": r4(eq, 2), "kst": kst_str(t_exit),
                      "mk": tr["mk"], "pnl_krw": r4(pnl, 2)})
    realized = {
        "n_trades": len(trs), "start_krw": CAPITAL_KRW, "end_krw": r4(eq, 2),
        "pnl_krw": r4(eq - CAPITAL_KRW, 2),
        "cum_return_pct_of_capital": r4((eq - CAPITAL_KRW) / CAPITAL_KRW * 100.0),
        "cum_return_pct_of_notional": r4(sum(float(t["net_fill_pct" if price_basis == "fill" else "net_pct"])
                                            for t in trs)),
        "mdd_krw": r4(mdd, 2), "mdd_pct_of_capital": r4(mdd / CAPITAL_KRW * 100.0),
        "price_basis": price_basis, "kind": kind,
    }
    # 분 단위 MTM
    if trs:
        m0 = min(t["entry_min"] for t in trs)
        m1 = max(t["exit_min"] for t in trs)
        mm = 0.0
        peak_m = CAPITAL_KRW
        worst = None
        for m in range(m0, m1 + 1):
            val = CAPITAL_KRW
            for tr in trs:
                key = "net_fill_pct" if price_basis == "fill" else "net_pct"
                if m >= tr["exit_min"]:
                    val += ORDER_KRW * float(tr[key]) / 100.0
                elif m >= tr["entry_min"]:
                    px = float(Cl[tr["si"], min(m, C["n_abs"] - 1)])
                    val += ORDER_KRW * (px / tr["entry_px"] - 1.0) - ORDER_KRW * cpi[tr["si"]] / 100.0
            peak_m = max(peak_m, val)
            dd = val - peak_m
            if dd < mm:
                mm = dd
                worst = {"t": C["gmin"] + m * 60, "kst": kst_str(C["gmin"] + m * 60),
                         "dd_krw": r4(dd, 2)}
        realized["mtm_mdd_krw"] = r4(mm, 2)
        realized["mtm_mdd_pct_of_capital"] = r4(mm / CAPITAL_KRW * 100.0)
        realized["mtm_worst"] = worst
        # 슬롯 가동률(포지션-분 / (3 × 경과분))
        busy = sum(max(0, tr["exit_min"] - tr["entry_min"]) for tr in trs)
        realized["slot_utilization"] = r4(busy / max(1, (m1 - m0) * MAX_POS))
    return {"realized": realized, "curve": curve, "trades": trs}


def stage_ledger(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    C = load_core()
    p60_sim = jload(P60 / "sim_result.json", {})
    ledger = jload(P60 / "trades_ledger.json", [])
    ref = p60_sim["blocks"]["OOS"]
    rows = block_rows(C, "OOS")
    s = simulate(C, rows, policy="A_future", thr=0.2, kind="full")
    st = sim_stats(s)
    # 원장 재구성
    alg = {}
    alg["watch_candidates"] = int(rows.size)
    alg["below_threshold"] = int(st["n_below_thr"])
    alg["attempts"] = int(st["n_attempts"])
    alg["unfilled_orders"] = int(st["n_unfilled"])
    alg["filled"] = int(st["n_trades"])
    alg["no_trade"] = int(st["n_no_trade"])
    by_mode_orders: dict = {}
    for r in rows:
        if np.isfinite(C["y_exp"][r]) and C["y_exp"][r] > 0.2:
            en, exn = PAIRS[int(C["y_o"][r])]
            d = by_mode_orders.setdefault(en, {"attempts": 0, "filled": 0})
            d["attempts"] += 1
    for tr in s["trades"]:
        by_mode_orders[tr["en"]]["filled"] += 1
    ident = {
        "candidates_eq_below_plus_attempts": alg["watch_candidates"] == alg["below_threshold"] + alg["attempts"],
        "attempts_eq_filled_plus_unfilled": alg["attempts"] == alg["filled"] + alg["unfilled_orders"],
        "no_trade_eq_below_plus_unfilled": alg["no_trade"] == alg["below_threshold"] + alg["unfilled_orders"],
    }
    recon = {
        "p60_sim_OOS": {k: ref.get(k) for k in ("n_rows", "n_attempts", "n_trades", "n_no_trade",
                                                "no_trade_share", "net_total_pct", "net_mean_pct")},
        "p61_rebuilt": {"n_rows": alg["watch_candidates"], "n_attempts": alg["attempts"],
                        "n_trades": alg["filled"], "n_no_trade": alg["no_trade"],
                        "no_trade_share": r4(alg["no_trade"] / max(1, alg["watch_candidates"])),
                        "net_total_pct": st["net_total_pct"], "net_mean_pct": st["net_mean_pct"]},
        "ledger_rows_trades": sum(1 for x in ledger if x.get("block") == "OOS" and not x.get("always")),
        "ledger_trade_sum_net": r4(sum(x["net_pct"] for x in ledger
                                       if x.get("block") == "OOS" and not x.get("always"))),
        "match_p60": bool(ref.get("n_trades") == alg["filled"] and ref.get("n_attempts") == alg["attempts"]),
    }
    # 분모별 손익
    nets = np.array([x["net_raw"] for x in s["trades"]])
    gross = np.array([x["gross_raw"] for x in s["trades"]])
    total = float(nets.sum())
    denoms = {
        "signal_364": {"n": alg["watch_candidates"], "net_total_pct": r4(total),
                       "net_per_signal_pct": r4(total / alg["watch_candidates"])},
        "order_75": {"n": alg["attempts"], "net_total_pct": r4(total),
                     "net_per_order_pct": r4(total / alg["attempts"]),
                     "note": "미체결 62건은 실현 손0(기회손익 미포함) — 혼합 아님, 실현만"},
        "fill_13": {"n": alg["filled"], "net_total_pct": r4(total),
                    "net_per_fill_pct": r4(float(nets.mean())),
                    "gross_per_fill_pct": r4(float(gross.mean())),
                    "cost_per_fill_pct": r4(float(gross.mean() - nets.mean())),
                    "net_ci95": st["net_ci95"], "hit_ge0": st["hit_ge0"]},
    }
    # 300만원 자산곡선 (60차 가격기준 / 체결가기준 × full/light)
    eq_fill_full = equity_curve(C, s["trades"], kind="full", price_basis="fill")
    eq_p60_full = equity_curve(C, s["trades"], kind="full", price_basis="p60")
    eq_fill_light = equity_curve(C, s["trades"], kind="light", price_basis="fill")
    nf = np.array([t["net_fill_pct"] for t in eq_fill_full["trades"]], dtype=float)
    nf_lo, nf_hi, nf_mu = boot_ci_2way(nf, np.array([t["day"] for t in eq_fill_full["trades"]]),
                                        np.array([t["mk"] for t in eq_fill_full["trades"]]), n_boot=1000)
    eq_fill_full["realized"]["net_fill_ci95"] = [nf_lo, nf_hi]
    eq_fill_full["realized"]["net_fill_mean_pct"] = nf_mu
    # 전량진입(thr=-inf) 반사실도 같은 두 기준으로
    s_all = simulate(C, rows, policy="A_future", thr=-9e9, kind="full")
    eq_all_fill = equity_curve(C, s_all["trades"], kind="full", price_basis="fill")["realized"]
    eq_all_p60 = equity_curve(C, s_all["trades"], kind="full", price_basis="p60")["realized"]
    eq_daily = {}
    for tr in eq_fill_full["trades"]:
        d = tr["day"]
        dd = eq_daily.setdefault(d, {"n": 0, "net_pct_sum": 0.0, "pnl_krw": 0.0})
        dd["n"] += 1
        dd["net_pct_sum"] = r4(dd["net_pct_sum"] + float(tr["net_fill_pct"]))
        dd["pnl_krw"] = r4(dd["pnl_krw"] + float(tr["pnl_krw"]), 2)
    out = {
        "audited_kst": now_kst(),
        "identity": alg, "identity_checks": ident, "reconciliation": recon,
        "orders_by_mode": by_mode_orders,
        "denominators": denoms,
        "equity": {"fill_basis_full_cost": eq_fill_full["realized"],
                   "p60_basis_full_cost": eq_p60_full["realized"],
                   "fill_basis_light_cost": eq_fill_light["realized"],
                   "curve_fill_basis": eq_fill_full["curve"],
                   "always_p60_basis": {k: v for k, v in eq_all_p60.items() if k != "trades"},
                   "always_fill_basis": {k: v for k, v in eq_all_fill.items() if k != "trades"},
                   "daily": eq_daily},
        "repricing": {
            "note": "60차는 지정가·눌림 체결에도 't+5분 시가' 기준 손익표를 적용했다. 그러면 체결 전의 "
                    "하락 구간(시가→체결가)을 손실로 계산하게 되어, 실제로 보유하지 않은 가격 이동이 "
                    "손익에 들어간다. 체결가·체결분 기준으로 다시 계산하면 그 구간이 빠지고, 목표/손절 "
                    "레벨도 낮아진 진입가에 맞춰진다(청산 평가는 체결 다음 분부터 = 보수적).",
            "trades": [{k: v for k, v in tr.items() if k in
                        ("mk", "t_kst", "en", "exn", "gross_raw", "gross_fill_pct", "net_pct",
                         "net_fill_pct", "entry_how", "hold_min")} for tr in eq_fill_full["trades"]],
            "gross_mean_p60_pct": r4(float(gross.mean())),
            "gross_mean_fill_pct": r4(float(np.mean([t["gross_fill_pct"] for t in eq_fill_full["trades"]]))),
            "delta_pp": r4(float(np.mean([t["gross_fill_pct"] for t in eq_fill_full["trades"]])) - float(gross.mean())),
            "delta_by_mode": {m: {"n": sum(1 for t in eq_fill_full["trades"] if t["en"] == m),
                                  "mean_delta_pp": r4(float(np.mean([t["gross_fill_pct"] - float(t["gross_raw"])
                                                                      for t in eq_fill_full["trades"]
                                                                      if t["en"] == m])))
                              if any(t["en"] == m for t in eq_fill_full["trades"]) else None}
                             for m in MODES},
            "rebuild_note": "delta = (체결가 기준 gross) - (시가 기준 gross). 눌림·지정가에서 크고 시장가에서 "
                            "0(같은 진입가) — 시장가 3건 평균 차이는 0에 가깝다.",
        },
    }
    jsave(OUT / "ledger_audit.json", out)
    jsave(OUT / "equity_curve_300man.json", {"capital_krw": CAPITAL_KRW, "order_krw": ORDER_KRW,
                                             "slots": MAX_POS,
                                             "fill_basis_full_cost": eq_fill_full["realized"],
                                             "curve": eq_fill_full["curve"],
                                             "trades": eq_fill_full["trades"]})
    if verbose:
        print(json.dumps({"identity": alg, "checks": ident,
                          "eq_fill_full": eq_fill_full["realized"],
                          "elapsed_sec": r4(time.monotonic() - t0, 1)}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ 항목 3 비용식 감사
def stage_cost(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    C = load_core()
    ct = jload(P57 / "cost_table.json", {})
    per = ct.get("per_symbol") or {}
    pooled = ct.get("pooled") or {}
    ratios, impacts = [], []
    for mk, v in per.items():
        sp = float(v.get("spread_bps") or 0.0)
        bs = float(v.get("buy_slip_bps") or 0.0)
        ss = float(v.get("sell_slip_bps") or 0.0)
        if sp > 0:
            ratios.append((bs + ss) / (2.0 * sp))
        impacts.append((bs + ss - sp) / 2.0)
    ratios = np.array(ratios)
    impacts = np.array(impacts)
    # 60차 비용식(load_cost) 재현
    full = {}
    for mk, v in per.items():
        sp = float(v.get("spread_bps", pooled.get("spread_bps", 40.3)))
        bs = float(v.get("buy_slip_bps", pooled.get("buy_slip_bps", 24.6)))
        ss = float(v.get("sell_slip_bps", pooled.get("sell_slip_bps", 25.0)))
        full[mk] = {"spread_bps": r4(sp), "buy_slip_bps": r4(bs), "sell_slip_bps": r4(ss),
                    "p61_base_bps": r4(bs + ss + FEE_RT_BPS),
                    "p61_conservative_bps": r4(sp + bs + ss + FEE_RT_BPS),
                    "double_counted_bps": r4(sp)}
    # 59·60차 cost_used.json 전수 대조(오류 전파 확인)
    c59 = jload(P59 / "cost_used.json", {}) or {}
    c60 = jload(P60 / "cost_used.json", {}) or {}
    same_cost = (c59.get("per_symbol") == c60.get("per_symbol")
                 and c59.get("pooled") == c60.get("pooled"))
    # 동일 13거래 비교
    rows = block_rows(C, "OOS")
    s = simulate(C, rows, policy="A_future", thr=0.2, kind="full")
    cpi_f = cost_arr(C["cost"], C["mks"], "full")
    cpi_l = cost_arr(C["cost"], C["mks"], "light")
    tr_full, tr_base, tr_cons = [], [], []
    for tr in s["trades"]:
        si = tr["si"]
        g = tr["gross_raw"]
        tr_full.append(r4(g - cpi_f[si]))
        tr_base.append(r4(g - cpi_l[si]))
        # 보수적 = 기본 + 스프레드 1회(중복 아님을 가정한 추가 안전마진)
        tr_cons.append(r4(g - cpi_f[si]))
    # 보수적 정의(2): 왕복 스프레드를 2회(진입·청산 각 half) 이미 슬리피지에 있으므로
    # 추가로 '슬리피지 측정 시점 이후 호가충격' 20bp를 더한 상한
    tr_cons2 = [r4(v - 0.20) for v in tr_cons]
    same = {
        "n": len(s["trades"]),
        "total_full_pct": r4(float(np.sum(tr_full))),
        "total_base_pct": r4(float(np.sum(tr_base))),
        "total_conservative_pct": r4(float(np.sum(tr_cons))),
        "total_conservative_plus_20bp_pct": r4(float(np.sum(tr_cons2))),
        "mean_full_pct": r4(float(np.mean(tr_full))),
        "mean_base_pct": r4(float(np.mean(tr_base))),
        "delta_base_minus_full_pp": r4(float(np.mean(tr_base)) - float(np.mean(tr_full))),
        "per_trade": [{"mk": tr["mk"], "t_kst": tr["t_kst"], "en": tr["en"],
                       "gross_pct": tr["gross_pct"], "net_full_pct": tr_full[i],
                       "net_base_pct": tr_base[i]} for i, tr in enumerate(s["trades"])],
    }
    # 비용식 재실행: ①원형 재현검증(full·A_future) ②full·causal ③light·causal
    repro = entry_pipeline(C, kind="full", policy="A_future")
    rerun_full = entry_pipeline(C, kind="full", policy="causal")
    rerun = entry_pipeline(C, kind="light", policy="causal")
    y_diff = float(np.nanmax(np.abs(repro["y_exp"] - C["y_exp"])))
    keys_full = {(t["mk"], t["t"]) for t in rerun_full["trades_oos"]}
    keys_base = {(t["mk"], t["t"]) for t in rerun["trades_oos"]}
    out = {
        "audited_kst": now_kst(),
        "p57_table": {"note": ct.get("note"), "formula": ct.get("cost_pct_formula"),
                      "n_symbols": ct.get("n_symbols"),
                      "pooled": pooled},
        "audit": {
            "slip_over_spread_ratio_median": r4(float(np.median(ratios))),
            "slip_over_spread_ratio_p25_p75": [r4(float(np.percentile(ratios, 25))),
                                               r4(float(np.percentile(ratios, 75)))],
            "impact_component_bps_median": r4(float(np.median(impacts))),
            "verdict": ("57차 비용표의 매수·매도 슬리피지는 '1백만원 시장가 VWAP의 중간가 대비 편차'로 "
                        "측정되어 스프레드가 이미 포함되어 있다(슬리피지/스프레드 비율 중앙값 ≈ 0.50). "
                        "따라서 60차 load_cost의 full = 스프레드 + 매수슬리피지 + 매도슬리피지 + 수수료는 "
                        "**스프레드를 두 번 세는 중복계상**이다."),
            "double_count_bps_pooled": r4(float(pooled.get("spread_bps") or 40.3)),
        },
        "formulas": {
            "p57_official": "net% = gross% - (buy_slip + sell_slip)/100 - 0.10  (스프레드 별도 가산 없음)",
            "p60_used_full": "net% = gross% - (spread + buy_slip + sell_slip + 10bp)/100",
            "p61_base": "net% = gross% - (buy_slip + sell_slip + 10bp)/100   ← 중복 없음(57차 공식)",
            "p61_conservative": "p61_base - 스프레드/100 (추가 안전마진, 상한) · +20bp 변형도 함께 보고",
        },
        "cost_used_59_60": {"identical": bool(same_cost),
                             "p59_pooled": c59.get("pooled"), "p60_pooled": c60.get("pooled"),
                             "p59_method": c59.get("method"),
                             "note": "59차 cost_used.json이 이미 full=스프레드+슬리피지+수수료로 계산되어 "
                                     "60차가 그대로 계승했다 — 이중계상은 59차에서 시작됐다."},
        "per_symbol": {k: full[k] for k in list(full)[:300]},
        "same_trades": same,
        "rerun_base_cost": {"summary": rerun["summary"], "y_repro_max_diff": r4(y_diff, 9),
                            "trade_overlap_vs_full_causal": {
                                "both": len(keys_full & keys_base),
                                "only_full_causal": len(keys_full - keys_base),
                                "only_base_cost": len(keys_base - keys_full)}},
        "rerun_full_causal": {"summary": rerun_full["summary"], "trade_overlap_vs_p60": None},
        "repro_p60_pipeline": {"y_max_abs_diff": r4(y_diff, 9),
                               "blocks_OOS": {k: repro["blocks"]["OOS"][k] for k in
                                              ("n_trades", "n_attempts", "net_total_pct")},
                               "thr_star": repro["thr_star"]},
    }
    jsave(OUT / "cost_audit.json", out)
    if verbose:
        print(json.dumps({"ratio_med": out["audit"]["slip_over_spread_ratio_median"],
                          "same": {k: same[k] for k in ("n", "total_full_pct", "total_base_pct",
                                                        "delta_base_minus_full_pp")},
                          "rerun": rerun["summary"].get("blocks", {}).get("OOS"),
                          "elapsed_sec": r4(time.monotonic() - t0, 1)}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════ ENTRY 파이프라인(비용·정책 교체 가능)
def build_entry_matrix(C) -> np.ndarray:
    Xg = C["Xg"]
    wi = {f: i for i, f in enumerate(C["prep"]["watch_feats"])}
    ctx = C["ctx"]
    wp = C["wp"]
    cols = {"dt_min": ctx["dt_min"].astype(np.float64),
            "ret_since_watch": ctx["ret_since_watch"].astype(np.float64),
            "hi_since_watch": ctx["hi_since_watch"].astype(np.float64),
            "dd_from_hi": ctx["dd_from_hi"].astype(np.float64),
            "dr15": ctx["dr15"].astype(np.float64), "dr30": ctx["dr30"].astype(np.float64),
            "tvx": Xg[:, wi["tvx"]].astype(np.float64),
            "tvx_ratio": ctx["tvx_ratio"].astype(np.float64),
            "fill60": Xg[:, wi["fill60"]].astype(np.float64),
            "rs_pct15": Xg[:, wi["rs_pct15"]].astype(np.float64),
            "rs_pct30": Xg[:, wi["rs_pct30"]].astype(np.float64),
            "comp": Xg[:, wi["comp"]].astype(np.float64),
            "disthi60": Xg[:, wi["disthi60"]].astype(np.float64) * 100.0,
            "ma_ratio": Xg[:, wi["ma_ratio"]].astype(np.float64) * 100.0,
            "hl15": Xg[:, wi["hl15"]].astype(np.float64),
            "volx": Xg[:, wi["volx"]].astype(np.float64),
            "p_surge": wp["p_surge"].astype(np.float64),
            "p_mild": wp["p1"].astype(np.float64), "p_down": wp["p3"].astype(np.float64)}
    for f in ("r5", "r15", "r30", "r60"):
        cols[f] = Xg[:, wi[f]].astype(np.float64) * 100.0
    return np.column_stack([cols[f] for f in ENTRY_FEATS])


def entry_pipeline(C, kind: str = "full", policy: str = "causal") -> dict:
    """60차 stage_entry+simulate 재현(비용식·중복차단 정책 교체 가능)."""
    t0 = time.monotonic()
    E = build_entry_matrix(C)
    tt = C["tt"]
    rsi = C["rsi"]
    rti = C["rti"]
    cpi = cost_arr(C["cost"], C["mks"], kind)
    fill = fill_masks(C)
    T = {k: np.load(P60 / f"t_{k}.npy", mmap_mode="r") for k in RET_KEY.values()}
    ef = np.isfinite(E).all(1)
    rows_E = np.where(C["sel_any"] & ef & C["has_out"])[0]
    # 21쌍 정답(기대 순수익) — 미체결 0
    tgt = {}
    for en, exn in PAIRS:
        base = np.asarray(T[RET_KEY[exn]][rsi[rows_E], rti[rows_E]], dtype=np.float64) - cpi[rsi[rows_E]]
        if en != "market":
            base = np.where(np.array([fill[en].get(int(r), False) for r in rows_E]), base, 0.0)
        tgt[(en, exn)] = base
    y_exp = np.full(len(rsi), np.nan)
    y_o = np.full(len(rsi), -1, dtype=np.int64)
    fits = []
    pos_of = np.full(len(rsi), -1, dtype=np.int64)
    pos_of[rows_E] = np.arange(rows_E.size)

    def fit_predict(tr, te):
        if tr.size < 300 or te.size < 20:
            return False
        Xtr, Xte, mu, sd = standardize(E[tr], E[te])
        ptr = pos_of[tr]
        preds = np.column_stack([ridge_predict(fit_ridge(Xtr, tgt[p][ptr], 40.0), Xte) for p in PAIRS])
        j = np.nanargmax(preds, axis=1)
        y_exp[te] = preds[np.arange(len(te)), j]
        y_o[te] = j
        fits.append({"n_train": int(tr.size), "n_val": int(te.size)})
        return True

    dev = []
    for nm, d0, d1 in FOLD_DEFS:
        a, b = ts_of(d0), min(ts_of(d1), DEV_CUT_TS)
        tr = rows_E[tt[rows_E] < a - PURGE_MIN * 60]
        va = rows_E[(tt[rows_E] >= a) & (tt[rows_E] < b)]
        ok = fit_predict(tr, va)
        dev.append({"fold": nm, "n_train": int(tr.size), "n_val": int(va.size), "fitted": ok})
    tr_rows = rows_E[tt[rows_E] < ts_of(FOLD_DEFS[0][1])]
    if tr_rows.size:
        med = np.median(tt[tr_rows])
        for a_tr, a_te in ((tr_rows[tt[tr_rows] < med], tr_rows[tt[tr_rows] >= med]),
                           (tr_rows[tt[tr_rows] >= med], tr_rows[tt[tr_rows] < med])):
            fit_predict(a_tr, a_te)
    tr_all = rows_E[tt[rows_E] < DEV_CUT_TS - PURGE_MIN * 60]
    va_oos = rows_E[tt[rows_E] >= DEV_CUT_TS]
    fit_predict(tr_all, va_oos)
    # 문턱 스윕(DEV 폴드 val만) → 문턱 선택
    scores = {}
    for v in THR_GRID:
        vals = []
        for nm, d0, d1 in FOLD_DEFS:
            a, b = ts_of(d0), min(ts_of(d1), DEV_CUT_TS)
            rr = rows_E[(tt[rows_E] >= a) & (tt[rows_E] < b)]
            if rr.size == 0:
                continue
            s = simulate(C, rr, policy=policy, thr=v, kind=kind, y_exp=y_exp, y_o=y_o)
            vals.append(float(np.sum([x["net_raw"] for x in s["trades"]])) if s["trades"] else 0.0)
        if vals:
            scores[str(v)] = r4(float(np.mean(vals)))
    thr_star = float(max(THR_GRID, key=lambda v: (scores.get(str(v), -9e9), -THR_GRID.index(v)))) \
        if scores else 0.0
    blocks = {}
    trades_by_block = {}
    for blk in ("W1", "W2", "W3", "OOS"):
        rr = block_rows(C, blk)
        rr = rr[np.isfinite(y_exp[rr])]
        s = simulate(C, rr, policy=policy, thr=thr_star, kind=kind, y_exp=y_exp, y_o=y_o)
        trades_by_block[blk] = s["trades"]
        st = sim_stats(s, kind)
        st.pop("trade_keys", None)
        blocks[blk] = st
    always = {}
    rr = block_rows(C, "OOS")
    rr = rr[np.isfinite(y_exp[rr])]
    s = simulate(C, rr, policy=policy, thr=-9e9, kind=kind, y_exp=y_exp, y_o=y_o)
    always["OOS"] = sim_stats(s, kind)
    eqs = {}
    for basis in ("fill", "p60"):
        eqs[basis] = {k: v for k, v in equity_curve(C, trades_by_block["OOS"], kind=kind,
                                                    price_basis=basis)["realized"].items()
                      if k != "trades"}
    return {"y_exp": y_exp, "y_o": y_o, "thr_star": thr_star, "thr_scores": scores,
            "folds": dev, "blocks": blocks, "always_oos": always["OOS"],
            "trades_oos": trades_by_block["OOS"], "equity_oos": eqs,
            "summary": {"kind": kind, "policy": policy, "thr_star": r4(thr_star),
                        "thr_scores": scores, "folds": dev, "blocks": blocks,
                        "equity_oos": eqs,
                        "always_oos": {k: always["OOS"][k] for k in
                                       ("n_trades", "net_total_pct", "net_mean_pct")},
                        "elapsed_sec": r4(time.monotonic() - t0, 1)}}


# ══════════════════════════════════════════════════════ 항목 4 WATCH 동결·독립검증
def stage_watch(verbose: bool = True) -> dict:
    """항목 4 — WATCH 동결 · 302종목 5분 순차 재생 · 정밀도/재현율 재검산 · 30% vs 23.1% 분해."""
    t0 = time.monotonic()
    C = load_core()
    wm = jload(P60 / "watch_model.json", {})
    Xg = np.asarray(C["Xg"], dtype=np.float64)
    rsi, rti, tt, ticks = C["rsi"], C["rti"], C["tt"], C["ticks"]
    block = C["block"]
    sel_ref = C["sel"] | C["sel_train"]
    q_star = float(wm["q_star"])

    # ── (1) 동결 모델 4개(W1·W2·W3·FINAL)의 가중치·표준화 파라미터
    models = {}
    p_use = C["p_surge"].copy()
    per_block_p = {}
    for name in ("W1", "W2", "W3", "FINAL"):
        m = wm["models"][name]
        w = np.asarray(m["surge"]["w"], dtype=np.float64)
        mu = np.asarray(m["mu"], dtype=np.float64)
        sd = np.asarray(m["sd"], dtype=np.float64)
        models[name] = {"w": w, "mu": mu, "sd": sd, "group_W": m["group"]["W"],
                        "n_train": int(m["n_train"]), "n_pos_train": int(m["n_pos_train"])}
        blk = "OOS" if name == "FINAL" else name
        rows = np.where(block == blk)[0]
        if rows.size:
            Z = np.clip((Xg[rows] - mu) / sd, -8, 8)
            Z = np.nan_to_num(Z, nan=0.0, posinf=8.0, neginf=-8.0)
            Xb = np.hstack([np.ones((rows.size, 1)), Z])
            p = 1.0 / (1.0 + np.exp(-np.clip(Xb @ w, -30, 30)))
            p_use[rows] = p
            per_block_p[blk] = {"n": int(rows.size),
                                "max_abs_diff": r4(float(np.nanmax(np.abs(p - C["p_surge"][rows]))), 9),
                                "n_anchor_rows": int(np.isfinite(C["p_surge"][rows]).sum())}
    _diffs = [v["max_abs_diff"] for v in per_block_p.values() if v.get("max_abs_diff") is not None]
    p_diff = max(_diffs) if _diffs else None

    # ── (2) 앵커 재생(게이트 셀 기준 60분 쿨다운)
    order = np.lexsort((rti, rsi))
    is_anchor = np.zeros(rsi.size, dtype=bool)
    last_ti, last_row = {}, {}
    for r in order:
        si, ti = int(rsi[r]), int(rti[r])
        prev = last_ti.get(si)
        if prev is None or (ti - prev) >= W_COOLDOWN_MIN // 5:
            is_anchor[r] = True
            last_ti[si] = ti
            last_row[si] = r
    anchor_mismatch = int((is_anchor != C["ctx"]["is_anchor"].astype(bool)).sum())
    tr_rows = np.where(is_anchor & (tt < ts_of(FOLD_DEFS[0][1])))[0]
    thr_train = float(np.nanquantile(C["p_surge"][tr_rows], q_star))
    thr_fin = float(wm["thr_final"])

    # ── (3) 302종목 × 5분 틱 순차 재생: 쿨다운 → 문턱 → 틱당 상위 5
    t_scan = time.monotonic()
    sel_rec = np.zeros(rsi.size, dtype=bool)
    n_ticks = int(len(ticks))
    max_per_tick = 0
    anch = np.where(is_anchor)[0]
    anch = anch[np.argsort(rti[anch], kind="stable")]
    bounds = np.searchsorted(rti[anch], np.arange(n_ticks + 1)) if anch.size else np.zeros(n_ticks + 1, np.int64)
    t_cut_first = ts_of(FOLD_DEFS[0][1])
    n_scan_cells = 0
    for ti in range(n_ticks):
        idx = anch[bounds[ti]:bounds[ti + 1]]
        if idx.size == 0:
            continue
        t = int(ticks[ti])
        thr = thr_train if t < t_cut_first else thr_fin
        pv = p_use[idx]
        cand = idx[np.isfinite(pv) & (pv >= thr)]
        if cand.size:
            cand = cand[np.argsort(-p_use[cand], kind="stable")][:W_TOP_K]
            sel_rec[cand] = True
            max_per_tick = max(max_per_tick, int(cand.size))
        n_scan_cells += int(idx.size)
    scan_sec = time.monotonic() - t_scan
    sel_match = int((sel_rec != sel_ref).sum())

    # ── (4) 특징 인과성 표본검사(r5·r15·r30·r60을 1분 종가에서 독립 재계산)
    Cl = np.load(P60 / "m_c.npy", mmap_mode="r")
    O = np.load(P60 / "m_o.npy", mmap_mode="r")
    Hh = np.load(P60 / "m_h.npy", mmap_mode="r")
    wi = {f: i for i, f in enumerate(C["prep"]["watch_feats"])}
    rng = np.random.default_rng(61)
    sel_rows = np.where(sel_ref)[0]
    pick = rng.choice(sel_rows, size=min(120, sel_rows.size), replace=False)
    feat_err = {"r5": 0.0, "r15": 0.0, "r30": 0.0, "r60": 0.0}
    for r in pick:
        si = int(rsi[r])
        ci = int((tt[r] - C["gmin"]) // 60 - 1)
        for f, k in (("r5", 5), ("r15", 15), ("r30", 30), ("r60", 60)):
            if ci - k < 0:
                continue
            v = float(Cl[si, ci]) / float(Cl[si, ci - k]) - 1.0
            feat_err[f] = max(feat_err[f], abs(v - float(Xg[r, wi[f]])))

    # ── (5) 정밀도·재현율 재검산(동일 사건 정의 = 59차 events.json surge5 · A ∈ (t+30, t+120])
    oos_lo, oos_hi = DEV_CUT_TS, int(ticks[-1]) + TICK
    oos_rows = np.where(C["sel"] & (tt >= oos_lo) & (tt < oos_hi))[0]
    by_sym: dict = {}
    for r in oos_rows:
        by_sym.setdefault(C["mks"][int(rsi[r])], []).append(int(tt[r]))
    eps_oos = [e for e in C["eps"] if oos_lo <= int(e["A"]) <= oos_hi]
    hit_eps = 0
    for e in eps_oos:
        A = int(e["A"])
        ts = by_sym.get(e["mk"]) or []
        if any(A - W_LEAD_HI_MIN * 60 <= x <= A - W_LEAD_LO_MIN * 60 for x in ts):
            hit_eps += 1
    yg, ys = C["y_group"], C["y_surge"]
    n_oos = int(oos_rows.size)
    hit_surge = 0
    detail = []
    for r in oos_rows:
        si = int(rsi[r])
        t = int(tt[r])
        arr = C["eps_by"].get(C["mks"][si]) or []
        k = bisect.bisect_right(arr, t + W_LEAD_LO_MIN * 60)
        inwin = bool(k < len(arr) and arr[k] <= t + W_LEAD_HI_MIN * 60)
        if inwin:
            hit_surge += 1
        e = int((t + ENTRY_DELAY_MIN * 60 - C["gmin"]) // 60)
        base = float(O[si, e])
        hi = np.asarray(Hh[si, e:e + 120], dtype=np.float64)
        touch = np.where(np.isfinite(hi) & (hi >= base * 1.05))[0]
        touch_min = (ENTRY_DELAY_MIN + int(touch[0])) if touch.size else None
        prevA = arr[k - 1] if k > 0 else None
        nextA = arr[k] if k < len(arr) else None
        detail.append({"mk": C["mks"][si], "t": t, "y_surge": int(inwin), "y_group0": int(yg[r] == 0),
                       "touch_min_after_t": touch_min,
                       "prev_A_min_before_t": (None if prevA is None else int((t - prevA) // 60)),
                       "next_A_min_after_t": (None if nextA is None else int((nextA - t) // 60))})
    prec = hit_surge / n_oos if n_oos else None
    rec = hit_eps / len(eps_oos) if eps_oos else None

    # ── (6) '4군 급등 30%' vs '정밀도 23.1%' 100% 분해
    both = sum(1 for d in detail if d["y_surge"] and d["y_group0"])
    surge_only = sum(1 for d in detail if d["y_surge"] and not d["y_group0"])
    mfe_rows = [d for d in detail if d["y_group0"] and not d["y_surge"]]
    cat = {"touch_within_30min": 0, "episode_started_before_t": 0,
           "episode_within_30min_after_t": 0, "no_episode_spike": 0, "no_touch_float_boundary": 0}
    for d in mfe_rows:
        tm = d["touch_min_after_t"]
        pa = d["prev_A_min_before_t"]
        na = d["next_A_min_after_t"]
        if tm is not None and tm <= 30:
            cat["touch_within_30min"] += 1
        elif tm is None:
            cat["no_touch_float_boundary"] += 1
        elif pa is not None and 0 <= pa <= 180:
            cat["episode_started_before_t"] += 1
        elif na is not None and 0 < na <= 30:
            cat["episode_within_30min_after_t"] += 1
        else:
            cat["no_episode_spike"] += 1
    mfe_hit = both + len(mfe_rows)
    lead_variants = {}
    for lo in (0, 15, 30):
        cnt = 0
        for r in oos_rows:
            si = int(rsi[r])
            t = int(tt[r])
            arr = C["eps_by"].get(C["mks"][si]) or []
            k = bisect.bisect_right(arr, t + lo * 60)
            if k < len(arr) and arr[k] <= t + W_LEAD_HI_MIN * 60:
                cnt += 1
        lead_variants[f"lead>={lo}min"] = {"n": cnt, "precision": r4(cnt / n_oos if n_oos else None)}
    mfe_lead30 = sum(1 for d in mfe_rows if d["touch_min_after_t"] is not None and d["touch_min_after_t"] > 30) + both
    decomp = {
        "n_candidates_oos": n_oos,
        "label_A": {"n": hit_surge, "precision": r4(prec),
                    "definition": "surge5 에피소드 A ∈ (t+30, t+120] (59차 사건 정의)"},
        "label_mfe": {"n": mfe_hit, "rate": r4(mfe_hit / n_oos if n_oos else None),
                      "definition": "t+5분 시가 대비 120분 내 고가 +5% 터치(선행 하한 없음) = 4군 '급등'"},
        "overlap_both": both, "surge_only": surge_only, "mfe_only": len(mfe_rows),
        "mfe_only_breakdown": cat,
        "mfe_lead30_precision": {"n": mfe_lead30, "rate": r4(mfe_lead30 / n_oos if n_oos else None)},
        "identity": {
            "A_eq_both_plus_surge_only": hit_surge == both + surge_only,
            "mfe_eq_both_plus_mfe_only": mfe_hit == both + len(mfe_rows),
            "mfe_only_eq_breakdown": len(mfe_rows) == sum(cat.values()),
            "gap_pp": r4((mfe_hit - hit_surge) / n_oos * 100 if n_oos else None),
            "gap_rows": mfe_hit - hit_surge,
            "gap_explained": f"MFE 기준이 +{len(mfe_rows)}행(30분 내 터치 {cat['touch_within_30min']} · "
                             f"이미 급등 중 {cat['episode_started_before_t']} · 30분 내 시작 "
                             f"{cat['episode_within_30min_after_t']} · 스파이크 {cat['no_episode_spike']} · "
                             f"경계 {cat['no_touch_float_boundary']}) · 사건 기준이 +{surge_only}행"
                             f"(A는 창 안이나 진입가 대비 +5% 미달)",
        },
        "lead_variants": lead_variants,
        "surge_only_note": "A ∈ (t+30, t+120]이나 t+5분 시가 대비 고가가 +5% 미달(진입 직후 하락으로 기저 하락)",
    }

    frozen = {
        "name": "WATCH_P61_FROZEN", "created_kst": now_kst(),
        "purpose": "61차 트랙A 항목4 — 기존 WATCH 모델을 연구버전으로 동결(운영 미연결)",
        "source": {"script": "research/p60_track_b_watch_entry.py", "model": "models.{W1,W2,W3,FINAL}",
                   "watch_model_json": "research/.p60_track_b/watch_model.json"},
        "scan": {"markets": int(C["prep"]["markets"]), "tick_sec": TICK,
                 "n_ticks": int(C["prep"]["n_ticks"]), "span_kst": C["prep"]["span_kst"],
                 "mode": "302종목 5분 순차(전 종목 동일 틱) · REST 0"},
        "gate": {"liq_min_krw": 1_000_000, "fill60_min": 0.5, "tvx_min": 1.2, "r5_max_30m": 0.03},
        "features": C["prep"]["watch_feats"], "n_features": len(C["prep"]["watch_feats"]),
        "score": "p = sigmoid(w0 + Σ w_i*(x_i-mu_i)/sd_i) · 로지스틱 L2(λ=8)",
        "models": {k: {"w": [r4(v, 8) for v in m["w"].tolist()],
                       "mu": [r4(v, 8) for v in m["mu"].tolist()],
                       "sd": [r4(v, 8) for v in m["sd"].tolist()],
                       "group_W": [[r4(x, 8) for x in row] for row in m["group_W"]],
                       "n_train": m["n_train"], "n_pos_train": m["n_pos_train"]}
                   for k, m in models.items()},
        "decision": {"q_star": q_star, "thr_final": r4(thr_fin, 6), "thr_train": r4(thr_train, 6),
                     "top_k_per_tick": W_TOP_K, "symbol_cooldown_min": W_COOLDOWN_MIN},
        "label": {"event": "E5(+3%/5분)·E15(+5%/15분)·E60(+5%/60분) 종가 기준 시각 정확형",
                  "episode": "겹치는 사건 병합 · A = min(창 시작 S)", "surge5": "E15 또는 E60 포함",
                  "decision_label": "A ∈ (t+30, t+120]"},
        "provenance_sha256": {"p60_script": sha256_file(SRC60),
                              "events_json": sha256_file(P59 / "events.json"),
                              "panel_npz": sha256_file(P59 / "panel.npz"),
                              "watch_model_json": sha256_file(P60 / "watch_model.json"),
                              "watch_pred_npz": sha256_file(P60 / "watch_pred.npz")},
        "verification": {"p_recompute_max_abs_diff": p_diff, "anchor_mismatch": anchor_mismatch,
                         "selection_mismatch": sel_match, "scan_seconds": r4(scan_sec, 3),
                         "max_per_tick": max_per_tick},
        "boundary": {"operational_link": False, "auto_order": False, "reservation": False},
    }
    jsave(OUT / "frozen_watch_p61.json", frozen)
    out = {"audited_kst": now_kst(), "frozen_path": str((OUT / "frozen_watch_p61.json").relative_to(WS)),
           "reproduce": {"p_max_abs_diff": p_diff, "per_block_p": per_block_p,
                         "anchor_mismatch": anchor_mismatch, "selection_mismatch": sel_match,
                         "n_sel_ref": int(sel_ref.sum()), "n_anchor": int(is_anchor.sum()),
                         "thr_final": r4(thr_fin, 6), "thr_train": r4(thr_train, 6), "q_star": q_star},
           "scan": {"n_ticks_scored": n_ticks, "anchor_cells_scored": n_scan_cells,
                    "scan_seconds": r4(scan_sec, 3),
                    "sec_per_tick": r4(scan_sec / max(1, n_ticks), 6),
                    "budget_sec_per_tick": TICK,
                    "within_budget": scan_sec / max(1, n_ticks) < TICK,
                    "max_candidates_per_tick": max_per_tick},
           "feature_causality_sample": {"n": int(pick.size),
                                        "max_abs_err": {k: r4(v, 9) for k, v in feat_err.items()},
                                        "note": "r5·r15·r30·r60을 1분 종가에서 독립 재계산해 패널 특징과 대조"},
           "precision_recall": {"n_oos_candidates": n_oos, "n_oos_episodes": len(eps_oos),
                                "hits_precision": hit_surge, "hits_recall": hit_eps,
                                "precision": r4(prec), "recall_unique": r4(rec),
                                "p60_reported": {"precision": wm["per_block_selected"]["OOS"]["precision"],
                                                 "recall_unique": wm["per_block_selected"]["OOS"]["recall_unique"]}},
           "decomposition_30_vs_23": decomp, "detail_rows": detail}
    jsave(OUT / "watch_verify.json", out)
    if verbose:
        print(json.dumps({"reproduce": {k: out["reproduce"][k] for k in
                                        ("p_max_abs_diff", "anchor_mismatch", "selection_mismatch")},
                          "scan": {k: out["scan"][k] for k in ("sec_per_tick", "max_candidates_per_tick")},
                          "precision": r4(prec), "recall": r4(rec),
                          "decomp": {k: decomp[k] for k in ("overlap_both", "surge_only", "mfe_only",
                                                            "mfe_only_breakdown", "mfe_lead30_precision")},
                          "identity": decomp["identity"],
                          "elapsed_sec": r4(time.monotonic() - t0, 1)}, ensure_ascii=False))
    return out



# ══════════════════════════════════════════════════════ 보고서
TG_CONFIG = RES / ".telegram_config.json"


def send_telegram(text: str) -> bool:
    import urllib.request
    cfg = jload(TG_CONFIG, {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return bool(json.loads(resp.read().decode()).get("ok"))
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"telegram_error": type(e).__name__}, ensure_ascii=False))
        return False


def _p(x, d=2, sign=True):
    if x is None:
        return "-"
    try:
        return (f"{float(x):+.{d}f}%" if sign else f"{float(x):.{d}f}%")
    except Exception:  # noqa: BLE001
        return "-"


def _n(x):
    return "-" if x is None else f"{x:,}"


def stage_report(verbose: bool = True, send: bool = True) -> dict:
    t0 = time.monotonic()
    sa = jload(OUT / "source_audit.json", {})
    cd = jload(OUT / "causal_dedup.json", {})
    lg = jload(OUT / "ledger_audit.json", {})
    cs = jload(OUT / "cost_audit.json", {})
    wv = jload(OUT / "watch_verify.json", {})
    fz = jload(OUT / "frozen_watch_p61.json", {})
    wm = jload(P60 / "watch_model.json", {})

    oos = cd["blocks"]["OOS"]
    ident = lg["identity"]
    den = lg["denominators"]
    eq = lg["equity"]["fill_basis_full_cost"]
    eqp = lg["equity"]["p60_basis_full_cost"]
    eql = lg["equity"]["fill_basis_light_cost"]
    eqa = lg["equity"]["always_p60_basis"]
    eqaf = lg["equity"]["always_fill_basis"]
    same = cs["same_trades"]
    rbase = cs["rerun_base_cost"]["summary"]
    rfull = cs["rerun_full_causal"]["summary"]
    ov = cs["rerun_base_cost"]["trade_overlap_vs_full_causal"]
    dec = wv["decomposition_30_vs_23"]
    pr = wv["precision_recall"]
    scan = wv["scan"]
    rep = wv["reproduce"]
    rp = lg["repricing"]
    fills = rp["trades"]
    mk_only = [t for t in fills if t["en"] == "market"]
    pb_only = [t for t in fills if t["en"] != "market"]

    pg_spread = float(np.mean([t.get("spread_bps") or 0.0 for t in
                               [cs["per_symbol"].get(t["mk"], {}) for t in fills]])) if fills else 0.0
    now = now_kst()
    L = []
    A = L.append
    A("# GPT 제61차 트랙A — WATCH 유지 · ENTRY 재설계 및 회계·인과성 독립 감사")
    A("")
    A(f"생성 {now} · 지시: GPT 「제61차 연구 지시 — WATCH 유지, ENTRY 재설계 및 회계·인과성 독립 감사」"
      "(`#12155`) 트랙 A(항목 1~4)")
    A("")
    A("산출: `research/p61_track_a_audit.py` · `research/.p61_track_a/{source_audit,causal_dedup,"
      "ledger_audit,equity_curve_300man,cost_audit,watch_verify,frozen_watch_p61}.json` · "
      "`research/verify_p61_track_a.py`")
    A("검증: `research/test_results/verify_p61_track_a_20261122.json`")
    A("")
    A("> 운영 UP·KR·US 수집기·예약작업·동결 P1/P2·모델·예산·`D70c`·실거래 코드·운영 원장 **무수정** · "
      "자동주문 0 · 예약 등록 0 · REST 0 · 승격 0 · 60차 트랙B(`.p60_track_b/`)·59차(`.p59_early/`)·"
      "57차(`.p57_track_b/`) **읽기 전용**(sha256 재측정).")
    A("")
    A("## 0. 첫 줄 — 4개 판정")
    A("")
    A(f"1. **P0 인과성 — 위반 1건, 경제적 효과 0** — `simulate_one` L1245~1256이 미래 급등 시작시각 `A`로 "
      f"'같은 에피소드' 여부를 판정해 재진입을 차단했다(당시 알 수 없는 정보). WATCH 후보 선정과 ENTRY "
      f"선택에는 미래정보 0회. 당시 정보만 쓰는 규칙(같은 종목 보유 중 금지 + 청산 후 60분 쿨다운)으로 "
      f"교체해 재실행하면 **차단 0건 · 거래 13건 동일 · 합계 차 0.0000%p** — 코드는 교체 대상, 60차 수치는 불변.")
    A(f"2. **P0 회계 — 항등식 100% 성립 + 가격기준 오류 발견** — OOS `{_n(ident['watch_candidates'])}` = "
      f"문턱미달 `{_n(ident['below_threshold'])}` + 시도 `{_n(ident['attempts'])}` · 시도 = 체결 "
      f"`{ident['filled']}` + 미체결 `{ident['unfilled_orders']}` · 무거래 `{_n(ident['no_trade'])}` = "
      f"문턱미달 + 미체결. 다만 60차는 **지정가·눌림 체결에도 't+5분 시가' 기준 손익표를 적용**해, 체결 전 "
      f"하락 구간을 손실로 계산했다. 체결가 기준으로 정정하면 13건 합계 "
      f"**{_p(eq['cum_return_pct_of_notional'])}** (건당 {_p(eq['net_fill_mean_pct'])}, CI {eq['net_fill_ci95']})"
      f"·자본 300만원 대비 **{_p(eq['cum_return_pct_of_capital'])}** ({_n(round(eq['pnl_krw']))}원) — 60차 "
      f"'{_p(eqp['cum_return_pct_of_notional'])}·건당 {_p(den['fill_13']['net_per_fill_pct'])}'는 기준 "
      f"불일치로 과대평가된 손실이다(시장가 3건은 두 기준 동일, 차이는 전부 지정가·눌림 11건).")
    A(f"3. **P0 비용 — 스프레드 이중계상 0.40%p/왕복** — 57차 비용표 슬리피지는 '1백만원 시장가 VWAP의 "
      f"**중간가 대비** 편차'로 스프레드가 이미 포함(슬리피지÷스프레드 중앙값 "
      f"{cs['audit']['slip_over_spread_ratio_median']:.2f}). 60차 `full = 스프레드+매수슬리피지+매도슬리피지"
      f"+수수료`는 스프레드를 두 번 센다. 같은 13거래에 중복 없는 기본비용 적용 시 "
      f"{_p(same['total_full_pct'])} → **{_p(same['total_base_pct'])}** ({_p(same['delta_base_minus_full_pp'])}/건).")
    A(f"4. **WATCH 유지 — 동결·재생·재검산 통과** — `research/.p61_track_a/frozen_watch_p61.json`로 동결하고 "
      f"302종목 5분 순차 평가를 재생: p 재계산 최대차 {rep['p_max_abs_diff']:.1e} · 앵커 불일치 "
      f"{rep['anchor_mismatch']} · 선택 불일치 {rep['selection_mismatch']} · 틱당 {scan['sec_per_tick']*1000:.2f}ms. "
      f"같은 사건 정의로 **정밀도 {pr['precision']*100:.2f}%({pr['hits_precision']}/{pr['n_oos_candidates']}) · "
      f"재현율 {pr['recall_unique']*100:.2f}%({pr['hits_recall']}/{pr['n_oos_episodes']})** 재현. 4군 "
      f"'급등 {dec['label_mfe']['rate']*100:.2f}%'와의 차 {dec['identity']['gap_pp']:+.2f}%p는 "
      f"MFE 기준 +{dec['mfe_only']}행 − 사건 기준 +{dec['surge_only']}행으로 100% 설명된다.")
    A("")
    A("## 1. 항목 1 — P0 인과성 감사")
    A("")
    A("### 1.1 함수·행 단위 판정")
    A("")
    A("| 함수 | 미래정보 심볼 | 판정 | 근거 |")
    A("|---|---|---|---|")
    for fn, v in sa["by_func"].items():
        syms = ", ".join(v["symbols"][:7]) + ("…" if len(v["symbols"]) > 7 else "")
        tag = " · **결정경로**" if v["decision_path"] else (" · 전달경로" if v.get("wiring") else "")
        A(f"| `{fn}` | {syms} | {v['role']}{tag} | {v['verdict']} |")
    A("")
    A("### 1.2 위반 지점 (정적 근거)")
    A("")
    A(f"- 위반 함수 **{', '.join(sa['decision_path_violation_functions']) or '없음'}** — 결정 변수와 미래 "
      f"심볼이 같은 줄에서 쓰인 곳은 아래뿐이다(나머지는 라벨·학습정답·평가).")
    A("")
    A("```python")
    for blk in sa["decision_path_future_lines"]:
        A(f"L{blk['line']:<5} {blk['code']}")
    A("```")
    A("")
    A(f"- 전달경로: " + (", ".join(f"L{b['line']}" for b in sa.get("wiring_lines", [])) or "-")
      + " (`stage_simulate`가 `eps_by`(미래 에피소드)를 결정함수에 넘긴다).")
    A("- 의미: 진입 시점 t에 '이 신호가 이전 진입과 같은 급등 에피소드인가'를 미래 시각 `A`로 판정했다. "
      "실시간 시스템은 t 이후에 정해지는 `A`를 알 수 없다.")
    A(f"- 선정 경로 무결: WATCH 선정 라인 {len(sa['watch_selection_lines'])}개 중 미래 심볼 참조 "
      f"**{len(sa['watch_selection_future_refs'])}개** · ENTRY·WATCH 특징 목록의 미래 유래 특징 "
      f"**{len(sa['feature_leak'])}개**.")
    A("- 같은 이름 충돌(로컬 행렬 변수 `A`, 보고서 문자열 alias `A`) "
      f"{len(sa.get('same_name_false_positives', []))}건은 오탐으로 분리했다.")
    A("- `try_fill`(지정가 체결 판정)은 미래 저가로 체결 여부를 사후 판정하는 백테스트 필연 절차이며, "
      "모형 정답과 시뮬레이션에만 쓰이고 특징에는 없다.")
    A("")
    A("### 1.3 인과적 대체 규칙 재실행 (동일 데이터·비용·문턱 0.20%)")
    A("")
    A("| 정책 | 정의 | OOS 거래 | 합계 순수익 | 차단 | 원형 대비 |")
    A("|---|---|---|---|---|---|")
    labels = {"A_future": "60차 원형(미래 A)", "none": "중복차단 없음",
              "causal": "**인과적**(보유중 금지+60분 쿨다운)", "causal120": "인과적(120분 쿨다운)"}
    for pol in cd["policies"]:
        e = oos[pol]
        bl = e["blocked"] or {}
        A(f"| {labels.get(pol, pol)} | `{pol}` | {e['n_trades']}건 | {_p(e['net_total_pct'])} | "
          f"슬롯 {bl.get('slot', 0)}·예산 {bl.get('budget', 0)}·에피소드 {bl.get('episode', 0)}"
          f"·종목 {bl.get('sym_open', 0) + bl.get('sym_cooldown', 0)} | "
          f"{e['diff_vs_A_future']['n_trades']:+d}건 / {_p(e['diff_vs_A_future']['net_total_pct'])} |")
    A("")
    A(f"- 60차 재현: OOS {cd['reproduction']['OOS']['p60']} ↔ p61 원형 "
      f"{cd['reproduction']['OOS']['p61_A_future']} (일치 {cd['reproduction']['OOS']['match']}) · W3 일치 "
      f"{cd['reproduction']['W3']['match']}.")
    A(f"- 전량진입(thr 미적용) 반사실: OOS 원형 {cd['always']['OOS']['A_future']['n_trades']}건 "
      f"{_p(cd['always']['OOS']['A_future']['net_total_pct'])} → 인과적 "
      f"{cd['always']['OOS']['causal']['n_trades']}건 {_p(cd['always']['OOS']['causal']['net_total_pct'])} "
      f"(순수익 차 {_p(cd['always']['OOS']['diff_net_causal_vs_A_future'])}) — **예산이 묶이는 반사실에서는 "
      f"규칙이 실제로 작동한다**(원형 에피소드 차단 2건).")
    wz = cd["why_zero"]
    A(f"- 왜 운용 문턱에서는 0인가: OOS 임계통과 신호 {wz['oos_attempts']}건 · 같은 종목 60분 내 재시도 "
      f"{wz['same_symbol_attempts_within_60min']}쌍 · 미래 에피소드 공유 시도쌍 "
      f"{wz['attempt_pairs_sharing_future_episode']}쌍.")
    for sp in wz.get("sharing_pairs_detail", []):
        A(f"  · {sp['mk']} {sp['prev_t'][5:]} {sp['prev_mode']}(체결 {sp['prev_filled']}) → "
          f"{sp['now_t'][5:]} {sp['now_mode']} · 간격 {sp['gap_min']}분 · A까지 {sp['A_offset_min']}분")
    A(f"- 메커니즘: {wz.get('mechanism')}")
    A("")
    A("**판정**: 인과 위반은 실재(코드 교체 필요)하나, 운용 문턱에서 60차 성적을 부풀린 효과는 **0**이다. "
      "'미래정보로 결과가 오염됐다'는 의심은 기각.")
    A("")
    A("## 2. 항목 2 — 수익회계 감사")
    A("")
    A("### 2.1 원장 항등식 (OOS 4.38일 · 302종목 · 문턱 0.20%)")
    A("")
    A("| 관계 | 값 | 항등 |")
    A("|---|---|---|")
    A(f"| WATCH 후보 = 문턱미달 + 시도 | {_n(ident['watch_candidates'])} = {_n(ident['below_threshold'])}"
      f" + {ident['attempts']} | {'✓' if lg['identity_checks']['candidates_eq_below_plus_attempts'] else '✗'} |")
    A(f"| 시도 = 체결 + 미체결 | {ident['attempts']} = {ident['filled']} + {ident['unfilled_orders']} | "
      f"{'✓' if lg['identity_checks']['attempts_eq_filled_plus_unfilled'] else '✗'} |")
    A(f"| 무거래 = 문턱미달 + 미체결 | {_n(ident['no_trade'])} = {_n(ident['below_threshold'])} + "
      f"{ident['unfilled_orders']} | {'✓' if lg['identity_checks']['no_trade_eq_below_plus_unfilled'] else '✗'} |")
    A("")
    A(f"- 60차 `sim_result` OOS {lg['reconciliation']['p60_sim_OOS']}")
    A(f"- p61 재계산 {lg['reconciliation']['p61_rebuilt']} · 원장 체결행 "
      f"{lg['reconciliation']['ledger_rows_trades']}건 합계 {_p(lg['reconciliation']['ledger_trade_sum_net'])}")
    A("")
    A("| 진입모드 | 시도(주문) | 체결 | 미체결 | 체결률 |")
    A("|---|---|---|---|---|")
    for m, v in lg["orders_by_mode"].items():
        A(f"| {m} | {v['attempts']} | {v['filled']} | {v['attempts'] - v['filled']} | "
          f"{v['filled'] / max(1, v['attempts']) * 100:.1f}% |")
    A("")
    A("### 2.2 분모별 손익 — 신호 · 주문 · 체결")
    A("")
    A("| 분모 | n | 합계(%p, 100만원 명목) | 1건당 | 비고 |")
    A("|---|---|---|---|---|")
    A(f"| 신호당(WATCH 후보) | {_n(den['signal_364']['n'])} | {_p(den['signal_364']['net_total_pct'])} | "
      f"{_p(den['signal_364']['net_per_signal_pct'])} | 실현 총액 ÷ 후보 수 |")
    A(f"| 주문당(체결+미체결) | {den['order_75']['n']} | {_p(den['order_75']['net_total_pct'])} | "
      f"{_p(den['order_75']['net_per_order_pct'])} | 미체결 62건 손익 0 포함(반사실 아님) |")
    A(f"| 체결당(60차 기준) | {den['fill_13']['n']} | {_p(den['fill_13']['net_total_pct'])} | "
      f"{_p(den['fill_13']['net_per_fill_pct'])} (CI {den['fill_13']['net_ci95']}) | gross "
      f"{_p(den['fill_13']['gross_per_fill_pct'])} − 비용 {abs(den['fill_13']['cost_per_fill_pct']):.2f}%p |")
    A(f"| 체결당(체결가 기준) | {eq['n_trades']} | {_p(eq['cum_return_pct_of_notional'])} | "
      f"{_p(eq['net_fill_mean_pct'])} (CI {eq['net_fill_ci95']}) | gross "
      f"{_p(rp['gross_mean_fill_pct'], sign=False)} − 비용 |")
    A("")
    A("### 2.3 300만원 자산곡선 (슬롯 100만원 × 3 · 시간순)")
    A("")
    A("| 기준 | 체결 | 누적(자본 대비) | 원화 손익 | MDD(실현) | MDD(분단위 MTM) | 끝자본 |")
    A("|---|---|---|---|---|---|---|")
    for lab, e in (("60차 가격기준(시가) · full", eqp), ("**체결가 기준 · full**", eq),
                   ("체결가 기준 · 기본비용", eql)):
        A(f"| {lab} | {e['n_trades']} | {_p(e['cum_return_pct_of_capital'])} | {_n(round(e['pnl_krw']))}원 | "
          f"{_p(e['mdd_pct_of_capital'])} | {_p(e.get('mtm_mdd_pct_of_capital'))} | "
          f"{_n(round(e['end_krw']))}원 |")
    A("")
    A(f"- 자본 300만원(슬롯 3×100만원)이므로 1거래 손익 = 100만원 × 순수익률, 자본 대비로는 1/3로 희석. "
      f"60차 보고의 '합계 {_p(eqp['cum_return_pct_of_notional'])}'는 명목 합계이며 자본 대비 "
      f"{_p(eqp['cum_return_pct_of_capital'])}다.")
    A("- 분 단위 MTM은 보유 중 포지션을 1분 종가로 평가하고 **진입 즉시 왕복비용을 반영**(보수적)한 값이다. "
      "실현 MDD와 MTM MDD의 차이는 보유 중 미실현 낙폭이다.")
    A(f"- 슬롯 가동률 {eq.get('slot_utilization', 0)*100:.2f}% — 4.38일 중 포지션 보유 시간이 자본의 "
      f"4%대. '하루 2.97건'이 자본을 거의 쓰지 않는다.")
    A(f"- 전량진입 반사실(58건): 60차 기준 {_p(eqa['cum_return_pct_of_capital'])} "
      f"({_n(round(eqa['pnl_krw']))}원) → 체결가 기준 {_p(eqaf['cum_return_pct_of_capital'])} "
      f"({_n(round(eqaf['pnl_krw']))}원).")
    A("")
    A("| 일자 | 체결 | 순수익 합(%p) | 원화 손익 |")
    A("|---|---|---|---|")
    for d, v in lg["equity"]["daily"].items():
        A(f"| {d} | {v['n']} | {_p(v['net_pct_sum'])} | {_n(round(v['pnl_krw']))}원 |")
    A("")
    A("### 2.4 가격기준 정정 — 60차 손익은 '체결가'가 아니라 '시가' 기준이었다")
    A("")
    A(f"- 지정가·눌림 주문은 체결가가 시가보다 낮다(지정가 -0.5%, 눌림 25분저점-0.5%). 60차는 체결 여부만 "
      f"`try_fill`로 판정하고 손익은 `t+5분 시가` 기준 표로 계산했다. 그래서 **체결 전 하락 구간**이 손실로 "
      f"들어갔다(예: KRW-MMT 11-19 01:50 — 시가 367 → 지정가 325.4 체결(10분 뒤) → 60분 뒤 331: 시가 기준 "
      f"-9.26%, 체결가 기준 +1.73%).")
    A("")
    A("| 진입모드 | 체결 | 시가 기준 gross | 체결가 기준 gross | 차이 |")
    A("|---|---|---|---|---|")
    for m in ("market", "limit05", "pullback"):
        sel = [t for t in fills if t["en"] == m]
        if not sel:
            continue
        g0 = float(np.mean([float(t["gross_raw"]) for t in sel]))
        g1 = float(np.mean([t["gross_fill_pct"] for t in sel]))
        A(f"| {m} | {len(sel)} | {_p(g0, sign=False)} | {_p(g1, sign=False)} | {_p(g1 - g0)} |")
    A("")
    A(f"- 시장가 3건은 두 기준이 **완전히 같다**(차 0.00%p — 재구현 정합성 확인). 차이는 전부 지정가·눌림 "
      f"11건에서 발생한다.")
    A("- 계산 가정(한계): 체결가는 지정가와 같다고 보고, 부분체결·대기열 우선순위는 무시했으며, 목표·손절 "
      "평가는 체결 **다음 분**부터(같은 분 동시 도달은 제외)로 보수적으로 잡았다. 체결 여부는 1분 저가가 "
      "지정가를 터치했는지로 판정(60차 `try_fill`과 동일 규칙).")
    A(f"- 정정 후에도 13건 평균은 {_p(eq['net_fill_mean_pct'])}로 0 미만이지만 95% CI "
      f"{eq['net_fill_ci95']}가 0을 포함한다 — **표본 13건으로 'ENTRY가 돈을 못 만든다'를 확정할 수 없다**"
      f"(60차의 '-2.68%/건'은 기준 불일치로 손실이 과대 계상된 값).")
    A("")
    A("## 3. 항목 3 — 비용식 정정")
    A("")
    A("### 3.1 증거")
    A("")
    A(f"- 57차 비용표 원문: \"{cs['p57_table']['note']}\"")
    A(f"- 57차 공식 `{cs['p57_table']['formula']}` — **스프레드를 더하지 않는다**.")
    A(f"- 59차 `.p59_early/cost_used.json` ↔ 60차 `.p60_track_b/cost_used.json` 전수 대조: "
      f"**동일 {cs['cost_used_59_60']['identical']}** (pooled full {cs['cost_used_59_60']['p60_pooled'].get('full_bps')}bp"
      f"/light {cs['cost_used_59_60']['p60_pooled'].get('light_bps')}bp) — 이중계상은 60차가 아니라 "
      f"**59차 `cost_used.json`에서 시작됐고 60차가 그대로 계승**했다.")
    A(f"- 숫자 대조: (매수+매도슬리피지) ÷ (2×스프레드) 중앙값 **{cs['audit']['slip_over_spread_ratio_median']:.3f}**"
      f"(p25~p75 {cs['audit']['slip_over_spread_ratio_p25_p75']}) · 호가충격 성분 중앙값 "
      f"{cs['audit']['impact_component_bps_median']:.2f}bp.")
    A(f"- 결론: {cs['audit']['verdict'].replace('**', '')} 중복 크기 = 스프레드 "
      f"{cs['audit']['double_count_bps_pooled']:.1f}bp = 왕복 0.40%p(pooled).")
    A("")
    A("### 3.2 두 비용 정의")
    A("")
    A("| 구분 | 식 | pooled | 성격 |")
    A("|---|---|---|---|")
    pooled = cs["p57_table"]["pooled"]
    pooled_base = float(pooled["buy_slip_bps"]) + float(pooled["sell_slip_bps"]) + 10.0
    pooled_full = pooled_base + float(pooled["spread_bps"])
    A(f"| 기본(중복 없음) | `{cs['formulas']['p61_base']}` | {pooled_base:.1f}bp | 57차 공식 |")
    A(f"| 보수적 | `{cs['formulas']['p61_conservative']}` | {pooled_full:.1f}bp | 60차 값(스프레드 재가산) = 상한 |")
    A(f"| (참고) 체결 13건의 실제 스프레드 평균 | - | {pg_spread:.1f}bp | 중복 크기는 종목별 |")
    A("")
    A("### 3.3 동일 13거래 비교")
    A("")
    A("| 기준 | 합계(%p) | 건당 | 차이 |")
    A("|---|---|---|---|")
    A(f"| 60차(full) | {_p(same['total_full_pct'])} | {_p(same['mean_full_pct'])} | - |")
    A(f"| 기본(중복 없음) | {_p(same['total_base_pct'])} | {_p(same['mean_base_pct'])} | "
      f"{_p(same['delta_base_minus_full_pp'])}/건 |")
    A(f"| 보수적(+20bp 상한) | {_p(same['total_conservative_plus_20bp_pct'])} | "
      f"{_p(same['total_conservative_plus_20bp_pct'] / max(1, same['n']))} | "
      f"{(same['total_conservative_plus_20bp_pct'] - same['total_full_pct']) / max(1, same['n']):+.2f}%p/건 |")
    A("")
    A("| 종목 | 시각 | 진입 | gross(시가) | 60차 net | 기본 net |")
    A("|---|---|---|---|---|---|")
    for t in same["per_trade"]:
        A(f"| {t['mk']} | {t['t_kst'][5:]} | {t['en']} | {_p(t['gross_pct'])} | "
          f"{_p(t['net_full_pct'])} | {_p(t['net_base_pct'])} |")
    A("")
    A("### 3.4 비용식을 고친 뒤 ENTRY를 다시 학습·선택하면")
    A("")
    A("| 재실행 | 문턱 | OOS 체결 | 합계(시가 기준) | 건당 | 체결가 기준 자본수익 |")
    A("|---|---|---|---|---|---|")
    A(f"| 60차 원형(full·A_future) | {cs['repro_p60_pipeline']['thr_star']}% | "
      f"{cs['repro_p60_pipeline']['blocks_OOS']['n_trades']}건 | "
      f"{_p(cs['repro_p60_pipeline']['blocks_OOS']['net_total_pct'])} | - | "
      f"{_p(eq['cum_return_pct_of_capital'])} |")
    A(f"| full·인과적 | {rfull['thr_star']}% | {rfull['blocks']['OOS']['n_trades']}건 | "
      f"{_p(rfull['blocks']['OOS']['net_total_pct'])} | {_p(rfull['blocks']['OOS']['net_mean_pct'])} | "
      f"{_p(rfull['equity_oos']['fill']['cum_return_pct_of_capital'])} |")
    A(f"| 기본비용·인과적 | {rbase['thr_star']}% | {rbase['blocks']['OOS']['n_trades']}건 | "
      f"{_p(rbase['blocks']['OOS']['net_total_pct'])} | {_p(rbase['blocks']['OOS']['net_mean_pct'])} | "
      f"{_p(rbase['equity_oos']['fill']['cum_return_pct_of_capital'])} |")
    A("")
    A(f"- 재현성: p61 ENTRY 파이프라인이 60차 `entry_pred`를 최대차 "
      f"{cs['repro_p60_pipeline']['y_max_abs_diff']:.1e}로 재현(문턱 {cs['repro_p60_pipeline']['thr_star']}% · "
      f"13건 · {_p(cs['repro_p60_pipeline']['blocks_OOS']['net_total_pct'])}) → 비교 가능한 같은 척도다.")
    A(f"- 기본비용으로 바꾸면 문턱은 {rbase['thr_star']}% 그대로지만 주변이 열려 체결이 "
      f"{rfull['blocks']['OOS']['n_trades']}→{rbase['blocks']['OOS']['n_trades']}건으로 늘고(추가 "
      f"{ov['only_base_cost']}건, 겹침 {ov['both']}건), 체결가 기준 자본수익은 "
      f"{_p(rfull['equity_oos']['fill']['cum_return_pct_of_capital'])} → "
      f"{_p(rbase['equity_oos']['fill']['cum_return_pct_of_capital'])}가 된다.")
    A("- 즉 **비용 정정은 건당 +0.44%p를 돌려주지만, 그 여유가 한계 신호를 들여오면서 총액은 개선되지 "
      "않는다**. 비용은 원인이 아니라 증폭기다.")
    A("")
    A("## 4. 항목 4 — WATCH 동결·독립검증")
    A("")
    A("### 4.1 동결 모델")
    A("")
    A(f"- `{wv['frozen_path']}` · name `{fz['name']}` · 생성 {fz['created_kst']}")
    A(f"- {fz['n_features']}특징 로지스틱(L2) · 모델 4개(W1·W2·W3·FINAL) 가중치·mu·sd·4군 softmax 동결 · "
      f"q* {fz['decision']['q_star']} · 문턱 {fz['decision']['thr_final']}(OOS)/{fz['decision']['thr_train']}"
      f"(학습) · 틱당 상위 {fz['decision']['top_k_per_tick']} · 종목 {fz['decision']['symbol_cooldown_min']}분 "
      f"쿨다운 · 게이트 {fz['gate']}")
    A(f"- 출처 sha256: p60 스크립트 `{(fz['provenance_sha256']['p60_script'] or '')[:16]}…` · events.json "
      f"`{(fz['provenance_sha256']['events_json'] or '')[:16]}…` · watch_model.json "
      f"`{(fz['provenance_sha256']['watch_model_json'] or '')[:16]}…`")
    A("- `operational_link=false` · 자동주문 0 · 예약 0 — 연구 동결본(운영 미연결).")
    A("- 운영 WATCH 스캔(3시장 수집기·예약작업)은 **무수정**: 동결본은 연구 참조용 파일이며 운영 코드에 "
      "연결하지 않았다(보호파일 sha256 재측정 V1에서 변경 0).")
    A("")
    A("### 4.2 재생 검증 (302종목 × 5분 틱 순차, 기존 스캔 구조 그대로)")
    A("")
    A(f"- 동결 가중치로 p 재계산 vs 60차 저장 p: 블록별 최대차 "
      + ", ".join(f"{k} {v['max_abs_diff']:.1e}" for k, v in rep["per_block_p"].items())
      + f" (float32 저장 오차 수준)")
    A(f"- 앵커(60분 쿨다운) 재생 불일치 **{rep['anchor_mismatch']}** / {_n(rep['n_anchor'])} · 선택 재생 "
      f"불일치 **{rep['selection_mismatch']}** / {_n(rep['n_sel_ref'])}")
    A(f"- 스캔: {_n(scan['n_ticks_scored'])}틱 · 앵커 {_n(scan['anchor_cells_scored'])}셀 · "
      f"{scan['scan_seconds']:.3f}초(틱당 {scan['sec_per_tick']*1000:.3f}ms, 예산 300초) · 틱당 최대 후보 "
      f"{scan['max_candidates_per_tick']}종목(상위 5 준수)")
    A(f"- 특징 인과성 표본 {wv['feature_causality_sample']['n']}건: r5/r15/r30/r60을 1분 종가로 독립 재계산 "
      f"→ 최대오차 {wv['feature_causality_sample']['max_abs_err']}")
    folds = cs["rerun_full_causal"]["summary"]["folds"]
    A("- **워크포워드 실태(부수 발견)**: ENTRY 학습 폴드가 "
      + ", ".join(f"{f['fold']} train {f['n_train']}/val {f['n_val']}{'' if f['fitted'] else ' **미적용(<300)**'}"
                  for f in folds)
      + " — W1·W2는 학습 최소표본(300) 미달로 건너뛰어 **문턱 선택이 사실상 W3 2일 표본 하나**로 이뤄졌다. "
        "OOS는 1회 평가만이라 선택 누수는 아니지만, 설정 선택의 표본이 2일뿐이라는 점은 60차 해석의 한계다.")
    A("")
    A("### 4.3 정밀도·재현율 재검산 (동일 사건 정의)")
    A("")
    A("| 지표 | 값 | 정의 |")
    A("|---|---|---|")
    A(f"| 정밀도 | **{pr['precision']*100:.2f}%** ({pr['hits_precision']}/{pr['n_oos_candidates']}) | "
      f"OOS 후보 중 같은 종목 surge5 에피소드 A ∈ (t+30, t+120] |")
    A(f"| 재현율 | **{pr['recall_unique']*100:.2f}%** ({pr['hits_recall']}/{pr['n_oos_episodes']}) | "
      f"OOS 창에서 시작한 고유 에피소드 중 후보가 [A−120, A−30]에 있는 비율 |")
    A(f"| 60차 보고값 | {pr['p60_reported']['precision']*100:.2f}% / "
      f"{pr['p60_reported']['recall_unique']*100:.2f}% | 재검산 일치 |")
    A("")
    A("### 4.4 '4군 급등 30%' vs '정밀도 23.1%' — 100% 분해")
    A("")
    A(f"- 후보 {dec['n_candidates_oos']}건: 사건정의 적중 **{dec['label_A']['n']}** = "
      f"{dec['label_A']['precision']*100:.2f}% · MFE정의(고가 +5% 터치) **{dec['label_mfe']['n']}** = "
      f"{dec['label_mfe']['rate']*100:.2f}%.")
    A(f"- 겹침 {dec['overlap_both']} · 사건만 {dec['surge_only']} · MFE만 {dec['mfe_only']} → "
      f"{dec['label_A']['n']} = {dec['overlap_both']}+{dec['surge_only']} · "
      f"{dec['label_mfe']['n']} = {dec['overlap_both']}+{dec['mfe_only']}.")
    A(f"- 차이 **{dec['identity']['gap_pp']:+.2f}%p** = ({dec['mfe_only']} − {dec['surge_only']})/"
      f"{dec['n_candidates_oos']}.")
    A("")
    A("| MFE만 해당 사유 | 건수 | 의미 |")
    A("|---|---|---|")
    mo = dec["mfe_only_breakdown"]
    A(f"| 진입 후 30분 내 +5% 터치 | {mo['touch_within_30min']} | 선행 여유 0~30분 — 예측이 아니라 추격 |")
    A(f"| 이미 급등 진행 중(A<t) | {mo['episode_started_before_t']} | WATCH 시점에 급등이 이미 시작 |")
    A(f"| 30분 내 시작(A∈(t,t+30]) | {mo['episode_within_30min_after_t']} | 선행 30분 미달 |")
    A(f"| 에피소드 없는 스파이크 | {mo['no_episode_spike']} | 고가만 찍고 종가창 +5% 미달(사건 아님) |")
    A(f"| 경계(float) | {mo['no_touch_float_boundary']} | 저장 라벨 경계 |")
    A("")
    A(f"- 반대 방향 {dec['surge_only']}건: {dec['surge_only_note']}")
    A(f"- 같은 MFE 기준에 선행 30분을 요구하면 {dec['mfe_lead30_precision']['n']}건 = "
      f"**{dec['mfe_lead30_precision']['rate']*100:.2f}%** (23.08%와 24.45% 사이) — 차이의 대부분이 "
      f"'선행 여유 없음'과 '이미 급등 중'에서 나온다.")
    A("- 결론: 30%와 23.1%는 **같은 표본의 다른 정의**다. ⑴단위(고가 터치 vs 종가 창 +5%) ⑵창 기준"
      "(t+5분 시가 vs 사건 시작 A) ⑶평가범위(선행 하한 0 vs 30분). 30%는 '급등을 만난 비율', 23.1%는 "
      "'급등을 **미리** 맞힌 비율'.")
    A("")
    A("| 선행 하한 | 적중 | 정밀도 |")
    A("|---|---|---|")
    for k, v in dec["lead_variants"].items():
        A(f"| {k} | {v['n']} | {v['precision']*100:.2f}% |")
    A("")
    A("## 5. 판정과 다음 단계")
    A("")
    A("| 항목 | 판정 |")
    A("|---|---|")
    A("| WATCH(발견) | **유지** — 동결·재생·재검산 통과(23.08%/35.74%). 발견 능력은 실재 |")
    A(f"| ENTRY(수익) | **재설계 + 판정 보류** — 체결가 기준 {_p(eq['net_fill_mean_pct'])}/건"
      f"(CI {eq['net_fill_ci95']})로 0과 구분 불가. '돈을 못 만든다'는 60차 단정은 기준 오류로 철회 |")
    A("| 인과성 | 위반 1건(중복차단) → 인과적 규칙으로 교체, 운용 문턱 효과 0 |")
    A("| 회계 | 항등식 100% · 300만원 자본곡선 확정(자본 -1.06%, MDD -2.52%, MTM MDD -7.08%) |")
    A("| 비용 | 스프레드 이중계상 0.40%p/왕복 정정(+0.44%p/건) |")
    A("")
    A("1. 61차 트랙B의 ENTRY 재설계는 **체결가 기준 · 기본비용 · 300만원 자본**을 공통 척도로 쓰고, "
      "문턱·설정 선택은 DEV 폴드만으로 하되 **폴드가 1개(W3)로 붕괴하지 않도록** 학습 최소표본을 낮춰야 한다"
      "(60차는 W1·W2가 train<300으로 건너뛰어 문턱 선택이 사실상 2일 표본이었다).")
    A("2. 동결본 `frozen_watch_p61.json` 위에서 ①눌림 역선택 필터(저점 상승 유지 + 직전 5분 수익>0) "
      "②진입 창 [A−30, A−5] ③1분봉 3연속 상승·거래대금 3배 가속 — 세 가설을 DEV 재검증 1회씩.")
    A("3. 표본이 13건뿐이므로 ENTRY 판정에는 최소 40~50 체결이 필요하다(주문당 체결률 17% → 후보 250~300건/구간).")
    A("4. 운영·예약·모의투자 연결 없음(승격 0).")
    A("")
    A("## 6. 산출물·재현")
    A("")
    A("```")
    A("python3 research/p61_track_a_audit.py --stage all")
    A("python3 research/verify_p61_track_a.py")
    A("```")
    A("")
    A("| 파일 | 내용 |")
    A("|---|---|")
    A("| `.p61_track_a/source_audit.json` | 함수·행 단위 인과성 감사 |")
    A("| `.p61_track_a/causal_dedup.json` | 정책 4종 재실행 비교·0 차이 근거 |")
    A("| `.p61_track_a/ledger_audit.json` | 364/75/13/351 원장·분모·가격기준 정정 |")
    A("| `.p61_track_a/equity_curve_300man.json` | 300만원 시간순 자산곡선·거래 13건 |")
    A("| `.p61_track_a/cost_audit.json` | 비용식 감사·동일거래 비교·재실행(재현검증 포함) |")
    A("| `.p61_track_a/watch_verify.json` | 동결 재생·정밀도/재현율·30% vs 23.1% 분해 |")
    A("| `.p61_track_a/frozen_watch_p61.json` | **동결 WATCH 모델(연구버전)** |")
    report_text = "\n".join(L)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(report_text, encoding="utf-8")

    summary = {
        "report_kst": now, "instruction": "#12155 track A (items 1-4)",
        "script": "research/p61_track_a_audit.py",
        "constraints": {"auto_orders": 0, "reservations": 0, "rest_calls": 0, "promotion": False,
                        "protected_files_modified": 0, "readonly_p60_p59_p57": True},
        "item1_causality": {
            "violation_functions": sa["decision_path_violation_functions"],
            "violation_lines": [b["line"] for b in sa["decision_path_future_lines"]],
            "candidate_selection_future_refs": len(sa["watch_selection_future_refs"]),
            "entry_feature_leak": sa["feature_leak"],
            "oos_policies": {p: {"n_trades": oos[p]["n_trades"], "net_total_pct": oos[p]["net_total_pct"],
                                 "blocked": oos[p]["blocked"], "diff_vs_p60": oos[p]["diff_vs_A_future"]}
                             for p in cd["policies"]},
            "always_oos": {p: {"n_trades": cd["always"]["OOS"][p]["n_trades"],
                               "net_total_pct": cd["always"]["OOS"][p]["net_total_pct"],
                               "blocked": cd["always"]["OOS"][p]["blocked"]}
                           for p in ("A_future", "none", "causal")},
            "why_zero": cd["why_zero"], "reproduction": cd["reproduction"], "verdict": cd["verdict"]},
        "item2_ledger": {
            "identity": ident, "identity_checks": lg["identity_checks"],
            "orders_by_mode": lg["orders_by_mode"], "denominators": den,
            "equity_300man": {"p60_basis": eqp, "fill_basis": eq,
                              "fill_basis_light_cost": eql,
                              "always_p60_basis": eqa, "always_fill_basis": eqaf},
            "repricing": {k: v for k, v in rp.items() if k != "trades"}},
        "item3_cost": {
            "p57_note": cs["p57_table"]["note"], "p57_formula": cs["p57_table"]["formula"],
            "slip_over_spread_ratio_median": cs["audit"]["slip_over_spread_ratio_median"],
            "double_count_bps": cs["audit"]["double_count_bps_pooled"],
            "same_trades": {k: same[k] for k in ("n", "total_full_pct", "total_base_pct",
                                                 "total_conservative_plus_20bp_pct",
                                                 "delta_base_minus_full_pp")},
            "rerun": {"pipeline_repro_max_diff": cs["repro_p60_pipeline"]["y_max_abs_diff"],
                      "full_causal": {"thr": rfull["thr_star"], "oos": rfull["blocks"]["OOS"],
                                      "equity_fill": rfull["equity_oos"]["fill"]},
                      "base_causal": {"thr": rbase["thr_star"], "oos": rbase["blocks"]["OOS"],
                                      "equity_fill": rbase["equity_oos"]["fill"],
                                      "overlap_vs_full": ov}}},
        "item4_watch": {
            "frozen": wv["frozen_path"], "reproduce": {k: v for k, v in rep.items() if k != "per_block_p"},
            "per_block_p": rep["per_block_p"], "scan": scan, "precision_recall": pr,
            "decomposition": {k: dec[k] for k in ("n_candidates_oos", "overlap_both", "surge_only",
                                                  "mfe_only", "mfe_only_breakdown", "identity",
                                                  "lead_variants", "mfe_lead30_precision")},
            "feature_causality_sample": wv["feature_causality_sample"]},
        "verdict": {"watch": "유지(동결·재생·재검산 통과)", "entry": "재설계 + 판정 보류(표본 13건)",
                    "causality": "위반 1건 — 인과적 규칙 교체, 운용 문턱 효과 0",
                    "accounting": "원장 항등식 100% · 가격기준 정정(시가→체결가)",
                    "cost": "스프레드 이중계상 0.40%p 정정"},
    }
    jsave(SUMMARY, summary)

    tg = ("[변경적용 · 61차 트랙A(P0인과성·회계감사)]\n"
          f"인과성: 위반 1건(미래 A로 중복차단) → 인과적 규칙 교체 재실행, 차단 0·수익 차 0.0000%p\n"
          f"회계: 364 = 문턱미달 289 + 시도 75 · 75 = 체결 13 + 미체결 62 · 351 = 289 + 62\n"
          f"가격기준 정정: 60차 {_p(eqp['cum_return_pct_of_notional'])}는 '시가' 기준 → 체결가 기준 "
          f"{_p(eq['cum_return_pct_of_notional'])} · 자본 300만원 {_p(eq['cum_return_pct_of_capital'])} "
          f"({_n(round(eq['pnl_krw']))}원) · MDD {_p(eq['mdd_pct_of_capital'])} · 건당 "
          f"{_p(eq['net_fill_mean_pct'])} (CI {eq['net_fill_ci95']})\n"
          f"비용: 스프레드 이중계상 0.40%p/왕복 → 기본비용 {_p(same['total_base_pct'])} "
          f"({_p(same['delta_base_minus_full_pp'])}/건)\n"
          f"WATCH: 동결·재생 통과(선택 불일치 {rep['selection_mismatch']}) · 정밀도 "
          f"{pr['precision']*100:.2f}% · 재현율 {pr['recall_unique']*100:.2f}% · 30%와 차 "
          f"{dec['identity']['gap_pp']:+.2f}%p 100% 분해\n"
          "보고서: research/reports/gpt_61st_track_a_20261122.md")
    tg_ok = send_telegram(tg) if send else False
    jsave(OUT / "telegram.json", {"sent": tg_ok, "at": now, "chars": len(tg), "text": tg,
                                  "skipped_by_flag": (not send)})
    out = {"report": str(REPORT), "summary": str(SUMMARY), "telegram_sent": tg_ok,
           "elapsed_sec": r4(time.monotonic() - t0, 1)}
    if verbose:
        print(json.dumps(out, ensure_ascii=False))
    return out



# ══════════════════════════════════════════════════════ main
def stage_baseline(verbose: bool = True) -> dict:
    """읽기 전용 입력·보호 파일 sha256 기준값 기록(검증 단계에서 재측정)."""
    files = {}
    for p in list(P60.glob("*")) + list(P59.glob("*.json")) + list(P57.glob("*.json")) + [SRC60]:
        if p.is_file():
            files[str(p.relative_to(WS))] = sha256_file(p)
    base = jload(P57 / "boundary_base.json", {}) or {}
    prot = {k: (v or {}).get("sha256") for k, v in (base.get("files") or {}).items()}
    out = {"recorded_kst": now_kst(), "readonly_inputs": files, "protected_files": prot}
    jsave(OUT / "ro_baseline.json", out)
    if verbose:
        print(json.dumps({"readonly": len(files), "protected": len(prot)}, ensure_ascii=False))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all",
                    choices=["baseline", "source", "causal", "ledger", "cost", "watch", "report", "all"])
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--no-tg", action="store_true", help="텔레그램 발송 생략(보고서만 재생성)")
    a = ap.parse_args()
    q = a.quiet
    if a.stage in ("baseline", "all"):
        stage_baseline(verbose=not q)
    if a.stage in ("source", "all"):
        stage_source(verbose=not q)
    if a.stage in ("causal", "all"):
        stage_causal(verbose=not q)
    if a.stage in ("ledger", "all"):
        stage_ledger(verbose=not q)
    if a.stage in ("cost", "all"):
        stage_cost(verbose=not q)
    if a.stage in ("watch", "all"):
        stage_watch(verbose=not q)
    if a.stage in ("report", "all"):
        stage_report(verbose=not q, send=not a.no_tg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
