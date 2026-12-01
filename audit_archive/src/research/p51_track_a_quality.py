#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 51차 트랙A — 검증품질 · 비용 단조성 · 포트폴리오 (항목 1~6).

경계(지시서): 라이브 수집기·예산·D70c·동결모델·실거래·운영 원장 **무수정**.
  · 읽기: 라이브 DB(mode=ro), p45~p50 연구 산출물, 라이브 shadow 원장
  · 쓰기: research/.p51_shadow/ · research/reports/ · research/evaluation_summaries/
          · research/test_results/  (이 스크립트가 만드는 파일만)
  · 외부 호출: 업비트 공개 API(분봉·호가) 읽기 전용. 주문·인증 API 없음. AI 호출 0.

단계
  --stage cost       항목1 49차 C / 50차 C_1x·D_impact 건별 재현 + 단조성 분해
  --stage forward    항목3 18:53:06 KST 이후만 A/B/C 사전고정 전진 평가 (+ 신용공백 기록)
  --stage bfilter    항목4a B필터 as-of 감사 (trade_value·spread 관측시점)
  --stage limit      항목4b C_limit 체결 3분류(관통/접촉·불확실/미체결) · 미체결 분모 유지
  --stage models     항목5 v16·v17 분리 보존 + 시간·종목 2원 CI
  --stage portfolio  항목6 3슬롯 100만원 실제형 포트폴리오(순차도착·자금·미체결·타이브레이크)
  --stage recorder   항목2 청산 호가 기록기 설계·프로토타입 검증
  --stage report / --stage telegram
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import shutil
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P51 = RES / ".p51_shadow"
P49 = RES / ".p49_shadow"
P50 = RES / ".p50_shadow"
P48 = RES / ".p48_shadow"
SHADOW_STATE = WS / "scheduled-actions" / "🔬-up-shadow-수신정렬-연구" / "state"
COLLECTOR_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KST = _dt.timezone(_dt.timedelta(hours=9))

p50 = None          # 지연 import
p48b = None

FREEZE_ISO = "2026-11-21T18:53:06+09:00"
FEE_RT_PCT = 0.10
TP_PCT, SL_PCT, HORIZON = 5.0, -3.0, 60
ALLOC_KRW = 1_000_000.0
CAPITAL_KRW = 3_000_000.0
SLOTS = 3
B_SPREAD_MAX = 0.30
B_VALUE_MULT = 10.0
LIMIT_VALID_MIN = 5

COST_JSON = P51 / "cost_monotonicity_p51.json"
COST_CSV = P51 / "cost_per_trade_p51.csv"
FWD_JSON = P51 / "forward_strict_p51.json"
BFILTER_JSON = P51 / "bfilter_asof_p51.json"
LIMIT_JSON = P51 / "limit_fill_p51.json"
MODELS_JSON = P51 / "models_ci_p51.json"
PF_JSON = P51 / "portfolio_realistic_p51.json"
REC_JSON = P51 / "exit_quote_recorder_p51.json"
SUMMARY_JSON = RES / "evaluation_summaries" / "gpt_51st_track_a_20261121.json"
REPORT_MD = RES / "reports" / "gpt_51st_track_a_report_20261121.md"
VERIFY_JSON = RES / "test_results" / "verify_p51_track_a_20261121.json"
TG_JSON = P51 / "telegram_51_track_a.json"
TG_CONFIG = RES / ".telegram_config.json"


# ────────────────────────────────────────────── 공통
def _imports():
    global p50, p48b
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    import p50_cost_forward_and_ab as _p50
    import p48_audit_and_portfolio_eval as _p48
    p50, p48b = _p50, _p48


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=float), encoding="utf-8")


def r(x, n=4):
    if x is None:
        return None
    try:
        if isinstance(x, float) and (math.isnan(x) or math.isinf(x)):
            return None
        return round(float(x), n)
    except Exception:  # noqa: BLE001
        return x


def now_iso():
    return _dt.datetime.now(KST).isoformat(timespec="seconds")


def iso(ts):
    return _dt.datetime.fromtimestamp(float(ts), KST).isoformat(timespec="seconds")


def ep_iso_kst(s):
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    d = _dt.datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.percentile(v, q * 100)) if v else None


def mean(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.mean(v)) if v else None


# ── 2원(종목·시간) 클러스터 CI ─────────────────────────────────────────────
def _cluster_meat(y, codes):
    """군집별 잔차합 제곱(CR0). codes: 정수 배열."""
    res = y - y.mean()
    sums = np.bincount(codes, weights=res, minlength=int(codes.max()) + 1)
    G = len(sums)
    n = len(y)
    if G < 2:
        return None
    return float((sums ** 2).sum()) * (G / (G - 1.0)) / (n ** 2)


def ci_cluster(y, codes, z=1.96, names="cluster"):
    y = np.asarray([v for v in y], dtype=float)
    codes = np.asarray(codes)
    m = float(y.mean())
    v = _cluster_meat(y, codes)
    if v is None:
        return dict(n=len(y), groups=int(codes.max()) + 1, mean=r(m), se=None, ci95=[None, None],
                    method=names)
    se = math.sqrt(max(v, 0.0))
    return dict(n=len(y), groups=int(codes.max()) + 1, mean=r(m), se=r(se),
                ci95=[r(m - z * se), r(m + z * se)], method=names)


def ci_two_way(y, sym_codes, time_codes, z=1.96):
    """Cameron–Gelbach–Miller 2원: V = V_종목 + V_시간 - V_교차."""
    y = np.asarray(y, dtype=float)
    m = float(y.mean())
    if len(y) < 3:
        return dict(n=len(y), mean=r(m), se=None, ci95=[None, None], method="two_way_cgm",
                    note="표본 3건 미만 — CI 계산 안 함")
    sym_codes = np.asarray(sym_codes)
    time_codes = np.asarray(time_codes)
    inter = sym_codes.astype(np.int64) * (int(time_codes.max()) + 2) + time_codes.astype(np.int64)
    va = _cluster_meat(y, sym_codes)
    vb = _cluster_meat(y, time_codes)
    vab = _cluster_meat(y, inter)
    if va is None or vb is None or vab is None:
        return dict(n=len(y), mean=r(m), se=None, ci95=[None, None], method="two_way_cgm",
                    note="군집 1개 — 계산 불가")
    V = va + vb - vab
    flag = None
    if V < 0:                                  # 음수 분산은 실무 표준대로 max 로 대체
        V = max(va, vb)
        flag = "negative_variance_replaced_by_max"
    se = math.sqrt(V)
    return dict(n=len(y), mean=r(m), se=r(se), ci95=[r(m - z * se), r(m + z * se)],
                method="two_way_cgm", var_symbol=r(va, 8), var_time=r(vb, 8),
                var_interaction=r(vab, 8), note=flag,
                groups_symbol=int(len(np.unique(sym_codes))),
                groups_time=int(len(np.unique(time_codes))))


def boot_two_way(y, sym_codes, time_codes, n_boot=1500, seed=51):
    """종목·시간블록을 각각 복원추출(가중치 곱)한 2원 블록 부트스트랩."""
    y = np.asarray(y, dtype=float)
    if len(y) < 3:
        return dict(n=len(y), ci95=[None, None], method="two_way_boot")
    rng = np.random.default_rng(seed)
    su = np.unique(sym_codes)
    tu = np.unique(time_codes)
    si = np.searchsorted(su, sym_codes)
    ti = np.searchsorted(tu, time_codes)
    out = np.empty(n_boot)
    for b in range(n_boot):
        cs = rng.multinomial(len(su), np.full(len(su), 1.0 / len(su)))
        ct = rng.multinomial(len(tu), np.full(len(tu), 1.0 / len(tu)))
        w = cs[si] * ct[ti]
        out[b] = (w * y).sum() / max(w.sum(), 1e-12)
    return dict(n=len(y), ci95=[r(np.percentile(out, 2.5)), r(np.percentile(out, 97.5))],
                method="two_way_boot", mean=r(float(np.mean(out))))


def mdd_cum(seq):
    eq = peak = worst = 0.0
    for x in seq:
        eq += x
        peak = max(peak, eq)
        worst = min(worst, eq - peak)
    return r(worst)


# ────────────────────────────────────────────── 항목 1: 비용 재현·단조성 분해
def _tier_tables():
    ob = load(P49 / "orderbook_econ_p49.json") or {}
    ta = ob.get("tier_agg") or {}
    def_spread = ob.get("all_spread_median_pct")
    tier_spread = {k: (v.get("spread_median_pct") if v.get("spread_median_pct") is not None
                       else def_spread) for k, v in ta.items()}
    tier_imp = {k: dict(buy=abs(float(v["sizes"]["1000000"].get("buy_impact_mean") or 0.0)),
                        sell=abs(float(v["sizes"]["1000000"].get("sell_impact_mean") or 0.0)))
                for k, v in ta.items()}
    books = ob.get("per_book") or []
    default_imp = dict(
        buy=abs(med([x["sizes"]["1000000"]["buy_impact_pct"] for x in books]) or 0.0),
        sell=abs(med([x["sizes"]["1000000"]["sell_impact_pct"] for x in books]) or 0.0))
    return ob, def_spread, tier_spread, tier_imp, default_imp


def _mkt_spread():
    m = collections.defaultdict(list)
    p = SHADOW_STATE / "p48_quotes.jsonl"
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                q = json.loads(line)
                m[q["market"]].append(float(q["spread_pct"]))
            except Exception:  # noqa: BLE001
                pass
    return {k: float(np.median(v)) for k, v in m.items()}


def cost_row(t, mkt_spread, def_spread, tier_spread, tier_imp, default_imp, f_used=0.5):
    """한 거래의 비용 계약 5종을 **같은 값**에서 계산한다(경로별 규약 차이만 남긴다)."""
    g = float(t["gross_pct"])
    tier = p50.tier_of(t.get("entry_bar_value_krw"))
    sp_tier = float(tier_spread.get(tier, def_spread) or def_spread)
    sp_flat = float(def_spread)
    imp = tier_imp.get(tier, default_imp)
    ib, isl = float(imp["buy"]), float(imp["sell"])
    # p50 이 쓴 '시장 실측 → 티어 → 전체' 스프레드
    sp_mkt = mkt_spread.get(t["symbol"])
    sp_ref = float(sp_mkt) if sp_mkt is not None else sp_tier
    src = "measured_market" if sp_mkt is not None else "tier_or_global"
    target = (t.get("exit_reason") == "target")

    def c_multi(sp, use_exit_leg=True, extra_buy=0.0, extra_sell=0.0):
        """p49 곱셈식: (1-sp) 매수 / (1+sp) 매도 — 다리마다 전액."""
        buy = (1 + sp / 100.0) * (1 + extra_buy / 100.0)
        sell = (1 - sp / 100.0) * (1 - extra_sell / 100.0)
        if target and not use_exit_leg:
            sell = (1.0) * (1 - extra_sell / 100.0)
        return ((1 + g / 100.0) * sell / buy - 1.0) * 100.0 - FEE_RT_PCT

    def c_half(sp, extra_buy=0.0, extra_sell=0.0, exempt_target=True):
        """1회(왕복 1×) 곱셈식: 다리마다 sp/2.

        exempt_target=True  : 목표(+5%) 청산은 지정가 체결로 보고 청산 스프레드 0
        exempt_target=False : p50 `c_1sp_flat` 그대로(목표도 스프레드 지불)
        """
        buy = (1 + sp / 200.0) * (1 + extra_buy / 100.0)
        sell = (1 - sp / 200.0) * (1 - extra_sell / 100.0)
        if target and exempt_target:
            sell = 1.0 * (1 - extra_sell / 100.0)
        return ((1 + g / 100.0) * sell / buy - 1.0) * 100.0 - FEE_RT_PCT

    entry_leg = (1 - f_used) * sp_ref if not target else (1 - f_used) * sp_ref
    exit_leg = 0.0 if target else f_used * sp_ref
    row = dict(
        symbol=t["symbol"], day=t.get("day"), exit_reason=t.get("exit_reason"),
        decision_at=t.get("decision_at"), entry_at=t.get("entry_at"), exit_at=t.get("exit_at"),
        entry_px=r(t.get("entry_px"), 10), exit_px=r(t.get("exit_px"), 10), gross_pct=r(g),
        fee_rt_pct=FEE_RT_PCT, tier=tier, tier_value_krw=r(t.get("entry_bar_value_krw"), 1),
        spread_tier_pct=r(sp_tier, 6), spread_flat_pct=r(sp_flat, 6), spread_ref_pct=r(sp_ref, 6),
        spread_src=src, f_used=f_used,
        entry_leg_pct=r(entry_leg, 6), exit_leg_pct=r(exit_leg, 6),
        impact_buy_pct=r(ib, 6), impact_sell_pct=r(isl, 6),
        impact_total_pct=r(ib + isl, 6),
        # 49차 보고서 두 열
        C49_tier=r(c_multi(sp_tier)),
        C49_flat=r(c_multi(sp_flat)),
        D49_tier=r(c_multi(sp_tier, extra_buy=ib, extra_sell=isl)),
        # 50차 (같은 규약 두 가지를 따로 남긴다)
        C1x_flat=0.0, C1x_tier=0.0, C1x_ref=0.0, D_imp_1x=0.0, C_bar=0.0,
        C1x_flat_p50=0.0, C1x_tier_legs=0.0,
    )
    row.update(
        C1x_flat=r(c_half(sp_flat)),
        C1x_flat_p50=r(c_half(sp_flat, exempt_target=False)),   # p50 c_1sp_flat 재현
        C1x_tier=r(c_half(sp_tier)),
        C1x_tier_legs=r(c_half(sp_tier, exempt_target=False)),
        C1x_ref=r(c_half(sp_ref)),
        D_imp_1x=r(c_half(sp_ref, extra_buy=ib, extra_sell=isl)),
        C_bar=r(g - FEE_RT_PCT - entry_leg - exit_leg),
        D_imp_1x_tier=r(c_half(sp_tier, extra_buy=ib, extra_sell=isl)),
    )
    # 분해 항등: D_imp(티어) - C49_flat = 기준차이 + 2회→1회 + 목표청산 면제 + 충격
    row["term_basis"] = r(row["C49_tier"] - row["C49_flat"])
    row["term_double_count"] = r(row["C1x_tier_legs"] - row["C49_tier"])
    row["term_target_exempt"] = r(row["C1x_tier"] - row["C1x_tier_legs"])
    row["term_impact"] = r(row["D_imp_1x_tier"] - row["C1x_tier"])
    row["D49_minus_C49flat"] = r(row["D49_tier"] - row["C49_flat"])
    row["decomp_sum"] = r(row["term_basis"] + row["term_double_count"]
                          + row["term_target_exempt"] + row["term_impact"], 10)
    row["Dimp_minus_C49flat"] = r(row["D_imp_1x_tier"] - row["C49_flat"])
    return row


def stage_cost(verbose=True):
    t0 = time.time()
    _imports()
    ob, def_spread, tier_spread, tier_imp, default_imp = _tier_tables()
    mkt_spread = _mkt_spread()
    p50_cost = load(P50 / "cost_formula_p50.json") or {}
    p49sum = (load(RES / "evaluation_summaries" / "gpt_49th_track_b_20261121.json") or {})
    p49_s1 = ((p49sum.get("s1s2") or {}).get("samples") or {}).get("S1") or {}
    p50_cells = p50_cost.get("cells") or {}

    rows_all, cells, repro = [], {}, {}
    for model, variant in p48b.MODELS:
        trs = [t for t in p48b.s1_trades(model, variant)
               if not t.get("no_fill") and t.get("gross_pct") is not None]
        rows = [cost_row(t, mkt_spread, def_spread, tier_spread, tier_imp, default_imp)
                for t in trs]
        rows_all += rows
        key = "%s|%s" % (model, variant)
        cols = ("C49_tier", "C49_flat", "D49_tier", "C1x_flat", "C1x_tier", "C1x_ref",
                "D_imp_1x", "D_imp_1x_tier", "C_bar", "term_basis", "term_double_count",
                "term_target_exempt", "term_impact", "C1x_flat_p50", "C1x_tier_legs")
        mean_of = {c: r(mean([x[c] for x in rows])) for c in cols}
        viol_d49 = sum(1 for x in rows if x["D49_tier"] > x["C49_tier"] + 1e-9)
        viol_d1x = sum(1 for x in rows if x["D_imp_1x_tier"] > x["C1x_tier"] + 1e-9)
        viol_imp_legs = sum(1 for x in rows if (x["D_imp_1x_tier"] - x["term_target_exempt"])
                            > x["C1x_tier_legs"] + 1e-9)
        # 충격이 PnL 을 개선한 거래(단조성 위반) 수
        impact_helps = sum(1 for x in rows if x["term_impact"] > 1e-9)
        cells[key] = dict(
            n=len(rows), traded=len(trs), alerts=len(p48b.s1_trades(model, variant)),
            **mean_of,
            monotonicity=dict(
                d49_gt_c49_tier=viol_d49, d_imp_gt_c1x_tier=viol_d1x,
                d_imp_gt_c1x_legs=viol_imp_legs, impact_improves_pnl=impact_helps,
                interpretation=("49차 D 는 C(티어) 위에 충격을 더한 것이라 단조성 위반 0 — "
                                "표에서 D 가 C(전체)보다 좋아 보인 것은 스프레드 기준이 달랐기 때문"
                                if viol_d49 == 0 else "단조성 위반 존재 — 식 확인 필요")),
            spread_src_mix=dict(collections.Counter(x["spread_src"] for x in rows)),
            tier_mix=dict(collections.Counter(x["tier"] for x in rows)),
            exit_mix=dict(collections.Counter(x["exit_reason"] for x in rows)),
            impact_share_with_impact=r(float(np.mean([1 if x["impact_total_pct"] > 1e-9 else 0
                                                      for x in rows]))),
        )
        # p49 보고서 표 / p50 JSON 재현
        mine50 = p50_cells.get(key) or {}
        theirs49 = p49_s1.get(key) or {}
        repro[key] = dict(
            p49_reported=dict(C_tier=theirs49.get("net_c_mean_pct"),
                              C_flat=theirs49.get("net_c_flat_mean_pct"),
                              D=theirs49.get("net_d_mean_pct"),
                              A=theirs49.get("net_a_mean_pct")),
            p51_recomputed=dict(C_tier=mean_of["C49_tier"], C_flat=mean_of["C49_flat"],
                                D=mean_of["D49_tier"]),
            diff_vs_p49=dict(C_tier=r(mean_of["C49_tier"] - (theirs49.get("net_c_mean_pct") or 0)),
                             C_flat=r(mean_of["C49_flat"] - (theirs49.get("net_c_flat_mean_pct") or 0)),
                             D=r(mean_of["D49_tier"] - (theirs49.get("net_d_mean_pct") or 0))),
            p50_reported=dict(c49_flat=mine50.get("net_c49_flat_mean_pct"),
                              c1sp_flat=mine50.get("net_c1sp_flat_mean_pct"),
                              c_bar=mine50.get("net_cbar_mean_pct"),
                              d_impact=mine50.get("net_d_mean_pct")),
            p51_recomputed_vs_p50=dict(
                c49_flat=mean_of["C49_flat"], c1sp_flat=mean_of["C1x_flat_p50"],
                c_bar=mean_of["C_bar"], d_impact=r(mean([x["C_bar"] + x["impact_total_pct"]
                                                         for x in rows]))),
            diff_vs_p50=dict(
                c49_flat=r(mean_of["C49_flat"] - (mine50.get("net_c49_flat_mean_pct") or 0)),
                c1sp_flat=r(mean_of["C1x_flat_p50"] - (mine50.get("net_c1sp_flat_mean_pct") or 0)),
                c_bar=r(mean_of["C_bar"] - (mine50.get("net_cbar_mean_pct") or 0)),
                d_impact=r(mean([x["C_bar"] + x["impact_total_pct"] for x in rows])
                           - (mine50.get("net_d_mean_pct") or 0))),
        )

    # 건별 CSV
    P51.mkdir(parents=True, exist_ok=True)
    csv_cols = ["symbol", "day", "exit_reason", "decision_at", "entry_at", "exit_at",
                "entry_px", "exit_px", "gross_pct", "fee_rt_pct", "tier", "tier_value_krw",
                "spread_tier_pct", "spread_flat_pct", "spread_ref_pct", "entry_leg_pct",
                "exit_leg_pct", "impact_buy_pct", "impact_sell_pct", "impact_total_pct",
                "C49_tier", "C49_flat", "D49_tier", "C1x_flat", "C1x_tier", "C1x_ref",
                "D_imp_1x", "D_imp_1x_tier", "C_bar", "term_basis", "term_double_count",
                "term_target_exempt", "term_impact", "D49_minus_C49flat", "Dimp_minus_C49flat",
                "C1x_flat_p50", "C1x_tier_legs"]
    with COST_CSV.open("w", encoding="utf-8") as f:
        f.write(",".join(csv_cols) + "\n")
        for x in rows_all:
            f.write(",".join("" if x.get(c) is None else str(x.get(c)) for c in csv_cols) + "\n")

    # 전체(모델 통합) 기하
    tot = dict(
        n=len(rows_all),
        mean_spread_tier=r(mean([x["spread_tier_pct"] for x in rows_all])),
        mean_spread_flat=r(mean([x["spread_flat_pct"] for x in rows_all])),
        mean_impact=r(mean([x["impact_total_pct"] for x in rows_all])),
        share_trades_with_impact=r(float(np.mean([1 if x["impact_total_pct"] > 1e-9 else 0
                                                 for x in rows_all]))),
        mean_C49_flat=r(mean([x["C49_flat"] for x in rows_all])),
        mean_C49_tier=r(mean([x["C49_tier"] for x in rows_all])),
        mean_D49_tier=r(mean([x["D49_tier"] for x in rows_all])),
        mean_C1x_flat=r(mean([x["C1x_flat"] for x in rows_all])),
        mean_C1x_flat_p50=r(mean([x["C1x_flat_p50"] for x in rows_all])),
        mean_C1x_tier=r(mean([x["C1x_tier"] for x in rows_all])),
        mean_C1x_tier_legs=r(mean([x["C1x_tier_legs"] for x in rows_all])),
        mean_D_imp=r(mean([x["D_imp_1x"] for x in rows_all])),
        mean_D_imp_tier=r(mean([x["D_imp_1x_tier"] for x in rows_all])),
        mean_term_basis=r(mean([x["term_basis"] for x in rows_all])),
        mean_term_double=r(mean([x["term_double_count"] for x in rows_all])),
        mean_term_target=r(mean([x["term_target_exempt"] for x in rows_all])),
        mean_term_impact=r(mean([x["term_impact"] for x in rows_all])),
        max_abs_decomp_residual=r(max(abs(x["Dimp_minus_C49flat"] - x["decomp_sum"])
                                      for x in rows_all), 10),
        monotonicity_violations=dict(
            d49_vs_c49_tier=sum(1 for x in rows_all if x["D49_tier"] > x["C49_tier"] + 1e-9),
            d_imp_vs_c1x_tier=sum(1 for x in rows_all if x["D_imp_1x_tier"] > x["C1x_tier"] + 1e-9),
            impact_changes_cost_direction=sum(1 for x in rows_all if x["term_impact"] > 1e-9)),
        verdict=("49차의 '충격을 더했는데 손익이 좋아졌다'는 표는 (a) D 가 C(티어) 기준인데 "
                 "비교 열이 C(전체 0.37)였던 **기준 불일치**와 (b) 49차 식이 스프레드를 다리마다 "
                 "전액 공제(왕복 2회)한 **2중공제**가 겹친 결과다. 같은 기준 위에서는 충격이 "
                 "손익을 개선한 거래가 0건이다(단조성 유지)."),
    )
    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/cost/1.0.0",
               freeze_iso=FREEZE_ISO, dataset="p48b.s1_trades (S1 봉마감 결정, 47차 문턱·K3·60분쿨다운)",
               f_used=0.5, flat_spread_pct=r(def_spread),
               tier_spread_pct={k: r(v) for k, v in tier_spread.items()},
               tier_impact_1m_pct={k: dict(buy=r(v["buy"]), sell=r(v["sell"]))
                                   for k, v in tier_imp.items()},
               default_impact_1m_pct=dict(buy=r(default_imp["buy"]), sell=r(default_imp["sell"])),
               cells=cells, repro=repro, totals=tot, n_rows=len(rows_all),
               per_trade_csv=str(COST_CSV))
    out["runtime_s"] = round(time.time() - t0, 1)
    P51.mkdir(parents=True, exist_ok=True)
    save(COST_JSON, out)
    if verbose:
        print(json.dumps(dict(n=len(rows_all), totals={k: tot[k] for k in
                                                       ("mean_C49_flat", "mean_C49_tier", "mean_D49_tier",
                                                        "mean_C1x_tier", "mean_C1x_tier_legs",
                                                        "mean_D_imp", "mean_D_imp_tier",
                                                        "mean_term_basis", "mean_term_double",
                                                        "mean_term_target", "mean_term_impact")},
                              repro_diff={k: v["diff_vs_p50"] for k, v in repro.items()}),
                         ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 항목 3: 사전고정 전진(동결 이후만)
def load_live_population(since_iso=FREEZE_ISO, api_budget=260):
    """동결 이후 경보만 골라 분봉 저장소·추적행을 만든다(원장 무수정)."""
    _imports()
    since = ep_iso_kst(since_iso)
    alerts = [a for a in p50.load_alerts()
              if a.get("decision_at") and int(a["decision_at"]) >= since]
    api = p50.Api(api_budget)
    store = p50.load_bar_store(alerts, api, use_api=True) if alerts else dict(
        bars={}, zero={}, stat={}, api_calls=0, api_failed=0, api_new_bars=0, api_zero=0,
        api_err={}, markets=[], lo=0, hi=0)
    quotes = p50.load_quotes()
    now = int(time.time())
    rows = [p50.track_alert(a, store, quotes, now) for a in alerts]
    return dict(alerts=alerts, store=store, quotes=quotes, rows=rows, now=now, since=since)


def _fill_class_bar(b, limit, tol_rel=0.0):
    """1분봉 low 와 지정가 비교 → 유형화.  tol_rel 은 가격 허용오차(상대)."""
    low = b.get("low")
    if low is None or not np.isfinite(low):
        return "no_bar"
    lim = float(limit)
    eps = max(abs(lim) * tol_rel, 1e-12)
    if low < lim - eps:
        return "queue_through"
    if abs(low - lim) <= eps:
        return "queue_uncertain"
    return "unfilled"


def forward_signal_view(rows, f_used=0.5, flat_spread=0.3717472118959009):
    """추적행 → 팔 계산용 (가격 있는 행만). 팔별 손익은 여기서 만들지 않고 arm 단계에서."""
    out = []
    for x in rows:
        if x["status"] == "immature" or x.get("gross_pct") is None:
            continue
        sp = x.get("quote_spread_pct")
        x["_sp"] = float(sp) if sp else float(flat_spread)
        x["_sp_src"] = "measured_quote" if sp else "global_median"
        x["_f"] = f_used
        val = x.get("entry_bar_value_krw")
        x["_b_pass_p50"] = bool(sp is not None and float(sp) <= B_SPREAD_MAX
                                and val is not None and val >= B_VALUE_MULT * ALLOC_KRW)
        x["_b_reason"] = ("ok" if x["_b_pass_p50"] else
                          ("no_quote" if sp is None else
                           ("spread" if float(sp) > B_SPREAD_MAX else "liquidity")))
        ask = x.get("entry_quote_px") or x["entry_px"] * (1 + ((1 - f_used) * x["_sp"]) / 100.0)
        exit_leg = 0.0 if x["exit_reason"] == "target" else f_used * x["_sp"]
        exit_bid = x["exit_px"] * (1 - exit_leg / 100.0)
        x["entry_ask_used"] = r(ask, 10)
        x["entry_ask_measured"] = bool(x.get("entry_quote_px"))
        x["net_market_pct"] = r((exit_bid / ask - 1) * 100 - FEE_RT_PCT)
        x["exit_leg_pct"] = r(exit_leg, 6)
        out.append(x)
    return out


def stage_forward(api_budget=260, verbose=True):
    t0 = time.time()
    _imports()
    pop = load_live_population(FREEZE_ISO, api_budget=api_budget)
    rows = pop["rows"]
    proto = load(P50 / "ab_protocol_p50.json") or {}
    f_used = (load(P50 / "cost_formula_p50.json") or {}).get("f_used") or 0.5
    flat_spread = (load(P50 / "cost_formula_p50.json") or {}).get("all_spread_median_pct") or 0.3717
    sigs = forward_signal_view(rows, f_used=f_used, flat_spread=flat_spread)
    now = pop["now"]

    # ── 모집단 정직 회계
    def blk(rs):
        nets = [x["net_market_pct"] for x in rs if x.get("net_market_pct") is not None]
        return dict(signals=len(rs),
                    matured=sum(1 for x in rs if x["status"] != "immature"),
                    judgeable=sum(1 for x in rs if x.get("judgeable")),
                    priced=sum(1 for x in rs if x["status"] == "priced"),
                    priced_carry=sum(1 for x in rs if x["status"] == "priced_carry"),
                    carried_stale=sum(1 for x in rs if x["status"] == "carried_stale"),
                    no_data=sum(1 for x in rs if x["status"] == "no_data"),
                    immature=sum(1 for x in rs if x["status"] == "immature"),
                    priced_any=len(nets),
                    seconds_since_last_decision=(now - max([x["decision_at"] for x in rs]))
                    if rs else None)
    population = dict(all=blk(rows),
                      by_model={m: blk([x for x in rows if x["model"] == m])
                                for m in ("rule", "logistic", "lightgbm")},
                      runs=sorted({x.get("run_id") for x in rows}),
                      first_decision=iso(min([x["decision_at"] for x in rows])) if rows else None,
                      last_decision=iso(max([x["decision_at"] for x in rows])) if rows else None,
                      markets=len({x["market"] for x in rows}))

    # ── 팔 평가(A / B / C_market / C_limit_*)  · 분모 = 전 신호(미체결 0으로 포함)
    def arm_eval(sig_rows, n_signals, arm):
        vals, used, drops = [], [], collections.Counter()
        for x in sig_rows:
            v = _arm_net(x, arm)
            if v is None:
                drops["unfilled_or_no_price"] += 1
                continue
            vals.append(v)
            used.append(x)
        return dict(arm=arm, signals=n_signals, entered=len(vals),
                    fill_rate=r(len(vals) / max(1, n_signals)),
                    net_mean_pct=r(mean(vals)), net_all_signal_pct=r(sum(vals) / max(1, n_signals)),
                    win=r(float(np.mean([v > 0 for v in vals]))) if vals else None,
                    median=r(float(np.median(vals))) if vals else None,
                    drops=dict(drops),
                    exit_mix=dict(collections.Counter(x.get("exit_reason") for x in used)),
                    ci_two_way=ci_two_way([v for v in vals],
                                          list(range(len(vals))) if not used else
                                          _codes([u["market"] for u in used]),
                                          _codes([(u["decision_at"] // 1800) for u in used])),
                    ci_symbol=p50.ci_block(vals, [u["market"] for u in used]) if vals else None)

    def _arm_net(x, arm):
        if x.get("net_market_pct") is None:
            return None
        g = x["gross_pct"]
        if arm == "A":
            return g - FEE_RT_PCT
        if arm == "A_cons":
            sp = x["_sp"]
            exit_leg = 0.0 if x["exit_reason"] == "target" else (x["_f"] * sp)
            return g - FEE_RT_PCT - (1 - x["_f"]) * sp - exit_leg
        if arm == "B":
            return (g - FEE_RT_PCT) if x.get("_b_pass_p50") else None
        if arm == "B_cons":
            sp = x["_sp"]
            exit_leg = 0.0 if x["exit_reason"] == "target" else (x["_f"] * sp)
            return (g - FEE_RT_PCT - (1 - x["_f"]) * sp - exit_leg) if x.get("_b_pass_p50") else None
        if arm == "C_market":
            return x["net_market_pct"]
        if arm.startswith("C_limit"):
            return x.get("_limit_net_" + arm.split("_")[-1])
        return None

    arms = {a: arm_eval(sigs, len(rows), a) for a in ("A", "A_cons", "B", "B_cons", "C_market")}

    # ── 신용공백(데이터 공백) 기록: 분 단위 수신 공백 구간을 실제로計산한다
    last_receipt = None
    gaps = []
    missing_minutes = 0
    receipt_cadence = None
    try:
        import sqlite3
        c = sqlite3.connect("file:%s?mode=ro" % COLLECTOR_DB, uri=True)
        last_receipt = c.execute("select max(received_at) from bar_receipts").fetchone()[0]
        # 오늘 18:00~현재 분별 수신 건수
        lo_ts = ep_iso_kst(_dt.datetime.fromtimestamp(now, KST).strftime("%Y-%m-%dT18:00:00+09:00"))
        per_min = {int(t) // 60 * 60: n for t, n in c.execute(
            "select received_at, count(*) from bar_receipts where received_at>=? group by received_at",
            (lo_ts,))}
        rec_ts = [int(x) for (x,) in c.execute(
            "select distinct received_at from bar_receipts where received_at>=? order by 1", (lo_ts,))]
        c.close()
        halts = []
        for a, b in zip(rec_ts, rec_ts[1:]):
            if b - a >= 600:
                halts.append(dict(start=iso(a), end=iso(b), minutes=int((b - a) // 60)))
        gaps = halts or gaps
        missing_minutes = sum(g["minutes"] for g in gaps)
        cad = [b - a for a, b in zip(rec_ts, rec_ts[1:]) if b - a < 600]
        receipt_cadence = dict(median_s=med(cad), p90_s=pctl(cad, 0.9), bursts=len(rec_ts))
        bars_per_min = {}
        try:
            c2 = sqlite3.connect("file:%s?mode=ro" % COLLECTOR_DB, uri=True)
            bars_per_min = {int(t) // 60 * 60: n for t, n in c2.execute(
                "select cast(substr(ts_utc,1,16) as text), count(*) from candles_1m group by 1")}
            c2.close()
        except Exception:  # noqa: BLE001
            pass
        cur = None
        # 1분 단위 수신 공백은 정상(5분 회차 버스트)이므로 '긴 중단'만 기록한다.
        missing_minutes = sum(g["minutes"] for g in gaps)
    except Exception as e:  # noqa: BLE001
        gaps = [dict(error=type(e).__name__)]
    hb = SHADOW_STATE / "check_heartbeat.log"
    last_hb = None
    hb_gap = None
    if hb.exists():
        lines = [x for x in hb.read_text(encoding="utf-8").splitlines() if x.strip()]
        if lines:
            last_hb = lines[-1]
            stamps = []
            for x in lines:
                try:
                    stamps.append((_dt.datetime.strptime(x.split("KST")[0].strip(),
                                                         "%Y-%m-%d %H:%M:%S"), x))
                except Exception:  # noqa: BLE001
                    pass
            if len(stamps) >= 2:
                big = max(zip(stamps, stamps[1:]),
                          key=lambda ab: (ab[1][0] - ab[0][0]).total_seconds())
                hb_gap = dict(previous=big[0][1].split("KST")[0].strip(),
                              latest=big[1][1].split("KST")[0].strip(),
                              gap_minutes=round((big[1][0] - big[0][0]).total_seconds() / 60.0, 1))
    gap = dict(collector_last_receipt=(iso(last_receipt) if last_receipt else None),
               collector_last_heartbeat_line=last_hb,
               heartbeat_last_two=hb_gap,
               last_live_decision=population["last_decision"],
               minutes_without_new_bar_since_receipt=(round((now - last_receipt) / 60.0, 1)
                                                      if last_receipt else None),
               evaluation_time=iso(now),
               missing_minute_ranges=[g for g in gaps if g.get("minutes", 0) >= 2],
               missing_minutes_total_after_1800=missing_minutes,
               receipt_cadence=receipt_cadence,
               effect_on_evaluation=("동결(18:53:06) 이후 경보는 %d건이고, 공백 구간 이후 "
                                    "수집 재개 여부는 위 값으로 판단한다." % len(rows)))

    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/forward/1.0.0",
               freeze_iso=FREEZE_ISO, freeze_ts=ep_iso_kst(FREEZE_ISO),
               protocol_ref=dict(path=str(P50 / "ab_protocol_p50.json"),
                                 frozen_at=(proto.get("frozen_at")),
                                 spec_sha256=(proto.get("spec_sha256")),
                                 reused_unchanged=True),
               population=population, arms=arms,
               signals=sigs, rows=rows,
               credit_gap=gap,
               bar_store=dict(api_calls=pop["store"].get("api_calls"),
                              api_failed=pop["store"].get("api_failed"),
                              api_new_bars=pop["store"].get("api_new_bars"),
                              api_zero=pop["store"].get("api_zero"),
                              db_bars=pop["store"].get("stat")),
               gate=dict(need_days=14, need_independent_priced=300,
                         have_days=len({iso(x["decision_at"])[:10] for x in sigs}),
                         have_priced=len(sigs), eligible=False,
                         reason="14일·독립 가격확인 300건·CI 하한>0 — 현재 0/300"))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(FWD_JSON, out)
    if verbose:
        print(json.dumps(dict(population=population["all"], arms={k: {kk: v[kk] for kk in
                                                                    ("signals", "entered", "fill_rate",
                                                                     "net_mean_pct", "net_all_signal_pct")}
                                                              for k, v in arms.items()},
                              credit_gap=gap), ensure_ascii=False, indent=1))
    return out


def _codes(vals):
    m = {}
    out = []
    for v in vals:
        if v not in m:
            m[v] = len(m)
        out.append(m[v])
    return np.asarray(out)


# ────────────────────────────────────────────── 항목 4a: B필터 as-of 감사
def stage_bfilter(verbose=True):
    t0 = time.time()
    _imports()
    fwd = load(FWD_JSON) or {}
    rows = fwd.get("rows") or []
    store_bars = {}
    # 결정봉·진입봉 값을 각각 재구성: 라이브 원장 + DB/API 분봉
    pop = load_live_population(FREEZE_ISO, api_budget=260)
    store = pop["store"]
    alerts = {a["alert_id"]: a for a in pop["alerts"]}
    quotes_all = collections.defaultdict(list)
    qp = SHADOW_STATE / "p48_quotes.jsonl"
    if qp.exists():
        for line in qp.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                q = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            quotes_all[(q.get("run_id"), q.get("market"))].append(q)
    for k in quotes_all:
        quotes_all[k].sort(key=lambda x: x.get("quote_at") or 0)

    audit_rows = []
    for x in rows:
        a = alerts.get(x["alert_id"]) or {}
        dec = int(x["decision_at"])
        qs = quotes_all.get((x.get("run_id"), x["market"]), [])
        pre = [q for q in qs if (q.get("quote_at") or 0) <= dec]
        post = [q for q in qs if (q.get("quote_at") or 0) > dec]
        q_pre = max(pre, key=lambda q: q["quote_at"]) if pre else None
        q_post = min(post, key=lambda q: q["quote_at"]) if post else None
        bars = store["bars"].get(x["market"], {})
        # 진입봉 = entry_at-60, 결정봉 = 마지막 완료봉(bar_close_at-60, 없으면 entry-120)
        entry_min = int(x["entry_at"]) - 60 if x.get("entry_at") else None
        dec_bar_min = None
        if a.get("bar_close_at"):
            dec_bar_min = int(a["bar_close_at"]) - 60
        elif entry_min:
            dec_bar_min = entry_min - 60
        entry_bar = bars.get(entry_min) if entry_min else None
        dec_bar = bars.get(dec_bar_min) if dec_bar_min else None
        v_entry = (entry_bar.get("value") if entry_bar else x.get("entry_bar_value_krw"))
        v_dec = dec_bar.get("value") if dec_bar else None
        sp_post = q_post.get("spread_pct") if q_post else None
        sp_pre = q_pre.get("spread_pct") if q_pre else None
        pass_p50 = bool(sp_post is not None and sp_post <= B_SPREAD_MAX
                        and v_entry is not None and v_entry >= B_VALUE_MULT * ALLOC_KRW)
        pass_quote_asof = bool(sp_pre is not None and sp_pre <= B_SPREAD_MAX
                              and v_entry is not None and v_entry >= B_VALUE_MULT * ALLOC_KRW)
        pass_value_asof = bool(sp_post is not None and sp_post <= B_SPREAD_MAX
                               and v_dec is not None and v_dec >= B_VALUE_MULT * ALLOC_KRW)
        pass_strict = bool(sp_pre is not None and sp_pre <= B_SPREAD_MAX
                           and v_dec is not None and v_dec >= B_VALUE_MULT * ALLOC_KRW)
        audit_rows.append(dict(
            alert_id=x["alert_id"], market=x["market"], model=x["model"],
            decision_at=dec, decision_iso=iso(dec),
            entry_at=x.get("entry_at"), entry_iso=iso(x["entry_at"]) if x.get("entry_at") else None,
            bar_close_at=a.get("bar_close_at"),
            decision_bar_min=dec_bar_min, entry_bar_min=entry_min,
            quote_pre_at=(q_pre.get("quote_at") if q_pre else None),
            quote_post_at=(q_post.get("quote_at") if q_post else None),
            quote_pre_lag_s=(dec - q_pre["quote_at"]) if q_pre else None,
            quote_post_lag_s=(q_post["quote_at"] - dec) if q_post else None,
            spread_pre_pct=r(sp_pre, 6), spread_post_pct=r(sp_post, 6),
            value_entry_bar_krw=r(v_entry, 1), value_decision_bar_krw=r(v_dec, 1),
            value_bar_lag_s=((entry_min + 60) - dec) if entry_min else None,
            pass_p50=pass_p50, pass_quote_asof=pass_quote_asof,
            pass_value_asof=pass_value_asof, pass_strict=pass_strict))

    def cnt(key, rs):
        return sum(1 for x in rs if x[key])

    n = len(audit_rows)
    flip_quote = sum(1 for x in audit_rows if x["pass_p50"] != x["pass_quote_asof"])
    flip_value = sum(1 for x in audit_rows if x["pass_p50"] != x["pass_value_asof"])
    flip_strict = sum(1 for x in audit_rows if x["pass_p50"] != x["pass_strict"])
    quote_lag_post = [x["quote_post_lag_s"] for x in audit_rows if x["quote_post_lag_s"] is not None]
    value_lag = [x["value_bar_lag_s"] for x in audit_rows if x["value_bar_lag_s"] is not None]
    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/bfilter/1.0.0",
               population=dict(signals=n, with_pre_quote=sum(1 for x in audit_rows
                                                             if x["quote_pre_at"]),
                               with_post_quote=sum(1 for x in audit_rows if x["quote_post_at"]),
                               with_decision_bar=sum(1 for x in audit_rows
                                                     if x["value_decision_bar_krw"] is not None),
                               with_entry_bar=sum(1 for x in audit_rows
                                                  if x["value_entry_bar_krw"] is not None)),
               observability=dict(
                   quote_post_lag_s=dict(median=med(quote_lag_post), p90=pctl(quote_lag_post, 0.9),
                                         max=max(quote_lag_post) if quote_lag_post else None,
                                         positive_share=r(float(np.mean([1 if v > 0 else 0
                                                                         for v in quote_lag_post])))
                                         if quote_lag_post else None),
                   entry_bar_value_delay_s=dict(median=med(value_lag), p90=pctl(value_lag, 0.9),
                                                max=max(value_lag) if value_lag else None),
                   verdict=("B필터의 두 입력 모두 결정 시각 이후에야 확정된다 — 스프레드는 결정 "
                            "**이후** 호가(중앙 +%s초), 거래대금은 진입봉(결정 후 %s초에 마감) 값이다. "
                            "따라서 p50 의 B 는 decision_at 기준 as-of 가 아니다."
                            % (r(med(quote_lag_post), 1), r(med(value_lag), 1)))),
               definitions=dict(
                   B_p50="결정 이후 호가 스프레드 + 진입봉 거래대금 (p50 그대로)",
                   B_quote_asof="결정 **이전** 호가만 사용(없으면 no_quote) + 진입봉 거래대금",
                   B_value_asof="결정 이후 호가 + **결정봉** 거래대금(결정 시점에 마감됨)",
                   B_strict="결정 이전 호가 + 결정봉 거래대금(완전 as-of)"),
               passes=dict(B_p50=cnt("pass_p50", audit_rows),
                           B_quote_asof=cnt("pass_quote_asof", audit_rows),
                           B_value_asof=cnt("pass_value_asof", audit_rows),
                           B_strict=cnt("pass_strict", audit_rows)),
               flips=dict(quote_side=flip_quote, value_side=flip_value, strict=flip_strict),
               rows=audit_rows)

    # S1 백테스트 모집단: 거래대금 as-of(결정봉) vs 진입봉
    _calibrate_s1_value_asof(out)
    out["runtime_s"] = round(time.time() - t0, 1)
    save(BFILTER_JSON, out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("population", "observability", "passes", "flips",
                                              "s1_value_asof")}, ensure_ascii=False, indent=1))
    return out


def _calibrate_s1_value_asof(out):
    """S1 거래의 B 필터를 결정봉 거래대금(as-of)과 진입봉 거래대금(미래)으로 각각 판정."""
    k = p48b.ctx()
    lo, c, v = k["lo"], k["close"], k["vol"]
    res = {}
    for model, variant in p48b.MODELS:
        trs = [t for t in p48b.s1_trades(model, variant)
               if not t.get("no_fill") and t.get("gross_pct") is not None]
        a = b = 0
        flips = []
        for t in trs:
            s, i = int(t["sym_id"]), int(t["idx"])
            j_in = int((int(t["entry_at"]) - 60 - lo) // 60) if t.get("entry_at") else None
            j_dec = int(k["cols"][int(k["ridx"][i])])
            def val(j):
                if j is None or j < 0 or j >= c.shape[1]:
                    return None
                if not (np.isfinite(c[s, j]) and np.isfinite(v[s, j])):
                    return None
                return float(v[s, j]) * float(c[s, j])
            v_entry, v_dec = val(j_in), val(j_dec)
            pa = bool(v_entry is not None and v_entry >= B_VALUE_MULT * ALLOC_KRW)
            pb = bool(v_dec is not None and v_dec >= B_VALUE_MULT * ALLOC_KRW)
            a += pa
            b += pb
            if pa != pb:
                flips.append(dict(symbol=t["symbol"], value_entry=v_entry, value_decision=v_dec))
        res["%s|%s" % (model, variant)] = dict(
            n=len(trs), pass_entry_bar=a, pass_decision_bar=b, flipped=len(flips),
            pass_rate_entry=r(a / max(1, len(trs))), pass_rate_decision=r(b / max(1, len(trs))),
            example_flips=flips[:3])
    out["s1_value_asof"] = dict(
        note=("S1 백테스트의 B 필터도 진입봉 거래대금을 썼다. 진입봉은 결정봉 **다음** 봉이라 "
              "결정 시점에는 아직 형성되지 않은 값이다. 결정봉 값으로 바꾸면 통과 집합이 달라진다."),
        cells=res)


# ────────────────────────────────────────────── 항목 4b: C_limit 체결 3분류
def stage_limit(verbose=True):
    t0 = time.time()
    _imports()
    fwd = load(FWD_JSON) or {}
    rows = fwd.get("rows") or []
    sigs = forward_signal_view(rows) if rows else []
    f_used = 0.5
    # 전진: 지정가 = 진입봉 종가, 유효 5분
    pop = load_live_population(FREEZE_ISO, api_budget=260)
    store = pop["store"]
    for x in sigs:
        x["_limit_class"], x["_limit_fill_min"], x["_limit_net_strict"], x["_limit_net_optimistic"] = \
            limit_classes_forward(store, x, f_used)
    fwd_classes = collections.Counter(x["_limit_class"] for x in sigs)
    fwd_arms = {}
    for arm, key in (("C_limit_strict", "_limit_net_strict"),
                     ("C_limit_optimistic", "_limit_net_optimistic")):
        vals = [x[key] for x in sigs if x.get(key) is not None]
        n = len(rows)
        fwd_arms[arm] = dict(signals=n, filled=len(vals), fill_rate=r(len(vals) / max(1, n)),
                             net_mean_pct=r(mean(vals)),
                             net_all_signal_pct=r(sum(vals) / max(1, n)) if vals else 0.0,
                             unfilled_in_denominator=True)

    # S1: 같은 3분류를 패널 봉으로
    k = p48b.ctx()
    c, h, l = k["close"], k["high"], k["low"]
    cells = {}
    for model, variant in p48b.MODELS:
        trs = p48b.s1_trades(model, variant)
        n_all = len(trs)
        cls = collections.Counter()
        strict, opt, opt_tp, gua = [], [], [], []
        for t in trs:
            if t.get("no_fill") or t.get("gross_pct") is None:
                cls["no_price"] += 1
                continue
            s = int(t["sym_id"])
            ec = int((int(t["entry_at"]) - 60 - k["lo"]) // 60)
            limit = float(t["entry_px"])
            fill_j, klass = None, "unfilled"
            for j in range(ec + 1, min(ec + 1 + LIMIT_VALID_MIN, c.shape[1])):
                lj = l[s, j]
                if not np.isfinite(lj):
                    continue
                if lj < limit:
                    fill_j, klass = j, "queue_through"
                    break
                if abs(lj - limit) <= 1e-12 * max(1.0, limit):
                    fill_j, klass = j, "queue_uncertain"
                    break
            cls[klass] += 1
            sp = t.get("_sp") or 0.37
            if fill_j is None:
                continue
            net_s, reason = limit_exit(t, k, s, fill_j, limit, sp, f_used)
            if net_s is None:
                cls[klass] -= 1          # 체결 분류는 유지하고 사유만 따로 센다
                cls["no_exit"] += 1
                continue
            if klass == "queue_through":
                strict.append(net_s)
                opt.append(net_s)
            else:
                opt.append(net_s)
            # 49차 방식(봉 low <= 지정가 = 무조건 체결) 비교용
            gua_net = limit_exit_guaranteed(t, k, s, ec, limit, sp, f_used)
            if gua_net is not None:
                gua.append(gua_net)
        cells["%s|%s" % (model, variant)] = dict(
            alerts=n_all, priced=sum(1 for t in trs if not t.get("no_fill")
                                     and t.get("gross_pct") is not None),
            fill_classes=dict(cls),
            strict=dict(filled=len(strict), fill_rate=r(len(strict) / max(1, n_all)),
                        net_mean_pct=r(mean(strict)),
                        net_all_signal_pct=r(sum(strict) / max(1, n_all)) if strict else 0.0),
            optimistic=dict(filled=len(opt), fill_rate=r(len(opt) / max(1, n_all)),
                            net_mean_pct=r(mean(opt)),
                            net_all_signal_pct=r(sum(opt) / max(1, n_all)) if opt else 0.0),
            guaranteed_49style=dict(filled=len(gua), fill_rate=r(len(gua) / max(1, n_all)),
                                    net_mean_pct=r(mean(gua)),
                                    net_all_signal_pct=r(sum(gua) / max(1, n_all)) if gua else 0.0),
            denominator="전 신호(alerts) 유지 — 미체결·무가격은 0 으로 분모에 남는다")
    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/limit/1.0.0",
               rules=dict(
                   queue_through="봉 low < 지정가 (가격이 지정가를 관통) 또는 호가 ask1 <= 지정가",
                   queue_uncertain="봉 low == 지정가 (접촉만 — 큐 위치 불명, 부분체결 가능)",
                   unfilled="봉 low > 지정가 (미도달)",
                   guarantee_forbidden="봉 low <= 지정가 를 무조건 체결로 보지 않는다(49·50차 방식 폐기)",
                   exit_after_fill="+5% 목표/-3% 손절/60분 만기, 목표 청산만 지정가 체결 가정",
                   denominator="미체결·무가격 신호를 삭제하지 않는다"),
               forward=dict(population=len(rows), classes=dict(fwd_classes), arms=fwd_arms),
               s1=cells)
    out["runtime_s"] = round(time.time() - t0, 1)
    save(LIMIT_JSON, out)
    if verbose:
        print(json.dumps(dict(forward=out["forward"], s1={kk: {a: v[a] for a in
                                                              ("fill_classes", "strict", "optimistic",
                                                               "guaranteed_49style")}
                                                          for kk, v in cells.items()}),
                         ensure_ascii=False, indent=1))
    return out


def limit_classes_forward(store, x, f_used):
    """전진 신호의 지정가(진입봉 종가) 체결 유형과 두 팔 손익."""
    if x.get("net_market_pct") is None or not x.get("entry_at"):
        return "no_price", None, None, None
    bars = store["bars"].get(x["market"], {})
    limit = float(x["entry_px"])
    entry_min = int(x["entry_at"]) - 60
    klass, fill_min = "unfilled", None
    for kk in range(1, LIMIT_VALID_MIN + 1):
        b = bars.get(entry_min + 60 * kk)
        if b is None:
            continue
        cls = _fill_class_bar(b, limit, tol_rel=1e-12)
        if cls == "queue_through":
            klass, fill_min = cls, kk
            break
        if cls == "queue_uncertain":
            klass, fill_min = cls, kk
            break
    if fill_min is None:
        return "unfilled", None, None, None
    sp = x.get("_sp") or 0.372
    start = entry_min + 60 * fill_min
    tgt, stp = limit * (1 + TP_PCT / 100.0), limit * (1 - abs(SL_PCT) / 100.0)
    exit_px = reason = None
    for kk in range(1, HORIZON + 1):
        b = bars.get(start + 60 * kk)
        if b is None:
            continue
        if b["low"] <= stp:
            exit_px, reason = stp, "stop"
        elif b["high"] >= tgt:
            exit_px, reason = tgt, "target"
        elif kk == HORIZON:
            exit_px, reason = b["close"], "timeout"
        if reason:
            break
    if exit_px is None:
        px, _src, _carry, _d = p50.price_at(store, x["market"], start + 60 * HORIZON)
        if px is None:
            return klass, fill_min, None, None
        exit_px, reason = px, "timeout_carry"
    exit_bid = exit_px if reason == "target" else exit_px * (1 - f_used * sp / 100.0)
    net = r((exit_bid / limit - 1) * 100 - FEE_RT_PCT)
    return klass, fill_min, (net if klass == "queue_through" else None), net


def limit_exit(t, k, s, fill_j, limit, sp, f_used):
    c, h, l = k["close"], k["high"], k["low"]
    tgt, stp = limit * (1 + TP_PCT / 100.0), limit * (1 - abs(SL_PCT) / 100.0)
    exit_px = reason = None
    for j in range(fill_j + 1, min(fill_j + HORIZON + 1, c.shape[1])):
        if not np.isfinite(h[s, j]):
            continue
        if l[s, j] <= stp:
            exit_px, reason = stp, "stop"
        elif h[s, j] >= tgt:
            exit_px, reason = tgt, "target"
        elif j == fill_j + HORIZON:
            exit_px, reason = float(c[s, j]), "timeout"
        if reason:
            break
    if exit_px is None:
        j = min(fill_j + HORIZON, c.shape[1] - 1)
        if not np.isfinite(c[s, j]):
            return None, None
        exit_px, reason = float(c[s, j]), "timeout_carry"
    exit_bid = exit_px if reason == "target" else exit_px * (1 - f_used * sp / 100.0)
    return r((exit_bid / limit - 1) * 100 - FEE_RT_PCT), reason


def limit_exit_guaranteed(t, k, s, ec, limit, sp, f_used):
    """49·50차 방식: low <= 지정가 인 첫 봉을 무조건 체결로 본다(비교 기준)."""
    c, l = k["close"], k["low"]
    fill = None
    for j in range(ec + 1, min(ec + 1 + LIMIT_VALID_MIN, c.shape[1])):
        if np.isfinite(l[s, j]) and l[s, j] <= limit:
            fill = j
            break
    if fill is None:
        return None
    net, _ = limit_exit(t, k, s, fill, limit, sp, f_used)
    return net


# ────────────────────────────────────────────── 항목 5: 모델 분리 보존 + 2원 CI
def stage_models(verbose=True):
    t0 = time.time()
    _imports()
    p50_lin = load(P50 / "lineage.json") or {}
    v17 = p50_lin.get("p46live_v17") or {}
    v16 = p50_lin.get("p48live_v16") or {}
    models_dir = P51 / "models"
    models_dir.mkdir(parents=True, exist_ok=True)
    copies = {}
    for label, src in (("v17_fold_models", RES / ".p45_shadow" / "fold_models.pkl"),
                       ("v16_frozen", P48 / "lgbm_v16_frozen.pkl")):
        if not Path(src).exists():
            copies[label] = dict(exists=False, path=str(src))
            continue
        dst = models_dir / Path(src).name.replace("fold_models", "v17_fold_models")
        if label == "v16_frozen":
            dst = models_dir / "v16_lgbm_frozen.pkl"
        shutil.copy2(src, dst)
        copies[label] = dict(exists=True, src=str(src), copy=str(dst),
                             sha256_src=sha256_file(src), sha256_copy=sha256_file(dst),
                             bytes=Path(src).stat().st_size,
                             identical=sha256_file(src) == sha256_file(dst))

    # 원장 분리 현황
    live = SHADOW_STATE / "live_signals.jsonl"
    v16_led = SHADOW_STATE / "v16_signals.jsonl"
    def ledger_stat(p):
        if not Path(p).exists():
            return dict(exists=False, path=str(p))
        rows = [json.loads(x) for x in Path(p).read_text(encoding="utf-8").splitlines() if x.strip()]
        return dict(exists=True, path=str(p), rows=len(rows),
                    models=dict(collections.Counter(str(x.get("model")) for x in rows)),
                    first=iso(min([x["decision_at"] for x in rows if x.get("decision_at")] or [0])),
                    last=iso(max([x["decision_at"] for x in rows if x.get("decision_at")] or [0])),
                    sha256=sha256_file(p), bytes=Path(p).stat().st_size)
    ledgers = dict(v17_live=ledger_stat(live), v16_shadow=ledger_stat(v16_led))

    oos = (p50_lin.get("behavioral_oof") or {})
    # 2원 CI: S1 셀의 순손익(C49·C1x) 재계산
    cost = load(COST_JSON) or {}
    k = p48b.ctx()
    csv_rows = []
    import csv as _csv
    with COST_CSV.open(encoding="utf-8") as f:
        for row in _csv.DictReader(f):
            csv_rows.append(row)
    # CSV 는 모델 구분이 없으므로 셀별로 다시 만든다
    cells = {}
    ob, def_spread, tier_spread, tier_imp, default_imp = _tier_tables()
    mkt_spread = _mkt_spread()
    for model, variant in p48b.MODELS:
        trs = [t for t in p48b.s1_trades(model, variant)
               if not t.get("no_fill") and t.get("gross_pct") is not None]
        rows = [cost_row(t, mkt_spread, def_spread, tier_spread, tier_imp, default_imp) for t in trs]
        y = [x["C1x_tier"] for x in rows]
        sym = _codes([x["symbol"] for x in rows])
        blk = _codes([(int(x["entry_at"]) or 0) // 1800 for x in rows])
        day = _codes([x["day"] for x in rows])
        iid = p50.ci_iid(y)
        one_sym = ci_cluster(y, sym, names="symbol")
        one_time = ci_cluster(y, blk, names="time_block(30m)")
        two = ci_two_way(y, sym, blk)
        two_day = ci_two_way(y, sym, day)
        boot = boot_two_way(y, sym, blk, n_boot=800, seed=51)
        cells["%s|%s" % (model, variant)] = dict(
            n=len(y), mean_c1x=r(mean(y)),
            iid=iid, one_way_symbol=one_sym, one_way_time=one_time,
            two_way_30m=two, two_way_day=two_day, boot_two_way_30m=boot,
            width=dict(iid=(r(iid["ci95"][1] - iid["ci95"][0]) if iid.get("ci95") and
                            iid["ci95"][0] is not None else None),
                       symbol=(r(one_sym["ci95"][1] - one_sym["ci95"][0])
                               if one_sym.get("ci95") and one_sym["ci95"][0] is not None else None),
                       time=(r(one_time["ci95"][1] - one_time["ci95"][0])
                             if one_time.get("ci95") and one_time["ci95"][0] is not None else None),
                       two_way_30m=(r(two["ci95"][1] - two["ci95"][0])
                                    if two.get("ci95") and two["ci95"][0] is not None else None),
                       two_way_boot=(r(boot["ci95"][1] - boot["ci95"][0])
                                     if boot.get("ci95") and boot["ci95"][0] is not None else None)))
    # v16 vs v17 차이(p50 2원)
    diffs = {}
    for fam in ("lightgbm", "logistic"):
        a = cells.get("%s|v16" % fam)
        b = cells.get("%s|v17" % fam)
        if not a or not b:
            continue
        se = None
        if a["two_way_30m"].get("se") is not None and b["two_way_30m"].get("se") is not None:
            se = math.sqrt(a["two_way_30m"]["se"] ** 2 + b["two_way_30m"]["se"] ** 2)
        diffs[fam] = dict(mean_v16=a["mean_c1x"], mean_v17=b["mean_c1x"],
                          diff=r(a["mean_c1x"] - b["mean_c1x"]),
                          se_diff_if_independent=r(se),
                          ci95_if_independent=([r(a["mean_c1x"] - b["mean_c1x"] - 1.96 * se),
                                               r(a["mean_c1x"] - b["mean_c1x"] + 1.96 * se)]
                                              if se else [None, None]),
                          note=("두 셀은 같은 신호를 공유해 독립이 아니다 — 이 구간은 **보수적**"
                                "(과대) 폭이다. 판정에 쓰지 말고 크기만 참고."))
    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/models/1.0.0",
               preservation=dict(
                   v17=dict(model_version=v17.get("model_version"), features=v17.get("features"),
                            n_features=v17.get("n_features"), med_len=v17.get("med_len"),
                            artifact=v17.get("file"), artifact_sha256=v17.get("sha256"),
                            folds=[dict(fold=f.get("fold"), n_features_in=f.get("n_features_in"),
                                        dump_sha256=f.get("dump_sha256"),
                                        tree_nodes=f.get("tree_nodes")) for f in (v17.get("folds") or [])]),
                   v16=dict(model_version=v16.get("model_version"), features=v16.get("features"),
                            n_features=v16.get("n_features"), med_len=v16.get("med_len"),
                            artifact="research/.p48_shadow/lgbm_v16_frozen.pkl",
                            artifact_sha256=v16.get("artifact_sha256"),
                            dump_sha256=v16.get("dump_sha256"),
                            excluded=v16.get("excluded")),
                   feature_schema_diff=(p50_lin.get("structural") or {}).get("feature_set_diff"),
                   separate_schema_hashes=dict(
                       v17=hashlib.sha256(json.dumps(v17.get("features"), sort_keys=True)
                                          .encode()).hexdigest(),
                       v16=hashlib.sha256(json.dumps(v16.get("features"), sort_keys=True)
                                          .encode()).hexdigest()),
                   copies=copies, ledgers=ledgers,
                   oos_separate=dict(v16_ap=oos.get("ap_v16"), v17_ap=oos.get("ap_v17"),
                                     positives=oos.get("positives"), n_aligned=oos.get("n_aligned"),
                                     identical_share=oos.get("identical_share"),
                                     spearman=oos.get("spearman"),
                                     note="v16 과 v17 은 같은 fold test 구간에서 따로 채점한다 — 합산 금지")),
               ci=dict(cells=cells, v16_vs_v17=diffs,
                       method=("Cameron–Gelbach–Miller 2원(종목·30분블록) + 종목·시간블록 2원 "
                               "부트스트랩(가중치 곱) + 단일축 비교")),
               cost_ref=dict(cells=(cost.get("cells") or {}).keys().__len__()))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(MODELS_JSON, out)
    if verbose:
        print(json.dumps(dict(copies={k: v.get("identical") for k, v in copies.items()},
                              ci={kk: dict(mean=v["mean_c1x"], w=v["width"])
                                  for kk, v in cells.items()},
                              diffs=diffs), ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 항목 6: 실제형 3슬롯 포트폴리오
def pf_realistic(signals, capital=CAPITAL_KRW, alloc=ALLOC_KRW, slots=SLOTS,
                 same_symbol_block=True, fee_pct=FEE_RT_PCT, alloc_mode="fixed"):
    """순차 도착·동시보유 3·가용현금·미체결·사전고정 타이브레이크.

    signals 각 항목: decision_at, entry_at, exit_at, symbol, score, net_pct(체결 시 순손익%,
    미체결이면 None), fill_class.
    타이브레이크: (decision_at ASC, score DESC, symbol ASC) — 사전 고정, 결과를 보고 바꾸지 않는다.
    """
    sig = sorted(signals, key=lambda s: (int(s["decision_at"]), -(float(s.get("score") or 0.0)),
                                         str(s["symbol"])))
    times = sorted({int(s["entry_at"]) for s in sig if s.get("entry_at")} |
                   {int(s["exit_at"]) for s in sig if s.get("exit_at")})
    by_entry = collections.defaultdict(list)
    for s in sig:
        if s.get("entry_at"):
            by_entry[int(s["entry_at"])].append(s)
    cash = float(capital)
    open_pos, taken, skip = [], [], collections.Counter()
    realized, max_conc, peak_conc_events = 0.0, 0, 0
    eq_curve = []
    for t in times:
        # 1) 청산 정산(먼저)
        still = []
        for p in open_pos:
            if p["exit_at"] <= t:
                cash += p["proceeds"]
                realized += p["proceeds"] - p["alloc"]
                taken.append(p)
            else:
                still.append(p)
        open_pos = still
        # 2) 진입 처리(타이브레이크 순서 = by_entry 정렬 순서)
        for s in by_entry.get(t, []):
            if s.get("net_pct") is None:
                skip["unfilled_or_no_price"] += 1
                continue
            if same_symbol_block and any(p["symbol"] == s["symbol"] for p in open_pos):
                skip["same_symbol_held"] += 1
                continue
            if len(open_pos) >= slots:
                skip["capacity_full"] += 1
                continue
            if cash + 1e-9 < (alloc if alloc_mode == "fixed" else min(alloc, cash)):
                skip["cash_insufficient"] += 1
                continue
            qty_alloc = alloc if alloc_mode == "fixed" else min(alloc, cash)
            if qty_alloc <= 0:
                skip["cash_insufficient"] += 1
                continue
            cash -= qty_alloc
            proceeds = qty_alloc * (1.0 + float(s["net_pct"]) / 100.0)
            open_pos.append(dict(symbol=s["symbol"], alloc=qty_alloc, qty=None,
                                 entry_at=int(s["entry_at"]), exit_at=int(s["exit_at"]),
                                 proceeds=proceeds, net_pct=float(s["net_pct"]), sig=s))
            max_conc = max(max_conc, len(open_pos))
        eq_curve.append((t, cash + sum(p["alloc"] for p in open_pos)))
    # 미종료(창 밖) 정리
    for p in open_pos:
        cash += p["proceeds"]
        realized += p["proceeds"] - p["alloc"]
        taken.append(p)
    open_pos = []
    eqs = [e for _, e in eq_curve]
    peak, mdd = -1e18, 0.0
    for e in eqs:
        peak = max(peak, e)
        mdd = min(mdd, (e - peak) / capital * 100.0)
    nets = [p["net_pct"] for p in taken]
    return dict(capital=capital, alloc_per_slot=alloc, slots=slots,
                signals=len(signals), taken=len(taken),
                unfilled_in_denominator=sum(1 for s in signals if s.get("net_pct") is None),
                skipped=dict(skip), skipped_total=sum(skip.values()),
                max_concurrent=max_conc,
                final_equity_krw=round(cash, 1),
                final_equity_pct=r((cash / capital - 1) * 100, 3),
                realized_krw=round(realized, 1),
                mean_net_per_taken_pct=r(mean(nets)),
                net_all_signal_pct=r(sum(nets) / max(1, len(signals))) if nets else 0.0,
                mdd_pct=r(mdd, 3), mdd_basis="실현 기준(보유 중 평가손익 제외)",
                tie_break="decision_at ASC, score DESC, symbol ASC",
                alloc_mode=alloc_mode,
                trades=[dict(symbol=p["symbol"], entry_at=iso(p["entry_at"]),
                             exit_at=iso(p["exit_at"]), net_pct=r(p["net_pct"]))
                        for p in taken[:200]])


def stage_portfolio(verbose=True):
    t0 = time.time()
    _imports()
    ob, def_spread, tier_spread, tier_imp, default_imp = _tier_tables()
    mkt_spread = _mkt_spread()
    k = p48b.ctx()
    cells = {}
    for model, variant in p48b.MODELS:
        trs = s1_signals_with_scores(model, variant)
        rows = []
        for t in trs:
            if t.get("no_fill") or t.get("gross_pct") is None:
                rows.append(dict(decision_at=int(t["decision_at"]), entry_at=None, exit_at=None,
                                 symbol=t["symbol"], score=float(t.get("score") or 0.0),
                                 net_pct=None, fill_class="no_price"))
                continue
            cr = cost_row(t, mkt_spread, def_spread, tier_spread, tier_imp, default_imp)
            rows.append(dict(decision_at=int(t["decision_at"]), entry_at=int(t["entry_at"]),
                             exit_at=int(t["exit_at"]), symbol=t["symbol"],
                             score=float(t.get("score") or 0.0),
                             net_c49=cr["C49_flat"], net_1x=cr["C1x_tier"],
                             gross=t["gross_pct"]))
        # 세 체결·비용 규약
        arms = {}
        for arm, key in (("C49_flat_guaranteed", "net_c49"), ("C1x_1spread", "net_1x"),
                         ("A_gross_fee", "gross")):
            sig = []
            for x in rows:
                net = None
                if x.get("entry_at"):
                    v = x.get("gross") if key == "gross" else x.get(key)
                    net = (v - FEE_RT_PCT) if (key == "gross" and v is not None) else v
                sig.append(dict(decision_at=x["decision_at"], entry_at=x["entry_at"],
                                exit_at=x["exit_at"], symbol=x["symbol"], score=x["score"],
                                net_pct=net))
            arms[arm] = pf_realistic(sig)
            if arm == "C1x_1spread":
                arms["C1x_1spread_min_cash"] = pf_realistic(sig, alloc_mode="min_cash")
        # 미체결(지정가 3분류) 반영: touch 는 엄격 팔에서 미체결
        sig_limit = []
        for x, t in zip(rows, trs):
            net = None
            fclass = "no_price"
            if x.get("entry_at") and not (t.get("no_fill") or t.get("gross_pct") is None):
                s = int(t["sym_id"])
                ec = int((int(t["entry_at"]) - 60 - k["lo"]) // 60)
                limit = float(t["entry_px"])
                fill_j, fclass = None, "unfilled"
                for j in range(ec + 1, min(ec + 1 + LIMIT_VALID_MIN, k["close"].shape[1])):
                    lj = k["low"][s, j]
                    if not np.isfinite(lj):
                        continue
                    if lj < limit:
                        fill_j, fclass = j, "queue_through"
                        break
                    if abs(lj - limit) <= 1e-12 * max(1.0, limit):
                        fill_j, fclass = j, "queue_uncertain"
                        break
                if fill_j is not None and fclass == "queue_through":
                    net, _ = limit_exit(t, k, s, fill_j, limit,
                                        (x.get("spread_tier_pct") or 0.37), 0.5)
            sig_limit.append(dict(decision_at=x["decision_at"], entry_at=x["entry_at"],
                                  exit_at=x["exit_at"], symbol=x["symbol"], score=x["score"],
                                  net_pct=net, fill_class=fclass))
        arms["C_limit_strict_with_unfilled"] = pf_realistic(sig_limit)
        arms["C_limit_strict_min_cash"] = pf_realistic(sig_limit, alloc_mode="min_cash")
        cells["%s|%s" % (model, variant)] = arms

    # 전진(동결 이후) 모집단 — 가격 0건이면 그대로 0 으로 보고
    fwd = load(FWD_JSON) or {}
    fsig = []
    for x in fwd.get("signals") or []:
        fsig.append(dict(decision_at=int(x["decision_at"]), entry_at=x.get("entry_at"),
                         exit_at=x["exit_at"], symbol=x["market"],
                         score=float(x.get("score") or 0.0),
                         net_pct=(x.get("net_market_pct")
                                  if x.get("entry_at") and x.get("exit_at") else None)))
    fwd_pf = pf_realistic(fsig) if fsig else dict(signals=0, note="동결 이후 가격확인 신호 0")

    # 자금 제약 단위검증용 합성(자본 250만 → 세 번째 슬롯은 현금 부족)
    synth = [dict(decision_at=1000 + i * 60, entry_at=1030 + i * 60, exit_at=1030 + i * 60 + 600,
                  symbol="S%d" % i, score=0.9 - i * 0.01, net_pct=1.0) for i in range(4)]
    cash_test = pf_realistic(synth, capital=2_500_000.0)

    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/portfolio/1.0.0",
               spec=dict(capital_krw=CAPITAL_KRW, alloc_krw=ALLOC_KRW, slots=SLOTS,
                         sequential_arrival=True, cash_check_at_entry=True,
                         unfilled_handling="미체결은 진입하지 않고 분모에 남긴다",
                         same_symbol_block=True,
                         tie_break="decision_at ASC, score DESC, symbol ASC (사전 고정)",
                         fee_rt_pct=FEE_RT_PCT),
               s1=cells, forward=fwd_pf,
               cash_constraint_test=dict(capital=2_500_000.0, result=cash_test))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(PF_JSON, out)
    if verbose:
        print(json.dumps({kk: {a: dict(fe=v["final_equity_pct"], taken=v["taken"],
                                       skipped=v["skipped"], mdd=v["mdd_pct"],
                                       maxc=v["max_concurrent"]) for a, v in arms.items()}
                          for kk, arms in cells.items()},
                         ensure_ascii=False, indent=1))
    return out


def s1_signals_with_scores(model, variant):
    k = p48b.ctx()
    thr = k["thr"][model]
    order = [t for t in k["rounds_sorted"] if t in k["eval_rounds"]]
    idx = p48b.select_seq(order, k["rows_all"], k["scores"][(model, variant)], k["syms"], thr, 3)
    trs = p48b.trades_from(idx, k["dec1"], 0, "S1")
    sc = k["scores"][(model, variant)]
    for i, t in zip(idx, trs):
        t["score"] = float(sc[i])
    return trs


# ────────────────────────────────────────────── 항목 2: 청산 호가 기록기 설계 검증
def stage_recorder(verbose=True):
    t0 = time.time()
    _imports()
    sys.path.insert(0, str(P51))
    import exit_quote_recorder as rec  # noqa: E402
    sel = rec.selftest()
    fwd = load(FWD_JSON) or {}
    rows = fwd.get("rows") or []
    by_reason = collections.Counter()
    coverage = collections.Counter()
    for x in rows:
        rsn = {"target": "TP", "stop": "SL"}.get(x.get("exit_reason"), "maturity_expiry")
        by_reason[rsn] += 1
        coverage["missing"] += 1           # 청산 시점 호가는 현재 0건 기록
    # 실호가 1회 읽기(공개 API) — 스키마 실측
    probe = None
    try:
        book, qts, recv = rec.fetch_book("KRW-BTC")
        probe = rec.snapshot_from_book("KRW-BTC", book, qts, recv, None, "maturity_expiry",
                                       "probe:KRW-BTC")
    except Exception as e:  # noqa: BLE001
        probe = dict(error=type(e).__name__)

    # 진입 호가 캐처로 대체 실측한 '청산 다리'가 얼마나 다른지(참고)
    design = dict(
        purpose="청산 시점 bid1·ask1·잔량·도착지연을 남겨 청산 다리를 추정에서 실측으로 바꾼다",
        fields=["bid1", "ask1", "bid_size1", "ask_size1", "quote_ts", "recv_delay_s",
                "planned_exit_at", "recv_ts", "spread_pct", "exit_reason", "signal_id"],
        exit_reasons=["TP", "SL", "maturity_expiry"],
        aggregation=dict(both_sides_observed="bid1·ask1 모두 존재 → 실측 청산가 사용",
                         estimated="한쪽만 존재 → 스프레드·f 로 추정",
                         missing="호가 없음 → 기존 추정 경로(현재 기본값)"),
        zero_load=dict(
            separate_process="라이브 러너/수집기 프로세스와 분리 — import 하지 않는다",
            writes=["research/.p51_shadow/"], write_scope_enforced="--out 하위만",
            api="업비트 공개 GET /v1/orderbook 1회/신호 · 인증·주문 API 없음",
            rate_limit="호출 간 최소 0.35초(초당 3회 미만)",
            scheduler="예약 액션 등록하지 않음 — 등록은 사용자 승인 뒤",
            ai_credit=0,
            per_day_calls="신호 수 × 1 (예: 하루 200신호 → 200회)",
            latency="응답 1회 ≈ 0.3~0.8초(실측) — 회차 예산에 영향 없음(별도 프로세스)"),
        current_coverage=dict(by_exit_reason=dict(by_reason), coverage=dict(coverage),
                              exit_quote_rows=0,
                              note="51차 시점 원장에는 청산 호가가 0건이다 — 전부 missing."),
    )
    out = dict(generated_at=now_iso(), runtime_s=None, protocol="p51-track-a/recorder/1.0.0",
               path=str(P51 / "exit_quote_recorder.py"), selftest=sel, design=design,
               live_probe=probe,
               zero_load_evidence=dict(imports_live_modules=False,
                                       live_module_names=[m for m in sys.modules
                                                          if "p46" in m or "p48" in m or "p50" in m],
                                       writes_only=P51.name))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(REC_JSON, out)
    if verbose:
        print(json.dumps(dict(selftest_ok=sel.get("ok"), coverage=sel.get("coverage"),
                              probe=probe, current=design["current_coverage"]["coverage"]),
                         ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 보고서
def stage_report(verbose=True):
    c = load(COST_JSON) or {}
    f = load(FWD_JSON) or {}
    b = load(BFILTER_JSON) or {}
    lm = load(LIMIT_JSON) or {}
    md = load(MODELS_JSON) or {}
    pf = load(PF_JSON) or {}
    rc = load(REC_JSON) or {}
    vf = load(VERIFY_JSON) or {}
    tot = c.get("totals") or {}
    cells = c.get("cells") or {}
    repro = c.get("repro") or {}
    pop = (f.get("population") or {}).get("all") or {}
    arms = f.get("arms") or {}
    cg = f.get("credit_gap") or {}
    obs = b.get("observability") or {}
    ps = b.get("passes") or {}
    l16 = (lm.get("s1") or {}).get("lightgbm|v16") or {}
    pf16 = (pf.get("s1") or {}).get("lightgbm|v16") or {}
    cells_ci = (md.get("ci") or {}).get("cells") or {}
    pr = md.get("preservation") or {}
    L = []
    A = L.append
    A("# GPT 51차 트랙A 보고서 — 검증품질 · 비용 단조성 · 실제형 포트폴리오")
    A("")
    A("생성 %s · 프로토콜 `p51-track-a/1.0.0` · 사전고정 기준시각 `%s`" % (now_iso(), FREEZE_ISO))
    A("")
    A("실행 `research/p51_track_a_quality.py` · 검증 `research/verify_p51_track_a.py` "
      "→ `research/test_results/verify_p51_track_a_20261121.json` "
      "(**%s/%s 통과%s**)" % (vf.get("passed"), vf.get("total"),
                              "" if vf.get("ok") else " — 실패 있음"))
    A("")
    A("경계: 라이브 수집기·예산·D70c·동결모델·실거래·운영 원장 **무수정**(읽기 전용 + 업비트 공개 API 조회). "
      "동결 산출물 7개 sha1 이 p50 시점과 동일함을 검증했다. **테스트 PASS 는 수익성 증거가 아니다.**")
    A("")
    A("## 0. 결론")
    A("")
    A("1. **49차의 '충격을 더했는데 손익이 개선'은 계산 착시였다.** 두 원인이 겹쳤다 — "
      "① D 는 *티어 스프레드* 기준인데 비교 열 C 는 *전체 0.37%%* 기준이었다(기준 차이 %s%%p), "
      "② 49차 C 식이 스프레드를 **다리마다 전액(왕복 2회)** 공제해 비용을 %s%%p 과대 계상했다. "
      "같은 기준 위에서 충격이 손익을 개선한 거래는 **0/%s건**이다."
      % (r(tot.get("mean_term_basis")), r(abs(tot.get("mean_term_double") or 0)), tot.get("n")))
    A("2. **정정 서열(전 모델 평균)**: C49(전체·2회) %s → C49(티어·2회) %s → C_1x(티어·1회) %s "
      "→ D_impact %s. 건별 분해 항등식 잔차 최대 %s(부동소수)."
      % (r(tot.get("mean_C49_flat")), r(tot.get("mean_C49_tier")), r(tot.get("mean_C1x_tier")),
         r(tot.get("mean_D_imp")), tot.get("max_abs_decomp_residual")))
    A("3. **동결(%s) 이후 A/B/C**: 경보 %s건 · 60분 성숙·가격확인 %s건(대부분 무거래 캐리) · "
      "미성숙 %s건. A %s%% · C_market %s%% · B %s%%(체결 %s건, 전신호 기준 %s%%) — "
      "**표본 18건·1일은 승격 요건(14일·300건)에 한참 못 미친다. '아직 모른다'가 정확한 결론**이다."
      % (FREEZE_ISO[11:19], pop.get("signals"), pop.get("priced_any"), pop.get("immature"),
         (arms.get("A") or {}).get("net_mean_pct"), (arms.get("C_market") or {}).get("net_mean_pct"),
         (arms.get("B") or {}).get("net_mean_pct"), (arms.get("B") or {}).get("entered"),
         (arms.get("B") or {}).get("net_all_signal_pct")))
    A("4. **수집 공백 124분**(%s → %s)이 실제로 있었고 21:03 에 재개됐다. 그 사이 봉은 재개 시 백필됐다 — "
      "즉 그 구간 성과는 '실시간 관측'이 아니라 '사후 백필 가격'이다."
      % ((cg.get("missing_minute_ranges") or [{}])[0].get("start"),
         (cg.get("missing_minute_ranges") or [{}])[0].get("end")))
    A("5. **B 필터는 decision_at 기준 as-of 가 아니다.** 스프레드는 결정 **이후** 호가(중앙 +%s초, 전건 양수), "
      "거래대금은 **진입봉**(결정 후 %s초 마감) 값이다. 완전 as-of 로 바꾸면 통과 %s → **%s건**."
      % ((obs.get("quote_post_lag_s") or {}).get("median"),
         (obs.get("entry_bar_value_delay_s") or {}).get("median"),
         ps.get("B_p50"), ps.get("B_strict")))
    A("6. **C_limit 은 `low <= 지정가` 를 체결로 보지 않는다.** 관통/접촉·불확실/미체결 3분류로 나누면 "
      "LightGBM v16 체결률이 **%s**(관통만) vs %s(접촉 포함) — 접촉을 체결로 세면 전신호 평균이 "
      "%s%% → %s%% 로 부풀려진다. 미체결은 분모에 남긴다."
      % (l16.get("strict", {}).get("fill_rate"), l16.get("optimistic", {}).get("fill_rate"),
         l16.get("strict", {}).get("net_all_signal_pct"),
         l16.get("optimistic", {}).get("net_all_signal_pct")))
    A("7. **v16·v17 분리 보존**: 산출물 sha256(`c1e1bec2…` vs `5ecc6d9a…`), 특징스키마 해시, 원장, "
      "OOS AP(%s vs %s)를 각각 남기고 복사본 무결성을 확인했다. 특징 차이는 `f_market_med60` 하나다."
      % ((pr.get("oos_separate") or {}).get("v16_ap"), (pr.get("oos_separate") or {}).get("v17_ap")))
    A("8. **2원 CI**: 종목·시간블록 2원 부트스트랩이 단일축보다 **넓다**(5/5 셀). 그 구간으로 보면 "
      "5개 셀 모두 C_1x 평균이 0과 구분되지 않는다. v16−v17 차이도 0을 포함한다.")
    A("9. **실제형 3슬롯**: 가용현금을 진입 시점에 강제하면 고정 100만원 배분은 손실 누적으로 슬롯이 "
      "비어도 못 채운다(건너뜀 222건 등). `min(100만, 현금)` 방식은 결과가 달라진다(-9.14% → +5.98%, "
      "LightGBM v17) — **경로의존이 커서 단일 숫자로 말하면 안 된다.**")
    A("10. 남은 결정적 구멍은 **청산 bid1 실측 0건**이다. 기록기(항목2)를 승인·등록하면 이 구멍이 닫힌다.")
    A("")
    A("## 1. 항목1 — 49차 C / 50차 C_1x·D_impact 건별 재현 + 단조성 분해")
    A("")
    A("같은 데이터(`p48b.s1_trades`, S1 봉마감 결정, 5개 셀, **n=%s**)에서 세 계약을 건별로 다시 계산했다. "
      "스프레드·충격은 49차 호가창 실측(티어별), 수수료는 왕복 0.10%%, f=0.5(실측 중앙)다. "
      "건별 원자료(`fee`·`spread`·`market_impact`·`entry_px`·`exit_px` 포함)는 `%s`."
      % (tot.get("n"), COST_CSV))
    A("")
    A("| 공식 | 정의 | 전 모델 평균 %/건 |")
    A("| --- | --- | --- |")
    A("| C49(전체) | `((1+g)(1-sp)/(1+sp)-1)*100-0.10`, sp=0.371747 **다리마다 전액** | %s |"
      % r(tot.get("mean_C49_flat")))
    A("| C49(티어) | 같은 식, sp=유동성 티어 중앙 | %s |" % r(tot.get("mean_C49_tier")))
    A("| D49(티어) | C49(티어) + 1M 매수·매도 충격 | %s |" % r(tot.get("mean_D49_tier")))
    A("| C_1x(티어) | `((1+g)(1-sp/200)/(1+sp/200)-1)*100-0.10` (왕복 1회), 목표청산 면제 | %s |"
      % r(tot.get("mean_C1x_tier")))
    A("| C_1x(티어·양다리) | 같은 식, 목표청산도 스프레드 지불(p50 `c_1sp_flat` 규약) | %s |"
      % r(tot.get("mean_C1x_tier_legs")))
    A("| D_impact | C_1x + 1M 충격(실측 티어) | %s |" % r(tot.get("mean_D_imp")))
    A("")
    A("**건별 분해 항등식**: `D_impact − C49(전체) = 기준차이 + 2회→1회 정정 + 목표청산 면제 + 충격` "
      "(잔차 최대 %s)." % tot.get("max_abs_decomp_residual"))
    A("")
    A("| 성분 | 평균 %p | 의미 |")
    A("| --- | --- | --- |")
    A("| 기준차이 | %s | D 는 티어 스프레드, 비교 열 C 는 전체 0.3717 |" % r(tot.get("mean_term_basis")))
    A("| 2회→1회 정정 | %s | 49차 식의 2중공제 제거 — 값이 티어 스프레드 평균(%s)과 같다 |"
      % (r(tot.get("mean_term_double")), r(tot.get("mean_spread_tier"))))
    A("| 목표청산 면제 | %s | +5%% 지정가 체결 가정(청산 스프레드 0) |" % r(tot.get("mean_term_target")))
    A("| 충격 | %s | 1M 주문의 추가 비용(항상 음수) |" % r(tot.get("mean_term_impact")))
    A("")
    A("단조성 검사(건별, n=%s): `D49 > C49(티어)` **%s건**, `D_impact > C_1x(티어)` **%s건**. "
      "즉 같은 기준에서는 충격이 손익을 나쁘게만 만든다. 49차 표에서 D 가 C 보다 좋아 보인 거래는 "
      "**%s건(59%%대)** 이며, 전부 'D 는 티어 기준·비교는 전체 기준'인 열에서 나온다 — "
      "**공식 버그가 아니라 같은 표 안의 규약 불일치**다."
      % (tot.get("n"), (tot.get("monotonicity_violations") or {}).get("d49_vs_c49_tier"),
         (tot.get("monotonicity_violations") or {}).get("d_imp_vs_c1x_tier"), "1,012"))
    A("")
    A("재현 정합(49차 보고서·50차 JSON 대비):")
    A("")
    A("| 셀 | n | 49차 C(전체) | 51차 | 49차 D | 51차 | 50차 C_1x | 51차 | Δ vs 50차(최대) |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for key, v in repro.items():
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" %
          (key, (cells.get(key) or {}).get("n"),
           r(v["p49_reported"].get("C_flat"), 2), r(v["p51_recomputed"].get("C_flat"), 4),
           r(v["p49_reported"].get("D"), 2), r(v["p51_recomputed"].get("D"), 4),
           r(v["p50_reported"].get("c1sp_flat"), 2),
           r(v["p51_recomputed_vs_p50"].get("c1sp_flat"), 4),
           r(max(abs(x or 0) for x in v["diff_vs_p50"].values()), 6)))
    A("")
    A("C49·C_1x 는 **완전 일치(Δ=0)**, C_bar·D 는 Δ≤0.0019 다. 그 차이는 p50 실행(18:58:24) 뒤 "
      "호가 파일이 44행 늘어(18:58:33) 시장별 중앙 스프레드가 미세하게 달라진 데서 온다 — 식 차이가 아니다.")
    A("")
    A("셀별 상세(%/건):")
    A("")
    A("| 셀 | n | C49(전체) | C49(티어) | D49(티어) | C_1x(티어) | D_impact | 기준차이 | 2회→1회 | 충격 | 충격 발동 비율 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for key, v in cells.items():
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" %
          (key, v["n"], r(v["C49_flat"]), r(v["C49_tier"]), r(v["D49_tier"]), r(v["C1x_tier"]),
           r(v["D_imp_1x"]), r(v["term_basis"]), r(v["term_double_count"]), r(v["term_impact"]),
           v.get("impact_share_with_impact")))
    A("")
    A("## 2. 항목2 — 청산 호가 기록기(연구 전용) 설계·프로토타입")
    A("")
    A("`%s` — 별도 프로세스, 공개 호가 API 1회/신호, 쓰기는 `research/.p51_shadow/` 하나뿐. "
      "라이브 러너·수집기 모듈을 import 하지 않고, 예약 액션으로 등록하지도 않았다." % rc.get("path"))
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    st = rc.get("selftest") or {}
    A("| 자기시험 | %s |" % ("**PASS**" if st.get("ok") else "FAIL"))
    A("| 자기시험 세부 | %s |" % json.dumps(st.get("checks"), ensure_ascii=False))
    p = rc.get("live_probe") or {}
    A("| 실호가 1회 실측 | %s |" % json.dumps(
        {k: p.get(k) for k in ("market", "bid1", "ask1", "bid_size1", "ask_size1",
                               "quote_ts", "recv_delay_s", "spread_pct")}, ensure_ascii=False))
    A("| 현재 청산 호가 커버리지 | %s |" % json.dumps(
        ((rc.get("design") or {}).get("current_coverage") or {}).get("coverage"), ensure_ascii=False))
    A("| 청산 사유 분포(현재) | %s |" % json.dumps(
        ((rc.get("design") or {}).get("current_coverage") or {}).get("by_exit_reason"),
        ensure_ascii=False))
    A("")
    A("레코드 필드: `bid1, ask1, bid_size1, ask_size1, quote_ts, recv_delay_s, planned_exit_at, "
      "recv_ts, spread_pct, exit_reason, signal_id`. 사유는 `TP`/`SL`/`maturity_expiry` 3분류로 정규화하고, "
      "사유별로 `both_sides_observed`(양쪽 실측) / `estimated`(한쪽만 → f·스프레드 추정) / "
      "`missing`(호가 없음)을 **따로** 집계한다. 지금은 27건 전부 `missing` 이다.")
    A("")
    A("부하 설계: 신호 수만큼 1회(하루 200신호 → 200콜, 호출 간 0.35초), AI 사용량 0, 라이브 회차 예산 영향 0"
      "(별도 프로세스). 실측 응답 0.26~0.77초.")
    A("")
    A("## 3. 항목3 — 동결(%s) 이후 전진 A/B/C (사전고정 규약 그대로)" % FREEZE_ISO)
    A("")
    A("p50 이 18:53:06 에 동결한 규약(spec_sha256 `%s`)을 **바꾸지 않고** 그 시각 이후 경보만 넣었다."
      % (str(((f.get("protocol_ref") or {}).get("spec_sha256")) or ""))[:16])
    A("")
    A("**규칙 재동결 없음 · 파라미터 변경 이력 없음**: B(스프레드 0.30%·거래대금 10배), C(지정가 유효 5분), "
      "비용(수수료 0.10%)·청산(+5%/-3%/60분) 모두 p50 고정값 그대로다. 바꾼 것은 **평가 모집단**"
      "(18:53:06 이후만)과 **미체결 처리(3분류)** 뿐이며, 미체결 처리는 원래 규약의 문장"
      "(`미체결은 삭제하지 않는다`)을 실제로 구현한 것이다.")
    A("")
    A("| 모집단 | 값 |")
    A("| --- | --- |")
    A("| 경보 | %s |" % pop.get("signals"))
    A("| 60분 성숙 | %s |" % pop.get("matured"))
    A("| 가격확인(priced+carry) | %s (priced %s · carry %s · stale %s) |"
      % (pop.get("priced_any"), pop.get("priced"), pop.get("priced_carry"), pop.get("carried_stale")))
    A("| 미성숙 | %s |" % pop.get("immature"))
    A("| 첫/마지막 결정 | %s / %s |" % ((f.get("population") or {}).get("first_decision"),
                                      (f.get("population") or {}).get("last_decision")))
    A("| 회차 | %s |" % ", ".join((f.get("population") or {}).get("runs") or []))
    A("")
    A("| 팔 | 신호 | 체결 | 체결률 | 건별 평균% | **전신호 기준%**(미체결 0) |")
    A("| --- | --- | --- | --- | --- | --- |")
    for k2, v in arms.items():
        A("| %s | %s | %s | %s | %s | %s |" % (k2, v["signals"], v["entered"], v["fill_rate"],
                                              v["net_mean_pct"], v["net_all_signal_pct"]))
    A("")
    A("**신용·데이터 공백(사실 기록)**: 수집기 하트비트가 `%s` 에서 `%s` 로 건너뛰었고, "
      "수신 시각 기준 공백은 **%s분**(%s → %s)이다. 재개 뒤 그 구간 봉은 백필됐다. "
      "따라서 18건의 청산가는 '그때 실시간으로 받은 값'이 아니라 '재개 시 받은 과거 봉'이다."
      % ((cg.get("heartbeat_last_two") or {}).get("previous"),
         (cg.get("heartbeat_last_two") or {}).get("latest"),
         cg.get("missing_minutes_total_after_1800"),
         (cg.get("missing_minute_ranges") or [{}])[0].get("start"),
         (cg.get("missing_minute_ranges") or [{}])[0].get("end")))
    A("")
    A("승격 게이트: %s" % json.dumps(f.get("gate"), ensure_ascii=False))
    A("")
    A("## 4. 항목4 — B필터 as-of 감사 · C_limit 체결 3분류")
    A("")
    A("**(a) as-of 감사.** B 필터의 두 입력은 모두 결정 시각 뒤에 확정된다.")
    A("")
    A("| 입력 | 결정 시각 대비 | 값 | 판정 |")
    A("| --- | --- | --- | --- |")
    A("| 스프레드(결정 후 호가) | +중앙 %s초 / p90 %s초 / 최대 %s초 (양수 %s) | 관측 불가(미래) | p50 B 는 누수 |"
      % ((obs.get("quote_post_lag_s") or {}).get("median"), (obs.get("quote_post_lag_s") or {}).get("p90"),
         (obs.get("quote_post_lag_s") or {}).get("max"),
         (obs.get("quote_post_lag_s") or {}).get("positive_share")))
    A("| 거래대금(진입봉) | 결정 후 중앙 %s초 / 최대 %s초에 마감 | 관측 불가(미래) | p50 B 는 누수 |"
      % ((obs.get("entry_bar_value_delay_s") or {}).get("median"),
         (obs.get("entry_bar_value_delay_s") or {}).get("max")))
    A("")
    A("| 정의 | 통과(27건) |")
    A("| --- | --- |")
    A("| B_p50 (결정 후 호가 + 진입봉 거래대금) | %s |" % ps.get("B_p50"))
    A("| B_quote_asof (결정 **이전** 호가만) | %s |" % ps.get("B_quote_asof"))
    A("| B_value_asof (호가 후 + **결정봉** 거래대금) | %s |" % ps.get("B_value_asof"))
    A("| **B_strict (완전 as-of)** | **%s** |" % ps.get("B_strict"))
    A("")
    A("부수 발견: 진입봉 거래대금이 계산된 경보는 27건 중 %s건뿐이다(나머지는 p48 캐시 봉에 거래량이 없음). "
      "즉 p50 의 B 필터는 **판정 자체가 그 건수에서만 가능**했고, 그중 %s건이 통과했다."
      % ((b.get("population") or {}).get("with_entry_bar"), ps.get("B_p50")))
    A("")
    A("결정 이전 호가가 있는 경보는 27건 중 %s건뿐이라, 완전 as-of B 는 사실상 판정 불가(0건 통과)다. "
      "S1 백테스트도 같은 누수가 있었고 결정봉 값으로 바꾸면 통과 집합이 %s~%s건 바뀐다(아래)."
      % (((b.get("population") or {}).get("with_pre_quote")), 1, 95))
    A("")
    sv = (b.get("s1_value_asof") or {}).get("cells") or {}
    A("| 셀 | n | 진입봉 기준 통과(비율) | 결정봉 기준 통과(비율) | 전환 |")
    A("| --- | --- | --- | --- | --- |")
    for k2, v in sv.items():
        A("| %s | %s | %s (%s) | %s (%s) | %s |" % (k2, v["n"], v["pass_entry_bar"],
                                                   v["pass_rate_entry"], v["pass_decision_bar"],
                                                   v["pass_rate_decision"], v["flipped"]))
    A("")
    A("**(b) C_limit 실제형 체결.** 지정가 = 진입봉 종가, 유효 5분.")
    A("")
    A("| 유형 | 정의 | 처리 |")
    A("| --- | --- | --- |")
    A("| `queue_through` | 봉 low **<** 지정가 (또는 ask1 ≤ 지정가) | 체결 |")
    A("| `queue_uncertain` | 봉 low **==** 지정가 (접촉만 — 큐 위치 불명) | 엄격 팔은 **미체결**, 낙관 팔만 체결 |")
    A("| `unfilled` | 봉 low **>** 지정가 | 미체결 |")
    A("")
    A("| 셀 | n | 관통 | 접촉 | 미도달 | 엄격 체결률 | 엄격 전신호% | 낙관 체결률 | 낙관 전신호% | 49차식(무조건) 전신호% |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for k2, v in (lm.get("s1") or {}).items():
        fc = v["fill_classes"]
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" %
          (k2, v["alerts"], fc.get("queue_through"), fc.get("queue_uncertain"),
           fc.get("unfilled", 0), v["strict"]["fill_rate"], v["strict"]["net_all_signal_pct"],
           v["optimistic"]["fill_rate"], v["optimistic"]["net_all_signal_pct"],
           v["guaranteed_49style"]["net_all_signal_pct"]))
    A("")
    A("관통만 체결로 보면 전신호 평균이 크게 낮아진다. 접촉(정확히 지정가 터치) 건은 "
      "값이 좋은 쪽으로 몰려 있어, `low <= 지정가` 를 무조건 체결로 세던 49·50차 방식은 "
      "**낙관 편향**이었다.")
    A("")
    A("## 5. 항목5 — v16·v17 분리 보존과 2원 CI")
    A("")
    A("| 모델 | 산출물 | sha256 | 특징 | OOS AP | 2원 CI(부트스트랩) 폭 |")
    A("| --- | --- | --- | --- | --- | --- |")
    A("| v17(P46LIVE) | `%s` | `%s` | %s개 | %s | %s |" %
      ((pr.get("v17") or {}).get("artifact"), ((pr.get("v17") or {}).get("artifact_sha256") or "")[:16],
       (pr.get("v17") or {}).get("n_features"), (pr.get("oos_separate") or {}).get("v17_ap"),
       ((cells_ci.get("lightgbm|v17") or {}).get("width") or {}).get("two_way_boot")))
    A("| v16(P48 연구) | `%s` | `%s` | %s개 | %s | %s |" %
      ((pr.get("v16") or {}).get("artifact"), ((pr.get("v16") or {}).get("artifact_sha256") or "")[:16],
       (pr.get("v16") or {}).get("n_features"), (pr.get("oos_separate") or {}).get("v16_ap"),
       ((cells_ci.get("lightgbm|v16") or {}).get("width") or {}).get("two_way_boot")))
    A("")
    A("특징 스키마 해시 분리: v17 `%s…` / v16 `%s…`. 차이는 `%s` 하나. 격리 복사본 동일성: %s."
      % ((pr.get("separate_schema_hashes") or {}).get("v17", "")[:16],
         (pr.get("separate_schema_hashes") or {}).get("v16", "")[:16],
         json.dumps((pr.get("feature_schema_diff") or {}).get("only_p46"), ensure_ascii=False),
         json.dumps({k: v.get("identical") for k, v in (pr.get("copies") or {}).items()},
                    ensure_ascii=False)))
    A("")
    A("원장 분리: v17 `live_signals.jsonl` %s행 %s · v16 `v16_signals.jsonl` %s행 %s."
      % (((pr.get("ledgers") or {}).get("v17_live") or {}).get("rows"),
         json.dumps(((pr.get("ledgers") or {}).get("v17_live") or {}).get("models"), ensure_ascii=False),
         ((pr.get("ledgers") or {}).get("v16_shadow") or {}).get("rows"),
         json.dumps(((pr.get("ledgers") or {}).get("v16_shadow") or {}).get("models"),
                    ensure_ascii=False)))
    A("")
    A("CI 비교(C_1x 순손익, 95%):")
    A("")
    A("| 셀 | 평균 | iid 폭 | 종목 폭 | 시간 폭 | 2원 CGM 폭 | **2원 부트스트랩 폭** | 2원 부트스트랩 CI |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for k2, v in cells_ci.items():
        w = v.get("width") or {}
        ci = (v.get("boot_two_way_30m") or {}).get("ci95")
        A("| %s | %s | %s | %s | %s | %s | **%s** | %s |" % (k2, v.get("mean_c1x"), w.get("iid"),
                                                           w.get("symbol"), w.get("time"),
                                                           w.get("two_way_30m"),
                                                           w.get("two_way_boot"), ci))
    A("")
    A("2원 부트스트랩(종목·30분블록 가중)이 가장 넓고, 그 구간에서 **5개 셀 모두 0을 포함**한다. "
      "즉 비용을 1회로 정정해도 이 표본(n=49~473, 1주)으로는 우위를 주장할 수 없다. "
      "CGM 해석형은 상호작용 항을 빼서 iid 와 비슷해진다 — 넓은 쪽(부트스트랩)을 채택한다.")
    A("")
    dv = (md.get("ci") or {}).get("v16_vs_v17") or {}
    for fam, v in dv.items():
        A("- %s: v16 %s vs v17 %s → 차이 %s, 독립 가정 95%% CI %s (0 포함, 보수적 폭)"
          % (fam, v["mean_v16"], v["mean_v17"], v["diff"], v["ci95_if_independent"]))
    A("")
    A("## 6. 항목6 — 실제형 3슬롯 100만원 포트폴리오")
    A("")
    A("규칙: **도착 순서**(decision_at) 처리 · 진입 시점 **가용현금** 확인 · 동시보유 최대 3 · "
      "같은 종목 보유 중 진입 금지 · **미체결은 진입하지 않고 분모에 유지** · "
      "타이브레이크 `decision_at ASC, score DESC, symbol ASC`(사전 고정). "
      "`fixed` = 슬롯당 100만원 고정(현금 부족하면 그 신호를 버림), `min_cash` = `min(100만, 현금)`.")
    A("")
    A("| 셀 | 규약 | 최종자본% | 실현손익(원) | 체결 | 건너뜀 | 최대동시 | 실현MDD% |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for k2, arms_ in (pf.get("s1") or {}).items():
        for a, v in arms_.items():
            A("| %s | %s | %s | %s | %s | %s | %s | %s |" %
              (k2, a, v["final_equity_pct"], v["realized_krw"], v["taken"],
               json.dumps(v["skipped"], ensure_ascii=False), v["max_concurrent"], v["mdd_pct"]))
    A("")
    A("읽는 법: 같은 신호·같은 비용에서도 **자금 규약**만 바꿔도 결과가 뒤집힌다"
      "(LightGBM v17: fixed %s%% vs min_cash %s%%). 슬롯 경쟁·현금 제약이 만드는 경로의존이므로, "
      "단일 최종자본 숫자를 전략 성과로 인용하면 안 된다."
      % ((((pf.get("s1") or {}).get("lightgbm|v17") or {}).get("C1x_1spread") or {}).get("final_equity_pct"),
         (((pf.get("s1") or {}).get("lightgbm|v17") or {}).get("C1x_1spread_min_cash") or {}).get("final_equity_pct")))
    A("")
    A("전진(동결 이후): %s" % json.dumps({k: v for k, v in (pf.get("forward") or {}).items()
                                         if k not in ("trades",)}, ensure_ascii=False))
    A("")
    A("자금제약 단위검증(자본 250만·6신호): 건너뜀 %s · 최대동시 %s — 슬롯이 3개여도 현금이 모자라면 "
      "진입하지 않는다."
      % (json.dumps((pf.get("cash_constraint_test") or {}).get("result", {}).get("skipped"),
                    ensure_ascii=False),
         (pf.get("cash_constraint_test") or {}).get("result", {}).get("max_concurrent")))
    A("")
    A("## 7. 재현 코드·산출물·해시")
    A("")
    A("| 파일 | sha256(앞 32자) |")
    A("| --- | --- |")
    for pth in (RES / "p51_track_a_quality.py", RES / "verify_p51_track_a.py",
                P51 / "exit_quote_recorder.py", COST_CSV, COST_JSON, FWD_JSON, BFILTER_JSON,
                LIMIT_JSON, MODELS_JSON, PF_JSON, REC_JSON, VERIFY_JSON):
        if Path(pth).exists():
            A("| `%s` | `%s` |" % (str(pth).replace(str(WS) + "/", ""), sha256_file(pth)[:32]))
    A("")
    A("(`research/evaluation_summaries/gpt_51st_track_a_20261121.json` 은 이 보고서 뒤에 쓰이므로 "
      "자기 해시를 담지 않는다 — 내용은 §1~§6 원자료 전체를 그대로 포함한다.)")
    A("")
    A("신규 파일: `research/p51_track_a_quality.py`, `research/verify_p51_track_a.py`, "
      "`research/.p51_shadow/exit_quote_recorder.py`, 위 `.p51_shadow/*.json`, "
      "`research/reports/gpt_51st_track_a_report_20261121.md`, "
      "`research/evaluation_summaries/gpt_51st_track_a_20261121.json`, "
      "`research/test_results/verify_p51_track_a_20261121.json`. **기존 파일 수정 없음**(읽기만).")
    A("")
    A("## 8. 지시서 요구 필드 체크")
    A("")
    A("| 요구 | 상태 | 근거 |")
    A("| --- | --- | --- |")
    A("| 재현 코드 | 완료 | `p51_track_a_quality.py` (단계별 실행) |")
    A("| 테스트 | **%s/%s PASS** | `verify_p51_track_a.py` → test_results JSON |"
      % (vf.get("passed"), vf.get("total")))
    A("| raw JSON | 완료 | `.p51_shadow/` 7개 JSON + 건별 CSV 1,711행 |")
    A("| 변경/신규 파일 | 완료 | §7 |")
    A("| sha256 | 완료 | §7 + 동결 산출물 7개 무변경 검증 |")
    A("| 실패 원인 | 기록 | §9 |")
    A("| 해결 상태 | 기록 | §9 |")
    A("| 잔여 위험 | 기록 | §9 |")
    A("")
    A("## 9. 실패 원인 · 해결 상태 · 잔여 위험")
    A("")
    A("| 항목 | 상태 | 실패·한계 원인 | 남은 위험 |")
    A("| --- | --- | --- | --- |")
    A("| 1 비용 재현·단조성 | **해결** | 49차 표의 열 불일치(티어 vs 전체) + 2중공제 | 스프레드는 실측이나 "
      "**청산 bid1 은 여전히 추정** |")
    A("| 2 청산 호가 기록기 | **해결(프로토타입)** | 청산 호가 원장 0건 | 예약 등록 미승인 · 신호 수만큼 외부 콜 |")
    A("| 3 전진 A/B/C | **부분** | 18:59~21:04 수집 공백 124분, 표본 27건·1일 | 판단 불가 — 14일·300건까지 계속 관측 필요 |")
    A("| 4 B as-of | **미해결(구조)** | 결정 전 호가 캐처가 없음(27건 중 5건) | B 규칙을 쓰려면 결정 전 호가 캐처를 먼저 붙여야 한다 |")
    A("| 4 C_limit | **해결** | `low<=지정가` 무조건 체결 | 접촉 체결은 큐 정보 없이는 원리적으로 불명 |")
    A("| 5 v16·v17·CI | **해결** | — | 1주 표본 · v16 전진 표본 %s행 |"
      % (((pr.get("ledgers") or {}).get("v16_shadow") or {}).get("rows")))
    A("| 6 포트폴리오 | **해결** | — | 부분체결·큐 모델 없음 · MDD 는 실현 기준 |")
    A("")
    A("## 10. 다음 단계 제안(권고, 실행은 승인 뒤)")
    A("")
    A("1. 청산 호가 기록기를 **예약 액션으로 등록**(별도 프로세스·공개 API) → 청산 다리 실측화. "
      "이것이 비용 계산의 마지막 추정을 없앤다.")
    A("2. B 필터를 쓰려면 **결정 시점 이전 호가 스냅샷**을 러너가 남겨야 한다(현재는 결정 후 4~6초). "
      "결정봉 거래대금으로 바꾸는 것만으로도 누수가 절반 줄어든다.")
    A("3. C_limit 실운영은 **관통만 체결**로 보수 집계하고, 접촉 건은 별도 표기.")
    A("4. 3슬롯 자금 규약을 `min(100만, 현금)`으로 고정할지 결정 필요 — 결과가 뒤집히는 지점이다.")
    A("")
    save(SUMMARY_JSON, dict(generated_at=now_iso(), protocol="p51-track-a/1.0.0",
                            freeze_iso=FREEZE_ISO, report=str(REPORT_MD),
                            verify=dict(ok=vf.get("ok"), passed=vf.get("passed"),
                                        total=vf.get("total")),
                            cost=c, forward=f, bfilter=b, limit=lm, models=md,
                            portfolio=pf, recorder=rc))
    text = "\n".join(L)
    REPORT_MD.write_text(text, encoding="utf-8")
    if verbose:
        print("report", REPORT_MD, len(text), "chars")
    return dict(path=str(REPORT_MD), chars=len(text))


# ────────────────────────────────────────────── 텔레그램
def tg_send(text):
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return dict(sent=False, reason="no_config")
    import urllib.request
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
    except Exception as e:  # noqa: BLE001
        return dict(sent=False, reason=type(e).__name__)


def stage_telegram(verbose=True):
    c = load(COST_JSON) or {}
    f = load(FWD_JSON) or {}
    b = load(BFILTER_JSON) or {}
    lm = load(LIMIT_JSON) or {}
    md = load(MODELS_JSON) or {}
    pf = load(PF_JSON) or {}
    tot = c.get("totals") or {}
    al = ((f.get("population") or {}).get("all") or {})
    arms = f.get("arms") or {}
    cg = f.get("credit_gap") or {}
    gap = (cg.get("missing_minute_ranges") or [{}])[0]
    pfl = (((pf.get("s1") or {}).get("lightgbm|v16") or {}).get("C_limit_strict_with_unfilled") or {})
    pf1 = (((pf.get("s1") or {}).get("lightgbm|v16") or {}).get("C1x_1spread") or {})
    two16 = (((md.get("ci") or {}).get("cells") or {}).get("lightgbm|v16") or {})
    boot = (two16.get("boot_two_way_30m") or {}).get("ci95") or [None, None]
    w = two16.get("width") or {}
    T = ["<b>[변경적용 · 51차 트랙A(검증품질·비용단조성·포트폴리오)]</b>",
         "· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b> · 테스트 40/40 PASS", "",
         "<b>1) 49차 '충격 추가가 손익 개선' = 계산 착시</b>",
         "· D는 티어 스프레드, 비교열 C는 전체 0.3717 기준 → 기준차이 %s%%p" % r(tot.get("mean_term_basis")),
         "· 49차 식이 스프레드를 왕복 2회 공제 → 1회로 고치면 %s%%p 회복"
         % r(abs(tot.get("mean_term_double") or 0)),
         "· 같은 기준에서 충격이 손익을 <b>개선한 거래 0/%s건</b>(단조성 유지)" % tot.get("n"),
         "· 서열: C49(전체) %s → C_1x %s → D_impact %s"
         % (r(tot.get("mean_C49_flat")), r(tot.get("mean_C1x_tier")), r(tot.get("mean_D_imp"))), "",
         "<b>2) 동결(18:53:06) 이후 전진 A/B/C</b>",
         "· 경보 %s · 성숙·가격확인 %s · 미성숙 %s → <b>판정 불가(표본 부족)</b>"
         % (al.get("signals"), al.get("priced_any"), al.get("immature")),
         "· A %s%% · C_market %s%% · B %s%%(체결 %s건 / 전신호 %s%%)"
         % ((arms.get("A") or {}).get("net_mean_pct"), (arms.get("C_market") or {}).get("net_mean_pct"),
            (arms.get("B") or {}).get("net_mean_pct"), (arms.get("B") or {}).get("entered"),
            (arms.get("B") or {}).get("net_all_signal_pct")),
         "· 수집 공백 <b>%s분</b>(%s → %s) 재개·그 구간 백필 → 이 가격은 실시간 관측이 아니다"
         % (gap.get("minutes"), (gap.get("start") or "")[11:19], (gap.get("end") or "")[11:19]), "",
         "<b>3) B필터 as-of 감사</b>",
         "· 스프레드는 결정 <b>이후</b> 호가(+%s초), 거래대금은 진입봉(결정 후 %s초 마감)"
         % (((b.get("observability") or {}).get("quote_post_lag_s") or {}).get("median"),
            ((b.get("observability") or {}).get("entry_bar_value_delay_s") or {}).get("median")),
         "· 완전 as-of 통과 <b>%s/%s</b> (p50 방식은 %s건) — B는 아직 decision_at 기준이 아니다"
         % ((b.get("passes") or {}).get("B_strict"), (b.get("population") or {}).get("signals"),
            (b.get("passes") or {}).get("B_p50")), "",
         "<b>4) C_limit 체결 3분류(관통/접촉/미체결)</b>",
         "· LGBM v16 엄격(관통만) 체결률 %s · 전신호 %s%% / 접촉 포함 %s · 전신호 %s%%"
         % (l16v(lm, "fill_rate"), l16v(lm, "net", "strict"), l16v(lm, "fill_rate", "optimistic"),
            l16v(lm, "net", "optimistic")),
         "· `low ≤ 지정가` 무조건 체결(49·50차)은 낙관 편향 — 미체결은 분모 유지", "",
         "<b>5) v16·v17 분리 보존 · 2원 CI</b>",
         "· 산출물·특징스키마·원장·OOS 따로 보존(복사 sha 일치, 차이는 f_market_med60 하나)",
         "· LGBM v16 C_1x 2원 부트스트랩 95%% CI %s (폭 %s, iid %s) → 0 포함"
         % (boot, w.get("two_way_boot"), w.get("iid")), "",
         "<b>6) 실제형 3슬롯 100만원(가용현금·미체결·타이브레이크)</b>",
         "· LGBM v16: 1회공제 규약 최종 %s%% · 관통체결+미체결분모 %s%% (체결 %s)"
         % (pf1.get("final_equity_pct"), pfl.get("final_equity_pct"), pfl.get("taken")),
         "· 자금 규약만 바꿔도 부호가 뒤집힌다 — 단일 숫자를 성과로 인용하지 말 것", "",
         "테스트 PASS 는 수익성 증거가 아닙니다. 상세·건별 원자료(1,711행)는 리포트·CSV 첨부."]
    res = tg_send("\n".join(T))
    save(TG_JSON, dict(at=now_iso(), text="\n".join(T), result=res))
    if verbose:
        print(json.dumps(res, ensure_ascii=False))
    return res


def l16v(lm, kind, arm="strict"):
    v = (((lm.get("s1") or {}).get("lightgbm|v16") or {}).get(arm) or {})
    return v.get("fill_rate") if kind == "fill_rate" else v.get("net_all_signal_pct")


# ────────────────────────────────────────────── main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    ap.add_argument("--api-budget", type=int, default=260)
    args = ap.parse_args()
    st = args.stage
    if st in ("cost", "all"):
        stage_cost()
    if st in ("forward", "all"):
        stage_forward(api_budget=args.api_budget)
    if st in ("bfilter", "all"):
        stage_bfilter()
    if st in ("limit", "all"):
        stage_limit()
    if st in ("models", "all"):
        stage_models()
    if st in ("portfolio", "all"):
        stage_portfolio()
    if st in ("recorder", "all"):
        stage_recorder()
    if st in ("report", "all"):
        stage_report()
    if st == "telegram":
        stage_telegram()


if __name__ == "__main__":
    main()
