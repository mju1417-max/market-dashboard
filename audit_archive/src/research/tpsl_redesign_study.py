#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/tpsl_redesign_study.py — 40차 P1(얇은 호가 스퀴즈) 신호 고정 · TP/SL 재설계 · 손익분기 · H4 예비검토.

무엇을 하나
  1) 39차 `panel39_common` 5분 판단행에서 **P1 신호 시점을 그대로 고정**하고(=39차 `n1_n9_lift_study` 의
     P1 마스크와 완전 동일), 청산 조건만 5종(5/3 기준선, 2/1, 1.5/1, 2/1.5, 3/1.5)으로 바꿔 비교한다.
     보유만기 H=60분은 고정. 시장별 DEV/VAL/OOS 시간순 분할은 39차 그대로이며 OOS는 평가에만 쓴다.
  2) 시장별 왕복비용(현행·저비용·고슬리피지) 시나리오에서 이론적 손익분기 승률과 실측 승률의 격차를 낸다.
  3) 같은 P1 신호 안에서 TP 선도달(성공) vs SL 선도달(실패)을 가르는 특징량이 실제로 있는지 DEV/VAL 예비 분석.

경계(브리프 준수)
  · 운영 DB는 `mode=ro` 로만 읽고, 39차 1분봉/패널 캐시는 읽기 전용으로 재사용한다. 쓰기는 이 스크립트의
    출력(JSON·보고서)에만. 라이브 파라미터·수집기·check.sh 는 건드리지 않는다.
  · 체결 규칙: 진입 = 신호봉 **다음** 봉 종가(1분 지연). 청산 스캔은 그 다음 봉부터 60분.
    (39차 패널의 `_fwd_stats` 는 '진입봉 자체의 고저'를 포함해 미래정보가 새는 구조라, 여기서는 진입봉을
     스캔에서 제외한다. 기준선 5/3을 같은 방식으로 둘 다 계산해 차이를 §3-4에 기록한다.)
  · 동일 1분봉에서 TP·SL 을 동시 터치하면 **SL 선도달**로 판정하고 `same_bar_conflict` 로 따로 센다.
  · SL 은 갭 하락 시 봉 시가로 체결(불리), TP 는 지정가 체결(TP 가격)로 보수적으로 둔다.

사용
  python3 research/tpsl_redesign_study.py            # 계산 → JSON
  python3 research/tpsl_redesign_study.py --report   # JSON → 보고서(md)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                        # noqa: E402  39차 공통 패널(읽기 전용 재사용)
import n1_n9_lift_study as n9                      # noqa: E402  P1 정의 단일 출처
from market_common import FEE, FEATURE_NAMES, SessionCalendar   # noqa: E402
from market_adapters import ADAPTERS               # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
OUT_JSON = RES / "evaluation_summaries" / "gpt_tpsl_redesign_20261121.json"
OUT_MD = RES / "reports" / "gpt_tpsl_redesign_report_20261121.md"
MARKETS = ("UP", "KR", "US")
SPLIT_NAME = {1: "dev", 2: "val", 3: "oos"}
H_MAIN = 60
ENTRY_LAG = 1                  # 진입봉 = 신호봉 + 1 (종가 진입)

COMBOS = [
    dict(id="A", label="TP5.0/SL3.0", tp=0.05, sl=0.03, role="기준선(현행)"),
    dict(id="B", label="TP2.0/SL1.0", tp=0.02, sl=0.01),
    dict(id="C", label="TP1.5/SL1.0", tp=0.015, sl=0.01),
    dict(id="D", label="TP2.0/SL1.5", tp=0.02, sl=0.015),
    dict(id="E", label="TP3.0/SL1.5", tp=0.03, sl=0.015),
]

# 왕복비용(%) — 현행 값은 market_common.FEE 와 일치해야 한다(아래 assert).
COSTS = {
    "UP": dict(
        current_pct=0.20,
        components_pct=dict(commission_roundtrip=0.10, tax=0.00, slippage_assumed=0.10),
        source="업비트 왕복수수료 0.05%×2 + 슬리피지 10bp 가정(기존 연구와 동일)",
        alt_low=dict(total_pct=0.10, note="지정가 진입·슬리피지 0 가정(수수료만)"),
        alt_high=dict(total_pct=0.35, note="추격 시장가·슬리피지 12.5bp/편도 가정"),
    ),
    "KR": dict(
        current_pct=0.41,
        components_pct=dict(commission_roundtrip=0.03, tax=0.20, slippage_assumed=0.18),
        source="위탁수수료 0.015%×2 + 거래세 0.20% + 슬리피지 18bp 가정(31·39차와 동일)",
        alt_low=dict(total_pct=0.28, note="슬리피지 5bp 가정(기관·지정가 체결)"),
        alt_high=dict(total_pct=0.60, note="슬리피지 37bp 가정(소형주 추격)"),
    ),
    "US": dict(
        current_pct=0.20,
        components_pct=dict(commission_roundtrip=0.00, tax=0.00, slippage_assumed=0.20),
        source="수수료 0(무수수료 브로커 가정) + 슬리피지 10bp/편도 = 왕복 20bp",
        alt_low=dict(total_pct=0.10, note="지정가·슬리피지 5bp/편도"),
        alt_high=dict(total_pct=0.45, note="프리/애프터 시간대 추격·슬리피지 22.5bp/편도"),
    ),
}
for _m, _c in COSTS.items():
    assert abs(_c["current_pct"] - FEE[_m] * 100) < 1e-9, f"{_m} 비용 분해가 FEE 와 불일치"
    assert abs(sum(_c["components_pct"].values()) - _c["current_pct"]) < 1e-9, f"{_m} 분해 합 불일치"


# ───────────────────────────────────────────────────── 유틸
def kst_time(ep: int) -> str:
    return dt.datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M")


def pct(x) -> float | None:
    return None if x is None or not np.isfinite(x) else round(float(x), 4)


def rankdata(x: np.ndarray) -> np.ndarray:
    """평균 순위(동점 0.5 처리)."""
    x = np.asarray(x, dtype=float)
    order = np.argsort(x, kind="stable")
    sx = x[order]
    ranks = np.empty(len(x), dtype=float)
    i = 0
    n = len(x)
    while i < n:
        j = i
        while j + 1 < n and sx[j + 1] == sx[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return ranks


def auc_p(x1: np.ndarray, x0: np.ndarray) -> dict:
    """AUC = P(x1 > x0) (동점 0.5) + Mann-Whitney 정규근사 p(양측, 동점보정)."""
    x1 = np.asarray(x1, dtype=float)
    x0 = np.asarray(x0, dtype=float)
    x1 = x1[np.isfinite(x1)]
    x0 = x0[np.isfinite(x0)]
    n1, n0 = len(x1), len(x0)
    if n1 < 3 or n0 < 3:
        return dict(auc=None, p=None, n1=n1, n0=n0, median1=None, median0=None)
    allx = np.concatenate([x1, x0])
    r = rankdata(allx)
    U = r[:n1].sum() - n1 * (n1 + 1) / 2.0
    auc = U / (n1 * n0)
    N = n1 + n0
    _, cnt = np.unique(allx, return_counts=True)
    tie = float((cnt ** 3 - cnt).sum())
    s2 = n1 * n0 / 12.0 * ((N + 1) - tie / (N * (N - 1))) if N > 1 else 0.0
    if s2 <= 0:
        return dict(auc=round(float(auc), 4), p=1.0, n1=n1, n0=n0,
                    median1=round(float(np.median(x1)), 4), median0=round(float(np.median(x0)), 4))
    z = (U - n1 * n0 / 2.0) / math.sqrt(s2)
    p = math.erfc(abs(z) / math.sqrt(2.0))
    return dict(auc=round(float(auc), 4), p=float("%.4g" % p), n1=n1, n0=n0, z=round(float(z), 3),
                median1=round(float(np.median(x1)), 4), median0=round(float(np.median(x0)), 4))


def fisher_p(a: int, b: int, c: int, d: int) -> float:
    return pc.fisher_p(a, b, c, d)


# ───────────────────────────────────────────────────── 데이터·체결 시뮬
class BarCtx:
    """시장 1분봉 + 세션 블록 끝(진입·청산 창이 세션/일 경계를 넘지 않게 자르는 기준)."""

    def __init__(self, market: str, bars: dict):
        self.market = market
        self.bars = bars
        self.cal = SessionCalendar(market)
        self.max_gap = 120 if market == "UP" else 180
        self._be: dict[str, tuple[np.ndarray, np.ndarray]] = {}

    def block_end(self, sym: str):
        if sym not in self._be:
            a = self.bars[sym]
            ts = a["ts"]
            be = pc._session_end(ts, self.cal.session_of(ts), self.cal.day_key(ts), self.max_gap)
            self._be[sym] = (be, ts)
        return self._be[sym]


def load_market(market: str) -> tuple[dict, BarCtx]:
    """39차 패널 캐시(읽기 전용) + 39차와 같은 프레임 컷오프의 1분봉."""
    P = pc.load_or_build(market)
    fr = pc.FRAME[market]
    until = fr["until_epoch"]
    uni = pc.universe(market)
    bars = ADAPTERS[market]().load_bars(list(uni["symbols"]), fr["days"])
    out = {}
    for s, a in bars.items():
        m = a["ts"] <= until
        if int(m.sum()) < 121:
            continue
        out[s] = {k: v[m] for k, v in a.items()}
    return P, BarCtx(market, out)


def p1_mask(P: dict) -> np.ndarray:
    """P1(얇은 호가 스퀴즈) 신호 — 39차 `n1_n9_lift_study.hypothesis_rules` 와 동일 정의·동일 문턱."""
    fd = pc.featdict(P)
    rule = n9.hypothesis_rules(P, fd)["P1_Pickle_얇은호가_스퀴즈"]
    return rule["mask"], p1_thresholds(P, fd)


def p1_thresholds(P: dict, fd: dict) -> dict:
    ctrl = (P["split"] == 1) & (~P["censored"]) & (P["lab"] == 0)
    return dict(
        n2_price_per_turnover_top20=round(float(np.nanquantile(fd["n2_price_per_turnover"][ctrl], 0.8)), 6),
        n1_atr_ratio_median=round(float(np.nanquantile(fd["n1_atr_ratio"][ctrl], 0.5)), 6),
        threshold_source="DEV(앞 구간) 대조군 분위수에서만 결정 — VAL/OOS 재조정 없음",
        control_rows=int(ctrl.sum()),
    )


def simulate(ctx: BarCtx, P: dict, rows: np.ndarray, tp: float, sl: float, fee_pct: float,
             H: int = H_MAIN, lag: int = ENTRY_LAG, include_entry_bar: bool = False) -> dict:
    """행별 TP/SL/시간청산 시뮬. 반환 배열은 `rows` 와 같은 순서.

    code: 1=TP, 2=SL, 3=시간만기, 0=무효(창 부족·세션경계·전방 결손)
    수익률 단위는 %(비용 차감 후 net), 진입가는 신호봉+lag 봉 종가.
    """
    n = len(rows)
    out = dict(code=np.zeros(n, np.int8), same_bar=np.zeros(n, bool), valid=np.zeros(n, bool),
               entry=np.full(n, np.nan), exit_px=np.full(n, np.nan), exit_off=np.full(n, -1, np.int16),
               gross=np.full(n, np.nan), net=np.full(n, np.nan), mfe=np.full(n, np.nan),
               mae=np.full(n, np.nan), mfe_to_exit=np.full(n, np.nan), gap_fwd=np.zeros(n, bool),
               fwd_bars=np.zeros(n, np.int16))
    if n == 0:
        return out
    offs = np.arange(lag, lag + H) if include_entry_bar else np.arange(lag + 1, lag + H + 1)
    first, last = int(offs[0]), int(offs[-1])
    span = last - first
    syms = P["sym"][rows]
    for s in np.unique(syms):
        sel = np.flatnonzero(syms == s)
        sym = str(P["sym_names"][int(s)])
        a = ctx.bars.get(sym)
        if a is None:
            continue
        be, tsb = ctx.block_end(sym)
        pos = np.searchsorted(tsb, P["ts"][rows[sel]])
        pos_c = np.clip(pos, 0, len(tsb) - 1)
        ok = (pos_c == pos) & (tsb[pos_c] == P["ts"][rows[sel]])
        ok &= (pos + last) < be[pos_c]
        ok &= (pos + lag) < len(tsb)
        if not ok.any():
            continue
        # 전방 60분 연속성(중간 결손 제외) — 단, 39차 패널 재현용(include_entry_bar)에는 적용하지 않는다
        if not include_entry_bar:
            cont = np.zeros(len(sel), bool)
            p_ok = pos[ok]
            cont[ok] = (tsb[p_ok + last] - tsb[p_ok + first]) == span * 60
            out["gap_fwd"][sel[ok & ~cont]] = True
            ok &= cont
            if not ok.any():
                continue
        idx = sel[ok]
        p = pos[ok]
        e = a["c"][p + lag]
        hi = a["h"][p[:, None] + offs]
        lo = a["l"][p[:, None] + offs]
        op = a["o"][p[:, None] + offs]
        k = len(p)
        code = np.zeros(k, np.int8)
        px = np.full(k, np.nan)
        off_out = np.zeros(k, np.int16)
        same = np.zeros(k, bool)
        run_max = np.full(k, -np.inf)
        for j in range(offs.size):
            openm = code == 0
            hh, ll, oo = hi[:, j], lo[:, j], op[:, j]
            ht = hh >= e * (1.0 + tp)
            hl = ll <= e * (1.0 - sl)
            run_max = np.maximum(run_max, np.where(openm, hh, run_max))
            sl_rows = openm & hl                        # 동시 터치는 SL 우선(보수)
            same |= openm & ht & hl
            if sl_rows.any():
                code[sl_rows] = 2
                px[sl_rows] = np.minimum(e[sl_rows] * (1.0 - sl), oo[sl_rows])   # 갭이면 시가(불리)
                off_out[sl_rows] = offs[j]
            tp_rows = openm & ht & ~sl_rows
            if tp_rows.any():
                code[tp_rows] = 1
                px[tp_rows] = e[tp_rows] * (1.0 + tp)                             # 지정가 체결
                off_out[tp_rows] = offs[j]
            if not (code == 0).any():
                break
        rest = code == 0
        if rest.any():
            code[rest] = 3
            px[rest] = a["c"][p[rest] + last]
            off_out[rest] = last
        gross = (px / e - 1.0) * 100.0
        mfe = (hi.max(1) / e - 1.0) * 100.0
        mae = (lo.min(1) / e - 1.0) * 100.0
        # 청산 시점까지의 최대 상승(실패 사례 분류용). off_out 은 항상 offs 의 원소다.
        cm = np.maximum.accumulate(hi, axis=1)
        col = np.clip(np.searchsorted(offs, off_out), 0, offs.size - 1)
        mfe_ex = (cm[np.arange(k), col] / e - 1.0) * 100.0
        out["code"][idx] = code
        out["same_bar"][idx] = same
        out["entry"][idx] = e
        out["exit_px"][idx] = px
        out["exit_off"][idx] = off_out
        out["gross"][idx] = gross
        out["net"][idx] = gross - fee_pct
        out["mfe"][idx] = mfe
        out["mae"][idx] = mae
        out["mfe_to_exit"][idx] = mfe_ex
        out["valid"][idx] = True
        out["fwd_bars"][idx] = offs.size
    return out


# ───────────────────────────────────────────────────── 집계
def _conc(P: dict, rows: np.ndarray, net: np.ndarray) -> dict:
    """종목·날짜 편중: 상위 1~2 기여 종목/일 제외 시 평균 순손익 변화."""
    if len(rows) == 0:
        return dict()
    sym = np.array([str(P["sym_names"][int(x)]) for x in P["sym"][rows]], dtype=object)
    day = np.array([str(x) for x in P["day"][rows]], dtype=object)

    def group_report(key: np.ndarray, name: str) -> dict:
        uniq = np.unique(key)
        cnt = np.array([int((key == u).sum()) for u in uniq])
        tot = np.array([float(net[key == u].sum()) for u in uniq])
        absr = np.array([abs(float(net[key == u].sum())) for u in uniq])
        by_cnt = uniq[np.argsort(-cnt)]
        by_abs = uniq[np.argsort(-absr)]
        mean_all = float(net.mean())
        m1 = float(net[~np.isin(key, by_abs[:1])].mean()) if len(uniq) > 1 else None
        m2 = float(net[~np.isin(key, by_abs[:2])].mean()) if len(uniq) > 2 else None
        return {
            f"n_{name}": int(len(uniq)),
            f"max_{name}_trade_share": round(float(cnt.max() / len(net)), 4),
            f"top_{name}_by_count": [str(x) for x in by_cnt[:2]],
            f"top_{name}_by_abs_pnl": [dict(name=str(u), n=int(cnt[uniq == u][0]),
                                            sum_net_pp=round(float(tot[uniq == u][0]), 3))
                                       for u in by_abs[:2]],
            f"mean_net_all": round(mean_all, 4),
            f"mean_net_drop_top1_{name}": None if m1 is None else round(m1, 4),
            f"mean_net_drop_top2_{name}": None if m2 is None else round(m2, 4),
        }

    out = group_report(sym, "sym")
    out.update(group_report(day, "day"))
    return out


def summarize(P: dict, rows: np.ndarray, sim: dict, market: str, top_k: int = 3) -> dict:
    """한 (시장, 분할, 청산조합) 셀 요약."""
    v = sim["valid"]
    if not v.any():
        return dict(n_signals=int(len(rows)), n_evaluated=0, note="유효 표본 0")
    code = sim["code"][v]
    net = sim["net"][v]
    gross = sim["gross"][v]
    mfe = sim["mfe"][v]
    mae = sim["mae"][v]
    n = int(v.sum())
    cnt = {k: int((code == c).sum()) for k, c in (("tp_first", 1), ("sl_first", 2), ("time_expiry", 3))}
    cnt["same_bar_conflict"] = int(sim["same_bar"][v].sum())
    share = {k: round(cnt[k] / n, 4) for k in cnt}
    r = rows[v]
    comp = float(np.prod(1.0 + net / 100.0) - 1.0) * 100.0
    out = dict(
        n_signals=int(len(rows)), n_evaluated=n,
        excluded_fwd_gap=int(sim["gap_fwd"].sum()),
        paths=cnt, path_share=share,
        win_tp_first=share["tp_first"],
        win_net_positive=round(float((net > 0).mean()), 4),
        net_mean=round(float(net.mean()), 4),
        net_median=round(float(np.median(net)), 4),
        net_sum_pp=round(float(net.sum()), 2),
        net_compound_pct=round(comp, 2),
        gross_mean=round(float(gross.mean()), 4),
        exit_min_median=float(np.median(sim["exit_off"][v])),
        mfe_p25=round(float(np.percentile(mfe, 25)), 3), mfe_p50=round(float(np.percentile(mfe, 50)), 3),
        mfe_p75=round(float(np.percentile(mfe, 75)), 3),
        mae_p25=round(float(np.percentile(mae, 25)), 3), mae_p50=round(float(np.percentile(mae, 50)), 3),
        mae_p75=round(float(np.percentile(mae, 75)), 3),
    )
    out["concentration"] = _conc(P, r, net)
    # 대표 실패: 손실 상위 + 'TP 근처까지 갔다가 SL' 비중
    tp_frac = dict(zip([c["id"] for c in COMBOS], [c["tp"] for c in COMBOS]))
    order = np.argsort(net)[:top_k]
    out["worst_trades"] = []
    for j in order:
        i = int(r[j])
        out["worst_trades"].append(dict(
            day=str(P["day"][i]), sym=str(P["sym_names"][int(P["sym"][i])]), kst=kst_time(int(P["ts"][i])),
            exit=("TP" if code[j] == 1 else "SL" if code[j] == 2 else "TIME"),
            net=round(float(net[j]), 3), gross=round(float(gross[j]), 3),
            mfe_pct=round(float(mfe[j]), 3), mfe_to_exit_pct=round(float(sim["mfe_to_exit"][v][j]), 3),
            mae_pct=round(float(mae[j]), 3), exit_min=int(sim["exit_off"][v][j]),
            entry_price=round(float(sim["entry"][v][j]), 6)))
    return out


def sl_near_miss(sim: dict, tp_pct: float) -> dict:
    v = sim["valid"] & (sim["code"] == 2)
    if not v.any():
        return dict(n=0)
    mex = sim["mfe_to_exit"][v]
    return dict(n=int(v.sum()),
                share_mfe_ge_half_tp=round(float(np.mean(mex >= 0.5 * tp_pct)), 4),
                share_mfe_ge_tp_minus_10bp=round(float(np.mean(mex >= tp_pct - 0.10)), 4),
                mfe_to_exit_p50=round(float(np.median(mex)), 3))


# ───────────────────────────────────────────────────── 실험 1
def experiment1(market: str, P: dict, ctx: BarCtx, sig: np.ndarray, fee_pct: float) -> dict:
    out = dict(market=market, horizon_min=H_MAIN, entry="신호봉+1 종가(1분 지연)",
               fee_roundtrip_pct=fee_pct, combos={})
    sel_all = np.where(sig)[0]
    fifo = pc.select_fifo(sig, P)
    fifo_pos = {int(x): i for i, x in enumerate(sel_all)}
    fifo_idx = np.array([fifo_pos[int(x)] for x in fifo if int(x) in fifo_pos], dtype=np.int64)
    for c in COMBOS:
        sim = simulate(ctx, P, sel_all, c["tp"], c["sl"], fee_pct)
        rec = {"label": c["label"], "tp_pct": c["tp"] * 100, "sl_pct": c["sl"] * 100, "splits": {}}
        for part in (1, 2, 3):
            m = (P["split"][sel_all] == part)
            sub_rows = sel_all[m]
            sub_sim = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in sim.items()}
            s = summarize(P, sub_rows, sub_sim, market)
            s["sl_near_miss"] = sl_near_miss(sub_sim, c["tp"] * 100)
            # 운영 선택 규칙(FIFO 일 10건·종목 30분 쿨다운)로 좁힌 부분집합
            fm = m & np.isin(np.arange(len(sel_all)), fifo_idx)
            f_sim = {k: (v[fm] if isinstance(v, np.ndarray) else v) for k, v in sim.items()}
            s["fifo"] = summarize(P, sel_all[fm], f_sim, market)
            rec["splits"][SPLIT_NAME[part]] = s
        out["combos"][c["id"]] = rec
    # 39차 패널 규약(진입봉 포함) 재현 — 5/3 기준선의 미래정보 누수 폭 측정
    panel_sim = simulate(ctx, P, sel_all, 0.05, 0.03, fee_pct, include_entry_bar=True)
    rep = {}
    for part in (1, 2, 3):
        m = P["split"][sel_all] == part
        net = panel_sim["net"][m][np.isfinite(panel_sim["net"][m])]
        pnet = P["net60_d0"][sel_all[m]]
        pnet = pnet[np.isfinite(pnet)]
        rep[SPLIT_NAME[part]] = dict(
            my_panel_convention_n=int(len(net)), my_net_mean=round(float(net.mean()), 4) if len(net) else None,
            p39_net_mean=round(float(pnet.mean()), 4) if len(pnet) else None,
            diff=round(float(net.mean() - pnet.mean()), 4) if len(net) and len(pnet) else None)
    # 행 단위 차이의 원인 분해: 39차는 SL 체결가를 정확히 −SL 로 가정, 이번 회차는 갭이면 봉 시가(불리)
    prow = {}
    for part in (1, 2, 3):
        m = (P["split"][sel_all] == part) & panel_sim["valid"] & np.isfinite(P["net60_d0"][sel_all])
        if int(m.sum()) == 0:
            prow[SPLIT_NAME[part]] = dict(n_shared=0)
            continue
        dd = panel_sim["net"][m] - P["net60_d0"][sel_all][m]
        prow[SPLIT_NAME[part]] = dict(n_shared=int(m.sum()), n_rows_differing=int((np.abs(dd) > 1e-6).sum()),
                                      mean_diff=round(float(dd.mean()), 5), max_abs_diff=round(float(np.abs(dd).max()), 3))
    out["panel39_convention_reproduction"] = dict(
        combo="TP5.0/SL3.0", note="진입봉 고저를 스캔에 포함하는 39차 _fwd_stats 규약 재현(비교용)",
        row_level_diff=dict(
            reason=("39차 `_fwd_stats` 는 SL 체결가를 정확히 −SL 로 가정한다. 이번 회차는 같은 재현에서도 "
                    "갭 하락이면 봉 시가로 체결(불리)하므로, 갭이 있던 소수 행만 값이 다르다."),
            by_split=prow),
        splits=rep)

    # 진입봉 포함(39차) vs 제외(이번) — 같은 행에서만 비교해 미래정보 누수 폭을 분리 측정
    sim_a = simulate(ctx, P, sel_all, 0.05, 0.03, fee_pct)
    both = sim_a["valid"] & panel_sim["valid"]
    bias = {}
    for part in (1, 2, 3):
        m = both & (P["split"][sel_all] == part)
        if int(m.sum()) < 10:
            bias[SPLIT_NAME[part]] = dict(n=int(m.sum()))
            continue
        bias[SPLIT_NAME[part]] = dict(
            n=int(m.sum()),
            net_mean_entry_bar_included=round(float(panel_sim["net"][m].mean()), 4),
            net_mean_entry_bar_excluded=round(float(sim_a["net"][m].mean()), 4),
            tp_first_entry_bar_included=round(float((panel_sim["code"][m] == 1).mean()), 4),
            tp_first_entry_bar_excluded=round(float((sim_a["code"][m] == 1).mean()), 4),
            diff_net=round(float(panel_sim["net"][m].mean() - sim_a["net"][m].mean()), 4))
    out["entry_bar_lookahead_bias"] = dict(
        note=("39차 `_fwd_stats` 는 진입가(신호봉+1 종가)와 같은 봉의 고저를 청산 스캔에 넣어, 진입 전에 지나간 "
              "고점/저점을 체결로 세는 미래정보가 있다. 이번 회차는 그 봉을 스캔에서 빼고, 같은 행에서 두 규약을 "
              "비교해 누수 폭만 분리 측정했다(주 수치는 항상 진입봉 제외)."),
        combos="TP5.0/SL3.0", splits=bias)

    # 분할 간 '시간대 커버리지' 불일치 교정 — OOS 에 실제로 존재하는 시간대만 남겨 비교
    oos_tod = P["tod"][sel_all[P["split"][sel_all] == 3]]
    floor_tod = int(oos_tod.min()) if len(oos_tod) else 0
    # 개장 후 60분의 원본 봉 커버리지(분할별 날짜) — 시간대 불일치가 '수집 공백'인지 확인
    open_min = {"UP": 0, "KR": 540, "US": 570}[market]
    cal = SessionCalendar(market)
    early = {}
    for sym, a in ctx.bars.items():
        tod, day = cal._local(a["ts"])
        m = (tod >= open_min) & (tod < open_min + 60)
        if not m.any():
            continue
        for d, c_ in zip(day[m], np.ones(int(m.sum()), dtype=np.int64)):
            k = str(d)
            e = early.setdefault(k, [set(), 0])
        for d in np.unique(day[m]):
            mm = m & (day == d)
            early.setdefault(str(d), [set(), 0])
            early[str(d)][0].add(sym)
            early[str(d)][1] += int(mm.sum())
    by_split_days = {k: P.get("frame", {}).get("split", {}).get(k) for k in ("dev", "val", "oos")}
    early_cov = {}
    for sp, days in by_split_days.items():
        for d in (days or []):
            v = early.get(str(d))
            early_cov[str(d)] = dict(split=sp, n_symbols=len(v[0]) if v else 0, n_bars=v[1] if v else 0)
    cov = dict(coverage_floor_tod=floor_tod,
               rule=("커버리지 하한 = OOS P1 신호의 최소 tod(데이터 존재 여부만 사용, 수익률 미사용). "
                     "이 시간대보다 이른 행은 OOS 에 관측이 없어 분할 비교가 왜곡된다."),
               early_session_bars=dict(window=f"개장 후 60분(현지 {open_min}~{open_min + 60}분) 원본 1분봉", by_day=early_cov),
               combos={})
    for c in COMBOS:
        sim = simulate(ctx, P, sel_all, c["tp"], c["sl"], fee_pct)
        rec = {}
        for part in (1, 2, 3):
            m = (P["split"][sel_all] == part) & sim["valid"] & (P["tod"][sel_all] >= floor_tod)
            net = sim["net"][m]
            rec[SPLIT_NAME[part]] = dict(n=int(m.sum()),
                                        net_mean=round(float(net.mean()), 4) if len(net) else None,
                                        tp_first=round(float((sim["code"][m] == 1).mean()), 4) if len(net) else None)
        cov["combos"][c["id"]] = rec
    out["coverage_matched"] = cov

    # 전방 결손으로 제외된 행의 진단(선택 편향 여부): 39차 지평 손익을 같이 본다
    gapdiag = {}
    for part in (1, 2, 3):
        m = P["split"][sel_all] == part
        gapm = m & sim_a["gap_fwd"]
        keepm = m & sim_a["valid"]
        def _m(mm):
            v = P["net60_d0"][sel_all[mm]]
            v = v[np.isfinite(v)]
            return (int(len(v)), round(float(v.mean()), 4) if len(v) else None)
        n_g, m_g = _m(gapm)
        n_k, m_k = _m(keepm)
        gapdiag[SPLIT_NAME[part]] = dict(n_excluded=n_g, excluded_panel_net60_mean=m_g,
                                         n_kept=n_k, kept_panel_net60_mean=m_k,
                                         diff=(round(m_g - m_k, 4) if m_g is not None and m_k is not None else None))
    out["fwd_gap_exclusion_diag"] = dict(
        note=("전방 60분이 1분 연속이 아닌 행(수집 결손·무거래)은 주 수치에서 제외했다. 제외된 행이 체계적으로 "
              "다르면 편향이 되므로, 39차 규약 손익으로 제외/유지 집단을 비교한다."),
        **gapdiag)
    return out


def horizon_reference(market: str, P: dict, ctx: BarCtx, sig: np.ndarray, fee_pct: float,
                      combo_id: str) -> dict:
    c = next(x for x in COMBOS if x["id"] == combo_id)
    out = {"combo": c["label"], "horizons": {}}
    rows = np.where(sig)[0]
    for H in (30, 60, 120):
        sim = simulate(ctx, P, rows, c["tp"], c["sl"], fee_pct, H=H)
        rec = {}
        for part in (1, 2, 3):
            m = P["split"][rows] == part
            sub = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in sim.items()}
            s = summarize(P, rows[m], sub, market)
            rec[SPLIT_NAME[part]] = {k: s.get(k) for k in ("n_evaluated", "win_tp_first", "win_net_positive",
                                                          "net_mean", "net_median", "path_share")}
            rec[SPLIT_NAME[part]]["sl_near_miss"] = sl_near_miss(sub, c["tp"] * 100)
        out["horizons"][str(H)] = rec
    return out


def panel_baseline(market: str, P: dict, ctx: BarCtx, fee_pct: float) -> dict:
    """비교군: P1 이 아닌 전체 패널 행에서 같은 5종을 돌린 기준선(같은 체결·같은 비용)."""
    mask = (P["split"] > 0) & (~P["censored"])
    rows = np.where(mask)[0]
    out = {}
    for c in COMBOS:
        sim = simulate(ctx, P, rows, c["tp"], c["sl"], fee_pct)
        rec = {}
        for part in (1, 2, 3):
            m = P["split"][rows] == part
            sub = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in sim.items()}
            s = summarize(P, rows[m], sub, market)
            rec[SPLIT_NAME[part]] = {k: s.get(k) for k in ("n_evaluated", "win_tp_first", "win_net_positive",
                                                          "net_mean", "path_share")}
        out[c["id"]] = rec
    return dict(universe="39차 패널 전체 행(P1 미적용, censored 제외)", combos=out)


# ───────────────────────────────────────────────────── 실험 2
def breakeven_table(market: str, exp1: dict) -> dict:
    cost = COSTS[market]["current_pct"]
    out = dict(market=market, current_pct=cost, scenarios={}, rows={})
    scen = dict(current=cost, alt_low=COSTS[market]["alt_low"]["total_pct"],
                alt_high=COSTS[market]["alt_high"]["total_pct"])
    out["scenarios"] = scen
    for c in COMBOS:
        row = {"label": c["label"], "tp_pct": c["tp"] * 100, "sl_pct": c["sl"] * 100, "by_cost": {}}
        for sname, cval in scen.items():
            be = (c["sl"] * 100 + cval) / ((c["tp"] + c["sl"]) * 100)
            # 시간만기 경로의 실측 평균 순손익을 반영한 '정확' 손익분기 (관측 경로 구성이 같다고 가정)
            be_detail = {}
            for part in ("dev", "val", "oos"):
                s = exp1["combos"][c["id"]]["splits"][part]
                if not s.get("n_evaluated"):
                    be_detail[part] = None
                    continue
                ps = s["path_share"]
                # 시간만기 평균 순손익은 관측된 net 중 time 비중으로 역산할 수 없다 → 별도 집계값을 쓴다
                be_detail[part] = dict(
                    actual_tp_first=ps["tp_first"], actual_net_positive=s["win_net_positive"],
                    gap_tp_first_vs_be=round(ps["tp_first"] - be, 4),
                    gap_net_positive_vs_be=round(s["win_net_positive"] - be, 4),
                    net_mean=s["net_mean"])
            row["by_cost"][sname] = dict(cost_pct=cval, be_winrate=round(be, 4),
                                         be_winrate_pct=round(be * 100, 2), by_split=be_detail)
        out["rows"][c["id"]] = row
    out["formula"] = "BE 승률 = (SL + 비용) / (TP + SL)  [실패는 SL 전액 손실로 가정한 이론값]"
    out["note"] = ("이론값은 '비TP=SL 전액' 가정이다. 실제 경로에는 시간만기(부분 손익)가 섞이므로 "
                   "관측 tp_first 비율과 직접 비교할 때는 그 비중을 함께 읽어야 한다(§4 표의 path_share).")
    return out


def be_with_time_exit(exp1: dict, market: str) -> dict:
    """시간만기 평균 순손익까지 반영한 정확 손익분기 승률."""
    out = {}
    for c in COMBOS:
        rec = {}
        for part in ("dev", "val", "oos"):
            s = exp1["combos"][c["id"]]["splits"][part]
            if not s.get("n_evaluated"):
                continue
            tp, sl = c["tp"] * 100, c["sl"] * 100
            cost = COSTS[market]["current_pct"]
            ps = s["path_share"]
            net_tp = tp - cost
            net_sl = -sl - cost
            time_share = ps["time_expiry"]
            # 전체 평균 = w*net_tp + sl*net_sl + (1-w-sl)*τ  →  τ 역산
            mean = s["net_mean"]
            tau = ((mean - ps["tp_first"] * net_tp - ps["sl_first"] * net_sl) / time_share
                   if time_share > 0 else None)
            # w 를 풀면(청산 비율을 바꾸면 그만큼이 시간만기로 이동한다고 가정):
            #   w*net_tp + sl*net_sl + (1-w-sl)*τ = 0
            #   w = (-sl*net_sl - (1-sl)*τ) / (net_tp - τ)
            denom = (net_tp - tau) if tau is not None else None
            be = ((-(ps["sl_first"] * net_sl) - (1.0 - ps["sl_first"]) * tau) / denom
                  if denom is not None and denom > 1e-9 else None)
            rec[part] = dict(time_exit_mean_net=round(tau, 4) if tau is not None else None,
                             be_winrate_exact=round(be, 4) if be is not None else None,
                             actual_tp_first=ps["tp_first"],
                             gap=round(ps["tp_first"] - be, 4) if be is not None else None)
        out[c["id"]] = rec
    return dict(formula="w·net_tp + sl·net_sl + (1−w−sl)·τ = 0 을 w(=tp 비중)에 대해 푼 값",
                assumption="관측 경로 구성(path_share)과 시간만기 평균 순손익이 그대로 유지된다고 가정",
                combos=out)


# ───────────────────────────────────────────────────── 실험 3 (H4)
FEAT_EXTRA = ("tod_min", "price", "log_price")


def feature_matrix(P: dict) -> dict:
    fd = {n: P["feats"][:, i].astype(np.float64) for i, n in enumerate(FEATURE_NAMES)}
    fd.update({n: P["nfeats"][:, i].astype(np.float64) for i, n in enumerate(pc.NFEAT_NAMES)})
    fd["tod_min"] = P["tod"].astype(np.float64)
    fd["price"] = P["price"].astype(np.float64)
    fd["log_price"] = np.log1p(np.maximum(P["price"], 0)).astype(np.float64)
    return fd


def pick_combo_dev(exp1: dict) -> tuple[str, dict]:
    """DEV 평균 순손익 최대(동률이면 표본 큰 쪽). OOS/VAL 은 보지 않는다."""
    best, info = None, {}
    for c in COMBOS:
        s = exp1["combos"][c["id"]]["splits"]["dev"]
        if not s.get("n_evaluated"):
            continue
        key = (s["net_mean"], s["n_evaluated"])
        info[c["id"]] = dict(net_mean=s["net_mean"], n=s["n_evaluated"])
        if best is None or key > best[0]:
            best = (key, c["id"])
    return (best[1] if best else "B"), info


def h4_study(market: str, P: dict, ctx: BarCtx, sig: np.ndarray, fee_pct: float, combo_id: str) -> dict:
    c = next(x for x in COMBOS if x["id"] == combo_id)
    rows = np.where(sig)[0]
    sim = simulate(ctx, P, rows, c["tp"], c["sl"], fee_pct)
    fd = feature_matrix(P)
    out = dict(market=market, combo=c["label"], definition=(
        "같은 P1 신호 안에서 TP 선도달(성공) vs SL 선도달(실패)을 가르는 특징량. "
        "특징은 모두 신호 시점 i 까지의 값이고, 문턱·방향은 DEV 에서만 정한다. 시간만기는 제외한다."))
    part_masks = {}
    for part in (1, 2, 3):
        m = (P["split"][rows] == part) & sim["valid"]
        part_masks[part] = dict(
            tp=m & (sim["code"] == 1), sl=m & (sim["code"] == 2), time=m & (sim["code"] == 3),
            n=int(m.sum()))
    out["counts"] = {SPLIT_NAME[k]: dict(n=v["n"], tp=int(v["tp"].sum()), sl=int(v["sl"].sum()),
                                         time=int(v["time"].sum())) for k, v in part_masks.items()}
    dev = part_masks[1]
    if dev["tp"].sum() < 20 or dev["sl"].sum() < 20:
        out["verdict"] = "표본 부족 — DEV 성공/실패 각 20건 미만으로 판정 불가"
        out["features"] = {}
        return out
    feats = {}
    for name in list(fd):
        x = fd[name][rows]
        a_dev = auc_p(x[dev["tp"]], x[dev["sl"]])
        if a_dev["auc"] is None:
            continue
        val = part_masks[2]
        a_val = (auc_p(x[val["tp"]], x[val["sl"]])
                 if (val["tp"].sum() >= 10 and val["sl"].sum() >= 10) else dict(auc=None, p=None))
        oos = part_masks[3]
        a_oos = (auc_p(x[oos["tp"]], x[oos["sl"]])
                 if (oos["tp"].sum() >= 10 and oos["sl"].sum() >= 10) else dict(auc=None, p=None))
        feats[name] = dict(dev=a_dev, val=a_val, oos=a_oos,
                           val_same_direction=(None if a_val.get("auc") is None or a_dev["auc"] is None
                                               else bool((a_val["auc"] - 0.5) * (a_dev["auc"] - 0.5) > 0)))
    out["features"] = feats
    n_feat = len(feats)
    alpha_bonf = 0.05 / max(n_feat, 1)
    # DEV 유의(|AUC-0.5| & p<Bonferroni) + VAL 방향 일치 후보
    strong = {k: v for k, v in feats.items()
              if v["dev"]["p"] is not None and v["dev"]["p"] < alpha_bonf
              and abs(v["dev"]["auc"] - 0.5) >= 0.08}
    out["bonferroni"] = dict(n_features=n_feat, alpha=round(alpha_bonf, 6),
                             dev_significant=[dict(feature=k, dev_auc=v["dev"]["auc"], dev_p=v["dev"]["p"],
                                                   val_auc=v["val"].get("auc"), oos_auc=v["oos"].get("auc"),
                                                   val_same_direction=v["val_same_direction"])
                                              for k, v in sorted(strong.items(), key=lambda kv: -abs(kv[1]["dev"]["auc"] - 0.5))])
    # DEV 상위 2특징 결합 점수 → DEV 중앙값 분할 → VAL 재현
    ranked = sorted(feats.items(), key=lambda kv: -abs(kv[1]["dev"]["auc"] - 0.5))
    combo_test = []
    for k, v in ranked[:2]:
        x = fd[k][rows]
        sign = 1.0 if v["dev"]["auc"] > 0.5 else -1.0
        thr = float(np.nanmedian(x[dev["tp"] | dev["sl"]]))
        high = np.nan_to_num(x, nan=thr) * sign >= thr * sign
        rec = dict(feature=k, sign="높을수록 성공" if sign > 0 else "낮을수록 성공",
                   dev_auc=v["dev"]["auc"], dev_p=v["dev"]["p"], val_auc=v["val"].get("auc"),
                   oos_auc=v["oos"].get("auc"), threshold=round(thr, 6), by_split={})
        for part in (1, 2, 3):
            pm = part_masks[part]
            ok = pm["tp"] | pm["sl"]
            if ok.sum() < 10:
                rec["by_split"][SPLIT_NAME[part]] = None
                continue
            hi_m = ok & high
            lo_m = ok & ~high
            if hi_m.sum() < 3 or lo_m.sum() < 3:
                rec["by_split"][SPLIT_NAME[part]] = dict(n_high=int(hi_m.sum()), n_low=int(lo_m.sum()))
                continue
            a = int((hi_m & pm["tp"]).sum()); b = int((hi_m & pm["sl"]).sum())
            cc = int((lo_m & pm["tp"]).sum()); dd = int((lo_m & pm["sl"]).sum())
            rec["by_split"][SPLIT_NAME[part]] = dict(
                n_high=int(hi_m.sum()), n_low=int(lo_m.sum()),
                tp_rate_high=round(a / (a + b), 4) if a + b else None,
                tp_rate_low=round(cc / (cc + dd), 4) if cc + dd else None,
                fisher_p=float("%.4g" % fisher_p(a, b, cc, dd)))
        combo_test.append(rec)
    out["univariate_split"] = combo_test
    # 필터 적용 후 실제 순손익(=H4 가 돈이 되는지) — DEV 문턱만 사용
    filt = {}
    cand = [r for r in out["bonferroni"]["dev_significant"]
            if r["val_same_direction"] and r["val_auc"] is not None and abs(r["val_auc"] - 0.5) >= 0.05] or \
           out["bonferroni"]["dev_significant"][:2]
    rules = {}
    for r in cand[:2]:
        k = r["feature"]
        x = np.nan_to_num(fd[k][rows], nan=float(np.nanmedian(fd[k][rows][dev["tp"] | dev["sl"]])))
        sign = 1.0 if r["dev_auc"] > 0.5 else -1.0
        thr = float(np.nanmedian(x[dev["tp"] | dev["sl"]]))
        rules[k] = (x * sign >= thr * sign)
    if len(rules) == 2:
        a, b = list(rules)
        rules[f"{a} & {b}"] = rules[a] & rules[b]
    for name, mask_rule in rules.items():
        rec = dict(feature=name, by_split={})
        for part in (1, 2, 3):
            m = (P["split"][rows] == part) & sim["valid"] & mask_rule
            net = sim["net"][m]
            rec["by_split"][SPLIT_NAME[part]] = (
                dict(n=int(m.sum()), net_mean=round(float(net.mean()), 4),
                     tp_first=round(float((sim["code"][m] == 1).mean()), 4),
                     sl_first=round(float((sim["code"][m] == 2).mean()), 4),
                     net_positive=round(float((net > 0).mean()), 4)) if len(net) >= 5
                else dict(n=int(m.sum()), note="표본 5건 미만"))
        filt[name] = rec
    out["filter_net_eval"] = dict(
        note=("DEV 문턱으로 고른 부분집합의 실제 순손익. 특성 AUC 가 좋아도 이 표가 음수면 H4 는 "
              "'구분은 되지만 수익은 안 된다'로 판정한다."),
        rows=filt)
    # H4 초안 판정: DEV 유의 → VAL 에서 방향과 크기(|AUC-0.5|≥0.05)가 같이 유지돼야 '재현'으로 본다
    ok_feats = [r for r in out["bonferroni"]["dev_significant"]
                if r["val_same_direction"] and r["val_auc"] is not None and abs(r["val_auc"] - 0.5) >= 0.05]
    out["val_reproduced"] = ok_feats
    # 필터 적용 후 '돈이 되는지'까지 확인해야 H4 로 채택한다
    good_filters = []
    for name, rec in out["filter_net_eval"]["rows"].items():
        v = rec["by_split"].get("val", {})
        o = rec["by_split"].get("oos", {})
        if v.get("net_mean") is not None and v["net_mean"] > 0 and o.get("net_mean") is not None \
                and o.get("n", 0) >= 30 and o["net_mean"] > 0:
            good_filters.append(name)
    if good_filters:
        out["verdict"] = (f"구분 특징 {len(ok_feats)}개 + 필터 후 순손익 VAL·OOS 모두 양수({', '.join(good_filters)})"
                          " → H4 초안 제시(예비)")
    elif ok_feats:
        oos_note = ("OOS 표본이 없어(시간대 커버리지) 검증 불가" if any(
            r["by_split"].get("oos", {}).get("n", 99) < 30 for r in out["filter_net_eval"]["rows"].values())
            else "필터 후 OOS 순손익이 양수 아님")
        names = ", ".join(r["feature"] for r in ok_feats)
        out["verdict"] = (f"DEV 유의 & VAL 방향 유지 특징 {len(ok_feats)}개({names})는 있으나, "
                          f"필터 후 순손익이 VAL 에서 양수가 아니고 {oos_note} "
                          "→ H4 는 '구분력 예비 관찰'까지만, 채택 보류")
    elif out["bonferroni"]["dev_significant"]:
        out["verdict"] = ("DEV 유의 특징은 있으나 VAL 에서 방향·크기가 재현되지 않았다 — H4 보류(근거 부족)")
    else:
        out["verdict"] = ("Bonferroni 기준을 통과한 특징량 없음 — 같은 P1 신호 안에서 성공/실패를 "
                          "가르는 단일 특징은 이 표본에서 확인되지 않았다(근거 부족)")
    out["multiplicity_note"] = (f"특징 {n_feat}개를 동시에 검정 → α=0.05/{n_feat}={alpha_bonf:.2e}. "
                                "이 기준을 통과하지 못한 소폭 차이는 다검정 잔여물로 본다.")
    return out


def h4_for_market(market: str, P: dict, ctx: BarCtx, sig: np.ndarray, fee_pct: float,
                  picked: str) -> dict:
    """H4 는 DEV 성공/실패 표본이 충분한 조합에서 한다(성공 50·실패 50 이상).
    선택 규칙은 DEV 표본 크기만 보고, VAL/OOS 는 보지 않는다."""
    order = [picked] + [x for x in ("B", "E", "D", "C", "A") if x != picked]
    runs, primary = {}, None
    for cid in order:
        r = h4_study(market, P, ctx, sig, fee_pct, cid)
        runs[cid] = r
        d = r["counts"]["dev"]
        if primary is None and d["tp"] >= 50 and d["sl"] >= 50:
            primary = cid
        if primary is not None and (cid == "B" or cid == primary):
            break
    if primary is None:
        primary = picked
    sel = (f"주 분석 조합 = {primary}(DEV 성공·실패 각 50건 이상을 만족하는 첫 조합. 후보 순서: "
           f"DEV 최적 조합 → 2/1 → 3/1.5 → 2/1.5 → 1.5/1 → 5/3)")
    return dict(primary=primary, selection=sel, runs=runs)


# ───────────────────────────────────────────────────── 실행
def run(verbose: bool = True) -> dict:
    doc = dict(version="tpsl_redesign/1.0.0", generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               panel_version=pc.PANEL_VERSION,
               design=dict(signal="P1(얇은 호가 스퀴즈) — 39차와 동일 시점 고정",
                           horizon_min=H_MAIN, entry="신호봉+1 종가(1분 지연)",
                           exit_scan="진입봉 다음 봉부터 60분(진입봉 자체는 스캔 제외 — 미래정보 차단)",
                           same_bar_rule="동일 봉 TP·SL 동시 터치 → SL 선도달(보수)",
                           sl_fill="레벨 또는 봉 시가 중 불리한 값(갭 반영)",
                           tp_fill="TP 가격 지정가 체결",
                           split="39차 DEV/VAL/OOS 시간순 분할 그대로, OOS는 평가에만 사용",
                           fifo="운영 선택 규칙(일 10건·종목 30분 쿨다운) 부분집합 병기"),
               combos=[dict(id=c["id"], label=c["label"], tp_pct=c["tp"] * 100, sl_pct=c["sl"] * 100,
                            role=c.get("role")) for c in COMBOS],
               costs=COSTS, markets={})
    for mk in MARKETS:
        P, ctx = load_market(mk)
        sig_all, thr = p1_mask(P)
        sig = sig_all & (P["split"] > 0) & (~P["censored"])
        if verbose:
            print(f"[{mk}] rows={len(P['ts'])} P1={int(sig.sum())} "
                  f"dev/val/oos={[int((sig & (P['split']==k)).sum()) for k in (1,2,3)]}", flush=True)
        fee = FEE[mk] * 100
        e1 = experiment1(mk, P, ctx, sig, fee)
        combo_id, combo_info = pick_combo_dev(e1)
        e3 = h4_for_market(mk, P, ctx, sig, fee, combo_id)
        doc["markets"][mk] = dict(
            panel=dict(rows=int(len(P["ts"])), p1_signals=int(sig.sum()),
                       p1_signals_by_split={SPLIT_NAME[k]: int((sig & (P["split"] == k)).sum()) for k in (1, 2, 3)},
                       p1_thresholds=thr, excluded_days=P.get("excluded_days", []),
                       split_days={k: P.get("frame", {}).get("split", {}).get(k) for k in ("dev", "val", "oos")},
                       censored_excluded=int((sig_all & (P["split"] > 0) & P["censored"]).sum())),
            experiment1_tpsl=e1,
            experiment2_breakeven=breakeven_table(mk, e1),
            experiment2_exact_be=be_with_time_exit(e1, mk),
            experiment3_h4=e3,
            dev_combo_choice=dict(picked=combo_id, rule="DEV 평균 순손익 최대(동률 시 표본 많은 쪽) — VAL/OOS 미사용",
                                  candidates=combo_info),
            horizon_reference=horizon_reference(mk, P, ctx, sig, fee, combo_id),
            panel_baseline=panel_baseline(mk, P, ctx, fee),
        )
        if verbose:
            b = e1["combos"]["B"]["splits"]
            pri = e3['runs'][e3['primary']]
            print(f"   dev/net 5/3={e1['combos']['A']['splits']['dev'].get('net_mean')} "
                  f"2/1={b['dev'].get('net_mean')} 1.5/1={e1['combos']['C']['splits']['dev'].get('net_mean')} "
                  f"| picked={combo_id} | H4[{e3['primary']}]={pri['verdict'][:70]}", flush=True)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT_JSON.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tmp.replace(OUT_JSON)
    if verbose:
        print("saved", OUT_JSON)
    return doc


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    if a.report:
        import build_tpsl_report as B
        B.build(OUT_JSON, OUT_MD)
        print("saved", OUT_MD)
    else:
        run(verbose=not a.quiet)
