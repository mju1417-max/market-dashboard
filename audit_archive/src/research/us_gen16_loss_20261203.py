#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""US_GEN16 거래별 손실 원인 분해 (읽기 전용, 2026-12-03).

원천: scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json
  · closed 32건(13승 19패) + no_fill 3건, stats.sum_pnl_pct=-4.7365(%p 합)
분해 축: 진입지연 · 종목선정 · 상승폭오차(MFE 대비 실현) · 청산 · 비용 · 시장국면
반사실: (a) 신호봉 종가 진입 (b) MFE 청산 (c) 만기 청산 (d) 비용 0
US_WAVE_RANK: trades 2건 → 표본부족 명시.
"""
from __future__ import annotations

import json
import statistics as st
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("/workspace")
SRC = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json"
WAVE = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave_rank.json"
KST = timezone(timedelta(hours=9))


def f(x, nd=3):
    return None if x is None else round(float(x), nd)


def med(xs):
    xs = [x for x in xs if x is not None]
    return st.median(xs) if xs else None


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def main() -> int:
    d = json.loads(SRC.read_text(encoding="utf-8"))
    rows = [x for x in d["closed"] if x.get("status") == "closed"]
    nofill = [x for x in d["closed"] if x.get("status") == "no_fill"]
    out = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               source=str(SRC.relative_to(WS)), track="US_GEN16",
               ledger=d.get("stats"), n_closed=len(rows), n_no_fill=len(nofill),
               definition=dict(
                   sum_pnl_pct="거래별 비용차감 순손익(%p)의 단순 합 — 자본 대비 복리 수익률이 아니다",
                   per_trade="sum/n = 건당 평균 %p (동일 1슬롯 가정, 재투자 없음)",
                   cost="roundtrip_cost_pct=0.20(가정) — pnl_pct 에 이미 차감",
                   win="pnl_pct>0", no_fill="진입 자체가 없어 손익 0으로 계상(승패 제외)"),
               trades=[])

    for x in rows:
        sig = x.get("signal_bar_close")
        ent = x.get("entry_price")
        mfe = x.get("mfe_pct")
        mae = x.get("mae_pct")
        pnl = x.get("pnl_pct")
        cost = x.get("roundtrip_cost_pct") or 0.2
        delay = x.get("entry_delay_sec")
        if delay is None and x.get("entry_ts_epoch") and x.get("signal_confirmed_epoch"):
            delay = x["entry_ts_epoch"] - x["signal_confirmed_epoch"]
        slip = (ent / sig - 1) * 100 if (ent and sig) else None
        capture = (pnl / mfe) if (mfe and mfe > 0 and pnl is not None) else None
        m = x.get("metrics") or {}
        out["trades"].append(dict(
            id=x["id"], symbol=x["symbol"], ts=x.get("signal_bar_ts"),
            pnl=f(pnl), exit=x.get("exit_reason"), hold_sec=x.get("hold_sec"),
            entry_delay_sec=delay, fill_lag_sec=x.get("fill_lag_sec"),
            recv_lag_sec=x.get("recv_lag_sec") or x.get("first_recv_lag_sec"),
            signal_px=f(sig, 4), entry_px=f(ent, 4), slip_vs_signal_pct=f(slip),
            mfe=f(mfe), mae=f(mae), capture_ratio=f(capture),
            cost_pct=f(cost), recommendable=x.get("recommendable"),
            regime_med60=m.get("market_med60_pct"), ret60=f(m.get("ret_60m_pct")),
            turnover_acc=f(m.get("turnover_acc_60v120")), turnover60m=m.get("turnover_60m_usd"),
            counterfactual=dict(
                at_signal_close=f((x["exit_price"] / sig - 1) * 100 - cost if (x.get("exit_price") and sig) else None),
                at_mfe=f(mfe - cost if mfe is not None else None),
                no_cost=f(pnl + cost if pnl is not None else None),
                expiry=f((x["exit_price"] / ent - 1) * 100 - cost if (x.get("exit_price") and ent) else None))))

    tr = out["trades"]
    win = [t for t in tr if (t["pnl"] or 0) > 0]
    lose = [t for t in tr if (t["pnl"] or 0) <= 0]
    total = sum(t["pnl"] for t in tr if t["pnl"] is not None)
    gross = sum((t["pnl"] or 0) + (t["cost_pct"] or 0) for t in tr)
    out["aggregate"] = dict(
        n=len(tr), wins=len(win), losses=len(lose), win_rate=round(len(win) / len(tr), 4),
        sum_pnl_pct=f(total), per_trade_pct=f(total / len(tr)),
        sum_gross_before_cost=f(gross), cost_drag_pct=f(-(gross - total)),
        win_mean=f(mean([t["pnl"] for t in win])), loss_mean=f(mean([t["pnl"] for t in lose])),
        payoff=f((mean([t["pnl"] for t in win]) / abs(mean([t["pnl"] for t in lose])))
                 if win and lose and mean([t["pnl"] for t in lose]) else None),
        breakeven_winrate=f(abs(mean([t["pnl"] for t in lose])) /
                            (abs(mean([t["pnl"] for t in lose])) + mean([t["pnl"] for t in win]))
                            if win and lose and mean([t["pnl"] for t in win]) else None),
        worst=f(min(t["pnl"] for t in tr)), best=f(max(t["pnl"] for t in tr)),
        exit_counts={k: sum(1 for t in tr if t["exit"] == k) for k in
                     sorted({t["exit"] for t in tr})})

    # 청산 규격별
    out["by_exit"] = {}
    for k in out["aggregate"]["exit_counts"]:
        g = [t for t in tr if t["exit"] == k]
        out["by_exit"][k] = dict(n=len(g), sum=f(sum(t["pnl"] for t in g)),
                                 mean=f(mean([t["pnl"] for t in g])),
                                 win_rate=round(sum(1 for t in g if t["pnl"] > 0) / len(g), 3),
                                 med_mfe=f(med([t["mfe"] for t in g])),
                                 med_mae=f(med([t["mae"] for t in g])),
                                 med_capture=f(med([t["capture_ratio"] for t in g])))

    # 진입지연 구간별
    out["by_delay"] = {}
    for lo, hi, name in ((0, 60, "0~60s"), (60, 180, "60~180s"), (180, 600, "180~600s"), (600, 10 ** 9, "600s+")):
        g = [t for t in tr if t["entry_delay_sec"] is not None and lo <= t["entry_delay_sec"] < hi]
        if g:
            out["by_delay"][name] = dict(n=len(g), mean=f(mean([t["pnl"] for t in g])),
                                         sum=f(sum(t["pnl"] for t in g)),
                                         win_rate=round(sum(1 for t in g if t["pnl"] > 0) / len(g), 3),
                                         mean_slip=f(mean([t["slip_vs_signal_pct"] for t in g])))
    # 국면별
    out["by_regime"] = {}
    for name, cond in (("하락(시장중앙<-0.3%)", lambda r: r is not None and r < -0.3),
                       ("혼조(-0.3~+0.3%)", lambda r: r is not None and -0.3 <= r <= 0.3),
                       ("상승(>+0.3%)", lambda r: r is not None and r > 0.3)):
        g = [t for t in tr if cond(t["regime_med60"])]
        if g:
            out["by_regime"][name] = dict(n=len(g), mean=f(mean([t["pnl"] for t in g])),
                                          sum=f(sum(t["pnl"] for t in g)),
                                          win_rate=round(sum(1 for t in g if t["pnl"] > 0) / len(g), 3))
    # 종목 집중
    sym = {}
    for t in tr:
        s = sym.setdefault(t["symbol"], dict(n=0, sum=0.0, wins=0))
        s["n"] += 1
        s["sum"] += t["pnl"] or 0
        s["wins"] += int((t["pnl"] or 0) > 0)
    out["by_symbol"] = dict(sorted(((k, dict(n=v["n"], sum=f(v["sum"]), wins=v["wins"]))
                                    for k, v in sym.items()), key=lambda kv: kv[1]["sum"])[:12])
    # 반사실 합계(같은 청산가·같은 진입가 가정의 한계 명시)
    out["counterfactual_totals"] = dict(
        actual_sum=f(total),
        with_signal_close_entry=f(sum(t["counterfactual"]["at_signal_close"] or 0 for t in tr)),
        with_mfe_exit=f(sum(t["counterfactual"]["at_mfe"] or 0 for t in tr)),
        no_cost_sum=f(sum(t["counterfactual"]["no_cost"] or 0 for t in tr)),
        note="at_signal_close는 실제 청산가를 그대로 쓰고 진입가만 신호봉 종가로 바꾼 근사(체결·경로 재현 아님). at_mfe는 도달 가능한 최고점 청산 낙관 상한.")
    # 진입지연 기회비용: 신호봉 종가→실제 진입가 차이(불리하면 음수) 합
    slips = [t["slip_vs_signal_pct"] for t in tr if t["slip_vs_signal_pct"] is not None]
    out["entry_slippage"] = dict(n=len(slips), mean_pct=f(mean(slips)), med_pct=f(med(slips)),
                                 adverse_n=sum(1 for s in slips if s > 0),
                                 favorable_n=sum(1 for s in slips if s <= 0))

    # US_WAVE_RANK
    out["wave_rank"] = dict(note="표본 2건 — 성과 판정 불가(표본부족 명시)")
    for p in (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state").glob("forward_trades_wave*.json"):
        try:
            w = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        cl = [x for x in (w.get("closed") or []) if x.get("status") == "closed"]
        out["wave_rank"] = dict(source=p.name, stats=w.get("stats"), n_closed=len(cl),
                                trades=[dict(symbol=x.get("symbol"), pnl=x.get("pnl_pct"),
                                             exit=x.get("exit_reason"), ts=x.get("signal_bar_ts")) for x in cl],
                                note="표본 2건 — 평균·승률을 성과로 읽지 않는다")
        break
    outp = WS / "research/evaluation_summaries/us_gen16_loss_decomp_20261203.json"
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("aggregate", "by_exit", "by_delay", "by_regime",
                                          "counterfactual_totals", "entry_slippage", "wave_rank")},
                     ensure_ascii=False, indent=1))
    print("SAVED", outp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
