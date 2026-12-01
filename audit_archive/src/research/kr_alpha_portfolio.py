#!/usr/bin/env python3
"""최종 후보 규칙의 포트폴리오 시뮬레이션 — 실제로 돈이 되는지 확인.

규칙 A: 20일선 위 + 10일 고점 대비 -3~-10% 눌림 + 외인 5일 순매수(+) + 시총 1,000억↑
진입: 신호 다음날 종가, 청산: 20거래일 뒤 종가 (손절 없음, 시간청산)
포트폴리오: 하루 최대 3종목 신규, 동시 최대 10종목, 종목당 자본 10%, 왕복비용 0.41%.

사용: python3 research/kr_alpha_portfolio.py [--top 3] [--hold 20] [--maxpos 10] [--rank f5|none]
"""
import argparse
import json
import sqlite3
import statistics as st
from collections import defaultdict

DB = "research/kr_alpha.db"
COST = 0.41


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=3)
    ap.add_argument("--hold", type=int, default=20)
    ap.add_argument("--maxpos", type=int, default=10)
    ap.add_argument("--rank", default="f5", choices=["f5", "f5o", "none"])
    ap.add_argument("--minf", type=float, default=0.0, help="외인 5일 순매수 최소(%%). -999면 필터 없음")
    ap.add_argument("--start", default="2025-06-01", help="시뮬레이션 시작일")
    a = ap.parse_args()
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)

    bars = {}
    cur = None
    for sym, d, o, h, l, cl, v in c.execute(
            "SELECT symbol,date,open,high,low,close,volume FROM daily ORDER BY symbol,date"):
        if sym != cur:
            cur = sym
            bars.setdefault(sym, {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []})
        b = bars[sym]
        b["d"].append(d); b["o"].append(o); b["h"].append(h); b["l"].append(l); b["c"].append(cl); b["v"].append(v)
    sup = {}
    for sym, d, f, o in c.execute("SELECT symbol,date,foreign_net,organ_net FROM supply"):
        sup[(sym, d)] = (f, o)
    mc = {s: (m or 0) for s, m in c.execute("SELECT symbol,market_cap FROM universe")}

    def fnet(sym, b, i, k=5, idx=0):
        tot = vol = 0.0
        for j in range(i - k + 1, i + 1):
            x = sup.get((sym, b["d"][j]))
            if not x or x[idx] is None:
                return None
            tot += x[idx]
            vol += b["v"][j]
        return tot / vol * 100 if vol > 0 else None

    # 신호 수집
    sig = defaultdict(list)
    for sym, b in bars.items():
        if len(b["c"]) < 140 or mc.get(sym, 0) < 1000:
            continue
        for i in range(61, len(b["c"]) - 1):
            mx = max(b["h"][i - 9:i + 1])
            ma = sum(b["c"][i - 19:i + 1]) / 20.0
            if b["c"][i] < ma or mx <= 0:
                continue
            dd = (b["c"][i] / mx - 1) * 100
            if not (-10 <= dd <= -3):
                continue
            f = fnet(sym, b, i, 5, 0)
            if a.minf <= -900:          # 수급 데이터 자체를 요구하지 않는 대조군
                score = -int(sym) if sym.isdigit() else 0   # 대조군: 종목코드 기반 고정 의사난수 순위
            else:
                if f is None:
                    continue
                if f <= a.minf:
                    continue
                score = f if a.rank == "f5" else (fnet(sym, b, i, 5, 1) or 0)
            sig[b["d"][i + 1]].append((score, sym, i + 1))   # 진입일 기준

    # 날짜 축
    alld = sorted({d for b in bars.values() for d in b["d"] if d >= a.start})
    idx_by_sym = {s: {d: k for k, d in enumerate(b["d"])} for s, b in bars.items()}
    equity = 1.0
    cash = 1.0
    pos = {}          # sym -> (entry_price, shares_value, exit_date, entry_date)
    curve = []
    trades = []
    pending_exit = defaultdict(list)

    for d in alld:
        # 청산
        for sym in list(pending_exit[d]):
            if sym not in pos:
                continue
            e = pos.pop(sym)
            b = bars[sym]
            k = idx_by_sym[sym].get(d)
            if k is None:
                continue
            px = b["c"][k]
            pnl = (px / e["px"] - 1) * 100 - COST
            cash += e["value"] * (1 + pnl / 100.0)
            trades.append({"sym": sym, "in": e["date"], "out": d, "ret": pnl})
        # 신규
        cands = sorted(sig.get(d, []), reverse=True)
        slots = a.maxpos - len(pos)
        for score, sym, i in cands[:max(0, slots)][:a.top]:
            if sym in pos:
                continue
            b = bars[sym]
            k = idx_by_sym[sym].get(d)
            if k is None or k + a.hold >= len(b["c"]):
                continue
            px = b["c"][k]
            if px <= 0:
                continue
            val = min(cash, equity * 0.10)
            if val < 1e-6:
                break
            cash -= val
            exd = b["d"][k + a.hold]
            pos[sym] = {"px": px, "value": val, "date": d}
            pending_exit[exd].append(sym)
        # 평가
        mv = 0.0
        for sym, e in pos.items():
            b = bars[sym]
            k = idx_by_sym[sym].get(d)
            px = b["c"][k] if k is not None else e["px"]
            mv += e["value"] * (px / e["px"])
        equity = cash + mv
        curve.append((d, equity))

    # 성과지표
    eq = [v for _, v in curve]
    tot = (eq[-1] - 1) * 100
    rets = [eq[i] / eq[i - 1] - 1 for i in range(1, len(eq)) if eq[i - 1] > 0]
    peak = eq[0]
    mdd = 0.0
    for v in eq:
        peak = max(peak, v)
        mdd = min(mdd, (v / peak - 1) * 100)
    # 실제 거래가 일어난 구간 기준 성과
    trade_days = [i for i, (d, v) in enumerate(curve) if any(t["in"] <= d <= t["out"] for t in trades)] if trades else []
    if trades:
        lo = min(t["in"] for t in trades)
        hi = max(t["out"] for t in trades)
        seg = [v for d, v in curve if lo <= d <= hi]
    else:
        lo = hi = None
        seg = [1.0]
    yrs = max(1e-9, len(seg) / 252.0)
    tot_seg = (seg[-1] / seg[0] - 1) * 100 if seg else 0.0
    cagr_seg = ((seg[-1] / seg[0]) ** (1 / yrs) - 1) * 100 if len(seg) > 20 and seg[0] > 0 else None
    peak2 = seg[0]
    mdd2 = 0.0
    for v in seg:
        peak2 = max(peak2, v)
        mdd2 = min(mdd2, (v / peak2 - 1) * 100)
    rets = [seg[i] / seg[i - 1] - 1 for i in range(1, len(seg)) if seg[i - 1] > 0]
    sharpe2 = (st.mean(rets) / st.pstdev(rets) * (252 ** 0.5)) if len(rets) > 5 and st.pstdev(rets) > 0 else None
    cagr = ((eq[-1]) ** (1 / yrs) - 1) * 100 if yrs > 0 and eq[-1] > 0 else None
    sharpe = (st.mean(rets) / st.pstdev(rets) * (252 ** 0.5)) if len(rets) > 5 and st.pstdev(rets) > 0 else None
    wins = [t["ret"] for t in trades if t["ret"] > 0]
    losses = [t["ret"] for t in trades if t["ret"] <= 0]
    out = {
        "rule": "눌림목+외인5일순매수+시총1천억↑" if a.minf >= 0 else "눌림목만(수급필터없음)",
        "params": vars(a),
        "span": [lo, hi], "days": len(seg),
        "total_pct": tot_seg, "cagr_pct": cagr_seg, "mdd_pct": mdd2, "sharpe": sharpe2,
        "trades": len(trades), "win_rate": len(wins) / max(1, len(trades)),
        "avg_win": st.mean(wins) if wins else None, "avg_loss": st.mean(losses) if losses else None,
        "best": max((t["ret"] for t in trades), default=None),
        "worst": min((t["ret"] for t in trades), default=None),
        "curve": curve[::5],
    }
    json.dump(out, open("research/kr_alpha_portfolio.json", "w"), ensure_ascii=False, default=str, indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "curve"}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
