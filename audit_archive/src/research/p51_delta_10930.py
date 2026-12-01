import csv
import json
from collections import defaultdict
from pathlib import Path

# 1) Reproduce 49th (-13.464%) vs 50th (-16.924%) on identical S1 LightGBM v16 ledger
p48 = json.loads(Path("research/.p48_shadow/p48_track_b_20261121.json").read_text(encoding="utf-8"))
s1_trades = p48["s1_trades"]["lightgbm|v16"]

def sim_3slot_p49_style(trades, extra_cost_pct, priority="fifo"):
    # Group by entry_ts (or sequential) with 3 slots, 1/3 equity per slot (as p49/p50 did)
    if priority == "fifo":
        ordered = sorted(trades, key=lambda t: (t["entry_ts"], t.get("symbol", "")))
    else:
        # priority by spread ASC (tier_spread_pct), liquidity/score DESC
        ordered = sorted(trades, key=lambda t: (t["entry_ts"], t.get("spread_pct", 0.3717), -t.get("score", 0.0), t.get("symbol", "")))
    eq = 100.0
    peak = 100.0
    mdd = 0.0
    open_pos = []  # list of (exit_ts, pnl_pct)
    taken = 0
    skipped = 0
    for tr in ordered:
        ets = tr["entry_ts"]
        # close matured
        still = []
        for xts, xpnl in open_pos:
            if xts <= ets:
                eq *= (1.0 + (xpnl / 100.0) / 3.0)
                if eq > peak:
                    peak = eq
                dd = (eq / peak - 1.0) * 100.0
                if dd < mdd:
                    mdd = dd
            else:
                still.append((xts, xpnl))
        open_pos = still
        if len(open_pos) >= 3:
            skipped += 1
            continue
        taken += 1
        net = float(tr["net_pct"]) - extra_cost_pct
        open_pos.append((tr["exit_ts"], net))
    # close remaining
    for _, xpnl in sorted(open_pos, key=lambda x: x[0]):
        eq *= (1.0 + (xpnl / 100.0) / 3.0)
        if eq > peak:
            peak = eq
        dd = (eq / peak - 1.0) * 100.0
        if dd < mdd:
            mdd = dd
    return {"final_equity_pct": round(eq - 100.0, 3), "mdd_pct": round(mdd, 3), "taken": taken, "skipped": skipped}

res_49 = sim_3slot_p49_style(s1_trades, 0.3717472118959009, "fifo")
res_50 = sim_3slot_p49_style(s1_trades, 0.4, "fifo")

# 2) Priority comparison on cost_per_trade_p51.csv (1x spread, LightGBM v16)
rows = []
with open("research/.p51_shadow/cost_per_trade_p51.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        if r.get("cell") == "lightgbm|v16":
            rows.append({
                "entry_ts": int(float(r["entry_ts"])),
                "exit_ts": int(float(r["exit_ts"])),
                "symbol": r["symbol"],
                "net_pct": float(r["c_1x_net_pct"]),
                "spread_pct": float(r["tier_spread_pct"]),
                "score": float(r.get("score", 0.0) or 0.0),
            })

res_fifo = sim_3slot_p49_style(rows, 0.0, "fifo")
res_prio = sim_3slot_p49_style(rows, 0.0, "spread_score")

out = {
    "repro_49_vs_50": {
        "n_trades": len(s1_trades),
        "p49_conservative_extra_0_371747": res_49,
        "p50_one_spread_extra_0_40": res_50,
        "diff_equity_pct_p": round(res_50["final_equity_pct"] - res_49["final_equity_pct"], 3),
        "reason": "동일 원장(367체결/106만석스킵)에서 49차는 실측 중앙 스프레드 0.371747%, 50차는 반올림 0.4000%를 적용한 차이(건당 0.02825%p × 367건)."
    },
    "slot_priority_comparison_v16": {
        "fifo": res_fifo,
        "spread_score_priority": res_prio,
    }
}
Path("research/.p51_shadow/delta_10930_p51.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False, indent=2))
