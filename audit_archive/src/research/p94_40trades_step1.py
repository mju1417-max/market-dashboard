#!/usr/bin/env python3
"""94차 ① 추가 40건 1건 단위 원장 대조 + 비용·손익비 해부 (읽기 전용)."""
import json
import math
import random
import sys
from collections import Counter, defaultdict

import p94_40trades_common as C

random.seed(20261127)


def stats(rows):
    p = [r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"] for r in rows]
    w = [x for x in p if x > 0]
    l = [x for x in p if x <= 0]
    s = sum(p)
    n = len(p)
    out = {
        "n": n, "wins": len(w), "losses": len(l),
        "win_rate_pct": round(100.0 * len(w) / n, 2) if n else None,
        "sum_pnl_pct": round(s, 4),
        "avg_pnl_pct": round(s / n, 5) if n else None,
        "avg_win_pct": round(sum(w) / len(w), 4) if w else None,
        "avg_loss_pct": round(sum(l) / len(l), 4) if l else None,
        "payoff_ratio": round((sum(w) / len(w)) / abs(sum(l) / len(l)), 4) if w and l else None,
        "gross_profit": round(sum(w), 3), "gross_loss": round(sum(l), 3),
        "profit_factor": round(sum(w) / abs(sum(l)), 4) if l and sum(l) != 0 else None,
        "max_win": round(max(p), 3) if p else None,
        "max_loss": round(min(p), 3) if p else None,
    }
    # 기대값 항등식 검증: 승률*평균이익 + (1-승률)*평균손실
    if w and l:
        out["expectancy_check"] = round(len(w) / n * out["avg_win_pct"] + len(l) / n * out["avg_loss_pct"], 4)
    return out


def topk_exclusion(rows, ks=(1, 3, 5)):
    p = sorted(((r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"]) for r in rows), reverse=True)
    s = sum(p)
    n = len(p)
    out = {}
    for k in ks:
        rest = p[k:]
        out[f"ex_top{k}_sum"] = round(sum(rest), 4)
        out[f"ex_top{k}_avg"] = round(sum(rest) / len(rest), 5)
        out[f"ex_top{k}_n"] = len(rest)
    # 하위 제외(최악 손실 제외)도 같이
    for k in ks:
        rest = p[:-k]
        out[f"ex_bottom{k}_avg"] = round(sum(rest) / len(rest), 5)
    out["total_sum"] = round(s, 4)
    out["avg"] = round(s / n, 5)
    return out


def bootstrap_ci(vals, iters=20000, alpha=0.05):
    n = len(vals)
    means = []
    for _ in range(iters):
        means.append(sum(vals[random.randrange(n)] for _ in range(n)) / n)
    means.sort()
    lo = means[int(iters * alpha / 2)]
    hi = means[int(iters * (1 - alpha / 2))]
    return round(lo, 4), round(hi, 4)


def main():
    L = C.load_up_ledger()
    base = C.cohort(L["closed"], None, C.CUT_PREV)
    new = C.cohort(L["closed"], C.CUT_PREV, C.CUT_AUDIT)

    # ---- 1. 1건 단위 표
    detail = []
    for r in new:
        g = C.gross_pnl(r)
        nf = C.net_from_prices(r)
        detail.append({
            "id": r["id"], "track": r.get("track"), "symbol": r["symbol"],
            "signal_bar_ts": r.get("signal_bar_ts"), "decision_at": r.get("decision_at"),
            "entry_ts": r.get("entry_ts"), "exit_ts": r.get("exit_ts"), "settled_at": r.get("settled_at"),
            "entry_price": r.get("entry_price"), "exit_price": r.get("exit_price"),
            "net_entry_price": r.get("net_entry_price"),
            "roundtrip_cost_pct": r.get("roundtrip_cost_pct"),
            "gross_pnl_pct": round(g, 4) if g is not None else None,
            "net_pnl_pct": r["pnl_pct"],
            "cost_drag_pct": round(g - r["pnl_pct"], 4) if g is not None else None,
            "net_recomputed_pct": round(nf, 4) if nf is not None else None,
            "exit_reason": r.get("exit_reason"),
            "hold_min": round((r.get("hold_sec") or 0) / 60.0, 1),
            "mfe_pct": r.get("mfe_pct"), "mae_pct": r.get("mae_pct"),
            "mfe_giveback_pct": round((r.get("mfe_pct") or 0) - r["pnl_pct"], 4),
            "entry_delay_sec": r.get("entry_delay_sec"),
            "entry_after_decision_sec": r.get("entry_after_decision_sec"),
            "recv_lag_sec": r.get("recv_lag_sec"),
            "ledger_label": r.get("ledger_label"),
        })

    # ---- 2. 비용 차감 검증
    gen3 = [d for d in detail if d["track"] == "UPBIT_GEN3"]
    zvol = [d for d in detail if d["track"] == "UP_ZVOL_GATE"]
    cost_check = {
        "gen3_n": len(gen3), "gen3_declared_cost_pct": sorted({round(d["roundtrip_cost_pct"], 4) for d in gen3}),
        "zvol_n": len(zvol), "zvol_declared_cost_pct": sorted({round(d["roundtrip_cost_pct"], 4) for d in zvol}),
        "gen3_mean_cost_drag": round(sum(d["cost_drag_pct"] for d in gen3) / len(gen3), 4),
        "zvol_mean_cost_drag": round(sum(d["cost_drag_pct"] for d in zvol) / len(zvol), 4),
        "max_abs_recompute_diff": round(max(abs(d["net_recomputed_pct"] - d["net_pnl_pct"]) for d in detail), 4),
        "rows_with_diff_gt_0p01": [d["id"] for d in detail if abs(d["net_recomputed_pct"] - d["net_pnl_pct"]) > 0.01],
    }

    # ---- 3. 전체·트랙·청산사유 통계
    by_track = {t: stats([d for d in detail if d["track"] == t]) for t in {d["track"] for d in detail}}
    by_reason = {k: stats([d for d in detail if d["exit_reason"] == k]) for k in {d["exit_reason"] for d in detail}}
    allstats = stats(detail)

    # ---- 4. 상위 제외 민감도
    sens = topk_exclusion(detail)
    sens_gen3 = topk_exclusion(gen3)
    sens_zvol = topk_exclusion(zvol)

    # ---- 5. 부트스트랩 CI (40건 평균)
    ci = bootstrap_ci([d["net_pnl_pct"] for d in detail])
    ci_gen3 = bootstrap_ci([d["net_pnl_pct"] for d in gen3])

    # ---- 6. 대조: 기존 1,473
    base_stats = stats(base)
    base_sens = topk_exclusion(base)
    base_ci = bootstrap_ci([r["pnl_pct"] for r in base], iters=4000)

    # ---- 7. MFE/MAE 회수율
    def mfe_block(rows):
        with_mfe = [r for r in rows if r.get("mfe_pct") is not None]
        if not with_mfe:
            return None
        return {
            "n": len(with_mfe),
            "mean_mfe_pct": round(sum(r["mfe_pct"] for r in with_mfe) / len(with_mfe), 3),
            "mean_mae_pct": round(sum(r["mae_pct"] for r in with_mfe) / len(with_mfe), 3),
            "mfe_ge_1pct_n": sum(1 for r in with_mfe if r["mfe_pct"] >= 1.0),
            "mfe_ge_2pct_n": sum(1 for r in with_mfe if r["mfe_pct"] >= 2.0),
            "mean_giveback_on_wins": round(
                sum(r["mfe_pct"] - (r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"]) for r in with_mfe if (r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"]) > 0) /
                max(1, sum(1 for r in with_mfe if (r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"]) > 0)), 3),
            "mean_giveback_all": round(sum(r["mfe_pct"] - (r["pnl_pct"] if "pnl_pct" in r else r["net_pnl_pct"]) for r in with_mfe) / len(with_mfe), 3),
        }

    out = {
        "cut_prev": C.CUT_PREV, "cut_audit": C.CUT_AUDIT,
        "ledger_unique": len(L["rows"]), "ledger_closed": len(L["closed"]),
        "base_stats": base_stats, "base_sens": base_sens, "base_ci95": base_ci,
        "new_stats": allstats, "new_by_track": by_track, "new_by_reason": by_reason,
        "new_sens": sens, "new_sens_gen3": sens_gen3, "new_sens_zvol": sens_zvol,
        "new_ci95": ci, "new_gen3_ci95": ci_gen3,
        "cost_check": cost_check,
        "mfe_new": mfe_block(detail), "mfe_base": mfe_block(base),
        "detail": detail,
    }
    with open("p94_step1.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in out.items() if k not in ("detail",)}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
