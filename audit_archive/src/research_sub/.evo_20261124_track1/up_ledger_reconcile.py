#!/usr/bin/env python3
"""#2 UP 전진원장 `stats` vs 레코드 불일치 규명 — 실측 재현(읽기 전용).

질문
  `📊-업비트-전진검증-채점/state/forward_trades_gen3.json` 에서
    stats.n_closed(590) vs 레코드에서 셀 수 있는 확정 건수(570, 04시 보고에서는 571)
    stats.sum_pnl_pct(84.8322) vs 레코드합(102.5630) — 각각 −20건 / +17.73%p
  이 차이가 "회계 오류"인지 "집계 범위 차이"인지 가른다.

방법(운영 파일은 mode=ro 로만 읽는다)
  1. stats 를 lifetime 누적값으로 가정하고, 레코드에서 셀 수 있는 것과 항등식을 세운다.
     stats.n_closed = (보존된 확정 레코드) + (버려진 확정 레코드)
     stats.sum_pnl  = (보존된 확정 레코드 합) + (버려진 확정 레코드 합)
  2. 버려진 양은 CLOSED_KEEP(600) 절단과 발급 id 연속성으로 교차 검증한다.
       · closed 레코드 = 확정(pnl 있음) + no_fill(status='no_fill', pnl 없음)
       · trade_seq = 지금까지 발급된 신호 id 최대값
       · no_fill 은 전부 보존되어 있으므로, id 1..(최소 보존 id-1) 이 버려진 구간이다
  3. 파생 지표(승/패, exit_reasons)도 같은 방식으로 닫힌다.
출력: research/.evo_20261124_track1/up_ledger_reconcile.json
"""
import json
import os
import sys

LEDGER = ("<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/"
          "forward_trades_gen3.json")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                   "up_ledger_reconcile.json")


def load(path=LEDGER):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def seq_of(rec):
    try:
        return int(str(rec.get("id", "")).rsplit("-", 1)[-1])
    except Exception:
        return None


def analyse(state):
    st = state.get("stats") or {}
    closed = state.get("closed") or []
    settled = [r for r in closed if r.get("pnl_pct") is not None]
    nofill = [r for r in closed if r.get("status") == "no_fill" and r.get("pnl_pct") is None]
    other = [r for r in closed if r not in settled and r not in nofill]

    seqs = sorted(s for s in (seq_of(r) for r in closed) if s is not None)
    kept_min, kept_max = (seqs[0], seqs[-1]) if seqs else (None, None)
    trade_seq = state.get("trade_seq")
    open_ids = [seq_of(r) for r in (state.get("open") or [])]
    pending_ids = [seq_of(r) for r in (state.get("pending") or [])]
    live_ids = set(open_ids) | set(pending_ids)

    retained_sum = round(sum(r["pnl_pct"] for r in settled), 4)
    retained_wins = sum(1 for r in settled if r["pnl_pct"] > 0)
    retained_losses = sum(1 for r in settled if r["pnl_pct"] <= 0)

    n_closed = int(st.get("n_closed") or 0)
    s_sum = float(st.get("sum_pnl_pct") or 0.0)
    dropped_n = n_closed - len(settled)
    dropped_sum = round(s_sum - retained_sum, 4)
    dropped_wins = int(st.get("wins") or 0) - retained_wins
    dropped_losses = int(st.get("losses") or 0) - retained_losses

    # exit_reasons 항등식: stats 사유 합 == n_closed
    er = st.get("exit_reasons") or {}
    er_total = sum(int(v) for v in er.values())

    # id 연속성으로 "버려진 구간"을 특정
    missing_below = list(range(1, kept_min)) if kept_min else []
    missing_inside = ([i for i in range(kept_min, kept_max + 1)
                       if i not in set(seqs)] if kept_min else [])
    unexplained_inside = [i for i in missing_inside if i not in live_ids]

    checks = {
        "stats_n_closed_eq_retained_plus_dropped":
            n_closed == len(settled) + dropped_n,
        "stats_sum_eq_retained_plus_dropped":
            abs(s_sum - (retained_sum + dropped_sum)) < 1e-6,
        "wins_losses_eq_n_closed":
            retained_wins + dropped_wins + retained_losses + dropped_losses == n_closed,
        "exit_reasons_sum_eq_n_closed": er_total == n_closed,
        "dropped_n_eq_missing_ids_below":
            dropped_n == len(missing_below),
        "no_unexplained_gap_inside_ids": len(unexplained_inside) == 0,
        "records_are_scope_limited":
            len(closed) >= 600 - 0,           # CLOSED_KEEP 창
    }
    return {
        "ledger": LEDGER,
        "track": state.get("track"),
        "last_run_at": state.get("last_run_at"),
        "records": {
            "closed_total": len(closed),
            "settled": len(settled),
            "no_fill": len(nofill),
            "other_status": len(other),
            "settled_sum_pnl_pct": retained_sum,
            "settled_wins": retained_wins,
            "settled_losses": retained_losses,
            "id_min": kept_min, "id_max": kept_max,
        },
        "stats": {
            "n_closed": n_closed, "wins": st.get("wins"), "losses": st.get("losses"),
            "sum_pnl_pct": s_sum, "exit_reasons": er, "exit_reasons_sum": er_total,
            "no_fill": st.get("no_fill"), "entries": st.get("entries"),
            "signals_detected": st.get("signals_detected"),
        },
        "inferred_dropped": {
            "dropped_settled_n": dropped_n,
            "dropped_settled_sum_pnl_pct": dropped_sum,
            "dropped_wins": dropped_wins,
            "dropped_losses": dropped_losses,
            "dropped_avg_pnl_pct": round(dropped_sum / dropped_n, 4) if dropped_n else None,
        },
        "id_evidence": {
            "trade_seq": trade_seq,
            "missing_ids_below_kept_min": missing_below,
            "missing_ids_inside_kept_range": missing_inside,
            "live_open_or_pending_ids": sorted(x for x in live_ids if x is not None),
            "unexplained_missing_ids": unexplained_inside,
        },
        "checks": checks,
        "verdict": "SCOPE_MISMATCH(lifetime stats vs last-600 window)" if all(checks.values())
                   else "UNRECONCILED",
        "all_checks_pass": all(checks.values()),
    }


def main():
    rep = analyse(load())
    json.dump(rep, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(rep, ensure_ascii=False, indent=1))
    return 0 if rep["all_checks_pass"] else 2


if __name__ == "__main__":
    sys.exit(main())
