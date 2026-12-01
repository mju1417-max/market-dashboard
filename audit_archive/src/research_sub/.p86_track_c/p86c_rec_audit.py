#!/usr/bin/env python3
"""86차 트랙C — 추천 판단 시점 기록 감사 + 4트랙 성과 분리 + 제85차 E 등록 상태.

읽기 전용. 산출물 research/.p86_track_c/artifacts/rec_audit.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import statistics
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
W = f"{ROOT}/research/.p86_track_c"
ART = f"{W}/artifacts"
os.makedirs(ART, exist_ok=True)
CUT_0400 = int(datetime(2026, 11, 26, 4, 0, tzinfo=KST).timestamp())
CUT_0400_BATCH = CUT_0400 + 120   # 04:00 정산 배치(04:00:40) 포함 경계
CUT_0400_PREV = int(datetime(2026, 11, 25, 4, 0, tzinfo=KST).timestamp())

REC_DB = f"{ROOT}/scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db"
P78 = f"{ROOT}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
PROS = f"{ROOT}/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db"
TG = f"{ROOT}/scheduled-actions/🔬-up-시간대-shadow-전진/state/time_gate_shadow.db"
LED = {
    "GEN3": f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
    "ZVOL": f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_zvol.json",
    "GEN16": f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
    "WAVE": f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json",
    "KR_S16": f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json",
    "KR_VCP": f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json",
}
ARCH = f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.row_factory = sqlite3.Row
    return c


def mean(xs):
    xs = [x for x in xs if isinstance(x, (int, float))]
    return round(sum(xs) / len(xs), 4) if xs else None


def ci95(xs):
    xs = [x for x in xs if isinstance(x, (int, float))]
    if len(xs) < 3:
        return None
    m = sum(xs) / len(xs)
    sd = statistics.stdev(xs)
    se = sd / len(xs) ** 0.5
    return [round(m - 1.96 * se, 4), round(m + 1.96 * se, 4)]


# ─────────────────────────────────────────── 1. 판단 시점 필드 감사
def field_audit():
    out = {}
    # (a) 추천 원장(rec_live): rec_state/rec_item 에 실제로 남은 값
    c = ro(REC_DB)
    cols_item = [r[1] for r in c.execute("pragma table_info(rec_item)")]
    cols_state = [r[1] for r in c.execute("pragma table_info(rec_state)")]
    out["rec_ledger_columns"] = {"rec_item": cols_item, "rec_state": cols_state}
    per_strategy = {}
    for r in c.execute("select strategy, count(*) n from rec_state group by strategy"):
        per_strategy[r["strategy"]] = {"n": r["n"]}
    for strat in per_strategy:
        def frac(expr):
            return c.execute(f"select sum(case when {expr} then 1 else 0 end), count(*) "
                             f"from rec_state where strategy=?", (strat,)).fetchone()[:]
        non_null = lambda col: frac(f"{col} is not null")
        per_strategy[strat].update({
            "target_pct": non_null("target_pct"),
            "exp_return_pct": non_null("exp_return_pct"),
            "first_received_ts": non_null("first_received_ts"),
            "decision_ts": non_null("decision_ts"),
            "version": non_null("version"),
            "zone_low": non_null("zone_low"),
            "recv_lag_sec": non_null("recv_lag_sec"),
        })
        # 목표 도달 확률 필드는 rec_item 키로만 존재
        for k in ("p_up_3", "p_up_5", "eta_sec", "pred_prob", "exp_return_pct", "err_rise_pct"):
            row = c.execute("select value, text_value, unit from rec_item where item_key=? "
                            "and rec_id in (select rec_id from rec_state where strategy=?) limit 1",
                            (k, strat)).fetchone()
            per_strategy[strat][k] = dict(row) if row else None
    out["by_strategy"] = per_strategy
    out["item_keys_present"] = [r[0] for r in c.execute("select distinct item_key from rec_item order by 1")]
    # outcome 연결
    out["outcome"] = {
        "rows": c.execute("select count(*) from outcome").fetchone()[0],
        "pred_prob_nonnull": c.execute("select count(*) from outcome where pred_prob is not null").fetchone()[0],
        "target_hit_nonnull": c.execute("select count(*) from outcome where target_hit is not null").fetchone()[0],
        "stop_hit_nonnull": c.execute("select count(*) from outcome where stop_hit is not null").fetchone()[0],
        "realized_pct_nonnull": c.execute("select count(*) from outcome where realized_pct is not null").fetchone()[0],
        "mfe_nonnull": c.execute("select count(*) from outcome where mfe_pct is not null").fetchone()[0],
        "settle_basis": dict(c.execute("select settle_basis, count(*) from outcome group by 1").fetchall()),
    }
    # 발송 잠금·발송 0 증거
    out["send_zero_evidence"] = {
        "outbox": c.execute("select count(*) from outbox").fetchone()[0],
        "message_link": c.execute("select count(*) from message_link").fetchone()[0],
        "delivery_attempt": c.execute("select count(*) from delivery_attempt").fetchone()[0],
        "delivery_state": c.execute("select count(*) from delivery_state").fetchone()[0],
        "alert": c.execute("select count(*) from alert").fetchone()[0],
        "outbox_states": dict(c.execute("select state, count(*) from outbox group by 1").fetchall()),
        "send_note_rounds": c.execute("select count(*) from scheduled_round where status='OK'").fetchone()[0],
    }
    out["gate_files"] = {}
    for p in (f"{ROOT}/research/.p84_track_b/rec_send_gate.json",
              f"{ROOT}/research/.p84_track_b/rec_approved_versions.json"):
        try:
            out["gate_files"][os.path.basename(p)] = json.load(open(p))
        except Exception as e:
            out["gate_files"][os.path.basename(p)] = {"error": str(e)}
    c.close()

    # (b) 사전등록 Shadow 대장(prospective)의 판단 시점 필드
    c = ro(PROS)
    cols = [r[1] for r in c.execute("pragma table_info(ledger)")]
    n = c.execute("select count(*) from ledger").fetchone()[0]
    present = {}
    for k in ("predicted_probability", "prediction_target", "prediction_horizon", "predicted_return",
              "entry_price", "first_received_at", "model_version", "net_return", "decision_lag_s"):
        present[k] = c.execute(f"select count(*) from ledger where {k} is not null").fetchone()[0]
    lags = [r["decision_lag_s"] for r in c.execute("select decision_lag_s from ledger")]
    actual_lags = []
    for r in c.execute("select decision_at, first_received_at from ledger"):
        if r["decision_at"] and r["first_received_at"]:
            actual_lags.append((datetime.fromisoformat(r["decision_at"])
                                - datetime.fromisoformat(r["first_received_at"])).total_seconds())
    out["prospective_shadow_fields"] = {"rows": n, "present": present, "columns": cols,
                                       "decision_lag_recorded": sorted(set(lags)),
                                       "decision_lag_recomputed": sorted(set(round(x, 1) for x in actual_lags))}
    c.close()

    # (c) P78 Shadow 판단 시점 필드
    c = ro(P78)
    cols = [r[1] for r in c.execute("pragma table_info(signals)")]
    n = c.execute("select count(*) from signals").fetchone()[0]
    present = {k: c.execute(f"select count(*) from signals where {k} is not null").fetchone()[0]
               for k in ("bar_start_ts", "bar_confirm_ts", "first_received_ts", "calc_done_ts", "decision_ts",
                         "entry_plan_ts", "sim_entry_ts", "entry_px", "signal_close", "entry_delay_sec",
                         "tp_px", "sl_px", "expire_ts", "gate", "sta" if "sta" in cols else "status")}
    out["p78_shadow_fields"] = {"rows": n, "present": present, "columns": cols}
    c.close()
    return out


# ─────────────────────────────────────────── 2. 4트랙 성과 분리
def track_a_replay():
    c = ro(REC_DB)
    o = {}
    o["recommendations_total"] = c.execute("select count(*) from recommendation").fetchone()[0]
    o["by_provenance"] = dict(c.execute("select data_provenance, count(*) from recommendation "
                                        "group by 1").fetchall())
    o["by_tier"] = dict(c.execute("select tier, count(*) from recommendation group by 1").fetchall())
    o["tier_x_provenance"] = [dict(r) for r in c.execute(
        "select data_provenance, tier, count(*) n from recommendation group by 1,2 order by 1,2")]
    d = [dict(r) for r in c.execute(
        "select provenance, settle_basis, count(*) n, avg(judged_pnl_pct) m, avg(actual_max_pct) am,"
        " sum(case when surge_5pct=1 then 1 else 0 end) surge, sum(unfilled) unfilled, sum(expired) expired"
        " from dual_time_eval group by 1,2")]
    o["dual_time_eval"] = d
    o["failure_class"] = [dict(r) for r in c.execute(
        "select class_code, is_backfill, count(*) n from failure_class group by 1,2")]
    o["outcome"] = dict(c.execute("select count(*), sum(win), avg(realized_pct), avg(mfe_pct) from outcome").fetchone())
    c.close()
    return o


def track_b_shadow():
    o = {}
    # P78
    c = ro(P78)
    rows = [dict(r) for r in c.execute(
        "select e.sig_id, s.version, s.market, s.symbol, e.reason, e.net_after_cost, e.hold_min, e.settled_at,"
        " s.decision_ts, s.first_received_ts, s.entry_delay_sec, s.tp_px, s.sl_px, s.expire_ts"
        " from exits e join signals s on s.sig_id=e.sig_id order by e.settled_at")]
    settled = [datetime.fromisoformat(r["settled_at"]).replace(tzinfo=KST).timestamp() for r in rows]
    win24 = [r for r, t in zip(rows, settled) if CUT_0400_PREV <= t < CUT_0400_BATCH]
    win24_strict = [r for r, t in zip(rows, settled) if CUT_0400_PREV <= t < CUT_0400]
    def agg(rs):
        xs = [r["net_after_cost"] for r in rs if r["net_after_cost"] is not None]
        return {"n": len(rs), "mean": mean(xs), "sum": round(sum(xs), 4) if xs else None, "ci95": ci95(xs),
                "by_reason": {k: sum(1 for r in rs if r["reason"] == k) for k in
                              sorted({r["reason"] for r in rs})},
                "by_market": {k: {"n": sum(1 for r in rs if r["market"] == k),
                                  "mean": mean([r["net_after_cost"] for r in rs if r["market"] == k])}
                              for k in sorted({r["market"] for r in rs})}}
    o["p78"] = {"signals": c.execute("select count(*) from signals").fetchone()[0],
                "exits_all": agg(rows), "window_1125_0400_to_1126_0400": agg(win24),
                "window_strict_0400": agg(win24_strict),
                "window_definition": "11-25 04:00 ≤ settled_at < 11-26 04:02 (04:00 정산 배치 04:00:40 포함)",
                "window_ids": [{"sig_id": r["sig_id"], "market": r["market"], "symbol": r["symbol"],
                                "reason": r["reason"], "net": r["net_after_cost"], "settled_at": r["settled_at"]}
                               for r in win24]}
    c.close()
    # 사전등록 P1/P2
    c = ro(PROS)
    led = [dict(r) for r in c.execute(
        "select ledger_id, event_id, strategy_id, symbol, decision_at, first_received_at, net_return,"
        " realized_return, fees, spread_cost, slippage, exit_reason, prediction_target, prediction_horizon,"
        " decision_lag_s from ledger order by ledger_id")]
    by_ev = {}
    for r in led:
        by_ev.setdefault(r["event_id"], r)
    xs = [r["net_return"] for r in led if r["net_return"] is not None]
    ux = [r["net_return"] for r in by_ev.values() if r["net_return"] is not None]
    o["prospective_p1p2"] = {
        "n_orders": len(led), "n_events": len(by_ev),
        "mean_order": mean(xs), "sum_order": round(sum(xs), 4), "ci95_order": ci95(xs),
        "mean_event": mean(ux), "sum_event": round(sum(ux), 4), "ci95_event": ci95(ux),
        "wins": sum(1 for x in xs if x > 0), "losses": sum(1 for x in xs if x <= 0),
        "by_strategy": {s: {"n": sum(1 for r in led if r["strategy_id"] == s),
                            "mean": mean([r["net_return"] for r in led if r["strategy_id"] == s])}
                        for s in sorted({r["strategy_id"] for r in led})},
        "rows": led,
        "provenance": "prospective_shadow (사전등록 이후 실시간 신호만)",
    }
    o["prospective_rejections"] = c.execute("select count(*) from rejections").fetchone()[0]
    c.close()
    # UP 시간대 Shadow
    c = ro(TG)
    orders = [dict(r) for r in c.execute("select * from orders order by created_at")]
    closed = [r for r in orders if r["state"] == "CLOSED"]
    arms = {}
    for arm in ("A", "B"):
        xs = [r["net"] for r in closed if r["arm"] == arm]
        arms[arm] = {"n": len(xs), "mean": mean(xs), "sum": round(sum(xs), 4), "ci95": ci95(xs)}
    o["time_gate_shadow"] = {
        "orders": len(orders), "closed": len(closed), "open": sum(1 for r in orders if r["state"] == "OPEN"),
        "skip_slot": sum(1 for r in orders if r["state"] == "SKIP_SLOT"),
        "arms": arms,
        "prereg_closed": sum(1 for r in closed if r["pre_reg"] == 1),
        "blocks": c.execute("select count(*) from blocks").fetchone()[0],
        "blocks_measured": c.execute("select count(*) from blocks where cf_net is not null").fetchone()[0],
        "block_mean_cf_net": mean([r["cf_net"] for r in c.execute("select cf_net from blocks")]),
        "signals": c.execute("select count(*) from signals").fetchone()[0],
    }
    c.close()
    return o


def track_c_mock():
    o = {}
    for name, path in LED.items():
        d = json.load(open(path))
        closed = d.get("closed") or []
        xs = [r.get("pnl_pct") for r in closed]
        recent = [r for r in closed if r.get("settled_at") and
                  CUT_0400_PREV <= datetime.fromisoformat(r["settled_at"].replace("Z", "+09:00")).timestamp() < CUT_0400] \
            if all(r.get("settled_at") for r in closed[:1]) else []
        o[name] = {"closed": len(closed), "open": len(d.get("open") or []), "pending": len(d.get("pending") or []),
                   "signals": d.get("signals"), "mean_pnl": mean(xs),
                   "sum_pnl": round(sum(x for x in xs if isinstance(x, (int, float))), 4),
                   "ci95": ci95(xs), "wins": sum(1 for x in xs if isinstance(x, (int, float)) and x > 0),
                   "last_run_at": d.get("last_run_at"), "stats": d.get("stats")}
        if name == "GEN3":
            o[name]["recent_24h"] = {"n": len(recent), "mean": mean([r["pnl_pct"] for r in recent]),
                                     "sum": round(sum(r["pnl_pct"] for r in recent), 4) if recent else None}
    # GEN3 archive(닫힌 거래 누적)
    arch = []
    if os.path.exists(ARCH):
        for line in open(ARCH, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            try:
                arch.append(json.loads(line))
            except Exception:
                pass
    if arch:
        o["GEN3_archive"] = {"n": len(arch), "mean_pnl": mean([r.get("pnl_pct") for r in arch]),
                             "sum_pnl": round(sum(r["pnl_pct"] for r in arch if isinstance(r.get("pnl_pct"), (int, float))), 4),
                             "frame": list(arch[0].keys())[:12]}
    # 모의투자 포트폴리오
    try:
        pf = json.load(open(f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/portfolio.json"))
        o["portfolio"] = {k: pf[k] for k in list(pf)[:12]} if isinstance(pf, dict) else {"type": type(pf).__name__}
    except Exception as e:
        o["portfolio"] = {"error": str(e)}
    return o


def track_d_live_send():
    c = ro(REC_DB)
    rounds = [dict(r) for r in c.execute(
        "select * from scheduled_round order by round_id desc limit 3")]
    notes = c.execute("select status, count(*) from scheduled_round group by 1").fetchall()
    c.close()
    gate = json.load(open(f"{ROOT}/research/.p84_track_b/rec_send_gate.json"))
    appr = json.load(open(f"{ROOT}/research/.p84_track_b/rec_approved_versions.json"))
    meta = json.load(open(f"{ROOT}/scheduled-actions/🚀-실시간-추천-발송-연결/meta.json"))
    c2 = ro(REC_DB)
    # 액션 회차 로그
    rounds_jsonl = f"{ROOT}/scheduled-actions/🚀-실시간-추천-발송-연결/state/scheduled_rounds.jsonl"
    n_rounds = sum(1 for _ in open(rounds_jsonl))
    first = json.loads(open(rounds_jsonl).readline())
    last = None
    for line in open(rounds_jsonl):
        last = line
    last = json.loads(last)
    started = datetime.fromisoformat(first["at"]).replace(tzinfo=KST)
    return {"gate": gate, "approved": appr, "meta": meta, "rounds_logged": n_rounds,
            "first_round_at": first["at"], "last_round_at": last["at"],
            "first_round_trigger": first.get("trigger"), "last_round_status": last.get("status"),
            "status_histogram": dict(notes),
            "rounds_sent_sum": c2.execute("select sum(n_sent) from scheduled_round").fetchone()[0],
            "rounds_eligible_sum": c2.execute("select sum(n_eligible) from scheduled_round").fetchone()[0],
            "recent_rounds": rounds,
            "sent_total": sum(r.get("n_sent") or 0 for r in [last]),
            "minutes_since_registration": round((datetime.now(KST) - datetime.fromisoformat(
                meta["registered_at"].replace("Z", "+00:00"))).total_seconds() / 60, 1),
            "registered_at_utc": meta["registered_at"],
            "next_run_at_utc": meta["next_run_at"]}


def main():
    out = {"kind": "p86_track_c_rec_audit", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "cutoffs": {"this_0400": CUT_0400, "prev_0400": CUT_0400_PREV}}
    out["field_audit"] = field_audit()
    out["track_a_replay"] = track_a_replay()
    out["track_b_shadow"] = track_b_shadow()
    out["track_c_mock"] = track_c_mock()
    out["track_d_live_send"] = track_d_live_send()
    p = f"{ART}/rec_audit.json"
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    print("→", p)
    print("A replay:", out["track_a_replay"]["by_provenance"], out["track_a_replay"]["by_tier"])
    print("B p78 win24:", out["track_b_shadow"]["p78"]["window_1125_0400_to_1126_0400"]["n"],
          out["track_b_shadow"]["p78"]["window_1125_0400_to_1126_0400"]["mean"])
    print("B p1p2:", {k: v for k, v in out["track_b_shadow"]["prospective_p1p2"].items() if k != "rows"})
    print("B tg:", out["track_b_shadow"]["time_gate_shadow"]["arms"])
    print("C:", {k: (v.get("closed"), v.get("mean_pnl")) for k, v in out["track_c_mock"].items() if isinstance(v, dict)})
    print("D:", {k: out["track_d_live_send"][k] for k in ("rounds_logged", "first_round_at", "last_round_at", "status_histogram")})


if __name__ == "__main__":
    main()
