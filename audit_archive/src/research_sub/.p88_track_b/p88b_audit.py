#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B — 2항: 13:49 감사 · GEN3 ID 인과성 검증 (읽기 전용).

무엇을 하는가
  1) public GitHub(market-dashboard) 두 커밋의 `data/status.json` 차분으로 GPT가 보고한
     "22건·8승·−16.466%p"(13:49 감사)와 "11:30:21→13:45:02 · 22건·5승·−27.329%p"를 재구성한다.
  2) 그 창에 해당하는 내부 원장 거래 ID를 확정하고, 수신→판단→진입→만기→청산가의
     인과성을 원장 + 1분봉으로 대조한다.
  3) 신규 청산 / 기존 거래 정정 / 이관(아카이브) / 집계창 변경을 분리한다.

산출: research/.p88_track_b/audit.json
읽기 전용: 어떤 장부·DB도 쓰지 않는다(mode=ro).
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
REPO = os.path.join(WS, ".p88_tb_repo")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
OUT = os.path.join(WS, "research", ".p88_track_b", "audit.json")
KST = timezone(timedelta(hours=9))

FEE, SLIP, TAX = 0.0005, 0.0005, 0.0
COST = 1 - (1 + FEE) * (1 + SLIP) * (1 + FEE) * (1 + SLIP)  # 왕복 비용(표시용)


def load_ledger():
    d = json.load(open(os.path.join(STATE, "forward_trades_gen3.json")))
    live = {t["id"]: t for t in d["closed"]}
    arch = {}
    ap = os.path.join(STATE, "forward_trades_closed_archive.jsonl")
    for line in open(ap):
        line = line.strip()
        if not line:
            continue
        o = json.loads(line)
        arch.setdefault(o["id"], o)
    allt = dict(arch)
    allt.update(live)  # 라이브가 최신
    return d, live, arch, allt


def commit_stat(sha):
    blob = subprocess.run(["git", "-C", REPO, "show", f"{sha}:data/status.json"],
                          capture_output=True, text=True).stdout
    d = json.loads(blob)
    g = [x for x in d["forward_tracks"] if x["track"] == "UPBIT_GEN3"][0]
    rt = g.get("recent_trades") or []
    return {"sha": sha, "generated_at": d["generated_at"], "closed": g["closed"],
            "wins": g["wins"], "sum_pnl_pct": g["sum_pnl_pct"],
            "signals": g.get("signals"), "entries": g.get("entries"),
            "recent_ids": [t["id"].split("-")[1] for t in rt],
            "recent_pnl": [t["pnl_pct"] for t in rt]}


def parse(ts):
    if not ts:
        return None
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    return dt


def db_ro():
    c = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    c.row_factory = sqlite3.Row
    return c


def bar(c, market, ts_kst):
    r = c.execute("select open,high,low,close,volume,trade_price from candles_1m "
                  "where market=? and ts_kst=?", (market, ts_kst)).fetchone()
    return dict(r) if r else None


def receipt(c, market, bar_iso):
    ep = int(parse(bar_iso).timestamp())
    r = c.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                  (market, ep)).fetchone()
    return r[0] if r else None


def trade_row(t, c):
    e = t.get("entry_ts")
    x = t.get("exit_ts")
    ent_px = t.get("entry_price")
    net_entry = ent_px * (1 + FEE) * (1 + SLIP) if ent_px else None
    exit_net = (t.get("exit_price") * (1 - FEE) * (1 - SLIP)) if t.get("exit_price") else None
    pnl_rec = (exit_net / net_entry - 1) * 100 if (net_entry and exit_net) else None
    b_entry = bar(c, t["symbol"], e) if e else None
    b_exit = bar(c, t["symbol"], x) if x else None
    r_sig = receipt(c, t["symbol"], t["bar_close_at"]) if t.get("bar_close_at") else None
    r_ent = receipt(c, t["symbol"], e) if e else None
    r_exit = receipt(c, t["symbol"], x) if x else None
    sig_close_ep = t.get("bar_close_epoch")
    return {
        "id": t["id"], "symbol": t["symbol"],
        "signal_bar_ts": t.get("signal_bar_ts"), "bar_close_at": t.get("bar_close_at"),
        "api_recv_ts": t.get("api_recv_ts"), "first_received_at": t.get("first_received_at"),
        "first_received_exact": t.get("first_received_exact"),
        "confirmed_at": t.get("confirmed_at"), "decision_at": t.get("decision_at"),
        "recv_lag_sec": t.get("recv_lag_sec"), "ledger_label": t.get("ledger_label"),
        "entry_ts": e, "entry_price": ent_px, "net_entry_price": t.get("net_entry_price"),
        "entry_delay_sec": t.get("entry_delay_sec"),
        "entry_after_decision_sec": t.get("entry_after_decision_sec"),
        "entry_causal_ok": t.get("entry_causal_ok"),
        "causal_violations": t.get("causal_violations"),
        "timeout_at": t.get("timeout_at"), "exit_ts": x,
        "exit_price": t.get("exit_price"), "exit_reason": t.get("exit_reason"),
        "hold_sec": t.get("hold_sec"), "pnl_pct": t.get("pnl_pct"),
        "pnl_recomputed": None if pnl_rec is None else round(pnl_rec, 4),
        "pnl_recompute_diff": None if pnl_rec is None else round(pnl_rec - t["pnl_pct"], 4),
        "mfe_pct": t.get("mfe_pct"), "mae_pct": t.get("mae_pct"),
        "settled_at": t.get("settled_at"),
        "bar_entry": b_entry, "bar_exit": b_exit,
        "entry_px_eq_bar_close": (b_entry is not None and
                                  abs(b_entry["close"] - ent_px) < 1e-9),
        "entry_px_eq_bar_open": (b_entry is not None and
                                 abs(b_entry["open"] - ent_px) < 1e-9),
        "exit_px_eq_bar_close": (b_exit is not None and
                                 abs(b_exit["close"] - t["exit_price"]) < 1e-9),
        "receipt_signal_bar": None if r_sig is None else
            datetime.fromtimestamp(r_sig, KST).isoformat(timespec="seconds"),
        "receipt_entry_bar": None if r_ent is None else
            datetime.fromtimestamp(r_ent, KST).isoformat(timespec="seconds"),
        "receipt_exit_bar": None if r_exit is None else
            datetime.fromtimestamp(r_exit, KST).isoformat(timespec="seconds"),
        # 인과 판정
        "c1_bar_close_le_first_receipt": (None if r_sig is None else
            (r_sig >= int(sig_close_ep) if sig_close_ep else None)),
        "c2_decision_ge_receipt": (t.get("decision_at") and t.get("first_received_at") and
            parse(t["decision_at"]) >= parse(t["first_received_at"])),
        "c3_entry_gt_decision": (e and t.get("decision_at") and
            parse(e) > parse(t["decision_at"])),
        "c4_exit_le_timeout": (x and t.get("timeout_at") and
            parse(x) <= parse(t["timeout_at"])),
        "c5_hold_eq_exit_minus_entry": (x and e and t.get("hold_sec") is not None and
            abs(t["hold_sec"] - (parse(x) - parse(e)).total_seconds()) < 1),
    }


def window_stats(rows):
    pn = [r["pnl_pct"] for r in rows]
    return {"n": len(rows), "wins": sum(1 for p in pn if p > 0),
            "sum_pnl_pct": round(sum(pn), 3),
            "mean_pnl_pct": round(sum(pn) / len(pn), 4) if pn else None}


def main():
    d, live, arch, allt = load_ledger()
    c = db_ro()

    # ── 1. 커밋 차분 ─────────────────────────────────────────────
    windows = {
        "audit_1349": {  # GPT "13:49 감사" 22건 8승 -16.466
            "start": ["61d9092", "bcdc37c"], "end": ["57d3b24", "a5422c9", "92d96a4", "e86fa4d", "a383b4a", "f1d6779"]},
        "public_1130_1345": {  # 공개 확인 구간 22건 5승 -27.329
            "start": ["127da43", "07498c4"], "end": ["9cc1736", "420f08a"]},
    }
    commit_check = {}
    for name, w in windows.items():
        a = commit_stat(w["start"][0])
        b = commit_stat(w["end"][0])
        delta = {"closed": b["closed"] - a["closed"], "wins": b["wins"] - a["wins"],
                 "sum_pnl_pct": round(b["sum_pnl_pct"] - a["sum_pnl_pct"], 3),
                 "signals": b["signals"] - a["signals"]}
        # 중복 커밋(같은 스냅숏) 동일성 확인
        variants = {}
        for s in w["start"]:
            variants[s] = commit_stat(s)
        for s in w["end"]:
            variants[s] = commit_stat(s)
        commit_check[name] = {"start": a, "end": b, "delta": delta,
                              "variants": {k: {"generated_at": v["generated_at"],
                                               "closed": v["closed"], "wins": v["wins"],
                                               "sum_pnl_pct": v["sum_pnl_pct"],
                                               "recent_ids": v["recent_ids"]}
                                           for k, v in variants.items()}}

    # ── 2. 창별 거래 ID 확정(정산시각 기준) ──────────────────────
    settled = [t for t in allt.values() if t.get("status") == "closed" and t.get("settled_at") and t.get("pnl_pct") is not None]
    settled.sort(key=lambda t: (t["settled_at"], t["id"]))

    def ids_between(lo, hi):
        lo_d, hi_d = parse(lo), parse(hi)
        return [t for t in settled if lo_d <= parse(t["settled_at"]) <= hi_d]

    win_audit = ids_between("2026-11-26T10:45:23+09:00", "2026-11-26T12:35:34+09:00")
    win_pub = ids_between("2026-11-26T11:30:21+09:00", "2026-11-26T13:45:02+09:00")
    win_after = ids_between("2026-11-26T13:45:03+09:00", "2026-11-26T14:05:14+09:00")

    def num(t):
        return int(t["id"].split("-")[1])

    summary = {
        "audit_1349": {"window": "2026-11-26 10:45:23 → 12:35:34 (정산시각)",
                       "ids": [num(t) for t in win_audit], **window_stats(win_audit)},
        "public_1130_1345": {"window": "2026-11-26 11:30:21 → 13:45:02 (정산시각)",
                             "ids": [num(t) for t in win_pub], **window_stats(win_pub)},
        "after_1345_1405": {"window": "2026-11-26 13:45:03 → 14:05:14 (정산시각)",
                            "ids": [num(t) for t in win_after], **window_stats(win_after)},
    }

    rows = [trade_row(t, c) for t in settled if 1300 <= num(t) <= 1360]

    # ── 3. 분리: 신규 / 정정 / 이관 / 집계창 ────────────────────
    # 3-1 신규 청산: 커밋 차분의 Δclosed = 그 창의 정산 건수인지
    # 3-2 기존 거래 정정: Δsum − Σ(신규 pnl) 이면 정정·이관이 섞인 것
    sep = {}
    for name in ("audit_1349", "public_1130_1345"):
        cc = commit_check[name]
        st = summary[name]
        sep[name] = {
            "delta_closed": cc["delta"]["closed"],
            "window_settled_n": st["n"],
            "closed_delta_minus_settled": cc["delta"]["closed"] - st["n"],
            "delta_wins": cc["delta"]["wins"],
            "window_wins": st["wins"],
            "wins_delta_minus_window": cc["delta"]["wins"] - st["wins"],
            "delta_sum_pnl": cc["delta"]["sum_pnl_pct"],
            "window_sum_pnl": st["sum_pnl_pct"],
            "residual_pp": round(cc["delta"]["sum_pnl_pct"] - st["sum_pnl_pct"], 3),
        }

    # 아카이브 이관(CLOSED_KEEP 절단) 흔적
    stats = d["stats"]
    migration = {
        "records_kept": stats.get("records_kept"),
        "settled_dropped_n": stats.get("settled_dropped_n"),
        "settled_dropped_sum_pnl_pct": stats.get("settled_dropped_sum_pnl_pct"),
        "archive_rows": len(arch),
        "migration_note": stats.get("migration", {}).get("at"),
        "live_closed_rows": len(live),
        "labelled_recovered": sum(1 for t in arch.values() if t.get("recovered_from")),
    }

    # 집계창: 원장 n_closed(1,273) vs 라이브 보유(600) vs 아카이브(748) 정합
    ledger_sum = stats["sum_pnl_pct"]
    live_closed = [t for t in live.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    arch_closed = [t for t in arch.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    arch_sum = round(sum(t["pnl_pct"] for t in arch_closed), 3)
    live_sum = round(sum(t["pnl_pct"] for t in live_closed), 3)
    migration["identity_check"] = {
        "stats_n_closed": stats["n_closed"], "live_closed_n": len(live_closed),
        "arch_closed_n": len(arch_closed), "live_plus_arch_n": len(live_closed) + len(arch_closed),
        "stats_sum_pnl": ledger_sum, "live_sum+arch_sum": round(live_sum + arch_sum, 3),
        "diff_n": stats["n_closed"] - (len(live_closed) + len(arch_closed)),
        "diff_sum": round(ledger_sum - (live_sum + arch_sum), 3),
        "overlap_live_arch": len(set(live) & set(arch)),
        "no_fill_live": sum(1 for t in live.values() if t.get("status") == "no_fill"),
        "no_fill_arch": sum(1 for t in arch.values() if t.get("status") == "no_fill"),
        "arch_total_rows": len(arch),
        "recovered_rows": sum(1 for t in arch.values() if t.get("recovered_from")),
    }

    out = {
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "scope": "읽기 전용 감사 (원장·1분봉 DB mode=ro)",
        "cost_model": {"fee_per_side": FEE, "slip_per_side": SLIP, "tax": TAX,
                       "roundtrip_cost_pct": round(COST * 100, 4)},
        "commit_check": commit_check,
        "windows": summary,
        "separation": sep,
        "migration": migration,
        "trades": rows,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("commit_check", "windows", "separation", "migration")},
                     ensure_ascii=False, indent=1)[:6000])


if __name__ == "__main__":
    main()
