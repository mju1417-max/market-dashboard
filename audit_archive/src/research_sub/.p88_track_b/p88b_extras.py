#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B 보조 산출 — 청산시각 이탈 · 동일예산 순위효과 · 미성숙 포지션 상태."""
from __future__ import annotations

import json
import os
import random
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
FS = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
KR = os.path.join(WS, "scheduled-actions", "🇰🇷-한국주식-패턴-분석", "state")
OUT = os.path.join(WS, "research", ".p88_track_b", "extras.json")


def p(t):
    dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=KST)


def load():
    d = json.load(open(os.path.join(FS, "forward_trades_gen3.json")))
    allt = {t["id"]: t for t in d["closed"]}
    for line in open(os.path.join(FS, "forward_trades_closed_archive.jsonl")):
        o = json.loads(line.strip())
        allt.setdefault(o["id"], o)
    return d, allt


def main():
    d, allt = load()
    rows = [t for t in allt.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    drift = []
    for t in rows:
        if not t.get("timeout_at"):
            continue
        drift.append(((p(t["timeout_at"]) - p(t["exit_ts"])).total_seconds(),
                      (p(t["settled_at"]) - p(t["exit_ts"])).total_seconds(), t))
    e = sorted(x[0] for x in drift)
    early = [x for x in drift if x[0] > 120]
    ontime = [x for x in drift if x[0] <= 120]
    exit_drift = {
        "n": len(drift),
        "early_gt120s": len(early),
        "early_gt120s_pct": round(100 * len(early) / len(drift), 1),
        "early_gt600s": sum(1 for x in e if x > 600),
        "early_gt1800s": sum(1 for x in e if x > 1800),
        "early_gt3600s": sum(1 for x in e if x > 3600),
        "max_early_sec": e[-1],
        "p50_p75_p90_p95_p99": [e[int(len(e) * q)] for q in (0.5, 0.75, 0.9, 0.95, 0.99)],
        "mean_pnl_early": round(statistics.mean(x[2]["pnl_pct"] for x in early), 4),
        "mean_pnl_ontime": round(statistics.mean(x[2]["pnl_pct"] for x in ontime), 4),
        "settle_to_exit_staleness_p50_p90": [
            statistics.median(x[1] for x in drift),
            sorted(x[1] for x in drift)[int(len(drift) * 0.9)]],
        "median_liquidity60m_early_krw": statistics.median(
            [x[2].get("liquidity_turnover_60m") or 0 for x in early]),
        "median_liquidity60m_ontime_krw": statistics.median(
            [x[2].get("liquidity_turnover_60m") or 0 for x in ontime]),
        "note": "exit_reason은 전부 '120분 만기'인데 실제 청산봉은 만기보다 이르다(수집기가 모든 종목의 매분 봉을 갖고 있지 않음).",
    }

    # 동일예산(20건/일) 순위 효과
    by = {}
    for t in rows:
        if t.get("entry_ts"):
            by.setdefault(t["entry_ts"][:10], []).append(t)
    rng = random.Random(88)
    means = []
    for _ in range(500):
        sel = []
        for k, v in by.items():
            sel += rng.sample(v, min(20, len(v)))
        means.append(statistics.mean(t["pnl_pct"] for t in sel))
    means.sort()
    budget = {
        "all_trades": {"n": len(rows), "mean": round(statistics.mean(t["pnl_pct"] for t in rows), 4)},
        "random_20_per_day": {"n": sum(min(20, len(v)) for v in by.values()),
                              "mean_of_means": round(statistics.mean(means), 4),
                              "ci95": [round(means[12], 4), round(means[487], 4)]},
        "top20_liquidity_per_day": {"n": 0, "mean": None},
        "top20_fastest_receipt_per_day": {"n": 0, "mean": None},
        "by_day_trade_counts": {k: len(v) for k, v in sorted(by.items())},
    }
    sel_liq, sel_fast = [], []
    for k, v in by.items():
        sel_liq += sorted(v, key=lambda t: -(t.get("liquidity_turnover_60m") or 0))[:20]
        sel_fast += sorted(v, key=lambda t: (t.get("recv_lag_sec") if t.get("recv_lag_sec") is not None else 99999))[:20]
    budget["top20_liquidity_per_day"] = {"n": len(sel_liq),
                                         "mean": round(statistics.mean(t["pnl_pct"] for t in sel_liq), 4)}
    budget["top20_fastest_receipt_per_day"] = {"n": len(sel_fast),
                                              "mean": round(statistics.mean(t["pnl_pct"] for t in sel_fast), 4)}
    budget["note"] = ("20건/일 예산으로 줄이면 전체(−0.039)보다 무작위 선택(+0.090)이 낫고, "
                      "거래대금 상위 선택(−0.411)은 크게 나쁘다 → 현재의 유동성 우선 순위가 손실 요인.")

    # 미성숙 포지션
    s16 = json.load(open(os.path.join(KR, "forward_trades_kr_s16.json")))
    vcp = json.load(open(os.path.join(KR, "forward_trades_kr_vcp.json")))
    c = sqlite3.connect(f"file:{os.path.join(KR, 'kr_s16_data.db')}?mode=ro", uri=True)
    s16_mtm = []
    for t in s16["open"]:
        r = c.execute("select date,close from daily where symbol=? order by date desc limit 1",
                      (t["symbol"],)).fetchone()
        if r and t.get("entry_price"):
            s16_mtm.append({"symbol": t["symbol"], "name": t.get("name"), "entry": t["entry_price"],
                            "mark": r[1], "mark_date": r[0],
                            "gross_pct": round((r[1] / t["entry_price"] - 1) * 100, 3)})
    vcp_mtm = [{"symbol": t["symbol"], "name": t.get("name"), "entry": t.get("entry_price"),
                "gross_pct": t.get("unrealized_pct")} for t in vcp["open"]]
    immature = {
        "KR_S16": {"closed": 0, "open": len(s16["open"]), "pending": len(s16["pending"]),
                   "mark_to_market": s16_mtm,
                   "mean_gross_pct": round(statistics.mean(x["gross_pct"] for x in s16_mtm), 3) if s16_mtm else None,
                   "mark_note": "일봉 DB 마지막 날(2026-11-24 종가) 기준. 11-25·11-26 일봉은 미수집."},
        "KR_VCP": {"closed": 0, "open": len(vcp["open"]), "pending": 0,
                   "mark_to_market": vcp_mtm,
                   "mean_gross_pct": round(statistics.mean(x["gross_pct"] for x in vcp_mtm), 3) if vcp_mtm else None},
        "UP_open_today": {"n": len([t for t in d["open"] if (t.get("entry_ts") or "").startswith("2026-11-26")]),
                          "mean_unrealized_pct": round(statistics.mean(
                              [t.get("unrealized_pct") or 0 for t in d["open"]
                               if (t.get("entry_ts") or "").startswith("2026-11-26")]), 3)},
    }
    late = [t for t in d["open"] if (t.get("entry_ts") or "").startswith("2026-11-26")
            and t["entry_ts"][11:16] >= "12:35"]
    immature["UP_open_today_later"] = {"n": len(late),
                                       "mean_unrealized_pct": round(statistics.mean(
                                           [t.get("unrealized_pct") or 0 for t in late]), 3),
                                       "wins": sum(1 for t in late if (t.get("unrealized_pct") or 0) > 0)}

    out = {"generated_at": datetime.now(KST).isoformat(timespec="seconds"),
           "exit_drift": exit_drift, "same_budget": budget, "immature_positions": immature}
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
