#!/usr/bin/env python3
"""R2·USDS 대조 1단계 — 전진 원장 재구성 + R2(btc60>=0) 판정 + 컷오프 타임라인.
전부 읽기 전용. 산출: research/.p103/ledger_r2.json
"""
import json, sqlite3, statistics as st
from datetime import datetime, timedelta, timezone

BASE = "<WORKSPACE>"
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"
SH = f"{BASE}/scheduled-actions/🔬-p100-장세게이트-r2-shadow/state"
LIVE = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
ARCH = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/archive/upbit_1m_precutover_20261127T160033.db"
KST = timezone(timedelta(hours=9))


def load_ledger():
    rows = {}
    for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
        line = line.strip()
        if not line:
            continue
        t = json.loads(line)
        if t.get("status") != "closed" or t.get("pnl_pct") is None:
            continue
        rows[t["id"]] = dict(t, _src="archive")
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json", "forward_trades_gen2.json"):
        d = json.load(open(f"{ST}/{f}"))
        for t in d.get("closed", []):
            if t.get("status") != "closed" or t.get("pnl_pct") is None:
                continue
            rows[t["id"]] = dict(t, _src=f)
    return rows


def ep(iso):
    if not iso:
        return None
    dt = datetime.strptime(iso[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
    return int(dt.timestamp())


def bar(ts_iso):
    return ts_iso[:16]


def shift(ts, mins):
    dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M")
    return (dt - timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M")


def main():
    trades = load_ledger()
    print("settled unique", len(trades))
    seed = {o["id"]: o for o in json.load(open(f"{SH}/retro_seed.json"))["obs"]}

    btc = {}
    for db in (ARCH, LIVE):
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        for ts, cl in c.execute("select ts_kst, close from candles_1m where market='KRW-BTC'"):
            btc[ts[:16]] = cl
        c.close()
    print("btc bars", len(btc), min(btc), max(btc))

    out = []
    for tid, t in trades.items():
        ets = t.get("entry_ts")
        row = {
            "id": tid, "track": t["track"], "symbol": t["symbol"],
            "entry_ts": ets, "exit_ts": t.get("exit_ts"), "settled_at": t.get("settled_at"),
            "pnl_pct": t["pnl_pct"], "exit_reason": t.get("exit_reason"),
            "mfe_pct": t.get("mfe_pct"), "mae_pct": t.get("mae_pct"),
            "ledger_label": t.get("ledger_label"),
            "signal_bar_ts": t.get("signal_bar_ts"),
            "entry_epoch": t.get("entry_ts_epoch") or ep(ets),
            "exit_epoch": t.get("exit_ts_epoch") or ep(t.get("exit_ts")),
            "settled_epoch": ep(t.get("settled_at")),
        }
        g = seed.get(tid)
        if g and g.get("regime"):
            row["btc60"] = g["regime"].get("btc_ret_60m")
            row["breadth60"] = g["regime"].get("breadth_60m")
            row["r2_block"] = g.get("regime_block_r2")
            row["r2_src"] = "seed:" + str(g.get("feat_basis"))
            row["feat_asof_kst"] = g.get("feat_asof_kst")
        else:
            if t.get("signal_bar_ts"):
                feat = shift(bar(t["signal_bar_ts"]), 0)      # 신호봉 시작 t → 직전 완료봉 = ts<=t-60 → min(t-60, ...)
                feat = shift(feat, 60)
            else:
                feat = shift(bar(ets), 60)
            b0, b60 = btc.get(feat), btc.get(shift(feat, 60))
            row["btc60"] = (b0 / b60 - 1) * 100 if (b0 and b60) else None
            row["r2_block"] = (row["btc60"] is not None and row["btc60"] >= 0.0)
            row["r2_src"] = "calc:" + ("signal_bar" if t.get("signal_bar_ts") else "entry_fallback")
            row["feat_asof_kst"] = feat
        # 교차검증: 항상 진입봉 직전 완료봉 기준으로 독립 재계산
        ref = shift(bar(ets), 1)
        b0, b60 = btc.get(ref), btc.get(shift(ref, 60))
        row["btc60_calc"] = (b0 / b60 - 1) * 100 if (b0 and b60) else None
        out.append(row)

    out.sort(key=lambda r: (r["entry_epoch"] or 0, r["id"]))

    # seed vs calc 일치율
    diffs = [abs(r["btc60"] - r["btc60_calc"]) for r in out if r.get("btc60") is not None and r.get("btc60_calc") is not None]
    diffs.sort()
    agree = sum(1 for r in out if r.get("btc60") is not None and r.get("btc60_calc") is not None
                and (r["btc60"] >= 0) == (r["btc60_calc"] >= 0))
    tot = sum(1 for r in out if r.get("btc60") is not None and r.get("btc60_calc") is not None)
    print(f"seed-vs-calc btc60: n={tot} sign-agree={agree}({agree/tot:.1%}) median|diff|={diffs[len(diffs)//2]:.4f} p95={diffs[int(len(diffs)*0.95)]:.4f} max={diffs[-1]:.3f}")

    def agg(rows):
        n = len(rows)
        bl = [r for r in rows if r["r2_block"]]
        ke = [r for r in rows if not r["r2_block"]]
        def s(x):
            return round(sum(r["pnl_pct"] for r in x), 3) if x else 0.0
        def m(x):
            return round(sum(r["pnl_pct"] for r in x) / len(x), 4) if x else None
        tail_bl = [r for r in bl if r["pnl_pct"] <= -3]
        tail_ke = [r for r in ke if r["pnl_pct"] <= -3]
        return {
            "n": n, "sum": s(rows), "mean": m(rows),
            "wins": sum(1 for r in rows if r["pnl_pct"] > 0),
            "blocked_n": len(bl), "block_rate_pct": round(100 * len(bl) / n, 2) if n else None,
            "blocked_sum": s(bl), "blocked_mean": m(bl),
            "blocked_loss_sum": round(-sum(r["pnl_pct"] for r in bl if r["pnl_pct"] < 0), 3),
            "blocked_loss_n": sum(1 for r in bl if r["pnl_pct"] < 0),
            "blocked_gain_sum": round(sum(r["pnl_pct"] for r in bl if r["pnl_pct"] > 0), 3),
            "blocked_gain_n": sum(1 for r in bl if r["pnl_pct"] > 0),
            "kept_n": len(ke), "kept_sum": s(ke), "kept_mean": m(ke),
            "kept_tail_n": len(tail_ke), "kept_tail_sum": s(tail_ke),
            "blocked_tail_n": len(tail_bl), "blocked_tail_sum": s(tail_bl),
            "tail_total_n": len(tail_bl) + len(tail_ke),
            "tail_capture_pct": round(100 * len(tail_bl) / (len(tail_bl) + len(tail_ke)), 1) if (tail_bl or tail_ke) else None,
            "net_gain_if_blocked": round(-s(bl), 3),
        }

    by_track = {}
    for k in ("UPBIT_GEN3", "UP_ZVOL_GATE"):
        by_track[k] = agg([r for r in out if r["track"] == k])
    allagg = agg(out)

    # pnl bucket 별 차단율
    buckets = [(-100, -6), (-6, -5), (-5, -4), (-4, -3), (-3, -2), (-2, -1), (-1, 0), (0, 1), (1, 3), (3, 100)]
    by_bucket = []
    for lo, hi in buckets:
        sel = [r for r in out if lo <= r["pnl_pct"] < hi]
        if sel:
            by_bucket.append({"lo": lo, "hi": hi, "n": len(sel),
                              "block_pct": round(100 * sum(1 for r in sel if r["r2_block"]) / len(sel), 1),
                              "sum": round(sum(r["pnl_pct"] for r in sel), 3)})

    # 컷오프 타임라인 (settled_epoch; 없으면 exit_epoch+300 추정)
    def eff_settle(r):
        if r["settled_epoch"]:
            return r["settled_epoch"]
        if r["exit_epoch"]:
            return r["exit_epoch"] + 300
        return None

    for r in out:
        r["eff_settle"] = eff_settle(r)

    cutoffs = ["2026-11-28T10:13:38", "2026-11-28T10:33:33", "2026-11-28T10:53:50", "2026-11-28T12:43:56",
               "2026-11-28T13:38:00", "2026-11-28T13:48:59", "2026-11-28T13:53:40", "2026-11-28T13:56:38",
               "2026-11-28T13:59:00", "2026-11-28T14:00:00", "2026-11-28T14:06:58", "2026-11-28T14:30:00"]
    timeline = []
    for c in cutoffs:
        ce = ep(c)
        sel = [r for r in out if r["eff_settle"] and r["eff_settle"] <= ce]
        timeline.append({"cutoff_kst": c, "n": len(sel),
                         "wins": sum(1 for r in sel if r["pnl_pct"] > 0),
                         "sum": round(sum(r["pnl_pct"] for r in sel), 3)})

    # 1,714 → 1,730 차분 (10:33:33 < settled <= 12:43:56)
    lo, hi = ep("2026-11-28T10:33:33"), ep("2026-11-28T12:43:56")
    diff16 = sorted([r for r in out if r["eff_settle"] and lo < r["eff_settle"] <= hi], key=lambda r: r["eff_settle"])
    print("diff window rows", len(diff16), "sum", round(sum(r['pnl_pct'] for r in diff16), 3),
          "wins", sum(1 for r in diff16 if r['pnl_pct'] > 0))

    # 13:53 vs 13:59 구간 정산
    lo2, hi2 = ep("2026-11-28T13:30:00"), ep("2026-11-28T14:30:00")
    recent = sorted([r for r in out if r["eff_settle"] and lo2 < r["eff_settle"] <= hi2], key=lambda r: r["eff_settle"])

    json.dump({"built_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
               "n_settled": len(out),
               "above_3pct_pnl": sum(1 for r in out if r["pnl_pct"] >= 3),
               "by_track": by_track, "all": allagg, "by_bucket": by_bucket,
               "timeline": timeline,
               "diff_1714_1730": diff16,
               "recent_settlements": recent,
               "rows": out}, open(f"{BASE}/research/.p103/ledger_r2.json", "w"), ensure_ascii=False)
    print(json.dumps({"by_track": by_track, "all": allagg}, ensure_ascii=False, indent=1))
    print(json.dumps(timeline, ensure_ascii=False, indent=1))
    print("diff16 detail:")
    for r in diff16:
        print(r["id"], r["symbol"], r["pnl_pct"], r["exit_reason"], r["settled_at"], r["r2_block"], round(r["btc60"], 3) if r["btc60"] is not None else None)


if __name__ == "__main__":
    main()
