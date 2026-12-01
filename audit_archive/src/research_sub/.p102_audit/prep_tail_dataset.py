#!/usr/bin/env python3
"""P102 준비 — UP 전진 원장 1,737건 + 진입시점 인과 특징 결합 (전부 읽기 전용).

원천:
  - 전진 원장: scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen3,zvol,gen2}.json
    + forward_trades_closed_archive.jsonl
  - P100 장세 특징: scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/retro_seed.json (1,708건)
  - 1분봉: 📈-업비트-모의투자-분석/state/upbit_1m.db (11-21~) + archive/upbit_1m_hist_pre20261121_*.db (11-09~11-20)
산출: tail_dataset.json (원장 1건 = 1행), 무수정.
"""
import json, sqlite3, statistics as st
from datetime import datetime, timedelta

BASE = "<WORKSPACE>"
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"
SH = f"{BASE}/scheduled-actions/🔬-p100-장세게이트-r2-shadow/state"
LIVE = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
ARCH = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/archive/upbit_1m_hist_pre20261121_20261127T160659.db"

def load_ledger():
    rows = {}
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json", "forward_trades_gen2.json"):
        d = json.load(open(f"{ST}/{f}"))
        for t in d["closed"]:
            if t.get("status") != "closed":
                continue
            rows.setdefault(t["id"], t)
    for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
        line = line.strip()
        if not line:
            continue
        t = json.loads(line)
        if t.get("status") != "closed":
            continue
        rows.setdefault(t["id"], t)
    return rows

def bar_ts(iso):
    """'2026-11-28T08:20:00' (KST) -> key '2026-11-28T08:20'"""
    return iso[:16]

def main():
    trades = load_ledger()
    print("unique closed", len(trades))
    seed = json.load(open(f"{SH}/retro_seed.json"))
    regime = {o["id"]: o for o in seed["obs"]}

    lc = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    ac = sqlite3.connect(f"file:{ARCH}?mode=ro", uri=True)

    # BTC 1분봉 결합 (라이브 우선, 없으면 아카이브)
    btc = {}
    for db in (ac, lc):
        for ts, close in db.execute("select ts_kst, close from candles_1m where market='KRW-BTC'"):
            btc[ts[:16]] = close
    print("btc bars", len(btc), min(btc), max(btc))

    def closes(sym, start, end):
        out = {}
        for db in (ac, lc):
            for ts, cl, vol, tp in db.execute(
                "select ts_kst, close, volume, trade_price from candles_1m "
                "where market=? and ts_kst>=? and ts_kst<? order by ts_kst",
                (sym, start, end),
            ):
                out[ts[:16]] = (cl, vol, tp)
        return out

    def prev_min(ts):
        dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M")
        return (dt - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M")

    def shift(ts, mins):
        dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M")
        return (dt - timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M")

    out = []
    missing_regime = 0
    for tid, t in trades.items():
        ets = t.get("entry_ts") or ""
        if not ets:
            continue
        ts = bar_ts(ets)
        row = {
            "id": tid, "track": t["track"], "symbol": t["symbol"],
            "entry_ts": ets, "exit_ts": t.get("exit_ts"),
            "pnl_pct": t.get("pnl_pct"), "exit_reason": t.get("exit_reason"),
            "mfe_pct": t.get("mfe_pct"), "mae_pct": t.get("mae_pct"), "hold_sec": t.get("hold_sec"),
            "ledger_label": t.get("ledger_label"), "recv_lag_sec": t.get("recv_lag_sec"),
            "entry_delay_sec": t.get("entry_delay_sec"), "settled_at": t.get("settled_at"),
            "recommendable": t.get("recommendable"),
        }
        m = t.get("metrics") or {}
        row.update({
            "intraday_pos_ledger": m.get("intraday_pos"),
            "ret_60m_ledger": m.get("ret_60m_pct"),
            "turnover_60m_ledger": m.get("turnover_60m_krw"),
            "day_range_pct_ledger": m.get("day_range_pct"),
            "kst_min_of_day_ledger": m.get("kst_minute_of_day"),
        })
        # 진입 직전 완료봉(t-1) 기준 자체 계산
        ref = prev_min(ts)
        row["ref_bar"] = ref
        b0 = btc.get(ref); b60 = btc.get(shift(ref, 60)); b15 = btc.get(shift(ref, 15)); b240 = btc.get(shift(ref, 240))
        row["btc_ret_60m_calc"] = round((b0 / b60 - 1) * 100, 4) if (b0 and b60) else None
        row["btc_ret_15m_calc"] = round((b0 / b15 - 1) * 100, 4) if (b0 and b15) else None
        row["btc_ret_240m_calc"] = round((b0 / b240 - 1) * 100, 4) if (b0 and b240) else None
        # 종목 자체 특징 (진입 직전 60분 + 당일 레인지)
        day_start = ts[:10] + "T00:00"
        cs = closes(t["symbol"], day_start, ts)
        if ref in cs and len(cs) >= 2:
            day_vals = [v[0] for v in cs.values()]
            lo, hi = min(day_vals), max(day_vals)
            row["intraday_pos_calc"] = round((cs[ref][0] - lo) / (hi - lo), 4) if hi > lo else None
            row["day_range_pct_calc"] = round((hi / lo - 1) * 100, 3) if lo else None
        # 60분 수익률/거래대금
        c60 = cs.get(shift(ref, 60))
        if ref in cs and c60:
            row["ret_60m_calc"] = round((cs[ref][0] / c60[0] - 1) * 100, 4) if c60[0] else None
        tv = 0.0
        n = 0
        for k in range(60):
            kk = shift(ref, k)
            if kk in cs:
                tv += (cs[kk][1] or 0) * (cs[kk][2] or 0)
                n += 1
        row["turnover_60m_calc"] = round(tv, 1) if n >= 30 else None
        row["kst_hour"] = int(ts[11:13])
        # 장세 특징 (P100 retro seed)
        g = regime.get(tid)
        if g:
            row["regime"] = g.get("regime") or {}
            row["r2_block"] = g.get("regime_block_r2")
            row["r2_block_at_entry"] = g.get("regime_block_r2_at_entry")
            row["breadth_60m"] = (g.get("regime") or {}).get("breadth_60m")
            row["feat_basis"] = g.get("feat_basis")
        else:
            missing_regime += 1
            row["regime"] = None
            row["r2_block"] = None
            row["breadth_60m"] = None
            row["feat_basis"] = "not_in_seed"
        out.append(row)

    print("rows", len(out), "missing regime", missing_regime)
    json.dump(out, open(f"{BASE}/research/.p102_audit/tail_dataset.json", "w"), ensure_ascii=False)
    # 검증: calc vs seed btc_ret_60m
    diffs = []
    for r in out:
        if r.get("regime") and r.get("btc_ret_60m_calc") is not None:
            diffs.append(abs(r["btc_ret_60m_calc"] - (r["regime"].get("btc_ret_60m") or 0)))
    diffs.sort()
    print("btc_ret_60m calc vs seed: n", len(diffs), "median diff", diffs[len(diffs)//2] if diffs else None,
          "p95", diffs[int(len(diffs)*0.95)] if diffs else None, "max", diffs[-1] if diffs else None)

if __name__ == "__main__":
    main()
