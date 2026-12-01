"""P115 — UP 전진검증 원장 통합 + 1분봉 경로 재구성 (mode=ro).

산출: research/.p115/trades.json  (거래 1건 = 1 dict, MFE/MAE/경로 커버리지 포함)
"""
import json, sqlite3, datetime, statistics, os

WS = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BASE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
OUT = os.path.join(WS, "research", ".p115", "trades.json")


def load_trades():
    g3 = json.load(open(os.path.join(BASE, "forward_trades_gen3.json")))
    arch = [json.loads(l) for l in open(os.path.join(BASE, "forward_trades_closed_archive.jsonl"))]
    zc = json.load(open(os.path.join(BASE, "forward_trades_zvol.json")))["closed"]
    rows = list(arch) + list(g3["closed"]) + list(zc)
    settled, nofill = [], []
    for r in rows:
        if r.get("status") == "closed" and r.get("pnl_pct") is not None:
            settled.append(r)
        elif r.get("status") == "no_fill":
            nofill.append(r)
    seen, uniq = set(), []
    for r in settled:
        if r["id"] in seen:
            continue
        seen.add(r["id"])
        uniq.append(r)
    return uniq, nofill, g3


def kst_utc_str(ep):
    return datetime.datetime.utcfromtimestamp(ep).strftime("%Y-%m-%dT%H:%M:00")


def main():
    trades, nofill, g3 = load_trades()
    con = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
    # 종목별 봉을 메모리에 적재 (market -> list[(epoch_utc_sec, high, low, close, open)])
    bars = {}
    cur = con.execute("SELECT market, ts_utc, open, high, low, close FROM candles_1m ORDER BY market, ts_utc")
    for m, ts, o, h, l, c in cur:
        ep = int(datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")
                 .replace(tzinfo=datetime.timezone.utc).timestamp())
        bars.setdefault(m, []).append((ep, o, h, l, c))

    btc = bars.get("KRW-BTC", [])
    btc_map = {b[0]: b[4] for b in btc}
    btc_epochs = sorted(btc_map)

    import bisect

    def btc_at(ep):
        i = bisect.bisect_right(btc_epochs, ep) - 1
        return btc_map[btc_epochs[i]] if i >= 0 else None

    def btc_ret_60(ep):
        """판단 시각 ep 기준 BTC 60분 수익률(%). 60분 전 봉이 없으면 None."""
        if not btc_epochs:
            return None
        i = bisect.bisect_right(btc_epochs, ep) - 1
        j = bisect.bisect_right(btc_epochs, ep - 3600) - 1
        if i < 0 or j < 0:
            return None
        return (btc_map[btc_epochs[i]] / btc_map[btc_epochs[j]] - 1.0) * 100.0

    out = []
    for t in trades:
        m = t["symbol"]
        e_ep = t["entry_ts_epoch"]
        x_ep = t["exit_ts_epoch"]
        ep_in = t.get("entry_price")
        net_in = t.get("net_entry_price") or ep_in
        bl = bars.get(m, [])
        win = [b for b in bl if e_ep < b[0] <= x_ep]
        _b60 = btc_ret_60(t["decision_epoch"]) if t.get("decision_epoch") else None
        _bh = None
        if t.get("decision_epoch"):
            a, b = btc_at(t["decision_epoch"]), btc_at(x_ep)
            if a and b:
                _bh = round((b / a - 1) * 100, 4)
        rec = {
            "id": t["id"], "symbol": m, "strategy": t["strategy"],
            "entry_ts": t["entry_ts"], "exit_ts": t["exit_ts"],
            "entry_epoch": e_ep, "exit_epoch": x_ep,
            "hold_min": round((x_ep - e_ep) / 60.0, 1),
            "entry_price": ep_in, "net_entry_price": net_in,
            "exit_price": t.get("exit_price"), "pnl_pct": t["pnl_pct"],
            "exit_reason": t.get("exit_reason"),
            "cost": t.get("roundtrip_cost_pct"),
            "decision_epoch": t.get("decision_epoch"),
            "entry_after_decision_sec": t.get("entry_after_decision_sec"),
            "entry_delay_sec": t.get("entry_delay_sec"),
            "recv_lag_sec": t.get("recv_lag_sec"),
            "ledger_label": t.get("ledger_label"),
            "turnover_60m": t.get("liquidity_turnover_60m"),
            "ledger_mfe": t.get("mfe_pct"), "ledger_mae": t.get("mae_pct"),
            "btc_ret60_at_decision": round(_b60, 4) if _b60 is not None else None,
            "btc_ret_hold_decision": _bh,
        }
        de = t.get("decision_epoch")
        if win:
            hi = max(b[2] for b in win)
            lo = min(b[3] for b in win)
            t_hi = min(b[0] for b in win if b[2] == hi)
            rec.update({
                "n_bars": len(win),
                "cov": round(len(win) / max((x_ep - e_ep) / 60.0, 1), 3),
                "mfe_pct": round((hi / ep_in - 1) * 100, 3),
                "mae_pct": round((lo / ep_in - 1) * 100, 3),
                "mfe_net_pct": round((hi / net_in - 1) * 100, 3),
                "mae_net_pct": round((lo / net_in - 1) * 100, 3),
                "t_mfe_min": round((t_hi - e_ep) / 60.0, 1),
                "path_ok": True,
            })
        else:
            rec.update({"n_bars": 0, "cov": 0.0, "mfe_pct": None, "mae_pct": None,
                        "mfe_net_pct": None, "mae_net_pct": None, "t_mfe_min": None, "path_ok": False})
        # 판단시점 이후 가격(진입 직전) — 진입 지연 비용
        dec_win = [b for b in bl if de < b[0] <= e_ep] if de else []
        if dec_win and ep_in:
            rec["first_bar_close_after_decision"] = dec_win[0][4]
            rec["entry_drift_pct"] = round((ep_in / dec_win[0][4] - 1) * 100, 3)
            rec["decision_to_entry_high_pct"] = round((max(b[2] for b in dec_win) / dec_win[0][4] - 1) * 100, 3)
        out.append(rec)

    json.dump({"generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
               "n_trades": len(out), "trades": out,
               "nofill_n": len(nofill)},
              open(OUT, "w"), ensure_ascii=False)

    ok = [r for r in out if r["path_ok"]]
    print("trades", len(out), "path_ok", len(ok), "no_path", len(out) - len(ok))
    print("coverage median", statistics.median([r["cov"] for r in ok]))
    print("cov>=0.9", sum(1 for r in ok if r["cov"] >= 0.9), "cov>=0.5", sum(1 for r in ok if r["cov"] >= 0.5))
    # 원장 mfe/mae 와 재구성 대조
    both = [r for r in ok if r.get("ledger_mfe") is not None]
    if both:
        d = [abs(r["ledger_mfe"] - r["mfe_pct"]) for r in both]
        print("ledger vs recon mfe: n", len(both), "median abs diff", round(statistics.median(d), 3),
              "p90", round(sorted(d)[int(len(d) * 0.9)], 3), "max", round(max(d), 3))
        d2 = [abs(r["ledger_mae"] - r["mae_pct"]) for r in both]
        print("ledger vs recon mae: median abs diff", round(statistics.median(d2), 3),
              "p90", round(sorted(d2)[int(len(d2) * 0.9)], 3))
    print("btc60 available", sum(1 for r in out if r["btc_ret60_at_decision"] is not None))


if __name__ == "__main__":
    main()
