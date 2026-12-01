"""95차 — P91 15(+4)건 최초 수신 → 판단 → 모의 알림 → 진입 재계산.

봉: 업비트 공개 API(거래된 분봉 전부) research/.p95/api_bars.db 에 채워서 사용.
비용: 왕복 0.1999%. 청산: 진입 후 60분 시점 종가(규칙 고정).
"""
import json, sqlite3, datetime, urllib.request, time, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import uptrades

KST = datetime.timezone(datetime.timedelta(hours=9))
STATE = "scheduled-actions/🔬-p91-up-상승지속-shadow/state/p91_up_shadow.json"
CACHE = "research/.p95/api_bars.db"
COST = 0.1999


def ts2epoch(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def epoch2ts(e):
    return datetime.datetime.fromtimestamp(e, KST).strftime("%Y-%m-%dT%H:%M")


def api(market, to_epoch, count):
    to = datetime.datetime.fromtimestamp(to_epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    url = f"https://api.upbit.com/v1/candles/minutes/1?market={market}&to={to}&count={min(count,200)}"
    for a in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "p95-research/1.0"})
            return json.load(urllib.request.urlopen(req, timeout=25))
        except Exception:
            time.sleep(0.6 + a)
    return []


def ensure_bars(conn, market, e0, e1):
    have = conn.execute("select count(*) from bars where market=? and ts_kst>=? and ts_kst<=?",
                        (market, epoch2ts(e0), epoch2ts(e1))).fetchone()[0]
    need = (e1 - e0) // 60 + 1
    if have >= need * 0.5:
        return have, need
    got = api(market, e1, need)
    rows = [(market, c["candle_date_time_kst"][:16], c["opening_price"], c["high_price"],
             c["low_price"], c["trade_price"], c["candle_acc_trade_volume"]) for c in got]
    if rows:
        conn.executemany("insert or replace into bars values(?,?,?,?,?,?,?)", rows)
        conn.commit()
    time.sleep(0.15)
    have = conn.execute("select count(*) from bars where market=? and ts_kst>=? and ts_kst<=?",
                        (market, epoch2ts(e0), epoch2ts(e1))).fetchone()[0]
    return have, need


def bars_in(conn, market, e0, e1):
    rows = conn.execute("select ts_kst,o,h,l,c from bars where market=? and ts_kst>=? and ts_kst<=? order by ts_kst",
                        (market, epoch2ts(e0), epoch2ts(e1))).fetchall()
    return [{"ts": r[0], "e": ts2epoch(r[0]), "o": r[1], "h": r[2], "l": r[3], "c": r[4]} for r in rows]


def first_open_after(bars, t_epoch, max_wait_sec=300):
    for b in bars:
        if b["e"] >= t_epoch:
            return b if b["e"] - t_epoch <= max_wait_sec else None
    return None


def exit_60m(bars, entry_epoch, tol=180):
    target = entry_epoch + 60 * 60
    best = None
    for b in bars:
        if b["e"] <= target and target - b["e"] <= tol:
            best = b
    if best:
        return best
    for b in bars:
        if b["e"] >= target:
            return b
    return None


def main():
    st = json.load(open(STATE))
    sigs = st["signals"]
    conn = sqlite3.connect(CACHE)
    conn.execute("create table if not exists bars(market text, ts_kst text, o real,h real,l real,c real, v real, primary key(market,ts_kst))")
    conn.commit()

    rows_out = []
    for i, s in enumerate(sigs, 1):
        bar_e = s["bar_ts"]
        close_e = s["bar_close_at"]
        dec_e = s["decision_at"]
        recv_e = s.get("first_received_at")
        alert_at = (s.get("mock_alert") or {}).get("at")
        alert_e = ts2epoch(alert_at) if alert_at else None
        gate_e = max([x for x in (dec_e, alert_e, recv_e) if x] + [dec_e])
        e0 = bar_e - 120
        e1 = max(gate_e, close_e) + 140 * 60
        ensure_bars(conn, s["symbol"], e0, e1)
        bars = bars_in(conn, s["symbol"], e0, e1)

        def arm(entry_t, label):
            b = first_open_after(bars, entry_t, 300)
            if b is None:
                return {"arm": label, "state": "미체결", "entry_ts": None, "entry_px": None,
                        "net_pct": None, "exit_ts": None, "exit_px": None, "mfe_pct": None,
                        "t_to_mfe_min": None, "t_plus1": None, "t_plus3": None, "t_plus5": None}
            x = exit_60m(bars, b["e"])
            if x is None:
                return {"arm": label, "state": "미확인", "entry_ts": epoch2ts(b["e"]), "entry_px": b["o"],
                        "net_pct": None, "exit_ts": None, "exit_px": None, "mfe_pct": None,
                        "t_to_mfe_min": None, "t_plus1": None, "t_plus3": None, "t_plus5": None}
            px = b["o"]
            win = [z for z in bars if b["e"] < z["e"] <= b["e"] + 3600]
            mfe = max([z["h"] for z in win], default=px)
            t_mfe = None
            for z in win:
                if z["h"] == mfe:
                    t_mfe = (z["e"] - b["e"]) / 60
                    break

            def t_reach(pct):
                for z in win:
                    if z["h"] >= px * (1 + pct / 100):
                        return (z["e"] - b["e"]) / 60
                return None

            return {"arm": label, "state": "CLOSED", "entry_ts": epoch2ts(b["e"]), "entry_px": px,
                    "exit_ts": epoch2ts(x["e"]), "exit_px": x["c"],
                    "net_pct": round((x["c"] / px - 1) * 100 - COST, 4),
                    "mfe_pct": round((mfe / px - 1) * 100, 4), "t_to_mfe_min": t_mfe,
                    "t_plus1": t_reach(1.0), "t_plus3": t_reach(3.0), "t_plus5": t_reach(5.0)}
        a_rule = arm(close_e, "①규칙(신호봉 다음 봉 시가)")
        # 대조 팔: 수신 이후 첫 봉 (수신 영수증이 없으면 판단 시각)
        a_ctrl = arm(recv_e if recv_e else dec_e, "②수신 이후 첫 봉")
        a_new = arm(gate_e, "③판단·모의알림 이후 첫 봉")

        rows_out.append({
            "n": i, "symbol": s["symbol"], "status": s.get("status"),
            "signal_bar_ts": epoch2ts(bar_e), "bar_close": close_e,
            "first_received_at": epoch2ts(recv_e) if recv_e else None,
            "decision_at": epoch2ts(dec_e), "mock_alert_at": alert_at,
            "action_window_sec": s.get("action_window_sec"),
            "ledger_entry_ts": epoch2ts(s["entry_ts"]) if s.get("entry_ts") else None,
            "ledger_entry_px": s.get("entry_px"), "ledger_net_pct": s.get("net_pct"),
            "ledger_status": s.get("status"),
            "ref_close": s.get("ref_close"), "realized_max_rise_pct": s.get("realized_max_rise_pct"),
            "receipt_known": s.get("first_received_at") is not None,
            "arms": {"rule_bar": a_rule, "after_receipt": a_ctrl, "after_decision": a_new},
        })
    json.dump(rows_out, open("research/.p95/p91_recompute_raw.json", "w"), ensure_ascii=False, indent=1)

    def agg(key, subset=None):
        vals = [r["arms"][key]["net_pct"] for r in rows_out
                if r["arms"][key]["net_pct"] is not None and (subset is None or subset(r))]
        return vals

    n15 = lambda r: r["n"] <= 15
    print("n signals", len(rows_out))
    for key in ("rule_bar", "after_receipt", "after_decision"):
        for label, sub in (("15건", n15), ("전체", None)):
            v = agg(key, sub)
            if not v:
                continue
            w = sum(1 for x in v if x > 0)
            s = sum(v)
            print(f"{key:14s} {label:4s} n={len(v):2d} mean={s/len(v):+.4f} sum={s:+.4f} win={100*w/len(v):.1f}%")
    states = collections.Counter((r["n"], r["arms"]["after_decision"]["state"]) for r in rows_out)
    print("after_decision states", collections.Counter(v for k, v in states))
    for r in rows_out:
        a = r["arms"]["after_decision"]
        print(r["n"], r["symbol"], r["decision_at"], "entry", a["entry_ts"], a["entry_px"], a["state"],
              "net", a["net_pct"], "mfe", a["mfe_pct"], "t3", a["t_plus3"], "t5", a["t_plus5"])


if __name__ == "__main__":
    main()
