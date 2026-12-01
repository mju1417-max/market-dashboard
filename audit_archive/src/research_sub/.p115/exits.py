"""P115 — 사전 확정 청산 후보 비교 (동일 표본·동일 비용). mode=ro.

청산 후보는 모두 '이전 라운드에서 이미 사전 확정된' 규격만 쓴다:
  E0 현행      : 120분 만기(+50%/-50% 배리어 사실상 미발동) = 원장 청산가
  E1 TP4      : +4% 터치시 익절, 손절 없음, 120분
  E2 TP5      : +5%
  E3 TP6      : +6%
  E4 트레일3%  : 고점 대비 -3% 이탈시 청산 (95차 사전 고정 후보)
  E5 TP2/SL1.5 : 95차 사전 고정 후보
  E6 시간손절45: 45분 도달시 청산 (95차)
  E7 60분청산  : 60분 (p108 후보)
"""
import json, os, sqlite3, statistics, datetime, collections

HERE = os.path.dirname(os.path.abspath(__file__))
WS = os.path.dirname(os.path.dirname(HERE))
DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
COSTS = [0.326, 0.506]


def load_bars():
    con = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
    bars = {}
    for m, ts, o, h, l, c in con.execute("SELECT market, ts_utc, open, high, low, close FROM candles_1m ORDER BY market, ts_utc"):
        ep = int(datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc).timestamp())
        bars.setdefault(m, []).append((ep, o, h, l, c))
    return bars


def sim(t, bl, kind):
    """반환: gross%(체결가 기준, 비용 전)."""
    e, x, ep = t["entry_epoch"], t["exit_epoch"], t["entry_price"]
    win = [b for b in bl if e < b[0] <= x]
    if not win:
        return (t["exit_price"] / ep - 1) * 100
    if kind == "E0":
        return (t["exit_price"] / ep - 1) * 100
    if kind == "E7":                     # 60분 청산
        cut = e + 3600
        w = [b for b in win if b[0] <= cut]
        px = w[-1][4] if w else t["exit_price"]
        return (px / ep - 1) * 100
    if kind == "E6":                     # 45분 시간손절
        cut = e + 2700
        w = [b for b in win if b[0] <= cut]
        px = w[-1][4] if w else t["exit_price"]
        return (px / ep - 1) * 100
    if kind in ("E1", "E2", "E3"):
        tp = {"E1": 4.0, "E2": 5.0, "E3": 6.0}[kind]
        tgt = ep * (1 + tp / 100)
        for b in win:
            if b[2] >= tgt:
                return tp
        return (t["exit_price"] / ep - 1) * 100
    if kind == "E5":                     # TP2 / SL1.5
        tgt, stp = ep * 1.02, ep * 0.985
        for b in win:
            o, h, l = b[1], b[2], b[3]
            if o <= stp:
                return (o / ep - 1) * 100
            if l <= stp:
                return -1.5
            if o >= tgt:
                return (o / ep - 1) * 100
            if h >= tgt:
                return 2.0
        return (t["exit_price"] / ep - 1) * 100
    if kind == "E4":                     # 트레일 3%
        peak = ep
        trail = 0.97
        for b in win:
            o, h, l = b[1], b[2], b[3]
            stop = peak * trail
            if o <= stop:                # 갭 하락
                return (o / ep - 1) * 100
            if l <= stop:
                return (stop / ep - 1) * 100
            if h > peak:
                peak = h
        return (t["exit_price"] / ep - 1) * 100
    return None


def main():
    trades = json.load(open(os.path.join(HERE, "trades.json")))["trades"]
    bars = load_bars()
    kinds = ["E0", "E1", "E2", "E3", "E4", "E5", "E6", "E7"]
    out = {"generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
           "specs": {"E0": "120분 만기(원장)", "E1": "TP4/손절없음/120분", "E2": "TP5/손절없음/120분",
                     "E3": "TP6/손절없음/120분", "E4": "트레일3%/120분", "E5": "TP2/SL1.5/120분",
                     "E6": "45분 시간손절", "E7": "60분 시간청산"},
           "samples": {}}
    for label, sub in (("all_path", [t for t in trades if t["path_ok"]]),
                       ("cov075", [t for t in trades if t["path_ok"] and t["cov"] >= 0.75]),
                       ("cov090", [t for t in trades if t["path_ok"] and t["cov"] >= 0.9])):
        res = {}
        gross = {k: [] for k in kinds}
        for t in sub:
            for k in kinds:
                gross[k].append({"g": sim(t, bars.get(t["symbol"], []), k), "t": t})
        for C in COSTS:
            d = {}
            for k in kinds:
                v = [x["g"] - C for x in gross[k]]
                w = [a for a in v if a > 0]
                l = [a for a in v if a <= 0]
                d[k] = {"n": len(v), "mean": round(statistics.mean(v), 4),
                        "median": round(statistics.median(v), 4), "win": round(len(w) / len(v) * 100, 2),
                        "pf": round(sum(w) / -sum(l), 3) if l else None,
                        "sd": round(statistics.pstdev(v), 3),
                        "se": round(statistics.pstdev(v) / len(v) ** 0.5, 4)}
            d["_best"] = max((k for k in kinds), key=lambda k: d[k]["mean"])
            res[f"cost_{C}"] = d
        out["samples"][label] = {"n": len(sub), "arms": res}
    json.dump(out, open(os.path.join(HERE, "exits.json"), "w"), ensure_ascii=False, indent=1)
    for label, v in out["samples"].items():
        print("==", label, "n", v["n"])
        for C in COSTS:
            print("  cost", C)
            for k in kinds:
                b = v["arms"][f"cost_{C}"][k]
                print(f"   {k:3s} {out['specs'][k]:22s} n {b['n']} mean {b['mean']:+.4f} med {b['median']:+.4f} win {b['win']:.1f} pf {b['pf']} se {b['se']}")


if __name__ == "__main__":
    main()
