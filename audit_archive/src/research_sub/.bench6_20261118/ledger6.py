#!/usr/bin/env python3
"""장부 실신호(api_recv_ts) 기준 선행시간 버킷·Precision·Recall — 읽기 전용."""
import bisect
import json
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
OUT = Path(__file__).resolve().parent
LEDGERS = {
    "UPBIT_S1": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/forward_trades.json", "upbit"),
    "UPBIT_GEN2": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/forward_trades_gen2.json", "upbit"),
    "UPBIT_GEN3": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/forward_trades_gen3.json", "upbit"),
    "KR_S3": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades.json", "kr"),
    "KR_S16": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json", "kr"),
    "KR_VCP": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json", "kr"),
    "US_S3": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades.json", "us"),
    "US_GEN16": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json", "us"),
}
DBPATH = {
    "upbit": WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "kr": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "us": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}
COL = {"upbit": ("market", True), "kr": ("symbol", False), "us": ("symbol", False)}


def parse_kst(s):
    if not s:
        return None
    s = str(s)[:19]
    return int(datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def signals_of(track):
    path, mkt = LEDGERS[track]
    d = json.loads(path.read_text(encoding="utf-8"))
    out = []
    for bucket in ("closed", "open", "pending", "signals"):
        for it in d.get(bucket, []) or []:
            sym = it.get("symbol")
            se = it.get("signal_bar_epoch") or parse_kst(it.get("signal_bar_ts"))
            if not sym or not se:
                continue
            rec = it.get("api_recv_ts")
            ce = it.get("signal_confirmed_epoch") or parse_kst(rec)
            out.append(dict(id=it.get("id"), symbol=sym, bar=int(se),
                            recv=parse_kst(rec), conf=int(ce) if ce else None,
                            bucket=bucket, has_recv=bool(rec)))
    # 중복 제거(id)
    seen, uniq = set(), []
    for s in out:
        if s["id"] in seen:
            continue
        seen.add(s["id"])
        uniq.append(s)
    return mkt, uniq


def main():
    ev = {m: json.loads((OUT.parent / ".bench5_20261118" / ("events_%s.json" % m)).read_text(encoding="utf-8"))
          for m in ("upbit", "kr", "us")}
    # 사건 dict: symbol -> [(ts, dense15, kind)]
    evmap = {}
    for m, lst in ev.items():
        for e in lst:
            if e.get("noise") or e["kind"] != "intraday":
                continue
            evmap.setdefault((m, e["symbol"]), []).append(e["ts_epoch"])
    # dense15 판정: 종목 봉 시각 집합
    dense = {}
    for m in ("upbit", "kr", "us"):
        col, text = COL[m]
        syms = sorted({e["symbol"] for e in ev[m] if not e.get("noise") and e["kind"] == "intraday"})
        con = sqlite3.connect("file:%s?mode=ro" % DBPATH[m], uri=True)
        for s in syms:
            q = "SELECT ts_utc FROM candles_1m WHERE %s = ?" % col
            rows = [r[0] for r in con.execute(q, (s,))]
            if text:
                tss = {int(datetime.strptime(str(r)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for r in rows}
            else:
                tss = {int(float(r)) for r in rows}
            dense[(m, s)] = tss
        con.close()

    def is_d15(m, sym, t):
        tss = dense.get((m, sym), set())
        return (t - 900) in tss and (t - 600) in tss and (t - 300) in tss

    res = {"tracks": {}, "by_market": {}}
    cover = {"signals": 0, "has_recv": 0, "has_conf": 0}
    for track in LEDGERS:
        mkt, sigs = signals_of(track)
        for s in sigs:
            cover["signals"] += 1
            cover["has_recv"] += int(s["has_recv"])
            cover["has_conf"] += int(s["conf"] is not None)
        # 트랙 시작 이후 사건만
        start = min([s["bar"] for s in sigs], default=None)
        evs = []
        for (m, sym), ts_list in evmap.items():
            if m != mkt:
                continue
            for t in ts_list:
                if start is None or t >= start:
                    evs.append((sym, t))
        # 선행 버킷 (봉 시각 / 수신 시각)
        buckets = {"bar": {k: 0 for k in (5, 10, 15, 30)}, "avail": {k: 0 for k in (5, 10, 15, 30)}}
        hit_signals = {"bar": {k: 0 for k in (5, 10, 15, 30)}, "avail": {k: 0 for k in (5, 10, 15, 30)}}
        after, none_, sig_ev_within60 = 0, 0, 0
        tp_any = 0
        for s in sigs:
            sym = s["symbol"]
            cand = sorted(t for ss, t in evs if ss == sym)
            if not cand:
                none_ += 1
                continue
            for mode in ("bar", "avail"):
                t0 = s["bar"] if mode == "bar" else (s["recv"] or s["bar"])
                for k in (5, 10, 15, 30):
                    j = bisect.bisect_left(cand, t0 + k * 60)
                    if j < len(cand) and cand[j] <= t0 + 60 * 60:
                        hit_signals[mode][k] += 1
            # 발생 후 감지: 수신이 사건 이후 30분 이내
            t0 = s["recv"] or s["bar"]
            j = bisect.bisect_left(cand, t0 - 30 * 60)
            if j < len(cand) and cand[j] <= t0:
                after += 1
            elif any(t0 <= t <= t0 + 3600 for t in cand):
                sig_ev_within60 += 1
        n_sig = len(sigs)
        # 사건별 재현율 (dense15 사건 기준)
        ev_d15 = [(sym, t) for sym, t in evs if is_d15(mkt, sym, t)]
        rec = {k: 0 for k in (5, 10, 15, 30)}
        rec_avail = {k: 0 for k in (5, 10, 15, 30)}
        for sym, t in ev_d15:
            sl = sorted(s["bar"] for s in sigs if s["symbol"] == sym)
            sa = sorted((s["recv"] or s["bar"]) for s in sigs if s["symbol"] == sym)
            for k in (5, 10, 15, 30):
                j = bisect.bisect_right(sl, t - k * 60)
                if j > 0 and sl[j - 1] >= t - 3600:
                    rec[k] += 1
                j = bisect.bisect_right(sa, t - k * 60)
                if j > 0 and sa[j - 1] >= t - 3600:
                    rec_avail[k] += 1
        res["tracks"][track] = {
            "market": mkt, "signals": n_sig, "signals_with_recv": sum(1 for s in sigs if s["has_recv"]),
            "events_after_start": len(evs), "events_d15": len(ev_d15),
            "hit_signals_bar": hit_signals["bar"], "hit_signals_avail": hit_signals["avail"],
            "pct_signals_bar": {k: round(100 * v / n_sig, 1) if n_sig else None for k, v in hit_signals["bar"].items()},
            "pct_signals_avail": {k: round(100 * v / n_sig, 1) if n_sig else None for k, v in hit_signals["avail"].items()},
            "after_event_signals": after, "within60_signals": sig_ev_within60, "no_event_signals": none_,
            "recall_events_bar_pct": {k: round(100 * rec[k] / len(ev_d15), 1) if ev_d15 else None for k in rec},
            "recall_events_avail_pct": {k: round(100 * rec_avail[k] / len(ev_d15), 1) if ev_d15 else None for k in rec_avail},
            "recall_counts_bar": rec, "recall_counts_avail": rec_avail,
        }
    res["field_coverage"] = cover
    # 시장 합산
    for mkt in ("upbit", "kr", "us"):
        tot = [v for v in res["tracks"].values() if v["market"] == mkt]
        res["by_market"][mkt] = {
            "signals": sum(t["signals"] for t in tot),
            "events_after_start": sum(t["events_after_start"] for t in tot),
            "events_d15_note": "트랙별 중복 포함 합",
            "hit_signals_bar": {k: sum(t["hit_signals_bar"][k] for t in tot) for k in (5, 10, 15, 30)},
            "hit_signals_avail": {k: sum(t["hit_signals_avail"][k] for t in tot) for k in (5, 10, 15, 30)},
            "after_event_signals": sum(t["after_event_signals"] for t in tot),
            "no_event_signals": sum(t["no_event_signals"] for t in tot),
        }
    (OUT / "ledger6_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("field_coverage", "by_market")}, ensure_ascii=False, indent=1))
    for t, v in res["tracks"].items():
        print(t, v["signals"], "sig", v["events_after_start"], "ev", v["events_d15"], "d15",
              "bar5/15:", v["pct_signals_bar"][5], v["pct_signals_bar"][15],
              "avail5/15:", v["pct_signals_avail"][5], v["pct_signals_avail"][15],
              "after:", v["after_event_signals"], "none:", v["no_event_signals"],
              "recall15 bar/avail:", v["recall_events_bar_pct"][15], v["recall_events_avail_pct"][15])


if __name__ == "__main__":
    main()
