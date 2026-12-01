#!/usr/bin/env python3
"""사건 모집단·평가가능 분모 재집계 + 종목별 최초 도착 지연 + 실행시간 분포 (읽기 전용)."""
import bisect
import json
import sqlite3
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
OUT = Path(__file__).resolve().parent
B5 = OUT.parent / ".bench5_20261118"
DB = {"upbit": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", "market", True),
      "kr": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "symbol", False),
      "us": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "symbol", False)}
LED = {"upbit": ["forward_trades.json", "forward_trades_gen2.json", "forward_trades_gen3.json"],
       "kr": ["forward_trades.json", "forward_trades_kr_s16.json", "forward_trades_kr_vcp.json"],
       "us": ["forward_trades.json", "forward_trades_gen16.json"]}
BASE = {"upbit": WS / "scheduled-actions/📈-업비트-모의투자-분석/state",
        "kr": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
        "us": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state"}


def ts_of(v, text):
    if text:
        return int(datetime.strptime(str(v)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
    return int(float(v))


def main():
    res = {}
    # ---- 1) 사건 모집단 & 평가가능 분모
    for mkt, (path, col, text) in DB.items():
        ev = json.loads((B5 / ("events_%s.json" % mkt)).read_text(encoding="utf-8"))
        ev = [e for e in ev if (not e.get("noise")) and e["kind"] == "intraday"]
        # 트랙 시작 (forward_started_at) + 장부 신호 지연 분포
        starts, delays = [], []
        for f in LED[mkt]:
            d = json.loads((BASE[mkt] / f).read_text(encoding="utf-8"))
            fs = d.get("forward_started_at")
            if fs:
                try:
                    starts.append(int(datetime.fromisoformat(str(fs)).timestamp()))
                except Exception:
                    pass
            for bucket in ("closed", "open", "pending"):
                for it in d.get(bucket, []) or []:
                    se = it.get("signal_bar_epoch")
                    if se and it.get("api_recv_ts"):
                        try:
                            r = datetime.fromisoformat(it["api_recv_ts"]).timestamp()
                            delays.append((r - int(se) - 60) / 60.0)
                        except Exception:
                            pass
        start = min(starts) if starts else 0
        syms = {e["symbol"] for e in ev}
        con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
        tss = {}
        for s in syms:
            tss[s] = {ts_of(r[0], text) for r in con.execute("SELECT ts_utc FROM candles_1m WHERE %s = ?" % col, (s,))}
        # 종목별 최초 도착 지연 (fetch_log 기준)
        lag = []
        con.close()
        con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
        q = ("SELECT f.%s, f.last_fetched_at, (SELECT MAX(ts_kst) FROM candles_1m c WHERE c.%s = f.%s) FROM fetch_log f" % (col, col, col))
        rows = list(con.execute(q))
        con.close()
        for s, last, latest in rows:
            if not last or not latest:
                continue
            try:
                l = datetime.fromisoformat(last).timestamp()
                b = datetime.strptime(str(latest)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()
            except Exception:
                continue
            lag.append((l - b - 60) / 60.0)  # 분 단위: 봉 마감 → 마지막 수집 시각
        late = [e for e in ev if e["ts_epoch"] >= start]
        d5 = d15 = d60 = 0
        for e in late:
            t = e["ts_epoch"]; st = tss.get(e["symbol"], set())
            if all((t - k * 60) in st for k in (1, 2, 3, 4)):
                d5 += 1
            if all((t - k * 300) in st for k in (1, 2, 3)):
                d15 += 1
            if (t - 3600) in st:
                d60 += 1
        res.setdefault("population", {})[mkt] = {
            "events_non_noise_intraday": len(ev), "after_track_start": len(late),
            "dense5_4of5": d5, "dense15": d15, "dense60": d60,
            "ledger_signal_delay_min": {"n": len(delays),
                                        "median": round(statistics.median(delays), 1) if delays else None,
                                        "p90": round(float(np.percentile(delays, 90)), 1) if delays else None,
                                        "max": round(max(delays), 1) if delays else None},
            "lag_minutes": {"n": len(lag), "median": round(statistics.median(lag), 1) if lag else None,
                            "p90": round(float(np.percentile(lag, 90)), 1) if lag else None,
                            "p10": round(float(np.percentile(lag, 10)), 1) if lag else None,
                            "max": round(max(lag), 1) if lag else None},
        }
    # ---- 2) 실행시간 분포 (하트비트)
    hb = (BASE["upbit"] / "check_heartbeat.log").read_text(encoding="utf-8").strip().splitlines()
    el = [int(l.split("\t")[-1].rstrip("s")) for l in hb if "\t" in l]
    old = el[:-2] if len(el) > 2 else el
    res["runtime_s"] = {
        "runs": len(el), "all": {"p50": statistics.median(el), "p95": float(np.percentile(el, 95)),
                                 "p99": float(np.percentile(el, 99)), "max": max(el), "min": min(el)},
        "old_version_excl_last2": {"n": len(old), "p50": statistics.median(old),
                                   "p95": float(np.percentile(old, 95)), "max": max(old)},
        "new_version_last2": el[-2:],
    }
    (OUT / "recon6.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
