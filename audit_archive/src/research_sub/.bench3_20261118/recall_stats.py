#!/usr/bin/env python3
"""놓친 급등 분석 + 신호 지연 통계 → recall_stats.json"""
import json
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
WS = Path("<WORKSPACE>")
STATE = {
    "upbit": WS / "scheduled-actions/📈-업비트-모의투자-분석/state",
    "kr": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
    "us": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
}
LEDGERS = {
    "upbit": ["forward_trades.json", "forward_trades_gen2.json", "forward_trades_gen3.json"],
    "kr": ["forward_trades.json", "forward_trades_kr_s16.json", "forward_trades_kr_vcp.json"],
    "us": ["forward_trades.json", "forward_trades_gen16.json"],
}


def ep(iso):
    if not iso:
        return None
    s = str(iso).replace("+09:00", "").replace("Z", "")
    try:
        return int(datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
    except ValueError:
        return None


def lag_stats():
    out = {}
    for market, files in LEDGERS.items():
        for f in files:
            p = STATE[market] / f
            d = json.loads(p.read_text(encoding="utf-8"))
            lags = []
            for bucket in ("pending", "open", "closed"):
                for it in d.get(bucket) or []:
                    a = ep(it.get("signal_bar_ts"))
                    b = ep(it.get("api_recv_ts")) or ep(it.get("signal_confirmed_at"))
                    if a and b:
                        lags.append((b - a) / 60.0)
            if lags:
                out[d.get("track")] = {"n": len(lags), "median_min": round(statistics.median(lags), 1),
                                       "p90_min": round(sorted(lags)[int(len(lags) * 0.9)], 1),
                                       "max_min": round(max(lags), 1)}
    return out


def time_bucket(ts_kst):
    hm = ts_kst[11:16]
    h, m = int(hm[:2]), int(hm[3:])
    t = h * 60 + m
    if t < 10 * 60:
        return "00-10시"
    if t < 12 * 60:
        return "10-12시"
    if t < 15 * 60:
        return "12-15시"
    if t < 18 * 60:
        return "15-18시"
    return "18-24시"


def main():
    rep = json.loads((HERE / "recall_report.json").read_text(encoding="utf-8"))
    out = {"confirmation_lag": lag_stats(), "markets": {}}
    for market in ("upbit", "kr", "us"):
        events = [e for e in json.loads((HERE / ("events_%s.json" % market)).read_text(encoding="utf-8"))
                  if not e["noise"]]
        r = rep[market]
        # 판정 가능 사건 재구성(recall2 와 같은 규칙)
        missed = r["missed"]
        intrad = [e for e in events if e["kind"] == "intraday"]
        gaps = [e for e in events if e["kind"] == "gap"]
        m = {
            "missed_intraday": len(missed),
            "missed_by_hour": {},
            "missed_ret60": {"down_2pct_or_more": 0, "flat": 0, "up_2pct_or_more": 0, "unknown": 0},
            "missed_sess_pos": {"low<=0.3": 0, "mid": 0, "high>=0.7": 0, "unknown": 0},
            "missed_vol_ratio": {"x>=3": 0, "1<=x<3": 0, "x<1": 0, "unknown": 0},
            "missed_surge_alert": sum(1 for x in missed if x.get("surge_alert")),
            "all_intraday_ret60": {"down_2pct_or_more": 0, "flat": 0, "up_2pct_or_more": 0, "unknown": 0},
            "all_intraday_sess_pos": {"low<=0.3": 0, "mid": 0, "high>=0.7": 0, "unknown": 0},
        }
        for x in missed:
            m["missed_by_hour"][time_bucket(x["ts_kst"])] = m["missed_by_hour"].get(time_bucket(x["ts_kst"]), 0) + 1
            ret = x.get("ret60_pct")
            if ret is None:
                m["missed_ret60"]["unknown"] += 1
            elif ret <= -2:
                m["missed_ret60"]["down_2pct_or_more"] += 1
            elif ret >= 2:
                m["missed_ret60"]["up_2pct_or_more"] += 1
            else:
                m["missed_ret60"]["flat"] += 1
            pos = x.get("sess_pos")
            if pos is None:
                m["missed_sess_pos"]["unknown"] += 1
            elif pos <= 0.3:
                m["missed_sess_pos"]["low<=0.3"] += 1
            elif pos >= 0.7:
                m["missed_sess_pos"]["high>=0.7"] += 1
            else:
                m["missed_sess_pos"]["mid"] += 1
            vr = x.get("vol_15m_x_60m")
            if vr is None:
                m["missed_vol_ratio"]["unknown"] += 1
            elif vr >= 3:
                m["missed_vol_ratio"]["x>=3"] += 1
            elif vr >= 1:
                m["missed_vol_ratio"]["1<=x<3"] += 1
            else:
                m["missed_vol_ratio"]["x<1"] += 1
        for x in intrad:
            ret = x.get("ret60_pct")
            if ret is None:
                m["all_intraday_ret60"]["unknown"] += 1
            elif ret <= -2:
                m["all_intraday_ret60"]["down_2pct_or_more"] += 1
            elif ret >= 2:
                m["all_intraday_ret60"]["up_2pct_or_more"] += 1
            else:
                m["all_intraday_ret60"]["flat"] += 1
            pos = x.get("sess_pos")
            if pos is None:
                m["all_intraday_sess_pos"]["unknown"] += 1
            elif pos <= 0.3:
                m["all_intraday_sess_pos"]["low<=0.3"] += 1
            elif pos >= 0.7:
                m["all_intraday_sess_pos"]["high>=0.7"] += 1
            else:
                m["all_intraday_sess_pos"]["mid"] += 1
        m["counts"] = {"intraday_all": len(intrad), "gap_all": len(gaps),
                       "judgeable_intraday": r["judgeable_intraday"], "judgeable_gap": r["judgeable_gap"]}
        m["jump_median_pct"] = round(statistics.median(x["r5_pct"] for x in intrad), 2) if intrad else None
        out["markets"][market] = m
    (HERE / "recall_stats.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
