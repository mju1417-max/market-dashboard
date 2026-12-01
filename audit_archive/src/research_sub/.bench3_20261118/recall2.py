#!/usr/bin/env python3
"""사전 탐지율(Recall) v2 — 독립 급등 사건 × 실제 장부 신호 + 동시(5분 스냅샷) 감지 비교.

window 정의
  장중 급등 사건: 신호가 사건 5/10/15분 전 창 [T-Δ, T) 에 있으면 '사전 포착'
  개장 갭 사건: 사건 전 20시간 안(직전 세션 포함)의 신호를 '사전 포착'으로 별도 집계
  · bar   = signal_bar_ts 기준 (봉 시각)
  · avail = max(signal_bar_ts, api_recv_ts) 기준 (그 순간 실제로 알 수 있었던 시각)
"""
import json
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
WS = Path("<WORKSPACE>")
WINDOWS = (5, 10, 15)
GAP_LOOKBACK = 20 * 3600

STATE = {
    "upbit": WS / "scheduled-actions/📈-업비트-모의투자-분석/state",
    "kr": WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
    "us": WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
}
LEDGERS = {
    "upbit": [("UPBIT_S1", "forward_trades.json"), ("UPBIT_GEN2", "forward_trades_gen2.json"),
              ("UPBIT_GEN3", "forward_trades_gen3.json")],
    "kr": [("KR_S3", "forward_trades.json"), ("KR_S16", "forward_trades_kr_s16.json"),
           ("KR_VCP", "forward_trades_kr_vcp.json")],
    "us": [("US_S3", "forward_trades.json"), ("US_GEN16", "forward_trades_gen16.json")],
}
DAILY_TRACKS = {"KR_S16", "KR_VCP"}
DAILY_SIGNAL_HOUR = 15.5   # 일봉 트랙 신호는 15:30 종가 확정 시점으로 본다


def ep(iso):
    if not iso:
        return None
    s = str(iso).replace("+09:00", "").replace("Z", "")
    try:
        return int(datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
    except ValueError:
        try:
            return int(datetime.strptime(s[:10], "%Y-%m-%d").replace(tzinfo=KST).timestamp()) + 15 * 3600 + 1800
        except ValueError:
            return None


def load_signals():
    out = {}
    for market, items in LEDGERS.items():
        for track, fname in items:
            p = STATE[market] / fname
            if not p.exists():
                continue
            d = json.loads(p.read_text(encoding="utf-8"))
            started = ep(d.get("forward_started_at"))
            recs = []
            seen = set()

            def add(sym, sts, ats, status, src):
                if not sym or sts is None:
                    return
                k = (sym, sts)
                if k in seen:
                    return
                seen.add(k)
                recs.append({"symbol": sym, "signal_ts": sts, "avail_ts": ats or sts,
                             "status": status, "src": src})

            if track in DAILY_TRACKS:
                for bucket in ("pending", "open", "closed", "signals"):
                    for it in (d.get(bucket) or []):
                        if not isinstance(it, dict):
                            continue
                        sd = it.get("signal_date")
                        if not sd:
                            continue
                        sts = ep(str(sd) + "T15:30:00")
                        add(it.get("symbol"), sts, sts, it.get("status") or bucket, bucket)
            else:
                for bucket in ("pending", "open", "closed"):
                    for it in (d.get(bucket) or []):
                        if not isinstance(it, dict):
                            continue
                        sts = ep(it.get("signal_bar_ts"))
                        recv = ep(it.get("api_recv_ts")) or ep(it.get("signal_confirmed_at"))
                        ats = max([x for x in (sts, recv) if x], default=None)
                        add(it.get("symbol"), sts, ats, it.get("status") or bucket, bucket)
            out.setdefault(market, {})[track] = {"started": started, "records": recs,
                                                "state_file": fname,
                                                "forward_started_at": d.get("forward_started_at")}
    return out


def load_surges(market):
    p = STATE[market] / "surge_patterns.json"
    if not p.exists():
        return []
    d = json.loads(p.read_text(encoding="utf-8"))
    out = []
    for s in d.get("surges", []) or []:
        ts = ep(s.get("detected_at"))
        sym = s.get("market") or s.get("symbol") or s.get("code")
        if market == "kr":
            sym = str(s.get("code") or "")[:6]
        if ts and sym:
            out.append({"symbol": str(sym), "ts": ts})
    return out


def kr_key(sym):
    """이벤트 심볼(.KS/.KQ)과 장부 심볼(6자리)을 같은 키로."""
    return str(sym)[:6] if "." in str(sym) else str(sym)


def near_bars(market, symbols, lo, hi):
    p = STATE[market] / ("upbit_1m.db" if market == "upbit" else "%s_1m.db" % market)
    col = "market" if market == "upbit" else "symbol"
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    out = {}
    q = "SELECT %s, ts_utc FROM candles_1m WHERE %s IN (%s) AND ts_utc >= ? AND ts_utc <= ?" % (
        col, col, ",".join("?" * len(symbols)))
    if market == "upbit":
        lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        for s, t in con.execute(q, list(symbols) + [lo_s, hi_s]):
            ts = int(datetime.strptime(t[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
            out.setdefault(s, set()).add(ts)
    else:
        for s, t in con.execute(q, list(symbols) + [lo, hi]):
            out.setdefault(s, set()).add(int(t))
    con.close()
    return out


def main():
    sigs = load_signals()
    report = {}
    for market in ("upbit", "kr", "us"):
        events = [e for e in json.loads((HERE / ("events_%s.json" % market)).read_text(encoding="utf-8"))
                  if not e["noise"]]
        tracks = sigs.get(market, {})
        keyf = kr_key if market == "kr" else (lambda s: s)

        idx = {}
        for track, v in tracks.items():
            for r in v["records"]:
                idx.setdefault((track, keyf(r["symbol"])), []).append(r)
        surges = load_surges(market)
        surge_idx = {}
        for s in surges:
            surge_idx.setdefault(keyf(s["symbol"]), []).append(s["ts"])
        surge_cov_start = min((s["ts"] for s in surges), default=None)

        starts = [v["started"] for v in tracks.values() if v["started"]]
        cand = [e for e in events if any(e["ts_epoch"] >= (v["started"] or 10 ** 12) for v in tracks.values())]
        near = near_bars(market, sorted({e["symbol"] for e in cand}),
                         min(e["ts_epoch"] for e in cand) - 1800, max(e["ts_epoch"] for e in cand)) if cand else {}

        res = {
            "events_total_non_noise": len(events),
            "events_in_any_track_window": len(cand),
            "intraday_in_window": sum(1 for e in cand if e["kind"] == "intraday"),
            "gap_in_window": sum(1 for e in cand if e["kind"] == "gap"),
            "coverage_undetermined": 0,
            "judgeable_total": 0,
            "judgeable_intraday": 0,
            "judgeable_gap": 0,
            "recall_intraday": {str(w): {"bar": 0, "avail": 0} for w in WINDOWS},
            "recall_gap": {"bar": 0, "avail": 0},
            "concurrent_5m_snapshot": {"matched": 0, "same_5min_window": 0,
                                       "denominator": 0, "coverage_start_kst": None},
            "by_track": {},
            "tracks": {t: {"started_kst": datetime.fromtimestamp(v["started"], KST).strftime("%Y-%m-%d %H:%M") if v["started"] else None,
                           "records": len(v["records"])} for t, v in tracks.items()},
            "signal_precision": {},
            "missed": [],
        }

        judge = []
        for e in cand:
            if e["kind"] == "intraday":
                b = near.get(e["symbol"], set())
                ok = sum(1 for k in range(1, 6) if e["ts_epoch"] - 60 * k in b)
                if ok < 4:
                    res["coverage_undetermined"] += 1
                    continue
                res["judgeable_intraday"] += 1
            else:
                res["judgeable_gap"] += 1
            judge.append(e)
        res["judgeable_total"] = len(judge)

        for e in judge:
            symk = keyf(e["symbol"])
            hit_tracks = {}
            for tr, v in tracks.items():
                if not v["started"] or e["ts_epoch"] < v["started"]:
                    continue
                recs = idx.get((tr, symk), [])
                h = {}
                for w in WINDOWS:
                    lo = e["ts_epoch"] - 60 * w
                    bar = [r for r in recs if lo <= r["signal_ts"] < e["ts_epoch"]]
                    avail = [r for r in bar if r["avail_ts"] < e["ts_epoch"]]
                    h[str(w)] = {"bar": len(bar), "avail": len(avail),
                                 "lead_min": round((e["ts_epoch"] - max(r["signal_ts"] for r in bar)) / 60.0, 1) if bar else None}
                if e["kind"] == "gap":
                    lo = e["ts_epoch"] - GAP_LOOKBACK
                    bar = [r for r in recs if lo <= r["signal_ts"] < e["ts_epoch"]]
                    avail = [r for r in bar if r["avail_ts"] < e["ts_epoch"]]
                    h["gap"] = {"bar": len(bar), "avail": len(avail)}
                hit_tracks[tr] = h
            e["_hits"] = hit_tracks

            if e["kind"] == "intraday":
                for w in WINDOWS:
                    if any(h[str(w)]["bar"] for h in hit_tracks.values()):
                        res["recall_intraday"][str(w)]["bar"] += 1
                    if any(h[str(w)]["avail"] for h in hit_tracks.values()):
                        res["recall_intraday"][str(w)]["avail"] += 1
            else:
                if any(h["gap"]["bar"] for h in hit_tracks.values()):
                    res["recall_gap"]["bar"] += 1
                if any(h["gap"]["avail"] for h in hit_tracks.values()):
                    res["recall_gap"]["avail"] += 1

            for tr, h in hit_tracks.items():
                bt = res["by_track"].setdefault(tr, {"judgeable": 0, **{str(w): {"bar": 0, "avail": 0} for w in WINDOWS}})
                bt["judgeable"] += 1
                for w in WINDOWS:
                    if h[str(w)]["bar"]:
                        bt[str(w)]["bar"] += 1
                    if h[str(w)]["avail"]:
                        bt[str(w)]["avail"] += 1

            # 동시 감지(5분 스냅샷 급등 알림)
            sts = surge_idx.get(symk, [])
            # 급등 알림 파일은 상한(200/300건)으로 오래된 항목이 잘리므로,
            # 첫 기록 이후 사건만 '동시 감지' 분모로 센다.
            if surge_cov_start is not None and e["ts_epoch"] >= surge_cov_start:
                res["concurrent_5m_snapshot"]["denominator"] += 1
                if any(e["ts_epoch"] - 60 <= t <= e["ts_epoch"] + 360 for t in sts):
                    res["concurrent_5m_snapshot"]["matched"] += 1
                if any(e["ts_epoch"] - 60 <= t <= e["ts_epoch"] + 60 for t in sts):
                    res["concurrent_5m_snapshot"]["same_5min_window"] += 1

            if not any(h[str(15)]["bar"] for h in hit_tracks.values()) and e["kind"] == "intraday":
                res["missed"].append({
                    "symbol": e["symbol"], "ts_kst": e["ts_kst"], "r5_pct": e["r5_pct"],
                    "close": e["close"], "ret60_pct": e.get("ret60_pct"), "ret15_pct": e.get("ret15_pct"),
                    "sess_pos": e.get("sess_pos"), "vol_15m_x_60m": e.get("vol_15m_x_60m"),
                    "surge_alert": bool(any(e["ts_epoch"] - 60 <= t <= e["ts_epoch"] + 360 for t in sts)),
                })

        # 신호 → 급등 적중(정밀도 방향): 신호 발생 후 60분 내 +5% 사건이 있었나
        ev_by_sym = {}
        for e in events:
            ev_by_sym.setdefault(keyf(e["symbol"]), []).append(e["ts_epoch"])
        for tr, v in tracks.items():
            recs = v["records"]
            if not recs:
                res["signal_precision"][tr] = {"signals": 0}
                continue
            hit = 0
            for r in recs:
                later = ev_by_sym.get(keyf(r["symbol"]), [])
                if any(r["signal_ts"] < t <= r["signal_ts"] + 3600 for t in later):
                    hit += 1
            res["signal_precision"][tr] = {"signals": len(recs), "event_within_60m": hit,
                                           "rate_pct": round(hit / len(recs) * 100, 1)}
        res["concurrent_5m_snapshot"]["coverage_start_kst"] = (
            datetime.fromtimestamp(surge_cov_start, KST).strftime("%Y-%m-%d %H:%M") if surge_cov_start else None)
        report[market] = res
        print(market, json.dumps({k: v for k, v in res.items() if k != "missed"}, ensure_ascii=False), flush=True)
    (HERE / "recall_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
