#!/usr/bin/env python3
"""독립 기준 급등 사건 추출 v3 — 3개 1분봉 DB를 mode=ro 로 읽어 +5% 사건을 직접 센다.

정의
  세션 = 같은 종목 봉 사이 간격이 10분을 넘으면 끊긴 것으로 본다.
  (1) 개장 갭 사건: 세션 첫 봉 종가가 직전 세션 마지막 봉 종가 대비 +5% 이상
  (2) 장중 급등 사건: 세션 안에서 종가가 4~6분 전 봉 종가 대비 +5% 이상 (첫 봉)
      · 같은 종목 30분 쿨다운으로 지속 급등은 1건으로 병합
  · 가격 하한(한국 1,000원·미국 $1·업비트 10원) 미만은 'noise' 로 표시(제외 아님)

사건마다 사전 상태를 함께 기록한다(놓친 급등 분석용):
  ret60_at_event — 그 세션 안에서 60분 전 봉 대비 수익률(%)
  ret15_at_event — 15분 전 봉 대비 수익률(%)
  sess_pos — 그 세션 고가·저가 대비 현재가 위치(0=저점, 1=고점)
  vol_15m_x_60m — 최근 15분 거래량 / 최근 60분 거래량 비율

출력: events_<market>.json + events_summary.json
"""
import json
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
OUT = Path(__file__).resolve().parent
WS = Path("<WORKSPACE>")

DBS = {
    "upbit": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", "market", "text"),
    "kr": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "symbol", "epoch"),
    "us": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "symbol", "epoch"),
}
NOISE_FLOOR = {"upbit": 10.0, "kr": 1000.0, "us": 1.0}
COOLDOWN_SEC = 1800
SESSION_GAP_SEC = 600
REF_LO, REF_HI = 240, 360


def kst(epoch):
    return datetime.fromtimestamp(epoch, KST).strftime("%Y-%m-%dT%H:%M:%S")


def ctx_at(bars, i, sess_start_idx):
    """사건봉 i 기준 사전 상태."""
    ts, close = bars[i][0], bars[i][1]
    def close_before(sec):
        for j in range(i - 1, max(sess_start_idx - 1, i - 121), -1):
            if bars[j][0] <= ts - sec:
                return bars[j][1]
        return None
    c60 = close_before(3600)
    c15 = close_before(900)
    sess = bars[sess_start_idx:i + 1]
    hi = max(b[3] for b in sess) if sess else None
    lo = min(b[4] for b in sess) if sess else None
    pos = round((close - lo) / (hi - lo), 3) if hi and lo and hi > lo else None
    v15 = sum(b[2] for b in bars[i - 15:i])
    v60 = sum(b[2] for b in bars[i - 60:i])
    return {
        "ret60_pct": round((close / c60 - 1) * 100, 2) if c60 else None,
        "ret15_pct": round((close / c15 - 1) * 100, 2) if c15 else None,
        "sess_pos": pos,
        "vol_15m_x_60m": round((v15 / 15.0) / (v60 / 60.0), 2) if v60 else None,
        "bars_in_session_before": i - sess_start_idx,
    }


def extract_with_hl(market):
    path, col, tstype = DBS[market]
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    con.execute("PRAGMA query_only=1")
    events = []
    stats = {"symbols": 0, "bars": 0, "sessions": 0, "no_ref": 0}
    cur = con.execute('SELECT %s, ts_utc, close, volume, high, low FROM candles_1m ORDER BY 1, 2' % col)
    sym = None
    bars = []

    def flush(sym, bars):
        if not bars:
            return
        stats["symbols"] += 1
        stats["bars"] += len(bars)
        idx_of = {b[0]: i for i, b in enumerate(bars)}
        sess_start = [0]
        for i in range(1, len(bars)):
            if bars[i][0] - bars[i - 1][0] > SESSION_GAP_SEC:
                sess_start.append(i)
        stats["sessions"] += len(sess_start)
        sess_of = [0] * len(bars)
        k = 0
        for i in range(len(bars)):
            if k + 1 < len(sess_start) and i >= sess_start[k + 1]:
                k += 1
            sess_of[i] = sess_start[k]
        for si in sess_start[1:]:
            i = si
            prev_close = bars[i - 1][1]
            if prev_close <= 0:
                continue
            r = bars[i][1] / prev_close - 1.0
            if r >= 0.05:
                e = {"market": market, "symbol": sym, "ts_epoch": bars[i][0], "ts_kst": kst(bars[i][0]),
                     "kind": "gap", "r5_pct": round(r * 100, 2), "close": bars[i][1],
                     "ref_close": prev_close, "noise": bars[i][1] < NOISE_FLOOR[market],
                     "prev_session_last_kst": kst(bars[i - 1][0])}
                e.update(ctx_at(bars, i, i))
                events.append(e)
        last_ev = None
        for i, (ts, close, _v, _h, _l) in enumerate(bars):
            if close <= 0:
                continue
            ref = ref_idx = None
            for back in range(REF_HI, REF_LO - 1, -60):
                j = idx_of.get(ts - back)
                if j is not None:
                    ref, ref_idx = bars[j][1], j
                    break
            if ref is None or ref <= 0:
                stats["no_ref"] += 1
                continue
            if sess_of[ref_idx] != sess_of[i]:
                continue
            r = close / ref - 1.0
            if r < 0.05:
                continue
            if last_ev is not None and ts - last_ev < COOLDOWN_SEC:
                continue
            last_ev = ts
            e = {"market": market, "symbol": sym, "ts_epoch": ts, "ts_kst": kst(ts),
                 "kind": "intraday", "r5_pct": round(r * 100, 2), "close": close,
                 "ref_close": ref, "noise": close < NOISE_FLOOR[market]}
            e.update(ctx_at(bars, i, sess_of[i]))
            events.append(e)

    for row in cur:
        s, tsu, close, vol, high, low = row
        ts = int(datetime.strptime(str(tsu)[:19], "%Y-%m-%dT%H:%M:%S")
                 .replace(tzinfo=timezone.utc).timestamp()) if tstype == "text" else int(float(tsu))
        if s != sym:
            if sym is not None:
                flush(sym, bars)
            sym, bars = s, []
        if close and close > 0:
            bars.append((ts, float(close), float(vol or 0), float(high or close), float(low or close)))
    flush(sym, bars)
    con.close()
    return events, stats


def main():
    t0 = time.time()
    summary = {}
    for market in ("upbit", "kr", "us"):
        ev, st = extract_with_hl(market)
        ev.sort(key=lambda e: e["ts_epoch"])
        (OUT / ("events_%s.json" % market)).write_text(json.dumps(ev, ensure_ascii=False), encoding="utf-8")
        clean = [e for e in ev if not e["noise"]]
        summary[market] = {
            "symbols_with_bars": st["symbols"], "bars": st["bars"], "sessions": st["sessions"],
            "events_all": len(ev), "events_non_noise": len(clean),
            "intraday_non_noise": sum(1 for e in clean if e["kind"] == "intraday"),
            "gap_non_noise": sum(1 for e in clean if e["kind"] == "gap"),
            "noise_events": len(ev) - len(clean),
            "range": [kst(min(e["ts_epoch"] for e in ev)), kst(max(e["ts_epoch"] for e in ev))] if ev else None,
            "by_day": {},
            "no_ref_bars": st["no_ref"],
        }
        for e in ev:
            d = e["ts_kst"][:10]
            b = summary[market]["by_day"].setdefault(d, {"intraday": 0, "gap": 0, "noise": 0})
            b["noise" if e["noise"] else e["kind"]] += 1
        print(market, json.dumps({k: v for k, v in summary[market].items() if k != "by_day"}, ensure_ascii=False), flush=True)
    summary["_elapsed_sec"] = round(time.time() - t0, 1)
    (OUT / "events_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
