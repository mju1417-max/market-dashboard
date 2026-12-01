#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 과업2: 급등 사건 1건마다 '우리가 그 사실을 알 수 있었던 시각'과
   '그때의 가격·남은 상승 여지'를 실측해 포착 단계를 나눈다.

정의(고정)
  t0         : 5분 창 +5%를 처음 만든 봉의 시작 시각(KST epoch).
  t_detect   : 그 봉(종가 확정 = t0+60)을 우리가 실제로 받은 시각 = bar_receipts.received_at.
  lag        : t_detect - (t0+60)   ← 봉 마감 대비 우리 지연(초).
  action_lag : t_detect - t0        ← 상승 시작 대비 우리 지연(초). 알림 규약의 900초와 같은 축.
  px_at_detect: t_detect 시점에 우리가 볼 수 있는 마지막 종가(그 봉 이후 봉이 있으면 그 종가).
산출: .p101c/events2_<tag>.json
"""
from __future__ import annotations
import json, sqlite3, sys, datetime, statistics
from pathlib import Path

ROOT = Path("<WORKSPACE>")
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
REC_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
KST = datetime.timezone(datetime.timedelta(hours=9))
SINCE = "2026-11-25T00:00:00"
UNTIL = "2026-11-28T19:40:00"
JUMP_PCT = 5.0
WINDOW_MIN = 5
MERGE_MIN = 15


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def pct(vals, p):
    vals = sorted(v for v in vals if v is not None)
    if not vals:
        return None
    k = min(len(vals) - 1, max(0, int(round(p / 100.0 * (len(vals) - 1)))))
    return vals[k]


def main(tag="r1"):
    lo, hi = ep(SINCE), ep(UNTIL)
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    lo_utc = datetime.datetime.fromtimestamp(lo, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_utc = datetime.datetime.fromtimestamp(hi, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = {}
    for mk, ts_kst, o, h, l, c, v in con.execute(
            "SELECT market, ts_kst, open, high, low, close, volume FROM candles_1m"
            " WHERE ts_utc>=? AND ts_utc<=? ORDER BY market, ts_utc", (lo_utc, hi_utc)):
        bars.setdefault(mk, []).append((ep(ts_kst), float(o), float(h), float(l), float(c), float(v)))
    rcv = {}
    for sym, bts, rat in con.execute(
            "SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<=?",
            (lo - 7200, hi + 7200)):
        rcv[(sym, int(bts))] = int(rat)

    events = []
    for sym, arr in bars.items():
        arr.sort()
        ts = [x[0] for x in arr]
        cl = [x[4] for x in arr]
        hi_ = [x[2] for x in arr]
        for i in range(WINDOW_MIN, len(arr)):
            if ts[i] - ts[i - 1] > 120:
                continue
            base = cl[i - WINDOW_MIN]
            if base <= 0 or (cl[i] / base - 1.0) * 100.0 < JUMP_PCT:
                continue
            if i - 1 - WINDOW_MIN >= 0 and ts[i - 1] - ts[i - 2] <= 120:
                pb = cl[i - 1 - WINDOW_MIN]
                if pb and (cl[i - 1] / pb - 1.0) * 100.0 >= JUMP_PCT:
                    continue
            end = i
            k = i
            while k + 1 < len(arr):
                k += 1
                if ts[k] - ts[k - 1] > 120:
                    break
                b2 = cl[k - WINDOW_MIN]
                if b2 and (cl[k] / b2 - 1.0) * 100.0 >= JUMP_PCT:
                    end = k
                else:
                    break
            pk = max(range(i, min(len(arr), end + 31)), key=lambda z: hi_[z])
            events.append(dict(symbol=sym, start_ts=ts[i], end_ts=ts[end],
                               start_px=cl[i], base_px=base,
                               ret5_pct=round((cl[i] / base - 1.0) * 100.0, 3),
                               end_px=cl[end],
                               peak_px=hi_[pk], peak_ts=ts[pk],
                               n_hits=1))
    events.sort(key=lambda e: (e["symbol"], e["start_ts"]))
    merged = []
    for e in events:
        if merged and merged[-1]["symbol"] == e["symbol"] and e["start_ts"] - merged[-1]["end_ts"] <= MERGE_MIN * 60:
            m = merged[-1]
            m["end_ts"] = max(m["end_ts"], e["end_ts"])
            m["end_px"] = e["end_px"]
            if e["peak_ts"] > m["peak_ts"]:
                m["peak_px"], m["peak_ts"] = e["peak_px"], e["peak_ts"]
            m["n_hits"] += 1
            continue
        merged.append(e)

    con2 = sqlite3.connect("file:%s?mode=ro" % REC_DB, uri=True)
    con2.row_factory = sqlite3.Row
    recs, st = {}, {}
    for r in con2.execute("SELECT rec_id, symbol, signal_ts, recommend_ts, tier, data_provenance"
                          " FROM recommendation WHERE market='UP'"):
        recs.setdefault(r["symbol"], []).append(dict(r))
    for r in con2.execute("SELECT * FROM rec_state WHERE market='UP'"):
        st[r["rec_id"]] = dict(r)
    g3 = {}
    doc = json.loads((ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
                      / "forward_trades_gen3.json").read_text(encoding="utf-8"))
    for key in ("closed", "open", "pending"):
        for r in (doc.get(key) or []):
            g3.setdefault(r.get("symbol"), []).append(dict(
                decision_epoch=r.get("decision_epoch") or r.get("signal_bar_epoch"),
                signal_bar_epoch=r.get("signal_bar_epoch"),
                first_received_epoch=r.get("first_received_epoch"), status=key))

    for e in merged:
        sym, t0 = e["symbol"], e["start_ts"]
        t_close = t0 + 60
        det = rcv.get((sym, t0))
        e["t_detect"] = det
        e["lag_sec"] = (det - t_close) if det else None
        e["action_lag_sec"] = (det - t0) if det else None
        # 사건 전 봉(6분~1분 전)의 수신 지연 = 수집기가 그때 따라가고 있었나
        pre_lags = []
        for m in range(1, 7):
            r_ = rcv.get((sym, t0 - m * 60))
            if r_:
                pre_lags.append(r_ - (t0 - m * 60 + 60))
        e["pre_bar_lag_p50"] = (statistics.median(pre_lags) if pre_lags else None)
        e["pre_data_in_hand"] = bool(pre_lags and statistics.median(pre_lags) <= 180)
        # 탐지 시점에 볼 수 있는 가격(그 봉 종가) → 이후 남은 상승
        px_det = e["start_px"]
        e["rise_left_pct"] = round((e["peak_px"] / px_det - 1.0) * 100.0, 3) if px_det else None
        # 추천/전조 단계
        cands = [r for r in (recs.get(sym) or [])
                 if r["signal_ts"] and t0 - 3600 <= int(r["signal_ts"]) <= e["end_ts"] + 3600]
        cands.sort(key=lambda r: int(r["signal_ts"]))
        pick = None
        for r in cands:
            rt = st.get(r["rec_id"]) or {}
            vt = rt.get("valid_until") or (int(r["signal_ts"]) + 900)
            dts = rt.get("decision_ts") or rt.get("judged_at")
            item = dict(rec_id=r["rec_id"], signal_ts=int(r["signal_ts"]), tier=r["tier"],
                        prov=r["data_provenance"], decision_ts=dts, valid_until=vt,
                        recv_lag=rt.get("recv_lag_sec"), state=rt.get("state"),
                        gate_failing=None)
            if dts and dts < t0 and vt >= t0:
                pick = ("pre", item)
                break
            if dts and t0 <= dts <= e["end_ts"]:
                if not (pick and pick[0] == "pre"):
                    pick = ("during", item)
            elif pick is None:
                pick = ("post", item)
        e["rec"] = dict(stage=pick[0], **pick[1]) if pick else None
        g = [x for x in (g3.get(sym) or [])
             if x["decision_epoch"] and t0 - 3600 <= int(x["decision_epoch"]) <= e["end_ts"] + 1800]
        e["gen3"] = min(g, key=lambda x: int(x["decision_epoch"])) if g else None

    (OUT / ("events2_%s.json" % tag)).write_text(json.dumps(
        dict(window=[SINCE, UNTIL], jump_pct=JUMP_PCT, window_min=WINDOW_MIN, events=merged),
        ensure_ascii=False, indent=1), encoding="utf-8")

    from collections import Counter
    stg = Counter((e["rec"] or {}).get("stage", "none") for e in merged)
    print("events", len(merged), "stage", dict(stg))
    lags = [e["action_lag_sec"] for e in merged]
    print("action_lag(상승시작→우리탐지) p50", pct(lags, 50), "p90", pct(lags, 90), "max", max(x for x in lags if x))
    print("lag(봉마감→수신) p50", pct([e["lag_sec"] for e in merged], 50), "p90", pct([e["lag_sec"] for e in merged], 90))
    print("action_lag≤300", sum(1 for x in lags if x is not None and x <= 300),
          "≤900", sum(1 for x in lags if x is not None and x <= 900),
          ">900", sum(1 for x in lags if x is not None and x > 900))
    print("pre_data_in_hand(수집이 따라가고 있었나)", sum(1 for e in merged if e["pre_data_in_hand"]), "/", len(merged))
    print("pre_bar_lag_p50 분포 p50", pct([e["pre_bar_lag_p50"] for e in merged], 50),
          "p90", pct([e["pre_bar_lag_p50"] for e in merged], 90))
    print("rise_left after detect p50", pct([e["rise_left_pct"] for e in merged], 50),
          "≥3%", sum(1 for e in merged if (e["rise_left_pct"] or 0) >= 3.0),
          "≥1%", sum(1 for e in merged if (e["rise_left_pct"] or 0) >= 1.0))
    print("gen3 signal ±", sum(1 for e in merged if e["gen3"]))
    print("cross:", dict(Counter(((e["rec"] or {}).get("stage", "none"), e["pre_data_in_hand"]) for e in merged)))
    print("saved", OUT / ("events2_%s.json" % tag))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "r1")
