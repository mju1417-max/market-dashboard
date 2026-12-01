#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 과업2 선행 분석: 업비트 1분봉에서 '5분 창 +5%' 급등 사건을 뽑아
   (1) 사건 전 데이터가 제때 손에 있었는지(bar_receipts 수신 지연),
   (2) 기존 추천/전조 원장이 그 종목을 언제 잡았는지(rec_live.db),
   (3) 그 결과를 급등 전 포착 / 상승 중 포착 / 사후 감지 / 미포착으로 분류한다.
읽기 전용. 산출: .p101c/events_<tag>.json
"""
from __future__ import annotations
import json, sqlite3, sys, datetime
from pathlib import Path

ROOT = Path("<WORKSPACE>")
OUT = ROOT / "research" / ".p101c"
UP_DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
REC_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
KST = datetime.timezone(datetime.timedelta(hours=9))

SINCE = "2026-11-25T00:00:00"   # KST
UNTIL = "2026-11-28T19:40:00"
JUMP_PCT = 5.0
WINDOW_MIN = 5
MERGE_MIN = 15


def ep(s):
    return int(datetime.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load_bars(con, lo_ep, hi_ep):
    lo_utc = datetime.datetime.fromtimestamp(lo_ep, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_utc = datetime.datetime.fromtimestamp(hi_ep, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    rows = con.execute(
        "SELECT market, ts_utc, ts_kst, open, high, low, close, volume FROM candles_1m"
        " WHERE ts_utc>=? AND ts_utc<=? ORDER BY market, ts_utc", (lo_utc, hi_utc)).fetchall()
    out = {}
    for mk, ts_utc, ts_kst, o, h, l, c, v in rows:
        out.setdefault(mk, []).append((ts_kst, float(o), float(h), float(l), float(c), float(v)))
    return out


def main(tag="r1"):
    lo, hi = ep(SINCE), ep(UNTIL)
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    bars = load_bars(con, lo, hi)
    print("symbols", len(bars), "bars", sum(len(v) for v in bars.values()))

    # 수신 시각 맵: (symbol, bar_ts_ep) -> received_at
    rcv = {}
    for sym, bts, rat in con.execute(
            "SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<=?", (lo - 3600, hi + 3600)):
        rcv[(sym, int(bts))] = int(rat)
    print("receipts", len(rcv))

    events = []
    for sym, arr in bars.items():
        arr.sort()
        ts = [ep(x[0]) for x in arr]
        cl = [x[4] for x in arr]
        for i in range(WINDOW_MIN, len(arr)):
            if ts[i] - ts[i - 1] > 120:      # 1분 연속이 아니면 5분 창을 신뢰하지 않는다
                continue
            base = cl[i - WINDOW_MIN]
            if base <= 0:
                continue
            ret5 = (cl[i] / base - 1.0) * 100.0
            if ret5 < JUMP_PCT:
                continue
            # 사건 시작 = 이전 봉에서 아직 미달이던 첫 봉
            j = i - 1
            prev_ret5 = None
            if j - WINDOW_MIN >= 0 and ts[j] - ts[j - 1] <= 120:
                pb = cl[j - WINDOW_MIN]
                prev_ret5 = (cl[j] / pb - 1.0) * 100.0 if pb else None
            if prev_ret5 is not None and prev_ret5 >= JUMP_PCT:
                continue                      # 이미 사건 진행 중
            # 사건 구간: 이후 계속 +5% 이상 유지되는 끝까지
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
            events.append(dict(symbol=sym, start_ts=ts[i], start_px=cl[i], base_px=base,
                               ret5_pct=round(ret5, 3), end_ts=ts[end],
                               peak_px=max(x[2] for x in arr[i:end + 1]),
                               peak_ts=ts[max(range(i, end + 1), key=lambda z: arr[z][2])]))
    # 같은 종목 15분 내 병합
    events.sort(key=lambda e: (e["symbol"], e["start_ts"]))
    merged = []
    for e in events:
        if merged and merged[-1]["symbol"] == e["symbol"] and e["start_ts"] - merged[-1]["end_ts"] <= MERGE_MIN * 60:
            m = merged[-1]
            m["end_ts"] = max(m["end_ts"], e["end_ts"])
            m["peak_px"] = max(m["peak_px"], e["peak_px"])
            m["n_hits"] = m.get("n_hits", 1) + 1
            continue
        e["n_hits"] = 1
        merged.append(e)
    print("raw", len(events), "merged", len(merged))

    # 사건 전 데이터 가용성: t_start 직전 5분 봉의 수신 시각
    def pre_avail(sym, t_start):
        got = []
        for m in range(1, 6):
            bts = t_start - m * 60
            if (sym, bts) in rcv:
                got.append(rcv[(sym, bts)])
        if not got:
            return None, None
        # 마지막 선행 봉이 손에 들어온 시각
        return max(got), t_start - max(got)     # (가용 시각, 선행 초)

    # 추천 원장
    con2 = sqlite3.connect("file:%s?mode=ro" % REC_DB, uri=True)
    con2.row_factory = sqlite3.Row
    recs = {}
    for r in con2.execute("SELECT rec_id, market, symbol, signal_ts, recommend_ts, tier, data_provenance"
                          " FROM recommendation WHERE market='UP'"):
        recs.setdefault(r["symbol"], []).append(dict(r))
    st = {}
    for r in con2.execute("SELECT * FROM rec_state WHERE market='UP'"):
        st[r["rec_id"]] = dict(r)
    ev_rows = {}
    for r in con2.execute("SELECT rec_id, MIN(decision_ts) decision_ts, MIN(first_received_ts) first_received_ts"
                          " FROM rec_state WHERE market='UP' GROUP BY rec_id"):
        ev_rows[r["rec_id"]] = dict(r)

    # GEN3 원장 원본(decision_epoch)
    gen3 = json.loads((ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
                       / "forward_trades_gen3.json").read_text(encoding="utf-8"))
    g3 = {}
    for key in ("closed", "open", "pending"):
        for r in (gen3.get(key) or []):
            g3.setdefault(r.get("symbol"), []).append(dict(
                decision_epoch=r.get("decision_epoch") or r.get("signal_bar_epoch"),
                signal_bar_epoch=r.get("signal_bar_epoch"),
                first_received_epoch=r.get("first_received_epoch"),
                close=r.get("signal_bar_close"), status=key))

    for e in merged:
        sym, t0 = e["symbol"], e["start_ts"]
        avail, lead = pre_avail(sym, t0)
        e["pre_avail_ts"] = avail
        e["pre_lead_sec"] = lead                       # >0: 사건 전에 이미 갖고 있었다
        e["pre_timely"] = bool(lead is not None and lead > 0)
        # 추천/전조
        cands = [r for r in (recs.get(sym) or [])
                 if r["signal_ts"] and t0 - 3600 <= int(r["signal_ts"]) <= t0 + 1800]
        cands.sort(key=lambda r: int(r["signal_ts"]))
        pick = None
        for r in cands:
            rt = st.get(r["rec_id"]) or {}
            valid_until = rt.get("valid_until") or (int(r["signal_ts"]) + 900)
            entry = dict(rec_id=r["rec_id"], signal_ts=int(r["signal_ts"]), tier=r["tier"],
                         prov=r["data_provenance"], valid_until=valid_until,
                         recom_ts=rt.get("decision_ts") or rt.get("judged_at"),
                         recv_lag=rt.get("recv_lag_sec"), state=rt.get("state"))
            if entry["recom_ts"] and entry["recom_ts"] < t0 and valid_until >= t0:
                pick = ("pre", entry)
                break
            if entry["recom_ts"] and t0 <= entry["recom_ts"] <= e["end_ts"]:
                pick = pick if pick and pick[0] == "pre" else ("during", entry)
            if pick is None:
                pick = ("post", entry)
        e["rec"] = dict(stage=pick[0], **(pick[1] or {})) if pick else None
        # GEN3 원장(신호 자체)
        g = [x for x in (g3.get(sym) or []) if x["decision_epoch"] and t0 - 3600 <= int(x["decision_epoch"]) <= t0 + 1800]
        e["gen3"] = min(g, key=lambda x: int(x["decision_epoch"])) if g else None
    (OUT / ("events_%s.json" % tag)).write_text(json.dumps(dict(
        window=[SINCE, UNTIL], jump_pct=JUMP_PCT, window_min=WINDOW_MIN, events=merged),
        ensure_ascii=False, indent=1), encoding="utf-8")
    # 요약
    from collections import Counter
    print("stage:", Counter((e["rec"] or {}).get("stage", "none") for e in merged))
    print("pre_timely:", Counter(e["pre_timely"] for e in merged))
    print("gen3 in ±:", Counter(bool(e["gen3"]) for e in merged))
    cross = Counter(((e["rec"] or {}).get("stage", "none"), e["pre_timely"]) for e in merged)
    for k, v in sorted(cross.items(), key=lambda x: -x[1]):
        print("  ", k, v)
    print("saved", OUT / ("events_%s.json" % tag))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "r1")
