#!/usr/bin/env python3
"""86차 트랙C — 사전포착/늦은 신호/데이터 공백 분류 + 급등 분모(보존 표본 vs 전체 사건).

읽기 전용. 산출물 research/.p86_track_c/artifacts/rec_class.json

정의(보고서에 그대로 적는다)
  · knowable bar: 1분봉이 있고, 최초 수신(received_at)이 봉 시각 +600초 이내
  · onset: 직전 60분 종가 최저 대비 +5%를 처음 넘은 봉
  · 사전포착(PRE): 결정 이후 120분 안에 onset이 처음 나타남
  · 늦은 신호(LATE): 결정 직전 60분 안에 onset이 이미 있었음
  · 데이터 공백(GAP): 결정 이후 600초 안에 knowable bar가 없음
  · 급등 없음(NONE): 위 어디에도 해당 없음
"""
from __future__ import annotations

import json
import os
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ART = f"{ROOT}/research/.p86_track_c/artifacts"
os.makedirs(ART, exist_ok=True)
CUT = int(datetime(2026, 11, 26, 4, 0, tzinfo=KST).timestamp())
CUT_PREV = int(datetime(2026, 11, 25, 4, 0, tzinfo=KST).timestamp())
CUT_BATCH = CUT + 120
LOAD_FROM = int(datetime(2026, 11, 22, 0, 0, tzinfo=KST).timestamp())
LOAD_TO = int(datetime(2026, 11, 26, 6, 30, tzinfo=KST).timestamp())
AVAIL = 600

MKT = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", text=True, surge=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/surge_patterns.json"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", text=False, surge=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/surge_patterns.json"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", text=False, surge=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/surge_patterns.json"),
}


def epoch(text):
    return int(datetime.fromisoformat(text).timestamp())


def load_series(mkt):
    cfg = MKT[mkt]
    c = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True, timeout=180)
    c.execute("pragma busy_timeout=180000")
    c.execute("pragma temp_store=memory")
    key = cfg["key"]
    if cfg["text"]:
        q = (f"select {key}, ts_utc, close from candles_1m where ts_kst >= ? and ts_kst <= ? "
             f"order by {key}, ts_utc")
        args = (datetime.fromtimestamp(LOAD_FROM, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                datetime.fromtimestamp(LOAD_TO, KST).strftime("%Y-%m-%dT%H:%M:%S"))
    else:
        q = f"select {key}, ts_utc, close from candles_1m where ts_utc >= ? and ts_utc <= ? order by {key}, ts_utc"
        args = (LOAD_FROM, LOAD_TO)
    bars = {}
    n = 0
    for k, ts, close in c.execute(q, args):
        t = epoch(ts) if cfg["text"] else int(ts)
        bars.setdefault(k, []).append((t, close))
        n += 1
    # receipts(수신 시각)
    rq = ("select market, bar_ts, min(received_at) from bar_receipts group by 1,2"
          if cfg["text"] else
          "select symbol, bar_ts, min(received_at) from bar_receipts group by 1,2")
    rec = {}
    for k, bts, ra in c.execute(rq):
        rec[(k, int(bts))] = ra
    c.close()
    return bars, rec, n


def knowable(t, rec, k):
    """True=600초 내 수신, False=지연 수신, None=영수증 없음(가정: 수신됐다고 본다)."""
    ra = rec.get((k, t))
    if ra is None:
        return None
    return ra - t <= AVAIL


def onsets(series, rec, k, text):
    """+5% onset 목록(직전 60분 종가 최저 대비). knowable 봉만 사용."""
    out = []
    closes = []
    for ts, cl in series:
        kn = knowable(ts, rec, k)
        closes.append((ts, cl, kn is not False))
    from collections import deque
    dq = deque()      # (ts, close) 단조 증가 → 창 최저값
    vd = deque()      # 유효 봉 ts
    for ts, cl, kn in closes:
        # 시간 기준 창: 직전 60분
        while vd and vd[0] < ts - 3600:
            vd.popleft()
        while dq and dq[0][0] < ts - 3600:
            dq.popleft()
        if not kn or cl is None:
            continue
        # 최소 30분 이상의 이력이 있어야 판정
        if vd and (ts - vd[0]) >= 1800 and dq:
            lo = dq[0][1]
            if lo > 0 and cl >= lo * 1.05:
                out.append({"ts": ts, "close": cl, "low60": lo, "jump": round((cl / lo - 1) * 100, 2)})
        while dq and dq[-1][1] >= cl:
            dq.pop()
        dq.append((ts, cl))
        vd.append(ts)
    # 연속 onset(같은 급등 국면)은 첫 봉 하나로 접는다(60분 이내 중복 제거)
    ep = []
    for o in out:
        if ep and o["ts"] - ep[-1]["ts"] <= 3600:
            ep[-1]["n"] = ep[-1].get("n", 1) + 1
            ep[-1]["max_jump"] = max(ep[-1].get("max_jump", ep[-1]["jump"]), o["jump"])
            continue
        ep.append(dict(o))
    return ep


def classify(decision, series, rec, k, text, on):
    if not (LOAD_FROM <= decision <= LOAD_TO):
        return "OUT", None, None
    future = [o for o in on if decision < o["ts"] <= decision + 7200]
    past = [o for o in on if decision - 3600 <= o["ts"] <= decision]
    # 데이터 공백: 결정 이후 600초 안에 knowable 봉이 있는가
    anytime = [t for t, _ in series if knowable(t, rec, k) is not False and decision <= t <= decision + 600] if series else []
    if not anytime:
        return "GAP", None, (past[-1] if past else None)
    if past:
        return "LATE", (future[0] if future else None), past[-1]
    if future:
        return "PRE", future[0], None
    return "NONE", None, None


def trade_sets():
    """분류 대상 거래/신호 집합."""
    sets = {}

    # 1) P78 Shadow — 창 12건 + 전체
    c = sqlite3.connect(f"file:{ROOT}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db?mode=ro",
                        uri=True)
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute(
        "select e.sig_id, s.market, s.symbol, s.decision_ts, s.first_received_ts, s.entry_delay_sec,"
        " e.net_after_cost, e.reason, e.settled_at from exits e join signals s on s.sig_id=e.sig_id")]
    c.close()
    for r in rows:
        r["d"] = int(r["decision_ts"])
        r["settled"] = epoch(r["settled_at"])
        r["pnl"] = r["net_after_cost"]
    sets["P78_window12"] = [r for r in rows if CUT_PREV <= r["settled"] < CUT_BATCH]
    sets["P78_all44"] = rows

    # 2) 사전등록 P1/P2
    c = sqlite3.connect(f"file:{ROOT}/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db?mode=ro",
                        uri=True)
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute(
        "select ledger_id, event_id, strategy_id, symbol, decision_at, first_received_at, net_return,"
        " exit_reason from ledger")]
    c.close()
    for r in rows:
        r.update(market="UP", d=epoch(r["decision_at"]), pnl=r["net_return"])
    sets["P1P2_9"] = rows

    # 3) UP 시간대 Shadow(사전등록 3쌍)
    c = sqlite3.connect(f"file:{ROOT}/scheduled-actions/🔬-up-시간대-shadow-전진/state/time_gate_shadow.db?mode=ro",
                        uri=True)
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute("select * from orders where state='CLOSED'")]
    c.close()
    for r in rows:
        r.update(market="UP", d=int(r["entry_ts"]), pnl=r["net"])
    sets["TG_prereg3"] = [r for r in rows if r["pre_reg"] == 1 and r["arm"] == "A"]
    sets["TG_all4"] = [r for r in rows if r["arm"] == "A"]

    # 4) GEN3 최근 24시간
    d = json.load(open(f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"))
    rows = []
    for r in d.get("closed") or []:
        if not r.get("settled_at"):
            continue
        st = epoch(r["settled_at"])
        if CUT_PREV <= st < CUT_BATCH:
            rows.append({"market": "UP", "symbol": r["symbol"], "d": int(r["decision_epoch"]),
                         "pnl": r.get("pnl_pct"), "reason": r.get("exit_reason"),
                         "id": r.get("id"), "settled": st,
                         "recv_lag_sec": r.get("recv_lag_sec"),
                         "entry_delay_sec": r.get("entry_delay_sec")})
    sets["GEN3_24h"] = rows

    # 5) GEN16 전체
    d = json.load(open(f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json"))
    rows = [{"market": "US", "symbol": r["symbol"], "d": int(r["decision_epoch"]),
             "pnl": r.get("pnl_pct"), "reason": r.get("exit_reason"), "id": r.get("id"),
             "settled": epoch(r["settled_at"]) if r.get("settled_at") else None,
             "recv_lag_sec": r.get("recv_lag_sec"), "entry_delay_sec": r.get("entry_delay_sec")}
            for r in (d.get("closed") or []) if r.get("decision_epoch")]
    sets["GEN16_all"] = rows

    # 6) KR S16 신호(진입 전) — 신호 시점 기준 사전포착 여부
    d = json.load(open(f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json"))
    sig = d.get("signals") or []
    rows = []
    for s in (sig if isinstance(sig, list) else []):
        dt = s.get("signal_date")
        if not dt:
            continue
        d_epoch = int(datetime.strptime(dt + " 15:30", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())
        if not (LOAD_FROM <= d_epoch <= LOAD_TO):
            continue
        rows.append({"market": "KR", "symbol": s.get("symbol"), "d": d_epoch,
                     "pnl": None, "reason": "signal_only", "id": s.get("id")})
    sets["KR_S16_signals"] = rows
    return sets


def events_from_db(mkt, bars, rec, text, lo, hi):
    ev = []
    for k, series in bars.items():
        on = onsets(series, rec, k, text)
        for o in on:
            if lo <= o["ts"] <= hi:
                ev.append({"market": mkt, "symbol": k, **o})
    # 30분 클러스터 병합
    ev.sort(key=lambda x: (x["symbol"], x["ts"]))
    merged = []
    for e in ev:
        prev = next((m for m in reversed(merged) if m["symbol"] == e["symbol"]), None)
        if prev and e["ts"] - prev["last_ts"] <= 1800:
            prev["n_hits"] = prev.get("n_hits", 1) + 1
            prev["max_jump_pct"] = max(prev["max_jump_pct"], e["jump"])
            prev["last_ts"] = e["ts"]
        else:
            merged.append({"market": mkt, "symbol": e["symbol"], "start_ts": e["ts"],
                           "n_hits": 1, "max_jump_pct": e["jump"], "last_ts": e["ts"]})
    return ev, merged


def retained_events(mkt, lo, hi):
    d = json.load(open(MKT[mkt]["surge"]))
    out = []
    for s in d.get("surges") or []:
        t = epoch(s["detected_at"])
        if lo <= t <= hi:
            out.append({"market": mkt, "symbol": s.get("market") or s.get("symbol") or s.get("code"),
                        "start_ts": t, "max_jump_pct": s.get("jump_pct_since_prev")})
    # 30분 병합
    out.sort(key=lambda x: (x["symbol"], x["start_ts"]))
    merged = []
    for e in out:
        prev = next((m for m in reversed(merged) if m["symbol"] == e["symbol"]), None)
        if prev and e["start_ts"] - prev["start_ts"] <= 1800:
            prev["n_hits"] += 1
            prev["max_jump_pct"] = max(prev["max_jump_pct"], e["max_jump_pct"])
        else:
            merged.append({**e, "n_hits": 1})
    return len(out), merged


def main():
    res = {"kind": "p86_track_c_rec_class", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "window": {"from_kst": datetime.fromtimestamp(CUT_PREV, KST).isoformat(),
                      "to_kst": datetime.fromtimestamp(CUT_BATCH, KST).isoformat()},
           "definitions": {"knowable": "received_at - bar_ts <= 600초",
                           "onset": "직전 60분 종가 최저 대비 +5% 첫 돌파",
                           "PRE": "결정 후 120분 내 onset", "LATE": "결정 직전 60분 내 onset",
                           "GAP": "결정 후 600초 내 knowable 봉 없음", "NONE": "급등 없음"},
           "markets": {}, "sets": {}}
    sets = trade_sets()
    for mkt in ("UP", "US", "KR"):
        cfg = MKT[mkt]
        bars, rec, nb = load_series(mkt)
        ev, merged = events_from_db(mkt, bars, rec, cfg["text"], CUT_PREV, CUT_BATCH)
        ret_n, ret_m = retained_events(mkt, CUT_PREV, CUT_BATCH)
        res["markets"][mkt] = {
            "bars_loaded": nb, "symbols_loaded": len(bars), "receipts_in_db": len(rec),
            "derived_events_raw": len(ev), "derived_events_unique30m": len(merged),
            "retained_log_rows_in_window": ret_n, "retained_events_unique30m": len(ret_m),
            "derived_events": merged[:400],
        }
        # 거래 집합 분류
        for name, rows in sets.items():
            use = [r for r in rows if r["market"] == mkt]
            if not use:
                continue
            cls = {"PRE": [], "LATE": [], "GAP": [], "NONE": [], "OUT": []}
            detail = []
            on_cache = {}
            for r in use:
                k = r["symbol"]
                series = bars.get(k) or []
                if k not in on_cache:
                    on_cache[k] = onsets(series, rec, k, cfg["text"]) if series else []
                on = on_cache[k]
                c, f_on, p_on = classify(r["d"], series, rec, k, cfg["text"], on)
                if isinstance(r.get("recv_lag_sec"), (int, float)) and r["recv_lag_sec"] > AVAIL:
                    c = "GAP"
                cls[c].append(r)
                detail.append({"recv_lag_sec": r.get("recv_lag_sec"), "id": r.get("id") or r.get("sig_id") or r.get("ledger_id") or r.get("event_id"),
                               "symbol": k, "decision": datetime.fromtimestamp(r["d"], KST).isoformat(timespec="minutes"),
                               "class": c, "pnl": r.get("pnl"),
                               "future_onset": datetime.fromtimestamp(f_on["ts"], KST).isoformat(timespec="minutes") if f_on else None,
                               "past_onset": datetime.fromtimestamp(p_on["ts"], KST).isoformat(timespec="minutes") if p_on else None,
                               "lead_min": round((f_on["ts"] - r["d"]) / 60, 1) if f_on else None})
            def agg(rs):
                xs = [r.get("pnl") for r in rs if isinstance(r.get("pnl"), (int, float))]
                return {"n": len(rs), "mean_pnl": round(sum(xs) / len(xs), 4) if xs else None,
                        "sum_pnl": round(sum(xs), 4) if xs else None}
            res["sets"].setdefault(name, {})[mkt] = {
                "n": len(use), "n_in_window": len(use) - len(cls["OUT"]),
                "counts": {k: len(v) for k, v in cls.items() if k != "OUT"},
                "out_of_window": len(cls["OUT"]),
                "pre": agg(cls["PRE"]), "late": agg(cls["LATE"]), "gap": agg(cls["GAP"]), "none": agg(cls["NONE"]),
                "detail": detail,
            }
        # 포착률: 파생 사건 중 결정(추천/거래)이 60분 전에 있었던 비율
        decs = {}
        for name, rows in sets.items():
            for r in rows:
                if r["market"] == mkt:
                    decs.setdefault(r["symbol"], []).append(r["d"])
        cap = 0
        caps = []
        for e in merged:
            ds = [d for d in decs.get(e["symbol"], []) if e["start_ts"] - 3600 <= d <= e["start_ts"]]
            if ds:
                cap += 1
                caps.append(e["symbol"])
        res["markets"][mkt]["captured_events_by_track_decisions"] = cap
        res["markets"][mkt]["capture_rate_derived"] = round(cap / len(merged) * 100, 2) if merged else None
    p = f"{ART}/rec_class.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    for name, per in res["sets"].items():
        print(name, {m: (v["n"], v["counts"], v["pre"]["mean_pnl"], v["late"]["mean_pnl"]) for m, v in per.items()})
    for m, v in res["markets"].items():
        print(m, {k: v[k] for k in ("derived_events_unique30m", "retained_log_rows_in_window",
                                    "retained_events_unique30m", "capture_rate_derived")})
    print("→", p)


if __name__ == "__main__":
    main()
