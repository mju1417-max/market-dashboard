#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_ws_feature_bridge.py — 연구용 WebSocket 1분봉 → 54차 특징 계산 연결 실측검증 (신뢰성 3항)

무엇을 검증하나
  운영 5분 REST 수집 DB(`upbit_1m.db`)만 쓰는 현재 특징 경로를, **독립 연구용 Public WebSocket 1분봉**
  과 연결했을 때 (a) 값이 완전히 같은가, (b) 봉 마감 후 얼마나 빨리 쓸 수 있는가(수집기 대비),
  (c) REST 호출·429 증가가 0인가를 실제 수신으로 측정한다. 운영 수집기는 읽기만 한다.

경로 설계(MergedBars 방식)
  · 과거 이력(2일 특징 창)은 수집기 DB에서 **읽기 전용**으로 시드한다. 1분봉 몇 분치를 WS로만 모아
    2일 특징을 만들 수는 없기 때문이다(정직한 한계).
  · 마지막 봉(들)은 WS가 우선한다. `p54_track_b_precursor_chasing.fresh_rows` 가 쓰는 `_db_bars`
    를 병합 함수로 대체하므로 **특징 정의를 한 줄도 바꾸지 않는다**.

실행
  python3 research/p55_ws_feature_bridge.py --seconds 150 --top 24
  python3 research/p55_ws_feature_bridge.py --analyze-only

결과: research/.p55_diag/p55_ws_feature_bridge_20261122.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R  # noqa: E402  (경로·상수·배치조회 재사용)

OUT = RES / ".p55_diag" / "p55_ws_feature_bridge_20261122.json"
RAW = RES / ".p55_ws_bridge" / "ws_bars.jsonl"
SESSIONS = RES / ".p55_ws_bridge" / "sessions.jsonl"
WS_URL = "wss://api.upbit.com/websocket/v1"


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tmp.replace(p)


def top_symbols(n=24):
    """최근 1시간 거래대금 상위 n 종목(수집기 DB 읽기 전용)."""
    con = R.connect_ro()
    row = con.execute("select max(ts_kst) from candles_1m").fetchone()
    if not row or not row[0]:
        return []
    import datetime as dt
    hi = dt.datetime.strptime(row[0], "%Y-%m-%dT%H:%M:%S")
    lo = (hi - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")
    rows = con.execute(
        "select market, sum(close*volume) v from candles_1m where ts_kst>=? group by market order by v desc limit ?",
        (lo, n)).fetchall()
    con.close()
    return [r[0] for r in rows]


def closed_from_scratch(symbols, seconds=150.0):
    return asyncio.run(_collect_closed(symbols, seconds))


async def _collect_closed(symbols, seconds):
    from websockets.asyncio.client import connect
    last_vals: dict[str, dict] = {}
    last_bar: dict[str, int] = {}
    closed: dict[tuple, dict] = {}
    msg_n, err = 0, []
    t_end = time.time() + seconds
    sub = [{"ticket": "p55-ws-feature-bridge"}, {"type": "candle.1m", "codes": sorted(symbols)},
           {"format": "DEFAULT"}]
    async with connect(WS_URL, open_timeout=8, close_timeout=2, max_size=None) as ws:
        await ws.send(json.dumps(sub))
        while time.time() < t_end:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.8)
            except asyncio.TimeoutError:
                continue
            except Exception as e:  # noqa: BLE001
                err.append("recv:" + type(e).__name__)
                break
            recv = time.time()
            try:
                m = json.loads(raw)
            except Exception:  # noqa: BLE001
                continue
            if m.get("error"):
                err.append(str(m["error"])[:120])
                continue
            if m.get("type") != "candle.1m":
                continue
            msg_n += 1
            code = m.get("code")
            bar_ts = R.parse_iso(m.get("candle_date_time_kst"))
            cur = dict(open=m.get("opening_price"), high=m.get("high_price"), low=m.get("low_price"),
                       close=m.get("trade_price"), volume=m.get("candle_acc_trade_volume"), last_recv=recv,
                       n=(last_vals.get(code) or {}).get("n", 0) + 1)
            prev = last_bar.get(code)
            if prev is not None and bar_ts == prev + 60:
                pv = last_vals.get(code) or {}
                closed[(code, prev)] = dict(symbol=code, bar_ts=prev, open=pv.get("open"), high=pv.get("high"),
                                            low=pv.get("low"), close=pv.get("close"), volume=pv.get("volume"),
                                            close_detected_at=recv, messages=pv.get("n"))
            last_vals[code] = cur
            last_bar[code] = bar_ts
    return dict(closed=closed, messages=msg_n, errors=err, symbols=len(symbols), seconds=seconds)


# ── 특징 계산: DB 시드 + WS 마지막 봉 병합 ─────────────────────────────────
def features(markets, C, ws_bars=None, only_available_by=None):
    """C 회차(as_of=C-60) 특징을 (a) DB만, (b) DB+WS 병합으로 계산한다.

    only_available_by: 주어지면 '그 시각까지 수집기가 실제로 받은 봉'만 쓴다(판단시점 재현).
    """
    m = R.p54()
    prm = R.prec_params()
    cache = R.bulk_bars(markets, C - R.BAR_LOOKBACK_S)
    from_kst = R.iso(C - R.BAR_LOOKBACK_S)[:19]
    receipts = R.receipts_map(C - 4 * 3600)

    def run(cache_x):
        orig = m._db_bars
        m._db_bars = R.patched_db_bars(cache_x)
        try:
            rows = m.fresh_rows(markets, np.array([C], dtype=np.int64), from_kst)
            sc = m.score_fresh(rows, prm) if rows else None
        finally:
            m._db_bars = orig
        return rows, sc

    db_rows, db_sc = run(cache)
    merged = {}
    for mk, rr in cache.items():
        merged[mk] = list(rr)
        if ws_bars and mk in ws_bars:
            w = ws_bars[mk]
            merged[mk] = [r for r in merged[mk] if R.parse_iso(r[0]) != w["bar_ts"]]
            merged[mk].append((R.iso(w["bar_ts"])[:19], w["open"], w["high"], w["low"], w["close"], w["volume"]))
            merged[mk].sort(key=lambda r: r[0])
    ws_rows, ws_sc = run(merged)
    return dict(db=dict(rows=db_rows, sc=db_sc), ws=dict(rows=ws_rows, sc=ws_sc), receipts=receipts)


def analyze(symbols, ws_run, seconds):
    """수집 세션 결과를 수집기 DB·특징 계산과 대조한다."""
    import datetime as dt
    con = R.connect_ro()
    res = dict(at=R.now_iso(), symbols=symbols, seconds=seconds, messages=ws_run["messages"],
               replayed=bool(ws_run.get("replayed")),
               errors=ws_run["errors"], closed_bars=len(ws_run["closed"]), bars=[], feature_checks=[],
               ops_429_before=ops429(), note=None)
    if not ws_run["closed"]:
        res["note"] = "마감 봉을 관측하지 못함(수집 시간이 분 경계를 넘지 못했거나 구독 실패)"
        con.close()
        return res
    by_bar: dict[int, dict] = {}
    for (code, bar_ts), b in sorted(ws_run["closed"].items(), key=lambda kv: (kv[0][1], kv[0][0])):
        ts_kst = R.iso(bar_ts)[:19]
        row = con.execute("select open,high,low,close,volume from candles_1m where market=? and ts_kst=?",
                          (code, ts_kst)).fetchone()
        rcp = con.execute("select received_at from bar_receipts where market=? and bar_ts=?", (code, bar_ts)).fetchone()
        db_vals = list(row) if row else None
        diff = None
        if db_vals:
            diff = max(abs(float(db_vals[i]) - float(b[k])) for i, k in
                       enumerate(("open", "high", "low", "close", "volume")))
        rec = dict(symbol=code, bar_ts=bar_ts, bar_kst=ts_kst, ws_close_detected_at=R.iso(b["close_detected_at"]),
                   ws_latency_s=R.r4(b["close_detected_at"] - (bar_ts + 60), 2), ws_messages=b.get("messages"),
                   collector_has_bar=bool(row), collector_values_equal=(None if diff is None else diff <= 1e-9),
                   value_max_abs_diff=R.r4(diff, 8),
                   collector_receipt_lag_s=(R.r4(rcp[0] - (bar_ts + 60), 1) if rcp else None))
        res["bars"].append(rec)
        by_bar.setdefault(bar_ts, {})[code] = b
    con.close()

    # 회차 특징 계산: 각 마감 봉에 대해 C = bar_ts+60 (그 봉이 as_of 인 회차)
    for bar_ts, ws_map in sorted(by_bar.items())[:4]:
        C = bar_ts + 60
        mk_list = sorted(ws_map)
        got = features(mk_list, C, ws_bars=ws_map)
        dec = C + R.DECISION_LAG_S
        rows_db = {r["market"]: r for r in got["db"]["rows"]}
        rows_ws = {r["market"]: r for r in got["ws"]["rows"]}
        db_order = [r["market"] for r in got["db"]["rows"]]
        ws_order = [r["market"] for r in got["ws"]["rows"]]
        for mk in mk_list:
            a, b = rows_db.get(mk), rows_ws.get(mk)
            keys = ("f_ret_5m", "f_ret_15m", "f_ret_30m", "f_z_vol_5m", "f_range_15m", "a_obs60", "a_tv60_krw")
            db_asof = a.get("as_of") if a else None
            ws_asof = b.get("as_of") if b else None
            db_bar_age = a.get("a_last_age_min") if a else None
            ws_bar_age = b.get("a_last_age_min") if b else None
            # a_last_age_min=0 이면 as_of 봉(C-60)을 그대로 썼다는 뜻. >0 이면 수집기에 그 봉이 없어 되짚은 것
            comparable = bool(a and b and db_bar_age is not None and ws_bar_age is not None
                              and db_bar_age <= 1e-9 and ws_bar_age <= 1e-9)
            diffs = {}
            if comparable:
                for k in keys:
                    if a.get(k) is not None and b.get(k) is not None:
                        diffs[k] = abs(float(a[k]) - float(b[k]))
            rule_ws = rule_db = None
            if got["ws"]["sc"] is not None and mk in ws_order:
                rule_ws = R.r4(float(got["ws"]["sc"]["rule"][ws_order.index(mk)]), 6)
            if got["db"]["sc"] is not None and mk in db_order:
                rule_db = R.r4(float(got["db"]["sc"]["rule"][db_order.index(mk)]), 6)
            rcp = got["receipts"].get((mk, bar_ts))
            res["feature_checks"].append(dict(
                symbol=mk, round_at=R.iso(C), decision_at=R.iso(dec), ws_asof=ws_asof, db_asof=db_asof,
                db_bar_age_min=R.r4(db_bar_age, 1), ws_bar_age_min=R.r4(ws_bar_age, 1),
                comparable_same_asof=comparable,
                availability_gap=(not comparable),
                db_row_present_at_decision=bool(rcp and rcp <= dec),
                collector_receipt_lag_s=(R.r4(rcp - bar_ts - 60, 1) if rcp else None),
                ws_available_before_decision=bool(ws_map[mk]["close_detected_at"] <= dec),
                ws_lag_vs_decision_s=R.r4(ws_map[mk]["close_detected_at"] - dec, 1),
                feature_max_abs_diff=(R.r4(max(diffs.values()), 10) if diffs else None),
                features_compared=sorted(diffs), rule_score_db=rule_db, rule_score_ws=rule_ws,
                db_row=("present" if a else "absent"), ws_row=("present" if b else "absent")))
    res["ops_429_after"] = ops429()
    res["rest_calls_by_bridge"] = 0
    res["summary"] = summarize(res)
    return res


def summarize(res):
    bars = res.get("bars") or []
    fc = res.get("feature_checks") or []
    lat = [b["ws_latency_s"] for b in bars if b.get("ws_latency_s") is not None]
    cl = [b["collector_receipt_lag_s"] for b in bars if b.get("collector_receipt_lag_s") is not None]
    comp = [f for f in fc if f.get("comparable_same_asof")]
    diffs = [f["feature_max_abs_diff"] for f in comp if f.get("feature_max_abs_diff") is not None]

    def pct(v, q):
        v = sorted(v)
        return v[min(len(v) - 1, int(len(v) * q))] if v else None

    return dict(
        closed_bars=len(bars), messages=res.get("messages"), replayed=bool(res.get("replayed")),
        collector_had_bar=sum(1 for b in bars if b.get("collector_has_bar")),
        collector_value_equal=sum(1 for b in bars if b.get("collector_values_equal")),
        ws_latency_s=dict(n=len(lat), p50=pct(lat, 0.5), p90=pct(lat, 0.9), max=max(lat) if lat else None),
        collector_receipt_lag_s=dict(n=len(cl), p50=pct(cl, 0.5), p90=pct(cl, 0.9),
                                     min=min(cl) if cl else None, max=max(cl) if cl else None),
        feature_checks=len(fc), comparable_same_asof=len(comp),
        availability_gaps=sum(1 for f in fc if f.get("availability_gap")),
        ws_available_before_decision=sum(1 for f in fc if f.get("ws_available_before_decision")),
        db_row_present_at_decision=sum(1 for f in fc if f.get("db_row_present_at_decision")),
        feature_max_abs_diff_when_comparable=(max(diffs) if diffs else None),
        rule_score_equal_when_comparable=sum(1 for f in comp if f.get("rule_score_db") == f.get("rule_score_ws")),
        ops_429_before=res.get("ops_429_before"), ops_429_after=res.get("ops_429_after"),
        ops_429_delta=(None if res.get("ops_429_before") is None or res.get("ops_429_after") is None
                       else res["ops_429_after"] - res["ops_429_before"]),
        rest_calls=0)


def ops429():
    try:
        c = json.loads((Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/collector_cursor.json"))
                       .read_text(encoding="utf-8"))
        for k in ("http_429_total", "last_http_429_count"):
            if c.get(k) is not None:
                return int(c[k])
    except Exception:  # noqa: BLE001
        pass
    return None


def load_raw(limit=4000):
    """앞서 수집한 WS 마감 봉(RAW jsonl)을 재분석용으로 읽는다(네트워크 없음)."""
    msgs = 0
    try:
        for ln in SESSIONS.read_text(encoding="utf-8").splitlines():
            try:
                msgs += int((json.loads(ln) or {}).get("messages") or 0)
            except Exception:  # noqa: BLE001
                continue
    except Exception:  # noqa: BLE001
        msgs = 0
    closed = {}
    if not RAW.exists():
        return dict(closed={}, messages=0, errors=["raw_missing"], symbols=0, seconds=0)
    for ln in RAW.read_text(encoding="utf-8").splitlines()[-limit:]:
        try:
            b = json.loads(ln)
        except Exception:  # noqa: BLE001
            continue
        closed[(b["symbol"], int(b["bar_ts"]))] = b
    return dict(closed=closed, messages=(msgs or None), replayed=True, errors=[],
                symbols=len({k[0] for k in closed}), seconds=0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=150.0)
    ap.add_argument("--top", type=int, default=24)
    ap.add_argument("--symbols", default=None)
    ap.add_argument("--analyze-only", action="store_true")
    ap.add_argument("--replay-raw", action="store_true", help="수집 없이 저장된 WS 마감봉(RAW)으로 재분석")
    a = ap.parse_args()
    symbols = ([s.strip() for s in a.symbols.split(",") if s.strip()] if a.symbols
               else top_symbols(a.top))
    run = dict(closed={}, messages=0, errors=[], symbols=len(symbols), seconds=a.seconds)
    if a.replay_raw:
        run = load_raw()
    elif not a.analyze_only:
        run = closed_from_scratch(symbols, a.seconds)
        RAW.parent.mkdir(parents=True, exist_ok=True)
        with open(SESSIONS, "a", encoding="utf-8") as f:
            f.write(json.dumps(dict(at=R.now_iso(), seconds=a.seconds, symbols=len(symbols),
                                    messages=run["messages"], closed_bars=len(run["closed"]),
                                    errors=run["errors"]), ensure_ascii=False) + "\n")
        with open(RAW, "a", encoding="utf-8") as f:
            for (code, bar_ts), b in sorted(run["closed"].items()):
                f.write(json.dumps(dict(b, symbol=code), ensure_ascii=False, default=str) + "\n")
    out = analyze(symbols, run, a.seconds)
    out["replayed"] = bool(run.get("replayed"))
    out["design"] = ("과거 2일 특징 창은 수집기 DB 읽기 전용 시드 + 마지막 봉을 WS 실시간 봉으로 대체(WS 우선). "
                     "특징 계산은 54차 fresh_rows·score_fresh 원본 그대로(정의 변경 0). "
                     "WS 로 2일 이력을 만들 수는 없으므로 완전 독립은 장시간 상시 수신기가 필요하다.")
    save(OUT, out)
    print(json.dumps({k: out[k] for k in ("summary", "errors")}, ensure_ascii=False, indent=1)[:3000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
