#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_ws_feature_bridge_v2.py — WS 300종목 특징 독립 전진 비교 (연구버전 ws_300_v2, 제55차 코드감사 P1-2)

무엇이 새로운가(v1 `p55_ws_feature_bridge.py` 대비)
  · 종목 범위: 상위 24 → **활성 300종목**(최근 1시간 거래대금 상위 300, 수집기 DB 읽기 전용).
  · 동일성: 종가 하나가 아니라 **54차 특징 벡터 전부**(f_ret_*, f_z_vol_5m, f_range_15m, f_atr14_pct,
    f_intraday_pos, a_obs60, a_tv60_krw, a_prior_surge30, r_* 전부)와 **규칙점수·게이트 통과**를
    같은 decision_at 기준으로 비교한다.
  · 가용성 전수 증명: 각 특징이 실제로 쓰는 봉 집합을 봉 시각 단위로 **열거**하고(feature_bars),
    그 봉 각각의 수집기 수신시각(first_received_at)이 decision_at 이하인지 개별 판정한다.
    추가로 수신시각이 decision_at 이후인 봉을 제거한 캐시로 특징을 다시 계산해(feature_removal_test)
    값이 달라지지 않는지 확인한다(= 특징이 미수신 봉에 의존하지 않았다는 직접 증거).
  · 원장 분리: 이 연구는 **별도 원장·전략버전(ws_300_v2)** 에 기록하고 5분 Shadow 원장과 합산하지 않는다.
    (research/.p55_ws_300_v2/ws_300_v2_ledger.db, data_provenance='prospective_shadow' 가 아닌 자체 값)
  · 동결 P1·P2 파라미터·프로토타입·5분 Shadow 실행기는 읽기만 한다. 운영 수집기 읽기 전용, REST 0건.

실행
  python3 research/p55_ws_feature_bridge_v2.py --seconds 150 --top 300
  python3 research/p55_ws_feature_bridge_v2.py --analyze-only      # 저장된 WS 마감봉으로 재분석
결과
  research/.p55_diag/p55_ws_feature_bridge_v2_20261122.json
  research/.p55_ws_300_v2/ws_bars.jsonl · ws_300_v2_ledger.db
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R  # noqa: E402  (경로·배치조회·특징연결 재사용, 수정 없음)

OUT = RES / ".p55_diag" / "p55_ws_feature_bridge_v2_20261122.json"
DIR = RES / ".p55_ws_300_v2"
RAW = DIR / "ws_bars.jsonl"
SESSIONS = DIR / "sessions.jsonl"
LEDGER = DIR / "ws_300_v2_ledger.db"
WS_URL = "wss://api.upbit.com/websocket/v1"
STRATEGY_VERSION = "ws_300_v2"
PROV = "ws_feature_research_v2"      # 5분 Shadow(prospective_shadow)와 다른 원장·버전
MAX_ROUNDS = 12                     # 한 번에 분석할 회차 수(수집 세션이 여러 회차를 품을 수 있음)

FEATURE_NAMES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_z_vol_5m", "f_range_15m",
                 "f_range_60m", "f_atr14_pct", "f_intraday_pos", "f_dist_day_low", "a_obs60",
                 "a_tv60_krw", "a_last_age_min", "a_ret5max30", "a_prior_surge30", "r_ret1", "r_ret3",
                 "r_ret5", "r_ret15", "r_ret30", "r_v5v60", "r_tv5v60", "r_rvol30", "r_break_cnt60",
                 "r_since_surge", "r_since_tvspike", "r_range15", "r_atr14", "r_max_ret5_30"]

LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS ws_compare(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at TEXT NOT NULL, strategy_version TEXT NOT NULL, symbol TEXT NOT NULL, round_at TEXT NOT NULL,
  decision_at TEXT NOT NULL, bar_ts TEXT NOT NULL,
  as_of_ws INTEGER, as_of_db INTEGER,
  ws_close_detected_at TEXT, ws_lag_vs_close_s REAL, ws_lag_vs_decision_s REAL,
  collector_receipt_at TEXT, collector_bar_present INTEGER, ws_bar_present INTEGER,
  features_compared INTEGER, feature_max_abs_diff REAL, feature_equal INTEGER,
  rule_db REAL, rule_ws REAL, gate_db INTEGER, gate_ws INTEGER, signal_equal INTEGER,
  bars_checked INTEGER, bars_late INTEGER, removal_equal INTEGER, removal_max_abs_diff REAL,
  data_provenance TEXT NOT NULL, note TEXT
);
CREATE INDEX IF NOT EXISTS ix_wsc_round ON ws_compare(round_at, symbol);
CREATE TRIGGER IF NOT EXISTS trg_wsc_no_delete BEFORE DELETE ON ws_compare
BEGIN SELECT RAISE(ABORT,'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_wsc_no_update BEFORE UPDATE ON ws_compare
BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
"""


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tmp.replace(p)


def top_symbols(n):
    """최근 1시간 거래대금 상위 n 종목(수집기 DB 읽기 전용)."""
    con = R.connect_ro()
    row = con.execute("select max(ts_kst) from candles_1m").fetchone()
    if not row or not row[0]:
        con.close()
        return []
    import datetime as dt
    hi = dt.datetime.strptime(row[0], "%Y-%m-%dT%H:%M:%S")
    lo = (hi - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")
    rows = con.execute("select market, sum(close*volume) v from candles_1m where ts_kst>=? "
                       "group by market order by v desc limit ?", (lo, n)).fetchall()
    con.close()
    return [r[0] for r in rows]


# ── WS 수집(300종목) ────────────────────────────────────────────────────────
async def _collect_chunk(symbols, seconds, tag):
    from websockets.asyncio.client import connect
    last_vals, last_bar, closed = {}, {}, {}
    msg_n, err, t0 = 0, [], time.time()
    t_end = t0 + seconds
    sub = [{"ticket": "p55-ws-300-v2-%s" % tag}, {"type": "candle.1m", "codes": sorted(symbols)},
           {"format": "DEFAULT"}]
    async with connect(WS_URL, open_timeout=10, close_timeout=2, max_size=None) as ws:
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
                       close=m.get("trade_price"), volume=m.get("candle_acc_trade_volume"), n=msg_n)
            prev = last_bar.get(code)
            if prev is not None and bar_ts == prev + 60:
                pv = last_vals.get(code) or {}
                closed[(code, prev)] = dict(symbol=code, bar_ts=prev, open=pv.get("open"), high=pv.get("high"),
                                            low=pv.get("low"), close=pv.get("close"), volume=pv.get("volume"),
                                            close_detected_at=recv, messages=pv.get("n"))
            last_vals[code] = cur
            last_bar[code] = bar_ts
    return closed, msg_n, err


async def _collect_multi(symbols, seconds, conns):
    symbols = sorted(set(symbols))
    if conns <= 1 or len(symbols) <= 60:
        chunks = [symbols]
    else:
        n = min(conns, max(1, len(symbols) // 40))
        chunks = [symbols[i::n] for i in range(n)]
    res = await asyncio.gather(*[_collect_chunk(c, seconds, str(i)) for i, c in enumerate(chunks)],
                               return_exceptions=True)
    closed, msgs, errs, per = {}, 0, [], []
    for i, r in enumerate(res):
        if isinstance(r, Exception):
            errs.append("conn%d:%s" % (i, type(r).__name__))
            continue
        c, m, e = r
        closed.update(c)
        msgs += m
        errs.extend(e[:3])
        per.append(dict(conn=i, symbols=len(chunks[i]), messages=m, closed_bars=len(c), errors=e[:3]))
    return dict(closed=closed, messages=msgs, errors=errs, symbols=len(symbols), seconds=seconds,
                connections=len(chunks), per_connection=per,
                started_at=R.iso(time.time() - seconds), ended_at=R.iso(time.time()))


def collect(symbols, seconds, conns=4):
    return asyncio.run(_collect_multi(symbols, seconds, conns))


def load_raw(limit=20000):
    closed = {}
    if not RAW.exists():
        return dict(closed={}, messages=0, errors=["raw_missing"], symbols=0, seconds=0, replayed=True)
    for ln in RAW.read_text(encoding="utf-8").splitlines()[-limit:]:
        try:
            b = json.loads(ln)
        except Exception:  # noqa: BLE001
            continue
        closed[(b["symbol"], int(b["bar_ts"]))] = b
    return dict(closed=closed, messages=0, errors=[], symbols=len({k[0] for k in closed}),
                seconds=0, replayed=True)


# ── 특징 봉 집합 열거(전수 가용성 증명용) ───────────────────────────────────
def feature_bars(ts, C):
    """54차 fresh_rows 가 각 특징에 쓰는 봉 시각을 feature 이름별로 열거한다(정의 복제가 아니라 인덱스 규칙).

    ts: 정렬된 봉 시작시각 배열(초). C: 회차 기준시각(초). as_of 봉은 C-60(=ts[j]).
    """
    ts = np.asarray(ts, dtype=np.int64)
    j = int(np.searchsorted(ts, C - 60, side="right")) - 1
    if j < 0:
        return {}, None
    def p(w):
        return int(np.searchsorted(ts, C - int(w * 60), side="right")) - 1
    lo60 = int(np.searchsorted(ts, C - 3600, side="left"))
    lo15 = int(np.searchsorted(ts, C - 900, side="left"))
    lo5 = int(np.searchsorted(ts, C - 300, side="left"))
    a0 = max(0, j - 13)
    day = int(ts[j] // 86400)
    day_start = int(np.searchsorted(ts, day * 86400, side="left"))
    rng = lambda a, b: [int(x) for x in range(max(0, a), min(len(ts), b + 1))]
    out = {
        "f_ret_5m": [j, p(5)], "f_ret_15m": [j, p(15)], "f_ret_30m": [j, p(30)], "f_ret_60m": [j, p(60)],
        "r_ret1": [j, p(1)], "r_ret3": [j, p(3)], "r_ret5": [j, p(5)], "r_ret15": [j, p(15)],
        "r_ret30": [j, p(30)],
        "f_z_vol_5m": rng(lo60, j), "a_obs60": rng(lo60, j), "a_tv60_krw": rng(lo60, j),
        "r_v5v60": rng(lo60, j), "r_tv5v60": rng(lo60, j), "r_break_cnt60": rng(lo60, j),
        "f_range_60m": rng(lo60, j), "f_range_15m": rng(lo15, j), "r_range15": rng(lo15, j),
        "f_atr14_pct": rng(a0, j), "r_atr14": rng(a0, j), "r_rvol30": rng(min(lo60, int(np.searchsorted(ts, C - 1800, side="left"))), j),
        "f_intraday_pos": rng(day_start, j), "f_dist_day_low": rng(day_start, j),
        "r_since_tvspike": rng(max(0, j - 59), j), "a_last_age_min": [j],
    }
    for sft in range(6):
        br = C - 300 * sft
        out["a_ret5max30"] = out.get("a_ret5max30", []) + [
            int(np.searchsorted(ts, br - 300, side="right")) - 1,
            int(np.searchsorted(ts, br - 600, side="right")) - 1]
    out["a_prior_surge30"] = out["a_ret5max30"]
    out["f_ret_5m"] = [j, p(5)]
    out = {k: sorted({i for i in v if 0 <= i < len(ts)}) for k, v in out.items()}
    return out, j


def bar_availability(con, market, C, decision_at):
    """수집기 수신시각 기준 가용성 판정: 각 특징이 쓰는 봉이 decision_at 이전에 도착했는지 개별 확인."""
    rows = con.execute("select ts_kst from candles_1m where market=? and ts_kst>=? order by ts_kst",
                       (market, R.iso(C - R.BAR_LOOKBACK_S)[:19])).fetchall()
    if not rows:
        return None
    ts_list = [_ts(r[0]) for r in rows]
    ts = np.array(ts_list, dtype=np.int64)
    recv = {}
    for bt, ra in con.execute("select bar_ts, received_at from bar_receipts where market=? and bar_ts>=?",
                              (market, int(ts[0]))).fetchall():
        recv[int(bt)] = int(ra)
    req, j = feature_bars(ts, C)
    if j is None:
        return None
    per_feat = {}
    late_all = []
    no_rcp_all = []
    for name, idxs in req.items():
        bars = [int(ts[i]) for i in idxs]
        late = [b for b in bars if recv.get(b) is not None and recv[b] > decision_at]
        norcp = [b for b in bars if recv.get(b) is None]
        per_feat[name] = dict(bars=len(bars), late=len(late), no_receipt=len(norcp),
                              late_examples=[R.iso(b) for b in late[:3]],
                              no_receipt_examples=[R.iso(b) for b in norcp[:3]])
        late_all.extend(late)
        no_rcp_all.extend(norcp)
    span = [int(x) for x in range(int(ts[0]), int(ts[j]) + 1, 60)]
    return dict(as_of=int(ts[j]), bar_ts=int(C - 60), bars_in_series=len(ts),
                window_start=int(ts[0]), window_end=int(ts[j]),
                span_bars=len(span),
                span_received_after_decision=sum(1 for b in span if recv.get(b) is not None and recv[b] > decision_at),
                span_missing_receipt=sum(1 for b in span if recv.get(b) is None),
                per_feature=per_feat, features_checked=len(per_feat),
                late_refs=len(set(late_all)), no_receipt_refs=len(set(no_rcp_all)),
                all_available=(not late_all and not no_rcp_all))


# ── 경로별 특징 계산 ────────────────────────────────────────────────────────
_TS_CACHE: dict[str, int] = {}


def _ts(s):
    """'YYYY-MM-DDTHH:MM:SS'(KST) → epoch. 같은 문자열은 한 번만 파싱(300종목×수천봉 대비)."""
    v = _TS_CACHE.get(s)
    if v is None:
        v = int(R.parse_iso(s))
        _TS_CACHE[s] = v
    return v


def fast_patched_db_bars(cache):
    """`p55_prospective_shadow_runner.patched_db_bars` 와 같은 계약의 빠른 버전(문자열 파싱 캐시)."""
    def _db_bars(market, from_kst):
        rr = cache.get(market)
        if not rr:
            return None
        return dict(ts=np.array([_ts(r[0]) for r in rr], dtype=np.int64),
                    open=np.array([r[1] for r in rr], dtype=np.float64),
                    high=np.array([r[2] for r in rr], dtype=np.float64),
                    low=np.array([r[3] for r in rr], dtype=np.float64),
                    close=np.array([r[4] for r in rr], dtype=np.float64),
                    vol=np.array([r[5] for r in rr], dtype=np.float64))
    return _db_bars


def features_for(markets, C, ws_map=None, causal_receipts=None, decision_at=None):
    """(A) DB 원본 (B) 마지막 봉 WS 대체 (C) 수신시각 필터 — 같은 회차·같은 특징 정의."""
    m = R.p54()
    prm = R.prec_params()
    cache = R.bulk_bars(markets, C - R.BAR_LOOKBACK_S)
    from_kst = R.iso(C - R.BAR_LOOKBACK_S)[:19]

    def run(cache_x):
        orig = m._db_bars
        m._db_bars = fast_patched_db_bars(cache_x)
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
        w = (ws_map or {}).get(mk)
        if w:
            merged[mk] = [r for r in merged[mk] if _ts(r[0]) != int(w["bar_ts"])]
            merged[mk].append((R.iso(int(w["bar_ts"]))[:19], w["open"], w["high"], w["low"], w["close"], w["volume"]))
            merged[mk].sort(key=lambda r: r[0])
    ws_rows, ws_sc = run(merged) if ws_map else (None, None)
    causal = None
    if causal_receipts is not None and decision_at is not None:
        filtered = {}
        for mk, rr in cache.items():
            keep = [r for r in rr
                    if (causal_receipts.get((mk, _ts(r[0]))) or 0) <= decision_at]
            filtered[mk] = keep
        causal = run(filtered)
    return dict(db=(db_rows, db_sc), ws=(ws_rows, ws_sc), causal=causal, cache=cache)


def by_symbol(rows, sc):
    if not rows or sc is None:
        return {}, []
    order = [r["market"] for r in rows]
    out = {}
    for i, mk in enumerate(order):
        out[mk] = {k: (float(sc[k][i]) if k in ("rule", "spread", "impact", "depth") else bool(sc[k][i]))
                   for k in ("rule", "gate")}
        out[mk]["row"] = rows[i]
    return out, order


def write_ledger(items, at):
    DIR.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(LEDGER)
    con.executescript(LEDGER_DDL)
    n = 0
    for it in items:
        con.execute(
            "insert into ws_compare(at,strategy_version,symbol,round_at,decision_at,bar_ts,as_of_ws,as_of_db,"
            "ws_close_detected_at,ws_lag_vs_close_s,ws_lag_vs_decision_s,collector_receipt_at,"
            "collector_bar_present,ws_bar_present,features_compared,feature_max_abs_diff,feature_equal,"
            "rule_db,rule_ws,gate_db,gate_ws,signal_equal,bars_checked,bars_late,removal_equal,"
            "removal_max_abs_diff,data_provenance,note) values(" + ",".join("?" * 28) + ")",
            (at, STRATEGY_VERSION, it["symbol"], it["round_at"], it["decision_at"], it["bar_ts"],
             it.get("as_of_ws"), it.get("as_of_db"), it.get("ws_close_detected_at"), it.get("ws_lag_vs_close_s"),
             it.get("ws_lag_vs_decision_s"), it.get("collector_receipt_at"), int(bool(it.get("collector_bar_present"))),
             int(bool(it.get("ws_bar_present"))), it.get("features_compared"), it.get("feature_max_abs_diff"),
             (None if it.get("feature_equal") is None else int(bool(it["feature_equal"]))),
             it.get("rule_db"), it.get("rule_ws"), (None if it.get("gate_db") is None else int(bool(it["gate_db"]))),
             (None if it.get("gate_ws") is None else int(bool(it["gate_ws"]))),
             (None if it.get("signal_equal") is None else int(bool(it["signal_equal"]))),
             it.get("bars_checked"), it.get("bars_late"),
             (None if it.get("removal_equal") is None else int(bool(it["removal_equal"]))),
             it.get("removal_max_abs_diff"), PROV, it.get("note")))
        n += 1
    con.commit()
    con.close()
    return n


def analyze(ws_run, seconds, top_n):
    import datetime as dt
    at = R.now_iso()
    res = dict(at=at, run_tag="p55-ws-feature-bridge/2.0.0", strategy_version=STRATEGY_VERSION,
               requested_symbols=top_n, symbols_ws=int(ws_run.get("symbols") or 0),
               seconds=seconds, messages=ws_run.get("messages"), replayed=bool(ws_run.get("replayed")),
               errors=ws_run.get("errors") or [], closed_bars=len(ws_run.get("closed") or {}),
               ops_429_before=ops429(), items=[], rounds=[], design=None, note=None)
    closed = ws_run.get("closed") or {}
    if not closed:
        res["note"] = "마감 봉을 관측하지 못함(수집 시간이 분 경계를 넘지 못했거나 구독 실패)"
        return res
    con = R.connect_ro()
    by_round = {}
    for (code, bar_ts), b in closed.items():
        by_round.setdefault(int(bar_ts), {})[code] = b
    all_items, rounds = [], []
    for bar_ts in sorted(by_round)[-MAX_ROUNDS:]:
        ws_map = by_round[bar_ts]
        C = int(bar_ts) + 60
        dec = C + R.DECISION_LAG_S
        markets = sorted(ws_map)
        got = features_for(markets, C, ws_map=ws_map, causal_receipts=R.receipts_map(C - 24 * 3600),
                           decision_at=dec)
        db_map, _ = by_symbol(*got["db"])
        ws_rows, _ = by_symbol(*got["ws"])
        causal_rows, _ = by_symbol(*got["causal"]) if got["causal"] else ({}, [])
        cache = got.get("cache") or {}
        nitems = []
        for mk in markets:
            a, b, c, w = db_map.get(mk), ws_rows.get(mk), causal_rows.get(mk), ws_map[mk]
            if not a or not b:
                nitems.append(dict(symbol=mk, round_at=R.iso(C), decision_at=R.iso(dec),
                                   bar_ts=R.iso(bar_ts), ws_bar_present=True, collector_bar_present=bool(a),
                                   note="DB 또는 WS 특징 행 없음(시리즈 부족)"))
                continue
            keys = [k for k in FEATURE_NAMES if a["row"].get(k) is not None and b["row"].get(k) is not None]
            diffs = {k: abs(float(a["row"][k]) - float(b["row"][k])) for k in keys}
            mx = max(diffs.values()) if diffs else None
            db_bars = cache.get(mk) or []
            db_last = R.parse_iso(db_bars[-1][0]) if db_bars else None
            db_age_min = (round((C - (db_last + 60)) / 60.0, 2) if db_last else None)
            comparable = bool(db_last == int(bar_ts))
            bar_val_diff = None
            if comparable:
                row = db_bars[-1]
                bar_val_diff = max(abs(float(row[i]) - float(w[k])) for i, k in
                                   ((1, "open"), (2, "high"), (3, "low"), (4, "close"), (5, "volume")))
            avail = bar_availability(con, mk, C, dec)
            rcp = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                              (mk, int(bar_ts))).fetchone()
            removal_mx = removal_equal = None
            if c:
                rkeys = [k for k in FEATURE_NAMES if a["row"].get(k) is not None and c["row"].get(k) is not None]
                rd = [abs(float(a["row"][k]) - float(c["row"][k])) for k in rkeys]
                removal_mx = max(rd) if rd else None
                removal_equal = (removal_mx is not None and removal_mx < 1e-9)
            nitems.append(dict(
                symbol=mk, round_at=R.iso(C), decision_at=R.iso(dec), bar_ts=R.iso(bar_ts),
                as_of_ws=int(w["bar_ts"]), as_of_db=db_last, db_bar_age_min=db_age_min,
                comparable_same_asof=comparable,
                bar_value_max_abs_diff=(R.r4(bar_val_diff, 12) if bar_val_diff is not None else None),
                bar_value_equal=(bool(bar_val_diff is not None and bar_val_diff < 1e-9)),
                ws_close_detected_at=R.iso(w["close_detected_at"]),
                ws_lag_vs_close_s=R.r4(w["close_detected_at"] - (int(bar_ts) + 60), 2),
                ws_lag_vs_decision_s=R.r4(w["close_detected_at"] - dec, 2),
                collector_receipt_at=(R.iso(rcp[0]) if rcp else None),
                collector_bar_present=True, ws_bar_present=True,
                features_compared=len(keys), feature_max_abs_diff=(R.r4(mx, 12) if mx is not None else None),
                feature_equal=(bool(mx is not None and mx < 1e-9)),
                feature_diffs={k: R.r4(v, 12) for k, v in sorted(diffs.items(), key=lambda kv: -kv[1])[:6]},
                rule_db=R.r4(a["rule"], 6), rule_ws=R.r4(b["rule"], 6),
                gate_db=bool(a["gate"]), gate_ws=bool(b["gate"]),
                signal_equal=(R.r4(a["rule"], 6) == R.r4(b["rule"], 6) and bool(a["gate"]) == bool(b["gate"])),
                bars_checked=(avail or {}).get("span_bars"),
                bars_late=(avail or {}).get("span_received_after_decision"),
                bars_without_receipt=(avail or {}).get("span_missing_receipt"),
                features_bars_checked=(avail or {}).get("features_checked"),
                features_all_bars_available=(avail or {}).get("all_available"),
                feature_bar_violations={k: v["late"] for k, v in ((avail or {}).get("per_feature") or {}).items()
                                        if v["late"]},
                removal_equal=removal_equal,
                removal_max_abs_diff=(R.r4(removal_mx, 12) if removal_mx is not None else None)))
        rounds.append(dict(round_at=R.iso(C), decision_at=R.iso(dec), bar_ts=R.iso(bar_ts),
                           ws_symbols=len(markets), compared=len([x for x in nitems if x.get("features_compared")])))
        all_items.extend(nitems)
    con.close()
    res["items"] = all_items
    res["rounds"] = rounds
    res["round_at"] = rounds[-1]["round_at"] if rounds else None
    res["decision_at"] = rounds[-1]["decision_at"] if rounds else None
    res["bar_ts"] = rounds[-1]["bar_ts"] if rounds else None
    res["ops_429_after"] = ops429()
    res["rest_calls_by_bridge"] = 0
    res["summary"] = summarize(res)
    res["ledger_rows_written"] = write_ledger([i for i in all_items if i.get("features_compared")], at)
    res["ledger"] = dict(path=str(LEDGER), strategy_version=STRATEGY_VERSION, provenance=PROV,
                         note="5분 Shadow(prospective_shadow)와 다른 원장·전략 버전 — 실적 합산 금지")
    res["design"] = ("과거 2일 특징 창은 수집기 DB 읽기 전용 시드 + 마지막 as_of 봉을 WS 실시간 마감봉으로 대체. "
                     "특징·규칙·게이트 코드는 54차 동결 그대로(정의 변경 0). WS 만으로 2일 이력을 만들 수는 "
                     "없으므로 '완전 독립'은 상시 수신기가 필요하다 — 이 실험은 그 한계를 명시한다.")
    return res


def summarize(res):
    it = [i for i in res.get("items") or [] if i.get("features_compared")]
    distinct = sorted({i["symbol"] for i in it})
    lat = [i["ws_lag_vs_decision_s"] for i in it if i.get("ws_lag_vs_decision_s") is not None]
    comp = [i for i in it if i.get("comparable_same_asof")]
    feq = [i for i in it if i.get("feature_equal")]
    seq = [i for i in it if i.get("signal_equal")]
    comp_feq = [i for i in comp if i.get("feature_equal")]
    comp_seq = [i for i in comp if i.get("signal_equal")]
    comp_beq = [i for i in comp if i.get("bar_value_equal")]
    avail = [i for i in it if i.get("features_all_bars_available") is not None]
    avail_ok = [i for i in avail if i.get("features_all_bars_available")]
    rem = [i for i in it if i.get("removal_equal") is not None]
    rem_ok = [i for i in rem if i.get("removal_equal")]
    bars_checked = sum(int(i.get("features_bars_checked") or 0) for i in avail)
    violations = sum(len(i.get("feature_bar_violations") or {}) for i in it)

    def pct(v, q):
        v = sorted(v)
        return R.r4(v[min(len(v) - 1, int(len(v) * q))], 2) if v else None

    return dict(compared_symbols=len(it), distinct_symbols=len(distinct),
                rounds=len(res.get("rounds") or []),
                feature_equal=len(feq), signal_equal=len(seq),
                feature_max_abs_diff=(max([i["feature_max_abs_diff"] for i in it
                                           if i.get("feature_max_abs_diff") is not None], default=None)),
                same_asof=dict(symbols=len(comp), feature_equal=len(comp_feq), signal_equal=len(comp_seq),
                               bar_values_equal=len(comp_beq),
                               feature_max_abs_diff=(max([i["feature_max_abs_diff"] for i in comp
                                                          if i.get("feature_max_abs_diff") is not None], default=None)),
                               note=("수집기 DB 가 같은 as_of 봉을 가진 종목만 '같은 시각' 비교로 센다. "
                                     "DB 가 5분 뒤처져 있으면 a_last_age_min>0 이고 특징이 다른 것이 정상이다"
                                     "(그 차이가 WS 경로의 신선도 이점이다).")),
                db_lag=dict(symbols_db_behind=(len(it) - len(comp)),
                            note="as_of 봉을 DB 가 아직 못 받은 종목 수"),
                ws_lag_vs_decision_s=dict(n=len(lat), p50=pct(lat, 0.5), p90=pct(lat, 0.9),
                                          max=max(lat) if lat else None,
                                          all_before_decision=sum(1 for x in lat if x <= 0)),
                bar_availability=dict(symbols_checked=len(avail), all_bars_available=len(avail_ok),
                                      symbols_with_late_bars=len(avail) - len(avail_ok),
                                      feature_bar_refs_checked=bars_checked,
                                      feature_bar_violations=violations,
                                      removal_test_checked=len(rem), removal_test_equal=len(rem_ok)),
                closed_bars=res.get("closed_bars"), messages=res.get("messages"),
                rest_calls=0,
                ops_429_delta=(None if res.get("ops_429_before") is None or res.get("ops_429_after") is None
                               else res["ops_429_after"] - res["ops_429_before"]))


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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=150.0)
    ap.add_argument("--top", type=int, default=300)
    ap.add_argument("--symbols", default=None)
    ap.add_argument("--analyze-only", action="store_true")
    ap.add_argument("--replay-raw", action="store_true")
    ap.add_argument("--conns", type=int, default=4, help="동시 WS 연결 수(연결당 코드가 적을수록 갱신을 더 받는다)")
    a = ap.parse_args()
    symbols = ([s.strip() for s in a.symbols.split(",") if s.strip()] if a.symbols else top_symbols(a.top))
    run = dict(closed={}, messages=0, errors=[], symbols=len(symbols), seconds=a.seconds)
    if a.replay_raw:
        run = load_raw()
    elif not a.analyze_only:
        run = collect(symbols, a.seconds, a.conns)
        DIR.mkdir(parents=True, exist_ok=True)
        with open(SESSIONS, "a", encoding="utf-8") as f:
            f.write(json.dumps(dict(at=R.now_iso(), symbols=len(symbols), seconds=a.seconds,
                                    messages=run["messages"], closed_bars=len(run["closed"]),
                                    errors=run["errors"]), ensure_ascii=False) + "\n")
        with open(RAW, "a", encoding="utf-8") as f:
            for (code, bar_ts), b in sorted(run["closed"].items()):
                f.write(json.dumps(dict(b, symbol=code), ensure_ascii=False, default=str) + "\n")
    out = analyze(run, a.seconds, len(symbols))
    out["replayed"] = bool(run.get("replayed"))
    save(OUT, out)
    print(json.dumps(dict(summary=out.get("summary"), errors=out.get("errors"),
                          round_at=out.get("round_at"), decision_at=out.get("decision_at"),
                          ledger_rows=out.get("ledger_rows_written")), ensure_ascii=False, indent=1)[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
