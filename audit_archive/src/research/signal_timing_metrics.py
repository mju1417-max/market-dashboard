#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/signal_timing_metrics.py — 30차 P1-B/P1-C: **사전포착 vs 늦은 관측 vs 사건 미도달** 분리.

왜 필요했나
  29차에서 `US_GEN16` 3건·`US_WAVE_RANK` 1건이 "+5%를 맞혔다"고 집계됐지만, 실제로는 판단 시점에
  이미 +5% 사건이 **지나간 뒤**(늦은 관측)였다. ex-post 적중률(사건이 있었는지)과 사전포착 적중률
  (사건 **전에** 판단했는지)을 같은 분자로 세면 성과가 부풀려진다. 그래서 지표를 분리한다.

지표(거래 1건 기준)
  · ref = 신호봉 종가. 사건 = 신호봉 이후 60분 안에 고가 ≥ ref×(1+5%) 첫 도달.
  · true_early_TP : 사건이 있고 **decision_at ≤ event_ts** (= 사건 전에 판단)
  · late_event    : 사건이 있고 decision_at > event_ts (= 사건 뒤에 관측)
  · no_event      : 사건 없음(60분 안 +5% 미도달) / censored 는 따로 센다
  · decision_to_event_seconds = event_ts − decision_at (음수면 늦음)
  · entry_to_event_seconds    = event_ts − entry_ts   (음수면 진입도 사건 뒤)
  · execution_net             = 실제 청산 손익(비용 차감, 장부 값)
  · price_gain_error_pct      = |실제 최대 상승폭 − 예상(+5%)|

사용
  python3 research/signal_timing_metrics.py --tracks US_GEN16,US_WAVE_RANK --out research/reports/timing_metrics_20261120.json
  python3 research/signal_timing_metrics.py --prod-db <원장> --out ...     # 운영 연결 Shadow(prod_signals)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import shadow_engine as SE          # noqa: E402  (_read_sym·세션 경계 재사용)
from market_common import SessionCalendar  # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
HOLD_MIN = 60
TP = 0.05
LEDGERS = {
    "US_GEN16": ("US", WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json"),
    "US_WAVE_RANK": ("US", WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json"),
    "UPBIT_GEN3": ("UP", WS / "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"),
    "UP_ZVOL_GATE": ("UP", WS / "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_zvol.json"),
}


def _bars(market, sym, lo, hi):
    conn = sqlite3.connect(f"file:{(SE.MARKET_CFG[market])['db']}?mode=ro", uri=True, timeout=20)
    try:
        return SE._read_sym(conn, market, sym, lo, hi)
    finally:
        conn.close()


def classify(trade: dict, market: str) -> dict:
    """거래 1건 → 분류·시각·오차. 필요한 시각이 없으면 status='insufficient_timestamps'."""
    sb = trade.get("signal_bar_epoch")
    ref = trade.get("signal_bar_close")
    dec = trade.get("decision_epoch") or trade.get("signal_confirmed_epoch")
    ent = trade.get("entry_ts_epoch")
    if sb is None or ref is None:
        return dict(id=trade.get("id"), status="insufficient_timestamps", reason="신호봉 없음")
    A = _bars(market, trade["symbol"], int(sb) - 300, int(sb) + (HOLD_MIN + 30) * 60)
    event_ts, fmax, censored = None, None, False
    if A is None:
        censored = True
    else:
        ts = A["ts"]
        k = int(np.searchsorted(ts, int(sb)))
        if k >= len(ts):
            censored = True
        else:
            n_end = min(len(ts), k + HOLD_MIN + 1)
            # 세션 경계(정규장 마감)를 넘으면 censored — 프리/애프터 가격으로 +5%를 세지 않는다.
            sess = SE._sessions(market, ts[k:n_end])
            if market != "UP" and (n_end < k + HOLD_MIN + 1 or len(set(sess)) != 1):
                censored = True
            hi = A["h"][k + 1:n_end]
            if len(hi):
                fmax = float(hi.max()) / float(ref) - 1.0
                hit = np.where(hi >= float(ref) * (1 + TP))[0]
                if len(hit):
                    event_ts = int(ts[k + 1 + int(hit[0])])
    out = dict(id=trade.get("id"), track=trade.get("track"), symbol=trade.get("symbol"),
               signal_bar_epoch=int(sb), ref=float(ref), decision_epoch=dec,
               entry_ts_epoch=ent, entry_price=trade.get("entry_price"),
               execution_net=trade.get("pnl_pct"), exit_reason=trade.get("exit_reason"),
               fwd_max_pct=(round(fmax * 100, 3) if fmax is not None else None))
    if censored:
        out.update(kind="censored", status="censored")
        return out
    if event_ts is None:
        out.update(kind="no_event", status="ok")
        return out
    out["event_ts_epoch"] = event_ts
    if dec is None:
        out.update(kind="event_unclassified", status="insufficient_timestamps")
        return out
    out["decision_to_event_seconds"] = int(event_ts - int(dec))
    out["entry_to_event_seconds"] = int(event_ts - int(ent)) if ent else None
    out["kind"] = "true_early_TP" if int(dec) <= event_ts else "late_event"
    out["price_gain_error_pct"] = round(abs((fmax or 0) * 100 - TP * 100), 3)
    out["status"] = "ok"
    return out


def summarize(rows: list[dict]) -> dict:
    kinds = {}
    for r in rows:
        kinds[r["kind"]] = kinds.get(r["kind"], 0) + 1
    ok = [r for r in rows if r["status"] == "ok"]
    early = [r for r in ok if r["kind"] == "true_early_TP"]
    late = [r for r in ok if r["kind"] == "late_event"]
    noev = [r for r in ok if r["kind"] == "no_event"]
    def _mean(xs):
        xs = [x for x in xs if x is not None]
        return round(float(np.mean(xs)), 2) if xs else None
    nets = [r.get("execution_net") for r in ok]
    return dict(
        n=len(rows), n_classified=len(ok), kinds=kinds,
        true_early_TP=len(early), late_event=len(late), no_event=len(noev),
        censored=kinds.get("censored", 0),
        decision_to_event_seconds=_mean([r.get("decision_to_event_seconds") for r in ok]),
        entry_to_event_seconds=_mean([r.get("entry_to_event_seconds") for r in ok]),
        execution_net=_mean(nets),
        execution_net_early=_mean([r.get("execution_net") for r in early]),
        execution_net_late=_mean([r.get("execution_net") for r in late]),
        price_gain_mae=_mean([r.get("price_gain_error_pct") for r in ok]),
        ex_post_hit_rate=(round((len(early) + len(late)) / len(ok), 4) if ok else None),
        early_capture_rate=(round(len(early) / len(ok), 4) if ok else None),
        note=("ex_post_hit_rate = (true_early_TP+late_event)/분류가능 · early_capture_rate = true_early_TP/분류가능. "
              "두 비율을 섞어 '적중률'로 말하지 않는다."),
    )


def run_tracks(names: list[str]) -> dict:
    out = {}
    for name in names:
        market, path = LEDGERS[name]
        try:
            d = json.loads(Path(path).read_text(encoding="utf-8"))
        except Exception as exc:
            out[name] = dict(error=f"{type(exc).__name__}: {exc}")
            continue
        trades = []
        for bucket in ("closed", "open", "pending"):
            trades += d.get(bucket) or []
        rows = [classify(t, market) for t in trades]
        stats = d.get("stats") or {}
        out[name] = dict(market=market, state_file=path.name, ledger_stats=stats,
                         stale_max_sec=(d.get("stale_max_sec") if isinstance(d.get("stale_max_sec"), int) else None),
                         expired_stale=len(d.get("expired") or []),
                         last_expired=d.get("last_expired"),
                         summary=summarize(rows), rows=rows)
    return out


def run_prod(db: str) -> dict:
    """운영 연결 Shadow(prod_signals) — 실제 수신·판단 시각이 박힌 행만."""
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=20)
    try:
        out = {}
        for market in ("UP", "KR", "US"):
            rows = c.execute("""select prod_id,symbol,bar_ts,ref_price,decision_at,entry_available_ts,
                                       lab,fwd_max_pct,event_ts,event_vs_decision_sec,event_vs_entry_sec,
                                       net_pct,price_gain_err_pct,status,censored,staleness_sec
                                from prod_signals where market=?""", (market,)).fetchall()
            recs = []
            for r in rows:
                (pid, sym, bt, ref, dec, ent, lab, fmax, ev, d2e, e2e, net, err, status, cens, stale) = r
                kind = ("expired" if status == "expired" else
                        "censored" if cens else
                        "true_early_TP" if (lab == 1 and d2e is not None and d2e >= 0) else
                        "late_event" if lab == 1 else
                        "no_event" if lab == 0 else "pending")
                recs.append(dict(prod_id=pid, symbol=sym, bar_ts=bt, ref=ref, decision_epoch=dec,
                                 entry_ts_epoch=ent, lab=lab, fwd_max_pct=fmax, event_ts=ev,
                                 decision_to_event_seconds=d2e, entry_to_event_seconds=e2e,
                                 execution_net=net, price_gain_error_pct=err, kind=kind,
                                 status="ok" if lab is not None else "pending", staleness_sec=stale))
            out[market] = dict(n=len(recs), summary=summarize([r for r in recs if r["status"] == "ok"]),
                               expired=sum(1 for r in recs if r["kind"] == "expired"),
                               rows=recs)
        return out
    finally:
        c.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="사전포착/늦은 관측/사건 미도달 분리 지표")
    ap.add_argument("--tracks", default="US_GEN16,US_WAVE_RANK")
    ap.add_argument("--prod-db", default=None)
    ap.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    doc = dict(version="signal_timing_metrics/1.0.0",
               generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               definitions=dict(true_early_TP="사건(+5%)이 있고 decision_at ≤ event_ts",
                                late_event="사건이 있으나 decision_at > event_ts",
                                no_event="60분 안 +5% 미도달",
                                decision_to_event_seconds="event_ts − decision_at (음수=늦음)",
                                entry_to_event_seconds="event_ts − entry_ts",
                                execution_net="실제 청산 손익(비용 차감)"),
               tracks=run_tracks([x for x in a.tracks.split(",") if x]),
               production=(run_prod(a.prod_db) if a.prod_db else None))
    if a.out:
        p = Path(a.out)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
        tmp.replace(p)
    for name, t in doc["tracks"].items():
        s = t.get("summary") or {}
        print(name, "n", s.get("n"), "kinds", s.get("kinds"), "early", s.get("true_early_TP"),
              "late", s.get("late_event"), "noev", s.get("no_event"),
              "d2e", s.get("decision_to_event_seconds"), "net", s.get("execution_net"))
    if doc["production"]:
        for m, t in doc["production"].items():
            print("prod", m, t["n"], t["summary"].get("kinds"), "expired", t["expired"])
    print("saved", a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
