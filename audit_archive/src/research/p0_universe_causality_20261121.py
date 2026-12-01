#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p0_universe_causality_20261121.py — 31차 P0-1: 유니버스 인과성 실측·pre-DEV 동결 재구축.

무엇을 하나
  1) 시장별 **유니버스 생성 시각 · 실제 최대 사용 봉 · cutoff(라벨/실효) · DEV 시작 · 선정 데이터 기간**을 실측 표로 낸다.
  2) US cutoff 가 JSON 생성 시각보다 미래로 찍힌 원인을 코드 경로(`last_complete_cutoff`)로 확정한다.
  3) 30차 유니버스가 **DEV 이후 거래대금**으로 선정됐는지(= look-ahead selection bias) 비율로 계량한다.
  4) **pre-DEV 시점에 동결한 150종목 유니버스**(+해시)를 만들어 저장한다 → horizon_lab 재검증 입력.

DEV 시작일은 **30차 실험 JSON 의 split**을 그대로 읽는다(실행 시각에 따라 이동하지 않게).

경계: 운영 DB mode=ro/query_only. 쓰기는 reports/ 아래 JSON 하나(원자 교체).
사용: python3 research/p0_universe_causality_20261121.py
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import research_universe as RU          # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
OUT = RES / "reports" / "p0_universe_causality_20261121.json"


def kst(ep):
    return dt.datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if ep else None


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    c.execute("pragma temp_store=MEMORY")
    return c


def tsx(cfg):
    return "cast(strftime('%s', ts_utc) as integer)" if cfg["ts_text"] else "ts_utc"


def load_old(market):
    return json.loads((RES / "reports" / f"universe_{market}_150_20261120.json").read_text(encoding="utf-8"))


def old_split(market):
    d = json.loads((RES / "reports" / f"horizon_{market}_20261120.json").read_text(encoding="utf-8"))
    days = next(iter(d["horizons"].values()))["days"]
    return dict(dev=days["dev"], val=days["val"], hold=days["hold"])


def market_facts(market: str) -> dict:
    cfg = RU.MARKETS[market]
    c = ro(cfg["db"])
    try:
        x = tsx(cfg)
        db_min, db_max = c.execute(f"select min({x}), max({x}) from candles_1m").fetchone()
        nbars, nsym = c.execute("select count(*), count(distinct %s) from candles_1m" % cfg["sym_col"]).fetchone()
    finally:
        c.close()
    label = RU.last_complete_cutoff(market)
    old = load_old(market)
    sp = old_split(market)
    dev_start_open = RU.session_open_epoch(market, sp["dev"][0])
    return dict(market=market, db=cfg["db"].name, db_min_epoch=int(db_min), db_max_epoch=int(db_max),
                db_min_kst=kst(db_min), db_max_kst=kst(db_max), bars=int(nbars), symbols=int(nsym),
                universe_created_at=old.get("created_at"),
                old_cutoff_epoch=old.get("cutoff_epoch"), old_cutoff_kst=old.get("cutoff_kst"),
                old_hash=old.get("universe_hash"),
                session_end_label_epoch=int(label), session_end_label_kst=kst(label),
                cutoff_is_future_vs_db_max=bool(int(label) > int(db_max)),
                cutoff_future_sec=int(label) - int(db_max),
                lookback_days=cfg["lookback_days"],
                split=sp, dev_days=sp["dev"], val_days=sp["val"], hold_days=sp["hold"],
                dev_start_session_open_epoch=dev_start_open, dev_start_session_open_kst=kst(dev_start_open),
                pre_dev_cutoff_epoch=RU.pre_dev_cutoff(market, sp["dev"][0]),
                pre_dev_cutoff_kst=kst(RU.pre_dev_cutoff(market, sp["dev"][0])),
                pre_dev_1m_rows=int(c.execute if False else 0))


def lookahead_metrics(market: str, facts: dict, old_symbols: list[str]) -> dict:
    """30차 유니버스 선정 창과 DEV 이후 구간의 겹침, 그리고 거래대금 기여도."""
    cfg = RU.MARKETS[market]
    x = tsx(cfg)
    cutoff = int(facts["old_cutoff_epoch"])
    lo = cutoff - int(cfg["lookback_days"]) * 86400
    dev_open = int(facts["dev_start_session_open_epoch"])
    c = ro(cfg["db"])
    try:
        row = c.execute(f"select min({x}), max({x}), count(*) from candles_1m where {x} > ? and {x} <= ?",
                        (lo, cutoff)).fetchone()
        win_start, win_end, win_rows = int(row[0]), int(row[1]), int(row[2])
        pre_rows = c.execute(f"select count(*) from candles_1m where {x} > ? and {x} < ?",
                             (lo, dev_open)).fetchone()[0]
        q = (f"select {cfg['sym_col']} s,"
             f" sum(case when {x} < ? then close*volume else 0 end) tv_pre,"
             f" sum(case when {x} >= ? then close*volume else 0 end) tv_post,"
             f" sum(close*volume) tv_all"
             f" from candles_1m where {x} > ? and {x} <= ? group by s")
        rows = c.execute(q, (dev_open, dev_open, lo, cutoff)).fetchall()
    finally:
        c.close()
    tv = {str(r[0]): (float(r[1] or 0), float(r[2] or 0), float(r[3] or 0)) for r in rows}
    pre_sorted = sorted(tv.items(), key=lambda kv: (-kv[1][0], kv[0]))
    # pre-DEV 1분봉이 없으면 1분봉 기준 순위는 정의되지 않는다 → null(0으로 채우지 않음)
    pre150 = [s for s, _ in pre_sorted[:150]] if int(pre_rows) > 0 else []
    old_set, pre_set = set(old_symbols), set(pre150)
    jac = len(old_set & pre_set) / max(1, len(old_set | pre_set))
    all_sorted = sorted(tv.items(), key=lambda kv: (-kv[1][2], kv[0]))
    rank_all = {s: i for i, (s, _) in enumerate(all_sorted)}
    rank_pre = {s: i for i, (s, _) in enumerate(pre_sorted)}
    common = [s for s in old_set & pre_set]
    rho = None
    if len(common) >= 10:
        a = np.array([rank_all[s] for s in common], float)
        b = np.array([rank_pre[s] for s in common], float)
        rho = float(np.corrcoef(a.argsort().argsort(), b.argsort().argsort())[0, 1])
    sel_post = sum(tv.get(s, (0, 0, 0))[1] for s in old_symbols)
    sel_all = sum(tv.get(s, (0, 0, 0))[2] for s in old_symbols)
    all_post = sum(v[1] for v in tv.values())
    all_tot = sum(v[2] for v in tv.values())
    return dict(selection_window=dict(start_epoch=win_start, start_kst=kst(win_start),
                                      end_epoch=win_end, end_kst=kst(win_end),
                                      lookback_days=cfg["lookback_days"],
                                      dev_overlap_start_kst=kst(dev_open),
                                      overlap_sec=max(0, win_end - max(win_start, dev_open)),
                                      overlap_share=round(max(0, win_end - max(win_start, dev_open))
                                                          / max(1, win_end - win_start), 4),
                                      rows_in_window=win_rows, rows_before_dev=pre_rows),
                old_vs_predev=dict(jaccard=(round(jac, 4) if pre150 else None), spearman_rank=round(rho, 4) if rho is not None else None,
                                   overlap=(len(old_set & pre_set) if pre150 else None),
                                   defined=bool(pre150),
                                   entered_by_post_activity=len(old_set - pre_set),
                                   left_by_post_activity=len(pre_set - old_set),
                                   entered_sample=sorted(old_set - pre_set)[:10],
                                   left_sample=sorted(pre_set - old_set)[:10]),
                dev_turnover_share=dict(selected_150=round(sel_post / sel_all, 4) if sel_all else None,
                                        whole_pool=round(all_post / all_tot, 4) if all_tot else None),
                verdict=("look-ahead selection bias present"
                         if sel_all and sel_post > 0 else "no evidence"))


def build_predev(market: str, facts: dict) -> dict:
    """DEV 첫날 세션 시작 직전에 동결하는 150종목 유니버스. 1분봉 커버리지가 부족하면 일봉 소스."""
    dev_day = facts["split"]["dev"][0]
    cut = int(facts["pre_dev_cutoff_epoch"])
    cfg = RU.MARKETS[market]
    c = ro(cfg["db"])
    try:
        n_pre, n_days_pre = c.execute(
            f"select count(*), count(distinct substr(ts_kst,1,10)) from candles_1m where {tsx(cfg)} < ?",
            (cut,)).fetchone()
    finally:
        c.close()
    n_pre, n_days_pre = int(n_pre), int(n_days_pre)
    source = "1m"
    # 하루치(1세션)만 있는 경우 거래대금 순위가 잡음이므로 일봉 소스로 넘긴다.
    if market in RU.DAILY_SOURCES and (n_pre < 500 or n_days_pre < 5):
        doc = RU.build_universe_daily(market, dev_day, n=150)
        source = doc["source_id"] + ":daily"
    else:
        doc = RU.build_universe(market, n=150, cutoff_epoch=cut, cutoff_source="pre_dev_frozen",
                                lookback_days=cfg["lookback_days"])
    p = RES / "reports" / f"universe_predev_{market}_150_20261121.json"
    RU.save_universe(doc, p)
    doc["saved_path"] = str(p.relative_to(WS))
    doc["pre_dev_1m_rows"] = n_pre
    doc["pre_dev_1m_days"] = n_days_pre
    doc["predev_source_kind"] = source
    if doc.get("selection_window", {}).get("end_epoch"):
        assert doc["selection_window"]["end_epoch"] <= cut, "pre-DEV universe used a bar after its cutoff"
    return doc


def main():
    out = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               version="p0_universe_causality/1.1.0",
               note="DEV 시작일은 30차 horizon JSON 의 split 을 그대로 사용(실행 시각 무관).", markets={})
    for m in ("UP", "KR", "US"):
        facts = market_facts(m)
        old = load_old(m)
        metrics = lookahead_metrics(m, facts, old["symbols"])
        pre = build_predev(m, facts)
        facts["pre_dev_1m_rows"] = pre["pre_dev_1m_rows"]
        facts["pre_dev_1m_days"] = pre["pre_dev_1m_days"]
        out["markets"][m] = dict(facts=facts, lookahead=metrics,
                                 predev=dict(hash=pre["universe_hash"], cutoff_epoch=pre["cutoff_epoch"],
                                             cutoff_kst=pre["cutoff_kst"], n=pre["n_picked"], pool=pre["n_pool"],
                                             excluded=pre["excluded"], selection_window=pre["selection_window"],
                                             source=pre["predev_source_kind"], saved_path=pre["saved_path"],
                                             overlap_with_old=len(set(pre["symbols"]) & set(old["symbols"]))),
                                 old=dict(hash=old["universe_hash"], cutoff_epoch=old["cutoff_epoch"],
                                          cutoff_kst=old["cutoff_kst"], n=old["n_picked"]))
        print(m, json.dumps(dict(old_hash=old["universe_hash"], predev_hash=pre["universe_hash"],
                                 src=pre["predev_source_kind"], cutoff_label=facts["session_end_label_kst"],
                                 db_max=facts["db_max_kst"], future_sec=facts["cutoff_future_sec"],
                                 dev_start=facts["dev_start_session_open_kst"],
                                 jac=metrics["old_vs_predev"]["jaccard"],
                                 post_share=metrics["dev_turnover_share"]["selected_150"],
                                 pre_overlap=out["markets"][m]["predev"]["overlap_with_old"]),
                            ensure_ascii=False))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, OUT)
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
