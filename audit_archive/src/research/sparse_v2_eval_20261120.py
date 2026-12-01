#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/sparse_v2_eval_20261120.py — 24차 P0-1 v1↔v2 재평가(실측).

같은 종목·같은 라벨·같은 비용에서 **특징 버전만** 바꿔 비교한다.
  · sparse v2 : 현재 5분 창 정렬 (`x_zvol`, = online_evaluator z_vol 과 같은 정의)
  · sparse v1 : 55분 전 5분 창 정렬 (`x_zvol_v1`, 보존값)
  · continuous: 기존 121봉 연속 패널(기준선)
예산은 **단위를 섞지 않고** @market(전략 전체 시장 합계 10건/일) 과 @symbol(종목별 10건/일)을
각각 따로 산출한다(승격 평가 기본은 @market).

출력: research/sparse_v2_eval_20261120.json
사용: python3 research/sparse_v2_eval_20261120.py [--windows dev hold]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import common_ledger as CL          # noqa: E402

OUT = R / "sparse_v2_eval_20261120.json"
FIELDS = ("signals_raw", "signals_selected", "labelled", "tp", "fp", "censored")


def _row(v: dict) -> dict:
    r = {k: v[k] for k in FIELDS}
    r["precision"] = v["precision"]["value"]
    r["precision_num"] = v["precision"]["num"]
    r["precision_den"] = v["precision"]["den"]
    r["precision_worst"] = v["precision_worst"]["value"]
    r["events"] = v["events"]["dedup"]
    r["events_raw"] = v["events"]["raw"]
    r["captured"] = v["events"]["captured"]
    r["recall"] = v["events"]["recall"]["value"]
    r["first_capture"] = v["events"]["first_capture"]
    r["first_capture_rate"] = v["metrics6"]["m3_event_capture"]["first_capture_rate"]
    r["pairs"] = v["events"]["pairs"]
    r["duplicate_matches"] = v["events"]["duplicate_matches"]
    r["mean_net_pct"] = v["mean_net"]
    r["sum_net_pct"] = v["net"]["sum"]
    r["per_day"] = v["per_day"]
    r["m4_median_lag"] = (v["metrics6"]["m4_decision_at_precapture"]["by_lag"]
                          .get("median", {}).get("captured"))
    r["m4_median_rate"] = (v["metrics6"]["m4_decision_at_precapture"]["by_lag"]
                           .get("median", {}).get("rate"))
    r["budget"] = v["budget"]
    r["days_at_cap"] = _days_at_cap(v)
    return r


def _days_at_cap(v: dict) -> int:
    """선택 수가 일 예산에 딱 걸린 날 수(예산 소진일) — @market 이면 10건/일."""
    return int(v.get("budget", {}).get("days_at_cap") or 0)


def _block(data: dict, window: str, n_days: int, n_total: int, lags: dict) -> dict:
    ev, ev_raw = CL.events(data)
    out = dict(markets=len(data), rows=int(sum(len(d["ts"]) for d in data.values())),
               events=dict(dedup=int(sum(len(e) for e in ev.values())),
                           raw=int(sum(len(e) for e in ev_raw.values()))),
               rules={})
    for rule in ("ACCEL", "ZVOL2.5"):
        row = {}
        for unit in ("market", "symbol"):
            raw, sel = CL.select(data, rule, CL.BUDGET_PER_DAY, unit, CL.COOLDOWN_SEC)
            v = CL.evaluate(data, rule, n_days, n_total, ev, ev_raw,
                            CL.BUDGET_PER_DAY, unit, moves=None, lags=lags)
            v["budget"]["days_at_cap"] = _days_at_cap_count(data, rule, unit, n_days)
            row[unit] = _row(v)
        out["rules"][rule] = row
    return out


def _days_at_cap_count(data: dict, rule: str, unit: str, n_days: int) -> int:
    """선택 신호를 일별로 세어 예산(10)에 도달한 날 수."""
    _, sel = CL.select(data, rule, CL.BUDGET_PER_DAY, unit, CL.COOLDOWN_SEC)
    days = {}
    for m, idx in sel.items():
        for t in data[m]["ts"][idx]:
            d = int((int(t) + 9 * 3600) // 86400)
            days[d] = days.get(d, 0) + 1
    return int(sum(1 for v in days.values() if v >= CL.BUDGET_PER_DAY))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--windows", nargs="*", default=["dev", "hold"])
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    t0 = time.time()
    lags = CL.live_lags("UP")
    allm = len(CL.markets())
    doc = dict(generated_at=datetime.now(CL.KST).strftime("%Y-%m-%d %H:%M:%S"),
               protocol=dict(version=CL.PROTOCOL_VERSION, hash=CL.protocol_hash()),
               params=dict(TP=CL.TP, SL=CL.SL, HOLD=CL.HOLD, fee_pct=CL.FEE_PCT,
                           budget_per_day=CL.BUDGET_PER_DAY, cooldown_sec=CL.COOLDOWN_SEC,
                           live_lags=lags.get("source")),
               windows={})
    for w in a.windows:
        n_days = CL._days(w)
        blk = dict(days=n_days, markets_total=allm, methods={})
        cont, _ = CL.load("continuous", w)
        blk["methods"]["continuous"] = _block(cont, w, n_days, allm, lags)
        blk["methods"]["continuous"]["note"] = "121봉 연속 패널(기준선) — 60분 거래대금 10억·가격 10원 사전 필터"
        del cont
        sp2, _ = CL.load("sparse", w, zcol="x_zvol")
        blk["methods"]["sparse_v2"] = _block(sp2, w, n_days, allm, lags)
        blk["methods"]["sparse_v2"]["note"] = "현재 5분 창 정렬(수정본) — 302종목 전체"
        sp1, _ = CL.load("sparse", w, zcol="x_zvol_v1")
        blk["methods"]["sparse_v1"] = _block(sp1, w, n_days, allm, lags)
        blk["methods"]["sparse_v1"]["note"] = "55분 전 5분 창 정렬(보존된 v1 결과) — 302종목 전체"
        del sp2, sp1
        # v1 → v2 차이(같은 모집단·같은 예산)
        d = {}
        for rule in ("ACCEL", "ZVOL2.5"):
            for unit in ("market", "symbol"):
                a1 = blk["methods"]["sparse_v1"]["rules"][rule][unit]
                a2 = blk["methods"]["sparse_v2"]["rules"][rule][unit]
                d[f"{rule}:{unit}"] = {
                    k: dict(v1=a1.get(k), v2=a2.get(k),
                            diff=(None if a1.get(k) is None or a2.get(k) is None
                                  else round(a2[k] - a1[k], 6)))
                    for k in ("signals_raw", "signals_selected", "precision", "recall",
                              "first_capture", "mean_net_pct", "sum_net_pct", "censored")}
        blk["v1_to_v2_delta"] = d
        doc["windows"][w] = blk
        print(f"  {w} done {time.time()-t0:.0f}s", flush=True)
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"saved {a.out}  ({time.time()-t0:.0f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
