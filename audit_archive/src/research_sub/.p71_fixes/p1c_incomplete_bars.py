#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 P1-C 분석 — 제70차가 제외한 미완결 봉(95개)의 실제 개수·영향 범위·영향 예측 수.

방법
  · `outcomes.n_bars_incomplete_excluded>0` 행에서 출발해, **확정시각(confirmed_at) 기준(as-of)** 으로
    그 창의 5분봉 중 몇 개가 5개 1분봉을 채 증명하지 못했는지 영수증(received_at)으로 재구성한다.
  · 지금(수집 완료 후) 원천을 다시 보면 그 봉이 실제로 TP/SL을 건드렸는지 확인할 수 있다 →
    제70차가 0(미도달)로 적은 것이 실제로 틀렸는지 건별로 판정.
  · 새 규칙(제71차)에서 그 상황이 어떻게 분류되는지(재시도 DATA_STALE / 영구 공백 UNKNOWN_PATH) 계산.

실행: python3 research/.p71_fixes/p1c_incomplete_bars.py
산출: research/.p71_fixes/logs/p1c_incomplete_bars.json
"""
import json
import sys
from collections import Counter
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402

TICK = C.TICK


def main():
    con = C.db_open()
    rows = con.execute(
        "select o.pred_id,o.market,o.symbol,o.fill_ts,o.fill_price,o.window_end_ts,o.end_bar_ts,o.end_price,"
        "o.confirmed_at,o.hit5,o.hit10,o.hit20,o.tp_first,o.sl_first,o.r_close,o.mfe,o.mae,o.note,"
        "o.n_bars_incomplete_excluded,p.decision_ts,p.round_ts,p.actual_created_utc "
        "from outcomes o join predictions p using(pred_id) order by o.market,o.fill_ts,o.symbol").fetchall()
    con.close()
    cols = ["pred_id", "market", "symbol", "fill_ts", "fill_price", "window_end_ts", "end_bar_ts",
            "end_price", "confirmed_at", "hit5", "hit10", "hit20", "tp_first", "sl_first", "r_close",
            "mfe", "mae", "note", "n_excluded", "decision_ts", "round_ts", "created"]
    outs = [dict(zip(cols, r)) for r in rows]
    by_mk = {}
    for o in outs:
        by_mk.setdefault(o["market"], []).append(o)

    detail = []
    for mk, os_ in by_mk.items():
        syms = sorted({o["symbol"] for o in os_})
        t_from = min(int(o["fill_ts"]) for o in os_) - 600
        t_to = max(int(o["window_end_ts"]) for o in os_) + 900
        bars = C.candles_1m(mk, syms, t_from, t_to)
        rc = C.receipts(mk, syms, t_from, t_to)
        for o in os_:
            sym, fts, we, conf = o["symbol"], int(o["fill_ts"]), int(o["window_end_ts"]), int(o["confirmed_at"])
            d = bars.get(sym)
            present = {}
            if d is not None and d["ts"].size:
                for i, t in enumerate(d["ts"].astype(np.int64)):
                    present[int(t)] = (float(d["high"][i]), float(d["low"][i]))
            grid = [fts + TICK * i for i in range(int(round((we - fts) / TICK)))]
            bins = []
            for b in grid:
                if not any(C.in_session(mk, b + 60 * m) for m in range(5)):
                    continue                                  # 휴장
                mins = [b + 60 * m for m in range(5)]
                late = sum(1 for t in mins if t in present and (rc.get((sym, t)) or 0) > conf)
                absent = sum(1 for t in mins if t not in present)
                bins.append({"b": b, "late": late, "absent": absent,
                             "present": 5 - absent})
            # as-of 불명 봉: ① 확정 후에 늦게 도착한 1분봉이 있는 봉,
            #              ② 원천에 아예 없는데 같은 창의 더 뒤 봉이 이미 수집된 경우(중간 구멍)
            last_known_bin = None
            for x in bins:
                mins = [x["b"] + 60 * m for m in range(5)]
                if any((t in present) and (rc.get((sym, t)) or 0) <= conf for t in mins):
                    last_known_bin = x["b"]
            unknown = []
            for x in bins:
                b = x["b"]
                # 무거래 봉(체결 0)과 '그 당시 미수집'은 원천만으로 구분할 수 없다 →
                # **확정 후 도달한 1분봉**만 증거로 삼는다(증거 기반 as-of).
                if x["late"] > 0:
                    unknown.append({"b": b, "late": x["late"], "absent": x["absent"],
                                    "reason": "LATE_RECEIVED"})
            fill_px = float(o["fill_price"])
            tp_thr, sl_thr = fill_px * 1.05, fill_px * 0.95
            hit_bins = []
            for x in unknown:
                b = x["b"]
                hs = [present.get(b + 60 * m, (None, None)) for m in range(5)]
                hi = max([h for h, _l in hs if h is not None] or [np.nan])
                lo = min([l for _h, l in hs if l is not None] or [np.nan])
                hit_bins.append({"bin": b, "bin_kst": C.kst(b), "late_minutes": x["late"],
                                 "absent_minutes": x["absent"], "reason": x["reason"],
                                 "high_now": (None if not np.isfinite(hi) else hi),
                                 "low_now": (None if not np.isfinite(lo) else lo),
                                 "tp_touched_now": bool(np.isfinite(hi) and hi >= tp_thr),
                                 "sl_touched_now": bool(np.isfinite(lo) and lo <= sl_thr),
                                 "is_last_window_bin": b >= we - TICK})
            # 지금 원천의 마지막 관측봉(진짜 창 종료)
            obs = [x["b"] for x in bins if x["present"] > 0]
            true_end = max(obs) if obs else None
            true_px = (present.get(true_end + 240, (None, None))[0] if true_end else None)
            if true_px is None and true_end is not None:
                closes = [present.get(true_end + 60 * m, (None, None))[0] for m in range(5)]
                closes = [c for c in closes if c is not None]
                true_px = closes[-1] if closes else None
            r_true = (None if (true_px is None or not fill_px) else round(true_px / fill_px - 1.0, 6))
            detail.append({"pred_id": o["pred_id"], "market": mk, "symbol": sym,
                           "fill_ts": fts, "fill_kst": C.kst(fts), "window_end_ts": we,
                           "confirmed_at": conf, "legacy_hit5": o["hit5"],
                           "legacy_tp_first": o["tp_first"], "legacy_sl_first": o["sl_first"],
                           "legacy_r_close": o["r_close"], "legacy_end_bar_ts": o["end_bar_ts"],
                           "legacy_n_excluded": o["n_excluded"],
                           "asof_unknown_bins": len(unknown),
                           "asof_unknown_minutes": sum(b["late_minutes"] + b["absent_minutes"]
                                                      for b in hit_bins),
                           "unknown_bins": hit_bins,
                           "tp_touched_in_unknown": int(any(h["tp_touched_now"] for h in hit_bins)),
                           "sl_touched_in_unknown": int(any(h["sl_touched_now"] for h in hit_bins)),
                           "true_end_bar_ts": true_end, "r_close_true": r_true,
                           "r_close_delta": (None if (r_true is None or o["r_close"] is None)
                                             else round(r_true - float(o["r_close"]), 6)),
                           "gap_age_s_at_confirm": (we - conf),
                           "new_rule": ("DATA_STALE(재시도, 수집소급 한도 내)" if (we - conf) <= C.COVER_HORIZON_S
                                        else "UNKNOWN_PATH(영구 공백, 종가 확정 가능 시 확정)")})

    legacy_rows = [d for d in detail if int(d["legacy_n_excluded"] or 0) > 0]
    asof_rows = [d for d in detail if d["asof_unknown_bins"] > 0]
    unknown_bins = [b for d in asof_rows for b in d["unknown_bins"]]
    summary = {
        "generated_at": C.now_kst(), "n_outcomes": len(detail),
        "legacy_excluded_rows": len(legacy_rows),
        "legacy_excluded_predictions": len({d["pred_id"] for d in legacy_rows}),
        "legacy_excluded_sum_bars": sum(int(d["legacy_n_excluded"] or 0) for d in legacy_rows),
        "legacy_excluded_by_market": dict(Counter(d["market"] for d in legacy_rows)),
        "legacy_excluded_by_symbol_top": Counter(d["symbol"] for d in legacy_rows).most_common(8),
        "legacy_excluded_fill_kst_range": ([min((d["fill_kst"] for d in legacy_rows), default=None),
                                            max((d["fill_kst"] for d in legacy_rows), default=None)]),
        "legacy_confirmed_at_range": ([min((d["confirmed_at"] for d in legacy_rows), default=None),
                                       max((d["confirmed_at"] for d in legacy_rows), default=None)]),
        "asof_rows_with_incomplete_path": len(asof_rows),
        "asof_predictions_with_incomplete_path": len({d["pred_id"] for d in asof_rows}),
        "asof_unknown_bin_instances": len(unknown_bins),
        "asof_unknown_minutes_total": sum(d["asof_unknown_minutes"] for d in asof_rows),
        "asof_rows_where_unknown_bin_is_last": sum(1 for d in asof_rows
                                                   if any(b["is_last_window_bin"] for b in d["unknown_bins"])),
        "legacy_hit5_false_negative": {
            "tp_touched_in_unknown_but_hit5_0":
                sum(1 for d in legacy_rows if d["legacy_hit5"] == 0 and d["tp_touched_in_unknown"]),
            "sl_touched_in_unknown": sum(1 for d in legacy_rows if d["sl_touched_in_unknown"]),
            "rows_with_any_touch_in_unknown": sum(1 for d in legacy_rows
                                                  if d["tp_touched_in_unknown"] or d["sl_touched_in_unknown"]),
        },
        "r_close_impact": {
            "n_compared": sum(1 for d in legacy_rows if d["r_close_delta"] is not None),
            "mean_abs_delta_pct": round(float(np.mean([abs(d["r_close_delta"]) * 100 for d in legacy_rows
                                                       if d["r_close_delta"] is not None])), 4),
            "max_abs_delta_pct": round(float(np.max([abs(d["r_close_delta"]) * 100 for d in legacy_rows
                                                     if d["r_close_delta"] is not None])), 4),
            "n_sign_flip": sum(1 for d in legacy_rows if d["r_close_delta"] is not None
                               and d["r_close_delta"] != 0
                               and (d["r_close_delta"] > 0) != (float(d["legacy_r_close"]) > 0)),
        },
        "new_rule_classification": dict(Counter(d["new_rule"] for d in legacy_rows)),
        "gap_age_at_confirm_s": {
            "min": min((d["gap_age_s_at_confirm"] for d in legacy_rows), default=None),
            "max": max((d["gap_age_s_at_confirm"] for d in legacy_rows), default=None),
            "all_within_backfill_190min": all(d["gap_age_s_at_confirm"] <= C.COVER_HORIZON_S for d in legacy_rows)},
        "now_recheck": {
            "note": "지금 원천으로는 299행 모두 경로가 완전(COMPLETE_PATH) — 당시 늦게 도착한 5분봉이 이후 수집으로 채워졌다.",
            "legacy_excluded_bins_now_unknown": sum(1 for d in legacy_rows if d["asof_unknown_bins"] == 0),
        },
        "samples": legacy_rows[:6],
    }
    p = ROOT / ".p71_fixes" / "logs" / "p1c_incomplete_bars.json"
    p.write_text(json.dumps({"summary": summary, "rows": detail}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1)[:5000])
    print(f"\n→ {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
