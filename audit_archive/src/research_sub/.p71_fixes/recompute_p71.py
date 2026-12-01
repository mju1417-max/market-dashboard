#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 P0-A·P1-C 전수 재계산 — 기존 299개 확정(2h) 결과의 TP/SL 분류·경로 관측성 재산출.

· 원장의 `outcomes`(불변) 행을 읽어, 기록된 체결시각/체결가/창종료 그대로 두고 TP/SL 경로만 다시 계산한다.
· 먼저 **제70차 알고리즘을 그대로 재구현**해 DB의 tp_first/sl_first 를 재현하는지 확인한다(원천 재구성 충실성).
· 그 다음 제71차 알고리즘(tpsl_from_bars + window_path)으로 재계산하고 전/후 대조를 낸다.
· 결과는 `outcomes_tsl`(파생 테이블)에 저장하고, `outcomes` 는 건드리지 않는다(불변 트리거).

실행: python3 research/.p71_fixes/recompute_p71.py
산출: research/.p71_fixes/logs/p0a_p1c_recompute.json
"""
import json
import sys
from collections import Counter
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p70_track_b_confirm as CF    # noqa: E402
import p71_ledger_ext as EX         # noqa: E402

TICK = C.TICK


def load_raw(mk, syms, t_from, t_to):
    bars = C.candles_1m(mk, syms, t_from, t_to)
    rc = C.receipts(mk, syms, t_from, t_to)
    fl = C.fetch_log(mk, syms)
    proved = {}
    for (s_, _t), ra in rc.items():
        proved[s_] = max(proved.get(s_, 0), int(ra))
    for s_, (fts, _st) in fl.items():
        if fts:
            proved[s_] = max(proved.get(s_, 0), int(fts))
    return {"bars": bars, "rc": rc, "fl": fl, "proved": proved, "t_from": t_from, "t_to": t_to}


def legacy_tpsl(bins, fill_ts, window_end, fill_px):
    """제70차 evaluate_one ④ 로직 그대로(결함 재현). 완결 봉만 사용, t5 이후에만 TP/SL 비교."""
    tp_thr, sl_thr = fill_px * 1.05, fill_px * 0.95
    hits = {5: None, 10: None, 20: None}
    t5 = None
    tp_first = sl_first = 0
    usable = [b for b in sorted(bins) if fill_ts <= b <= window_end and bins[b]["complete"]]
    for b in [x for x in usable if x >= fill_ts]:
        bb = bins[b]
        h, l = float(bb["h"]), float(bb["l"])
        if not (np.isfinite(h) and np.isfinite(l)):
            continue
        if hits[5] is None and h >= fill_px * 1.05:
            hits[5] = b + TICK
            t5 = round((b + TICK - fill_ts) / 60.0, 1)
        if hits[10] is None and h >= fill_px * 1.10:
            hits[10] = b + TICK
        if hits[20] is None and h >= fill_px * 1.20:
            hits[20] = b + TICK
        if t5 is not None and not tp_first and not sl_first:
            if l <= sl_thr:
                sl_first = 1
            elif h >= tp_thr:
                tp_first = 1
    last_bar = max(usable) if usable else None
    return {"tp_first": tp_first, "sl_first": sl_first,
            "hit5": int(hits[5] is not None), "hit10": int(hits[10] is not None),
            "hit20": int(hits[20] is not None), "t5_min": t5,
            "end_bar_ts": last_bar, "n_usable": len(usable),
            "n_incomplete": len([b for b in bins if fill_ts <= b <= window_end and not bins[b]["complete"]])}


def main():
    con = C.db_open()
    EX.ensure_schema(con)
    rows = con.execute(
        "select o.pred_id, o.horizon, o.market, o.symbol, o.fill_ts, o.fill_price, o.window_end_ts, "
        "o.end_bar_ts, o.end_price, o.hit5, o.hit10, o.hit20, o.tp_first, o.sl_first, o.r_close, "
        "o.net_pct, o.n_bars_incomplete_excluded, o.note, o.mfe, o.mae, o.t5_min, o.fill_bar_ts "
        "from outcomes o order by o.market, o.fill_ts, o.symbol").fetchall()
    cols = ["pred_id", "horizon", "market", "symbol", "fill_ts", "fill_price", "window_end_ts",
            "end_bar_ts", "end_price", "hit5", "hit10", "hit20", "tp_first", "sl_first", "r_close",
            "net_pct", "n_bars_incomplete_excluded", "note", "mfe", "mae", "t5_min", "fill_bar_ts"]
    outs = [dict(zip(cols, r)) for r in rows]
    now = C.utcnow()
    by_mk = {}
    for o in outs:
        by_mk.setdefault(o["market"], []).append(o)

    tsl_rows, detail = [], []
    for mk, os_ in by_mk.items():
        syms = sorted({o["symbol"] for o in os_})
        t_from = min(int(o["fill_ts"]) for o in os_) - 600
        t_to = max(int(o["window_end_ts"]) for o in os_) + 600
        raw = load_raw(mk, syms, t_from, t_to)
        bins = {s: CF.symbol_bins(mk, s, raw) for s in syms}
        for o in os_:
            sym = o["symbol"]
            leg = legacy_tpsl(bins[sym], int(o["fill_ts"]), int(o["window_end_ts"]), float(o["fill_price"]))
            path = CF.window_path(mk, sym, raw, bins[sym], int(o["fill_ts"]), int(o["window_end_ts"]),
                                  float(o["fill_price"]), o["horizon"], now)
            cost = C.MARKETS[mk]["cost_bps"] / 100.0
            tsl = CF.tsl_exit(path, float(o["fill_price"]), float(path["end_price"] or o["end_price"]), cost)
            # outcomes_tsl 행 — evaluate_one 과 같은 형식(make_tsl_row)으로 만들기 위해 outcome dict 구성
            oc = {"fill_ts": int(o["fill_ts"]), "fill_bar_ts": int(o["fill_bar_ts"] or o["fill_ts"]),
                  "fill_price": float(o["fill_price"]), "window_end_ts": int(o["window_end_ts"]),
                  "end_bar_ts": path["end_bar_ts"], "end_price": path["end_price"],
                  "hit5": path["hit5"], "hit10": path["hit10"], "hit20": path["hit20"],
                  "mfe": path["mfe"], "mae": path["mae"], "t5_min": path["tp_min"],
                  "tp_first": int(path["touch_class"] == "TP_FIRST"),
                  "sl_first": int(path["touch_class"] == "SL_FIRST"),
                  "r_close": (None if path["end_price"] is None
                              else float(path["end_price"]) / float(o["fill_price"]) - 1.0),
                  "net_pct": (None if path["end_price"] is None else
                              round((float(path["end_price"]) / float(o["fill_price"]) - 1.0) * 100 - cost, 4)),
                  "path": {k: path[k] for k in ("tp_pct", "sl_pct", "tp_thr", "sl_thr", "tp_bar_ts",
                                                "sl_bar_ts", "tp_ts", "sl_ts", "tp_min", "sl_min",
                                                "touch_class", "ambiguous", "first_touch_ts",
                                                "first_touch_min", "conservative_first",
                                                "optimistic_first", "path_status", "n_path_bins",
                                                "n_observed_bins", "n_no_trade_bins", "n_gap_bins",
                                                "gap_bins", "gap_min", "return_status")},
                  "tsl": tsl, "note": f"recompute p71: {path['touch_class']}/{path['path_status']}"}
            legacy = {"tp_first": int(o["tp_first"]), "sl_first": int(o["sl_first"]),
                      "hit5": int(o["hit5"]) if o["hit5"] is not None else None,
                      "note": (o["note"] or "")[:120]}
            tsl_rows.append(CF.make_tsl_row(o["pred_id"], o["horizon"], mk, sym, oc, now, legacy))
            detail.append({"pred_id": o["pred_id"], "market": mk, "symbol": sym,
                           "fill_ts": int(o["fill_ts"]), "fill_price": float(o["fill_price"]),
                           "legacy": {"tp_first": int(o["tp_first"]), "sl_first": int(o["sl_first"]),
                                      "hit5": int(o["hit5"]) if o["hit5"] is not None else None,
                                      "hit10": o["hit10"], "hit20": o["hit20"], "t5_min": o["t5_min"],
                                      "mfe": o["mfe"], "mae": o["mae"],
                                      "n_excluded": o["n_bars_incomplete_excluded"]},
                           "legacy_repro": leg,
                           "legacy_reproduced": int(leg["tp_first"] == int(o["tp_first"])
                                                    and leg["sl_first"] == int(o["sl_first"])
                                                    and int(leg["hit5"]) == int(o["hit5"] or 0)),
                           "new": {"touch_class": path["touch_class"], "hit5": path["hit5"],
                                   "hit10": path["hit10"], "hit20": path["hit20"],
                                   "tp_ts": path["tp_ts"], "sl_ts": path["sl_ts"],
                                   "tp_min": path["tp_min"], "sl_min": path["sl_min"],
                                   "path_status": path["path_status"],
                                   "return_status": path["return_status"],
                                   "n_gap_bins": path["n_gap_bins"], "gap_bins": path["gap_bins"],
                                   "n_observed_bins": path["n_observed_bins"],
                                   "n_no_trade_bins": path["n_no_trade_bins"],
                                   "conservative_first": path["conservative_first"],
                                   "optimistic_first": path["optimistic_first"],
                                   "net_pct_tsl_cons": tsl["net_pct_tsl_cons"],
                                   "net_pct_tsl_opt": tsl["net_pct_tsl_opt"],
                                   "net_pct_close": oc["net_pct"]},
                           "changed_touch": tsl_rows[-1]["changed_touch"],
                           "changed_hit": tsl_rows[-1]["changed_hit"],
                           "changed_censor": tsl_rows[-1]["changed_censor"]})
    n_ins = EX.insert_tsl(con, tsl_rows)

    # ── 요약
    def legacy_class(d):
        lp, ls = d["legacy"]["tp_first"], d["legacy"]["sl_first"]
        return "TP_FIRST" if (lp == 1 and ls != 1) else ("SL_FIRST" if (ls == 1 and lp != 1) else
                                                        ("AMBIGUOUS_BOTH" if (lp == 1 and ls == 1) else "NEITHER"))
    before = Counter(legacy_class(d) for d in detail)
    after = Counter(d["new"]["touch_class"] for d in detail)
    trans = Counter(f"{legacy_class(d)}→{d['new']['touch_class']}" for d in detail
                    if legacy_class(d) != d["new"]["touch_class"])
    hit_before = Counter(d["legacy"]["hit5"] for d in detail)
    hit_after = Counter(d["new"]["hit5"] for d in detail)
    hit_trans = Counter(f"{d['legacy']['hit5']}→{d['new']['hit5']}" for d in detail
                        if d["legacy"]["hit5"] != d["new"]["hit5"])
    repro_ok = sum(d["legacy_reproduced"] for d in detail)
    changed = [d for d in detail if d["changed_touch"] or d["changed_hit"] or d["changed_censor"]]
    path_c = Counter(d["new"]["path_status"] for d in detail)
    ret_c = Counter(d["new"]["return_status"] for d in detail)
    # P1-C 영향: 갭이 있는 행
    gap_rows = [d for d in detail if d["new"]["n_gap_bins"] > 0]
    gap_preds = {d["pred_id"] for d in gap_rows}
    gap_bins = sorted({int(b) for d in gap_rows for b in d["new"]["gap_bins"]})
    summary = {
        "generated_at": C.now_kst(), "n_outcomes": len(detail), "inserted_tsl_rows": n_ins,
        "legacy_reproduced": repro_ok,
        "legacy_reproduced_all": repro_ok == len(detail),
        "before_class": dict(before), "after_class": dict(after),
        "changed_touch_total": sum(1 for d in detail if d["changed_touch"]),
        "changed_touch_transitions": dict(trans),
        "before_hit5": {str(k): v for k, v in hit_before.items()},
        "after_hit5": {str(k): v for k, v in hit_after.items()},
        "hit5_transitions": dict(hit_trans),
        "changed_rows_total": len(changed),
        "path_status": dict(path_c), "return_status": dict(ret_c),
        "gap_affected": {"n_rows": len(gap_rows), "n_predictions": len(gap_preds),
                         "n_distinct_gap_bins": len(gap_bins),
                         "gap_bins": gap_bins[:40],
                         "gap_min_total": round(sum(d["new"]["n_gap_bins"] for d in gap_rows) * TICK / 60, 1),
                         "by_market": dict(Counter(d["market"] for d in gap_rows)),
                         "by_symbol_top": Counter(d["symbol"] for d in gap_rows).most_common(10),
                         "rows_hit5_0_to_None": sum(1 for d in gap_rows if d["legacy"]["hit5"] == 0
                                                    and d["new"]["hit5"] is None),
                         "rows_touch_changed": sum(1 for d in gap_rows if d["changed_touch"]),
                         "legacy_n_excluded_sum": sum(int(d["legacy"]["n_excluded"] or 0) for d in detail)},
        "pnl_split": {
            "close_holding_mean_net_pct": round(float(np.mean([d["new"]["net_pct_close"] for d in detail
                                                               if d["new"]["net_pct_close"] is not None])), 4),
            "tp_sl_cons_mean_net_pct": round(float(np.mean([d["new"]["net_pct_tsl_cons"] for d in detail])), 4),
            "tp_sl_opt_mean_net_pct": round(float(np.mean([d["new"]["net_pct_tsl_opt"] for d in detail])), 4),
            "tp_sl_cons_sum_net_pct": round(float(np.sum([d["new"]["net_pct_tsl_cons"] for d in detail])), 4),
            "tp_sl_opt_sum_net_pct": round(float(np.sum([d["new"]["net_pct_tsl_opt"] for d in detail])), 4),
            "close_sum_net_pct": round(float(np.sum([d["new"]["net_pct_close"] for d in detail
                                                     if d["new"]["net_pct_close"] is not None])), 4),
            "note": "종가보유(r_close/net_pct)와 TP/SL 청산 손익은 별도 컬럼으로만 기록 — 혼합 없음"},
        "samples": {
            "changed": [{"pred_id": d["pred_id"], "market": d["market"], "symbol": d["symbol"],
                         "fill_ts": d["fill_ts"], "fill_price": d["fill_price"],
                         "legacy": d["legacy"], "new": d["new"]} for d in changed[:12]],
            "unchanged": [{"pred_id": d["pred_id"], "market": d["market"], "symbol": d["symbol"],
                           "legacy": d["legacy"], "new": d["new"]}
                          for d in detail if not (d["changed_touch"] or d["changed_hit"] or d["changed_censor"])][:5],
            "gap_rows": [{"pred_id": d["pred_id"], "market": d["market"], "symbol": d["symbol"],
                          "gap_bins": d["new"]["gap_bins"], "legacy_hit5": d["legacy"]["hit5"],
                          "new_hit5": d["new"]["hit5"], "legacy_tp_first": d["legacy"]["tp_first"],
                          "new_touch": d["new"]["touch_class"]} for d in gap_rows[:8]],
        },
    }
    con.close()
    out = {"summary": summary, "rows": detail}
    p = ROOT / ".p71_fixes" / "logs" / "p0a_p1c_recompute.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1)[:4000])
    print(f"\n→ {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
