#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 후속 — 4단계: 보고용 백데이터 한 파일로 통합.

산출: research/evaluation_summaries/gpt_89th_early_capture_20261126.json
  (compare.json · variants.json · sim.json · causality.json · profile_945.json 의 핵심 +
   같은 창 비교(11-20~26) · 손익 분해 · 라이브 등록 상태를 다시 실측해 담는다.)
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p90_sim as S  # noqa: E402

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
P89 = os.path.join(WS, "research", ".p89_p1")
SUM = os.path.join(WS, "research", "evaluation_summaries", "gpt_89th_early_capture_20261126.json")
STATE = os.path.join(WS, "scheduled-actions", "🔬-up-shadow-entry-gap-r2", "state")


def jload(p):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return None


def main():
    pool = pd.read_pickle(os.path.join(OUT, "pool.pkl")).reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"].copy()
    by = {}
    for s, t in zip(g3["symbol"], g3["entry_ts_epoch"]):
        by.setdefault(s, []).append(int(t))
    ev["cap3"] = [any(r.onset_ep - 3600 <= t <= r.onset_ep + 300 for t in by.get(r.symbol, []))
                  for r in ev.itertuples(index=False)]
    ev_miss = ev[~ev.cap3].reset_index(drop=True)
    pool["cap_ep"] = pool["entry_ep"].where(pool["entry_ep"] >= 0, pool["ep"])

    # 급등군 행 표시(누락 사건 onset 직전 60분 안 후보 1점)
    import bisect
    idx = {}
    for i, (s, t) in enumerate(zip(pool["symbol"], pool["ep"])):
        idx.setdefault(s, []).append((int(t), i))
    for v in idx.values():
        v.sort()
    hit_i = set()
    for r in ev_miss.itertuples(index=False):
        v = idx.get(r.symbol)
        ts = [x[0] for x in v] if v else []
        j = bisect.bisect_right(ts, r.onset_ep) - 1
        if j >= 0 and ts[j] >= r.onset_ep - 3600:
            hit_i.add(v[j][1])
    pool["surge_row"] = pool.index.isin(hit_i)

    # ── 기준군 GEN3 20건/일
    g3["day"] = g3["day_kst"].fillna("")
    g3 = g3[g3["day"] != ""].copy()
    g3["cap_ep"] = g3["entry_ts_epoch"].astype("int64")
    ga = S.take_daily(g3.rename(columns={"pnl_pct": "pnl"}), "decision_epoch", ascending=True)

    # ── F 규칙(사전등록)
    RULES = {"rs15_max": -0.5, "turn_ratio_min": 0.8, "tv60_min_krw": 3e8}
    sub = pool[(pool.rs15 <= RULES["rs15_max"]) & (pool.turn_ratio >= RULES["turn_ratio_min"])
               & (pool.tv60 >= RULES["tv60_min_krw"])]
    f = S.take_daily(sub, "ep", ascending=True)

    def blk(df, ev_den, key="cap_ep"):
        st = S.stats(df["pnl"])
        st.update(S.capture(df, ev_den, key=key))
        st["days"] = int(df["day"].nunique())
        return st

    same = {}
    for lbl, df in (("GEN3_A_20perday", ga), ("EARLY_CAPTURE_R1", f)):
        d = df[df["day"] >= "2026-11-20"]
        same[lbl] = {"window": "2026-11-20~26",
                     "all": blk(d, ev), "missed_events": S.capture(d, ev_miss, key="cap_ep")}

    # ── 손익 분해(F 진입 중 '급등 직전 행' 비중)
    a = f[f.surge_row]
    b = f[~f.surge_row]
    decomp = {"entries": int(len(f)),
              "surge_row_entries": int(len(a)),
              "surge_row_mean_pct": (round(float(a.pnl.mean()), 4) if len(a) else None),
              "non_surge_entries": int(len(b)),
              "non_surge_mean_pct": (round(float(b.pnl.mean()), 4) if len(b) else None),
              "weighted_check_pct": (round(len(a) / max(len(f), 1) * float(a.pnl.mean())
                                          + len(b) / max(len(f), 1) * float(b.pnl.mean()), 4) if len(f) else None),
              "actual_mean_pct": round(float(f.pnl.mean()), 4) if len(f) else None,
              "note": "급등 직전 행(사후 라벨)은 +2.45%/건이지만 F 진입 180건 중 16건(8.9%)뿐이다 — 손익은 그 비중×평균의 합이다."}

    # ── 인과성 민감도 — 영수증으로 도착이 확인된 행만 남겼을 때(선택 편향 주의)
    sens = {}
    for lbl, msk in (("all_rows", pd.Series(True, index=sub.index)),
                     ("receipt_known", sub.arr_cnt60 >= 1),
                     ("receipt_rich_45bars_10min", (sub.arr_cnt60 >= 45) & (sub.arr_max60 <= 600))):
        s2 = sub[msk.reindex(sub.index).fillna(False)]
        t = S.take_daily(s2, "ep", ascending=True)
        d = t[t["day"] >= "2026-11-20"]
        st_ = S.stats(d["pnl"])
        sens[lbl] = {"pool": int(len(s2)), "n": st_.get("n"), "mean_pct": st_.get("mean_pct"),
                     "captured": S.capture(d, ev, key="cap_ep")["captured"],
                     "captured_missed": S.capture(d, ev_miss, key="cap_ep")["captured"],
                     "delay_min_median": round(float(d["delay_min"].median()), 1) if len(d) else None}
    # ── 라이브 상태
    st = jload(os.path.join(STATE, "shadow_entry_gap_status.json")) or {}
    ec = st.get("early_capture") or {}
    live = {"status_at_kst": st.get("at_kst"),
            "r2": {"verdict": (st.get("judgement") or {}).get("verdict"),
                   "n_matured": (st.get("judgement") or {}).get("n_matured"),
                   "n_blocks": (st.get("judgement") or {}).get("n_blocks"),
                   "arms": {k: {kk: (v or {}).get(kk) for kk in ("n", "mean_pct", "entered", "pf")}
                            for k, v in (st.get("arms") or {}).items()}},
            "candidates_DE": {"since": (st.get("candidates") or {}).get("since"),
                              "n_pool": (st.get("candidates") or {}).get("n_pool"),
                              "arms": {k: {kk: (v or {}).get(kk) for kk in ("n", "entered", "mean_pct", "blocked")}
                                       for k, v in ((st.get("candidates") or {}).get("arms") or {}).items()},
                              "turnover_effect": (st.get("candidates") or {}).get("turnover_effect_vs_gap_le_0")},
            "early_capture": {"since": ec.get("since"), "cycle": ec.get("cycle"),
                              "capture": ec.get("capture"), "judgement": ec.get("judgement"),
                              "gen3_reference": ec.get("gen3_reference"),
                              "store": ec.get("store")}}

    bundle = {
        "title": "89차 후속 — 조기 포착 Shadow(EARLY_CAPTURE_R1) 등록 + 누락 급등 945건 대조군 분석",
        "generated_at_kst": __import__("datetime").datetime.now(
            __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S"),
        "directive": "research/directives/gpt_89th_early_capture_shadow_20261126.md (#19092)",
        "prereg": "research/.p88_track_b/shadow_prereg_UP_EARLY_CAPTURE_R1.json",
        "rules": RULES,
        "meta": {"period": "2026-11-18~26", "dev": "11-18~23", "test": "11-24~26",
                 "budget": 20, "cooldown_min": 30, "hold_min": 120, "cost_roundtrip_pct": 0.1999,
                 "entry": "정보 도착(영수증 최대 지연) 뒤 첫 봉 시가 — 인과", "pool_rows": int(len(pool))},
        "events": {"total": int(len(ev)), "captured_gen3_ledger": int(ev.cap3.sum()),
                   "missed": int(len(ev_miss)), "missed_with_candidate_row": int(len(hit_i)),
                   "missed_without_candidate_row": int(len(ev_miss) - len(hit_i))},
        "surge_row_economics": {"n": int(len(hit_i)),
                                "mean_pnl_pct": round(float(pool[pool.surge_row].pnl.mean()), 4),
                                "median_pnl_pct": round(float(pool[pool.surge_row].pnl.median()), 4),
                                "win_rate_pct": round(100 * float((pool[pool.surge_row].pnl > 0).mean()), 1),
                                "pool_all_mean_pnl_pct": round(float(pool.pnl.mean()), 4),
                                "note": "급등 직전 행은 사후 라벨이다(선택에 쓰지 않음). 이 행들의 +2.45%/건이 조기 포착의 상한이고, 실제 손익은 그 행을 얼마나 골라내는가에 달렸다."},
        "compare": jload(os.path.join(OUT, "compare.json")),
        "exante_rs_19114": jload(os.path.join(OUT, "exante_rs.json")),
        "variants": jload(os.path.join(OUT, "variants.json")),
        "sim": jload(os.path.join(OUT, "sim.json")),
        "causality": jload(os.path.join(OUT, "causality.json")),
        "profile_945": jload(os.path.join(OUT, "profile_945.json")),
        "same_window_11_20_26": same,
        "decomposition": decomp,
        "causality_sensitivity": sens,
        "live_state": live,
        "artifacts": {
            "pool": "research/.p90_early/pool.pkl",
            "compare": "research/.p90_early/compare.json",
            "variants": "research/.p90_early/variants.json",
            "sim": "research/.p90_early/sim.json",
            "causality": "research/.p90_early/causality.json",
            "runner": "scheduled-actions/🔬-up-shadow-entry-gap-r2/runner/early_capture.py",
            "store": "scheduled-actions/🔬-up-shadow-entry-gap-r2/state/shadow_early_capture.jsonl",
            "preview_md": "research/reports/preview_20261127_0400_p90.md",
            "preview_json": "research/evaluation_summaries/preview_20261127_0400_p90.json",
        },
    }
    os.makedirs(os.path.dirname(SUM), exist_ok=True)
    json.dump(bundle, open(SUM, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: bundle[k] for k in ("events", "surge_row_economics", "decomposition")},
                     ensure_ascii=False, indent=1))
    print("same_window:", json.dumps(same, ensure_ascii=False)[:900])
    print("saved", SUM, os.path.getsize(SUM))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
