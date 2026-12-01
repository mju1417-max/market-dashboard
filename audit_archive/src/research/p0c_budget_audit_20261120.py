#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-C — Causal FIFO 예산 `102건` 해명(실측 감사).

질문: DEV 10일 × @market 10건/일 = 최대 100건인데 왜 B(measured/check_grid)는 102건을 골랐나?

답을 만드는 기준
  · 예산일 = **의사결정(확정) 시각의 KST 날짜** (`common_ledger.select` 의 day = (time_ts+9h)//86400).
    A(연구용)는 봉 시각 날짜로 센다.
  · DEV 창은 11-09 07:00 ~ 11-19 00:00 KST 이고, 11-18 23:5x 봉은 확정 시각이 11-19 00:0x 로 넘어가
    **11번째 예산일(11-19)** 이 열린다. 그 날 후보가 2건이라 10+2 = 102.
  · 즉 102 는 위반이 아니라 "예산일 11개 × 10건" 상한(110) 안이다.

출력: research/p0c_budget_audit_20261120.json
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

R = Path("<WORKSPACE>/research")
sys.path.insert(0, str(R))
import common_ledger as CL  # noqa: E402

KST = timezone(timedelta(hours=9))


def day_of(epoch):
    return (int(epoch) + 9 * 3600) // 86400


def day_str(d):
    return datetime.fromtimestamp(d * 86400 - 9 * 3600, KST).strftime("%Y-%m-%d")


def hhmm(epoch):
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%d %H:%M")


def audit(rule, data, mode, lags, window="dev"):
    raw, sel = CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                mode=mode, lags=lags)
    raw_bar, sel_bar = CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                        mode=mode, lags=lags, time_basis="bar")
    dec = {m: CL.decision_epochs(data[m]["ts"], mode, lags, m) for m in data}
    rows = []
    for m, idx in sel.items():
        for i in idx:
            rows.append(dict(market=m, bar_ts=int(data[m]["ts"][i]), bar_day=day_of(data[m]["ts"][i]),
                             decision_ts=int(dec[m][i]), decision_day=day_of(dec[m][i]),
                             censored=bool(data[m].get("censored", np.zeros(1))[i])
                             if "censored" in data[m] else None))
    per_day = Counter(r["decision_day"] for r in rows)
    per_bar_day = Counter(r["bar_day"] for r in rows)
    day_rows = []
    for d in sorted(set(per_day) | set(per_bar_day)):
        n_sel = per_day.get(d, 0)
        n_bar = per_bar_day.get(d, 0)
        day_rows.append(dict(day=day_str(d), selected_by_decision_day=n_sel, selected_by_bar_day=n_bar,
                             cap=CL.BUDGET_PER_DAY,
                             over_cap_decision=n_sel > CL.BUDGET_PER_DAY,
                             over_cap_bar=n_bar > CL.BUDGET_PER_DAY))
    cross = [r for r in rows if r["bar_day"] != r["decision_day"]]
    n_sel_bar_basis = sum(len(v) for v in sel_bar.values())
    return dict(rule=rule, mode=mode,
                selected=len(rows), selected_bar_basis=n_sel_bar_basis,
                budget_days=sorted(day_str(d) for d in per_day),
                n_budget_days=len(per_day),
                cap_total=CL.BUDGET_PER_DAY * len(per_day),
                within_cap=len(rows) <= CL.BUDGET_PER_DAY * len(per_day),
                over_cap_days_decision=[d["day"] for d in day_rows if d["over_cap_decision"]],
                over_cap_days_bar=[d["day"] for d in day_rows if d["over_cap_bar"]],
                cross_midnight=dict(n=len(cross),
                                    examples=[dict(market=r["market"], bar=hhmm(r["bar_ts"]),
                                                   decision=hhmm(r["decision_ts"])) for r in cross[:5]]),
                per_day=day_rows,
                first=hhmm(min(r["bar_ts"] for r in rows)) if rows else None,
                last=hhmm(max(r["bar_ts"] for r in rows)) if rows else None)


def main() -> int:
    out_path = Path(sys.argv[1]) if len(sys.argv) > 1 else R / "p0c_budget_audit_20261120.json"
    data, skipped = CL.load("sparse", "dev", zcol="x_zvol")
    lags = CL.live_lags("UP")
    res = {"generated_at": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           "window": "dev", "window_kst": CL.WINDOWS["dev"], "days": CL._days("dev"),
           "budget": dict(per_day=CL.BUDGET_PER_DAY, unit="market", cooldown_sec=CL.COOLDOWN_SEC,
                          day_rule="(time_ts + 9h)//86400 — B(확정 시각) 기준. A(봉 시각)는 bar_ts 날짜."),
           "lags": lags, "markets_loaded": len(data), "skipped": len(skipped), "results": []}
    for rule in ("ACCEL", "ZVOL2.5"):
        for mode in ("measured", "check_grid"):
            res["results"].append(audit(rule, data, mode, lags))
    out_path.write_text(json.dumps(res, ensure_ascii=False, indent=1))
    print(json.dumps([dict(rule=r["rule"], mode=r["mode"], selected=r["selected"],
                           bar_basis=r["selected_bar_basis"], days=r["n_budget_days"],
                           cap=r["cap_total"], within=r["within_cap"],
                           over_bar=r["over_cap_days_bar"], cross=r["cross_midnight"]["n"],
                           first=r["first"], last=r["last"]) for r in res["results"]],
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
