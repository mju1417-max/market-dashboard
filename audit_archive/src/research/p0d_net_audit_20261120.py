#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-D — 두 보고의 순손익 합계 차이 해명(−90.92%p vs −103.3%p).

결론(이 스크립트가 실측으로 확인하는 것)
  · 두 숫자는 **같은 100건·같은 신호·같은 평가 규약(budget-proto-v2 A, 봉 시각 FIFO)** 이다.
  · 원장 합계 `net.sum` = **라벨이 확정된 88건**의 합 = −90.9177%p.
  · 평균 `mean_net` = −1.0332%p 는 **88건 평균**이다.
  · 보고 표에서 이 평균에 선택 수 100을 곱해 −103.3%p 라고 적은 것이 차이의 전부다
    (검열 12건 × −1.033 = −12.40%p 만큼 부풀려졌다).
  · ZVOL2.5 도 같은 구조: 100건 선택 · 86건 라벨 · 14건 검열, 합계 −54.74%p, 평균 −0.6365%p,
    평균×100 = −63.65%p(보고의 −63.6 은 이 계산).
  · 진입·청산·수수료: 패널 `net` = TP/SL/60분 규칙의 순손익에서 왕복 0.20%p 차감,
    진입은 신호 봉의 **다음 봉 시가**다(패널 정의). 검열 행은 평균·합계 모두에서 제외된다.

출력: research/p0d_net_audit_20261120.json
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

R = Path("<WORKSPACE>/research")
sys.path.insert(0, str(R))
import common_ledger as CL  # noqa: E402

KST = timezone(timedelta(hours=9))


def audit(rule, data):
    raw, sel = CL.select(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC)
    nets, gross, censor, rows = [], [], 0, []
    for m, idx in sel.items():
        d = data[m]
        for i in idx:
            net = float(d["net"][i])
            lab = d["lab"][i]
            if not np.isfinite(net):
                censor += 1
                continue
            nets.append(net)
            gross.append(net + CL.FEE_PCT)
            rows.append(dict(id=f"{m}@{int(d['ts'][i])}", market=m, bar_ts=int(d["ts"][i]),
                             lab=int(lab), net_pct=round(net, 4), gross_pct=round(net + CL.FEE_PCT, 4)))
    n_sel = sum(len(v) for v in sel.values())
    n_lab = len(nets)
    s = float(sum(nets))
    mean = s / n_lab if n_lab else None
    return dict(rule=rule, selected=n_sel, labelled=n_lab, censored=censor,
                sum_net_pct=round(s, 4), mean_net_pct=round(mean, 4) if mean is not None else None,
                sum_gross_pct=round(float(sum(gross)), 4),
                fee_pct_per_trade=CL.FEE_PCT,
                fee_total_pct=round((float(sum(gross)) - s), 4),
                mean_times_selected=round(mean * n_sel, 4) if mean is not None else None,
                inflation_vs_sum=round(mean * n_sel - s, 4) if mean is not None else None,
                inflation_equals_censored=(abs((mean * n_sel - s) - mean * censor) < 0.01
                                           if mean is not None else None),
                tp=int(sum(1 for r in rows if r["lab"] == 1)), fp=int(sum(1 for r in rows if r["lab"] == 0)),
                ids=[r["id"] for r in rows[:3]], sample=rows[:3])


def main() -> int:
    data, _ = CL.load("sparse", "dev", zcol="x_zvol")
    lags = CL.live_lags("UP")
    evals = json.loads((R / "sparse_v2_eval_20261120.json").read_text())
    out = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               window="dev", protocol=CL.PROTOCOL_VERSION, lags=lags,
               panel_def=dict(entry="신호 봉 다음 봉 시가(패널 규칙)", tp=CL.TP, sl=CL.SL,
                              hold_min=CL.HOLD, fee_pct=CL.FEE_PCT,
                              censored="기간 끝에서 결과 미확정 → 평균·합계에서 제외"),
               reconciled=[])
    for rule in ("ACCEL", "ZVOL2.5"):
        a = audit(rule, data)
        ref = evals["windows"]["dev"]["methods"]["sparse_v2"]["rules"][rule]["market"]
        a["track1_sparse_v2_report"] = dict(selected=ref["signals_selected"], labelled=ref["labelled"],
                                            censored=ref["censored"],
                                            sum_net_pct=ref["sum_net_pct"], mean_net_pct=ref["mean_net_pct"],
                                            precision=ref["precision"])
        a["agrees_with_track1"] = (
            a["selected"] == ref["signals_selected"] and a["labelled"] == ref["labelled"]
            and abs(a["sum_net_pct"] - ref["sum_net_pct"]) < 0.01
            and abs(a["mean_net_pct"] - ref["mean_net_pct"]) < 0.001)
        a["reported_103_style"] = round(a["mean_net_pct"] * 100, 2) if a["mean_net_pct"] else None
        out["reconciled"].append(a)
    # A(봉 시각)와 B(확정 시각)의 선택 집합 차이도 같은 자리에서 수치로 남긴다.
    for rule in ("ACCEL", "ZVOL2.5"):
        _, sA = CL.select(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC)
        _, sB = CL.select_causal(data, rule, CL.BUDGET_PER_DAY, "market", CL.COOLDOWN_SEC,
                                 mode="measured", lags=lags)
        a = {(m, int(i)) for m, idx in sA.items() for i in idx}
        b = {(m, int(i)) for m, idx in sB.items() for i in idx}
        out.setdefault("A_vs_B_selection", []).append(dict(
            rule=rule, A=len(a), B=len(b), both=len(a & b), only_A=len(a - b), only_B=len(b - a)))
    (R / "p0d_net_audit_20261120.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print(json.dumps(dict(reconciled=[{k: r[k] for k in ("rule", "selected", "labelled", "censored",
                                                          "sum_net_pct", "mean_net_pct",
                                                          "mean_times_selected", "inflation_vs_sum",
                                                          "agrees_with_track1", "reported_103_style")}
                                     for r in out["reconciled"]],
                          selection=out["A_vs_B_selection"]), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
