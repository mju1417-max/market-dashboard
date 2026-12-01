#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/wave_v1_v2_common.py — WAVE v1 vs v2, **공통 818,756행에 고정**한 재비교(P1-1).

왜 다시 하나
  2026-11-19 14차 비교(`wave_v1_v2_compare.py`)는 패널 **차이**는 공통행으로 셌지만,
  신호·선택 비교(`worlds`)는 각 패널의 전체 행(v1 1,119,758 / v2 1,142,698)으로 돌렸다.
  그러면 v2에만 있는 22,940행(신규 수집분)이 선택·정밀도에 섞여 "데이터 효과"와
  "템플릿 효과"를 분리할 수 없다. 여기서는 **양쪽에 모두 있는 (종목, 봉시각) 행만** 남기고
  두 세계를 다시 채점·선택한다.

  · v1 세계 = v1 패널 + v1 mu/sd + v1 템플릿(v1 IS 구간에서 동결)
  · v2 세계 = v2 패널 + v2 mu/sd + v2 템플릿(v2 IS 구간에서 동결)
  · 두 세계 모두 같은 (종목, 봉시각) 집합만 사용 → 남는 차이는 range_pos 정의(max→min)와
    그로 인한 mu/sd·템플릿·문턱뿐이다.

문턱(B5/B10) 출처
  `online_evaluator.thr_from_is`: IS ACCEL 신호 점수를 내림차순 정렬해 **B × (IS 일수)** 번째 값을 쓴다.
  US IS 일수 = 3(2026-11-11~13) → B5 = 15번째, B10 = 30번째. 각 템플릿 JSON의
  `threshold_b5/b10`, `n_is_signals`, `is_days`, `parity`를 그대로 인용해 표에 적는다.

읽기 전용(.pd19 패널·템플릿 JSON만 읽는다). 산출: research/wave_v1_v2_common_20261119.json
사용: python3 research/wave_v1_v2_common.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

R = Path("<WORKSPACE>/research")
sys.path.insert(0, str(R))
import online_evaluator as OE                      # noqa: E402
import wave_v1_v2_compare as C                     # noqa: E402  (run_world/select_* 재사용)

P1, P2 = R / ".pd19/v1", R / ".pd19"
T1, T2 = R / "wave_template_us_v1.json", R / "wave_template_us_v2.json"
OUT = R / "wave_v1_v2_common_20261119.json"


def world_frames(dirpath, template_json):
    dbg = C.run_world(dirpath)
    names = json.loads((Path(dirpath) / "US_meta.json").read_text())["symbols"]
    ts = np.array(dbg["ts"], dtype=np.int64)
    sym = np.array(dbg["sym"], dtype=np.int64)
    keys = [(names[int(s)], int(t)) for s, t in zip(sym, ts)]
    return dict(dbg=dbg, names=names, ts=ts, sym=sym, keys=keys,
                score=np.array(dbg["score"], dtype=np.float64),
                lab=np.array(dbg["lab"], dtype=np.int64),
                mask=np.array(dbg["mask"], dtype=bool),
                is_oos=np.array(dbg["is_oos"], dtype=bool),
                day=OE.day_tod("US", ts)[0].astype(np.int64),
                template=template_json)


def stats_on(frame, idx, template_json, tag):
    """idx = 공통행에 해당하는 이 세계의 행 인덱스. 그 행들만으로 선택·정밀도를 센다."""
    sc, ts, sym = frame["score"][idx], frame["ts"][idx], frame["sym"][idx]
    lab, mask, oos, day = (frame["lab"][idx], frame["mask"][idx],
                           frame["is_oos"][idx], frame["day"][idx])
    out = dict(tag=tag, n_rows=int(len(idx)), mask_rows=int(mask.sum()),
               mask_oos=int((mask & oos).sum()),
               signals_with_label=int((mask & oos & (lab >= 0)).sum()),
               score_mean_oos=round(float(np.nanmean(sc[mask & oos])), 5)
               if int((mask & oos).sum()) else None,
               score_p95_oos=round(float(np.nanpercentile(sc[mask & oos], 95)), 5)
               if int((mask & oos).sum()) else None)
    for bn in ("b5", "b10"):
        thr = float(template_json["threshold_%s" % bn])
        out["thr_%s" % bn] = thr
        out["above_%s_oos" % bn] = int((mask & oos & (sc >= thr)).sum())
        for how, sel in (("cd", C.select_cd(sc, thr, ts, sym, mask & oos)),
                         ("bud10", C.select_budget(sc, thr, ts, sym, day, mask & oos, 10)),
                         ("bud5", C.select_budget(sc, thr, ts, sym, day, mask & oos, 5))):
            tp = int(sum(1 for i in sel if lab[i] == 1))
            out["%s_%s" % (bn, how)] = dict(
                n_sel=len(sel), tp=tp, precision=round(tp / len(sel), 4) if sel else None,
                judgeable=int(sum(1 for i in sel if lab[i] >= 0)),
                keys=[(frame["names"][int(sym[i])], int(ts[i])) for i in sel])
    return out


def main():
    d1 = json.loads(T1.read_text(encoding="utf-8"))
    d2 = json.loads(T2.read_text(encoding="utf-8"))
    w1 = world_frames(P1, d1)
    w2 = world_frames(P2, d2)
    pos1 = {k: i for i, k in enumerate(w1["keys"])}
    pos2 = {k: i for i, k in enumerate(w2["keys"])}
    # 기준은 **패널 .npz의 (종목, 봉시각)** 이다. 후보 테이블(WAVE_DEBUG)은 패널 꼬리 60봉을
    # DB에서 더 계산해 행이 더 많으므로, 그것으로 맞추면 '공통 패널 행'이 아니게 된다.
    z1 = np.load(P1 / "US.npz")
    z2 = np.load(P2 / "US.npz")
    nm1 = json.loads((P1 / "US_meta.json").read_text())["symbols"]
    nm2 = json.loads((P2 / "US_meta.json").read_text())["symbols"]
    pk1 = {(nm1[int(s)], int(t)) for s, t in zip(z1["sym"], z1["ts"])}
    pk2 = {(nm2[int(s)], int(t)) for s, t in zip(z2["sym"], z2["ts"])}
    panel_common = pk1 & pk2
    common = sorted(k for k in panel_common if k in pos1 and k in pos2)
    i1 = np.array([pos1[k] for k in common], dtype=np.int64)
    i2 = np.array([pos2[k] for k in common], dtype=np.int64)
    s1 = stats_on(w1, i1, d1, "v1")
    s2 = stats_on(w2, i2, d2, "v2")
    doc = dict(
        purpose="WAVE v1 vs v2 — 공통 (종목, 봉시각) 행에 고정한 재비교(P1-1)",
        panels={"v1": str(P1 / "US.npz"), "v2": str(P2 / "US.npz")},
        templates={"v1": str(T1), "v2": str(T2)},
        rows={"panel_v1": len(pk1), "panel_v2": len(pk2), "panel_common": len(panel_common),
              "panel_only_v1": len(pk1 - pk2), "panel_only_v2": len(pk2 - pk1),
              "candidate_rows_v1": len(w1["keys"]), "candidate_rows_v2": len(w2["keys"]),
              "fixed_rows_used": len(common),
              "dropped_from_panel": len(panel_common) - len(common),
              "note": "두 패널 모두에 있는 (종목, 봉시각) 행만 사용. 후보 테이블의 꼬리봉은 제외."}, 
        threshold_source=dict(
            rule="online_evaluator.thr_from_is: IS 신호 점수 내림차순 B×IS일수 번째 값",
            us_is_days=d2.get("is_days"), n_is_signals_v2=d2.get("n_is_signals"),
            b5_rank=5 * len(d2.get("is_days") or []), b10_rank=10 * len(d2.get("is_days") or []),
            v1=dict(threshold_b5=d1.get("threshold_b5"), threshold_b10=d1.get("threshold_b10"),
                    parity=d1.get("parity"), range_pos_definition=d1.get("range_pos_definition")),
            v2=dict(threshold_b5=d2.get("threshold_b5"), threshold_b10=d2.get("threshold_b10"),
                    parity=d2.get("parity"), range_pos_definition=d2.get("range_pos_definition"))),
        worlds={"v1": s1, "v2": s2})
    ov = {}
    for bn in ("b5", "b10"):
        for how in ("cd", "bud10", "bud5"):
            a = set(s1["%s_%s" % (bn, how)]["keys"])
            b = set(s2["%s_%s" % (bn, how)]["keys"])
            ov["%s_%s" % (bn, how)] = dict(common=len(a & b), only_v1=len(a - b),
                                           only_v2=len(b - a),
                                           jaccard=round(len(a & b) / max(1, len(a | b)), 4))
    doc["selection_overlap"] = ov
    for s in (s1, s2):
        for bn in ("b5", "b10"):
            for how in ("cd", "bud10", "bud5"):
                s["%s_%s" % (bn, how)].pop("keys", None)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    show = {k: {kk: vv for kk, vv in v.items() if not isinstance(vv, dict)}
            for k, v in (("v1", s1), ("v2", s2))}
    print(json.dumps(dict(rows=doc["rows"], threshold=doc["threshold_source"],
                          worlds=show, overlap=ov), ensure_ascii=False, indent=1))
    print("saved", OUT)


if __name__ == "__main__":
    main()
