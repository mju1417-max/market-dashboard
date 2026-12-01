#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0-2 — 오염 WAVE 데이터(v1) vs 수리 패널·템플릿(v2) 비교 (읽기 전용).

비교 축
  1) 패널: 행 수·공통 (name,ts)·피처별 최대 차이·range_pos 유효성(0~1)·전방 라벨 동일성
  2) 템플릿: mu/sd·문턱(B5/B10)·해시·IS 템플릿 수
  3) 신호/성과: `online_evaluator.run_market`을 두 패널로 각각 돌려(그 패널로 만든 템플릿이
     곧 그 세계의 규칙) ACCEL 신호·WAVE 점수·OOS 선택(쿨다운만 / 일예산 10 / 일예산 5)을
     `build_wave_template_us.py`와 **같은 선택 함수**로 비교한다.
  4) 교차 적용(독립 재계산): v2 패널에 v1 템플릿을 얹으면 어떻게 되는지 — 데이터 효과와
     템플릿 효과를 분리하기 위한 보조 지표.

산출: research/wave_v1_v2_compare_20261119.json
사용: python3 research/wave_v1_v2_compare.py
"""
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research")
import online_evaluator as OE  # noqa: E402

R = Path("<WORKSPACE>/research")
P1 = R / ".pd19/v1"          # 2026-11-19 05:55 생성(수정 전 코드) 패널 사본
P2 = R / ".pd19"             # 2026-11-19 08:33 재생성(chunk_min 수리) 패널
T1 = R / "wave_template_us_v1.json"
T2 = R / "wave_template_us_v2.json"
OUT = R / "wave_v1_v2_compare_20261119.json"
CD = 1800


def run_world(panel_dir):
    """그 패널로 run_market을 돌려 (점수·선택에 필요한) 내부값을 그대로 받는다."""
    OE.PD19 = str(panel_dir)
    OE.WAVE_DEBUG.clear()
    OE.run_market("US", ["ACCELxWAVE"])
    d = dict(OE.WAVE_DEBUG)
    d["dbg_copy"] = {k: (np.array(v) if isinstance(v, np.ndarray) else v) for k, v in d.items()}
    return d


def select_cd(score, thr, ts, sym, oos_mask):
    """build_wave_template_us.py와 같은 선택(쿨다운만, 일예산 없음)."""
    idx = np.where(oos_mask)[0]
    order = idx[np.argsort(ts[idx], kind="mergesort")]
    last, out = {}, []
    for i in order:
        if score[i] < thr:
            continue
        s_, t = int(sym[i]), int(ts[i])
        if s_ in last and t - last[s_] < CD:
            continue
        last[s_] = t
        out.append(int(i))
    return out


def select_budget(score, thr, ts, sym, day, oos_mask, budget):
    """online_evaluator.CFG의 FIFO·일예산·쿨다운과 같은 선택."""
    idx = np.where(oos_mask)[0]
    order = idx[np.lexsort((ts[idx], day[idx]))]
    last, cur, used, out = {}, None, 0, []
    for i in order:
        if score[i] < thr:
            continue
        d = int(day[i])
        if d != cur:
            cur, used = d, 0
        if used >= budget:
            continue
        s_, t = int(sym[i]), int(ts[i])
        if s_ in last and t - last[s_] < CD:
            continue
        last[s_] = t
        out.append(int(i))
        used += 1
    return out


def world_stats(dbg, template_json):
    sc = np.array(dbg["score"], dtype=np.float64)
    ts = np.array(dbg["ts"], dtype=np.int64)
    sym = np.array(dbg["sym"], dtype=np.int64)
    lab = np.array(dbg["lab"], dtype=np.int64)
    is_oos = np.array(dbg["is_oos"], dtype=bool)
    mask = np.array(dbg["mask"], dtype=bool)
    if "day" in dbg:
        day = np.array(dbg["day"], dtype=np.int64)
    else:
        # WAVE_DEBUG는 세션일 배열을 노출하지 않는다 → 패널과 같은 함수로 복원(일예산 단위)
        day = OE.day_tod("US", ts)[0].astype(np.int64)
    cfg = OE.CFG["US"]
    out = {"n_rows": int(len(ts)), "mask_rows": int(mask.sum()),
           "mask_oos_rows": int((mask & is_oos).sum()),
           "judgeable_oos_signals": int((mask & is_oos & (lab >= 0)).sum()),
           "signals_oos": int((mask & is_oos).sum()),
           "score_mean_oos_mask": round(float(np.nanmean(sc[mask & is_oos])), 5)
           if int((mask & is_oos).sum()) else None,
           "score_p95_oos_mask": round(float(np.nanpercentile(sc[mask & is_oos], 95)), 5)
           if int((mask & is_oos).sum()) else None,
           "threshold_b5": template_json["threshold_b5"],
           "threshold_b10": template_json["threshold_b10"]}
    for bn in ("b5", "b10"):
        thr = float(template_json["threshold_%s" % bn])
        out["score_above_%s_oos" % bn] = int((mask & is_oos & (sc >= thr)).sum())
        for tag, sel in (("cd", select_cd(sc, thr, ts, sym, mask & is_oos)),
                         ("bud10", select_budget(sc, thr, ts, sym, day, mask & is_oos, 10)),
                         ("bud5", select_budget(sc, thr, ts, sym, day, mask & is_oos, 5))):
            tp = int(sum(1 for i in sel if lab[i] == 1))
            out["%s_%s" % (bn, tag)] = {
                "n_sel": len(sel), "tp": tp,
                "precision": round(tp / len(sel), 4) if sel else None,
                "judgeable": int(sum(1 for i in sel if lab[i] >= 0)),
                "sel_keys": [int(i) for i in sel]}
    return out


def main():
    d1 = json.loads(T1.read_text(encoding="utf-8"))
    d2 = json.loads(T2.read_text(encoding="utf-8"))
    doc = {"purpose": "P0-2 WAVE 오염 패널·템플릿 수정 전후 비교(읽기 전용)",
           "panels": {"v1": str(P1 / "US.npz"), "v2": str(P2 / "US.npz")},
           "templates": {"v1": str(T1), "v2": str(T2)}}
    z1 = np.load(P1 / "US.npz")
    z2 = np.load(P2 / "US.npz")
    names1 = json.loads((P1 / "US_meta.json").read_text())["symbols"]
    names2 = json.loads((P2 / "US_meta.json").read_text())["symbols"]
    doc["n_rows"] = {"v1": int(len(z1["ts"])), "v2": int(len(z2["ts"]))}
    doc["n_symbols"] = {"v1": len(names1), "v2": len(names2)}
    doc["n_events"] = {"v1": int(len(z1["ev_ts"])), "v2": int(len(z2["ev_ts"]))}

    # ── 1) 패널 차이 — sym은 각 meta 이름 목록의 인덱스이므로 이름으로 맞춘다
    k1 = {(names1[int(s)], int(t)): i for i, (s, t) in enumerate(zip(z1["sym"], z1["ts"]))}
    k2 = {(names2[int(s)], int(t)): i for i, (s, t) in enumerate(zip(z2["sym"], z2["ts"]))}
    common = sorted(set(k1) & set(k2))
    r1 = np.array([k1[k] for k in common], dtype=np.int64)
    r2 = np.array([k2[k] for k in common], dtype=np.int64)
    FN = json.loads((P2 / "US_meta.json").read_text())["feats"]
    f1 = z1["feats"][r1].astype(np.float64)
    f2 = z2["feats"][r2].astype(np.float64)
    delta = np.nanmax(np.abs(f1 - f2), axis=0)
    doc["panel_common_rows"] = len(common)
    doc["only_v1"] = len(k1) - len(common)
    doc["only_v2"] = len(k2) - len(common)
    doc["feature_max_abs_delta"] = {FN[i]: float(delta[i]) for i in range(18)}
    doc["feature_rows_changed_gt_0.01"] = {FN[i]: int(np.nansum(np.abs(f1[:, i] - f2[:, i]) > 0.01))
                                           for i in range(18)}
    for k in ("fwd_max", "fwd_close", "t_t5"):
        a = z1[k][r1].astype(np.float64)
        b = z2[k][r2].astype(np.float64)
        doc["common_%s_mismatch_rows" % k] = int(np.nansum(np.abs(a - b) > 1e-6))

    def rp_stats(z):
        rp = z["feats"][:, 10].astype(np.float64)
        return {"n": int(len(rp)), "invalid_lt0": int(np.nansum(rp < -1e-6)),
                "invalid_gt1": int(np.nansum(rp > 1 + 1e-6)),
                "in_0_1_pct": round(float(np.nanmean((rp >= -1e-6) & (rp <= 1 + 1e-6))) * 100, 2),
                "median": round(float(np.nanmedian(rp)), 4),
                "min": float(np.nanmin(rp)), "max": float(np.nanmax(rp))}

    doc["range_pos"] = {"v1": rp_stats(z1), "v2": rp_stats(z2),
                        "common_changed_gt_0.01": int(np.nansum(np.abs(f1[:, 10] - f2[:, 10]) > 0.01))}

    # ── 2) 템플릿 차이
    doc["template_diff"] = {
        "threshold_b5": [d1["threshold_b5"], d2["threshold_b5"],
                         round(d2["threshold_b5"] - d1["threshold_b5"], 6)],
        "threshold_b10": [d1["threshold_b10"], d2["threshold_b10"],
                          round(d2["threshold_b10"] - d1["threshold_b10"], 6)],
        "n_templates": [d1.get("n_templates"), d2.get("n_templates")],
        "n_is_signals": [d1.get("n_is_signals"), d2.get("n_is_signals")],
        "hash": [d1.get("hash"), d2.get("hash")],
        "mu_max_abs": float(np.max(np.abs(np.array(d2["mu"]) - np.array(d1["mu"])))),
        "sd_max_rel": float(np.max(np.abs(np.array(d2["sd"]) - np.array(d1["sd"]))
                                  / np.maximum(np.array(d1["sd"]), 1e-9))),
        "mu_range_pos": [d1["mu"][10], d2["mu"][10]],
        "sd_range_pos": [d1["sd"][10], d2["sd"][10]],
        "range_pos_definition": [d1.get("range_pos_definition"), d2.get("range_pos_definition")],
    }

    # ── 3) 세계 단위 비교(run_market: 그 패널로 만든 템플릿이 그 세계의 규칙)
    w1 = run_world(P1)
    w2 = run_world(P2)
    s1, s2 = world_stats(w1, d1), world_stats(w2, d2)
    doc["worlds"] = {"v1": s1, "v2": s2}

    def strip(d):
        return {k: ({kk: vv for kk, vv in v.items() if kk != "sel_keys"}
                    if isinstance(v, dict) else v) for k, v in d.items()}

    doc["worlds_stripped"] = {"v1": strip(s1), "v2": strip(s2)}
    # 선택 집합은 (이름, ts)로 비교한다 — sym은 패널별 이름 인덱스라 직접 비교할 수 없다
    nm1 = json.loads((P1 / "US_meta.json").read_text())["symbols"]
    nm2 = json.loads((P2 / "US_meta.json").read_text())["symbols"]
    t1_arr = np.array(w1["ts"], dtype=np.int64)
    t2_arr = np.array(w2["ts"], dtype=np.int64)
    s1_arr = np.array(w1["sym"], dtype=np.int64)
    s2_arr = np.array(w2["sym"], dtype=np.int64)

    def keyset(dbg_ts, dbg_sym, names, keys):
        return {(names[int(dbg_sym[i])], int(dbg_ts[i])) for i in keys}

    for bn in ("b5", "b10"):
        for tag in ("cd", "bud10", "bud5"):
            a = keyset(t1_arr, s1_arr, nm1, s1["%s_%s" % (bn, tag)]["sel_keys"])
            b = keyset(t2_arr, s2_arr, nm2, s2["%s_%s" % (bn, tag)]["sel_keys"])
            doc.setdefault("selection_overlap", {})["%s_%s" % (bn, tag)] = {
                "common": len(a & b), "only_v1": len(a - b), "only_v2": len(b - a),
                "jaccard": round(len(a & b) / max(1, len(a | b)), 4)}

    # ── 4) 교차 적용(독립 재계산): v2 패널 점수를 v1 템플릿으로
    sc = np.array(w2["score"], dtype=np.float64)
    ts = np.array(w2["ts"], dtype=np.int64)
    sym = np.array(w2["sym"], dtype=np.int64)
    lab = np.array(w2["lab"], dtype=np.int64)
    is_oos = np.array(w2["is_oos"], dtype=bool)
    mask = np.array(w2["mask"], dtype=bool)
    doc["cross_v2panel_v1template"] = {
        "note": "v2 패널 행에 v1 템플릿·mu/sd로 다시 채점(독립 재계산, build 스크립트와 ±1건 차이 가능)",
        "score_mean_oos_mask": round(float(np.nanmean(sc[mask & is_oos])), 5),
        "score_above_b5": int((mask & is_oos & (sc >= float(d1["threshold_b5"]))).sum()),
        "score_above_b10": int((mask & is_oos & (sc >= float(d1["threshold_b10"]))).sum()),
    }
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=float))
    print(json.dumps({"n_rows": doc["n_rows"], "common": doc["panel_common_rows"],
                      "only_v1": doc["only_v1"], "only_v2": doc["only_v2"],
                      "range_pos": doc["range_pos"],
                      "template_diff": doc["template_diff"],
                      "worlds": doc["worlds_stripped"],
                      "overlap": doc["selection_overlap"]}, ensure_ascii=False, indent=1))
    print("saved", OUT)


if __name__ == "__main__":
    main()
