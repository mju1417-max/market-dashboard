#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p58_track_a.py — GPT 제58차 트랙A 회귀검증

산출물(.p58_track_a/*)을 **원자료에서 다시 계산**해 대조한다(스크립트 값을 그대로 믿지 않는다).
  · 1분봉(읽기전용 npz) → clean 사건 재계산(시각 연속·내부 결측·수익률)
  · clean 사건 + 선택 알림 → 정밀도·재현율·선행시간·사전포착 재계산
  · 15건 예산·쿨다운·점수 선택 규칙 불변식
  · 항목3 지연(2봉) 일관성
  · 보호파일 sha256 전/후 동일
결과: research/test_results/verify_p58_track_a_20261122.json
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p58_track_a"
P57 = RES / ".p57_track_b"
TEST_JSON = RES / "test_results" / "verify_p58_track_a_20261122.json"
REPORT = RES / "reports" / "gpt_58th_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_58th_track_a_20261122.json"
SCRIPT = RES / "p58_track_a_audit_detect.py"

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]
SURGE_NAME = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}
K_LIST = (5, 15, 30)
ENTRY_LAG_BARS = 2
CHECKS: list = []


def chk(cid: str, desc: str, ok: bool, detail=""):
    CHECKS.append({"id": cid, "desc": desc, "pass": bool(ok), "detail": str(detail)[:400]})
    return ok


def jload(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def main() -> int:
    audit = jload(OUT / "audit.json", {}) or {}
    det = jload(OUT / "detect.json", {}) or {}
    i3rows = jload(OUT / "item3_rows.json", {}) or {}
    b0 = jload(OUT / "boundary_before.json", {}) or {}
    b1 = jload(OUT / "boundary_after.json", {}) or {}
    summ = jload(SUMMARY, {}) or {}
    p57ev = jload(P57 / "ops_events.json", {}) or {}
    p57det = jload(P57 / "detect.json", {}) or {}

    # ── 원자료
    z = np.load(P57 / "ops_bars.npz")
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    zc = np.load(OUT / "clean_events.npz")
    ce: dict = {}
    for k in zc.files:
        h, mk, _ = k.split("|")
        ce.setdefault(int(h), {})[mk] = zc[k]
    evs = {h: {} for h in (5, 15, 60)}
    for h in (5, 15, 60):
        for mk, arr in ce[h].items():
            t = np.asarray(bars[mk]["t"], np.int64)
            c = np.asarray(bars[mk]["c"], float)
            rows = []
            for i in arr:
                i = int(i)
                rows.append((int(t[i]) - h * 60, int(t[i]),
                             round(float(c[i] / c[i - h] - 1) * 100, 3)))
            rows.sort()
            evs[h][mk] = rows
    data_end = {mk: int(np.asarray(bars[mk]["t"], np.int64)[-1]) for mk in bars}

    # ═════ A. 원자료·57차 재현
    T = audit.get("types", {})
    src = audit.get("source", {})
    chk("A1", "audit.json 존재·시장 302", audit.get("markets") == 302 and bool(audit), audit.get("markets"))
    chk("A2", "1분봉 행수 1,793,598 재현", audit.get("rows") == 1793598,
        f"{audit.get('rows')} vs {sum(len(b['t']) for b in bars.values())}")
    chk("A2b", "적재 행수를 원자료에서 재확인", sum(len(b["t"]) for b in bars.values()) == 1793598,
        sum(len(b["t"]) for b in bars.values()))
    for hid, h in (("A3", 5), ("A4", 15), ("A5", 60)):
        v = T.get(SURGE_NAME[h], {})
        exp = {5: 1206, 15: 497, 60: 386}[h]
        chk(hid, f"{SURGE_NAME[h]} 시각 정확형 {exp:,}건 재현", v.get("n_time_strict") == exp,
            v.get("n_time_strict"))
    chk("A6", "57차 ops_events.json 집계와 동일",
        all(T.get(SURGE_NAME[h], {}).get("n_time_strict") == (p57ev.get("totals", {}) or {}).get(SURGE_NAME[h])
            for h in (5, 15, 60)),
        {SURGE_NAME[h]: (T.get(SURGE_NAME[h], {}).get("n_time_strict"),
                         (p57ev.get("totals", {}) or {}).get(SURGE_NAME[h])) for h in (5, 15, 60)})
    chk("A7", "읽기전용 원자료(ops_bars.npz) 미변경",
        src.get("npz_sha256") == sha(P57 / "ops_bars.npz"), sha(P57 / "ops_bars.npz")[:16])
    chk("A8", "원천 DB 경로 기록(운영 모의투자 1분봉)",
        "업비트-모의투자-분석" in str((src.get("meta") or {}).get("source", "")),
        (src.get("meta") or {}).get("source"))

    # ═════ B. clean 사건 전수 재계산
    chk("B1", "clean_events.npz 3타입 존재", all(h in ce and len(ce[h]) > 0 for h in (5, 15, 60)),
        {h: len(ce.get(h, {})) for h in (5, 15, 60)})
    for h in (5, 15, 60):
        v = T.get(SURGE_NAME[h], {})
        chk(f"B2-{h}", f"{SURGE_NAME[h]} clean 사건 수 일치",
            sum(len(x) for x in ce[h].values()) == v.get("n_clean"),
            (sum((len(x) for x in ce[h].values())), v.get("n_clean")))
    # 모든 clean 사건을 원자료에서 재확인
    bad_span = bad_ret = bad_cnt = 0
    n_all = 0
    for h, thr in SURGES:
        for mk, arr in ce[h].items():
            t = np.asarray(bars[mk]["t"], np.int64)
            c = np.asarray(bars[mk]["c"], float)
            for i in arr:
                i = int(i)
                n_all += 1
                if int(t[i] - t[i - h]) != h * 60:
                    bad_span += 1
                if (float(c[i] / c[i - h] - 1) * 100) < thr:
                    bad_ret += 1
                lo = int(np.searchsorted(t, int(t[i]) - h * 60, "left"))
                if int(i - lo + 1) != h + 1:
                    bad_cnt += 1
    chk("B3", f"clean 사건 {n_all:,}건 전부 시각 연속(t[i]-t[i-h]=h*60)", bad_span == 0, f"위반 {bad_span}")
    chk("B4", "clean 사건 전부 창 내부 결측 0(관측봉 h+1)", bad_cnt == 0, f"위반 {bad_cnt}")
    chk("B5", "clean 사건 전부 임계 이상 수익", bad_ret == 0, f"위반 {bad_ret}")
    ok_order = all(T.get(SURGE_NAME[h], {}).get("n_index_lag", 0) >=
                   T.get(SURGE_NAME[h], {}).get("n_time_strict", 0) for h in (5, 15, 60))
    chk("B6", "지수 지연형 >= 시각 정확형(모든 타입)", ok_order,
        {h: (T.get(SURGE_NAME[h], {}).get("n_time_strict"), T.get(SURGE_NAME[h], {}).get("n_index_lag"))
         for h in (5, 15, 60)})
    ok_diff = all(
        T.get(SURGE_NAME[h], {}).get("n_index_lag", 0) - T.get(SURGE_NAME[h], {}).get("n_time_strict", 0) ==
        T.get(SURGE_NAME[h], {}).get("n_index_only_false", 0) - T.get(SURGE_NAME[h], {}).get("n_time_only_vs_index", 0)
        for h in (5, 15, 60))
    chk("B7", "집합 산술: 지수형−시각형 = 지수형만 − 시각형만", ok_diff,
        {h: (T.get(SURGE_NAME[h], {}).get("n_index_only_false"),
             T.get(SURGE_NAME[h], {}).get("n_time_only_vs_index")) for h in (5, 15, 60)})
    ok_span = True
    span_dbg = {}
    for h in (5, 15, 60):
        exs = T.get(SURGE_NAME[h], {}).get("index_only_examples", [])
        span_dbg[h] = [x["actual_span_min"] for x in exs]
        if not exs or any(float(x["actual_span_min"]) <= h for x in exs):
            ok_span = False
    chk("B8", "가짜 사건 예시 전건 실제 경과분 > h분", ok_span, span_dbg)
    chk("B9", "동종 중복(h분 이내 재발) 쌍 0", all(
        T.get(SURGE_NAME[h], {}).get("same_type_dup_pairs_lt_h", 0) == 0 for h in (5, 15, 60)),
        {h: T.get(SURGE_NAME[h], {}).get("same_type_dup_pairs_lt_h") for h in (5, 15, 60)})
    # 에피소드 병합 재계산
    all_ev = []
    for h in (5, 15, 60):
        for mk, arr in ce[h].items():
            t = np.asarray(bars[mk]["t"], np.int64)
            for i in arr:
                all_ev.append((mk, int(t[i]) - h * 60, int(t[i])))
    bymk: dict = {}
    for mk, S, E in all_ev:
        bymk.setdefault(mk, []).append((S, E))
    epis = 0
    for mk, rs in bymk.items():
        rs.sort()
        cur_e = None
        for S, E in rs:
            if cur_e is not None and S <= cur_e:
                cur_e = max(cur_e, E)
            else:
                if cur_e is not None:
                    epis += 1
                cur_e = E
        if cur_e is not None:
            epis += 1
    ct = audit.get("cross_type", {})
    chk("B10", "고유 급등 에피소드 수 재계산 일치",
        epis == ct.get("n_unique_episodes") == 902 and len(all_ev) == ct.get("n_typed_events_clean") == 2089,
        {"episodes": epis, "json": ct.get("n_unique_episodes"), "events": len(all_ev),
         "json_events": ct.get("n_typed_events_clean")})

    # ═════ C. 창 혼동 규모
    wc = det.get("window_confusion", {})
    r15 = wc.get("ret15_span", {})
    dh = wc.get("disthigh60_span", {})
    chk("C1", "ret15 창: 정확+늘어남 = 전체", (r15.get("exact", 0) + r15.get("stretched", 0)) == r15.get("n"),
        (r15.get("exact"), r15.get("stretched"), r15.get("n")))
    chk("C2", "disthigh60 창: 60<90<120분 초과 단조",
        0 <= dh.get("gt_120", 0) <= dh.get("gt_90", 0) <= dh.get("gt_60", 0) <= dh.get("n", 0),
        (dh.get("gt_60"), dh.get("gt_90"), dh.get("gt_120"), dh.get("n")))
    chk("C3", "disthigh60 실제 중앙 커버 > 60분(관측봉 60개 문제)", (dh.get("p50") or 0) > 60, dh.get("p50"))
    chk("C4", "창 혼동 표본 = V1 알림 22,545건", dh.get("n") == 22545, dh.get("n"))

    # ═════ D. 57차 기준 재현·정확형 대조
    ref = det.get("reference_57", {})
    ex = det.get("exact_vs_p57", {})
    chk("D1", "V1 알림 22,545건 재현(57차 detect.json 일치)",
        ref.get("n_alerts_V1") == 22545 == ref.get("p57_json_V1") ==
        (p57det.get("detection") or {}).get("n_alerts"),
        (ref.get("n_alerts_V1"), ref.get("p57_json_V1")))
    chk("D2", "V1 하루 1,610.4건 재현", ref.get("alerts_per_day_V1") == 1610.4, ref.get("alerts_per_day_V1"))
    v1 = ex.get("V1_base", {})
    chk("D3", "정확형 집합 산술(both+exact_only=exact)",
        v1.get("n_both", 0) + v1.get("n_exact_not_in_p57", 0) == v1.get("n_exact"), v1)
    chk("D4", "57차 알림 중 정확창 성립 비율 0.5~1.0",
        0.5 < (v1.get("share_exact_of_p57") or 0) <= 1.0, v1.get("share_exact_of_p57"))
    chk("D5", "정확형 V1 알림 > 0", (v1.get("n_exact") or 0) > 0, v1.get("n_exact"))

    # ═════ E. 중복제거·15건 예산 불변식
    Dd = det.get("detection", {})
    for key in Dd:
        v = Dd[key]
        sel = v.get("alert_eval", [])
        chk(f"E1-{key}", f"{key}: 선택 = 15×일수",
            v.get("n_selected_15day") == 15 * v.get("days") == len(sel),
            (v.get("n_selected_15day"), 15 * v.get("days"), len(sel)))
    for key in Dd:
        g = Dd[key].get("selection_guard", {})
        okmax = all(x.get("n_selected", 0) <= 15 for x in g.values())
        okbind = all(x.get("n_candidates", 0) >= 15 for x in g.values())
        oktop = all(abs((x.get("min_selected_score") or 0) - (x.get("score_15th") or 0)) < 1e-9
                    for x in g.values())
        chk(f"E2-{key}", f"{key}: 날짜별 ≤15건", okmax, {d: x.get("n_selected") for d, x in list(g.items())[:3]})
        chk(f"E3-{key}", f"{key}: 예산이 실제로 묶임(후보≥15/일)", okbind,
            {d: x.get("n_candidates") for d, x in list(g.items())[:3]})
        chk(f"E4-{key}", f"{key}: 선택 = 점수 상위 15(규칙 준수)", oktop,
            {d: (x.get("score_15th"), x.get("min_selected_score")) for d, x in list(g.items())[:2]})
    for key in Dd:
        sel = Dd[key].get("alert_eval", [])
        bysym: dict = {}
        for r in sel:
            bysym.setdefault(r["sym"], []).append(r["t"])
        okcool = all(all(b - a >= 60 * 60 for a, b in zip(sorted(v2), sorted(v2)[1:]))
                     for v2 in bysym.values())
        chk(f"E5-{key}", f"{key}: 종목 쿨다운 60분 준수", okcool, f"종목 {len(bysym)}")
    chk("E6", "선택 알림이 시장 관측 범위 안(i+62 < n)",
        all(r["i"] + ENTRY_LAG_BARS + 60 < len(bars[r["sym"]]["t"])
            for key in Dd for r in Dd[key].get("alert_eval", [])),
        "all")

    # ═════ F. 지표 독립 재계산(clean 사건 + 선택 알림만 사용)
    def next_S(mk, t, horizon_min):
        for S, E, _r in evs[5].get(mk, []):
            if S > t:
                return S if S - t <= horizon_min * 60 else None
        return None

    def recompute(key):
        v = Dd[key]
        sel = v["alert_eval"]
        out = {"precision": {}, "precatch": {}, "leads": [], "n_hit": {}}
        for k in K_LIST:
            hits = [1 if next_S(r["sym"], r["t"], k) is not None else 0 for r in sel]
            out["n_hit"][k] = int(sum(hits))
            out["precision"][k] = round(float(np.mean(hits)), 4) if hits else None
        leads = []
        for r in sel:
            S = next_S(r["sym"], r["t"], 60)
            if S is not None:
                leads.append((S - r["t"]) / 60.0)
        out["leads"] = leads
        out["lead_mean"] = round(float(np.mean(leads)), 1) if leads else None
        out["lead_median"] = round(float(np.median(leads)), 1) if leads else None
        for k in K_LIST:
            out["precatch"][k] = int(sum(1 for x in leads if x >= k))
        # 재현율
        rec = {}
        for k in K_LIST:
            tot = hit = 0
            al_by: dict = {}
            for r in sel:
                al_by.setdefault(r["sym"], []).append(r["t"])
            for mk, rows in evs[5].items():
                al = sorted(al_by.get(mk, []))
                for S, E, _r in rows:
                    if E + 60 * 60 > data_end.get(mk, 0):
                        continue
                    tot += 1
                    j = int(np.searchsorted(al, S - k * 60, "left"))
                    if j < len(al) and al[j] < S:
                        hit += 1
            rec[k] = {"n_events": tot, "n_hit": hit, "recall": round(hit / tot, 4) if tot else None}
        out["recall"] = rec
        return out

    for key in ("V1_base|exact", "V1_base|p57", "V2_strict|exact", "V3_accum|exact"):
        v = Dd[key]
        m = v["metrics_selected"]
        rc = recompute(key)
        okp = all(abs((rc["precision"][k] or 0) - (m["precision_within"][f"{k}m"] or 0)) < 1e-9 for k in K_LIST)
        okpc = all(rc["precatch"][k] == m["precatch_count"][f"{k}m"] for k in K_LIST)
        okl = (rc["lead_median"] == m["lead_median_min"] and rc["lead_mean"] == m["lead_mean_min"])
        okr = all(abs((rc["recall"][k]["recall"] or 0) -
                      ((v["recall_selected"][f"{k}m"] or {}).get("recall") or 0)) < 1e-9 for k in K_LIST)
        chk(f"F1-{key}", f"{key}: 정밀도 재계산 일치", okp,
            (rc["precision"], m["precision_within"]))
        chk(f"F2-{key}", f"{key}: 사전포착 건수 재계산 일치", okpc, (rc["precatch"], m["precatch_count"]))
        chk(f"F3-{key}", f"{key}: 선행 평균·중앙 재계산 일치", okl,
            (rc["lead_mean"], rc["lead_median"], m["lead_mean_min"], m["lead_median_min"]))
        chk(f"F4-{key}", f"{key}: 재현율 재계산 일치", okr,
            ({k: rc["recall"][k]["recall"] for k in K_LIST},
             {k: (v["recall_selected"][f"{k}m"] or {}).get("recall") for k in K_LIST}))
    m1 = Dd["V1_base|exact"]["metrics_selected"]
    chk("F5", "정밀도 k 단조 증가(5≤15≤30분)", m1["precision_within"]["5m"] <=
        m1["precision_within"]["15m"] <= m1["precision_within"]["30m"], m1["precision_within"])
    chk("F6", "사전포착 k 단조 감소(5≥15≥30분)", m1["precatch_count"]["5m"] >=
        m1["precatch_count"]["15m"] >= m1["precatch_count"]["30m"], m1["precatch_count"])
    chk("F7", "전체 알림 지표는 예산 선택 전 원 알림 수와 일치",
        all(Dd[k]["metrics_all_alerts"]["n_alerts"] == Dd[k]["n_raw"] for k in Dd),
        {k: (Dd[k]["metrics_all_alerts"]["n_alerts"], Dd[k]["n_raw"]) for k in list(Dd)[:3]})
    # 예산 효과 방향: 선택이 정밀도↑·재현율↓
    a5 = Dd["V1_base|exact"]["metrics_all_alerts"]["precision_within"]["5m"]
    s5 = m1["precision_within"]["5m"]
    ar5 = Dd["V1_base|exact"]["recall_all_alerts"]["5m"]["recall"]
    sr5 = Dd["V1_base|exact"]["recall_selected"]["5m"]["recall"]
    chk("F8", "15건 예산: 정밀도 상승·재현율 하락 방향", s5 > a5 and sr5 < ar5, (a5, s5, ar5, sr5))

    # ═════ G. 항목3(사후추격·매수가능 시점)
    I3 = det.get("item3", {})
    rows = (i3rows.get("rows") or {}).get("V1_base|exact", [])
    mt = [r for r in rows if r.get("matched")]
    v3 = I3.get("V1_base|exact", {})
    chk("G1", "항목3 일치 건수 재계산 일치", v3.get("n_matched") == len(mt),
        (v3.get("n_matched"), len(mt)))
    dly = [round(r["earliest_lead_min"] - r["executable_lead_min"], 2)
           for r in mt if r.get("earliest_lead_min") is not None and r.get("executable_lead_min") is not None]
    ident = [r for r in mt if r.get("delay_buy_minus_lock") is not None and r.get("executable_lead_min") is not None]
    chk("G2", "최초전조→매수가능 지연 = 기록된 봉 지연(2~3분)",
        bool(dly) and all(2.0 - 1e-9 <= x <= 3.0 + 1e-9 for x in dly) and
        all(abs((r["earliest_lead_min"] - r["executable_lead_min"]) - r["delay_buy_minus_lock"]) < 1e-9
            for r in ident) and round(float(np.median(dly)), 1) == 2.0,
        (sorted(set(dly))[:5], len(ident)))
    dsel = [round(r["lead_alert_min"] - r["sel_exec_lead_min"], 2)
            for r in mt if r.get("sel_exec_lead_min") is not None]
    chk("G3", "선택 알림→매수가능 지연 2~3분(2봉, 결측 시 3분)",
        bool(dsel) and all(2.0 - 1e-9 <= x <= 3.0 + 1e-9 for x in dsel) and
        round(float(np.median(dsel)), 1) == 2.0, sorted(set(dsel))[:5])
    chk("G4", "규칙상 점화 후 알림(사후추격) = 전건",
        v3.get("already_started", {}).get("by_rule_ret15_ge_1pct") == v3.get("n_matched") and
        abs((v3.get("already_started", {}).get("share_by_rule") or 0) - 1.0) < 1e-9,
        v3.get("already_started"))
    a = v3.get("already_started", {}).get("by_price_above_surge_base_gt_0pct", 0)
    p = v3.get("pre_onset", {}).get("price_below_surge_base", 0)
    chk("G5", "기준봉 대비 상승/하회 분해 합 = 일치 건수", a + p == v3.get("n_matched"),
        (a, p, v3.get("n_matched")))
    mv = v3.get("move_from_base_at_alert_pct", {})
    chk("G6", "기준봉 대비 수익률 분위 p10<p50<p90", (mv.get("p10") or 0) <= (mv.get("p50") or 0) <= (mv.get("p90") or 0),
        (mv.get("p10"), mv.get("p50"), mv.get("p90")))
    chk("G7", "매수가능 후 onset 건 ≤ 일치 건수",
        0 <= v3.get("lead_executable_min", {}).get("n_buy_after_onset", 0) <= v3.get("n_matched", 0),
        v3.get("lead_executable_min"))
    chk("G8", "사전포착(매수가능) ≤ 사전포착(최초전조)", all(
        v3.get("lead_executable_min", {}).get(f"precatch_{k}", 0) <=
        v3.get("lead_earliest_min", {}).get(f"precatch_{k}", 0) for k in K_LIST),
        {k: (v3.get("lead_executable_min", {}).get(f"precatch_{k}"),
             v3.get("lead_earliest_min", {}).get(f"precatch_{k}")) for k in K_LIST})

    # ═════ H. 경계·산출물
    changed = [k for k, v in (b1.get("files") or {}).items()
               if ((b0.get("files") or {}).get(k, {}) or {}).get("sha256") != v.get("sha256")]
    chk("H1", "보호파일 sha256 전/후 동일", bool(b0.get("files")) and not changed,
        changed or f"{len((b1.get('files') or {}))}개 동일")
    chk("H2", "경계 스냅샷 before/after 존재", bool(b0.get("recorded_kst")) and bool(b1.get("recorded_kst")),
        (b0.get("recorded_kst"), b1.get("recorded_kst")))
    chk("H3", "보고서 존재·58차·사전포착 문구", REPORT.exists() and
        "58차" in REPORT.read_text(encoding="utf-8")[:4000] and "사전포착" in REPORT.read_text(encoding="utf-8")[:4000],
        REPORT.stat().st_size if REPORT.exists() else None)
    chk("H4", "백데이터 요약 존재·헤드라인 키", bool(summ) and "headline" in summ and "detection_15" in summ,
        list(summ)[:6])
    hl = summ.get("headline", {})
    chk("H5", "요약 헤드라인 = detect 값",
        hl.get("precision_5m_v1") == m1["precision_within"]["5m"] and
        hl.get("lead_median_min_alert_v1") == m1["lead_median_min"] and
        hl.get("precatch_count_5m_v1") == m1["precatch_count"]["5m"], hl)
    tg = jload(OUT / "telegram.json", {}) or {}
    chk("H6", "텔레그램 발송 기록(성공 또는 사유)",
        "sent" in tg and (tg.get("sent") is True or bool(tg.get("reason") or tg.get("error"))),
        {k: tg.get(k) for k in ("sent", "ready", "reason", "error")})
    chk("H7", "스크립트 sha256 기록 일치", (summ.get("hashes") or {}).get("script_sha256") == sha(SCRIPT),
        sha(SCRIPT)[:16] if sha(SCRIPT) else None)
    files = sorted(p.name for p in OUT.glob("*.json"))
    chk("H8", "산출물 세트 존재", all(n in files for n in
        ("audit.json", "detect.json", "item3_rows.json", "boundary_before.json",
         "boundary_after.json", "telegram.json")), files)
    chk("H9", "item3_rows 4개 규칙 행 저장", len((i3rows.get("rows") or {})) == 4,
        list((i3rows.get("rows") or {}).keys()))
    chk("H10", "자동주문·승격 0", summ.get("orders_placed") == 0 and summ.get("promotions") == 0
        and summ.get("auto_enabled") is False,
        (summ.get("orders_placed"), summ.get("promotions"), summ.get("auto_enabled")))

    n_pass = sum(1 for c in CHECKS if c["pass"])
    failed = [c for c in CHECKS if not c["pass"]]
    res = {"built_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "script": "research/verify_p58_track_a.py",
           "target": "research/p58_track_a_audit_detect.py (GPT 58차 트랙A)",
           "pass_": n_pass, "total": len(CHECKS), "all_pass": n_pass == len(CHECKS),
           "failed": failed, "checks": CHECKS}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_JSON, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps({"pass": n_pass, "total": len(CHECKS), "all_pass": n_pass == len(CHECKS),
                      "failed": [c["id"] for c in failed]}, ensure_ascii=False))
    return 0 if n_pass == len(CHECKS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
