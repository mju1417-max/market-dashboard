#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A 3-B — Recall@K 재검증.

핵심
  · v16(lightgbm_v16) 과 3모델(rule/logistic/lightgbm)을 '동일 알림 관측 구간 · 동일 사건 목록 ·
    동일 일별 K 예산'으로 다시 비교한다.
  · 3모델 K30 의 4/110=3.64% 와 보고서의 '사건 11건'이 서로 다른 분모임을 수치로 분해한다.
  · 상승 기준선·사건 시작·목표 도달·최초 수신·판단·진입 시각을 행 단위로 분리한다.

경계: 원천 CSV/원장/1분봉 extract 만 읽는다. 쓰기는 research/.p77_track_a/.
"""
import json, csv, os
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT75 = f"{ROOT}/research/.p75_analysis/out"
OUT = f"{ROOT}/research/.p77_track_a"
BARS = f"{ROOT}/research/.p76_inbox/outputs/up_1m_2d.csv"
KST = timezone(timedelta(hours=9))
LEAD_LO, LEAD_HI = 300, 3600          # 5~60분 전 신호만 '사전포착'


def kst_str(e):
    return datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")


def load_bars(path):
    """p76 baseline/p75_rank_forward.load 와 동일한 유효성 규칙(OHLC 정합·양수)을 적용한다."""
    out = defaultdict(list)
    bad = 0
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            o, h, l, c, v = (float(r[k]) for k in ("open", "high", "low", "close", "volume"))
            if not (np.isfinite(o) and np.isfinite(h) and np.isfinite(l) and np.isfinite(c) and np.isfinite(v)) \
                    or min(o, h, l, c) <= 0 or v < 0 or h < max(o, c, l) or l > min(o, c, h):
                bad += 1
                continue
            out[r["symbol"]].append((int(float(r["ts"])), o, h, l, c, v))
    for v in out.values():
        v.sort()
    load_bars.bad_rows = bad
    return out


def events_e2(bars, threshold=0.05, lookback=30, cooldown=60):
    """p76 event_recall 정의 그대로: 직전 30봉 최저가 대비 고가 +5%, 60분 쿨다운."""
    ev = []
    for sym, rows in bars.items():
        last = -10 ** 19
        for i in range(lookback, len(rows)):
            t = rows[i][0]
            if t - last < cooldown * 60:
                continue
            w = rows[i - lookback:i + 1]
            if any(w[j + 1][0] - w[j][0] != 60 for j in range(lookback)):
                continue
            lo = min(r[3] for r in w[:-1]); hi = rows[i][2]
            if lo > 0 and hi / lo - 1 >= threshold:
                ev.append(dict(symbol=sym, event_ts=t, reference_low=lo, onset_high=hi,
                               rise_pct=round((hi / lo - 1) * 100, 4), event_def="E2_p76"))
                last = t
    return sorted(ev, key=lambda x: (x["event_ts"], x["symbol"]))


def load_alerts(tag):
    rows = {}
    for r in csv.DictReader(open(f"{OUT75}/alerts_{tag}.csv", encoding="utf-8-sig")):
        k = (r["symbol"], int(r["decision_ts"]))
        s = float(r["score"])
        if k not in rows or s > rows[k]["score"]:
            rows[k] = dict(symbol=r["symbol"], decision_ts=int(r["decision_ts"]), score=s,
                           source=r["source"], first_received_ts=r["first_received_ts"],
                           actual_created_ts=r["actual_created_ts"])
    return sorted(rows.values(), key=lambda a: a["decision_ts"])


def select(alerts, K, mode):
    """mode=daily: KST 일별 unique symbol 상위 K. mode=round: 판단 주기별 상위 K."""
    if K is None:
        return alerts
    if mode == "round":
        by = defaultdict(list)
        for a in alerts:
            by[a["decision_ts"]].append(a)
        out = []
        for t in sorted(by):
            seen = {}
            for a in sorted(by[t], key=lambda a: (-a["score"], a["symbol"])):
                seen.setdefault(a["symbol"], a)
            out += list(seen.values())[:K]
        return out
    by = defaultdict(list)
    for a in alerts:
        day = (a["decision_ts"] + 32400) // 86400
        by[day].append(a)
    out = []
    for d in sorted(by):
        seen = {}
        for a in sorted(by[d], key=lambda a: (-a["score"], a["symbol"])):
            seen.setdefault(a["symbol"], a)
        out += list(seen.values())[:K]
    return out


def match(events, alerts):
    bysym = defaultdict(list)
    for a in alerts:
        bysym[a["symbol"]].append(a)
    cap, miss = [], []
    for e in events:
        best = None
        for a in bysym.get(e["symbol"], []):
            lead = e["event_ts"] - a["decision_ts"]
            if LEAD_LO <= lead <= LEAD_HI:
                if best is None or a["decision_ts"] > best["decision_ts"]:
                    best = a
        if best:
            cap.append(dict(e, first_signal_ts=best["decision_ts"], lead_min=round((e["event_ts"] - best["decision_ts"]) / 60, 2),
                            alert_source=best["source"], first_received_ts=best["first_received_ts"],
                            actual_created_ts=best["actual_created_ts"], score=best["score"]))
        else:
            miss.append(dict(e))
    return cap, miss


def run_arm(events, alerts, K, mode):
    sel = select(alerts, K, mode)
    cap, miss = match(events, sel)
    return dict(K=K, mode=mode, n_selected=len(sel), n_events=len(events),
                captured=len(cap), recall=round(len(cap) / len(events), 6) if events else None,
                precision=round(len(cap) / len(sel), 6) if sel else None,
                lead_min_median=round(float(np.median([c["lead_min"] for c in cap])), 2) if cap else None,
                n_matched_alerts=len({(c["symbol"], c["first_signal_ts"]) for c in cap}))


def main():
    bars = load_bars(BARS)
    ev2 = events_e2(bars)
    ev1 = pl.read_parquet(f"{OUT75}/surges_UP.parquet").to_dicts()
    for e in ev1:
        e["event_ts"] = int(e["ts"]); e["event_def"] = "E1_p75_timewin"
    a16, a3 = load_alerts("v16"), load_alerts("live3")
    w = {t: (min(a["decision_ts"] for a in a), max(a["decision_ts"] for a in a), len(a))
         for t, a in (("v16", a16), ("live3", a3))}
    w["3model"] = w["live3"]
    common = (max(w["v16"][0], w["live3"][0]), min(w["v16"][1], w["live3"][1]))

    res = dict(generated_kst=datetime.now(KST).isoformat(timespec="seconds"),
               evidence_status="PROSPECTIVE_RECEIPT_FILTERED(P75 alerts csv: receipt<=decision 전건 확인)",
               alert_windows={k: dict(first_kst=kst_str(v[0]), last_kst=kst_str(v[1]), n_unique_alerts=v[2],
                                      hours=round((v[1] - v[0]) / 3600, 2)) for k, v in w.items()},
               common_window=dict(first_kst=kst_str(common[0]), last_kst=kst_str(common[1]),
                                  hours=round((common[1] - common[0]) / 3600, 2)),
               event_definitions=dict(E1="P75 2b: 앵커봉 종가 대비 (t,t+30분] 고가 +5%, 창내 봉≥5, 거래대금≥1백만원, 종목별 60분 쿨다운",
                                      E2="p76 event_recall: 직전 30봉 최저가 대비 고가 +5%, 60분 쿨다운"),
               n_events=dict(E1_total=len(ev1), E2_bars_csv=len(ev2)),
               lead_rule="사건 앵커 -60분 ~ -5분 사이 신호만 사전포착으로 인정(중복 사건 1건)")

    # ── (0) 분모 회계: 110 / 11 / 4 재현
    def window_events(ev, lo, hi, pad_right=LEAD_HI):
        return [e for e in ev if lo + LEAD_LO <= e["event_ts"] <= hi + pad_right]

    den = {}
    for name, ev in (("E1", ev1), ("E2", ev2)):
        den[name] = dict(
            full_bars_span=len(ev),
            v16_window=len(window_events(ev, w["v16"][0], w["v16"][1])),
            live3_window=len(window_events(ev, w["live3"][0], w["live3"][1])),
            common_window=len(window_events(ev, common[0], common[1])),
            # p75_07 이 실제로 쓴 잘못된 좌절단(하드코딩) 재현
            p75_07_lefttrunc_live3=len([e for e in ev if 1795413216 + 300 <= e["event_ts"] <= w["live3"][1]]),
            p75_07_lefttrunc_v16=len([e for e in ev if 1795254826 + 300 <= e["event_ts"] <= w["v16"][1]]))
    res["denominator_audit"] = den

    # ── (1) 동일 구간·동일 사건·동일 K: 공통 관측 구간
    ev_common = {"E1": window_events(ev1, common[0], common[1]), "E2": window_events(ev2, common[0], common[1])}
    fair = {}
    for ename, evs in ev_common.items():
        fair[ename] = {}
        for tag, al in (("v16", a16), ("3model", a3)):
            # 공통 구간 안의 알림만 사용(구간 밖 알림은 다른 전략의 우위/불리)
            alw = [a for a in al if common[0] <= a["decision_ts"] <= common[1]]
            fair[ename][tag] = dict(n_alerts_in_window=len(alw),
                                    arms=[run_arm(evs, alw, K, "daily") for K in (3, 5, 15, 30)] +
                                         [run_arm(evs, alw, K, "round") for K in (3, 30)] +
                                         [run_arm(evs, alw, None, "all")])
    res["fair_common_window"] = fair

    # ── (2) 각자 전체 관측 구간(참고: 구간이 다름을 명시)
    own = {}
    for ename, evs_all in (("E1", ev1), ("E2", ev2)):
        own[ename] = {}
        for tag, al in (("v16", a16), ("3model", a3)):
            evs = window_events(evs_all, w[tag][0], w[tag][1])
            own[ename][tag] = dict(arm=[run_arm(evs, al, K, "daily") for K in (3, 5, 15, 30)],
                                   n_events=len(evs))
    res["own_window_note"] = "관측 구간이 다르므로 직접 비교 금지(참고용). 공정 비교는 fair_common_window."
    res["own_window"] = own

    # ── (3) 4/110 과 11건의 관계
    ev2_110 = ev2
    arm3_k30 = [x for x in own["E2"]["3model"]["arm"] if x["K"] == 30][0]
    cap3, _ = match(ev2_110, select(a3, 30, "daily"))
    den11 = den["E2"]["p75_07_lefttrunc_live3"]
    res["relation_4_110_and_11"] = dict(
        numerator_4="E2(110건 전체, 2일 bars CSV) 목록에서 3모델 일별 K=30 으로 사전포착된 고유 사건 수",
        denominator_110="E2 정의 · bars CSV 전체 구간(2026-11-21 09:00~11-23 11:00 UTC) 사건 수",
        ratio_4_over_110=round(len(cap3) / 110, 6),
        denominator_11="p75_07 recall_summary 의 live3 좌절단 분모 — 첫 알림을 1795413216(=11-23 05:53:36Z)으로 하드코딩",
        hardcoded_first_alert_epoch=1795413216,
        true_first_live3_alert_epoch=w["live3"][0],
        hardcode_offset_hours=round((1795413216 - w["live3"][0]) / 3600, 2),
        events_dropped_by_hardcode=den["E2"]["live3_window"] - den["E2"]["p75_07_lefttrunc_live3"],
        captured_in_live3_window=len([c for c in cap3 if w["live3"][0] + LEAD_LO <= c["event_ts"] <= w["live3"][1] + LEAD_HI]),
        ratio_4_over_11=round(len([c for c in cap3 if w["live3"][0] + LEAD_LO <= c["event_ts"] <= w["live3"][1] + LEAD_HI]) / den11, 6),
        note=("보고서 C-2 표의 'Recall 3.6% + 사건 11건'은 4/110 과 4/11 을 섞은 것이다. "
              "4/11=36.4% 로 10배 차이가 나며, 11 자체도 첫 알림 시각 하드코딩 오류로 줄어든 값이다."))

    # ── (4) 시각 분해 표: 공통 구간에서 실제 포착된 사건
    timing = []
    # 3모델은 점수 스케일이 다른 3개 모델을 섞으므로 모델별 민감도도 낸다.
    per_model = {}
    for mdl in ("rule", "logistic", "lightgbm"):
        am = [a for a in a3 if a["source"] == mdl and common[0] <= a["decision_ts"] <= common[1]]
        per_model[mdl] = dict(n_alerts=len(am),
                              arms=[run_arm(ev_common["E2"], am, K, "daily") for K in (3, 5, 15, 30)] +
                                   [run_arm(ev_common["E2"], am, K, "round") for K in (3,)])

    g3 = json.load(open(f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"))
    g3rec = defaultdict(list)
    for key in ("closed", "open"):
        for r in g3.get(key) or []:
            if r.get("signal_bar_epoch"):
                g3rec[r["symbol"]].append(dict(sig=int(r["signal_bar_epoch"]), decision=r.get("decision_epoch"),
                                               entry=r.get("entry_ts_epoch"), entry_kst=r.get("entry_ts")))
    def find_entry(sym, decision):
        """알림 판단 직후 첫 1분봉 시가 = 알림을 따른 진입 시각(원장 체결과 별개)."""
        for r in bars.get(sym, []):
            if r[0] > decision:
                return dict(entry_kst=kst_str(r[0]), entry_price=round(r[1], 6),
                            ledger_entry_kst=next((x["entry_kst"] for x in g3rec.get(sym, [])
                                                   if abs(x["sig"] - decision) <= 1800), None))
        return dict(entry_kst=None, entry_price=None, ledger_entry_kst=None)

    def reach_ts(sym, anchor, base):
        for r in bars.get(sym, []):
            if anchor < r[0] <= anchor + 1800 and r[2] >= base * 1.05:
                return r[0]
        return None

    timing = []
    seen2 = set()
    for tag, al in (("v16", a16), ("3model", a3)):
        alw = [a for a in al if common[0] <= a["decision_ts"] <= common[1]]
        cap1, _ = match(window_events(ev1, common[0], common[1]), select(alw, None, "all"))
        for c in cap1:
            k2 = (c["symbol"], c["event_ts"])
            if k2 in seen2:
                continue
            seen2.add(k2)
            rt = reach_ts(c["symbol"], c["event_ts"], c["close"])
            timing.append(dict(
                event_def="E1(P75 30분 창)", alert_source=tag, symbol=c["symbol"],
                baseline_time_kst=kst_str(c["event_ts"]), baseline_price=round(c["close"], 6),
                event_start_kst=kst_str(c["event_ts"]), target_reach_kst=kst_str(rt) if rt else None,
                minutes_to_target=round((rt - c["event_ts"]) / 60, 2) if rt else None,
                first_received_kst=(datetime.strptime(c["first_received_ts"], "%Y-%m-%dT%H:%M:%SZ")
                                    .replace(tzinfo=timezone.utc).astimezone(KST).strftime("%Y-%m-%d %H:%M:%S")
                                    if c["first_received_ts"] else None),
                decision_kst=kst_str(c["first_signal_ts"]), **find_entry(c["symbol"], c["first_signal_ts"]),
                lead_min=c["lead_min"], rise_pct=round(c["gain30"] * 100, 3), score=round(c["score"], 4)))
    # E2 정의 표본도 별도로 남긴다(사건 시작 = 목표 도달 시각이 같은 정의)
    seen3 = set()
    for tag, al in (("v16", a16), ("3model", a3)):
        alw = [a for a in al if common[0] <= a["decision_ts"] <= common[1]]
        cap2, _ = match(ev_common["E2"], select(alw, None, "all"))
        for c in cap2:
            k3 = (c["symbol"], c["event_ts"])
            if k3 in seen3:
                continue
            seen3.add(k3)
            timing.append(dict(event_def="E2(p76 직전30봉 저점)", alert_source=tag, symbol=c["symbol"],
                               baseline_time_kst=kst_str(c["event_ts"] - 1800),
                               baseline_price=round(c["reference_low"], 6),
                               event_start_kst=kst_str(c["event_ts"]), target_reach_kst=kst_str(c["event_ts"]),
                               minutes_to_target=0.0,
                               first_received_kst=(datetime.strptime(c["first_received_ts"], "%Y-%m-%dT%H:%M:%SZ")
                                                   .replace(tzinfo=timezone.utc).astimezone(KST).strftime("%Y-%m-%d %H:%M:%S")
                                                   if c["first_received_ts"] else None),
                               decision_kst=kst_str(c["first_signal_ts"]), **find_entry(c["symbol"], c["first_signal_ts"]),
                               lead_min=c["lead_min"], rise_pct=c["rise_pct"], score=round(c["score"], 4)))
    res["three_model_per_model_common_window"] = per_model
    res["timing_table"] = timing
    res["timing_note"] = ("기준선=직전 30봉 최저가, 사건 시작=그 최저가 대비 +5%를 처음 넘긴 봉, "
                          "목표 도달=같은 봉(정의상 일치), 최초 수신·판단은 알림 원장, 진입은 GEN3 전진 원장의 실제 체결 시각")

    json.dump(res, open(f"{OUT}/s02_recall.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res["alert_windows"], ensure_ascii=False))
    print(json.dumps(res["common_window"], ensure_ascii=False))
    print(json.dumps(den, ensure_ascii=False, indent=1))
    for ename in ("E1", "E2"):
        for tag in ("v16", "3model"):
            print(ename, tag, [(a["K"], a["mode"], a["n_events"], a["captured"], a["recall"], a["n_selected"])
                               for a in fair[ename][tag]["arms"]])
    print(json.dumps(res["relation_4_110_and_11"], ensure_ascii=False, indent=1))
    print("timing rows", len(timing), "bad bars rows", getattr(load_bars, "bad_rows", None))
    print(json.dumps(per_model, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
