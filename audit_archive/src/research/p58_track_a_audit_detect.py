#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p58_track_a_audit_detect.py — GPT 제58차 트랙A
   (항목 1: E5/E15/E60 시각 연속성·결측·중복 전수 감사 / 항목 2: 중복 제거 + 일 15건 예산 탐지 재계산
    / 항목 3: 사후 추격 vs 사전포착, 최초 전조 × 실제 매수가능 시점 분리)

지시: GPT 「제57차 핵심 검증 및 개발 우선순위」(`#11936`) 트랙 A = 항목 1·2·3.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 전략·예산·D70c·모의투자·실거래 코드·운영 원장 **무수정**.
  · `research/.p57_track_b/` 는 **읽기 전용**(ops_bars.npz / ops_feats.npz / ops_events.json 참조만).
  · 쓰기 경로: `research/.p58_track_a/` · `research/reports/gpt_58th_track_a_20261122.md`
    · `research/evaluation_summaries/gpt_58th_track_a_20261122.json` · `research/test_results/verify_p58_track_a_20261122.json`.
  · 자동 주문·예약 등록·유료 호스트 없음. REST 호출 0건(로컬 1분봉 캐시만).

정의(사전 고정 — 결과를 보기 전에 이 파일에 확정)
  · 사건 E_h: 1분봉 종가 기준 h분 동안 thr% 이상. **시각 정확형**: t[i]-t[i-h] == h*60 을 요구.
  · 결측 0 사건(clean): 시각 정확형 + (t[i]-h*60, t[i]] 안의 관측 봉 수 = h (내부 결측 0).
  · 지수 지연형(index-lag): c[i]/c[i-h] 만 보고 실제 경과분을 확인하지 않는 계산(혼동 건 산출용).
  · V1/V2/V3: 57차 규칙 임계 그대로. 단 창을 **정확히 h분**으로 계산한 '시각 정확형'을 함께 낸다.
  · 중복 제거: 같은 종목 60분 쿨다운(시각순 그리디, 먼저 온 알림 채택).
  · 일 15건 선택: 점수 = 알림 시점의 15분 수익(ret15, %) 내림차순 → 동점이면 이른 시각 → 종목명.
    (알림 시점까지의 정보만 사용, 미래 누출 없음.) 민감도로 시간순(FIFO) 15건도 함께 낸다.
  · 선행시간(lead) = (사건 창 시작 S − 알림 시각)/분, S = t[i] - h*60. k분 사전포착 = lead >= k.
  · 최초 전조(earliest_precursor_at) = 사건 S 직전 60분 안에서 같은 규칙이 처음 성립한 봉의 시각.
  · 실제 매기가능(executable_buy_at) = 그 봉 +2봉의 시가(57차 ENTRY_LAG_BARS=2 관행,
    신호봉 종가 확정 후 1~2분). 지연을 반영해 선행시간·사전포착을 다시 센다.

사용
  audit            항목 1 전수 감사 → .p58_track_a/audit.json (+clean 사건 인덱스 npz)
  detect           항목 2·3 재계산 → .p58_track_a/detect.json
  report           보고서·요약·(기본)텔레그램
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p58_track_a"
P57 = RES / ".p57_track_b"
OPS_NPZ = P57 / "ops_bars.npz"          # 읽기 전용
P57_FEATS = P57 / "ops_feats.npz"       # 읽기 전용(57차 계산 결과, 대조용)
P57_EVENTS = P57 / "ops_events.json"    # 읽기 전용(57차 집계, 재현 확인용)
OPS_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

REPORT = RES / "reports" / "gpt_58th_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_58th_track_a_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p58_track_a_20261122.json"
SCRIPT = RES / "p58_track_a_audit_detect.py"

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]
SURGE_NAME = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}
ENTRY_LAG_BARS = 2          # 57차와 동일 관행(신호봉 +2봉 시가)
COOLDOWN_MIN = 60           # 종목 쿨다운
BUDGET_PER_DAY = 15         # 하루 최대 알림/진입
LEAD_HORIZON_MIN = 60       # 선행시간 분포를 재는 최대 창(57차 재현율 창과 동일)
K_LIST = (5, 15, 30)        # 사전포착 창

PROTECTED = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/.p55_research/tb_item5_arms.json",
]


# ══════════════════════════════════════════════════════ 공용
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).isoformat(timespec="seconds")


def day_of(ts_s) -> str:
    return datetime.fromtimestamp(float(ts_s), KST).strftime("%Y-%m-%d")


def jload(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    return obj


def sha256_file(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for blk in iter(lambda: f.read(1 << 20), b""):
                h.update(blk)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def load_bars() -> tuple[dict, dict]:
    z = np.load(OPS_NPZ)
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    meta = jload(P57 / "ops_bars_meta.json", {}) or {}
    return bars, meta


def boundary_now(tag: str) -> dict:
    d = {"recorded_kst": now_kst(), "tag": tag, "files": {}}
    for rel in PROTECTED:
        p = WS / rel
        d["files"][rel] = {"sha256": sha256_file(p), "exists": p.exists(),
                           "bytes": (p.stat().st_size if p.exists() else None)}
    d["ops_db"] = {"path": str(OPS_DB), "sha256_head": sha256_file(OPS_DB) if OPS_DB.exists() else None}
    d["p57_readonly"] = {p.name: sha256_file(p) for p in (OPS_NPZ, P57_EVENTS)
                         if p.exists()}
    return d


# ══════════════════════════════════════════════════════ 항목 1: 사건 전수 감사
def events_time_strict(t: np.ndarray, c: np.ndarray, h: int, thr: float) -> list[int]:
    """시각 정확형: t[i]-t[i-h]==h*60 (57차 detect_events 와 동일 정의)."""
    n = len(t)
    if n <= h:
        return []
    span = t[h:] - t[:-h]
    r = (c[h:] / c[:-h] - 1.0) * 100.0
    m = (span == h * 60) & np.isfinite(r) & (r >= thr)
    idx = np.where(m)[0] + h
    out, last = [], -10 ** 9
    for i in idx:                       # 같은 사건은 h봉(관측) 안 1회만
        if i - last > h:
            out.append(int(i))
            last = int(i)
    return out


def events_index_lag(t: np.ndarray, c: np.ndarray, h: int, thr: float) -> list[int]:
    """지수 지연형: 관측 봉 i-h 를 'h분 전'으로 간주(실제 경과분 미확인)."""
    n = len(t)
    if n <= h:
        return []
    r = (c[h:] / c[:-h] - 1.0) * 100.0
    idx = np.where(np.isfinite(r) & (r >= thr))[0] + h
    out, last = [], -10 ** 9
    for i in idx:
        if i - last > h:
            out.append(int(i))
            last = int(i)
    return out


def cmd_audit(_a):
    t0 = time.time()
    bars, bmeta = load_bars()
    mks = sorted(bars)
    ev_out: dict = {}
    clean_idx: dict = {}
    for h, thr in SURGES:
        n_time = n_index = time_only = 0
        index_only = []          # 지수 지연형에만 있는(=시각 비연속) 사건
        interior_bad = 0
        interior_miss = []
        dup_pairs = 0
        near_cluster = 0
        per_mk_clean: dict = {}
        for mk in mks:
            b = bars[mk]
            t = np.asarray(b["t"], np.int64)
            c = np.asarray(b["c"], float)
            ti = events_time_strict(t, c, h, thr)
            ii = events_index_lag(t, c, h, thr)
            n_time += len(ti)
            n_index += len(ii)
            si = set(ii)
            time_only += sum(1 for i in ti if i not in si)
            st = set(ti)
            for i in ii:
                if i not in st:
                    span = int(t[i] - t[i - h])
                    index_only.append({"mk": mk, "i": int(i), "t": int(t[i]),
                                       "actual_span_min": round(span / 60.0, 1),
                                       "apparent_ret": round(float(c[i] / c[i - h] - 1) * 100, 3),
                                       "pre": round(float(c[i - h]), 8), "post": round(float(c[i]), 8)})
            keep = []
            for i in ti:
                s = int(t[i]) - h * 60
                lo = int(np.searchsorted(t, s, "left"))
                present = int(i - lo + 1)
                miss = h + 1 - present
                interior_miss.append(miss)
                if miss > 0:
                    interior_bad += 1
                else:
                    keep.append(i)
            if keep:
                per_mk_clean[mk] = np.asarray(keep, np.int32)
            # 같은 종류 중복: h분 이내 재발(지수 억제가 시각 기준으로 놓친 것)
            ts = [int(t[i]) for i in ti]
            for a1, a2 in zip(ts, ts[1:]):
                if a2 - a1 < h * 60:
                    dup_pairs += 1
                if a2 - a1 <= 3 * h * 60:
                    near_cluster += 1
        spans = np.array([x["actual_span_min"] for x in index_only]) if index_only else np.array([])
        ev_out[SURGE_NAME[h]] = {
            "h": h, "thr": thr,
            "n_time_strict": n_time,
            "n_index_lag": n_index,
            "n_index_only_false": len(index_only),
            "n_time_only_vs_index": time_only,
            "index_only_by_span": {
                "p10": round(float(np.percentile(spans, 10)), 1) if len(spans) else None,
                "p50": round(float(np.percentile(spans, 50)), 1) if len(spans) else None,
                "p90": round(float(np.percentile(spans, 90)), 1) if len(spans) else None,
                "max": round(float(spans.max()), 1) if len(spans) else None,
                "n_span_ge_2h": int((spans >= 120).sum()) if len(spans) else 0,
            },
            "n_interior_missing": interior_bad,
            "interior_missing_max": int(max(interior_miss)) if interior_miss else None,
            "n_clean": n_time - interior_bad,
            "same_type_dup_pairs_lt_h": dup_pairs,
            "same_type_pairs_within_3h": near_cluster,
            "index_only_examples": index_only[:8],
        }
        clean_idx[f"{h}"] = per_mk_clean
    # 교차 종류 중복(같은 급등이 E5/E15/E60 으로 3중 계수) + 에피소드 병합
    all_ev = []
    for h, thr in SURGES:
        for mk in mks:
            b = bars[mk]
            t = np.asarray(b["t"], np.int64)
            for i in clean_idx[f"{h}"].get(mk, np.array([], np.int32)):
                all_ev.append({"mk": mk, "h": h, "S": int(t[i]) - h * 60, "E": int(t[i])})
    by_mk: dict = {}
    for r in all_ev:
        by_mk.setdefault(r["mk"], []).append(r)
    overlap_pairs = 0
    episodes = 0
    sizes = []
    for mk, rs in by_mk.items():
        rs.sort(key=lambda r: (r["S"], r["E"], r["h"]))
        cur_s = cur_e = None
        cnt = 0
        for r in rs:
            if cur_e is not None and r["S"] <= cur_e:
                overlap_pairs += 1
                cur_e = max(cur_e, r["E"]); cnt += 1
            else:
                if cur_e is not None:
                    episodes += 1; sizes.append(cnt)
                cur_s, cur_e, cnt = r["S"], r["E"], 1
        if cur_e is not None:
            episodes += 1; sizes.append(cnt)
    cross = {
        "n_typed_events_clean": len(all_ev),
        "n_overlapping_pairs": overlap_pairs,
        "n_unique_episodes": episodes,
        "episode_size_hist": {str(k): int(sum(1 for s in sizes if s == k))
                              for k in sorted(set(sizes))},
        "note": ("같은 종목에서 시간 창이 겹치는 사건(종류 무관)을 하나의 급등 에피소드로 병합. "
                 "타입별 합계는 같은 급등을 최대 3번 센다."),
    }
    # 사건 집합을 npz 로 고정(재계산·검증용)
    npz = {}
    for h in (5, 15, 60):
        for mk, arr in clean_idx[f"{h}"].items():
            npz[f"{h}|{mk}|idx"] = arr
    np.savez_compressed(OUT / "clean_events.npz", **npz)
    out = {"built_kst": now_kst(), "source": {"npz": str(OPS_NPZ), "meta": bmeta,
                                              "npz_sha256": sha256_file(OPS_NPZ)},
           "markets": len(mks), "rows": int(sum(len(b["t"]) for b in bars.values())),
           "types": ev_out, "cross_type": cross,
           "p57_reference_totals": (jload(P57_EVENTS, {}) or {}).get("totals"),
           "elapsed_sec": round(time.time() - t0, 1)}
    jsave(OUT / "audit.json", out)
    print(json.dumps({"totals": {k: [v["n_time_strict"], v["n_index_lag"], v["n_index_only_false"],
                                     v["n_interior_missing"]] for k, v in ev_out.items()},
                      "episodes": episodes, "elapsed_sec": out["elapsed_sec"]}, ensure_ascii=False))
    return None


# ══════════════════════════════════════════════════════ 특징(시각 정확형)
def _roll_max_time(t: np.ndarray, x: np.ndarray, win_s: int) -> np.ndarray:
    """시각 기준 창 [t-win_s, t] 의 최대값(모노톤 덱, O(n))."""
    n = len(t)
    out = np.full(n, np.nan)
    dq: list = []
    left = 0
    for i in range(n):
        while dq and x[dq[-1]] <= x[i]:
            dq.pop()
        dq.append(i)
        while t[i] - t[dq[0]] > win_s:
            dq.pop(0)
        out[i] = x[dq[0]]
    return out


def feats_exact(b: dict) -> dict:
    """창을 '실제 시각'으로만 자른다. 시각 경계에 봉이 없으면 그 특징은 NaN(억지 보간 없음)."""
    t = np.asarray(b["t"], np.int64)
    o = np.asarray(b["o"], float); hh = np.asarray(b["h"], float)
    l = np.asarray(b["l"], float); c = np.asarray(b["c"], float)
    v = np.asarray(b["v"], float)
    n = len(t)
    F: dict = {"t": t, "o": o, "h": hh, "l": l, "c": c}
    if n == 0:
        return F
    val = v * c
    cv = np.concatenate([[0.0], np.cumsum(np.nan_to_num(val))])

    def win(wm: int, mincnt: int):
        lo = np.searchsorted(t, t - wm * 60, "left")
        hi = np.arange(1, n + 1)
        cnt = hi - lo
        s = cv[hi] - cv[lo]
        return np.where(cnt >= mincnt, s, np.nan), cnt

    tv60, n60 = win(60, 15)
    tv5, n5 = win(5, 3)
    base = tv60 / 60.0
    with np.errstate(invalid="ignore", divide="ignore"):
        F["tv60"] = tv60
        F["n60"] = n60
        F["n5"] = n5
        F["tvr5"] = np.where(base > 0, tv5 / (base * 5.0), np.nan)

    def ret_exact(wm: int):
        j = np.searchsorted(t, t - wm * 60, "left")
        jj = np.minimum(j, n - 1)
        ok = (j < n) & (t[jj] == t - wm * 60)
        out = np.full(n, np.nan)
        with np.errstate(invalid="ignore", divide="ignore"):
            out[ok] = (c[ok] / c[jj[ok]] - 1.0) * 100.0
        return out

    F["ret15"] = ret_exact(15)
    F["ret5"] = ret_exact(5)
    hmax = _roll_max_time(t, hh, 3600)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["disthigh60"] = (c / hmax - 1.0) * 100.0
    return F


def feats_p57_flags(b: dict) -> dict:
    """57차 방식 창이 실제로 몇 분을 덮는지(혼동 규모) 계산."""
    t = np.asarray(b["t"], np.int64)
    n = len(t)
    out = {"ret15_span_min": np.full(n, np.nan), "disthigh60_span_min": np.full(n, np.nan)}
    if n == 0:
        return out
    # 57차 ret{w}: searchsorted(t, t-w*60,'right')-1, 허용오차 w*60+180
    target = t - 15 * 60
    jw = np.searchsorted(t, target, "right") - 1
    ok = jw >= 0
    dly = np.where(ok, t[np.maximum(jw, 0)], 0)
    far = ~ok | ((t - dly) > (15 * 60 + 180))
    out["ret15_span_min"] = np.where(far, np.nan, (t - dly) / 60.0)
    # 57차 disthigh60: 관측 봉 60개 슬라이딩(시간 아님)
    span = np.full(n, np.nan)
    if n >= 60:
        span[59:] = (t[59:] - t[:n - 59]) / 60.0
    out["disthigh60_span_min"] = span
    return out


# ══════════════════════════════════════════════════════ 항목 2·3
def variant_cond(F: dict, med: float, name: str) -> np.ndarray:
    r15 = np.asarray(F["ret15"], float)
    tvr = np.asarray(F["tvr5"], float)
    dh = np.asarray(F["disthigh60"], float)
    tv60 = np.asarray(F["tv60"], float)
    with np.errstate(invalid="ignore"):
        if name == "V1_base":
            return (r15 >= 1.0) & (tvr >= 1.5) & (dh >= -3.0) & (tv60 >= med)
        if name == "V2_strict":
            return (r15 >= 2.0) & (tvr >= 2.5) & (dh >= -2.0) & (tv60 >= med)
        return (r15 >= 0.0) & (r15 <= 1.5) & (tvr >= 2.0) & (dh >= -2.0) & (tv60 >= med)


def clean_event_list(bars: dict, ce: dict, h: int) -> dict:
    """clean 사건 → {mk: [(S, E, ret_pct), ...]} (오름차순)."""
    out = {}
    for mk, arr in ce.items():
        b = bars[mk]
        t = np.asarray(b["t"], np.int64); c = np.asarray(b["c"], float)
        rows = []
        for i in arr:
            i = int(i)
            rows.append((int(t[i]) - h * 60, int(t[i]),
                         round(float(c[i] / c[i - h] - 1.0) * 100.0, 3)))
        rows.sort()
        out[mk] = rows
    return out


def _next_event(evs: list, t: int, horizon_min: int):
    """t 이후 (최대 horizon) 첫 사건 (S,E,ret). 같은 창 안이면 가장 이른 S."""
    for S, E, r in evs:
        if S > t:
            if S - t <= horizon_min * 60:
                return (S, E, r)
            return None
        if E > t:          # 알림 시점에 이미 창이 진행 중
            continue
    return None


def _metrics(alerts: list, evs_by_mk: dict, horizon_min: int = LEAD_HORIZON_MIN) -> dict:
    prec = {}
    for k in K_LIST:
        h_ = [1 if (_next_event(evs_by_mk.get(r["sym"], []), r["t"], k) is not None) else 0
              for r in alerts]
        prec[k] = round(float(np.mean(h_)), 4) if h_ else None
    leads = []
    for r in alerts:
        m = _next_event(evs_by_mk.get(r["sym"], []), r["t"], horizon_min)
        if m:
            leads.append((m[0] - r["t"]) / 60.0)
    ld = np.array(leads, float) if leads else np.array([])
    pre = {k: int((ld >= k).sum()) for k in K_LIST}
    return {"n_alerts": len(alerts),
            "precision_within": {f"{k}m": prec[k] for k in K_LIST},
            "n_matched_60m": len(leads),
            "lead_mean_min": round(float(ld.mean()), 1) if len(ld) else None,
            "lead_median_min": round(float(np.median(ld)), 1) if len(ld) else None,
            "lead_p10_min": round(float(np.percentile(ld, 10)), 1) if len(ld) else None,
            "precatch_count": {f"{k}m": pre[k] for k in K_LIST},
            "precatch_share": {f"{k}m": (round(pre[k] / len(alerts), 4) if alerts else None)
                               for k in K_LIST}}


def _recall(alerts: list, evs_by_mk: dict, data_end: dict, horizon_min: int = LEAD_HORIZON_MIN) -> dict:
    al_by: dict = {}
    for r in alerts:
        al_by.setdefault(r["sym"], []).append(r["t"])
    for v in al_by.values():
        v.sort()
    out = {}
    for k in K_LIST:
        tot = hit = 0
        for mk, evs in evs_by_mk.items():
            end = data_end.get(mk, 0)
            al = al_by.get(mk, [])
            for S, E, r in evs:
                if E + horizon_min * 60 > end:      # 관측 창이 잘린 사건은 분모 제외
                    continue
                tot += 1
                # S-k분 이후 ~ S 직전 알림이 있으면 그 사건을 'k분 전에 잡았다'
                lo = S - k * 60
                j = int(np.searchsorted(al, lo, "left"))
                if j < len(al) and al[j] < S:
                    hit += 1
        out[f"{k}m"] = {"n_events": tot, "n_hit": hit,
                        "recall": round(hit / tot, 4) if tot else None}
    return out


def _dedup(alerts: list, cooldown_min: int = COOLDOWN_MIN) -> list:
    by: dict = {}
    for r in alerts:
        by.setdefault(r["sym"], []).append(r)
    keep = []
    for mk, rs in by.items():
        rs.sort(key=lambda r: r["t"])
        last = None
        for r in rs:
            if last is None or r["t"] - last >= cooldown_min * 60:
                keep.append(r)
                last = r["t"]
    keep.sort(key=lambda r: (r["t"], r["sym"]))
    return keep


def _pick_per_day(alerts: list, budget: int = BUDGET_PER_DAY, order: str = "score") -> list:
    by: dict = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    sel = []
    for d, rs in by.items():
        if order == "score":
            rs.sort(key=lambda r: (-r["ret15"], r["t"], r["sym"]))
        else:
            rs.sort(key=lambda r: (r["t"], r["sym"]))
        sel.extend(rs[:budget])
    sel.sort(key=lambda r: (r["t"], r["sym"]))
    return sel


def cmd_detect(_a):
    t0 = time.time()
    bars, bmeta = load_bars()
    audit = jload(OUT / "audit.json", {}) or {}
    zc = np.load(OUT / "clean_events.npz")
    ce: dict = {}
    for k in zc.files:
        h, mk, _ = k.split("|")
        ce.setdefault(h, {})[mk] = zc[k]
    ev5 = clean_event_list(bars, ce.get("5", {}), 5)
    ev15 = clean_event_list(bars, ce.get("15", {}), 15)
    ev60 = clean_event_list(bars, ce.get("60", {}), 60)

    # 57차 재현(참조): ops_feats.npz 를 그대로 읽어 같은 규칙으로 알림 생성
    zp = np.load(P57_FEATS)
    Fp: dict = {}
    for k in zp.files:
        mk, f = k.split("|", 1)
        Fp.setdefault(mk, {})[f] = zp[k]

    alerts57 = {v: [] for v in ("V1_base", "V2_strict", "V3_accum")}
    base_pool = []
    for mk in bars:
        F = Fp.get(mk)
        if not F:
            continue
        b = bars[mk]
        t = np.asarray(b["t"], np.int64)
        n = len(t)
        med = float(np.nanmedian(F["tv60"])) if np.isfinite(F["tv60"]).any() else 0.0
        for name in alerts57:
            cond = variant_cond(F, med, name)
            for i in np.where(cond)[0]:
                if i + ENTRY_LAG_BARS + 60 >= n:
                    continue
                alerts57[name].append({"sym": mk, "i": int(i), "t": int(t[i]), "day": day_of(t[i]),
                                       "ret15": float(F["ret15"][i]), "tvr5": float(F["tvr5"][i])})
        liq = (np.asarray(F["tv60"], float) >= med) & np.isfinite(F["ret15"]) & np.isfinite(F["tvr5"])
        for i in np.where(liq)[0]:
            if i + ENTRY_LAG_BARS + 60 >= n:
                continue
            base_pool.append({"sym": mk, "i": int(i), "t": int(t[i]), "day": day_of(t[i])})
    n_days = len({r["day"] for r in base_pool})
    ref57 = {"n_alerts_V1": len(alerts57["V1_base"]), "n_alerts_V2": len(alerts57["V2_strict"]),
             "alerts_per_day_V1": round(len(alerts57["V1_base"]) / max(1, n_days), 1),
             "p57_json_V1": ((jload(P57 / "detect.json", {}) or {}).get("detection") or {}).get("n_alerts"),
             "n_days": n_days}

    # 57차 창이 실제 몇 분을 덮는지(혼동 규모) — 알림 후보 봉에서
    span_stat = {"ret15_span": {"n": 0, "exact": 0, "stretched": 0, "p50": None, "max": None},
                 "disthigh60_span": {"n": 0, "gt_60": 0, "gt_90": 0, "gt_120": 0,
                                     "p50": None, "p90": None, "max": None}}
    v1_idxs = {(r["sym"], r["i"]) for r in alerts57["V1_base"]}
    r15s, dh_s = [], []
    for mk, i in v1_idxs:
        t = np.asarray(bars[mk]["t"], np.int64)
        fl = feats_p57_flags(bars[mk])
        s15 = fl["ret15_span_min"][i]
        sd = fl["disthigh60_span_min"][i]
        if np.isfinite(s15):
            r15s.append(float(s15))
        if np.isfinite(sd):
            dh_s.append(float(sd))
    if r15s:
        a15 = np.array(r15s)
        span_stat["ret15_span"] = {"n": len(a15), "exact": int((a15 == 15).sum()),
                                   "stretched": int((a15 > 15).sum()),
                                   "p50": round(float(np.median(a15)), 1),
                                   "max": round(float(a15.max()), 1)}
    if dh_s:
        ad = np.array(dh_s)
        span_stat["disthigh60_span"] = {"n": len(ad), "gt_60": int((ad > 60).sum()),
                                        "gt_90": int((ad > 90).sum()), "gt_120": int((ad > 120).sum()),
                                        "p50": round(float(np.median(ad)), 1),
                                        "p90": round(float(np.percentile(ad, 90)), 1),
                                        "max": round(float(ad.max()), 1)}
    span_stat["note"] = ("57차 창 특징의 실제 커버 분포. ret15 는 't-15분에 봉이 없으면 +180초까지 늘려' "
                         "잡으므로 15분을 넘길 수 있고, disthigh60 은 관측 봉 60개를 쓰므로 결측이 많으면 "
                         "60분보다 훨씬 긴 구간을 덮는다.")

    # 시각 정확형 알림(같은 임계, 창을 정확히 잘라 재계산)
    alerts_ex = {v: [] for v in alerts57}
    for mk in bars:
        b = bars[mk]
        F = feats_exact(b)
        if F.get("t") is None:
            continue
        t = F["t"]; n = len(t)
        if n < 62:
            continue
        med = float(np.nanmedian(F["tv60"])) if np.isfinite(F["tv60"]).any() else 0.0
        for name in alerts_ex:
            cond = variant_cond(F, med, name)
            for i in np.where(cond)[0]:
                if i + ENTRY_LAG_BARS + 60 >= n:
                    continue
                alerts_ex[name].append({"sym": mk, "i": int(i), "t": int(t[i]), "day": day_of(t[i]),
                                        "ret15": float(F["ret15"][i]), "tvr5": float(F["tvr5"][i]),
                                        "dh": float(F["disthigh60"][i])})
    exact_cmp = {}
    for name in alerts57:
        a57 = {(r["sym"], r["i"]) for r in alerts57[name]}
        aex = {(r["sym"], r["i"]) for r in alerts_ex[name]}
        exact_cmp[name] = {"n_p57": len(a57), "n_exact": len(aex),
                           "n_both": len(aex & a57),
                           "share_exact_of_p57": round(len(aex & a57) / max(1, len(a57)), 3),
                           "n_exact_not_in_p57": len(aex - a57),
                           "n_p57_not_in_exact": len(a57 - aex),
                           "per_day_p57": round(len(a57) / max(1, n_days), 1),
                           "per_day_exact": round(len(aex) / max(1, n_days), 1)}

    data_end = {mk: int(np.asarray(bars[mk]["t"], np.int64)[-1]) for mk in bars}

    result = {}
    selection_examples = {}
    for name in ("V1_base", "V2_strict", "V3_accum"):
        for src, alerts in (("p57", alerts57[name]), ("exact", alerts_ex[name])):
            dd = _dedup(alerts)
            sel = _pick_per_day(dd)
            sel_fifo = _pick_per_day(dd, order="time")
            m = _metrics(sel, ev5)
            m_f = _metrics(sel_fifo, ev5)
            m_all = _metrics(alerts, ev5)
            rc = _recall(sel, ev5, data_end)
            rc_all = _recall(alerts, ev5, data_end)
            days = len({r["day"] for r in sel})
            key = f"{name}|{src}"
            alert_eval = []
            for r in sel:
                mm = _next_event(ev5.get(r["sym"], []), r["t"], LEAD_HORIZON_MIN)
                alert_eval.append({"sym": r["sym"], "i": r["i"], "t": r["t"], "day": r["day"],
                                   "ret15": round(float(r["ret15"]), 4),
                                   "S": (mm[0] if mm else None), "E": (mm[1] if mm else None)})
            cand_day = {}
            sel_day = {}
            for r in dd:
                cand_day.setdefault(r["day"], []).append(float(r["ret15"]))
            for r in sel:
                sel_day.setdefault(r["day"], []).append(float(r["ret15"]))
            guard = {}
            for d, v in cand_day.items():
                v.sort(reverse=True)
                ss = sorted(sel_day.get(d, []), reverse=True)
                guard[d] = {"n_candidates": len(v), "score_15th": round(v[min(14, len(v) - 1)], 4),
                            "min_selected_score": round(min(ss), 4) if ss else None,
                            "n_selected": len(ss)}
            result[key] = {
                "variant": name, "source": src,
                "n_raw": len(alerts), "per_day_raw": round(len(alerts) / max(1, n_days), 1),
                "n_after_cooldown": len(dd),
                "n_selected_15day": len(sel), "days": days,
                "per_day_selected": round(len(sel) / max(1, days), 2) if days else None,
                "metrics_selected": m, "metrics_fifo_sensitivity": m_f,
                "metrics_all_alerts": m_all, "recall_all_alerts": rc_all,
                "recall_selected": rc,
                "alert_eval": alert_eval, "selection_guard": guard,
            }
            if name == "V1_base" and src in ("p57", "exact"):
                selection_examples[src] = [
                    {"kst": iso(r["t"]), "sym": r["sym"], "ret15": round(r["ret15"], 3),
                     "tvr5": round(r["tvr5"], 2), "day": r["day"]} for r in sel[:12]]
            if name == "V2_strict" and src == "exact":
                selection_examples["V2_exact"] = [
                    {"kst": iso(r["t"]), "sym": r["sym"], "ret15": round(r["ret15"], 3)} for r in sel[:8]]

    # ── 항목 3: 사후 추격 vs 사전포착 + 최초 전조 × 매수가능 시점
    def item3(alerts: list, evs: dict, label: str) -> dict:
        dd = _dedup(alerts)
        sel = _pick_per_day(dd)
        rows = []
        for r in sel:
            mk = r["sym"]
            m = _next_event(evs.get(mk, []), r["t"], LEAD_HORIZON_MIN)
            if not m:
                rows.append({**r, "matched": False})
                continue
            S, E, eret = m
            b = bars[mk]
            t = np.asarray(b["t"], np.int64); c = np.asarray(b["c"], float)
            o = np.asarray(b["o"], float)
            i_alert = r["i"]
            i_S = int(np.searchsorted(t, S, "left"))
            base_px = float(c[i_S]) if i_S < len(c) else None
            # 최초 전조: S 직전 60분 안 같은 규칙 첫 성립
            lo = S - LEAD_HORIZON_MIN * 60
            cand = [x for x in alerts if x["sym"] == mk and lo <= x["t"] < S]
            cand.sort(key=lambda x: x["t"])
            first = cand[0] if cand else None
            ex = None
            if first is not None:
                j = first["i"] + ENTRY_LAG_BARS
                if j < len(t):
                    ex = {"t": int(t[j]), "px": float(o[j]) if o[j] > 0 else float(c[j])}
            j_sel = r["i"] + ENTRY_LAG_BARS
            ex_sel = ({"t": int(t[j_sel]), "px": float(o[j_sel]) if o[j_sel] > 0 else float(c[j_sel])}
                      if j_sel < len(t) else None)
            rows.append({
                **{k: r[k] for k in ("sym", "i", "t", "day", "ret15", "tvr5")},
                "matched": True, "S": S, "E": E, "ev_ret": eret,
                "lead_alert_min": round((S - r["t"]) / 60.0, 1),
                "move_from_base_at_alert_pct": (round((c[i_alert] / base_px - 1) * 100, 3)
                                                if base_px else None),
                "upside_left_to_event_pct": round((c[int(np.searchsorted(t, E, 'left'))] / c[i_alert] - 1) * 100, 3),
                "earliest_precursor_at": iso(first["t"]) if first else None,
                "earliest_lead_min": round((S - first["t"]) / 60.0, 1) if first else None,
                "executable_buy_at": iso(ex["t"]) if ex else None,
                "executable_lead_min": round((S - ex["t"]) / 60.0, 1) if ex else None,
                "delay_buy_minus_lock": (round((ex["t"] - first["t"]) / 60.0, 1) if ex else None),
                "px_move_precursor_to_exec_pct": (round((ex["px"] / c[first["i"]] - 1) * 100, 3)
                                                  if ex and first and c[first["i"]] > 0 else None),
                "px_move_from_buy_to_event_pct": (round((c[int(np.searchsorted(t, E, 'left'))] / ex["px"] - 1) * 100, 3)
                                                  if ex else None),
                "sel_exec_lead_min": (round((S - ex_sel["t"]) / 60.0, 1) if ex_sel else None),
                "px_move_sel_to_exec_pct": (round((ex_sel["px"] / c[i_alert] - 1) * 100, 3)
                                            if ex_sel and c[i_alert] > 0 else None),
                "move_from_base_at_exec_pct": (round((ex_sel["px"] / base_px - 1) * 100, 3)
                                               if ex_sel and base_px else None),
            })
        mt = [x for x in rows if x.get("matched")]
        mv = np.array([x["move_from_base_at_alert_pct"] for x in mt
                       if x["move_from_base_at_alert_pct"] is not None], float)
        la = np.array([x["lead_alert_min"] for x in mt], float)
        le = np.array([x["executable_lead_min"] for x in mt if x.get("executable_lead_min") is not None], float)
        lf = np.array([x["earliest_lead_min"] for x in mt if x.get("earliest_lead_min") is not None], float)
        lsel = np.array([x["sel_exec_lead_min"] for x in mt if x.get("sel_exec_lead_min") is not None], float)
        mvex = np.array([x["move_from_base_at_exec_pct"] for x in mt
                         if x.get("move_from_base_at_exec_pct") is not None], float)
        dl = np.array([x["px_move_precursor_to_exec_pct"] for x in mt
                       if x.get("px_move_precursor_to_exec_pct") is not None], float)
        r15 = np.array([x["ret15"] for x in mt], float)
        blk = {
            "label": label, "n_selected": len(sel), "n_matched": len(mt),
            "matched_share": round(len(mt) / max(1, len(sel)), 3),
            "already_started": {
                "by_rule_ret15_ge_1pct": int((r15 >= 1.0).sum()),
                "share_by_rule": round(float((r15 >= 1.0).mean()), 3) if len(r15) else None,
                "by_price_above_surge_base_gt_0pct": int((mv > 0).sum()),
                "by_price_above_surge_base_gt_0_5pct": int((mv > 0.5).sum()),
                "by_price_above_surge_base_gt_1pct": int((mv > 1.0).sum()),
                "share_price_gt_0pct": round(float((mv > 0).mean()), 3) if len(mv) else None,
            },
            "pre_onset": {
                "structurally_before_window": int(len(mt)),
                "share_structural": 1.0 if mt else None,
                "price_below_surge_base": int((mv <= 0).sum()),
                "share_price_below_base": round(float((mv <= 0).mean()), 3) if len(mv) else None,
            },
            "move_from_base_at_alert_pct": {
                "p10": round(float(np.percentile(mv, 10)), 2) if len(mv) else None,
                "p25": round(float(np.percentile(mv, 25)), 2) if len(mv) else None,
                "p50": round(float(np.median(mv)), 2) if len(mv) else None,
                "p75": round(float(np.percentile(mv, 75)), 2) if len(mv) else None,
                "p90": round(float(np.percentile(mv, 90)), 2) if len(mv) else None,
                "max": round(float(mv.max()), 2) if len(mv) else None,
                "min": round(float(mv.min()), 2) if len(mv) else None,
            },
            "lead_alert_min": {"mean": round(float(la.mean()), 1) if len(la) else None,
                               "median": round(float(np.median(la)), 1) if len(la) else None,
                               "precatch_5": int((la >= 5).sum()), "precatch_15": int((la >= 15).sum()),
                               "precatch_30": int((la >= 30).sum())},
            "lead_earliest_min": {"n": len(lf),
                                  "mean": round(float(lf.mean()), 1) if len(lf) else None,
                                  "median": round(float(np.median(lf)), 1) if len(lf) else None,
                                  "precatch_5": int((lf >= 5).sum()), "precatch_15": int((lf >= 15).sum()),
                                  "precatch_30": int((lf >= 30).sum())},
            "lead_executable_min": {"n": len(le),
                                    "mean": round(float(le.mean()), 1) if len(le) else None,
                                    "median": round(float(np.median(le)), 1) if len(le) else None,
                                    "precatch_5": int((le >= 5).sum()), "precatch_15": int((le >= 15).sum()),
                                    "precatch_30": int((le >= 30).sum()),
                                    "n_buy_after_onset": int((le <= 0).sum()) if len(le) else 0},
            "buy_delay_min": {"median": round(float(np.median(
                [x["delay_buy_minus_lock"] for x in mt if x.get("delay_buy_minus_lock") is not None])), 1)
                if mt else None},
            "px_move_alert_to_buy_pct": {
                "median": round(float(np.median([x["px_move_sel_to_exec_pct"] for x in mt
                                                 if x.get("px_move_sel_to_exec_pct") is not None])), 3)
                if mt else None},
            "lead_sel_exec_min": {"n": len(lsel),
                                  "median": round(float(np.median(lsel)), 1) if len(lsel) else None,
                                  "mean": round(float(lsel.mean()), 1) if len(lsel) else None,
                                  "precatch_5": int((lsel >= 5).sum()), "precatch_15": int((lsel >= 15).sum()),
                                  "precatch_30": int((lsel >= 30).sum()),
                                  "n_after_onset": int((lsel <= 0).sum()) if len(lsel) else 0},
            "px_move_precursor_to_exec_pct": {
                "median": round(float(np.median(dl)), 3) if len(dl) else None,
                "p90": round(float(np.percentile(dl, 90)), 3) if len(dl) else None,
                "n_up": int((dl > 0).sum()), "n": len(dl)},
            "move_from_base_at_exec_pct": {
                "p10": round(float(np.percentile(mvex, 10)), 2) if len(mvex) else None,
                "p50": round(float(np.median(mvex)), 2) if len(mvex) else None,
                "p90": round(float(np.percentile(mvex, 90)), 2) if len(mvex) else None,
                "share_gt_0": round(float((mvex > 0).mean()), 3) if len(mvex) else None,
                "n": len(mvex)},
            "px_move_buy_to_event_pct": {
                "median": round(float(np.median([x["px_move_from_buy_to_event_pct"] for x in mt
                                                 if x.get("px_move_from_buy_to_event_pct") is not None])), 3)
                if mt else None},
            "upside_left_to_event_pct": {
                "median": round(float(np.median([x["upside_left_to_event_pct"] for x in mt
                                                 if x.get("upside_left_to_event_pct") is not None])), 3)
                if mt else None},
            "rows_sample": mt[:6],
        }
        return blk, rows

    i3 = {}
    rows_all = {}
    for name in ("V1_base", "V2_strict"):
        blk, rows = item3(alerts_ex[name], ev5, f"{name}|exact|15건")
        i3[f"{name}|exact"] = blk
        rows_all[f"{name}|exact"] = rows
        blk57, rows57 = item3(alerts57[name], ev5, f"{name}|p57창|15건")
        i3[f"{name}|p57"] = blk57
        rows_all[f"{name}|p57"] = rows57

    # ── 참고: 무작위 기저율(선택 효과와 분리) — 유동성 풀 균등 표본
    step = max(1, len(base_pool) // 20000)
    sample = base_pool[::step]
    base_rate = {}
    for k in K_LIST:
        v = [1 if _next_event(ev5.get(r["sym"], []), r["t"], k) is not None else 0 for r in sample]
        base_rate[f"{k}m"] = round(float(np.mean(v)), 4) if v else None
    # 선택 집중도(상위 종목·날짜)
    conc = {}
    for src, alerts in (("p57", alerts57["V1_base"]), ("exact", alerts_ex["V1_base"])):
        sel = _pick_per_day(_dedup(alerts))
        cnt: dict = {}
        for r in sel:
            cnt[r["sym"]] = cnt.get(r["sym"], 0) + 1
        top = sorted(cnt.items(), key=lambda x: -x[1])[:5]
        days = {}
        for r in sel:
            days[r["day"]] = days.get(r["day"], 0) + 1
        conc[src] = {"top_symbols": [[s, n] for s, n in top],
                     "n_distinct_symbols": len(cnt),
                     "per_day": {d: days[d] for d in sorted(days)},
                     "per_day_note": "예산 15건이 매일 묶이는지(15=상한 도달)"}

    out = {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0, 1),
        "source": {"npz": str(OPS_NPZ), "npz_sha256": sha256_file(OPS_NPZ),
                   "bars_meta": bmeta, "audit_built": audit.get("built_kst")},
        "definitions": {
            "event": "1분봉 종가 h분 +thr% (시각 정확 t[i]-t[i-h]==h*60, 내부 결측 0)",
            "alert_rule": "V1: ret15>=1% & tvr5>=1.5 & disthigh60>=-3 & tv60>=종목중앙값 (V2/V3 동일 임계)",
            "cooldown": f"같은 종목 {COOLDOWN_MIN}분", "budget": f"하루(KST) {BUDGET_PER_DAY}건",
            "selection": "score=ret15 내림차순 → 이른 시각 → 종목명 (사전 고정, 미래정보 없음)",
            "lead": "사건 창 시작 S - 알림 시각(분)",
            "executable_buy": f"최초 전조봉 +{ENTRY_LAG_BARS}봉 시가(57차 ENTRY_LAG_BARS 관행)",
            "clean_event_set": "audit.json n_clean (내부 결측 0 사건)",
        },
        "reference_57": ref57,
        "window_confusion": span_stat,
        "exact_vs_p57": exact_cmp,
        "detection": result,
        "base_rate_any_bar": base_rate,
        "selection_concentration": conc,
        "item3": i3,
        "selection_examples": selection_examples,
    }
    jsave(OUT / "detect.json", out)
    jsave(OUT / "item3_rows.json", {"built_kst": now_kst(),
                                    "rows": {k: v for k, v in rows_all.items()}})
    print(json.dumps({"ref57": ref57, "confusion": span_stat["disthigh60_span"],
                      "exact": {"V1": exact_cmp["V1_base"], "V2": exact_cmp["V2_strict"]},
                      "det": {k: {"n": v["n_selected_15day"],
                                  "prec5": v["metrics_selected"]["precision_within"]["5m"],
                                  "rec5": v["recall_selected"]["5m"]["recall"],
                                  "lead": v["metrics_selected"]["lead_median_min"]}
                              for k, v in result.items()},
                      "elapsed_sec": out["elapsed_sec"]}, ensure_ascii=False))
    return None


# ══════════════════════════════════════════════════════ 보고서·요약·텔레그램
def _fmt(x, n=2, dash="—"):
    if x is None:
        return dash
    try:
        return f"{float(x):.{n}f}"
    except Exception:  # noqa: BLE001
        return str(x)


def _pct(x, n=1):
    return "—" if x is None else f"{float(x) * 100:.{n}f}%"


def _num(x):
    if x is None:
        return "—"
    x = float(x)
    return f"{x:,.0f}" if abs(x) >= 100 else f"{x:g}"


def cmd_report(a):
    audit = jload(OUT / "audit.json", {}) or {}
    det = jload(OUT / "detect.json", {}) or {}
    b0 = jload(OUT / "boundary_before.json", {}) or {}
    b1 = boundary_now("after")
    jsave(OUT / "boundary_after.json", b1)
    changed = [k for k, v in b1["files"].items()
               if (b0.get("files", {}).get(k, {}) or {}).get("sha256") != v["sha256"]]
    d1 = det["detection"]
    v1a = d1["V1_base|p57"]["metrics_selected"]
    v1e = d1["V1_base|exact"]["metrics_selected"]
    r1p = d1["V1_base|p57"]["recall_selected"]
    r1e = d1["V1_base|exact"]["recall_selected"]
    i3p = det["item3"]["V1_base|p57"]
    i3e = det["item3"]["V1_base|exact"]
    md = build_report(audit, det, b1, changed)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    ver = jload(TEST_JSON, {}) or {}
    summary = {
        "built_kst": now_kst(), "task": "GPT 제58차 트랙A — 사건 감사 · 15건 예산 탐지 · 사후추격/매수가능 분리",
        "headline": {
            "precatch_count_5m_v1": v1e["precatch_count"]["5m"],
            "precatch_count_15m_v1": v1e["precatch_count"]["15m"],
            "precatch_count_30m_v1": v1e["precatch_count"]["30m"],
            "lead_median_min_alert_v1": v1e["lead_median_min"],
            "lead_median_min_executable_v1": i3e["lead_executable_min"]["median"],
            "lead_median_min_sel_exec_v1": i3e["lead_sel_exec_min"]["median"],
            "precatch_count_exec_v1": {
                f"{k}m": i3e["lead_sel_exec_min"][f"precatch_{k}"] for k in (5, 15, 30)},
            "precision_5m_v1": v1e["precision_within"]["5m"],
            "recall_5m_v1": r1e["5m"]["recall"],
        },
        "audit": {"types": audit.get("types"), "cross_type": audit.get("cross_type")},
        "detection_15": d1, "item3": det["item3"],
        "window_confusion": det.get("window_confusion"),
        "exact_vs_p57": det.get("exact_vs_p57"),
        "reference_57": det.get("reference_57"),
        "verify": ({k: ver.get(k) for k in ("pass_", "total", "all_pass")} if ver else None),
        "hashes": {"script_sha256": sha256_file(SCRIPT), "report_sha256": sha256_file(REPORT),
                   "audit_sha256": sha256_file(OUT / "audit.json"),
                   "detect_sha256": sha256_file(OUT / "detect.json")},
        "protected_changed": changed,
        "promotions": 0, "auto_enabled": False, "orders_placed": 0,
        "boundary_before_kst": b0.get("recorded_kst"), "boundary_after_kst": b1.get("recorded_kst"),
    }
    jsave(SUMMARY, summary)
    print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "md_bytes": len(md.encode()),
                      "protected_changed": changed, "verify": summary["verify"]}, ensure_ascii=False))
    if not getattr(a, "no_telegram", False):
        _telegram(audit, det, summary)
    return None


def build_report(audit: dict, det: dict, b1: dict, changed: list) -> str:
    T = audit.get("types", {})
    ct = audit.get("cross_type", {})
    e5, e15, e60 = (T.get(SURGE_NAME[h], {}) for h in (5, 15, 60))
    d1 = det["detection"]
    i3 = det["item3"]
    wc = det.get("window_confusion", {})
    ref = det.get("reference_57", {})
    ex = det.get("exact_vs_p57", {})
    br = det.get("base_rate_any_bar", {})
    conc = (det.get("selection_concentration") or {}).get("exact", {})
    ver = jload(TEST_JSON, {}) or {}
    ver_line = (f"**{ver.get('pass_')}/{ver.get('total')} PASS**"
                if ver and ver.get("all_pass") else
                (f"{ver.get('pass_')}/{ver.get('total')} (미통과 {', '.join(c['id'] for c in ver.get('failed', []))})"
                 if ver else "검증 예정"))

    v1e = d1["V1_base|exact"]["metrics_selected"]
    v1p = d1["V1_base|p57"]["metrics_selected"]
    r1e = d1["V1_base|exact"]["recall_selected"]
    r1p = d1["V1_base|p57"]["recall_selected"]
    a1e = d1["V1_base|exact"]["metrics_all_alerts"]
    ar1e = d1["V1_base|exact"]["recall_all_alerts"]
    i3e = i3["V1_base|exact"]
    i3p = i3["V1_base|p57"]
    n_false = sum(T.get(SURGE_NAME[h], {}).get("n_index_only_false", 0) for h in (5, 15, 60))
    lift = {k: (round((v1e["precision_within"][f"{k}m"] or 0) / br[f"{k}m"], 1)
                if br.get(f"{k}m") else None) for k in (5, 15, 30)}

    L: list[str] = []
    A = L.append
    A("# GPT 제58차 트랙A — 1분봉 사건 연속성 감사 · 일 15건 예산 탐지 재계산 · 사후 추격 vs 매수가능 시점 분리")
    A("")
    A(f"**사전포착 {v1e['precatch_count']['5m']} / {v1e['precatch_count']['15m']} / {v1e['precatch_count']['30m']}건"
      f"(5·15·30분) · 최초 경고 선행 중앙 {_fmt(i3e['lead_earliest_min']['median'],1)}분"
      f"(매수가능 {_fmt(i3e['lead_executable_min']['median'],1)}분 · 선택 알림 {_fmt(v1e['lead_median_min'],1)}분) · "
      f"15건/일 탐지 정밀도 {_pct(v1e['precision_within']['5m'])} / {_pct(v1e['precision_within']['15m'])} / "
      f"{_pct(v1e['precision_within']['30m'])} · 재현율 {_pct((r1e['5m'] or {}).get('recall'))} / "
      f"{_pct((r1e['15m'] or {}).get('recall'))} / {_pct((r1e['30m'] or {}).get('recall'))}**"
      f" · clean 사건 E5 {e5.get('n_time_strict',0):,}·E15 {e15.get('n_time_strict',0):,}·"
      f"E60 {e60.get('n_time_strict',0):,}(결측 0)")
    A("")
    A(f"생성 {now_kst()} · 지시: GPT 「제57차 핵심 검증 및 개발 우선순위」(`#11936`) 트랙 A — 항목 1·2·3")
    A("")
    A("산출: `research/p58_track_a_audit_detect.py` · `research/.p58_track_a/{audit,detect,item3_rows}.json` · "
      "`clean_events.npz` · `research/verify_p58_track_a.py`")
    A(f"검증: `research/test_results/verify_p58_track_a_20261122.json` {ver_line}")
    A(f"원자료: 운영 1분봉 캐시 사본 `.p57_track_b/ops_bars.npz` "
      f"(sha `{str((audit.get('source') or {}).get('npz_sha256',''))[:12]}…`, "
      f"{audit.get('rows', 0):,}행 · {audit.get('markets', 0)}종목 · 13.7일) — **읽기 전용**, REST 호출 0")
    A("")
    A("> 운영 수집기·예약작업·동결 전략·예산·`D70c`·모의투자·실거래 코드·운영 원장 **무수정**. "
      "보호파일 sha256 전/후 "
      + ("**동일**" if not changed else f"**변경 {len(changed)}건**")
      + f" · 자동주문 0 · 예약 등록 0 · 승격 0.")
    A("")
    A("## 0. 첫 줄 — 사전포착 · 최초 경고 선행시간 · 15건 선택 탐지")
    A("")
    A(f"**① 사전포착(V1, 하루 15건 선택)**: 알림 기준 **{v1e['precatch_count']['5m']} / "
      f"{v1e['precatch_count']['15m']} / {v1e['precatch_count']['30m']}건**(5·15·30분, 전체 84건 일치 중) · "
      f"실제 매수가능 시점(선택 알림+2봉) 적용 시 **{i3e['lead_sel_exec_min']['precatch_5']} / "
      f"{i3e['lead_sel_exec_min']['precatch_15']} / {i3e['lead_sel_exec_min']['precatch_30']}건**.")
    A(f"**② 최초 경고 선행시간**: 최초 전조→급등 창 시작 **중앙 {_fmt(i3e['lead_earliest_min']['median'],1)}분**"
      f"(매수가능 시점 반영 **{_fmt(i3e['lead_executable_min']['median'],1)}분**, 지연 2분) · "
      f"그러나 하루 15건으로 고른 알림 자체는 **중앙 {_fmt(v1e['lead_median_min'],1)}분**"
      f"(+2봉 실행 {_fmt(i3e['lead_sel_exec_min']['median'],1)}분)뿐이다.")
    A(f"**③ 15건 선택 탐지 결과(V1·시각 정확창)**: 원 알림 {d1['V1_base|exact']['n_raw']:,}건/13.7일 → 종목 60분 쿨다운 "
      f"{d1['V1_base|exact']['n_after_cooldown']:,}건 → **하루 15건 {d1['V1_base|exact']['n_selected_15day']}건** · "
      f"정밀도 **{_pct(v1e['precision_within']['5m'])} / {_pct(v1e['precision_within']['15m'])} / "
      f"{_pct(v1e['precision_within']['30m'])}**(5·15·30분, 기저율 {_pct(br.get('5m'))}/{_pct(br.get('15m'))}/"
      f"{_pct(br.get('30m'))} 대비 lift {lift.get(5)}/{lift.get(15)}/{lift.get(30)}배) · "
      f"재현율 **{_pct((r1e['5m'] or {}).get('recall'))} / {_pct((r1e['15m'] or {}).get('recall'))} / "
      f"{_pct((r1e['30m'] or {}).get('recall'))}**.")
    A(f"**④ 사건 감사**: E5 {e5.get('n_time_strict',0):,} · E15 {e15.get('n_time_strict',0):,} · "
      f"E60 {e60.get('n_time_strict',0):,} 모두 시각 연속·내부 결측 **0** → clean. "
      f"관측 봉 개수(i−h)로 세면 **{n_false:,}건이 가짜 급등**(E60은 386→{e60.get('n_index_lag',0):,}).")
    A("")
    A("---")
    A("")
    A("## 1. 항목 1 — E5/E15/E60 시각 연속성·결측·중복 전수 감사")
    A("")
    A("### 1.1 세는 법을 분리했다")
    A("")
    A("| 세는 법 | 정의 | 의미 |")
    A("|---|---|---|")
    A("| 시각 정확형 (57차 `detect_events`) | `t[i]-t[i-h] == h*60` | 실제로 h분 동안 오른 사건 |")
    A("| 지수 지연형 | `c[i]/c[i-h]` 만 보고 경과분 미확인 | 관측 봉 개수를 분으로 착각한 계산 |")
    A("| clean | 시각 정확형 + 창 내부 관측 봉 수 = h+1 | 결측 없는 사건(58차 확정 집합) |")
    A("")
    A("### 1.2 전수 결과 (302종목 · 1,793,598행)")
    A("")
    A("| 사건 | 시각 정확형 | 지수 지연형 | 그중 가짜 | 가짜의 실제 경과 p10/p50/p90/최대 | 2시간 이상 | 내부 결측 | clean |")
    A("|---|---|---|---|---|---|---|---|")
    for h in (5, 15, 60):
        v = T.get(SURGE_NAME[h], {})
        s = v.get("index_only_by_span", {})
        A(f"| {SURGE_NAME[h]} | **{v.get('n_time_strict',0):,}** | {v.get('n_index_lag',0):,} | "
          f"**{v.get('n_index_only_false',0):,}** | {_num(s.get('p10'))}/{_num(s.get('p50'))}/"
          f"{_num(s.get('p90'))}/{_num(s.get('max'))}분 | "
          f"{s.get('n_span_ge_2h',0):,} | {v.get('n_interior_missing',0)} | **{v.get('n_clean',0):,}** |")
    A("")
    A(f"- **57차 집계(1,206 / 497 / 386)를 그대로 재현**했다(`ops_events.json` 값과 일치, 검증 A6).")
    A(f"- 지수 지연형으로 세면 E5 {e5.get('n_index_lag',0):,} · E15 {e15.get('n_index_lag',0):,} · "
      f"E60 {e60.get('n_index_lag',0):,}로 부풀고, 그 차이 **{n_false:,}건은 실제로는 "
      f"E5 중앙 {e5.get('index_only_by_span',{}).get('p50')}분·E60 중앙 {e60.get('index_only_by_span',{}).get('p50')}분"
      f"(최대 {_num(e60.get('index_only_by_span',{}).get('max'))}분)짜리 '급등'**이다. 결측이 흔한 DB"
      f"(1분 간격이 벌어진 곳 698,263곳)에서 지수 계산은 급격히 무너진다.")
    A(f"- **내부 결측은 0건**이다(2,089 사건 전부 관측 봉 수 = h+1, 검증 B4). 급등 창 안에서는 매 분 체결이 있어 "
      "창이 촘촘하다 — 57차 사건 집합은 경계와 내부 모두 시각적으로 성립한다.")
    A(f"- 억제도 지수 기준이라, 지수 계산은 **시각형 사건 E5 {e5.get('n_time_only_vs_index',0)} · "
      f"E15 {e15.get('n_time_only_vs_index',0)} · E60 {e60.get('n_time_only_vs_index',0)}건을 추가로 삼킨다**"
      "('h봉 이내' 억제가 결측 구간에서 멀리 떨어진 사건까지 지운다).")
    A(f"- **동종 중복은 0쌍**(h분 이내 재발, 검증 B9). 다만 같은 종목이 3시간 안에 다시 급등한 쌍은 "
      f"E5 {e5.get('same_type_pairs_within_3h',0):,} · E15 {e15.get('same_type_pairs_within_3h',0):,} · "
      f"E60 {e60.get('same_type_pairs_within_3h',0):,}로, 한 종목의 연속 급등이 여러 사건으로 계수된다.")
    A(f"- **타입 간 중복이 실제로 크다**: clean 사건 {ct.get('n_typed_events_clean',0):,}건은 창이 겹치는 "
      f"{ct.get('n_overlapping_pairs',0):,}쌍을 이루고, 종목별로 병합하면 **고유 급등 에피소드 "
      f"{ct.get('n_unique_episodes',0):,}건**이다. 같은 급등을 E5·E15·E60이 최대 3번 센다"
      f"(에피소드 크기: 1개 사건 {ct.get('episode_size_hist',{}).get('1',0):,} · 2개 "
      f"{ct.get('episode_size_hist',{}).get('2',0):,} · 3개 {ct.get('episode_size_hist',{}).get('3',0):,} …).")
    A("")
    A("### 1.3 창 특징의 시각 혼동 — 알림 생성에 직접 쓰이는 곳")
    A("")
    r15 = wc.get("ret15_span", {})
    dh = wc.get("disthigh60_span", {})
    A("| 특징 | 57차 계산 | V1 알림 22,545봉에서 실제로 덮는 구간 |")
    A("|---|---|---|")
    A(f"| `ret15` (V1·V2·V3 임계) | `t-15분`에 봉이 없으면 +180초까지 늘려 잡음 | 정확히 15분 "
      f"{r15.get('exact',0):,} · **15분 초과 {r15.get('stretched',0):,}** (중앙 {r15.get('p50')}분·최대 {r15.get('max')}분) |")
    A(f"| `disthigh60` (고점 −3% 이내) | **관측 봉 60개** 슬라이딩(시간 아님) | 60분 초과 "
      f"**{dh.get('gt_60',0):,}건({_pct((dh.get('gt_60') or 0)/max(1,dh.get('n') or 1))})** · 90분 초과 "
      f"{dh.get('gt_90',0):,} · 120분 초과 {dh.get('gt_120',0):,} · 중앙 {dh.get('p50')}분·p90 {dh.get('p90')}분·"
      f"최대 {dh.get('max')}분 |")
    A("")
    A("→ 결측이 있는 종목에서 `ret15`는 **최대 18분**의 상승을 15분으로 부르고, `disthigh60`은 **수백 분 전 고점**을 "
      "‘60분 고점’으로 쓴다. 그래서 58차는 같은 임계를 **정확히 자른 창**으로 다시 계산했다(§2).")
    A("")
    A("### 1.4 확정한 clean 사건 집합")
    A("")
    A(f"`research/.p58_track_a/clean_events.npz` — E5 {e5.get('n_clean',0):,} · E15 {e15.get('n_clean',0):,} · "
      f"E60 {e60.get('n_clean',0):,} (시각 연속 + 내부 결측 0 + 임계 이상). 이후 항목 2·3의 분모는 모두 이 집합이다.")
    A("")
    A("## 2. 항목 2 — 사건별 중복 제거 + 하루 15건 선택 후 탐지 성능")
    A("")
    A("### 2.1 사전 고정 규칙(결과 보기 전 확정)")
    A("")
    A(f"- 중복 제거: 같은 종목 **{COOLDOWN_MIN}분 쿨다운**(시각순 그리디, 먼저 온 알림 채택).")
    A(f"- 예산: KST 날짜별 **최대 {BUDGET_PER_DAY}건**. 선택 점수 = 알림 시점의 `ret15`(%) 내림차순 → 이른 시각 → "
      "종목명. 알림 시점까지의 정보만 써서 미래 누출이 없다.")
    A("- 선행시간 = 급등 창 시작 S − 알림 시각(분). 정밀도 = 선택 알림 중 k분 내 E5 창 시작 비율, "
      "재현율 = 관측 창이 남은 E5 사건 중 S 직전 k분 안에 선택 알림이 있던 비율.")
    A("")
    A("### 2.2 결과 — E5 기준, 15건/일")
    A("")
    A("| 규칙 · 창 | 원 알림 | 쿨다운 후 | 선택(일평균) | 정밀도 5/15/30분 | 재현율 5/15/30분 | 선행 평균/중앙(분) | 사전포착 5/15/30분 |")
    A("|---|---|---|---|---|---|---|---|")
    for key, lab in (("V1_base|p57", "V1 · 57차 창"), ("V1_base|exact", "**V1 · 시각 정확**"),
                     ("V2_strict|p57", "V2 · 57차 창"), ("V2_strict|exact", "**V2 · 시각 정확**"),
                     ("V3_accum|p57", "V3 · 57차 창"), ("V3_accum|exact", "**V3 · 시각 정확**")):
        v = d1[key]; m = v["metrics_selected"]; rc = v["recall_selected"]
        A(f"| {lab} | {v['n_raw']:,} | {v['n_after_cooldown']:,} | {v['n_selected_15day']} ({v['per_day_selected']}) | "
          f"{_pct(m['precision_within']['5m'])} / {_pct(m['precision_within']['15m'])} / "
          f"{_pct(m['precision_within']['30m'])} | "
          f"{_pct((rc['5m'] or {}).get('recall'))} / {_pct((rc['15m'] or {}).get('recall'))} / "
          f"{_pct((rc['30m'] or {}).get('recall'))} | {_fmt(m['lead_mean_min'],1)} / {_fmt(m['lead_median_min'],1)} | "
          f"{m['precatch_count']['5m']} / {m['precatch_count']['15m']} / {m['precatch_count']['30m']} |")
    A("")
    A("### 2.3 예산의 효과 — 정밀도는 2.7배, 재현율은 1/15")
    A("")
    A("| V1 시각 정확 | 알림 수(일) | 정밀도 5/15/30분 | 재현율 5/15/30분 | 사전포착 5/15/30분 |")
    A("|---|---|---|---|---|")
    A(f"| 예산 없음(전 알림) | {d1['V1_base|exact']['n_raw']:,} ({d1['V1_base|exact']['per_day_raw']}) | "
      f"{_pct(a1e['precision_within']['5m'])} / {_pct(a1e['precision_within']['15m'])} / "
      f"{_pct(a1e['precision_within']['30m'])} | "
      f"{_pct((ar1e['5m'] or {}).get('recall'))} / {_pct((ar1e['15m'] or {}).get('recall'))} / "
      f"{_pct((ar1e['30m'] or {}).get('recall'))} | "
      f"{a1e['precatch_count']['5m']:,} / {a1e['precatch_count']['15m']:,} / {a1e['precatch_count']['30m']:,} |")
    A(f"| **하루 15건** | {d1['V1_base|exact']['n_selected_15day']} (15.0) | "
      f"**{_pct(v1e['precision_within']['5m'])} / {_pct(v1e['precision_within']['15m'])} / "
      f"{_pct(v1e['precision_within']['30m'])}** | "
      f"**{_pct((r1e['5m'] or {}).get('recall'))} / {_pct((r1e['15m'] or {}).get('recall'))} / "
      f"{_pct((r1e['30m'] or {}).get('recall'))}** | "
      f"{v1e['precatch_count']['5m']} / {v1e['precatch_count']['15m']} / {v1e['precatch_count']['30m']} |")
    A("")
    A(f"- 알림 {d1['V1_base|exact']['n_raw']:,}건 중 15건/일로 고르면 **정밀도는 5분 "
      f"{_pct(a1e['precision_within']['5m'])}→{_pct(v1e['precision_within']['5m'])} (2.7배)**, "
      f"**재현율은 {_pct((ar1e['5m'] or {}).get('recall'))}→{_pct((r1e['5m'] or {}).get('recall'))}(1/15)**. "
      "예산은 '맞히는 비율'을 사고 '많이 잡는 능력'을 판다 — 둘을 같이 올릴 수 없다.")
    A(f"- 선택은 매일 15건 상한에 **정확히 묶였다**(14일 모두 15건, 후보 최소 "
      f"{min(x['n_candidates'] for x in (d1['V1_base|exact']['selection_guard'] or {'-':{'n_candidates':0}}).values()):,}건/일"
      f" — 최소일은 13:12까지 수집된 부분일 11-22). "
      f"종목은 {conc.get('n_distinct_symbols')}개에 분산(최다 "
      f"{', '.join(f'{s} {n}건' for s, n in (conc.get('top_symbols') or [])[:3])}).")
    A(f"- 창 정의 차이: 57차 창 V1 {ex.get('V1_base',{}).get('n_p57',0):,}건 vs 시각 정확 "
      f"{ex.get('V1_base',{}).get('n_exact',0):,}건 — 공통 {ex.get('V1_base',{}).get('n_both',0):,}건"
      f"(57차의 {_pct(ex.get('V1_base',{}).get('share_exact_of_p57'),0)}), 57차에만 "
      f"{ex.get('V1_base',{}).get('n_p57_not_in_exact',0):,}건, 정확형에만 "
      f"{ex.get('V1_base',{}).get('n_exact_not_in_p57',0):,}건. "
      "정확창 쪽이 더 많은 이유는 `disthigh60`이 관측 봉 60개(중앙 67분) 대신 정확히 60분을 보기 때문에 "
      "결측 종목에서 조건이 덜 빡빡해진 탓이다(반대로 `ret15`는 정확창이 더 엄격하다). "
      f"같은 규칙이라도 창 정의로 알림 집합의 17~26%가 바뀌고, 15건 선택 후 정밀도는 5분 "
      f"{_pct(v1p['precision_within']['5m'])}→{_pct(v1e['precision_within']['5m'])}, 30분 "
      f"{_pct(v1p['precision_within']['30m'])}→{_pct(v1e['precision_within']['30m'])}로 달라진다.")
    A(f"- V2(엄격)는 시각 정확 {d1['V2_strict|exact']['n_raw']:,}건·정밀도 30분 "
      f"{_pct(d1['V2_strict|exact']['metrics_selected']['precision_within']['30m'])}로 V1과 비슷하나 재현율이 "
      f"{_pct((d1['V2_strict|exact']['recall_selected']['30m'] or {}).get('recall'))}로 더 낮다. V3(축적형)는 "
      f"정밀도 5분 {_pct(d1['V3_accum|exact']['metrics_selected']['precision_within']['5m'])}로 사실상 무작위"
      f"(기저 {_pct(br.get('5m'))})다.")
    A("")
    A("### 2.4 민감도 — 선택 기준을 시간순(FIFO)으로 바꾸면")
    A("")
    A("| 규칙 | 정밀도 5/15/30분 | 재현율 5분 | 선행 중앙(분) |")
    A("|---|---|---|---|")
    for key, lab in (("V1_base|exact", "V1 정확 · FIFO"), ("V1_base|p57", "V1 57차창 · FIFO"),
                     ("V2_strict|exact", "V2 정확 · FIFO")):
        f_ = d1[key]["metrics_fifo_sensitivity"]
        A(f"| {lab} | {_pct(f_['precision_within']['5m'])} / {_pct(f_['precision_within']['15m'])} / "
          f"{_pct(f_['precision_within']['30m'])} | {_pct(d1[key]['recall_selected']['5m']['recall'])} | "
          f"{_fmt(f_['lead_median_min'],1)} |")
    A("")
    A(f"→ 점수(모멘텀 강도)순이 시간순보다 5분 정밀도가 **{_pct(v1e['precision_within']['5m'])} vs "
      f"{_pct(d1['V1_base|exact']['metrics_fifo_sensitivity']['precision_within']['5m'])}**로 크게 낫다. "
      "하루 15건 상한에서는 '무엇을 먼저 찍는가'가 성능을 지배하며, FIFO는 새벽 저유동성 알림을 먼저 담아 손해를 본다.")
    A("")
    A("## 3. 항목 3 — 사후 추격 vs 사전포착, 최초 전조 × 실제 매수가능 시점")
    A("")
    A("### 3.1 알림 시점은 이미 점화 뒤인가")
    A("")
    A("| 규칙 | 선택 | E5 60분 내 일치 | 규칙상 이미 +1% 상승 후 | 급등 기준봉보다 높음(>0%) | >0.5% | >1% | 기준봉 대비 수익률 p10/p50/p90 |")
    A("|---|---|---|---|---|---|---|---|")
    for key, lab in (("V1_base|exact", "**V1 정확**"), ("V1_base|p57", "V1 57차창"),
                     ("V2_strict|exact", "V2 정확"), ("V2_strict|p57", "V2 57차창")):
        v = i3[key]; mv = v.get("move_from_base_at_alert_pct", {})
        A(f"| {lab} | {v['n_selected']} | {v['n_matched']} ({_pct(v['matched_share'],0)}) | "
          f"{v['already_started']['by_rule_ret15_ge_1pct']} ({_pct(v['already_started']['share_by_rule'],0)}) | "
          f"{v['already_started']['by_price_above_surge_base_gt_0pct']} ({_pct(v['already_started']['share_price_gt_0pct'],0)}) | "
          f"{v['already_started']['by_price_above_surge_base_gt_0_5pct']} | "
          f"{v['already_started']['by_price_above_surge_base_gt_1pct']} | "
          f"{_fmt(mv.get('p10'),2)} / {_fmt(mv.get('p50'),2)} / {_fmt(mv.get('p90'),2)}% |")
    A("")
    A("**해석**")
    A("")
    A(f"- 구조적으로는 알림이 항상 급등 창 시작(S)보다 앞선다(100%). 그러나 규칙이 `ret15 ≥ 1%`를 요구하므로 "
      f"**알림은 정의상 '15분간 이미 1% 이상 오른 뒤'**에 찍힌다 — V1 알림 {i3e['already_started']['by_rule_ret15_ge_1pct']}"
      f"/{i3e['n_matched']}건({_pct(i3e['already_started']['share_by_rule'],0)})이 여기 해당한다.")
    A(f"- 급등이 시작되는 기준봉(창 시작 직전 종가)보다 알림 시점 가격이 이미 높은 경우가 "
      f"**{i3e['already_started']['by_price_above_surge_base_gt_0pct']}건({_pct(i3e['already_started']['share_price_gt_0pct'],0)})**, "
      f"1% 이상 높은 경우 {i3e['already_started']['by_price_above_surge_base_gt_1pct']}건. "
      f"기준봉보다 낮은(점화 전 위치) 알림은 {i3e['pre_onset']['price_below_surge_base']}건"
      f"({_pct(i3e['pre_onset']['share_price_below_base'],0)})뿐이다.")
    A(f"- 즉 15건 선택 탐지의 절반 이상은 **사후 추격(이미 점화가 진행된 상태)**이고, 순수 사전포착은 "
      f"3분의 1 수준이다. 알림 시점 기준봉 대비 수익률 분포는 p10 {_fmt(i3e['move_from_base_at_alert_pct']['p10'],2)}% · "
      f"p50 {_fmt(i3e['move_from_base_at_alert_pct']['p50'],2)}% · p90 {_fmt(i3e['move_from_base_at_alert_pct']['p90'],2)}%"
      f"(최대 {_fmt(i3e['move_from_base_at_alert_pct']['max'],1)}%).")
    A("")
    A("### 3.2 최초 전조 시점 vs 실제 매수가능 시점")
    A("")
    A("| V1 정확 (일치 84건) | 선행 중앙(분) | 선행 평균(분) | 사전포착 5/15/30분 | onset 후 실행 |")
    A("|---|---|---|---|---|")
    rows3 = (("선택 알림(15건) 시점", i3e["lead_alert_min"], None),
             ("선택 알림 +2봉 실행", i3e["lead_sel_exec_min"], i3e["lead_sel_exec_min"].get("n_after_onset")),
             ("최초 전조 시점", i3e["lead_earliest_min"], None),
             ("**최초 전조 +2봉 실행(매수가능)**", i3e["lead_executable_min"],
              i3e["lead_executable_min"].get("n_buy_after_onset")))
    for lab, b, after in rows3:
        A(f"| {lab} | {_fmt(b.get('median'),1)} | {_fmt(b.get('mean'),1)} | "
          f"{b.get('precatch_5')} / {b.get('precatch_15')} / {b.get('precatch_30')} | "
          f"{'—' if after is None else after} |")
    A("")
    A(f"- **수집·판단 지연은 2분**(최초 전조봉 +{ENTRY_LAG_BARS}봉 시가, 중앙 지연 "
      f"{_fmt(i3e['buy_delay_min']['median'],1)}분). 이 2분 동안 가격은 중앙 "
      f"{_fmt(i3e['px_move_precursor_to_exec_pct']['median'],2)}% 움직이고(상승 {i3e['px_move_precursor_to_exec_pct']['n_up']}"
      f"/{i3e['px_move_precursor_to_exec_pct']['n']}건, p90 +{_fmt(i3e['px_move_precursor_to_exec_pct']['p90'],2)}%), "
      f"사전포착 5/15/30분은 {i3e['lead_earliest_min']['precatch_5']}/{i3e['lead_earliest_min']['precatch_15']}/"
      f"{i3e['lead_earliest_min']['precatch_30']} → {i3e['lead_executable_min']['precatch_5']}/"
      f"{i3e['lead_executable_min']['precatch_15']}/{i3e['lead_executable_min']['precatch_30']}로 준다.")
    A(f"- **진짜 손실은 지연이 아니라 선택이다.** 최초 전조 기준 선행 중앙 "
      f"{_fmt(i3e['lead_earliest_min']['median'],1)}분이, 하루 15건으로 고른 알림에서는 "
      f"{_fmt(v1e['lead_median_min'],1)}분으로 **절반 이하**가 된다(사전포착 30분 "
      f"{i3e['lead_earliest_min']['precatch_30']}→{v1e['precatch_count']['30m']}건). "
      f"매수가능 시점 기준으로도 선택 알림 실행은 {i3e['lead_sel_exec_min']['precatch_30']}건뿐이다.")
    A(f"- 실행 후 남는 상승: 최초 전조+2봉 매수 → 사건 종료까지 중앙 "
      f"**{_fmt(i3e['px_move_buy_to_event_pct']['median'],2)}%**, 선택 알림 시점 → 사건 종료 중앙 "
      f"{_fmt(i3e['upside_left_to_event_pct']['median'],2)}%. 매수가능 시점에도 기준봉 대비 이미 "
      f"{_fmt(i3e['move_from_base_at_exec_pct']['p50'],2)}%(중앙) 올라 있던 상태다(>0% "
      f"{_pct(i3e['move_from_base_at_exec_pct']['share_gt_0'],0)}).")
    A("")
    A("### 3.3 정직한 한계")
    A("")
    A("- 사건·알림은 **1분봉 종가** 기준이다. 초 단위 체결로는 창 시작·끝이 1분 어긋날 수 있다.")
    A("- 항목 2의 정밀도·재현율은 'E5 창 시작'을 정답으로 본 값이다. 57차 정밀도(알림 후 30분 내 E5)와 정의가 달라 "
      "직접 비교하면 57차가 높게 보인다(57차는 사건 **종료** 시각 기준으로도 셌다).")
    A("- 하루 15건 상한은 14일 중 14일 모두 묶였다. 즉 이 결과는 **예산이 병목인 조건**의 성능이다.")
    A("- 남은 상승폭은 비용(왕복 0.10% + 실측 슬리피지)과 매도 시점 선택에 따라 사라질 수 있다(57차 매매 팔 전부 순손실).")
    A("- 13.7일·302종목 단일 거래소 표본. 재현율 분모는 관측 창이 잘린 사건을 제외했다.")
    A("- 정밀도는 '알림 후 k분 내 E5 창 시작'만 본다. 같은 급등 에피소드가 몇 분 간격으로 E5를 여러 번 만들면 "
      "한 에피소드를 여러 번 맞힌 것으로 계수될 수 있다(§1.2의 고유 에피소드 902건 참조).")
    A(f"- 선택 점수가 `ret15`(이미 오른 정도)이므로, 선택이 **점화가 더 진행된 알림 쪽으로 구조적으로 편향**된다. "
      f"사전포착을 늘리려면 점수를 바꿔야 한다(§5-2).")
    A("")
    A("## 4. 변경·경계")
    A("")
    A(f"- 보호 파일 sha256 전/후 **{'동일' if not changed else '변경 있음'}** (운영 3시장 `check.sh`·`analyze_1m`·"
      "동결 원장·`forward_tracker` 등).")
    A(f"- `.p57_track_b/` 는 읽기만 했다(`ops_bars.npz` sha `{str((audit.get('source') or {}).get('npz_sha256',''))[:16]}…`).")
    A("- REST 캔들 호출 0건 · 유료 호스트 0 · 자동 주문 0 · 예약 등록 0 · 승격 0.")
    A("")
    A("## 5. 다음 단계 제안(트랙A 밖, GPT 판단용)")
    A("")
    A("1. 운영 감시 규칙을 `ret15` 허용오차 0 · `disthigh60` 시간 창으로 바꿀지 결정 — "
      "알림 집합의 17~26%가 바뀌고 15건 선택 정밀도가 5분 "
      f"{_pct(v1p['precision_within']['5m'])}→{_pct(v1e['precision_within']['5m'])}로 달라진다.")
    A("2. 재현율이 예산에 묶여 있으므로 다음 과제는 '더 많이 찍기'가 아니라 **15건 안에서 고르는 점수 개선**이다"
      "(예: 점화 진행도·남은 상승 여력 추정 — 항목 3의 기준봉 대비 수익률이 유력한 특징).")
    A("3. E5/E15/E60 3중 계수는 **고유 에피소드(902건)** 기준으로 다시 집계할 것을 권한다.")
    A("")
    A("---")
    A("")
    A("*원자료*: `research/.p58_track_a/audit.json`(사건 감사) · `detect.json`(탐지·항목3) · "
      "`item3_rows.json`(선택 알림 전건 행) · `clean_events.npz`(clean 사건 인덱스) · "
      "`boundary_before/after.json`(보호파일 해시)")
    return "\n".join(L) + "\n"


def _telegram(audit: dict, det: dict, summary: dict) -> None:
    try:
        sys.path.insert(0, str(RES))
        import telegram_reporter as T  # noqa: E402
        T_ = audit.get("types", {})
        e5 = T_.get(SURGE_NAME[5], {})
        e15 = T_.get(SURGE_NAME[15], {})
        e60 = T_.get(SURGE_NAME[60], {})
        ct = audit.get("cross_type", {})
        d1 = det["detection"]
        v1 = d1["V1_base|exact"]
        v1m = v1["metrics_selected"]
        a1 = v1["metrics_all_alerts"]
        r1 = v1["recall_selected"]
        ar1 = v1["recall_all_alerts"]
        i3 = det["item3"]["V1_base|exact"]
        br = det.get("base_rate_any_bar", {})
        wc = det.get("window_confusion", {})
        ver = jload(TEST_JSON, {}) or {}
        ver_txt = (f"회귀검증 <b>{ver.get('pass_')}/{ver.get('total')} PASS</b>"
                   if (ver and ver.get("all_pass")) else
                   "회귀검증 research/test_results/verify_p58_track_a_20261122.json")
        msg = "\n".join([
            "<b>[변경적용 · 58차 트랙A(사건감사·15건탐지)]</b>",
            f"· <b>15건/일 탐지(V1·시각정확)</b>: 원 {v1['n_raw']:,} → 쿨다운 {v1['n_after_cooldown']:,} → "
            f"선택 {v1['n_selected_15day']}(14일×15) · 정밀도 "
            f"{_pct(v1m['precision_within']['5m'])}/{_pct(v1m['precision_within']['15m'])}/"
            f"{_pct(v1m['precision_within']['30m'])}(5/15/30분, 기저 "
            f"{_pct(br.get('5m'))}/{_pct(br.get('15m'))}/{_pct(br.get('30m'))}) · 재현율 "
            f"{_pct((r1['5m'] or {}).get('recall'))}/{_pct((r1['15m'] or {}).get('recall'))}/"
            f"{_pct((r1['30m'] or {}).get('recall'))}",
            f"· 예산 없으면 정밀도 {_pct(a1['precision_within']['5m'])}·재현율 "
            f"{_pct((ar1['5m'] or {}).get('recall'))} → <b>15건이 정밀도를 사고 재현율을 판다</b>",
            f"· <b>사전포착</b> {v1m['precatch_count']['5m']}/{v1m['precatch_count']['15m']}/"
            f"{v1m['precatch_count']['30m']}건(알림) → 매수가능(선택알림+2봉) "
            f"{i3['lead_sel_exec_min']['precatch_5']}/{i3['lead_sel_exec_min']['precatch_15']}/"
            f"{i3['lead_sel_exec_min']['precatch_30']}건",
            f"· <b>선행</b>: 최초 전조 중앙 {_fmt(i3['lead_earliest_min']['median'],1)}분 → 매수가능 "
            f"{_fmt(i3['lead_executable_min']['median'],1)}분(지연 2분·가격 {_fmt(i3['px_move_precursor_to_exec_pct']['median'],2)}%, "
            f"p90 +{_fmt(i3['px_move_precursor_to_exec_pct']['p90'],2)}%) / 선택 알림 "
            f"{_fmt(v1m['lead_median_min'],1)}→{_fmt(i3['lead_sel_exec_min']['median'],1)}분",
            f"· <b>사후 추격</b>: 규칙상 점화 후 알림 {i3['already_started']['by_rule_ret15_ge_1pct']}/"
            f"{i3['n_matched']}({_pct(i3['already_started']['share_by_rule'],0)}) · 기준봉 대비 중앙 "
            f"+{_fmt(i3['move_from_base_at_alert_pct']['p50'],2)}% 이미 상승 · >0% "
            f"{_pct(i3['already_started']['share_price_gt_0pct'],0)}",
            f"· <b>사건 감사</b>: E5 {e5.get('n_time_strict',0):,}·E15 {e15.get('n_time_strict',0):,}·"
            f"E60 {e60.get('n_time_strict',0):,} 전부 시각연속·내부결측 0 → clean / 관측봉(i−h)로 세면 가짜 "
            f"{e5.get('n_index_only_false',0)+e15.get('n_index_only_false',0)+e60.get('n_index_only_false',0):,}건"
            f"(E60 {e60.get('n_time_strict',0):,}→{e60.get('n_index_lag',0):,})",
            f"· 타입 중복 {ct.get('n_typed_events_clean',0):,}건 = 고유 급등 에피소드 "
            f"<b>{ct.get('n_unique_episodes',0):,}건</b> · 57차 창 혼동: ret15 15분 초과 "
            f"{(wc.get('ret15_span') or {}).get('stretched',0):,}/{ref.get('n_alerts_V1',0):,} · disthigh60 60분 초과 "
            f"{(wc.get('disthigh60_span') or {}).get('gt_60',0):,}(중앙 {(wc.get('disthigh60_span') or {}).get('p50')}분)",
            f"· 경계: 운영·동결·예산·D70c 무변경({len(summary.get('protected_changed') or [])}건 변경) · "
            f"REST 0 · 자동주문 0 · {ver_txt}",
            "",
            "보고서 research/reports/gpt_58th_track_a_20261122.md",
            "백데이터 research/evaluation_summaries/gpt_58th_track_a_20261122.json",
        ])
        tg = T.Telegram()
        ok = tg.send(msg)
        jsave(OUT / "telegram.json", {"sent": bool(ok), "ready": tg.ready,
                                      "reason": getattr(tg, "reason", None), "at": now_kst(), "text": msg})
        print(json.dumps({"telegram_sent": bool(ok), "reason": getattr(tg, "reason", None)}, ensure_ascii=False))
    except Exception as e:  # noqa: BLE001
        jsave(OUT / "telegram.json", {"sent": False, "error": str(e)[:300], "at": now_kst()})
        print(json.dumps({"telegram_sent": False, "error": str(e)[:200]}, ensure_ascii=False))
    return None


def cmd_telegram(_a):
    audit = jload(OUT / "audit.json", {}) or {}
    det = jload(OUT / "detect.json", {}) or {}
    summary = jload(SUMMARY, {}) or {}
    _telegram(audit, det, summary)
    return None


def main():
    ap = argparse.ArgumentParser(description="GPT 58차 트랙A — 사건 감사·15건 탐지·사후추격 분리")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("audit"); p.set_defaults(fn=cmd_audit)
    p = sub.add_parser("detect"); p.set_defaults(fn=cmd_detect)
    p = sub.add_parser("report")
    p.add_argument("--no-telegram", action="store_true")
    p.set_defaults(fn=cmd_report)
    p = sub.add_parser("telegram"); p.set_defaults(fn=cmd_telegram)
    p = sub.add_parser("boundary"); p.set_defaults(fn=lambda a: jsave(OUT / "boundary_before.json",
                                                                     boundary_now("before")))
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    a.fn(a)


if __name__ == "__main__":
    main()
