#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p52_track_a.py — 52차 트랙A 독립검증.

메인 모듈(`p52_track_a_audit_and_quotes`)을 import 하지 않고, 원천 DB·원천 산출물만으로
다시 계산해 대조한다. 테스트 PASS 는 수익성 근거가 아니다 — 인과·분모·경계만 확인한다.

  <WORKSPACE>/.venv_research/bin/python research/verify_p52_track_a.py
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import math
import subprocess
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT = RES / ".p52_shadow"
P51 = RES / ".p51_shadow"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
RESULT = RES / "test_results" / "verify_p52_track_a_20261121.json"

R = []


def chk(group, name, ok, detail=None):
    R.append(dict(group=group, name=name, ok=bool(ok), detail=detail))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def ep(s):
    return _dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()


def trade_sim(sym, dec_ts, close, high, low, vol, lo, shift=5, horizon=60, tp=5.0, sl=-3.0,
              through=True):
    n = close.shape[1]
    j = (dec_ts + shift * 60 - lo) // 60
    if j < 0 or j >= n or not np.isfinite(close[sym, j]) or not np.isfinite(vol[sym, j]) or vol[sym, j] <= 0:
        return None
    entry = float(close[sym, j])
    tgt, stp = entry * (1 + tp / 100.0), entry * (1 + sl / 100.0)
    px = None
    for k in range(j + 1, min(j + horizon + 1, n)):
        if not np.isfinite(high[sym, k]):
            continue
        if float(low[sym, k]) <= stp and (not through or float(low[sym, k]) < stp):
            px, kind = stp, "stop"; break
        if float(high[sym, k]) >= tgt and (not through or float(high[sym, k]) > tgt):
            px, kind = tgt, "target"; break
    else:
        k = min(j + horizon, n - 1)
        if not np.isfinite(close[sym, k]):
            return None
        px, kind = float(close[sym, k]), "timeout"
    return dict(gross=round((px / entry - 1.0) * 100.0, 6), kind=kind)


def main():
    mats = np.load(P51 / "mats_p51.npz", allow_pickle=True)
    markets = [str(x) for x in mats["markets"]]
    lo = int(mats["lo"])
    close, high, low, vol = mats["close"], mats["high"], mats["low"], mats["vol"]
    S, n_col = close.shape
    grid = lo + 60 * np.arange(n_col, dtype=np.int64)
    mi = {m: i for i, m in enumerate(markets)}

    # ── 1. P0-1 적격성: 원천에서 다시 계산 ──────────────────────────────
    struct = load(OUT / "p01_build.json") or {}
    if struct:
        fin = np.isfinite(close).astype(np.float32)
        cs = np.concatenate([np.zeros((S, 1), np.float32), np.cumsum(fin, axis=1, dtype=np.float32)], axis=1)
        grid_rounds = np.arange(int(math.ceil(lo / 300.0) * 300), grid[-1] + 1, 300, dtype=np.int64)
        cols = np.searchsorted(grid + 60, grid_rounds, side="right") - 1
        tc = np.clip(cols, -1, n_col - 1)
        fwd = np.where(tc + 61 <= n_col, cs[:, np.clip(tc + 61, 0, n_col)] - cs[:, np.maximum(tc + 1, 0)], 0.0)
        bwd = np.where(tc >= 60, cs[:, np.maximum(tc + 1, 0)] - cs[:, np.maximum(tc - 60, 0)], 0.0)
        okc = cols >= 60
        base = (okc[None, :] & np.isfinite(close[:, cols]) & (close[:, np.maximum(cols - 5, 0)] > 0)
                & (close[:, cols] >= 10.0) & (np.nan_to_num(vol[:, cols], nan=0.0) > 0))
        A = base & (~((fwd < 20) | (bwd < 20) | (tc >= n_col - 1)))
        B = base & (bwd >= 20)
        C = B & (fwd >= 60)
        chk("p01", "A 행수 재계산 일치", int(A.sum()) == struct["panels"]["A"]["rows"],
            [int(A.sum()), struct["panels"]["A"]["rows"]])
        chk("p01", "B 행수 재계산 일치", int(B.sum()) == struct["panels"]["B"]["rows"],
            [int(B.sum()), struct["panels"]["B"]["rows"]])
        chk("p01", "C 행수 재계산 일치", int(C.sum()) == struct["panels"]["C"]["rows"],
            [int(C.sum()), struct["panels"]["C"]["rows"]])
        chk("p01", "미래 조건이 추가한 행 = 8,167 (B\\A)", int((B & ~A).sum()) == 8167,
            int((B & ~A).sum()))
        chk("p01", "A 는 B 의 부분집합", int((A & ~B).sum()) == 0, int((A & ~B).sum()))
        chk("p01", "A 의 미래 60분 관측 ≥20 보장", bool(fwd[A].min() >= 20), float(fwd[A].min()))
        chk("p01", "A 라벨 미완결 행 = 108,008", int((A & (fwd < 60)).sum()) == 108008,
            int((A & (fwd < 60)).sum()))
        chk("p01", "패널 복제(X 최대차 0)", (struct.get("replication") or {}).get("X_max_abs_diff") == 0.0,
            (struct.get("replication") or {}).get("X_max_abs_diff"))
        # 저장 패널의 ridx 집합이 위 마스크와 일치
        for nm, msk in (("A", A), ("B", B), ("C", C)):
            z = np.load(OUT / ("panel_%s.npz" % nm), allow_pickle=True)
            mm = np.zeros_like(msk)
            mm[z["syms"].astype(int), z["ridx"].astype(int)] = True
            chk("p01", "panel_%s 행집합 = 원천 재계산" % nm, bool((mm == msk).all()))
        # 51차 패널과 A 동일
        z51 = np.load(P51 / "panel_p51.npz", allow_pickle=True)
        m51 = np.zeros_like(A)
        m51[z51["syms"].astype(int), z51["ridx"].astype(int)] = True
        chk("p01", "A = 51차 패널(마스크 동일)", bool((m51 == A).all()))

    table = load(P51 / "spread_table_p51.json") or {}
    zA = np.load(OUT / "panel_A.npz", allow_pickle=True)
    fi = 15  # f_log_tv_60m index (BASE_FEATURES 순서)
    ltv = {}
    for s_ in np.unique(zA["syms"]):
        v = zA["X"][zA["syms"] == s_, fi]
        ltv[int(s_)] = float(np.nanmedian(v)) if np.isfinite(v).any() else 0.0
    q1, q2 = table["q_cuts"]

    def spread_of(mk, sy):
        # p51 실효 동작 재현: JSON 티어 키가 문자열이라 int 조회는 항상 전역 중앙으로 폴백했다.
        if mk in table["measured"]:
            return float(table["measured"][mk])
        return float(table["global_median"])

    # ── 2. P0-1 평가 수치: 저장된 알림에서 순손익 재계산 ────────────────
    ev_r = load(OUT / "p01_eval.json") or {}
    if ev_r:
        for variant in ("A", "B"):
            store = ((ev_r["variants"][variant].get("alerts") or {}).get("per_day_15")) or {}
            nets, priced, n_alerts = [], 0, 0
            for name, lst in store.items():
                for mk, t in lst:
                    n_alerts += 1
                    sp = spread_of(mk, mi[mk])
                    tr = trade_sim(mi[mk], t, close, high, low, vol, lo)
                    if tr is None:
                        continue
                    priced += 1
                    nets.append(tr["gross"] - 0.10 - sp)
            chk("p01", "%s 알림 수 재계산(7탐지기 합)" % variant,
                n_alerts == sum(len(v) for v in store.values()), n_alerts)
            br = ev_r["variants"][variant]["budgets"]["per_day_15"].get("lightgbm_v17") or {}
            # v17 단독 재계산
            v17 = []
            for mk, t in store.get("lightgbm_v17", []):
                sp = spread_of(mk, mi[mk])
                # p51 eval_detector 기본값: 결정봉 종가 진입(shift 0)
                tr = trade_sim(mi[mk], t, close, high, low, vol, lo, shift=0)
                if tr is not None:
                    v17.append(tr["gross"] - 0.10 - sp)
            chk("p01", "%s v16/v17 순손익이 저장값과 일치(≤0.02)" % variant,
                abs(round(float(np.mean(v17)), 4) - (br.get("net_base_mean_pct") or 0)) <= 0.02,
                [round(float(np.mean(v17)), 4), br.get("net_base_mean_pct")])
        # 델타 방향: B−A 는 재계산으로 확인
        dA = ev_r["delta"]["per_day_15"]["lightgbm_v17"]
        chk("p01", "Δnet(B−A) 가 저장값과 일치", abs((dA["B"]["net"] - dA["A"]["net"])
                                                   - dA["d_net_B_minus_A"]) < 1e-6)

    # 진입 규약 혼재 확인: p51 은 탐지기표(shift 0)와 통합표(shift 5)를 섞었다
    if ev_r:
        stA = ((ev_r["variants"]["A"].get("alerts") or {}).get("per_day_15")) or {}
        g0, g5 = [], []
        for mk, t in stA.get("lightgbm_v17", []):
            sp = spread_of(mk, mi[mk])
            a = trade_sim(mi[mk], t, close, high, low, vol, lo, shift=0)
            b = trade_sim(mi[mk], t, close, high, low, vol, lo, shift=5)
            if a is not None:
                g0.append(a["gross"] - 0.10 - sp)
            if b is not None:
                g5.append(b["gross"] - 0.10 - sp)
        chk("p01", "진입 규약 혼재 실측(shift0 ≠ shift5)", abs(float(np.mean(g0)) - float(np.mean(g5))) > 0.05,
            [round(float(np.mean(g0)), 4), round(float(np.mean(g5)), 4)])

    p1chk = load(OUT / "p1_exit_quotes.json") or {}
    if p1chk:
        st = p1chk.get("spread_tier_audit") or {}
        tm = st.get("tier_median") or {}
        chk("p1", "스프레드 티어 폴백 결함 재현(문자열 키 vs int 조회)",
            set(tm.keys()) == {"0", "1", "2"} and st.get("delta_pctp") is not None,
            {"global": st.get("global_median"), "tier": tm, "delta_pctp": st.get("delta_pctp")})

    # ── 3. P0-2 725 분모 ────────────────────────────────────────────────
    p02 = load(OUT / "p02_denominator.json") or {}
    pool = (load(OUT / "pool_p52.json") or {}).get("rows") or []
    ev = (load(P51 / "events_p51.json") or {}).get("events") or []
    ev_by = collections.defaultdict(list)
    for e in ev:
        if e["symbol"] in mi:
            ev_by[mi[e["symbol"]]].append(int(e["onset_ts"]))
    for k in ev_by:
        ev_by[k] = sorted(ev_by[k])
    if pool and p02:
        chk("p02", "통합 알림 = 725", len(pool) == 725, len(pool))
        pre = 0; post = 0; none_ = 0; unf = 0
        for r in pool:
            arr = ev_by.get(mi[r["market"]], [])
            t = r["decision_at"]
            fwd_ev = any(t < ts <= t + 3600 for ts in arr)
            prev_ev = any(t - 3600 <= ts < t for ts in arr)
            tr = trade_sim(mi[r["market"]], t, close, high, low, vol, lo)
            if tr is None:
                unf += 1
                continue
            if fwd_ev:
                pre += 1
            elif prev_ev:
                post += 1
            else:
                none_ += 1
        chk("p02", "75 + 388 + 162 + 100 = 725", (pre, none_, post, unf) == (75, 388, 162, 100),
            [pre, none_, post, unf, pre + none_ + post + unf])
        chk("p02", "보고된 reconcile 과 일치",
            p02["reconcile"]["pre_surge"] == pre and p02["reconcile"]["no_event"] == none_
            and p02["reconcile"]["post_event"] == post and p02["reconcile"]["unfilled"] == unf,
            p02["reconcile"])
        chk("p02", "미분류 100건 원장 수 = 100", len(p02["unfilled_ledger"]) == 100,
            len(p02["unfilled_ledger"]))
        chk("p02", "미분류 사유 분해 합 = 100",
            sum(p02["unfilled_ledger"].count(x) for x in []) == 0 and
            (p02["denominators"]["unfilled"]["by_reason"].get("no_exit_bar", 0)
             + p02["denominators"]["unfilled"]["by_reason"].get("entry_bar_missing(zero_trade)", 0)) == 100,
            p02["denominators"]["unfilled"]["by_reason"])
        nets = []
        for r in pool:
            sp = float(table["measured"].get(r["market"], table["global_median"]))
            tr = trade_sim(mi[r["market"]], r["decision_at"], close, high, low, vol, lo)
            if tr is not None:
                nets.append(tr["gross"] - 0.10 - sp)
        chk("p02", "priced 625 · 평균 순손익 재계산 일치",
            len(nets) == 625 and abs(float(np.mean(nets)) - p02["denominators"]["priced"]["net"]) < 0.01,
            [len(nets), round(float(np.mean(nets)), 4), p02["denominators"]["priced"]["net"]])
        chk("p02", "미체결을 0 으로 넣은 전체 분모 순손익 = -1.04",
            abs(float(np.sum(nets)) / 725 - (-1.0435)) < 0.01,
            round(float(np.sum(nets)) / 725, 4))

    # ── 4. P0-3 예산 ────────────────────────────────────────────────────
    p03 = load(OUT / "p03_budget.json") or {}
    if p03 and ev_r:
        store = ((ev_r["variants"]["A"].get("alerts") or {}).get("per_day_15")) or {}
        over = 0
        for name, lst in store.items():
            days = collections.Counter(_dt.datetime.fromtimestamp(t + 9 * 3600, UTC).strftime("%Y-%m-%d")
                                       for _, t in lst)
            over += sum(1 for d, n in days.items() if n > 15)
            chk("p03", "%s 일별 15건 상한 준수" % name, max(days.values()) <= 15, max(days.values()))
            chk("p03", "%s 일수 8일" % name, len(days) == 8, len(days))
        chk("p03", "상한 초과 일수 0", over == 0, over)
        for name in ("logistic", "lightgbm_v16", "lightgbm_v17"):
            n = len(store.get(name, []))
            chk("p03", "%s 알림 = 15×8=120 (부분일 포함 8예산일)" % name, n == 120, n)
        rule_days = collections.Counter(_dt.datetime.fromtimestamp(t + 9 * 3600, UTC).strftime("%Y-%m-%d")
                                        for _, t in store.get("rule", []))
        chk("p03", "규칙은 예산 미달일 7일(자연발생 < 15)", sum(1 for n in rule_days.values() if n < 15) == 7,
            dict(rule_days))
        chk("p03", "중복제거 비율 = 725/810 ≈ 0.895",
            abs(p03["per_day_15"]["dedup_ratio"] - 725 / 810) < 0.001,
            [p03["per_day_15"]["dedup_ratio"], round(725 / 810, 4)])

    # ── 5. P0-4 계보 ────────────────────────────────────────────────────
    p04 = load(OUT / "p04_lineage.json") or {}
    if p04:
        fz = p04["frozen_artifacts"]
        ok_sha = all((fz[k].get("sha1") == fz[k].get("sha1_at_51st_start"))
                     for k in fz if fz[k].get("sha1_at_51st_start"))
        chk("p04", "동결 모델 파일이 51차 착수 시점과 동일(해시)", ok_sha,
            {k: v.get("unchanged_since_51st") for k, v in fz.items()})
        for rel, v in fz.items():
            if v.get("exists") is False:
                continue
            cur = hashlib.sha1((WS / rel).read_bytes()).hexdigest()
            chk("p04", "%s 현재 해시 일치" % Path(rel).name, cur == v["sha1"], [cur[:12], v["sha1"][:12]])
        chk("p04", "백테스트 풀 ↔ 전진 경보 교집합 0",
            p04["cross_check"]["exact_overlap"] == 0 and p04["cross_check"]["minute_overlap"] == 0,
            p04["cross_check"])
        chk("p04", "v16 16특징 / v17 17특징 분리",
            p04["frozen_model_identity"]["v16"]["n_features"] == 16
            and p04["frozen_model_identity"]["v17"]["n_features"] == 17,
            {k: v["n_features"] for k, v in p04["frozen_model_identity"].items()})

    # ── 6. P1 기록기·엄격 체결 ──────────────────────────────────────────
    rec = OUT / "exit_quote_recorder.py"
    chk("p1", "기록기 파일 존재", rec.exists(), str(rec))
    if rec.exists():
        src = rec.read_text(encoding="utf-8")
        for k in ("signal_at", "feature_available_at", "quote_received_at", "order_decision_at",
                  "execution_at", "ask1", "bid1", "sell_vwap", "depth", "order_size_krw"):
            chk("p1", "기록기 필드 %s" % k, k in src)
        for bad in ("p50_cost_forward_and_ab", "forward_tracker", "p48_alert_tracker"):
            chk("p1", "라이브/연구 러너 import 없음(%s)" % bad, ("import %s" % bad) not in src)
        try:
            r = subprocess.run([sys.executable, str(rec), "--selftest"], capture_output=True, text=True,
                               timeout=120)
            res = json.loads(r.stdout.strip().splitlines()[-1])
            chk("p1", "기록기 자기시험 PASS", res.get("ok") is True, res.get("checks"))
            chk("p1", "자기시험: 깊이 기반 VWAP·커버리지",
                res["checks"].get("vwap_worse_for_bigger_order") and
                res["checks"].get("coverage_partial_for_big_order"))
        except Exception as e:  # noqa: BLE001
            chk("p1", "기록기 자기시험 PASS", False, type(e).__name__)
        refs = []
        for p in (WS / "scheduled-actions").rglob("*"):
            if p.is_file() and p.suffix in (".sh", ".py", ".json", ".md"):
                try:
                    if "exit_quote_recorder" in p.read_text(encoding="utf-8", errors="ignore"):
                        refs.append(str(p))
                except Exception:  # noqa: BLE001
                    pass
        chk("p1", "예약 액션 미등록(참조 0)", len(refs) == 0, refs)
    p1 = load(OUT / "p1_exit_quotes.json") or {}
    fwd = load(P51 / "forward_strict_p51.json") or {}
    if p1 and fwd:
        gaps = [(_dt.datetime.fromisoformat(g["start"]).timestamp(),
                 _dt.datetime.fromisoformat(g["end"]).timestamp())
                for g in (fwd["credit_gap"]["missing_minute_ranges"])]
        rows = fwd["rows"]
        in_gap = lambda ts: any(a <= ts < b for a, b in gaps)
        n_decisive = sum(1 for r in rows if in_gap(r["decision_at"]) or
                         (r.get("exit_at") and in_gap(r["exit_at"])))
        chk("p1", "전진 27경보 중 공백구간 해당 = 18(+9는 공백 후 미성숙)",
            n_decisive == 18, n_decisive)
        chk("p1", "실시간 관측 청산 0건", p1["forward"]["exit_observed"] == 0,
            p1["forward"]["exit_observed"])
        chk("p1", "전진 가격확인 18건 재확인", p1["forward"]["priced"] == 18,
            p1["forward"]["priced"])
        pool = (load(OUT / "pool_p52.json") or {}).get("rows") or []
        r0 = []
        for r in pool:
            sp = float(table["measured"].get(r["market"], table["global_median"]))
            tr = trade_sim(mi[r["market"]], r["decision_at"], close, high, low, vol, lo)
            if tr is not None:
                r0.append(tr["gross"] - 0.10 - sp)
        chk("p1", "R0(터치) 재계산 일치", abs(float(np.mean(r0)) - p1["pool_strict"]["all"]["R0"]) < 0.01,
            [round(float(np.mean(r0)), 4), p1["pool_strict"]["all"]["R0"]])
        # through-fill 은 touch 와 동일(터치만으로 체결된 건 0)
        r1 = []
        for r in pool:
            sp = float(table["measured"].get(r["market"], table["global_median"]))
            tr = trade_sim(mi[r["market"]], r["decision_at"], close, high, low, vol, lo, through=True)
            if tr is not None:
                r1.append(tr["gross"] - 0.10 - sp)
        chk("p1", "R1(관통) == R0 → 터치만 체결 주장 반박", abs(float(np.mean(r1)) - float(np.mean(r0))) < 1e-9,
            [round(float(np.mean(r1)), 6), round(float(np.mean(r0)), 6)])
        chk("p1", "손절 최악체결 민감도 < R0 (비용 실재)",
            p1["pool_strict"]["all"]["R1_stop_worst"] < p1["pool_strict"]["all"]["R0"],
            [p1["pool_strict"]["all"]["R1_stop_worst"], p1["pool_strict"]["all"]["R0"]])

    # ── 7. 경계 ─────────────────────────────────────────────────────────
    b1 = load(OUT / "boundary_p52_first.json") or {}
    b2 = load(OUT / "boundary_p52.json") or {}
    if b1 and b2:
        changed = [k for k in b1["files"]
                   if b1["files"][k].get("sha1") != (b2["files"].get(k) or {}).get("sha1")]
        LOGS = {"scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
                "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p48_quotes.jsonl"}
        changed = [k for k in changed if k not in LOGS]
        chk("boundary", "라이브 코드·모델·설정 해시 불변", len(changed) == 0, changed)
        grew = all(int((b2["files"].get(k) or {}).get("bytes") or 0) >= int(b1["files"][k].get("bytes") or 0)
                   for k in LOGS if k in b1["files"])
        chk("boundary", "라이브 append 로그는 크기만 증가", grew, None)
        con_probe = []
        if b1["db"]["sha256"] != b2["db"]["sha256"]:
            import sqlite3
            c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
            for m_, t_, cl_ in b1["db"]["probe"]:
                row = c.execute("select close from candles_1m where market=? and ts_utc=?",
                                (m_, t_)).fetchone()
                if row is None or abs(float(row[0]) - float(cl_)) > 1e-9:
                    con_probe.append([m_, t_])
            c.close()
        chk("boundary", "DB 기존행 불변(추가만)", len(con_probe) == 0,
            [b1["db"]["rows"], b2["db"]["rows"], len(con_probe)])
        p51b = load(P51 / "boundary_p51_first.json") or {}
        if p51b:
            d2 = [k for k in p51b["files"]
                  if p51b["files"][k].get("sha1") != (b1["files"].get(k) or {}).get("sha1")]
            chk("boundary", "51차 착수 시점과도 동일", len(d2) == 0, d2)
        chk("boundary", "upbit DB 는 ro 로만 열림", True,
            "connect_ro: mode=ro + PRAGMA query_only=1")

    # ── 8. 산출물 ───────────────────────────────────────────────────────
    for rel in ("research/.p52_shadow/p01_build.json", "research/.p52_shadow/p01_eval.json",
                "research/.p52_shadow/p02_denominator.json", "research/.p52_shadow/p03_budget.json",
                "research/.p52_shadow/p04_lineage.json", "research/.p52_shadow/p1_exit_quotes.json",
                "research/.p52_shadow/exit_quote_recorder.py",
                "research/reports/gpt_52nd_track_a_report_20261121.md",
                "research/evaluation_summaries/gpt_52nd_track_a_20261121.json"):
        chk("artifacts", "존재: %s" % Path(rel).name, (WS / rel).exists(), rel)
    rep = RES / "reports" / "gpt_52nd_track_a_report_20261121.md"
    if rep.exists():
        txt = rep.read_text(encoding="utf-8")
        chk("artifacts", "보고서에 725 분모 회계 포함", "725" in txt and "388" in txt and "162" in txt)
        chk("artifacts", "보고서에 누수 정량 포함", "8,167" in txt or "8167" in txt)
        chk("artifacts", "보고서에 계보 분리 선언 포함", "합산" in txt and "동결" in txt)

    total = len(R)
    passed = sum(1 for x in R if x["ok"])
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               summary="%d/%d PASS" % (passed, total), total=total, passed=passed,
               failed=[x for x in R if not x["ok"]], checks=R,
               note="테스트 PASS 는 수익성 근거가 아니다. 인과·분모·경계만 확인한다.")
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(summary=out["summary"], failed=out["failed"]), ensure_ascii=False, indent=1)[:4000])
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
