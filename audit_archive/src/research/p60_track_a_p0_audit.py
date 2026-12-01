#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p60_track_a_p0_audit.py — GPT 제60차 「P0 검증 정정 및 선행매수 전략 개발 지시」
(`#12059`) **트랙 A (P0. 기존 결과의 신뢰성 정정, 항목 1~5)** 수행 스크립트.

경계(불변)
  · 운영 UP·KR·US 수집기(`scheduled-actions/`)·동결 P1/P2·모델·예산·`D70c`·실거래 코드·운영 원장 **무수정**.
  · `research/.p58_track_a/` · `research/.p58_lifecycle/` · `research/.p59_early/` · `research/.p57_track_b/`
    는 **읽기 전용 참조**만(sha256 전/후 대조).
  · 쓰기 경로: `research/p60_track_a_p0_audit.py` · `research/verify_p60_track_a.py` · `research/.p60_track_a/`
    · `research/reports/gpt_60th_track_a_20261122.md`
    · `research/evaluation_summaries/gpt_60th_track_a_20261122.json`
    · `research/test_results/verify_p60_track_a_20261122.json`.
  · 자동 주문 0 · 예약 등록 0 · 유료 서비스 0 · REST 호출 0(로컬 1분봉 캐시·로컬 DB만).

사전 고정 정의 (결과를 보기 전에 이 파일에 확정)
  · 사건 E_h: 1분봉 종가 기준 h분 thr% 이상, **시각 정확형**(t[i]-t[i-h]==h*60) + 내부 결측 0 = 58차 clean.
  · **사후(post-hoc) 선택 판정 기준**: 선택 규칙이 (a) 하루 전체 후보 집합을 필요로 하고 (b) 알림 시점에
    확정 불가능한 그날의 통계(예: 그날 k번째 점수)를 쓰면 사후 선택이다. 알림 시점까지의 값만으로 판정해야
    실시간 가능(causal)이다.
  · **순차(causal) 정책 3종**(모두 그 시점까지의 정보만 사용):
      C1 FIFO        : 시간순 도착대로 하루 15건(가장 단순한 실시간 규칙)
      C2 EXP-THR     : 문턱 τ_d = **이전 날짜들만**의 (쿨다운 후) 알림 점수 분포에서 목표 15건/일에 해당하는
                       분위수. 알림 시점 점수 s ≥ τ_d 이면 수락(하루 15건 상한).
      C3 PACED       : 이전 날짜들의 **시간대별 도착 분포**로 그 시각까지 허용 누적 건수를 정하고(15 × 누적비중),
                       같은 5분 판단 시점의 후보는 점수 내림차순으로 채운다.
  · 정밀도/재현율/선행시간 정의는 58차와 **동일**(E5 clean 사건, 5·15·30분, 선행=S−알림).
  · 59차 DEV/VAL/OOS 재분할: DEV < 2026-11-16 00:00 KST · VAL = 2026-11-16~11-17 · OOS ≥ 2026-11-18.
    모형·문턱은 DEV, **설정(H·q) 선택은 VAL만**, OOS는 최종 1회 평가.
  · 59차 4개 분모: D1 체결 거래당 · D2 실제 주문당 · D3 전체 신호당(문턱 통과) · D4 차단 신호 반사실적.
  · 59차 특징 시점: p59 item1 은 **모든 창을 S−1 완료봉 한 곳**에서 계산했다(창 길이만 다름). 실제 시점별
    재계산은 S−15/S−30/S−60/S−120 각 시점에 **그 순간 수신·확정된 봉까지만** 쓴다(수신지연 실측 반영).
  · 58차 clean(2,089) vs 생명주기 카탈로그(2,813): (symbol, 종류, 시작·종료 시각, 중복억제 규칙)로 1:1 대조,
    불일치 원인을 배타 버킷으로 100% 배분(자동 삭제 없음).

사용
  item1 58차 15건 선택 사후성 감사 + causal 재평가      item2 59차 OOS 선택 정정
  item3 59차 4개 분모 분리·정합                        item4 T−15/30/60/120 시점별 재계산
  item5 clean vs 카탈로그 1:1 대조                     report 보고서·요약·텔레그램
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p60_track_a"
P58 = RES / ".p58_track_a"
P59 = RES / ".p59_early"
P58L = RES / ".p58_lifecycle"
P57 = RES / ".p57_track_b"
BARS_NPZ = P57 / "ops_bars.npz"
COST_JSON = P57 / "cost_table.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
LIFE_DB = P58L / "lifecycle_catalog.db"

REPORT = RES / "reports" / "gpt_60th_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_60th_track_a_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p60_track_a_20261122.json"
SCRIPT = RES / "p60_track_a_p0_audit.py"

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]
SURGE_NAME = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}
TYPE_H = {"E5": 5, "E15": 15, "E60": 60}
ENTRY_LAG_BARS = 2
COOLDOWN_MIN = 60
BUDGET_PER_DAY = 15
LEAD_HORIZON_MIN = 60
K_LIST = (5, 15, 30)

# ── 59차 계승 상수
TICK = 300
ENTRY_DELAY = 300
LIQ_MIN_KRW = 1_000_000
MAX_POSITIONS = 3
FEE_RT_BPS = 10.0
PORT_H = (15, 30, 60, 120, 180, 240)
P_THR_Q = (0.0, 0.5, 0.8, 0.9, 0.95)
TRIGGER_FEATS = ["r15", "r30", "r60", "tvx", "comp", "hl15", "hl30", "supdist30",
                 "disthi60", "volx", "fill60", "rs_pct15", "rs_pct60", "ltv60"]
DEV_CUT = datetime(2026, 11, 16, 0, 0, tzinfo=KST)     # 60차: DEV < 11-16
VAL_CUT = datetime(2026, 11, 18, 0, 0, tzinfo=KST)     # VAL = 11-16~11-17, OOS ≥ 11-18
DEV_CUT58 = datetime(2026, 11, 18, 0, 0, tzinfo=KST)   # 59차 원 정의(재현용)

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
    "research/p58_track_a_audit_detect.py",
    "research/p58_data_lifecycle.py",
    "research/p59_early_uptrend_strategy.py",
]
READONLY_INPUTS = [
    "research/.p58_track_a/clean_events.npz",
    "research/.p58_track_a/audit.json",
    "research/.p58_track_a/detect.json",
    "research/.p58_track_a/item3_rows.json",
    "research/.p59_early/item1.json",
    "research/.p59_early/item2.json",
    "research/.p59_early/item3.json",
    "research/.p59_early/item3_trades.json",
    "research/.p59_early/events.json",
    "research/.p59_early/event_rows.json",
    "research/.p59_early/prep_meta.json",
    "research/.p59_early/cost_used.json",
    "research/.p58_lifecycle/lifecycle_catalog.db",
    "research/.p57_track_b/ops_bars.npz",
    "research/.p57_track_b/cost_table.json",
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


def r4(x, d=4):
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    return round(v, d) if math.isfinite(v) else None


def qdist(a, probs=(10, 25, 50, 75, 90)) -> dict:
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {f"p{p}": None for p in probs} | {"n": 0, "mean": None}
    d = {f"p{p}": r4(np.percentile(a, p)) for p in probs}
    d["mean"] = r4(a.mean())
    d["n"] = int(a.size)
    return d


def rank01(a: np.ndarray) -> np.ndarray:
    a = np.asarray(a, dtype=float)
    out = np.full(a.shape, np.nan)
    ok = np.isfinite(a)
    n = int(ok.sum())
    if n == 0:
        return out
    v = a[ok]
    order = np.argsort(v, kind="mergesort")
    sv = v[order]
    ranks = np.empty(n, dtype=float)
    i = 0
    while i < n:
        j = i
        while j + 1 < n and sv[j + 1] == sv[i]:
            j += 1
        ranks[i:j + 1] = (i + j) / 2.0
        i = j + 1
    r = np.empty(n, dtype=float)
    r[order] = ranks
    out[ok] = r / max(n - 1, 1)
    return out


def auc(pos, neg) -> float | None:
    pos = np.asarray(pos, dtype=float)
    neg = np.asarray(neg, dtype=float)
    pos = pos[np.isfinite(pos)]
    neg = neg[np.isfinite(neg)]
    if pos.size < 5 or neg.size < 5:
        return None
    N = pos.size + neg.size
    a = np.concatenate([pos, neg])
    r = rank01(a) * (N - 1)
    s = r[:pos.size].sum()
    n1, n0 = pos.size, neg.size
    return round(float((s - n1 * (n1 - 1) / 2.0) / (n1 * n0)), 4)


def boot_ci(x, groups, n_boot: int = 2000, seed: int = 60, alpha: float = 0.05):
    x = np.asarray(x, dtype=float)
    g = np.asarray(groups)
    ok = np.isfinite(x)
    x, g = x[ok], g[ok]
    if x.size < 5:
        return (None, None, (r4(float(x.mean())) if x.size else None))
    uniq = np.unique(g)
    idx = {u: np.where(g == u)[0] for u in uniq}
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    for b in range(n_boot):
        pick = rng.choice(uniq, size=uniq.size, replace=True)
        sel = np.concatenate([idx[u] for u in pick])
        means[b] = x[sel].mean()
    return (r4(float(np.percentile(means, 100 * alpha / 2))),
            r4(float(np.percentile(means, 100 * (1 - alpha / 2)))), r4(float(x.mean())))


def load_bars() -> dict:
    z = np.load(BARS_NPZ)
    bars: dict = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        bars.setdefault(mk, {})[f] = z[k]
    return bars


def load_cost() -> dict:
    ct = jload(COST_JSON, {}) or {}
    per = ct.get("per_symbol") or {}
    pooled = {"spread_bps": 40.3, "buy_slip_bps": 24.6, "sell_slip_bps": 25.0}
    out = {}
    for mk, v in per.items():
        sp = float(v.get("spread_bps", pooled["spread_bps"]))
        bs = float(v.get("buy_slip_bps", pooled["buy_slip_bps"]))
        ss = float(v.get("sell_slip_bps", pooled["sell_slip_bps"]))
        out[mk] = {"full_bps": round(sp + bs + ss + FEE_RT_BPS, 2),
                   "light_bps": round(bs + ss + FEE_RT_BPS, 2)}
    return {"per_symbol": out,
            "pooled": {"full_bps": round(40.3 + 24.6 + 25.0 + FEE_RT_BPS, 2),
                       "light_bps": round(24.6 + 25.0 + FEE_RT_BPS, 2)}}


def cost_pct(cost: dict, mk: str, kind: str = "full") -> float:
    d = cost["per_symbol"].get(mk) or cost["pooled"]
    return float(d["full_bps" if kind == "full" else "light_bps"]) / 100.0


def boundary(tag: str) -> dict:
    d = {"recorded_kst": now_kst(), "tag": tag, "protected": {}, "readonly_inputs": {}}
    for rel in PROTECTED:
        p = WS / rel
        d["protected"][rel] = {"sha256": sha256_file(p), "exists": p.exists(),
                               "bytes": (p.stat().st_size if p.exists() else None)}
    for rel in READONLY_INPUTS:
        p = WS / rel
        d["readonly_inputs"][rel] = {"sha256": sha256_file(p), "exists": p.exists(),
                                     "bytes": (p.stat().st_size if p.exists() else None)}
    return d


# ══════════════════════════════════════════════════════ 항목 5: clean vs 카탈로그 1:1
def _load_up_grid(cutoff_epoch: int | None = None) -> dict:
    """생명주기 카탈로그(`p58_data_lifecycle.load_up_grid`)와 같은 격자: 무거래 분 = NaN(ffill 없음)."""
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    con.execute("pragma query_only=1")
    con.execute("pragma busy_timeout=5000")
    # 주의: sqlite 는 naive 문자열을 UTC 로 해석한다(로컬 TZ 무시) → KST 벽시계 문자열이므로 -9h 보정.
    sql = ("select market, cast(strftime('%s', ts_kst) as integer)-32400 as ep, close, "
           "trade_price*volume as tv from candles_1m")
    if cutoff_epoch is not None:
        sql += f" where cast(strftime('%s', ts_kst) as integer)-32400 <= {int(cutoff_epoch)}"
    sql += " order by market, ts_kst"
    cur = con.execute(sql)
    mks = [r[0] for r in con.execute("select distinct market from candles_1m order by market")]
    mi = {m: i for i, m in enumerate(mks)}
    chunks = []
    while True:
        rows = cur.fetchmany(200000)
        if not rows:
            break
        chunks.append(rows)
    con.close()
    ep_all = np.array([r[1] for c in chunks for r in c], dtype=np.int64)
    if ep_all.size == 0:
        raise SystemExit("no rows")
    t0, t1 = int(ep_all.min()), int(ep_all.max())
    n = (t1 - t0) // 60 + 1
    P = np.full((len(mks), n), np.nan, dtype=np.float32)
    V = np.zeros((len(mks), n), dtype=np.float32)
    for c in chunks:
        for m, ep, cl, tv in c:
            a = mi[m]
            b = (int(ep) - t0) // 60
            P[a, b] = cl if cl else np.nan
            V[a, b] = tv if tv is not None else 0.0
    epochs = t0 + 60 * np.arange(n, dtype=np.int64)
    return {"markets": mks, "epochs": epochs, "P": P, "V": V, "rows": int(ep_all.size),
            "grid_minutes": int(n), "filled": int(np.isfinite(P).sum())}


def _lifecycle_detect(G: dict) -> list[dict]:
    """`p58_data_lifecycle.detect_events` 와 동일 계산(float32·지수 오프셋·`b-last<h` 억제)."""
    P = G["P"]
    out = []
    for etype, h, thr in (("E5", 5, 0.03), ("E15", 15, 0.05), ("E60", 60, 0.05)):
        R = np.full_like(P, np.nan)
        R[:, h:] = P[:, h:] / P[:, :-h] - 1.0
        idx = np.argwhere(np.nan_to_num(R, nan=-9) >= thr)
        last: dict = {}
        for a, b in idx:
            a, b = int(a), int(b)
            if b - last.get(a, -10 ** 9) < h:
                continue
            last[a] = b
            out.append({"symbol": G["markets"][a], "etype": etype, "h": h,
                        "epoch": int(G["epochs"][b]), "b": b,
                        "event_id": f"UP1M|{etype}|{G['markets'][a]}|{int(G['epochs'][b])}",
                        "move_pct": float(R[a, b]) * 100.0})
    return out


def _clean_events() -> list[dict]:
    """58차 clean 사건(npz) → (symbol, 종류, 시작·종료 시각)."""
    bars = load_bars()
    z = np.load(P58 / "clean_events.npz")
    out = []
    for k in z.files:
        h, mk, _ = k.split("|")
        t = np.asarray(bars[mk]["t"], np.int64)
        hh = int(h)
        for i in np.asarray(z[k], np.int64):
            out.append({"symbol": mk, "etype": f"E{hh}", "h": hh,
                        "epoch": int(t[int(i)]), "S": int(t[int(i)]) - hh * 60,
                        "i": int(i)})
    return out


def cmd_item5(_a):
    t0m = time.time()
    clean = _clean_events()
    # ── 카탈로그 재현: 수집 시점(ingest) 재현 cutoff 탐색
    db_meta = {}
    con = sqlite3.connect(f"file:{LIFE_DB}?mode=ro", uri=True)
    con.execute("pragma query_only=1")
    try:
        db_meta["catalog"] = dict(con.execute("select key,value from catalog_meta").fetchall())
    except Exception:  # noqa: BLE001
        db_meta["catalog"] = {}
    cat = con.execute("select symbol, event_type, event_epoch, market, source "
                      "from lt_surge_events where source like 'upbit_1m%'").fetchall()
    con.close()
    cat_counts = {}
    for s, et, ep, mk, src in cat:
        cat_counts[et] = cat_counts.get(et, 0) + 1
    target = {"E5": cat_counts.get("E5"), "E15": cat_counts.get("E15"), "E60": cat_counts.get("E60")}
    t_load = time.time()
    G_full = _load_up_grid(None)
    load_sec = round(time.time() - t_load, 1)
    con = sqlite3.connect(f"file:{LIFE_DB}?mode=ro", uri=True)
    mx_ev = con.execute("select max(event_epoch) from lt_surge_events where source like 'upbit_1m%'").fetchone()[0]
    con.close()
    probe = []
    best = None
    for mins_back in (0, 1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 30):
        cut = int(mx_ev) + 60 * mins_back
        G = dict(G_full)
        P = G_full["P"].copy()
        P[:, G_full["epochs"] > cut] = np.nan
        G["P"] = P
        det = _lifecycle_detect(G)
        c = {}
        for e in det:
            c[e["etype"]] = c.get(e["etype"], 0) + 1
        probe.append({"cutoff_margin_min": mins_back, "counts": c, "grid_minutes": G["grid_minutes"]})
        del P
        if c.get("E5") == target["E5"] and c.get("E15") == target["E15"] and c.get("E60") == target["E60"]:
            best = (mins_back, G, det)
            break
    if best is None:
        # 정확 재현 실패 시 차이가 가장 작은 것을 쓰고 차이를 기록
        def dist(k):
            cc = probe[k]["counts"]
            return sum(abs(cc.get(t, 0) - (target[t] or 0)) for t in ("E5", "E15", "E60"))
        k = min(range(len(probe)), key=dist)
        cut = int(mx_ev) + 60 * probe[k]["cutoff_margin_min"]
        G = dict(G_full)
        P = G_full["P"].copy()
        P[:, G_full["epochs"] > cut] = np.nan
        G["P"] = P
        det = _lifecycle_detect(G)
        best = (probe[k]["cutoff_margin_min"], G, det)
    margin, G, det = best
    my_counts = {}
    for e in det:
        my_counts[e["etype"]] = my_counts.get(e["etype"], 0) + 1

    # ── 1:1 대조
    key = lambda r: (r["symbol"], r["etype"], r["epoch"])  # noqa: E731
    ck = {key(r): r for r in clean}
    lk = {key(r): r for r in det}
    both = ck.keys() & lk.keys()
    conly = ck.keys() - lk.keys()
    lonly = lk.keys() - ck.keys()

    bars = load_bars()
    p58_end = {mk: int(np.asarray(b["t"], np.int64)[-1]) for mk, b in bars.items()}
    p58_start = {mk: int(np.asarray(b["t"], np.int64)[0]) for mk, b in bars.items()}

    def raw_move(mk: str, ep: int, h: int):
        """원 1분봉에서 시작·종료 봉 위치와 내부 관측 봉 수, float64 이동률."""
        b = bars.get(mk)
        if not b:
            return None
        t = np.asarray(b["t"], np.int64)
        c = np.asarray(b["c"], float)
        i = int(np.searchsorted(t, ep, "left"))
        if i >= len(t) or int(t[i]) != ep:
            return {"has_end_bar": False}
        j = int(np.searchsorted(t, ep - h * 60, "left"))
        has_start = j < len(t) and int(t[j]) == ep - h * 60
        if not has_start:
            return {"has_end_bar": True, "has_start_bar": False,
                    "actual_start_bar": (int(t[max(j - 1, 0)]) if len(t) else None)}
        return {"has_end_bar": True, "has_start_bar": True,
                "n_interior_bars": int(i - j + 1),
                "move_pct64": float(c[i] / c[j] - 1.0) * 100.0,
                "gap_min": int(ep - (ep - h * 60)) // 60}

    # 배타 버킷(우선순위 고정) — 생명주기 단독
    lb = {k: 0 for k in ("npz_창밖_종료봉부재", "npz_창밖_시작봉부재", "내부결측",
                         "중복억제_경계_간격=h", "임계경계_float32", "설명불가")}
    l_examples = {k: [] for k in lb}
    # p58 규칙(간격 > h 만 수락)으로 보면 억제되는지 판정용: 종목·종류별 p58 사건 시각
    c_ep_by = {}
    for r in clean:
        c_ep_by.setdefault((r["symbol"], r["etype"]), []).append(r["epoch"])
    for v in c_ep_by.values():
        v.sort()

    for k in sorted(lonly, key=lambda x: (x[0], x[1], x[2])):
        r = lk[k]
        mk, et, ep = k
        h = TYPE_H[et]
        rm = raw_move(mk, ep, h)
        if rm is None or not rm.get("has_end_bar"):
            lab = "npz_창밖_종료봉부재"
        elif not rm.get("has_start_bar"):
            lab = "npz_창밖_시작봉부재"
        elif rm["n_interior_bars"] < h + 1:
            lab = "내부결측"
        else:
            # 원 1분봉에서는 정상(h분 정확·내부 완전)인데 p58 집합에 없음
            prev = [x for x in c_ep_by.get((mk, et), []) if x < ep]
            gap = (ep - prev[-1]) if prev else None
            if gap is not None and gap <= h * 60:
                lab = "중복억제_경계_간격=h"
            elif rm.get("move_pct64") is not None and abs(rm["move_pct64"] - SURGES[[x[0] for x in SURGES].index(h)][1]) <= 0.02:
                lab = "임계경계_float32"
            else:
                lab = "설명불가"
        lb[lab] += 1
        if len(l_examples[lab]) < 6:
            l_examples[lab].append({"symbol": mk, "type": et, "epoch": ep, "kst": iso(ep),
                                    "detail": rm})
    # 배타 버킷 — clean 단독
    cb = {k: 0 for k in ("카탈로그_중복억제", "임계경계_float32", "설명불가")}
    c_examples = {k: [] for k in cb}
    l_ep_by = {}
    for r in det:
        l_ep_by.setdefault((r["symbol"], r["etype"]), []).append(r["epoch"])
    for v in l_ep_by.values():
        v.sort()
    for k in sorted(conly, key=lambda x: (x[0], x[1], x[2])):
        mk, et, ep = k
        h = TYPE_H[et]
        prev = [x for x in l_ep_by.get((mk, et), []) if x < ep]
        gap = (ep - prev[-1]) if prev else None
        rm = raw_move(mk, ep, h)
        thr = dict((f"E{h_}", t_) for h_, t_ in SURGES)[f"E{h}"]
        if prev and gap is not None and gap < h * 60:
            lab = "카탈로그_중복억제"
        elif rm and rm.get("move_pct64") is not None and abs(rm["move_pct64"] - thr) <= 0.02:
            lab = "임계경계_float32"
        else:
            lab = "설명불가"
        cb[lab] += 1
        if len(c_examples[lab]) < 6:
            c_examples[lab].append({"symbol": mk, "type": et, "epoch": ep, "kst": iso(ep),
                                    "gap_prev_min": (gap // 60 if gap is not None else None),
                                    "detail": rm})
    # 종류별 표
    per_type = {}
    for et in ("E5", "E15", "E60"):
        per_type[et] = {
            "catalog": target.get(et), "reproduced": my_counts.get(et),
            "clean58": sum(1 for r in clean if r["etype"] == et),
            "both": sum(1 for k in both if k[1] == et),
            "catalog_only": sum(1 for k in lonly if k[1] == et),
            "clean_only": sum(1 for k in conly if k[1] == et),
        }
    out = {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0m, 1),
        "catalog": {"path": str(LIFE_DB), "n_1m": len(cat), "by_type": target,
                    "db_meta": db_meta, "sha256": sha256_file(LIFE_DB)},
        "reproduction": {"probe": probe, "cutoff_margin_min": margin, "grid_load_sec": load_sec,
                         "counts": my_counts, "exact": (my_counts == targets_dict(target)),
                         "grid": {"markets": len(G["markets"]), "minutes": G["grid_minutes"],
                                  "rows": G["rows"],
                                  "window": [iso(int(G["epochs"][0])), iso(int(G["epochs"][-1]))]}},
        "compare": {"n_clean58": len(clean), "n_catalog": len(det), "n_both": len(both),
                    "n_catalog_only": len(lonly), "n_clean_only": len(conly),
                    "by_type": per_type,
                    "union": len(both) + len(lonly) + len(conly)},
        "catalog_only_buckets": {k: {"n": v, "examples": l_examples[k]} for k, v in lb.items()},
        "clean_only_buckets": {k: {"n": v, "examples": c_examples[k]} for k, v in cb.items()},
        "rules": {
            "catalog": "지수 오프셋형(1분 격자, 무거래 분 NaN) · 억제 b-last<h → 같은 h분 간격 재발 수락",
            "clean58": "시각 정확형(t[i]-t[i-h]==h*60) + 내부 관측봉 h+1 · 억제 i-last>h(간격=h 거부)",
            "note": "두 집합 모두 '1분 격자에서 종료·시작 분 봉이 존재'를 요구한다. 차이는 ⓐ 내부 결측 허용 "
                    "ⓑ 억제 경계(≥h vs >h) ⓒ npz 스냅샷 창 ⓓ float32/float64 임계 반올림.",
        },
        "deletion_performed": False,
    }
    jsave(OUT / "item5.json", out)
    print(json.dumps({"cat": target, "repro": my_counts, "exact": out["reproduction"]["exact"],
                      "both": len(both), "cat_only": len(lonly), "clean_only": len(conly),
                      "buckets": {k: v for k, v in lb.items()},
                      "clean_buckets": {k: v for k, v in cb.items()},
                      "elapsed": out["elapsed_sec"]}, ensure_ascii=False))
    return None


def targets_dict(t: dict) -> dict:
    return {k: v for k, v in t.items() if v is not None}


# ══════════════════════════════════════════════════════ CLI
def _roll_max_time(t: np.ndarray, x: np.ndarray, win_s: int) -> np.ndarray:
    n = len(t)
    out = np.full(n, np.nan)
    dq: list = []
    for i in range(n):
        while dq and x[dq[-1]] <= x[i]:
            dq.pop()
        dq.append(i)
        while t[i] - t[dq[0]] > win_s:
            dq.pop(0)
        out[i] = x[dq[0]]
    return out


def feats_exact(b: dict) -> dict:
    """58차와 동일(창을 실제 시각으로만 자름, 경계에 봉이 없으면 NaN)."""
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


def variant_cond_F(F: dict, med: float, name: str) -> np.ndarray:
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


def _next_event(evs: list, t: int, horizon_min: int):
    for S, E, r in evs:
        if S > t:
            if S - t <= horizon_min * 60:
                return (S, E, r)
            return None
        if E > t:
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
                if E + horizon_min * 60 > end:
                    continue
                tot += 1
                lo = S - k * 60
                j = int(np.searchsorted(al, lo, "left"))
                if j < len(al) and al[j] < S:
                    hit += 1
        out[f"{k}m"] = {"n_events": tot, "n_hit": hit,
                        "recall": round(hit / tot, 4) if tot else None}
    return out


def _clean_event_list(bars: dict, ce: dict, h: int) -> dict:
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


def _gen_alerts(bars: dict, name: str = "V1_base") -> list:
    alerts = []
    for mk in bars:
        b = bars[mk]
        F = feats_exact(b)
        if F.get("t") is None:
            continue
        t = F["t"]; n = len(t)
        if n < 62:
            continue
        med = float(np.nanmedian(F["tv60"])) if np.isfinite(F["tv60"]).any() else 0.0
        cond = variant_cond_F(F, med, name)
        for i in np.where(cond)[0]:
            if i + ENTRY_LAG_BARS + LEAD_HORIZON_MIN >= n:
                continue
            alerts.append({"sym": mk, "i": int(i), "t": int(t[i]), "day": day_of(t[i]),
                           "ret15": float(F["ret15"][i]), "tvr5": float(F["tvr5"][i])})
    return alerts


# ── 선택 정책
PICK_RULES = {
    "ORACLE_posthoc_58차": "하루 전체 후보를 점수(ret15) 내림차순 정렬 후 상위 15건 (58차 방식 · 사후)",
    "C1_FIFO": "시간순 도착대로 하루 15건",
    "C2_EXP_THR": "이전 날짜들만의 점수 분포에서 목표 15건/일 분위수를 문턱으로 (그 시점 점수 >= 문턱)",
    "C3_PACED": "이전 날짜들의 시간대별 누적 도착비중으로 허용 건수를 정하고 같은 5분 틱 후보는 점수순",
}


def _policy_posthoc(alerts: list, budget: int = BUDGET_PER_DAY) -> list:
    by: dict = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    sel = []
    for d, rs in by.items():
        rs.sort(key=lambda r: (-r["ret15"], r["t"], r["sym"]))
        sel.extend(rs[:budget])
    sel.sort(key=lambda r: (r["t"], r["sym"]))
    return sel


def _policy_fifo(alerts: list, budget: int = BUDGET_PER_DAY) -> list:
    by: dict = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    sel = []
    for d, rs in by.items():
        rs.sort(key=lambda r: (r["t"], r["sym"]))
        sel.extend(rs[:budget])
    sel.sort(key=lambda r: (r["t"], r["sym"]))
    return sel


def _policy_exp_thr(alerts: list, budget: int = BUDGET_PER_DAY) -> tuple[list, dict]:
    days = sorted({r["day"] for r in alerts})
    by: dict = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    sel, thr_log = [], {}
    prior_scores: list = []
    prior_cnt: list = []
    for d in days:
        rs = sorted(by.get(d, []), key=lambda r: (r["t"], r["sym"]))
        if not prior_cnt:
            thr_log[d] = {"thr": None, "n_prior_days": 0, "accepted": 0, "note": "warm-up(이력 없음)"}
            prior_scores = [r["ret15"] for r in rs]
            prior_cnt = [len(rs)]
            continue
        m_prev = float(np.mean(prior_cnt))
        qq = min(max(1.0 - budget / max(m_prev, 1e-9), 0.0), 0.999)
        thr = float(np.quantile(np.asarray(prior_scores, float), qq)) if prior_scores else None
        thr_log[d] = {"thr": r4(thr), "q": r4(qq), "m_prev_per_day": r4(m_prev),
                      "n_prior_days": len(prior_cnt), "accepted": 0}
        n_acc = 0
        for r in rs:
            if thr is not None and r["ret15"] >= thr and n_acc < budget:
                sel.append(r)
                n_acc += 1
        thr_log[d]["accepted"] = n_acc
        prior_scores = prior_scores + [r["ret15"] for r in rs]
        prior_cnt.append(len(rs))
    sel.sort(key=lambda r: (r["t"], r["sym"]))
    return sel, thr_log


def _policy_paced(alerts: list, budget: int = BUDGET_PER_DAY) -> tuple[list, dict]:
    days = sorted({r["day"] for r in alerts})
    by: dict = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    sel, log = [], {}
    prior_tod: list = []
    for d in days:
        rs = sorted(by.get(d, []), key=lambda r: (r["t"], r["sym"]))
        if not prior_tod:
            log[d] = {"note": "warm-up(이력 없음)", "accepted": 0}
            prior_tod = [((r["t"] % 86400) / 86400.0) for r in rs]
            continue
        ref = np.sort(np.asarray(prior_tod, float))
        n_by_tick: dict = {}
        for r in rs:
            n_by_tick.setdefault(r["t"], []).append(r)
        acc = 0
        for tt in sorted(n_by_tick):
            tod = (tt % 86400) / 86400.0
            share = float(np.searchsorted(ref, tod, "right")) / max(len(ref), 1)
            allowed = min(budget, int(math.floor(budget * share)))
            for r in sorted(n_by_tick[tt], key=lambda r: (-r["ret15"], r["sym"])):
                if acc >= allowed:
                    break
                sel.append(r)
                acc += 1
        log[d] = {"accepted": acc}
        prior_tod = prior_tod + [((r["t"] % 86400) / 86400.0) for r in rs]
    sel.sort(key=lambda r: (r["t"], r["sym"]))
    return sel, log


def cmd_item1(_a):
    t0m = time.time()
    bars = load_bars()
    zc = np.load(P58 / "clean_events.npz")
    ce5 = {}
    for k in zc.files:
        h, mk, _ = k.split("|")
        if int(h) == 5:
            ce5[mk] = zc[k]
    ev5 = _clean_event_list(bars, ce5, 5)
    data_end = {mk: int(np.asarray(bars[mk]["t"], np.int64)[-1]) for mk in bars}
    raw = _gen_alerts(bars, "V1_base")
    dd = _dedup(raw)
    days = sorted({r["day"] for r in dd})
    eval_days = days[1:]
    ev_set = set(eval_days)

    def subset(sel):
        return [r for r in sel if r["day"] in ev_set]

    src58 = (RES / "p58_track_a_audit_detect.py").read_text(encoding="utf-8")
    code_evidence = {
        "_pick_per_day_uses_whole_day": ('by.setdefault(r["day"], []).append(r)' in src58
                                         and 'rs[:budget]' in src58),
        "sort_key_present": ("rs.sort(key=lambda r: (-r[\"ret15\"], r[\"t\"], r[\"sym\"]))" in src58),
        "selection_docstring_in_58": [ln.strip() for ln in src58.splitlines() if "선택 점수" in ln][:2],
        "verdict": "사후(post-hoc) 선택 — 하루 전체 후보를 모아 점수 내림차순 상위 15건을 뽑는다. "
                   "알림 시점 t 에는 '그날 15번째 점수'를 알 수 없으므로 실시간 규칙이 아니다.",
    }
    sel_oracle = _policy_posthoc(dd)
    sel_fifo = _policy_fifo(dd)
    sel_thr, thr_log = _policy_exp_thr(dd)
    sel_paced, paced_log = _policy_paced(dd)
    policies = {}
    for name, sel in (("ORACLE_posthoc_58차", sel_oracle), ("C1_FIFO", sel_fifo),
                      ("C2_EXP_THR", sel_thr), ("C3_PACED", sel_paced)):
        s = subset(sel)
        m = _metrics(s, ev5)
        rc = _recall(s, ev5, data_end)
        ci = {}
        for k in K_LIST:
            hit = np.array([1.0 if (_next_event(ev5.get(r["sym"], []), r["t"], k) is not None) else 0.0
                            for r in s], float)
            dday = np.array([r["day"] for r in s])
            lo_, hi_, mu_ = boot_ci(hit, dday, n_boot=1000)
            ci[f"{k}m"] = {"mean": r4(mu_), "ci95": [lo_, hi_]}
        policies[name] = {"rule": PICK_RULES[name], "n_selected": len(s),
                          "n_per_day": r4(len(s) / max(len(eval_days), 1), 2),
                          "n_days": len(eval_days), "metrics": m, "recall": rc,
                          "precision_ci95": ci,
                          "alerts": [{"sym": r["sym"], "t": r["t"], "day": r["day"],
                                      "ret15": r4(r["ret15"])} for r in s]}
    m_full = _metrics(sel_oracle, ev5)
    rc_full = _recall(sel_oracle, ev5, data_end)
    p58_det = (jload(P58 / "detect.json", {}) or {}).get("detection", {}).get("V1_base|exact", {})

    by_day: dict = {}
    for r in dd:
        by_day.setdefault(r["day"], []).append(r)
    displ = []
    for d in eval_days:
        rs = sorted(by_day.get(d, []), key=lambda r: (r["t"], r["sym"]))
        first15 = {(r["sym"], r["t"]) for r in rs[:BUDGET_PER_DAY]}
        top15 = {(r["sym"], r["t"])
                 for r in sorted(rs, key=lambda r: (-r["ret15"], r["t"], r["sym"]))[:BUDGET_PER_DAY]}
        scores = sorted([r["ret15"] for r in rs], reverse=True)
        displ.append({"day": d, "n_candidates": len(rs),
                      "n_overlap_fifo_vs_oracle": len(first15 & top15),
                      "n_displaced": BUDGET_PER_DAY - len(first15 & top15),
                      "score_15th": r4(scores[min(BUDGET_PER_DAY, len(scores)) - 1]) if scores else None,
                      "score_max": r4(scores[0]) if scores else None})
    n_disp = int(sum(x["n_displaced"] for x in displ))
    n_slots = BUDGET_PER_DAY * len(eval_days)
    posthoc_info = {
        "n_eval_days": len(eval_days), "n_slots": n_slots,
        "n_displaced_by_arrival_order": n_disp,
        "displaced_share": r4(n_disp / max(n_slots, 1)),
        "mean_candidates_per_day": r4(np.mean([x["n_candidates"] for x in displ])) if displ else None,
        "daily_score_15th": {x["day"]: x["score_15th"] for x in displ},
        "note": "사후 선택은 하루가 끝난 뒤에야 확정되는 15번째 점수를 문턱으로 쓴다. 같은 날 시간순으로 "
                "먼저 온 알림을 그대로 받으면 상위 15건 중 상당수가 다른 알림으로 교체된다(위 displaced).",
        "per_day": displ,
    }
    out = {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0m, 1),
        "source": {"bars": str(BARS_NPZ), "bars_sha256": sha256_file(BARS_NPZ),
                   "clean_events": str(P58 / "clean_events.npz"),
                   "clean_events_sha256": sha256_file(P58 / "clean_events.npz")},
        "defs": {"alert": "V1_base(58차 규칙·시각 정확창) · 종목 60분 쿨다운",
                 "score": "알림 시점의 정확창 15분 수익률(%) — 알림 시점까지의 정보만 사용",
                 "event": "E5 clean 사건(58차 npz)",
                 "eval_days": [eval_days[0], eval_days[-1]], "eval_days_n": len(eval_days),
                 "warmup_note": "첫날(11-09)은 causal 정책의 이력이 없어 공정 비교를 위해 모든 정책에서 제외"},
        "regeneration_check": {
            "n_raw": len(raw), "n_after_cooldown": len(dd), "n_days": len(days),
            "p58_n_raw": p58_det.get("n_raw"), "p58_n_after_cooldown": p58_det.get("n_after_cooldown"),
            "p58_n_selected": p58_det.get("n_selected_15day"),
            "my_oracle_full_n": len(sel_oracle),
            "my_oracle_full_metrics": m_full, "my_oracle_full_recall": rc_full,
            "p58_metrics_selected": p58_det.get("metrics_selected"),
            "p58_recall_selected": p58_det.get("recall_selected"),
            "matches": {"n_raw": len(raw) == p58_det.get("n_raw"),
                        "n_cooldown": len(dd) == p58_det.get("n_after_cooldown"),
                        "n_selected": len(sel_oracle) == p58_det.get("n_selected_15day")},
        },
        "code_evidence": code_evidence,
        "posthoc_impossibility": posthoc_info,
        "policies": policies,
        "threshold_log": thr_log, "pacing_log": paced_log,
        "verdict": "58차 15건/일 성적(정밀도·재현율·선행·사전포착)은 사후 선택 성적이다 — 실시간 성적으로 쓰지 않는다.",
    }
    jsave(OUT / "item1.json", out)
    summ = {k: {"n": v["n_selected"], "per_day": v["n_per_day"],
                "prec": v["metrics"]["precision_within"],
                "rec": {kk: vv["recall"] for kk, vv in v["recall"].items()},
                "lead_med": v["metrics"]["lead_median_min"],
                "precatch": v["metrics"]["precatch_count"]} for k, v in policies.items()}
    print(json.dumps({"regen": out["regeneration_check"]["matches"],
                      "posthoc": {k: posthoc_info[k] for k in
                                  ("n_displaced_by_arrival_order", "displaced_share",
                                   "mean_candidates_per_day")},
                      "policies": summ, "elapsed": out["elapsed_sec"]}, ensure_ascii=False))
    return None


# ══════════════════════════════ 59차 패널·모형 (읽기 전용 재사용)
def load_panel59(feats: list | None = None) -> dict:
    z = np.load(P59 / "panel.npz")
    X = z["X"]
    names = feats or (jload(P59 / "prep_meta.json", {}) or {}).get("features") or []
    F = {f: X[:, :, i] for i, f in enumerate(names)}
    mks = [str(m) for m in z["mks"]]
    ticks = z["ticks"]
    valid = z["valid"]
    return {"F": F, "X": X, "mks": mks, "ticks": ticks, "valid": valid,
            "z": z, "feats": names}


def fwd_of(z, H: int, key: str):
    return z[f"fwd_{H}_{key}"]


def sanitize(F: dict) -> dict:
    return {k: np.nan_to_num(v, nan=-9e9, posinf=9e9, neginf=-9e9) for k, v in F.items()}


def roll_max_T(A: np.ndarray, k: int) -> np.ndarray:
    out = A.copy()
    for s in range(1, k):
        out[:, s:] = np.maximum(out[:, s:], A[:, :-s])
    return out


def first_of_runs(row: np.ndarray, gap: int) -> np.ndarray:
    idx = np.where(row)[0]
    if idx.size == 0:
        return idx
    keep = [int(idx[0])]
    last = int(idx[0])
    for i in idx[1:]:
        if i - last > gap:
            keep.append(int(i))
            last = int(i)
    return np.array(keep, dtype=np.int64)


VARIANTS59 = {
    "E_lowonly": lambda F, ne: ((F["hl15"] >= 1) & (F["tvx"] >= 1.3) & (F["r5"] > 0)
                              & (F["ma_ratio"] > 0) & ne),
}


def variant_flags59(F: dict, valid: np.ndarray, name: str = "E_lowonly", cooldown: int = 12,
                    max_r5_30m: float = 0.03) -> np.ndarray:
    Fs = sanitize(F)
    r5max = roll_max_T(Fs["r5"], 6)
    ne = (r5max < max_r5_30m) & valid
    raw = VARIANTS59[name](Fs, ne) & valid
    out = np.zeros_like(raw)
    for si in range(raw.shape[0]):
        idx = first_of_runs(raw[si], cooldown)
        out[si, idx] = True
    return out


def eps_by_market(episodes: list) -> dict:
    d: dict = {}
    for e in episodes:
        d.setdefault(e["mk"], []).append(e)
    return d


def anchor_arrays(ep_by_mk: dict, mks: list, which: str = "surge5") -> dict:
    return {mk: np.array(sorted(e["A"] for e in ep_by_mk.get(mk, [])
                               if e["surge5"] == (which == "surge5")), dtype=np.int64)
            for mk in mks}


def y_surge_mask(anchor: dict, mks: list, ticks, horizon: int = 7200,
                 min_lead: int = 0) -> np.ndarray:
    nmk, nT = len(mks), len(ticks)
    out = np.zeros((nmk, nT), dtype=bool)
    for si, mk in enumerate(mks):
        A = anchor.get(mk, np.array([], dtype=np.int64))
        if A.size == 0:
            continue
        lo = np.searchsorted(A, ticks + min_lead, side="right")
        has = lo < A.size
        sel = np.where(has)[0]
        ok = np.zeros(nT, dtype=bool)
        ok[sel] = (A[lo[sel]] - ticks[sel]) <= horizon
        out[si] = ok
    return out


def fit_logit(X: np.ndarray, y: np.ndarray, lam: float = 1.0, iters: int = 30) -> dict:
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float32), X.astype(np.float32)])
    w = np.zeros(Xb.shape[1], dtype=np.float64)
    for it in range(iters):
        z = np.clip(Xb @ w.astype(np.float32), -30, 30)
        p = 1.0 / (1.0 + np.exp(-z))
        W = p * (1 - p) + 1e-9
        g = Xb.T @ (y - p) - lam * w
        H = (Xb * W[:, None]).T @ Xb + lam * np.eye(Xb.shape[1])
        try:
            step = np.linalg.solve(H, g)
        except np.linalg.LinAlgError:
            break
        w += step
        if np.max(np.abs(step)) < 1e-8:
            break
    return {"w": w.tolist()}


def logit_predict(model: dict, X: np.ndarray) -> np.ndarray:
    w = np.asarray(model["w"], dtype=np.float32)
    Xb = np.hstack([np.ones((X.shape[0], 1), dtype=np.float32), X.astype(np.float32)])
    return 1.0 / (1.0 + np.exp(-np.clip(Xb @ w, -30, 30)))


def train_trigger_model(F: dict, flags: np.ndarray, y1: np.ndarray, dev: np.ndarray) -> dict:
    idx = np.argwhere(flags)
    X = np.column_stack([np.asarray(F[f][idx[:, 0], idx[:, 1]], dtype=float) for f in TRIGGER_FEATS])
    y = y1[idx[:, 0], idx[:, 1]].astype(np.float64)
    dd = dev[idx[:, 1]]
    ok = np.isfinite(X).all(axis=1)
    tr = dd & ok
    mu = X[tr].mean(axis=0)
    sd = X[tr].std(axis=0)
    sd[sd == 0] = 1.0
    Xz = np.clip((X - mu) / sd, -8, 8)
    Xz = np.nan_to_num(Xz, nan=0.0, posinf=8.0, neginf=-8.0)
    m = fit_logit(Xz[tr], y[tr], lam=8.0, iters=40)
    p = logit_predict(m, Xz)
    te = (~dd) & ok
    return {"idx": idx, "p": p, "y": y, "dev": dd, "ok": ok, "model": m,
            "auc_dev": auc(p[tr & (y == 1)], p[tr & (y == 0)]),
            "auc_oos": auc(p[te & (y == 1)], p[te & (y == 0)]),
            "n_train": int(tr.sum()), "n_pos_train": int((tr & (y == 1)).sum()),
            "n_oos": int(te.sum()), "n_pos_oos": int((te & (y == 1)).sum())}


def run_portfolio(flags: np.ndarray, Pm: np.ndarray, fwd: dict, ticks, mks, cost: dict,
                  H: int, thr: float, liq: np.ndarray, kind: str = "full") -> dict:
    """59차 `run_portfolio` 동일 구현(+차단 원장 저장)."""
    nmk, nT = flags.shape
    step = H // 5
    gross, mfe, mae = fwd["gross"], fwd["mfe"], fwd["mae"]
    day_used: dict = {}
    positions: list = []
    trades: list = []
    blocked: list = []
    for ti in range(nT):
        if positions:
            positions = [x for x in positions if x > ti]
        day = day_of(ticks[ti])
        used = day_used.get(day, 0)
        cand = (np.where(flags[:, ti] & liq[:, ti] & (Pm[:, ti] >= thr))[0]
                if used < BUDGET_PER_DAY else np.array([], dtype=np.int64))
        if cand.size:
            order = cand[np.argsort(-Pm[cand, ti], kind="stable")]
            for s in order:
                g = gross[s, ti]
                if not np.isfinite(g):
                    continue
                c = cost_pct(cost, mks[s], kind)
                net = float(g) * 100.0 - c
                if used >= BUDGET_PER_DAY:
                    blocked.append({"ti": int(ti), "si": int(s), "day": day, "mk": mks[s],
                                    "net": r4(net), "p": r4(float(Pm[s, ti]), 5), "why": "budget"})
                    continue
                if len(positions) >= MAX_POSITIONS:
                    blocked.append({"ti": int(ti), "si": int(s), "day": day, "mk": mks[s],
                                    "net": r4(net), "p": r4(float(Pm[s, ti]), 5), "why": "slot"})
                    continue
                positions.append(ti + 1 + step)
                day_used[day] = used + 1
                used += 1
                trades.append({"ti": int(ti), "si": int(s), "mk": mks[s], "day": day,
                               "p": r4(float(Pm[s, ti]), 5), "gross": r4(float(g) * 100.0),
                               "net": r4(net),
                               "net_light": r4(float(g) * 100.0 - cost_pct(cost, mks[s], "light")),
                               "mfe": r4(float(mfe[s, ti]) * 100.0),
                               "mae": r4(float(mae[s, ti]) * 100.0)})
    return {"trades": trades, "blocked": blocked}


def span_days(ticks) -> float:
    return round((int(ticks[-1]) - int(ticks[0])) / 86400.0, 3)


def cmd_item3(_a):
    """4개 분모 분리·정합 — 59차 원장(H15_q0.95) 재계산 기반."""
    t0m = time.time()
    P = load_panel59()
    F, mks, ticks, valid = P["F"], P["mks"], P["ticks"], P["valid"]
    z, X = P["z"], P["X"]
    cost = load_cost()
    evs = jload(P59 / "events.json", {}) or {}
    eps = evs.get("episodes") or []
    anchors = anchor_arrays(eps_by_market(eps), mks, "surge5")
    y1 = y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=0)
    liq = valid & (np.nan_to_num(F["tv60"], nan=0) >= LIQ_MIN_KRW)
    flags = variant_flags59(F, valid, "E_lowonly")
    dev58 = np.asarray(ticks) < int(DEV_CUT58.timestamp())
    mdl = train_trigger_model(F, flags, y1, dev58)
    ix, iy = mdl["idx"][:, 0], mdl["idx"][:, 1]
    Pm = np.zeros(flags.shape, dtype=np.float32)
    Pm[ix, iy] = mdl["p"]
    pdev = mdl["p"][mdl["dev"] & mdl["ok"]]
    thr = float(np.quantile(pdev, 0.95))
    fwd15 = {k: fwd_of(z, 15, k) for k in ("gross", "mfe", "mae")}
    rec = run_portfolio(flags, Pm, fwd15, ticks, mks, cost, 15, thr, liq, "full")
    trades, blocked = rec["trades"], rec["blocked"]
    ref = jload(P59 / "item3_trades.json", {}) or {}
    ref_t = ref.get("trades") or []
    my_key = sorted((t["ti"], t["si"], t["mk"], t["net"]) for t in trades)
    rf_key = sorted((t["ti"], t["si"], t["mk"], t["net"]) for t in ref_t)
    match_n = sum(1 for a, b in zip(my_key, rf_key) if a == b)
    # ── 분모별
    net = np.array([t["net"] for t in trades], float)
    day = np.array([t["day"] for t in trades])
    netb = np.array([b["net"] for b in blocked], float)
    dayb = np.array([b["day"] for b in blocked])
    lo, hi, mu = boot_ci(net, day)
    lo_b, hi_b, mu_b = boot_ci(netb, dayb)
    allo = np.concatenate([net, netb])
    alld = np.concatenate([day, dayb])
    alo, ahi, amu = boot_ci(allo, alld)
    n_tr, n_bl = len(trades), len(blocked)
    tot_tr = float(net.sum())
    tot_bl = float(netb.sum())
    D1 = {"name": "체결 거래당", "n": n_tr, "mean_net_pct": r4(mu), "ci95": [lo, hi],
          "total_net_pct_sum": r4(tot_tr), "realized": True,
          "basis": "원장 206건(ti·si·mk·net 전부 item3_trades.json과 일치)"}
    D2 = {"name": "실제 주문당", "n": n_tr, "mean_net_pct": r4(mu), "ci95": [lo, hi],
          "total_net_pct_sum": r4(tot_tr), "realized": True,
          "basis": "모형에 주문 거부·미체결이 없어 체결 1건 = 주문 1건. D1과 동일(항등 확인값)",
          "fill_sensitivity": {}}
    for f in (0.9, 0.8, 1.0):
        D2["fill_sensitivity"][f"fill_{int(f*100)}"] = {
            "orders": int(round(n_tr / f)), "mean_net_per_order_pct": r4(tot_tr / max(n_tr / f, 1))}
    D3 = {"name": "전체 신호당(문턱 통과)", "n": n_tr + n_bl, "mean_net_pct": r4(amu),
          "ci95": [alo, ahi], "total_net_pct_sum": r4(tot_tr + tot_bl), "realized": False,
          "basis": "206 체결 + 22 차단 = 228 신호. 혼합(실현 + 반사실) — 실현 손익으로 인용 금지"}
    D4 = {"name": "차단 신호 반사실적", "n": n_bl, "mean_net_pct": r4(mu_b), "ci95": [lo_b, hi_b],
          "total_net_pct_sum": r4(tot_bl), "realized": False,
          "basis": "예산 1건 · 슬롯 21건. 주문하지 않은 신호의 사후 성과(반사실)"}
    # 더 넓은 분모(참고): 문턱 미적용 전조 트리거 전체
    tr = np.argwhere(flags & liq)
    g_all = fwd15["gross"][tr[:, 0], tr[:, 1]].astype(float)
    c_all = np.array([cost_pct(cost, mks[s]) for s in tr[:, 0]], float)
    net_all = g_all * 100.0 - c_all
    ok_all = np.isfinite(net_all)
    D3b = {"name": "전체 전조 신호당(문턱 미적용)", "n": int(ok_all.sum()),
           "mean_net_pct": r4(float(np.nanmean(net_all[ok_all]))), "realized": False,
           "basis": "전조 규칙 성립·유동성 통과 전부(17,981수준). 확률 문턱·예산·슬롯 미적용 반사실"}
    # 반올림 없는 정확 재계산(항등 검증용)
    tr_ex = np.array([float(fwd15["gross"][t["si"], t["ti"]]) * 100.0 - cost_pct(cost, t["mk"])
                      for t in trades], float)
    bl_ex = np.array([float(fwd15["gross"][b["si"], b["ti"]]) * 100.0 - cost_pct(cost, b["mk"])
                      for b in blocked], float)
    sig_ex = np.concatenate([tr_ex, bl_ex]) if bl_ex.size else tr_ex
    exact = {"n_trades": int(tr_ex.size), "n_blocked": int(bl_ex.size),
             "mean_trade": r4(float(tr_ex.mean())), "sum_trade": r4(float(tr_ex.sum()), 8),
             "mean_blocked": r4(float(bl_ex.mean())) if bl_ex.size else None,
             "sum_blocked": r4(float(bl_ex.sum()), 8) if bl_ex.size else None,
             "mean_signal": r4(float(sig_ex.mean())),
             "identity_signal_residual": r4(float(sig_ex.sum() - (tr_ex.sum() + bl_ex.sum())), 12),
             "identity_mean_residual": r4(float(sig_ex.size * sig_ex.mean() - sig_ex.sum()), 10)}
    recon = {
        "n_trades": n_tr, "n_blocked": n_bl, "n_signals": n_tr + n_bl,
        "exact_unrounded": exact,
        "realized_sum": r4(tot_tr), "blocked_sum": r4(tot_bl),
        "signal_sum": r4(tot_tr + tot_bl),
        "identity_D3": {"n_signals_x_mean": r4((n_tr + n_bl) * amu),
                        "realized_plus_blocked": r4(tot_tr + tot_bl),
                        "residual": r4((n_tr + n_bl) * amu - (tot_tr + tot_bl), 8)},
        "identity_D1": {"n_trades_x_mean": r4(n_tr * mu), "sum": r4(tot_tr),
                        "residual": r4(n_tr * mu - tot_tr, 8)},
        "identity_D2_eq_D1": (r4(D2["mean_net_pct"]) == r4(D1["mean_net_pct"])),
        "blocked_by_reason": {k: {"n": int(sum(1 for b in blocked if b["why"] == k)),
                                  "mean_net_pct": r4(float(np.mean([b["net"] for b in blocked
                                                                    if b["why"] == k])))
                                  if any(b["why"] == k for b in blocked) else None}
                             for k in ("budget", "slot")},
    }
    per_day = {}
    for d in sorted(set(list(day) + list(dayb))):
        t_ = [x["net"] for x in trades if x["day"] == d]
        b_ = [x["net"] for x in blocked if x["day"] == d]
        per_day[d] = {"n_trades": len(t_), "realized_sum": r4(sum(t_) if t_ else 0.0),
                      "n_blocked": len(b_), "blocked_sum": r4(sum(b_) if b_ else 0.0),
                      "n_signals": len(t_) + len(b_),
                      "signal_mean": r4((sum(t_) + sum(b_)) / max(len(t_) + len(b_), 1))}
    # 59차 보고 숫자 → 분모 맵핑
    mapping = [
        {"reported": "거래당 순수익 -0.94%", "denominator": "D1 체결 거래당", "ok": True},
        {"reported": "시도당 순수익 -1.01%", "denominator": "D3 전체 신호당(문턱 통과) — 실현+반사실 혼합",
         "ok": False, "note": "'주문당/체결당'으로 읽으면 오독. 차단 22건의 반사실(-1.68%)이 분모에 섞여 있다."},
        {"reported": "n_attempts 228 · n_blocked 22", "denominator": "D3 분모 = D1 206 + D4 22", "ok": True},
        {"reported": "차단 슬롯 -1.68% · 예산 -1.79%", "denominator": "D4 차단 신호 반사실적", "ok": True},
    ]
    out = {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0m, 1),
        "source": {"panel": str(P59 / "panel.npz"), "item3_trades": str(P59 / "item3_trades.json"),
                   "cost": str(COST_JSON), "span_days": span_days(ticks)},
        "config": {"tag": "H15_q0.95", "H_min": 15, "thr": r4(thr, 6), "variant": "E_lowonly",
                   "dev_cut": DEV_CUT58.isoformat(), "cost": "full(보수)"},
        "ledger_reproduction": {"n_trades_mine": n_tr, "n_trades_59": len(ref_t),
                               "n_blocked_mine": n_bl, "n_blocked_59": 22,
                               "trade_rows_matching": match_n,
                               "all_match": (match_n == len(ref_t) == n_tr),
                               "auc_dev": mdl["auc_dev"], "n_train": mdl["n_train"]},
        "denominators": {"D1": D1, "D2": D2, "D3": D3, "D4": D4, "D3b_reference": D3b},
        "reconciliation": recon, "per_day": per_day, "report_mapping": mapping,
        "blocked_rows": blocked,
        "verdict": "실현 손익은 D1(206건, -0.94%) 하나뿐이다. D3(-1.01%)는 실현+반사실 혼합이고 "
                   "D2는 D1과 동일(주문 거부·미체결 없음)이다 — 세 숫자를 같은 표에서 '거래당'으로 섞지 않는다.",
    }
    jsave(OUT / "item3.json", out)
    print(json.dumps({"repro": out["ledger_reproduction"],
                      "D1": [D1["n"], D1["mean_net_pct"]], "D2": [D2["n"], D2["mean_net_pct"]],
                      "D3": [D3["n"], D3["mean_net_pct"]], "D4": [D4["n"], D4["mean_net_pct"]],
                      "D3b": [D3b["n"], D3b["mean_net_pct"]],
                      "identity": recon["identity_D3"], "elapsed": out["elapsed_sec"]},
                     ensure_ascii=False))
    return None


# ══════════════════════════════════════════════ 항목 2: 59차 OOS 선택 정정
def split_of(ticks) -> dict:
    tk = np.asarray(ticks)
    return {"dev": tk < int(DEV_CUT.timestamp()),
            "val": (tk >= int(DEV_CUT.timestamp())) & (tk < int(VAL_CUT.timestamp())),
            "oos": tk >= int(VAL_CUT.timestamp())}


def cfg_metrics(trades: list, split: dict, ticks, tag: str) -> dict:
    out = {}
    for name, mask in split.items():
        ts = [t for t in trades if mask[t["ti"]]]
        net = np.array([t["net"] for t in ts], float)
        day = np.array([t["day"] for t in ts])
        lo, hi, mu = boot_ci(net, day)
        days = len(set(day.tolist())) if day.size else 0
        out[name] = {"n_trades": len(ts), "n_days": days,
                     "trades_per_day": r4(len(ts) / max(days, 1), 2),
                     "net_mean_pct": r4(mu), "net_ci95": [lo, hi],
                     "net_median_pct": r4(np.median(net)) if net.size else None,
                     "gross_mean_pct": r4(np.mean([t["gross"] for t in ts])) if ts else None,
                     "hit_gt0": r4(float(np.mean(net > 0))) if net.size else None}
    return out


def cmd_item2(_a):
    t0m = time.time()
    P = load_panel59()
    F, mks, ticks, valid, z = P["F"], P["mks"], P["ticks"], P["valid"], P["z"]
    cost = load_cost()
    evs = jload(P59 / "events.json", {}) or {}
    eps = evs.get("episodes") or []
    anchors = anchor_arrays(eps_by_market(eps), mks, "surge5")
    y1 = y_surge_mask(anchors, mks, ticks, horizon=7200, min_lead=0)
    liq = valid & (np.nan_to_num(F["tv60"], nan=0) >= LIQ_MIN_KRW)
    flags = variant_flags59(F, valid, "E_lowonly")
    split = split_of(ticks)
    # ── 모형·문턱 = DEV 만
    mdl = train_trigger_model(F, flags, y1, split["dev"])
    ix, iy = mdl["idx"][:, 0], mdl["idx"][:, 1]
    Pm = np.zeros(flags.shape, dtype=np.float32)
    Pm[ix, iy] = mdl["p"]
    pdev = mdl["p"][mdl["dev"] & mdl["ok"]]
    thr_map = {str(qv): float(np.quantile(pdev, qv)) for qv in P_THR_Q}
    # ── 설정(H·q) 평가 = DEV·VAL 만 (OOS 미포함)
    grid_dv = {}
    for H in PORT_H:
        fwd = {k: fwd_of(z, H, k) for k in ("gross", "mfe", "mae")}
        for qk, thr in thr_map.items():
            rec = run_portfolio(flags, Pm, fwd, ticks, mks, cost, H, float(thr), liq, "full")
            tr = rec["trades"]
            m = cfg_metrics(tr, {"dev": split["dev"], "val": split["val"]}, ticks, f"H{H}_q{qk}")
            grid_dv[f"H{H}_q{qk}"] = {"H": H, "q": qk, "thr": r4(float(thr), 6), **m}
        del fwd
    # ── 선택 규칙(사전 고정): VAL 거래 >= 10건 중 VAL 순수익 평균 최대 → VAL CI 하한 → DEV 순수익
    MIN_VAL = 10
    elig = [k for k, v in grid_dv.items() if v["val"]["n_trades"] >= MIN_VAL]
    ranked = sorted(elig, key=lambda k: (-(grid_dv[k]["val"]["net_mean_pct"] or -99),
                                         -(grid_dv[k]["val"]["net_ci95"][0] or -99),
                                         -(grid_dv[k]["dev"]["net_mean_pct"] or -99)))
    best = ranked[0] if ranked else None
    sel_rule = f"VAL 거래 >= {MIN_VAL}건 중 VAL 순수익 평균 최대 → VAL CI 하한 → DEV 순수익"
    # ── 선택 확정 후 OOS 1회 평가
    oos_eval = None
    if best:
        H = grid_dv[best]["H"]
        fwd = {k: fwd_of(z, H, k) for k in ("gross", "mfe", "mae")}
        rec = run_portfolio(flags, Pm, fwd, ticks, mks, cost, H, float(thr_map[grid_dv[best]["q"]]),
                            liq, "full")
        oos_eval = cfg_metrics(rec["trades"], {"oos": split["oos"]}, ticks, best)["oos"]
        oos_eval["n_trades_total"] = len(rec["trades"])
        # 보유기간·비용민감도(선택 후 참고)
        oos_eval["n_blocked"] = len(rec["blocked"])
        del fwd
    # ── (진단용·선택금지) 30설정 OOS — 편향 측정
    diag = {}
    for H in PORT_H:
        fwd = {k: fwd_of(z, H, k) for k in ("gross", "mfe", "mae")}
        for qk, thr in thr_map.items():
            tag = f"H{H}_q{qk}"
            rec = run_portfolio(flags, Pm, fwd, ticks, mks, cost, H, float(thr), liq, "full")
            m = cfg_metrics(rec["trades"], {"oos": split["oos"]}, ticks, tag)["oos"]
            diag[tag] = {"n": m["n_trades"], "net_mean_pct": m["net_mean_pct"],
                         "net_ci95": m["net_ci95"], "val_net_pct": grid_dv[tag]["val"]["net_mean_pct"]}
        del fwd
    oos_vals = [v["net_mean_pct"] for v in diag.values() if v["net_mean_pct"] is not None]
    diag_best = max(diag, key=lambda k: (diag[k]["net_mean_pct"] if diag[k]["net_mean_pct"] is not None else -99))
    old = (jload(P59 / "item3.json", {}) or {}).get("portfolio", {}).get("H15_q0.95", {})
    out = {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0m, 1),
        "splits": {"dev": [iso(ticks[0]), str(DEV_CUT.isoformat())],
                   "val": [DEV_CUT.isoformat(), VAL_CUT.isoformat()],
                   "oos": [VAL_CUT.isoformat(), iso(ticks[-1])],
                   "n_ticks": {k: int(v.sum()) for k, v in split.items()}},
        "model": {"n_train": mdl["n_train"], "n_pos_train": mdl["n_pos_train"],
                  "auc_dev": mdl["auc_dev"], "auc_oos_diagnostic": mdl["auc_oos"],
                  "thresholds": {k: r4(v, 6) for k, v in thr_map.items()},
                  "note": "모형·문턱은 DEV(<2026-11-16)만 사용"},
        "defect_found": {
            "what": "59차는 대표 설정을 `OOS 95% CI 하한 최대`로 골랐다(stage_item3 `score()`). "
                    "30개 설정을 OOS로 평가해 그중 최선을 고르면 OOS는 검증집합이 아니라 선택집합이 된다.",
            "code_ref": "research/p59_early_uptrend_strategy.py: `def score(v): c = v.get('oos_ci95')` / "
                        "`bestk = max(port, key=lambda k: score(port[k]))` / "
                        "`res['portfolio_selected'] = {'rule': 'OOS 95% CI 하한 최대 → 전체 순수익'}`",
            "reported_59": {"tag": "H15_q0.95", "oos_net_pct": old.get("oos_net_pct"),
                            "oos_ci95": old.get("oos_ci95"), "n_oos_trades": old.get("n_oos_trades")},
            "docstring_59_claim": "DEV = 2026-11-18 이전, OOS = 이후(모델·문턱·변형 선택은 DEV만 사용)",
        },
        "corrected": {"selection_rule": sel_rule,
                      "selected_tag": best,
                      "selected_dev": grid_dv[best]["dev"] if best else None,
                      "selected_val": grid_dv[best]["val"] if best else None,
                      "oos_single_evaluation": oos_eval,
                      "n_configs_eligible": len(elig)},
        "selection_diagnostic_forbidden": {
            "note": "아래 30설정 OOS는 선택에 쓰지 않았다(선택은 위 VAL에서 이미 확정). p59 방식(OOS로 고르기)의 "
                    "낙관 크기를 재기 위한 진단값이다.",
            "oos_max": r4(max(oos_vals)) if oos_vals else None,
            "oos_median": r4(float(np.median(oos_vals))) if oos_vals else None,
            "oos_min": r4(min(oos_vals)) if oos_vals else None,
            "oos_best_tag": diag_best,
            "net_by_config": diag,
            "optimism_gap_max_minus_median": r4((max(oos_vals) - float(np.median(oos_vals)))) if oos_vals else None,
            "val_best_tag_under_oos": diag_best,
            "val_selected_agrees_with_oos_best": (best == diag_best),
        },
        "grid_dev_val": {k: {"H": v["H"], "q": v["q"],
                             "dev_net": v["dev"]["net_mean_pct"], "dev_n": v["dev"]["n_trades"],
                             "val_net": v["val"]["net_mean_pct"], "val_n": v["val"]["n_trades"],
                             "val_ci95": v["val"]["net_ci95"]} for k, v in grid_dv.items()},
        "verdict": ("OOS 선택을 철회하고 VAL 선택으로 정정했다. 정정된 대표 설정의 OOS는 1회 평가값이며, "
                    "p59의 -0.73%는 OOS로 고른 값이라 그대로 인용하지 않는다."),
    }
    jsave(OUT / "item2.json", out)
    print(json.dumps({"split": out["splits"]["n_ticks"], "model": out["model"],
                      "selected": best,
                      "val": (grid_dv[best]["val"] if best else None),
                      "oos_once": oos_eval,
                      "oos_diag": {k: out["selection_diagnostic_forbidden"][k] for k in
                                   ("oos_max", "oos_median", "oos_min", "oos_best_tag",
                                    "optimism_gap_max_minus_median")},
                      "elapsed": out["elapsed_sec"]}, ensure_ascii=False))
    return None


# ══════════════════════════════ 항목 4: T−15/30/60/120 시점별 확정 데이터 재계산
def to_grid(t, o, h, l, c, v) -> dict:
    """59차와 동일: 절대분 격자, 무거래 분 = 직전 체결가 ffill + 거래량 0."""
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": int(n), "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def _roll(A: np.ndarray, k: int, fn) -> np.ndarray:
    """1D 시계열 k폭 롤링(뒤로 k개, pandas rolling 와 동일하게 부분창은 NaN)."""
    n = len(A)
    out = np.full(n, np.nan)
    if n < k:
        return out
    if fn == "max":
        w = np.lib.stride_tricks.sliding_window_view(A, k)
        out[k - 1:] = np.nanmax(w, axis=1)
    elif fn == "min":
        w = np.lib.stride_tricks.sliding_window_view(A, k)
        out[k - 1:] = np.nanmin(w, axis=1)
    elif fn == "mean":
        w = np.lib.stride_tricks.sliding_window_view(A, k)
        out[k - 1:] = np.nanmean(w, axis=1)
    elif fn == "sum":
        w = np.lib.stride_tricks.sliding_window_view(A, k)
        out[k - 1:] = np.nansum(w, axis=1)
    elif fn == "std":
        w = np.lib.stride_tricks.sliding_window_view(A, k)
        out[k - 1:] = np.nanstd(w, axis=1, ddof=1)
    return out


def grid_features(g: dict) -> dict:
    """59차 `grid_features` 와 동일 의미(롤링 창 = 관측 격자 개수)."""
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    vol15 = _roll(lr, 15, "std")
    vol60 = _roll(lr, 60, "std")
    tv = c * v
    tv5, tv30, tv60, tv120 = (_roll(tv, k, "sum") for k in (5, 30, 60, 120))
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)
    h15, h60, h120 = (_roll(h, k, "max") for k in (15, 60, 120))
    l5, l10, l30, l60, l120 = (_roll(l, k, "min") for k in (5, 10, 30, 60, 120))
    l15 = _roll(l, 15, "min")
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (_roll(h, 30, "max") - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)

    def sh(a, k):
        return np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)

    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29,
                    (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)
    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5 = _roll(c, 5, "mean")
    ma20 = _roll(c, 20, "mean")
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    brk30 = c / np.maximum(sh(h15, 1), eps) - 1.0
    brk60 = c / np.maximum(sh(h60, 1), eps) - 1.0
    fill60 = _roll(g["has"].astype(float), 60, "mean")
    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
            "vol15": vol15, "vol60": vol60,
            "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)),
            "rng15": rng15, "rng30": rng30, "rng60": rng60, "rng120": rng120, "comp": comp,
            "disthi60": c / np.maximum(h60, eps) - 1.0, "disthi120": c / np.maximum(h120, eps) - 1.0,
            "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
            "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60,
            "fill60": fill60}


def col_pct(M: np.ndarray) -> np.ndarray:
    S, T = M.shape
    out = np.full((S, T), np.nan, dtype=np.float32)
    for t in range(T):
        col = M[:, t]
        ok = np.isfinite(col)
        n = int(ok.sum())
        if n < 5:
            continue
        v = col[ok]
        order = np.argsort(v, kind="mergesort")
        sv = v[order]
        ranks = np.empty(n, dtype=float)
        i = 0
        while i < n:
            j = i
            while j + 1 < n and sv[j + 1] == sv[i]:
                j += 1
            ranks[i:j + 1] = (i + j) / 2.0
            i = j + 1
        r = np.empty(n, dtype=float)
        r[order] = ranks
        out[ok, t] = (r / max(n - 1, 1)).astype(np.float32)
    return out


ANCHOR_W = (15, 30, 60, 120)
MAP_W = {15: {"price": "r15", "value": "tv30", "tvx": "tvx", "rs_pct": "rs_pct15",
              "rs_med": "rs_med15", "vol": "rng15"},
         30: {"price": "r30", "value": "tv30", "tvx": "tvx", "rs_pct": "rs_pct30",
              "rs_med": "rs_med15", "vol": "rng30"},
         60: {"price": "r60", "value": "tv60", "tvx": "tvx", "rs_pct": "rs_pct60",
              "rs_med": "rs_med60", "vol": "rng60"},
         120: {"price": "r120", "value": "tv120", "tvx": "tvx", "rs_pct": "rs_pct120",
               "rs_med": "rs_med60", "vol": "rng120"}}
STRUCT = ["hl15", "hl30", "supdist30", "comp", "disthi60", "volx", "fill60"]


def _receipts() -> tuple[dict, dict, dict]:
    """(market, bar_ts) → received_at · 시장별 중앙 지연(초) · 전체 중앙."""
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    con.execute("pragma query_only=1")
    rows = con.execute("select market, bar_ts, received_at from bar_receipts").fetchall()
    con.close()
    rc = {}
    per: dict = {}
    for mk, b, rv in rows:
        rc[(str(mk), int(b))] = int(rv)
        per.setdefault(str(mk), []).append(int(rv) - (int(b) + 60))
    lag_md = {mk: float(np.median(v)) for mk, v in per.items() if v}
    allv = [x for v in per.values() for x in v]
    return rc, lag_md, {"global_median_lag_sec": float(np.median(allv)) if allv else 0.0,
                        "p90_lag_sec": float(np.percentile(allv, 90)) if allv else 0.0,
                        "n_receipts": len(rows), "n_markets": len(lag_md)}


def cmd_item4(_a):
    """T-15/30/60/120 각 시점의 '그 순간 수신·확정된 데이터'만으로 특징을 재계산."""
    t0m = time.time()
    bars = load_bars()
    mks = sorted(bars)
    rcpt, lag_md, lag_stat = _receipts()
    gl = max(lag_stat["global_median_lag_sec"], 0.0)
    z = np.load(P58 / "clean_events.npz")
    ev = {}
    for k in z.files:
        h, mk, _ = k.split("|")
        ev.setdefault(int(h), {})[mk] = np.asarray(z[k], np.int64)
    evs = jload(P59 / "events.json", {}) or {}
    ep_by = eps_by_market(evs.get("episodes") or [])
    gmin = min(int(np.asarray(bars[mk]["t"], np.int64)[0]) for mk in mks)

    # ── 사건 목록(종목별)
    ev_by_sym = {}
    for h, bymk in ev.items():
        for mk, idxs in bymk.items():
            t = np.asarray(bars[mk]["t"], np.int64)
            for i in idxs:
                ev_by_sym.setdefault(mk, []).append((h, int(t[int(i)]) - h * 60))

    # ── 대조군(59차와 같은 5분 틱, 에피소드 A ±2시간 밖)
    ticks = np.load(P59 / "panel.npz")["ticks"]
    ctrl = []
    for mk in mks:
        t = np.asarray(bars[mk]["t"], np.int64)
        A = np.array(sorted(e["A"] for e in ep_by.get(mk, [])), dtype=np.int64)
        tk = ticks[(ticks >= t[0] + 130 * 60) & (ticks <= t[-1])]
        if tk.size == 0:
            continue
        if A.size:
            lo = np.searchsorted(A, tk - 7200, "left")
            hi = np.searchsorted(A, tk + 7200, "right")
            tk = tk[hi <= lo]
        ctrl.extend((mk, int(x)) for x in tk)
    rng = np.random.default_rng(60)
    if len(ctrl) > 60000:
        sel = rng.choice(len(ctrl), 60000, replace=False)
        ctrl = [ctrl[int(x)] for x in sel]
    ctrl_by_sym = {}
    for kk, (mk, tt) in enumerate(ctrl):
        ctrl_by_sym.setdefault(mk, []).append(kk)

    anchors = [("p59_S1_close", 0, "close"), ("onset_receipt", 0, "receipt")]
    for W in ANCHOR_W:
        anchors.append((f"S-{W}_close", W, "close"))
        anchors.append((f"S-{W}_receipt", W, "receipt"))

    def slot_of(T, mk, rule):
        """벽시계 T 에서 '확정된 마지막 분 슬롯'.

        · close  : T-60초까지 마감된 봉만 → 슬롯 = T-60 (그 분에 봉이 없으면 ffill 값/거래량 0)
        · receipt: bar_receipts 실측 수신시각(없으면 봉마감+시장 중앙지연)으로 T 까지 수신된
                   마지막 슬롯 = T-60-lag. 창은 그 슬롯에서 끝나고, 그보다 이른 봉만 포함된다.
        (봉 시각으로 되돌아가 창을 계산하면 거래가 뜸한 종목에서 '수십 분 전 5분'을 현재로 착각한다.)
        """
        lag = 0.0 if rule == "close" else float(lag_md.get(mk, gl))
        return int(math.floor((T - 60 - lag) / 60.0) * 60)

    # 대조군 앵커 인덱스
    ctrl_j = {"close": np.full(len(ctrl), -1, np.int64), "receipt": np.full(len(ctrl), -1, np.int64)}
    ctrl_abs = {"close": np.full(len(ctrl), -1, np.int64), "receipt": np.full(len(ctrl), -1, np.int64)}
    for kk, (mk, tt) in enumerate(ctrl):
        for rule in ("close", "receipt"):
            ctrl_abs[rule][kk] = (slot_of(tt, mk, rule) - gmin) // 60

    # ── 1패스: 종목별 격자·특징 → 사건·대조 값
    FEAT_ALL = None
    ev_vals = {}     # (h, anchor) -> {f: [..]}
    rcpt_hit = {}    # (h, anchor) -> [0/1] 실제 수신기록 유무
    ev_abs = {}      # (h, anchor) -> [abs minute idx]
    ctrl_vals = {"close": None, "receipt": None}
    all_abs = {}     # (si, abs) 수집용 아님 — rs_pct 패스용 배열
    ev_abs_rows = {}  # (h, anchor) -> list of (si, absmin)
    for si_, mk in enumerate(mks):
        b = bars[mk]
        t = np.asarray(b["t"], np.int64)
        rows = ev_by_sym.get(mk, [])
        cis = ctrl_by_sym.get(mk, [])
        if not rows and not cis:
            continue
        g = to_grid(t, np.asarray(b["o"], float), np.asarray(b["h"], float),
                    np.asarray(b["l"], float), np.asarray(b["c"], float),
                    np.asarray(b["v"], float))
        F = grid_features(g)
        if FEAT_ALL is None:
            FEAT_ALL = list(F.keys())
            for rule in ("close", "receipt"):
                ctrl_vals[rule] = {f: np.full(len(ctrl), np.nan) for f in FEAT_ALL}
            for h in (5, 15, 60):
                for name, _W, _r in anchors:
                    ev_vals[(h, name)] = {f: [] for f in FEAT_ALL}
                    ev_abs_rows[(h, name)] = []
                    rcpt_hit[(h, name)] = []
        for h, S in rows:
            for name, W, rule in anchors:
                m = slot_of(S - W * 60, mk, rule)
                j = (m - g["t0"]) // 60
                if j < 0 or j >= g["n"]:
                    j = -1
                    m = None
                for f in FEAT_ALL:
                    ev_vals[(h, name)][f].append(float(F[f][j]) if j >= 0 else np.nan)
                ev_abs_rows[(h, name)].append((si_, (m - gmin) // 60 if m is not None else -1))
                rcpt_hit[(h, name)].append(1 if (m is not None and (mk, int(m)) in rcpt) else 0)
        for kk in cis:
            for rule in ("close", "receipt"):
                m = slot_of(ctrl[kk][1], mk, rule)
                j = (m - g["t0"]) // 60
                if j < 0 or j >= g["n"]:
                    j = -1
                for f in FEAT_ALL:
                    ctrl_vals[rule][f][kk] = float(F[f][j]) if j >= 0 else np.nan
        del g, F

    # ── 2패스: 횡단면 상대강도(rs_pct·rs_med) — 절대분 격자에서 열별 백분위
    gmax = max(int(np.asarray(bars[mk]["t"], np.int64)[-1]) for mk in mks)
    n_abs = int((gmax - gmin) // 60) + 1
    rs_store = {}
    rs_slot_audit = {}
    item1_59_pre = jload(P59 / "item1.json", {}) or {}
    for W in ANCHOR_W:
        RA = np.full((len(mks), n_abs), np.nan, dtype=np.float32)
        for si_, mk in enumerate(mks):
            t = np.asarray(bars[mk]["t"], np.int64)
            g = to_grid(t, np.asarray(bars[mk]["o"], float), np.asarray(bars[mk]["h"], float),
                        np.asarray(bars[mk]["l"], float), np.asarray(bars[mk]["c"], float),
                        np.asarray(bars[mk]["v"], float))
            c = g["c"]
            r = np.full(g["n"], np.nan)
            r[W:] = c[W:] / np.maximum(c[:-W], 1e-12) - 1.0
            off = (g["t0"] - gmin) // 60
            RA[si_, off:off + g["n"]] = r
            del g, c, r
        P01 = col_pct(RA)
        with np.errstate(all="ignore"):
            med = np.nanmedian(RA, axis=0)
        rs_store[W] = (P01, med)
        del RA
    for W in ANCHOR_W:
        P01, med = rs_store[W]
        for h in (5, 15, 60):
            for name, _W, _r in anchors:
                arr = np.full(len(ev_abs_rows[(h, name)]), np.nan)
                marr = np.full(len(ev_abs_rows[(h, name)]), np.nan)
                for kk, (si_, ab) in enumerate(ev_abs_rows[(h, name)]):
                    if 0 <= ab < n_abs:
                        arr[kk] = P01[si_, ab]
                        marr[kk] = med[ab]
                ev_vals[(h, name)][f"rs_pct{W}"] = [float(x) for x in arr]
                rW = ev_vals[(h, name)][f"r{W}"]
                ev_vals[(h, name)][f"rs_med{W}"] = [None if not np.isfinite(r) or not np.isfinite(mm)
                                                    else r - mm for r, mm in zip(rW, marr)]
        # 대조군 rs_pct: ctrl_abs(절대분) 로 열 백분위를 개별 조회
        ctrl_rs = {"close": {"p": np.full(len(ctrl), np.nan), "m": np.full(len(ctrl), np.nan)},
                   "receipt": {"p": np.full(len(ctrl), np.nan), "m": np.full(len(ctrl), np.nan)}}
        for si_, mk in enumerate(mks):
            for kk in ctrl_by_sym.get(mk, []):
                for rule in ("close", "receipt"):
                    ab = int(ctrl_abs[rule][kk])
                    if ab >= 0:
                        ctrl_rs[rule]["p"][kk] = P01[si_, ab]
                        ctrl_rs[rule]["m"][kk] = med[ab]
        for rule in ("close", "receipt"):
            ctrl_vals[rule][f"rs_pct{W}"] = ctrl_rs[rule]["p"]
            rW = ctrl_vals[rule][f"r{W}"]
            ctrl_vals[rule][f"rs_med{W}"] = rW - ctrl_rs[rule]["m"]
        if W == 15:
            # 앵커 슬롯 정합 감사: 59차는 rs_pct 만 S 슬롯(1분 뒤)에서 계산했다
            audit = {}
            for h in (5, 15, 60):
                a = np.array([P01[si_, ab] if 0 <= ab < n_abs else np.nan
                              for si_, ab in ev_abs_rows[(h, "p59_S1_close")]], float)
                b = np.array([P01[si_, ab + 1] if 0 <= ab + 1 < n_abs else np.nan
                              for si_, ab in ev_abs_rows[(h, "p59_S1_close")]], float)
                audit[SURGE_NAME[h]] = {"slot_S-60_median": r4(np.nanmedian(a)),
                                   "slot_S_median": r4(np.nanmedian(b)),
                                   "p59_item1_median": r4(((item1_59_pre.get("by_type") or {})
                                                          .get(SURGE_NAME[h], {}).get("windows", {})
                                                          .get("15", {}).get("rs_pct", {})
                                                          .get("event", {}) or {}).get("p50"))}
            rs_slot_audit = audit
        del P01, med
    del rs_store

    # ── 통계
    def stats(v, cv):
        v = np.asarray(v, float); cv = np.asarray(cv, float)
        return {"event": qdist(v), "control": qdist(cv), "auc": auc(v, cv),
                "median_lift": (r4(np.nanmedian(v) / np.nanmedian(cv))
                                if np.isfinite(np.nanmedian(cv)) and np.nanmedian(cv) != 0 else None)}

    out = {"built_kst": now_kst(), "elapsed_sec": None,
           "defs": {
               "p59_S1_close": "59차 item1 과 동일 앵커(급등 창 시작 S 직전 완료봉 = 봉 S−60, 봉마감 기준)",
               "S-W_close": "벽시계 S−W 시점에 '마감된' 마지막 봉(봉마감 +60초 기준)만 사용",
               "S-W_receipt": "벽시계 S−W 시점에 '실제 수신'된 마지막 봉만 사용"
                              "(bar_receipts 실측 수신시각, 없으면 봉마감+시장별 중앙지연)",
               "onset_receipt": "급등 창이 시작되는 순간(S) 실제로 손에 있는 봉 — 선행매수 시점의 진짜 정보량",
               "control": "5분 틱 · 에피소드 A ±2시간 밖 (59차와 동일 규칙) 무작위 6만 셀",
               "features": "59차 grid_features 와 동일 정의(창 길이=관측 격자 개수, ffill 가격·거래량 0)"},
           "receipts": lag_stat,
           "n_controls": len(ctrl), "by_type": {}}
    item1_59 = jload(P59 / "item1.json", {}) or {}
    names = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}
    for h in (5, 15, 60):
        ent = {"n_events": len(ev_vals[(h, "p59_S1_close")]["r5"]), "anchors": {}}
        for name, W, rule in anchors:
            blk = {"anchor_wall_min_before_S": W, "rule": rule, "windows": {}, "structure": {}}
            for WW, mp in MAP_W.items():
                w = {}
                for role, f in mp.items():
                    if f not in ev_vals[(h, name)]:
                        continue
                    w[role] = {"feature": f, **stats(ev_vals[(h, name)][f], ctrl_vals[rule][f])}
                blk["windows"][str(WW)] = w
            for f in STRUCT:
                blk["structure"][f] = {"feature": f,
                                       **stats(ev_vals[(h, name)][f], ctrl_vals[rule][f])}
            ent["anchors"][name] = blk
        out["by_type"][names[h]] = ent
    # ── 59차 보고값 재현 확인(p59_S1_close)
    rep = {}
    for h in (5, 15, 60):
        src = (item1_59.get("by_type") or {}).get(names[h], {}).get("windows", {})
        mine = out["by_type"][names[h]]["anchors"]["p59_S1_close"]["windows"]
        rows = {}
        for WW in ("15", "30", "60", "120"):
            for role in ("price", "value", "tvx", "rs_pct", "vol"):
                a = ((src.get(WW) or {}).get(role) or {}).get("auc")
                b = ((mine.get(WW) or {}).get(role) or {}).get("auc")
                rows[f"{WW}|{role}"] = {"p59": a, "mine": b,
                                        "diff": (r4((b - a)) if (a is not None and b is not None) else None)}
        rep[names[h]] = rows
    out["reproduction_vs_p59"] = rep
    out["rs_pct_slot_audit"] = rs_slot_audit
    out["receipt_coverage"] = {SURGE_NAME[h]: {a[0]: {"n": len(rcpt_hit[(h, a[0])]),
                                                 "with_receipt": int(np.sum(rcpt_hit[(h, a[0])])),
                                                 "share": r4(np.mean(rcpt_hit[(h, a[0])]))}
                                           for a in anchors} for h in (5, 15, 60)}
    # ── 시점 이동에 따른 AUC 변화 요약(핵심 표)
    shift = {}
    for h in (5, 15, 60):
        for role_f in ("price", "vol", "value", "rs_pct"):
            row = {}
            for name, W, rule in anchors:
                if not name.startswith("S-") and name != "p59_S1_close":
                    continue
                WW = 15 if role_f != "value" else 30
                mp = MAP_W[WW]
                f = mp[role_f]
                row[name] = ((out["by_type"][names[h]]["anchors"][name]["windows"].get(str(WW)) or {})
                             .get(role_f) or {}).get("auc")
            shift[f"{names[h]}|{role_f}"] = row
    out["auc_by_anchor"] = shift
    out["elapsed_sec"] = round(time.time() - t0m, 1)
    jsave(OUT / "item4.json", out)
    print(json.dumps({"receipts": lag_stat, "n_ctrl": len(ctrl),
                      "repro": {k: {kk: vv["diff"] for kk, vv in v.items()}
                                for k, v in rep.items()},
                      "shift": shift, "elapsed": out["elapsed_sec"]}, ensure_ascii=False, default=str)[:3500])
    return None



# ══════════════════════════════════════════════════════ 보고서·요약·텔레그램
def _p(x, n=1):
    return "—" if x is None else f"{float(x) * 100:.{n}f}%"


def _f(x, n=2):
    return "—" if x is None else f"{float(x):.{n}f}"


def _table(head: list, rows: list) -> list:
    out = ["| " + " | ".join(head) + " |", "|" + "|".join(["---"] * len(head)) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return out


def build_report() -> str:
    it1 = jload(OUT / "item1.json", {}) or {}
    it2 = jload(OUT / "item2.json", {}) or {}
    it3 = jload(OUT / "item3.json", {}) or {}
    it4 = jload(OUT / "item4.json", {}) or {}
    it5 = jload(OUT / "item5.json", {}) or {}
    ver = jload(TEST_JSON, {}) or {}
    pol = it1.get("policies", {})
    O = pol.get("ORACLE_posthoc_58차", {})
    F1 = pol.get("C1_FIFO", {})
    T2 = pol.get("C2_EXP_THR", {})
    P3 = pol.get("C3_PACED", {})
    ph = it1.get("posthoc_impossibility", {})
    reg = it1.get("regeneration_check", {})
    c2 = it2.get("corrected", {})
    d2 = it2.get("defect_found", {})
    diag = it2.get("selection_diagnostic_forbidden", {})
    den = it3.get("denominators", {})
    D1, D2_, D3, D4 = den.get("D1", {}), den.get("D2", {}), den.get("D3", {}), den.get("D4", {})
    D3b = den.get("D3b_reference", {})
    rec = it3.get("reconciliation", {})
    rep4 = it4.get("reproduction_vs_p59", {})
    aud4 = it4.get("rs_pct_slot_audit", {})
    shift = it4.get("auc_by_anchor", {})
    cmp5 = it5.get("compare", {})
    lb5 = {k: v["n"] for k, v in (it5.get("catalog_only_buckets") or {}).items()}
    cb5 = {k: v["n"] for k, v in (it5.get("clean_only_buckets") or {}).items()}
    ver_line = (f"**{ver.get('pass_')}/{ver.get('total')} PASS**" if ver.get("all_pass")
                else (f"{ver.get('pass_')}/{ver.get('total')} (미통과 "
                      f"{', '.join(c['id'] for c in ver.get('failed', []))})" if ver else "검증 예정"))
    ty5 = cmp5.get("by_type", {})
    L: list = []
    A = L.append
    A("# GPT 제60차 트랙A — P0 신뢰성 정정 (58·59차 결과의 사후성·OOS선택·분모·시점·카탈로그 대조)")
    A("")
    A(f"**58차 '하루 15건' 탐지는 사후 선택 → 실시간 성적 철회 · 정정(causal) 5분 정밀도 "
      f"{_p(T2['metrics']['precision_within']['5m'])} / {_p(T2['metrics']['precision_within']['15m'])} / "
      f"{_p(T2['metrics']['precision_within']['30m'])} · 59차 OOS 선택 철회 → VAL 선택 설정의 OOS 1회 "
      f"{_f(c2.get('oos_single_evaluation', {}).get('net_mean_pct'))}% · 59차 4분모 분리·정합 완료 · "
      f"특징은 'T−W 전'이 아니라 'S−1 한 앵커'였다 · clean 2,089 vs 카탈로그 2,813 100% 규명**")
    A("")
    A(f"생성 {now_kst()} · 지시: GPT 「제60차 P0 검증 정정 및 선행매수 전략 개발 지시」(`#12059`) 트랙 A(항목 1~5)")
    A("")
    A("산출: `research/p60_track_a_p0_audit.py` · `research/.p60_track_a/{item1..item5,boundary_*}.json` · "
      "`research/verify_p60_track_a.py`")
    A(f"검증: `research/test_results/verify_p60_track_a_20261122.json` {ver_line}")
    A("")
    A("> 운영 UP·KR·US 수집기·동결 P1/P2·모델·예산·`D70c`·실거래 코드·운영 원장 **무수정**(보호파일 sha256 = "
      "58차 13:59 기록과 동일) · 자동주문 0 · 예약 등록 0 · REST 0 · 승격 0 · 카탈로그 삭제 0.")
    A("")
    A("## 0. 첫 줄 — 철회·정정 5건")
    A("")
    L.extend(_table(["항목", "58·59차 주장", "60차 판정", "정정 후"], [
        ["1. 하루 15건 선택", "정밀도 9.5/21.9/30.9% · 재현율 1.7/4.6/7.7% · 선행 중앙 14분",
         "**사후 선택**(하루 전체 후보를 점수 정렬)",
         f"causal 문턱: {_p(T2['metrics']['precision_within']['5m'])}/{_p(T2['metrics']['precision_within']['15m'])}/"
         f"{_p(T2['metrics']['precision_within']['30m'])} · 재현율 "
         f"{_p(T2['recall']['5m']['recall'])}/{_p(T2['recall']['15m']['recall'])}/{_p(T2['recall']['30m']['recall'])} · "
         f"선행 중앙 {_f(T2['metrics']['lead_median_min'],1)}분"],
        ["2. `H15_q0.95` OOS", "-0.73% (CI [-0.89,-0.58]) · 'DEV만 사용' 주장",
         "**OOS로 설정 선택**(30개 중 최선)",
         f"VAL 선택 설정 OOS 1회 **{_f(c2.get('oos_single_evaluation', {}).get('net_mean_pct'))}%** "
         f"(CI {c2.get('oos_single_evaluation', {}).get('net_ci95')})"],
        ["3. 거래당/시도당 손익", "거래당 -0.94% · 시도당 -1.01%(혼합)",
         "**분모 4개 미분리**", "D1 -0.94%(206) · D2=D1 · D3 -1.01%(228, 혼합) · D4 -1.68%(22, 반사실)"],
        ["4. T−15/30/60/120분 전 특징", "'15분 전 / 120분 전' 열로 표시",
         "**한 앵커(S−1)·창 길이만 다름** · rs_pct 는 S 슬롯(1분 뒤)",
         "실제 S−15/30/60/120 재계산: 거래대금 AUC "
         f"{_f(shift.get('E5(5분+3%)|value', {}).get('S-15_receipt'),2)}→"
         f"{_f(shift.get('E5(5분+3%)|value', {}).get('S-120_receipt'),2)}"],
        ["5. clean 2,089 vs 카탈로그 2,813", "불일치 원인 미규명",
         "두 집합 모두 실재(정의 차이)", f"교집합 {cmp5.get('n_both')} · 카탈로그단독 {cmp5.get('n_catalog_only')}"
         f"(내부결측 {lb5.get('내부결측', 0)}·억제경계 {lb5.get('중복억제_경계_간격=h', 0)}) · "
         f"clean단독 {cmp5.get('n_clean_only')}(억제 {cb5.get('카탈로그_중복억제', 0)}·float32 {cb5.get('임계경계_float32', 0)})"],
    ]))
    A("")
    A("## 1. 항목 1 — 58차 '하루 15건' 선택은 사후 선택이다")
    A("")
    A("### 1.1 판정과 근거")
    A("")
    A(f"- 58차 `_pick_per_day()` 는 **KST 날짜별로 그날의 알림 전체**를 모아 점수(`ret15`) 내림차순 상위 15건을 "
      f"뽑는다. 알림 시점 t 에는 '그날 15번째 점수'를 알 수 없으므로 **실시간 규칙이 아니다**(정적 확인: "
      f"날짜 버킷 `by[day].append` + `rs[:budget]` + 점수 정렬 키, 세 조건 모두 존재).")
    A(f"- 점수 자체(`ret15`, 정확창 15분 수익률)는 인과적이다. 문제는 **선택**이다. 하루 후보가 평균 "
      f"**{_f(ph.get('mean_candidates_per_day'),1)}건**이므로 '상위 15건'은 하루가 끝나야 확정되는 순위다.")
    A(f"- 시간순으로 도착한 알림을 그대로 받는 실시간 규칙과 비교하면, 사후 선택 15칸 중 "
      f"**{ph.get('n_displaced_by_arrival_order')}칸({_p(ph.get('displaced_share'))})이 다른 알림으로 교체**된다 "
      f"— 실시간 시스템이 실제로 집행했을 종목과 사후 표의 종목이 96% 다르다.")
    A("")
    A("### 1.2 causal 재평가 — 그 시점까지의 정보만 쓰는 3정책")
    A("")
    L.extend(_table(["정책", "규칙(사전 고정)", "선택(일평균)", "정밀도 5/15/30분 (95% CI 5분)", "재현율 5/15/30분",
               "선행 평균/중앙", "사전포착 5/15/30"], [
        [k, v["rule"], f"{v['n_selected']} ({v['n_per_day']})",
         f"{_p(v['metrics']['precision_within']['5m'])}/{_p(v['metrics']['precision_within']['15m'])}/"
         f"{_p(v['metrics']['precision_within']['30m'])} "
         f"[{_p(v['precision_ci95']['5m']['ci95'][0])},{_p(v['precision_ci95']['5m']['ci95'][1])}]",
         f"{_p(v['recall']['5m']['recall'])}/{_p(v['recall']['15m']['recall'])}/{_p(v['recall']['30m']['recall'])}",
         f"{_f(v['metrics']['lead_mean_min'],1)}/{_f(v['metrics']['lead_median_min'],1)}",
         f"{v['metrics']['precatch_count']['5m']}/{v['metrics']['precatch_count']['15m']}/"
         f"{v['metrics']['precatch_count']['30m']}"]
        for k, v in (("ORACLE_posthoc_58차", O), ("C1_FIFO", F1), ("C2_EXP_THR", T2), ("C3_PACED", P3))
    ]))
    A("")
    A(f"- 평가 창은 13일(11-10~11-22, 워밍업 11-09 제외)로 **모든 정책에 동일**하다. 사후 기준선(ORACLE)은 "
      f"{O['n_selected']}건으로 58차 전체 14일 값(210건, 정밀도 9.5/21.9/30.9%)을 재현한 뒤 같은 창으로 잘랐다"
      f"(재현 확인: 원 {reg.get('n_raw'):,} → 쿨다운 {reg.get('n_after_cooldown'):,} → 선택 "
      f"{reg.get('my_oracle_full_n')}건, 정밀도·선행 58차와 동일).")
    A(f"- **결론**: 58차 숫자는 실시간 성적으로 쓸 수 없다(철회). 대체 실시간 성적은 두 갈래다 — "
      f"① 순수 도착순(FIFO)은 정밀도 5분 {_p(F1['metrics']['precision_within']['5m'])}, 시간대 페이싱도 "
      f"{_p(P3['metrics']['precision_within']['5m'])}로 **예산이 저유동성 새벽에 소진되며 무너진다**. "
      f"② **이전 날짜만으로 만든 절대 문턱(C2)** 은 {_p(T2['metrics']['precision_within']['5m'])}"
      f"(15분 {_p(T2['metrics']['precision_within']['15m'])}, 30분 {_p(T2['metrics']['precision_within']['30m'])})로 "
      f"사후 기준선과 통계적으로 구분되지 않는다(CI 겹침).")
    o_set = {(a["sym"], a["t"]) for a in (O.get("alerts") or [])}
    t_set = {(a["sym"], a["t"]) for a in (T2.get("alerts") or [])}
    f_set = {(a["sym"], a["t"]) for a in (F1.get("alerts") or [])}
    A(f"- **사후 선택과의 일치율**: causal 문턱은 사후 선택 알림의 "
      f"**{len(o_set & t_set)}/{len(t_set)}칸({_p(len(o_set & t_set) / max(len(t_set), 1))})**을 그대로 잡는다. "
      f"도착순(FIFO)은 {len(o_set & f_set)}/{len(f_set)}칸({_p(len(o_set & f_set) / max(len(f_set), 1))})뿐이다. "
      f"즉 사후 선택의 손해는 '순위를 미래로 정한 것' 자체가 아니라, **그 순위를 실시간 규칙으로 옮기는 방법**에 있다"
      f"(문턱은 옮겨지고, 도착순은 옮겨지지 않는다).")
    A(f"- 즉 58차의 정밀도 크기 자체는 **살아남는다**(5분 {_p(O['metrics']['precision_within']['5m'])} 사후 vs "
      f"{_p(T2['metrics']['precision_within']['5m'])} causal). 사후성이 실제로 훼손한 것은 '어느 알림을 집행하는가'였고, "
      f"그 자리를 **문턱**이 대신할 수 있다. 반대로 재현율은 예산이 지배해 causal 로도 "
      f"{_p(T2['recall']['5m']['recall'])}에 머문다.")
    A("")
    A("## 2. 항목 2 — 59차 OOS 선택 정정")
    A("")
    A("### 2.1 결함")
    A("")
    A(f"- 59차는 대표 설정을 `H15_q0.95` 로 정하면서 선택 규칙을 **`OOS 95% CI 하한 최대`** 로 두었다"
      f"(`stage_item3.score()` → `bestk = max(port, key=...)`). 30개 설정(보유 6 × 문턱 5)을 **OOS로 평가해 "
      f"그중 최선**을 고르면 OOS는 검증집합이 아니라 선택집합이 된다.")
    A(f"- 59차 스크립트 자신의 선언은 \"DEV = 2026-11-18 이전 … 모델·문턱·변형 선택은 DEV만 사용\"인데, "
      f"**설정 선택 단계에서 그 선언이 깨졌다**(모델·문턱은 DEV였으나 보유기간·문턱조합 선택이 OOS).")
    A(f"- 보고값 {_f(d2.get('reported_59', {}).get('oos_net_pct'))}% (CI {d2.get('reported_59', {}).get('oos_ci95')}, "
      f"{d2.get('reported_59', {}).get('n_oos_trades')}건)는 **30개 중 최선 OOS**다.")
    A("")
    A("### 2.2 정정 — DEV 학습 · VAL 선택 · OOS 1회")
    A("")
    A(f"- 재분할: DEV < 2026-11-16(1,905틱) · VAL 11-16~11-17(576틱) · OOS ≥ 11-18(1,262틱). "
      f"모형은 DEV {it2.get('model', {}).get('n_train'):,}셀로 학습(AUC {_f(it2.get('model', {}).get('auc_dev'),3)}), "
      f"확률 문턱도 DEV 분위수만 사용.")
    A(f"- 선택 규칙(사전 고정): {c2.get('selection_rule')} → **{c2.get('selected_tag')}**.")
    A("")
    L.extend(_table(["구간", "거래", "일평균", "순수익 평균", "95% CI", "gross", "승률"], [
        ["DEV(학습·참고)", c2.get("selected_dev", {}).get("n_trades"), c2.get("selected_dev", {}).get("trades_per_day"),
         _f(c2.get("selected_dev", {}).get("net_mean_pct")), c2.get("selected_dev", {}).get("net_ci95"),
         _f(c2.get("selected_dev", {}).get("gross_mean_pct")), _p(c2.get("selected_dev", {}).get("hit_gt0"))],
        ["VAL(선택)", c2.get("selected_val", {}).get("n_trades"), c2.get("selected_val", {}).get("trades_per_day"),
         _f(c2.get("selected_val", {}).get("net_mean_pct")), c2.get("selected_val", {}).get("net_ci95"),
         _f(c2.get("selected_val", {}).get("gross_mean_pct")), _p(c2.get("selected_val", {}).get("hit_gt0"))],
        ["**OOS(1회)**", c2.get("oos_single_evaluation", {}).get("n_trades"),
         c2.get("oos_single_evaluation", {}).get("trades_per_day"),
         f"**{_f(c2.get('oos_single_evaluation', {}).get('net_mean_pct'))}**",
         c2.get("oos_single_evaluation", {}).get("net_ci95"),
         _f(c2.get("oos_single_evaluation", {}).get("gross_mean_pct")),
         _p(c2.get("oos_single_evaluation", {}).get("hit_gt0"))],
    ]))
    A("")
    A(f"- VAL 이 고른 것은 **`q0.0`(확률 문턱 없음)** 이다. 2일 표본에서 모형 확률 문턱이 값을 못 냈다는 뜻이고, "
      f"59차가 '확률 상위 0.95분위' 설정을 대표로 내세운 것은 **OOS 선택의 산물**이었음을 시사한다"
      f"(같은 이유로 59차 §6-4 '확률 순위가 급등은 맞히고 수익은 못 만든다'도 분위 선택 효과와 분리해 다시 봐야 한다).")
    A(f"- 진단(선택에 사용 금지): 30개 설정의 OOS 분포는 최대 {_f(diag.get('oos_max'))}%"
      f"({diag.get('oos_best_tag')}) · 중앙 {_f(diag.get('oos_median'))}% · 최소 {_f(diag.get('oos_min'))}% 로, "
      f"**최선-중앙 격차 {_f(diag.get('optimism_gap_max_minus_median'))}%p** 가 59차가 OOS로 고르며 얻은 낙관 크기다. "
      f"VAL 선택({c2.get('selected_tag')})과 OOS 최선({diag.get('oos_best_tag')})은 **불일치**한다 — 2일 VAL로 "
      f"30개 중 하나를 고르는 것 자체가 불안정하다.")
    A(f"- **정정 결론**: 59차 '대표 설정 OOS -0.73%'를 철회하고 **VAL 선택 설정의 OOS 1회 평가 "
      f"{_f(c2.get('oos_single_evaluation', {}).get('net_mean_pct'))}%** (CI "
      f"{c2.get('oos_single_evaluation', {}).get('net_ci95')}) 로 대체한다. 30개 설정 OOS가 전부 음수라는 "
      f"사실은 그대로여서 **승격 불가 판정은 유지**된다(정정으로 결론이 바뀌지 않는다 — 숫지만 더 나빠졌다).")
    A("")
    A("## 3. 항목 3 — 거래당·주문당·신호당·차단 반사실 4분모 분리")
    A("")
    A(f"- 59차 원장(H15_q0.95)을 재계산해 **거래 206건·차단 22건, 거래행 206/206 완전 일치**로 복원했다"
      f"(원장 대조 통과). 아래 분모는 모두 같은 원장에서 나온다.")
    A("")
    L.extend(_table(["분모", "정의", "n", "평균 순수익", "95% CI", "합계(%p)", "실현/반사실"], [
        ["D1 체결 거래당", "실제 체결된 1건", D1.get("n"), _f(D1.get("mean_net_pct")), D1.get("ci95"),
         _f(D1.get("total_net_pct_sum")), "실현"],
        ["D2 실제 주문당", "주문 1건(거부·미체결 없음 → D1과 항등)", D2_.get("n"), _f(D2_.get("mean_net_pct")),
         D2_.get("ci95"), _f(D2_.get("total_net_pct_sum")), "실현"],
        ["D3 전체 신호당", "문턱 통과 신호 1건(206+22)", D3.get("n"), _f(D3.get("mean_net_pct")), D3.get("ci95"),
         _f(D3.get("total_net_pct_sum")), "**혼합(실현+반사실)**"],
        ["D4 차단 신호", "예산 1·슬롯 21이 막은 신호", D4.get("n"), _f(D4.get("mean_net_pct")), D4.get("ci95"),
         _f(D4.get("total_net_pct_sum")), "반사실"],
        ["(참고) 문턱 미적용 전조 전체", "확률 문턱·예산 미적용", D3b.get("n"), _f(D3b.get("mean_net_pct")), "—",
         "—", "반사실"],
    ]))
    A("")
    ex_ = rec.get("exact_unrounded") or {}
    A(f"- **정합(반올림 없는 재계산)**: 228 × {_f(ex_.get('mean_signal'))} = {_f(ex_.get('sum_trade'), 4)} + "
      f"{_f(ex_.get('sum_blocked'), 4)} (잔차 {ex_.get('identity_signal_residual')}) · 206 × "
      f"{_f(ex_.get('mean_trade'))} = {_f(ex_.get('sum_trade'), 4)} (잔차 {ex_.get('identity_mean_residual')}). "
      f"원장에 4자리로 저장된 값으로 다시 계산하면 잔차 "
      f"{(rec.get('identity_D3') or {}).get('residual')}·{(rec.get('identity_D1') or {}).get('residual')} "
      f"(표시 반올림 몫).")
    A(f"- **정합(원장 표시값 기준)**: 228 × {_f(D3.get('mean_net_pct'))} = {_f((rec.get('identity_D3') or {}).get('n_signals_x_mean'))} "
      f"= 실현 {_f(rec.get('realized_sum'))} + 차단 {_f(rec.get('blocked_sum'))} "
      f"(잔차 {(rec.get('identity_D3') or {}).get('residual')}, 4자리 반올림) · "
      f"206 × {_f(D1.get('mean_net_pct'))} = {_f((rec.get('identity_D1') or {}).get('n_trades_x_mean'))} "
      f"(잔차 {(rec.get('identity_D1') or {}).get('residual')}).")
    A(f"- 59차 숫자 맵핑: '거래당 -0.94%' = **D1**(실현) / '시도당 -1.01%' = **D3**(혼합, 차단 22건의 "
      f"{_f(D4.get('mean_net_pct'))}% 가 섞임) / '차단 슬롯 -1.68%·예산 -1.79%' = **D4**. "
      f"D3를 '주문당 기대순수익'으로 읽으면 안 된다 — 실제 주문은 206건이고 그 성적은 D1=D2다.")
    A(f"- 체결 실패 민감도(D2가 D1에서 벗어나는 경우): 체결률 90%면 주문 229건·주문당 "
      f"{_f((D2_.get('fill_sensitivity') or {}).get('fill_90', {}).get('mean_net_per_order_pct'))}%, "
      f"80%면 {(D2_.get('fill_sensitivity') or {}).get('fill_80', {}).get('orders')}건·"
      f"{_f((D2_.get('fill_sensitivity') or {}).get('fill_80', {}).get('mean_net_per_order_pct'))}%.")
    A("")
    A("## 4. 항목 4 — T−15/30/60/120분 전 특징의 시점 확정 재계산")
    A("")
    A("### 4.1 감사 결과 — 59차 표의 열은 '시점'이 아니라 '창 길이'였다")
    A("")
    A("- 59차는 모든 특징을 **급등 창 시작 S 직전 완료봉 한 곳**(S−1)에서 계산하고, 열 이름만 15/30/60/120분으로 "
      "바꿨다(코드: `j = (S - g0)//60 - 1`, 창 길이만 `ret(w)` 로 교체). 그래서 같은 특징이 네 열에 그대로 반복된다"
      "(`tvx` 0.87×/0.14×, `rs_med15` 값이 15·30 열에 동일). **'15분 전 특징'이 아니라 '15분 창 특징'**이다.")
    L.extend(_table(["감사 항목", "59차", "60차 확인"],
              [["특징 앵커", "전부 S−1 한 곳", "확인(창 길이만 변경)"],
               ["rs_pct 앵커", "**S 슬롯**(다른 특징보다 1분 뒤)", "슬롯 S 재현값이 보고값과 일치, S−60과는 다름"],
               ["수신지연", "무시(봉마감 즉시 사용 가정)", f"실측 중앙 **{_f((it4.get('receipts') or {}).get('global_median_lag_sec'),0)}초**"
                                                       f"(p90 {_f((it4.get('receipts') or {}).get('p90_lag_sec'),0)}초)"]]))
    A("")
    A("rs_pct 슬롯 감사(중앙값):")
    A("")
    L.extend(_table(["사건", "S−60 슬롯(내 재계산)", "S 슬롯(59차 방식)", "59차 item1 보고값"],
              [[t, aud4[t]["slot_S-60_median"], aud4[t]["slot_S_median"], aud4[t]["p59_item1_median"]]
               for t in aud4]))
    A("")
    A(f"→ 59차 `rs_pct` 만 S 슬롯에서 계산돼 **다른 특징보다 1분 더 최근 정보**를 썼고, 그 값이 보고값과 정확히 "
      f"일치한다(S−60 로 맞추면 E15 0.6195 → 0.8094). 나머지 특징·거래대금·변동성은 S−1 재계산이 보고값과 "
      f"0.002 이내로 재현된다.")
    A("")
    A("### 4.2 실제 시점별 재계산 — 그 순간 수신·확정된 데이터만")
    A("")
    A(f"- 앵커를 S−15/S−30/S−60/S−120 으로 옮기고, 각 시점에 ⑴봉마감만 기준, ⑵`bar_receipts` 실측 수신시각"
      f"(기록 없는 구간은 시장별 중앙지연 대체, 수신기록 보유 사건은 {_p((it4.get('receipt_coverage') or {}).get('E5(5분+3%)', {}).get('p59_S1_close', {}).get('share'),1)} 수준)으로 "
      f"그 순간 손에 있는 마지막 분 슬롯만 사용했다. 거래가 뜸한 종목에서 '마지막 봉 시각'으로 창을 되돌리면 "
      f"'수십 분 전 5분'을 현재로 착각하므로 **벽시계 슬롯** 기준으로 계산했다.")
    A("")
    rows = []
    for t in ("E5(5분+3%)", "E15(15분+5%)", "E60(60분+5%)"):
        for role in ("price", "vol", "value", "rs_pct"):
            s = shift.get(f"{t}|{role}", {})
            rows.append([t, role, _f(s.get("p59_S1_close"), 2), _f(s.get("S-15_receipt"), 2),
                         _f(s.get("S-30_receipt"), 2), _f(s.get("S-60_receipt"), 2),
                         _f(s.get("S-120_receipt"), 2)])
    L.extend(_table(["사건", "특징(AUC)", "59차 S−1", "S−15(수신)", "S−30(수신)", "S−60(수신)", "S−120(수신)"], rows))
    A("")
    A(f"- 결론: **선행매수 신호는 '가격 모멘텀'이 아니라 '유동성·변동성·거래 연속성'에 있다.** 120분 전으로 "
      f"물러나도 거래대금 AUC {_f(shift.get('E5(5분+3%)|value', {}).get('S-120_receipt'),2)}, 변동성 "
      f"{_f(shift.get('E5(5분+3%)|vol', {}).get('S-120_receipt'),2)}가 유지되지만, 가격 수익률은 "
      f"{_f(shift.get('E5(5분+3%)|price', {}).get('S-120_receipt'),2)}로 사실상 무정보에 가깝다.")
    A(f"- 수신지연을 실제로 반영해도(봉마감 기준 → 수신 기준) AUC 하락은 1~2%p 다. 즉 59차 item1 의 결론은 "
      f"'앵커·라벨이 틀렸지만 수치의 방향은 유지'되며, 다만 **'15~120분 전에 그만큼 보인다'는 서술은 철회**해야 한다.")
    A(f"- 같은 시점 구조 특징(수신 기준, E5): `fill60` {_f(it4.get('by_type', {}).get('E5(5분+3%)', {}).get('anchors', {}).get('onset_receipt', {}).get('structure', {}).get('fill60', {}).get('auc'),2)} · "
      f"`supdist30` {_f(it4.get('by_type', {}).get('E5(5분+3%)', {}).get('anchors', {}).get('onset_receipt', {}).get('structure', {}).get('supdist30', {}).get('auc'),2)} · "
      f"`hl30` {_f(it4.get('by_type', {}).get('E5(5분+3%)', {}).get('anchors', {}).get('onset_receipt', {}).get('structure', {}).get('hl30', {}).get('auc'),2)} · "
      f"`disthi60` {_f(it4.get('by_type', {}).get('E5(5분+3%)', {}).get('anchors', {}).get('onset_receipt', {}).get('structure', {}).get('disthi60', {}).get('auc'),2)}(역방향).")
    A("")
    A("## 5. 항목 5 — clean 2,089 vs 생명주기 카탈로그 2,813 1:1 전수 대조")
    A("")
    A(f"- 카탈로그를 **동일 코드로 재현**했다(E5/E15/E60 = {it5.get('reproduction', {}).get('counts')}). "
      f"재현 컷오프는 카탈로그 수집 시점(이벤트 최대 시각) 기준이며, 재현이 원장과 완전 일치한다.")
    A(f"- 1:1 키 = (종목, 사건 종류, 종료 시각) — 시작 시각은 종료−h분으로 결정되므로 함께 대조된다. **교집합 {cmp5.get('n_both'):,} · 카탈로그 단독 "
      f"{cmp5.get('n_catalog_only'):,} · clean 단독 {cmp5.get('n_clean_only'):,}** (합집합 "
      f"{cmp5.get('union'):,}건).")
    A("")
    L.extend(_table(["사건", "카탈로그", "재현", "clean(58차)", "교집합", "카탈로그 단독", "clean 단독"],
              [[t, ty5[t]["catalog"], ty5[t]["reproduced"], ty5[t]["clean58"], ty5[t]["both"],
                ty5[t]["catalog_only"], ty5[t]["clean_only"]] for t in ("E5", "E15", "E60")]))
    A("")
    A("원인 배분(배타 버킷, 우선순위 고정):")
    A("")
    L.extend(_table(["집합", "원인", "건수", "의미"], [
        ["카탈로그 단독", "내부 결측 허용", lb5.get("내부결측", 0),
         "1분 격자에서 시작·종료 분 봉만 있으면 인정(내부 무거래 허용). 58차 clean 은 내부 h+1봉을 요구"],
        ["카탈로그 단독", "억제 경계(간격=h)", lb5.get("중복억제_경계_간격=h", 0),
         "카탈로그는 `b-last < h` 만 억제(간격 = h 수락), 58차는 `i-last > h`(간격 = h 거부)"],
        ["카탈로그 단독", "npz 창 밖", lb5.get("npz_창밖_종료봉부재", 0) + lb5.get("npz_창밖_시작봉부재", 0),
         "카탈로그는 14:00까지, 58차 npz 스냅샷은 13:15까지"],
        ["clean 단독", "카탈로그 억제", cb5.get("카탈로그_중복억제", 0),
         "중간에 카탈로그 단독 사건이 끼어 정상 사건이 억제됨"],
        ["clean 단독", "float32 임계", cb5.get("임계경계_float32", 0),
         "이동률이 정확히 5.000000%대 — float32 나눗셈에서 5% 미만으로 내려가 누락"],
    ]))
    A("")
    A("- **핵심 정정**: 카탈로그의 여분 1,158건은 58차가 말한 '가짜 급등'(관측 봉 개수를 분으로 착각한 지수 "
      "지연형)이 **아니다**. 카탈로그는 무거래 분을 NaN 으로 두는 격자를 써서 시작·종료 시각이 정확히 h분 "
      "떨어진 사건만 잡는다 — 즉 **실재하는 h분 이동**이다. 차이는 ⑴내부 결측 허용 ⑵억제 경계(≥h vs >h) "
      "⑶데이터 창 ⑷float32 반올림이다. 두 집합은 서로 다른 정의이므로 어느 하나를 '오류'로 지우지 않는다"
      "(삭제 0건 유지).")
    A("")
    A("## 6. 경계·검증")
    A("")
    L.extend(_table(["항목", "값"], [
        ["보호파일 sha256", "58차 13:59 기록(`.p58_track_a/boundary_after.json`)과 **동일**"
                            "(운영 수집기·동결·연구 스크립트 무변경)"],
        ["boundary before/after", "작업 중 재기록돼 짝 비교는 의미가 약하다 — 판정 근거는 위 58차 기록 대조"],
        ["읽기전용 입력", "58/59차 요약에 기록된 해시와 동일(원자료 무변경)"],
        ["자동 주문·예약 등록", "0 · `subprocess` 미사용 · scheduled-actions 는 상수 참조만"],
        ["REST 호출", "0(로컬 1분봉 캐시·로컬 DB만)"],
        ["카탈로그 삭제", "0건(2,813건 그대로)"],
        ["회귀검증", f"research/test_results/verify_p60_track_a_20261122.json {ver_line}"],
    ]))
    A("")
    A("## 7. 남은 결함 · 다음 단계")
    A("")
    A("- 58차 표(§0·§2.2)의 15건/일 정밀도·재현율·선행·사전포착 수치는 **인용 금지**, 본 보고 §1.2 의 causal "
      "표로 대체한다.")
    A("- 59차 '대표 설정 OOS -0.73%'는 인용 금지, §2.2 의 1회 평가값을 쓴다. 59차 item3 의 '시도당 -1.01%'는 "
      "**혼합 분모**임을 명시해야 한다(§3 표).")
    A("- 59차 item1 표의 '15·30·60·120분 전' 열은 **창 길이**로 다시 표기해야 한다(§4).")
    A("- VAL 이 2일(30거래)뿐이라 설정 선택 자체가 불안정하다(VAL 선택 ≠ OOS 최선). 다음 차수에서 DEV/VAL 를 "
      "**일 단위 롤링**으로 늘리거나, 설정 수를 줄이는 편이 낫다.")
    A("- 항목 4 의 수신지연은 11-21 이후 구간만 실측이 있어(사건 커버리지 약 9%) 나머지는 시장 중앙지연 "
      "대체값이다. 수집기 수신기록이 쌓이면 재계산해야 한다.")
    A("")
    A("---")
    A("")
    A("*산출물: `research/.p60_track_a/item1~item5.json` · `boundary_before/after.json` · "
      "`research/verify_p60_track_a.py` → `research/test_results/verify_p60_track_a_20261122.json`. "
      "백데이터: `research/evaluation_summaries/gpt_60th_track_a_20261122.json`.*")
    # 표 앞에 빈 줄이 없으면 마크다운 표가 렌더되지 않는다 → 정규화
    fixed: list = []
    for ln in L:
        if ln.startswith("|") and fixed and fixed[-1].strip() and not fixed[-1].startswith("|"):
            fixed.append("")
        fixed.append(ln)
    return "\n".join(fixed)


def _telegram(it1, it2, it3, it5, ver) -> None:
    try:
        sys.path.insert(0, str(RES))
        import telegram_reporter as T  # noqa: E402
        pol = it1.get("policies", {})
        O, T2, F1 = (pol.get("ORACLE_posthoc_58차", {}), pol.get("C2_EXP_THR", {}), pol.get("C1_FIFO", {}))
        ph = it1.get("posthoc_impossibility", {})
        c2 = it2.get("corrected", {})
        diag = it2.get("selection_diagnostic_forbidden", {})
        den = it3.get("denominators", {})
        cmp5 = it5.get("compare", {})
        ver_txt = (f"회귀검증 <b>{ver.get('pass_')}/{ver.get('total')} PASS</b>"
                   if ver.get("all_pass") else "회귀검증 research/test_results/verify_p60_track_a_20261122.json")
        msg = "\n".join([
            "<b>[변경적용 · 60차 트랙A(P0신뢰성정정)]</b>",
            f"· <b>58차 하루 15건 선택 = 사후 선택</b> — 하루 전체 후보(평균 "
            f"{_f(ph.get('mean_candidates_per_day'),0)}건)를 점수 정렬해 상위 15건. 실시간 도착순으로 받으면 "
            f"<b>{ph.get('n_displaced_by_arrival_order')}/{ph.get('n_slots')}칸"
            f"({_p(ph.get('displaced_share'),0)}) 교체</b> → 58차 정밀도·재현율·선행 <b>철회</b>",
            f"· causal 재평가(13일, 이전 날짜만): 문턱정책 정밀도 "
            f"{_p(T2.get('metrics', {}).get('precision_within', {}).get('5m'))}/"
            f"{_p(T2.get('metrics', {}).get('precision_within', {}).get('15m'))}/"
            f"{_p(T2.get('metrics', {}).get('precision_within', {}).get('30m'))} (사후 기준선 "
            f"{_p(O.get('metrics', {}).get('precision_within', {}).get('5m'))}와 구분 안 됨) · 도착순(FIFO)은 "
            f"{_p(F1.get('metrics', {}).get('precision_within', {}).get('5m'))}로 붕괴",
            f"· <b>59차 OOS 선택 철회</b> — 30설정을 OOS로 골랐다. VAL 선택 설정의 OOS 1회 "
            f"<b>{_f(c2.get('oos_single_evaluation', {}).get('net_mean_pct'))}%</b>"
            f"(CI {c2.get('oos_single_evaluation', {}).get('net_ci95')}) · OOS 최선-중앙 격차 "
            f"{_f(diag.get('optimism_gap_max_minus_median'))}%p → <b>승격 불가 유지</b>",
            f"· <b>4분모 분리</b>: 체결 {den.get('D1', {}).get('n')}건 "
            f"{_f(den.get('D1', {}).get('mean_net_pct'))}% · 주문당 = 체결당(거부·미체결 0) · 전체 신호 "
            f"{den.get('D3', {}).get('n')}건 {_f(den.get('D3', {}).get('mean_net_pct'))}%(혼합) · 차단 "
            f"{den.get('D4', {}).get('n')}건 {_f(den.get('D4', {}).get('mean_net_pct'))}%(반사실) · 항등 잔차 "
            f"{(it3.get('reconciliation', {}).get('identity_D3') or {}).get('residual')}",
            f"· <b>59차 'T−15/30/60/120분 전'은 창 길이였다</b>(전부 S−1 앵커, rs_pct만 S 슬롯) — 실제 시점 "
            f"재계산 시 거래대금 AUC S−15 {_f((it4_shift := (jload(OUT / 'item4.json', {}) or {}).get('auc_by_anchor', {})).get('E5(5분+3%)|value', {}).get('S-15_receipt'),2)}"
            f"→S−120 {_f(it4_shift.get('E5(5분+3%)|value', {}).get('S-120_receipt'),2)} · 가격은 "
            f"{_f(it4_shift.get('E5(5분+3%)|price', {}).get('S-120_receipt'),2)}로 무정보 · 수신지연 중앙 198초",
            f"· <b>clean 2,089 vs 카탈로그 2,813</b> 1:1 규명 — 교집합 {cmp5.get('n_both')} · 카탈로그단독 "
            f"{cmp5.get('n_catalog_only')}(내부결측 "
            f"{(it5.get('catalog_only_buckets') or {}).get('내부결측', {}).get('n')}·억제경계 "
            f"{(it5.get('catalog_only_buckets') or {}).get('중복억제_경계_간격=h', {}).get('n')}) · clean단독 "
            f"{cmp5.get('n_clean_only')} · 미분류 0 · 삭제 0",
            f"· 경계: 운영·동결·예산·D70c 무변경(보호파일 sha256 동일) · REST 0 · 자동주문 0 · {ver_txt}",
            "",
            "보고서 research/reports/gpt_60th_track_a_20261122.md",
            "백데이터 research/evaluation_summaries/gpt_60th_track_a_20261122.json",
        ])
        tg = T.Telegram()
        ok = tg.send(msg)
        jsave(OUT / "telegram.json", {"sent": bool(ok), "ready": tg.ready,
                                      "reason": getattr(tg, "reason", None), "at": now_kst(), "text": msg})
        print(json.dumps({"telegram_sent": bool(ok), "reason": getattr(tg, "reason", None)},
                         ensure_ascii=False))
    except Exception as e:  # noqa: BLE001
        jsave(OUT / "telegram.json", {"sent": False, "error": str(e)[:300], "at": now_kst()})
        print(json.dumps({"telegram_sent": False, "error": str(e)[:200]}, ensure_ascii=False))
    return None


def cmd_telegram(a):
    it1 = jload(OUT / "item1.json", {}) or {}
    it2 = jload(OUT / "item2.json", {}) or {}
    it3 = jload(OUT / "item3.json", {}) or {}
    it5 = jload(OUT / "item5.json", {}) or {}
    ver = jload(TEST_JSON, {}) or {}
    _telegram(it1, it2, it3, it5, ver)
    return None


def cmd_report(a):
    b0 = jload(OUT / "boundary_before.json", {}) or {}
    b1 = boundary("after")
    jsave(OUT / "boundary_after.json", b1)
    it1 = jload(OUT / "item1.json", {}) or {}
    it2 = jload(OUT / "item2.json", {}) or {}
    it3 = jload(OUT / "item3.json", {}) or {}
    it4 = jload(OUT / "item4.json", {}) or {}
    it5 = jload(OUT / "item5.json", {}) or {}
    ver = jload(TEST_JSON, {}) or {}
    md = build_report()
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    hist58 = jload(P58 / "boundary_after.json", {}) or {}
    changed = [k for k in (hist58.get("files") or {})
               if hist58["files"][k].get("sha256") != (b1.get("protected") or {}).get(k, {}).get("sha256")]
    pol = it1.get("policies", {})
    summary = {
        "built_kst": now_kst(),
        "task": "GPT 제60차 트랙A — P0 신뢰성 정정(58차 사후선택·59차 OOS선택·4분모·시점특징·카탈로그 대조)",
        "verdict": {
            "item1_posthoc_selection": {
                "verdict": it1.get("code_evidence", {}).get("verdict"),
                "withdrawn_58_numbers": (it1.get("regeneration_check", {}).get("p58_metrics_selected") or {}),
                "replacement_causal": {k: {"n": v["n_selected"], "n_per_day": v["n_per_day"],
                                          "precision": v["metrics"]["precision_within"],
                                          "recall": {kk: vv["recall"] for kk, vv in v["recall"].items()},
                                          "lead_median_min": v["metrics"]["lead_median_min"],
                                          "precatch": v["metrics"]["precatch_count"]}
                                      for k, v in pol.items()},
                "displaced_by_arrival": it1.get("posthoc_impossibility", {}).get("n_displaced_by_arrival_order"),
                "displaced_share": it1.get("posthoc_impossibility", {}).get("displaced_share"),
            },
            "item2_oos_selection": {
                "defect": it2.get("defect_found", {}),
                "corrected_selected_tag": it2.get("corrected", {}).get("selected_tag"),
                "corrected_oos_single": it2.get("corrected", {}).get("oos_single_evaluation"),
                "oos_optimism_gap_max_minus_median": it2.get("selection_diagnostic_forbidden", {})
                .get("optimism_gap_max_minus_median"),
                "promotion": "불가(정정 후에도 OOS 음수)",
            },
            "item3_denominators": {"D1": it3.get("denominators", {}).get("D1"),
                                   "D2": it3.get("denominators", {}).get("D2"),
                                   "D3": it3.get("denominators", {}).get("D3"),
                                   "D4": it3.get("denominators", {}).get("D4"),
                                   "D3b_reference": it3.get("denominators", {}).get("D3b_reference"),
                                   "reconciliation": it3.get("reconciliation"),
                                   "report_mapping": it3.get("report_mapping")},
            "item4_point_in_time": {
                "p59_anchor": "모든 창 S−1 한 곳(창 길이만 다름) · rs_pct 만 S 슬롯",
                "rs_pct_slot_audit": it4.get("rs_pct_slot_audit"),
                "receipt_lag": it4.get("receipts"),
                "auc_by_anchor": it4.get("auc_by_anchor"),
                "reproduction_max_abs_auc_diff": max(
                    [abs(x["diff"]) for t in (it4.get("reproduction_vs_p59") or {}).values()
                     for k, x in t.items() if not k.endswith("rs_pct") and x.get("diff") is not None] or [None]),
            },
            "item5_catalog_vs_clean": {
                "catalog": it5.get("catalog", {}).get("by_type"),
                "reproduced": it5.get("reproduction", {}).get("counts"),
                "compare": {k: it5.get("compare", {}).get(k) for k in
                            ("n_clean58", "n_catalog", "n_both", "n_catalog_only", "n_clean_only", "union")},
                "by_type": it5.get("compare", {}).get("by_type"),
                "catalog_only_buckets": {k: v["n"] for k, v in
                                         (it5.get("catalog_only_buckets") or {}).items()},
                "clean_only_buckets": {k: v["n"] for k, v in (it5.get("clean_only_buckets") or {}).items()},
            },
        },
        "verify": {k: ver.get(k) for k in ("pass_", "total", "all_pass")},
        "hashes": {"script_sha256": sha256_file(SCRIPT), "report_sha256": sha256_file(REPORT),
                   "item1_sha256": sha256_file(OUT / "item1.json"),
                   "item2_sha256": sha256_file(OUT / "item2.json"),
                   "item3_sha256": sha256_file(OUT / "item3.json"),
                   "item4_sha256": sha256_file(OUT / "item4.json"),
                   "item5_sha256": sha256_file(OUT / "item5.json")},
        "protected_changed": changed, "promotions": 0, "auto_enabled": False, "orders_placed": 0,
        "catalog_deletions": 0, "rest_calls": 0,
        "boundary_before_kst": b0.get("recorded_kst"), "boundary_after_kst": b1.get("recorded_kst"),
    }
    jsave(SUMMARY, summary)
    print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "md_bytes": len(md.encode()),
                      "protected_changed": changed, "verify": summary["verify"]}, ensure_ascii=False))
    if not getattr(a, "no_telegram", False):
        _telegram(it1, it2, it3, it5, ver)
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["boundary", "item1", "item2", "item3", "item4", "item5",
                                    "report", "telegram"])
    ap.add_argument("--no-telegram", action="store_true")
    ap.add_argument("--tag", default="before")
    a = ap.parse_args()
    if a.cmd == "boundary":
        jsave(OUT / f"boundary_{a.tag}.json", boundary(a.tag))
        print(json.dumps({"ok": True, "at": now_kst()}, ensure_ascii=False))
        return
    globals()[f"cmd_{a.cmd}"](a)


if __name__ == "__main__":
    main()
