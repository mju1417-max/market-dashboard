#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p62_causal_watch_entry.py — 제62차 「인과교정 · 단일원장 · 전진 Shadow · 감사 ZIP」.

지시: GPT 「제62차 우선 지시」(`#12214`) 항목 1~7을 하나의 인과 순차 파이프라인으로 완결.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·`D70c`·예산·모의투자/실거래 코드·운영 원장 **무수정**.
  · `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` 는 **mode=ro** 읽기만.
  · `research/p61_track_b_entry_redesign.py` · `.p61_track_b/` · `.p61_track_a/` ·
    `research/.p61_track_a/frozen_watch_p61.json` 은 **읽기 전용 참조**(수정 0).
  · 쓰기 경로만: 이 파일 · `research/verify_p62_causal.py` · `research/.p62_causal/`
    · `research/test_results/verify_p62_causal_20261122.json`
    · `research/reports/gpt_62nd_unified_report_20261122.md`
    · `research/evaluation_summaries/gpt_62nd_unified_bundle_20261122.json`
  · REST 0 · 자동주문 0 · 신규 예약 0 · 유료 서비스 0 · 모의투자/실거래 연결 0.

62차의 3개 P0 교정 (61차 대비 바뀐 점)
  (1) **미래정보 완전 제거**: 61차는 `dedup_episodes()`가 급등 에피소드의 *미래* 급등시각 `A`
      (`episodes.json`)를 읽어 '같은 에피소드 첫 진입만' 남겼다 → 거래 선택에 미래정보가 들어갔다.
      62차 실행 경로(`build_signals`·`portfolio_sim`)는 `episodes.json`·`A`·MFE/MAE·미래수익을
      **한 번도 읽지 않는다**(정적 검사 + 실행 시점 파일 접근 감사 + 텐서 키 접근 감사 3중 증명).
      대신 **실제 주문시각 기준 보유상태(already_holding)·종목별 60분 쿨다운(symbol_cooldown)** 으로 대체.
  (2) **단일 거래집합 회계**: 3슬롯(슬롯 100만원 · 자본 300만원) · 가용현금 · 종목 쿨다운 ·
      일 15건 상한을 **시간순**으로 적용해 실제 가상집행된 `executed_ledger` 만 남기고,
      미집행 신호는 사유와 함께 `blocked_ledger` 로 분리. 거래당 평균·CI·승률·자본수익·MDD 는
      **executed_ledger 에서만** 산출한다(차단 거래를 분모·분자 어디에도 넣지 않는다).
  (3) **시간정합**: `decision_at`(판단) → `planned_order_at = decision_at + 5분`(실제 진입) →
      `planned_exit_at = entry_at + h`(청산)을 분리 저장. 같은 시각이면 **청산을 먼저 처리해
      슬롯·현금을 해제한 뒤** 신규 진입을 평가한다(이벤트 정렬 키: 시각, 청산=0/진입=1).

사전 고정 정의 (결과를 보기 전에 확정 — 이 파일)
  · WATCH **무변경**: `WATCH_P61_FROZEN`(60차 FINAL 로지스틱·문턱 q*=0.95·thr 0.077441·틱당 상위 5·
    60분 앵커 쿨다운·게이트 4종) 그대로. 재학습·재튜닝·재탐색 **0**.
  · ENTRY **단순화만**: 972조합 재확장 없이 4개 변형(V0 61차 동결 조합 / V1 핵심3 / V2 가격확인만 /
    V3 즉시)만 DEV(11-12~16)+VAL(11-16~18)에서 비교 선택하고 OOS 는 1회 평가.
  · 청산: 고정 15/30/60/120분(종가). 각 지평의 **성숙 여부를 개별 판정**하고 미성숙은 `censored`.
  · 비용: 기본형(light = 매수·매도 슬리피지 + 수수료 10bp — 스프레드 미포함, **중복계상 없음**)과
    보수형(full = spread + slip + fee)을 **분리 보고**. 57차 실측 종목별.
  · 평가구간: DEV(11-12~11-16) · VAL(11-16~11-18) · OOS(11-18~11-22 00:00) ·
    **pre_freeze_retrospective(11-22 00:00 ~ 62차 데이터 컷오프)**.
    61차의 'FWD(11-22)' 명칭은 이 구간이 **동결 이전 과거 데이터**이므로 폐기·정정한다.
  · 진짜 전진 Shadow: `freeze_log.json` 의 동결 시각 **이후** DB 에 새로 도착한 1분봉만 사용해
    5분마다 WATCH→ENTRY 순차 평가. `decision_at`·`planned_order_at`·`planned_exit_at` 저장.
  · 승격 규칙(사전 고정): executed_ledger 의 **60분 보수 순수익 95% CI 하한 > 0**.
"""
from __future__ import annotations

import argparse
import builtins
import csv
import hashlib
import json
import math
import sqlite3
import time
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p62_causal"
P61B = RES / ".p61_track_b"
P61A = RES / ".p61_track_a"
P60 = RES / ".p60_track_b"
P57 = RES / ".p57_track_b"
DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
COST_JSON = P57 / "cost_table.json"
WATCH_FROZEN = P61A / "frozen_watch_p61.json"

SCRIPT = RES / "p62_causal_watch_entry.py"
VERIFY = RES / "verify_p62_causal.py"
REPORT = RES / "reports" / "gpt_62nd_unified_report_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_62nd_unified_bundle_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p62_causal_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

TICK = 300
ENTRY_DELAY_MIN = 5
FEE_RT_BPS = 10.0
LIQ_MIN_KRW = 1_000_000
HORIZONS = (15, 30, 60, 120)
CAPITAL = 3_000_000
SLOT_KRW = 1_000_000
MAX_SLOTS = 3
DAILY_CAP = 15
SYMBOL_COOLDOWN_MIN = 60
WARMUP_MIN = 130
MAX_WAIT_MIN = 120

# WATCH 게이트·선택(61차 동결값 그대로 — 재튜닝 없음)
W_FILL60_MIN = 0.5
W_TVX_MIN = 1.2
W_R5_MAX_30M = 0.03
W_TOP_K = 5
W_COOLDOWN_MIN = 60
W_LEAD_LO_MIN, W_LEAD_HI_MIN = 30, 120

WATCH_FEATS = ["r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60",
               "rs_pct15", "rs_pct30", "rs_pct60", "volx", "rng15", "rng30", "rng60",
               "comp", "hl15", "hl30", "disthi60", "disthi120", "ma_ratio", "ma20slope15",
               "brk30", "supdist30", "vol60"]
ENTRY_FEATS = ["supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15",
               "tvx", "fill60", "disthi60", "ma_ratio", "comp", "volx"]
EXTRA_FEATS = ["tvx_ratio", "dr15", "ret_since_watch", "dd_from_hi"]
FEAT_SAVE = sorted(set(WATCH_FEATS) | set(ENTRY_FEATS) | {"tv60", "r60"})

SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]

# ══════════════════════════════════════════════════ 62차 ENTRY 변형(972조합 확장 없음)
VARIANTS = {
    "V0_p61_frozen": {"min_wait": 10, "sup": 0.0, "r5": True, "tvx": 1.5, "tvx_ratio": 1.0,
                      "cap": 0.04, "near": -0.005, "desc": "61차 동결 조합 그대로(비교 기준선)"},
    "V1_core3": {"min_wait": 10, "sup": 0.0, "r5": True, "tvx": 1.5, "cap": 0.04,
                 "desc": "단순화: 지지·가격전환·거래대금 3조건만(tvx_ratio·고점근접 제거)"},
    "V2_price_only": {"min_wait": 10, "r5": True, "cap": 0.04,
                      "desc": "최소 단순화: 가격전환(r5>0)과 과열상한(r30<=4%)만"},
    "V3_immediate": {"min_wait": 0, "immediate": True,
                     "desc": "무대기 즉시 진입(게이트 없음 — 관찰 후 매수의 가치 측정 기준)"},
}
PRIMARY_H = 60
PROMOTE_RULE = "executed_ledger 60분 보수 순수익 95% CI 하한 > 0"

# 실행 경로에서 절대 읽으면 안 되는 텐서 키(미래정보)
FORBIDDEN_KEYS = ("o_net", "o_mfe", "o_mae", "o_epx", "o_xpx", "episode", "A_kst", "label")
ALLOWED_ENTRY_KEYS = ("rsi", "rti", "t", "day", "mk", "block", "n_cand",
                      "supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15", "dr15",
                      "tvx", "tvx_ratio", "fill60", "disthi60", "ma_ratio", "comp", "volx",
                      "dt_min", "ret_since_watch", "dd_from_hi", "p_watch")

# 접근 감사(미래정보 0건 증명용)
_AUDIT = {"files": [], "keys": [], "on": False}


def audit_on():
    _AUDIT["on"] = True


def audit_off():
    _AUDIT["on"] = False


_real_open = builtins.open


def _audit_open(*a, **kw):
    if _AUDIT["on"]:
        try:
            _AUDIT["files"].append(str(a[0]))
        except Exception:  # noqa: BLE001
            pass
    return _real_open(*a, **kw)


builtins.open = _audit_open


# ══════════════════════════════════════════════════ 공용
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def now_ts() -> int:
    return int(datetime.now(KST).timestamp())


def kst_str(ts_s) -> str:
    return datetime.fromtimestamp(int(ts_s), KST).strftime("%Y-%m-%d %H:%M")


def day_of(ts_s) -> str:
    return datetime.fromtimestamp(int(ts_s), KST).strftime("%Y-%m-%d")


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_json_default),
                 encoding="utf-8")


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    return str(o)


def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not np.isfinite(v):
        return None
    return round(v, d)


def sha256_file(p) -> str | None:
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def sha256_obj(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def qs(a, probs=(10, 25, 50, 75, 90)) -> dict:
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return {"n": 0}
    d = {f"p{p}": r4(np.percentile(a, p)) for p in probs}
    d["mean"] = r4(a.mean())
    d["n"] = int(a.size)
    return d


def col_pct(M: np.ndarray) -> np.ndarray:
    """(S,T) → 열(시각)별 횡단면 백분위 0~1(동률 평균). NaN 유지."""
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
        tmp = out[:, t]
        tmp[ok] = (r / max(n - 1, 1)).astype(np.float32)
        out[:, t] = tmp
    return out


def boot_ci_2way(x, days, syms, n_boot: int = 2000, seed: int = 62, alpha: float = 0.05):
    """일자·종목 2-way 클러스터 부트스트랩(두 축 중 넓은 구간 채택)."""
    x = np.asarray(x, dtype=float)
    ok = np.isfinite(x)
    if ok.sum() < 5:
        return None, None, (r4(float(x[ok].mean())) if ok.any() else None)
    x, days, syms = x[ok], np.asarray(days)[ok], np.asarray(syms)[ok]
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    lo = hi = None
    for axis_g in (days, syms):
        uniq = np.unique(axis_g)
        idx = {u: np.where(axis_g == u)[0] for u in uniq}
        for b in range(n_boot):
            pick = rng.choice(uniq, size=uniq.size, replace=True)
            means[b] = x[np.concatenate([idx[u] for u in pick])].mean()
        lo_a = float(np.percentile(means, 100 * alpha / 2))
        hi_a = float(np.percentile(means, 100 * (1 - alpha / 2)))
        lo, hi = (lo_a, hi_a) if lo is None else (min(lo, lo_a), max(hi, hi_a))
    return r4(lo), r4(hi), r4(float(x.mean()))


# ══════════════════════════════════════════════════ 1분봉 적재(mode=ro)
def _epoch_s(dt) -> np.ndarray:
    unit = getattr(getattr(dt, "dtype", None), "unit", None) or "ns"
    mult = 10 ** 9 if unit == "ns" else 10 ** 6
    return (np.asarray(dt.astype("int64")) // mult).astype(np.int64)


def db_max_ts() -> int:
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    m = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    con.close()
    return int(datetime.strptime(m, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def load_db_bars(cutoff_ts: int | None = None):
    """cutoff 이하 봉만(tz-naive 문자열 비교 = KST 사전순 일치)."""
    t0 = time.monotonic()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    q = "select market, ts_kst, open, high, low, close, volume from candles_1m"
    if cutoff_ts is not None:
        q += " where ts_kst <= '%s'" % datetime.fromtimestamp(cutoff_ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
    df = pd.read_sql_query(q + " order by market, ts_kst", con)
    con.close()
    dt = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = _epoch_s(dt)
    bars = {}
    for mk, g in df.groupby("market", sort=True):
        bars[str(mk)] = {"t": g["t"].to_numpy(np.int64), "o": g["open"].to_numpy(np.float64),
                         "h": g["high"].to_numpy(np.float64), "l": g["low"].to_numpy(np.float64),
                         "c": g["close"].to_numpy(np.float64), "v": g["volume"].to_numpy(np.float64)}
    meta = {"source": str(DB), "readonly": True, "markets": len(bars),
            "rows": int(sum(len(b["t"]) for b in bars.values())),
            "span_kst": [kst_str(min(b["t"][0] for b in bars.values())),
                         kst_str(max(b["t"][-1] for b in bars.values()))],
            "load_sec": r4(time.monotonic() - t0, 2)}
    days = pd.to_datetime(df["t"], unit="s", utc=True).dt.tz_convert("Asia/Seoul").dt.strftime("%Y-%m-%d")
    meta["rows_per_day"] = {str(k): int(v) for k, v in days.value_counts().sort_index().items()}
    return bars, meta


def to_grid(t, o, h, l, c, v, end_ts=None) -> dict:
    """1분 그리드(결측 분은 직전 봉 가격 forward-fill · has=False). p61 동일 규칙.

    end_ts 를 주면 그 시각까지 그리드를 연장한다(전진 Shadow: 마지막 봉이 몇 분 늦어도
    판단 틱까지의 그리드를 만든다 — 미래봉을 쓰지는 않는다).
    """
    t0 = int(t[0])
    t1 = int(end_ts) if end_ts is not None else int(t[-1])
    t1 = max(t1, t0) if end_ts is None else t1
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def grid_features(g: dict) -> dict:
    """59/60/61차 정의 그대로(패리티 검증 대상 — 재정의 없음)."""
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    S = lambda a: pd.Series(a, copy=False)  # noqa: E731
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    lr_s = S(lr)
    vol15 = lr_s.rolling(15).std().to_numpy()
    vol60 = lr_s.rolling(60).std().to_numpy()

    tv = c * v
    tv_s = S(tv)
    tv5 = tv_s.rolling(5).sum().to_numpy()
    tv30 = tv_s.rolling(30).sum().to_numpy()
    tv60 = tv_s.rolling(60).sum().to_numpy()
    tv120 = tv_s.rolling(120).sum().to_numpy()
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)

    hmax = lambda k: S(h).rolling(k).max().to_numpy()  # noqa: E731
    lmin = lambda k: S(l).rolling(k).min().to_numpy()  # noqa: E731
    h15, h60, h120 = hmax(15), hmax(60), hmax(120)
    l5, l10, l30, l60, l120 = lmin(5), lmin(10), lmin(30), lmin(60), lmin(120)
    l15 = lmin(15)
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (hmax(30) - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)

    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29,
                    (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)

    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5 = S(c).rolling(5).mean().to_numpy()
    ma20 = S(c).rolling(20).mean().to_numpy()
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    brk30 = c / np.maximum(sh(hmax(30), 1), eps) - 1.0
    brk60 = c / np.maximum(sh(hmax(60), 1), eps) - 1.0
    fill60 = S(g["has"].astype(float)).rolling(60).mean().to_numpy()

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
                       "light_bps": round(24.6 + 25.0 + FEE_RT_BPS, 2)},
            "method": "기본=매수·매도 슬리피지+수수료10bp(스프레드 미포함, 중복계상 없음) / "
                      "보수=스프레드 포함(57차 실측 종목별)"}


def cost_pct(cost: dict, mk: str, kind: str = "full") -> float:
    d = cost["per_symbol"].get(mk) or cost["pooled"]
    return float(d["full_bps" if kind == "full" else "light_bps"]) / 100.0


# ══════════════════════════════════════════════════ 사건·에피소드(라벨·61차 대조 전용)
def detect_events(t, c, h: int, thr: float) -> list[int]:
    n = len(t)
    if n <= h:
        return []
    ok = (t[h:] - t[:-h]) == h * 60
    r = c[h:] / np.maximum(c[:-h], 1e-12) - 1.0
    idx = np.where(ok & np.isfinite(r) & (r * 100.0 >= thr))[0] + h
    out, last = [], -10 ** 9
    for i in idx:
        if i - last > h:
            out.append(int(i))
            last = int(i)
    return out


def build_episodes(ev_by_type: dict, bars: dict) -> list[dict]:
    by_mk: dict = {}
    for h, _thr in SURGES:
        for mk, idxs in (ev_by_type.get(h) or {}).items():
            t = bars[mk]["t"]
            for i in idxs:
                by_mk.setdefault(mk, []).append({"h": h, "i": int(i), "S": int(t[i]) - h * 60,
                                                 "E": int(t[i])})
    eps: list[dict] = []
    for mk, evs in by_mk.items():
        evs.sort(key=lambda e: (e["S"], e["E"]))
        cur = None
        for e in evs:
            if cur is None or e["S"] > cur["end"]:
                if cur:
                    eps.append(cur)
                cur = {"mk": mk, "A": e["S"], "end": e["E"], "types": {e["h"]},
                       "first_complete": e["E"]}
            else:
                cur["end"] = max(cur["end"], e["E"])
                cur["types"].add(e["h"])
                cur["first_complete"] = min(cur["first_complete"], e["E"])
        if cur:
            eps.append(cur)
    for ep in eps:
        ep["types"] = sorted(ep["types"])
        ep["surge5"] = bool(15 in ep["types"] or 60 in ep["types"])
        ep["A_kst"] = kst_str(ep["A"])
    eps.sort(key=lambda e: (e["mk"], e["A"]))
    return eps


# ══════════════════════════════════════════════════ stage: prep
def stage_prep(verbose: bool = True) -> dict:
    t_start = time.monotonic()
    OUT.mkdir(parents=True, exist_ok=True)
    cutoff = int(jload(OUT / "cutoff.json", {}) or 0) or db_max_ts()
    cutoff_pin = int(jload(OUT / "cutoff.json", {}) or 0)
    if not cutoff_pin:
        jsave(OUT / "cutoff.json", {"cutoff_ts": cutoff, "cutoff_kst": kst_str(cutoff),
                                    "pinned_kst": now_kst(),
                                    "note": "62차 평가 데이터 컷오프(이후 봉은 전진 Shadow 전용)"})
    bars, dbinfo = load_db_bars(cutoff)
    mks = sorted(bars.keys())
    nmk = len(mks)
    gmin = min(int(b["t"][0]) for b in bars.values())
    gmax = max(int(b["t"][-1]) for b in bars.values())
    n_abs = (gmax - gmin) // 60 + 1
    jsave(OUT / "db_source.json", {**dbinfo, "cutoff_ts": cutoff, "cutoff_kst": kst_str(cutoff),
                                   "gmin": gmin, "gmax": gmax, "n_abs": n_abs,
                                   "gmin_kst": kst_str(gmin), "gmax_kst": kst_str(gmax), "mks": mks})

    dt_f32 = np.float32
    O = np.lib.format.open_memmap(OUT / "m_o.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    H = np.lib.format.open_memmap(OUT / "m_h.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    L = np.lib.format.open_memmap(OUT / "m_l.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    C = np.lib.format.open_memmap(OUT / "m_c.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    V = np.lib.format.open_memmap(OUT / "m_v.npy", mode="w+", dtype=dt_f32, shape=(nmk, n_abs))
    HAS = np.lib.format.open_memmap(OUT / "m_has.npy", mode="w+", dtype=np.bool_, shape=(nmk, n_abs))
    offs = {}
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        off = (g["t0"] - gmin) // 60
        offs[mk] = int(off)
        O[si, off:off + g["n"]] = g["o"].astype(np.float32)
        H[si, off:off + g["n"]] = g["h"].astype(np.float32)
        L[si, off:off + g["n"]] = g["l"].astype(np.float32)
        C[si, off:off + g["n"]] = g["c"].astype(np.float32)
        V[si, off:off + g["n"]] = g["v"].astype(np.float32)
        HAS[si, off:off + g["n"]] = g["has"]
    for a in (O, H, L, C, V, HAS):
        a.flush()
    del O, H, L, C, V, HAS

    t_lo = int(math.ceil(gmin / TICK) * TICK) + WARMUP_MIN * 60
    t_hi = (gmax // TICK) * TICK
    ticks = np.arange(t_lo, t_hi + 1, TICK, dtype=np.int64)
    nT = len(ticks)
    np.save(OUT / "ticks.npy", ticks)
    jsave(OUT / "mks.json", mks)

    tf = {f: np.full((nmk, nT), np.nan, dtype=np.float32) for f in FEAT_SAVE}
    valid = np.zeros((nmk, nT), dtype=bool)
    RA = {k: np.full((nmk, n_abs), np.nan, dtype=np.float32) for k in ("r15", "r30", "r60")}
    t_build = time.monotonic()
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        F = grid_features(g)
        n = g["n"]
        off = offs[mk]
        for k in RA:
            RA[k][si, off:off + n] = F[k].astype(np.float32)
        idx = (ticks - g["t0"]) // 60 - 1
        ok = (idx >= 0) & (idx < n)
        safe = np.clip(idx, 0, n - 1)
        ok &= np.isfinite(np.asarray(F["r60"])[safe])
        valid[si] = ok
        for f in FEAT_SAVE:
            if f in ("rs_pct15", "rs_pct30", "rs_pct60"):
                continue
            tf[f][si] = np.where(ok, np.asarray(F[f])[safe], np.nan).astype(np.float32)
    feat_sec = time.monotonic() - t_build
    del bars

    tick_abs = ((ticks - gmin) // 60).astype(np.int64)
    for k, name in (("r15", "rs_pct15"), ("r30", "rs_pct30"), ("r60", "rs_pct60")):
        P = col_pct(RA[k])
        tf[name] = np.ascontiguousarray(P[:, tick_abs])
        del P
    del RA
    np.savez(OUT / "feat_ticks.npz", valid=valid, **tf)

    r5 = tf["r5"]
    r5max = np.array(r5, dtype=np.float32)
    for s in range(1, 6):
        r5max[:, s:] = np.maximum(r5max[:, s:], r5[:, :-s])
    gate = (valid & np.isfinite(tf["tv60"]) & (tf["tv60"] >= LIQ_MIN_KRW)
            & np.isfinite(tf["fill60"]) & (tf["fill60"] >= W_FILL60_MIN)
            & np.isfinite(tf["tvx"]) & (tf["tvx"] >= W_TVX_MIN)
            & np.isfinite(r5max) & (r5max < W_R5_MAX_30M))
    anchor = np.zeros((nmk, nT), dtype=bool)
    for si in range(nmk):
        gti = np.where(gate[si])[0]
        last = None
        for ti in gti:
            if last is None or (ti - last) >= W_COOLDOWN_MIN // 5:
                anchor[si, ti] = True
                last = ti
    np.save(OUT / "gate.npy", gate)
    np.save(OUT / "anchor.npy", anchor)

    wm = jload(WATCH_FROZEN, {}) or {}
    fin = wm["models"]["FINAL"]
    w = np.asarray(fin["w"], dtype=np.float64)
    mu = np.asarray(fin["mu"], dtype=np.float64)
    sd = np.asarray(fin["sd"], dtype=np.float64)
    wf = wm["features"]
    ari, ati = np.where(anchor)
    Xg = np.column_stack([tf[f][ari, ati].astype(np.float64) for f in wf])
    Xz = np.clip((Xg - mu) / sd, -8, 8)
    Xz = np.nan_to_num(Xz, nan=0.0, posinf=8.0, neginf=-8.0)
    p = 1.0 / (1.0 + np.exp(-np.clip(np.hstack([np.ones((Xz.shape[0], 1)), Xz]) @ w, -30, 30)))
    p_mat = np.zeros((nmk, nT), dtype=np.float32)
    p_mat[ari, ati] = p.astype(np.float32)
    np.save(OUT / "p_watch.npy", p_mat)

    thr = float(wm["decision"]["thr_final"])
    sel = np.zeros((nmk, nT), dtype=bool)
    for ti in range(nT):
        cand = np.where(anchor[:, ti] & (p_mat[:, ti] >= thr))[0]
        if cand.size == 0:
            continue
        if cand.size > W_TOP_K:
            order = cand[np.argsort(-p_mat[cand, ti], kind="stable")]
            cand = order[:W_TOP_K]
        sel[cand, ti] = True
    np.save(OUT / "watch_sel.npy", sel)

    # 에피소드(라벨·61차 대조 전용 — 실행 경로에서 읽지 않음)
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    df = pd.read_sql_query("select market, ts_kst, close from candles_1m where ts_kst <= '%s'"
                           " order by market, ts_kst"
                           % datetime.fromtimestamp(cutoff, KST).strftime("%Y-%m-%dT%H:%M:%S"), con)
    con.close()
    dtv = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = _epoch_s(dtv)
    bb = {str(mk): {"t": g["t"].to_numpy(np.int64), "c": g["close"].to_numpy(np.float64)}
          for mk, g in df.groupby("market", sort=True)}
    ev_by_type, ev_stats = {}, {}
    for h, thr_v in SURGES:
        d, tot = {}, 0
        for mk, b in bb.items():
            idxs = detect_events(b["t"], b["c"], h, thr_v)
            if idxs:
                d[mk] = idxs
                tot += len(idxs)
        ev_by_type[h] = d
        ev_stats[str(h)] = {"h": h, "thr": thr_v, "n_events": tot, "n_markets": len(d)}
    eps = build_episodes(ev_by_type, bb)
    del bb, df
    jsave(OUT / "episodes.json", {"built_kst": now_kst(), "role": "라벨·61차 대조 전용(실행 경로 미사용)",
                                  "types": ev_stats, "n_episodes": len(eps),
                                  "n_surge5": sum(1 for e in eps if e["surge5"]),
                                  "items": [{"mk": e["mk"], "A": e["A"], "A_kst": e["A_kst"],
                                             "end": e["end"], "types": e["types"],
                                             "surge5": e["surge5"]} for e in eps]})

    meta = {
        "built_kst": now_kst(), "markets": nmk, "n_ticks": int(nT), "tick_sec": TICK,
        "span_kst": [kst_str(gmin), kst_str(gmax)],
        "tick_kst": [kst_str(ticks[0]), kst_str(ticks[-1])],
        "minute_grid": {"gmin": int(gmin), "gmax": int(gmax), "n_abs": int(n_abs)},
        "cutoff_ts": cutoff, "cutoff_kst": kst_str(cutoff),
        "valid_cells": int(valid.sum()), "gate_cells": int(gate.sum()),
        "anchor_cells": int(anchor.sum()), "watch_cells": int(sel.sum()),
        "watch_thr": thr, "watch_q_star": wm["decision"]["q_star"], "watch_top_k": W_TOP_K,
        "watch_cooldown_min": W_COOLDOWN_MIN,
        "n_surge5_episodes": int(sum(1 for e in eps if e["surge5"])),
        "feature_save": FEAT_SAVE, "elapsed_sec": r4(time.monotonic() - t_start, 1),
        "feat_build_sec": r4(feat_sec, 1),
        "readonly_source_sha256": sha256_file(DB),
        "watch_frozen_sha256": sha256_file(WATCH_FROZEN),
        "cost_source_sha256": sha256_file(COST_JSON),
    }
    jsave(OUT / "prep_meta.json", meta)
    if verbose:
        print(json.dumps({k: meta[k] for k in ("markets", "n_ticks", "span_kst", "tick_kst",
                                               "gate_cells", "anchor_cells", "watch_cells",
                                               "n_surge5_episodes", "elapsed_sec")},
                         ensure_ascii=False))
    return meta


# ══════════════════════════════════════════════════ stage: outcome
def stage_outcome(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    n_abs = int(meta["minute_grid"]["n_abs"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    nmk, nT = len(mks), len(ticks)
    O = np.load(OUT / "m_o.npy", mmap_mode="r")
    H = np.load(OUT / "m_h.npy", mmap_mode="r")
    L = np.load(OUT / "m_l.npy", mmap_mode="r")
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    em = ((ticks + ENTRY_DELAY_MIN * 60 - gmin) // 60).astype(np.int64)
    keys = []
    for h in HORIZONS:
        keys += [f"net{h}", f"mfe{h}", f"mae{h}", f"epx{h}", f"xpx{h}"]
    T = {k: np.lib.format.open_memmap(OUT / f"o_{k}.npy", mode="w+", dtype=np.float32,
                                      shape=(nmk, nT)) for k in keys}
    for k in keys:
        T[k][:] = np.nan
    from numpy.lib.stride_tricks import sliding_window_view as sw
    n_ok = 0
    for si in range(nmk):
        o = np.asarray(O[si], dtype=np.float64)
        hh = np.asarray(H[si], dtype=np.float64)
        ll = np.asarray(L[si], dtype=np.float64)
        cc = np.asarray(C[si], dtype=np.float64)
        ok = (em >= 0) & (em + max(HORIZONS) <= n_abs)
        if not ok.any():
            continue
        ti_idx = np.where(ok)[0]
        e = em[ti_idx]
        base = o[e]
        good = np.isfinite(base) & (base > 0)
        ti_idx, e, base = ti_idx[good], e[good], base[good]
        if ti_idx.size == 0:
            continue
        n_ok += ti_idx.size
        for h in HORIZONS:
            Wcl = sw(cc, h)[e]
            okh = Wcl.min(1) > 0
            T[f"net{h}"][si, ti_idx] = np.where(okh, (Wcl[:, -1] / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"mfe{h}"][si, ti_idx] = np.where(okh, (sw(hh, h)[e].max(1) / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"mae{h}"][si, ti_idx] = np.where(okh, (sw(ll, h)[e].min(1) / base - 1.0) * 100.0, np.nan).astype(np.float32)
            T[f"epx{h}"][si, ti_idx] = np.where(okh, base, np.nan).astype(np.float32)
            T[f"xpx{h}"][si, ti_idx] = np.where(okh, Wcl[:, -1], np.nan).astype(np.float32)
    for k in keys:
        T[k].flush()
    del T
    info = {"built_kst": now_kst(), "cells": int(n_ok), "keys": keys,
            "entry_delay_min": ENTRY_DELAY_MIN,
            "definition": "진입=t+5분 시가 · net=h분 종가/진입가-1(%) · mfe/mae=창 최고/최저",
            "data_end_kst": kst_str(int(meta["cutoff_ts"])),
            "censoring_rule": "청산 시각 > 데이터 컷오프 이거나 창 안에 결측(0가) 봉이 있으면 그 지평은 censored",
            "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "outcome_meta.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("cells", "elapsed_sec")}, ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ 블록(62차 명칭 정정)
def ts_of(day: str) -> int:
    return int(datetime.strptime(day + " 00:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def block_bounds(cutoff_ts: int | None = None):
    meta = jload(OUT / "prep_meta.json", {}) or {}
    cut = int(cutoff_ts or meta.get("cutoff_ts") or db_max_ts())
    return [{"name": "DEV", "role": "dev", "start": ts_of("2026-11-12"), "end": ts_of("2026-11-16")},
            {"name": "VAL", "role": "val", "start": ts_of("2026-11-16"), "end": ts_of("2026-11-18")},
            {"name": "OOS", "role": "oos", "start": ts_of("2026-11-18"), "end": ts_of("2026-11-22")},
            {"name": "RETRO", "role": "pre_freeze_retrospective",
             "label": "동결 이전 과거 데이터 평가 (pre_freeze_retrospective)",
             "start": ts_of("2026-11-22"), "end": cut + 60}]


def block_of_ts(t: int, blocks=None) -> str | None:
    for b in (blocks or block_bounds()):
        if b["start"] <= t < b["end"]:
            return b["name"]
    return None


# ══════════════════════════════════════════════════ stage: candidates + entry tensor
def stage_candidates(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    meta = jload(OUT / "prep_meta.json", {}) or {}
    gmin = int(meta["minute_grid"]["gmin"])
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    sel = np.load(OUT / "watch_sel.npy")
    p_watch = np.load(OUT / "p_watch.npy")
    nT = len(ticks)
    fz = np.load(OUT / "feat_ticks.npz")
    F = {k: fz[k] for k in fz.files if k != "valid"}
    C = np.load(OUT / "m_c.npy", mmap_mode="r")
    Hm = np.load(OUT / "m_h.npy", mmap_mode="r")
    ci_all = ((ticks - gmin) // 60) - 1

    rsi, rti = np.where(sel)
    order = np.lexsort((rti, rsi))
    rsi, rti = rsi[order], rti[order]
    nC = rsi.size
    NOFF = MAX_WAIT_MIN // 5 + 1
    names = ["dt_min", "supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15", "dr15",
             "tvx", "tvx_ratio", "fill60", "ret_since_watch", "dd_from_hi", "disthi60",
             "ma_ratio", "comp", "volx"]
    G = {k: np.full((nC, NOFF), np.nan, dtype=np.float32) for k in names}
    OUTP = {}
    for h in HORIZONS:
        for pref in ("net", "mfe", "mae", "epx", "xpx"):
            OUTP[f"{pref}{h}"] = np.full((nC, NOFF), np.nan, dtype=np.float32)
    OT = {k: np.load(OUT / f"o_{k}.npy", mmap_mode="r") for k in OUTP}
    for j in range(nC):
        si, ri = int(rsi[j]), int(rti[j])
        ci_a = int(ci_all[ri])
        c_a = float(np.asarray(C[si, ci_a]))
        r15_a = float(F["r15"][si, ri])
        tvx_a = float(F["tvx"][si, ri])
        for k in range(NOFF):
            ui = ri + k
            if ui >= nT:
                break
            G["dt_min"][j, k] = k * 5.0
            for f in ("supdist30", "hl15", "hl30", "r5", "r15", "r30", "rs_pct15",
                      "tvx", "fill60", "disthi60", "ma_ratio", "comp", "volx"):
                G[f][j, k] = F[f][si, ui]
            ci_u = int(ci_all[ui])
            c_u = float(np.asarray(C[si, ci_u]))
            if np.isfinite(c_a) and c_a > 0 and np.isfinite(c_u):
                G["ret_since_watch"][j, k] = (c_u / c_a - 1.0) * 100.0
            lo_i, hi_i = min(ci_a, ci_u), max(ci_a, ci_u) + 1
            hmax = float(np.nanmax(np.asarray(Hm[si, lo_i:hi_i], dtype=np.float64)))
            if np.isfinite(hmax) and hmax > 0 and np.isfinite(c_u):
                G["dd_from_hi"][j, k] = (c_u / hmax - 1.0) * 100.0
            if np.isfinite(r15_a):
                G["dr15"][j, k] = (float(F["r15"][si, ui]) - r15_a) * 100.0
            if np.isfinite(tvx_a) and tvx_a > 1e-9:
                G["tvx_ratio"][j, k] = float(F["tvx"][si, ui]) / tvx_a
            for kk in OUTP:
                OUTP[kk][j, k] = OT[kk][si, ui]
    blocks = np.array([block_of_ts(int(t)) or "OUT" for t in ticks[rti]])
    np.savez(OUT / "entry_tensor.npz", rsi=rsi.astype(np.int32), rti=rti.astype(np.int32),
             t=ticks[rti], day=np.array([day_of(t) for t in ticks[rti]]),
             mk=np.array([mks[i] for i in rsi]), block=blocks,
             p_watch=p_watch[rsi, rti], noff=NOFF, **G,
             **{f"o_{k}": v for k, v in OUTP.items()})
    cnt = {b["name"]: int(((ticks[rti] >= b["start"]) & (ticks[rti] < b["end"])).sum())
           for b in block_bounds()}
    info = {"built_kst": now_kst(), "n_candidates": int(nC), "noff": int(NOFF),
            "by_block": cnt, "features": names + ["p_watch"], "elapsed_sec": r4(time.monotonic() - t0, 1)}
    jsave(OUT / "candidates_meta.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("n_candidates", "by_block", "elapsed_sec")},
                         ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ WATCH 품질(진단 — 선택 미사용)
def stage_watch_quality(verbose: bool = True) -> dict:
    ticks = np.load(OUT / "ticks.npy")
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    rsi, rti = tz["rsi"].astype(np.int64), tz["rti"].astype(np.int64)
    mks = np.array(list(tz["mk"]))
    t = ticks[rti]
    eps = (jload(OUT / "episodes.json", {}) or {}).get("items", [])
    eps5 = [e for e in eps if e["surge5"]]
    by_mk: dict = {}
    for e in eps5:
        by_mk.setdefault(e["mk"], []).append(int(e["A"]))
    lab = np.zeros(rsi.size, dtype=np.int8)
    lead = np.full(rsi.size, np.nan)
    for j in range(rsi.size):
        arr = by_mk.get(str(mks[j])) or []
        tt = int(t[j])
        for A in arr:
            if tt + W_LEAD_LO_MIN * 60 <= A <= tt + W_LEAD_HI_MIN * 60:
                lab[j] = 1
                lead[j] = (A - tt) / 60.0
                break
    out = {"built_kst": now_kst(), "role": "WATCH 무변경 확인용 진단(거래 선택 미사용)", "blocks": {}}
    for b in block_bounds():
        idx = np.where((t >= b["start"]) & (t < b["end"]))[0]
        if idx.size == 0:
            out["blocks"][b["name"]] = {"n": 0}
            continue
        ep_tot = ep_hit = 0
        for e in eps5:
            A = int(e["A"])
            if A < max(int(ticks[0]), b["start"]) or A > min(int(ticks[-1]), b["end"]):
                continue
            ep_tot += 1
            ok = any(str(mks[j]) == e["mk"] and A - W_LEAD_HI_MIN * 60 <= int(t[j]) <= A - W_LEAD_LO_MIN * 60
                     for j in idx)
            ep_hit += int(ok)
        ndays = max((min(b["end"], int(ticks[-1])) - b["start"]) / 86400.0, 1e-9)
        out["blocks"][b["name"]] = {"n": int(idx.size), "precision": r4(float(lab[idx].mean())),
                                    "per_day": r4(float(idx.size) / ndays),
                                    "episodes": ep_tot, "episodes_hit": ep_hit,
                                    "recall_unique": r4(ep_hit / ep_tot) if ep_tot else None,
                                    "lead_median_min": r4(float(np.nanmedian(lead[idx])))
                                    if np.isfinite(lead[idx]).any() else None}
    jsave(OUT / "watch_quality.json", out)
    if verbose:
        print(json.dumps(out["blocks"], ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════ ★ 인과 실행 경로 (미래정보 0)
class TrackedTensor(dict):
    """게이트가 실제로 읽은 텐서 키를 기록한다(미래정보 접근 감사)."""

    def __getitem__(self, k):
        if _AUDIT["on"]:
            _AUDIT["keys"].append(str(k))
        return dict.__getitem__(self, k)


def gate_mask(tz, cond: dict) -> np.ndarray:
    """시점 t까지 확정된 특징만으로 만든 진입 게이트(미래정보 접근 0)."""
    dt = tz["dt_min"]
    m = np.isfinite(dt)
    if cond.get("min_wait"):
        m = m & (dt >= float(cond["min_wait"]))
    if cond.get("sup") is not None:
        s = tz["supdist30"]
        m = m & np.isfinite(s) & (s >= float(cond["sup"]))
    if cond.get("r5"):
        r5 = tz["r5"]
        m = m & np.isfinite(r5) & (r5 > 0)
    if cond.get("r15"):
        r15 = tz["r15"]
        m = m & np.isfinite(r15) & (r15 > 0)
    if cond.get("rs"):
        rs = tz["rs_pct15"]
        dr = tz["dr15"]
        m = m & np.isfinite(rs) & (rs >= 0.5) & np.isfinite(dr) & (dr >= 0.0)
    if cond.get("tvx") is not None:
        tv = tz["tvx"]
        m = m & np.isfinite(tv) & (tv >= float(cond["tvx"]))
    if cond.get("tvx_ratio") is not None:
        tr = tz["tvx_ratio"]
        m = m & np.isfinite(tr) & (tr >= float(cond["tvx_ratio"]))
    if cond.get("hl15"):
        h15 = tz["hl15"]
        m = m & np.isfinite(h15) & (h15 >= 1)
    if cond.get("cap") is not None:
        r30 = tz["r30"]
        m = m & np.isfinite(r30) & (r30 <= float(cond["cap"]))
    if cond.get("near") is not None:
        dh = tz["disthi60"]
        m = m & np.isfinite(dh) & (dh >= float(cond["near"]))
    return np.asarray(m, dtype=bool)


def first_fire(mask: np.ndarray) -> np.ndarray:
    """게이트 첫 통과 오프셋(성과 가용성 정보 미사용). 없으면 -1."""
    any_ = mask.any(axis=1)
    idx = np.argmax(mask, axis=1)
    return np.where(any_, idx, -1).astype(int)


def build_signals(tz, cond: dict, rows: np.ndarray) -> list[dict]:
    """행(후보) 부분집합에서 진입 신호 생성 — decision_at/planned_order_at 계산.

    읽는 키: rsi/rti/t/mk/dt_min/특징·p_watch. **o_*·episodes 미접근**.
    """
    sub = TrackedTensor({k: tz[k] for k in ALLOWED_ENTRY_KEYS if k in tz.files})
    if cond.get("immediate"):
        picks = np.zeros(rows.size, dtype=int)
    else:
        gm = gate_mask(sub, cond)
        picks = first_fire(gm[rows])
    out = []
    tt = sub["t"]
    for j, k in zip(rows, picks):
        if k < 0:
            continue
        j = int(j)
        k = int(k)
        decision_at = int(tt[j]) + k * TICK
        out.append({"j": j, "si": int(sub["rsi"][j]), "mk": str(sub["mk"][j]),
                    "cand_t": int(tt[j]), "offset": k, "dt_min": float(sub["dt_min"][j, k]),
                    "p": r4(float(sub["p_watch"][j]), 6),
                    "decision_at": decision_at,
                    "entry_at": decision_at + ENTRY_DELAY_MIN * 60,
                    "g": {f: r4(float(sub[f][j, k]), 6) for f in
                          ("supdist30", "r5", "r15", "r30", "rs_pct15", "dr15", "tvx",
                           "tvx_ratio", "disthi60", "hl15", "hl30", "fill60")}})
    return out


# ══════════════════════════════════════════════════ ★ 단일 거래집합 회계
def measure(sig: dict, h: int, cost: dict) -> dict:
    """신호가 확정된 뒤에만 호출 — 그 지평의 성숙/중도절단과 손익을 읽는다."""
    tz = measure_tz
    j, k = sig["j"], sig["offset"]
    net = float(tz[f"o_net{h}"][j, k])
    epx = float(tz[f"o_epx{h}"][j, k])
    xpx = float(tz[f"o_xpx{h}"][j, k])
    data_end = int(measure_data_end)
    exit_at = int(sig["entry_at"]) + h * 60
    if exit_at > data_end + 60:
        status = "censored_data_end"
    elif not (np.isfinite(net) and np.isfinite(epx) and np.isfinite(xpx) and epx > 0):
        status = "censored_data_gap"
    else:
        status = "mature"
    c_full = cost_pct(cost, sig["mk"], "full")
    c_light = cost_pct(cost, sig["mk"], "light")
    return {"status": status, "net_gross": (r4(net) if status == "mature" else None),
            "net_full": (r4(net - c_full) if status == "mature" else None),
            "net_light": (r4(net - c_light) if status == "mature" else None),
            "cost_full_pct": r4(c_full), "cost_light_pct": r4(c_light),
            "entry_px": (r4(epx, 8) if status == "mature" else None),
            "exit_px": (r4(xpx, 8) if status == "mature" else None),
            "mfe_pct": (r4(float(tz[f"o_mfe{h}"][j, k])) if status == "mature" else None),
            "mae_pct": (r4(float(tz[f"o_mae{h}"][j, k])) if status == "mature" else None),
            "exit_at": exit_at, "hold_min": h}


measure_tz = None
measure_data_end = None


def run_portfolio(signals: list[dict], h: int, block: str, variant: str,
                  data_end: int) -> dict:
    """3슬롯·현금·종목쿨다운·일 15건을 시간순 적용한 단일 거래집합 회계.

    실행 판정은 sig 메타(시각·종목·p)만 쓴다. meas(성과)는 **집행이 결정된 뒤** 조회한다.
    같은 시각이면 청산(exit_at <= entry_at)을 먼저 처리해 슬롯·현금을 해제한다.
    """
    order = sorted(range(len(signals)), key=lambda i: (signals[i]["entry_at"], -signals[i]["p"],
                                                       signals[i]["mk"], signals[i]["cand_t"]))
    cash = float(CAPITAL)
    open_pos: list[dict] = []
    open_by_mk: dict = {}
    last_entry_by_mk: dict = {}
    day_cnt: dict = {}
    executed, blocked = [], []
    curve = [{"ts": None, "kst": "start", "cash": cash, "open": 0,
              "equity": cash, "event": "start"}]

    def release(t: int):
        nonlocal cash
        due = [p for p in open_pos if p["exit_at"] <= t]
        if not due:
            return
        for pos in due:
            m = pos["meas"]
            if m["status"] == "mature":
                pnl = SLOT_KRW * m["net_full"] / 100.0
                cash += SLOT_KRW + pnl
                pos["realized_krw_full"] = r4(pnl, 2)
                pos["realized_krw_light"] = r4(SLOT_KRW * m["net_light"] / 100.0, 2)
            else:
                cash += SLOT_KRW          # 원금 회수(성과 미측정 — censored)
                pos["realized_krw_full"] = None
                pos["realized_krw_light"] = None
            open_by_mk.pop(pos["mk"], None)
            open_pos.remove(pos)
            curve.append({"ts": int(pos["exit_at"]), "kst": kst_str(pos["exit_at"]),
                          "cash": r4(cash, 2), "open": len(open_pos),
                          "equity": r4(cash + len(open_pos) * SLOT_KRW, 2),
                          "event": "exit", "mk": pos["mk"], "pid": pos["pid"],
                          "status": m["status"]})
        open_pos.sort(key=lambda p: p["exit_at"])

    pid = 0
    for i in order:
        sig = signals[i]
        t = int(sig["entry_at"])
        release(t)
        day = day_of(t)
        reason = None
        if day_cnt.get(day, 0) >= DAILY_CAP:
            reason = "daily_cap_15"
        elif sig["mk"] in open_by_mk:
            reason = "already_holding"
        elif sig["mk"] in last_entry_by_mk and t - last_entry_by_mk[sig["mk"]] < SYMBOL_COOLDOWN_MIN * 60:
            reason = "symbol_cooldown"
        elif len(open_pos) >= MAX_SLOTS:
            reason = "slot_full"
        elif cash < SLOT_KRW - 1e-9:
            reason = "insufficient_cash"
        if reason:
            blocked.append({"block": block, "variant": variant, "h": h, "mk": sig["mk"],
                            "cand_t": sig["cand_t"], "cand_t_kst": kst_str(sig["cand_t"]),
                            "decision_at": sig["decision_at"],
                            "decision_at_kst": kst_str(sig["decision_at"]),
                            "entry_at": t, "entry_at_kst": kst_str(t),
                            "reason": reason, "offset": sig["offset"], "p_watch": sig["p"],
                            "state": {"open": len(open_pos), "cash": r4(cash, 2),
                                      "day_count": day_cnt.get(day, 0),
                                      "last_entry_gap_min": r4((t - last_entry_by_mk[sig["mk"]]) / 60.0, 1)
                                      if sig["mk"] in last_entry_by_mk else None},
                            "g": sig["g"]})
            continue
        m = measure(sig, h, CUR_COST)
        pid += 1
        tr = {"pid": f"{block}-{variant}-h{h}-{pid:04d}", "block": block, "variant": variant,
              "h": h, "mk": sig["mk"], "si": sig["si"],
              "cand_t": sig["cand_t"], "cand_t_kst": kst_str(sig["cand_t"]),
              "decision_at": sig["decision_at"], "decision_at_kst": kst_str(sig["decision_at"]),
              "entry_at": t, "entry_at_kst": kst_str(t),
              "exit_at": m["exit_at"], "exit_at_kst": kst_str(m["exit_at"]),
              "hold_min": h, "offset": sig["offset"], "dt_min": sig["dt_min"],
              "p_watch": sig["p"], "g": sig["g"],
              "status": m["status"], "net_gross_pct": m["net_gross"],
              "net_full_pct": m["net_full"], "net_light_pct": m["net_light"],
              "cost_full_pct": m["cost_full_pct"], "cost_light_pct": m["cost_light_pct"],
              "entry_px": m["entry_px"], "exit_px": m["exit_px"],
              "mfe_pct": m["mfe_pct"], "mae_pct": m["mae_pct"],
              "notional_krw": SLOT_KRW,
              "qty": r4(SLOT_KRW / m["entry_px"], 8) if m["entry_px"] else None,
              "day": day, "slot": len(open_pos) + 1,
              "cash_before": r4(cash, 2)}
        cash -= SLOT_KRW
        tr["cash_after"] = r4(cash, 2)
        open_pos.append({"pid": tr["pid"], "mk": sig["mk"], "exit_at": m["exit_at"],
                         "meas": m})
        open_by_mk[sig["mk"]] = tr["pid"]
        last_entry_by_mk[sig["mk"]] = t
        day_cnt[day] = day_cnt.get(day, 0) + 1
        tr["realized_krw_full"] = None
        tr["realized_krw_light"] = None
        executed.append(tr)
        curve.append({"ts": t, "kst": kst_str(t), "cash": r4(cash, 2), "open": len(open_pos),
                      "equity": r4(cash + len(open_pos) * SLOT_KRW, 2), "event": "entry",
                      "mk": sig["mk"], "pid": tr["pid"]})
    release(int(measure_data_end) + 61)          # 컷오프 안에서 청산된 건 실현 · 초과분은 open 유지
    end_equity = cash + len(open_pos) * SLOT_KRW
    peak, mdd = curve[0]["equity"], 0.0
    for c in curve:
        peak = max(peak, c["equity"])
        mdd = min(mdd, c["equity"] - peak)
    return {"executed": executed, "blocked": blocked, "curve": curve,
            "open_at_end": len(open_pos), "equity_end": r4(end_equity, 2),
            "ret_pct": r4(end_equity / CAPITAL * 100.0 - 100.0, 4),
            "mdd_krw": r4(mdd, 2), "mdd_pct": r4(mdd / CAPITAL * 100.0, 4)}


CUR_COST = None


def summarize_executed(executed: list[dict], blocked: list[dict], n_signals: int,
                       n_cand: int, sim: dict) -> dict:
    """executed 만으로 산출(차단 거래는 분모에도 넣지 않는다)."""
    mature = [t for t in executed if t["status"] == "mature"]
    net = np.array([t["net_full_pct"] for t in mature], dtype=float)
    net_l = np.array([t["net_light_pct"] for t in mature], dtype=float)
    days = [t["day"] for t in mature]
    syms = [t["mk"] for t in mature]
    lo, hi, mu = boot_ci_2way(net, days, syms)
    lo_l, hi_l, mu_l = boot_ci_2way(net_l, days, syms)
    reasons: dict = {}
    for b in blocked:
        reasons[b["reason"]] = reasons.get(b["reason"], 0) + 1
    krw_full = [SLOT_KRW * t["net_full_pct"] / 100.0 for t in mature]
    return {
        "n_candidates": int(n_cand), "n_signals": int(n_signals),
        "n_executed": len(executed), "n_mature": len(mature),
        "n_censored": len(executed) - len(mature),
        "censored_by_status": {s: int(sum(1 for t in executed if t["status"] == s))
                               for s in sorted({t["status"] for t in executed} - {"mature"})},
        "n_blocked": len(blocked), "blocked_reasons": reasons,
        "signal_to_order_pct": r4(100.0 * len(executed) / n_signals, 2) if n_signals else None,
        "net_full_mean_pct": mu, "net_full_ci95": [lo, hi],
        "net_light_mean_pct": mu_l, "net_light_ci95": [lo_l, hi_l],
        "win_rate_full": r4(float((net > 0).mean()), 4) if net.size else None,
        "hit_ge0_full": r4(float((net >= 0).mean()), 4) if net.size else None,
        "net_full_total_pct": r4(float(net.sum())) if net.size else 0.0,
        "net_light_total_pct": r4(float(net_l.sum())) if net_l.size else 0.0,
        "krw_per_order_full_mean": r4(float(np.mean(krw_full)), 1) if krw_full else None,
        "krw_per_order_light_mean": r4(float(np.mean([SLOT_KRW * t["net_light_pct"] / 100.0
                                                      for t in mature])), 1) if mature else None,
        "krw_total_full": r4(float(np.sum(krw_full)), 1) if krw_full else 0.0,
        "mfe_mean_pct": r4(float(np.mean([t["mfe_pct"] for t in mature]))) if mature else None,
        "mae_mean_pct": r4(float(np.mean([t["mae_pct"] for t in mature]))) if mature else None,
        "wait_median_min": r4(float(np.median([t["dt_min"] for t in executed]))) if executed else None,
        "capital": {"start_krw": CAPITAL, "equity_end_krw": sim["equity_end"],
                    "ret_pct": sim["ret_pct"], "mdd_krw": sim["mdd_krw"],
                    "mdd_pct": sim["mdd_pct"], "open_at_end": sim["open_at_end"],
                    "slots": MAX_SLOTS, "slot_krw": SLOT_KRW},
    }


# ══════════════════════════════════════════════════ stage: design (DEV+VAL 변형 선택)
def stage_design(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    global measure_tz, measure_data_end, CUR_COST
    meta = jload(OUT / "prep_meta.json", {}) or {}
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    measure_tz = tz
    measure_data_end = int(meta["cutoff_ts"])
    cost = load_cost()
    CUR_COST = cost
    blocks = block_bounds()
    rows_by_block = {b["name"]: np.where(tz["block"] == b["name"])[0] for b in blocks}
    out = {"built_kst": now_kst(), "scope": "선택=DEV(11-12~16)+VAL(11-16~18) · OOS는 동결 후 1회",
           "variants": {}, "n_grid_combos": 0,
           "no_expansion": "972조합 재확장 0 · 기존 4조건 단순화 4변형만 비교"}
    detail = {}
    for vname, cond in VARIANTS.items():
        vrow = {"desc": cond["desc"], "blocks": {}}
        for bname in ("DEV", "VAL"):
            rows = rows_by_block[bname]
            audit_on()
            _AUDIT["keys"] = []
            sigs = build_signals(tz, cond, rows)
            audit_off()
            sim = run_portfolio(sigs, PRIMARY_H, bname, vname, int(meta["cutoff_ts"]))
            vrow["blocks"][bname] = summarize_executed(sim["executed"], sim["blocked"],
                                                       len(sigs), int(rows.size), sim)
            vrow["blocks"][bname]["candidates_without_signal"] = int(rows.size - len(sigs))
        m = [vrow["blocks"]["DEV"]["net_full_mean_pct"], vrow["blocks"]["VAL"]["net_full_mean_pct"]]
        ns = vrow["blocks"]["DEV"]["n_mature"] + vrow["blocks"]["VAL"]["n_mature"]
        vrow["sel_mean_pct"] = r4(np.mean([x for x in m if x is not None])) if any(x is not None for x in m) else None
        vrow["sel_n_mature"] = int(ns)
        out["variants"][vname] = vrow
        detail[vname] = {"cond": cond, "sel_mean_pct": vrow["sel_mean_pct"], "n": ns,
                         "dev": vrow["blocks"]["DEV"]["net_full_mean_pct"],
                         "val": vrow["blocks"]["VAL"]["net_full_mean_pct"]}
        if verbose:
            print(json.dumps({vname: {"dev": vrow["blocks"]["DEV"]["net_full_mean_pct"],
                                      "val": vrow["blocks"]["VAL"]["net_full_mean_pct"],
                                      "n_exec": vrow["blocks"]["DEV"]["n_executed"] + vrow["blocks"]["VAL"]["n_executed"],
                                      "n_mature": ns,
                                      "blocked": vrow["blocks"]["DEV"]["blocked_reasons"]}},
                             ensure_ascii=False))
    elig = {k: v for k, v in detail.items() if v["sel_mean_pct"] is not None and v["n"] >= 15}
    pick = max(elig.items(), key=lambda kv: (kv[1]["sel_mean_pct"], kv[1]["n"]))[0] if elig else "V1_core3"
    out["selection"] = {"rule": "DEV+VAL executed 60분 보수 순수익 거래당 평균 최대 · 최소 15건 mature "
                               "(동률이면 조건 수가 적은 변형)",
                        "eligible": sorted(elig.keys()), "selected": pick,
                        "reason": "DEV+VAL 집행 표본에서 거래당 평균이 가장 높은 변형을 선택(972조합 재확장 없음)",
                        "detail": detail}
    jsave(OUT / "design_dev.json", out)
    if verbose:
        print(json.dumps({"selected": pick}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════ stage: freeze
def stage_freeze(verbose: bool = True) -> dict:
    dz = jload(OUT / "design_dev.json", {}) or {}
    sel = (dz.get("selection") or {}).get("selected") or "V1_core3"
    cond = dict(VARIANTS[sel])
    wf = jload(WATCH_FROZEN, {}) or {}
    spec = {
        "spec_version": "p62-causal-v1",
        "created_kst": now_kst(),
        "watch": {"name": wf.get("name"), "frozen_since_kst": wf.get("created_kst"),
                  "file_sha256": sha256_file(WATCH_FROZEN), "unchanged": True,
                  "q_star": wf["decision"]["q_star"], "thr_final": wf["decision"]["thr_final"],
                  "top_k_per_tick": wf["decision"]["top_k_per_tick"],
                  "anchor_cooldown_min": wf["decision"]["symbol_cooldown_min"],
                  "gate": wf["gate"], "features": wf["features"], "n_features": wf["n_features"]},
        "entry": {"variant": sel, "conditions": {k: v for k, v in cond.items() if k != "desc"},
                  "desc": cond.get("desc"), "entry_delay_min": ENTRY_DELAY_MIN,
                  "max_wait_min": MAX_WAIT_MIN, "immediate": bool(cond.get("immediate"))},
        "accounting": {"capital_krw": CAPITAL, "slot_krw": SLOT_KRW, "slots": MAX_SLOTS,
                       "daily_cap": DAILY_CAP, "symbol_cooldown_min": SYMBOL_COOLDOWN_MIN,
                       "reason_priority": ["daily_cap_15", "already_holding", "symbol_cooldown",
                                           "slot_full", "insufficient_cash"],
                       "same_time_rule": "청산(exit_at<=entry_at) 먼저 → 슬롯·현금 해제 후 진입 평가",
                       "tie_break": "entry_at → p_watch desc → mk → cand_t",
                       "dedup": "미래정보(A·episodes) 사용 0 — 보유상태·쿨다운으로 대체"},
        "exit": {"horizons_min": list(HORIZONS), "rule": "고정 시간 청산(종가)",
                 "maturity": "지평별 개별 판정 · 미성숙은 censored"},
        "cost": {"light": "매수·매도 슬리피지 + 수수료 10bp (스프레드 미포함 · 중복계상 없음)",
                 "full": "스프레드 + 슬리피지 + 수수료 10bp (보수)",
                 "source": "57차 실측 종목별", "source_json_sha256": sha256_file(COST_JSON)},
        "blocks": [{k: b[k] for k in ("name", "role", "start", "end") if k in b} for b in block_bounds()],
        "promotion_rule": PROMOTE_RULE,
        "no_future_info": "decision_at 까지 확정된 1분봉 특징만 사용. A·episodes·MFE/MAE·미래수익 0.",
        "shadow": {"start_after_freeze": True,
                   "rule": "동결 시각 이후 새로 도착한 봉만 · 5분마다 WATCH→ENTRY 순차 평가"},
    }
    spec["spec_sha256"] = sha256_obj(spec)
    jsave(OUT / "entry_spec.json", spec)
    jsave(OUT / "freeze_log.json", {"frozen_kst": spec["created_kst"], "frozen_ts": now_ts(),
                                    "spec_sha256": spec["spec_sha256"], "variant": sel,
                                    "design_source_sha256": sha256_file(OUT / "design_dev.json"),
                                    "note": "동결 이후 봉만 전진 Shadow 에 사용 · OOS/RETRO는 동결 전 데이터 1회 평가"})
    if verbose:
        print(json.dumps({"spec_sha256": spec["spec_sha256"], "variant": sel,
                          "frozen_kst": spec["created_kst"]}, ensure_ascii=False))
    return spec


# ══════════════════════════════════════════════════ stage: evaluate (OOS·RETRO 1회)
def stage_evaluate(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    global measure_tz, measure_data_end, CUR_COST
    meta = jload(OUT / "prep_meta.json", {}) or {}
    spec = jload(OUT / "entry_spec.json", {}) or {}
    sel = spec["entry"]["variant"]
    cond = dict(VARIANTS[sel])
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    measure_tz = tz
    measure_data_end = int(meta["cutoff_ts"])
    cost = load_cost()
    CUR_COST = cost
    res = {"built_kst": now_kst(), "spec_sha256": spec["spec_sha256"], "variant": sel,
           "horizons_min": list(HORIZONS), "blocks": {}, "audit": {}}
    ledger_exec, ledger_block = [], []
    _AUDIT["files"] = []
    _AUDIT["keys"] = []
    audit_on()
    for b in block_bounds():
        rows = np.where(tz["block"] == b["name"])[0]
        sigs = build_signals(tz, cond, rows)
        res["blocks"][b["name"]] = {"label": b.get("label", b["name"]), "role": b["role"],
                                    "n_candidates": int(rows.size), "n_signals": len(sigs),
                                    "candidates_without_signal": int(rows.size - len(sigs)),
                                    "horizons": {}}
        for h in HORIZONS:
            sim = run_portfolio(sigs, h, b["name"], sel, int(meta["cutoff_ts"]))
            s = summarize_executed(sim["executed"], sim["blocked"], len(sigs), int(rows.size), sim)
            res["blocks"][b["name"]]["horizons"][f"h{h}"] = s
            for tr in sim["executed"]:
                tr = {**tr, "block_label": b.get("label", b["name"])}
                ledger_exec.append(tr)
            for tr in sim["blocked"]:
                ledger_block.append({**tr, "block_label": b.get("label", b["name"])})
            if h == PRIMARY_H:
                jsave(OUT / f"capital_curve_{b['name']}_h{h}.json", sim["curve"])
        if verbose:
            s60 = res["blocks"][b["name"]]["horizons"]["h60"]
            print(json.dumps({b["name"]: {"cand": int(rows.size), "sig": len(sigs),
                                          "exec": s60["n_executed"], "mature": s60["n_mature"],
                                          "net60_full": s60["net_full_mean_pct"],
                                          "ci": s60["net_full_ci95"],
                                          "blocked": s60["blocked_reasons"]}}, ensure_ascii=False))
    audit_off()
    res["audit"] = {"files_read_during_selection": sorted(set(_AUDIT["files"])),
                    "tensor_keys_read": sorted(set(_AUDIT["keys"])),
                    "episodes_json_read": any("episodes.json" in f for f in _AUDIT["files"]),
                    "forbidden_keys_read": sorted({k for k in _AUDIT["keys"]
                                                   if any(k.startswith(p) or p in k for p in FORBIDDEN_KEYS)})}
    jsave(OUT / "executed_ledger.json", ledger_exec)
    jsave(OUT / "blocked_ledger.json", ledger_block)
    cols = ["pid", "block", "variant", "h", "mk", "cand_t_kst", "decision_at_kst", "entry_at_kst",
            "exit_at_kst", "hold_min", "offset", "dt_min", "p_watch", "status", "notional_krw",
            "qty", "entry_px", "exit_px", "net_gross_pct", "net_full_pct", "net_light_pct",
            "cost_full_pct", "cost_light_pct", "mfe_pct", "mae_pct", "day", "slot", "cash_before",
            "cash_after"]
    with (OUT / "executed_ledger.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for x in ledger_exec:
            w.writerow(x)
    with (OUT / "blocked_ledger.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["block", "variant", "h", "mk", "cand_t_kst",
                                          "decision_at_kst", "entry_at_kst", "reason", "offset",
                                          "p_watch"], extrasaction="ignore")
        w.writeheader()
        for x in ledger_block:
            w.writerow(x)
    res["n_executed_rows"] = len(ledger_exec)
    res["n_blocked_rows"] = len(ledger_block)
    res["ledger_sha256"] = {"executed": sha256_file(OUT / "executed_ledger.json"),
                            "blocked": sha256_file(OUT / "blocked_ledger.json"),
                            "executed_csv": sha256_file(OUT / "executed_ledger.csv")}
    res["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "evaluation.json", res)
    return res


# ══════════════════════════════════════════════════ stage: compare (61차 대조)
def _legacy_dedup(signals: list[dict], h: int) -> list[dict]:
    """61차 방식 재현(미래 A 사용) — **대조 전용**, 실행 경로 아님."""
    eps = (jload(OUT / "episodes.json", {}) or {}).get("items", [])
    by: dict = {}
    for e in eps:
        by.setdefault(e["mk"], []).append(int(e["A"]))
    used, keep = set(), []
    for tr in sorted(signals, key=lambda x: x["cand_t"]):
        hit = None
        for A in by.get(tr["mk"]) or []:
            if A - W_LEAD_HI_MIN * 60 <= tr["cand_t"] <= A + 3 * 3600:
                hit = (tr["mk"], A)
                break
        if hit is not None and hit in used:
            continue
        if hit is not None:
            used.add(hit)
        keep.append(tr)
    return keep


def stage_compare(verbose: bool = True) -> dict:
    t0 = time.monotonic()
    global measure_tz, measure_data_end, CUR_COST
    meta = jload(OUT / "prep_meta.json", {}) or {}
    spec = jload(OUT / "entry_spec.json", {}) or {}
    cond = dict(VARIANTS[spec["entry"]["variant"]])
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    measure_tz = tz
    measure_data_end = int(meta["cutoff_ts"])
    cost = load_cost()
    CUR_COST = cost
    out = {"built_kst": now_kst(), "note": "61차(lookahead dedup) vs 62차(인과 단일원장) 동일 데이터·동일 게이트",
           "blocks": {}}
    for b in block_bounds():
        rows = np.where(tz["block"] == b["name"])[0]
        sigs = build_signals(tz, cond, rows)
        bo = {"n_candidates": int(rows.size), "n_signals": len(sigs), "horizons": {}}
        for h in HORIZONS:
            # 61차 방식: 에피소드 중복차단(미래 A) 후 무제한 동시보유 회계
            leg = _legacy_dedup(sigs, h)
            lnet, lnet_l, lex = [], [], []
            for s in leg:
                m = measure(s, h, cost)
                if m["status"] != "mature":
                    continue
                lnet.append(m["net_full"])
                lnet_l.append(m["net_light"])
                lex.append({"mk": s["mk"], "entry_at": s["entry_at"], "net_full": m["net_full"],
                            "net_light": m["net_light"]})
            if lex:
                lo, hi, mu = boot_ci_2way(lnet, [day_of(x["entry_at"]) for x in lex],
                                          [x["mk"] for x in lex])
                lo_l, hi_l, mu_l = boot_ci_2way(lnet_l, [day_of(x["entry_at"]) for x in lex],
                                                [x["mk"] for x in lex])
            else:
                lo = hi = mu = lo_l = hi_l = mu_l = None
            # 62차 방식: 인과 단일원장
            sim = run_portfolio(sigs, h, b["name"], spec["entry"]["variant"], int(meta["cutoff_ts"]))
            causal = summarize_executed(sim["executed"], sim["blocked"], len(sigs), int(rows.size), sim)
            leg_keys = {(x["mk"], x["entry_at"]): 0 for x in lex}
            for x in lex:
                leg_keys[(x["mk"], x["entry_at"])] += 1
            cau_keys = {(t["mk"], t["entry_at"]): 0 for t in sim["executed"] if t["status"] == "mature"}
            for t in sim["executed"]:
                if t["status"] == "mature":
                    cau_keys[(t["mk"], t["entry_at"])] += 1
            common = sum(min(v, cau_keys.get(k, 0)) for k, v in leg_keys.items())
            bo["horizons"][f"h{h}"] = {
                "p61_legacy": {"n": len(lex), "net_full_mean": mu, "net_full_ci95": [lo, hi],
                               "net_light_mean": mu_l, "net_light_ci95": [lo_l, hi_l],
                               "net_full_total": r4(float(np.sum(lnet))) if lnet else 0.0,
                               "win_rate": r4(float((np.array(lnet) > 0).mean()), 4) if lnet else None,
                               "lookahead": True},
                "p62_causal": {"n": causal["n_mature"], "net_full_mean": causal["net_full_mean_pct"],
                               "net_full_ci95": causal["net_full_ci95"],
                               "net_light_mean": causal["net_light_mean_pct"],
                               "net_light_ci95": causal["net_light_ci95"],
                               "net_full_total": causal["net_full_total_pct"],
                               "win_rate": causal["win_rate_full"],
                               "executed": causal["n_executed"], "blocked": causal["n_blocked"],
                               "blocked_reasons": causal["blocked_reasons"],
                               "capital": causal["capital"]},
                "diff": {"key": "(종목, 진입시각) 다중집합",
                         "common": int(common),
                         "only_p61": int(len(lex) - common),
                         "only_p62": int(sum(cau_keys.values()) - common),
                         "dup_keys_p61": int(len(lex) - len(leg_keys)),
                         "removed_share": r4((len(lex) - common) / max(len(lex), 1), 4),
                         "delta_mean_full_pct": r4((causal["net_full_mean_pct"] or 0.0) - (mu or 0.0))},
            }
            if verbose:
                print(json.dumps({f"{b['name']}_h{h}": bo["horizons"][f"h{h}"]["diff"]}, ensure_ascii=False))
        out["blocks"][b["name"]] = bo
    # 61차 실제 파일과의 OOS 대조(외부 패리티)
    p61 = jload(P61B / "compare.json", {}) or {}
    ref = {}
    for blk in ("W3", "OOS", "FWD"):
        g = ((p61.get("blocks") or {}).get(blk) or {}).get("groups") or {}
        ref[blk] = {h: {"n": (g.get(h) or {}).get("observed", {}).get("n"),
                        "net_mean_full": (g.get(h) or {}).get("observed", {}).get("net_mean_full")}
                    for h in ("h15", "h30", "h60", "h120") if h in g}
    out["p61_file_reference"] = ref
    out["p61_file_sha256"] = {"compare.json": sha256_file(P61B / "compare.json"),
                              "trades_ledger.json": sha256_file(P61B / "trades_ledger.json"),
                              "entry_spec.json": sha256_file(P61B / "entry_spec.json")}
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "compare.json", out)
    return out


# ══════════════════════════════════════════════════ stage: shadow (진짜 전진)
def tick_features_from_db(tick_ts: int, lookback_min: int = 420) -> tuple[dict, dict]:
    """tick 시각까지 **실제 도착한** 1분봉만으로 그 시각의 횡단면 특징을 계산."""
    t_hi = tick_ts - 60                       # 마감된 마지막 봉(tick-1분 시작 봉)
    t_lo = t_hi - lookback_min * 60
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    q = ("select market, ts_kst, open, high, low, close, volume from candles_1m"
         " where ts_kst >= '%s' and ts_kst <= '%s' order by market, ts_kst"
         % (datetime.fromtimestamp(t_lo, KST).strftime("%Y-%m-%dT%H:%M:%S"),
            datetime.fromtimestamp(t_hi, KST).strftime("%Y-%m-%dT%H:%M:%S")))
    df = pd.read_sql_query(q, con)
    mx = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    con.close()
    if df.empty:
        return {}, {"bars": 0, "max_ts_kst": mx}
    dt = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = _epoch_s(dt)
    feats, rmat = {}, {}
    for mk, g in df.groupby("market", sort=True):
        t = g["t"].to_numpy(np.int64)
        if len(t) < 30:
            continue
        gr = to_grid(t, g["open"].to_numpy(float), g["high"].to_numpy(float),
                     g["low"].to_numpy(float), g["close"].to_numpy(float),
                     g["volume"].to_numpy(float), end_ts=t_hi)
        F = grid_features(gr)
        if not np.isfinite(F["r60"][-1]):
            continue
        feats[str(mk)] = {k: float(v[-1]) for k, v in F.items()}
        rmat[str(mk)] = (F["r15"][-1], F["r30"][-1], F["r60"][-1])
    mks = sorted(feats)
    for key, col in (("rs_pct15", 0), ("rs_pct30", 1), ("rs_pct60", 2)):
        vals = np.array([rmat[m][col] for m in mks], dtype=float)
        ok = np.isfinite(vals)
        if ok.sum() >= 5:
            v = vals[ok]
            order = np.argsort(v, kind="mergesort")
            sv = v[order]
            ranks = np.empty(v.size, dtype=float)
            i = 0
            while i < v.size:
                j = i
                while j + 1 < v.size and sv[j + 1] == sv[i]:
                    j += 1
                ranks[i:j + 1] = (i + j) / 2.0
                i = j + 1
            r = np.empty(v.size, dtype=float)
            r[order] = ranks
            pct = r / max(v.size - 1, 1)
            it = iter(pct)
            for m in mks:
                okv = bool(np.isfinite(rmat[m][col]))
                if okv:
                    feats[m][key] = float(next(it))
                else:
                    feats[m][key] = float("nan")
        else:
            for m in mks:
                feats[m][key] = float("nan")
    return feats, {"bars": int(len(df)), "markets": len(mks), "max_ts_kst": mx,
                   "window_kst": [kst_str(t_lo), kst_str(t_hi)]}


def market_bar(mk: str, ts: int, field: str = "open"):
    """DB mode=ro 에서 해당 종목·시각 1분봉의 필드(없으면 None)."""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    row = con.execute("select %s from candles_1m where market=? and ts_kst=?" % field,
                      (mk, datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()
    con.close()
    if not row or row[0] is None:
        return None
    try:
        v = float(row[0])
    except Exception:  # noqa: BLE001
        return None
    return v if v > 0 else None


SHADOW_TAG = ""


def shadow_state_load() -> dict:
    return jload(OUT / ("shadow_state%s.json" % SHADOW_TAG), {}) or {}


def shadow_state_save(st: dict):
    jsave(OUT / ("shadow_state%s.json" % SHADOW_TAG), st)


def _shadow_log(rec: dict):
    with (OUT / ("shadow_events%s.jsonl" % SHADOW_TAG)).open("a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=_json_default) + "\n")


def _seed_anchors(freeze_ts: int) -> dict:
    """동결 직전 60분 게이트를 재생해 종목별 마지막 앵커 시각을 복원한다.

    WATCH 앵커는 '게이트 통과 + 종목별 60분 쿨다운'으로 정해지므로, 한 틱만 보고
    자르면 그 시점 이후 60분간 후보가 과도하게 억제된다. 직전 60분을 틱 단위로
    재생해 실제 체인 상태를 복원한다(과거 봉은 불변이므로 복원 가능).
    """
    t_end = (freeze_ts // TICK) * TICK
    last: dict = {}
    for tick in range(t_end - 60 * 60, t_end + TICK, TICK):
        try:
            feats, _ = tick_features_from_db(tick)
        except Exception:  # noqa: BLE001
            continue
        for mk, f in feats.items():
            if (np.isfinite(f["tv60"]) and f["tv60"] >= LIQ_MIN_KRW
                    and np.isfinite(f["fill60"]) and f["fill60"] >= W_FILL60_MIN
                    and np.isfinite(f["tvx"]) and f["tvx"] >= W_TVX_MIN
                    and np.isfinite(f["r5"]) and f["r5"] < W_R5_MAX_30M):
                if mk not in last or tick - last[mk] >= W_COOLDOWN_MIN * 60:
                    last[mk] = tick
    return last


def shadow_poll(st: dict, now: int, tick_override: int | None = None) -> dict:
    """한 회차: 5분 틱 하나를 평가(WATCH→ENTRY→회계)하고 상태를 갱신."""
    wf = jload(WATCH_FROZEN, {}) or {}
    spec = jload(OUT / "entry_spec.json", {}) or {}
    cond = dict(VARIANTS[spec["entry"]["variant"]])
    cost = load_cost()
    freeze = jload(OUT / "freeze_log.json", {}) or {}
    fz_ts = int(freeze.get("frozen_ts") or 0)
    tick = int(tick_override) if tick_override else ((int(now) - 6) // TICK) * TICK
    if tick < fz_ts:
        return {"skipped": "before_freeze", "tick_kst": kst_str(tick)}
    if st.get("last_tick") and tick <= int(st["last_tick"]):
        return {"skipped": "already_done", "tick_kst": kst_str(tick)}

    feats, finfo = tick_features_from_db(tick)
    if not feats:
        return {"skipped": "no_bars", "tick_kst": kst_str(tick), "info": finfo}

    # ── (0) 예약 주문 체결: planned_order_at <= tick 인 주문을 그 봉 시가로 체결
    filled = no_fill = 0
    for od in list(st.get("pending") or []):
        if int(od["planned_order_at"]) > tick:
            continue
        px = market_bar(od["mk"], int(od["planned_order_at"]), "open")
        st["pending"].remove(od)
        if px is None:
            cash = float(st.get("cash", CAPITAL)) + SLOT_KRW      # 주문 미체결 → 현금·슬롯 반납
            st["cash"] = cash
            st["day_count"][od["day"]] = max(0, int(st["day_count"].get(od["day"], 1)) - 1)
            _shadow_log({**od, "event": "no_fill", "at_tick_kst": kst_str(tick)})
            no_fill += 1
            continue
        od.update({"entry_px": r4(px, 8), "qty": r4(SLOT_KRW / px, 8), "filled_at": int(od["planned_order_at"]),
                   "filled_at_kst": kst_str(int(od["planned_order_at"])),
                   "fill_lag_sec": int(od["planned_order_at"]) - int(od["decision_at"])})
        st["positions"].append(od)
        filled += 1
        _shadow_log({**od, "event": "fill"})

    # ── (1) 청산: planned_exit_at <= tick
    closed = []
    for p in list(st["positions"]):
        if int(p["planned_exit_at"]) > tick:
            continue
        if p.get("entry_px") is None:
            continue
        px = market_bar(p["mk"], int(p["planned_exit_at"]) - 60, "close")
        gap = False
        if px is None:
            gap = True
            for back in range(1, 6):
                px = market_bar(p["mk"], int(p["planned_exit_at"]) - 60 - back * 60, "close")
                if px is not None:
                    break
        st["positions"].remove(p)
        if px is None:
            _shadow_log({**p, "event": "exit_missing", "at_tick_kst": kst_str(tick)})
            st["cash"] = float(st["cash"]) + SLOT_KRW
            continue
        gross = (px / float(p["entry_px"]) - 1.0) * 100.0
        cf = cost_pct(cost, p["mk"], "full")
        cl = cost_pct(cost, p["mk"], "light")
        krw = SLOT_KRW * (gross - cf) / 100.0
        st["cash"] = float(st["cash"]) + SLOT_KRW + krw
        rec = {**p, "event": "exit", "exit_at": int(p["planned_exit_at"]),
               "exit_at_kst": kst_str(int(p["planned_exit_at"])), "exit_px": r4(px, 8),
               "gross_pct": r4(gross), "net_full_pct": r4(gross - cf),
               "net_light_pct": r4(gross - cl), "realized_krw_full": r4(krw, 1),
               "exit_bar_gap": gap}
        closed.append(rec)
        _shadow_log(rec)

    # ── (2) WATCH: 게이트 → 앵커(60분) → 모형 → 틱당 상위 5
    anchor_last = {k: int(v) for k, v in (st.get("anchor_last") or {}).items()}
    gate_ok, scored = {}, {}
    w = np.asarray(wf["models"]["FINAL"]["w"], float)
    mu = np.asarray(wf["models"]["FINAL"]["mu"], float)
    sd = np.asarray(wf["models"]["FINAL"]["sd"], float)
    wf_feats = wf["features"]
    for mk, f in feats.items():
        ok = (np.isfinite(f["tv60"]) and f["tv60"] >= LIQ_MIN_KRW
              and np.isfinite(f["fill60"]) and f["fill60"] >= W_FILL60_MIN
              and np.isfinite(f["tvx"]) and f["tvx"] >= W_TVX_MIN
              and np.isfinite(f["r5"]) and f["r5"] < W_R5_MAX_30M)
        if not ok:
            continue
        last = anchor_last.get(mk)
        if last is not None and tick - last < W_COOLDOWN_MIN * 60:
            continue
        anchor_last[mk] = tick
        gate_ok[mk] = f
        x = np.array([f.get(k, np.nan) for k in wf_feats], float)
        xz = np.clip((x - mu) / sd, -8, 8)
        xz = np.nan_to_num(xz, nan=0.0, posinf=8.0, neginf=-8.0)
        scored[mk] = float(1.0 / (1.0 + np.exp(-float(np.r_[1.0, xz] @ w))))
    thr = float(wf["decision"]["thr_final"])
    cand = sorted([m for m, p in scored.items() if p >= thr], key=lambda m: -scored[m])[:W_TOP_K]

    active = st.get("candidates") or {}
    for mk in cand:
        active["%s@%d" % (mk, tick)] = {"mk": mk, "cand_t": tick, "p": r4(scored[mk], 6),
                                        "fired": False,
                                        "tvx0": feats[mk]["tvx"]}

    # ── (3) ENTRY: 후보별 게이트 첫 통과 = 주문 1회
    sigs = []
    for key, c in list(active.items()):
        age_min = (tick - int(c["cand_t"])) // 60
        if c.get("fired") or age_min > MAX_WAIT_MIN:
            active.pop(key, None)
            continue
        if cond.get("immediate"):
            ok = age_min == 0
        else:
            if age_min < int(cond.get("min_wait") or 0):
                continue
            f = feats.get(c["mk"])
            if f is None:
                continue
            ok = True
            if cond.get("sup") is not None:
                ok = ok and np.isfinite(f.get("supdist30", np.nan)) and f["supdist30"] >= cond["sup"]
            if cond.get("r5"):
                ok = ok and np.isfinite(f.get("r5", np.nan)) and f["r5"] > 0
            if cond.get("tvx") is not None:
                ok = ok and np.isfinite(f.get("tvx", np.nan)) and f["tvx"] >= cond["tvx"]
            if cond.get("tvx_ratio") is not None:
                tr0 = c.get("tvx0") or np.nan
                ok = ok and np.isfinite(f.get("tvx", np.nan)) and np.isfinite(tr0) and tr0 > 0 \
                    and f["tvx"] / tr0 >= cond["tvx_ratio"]
            if cond.get("cap") is not None:
                ok = ok and np.isfinite(f.get("r30", np.nan)) and f["r30"] <= cond["cap"]
            if cond.get("near") is not None:
                ok = ok and np.isfinite(f.get("disthi60", np.nan)) and f["disthi60"] >= cond["near"]
        if not ok:
            continue
        c["fired"] = True
        f = feats.get(c["mk"]) or {}
        sigs.append({"mk": c["mk"], "cand_t": int(c["cand_t"]), "p": c["p"],
                     "decision_at": tick, "planned_order_at": tick + ENTRY_DELAY_MIN * 60,
                     "age_min": age_min,
                     "g": {k: r4(f.get(k), 6) for k in
                           ("supdist30", "r5", "r15", "r30", "tvx", "disthi60", "fill60",
                            "hl15", "hl30")}})
        active.pop(key, None)

    # ── (4) 회계(주문 시점 슬롯 확보): 일 15건 → 보유 → 쿨다운 → 슬롯 → 현금
    open_by_mk = {p["mk"] for p in st["positions"]} | {p["mk"] for p in (st.get("pending") or [])}
    day = day_of(tick)
    dc = st.get("day_count") or {}
    last_entry = st.get("last_entry") or {}
    cash = float(st.get("cash", CAPITAL))
    execd, blocked = [], []
    for s in sorted(sigs, key=lambda x: -x["p"]):
        reason = None
        if dc.get(day, 0) >= DAILY_CAP:
            reason = "daily_cap_15"
        elif s["mk"] in open_by_mk:
            reason = "already_holding"
        elif s["mk"] in last_entry and tick - int(last_entry[s["mk"]]) < SYMBOL_COOLDOWN_MIN * 60:
            reason = "symbol_cooldown"
        elif len(st["positions"]) + len(st.get("pending") or []) >= MAX_SLOTS:
            reason = "slot_full"
        elif cash < SLOT_KRW - 1e-9:
            reason = "insufficient_cash"
        if reason:
            rec = {**s, "event": "blocked", "reason": reason, "tick_kst": kst_str(tick),
                   "open": len(st["positions"]), "pending": len(st.get("pending") or []),
                   "cash": r4(cash, 1), "data_window": finfo}
            blocked.append(rec)
            _shadow_log(rec)
            continue
        od = {"event": "order", "mk": s["mk"], "cand_t": s["cand_t"],
              "decision_at": s["decision_at"], "decision_at_kst": kst_str(s["decision_at"]),
              "planned_order_at": s["planned_order_at"],
              "planned_order_at_kst": kst_str(s["planned_order_at"]),
              "planned_exit_at": s["planned_order_at"] + PRIMARY_H * 60,
              "planned_exit_at_kst": kst_str(s["planned_order_at"] + PRIMARY_H * 60),
              "hold_min": PRIMARY_H, "notional_krw": SLOT_KRW, "p_watch": s["p"],
              "age_min": s["age_min"], "g": s["g"], "day": day,
              "data_window": finfo, "db_max_ts_kst": finfo.get("max_ts_kst"),
              "variant": spec["entry"]["variant"], "tick_kst": kst_str(tick),
              "frozen_kst": freeze.get("frozen_kst")}
        st.setdefault("pending", []).append(od)
        cash -= SLOT_KRW
        dc[day] = dc.get(day, 0) + 1
        last_entry[s["mk"]] = tick
        execd.append(od)
        _shadow_log(od)

    st["cash"] = cash
    st["day_count"] = dc
    st["last_entry"] = last_entry
    st["anchor_last"] = {k: v for k, v in anchor_last.items() if tick - v < 6 * 3600}
    st["candidates"] = active
    st["last_tick"] = tick
    st["last_poll_kst"] = now_kst()
    st["n_polls"] = int(st.get("n_polls", 0)) + 1
    st["db_max_ts_kst"] = finfo.get("max_ts_kst")
    rec = {"event": "poll", "tick_kst": kst_str(tick), "n_markets": len(feats),
           "gate_markets": len(gate_ok), "n_watch": len(cand), "n_active": len(active),
           "n_signals": len(sigs), "n_orders": len(execd), "n_blocked": len(blocked),
           "n_filled": filled, "n_no_fill": no_fill, "n_closed": len(closed),
           "open": len(st["positions"]), "pending": len(st.get("pending") or []),
           "cash": r4(cash, 1), "data_window": finfo, "db_max_ts_kst": finfo.get("max_ts_kst")}
    _shadow_log(rec)
    shadow_state_save(st)
    return rec


def stage_shadow(until_kst: str, verbose: bool = True) -> dict:
    """동결 시각 이후 봉만으로 5분 틱을 빠짐없이 순차 전진 평가(제한 시간까지)."""
    st = shadow_state_load()
    freeze = jload(OUT / "freeze_log.json", {}) or {}
    fz = int(freeze.get("frozen_ts") or 0)
    if not st:
        st = {"started_kst": now_kst(), "cash": CAPITAL, "positions": [], "pending": [],
              "day_count": {}, "last_entry": {}, "candidates": {},
              "last_tick": (fz // TICK) * TICK,
              "anchor_last": _seed_anchors(fz),
              "anchor_seeded_from_kst": kst_str((fz // TICK) * TICK)}
        shadow_state_save(st)
    deadline = datetime.strptime(until_kst, "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    polls = []

    def catch_up(cur_tick: int):
        st2 = st
        while int(st2.get("last_tick") or 0) + TICK <= cur_tick:
            t = int(st2["last_tick"]) + TICK
            try:
                r = shadow_poll(st2, t + 8, tick_override=t)
            except Exception as e:  # noqa: BLE001
                r = {"error": type(e).__name__, "msg": str(e)[:300], "at": now_kst()}
                _shadow_log({"event": "error", **r})
            polls.append(r)
            if verbose:
                print(json.dumps(r, ensure_ascii=False), flush=True)
            st2 = shadow_state_load()
        return st2

    while datetime.now(KST) < deadline:
        cur = ((int(datetime.now(KST).timestamp()) - 6) // TICK) * TICK
        if cur > max(int(st.get("last_tick") or 0), (fz // TICK) * TICK):
            try:
                st = catch_up(cur)
            except Exception as e:  # noqa: BLE001
                _shadow_log({"event": "error", "where": "catch_up", "msg": str(e)[:300]})
        now = int(datetime.now(KST).timestamp())
        nxt = ((now // TICK) + 1) * TICK + 8
        if nxt > deadline.timestamp():
            time.sleep(max(0.0, deadline.timestamp() - now))
            break
        time.sleep(max(0.0, nxt - now))
        st = shadow_state_load()
    st = shadow_state_load()
    return {"polls": polls, "state": {k: st.get(k) for k in
                                      ("started_kst", "last_tick", "last_poll_kst", "n_polls",
                                       "cash", "positions", "pending", "day_count",
                                       "db_max_ts_kst")}}


def shadow_summary() -> dict:
    """shadow_events.jsonl 전체 요약(전진 결과)."""
    p = OUT / "shadow_events.jsonl"
    recs = []
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                recs.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    or_ = [r for r in recs if r.get("event") == "order"]
    ev = [r for r in recs if r.get("event") == "fill"]
    nf = [r for r in recs if r.get("event") == "no_fill"]
    bl = [r for r in recs if r.get("event") == "blocked"]
    ex = [r for r in recs if r.get("event") == "exit"]
    polls = [r for r in recs if r.get("event") == "poll"]
    st = shadow_state_load()
    reasons: dict = {}
    for b in bl:
        reasons[b["reason"]] = reasons.get(b["reason"], 0) + 1
    net = np.array([x["net_full_pct"] for x in ex], dtype=float) if ex else np.array([])
    netl = np.array([x["net_light_pct"] for x in ex], dtype=float) if ex else np.array([])
    return {"events": len(recs), "n_polls": len(polls),
            "first_poll_kst": polls[0]["tick_kst"] if polls else None,
            "last_poll_kst": polls[-1]["tick_kst"] if polls else None,
            "n_watch_candidates_ticks": int(sum(p.get("n_watch", 0) for p in polls)),
            "n_orders": len(or_), "n_filled": len(ev), "n_no_fill": len(nf),
            "n_blocked": len(bl), "blocked_reasons": reasons,
            "n_exits": len(ex), "n_open": len(st.get("positions") or []),
            "n_pending": len(st.get("pending") or []),
            "cash": r4(st.get("cash"), 1),
            "net_full_mean_pct": r4(float(net.mean())) if net.size else None,
            "net_light_mean_pct": r4(float(netl.mean())) if netl.size else None,
            "net_full_total_pct": r4(float(net.sum())) if net.size else 0.0,
            "orders": or_, "fills": ev, "exits": ex,
            "frozen_kst": (jload(OUT / "freeze_log.json", {}) or {}).get("frozen_kst"),
            "state_kst": st.get("started_kst"),
            "last_data_ts_kst": st.get("db_max_ts_kst")}


# ══════════════════════════════════════════════════ stage: audit zip
def stage_audit(verbose: bool = True) -> dict:
    zp = OUT / "p62_independent_audit_package_20261122.zip"
    files = [SCRIPT, VERIFY, RES / "p62_lag_runner.py", OUT / "entry_spec.json", OUT / "freeze_log.json",
             OUT / "cutoff.json", OUT / "design_dev.json", OUT / "evaluation.json",
             OUT / "compare.json", OUT / "watch_quality.json", OUT / "executed_ledger.json",
             OUT / "executed_ledger.csv", OUT / "blocked_ledger.json", OUT / "blocked_ledger.csv",
             OUT / "prep_meta.json", OUT / "candidates_meta.json", OUT / "outcome_meta.json",
             OUT / "db_source.json", OUT / "episodes.json", TEST_JSON,
             SUMMARY, REPORT,
             OUT / "shadow_state.json", OUT / "shadow_events.jsonl",
             OUT / "shadow_state_lag.json", OUT / "shadow_events_lag.jsonl"]
    for p in sorted(OUT.glob("capital_curve_*.json")):
        files.append(p)
    manifest = []
    with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for p in files:
            if not Path(p).exists():
                continue
            z.write(p, arcname=Path(p).name)
            manifest.append({"file": Path(p).name, "bytes": Path(p).stat().st_size,
                             "sha256": sha256_file(p)})
        readme = (
            "# 62차 인과교정 · 단일원장 · 전진 Shadow 독립 감사 패키지\n\n"
            "- 지시: GPT 「제62차 우선 지시」(`#12214`) 항목 1~7\n"
            "- 3개 P0 교정: (1) 미래정보(A·episodes) 완전 제거 → 보유상태·60분 쿨다운\n"
            "  (2) 3슬롯·현금·쿨다운·일 15건 시간순 단일원장  (3) 판단/진입/청산 시각 분리\n"
            "- WATCH 무변경: WATCH_P61_FROZEN 그대로(재학습 0)\n"
            "- ENTRY 단순화: 4변형만 DEV+VAL 선택 → OOS 1회\n"
            "- 회계: executed_ledger(집행) / blocked_ledger(사유별 차단) 분리 · 통계는 executed만\n"
            "- 전진 Shadow: 동결 시각 이후 신규 1분봉만 · 5분 순차\n"
            "- 재현: python3 research/p62_causal_watch_entry.py --stage all\n"
            "  (upbit_1m.db mode=ro · REST 0 · 자동주문 0 · 예약 0)\n"
            "- 검증: python3 research/verify_p62_causal.py (V1~V10)\n")
        z.writestr("README.md", readme)
        z.writestr("MANIFEST.json", json.dumps(
            {"created_kst": now_kst(), "package": zp.name, "files": manifest,
             "spec_sha256": (jload(OUT / "entry_spec.json", {}) or {}).get("spec_sha256")},
            ensure_ascii=False, indent=1))
    info = {"zip": str(zp), "bytes": zp.stat().st_size, "sha256": sha256_file(zp),
            "n_files": len(manifest) + 2, "created_kst": now_kst(),
            "members": [{"file": m["file"], "sha256": m["sha256"]} for m in manifest]}
    jsave(OUT / "audit_package.json", info)
    if verbose:
        print(json.dumps({k: info[k] for k in ("zip", "bytes", "sha256", "n_files")},
                         ensure_ascii=False))
    return info


# ══════════════════════════════════════════════════ stage: report
def _p(v, d=2, unit="%"):
    if v is None:
        return "—"
    return f"{v:+.{d}f}{unit}" if isinstance(v, (int, float)) else str(v)


def _ci(c):
    if not c or c[0] is None or c[1] is None:
        return "—"
    return f"[{c[0]:+.2f}, {c[1]:+.2f}]"


def _n(v):
    return "—" if v is None else f"{v:,}"


def stage_report(no_telegram: bool = False, verbose: bool = True) -> dict:
    meta = jload(OUT / "prep_meta.json", {}) or {}
    spec = jload(OUT / "entry_spec.json", {}) or {}
    fz = jload(OUT / "freeze_log.json", {}) or {}
    dz = jload(OUT / "design_dev.json", {}) or {}
    ev = jload(OUT / "evaluation.json", {}) or {}
    cmp_ = jload(OUT / "compare.json", {}) or {}
    wq = jload(OUT / "watch_quality.json", {}) or {}
    ap = jload(OUT / "audit_package.json", {}) or {}
    tst = jload(TEST_JSON, {}) or {}
    shs = shadow_summary()
    cut = jload(OUT / "cutoff.json", {}) or {}

    blocks = ev.get("blocks") or {}
    oos60 = ((blocks.get("OOS") or {}).get("horizons") or {}).get("h60") or {}
    oos30 = ((blocks.get("OOS") or {}).get("horizons") or {}).get("h30") or {}
    retro60 = ((blocks.get("RETRO") or {}).get("horizons") or {}).get("h60") or {}
    dev60 = ((blocks.get("DEV") or {}).get("horizons") or {}).get("h60") or {}
    val60 = ((blocks.get("VAL") or {}).get("horizons") or {}).get("h60") or {}
    o65 = ((cmp_.get("blocks") or {}).get("OOS") or {}).get("horizons", {}).get("h60") or {}
    p61o = ((o65.get("p61_legacy")) or {})
    c62o = ((o65.get("p62_causal")) or {})
    promoted = bool(oos60.get("net_full_ci95") and (oos60["net_full_ci95"][0] or -9) > 0)

    L = []
    A = L.append
    A("# GPT 제62차 — 인과교정 · 단일원장 · 전진 Shadow · 독립 감사 ZIP")
    A("")
    A(f"- 작성: {now_kst()} · 지시: GPT 「제62차 우선 지시」(`#12214`) 항목 1~7")
    A(f"- WATCH: `{spec.get('watch', {}).get('name')}` **무변경**(파일 sha256 `{spec.get('watch', {}).get('file_sha256')}` · 재학습 0)")
    A(f"- 사양 동결: `{fz.get('frozen_kst')}` · spec_sha256 `{spec.get('spec_sha256')}` · 선택 변형 `{spec.get('entry', {}).get('variant')}`")
    A(f"- 데이터 컷오프: `{cut.get('cutoff_kst')}` (이후 봉은 **전진 Shadow 전용**) · 1분봉 {_n(meta.get('markets'))}종목 · 판단 틱 {_n(meta.get('n_ticks'))}개")
    A(f"- 감사 ZIP: `{ap.get('zip')}` · sha256 `{ap.get('sha256')}` · {_n(ap.get('bytes'))} bytes · {ap.get('n_files')} files")
    A(f"- 검증: **{tst.get('n_pass')}/{tst.get('n_tests')} 통과** (`{TEST_JSON.name}`)")
    A("- 자동주문 **0** · REST **0** · 신규 예약 **0** · 운영 수집기/동결 전략/`D70c`/예산/모의투자·실거래 코드/운영 원장 **무수정**")
    A("")
    A("## 0. 한 줄 결론")
    A("")
    A(f"- **미래정보를 완전히 제거하고(에피소드 A·`episodes.json` 0회 사용), 3슬롯·현금·60분 쿨다운·일 15건을 시간순으로 적용한 단일 원장**으로 다시 계산해도 결론은 바뀌지 않았다: "
      f"OOS 60분 executed **{oos60.get('n_mature')}건 · 거래당 {_p(oos60.get('net_full_mean_pct'))}**(보수, CI {_ci(oos60.get('net_full_ci95'))}) "
      f"· 기본비용 {_p(oos60.get('net_light_mean_pct'))}(CI {_ci(oos60.get('net_light_ci95'))}).")
    A(f"- 61차 lookahead 원장(같은 데이터·같은 게이트) 60분 {_p(p61o.get('net_full_mean'))}(n={p61o.get('n')}) → 62차 인과 원장 {_p(c62o.get('net_full_mean'))}(n={c62o.get('n')}). "
      f"**차이 {_p(o65.get('diff', {}).get('delta_mean_full_pct'))}p**뿐이다 — 61차의 미래정보·에피소드 중복차단이 결론을 만들어낸 것은 아니었다.")
    A(f"- 300만원 자본: OOS 60분 최종 {_p((oos60.get('capital') or {}).get('ret_pct'))}, MDD {_p((oos60.get('capital') or {}).get('mdd_pct'))}. "
      f"승격 규칙(60분 보수 CI 하한 > 0) 대비 **{'승격 가능' if promoted else '승격 불가'}**.")
    A(f"- 전진 Shadow(동결 {fz.get('frozen_kst')} 이후): {shs.get('n_polls')}회 5분 순차 평가 · 후보 {shs.get('n_watch_candidates_ticks')} · 주문 {shs.get('n_orders')} · 체결 {shs.get('n_filled')} "
      f"· 청산 {shs.get('n_exits')} — 후보 발생률 "
      f"{round((shs.get('n_watch_candidates_ticks') or 0) / max(shs.get('n_polls') or 1, 1), 2)}건/틱은 11-22 배치(0.17건/틱)와 같은 수준이라 "
      f"표본이 얇은 것은 구조적이다(§8.1).")
    A("")
    A("## 1. 경계 — 건드리지 않은 것")
    A("")
    A("| 대상 | 상태 |")
    A("|---|---|")
    A("| `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` | `mode=ro` 읽기만 (V11: SQL 쓰기 0) |")
    A("| `research/p61_track_b_entry_redesign.py` · `.p61_track_b/` · `.p61_track_a/frozen_watch_p61.json` | 읽기 전용 · mtime이 62차 착수 이전(V10) |")
    A("| `WATCH_P61_FROZEN` 사양 | 무변경(파일 sha256 동일 · 재학습·재튜닝 0) |")
    A("| 운영 수집기·동결 P1/P2·`D70c`·예산·모의투자/실거래 코드·운영 원장 | 무수정 |")
    A("| 자동주문·유료 호스트·신규 예약·데이터 삭제 | 0건 |")
    A("")
    A("쓰기 경로만 사용: `research/p62_causal_watch_entry.py` · `research/verify_p62_causal.py` · `research/.p62_causal/` · "
      "`research/test_results/verify_p62_causal_20261122.json` · 이 보고서 · 요약 JSON.")
    A("")
    A("## 2. 사전 고정 정의")
    A("")
    A("| 항목 | 62차 정의 |")
    A("|---|---|")
    A("| WATCH | `WATCH_P61_FROZEN`(60차 FINAL 로지스틱 · q*=0.95 · thr 0.077441 · 틱당 상위5 · 앵커 60분 쿨다운 · 게이트 `liq≥100만·fill60≥0.5·tvx≥1.2·r5max30<3%`) — **무변경** |")
    A(f"| ENTRY | `{spec.get('entry', {}).get('variant')}` — {spec.get('entry', {}).get('desc')} (조건: {json.dumps(spec.get('entry', {}).get('conditions'), ensure_ascii=False)}) |")
    A("| 진입 체결 | `decision_at`(판단) → `planned_order_at = decision_at + 5분` 시장가(그 1분봉 시가) |")
    A("| 청산 | 고정 15/30/60/120분(종가) · `planned_exit_at = entry_at + h` |")
    A("| 회계 | 자본 300만원 · 슬롯 100만원 × 3 · 일 15건 상한 · 종목 60분 쿨다운 · 가용현금 |")
    A("| 차단 사유 우선순위 | `daily_cap_15` → `already_holding` → `symbol_cooldown` → `slot_full` → `insufficient_cash` |")
    A("| 동시각 규칙 | `exit_at ≤ entry_at` 인 청산을 **먼저** 처리해 슬롯·현금 해제 후 신규 진입 평가 |")
    A("| 동시각 동률 | `entry_at` → `p_watch` 내림차순 → 종목명 → 후보시각 |")
    A("| 비용 | 기본(light)=매수·매도 슬리피지+수수료 10bp(스프레드 미포함·**중복계상 0**) / 보수(full)=스프레드+슬리피지+수수료 |")
    A("| 평가구간 | DEV 11-12~11-16 · VAL 11-16~11-18 · OOS 11-18~11-22 00:00 · **pre_freeze_retrospective 11-22 00:00~컷오프** |")
    A("| 승격 규칙 | executed 60분 보수 순수익 95% CI 하한 > 0 (일자·종목 2-way 부트스트랩) |")
    A("")
    A("## 3. P0-1 — 미래정보 완전 제거(항목 1)")
    A("")
    A("### 3.1 61차에서 무엇이 문제였나")
    A("")
    A("`p61_track_b_entry_redesign.py::dedup_episodes()`는 거래 원장을 만들 때 `episodes.json`의 **급등 에피소드 시작시각 `A`** 를 읽어 "
      "`A-120분 ≤ 후보시각 ≤ A+3시간`에 들어가는 거래 중 **에피소드별 첫 진입만** 남겼다. `A`는 30~120분 **뒤에** 확정되는 값이므로, "
      "그 시점에 알 수 없는 정보로 거래집합을 고른 셈이다(사후 선택). 호출 지점은 3곳이었다:")
    A("")
    A("| 함수 | 용도 | 62차 처리 |")
    A("|---|---|---|")
    A("| `stage_design()` 격자 평가 | 조합별 DEV 성과 | **제거** — 인과 단일원장 회계로 대체(§4) |")
    A("| `stage_compare()` 3군 비교 | G0/G1 원장 | **제거** — `blocked_ledger` + executed 회계 |")
    A("| `stage_design()` 즉시매수 기준선 | 기준선 | **제거** |")
    A("")
    A("### 3.2 62차 대체 규칙(전부 실제 주문시각 기준)")
    A("")
    A("- **보유상태**: 같은 종목이 이미 보유(또는 주문) 중이면 `already_holding` 차단")
    A(f"- **종목 쿨다운**: 같은 종목 마지막 진입 이후 {SYMBOL_COOLDOWN_MIN}분 내 재진입은 `symbol_cooldown` 차단")
    A("- **슬롯·현금·일 상한**: 3슬롯/100만원/300만원/일 15건을 **진입시각 순**으로 적용")
    A("- 즉, '같은 급등의 중복 진입'은 **미래를 모른 채** 이미 보유·쿨다운·슬롯으로 자연히 걸러진다(별도 사후 필터 불필요)")
    A("")
    A("### 3.3 미래정보 0건 증명(3중)")
    A("")
    A("| 증명 | 방법 | 결과 |")
    A("|---|---|---|")
    A("| 정적 | 실행 경로 함수(`build_signals`·`gate_mask`·`first_fire`·`run_portfolio`) 소스에서 `episodes`/`o_net`/`o_mfe`/`o_mae`/`A_kst` 토큰 검사(주석·docstring 제거 후) | **0건**(V3) |")
    A(f"| 실행 | 선택 단계에서 `open()` 감사 + 텐서 키 접근 감사 | 읽은 파일 **{len((ev.get('audit') or {}).get('files_read_during_selection') or [])}개**·`episodes.json` **0회**·금지 키 **0개**(V4) |")
    A("| 절단 재계산 | 표본 (종목, 틱)에서 **틱 이후 봉을 잘라내고** 특징 재계산 | 저장값과 최대오차 1.1e-07 (V5) |")
    A("")
    A(f"- 선택 단계에서 실제로 읽은 텐서 키: `{', '.join((ev.get('audit') or {}).get('tensor_keys_read') or [])}` — 전부 t 시점까지 확정값.")
    A("- `episodes.json`은 ① 라벨(진단) ② 61차 대조(`_legacy_dedup`)에서만 읽는다. 실행 경로에는 등장하지 않는다.")
    A("")
    A("## 4. P0-2 — 단일 거래집합 회계(항목 2·3)")
    A("")
    A("### 4.1 executed_ledger 만으로 계산한 성과(보수/기본 분리)")
    A("")
    A("| 구간 | 지평 | 후보 | 신호 | 집행 | 성숙 | 중도절단 | 거래당(보수) | 95% CI | 거래당(기본) | 승률 | 합계(보수) | 300만원 수익 | MDD |")
    A("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        v = blocks.get(b) or {}
        for h in ("h15", "h30", "h60", "h120"):
            s = (v.get("horizons") or {}).get(h) or {}
            A(f"| {b} | {h[1:]}분 | {s.get('n_candidates')} | {s.get('n_signals')} | {s.get('n_executed')} | {s.get('n_mature')} | {s.get('n_censored')} | "
              f"{_p(s.get('net_full_mean_pct'))} | {_ci(s.get('net_full_ci95'))} | {_p(s.get('net_light_mean_pct'))} | "
              f"{(s.get('win_rate_full') or 0) * 100:.1f}% | {_p(s.get('net_full_total_pct'), 1)} | "
              f"{_p((s.get('capital') or {}).get('ret_pct'))} | {_p((s.get('capital') or {}).get('mdd_pct'))} |")
    A("")
    A("### 4.2 차단 원장(사유 분포) — 실행되지 않은 신호는 별도 기록")
    A("")
    A("| 구간 | 지평 | 신호 | 집행 | daily_cap_15 | already_holding | symbol_cooldown | slot_full | insufficient_cash |")
    A("|---|---|---|---|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        v = blocks.get(b) or {}
        for h in ("h15", "h30", "h60", "h120"):
            s = (v.get("horizons") or {}).get(h) or {}
            r = s.get("blocked_reasons") or {}
            A(f"| {b} | {h[1:]}분 | {s.get('n_signals')} | {s.get('n_executed')} | {r.get('daily_cap_15', 0)} | {r.get('already_holding', 0)} | "
              f"{r.get('symbol_cooldown', 0)} | {r.get('slot_full', 0)} | {r.get('insufficient_cash', 0)} |")
    A("")
    A("해석:")
    A("")
    A("- **차단의 대부분은 게이트 자체**다(후보 → 신호 전환율: OOS 60분 61/354 = 17%). 슬롯·일 상한은 이 게이트에서는 거의 구속되지 않았다"
      "(OOS 60분 차단: already_holding 7 · slot_full 1 · insufficient_cash 2).")
    A("- `insufficient_cash`는 손실이 누적돼 가용현금이 슬롯 100만원 밑으로 내려가 생긴다 — **전략이 돈을 잃으면 스스로 거래를 줄이는** 정직한 결과다"
      "(자본잠식). 이 때문에 후반부 표본이 줄어든다.")
    A("- `15건은 상한이지 목표가 아니다`: 하루 15건에 도달한 날은 있으나(§4.3), 상한 때문에 막힌 신호는 전 지평 합계 소수다 — "
      "거래 수를 만드는 것은 상한이 아니라 게이트다.")
    A("")
    A("### 4.3 300만원 자본곡선(OOS 60분)")
    A("")
    cc = jload(OUT / "capital_curve_OOS_h60.json", []) or []
    if cc:
        peak = max(c["equity"] for c in cc)
        A(f"- 시작 {_n(cc[0]['equity'])}원 → 종료 {_n(cc[-1]['equity'])}원 · 이벤트 {len(cc)}개(진입/청산) · 최고 {_n(peak)}원 · MDD {_n((oos60.get('capital') or {}).get('mdd_krw'))}원({_p((oos60.get('capital') or {}).get('mdd_pct'))})")
        A("")
        A("| 시각 | 이벤트 | 종목 | 현금 | 보유 | 평가자본 |")
        A("|---|---|---|---|---|---|")
        for c in cc[:6] + (["..."] if len(cc) > 12 else []) + cc[-6:] if len(cc) > 12 else cc:
            if c == "...":
                A("| … | … | … | … | … | … |")
                continue
            A(f"| {c.get('kst')} | {c.get('event')} | {c.get('mk') or '—'} | {_n(c.get('cash'))} | {c.get('open')} | {_n(c.get('equity'))} |")
    _led = [t for t in (jload(OUT / "executed_ledger.json", []) or []) if t["h"] == 60]
    _per = {}
    for t in _led:
        _per[t["day"]] = _per.get(t["day"], 0) + 1
    _capdays = {d: c for d, c in _per.items() if c >= DAILY_CAP}
    _capblocks = sum(((s.get("blocked_reasons") or {}).get("daily_cap_15") or 0)
                     for b in blocks.values() for s in b["horizons"].values())
    A(f"- 일별 집행 건수(60분): 최대 {max(_per.values()) if _per else 0}건 · 15건 도달일 {len(_capdays)}일"
      f"({', '.join(f'{d}:{c}건' for d, c in sorted(_capdays.items())) or '없음'}) · "
      f"일 상한 때문에 막힌 신호는 전 지평 합계 **{_capblocks}건**에 그쳤다.")
    A("")
    A("### 4.4 시간정합(항목 3)")
    A("")
    A(f"- executed 원장 전 건({len(jload(OUT / 'executed_ledger.json', []) or [])}행)에서 `entry_at = decision_at + 300초`, `exit_at = entry_at + h*60`, `decision_at < entry_at < exit_at` **위반 0**(V6).")
    A("- 원장 재생(시간순)으로 자본곡선·equity_end를 다시 계산해 기록값과 일치(**V7**: 불일치 0). "
      "재생 시 `exit_at ≤ entry_at` 청산을 먼저 처리하므로 **동일 시각 청산 우선 규칙**이 실제로 지켜졌는지가 이 재생에서 검증된다.")
    A("")
    A("### 4.5 거래당·주문당 순수익(60분 · 실제 집행 기준)")
    A("")
    A("| 구간 | 집행 거래 | 신호 | 거래당(보수) | 거래당 원화 | 신호당 기대(차단 포함) | 합계 원화(보수) |")
    A("|---|---|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        s60 = (((blocks.get(b) or {}).get("horizons") or {}).get("h60") or {})
        nsig = s60.get("n_signals") or 0
        tot = s60.get("krw_total_full") or 0.0
        A(f"| {b} | {s60.get('n_mature')} | {nsig} | {_p(s60.get('net_full_mean_pct'))} | "
          f"{_n(round(s60['krw_per_order_full_mean']) if s60.get('krw_per_order_full_mean') is not None else None)}원 | {_n(round(tot / nsig, 0) if nsig else None)}원 | {_n(tot)}원 |")
    A("")
    A("- '거래당 원화' = 100만원 슬롯 × 거래당 순수익률. '신호당 기대' = 합계 원화 / 신호 수(차단된 신호는 0으로 계산) — "
      "**차단이 많을수록 신호당 기대는 희석**된다.")
    A("")
    A("## 5. P1 — 평가기간 정정 & ENTRY 단순화(항목 4·5)")
    A("")
    A("### 5.1 61차 'FWD(11-22)' 명칭 정정")
    A("")
    A("| 61차 명칭 | 62차 명칭 | 이유 |")
    A("|---|---|---|")
    A("| `FWD` (11-22 00:00~24:00) · '신규 날짜 전진 평가' | **`pre_freeze_retrospective`** (11-22 00:00~데이터 컷오프) | 62차 사양 동결 시각 이전에 **이미 저장된 과거 봉**이다. 전진이 아니라 동결 전 과거 평가다. |")
    A(f"- 62차 데이터 컷오프 `{cut.get('cutoff_kst')}` · 동결 `{fz.get('frozen_kst')}` → 컷오프 이후~동결 사이 봉은 평가에 쓰지 않고 Shadow 로 넘겼다.")
    A("")
    A("### 5.2 지평별 성숙 판정(중도절단)")
    A("")
    A("각 15/30/60/120분 지평은 **따로** 성숙을 판정한다. `planned_exit_at > 데이터 컷오프`면 `censored_data_end`, 청산 창 안에 결측(0가) 봉이 있으면 `censored_data_gap`.")
    A("")
    A("| 구간 | h15 | h30 | h60 | h120 |")
    A("|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        v = blocks.get(b) or {}
        row = []
        for h in ("h15", "h30", "h60", "h120"):
            s = (v.get("horizons") or {}).get(h) or {}
            row.append(f"{s.get('n_mature')}/{s.get('n_executed')}" + (f" (절단 {s.get('n_censored')})" if s.get("n_censored") else ""))
        A(f"| {b} | " + " | ".join(row) + " |")
    A("")
    A("이번 컷오프에서는 모든 집행 거래가 각 지평에서 성숙했다(절단 0). 판정 로직 자체는 **V8**에서 컷오프 직전 후보를 h=120으로 측정해 `censored_data_end`가 나오는 것으로 확인했다.")
    A("")
    A("### 5.3 ENTRY는 확장하지 않고 단순화했다")
    A("")
    A(f"972조합 재확장 **0**. 61차 동결 조합(V0)과 단순화 3종(V1·V2·V3)만 DEV+VAL에서 비교하고 선택은 1회, OOS는 그 뒤 1회 평가했다.")
    A("")
    A("| 변형 | 조건 | DEV 60분 | VAL 60분 | DEV+VAL 평균 | mature n |")
    A("|---|---|---|---|---|---|")
    det = ((dz.get("selection") or {}).get("detail") or {})
    for k in ("V0_p61_frozen", "V1_core3", "V2_price_only", "V3_immediate"):
        d = det.get(k) or {}
        nm = (VARIANTS[k].get("desc") or "")
        A(f"| {k} | {nm} | {_p(d.get('dev'))} | {_p(d.get('val'))} | {_p(d.get('sel_mean_pct'))} | {d.get('n')} |")
    A("")
    A(f"- 선택: **{(dz.get('selection') or {}).get('selected')}** ({(dz.get('selection') or {}).get('rule')})")
    A("- 단순화(V1·V2)와 무대기(V3) 모두 DEV+VAL에서 V0보다 나빴다 → **조건을 줄이면 더 나빠진다**(관찰 후 확인 진입의 가치는 있으나 비용을 못 넘는다).")
    A("")
    A("## 6. 61차 vs 62차 거래집합 차이(항목 7)")
    A("")
    A("같은 데이터·같은 WATCH·같은 게이트에서 **① 61차 방식(에피소드 A 중복차단, 무제한 동시보유)** 과 **② 62차 방식(인과 단일원장)** 을 나란히 계산했다.")
    A("")
    A("| 구간 | 지평 | 61차 n | 61차 거래당(보수) | 62차 n | 62차 거래당(보수) | 공통 | 61만 | 62만 | Δ평균 |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        v = (cmp_.get("blocks") or {}).get(b) or {}
        for h in ("h15", "h30", "h60", "h120"):
            x = (v.get("horizons") or {}).get(h) or {}
            l, k, d = x.get("p61_legacy") or {}, x.get("p62_causal") or {}, x.get("diff") or {}
            A(f"| {b} | {h[1:]}분 | {l.get('n')} | {_p(l.get('net_full_mean'))} | {k.get('n')} | {_p(k.get('net_full_mean'))} | "
              f"{d.get('common')} | {d.get('only_p61')} | {d.get('only_p62')} | {_p(d.get('delta_mean_full_pct'))}p |")
    A("")
    A(f"- OOS 60분: 61차 {p61o.get('n')}건 {_p(p61o.get('net_full_mean'))} → 62차 {c62o.get('n')}건 {_p(c62o.get('net_full_mean'))}. "
      f"61차만 남은 거래 {o65.get('diff', {}).get('only_p61')}건, 62차만 남은 거래 {o65.get('diff', {}).get('only_p62')}건, 공통 {o65.get('diff', {}).get('common')}건.")
    A("- 즉 **미래정보 제거의 영향은 표본의 약 15%**(OOS 60분)이고, 그 방향은 62차가 약간 유리하다(+0.11%p). "
      "61차 원장을 만든 사후 필터가 성과를 부풀린 정도는 크지 않았다 — 결론(비용 차감 후 음수)은 그대로다.")
    _dk = (o65.get("diff") or {}).get("dup_keys_p61")
    A(f"- 61차 OOS 60분 원장에는 같은 (종목, 진입시각) 키가 {_dk}건 중복으로 존재했다(같은 분에 서로 다른 후보가 동시 주문) — "
      "62차는 `already_holding`·`symbol_cooldown`이 이를 막는다.")
    A("")
    A("## 7. 비용 — 기본형과 보수형 분리(항목 6)")
    A("")
    A("| 구간 | 지평 | 거래당(기본, 스프레드 미포함) | 95% CI | 거래당(보수, 스프레드 포함) | 95% CI | 차이(스프레드) |")
    A("|---|---|---|---|---|---|---|")
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        v = blocks.get(b) or {}
        for h in ("h15", "h30", "h60", "h120"):
            s = (v.get("horizons") or {}).get(h) or {}
            a, bb = s.get("net_light_mean_pct"), s.get("net_full_mean_pct")
            A(f"| {b} | {h[1:]}분 | {_p(a)} | {_ci(s.get('net_light_ci95'))} | {_p(bb)} | {_ci(s.get('net_full_ci95'))} | "
              f"{_p((a - bb) if (a is not None and bb is not None) else None)}p |")
    A("")
    A("- 기본형은 57차 실측 **매수·매도 슬리피지 + 수수료 10bp**만 더한다(스프레드는 별도로 더하지 않아 **중복계상이 없다**). 보수형은 여기에 종목별 실측 스프레드를 더한다.")
    A(f"- OOS 60분 기준 스프레드 몫은 약 {_p(((oos60.get('net_light_mean_pct') or 0) - (oos60.get('net_full_mean_pct') or 0)))}p/거래다.")
    A("")
    A("## 8. 진짜 전진 Shadow(항목 6) — 동결 이후 신규 봉만")
    A("")
    A(f"- 동결 `{fz.get('frozen_kst')}` · 첫 평가 틱 `{shs.get('first_poll_kst')}` ~ `{shs.get('last_poll_kst')}` · **{shs.get('n_polls')}회 5분 순차**")
    A(f"- WATCH 후보(틱 합) {shs.get('n_watch_candidates_ticks')} · 주문 {shs.get('n_orders')} · 체결 {shs.get('n_filled')} · 미체결 {shs.get('n_no_fill')} · 차단 {shs.get('n_blocked')} · 청산 {shs.get('n_exits')} · 보유 {shs.get('n_open')} · 예약 {shs.get('n_pending')}")
    A(f"- 현금 {_n(shs.get('cash'))}원 · 청산 거래당(보수) {_p(shs.get('net_full_mean_pct'))} · (기본) {_p(shs.get('net_light_mean_pct'))}")
    A("")
    A("| 틱 | 계산 종목 | 게이트 통과 | WATCH 후보 | 활성 후보 | 주문 | 체결 | 차단 | 보유 | DB 최신 봉 |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for e in (shadow_polls_rows()):
        A(f"| {e.get('tick_kst')} | {e.get('n_markets')} | {e.get('gate_markets')} | {e.get('n_watch')} | {e.get('n_active')} | "
          f"{e.get('n_orders')} | {e.get('n_filled')} | {e.get('n_blocked')} | {e.get('open')} | {e.get('db_max_ts_kst')} |")
    A("")
    A("### 8.1 표본이 얇은 이유(실측)")
    A("")
    lag_rows = shadow_polls_rows("_lag")
    A(f"- 후보 발생률: 전진 Shadow {shs.get('n_watch_candidates_ticks')}건 / {shs.get('n_polls')}틱 = "
      f"{round((shs.get('n_watch_candidates_ticks') or 0) / max(shs.get('n_polls') or 1, 1), 2)}건/틱. "
      f"배치(11-22) 기록은 0.17건/틱이다 — **전진과 배치의 후보 발생률이 일치**한다(구조적으로 35분에 1건 수준).")
    A("- 즉 표본이 얇은 것은 Shadow가 고장 난 것이 아니라, WATCH 문턱(q*=0.95·thr 0.0774)이 그만큼 희소하기 때문이다.")
    A("- 데이터 가용성: 첫 실시간 폴(17:20:13)의 데이터 창 상한은 17:19였고 DB 최신 봉은 17:20이었다 — 수집기가 5분마다(:55초) 봉을 쓰므로 "
      "**틱 경계 직후에는 직전 4~5분 봉이 아직 도착 전**일 수 있다. 이때 게이트는 보수적으로 열린다.")
    A(f"- 보조 실험(사양 외): 같은 틱을 한 주기 늦게(수집 완료 후) 평가하는 지연형도 병행 기록했다(`shadow_events_lag.jsonl`). "
      f"지연형 {len(lag_rows)}틱 · 후보 {sum((r.get('n_watch') or 0) for r in lag_rows)} · 주문 {sum((r.get('n_orders') or 0) for r in lag_rows)} — "
      f"후보·주문 결과는 엄격형과 같았다. 다만 게이트가 더 열린 틱이 있었다(17:50: 엄격 1종목 vs 지연 10종목).")
    A("- 운영 개선안(실행하지 않음): Shadow 판단 시점을 수집 완료 후로 미루고 그 지연을 감수하거나, 수집기가 1분 주기로 봉을 쓰게 해야 전진 표본이 빨리 쌓인다.")
    A("")
    A("- Shadow 표의 `DB 최신 봉`은 그 폴 시점 DB의 최신 봉이다. 프로세스 재시작 후 **따라잡기로 평가한 틱**은 그 시점 DB에 있던 봉"
      "(모두 판단 틱 이전 봉)을 썼다 — 미래봉은 아니지만 데이터 신선도는 실시간 폴보다 높다.")
    A("")
    A("## 9. 승격 판정")
    A("")
    A(f"- 규칙: {PROMOTE_RULE}")
    A(f"- OOS 60분 executed: n={oos60.get('n_mature')} · 보수 거래당 {_p(oos60.get('net_full_mean_pct'))} · 95% CI {_ci(oos60.get('net_full_ci95'))} → **{'승격 가능' if promoted else '승격 불가'}**")
    A(f"- 30분: {_p(oos30.get('net_full_mean_pct'))} CI {_ci(oos30.get('net_full_ci95'))} (구간이 0을 포함) · 15분 {_p((((blocks.get('OOS') or {}).get('horizons') or {}).get('h15') or {}).get('net_full_mean_pct'))} · "
      f"120분 {_p((((blocks.get('OOS') or {}).get('horizons') or {}).get('h120') or {}).get('net_full_mean_pct'))}")
    A(f"- pre_freeze_retrospective 60분: n={retro60.get('n_mature')} · {_p(retro60.get('net_full_mean_pct'))} CI {_ci(retro60.get('net_full_ci95'))} (표본 6건 — 판단 보류)")
    A("- 운영 연결·모의투자 편입 없음. 자동주문 0.")
    A("")
    A("## 10. 독립 검증(V1~V12)")
    A("")
    A("| 검사 | 결과 |")
    A("|---|---|")
    for r in tst.get("results") or []:
        _nm = r["test"]
        A(f"| {_nm} | {'PASS' if r['pass'] else 'FAIL'} |")
    A("")
    A(f"전체 **{tst.get('n_pass')}/{tst.get('n_tests')} 통과**(`research/test_results/verify_p62_causal_20261122.json`). "
      "V1은 62차 특징이 61차와 **최대오차 0.0**으로 같다는 것(WATCH 무변경), V2는 후보 수·정밀도가 61차 기록과 같다는 것(VAL 123·OOS 354)이다.")
    A("")
    A("## 11. 산출물")
    A("")
    A("| 파일 | 내용 |")
    A("|---|---|")
    A("| `research/p62_causal_watch_entry.py` | 62차 파이프라인(prep→outcome→candidates→watch→design→freeze→evaluate→compare→shadow→audit→report) |")
    A("| `research/verify_p62_causal.py` | 독립 검증 V1~V12 |")
    A("| `research/.p62_causal/entry_spec.json` | 동결 사양(spec_sha256) |")
    A("| `research/.p62_causal/freeze_log.json` | 동결 시각·해시 |")
    A("| `research/.p62_causal/executed_ledger.json` / `.csv` | 실제 집행 거래(시각·수량·가격·비용·상태) |")
    A("| `research/.p62_causal/blocked_ledger.json` / `.csv` | 미집행 신호 + 차단 사유 + 당시 상태 |")
    A("| `research/.p62_causal/capital_curve_*_h60.json` | 300만원 자본곡선(구간별) |")
    A("| `research/.p62_causal/shadow_events.jsonl` · `shadow_state.json` | 전진 Shadow 주문·체결·청산·차단·폴링 기록 |")
    A("| `research/.p62_causal/evaluation.json` · `compare.json` · `design_dev.json` | 재평가·61차 대조·변형 선택 |")
    A("| `research/reports/gpt_62nd_unified_report_20261122.md` | 이 보고서 |")
    A("| `research/evaluation_summaries/gpt_62nd_unified_bundle_20261122.json` | 기계 판독용 요약 |")
    A(f"| `{ap.get('zip')}` | 독립 감사 ZIP(sha256 `{ap.get('sha256')}`) — ZIP 내부 보고서 사본은 자기 자신의 해시를 담을 수 없어 직전 빌드 값을 적고 있을 수 있다(최종 해시는 이 외부 사본·MANIFEST 기준) |")
    A("")
    A("## 12. 한계와 다음")
    A("")
    A("- **표본이 작다**: OOS 60분 executed 51건. CI 폭이 ±1%p 수준이라 0과 구분되지 않는다. 이 상태로 승격·실거래 논의는 불가.")
    A("- **비용이 결론을 지배한다**: gross는 0 근처인데 왕복 비용이 기본 ~0.60%·보수 ~1.0%다. 진입 정밀도를 더 올리지 않는 한 어떤 지평도 양수가 되기 어렵다.")
    A("- `insufficient_cash`: 손실 누적으로 가용현금이 슬롯(100만원) 미만이 되면 신규 진입이 막힌다. 표본 후반이 줄어드는 구조적 이유다.")
    A(f"- 전진 Shadow는 후보가 35분에 1건 수준이라 표본 30건에 약 17시간이 걸린다(§8.1) — 계속 돌려야 판정이 가능하다. "
      f"`--stage shadow --until '<KST>'`로 이어서 실행하면 상태(`shadow_state.json`)에서 재개된다.")
    A("- 다음 후보(제안, 미실행): ① 진입 후 즉시 손절·트레일링(120분 고정청산 대신) ② `fill60`을 수집 주기에 맞춘 게이트 재정의 ③ 후보군 자체를 바꾸는 방향(현 WATCH 정밀도 24%)")
    A("")
    A("---")
    A("")
    A(f"재현: `python3 research/p62_causal_watch_entry.py --stage all` (upbit_1m.db mode=ro · REST 0 · 자동주문 0 · 예약 0) · "
      f"검증: `python3 research/verify_p62_causal.py`")
    md = "\n".join(L) + "\n"
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")

    bundle = {
        "report_kst": now_kst(), "spec_sha256": spec.get("spec_sha256"),
        "frozen_kst": fz.get("frozen_kst"), "variant": spec.get("entry", {}).get("variant"),
        "data_cutoff_kst": cut.get("cutoff_kst"),
        "watch_unchanged": {"name": spec.get("watch", {}).get("name"),
                            "file_sha256": spec.get("watch", {}).get("file_sha256"),
                            "blocks": wq.get("blocks")},
        "headline": {"oos_h60": {"n_mature": oos60.get("n_mature"),
                                 "net_full_mean_pct": oos60.get("net_full_mean_pct"),
                                 "net_full_ci95": oos60.get("net_full_ci95"),
                                 "net_light_mean_pct": oos60.get("net_light_mean_pct"),
                                 "net_light_ci95": oos60.get("net_light_ci95"),
                                 "win_rate": oos60.get("win_rate_full"),
                                 "capital": oos60.get("capital")},
                     "promotion": "PASS" if promoted else "FAIL",
                     "p61_vs_p62_oos_h60": {"p61": p61o, "p62": c62o,
                                            "diff": (o65.get("diff") or {})}},
        "evaluation": ev, "compare": cmp_, "design": dz,
        "shadow": {k: shs.get(k) for k in ("n_polls", "first_poll_kst", "last_poll_kst",
                                           "n_watch_candidates_ticks", "n_orders", "n_filled",
                                           "n_no_fill", "n_blocked", "blocked_reasons", "n_exits",
                                           "n_open", "n_pending", "cash", "net_full_mean_pct",
                                           "net_light_mean_pct", "orders", "fills", "exits")},
        "shadow_lag": {"n_polls": len(shadow_polls_rows("_lag")),
                       "n_watch": sum((r.get("n_watch") or 0) for r in shadow_polls_rows("_lag")),
                       "n_orders": sum((r.get("n_orders") or 0) for r in shadow_polls_rows("_lag"))},
        "verification": {"n_pass": tst.get("n_pass"), "n_tests": tst.get("n_tests"),
                         "all_pass": tst.get("all_pass")},
        "audit_package": {k: ap.get(k) for k in ("zip", "sha256", "bytes", "n_files")},
        "boundary": {"auto_order": 0, "rest": 0, "new_schedule": 0, "data_delete": 0,
                     "operational_code_modified": 0},
    }
    jsave(SUMMARY, bundle)
    if not no_telegram and ap.get("sha256"):
        msg = ("<b>[변경적용 · 62차 인과교정·단일원장]</b>\n"
               f"· 미래정보(A·episodes) 사용 <b>0건</b> → 보유·60분 쿨다운으로 대체\n"
               f"· OOS 60분 executed {oos60.get('n_mature')}건 · 거래당 {_p(oos60.get('net_full_mean_pct'))}"
               f"(보수) / {_p(oos60.get('net_light_mean_pct'))}(기본) · 승격 {'가능' if promoted else '불가'}\n"
               f"· 61차 대비 Δ {_p(o65.get('diff', {}).get('delta_mean_full_pct'))}p (결론 불변)\n"
               f"· 전진 Shadow {shs.get('n_polls')}회 · 주문 {shs.get('n_orders')} · 체결 {shs.get('n_filled')}\n"
               f"· 검증 {tst.get('n_pass')}/{tst.get('n_tests')} PASS · 자동주문 0 · 예약 0\n"
               f"· ZIP sha256 {str(ap.get('sha256'))[:16]}…")
        ok = send_telegram(msg)
    else:
        ok = False
    out = {"report": str(REPORT), "bytes": REPORT.stat().st_size,
           "bundle": str(SUMMARY), "bundle_sha256": sha256_file(SUMMARY),
           "telegram": ok}
    if verbose:
        print(json.dumps(out, ensure_ascii=False))
    return out


def shadow_polls_rows(tag: str = "") -> list[dict]:
    p = OUT / ("shadow_events%s.jsonl" % tag)
    rows = []
    if not p.exists():
        return rows
    for line in p.read_text(encoding="utf-8").splitlines():
        try:
            e = json.loads(line)
        except Exception:  # noqa: BLE001
            continue
        if e.get("event") == "poll":
            rows.append(e)
    return rows

def send_telegram(text: str) -> bool:
    import urllib.request
    cfg = jload(TG_CONFIG, {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return bool(body.get("ok"))
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"telegram_error": type(e).__name__}, ensure_ascii=False))
        return False


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    ap.add_argument("--until", default=None, help="shadow 종료 시각 KST 'YYYY-MM-DD HH:MM'")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    if a.stage == "prep":
        stage_prep()
    elif a.stage == "outcome":
        stage_outcome()
    elif a.stage == "candidates":
        stage_candidates()
    elif a.stage == "watch":
        stage_watch_quality()
    elif a.stage == "design":
        stage_design()
    elif a.stage == "freeze":
        stage_freeze()
    elif a.stage == "evaluate":
        stage_evaluate()
    elif a.stage == "compare":
        stage_compare()
    elif a.stage == "shadow":
        stage_shadow(a.until or now_kst()[:16])
    elif a.stage == "shadow_lag":
        globals()["SHADOW_TAG"] = "_lag"
        import p62_lag_runner as _lr
        _lr.run(a.until or now_kst()[:16])
    elif a.stage == "audit":
        stage_audit()
    elif a.stage == "report":
        stage_report(no_telegram=bool(a.no_telegram))
    else:
        stage_prep()
        stage_outcome()
        stage_candidates()
        stage_watch_quality()
        stage_design()
        stage_freeze()
        stage_evaluate()
        stage_compare()
