#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/market_common.py — 3시장(UP·KR·US) 자가발전 공통 인터페이스 (GPT 29차 P1-3)

목적
  세 시장에 흩어져 있던 자가발전 연구의 **공통 골격**만 한 곳에 모은다. 기존에 작동 중인
  수집기(collector `check.sh`)와 전진검증 트랙(`forward_tracker.py`)은 **재작성하지 않는다**.
  이 모듈은 그 위에 얹는 래퍼/어댑터 계층이며, 시장별 차이(거래시간·유동성·가격제한·상대강도)는
  `market_adapters.py`의 어댑터가 공급한다.

공통 계약
  1) `SessionCalendar` — 시장별 거래일/세션 경계. 라벨·시뮬이 세션을 넘지 않게 자른다.
  2) `MarketAdapter` — DB(읽기전용)·유니버스·유동성 바닥·가격 바닥·상대강도·기존 전진 트랙 장부를
     노출하는 추상 인터페이스.
  3) `EventLabeler` — 신호봉 t 이후 H분 내 +5% 도달(사건) 라벨. t 시점까지의 값만 특징에 쓰고,
     라벨은 미래 구간에서만 만든다(누수 차단). 세션 종료로 관측이 끊기면 `censored`.
  4) `HypothesisGenerator` — DEV 구간 분위수로만 문턱을 정하는 2~3조건 격자(미래 정보 0).
  5) `CandidateEvaluator` — 정확 단측 이항검정(Bonferroni) + 온라인 FIFO(일 예산 10)/종목 30분 쿨다운
     + 왕복비용 시뮬. `online_evaluator.py`와 **같은 정의**를 쓴다(특징은 그 함수를 직접 import).
  6) `ShadowRunner` — 동결 후보를 HOLD 구간에서 1회만 전진 실행(같은 HOLD 재사용 금지).
  7) `FailureLedger` — 모든 시험·실패 사유·동결·Shadow 결과를 append-only SQLite에 남긴다.

DB 규약: 운영 1분봉 DB는 `mode=ro`로만, 종목·기간을 좁힌 짧은 SELECT로 읽는다(운영 수집기 잠금 0).
출력: 호출자가 지정한 격리 디렉터리(예: `research/.p1_e2e_test/`)에만 쓴다.

사용: `verify_three_market_e2e.py`가 세 어댑터로 `run_e2e_cycle`을 1회씩 돌린다.
"""
from __future__ import annotations

import bisect
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import sys
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import online_evaluator as OE  # noqa: E402  특징·상수 정의 재사용(단일 정의)

TP = 0.05                       # 사건·익절 기준(+5%), 상한 없음
SL = 0.03                       # 시뮬 손절(-3%)
HORIZON = {"UP": 60, "KR": 60, "US": 60}      # 라벨·시뮬 지평(분)
FEE = {"UP": 0.0020, "KR": 0.0041, "US": 0.0020}   # 왕복 비용(기존 정의 그대로)
COOLDOWN_SEC = 1800
BUDGET_PER_DAY = 10
GRID_VERSION = "market_common/grid/1.0.0"
COMMON_VERSION = "market_common/1.0.0"

FEATURE_NAMES = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5m", "vol_ratio",
                 "z_vol", "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open",
                 "up_frac", "tv5_share", "prior15", "ret1_sum5"]

KST = _dt.timezone(_dt.timedelta(hours=9))


# ───────────────────────────────────────────────────── 세션 달력
class SessionCalendar:
    """시장별 거래일·세션 경계. ts는 UTC epoch(초) 정수 배열.

    UP: 24시간, 거래일 = KST 날짜, 세션 '24h'
    KR: 09:00~15:30 KST, 거래일 = KST 날짜, 세션 'reg' (주말 제외)
    US: 정규 09:30~16:00 ET / 프리 04:00~09:30 / 애프터 16:00~20:00, 거래일 = ET 날짜.
        서머타임은 zoneinfo(America/New_York)로 날짜별 오프셋을 계산해 처리한다.
    """

    def __init__(self, market: str):
        if market not in ("UP", "KR", "US"):
            raise ValueError(market)
        self.market = market
        self._off_cache: dict[int, int] = {}

    # UTC epoch -> 시장 현지 분(0~1439)과 날짜(YYYY-MM-DD)
    def _local(self, ts: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        ts = np.asarray(ts, dtype=np.int64)
        if self.market == "US":
            try:
                from zoneinfo import ZoneInfo
                tz = ZoneInfo("America/New_York")
            except Exception:                                    # pragma: no cover
                tz = None
            # 날짜별 오프셋(초)을 캐시. UTC 일 단위로 근사 후 실제 tz로 보정.
            days = (ts // 86400).astype(np.int64)
            offs = np.empty(len(ts), dtype=np.int64)
            for d in np.unique(days):
                o = self._off_cache.get(int(d))
                if o is None:
                    dt = _dt.datetime.fromtimestamp(int(d) * 86400 + 12 * 3600, _dt.timezone.utc)
                    if tz is not None:
                        o = int(dt.astimezone(tz).utcoffset().total_seconds())
                    else:                                        # 2026-11: EST(-5h) 고정
                        o = -5 * 3600
                    self._off_cache[int(d)] = o
                offs[days == d] = o
            loc = ts + offs
            d = loc // 86400
            tod = ((loc % 86400) // 60).astype(np.int64)
            labels = np.array([_dt.datetime.fromtimestamp(int(x) * 86400, _dt.timezone.utc).strftime("%Y-%m-%d")
                               for x in d], dtype=object) if len(d) else np.array([], dtype=object)
        else:
            loc = ts + 9 * 3600
            d = loc // 86400
            tod = ((loc % 86400) // 60).astype(np.int64)
            labels = np.array([_dt.datetime.fromtimestamp(int(x) * 86400, _dt.timezone.utc).strftime("%Y-%m-%d")
                               for x in d], dtype=object) if len(d) else np.array([], dtype=object)
        return tod, labels

    def session_of(self, ts) -> np.ndarray:
        tod, labels = self._local(ts)
        if self.market == "UP":
            return np.full(len(tod), "24h", dtype=object)
        wd = np.array([_dt.date.fromisoformat(str(x)).weekday() for x in labels]) if len(labels) else np.array([], int)
        wk = wd < 5
        if self.market == "KR":
            return np.where((tod >= 540) & (tod <= 930) & wk, "reg", "out").astype(object)
        return np.where((tod >= 240) & (tod < 570) & wk, "pre",
                        np.where((tod >= 570) & (tod <= 960) & wk, "reg",
                                 np.where((tod > 960) & (tod <= 1200) & wk, "aft", "out"))).astype(object)

    def day_key(self, ts) -> np.ndarray:
        _, labels = self._local(ts)
        return labels

    def session_minutes(self, session: str) -> int:
        return {"24h": 1440, "reg": 390 if self.market == "US" else 390, "pre": 330, "aft": 240}[session]

    def tradable(self, ts) -> np.ndarray:
        s = self.session_of(ts)
        if self.market == "UP":
            return np.ones(len(s), dtype=bool)
        return s == "reg" 


# ───────────────────────────────────────────────────── 봉 블록
@dataclass
class BarBlock:
    """한 종목·한 거래일·한 세션의 연속 봉. 세션 밖 라벨 누수를 막기 위한 절단 단위."""
    symbol: str
    day: str
    session: str
    ts: np.ndarray
    o: np.ndarray
    h: np.ndarray
    l: np.ndarray
    c: np.ndarray
    v: np.ndarray
    tv: np.ndarray

    def __len__(self):
        return len(self.ts)


def cut_blocks(symbol: str, ts, o, h, l, c, v, tv, calendar: SessionCalendar,
               max_gap_sec: int = 120, sessions=("24h", "reg")) -> list[BarBlock]:
    """세션·거래일·데이터 공백으로 연속 블록을 자른다. 라벨이 블록 밖으로 새지 않는다."""
    ts = np.asarray(ts, dtype=np.int64)
    if len(ts) == 0:
        return []
    sess = calendar.session_of(ts)
    day = calendar.day_key(ts)
    brk = np.where(np.diff(ts) > max_gap_sec)[0]
    starts = np.concatenate([[0], brk + 1])
    ends = np.concatenate([brk + 1, [len(ts)]])
    out = []
    for s, e in zip(starts, ends):
        if e - s < 20:
            continue
        if sess[s] not in sessions:
            continue
        if np.any(sess[s:e] != sess[s]) or np.any(day[s:e] != day[s]):
            # 같은 세션·날짜 안에서도 경계가 섞이면 잘라 다시 시도
            sub = _cut_by_mark(symbol, ts, o, h, l, c, v, tv, sess, day, s, e, sessions, max_gap_sec)
            out.extend(sub)
            continue
        out.append(BarBlock(symbol, str(day[s]), str(sess[s]), ts[s:e], o[s:e], h[s:e],
                            l[s:e], c[s:e], v[s:e], tv[s:e]))
    return out


def _cut_by_mark(symbol, ts, o, h, l, c, v, tv, sess, day, s, e, sessions, max_gap_sec):
    out, a = [], s
    for k in range(s + 1, e + 1):
        if k == e or sess[k] != sess[a] or day[k] != day[a] or ts[k] - ts[k - 1] > max_gap_sec:
            if k - a >= 20 and sess[a] in sessions:
                out.append(BarBlock(symbol, str(day[a]), str(sess[a]), ts[a:k], o[a:k], h[a:k],
                                    l[a:k], c[a:k], v[a:k], tv[a:k]))
            a = k
    return out


# ───────────────────────────────────────────────────── 사건 라벨
class EventLabeler:
    """+5% 도달 사건 라벨러.

    신호봉 t의 기준가는 **종가 c[t]**(관측 가능)이고, 사건은 t+1..t+H 안의 고가가
    c[t]*(1+TP)를 처음 넘은 순간이다. 블록(세션)이 H봉보다 짧으면 `censored`.
    """

    def __init__(self, market: str, calendar: SessionCalendar, tp: float = TP):
        self.market = market
        self.cal = calendar
        self.tp = tp
        self.H = HORIZON[market]

    def label_block(self, b: BarBlock, idx: np.ndarray) -> dict:
        H = self.H
        n = len(b)
        idx = np.asarray(idx, dtype=np.int64)
        ok = (idx >= 60) & (idx + H < n)
        res = dict(idx=idx, ok=ok, lab=np.full(len(idx), -1, np.int8),
                   fwd_max=np.full(len(idx), np.nan), fwd_ret=np.full(len(idx), np.nan),
                   event_off=np.full(len(idx), -1, np.int32))
        if not ok.any():
            return res
        ii = idx[ok]
        c = b.c
        hw = np.lib.stride_tricks.sliding_window_view(b.h, H)        # row j: h[j .. j+H-1]
        cw = np.lib.stride_tricks.sliding_window_view(b.c, H)
        # 진입 기준(신호봉 종가) 이후 H봉: row ii+1
        fmax = hw[ii + 1].max(1)
        fend = cw[ii + 1][:, -1]
        res["fwd_max"][ok] = fmax / np.maximum(c[ii], 1e-12) - 1.0
        res["fwd_ret"][ok] = fend / np.maximum(c[ii], 1e-12) - 1.0
        lab = (fmax >= c[ii] * (1 + self.tp)).astype(np.int8)
        res["lab"][ok] = lab
        # 최초 도달 오프셋(사건 시각) — 이긴 표본만 계산
        for k in np.where(lab == 1)[0]:
            row = hw[ii[k] + 1]
            hit = np.nonzero(row >= c[ii[k]] * (1 + self.tp))[0]
            res["event_off"][np.where(ok)[0][k]] = int(hit[0]) + 1 if len(hit) else -1
        return res


# ───────────────────────────────────────────────────── 가설 격자
class HypothesisGenerator:
    """DEV 분위수로만 문턱을 고르는 2~3조건 격자. 미래 구간 정보 0.

    조건은 트레일링 특징에만 걸린다. 문턱은 DEV의 분위수(10/25/50% 또는 50/75/90%)에서
    뽑으므로, 다른 시장·다른 구간에서도 같은 방식으로 재생성된다.
    """

    SPECS = {
        "UP": dict(feats=["ret60", "range_pos", "z_vol", "tv5_share", "vcontract", "ret60_btc"],
                   qs=[0.10, 0.50, 0.90]),
        "KR": dict(feats=["ret60", "range_pos", "z_vol", "tv5_share", "vcontract", "ret60_rel"],
                   qs=[0.10, 0.50, 0.90]),
        "US": dict(feats=["ret60", "range_pos", "z_vol", "tv5_share", "vcontract", "ret60_rel"],
                   qs=[0.10, 0.50, 0.90]),
    }

    def __init__(self, market: str, max_conditions: int = 3):
        self.market = market
        self.max_conditions = max_conditions
        self.spec = self.SPECS[market]

    def _threshold(self, vals: np.ndarray, feat: str, q: float):
        v = vals[np.isfinite(vals)]
        if len(v) < 50:
            return None
        thr = float(np.quantile(v, q))
        if not np.isfinite(thr):
            return None
        # 분위수가 낮은 쪽(작을수록 강한 조건) → op '<=' / 높은 쪽 → '>='
        op = "<=" if q <= 0.5 else ">="
        return (feat, op, round(thr, 6))

    def propose(self, dev_feats: dict[str, np.ndarray]) -> list[dict]:
        cands = []
        for feat in self.spec["feats"]:
            if feat not in dev_feats:
                continue
            for q in self.spec["qs"]:
                t = self._threshold(dev_feats[feat], feat, q)
                if t:
                    cands.append(t)
        uniq = []
        seen = set()
        for t in cands:
            if t in seen:
                continue
            seen.add(t)
            uniq.append(t)
        hypos = []
        for a in range(len(uniq)):
            for b in range(a + 1, len(uniq)):
                if uniq[a][0] == uniq[b][0]:
                    continue
                hypos.append(dict(conditions=[uniq[a], uniq[b]]))
        if self.max_conditions >= 3:
            for a in range(len(uniq)):
                for b in range(a + 1, len(uniq)):
                    for c in range(b + 1, len(uniq)):
                        fs = {uniq[a][0], uniq[b][0], uniq[c][0]}
                        if len(fs) < 3:
                            continue
                        hypos.append(dict(conditions=[uniq[a], uniq[b], uniq[c]]))
        for k, hyp in enumerate(hypos):
            hyp["id"] = "H%04d" % k
            hyp["grid_version"] = GRID_VERSION
        return hypos

    @staticmethod
    def mask(hyp: dict, feats: dict[str, np.ndarray], n: int) -> np.ndarray:
        m = np.ones(n, dtype=bool)
        for feat, op, thr in hyp["conditions"]:
            v = feats[feat]
            m &= (v <= thr) if op == "<=" else (v >= thr)
        return m


# ───────────────────────────────────────────────────── 정확 이항검정
def binom_sf(k: int, n: int, p0: float) -> float:
    """P(X >= k) under Binomial(n, p0) — scipy 없이 정확 계산."""
    if n <= 0:
        return 1.0
    p0 = min(max(float(p0), 1e-9), 1 - 1e-9)
    ks = max(int(k), 0)
    if ks <= 0:
        return 1.0
    # 꼬리합: log-space 누적
    tot = 0.0
    for i in range(ks, n + 1):
        tot += math.exp(math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1)
                        + i * math.log(p0) + (n - i) * math.log(1 - p0))
    return min(1.0, tot)


def code_hash(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()[:16]


# ───────────────────────────────────────────────────── 패널·평가·Shadow
@dataclass
class Panel:
    market: str
    ts: np.ndarray
    sym: np.ndarray          # int32 symbol index
    sym_names: list[str]
    day: np.ndarray          # object YYYY-MM-DD
    sess: np.ndarray
    feats: np.ndarray        # (n, 18) online_evaluator 정의
    price: np.ndarray
    lab: np.ndarray          # 1 사건 / 0 비사건 / -1 censored
    fwd_max: np.ndarray
    fwd_ret: np.ndarray
    event_off: np.ndarray
    ent: np.ndarray          # 신호봉 다음 봉 종가(진입가)
    tp_off: np.ndarray       # 진입 후 +5% 첫 도달 오프셋(-1 없음)
    sl_off: np.ndarray
    cend: np.ndarray         # H봉 뒤 종가
    ret60_rel: np.ndarray    # 시장(또는 BTC) 대비 60분 상대강도
    meta: dict = field(default_factory=dict)

    def as_featdict(self) -> dict:
        d = {name: self.feats[:, i].astype(np.float64) for i, name in enumerate(FEATURE_NAMES)}
        d["ret60_btc"] = self.ret60_rel if self.market == "UP" else np.full(len(self.ts), np.nan)
        d["ret60_rel"] = self.ret60_rel
        return d


def simulate_trade(p: Panel, i: int, fee: float) -> dict:
    """진입 i+1봉 종가, 이후 H봉 내 +5% 익절/-3% 손절(동봉 동시 통과 시 손절), 미달 시 종가 청산."""
    ent = float(p.ent[i])
    if not np.isfinite(ent) or ent <= 0:
        return dict(gross=0.0, net=0.0, code="censored", hold=0)
    if not np.isfinite(p.cend[i]):
        return dict(gross=0.0, net=0.0, code="censored", hold=0, entry=ent)
    tp, sl = int(p.tp_off[i]), int(p.sl_off[i])
    if tp > 0 and (sl <= 0 or tp < sl):
        gross, code, hold = TP * 100, "tp", tp
    elif sl > 0:
        gross, code, hold = -SL * 100, "sl", sl
    else:
        gross, code, hold = (float(p.cend[i]) / ent - 1.0) * 100, "time", HORIZON[p.market]
    return dict(gross=gross, net=gross - fee * 100, code=code, hold=hold, entry=ent)


class CandidateEvaluator:
    """온라인 FIFO(일 예산 10) + 종목 30분 쿨다운 + 정확 이항검정 + Bonferroni.

    선택은 "그 시점까지 관측된 후보만" 규칙을 지키면서, 30분 쿨다운 그리디(가장 이른 신호 우선)와
    일별 예산을 **정확히** 재현하도록 벡터화했다(쿨다운에 걸린 행은 어차피 뒤에서 버려지고,
    예산 초과분은 그날 뒤 전부 버려지므로 "마스크 행 기준 쿨다운 → 그날 첫 budget개"와 동치다).
    """

    def __init__(self, market: str):
        self.market = market
        self.fee = FEE[market]
        self.H = HORIZON[market]

    def select(self, p: Panel, mask: np.ndarray, idx: np.ndarray | None = None,
               budget: int = BUDGET_PER_DAY, cd: int = COOLDOWN_SEC) -> np.ndarray:
        if idx is None:
            idx = np.where(mask)[0]
        else:
            idx = idx[mask[idx]]
        if len(idx) == 0:
            return np.array([], dtype=np.int64)
        ts_all = p.ts[idx]
        order = np.argsort(ts_all, kind="stable")          # 시간순
        idx_s = idx[order]
        sym_s = p.sym[idx_s].astype(np.int64)
        ts_s = p.ts[idx_s].astype(np.int64)

        # 1) 종목별 30분 쿨다운(가장 이른 신호부터 그리디)
        keep = np.zeros(len(idx_s), dtype=bool)
        bys = np.lexsort((ts_s, sym_s))
        s2, t2 = sym_s[bys], ts_s[bys]
        starts = np.concatenate([[0], np.where(s2[1:] != s2[:-1])[0] + 1, [len(s2)]])
        for a, b in zip(starts[:-1], starts[1:]):
            T = t2[a:b]
            i = 0
            while i < len(T):
                keep[bys[a + i]] = True
                i = int(np.searchsorted(T, T[i] + cd, "left"))
        idx_c = idx_s[keep]

        # 2) 일별 예산(그날 가장 이른 신호부터)
        day_s = np.array([str(x) for x in p.day[idx_c]], dtype=object)
        out, cur, used = [], None, 0
        for i, d in zip(idx_c, day_s):
            if d != cur:
                cur, used = d, 0
            if used >= budget:
                continue
            out.append(int(i))
            used += 1
        return np.array(out, dtype=np.int64)

    def metrics(self, p: Panel, sel: np.ndarray, period_mask: np.ndarray,
                with_recall: bool = False) -> dict:
        """선택 집합의 정밀도·재현율·비용후 성과. censored는 정밀도 분모에서 제외."""
        if len(sel) == 0:
            return dict(n=0, n_unlab=0, tp=0, fp=0, precision=None, recall=None,
                        net_mean=None, net_sum=0.0, win_rate=None, tp_rate=None, sl_rate=None,
                        base_rate=None, lift=None, p_value=None, n_events=0)
        lab = p.lab[sel]
        unl = lab >= 0
        n_unl = int(unl.sum())
        tp = int((lab == 1).sum())
        fp = int((lab == 0).sum())
        trades = [simulate_trade(p, int(i), self.fee) for i in sel]
        net = np.array([t["net"] for t in trades if t.get("code") != "censored"], dtype=np.float64)
        codes = [t.get("code") for t in trades if t.get("code") != "censored"]
        pm = period_mask & (p.lab >= 0)
        base = float((p.lab[pm] == 1).mean()) if pm.any() else float("nan")
        prec = tp / n_unl if n_unl else None
        rec, n_ev = (self._recall(p, sel, period_mask) if with_recall else (None, 0))
        return dict(n=int(len(sel)), n_unlab=n_unl, tp=tp, fp=fp,
                    precision=(round(prec, 4) if prec is not None else None),
                    recall=rec, n_events=n_ev,
                    net_mean=(round(float(net.mean()), 4) if len(net) else None),
                    net_sum=(round(float(net.sum()), 4) if len(net) else None),
                    n_trades=int(len(net)),
                    win_rate=round(float((net > 0).mean()), 4) if len(net) else None,
                    tp_rate=round(float(np.mean([c == "tp" for c in codes])), 4) if codes else None,
                    sl_rate=round(float(np.mean([c == "sl" for c in codes])), 4) if codes else None,
                    base_rate=(round(base, 4) if np.isfinite(base) else None),
                    lift=(round(prec / base, 4) if prec is not None and np.isfinite(base) and base > 0 else None),
                    p_value=(binom_sf(tp, n_unl, base) if n_unl and np.isfinite(base) else None))

    def _recall(self, p: Panel, sel: np.ndarray, period_mask: np.ndarray) -> tuple[float | None, int]:
        # 사건 = (symbol, 사건시각). 사건시각 = 신호봉 ts + event_off*60
        ev = {}
        for i in np.where(period_mask & (p.lab == 1) & (p.event_off > 0))[0]:
            key = (int(p.sym[i]), int(p.ts[i]) + int(p.event_off[i]) * 60)
            if key not in ev or int(p.ts[i]) < ev[key]:
                ev[key] = int(p.ts[i])
        if not ev:
            return None, 0
        by = {}
        for i in sel:
            by.setdefault(int(p.sym[i]), []).append(int(p.ts[i]))
        for k in by:
            by[k].sort()
        hit = 0
        for (s, et), st in ev.items():
            arr = by.get(s)
            if not arr:
                continue
            j = bisect.bisect_right(arr, et) - 1
            if j >= 0 and et - arr[j] <= self.H * 60:
                hit += 1
        return round(hit / len(ev), 4), len(ev)


class ShadowRunner:
    """동결 후보를 HOLD 구간에서 **1회만** 실행하는 전진 Shadow.

    같은 HOLD를 반복 평가하지 않기 위해 `FailureLedger.frozen`에 HOLD 구간 서명을 남기고,
    이미 소비된 HOLD면 재실행하지 않는다.
    """

    def __init__(self, ledger: "FailureLedger", market: str):
        self.ledger = ledger
        self.market = market
        self.ev = CandidateEvaluator(market)

    def run(self, p: Panel, hypo: dict, hold_mask: np.ndarray, hold_days: list[str]) -> dict:
        sig = code_hash([self.market, hypo["id"], hold_days])
        if self.ledger.holdout_used(self.market, sig):
            return dict(status="holdout_already_used", signature=sig)
        sel = self.ev.select(p, HypothesisGenerator.mask(hypo, p.as_featdict(), len(p.ts)),
                             idx=np.where(hold_mask)[0])
        m = self.ev.metrics(p, sel, hold_mask, with_recall=True)
        trades = [simulate_trade(p, int(i), self.ev.fee) for i in sel]
        for i, t in zip(sel, trades):
            self.ledger.add_shadow(self.market, hypo["id"], int(p.ts[i]), p.sym_names[int(p.sym[i])],
                                   t.get("entry"), t.get("code"), t.get("gross"), t.get("net"),
                                   int(p.lab[i]))
        self.ledger.mark_holdout(self.market, sig, hold_days[0] if hold_days else "", hold_days[-1] if hold_days else "")
        m["status"] = "shadowed"
        m["signature"] = sig
        return m


class FailureLedger:
    """append-only 격리 원장(SQLite). 시험·실패·동결·Shadow를 모두 남긴다."""

    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(self.path)
        con.execute("pragma journal_mode=WAL")
        con.executescript("""
        create table if not exists runs(market text, run_at text, version text, dataset_hash text,
            n_rows int, n_events int, n_controls int, dev_days text, val_days text, hold_days text,
            n_hypotheses int, note text);
        create table if not exists trials(market text, hypo_id text, conditions text, split text,
            n int, n_unlab int, tp int, fp int, precision real, recall real, lift real, p_value real,
            net_mean real, net_sum real, status text, reason text);
        create table if not exists failures(market text, hypo_id text, dimension text, reason text, detail text);
        create table if not exists candidates(market text, hypo_id text, frozen_at text, conditions text,
            code_hash text, dev_start text, dev_end text, val_start text, val_end text,
            hold_start text, hold_end text, dev_metrics text, val_metrics text);
        create table if not exists shadow(market text, hypo_id text, signal_ts int, symbol text,
            entry real, exit_reason text, gross_pct real, net_pct real, label int);
        create table if not exists holdouts(market text, signature text, hold_start text, hold_end text, used_at text);
        """)
        con.commit()
        self.con = con

    def _exec(self, sql, args):
        self.con.execute(sql, args)
        self.con.commit()

    def add_run(self, market, **kw):
        self._exec("insert into runs values(?,?,?,?,?,?,?,?,?,?,?,?)",
                   (market, _now(), COMMON_VERSION, kw.get("dataset_hash", ""), kw.get("n_rows", 0),
                    kw.get("n_events", 0), kw.get("n_controls", 0), ",".join(kw.get("dev_days", [])),
                    ",".join(kw.get("val_days", [])), ",".join(kw.get("hold_days", [])),
                    kw.get("n_hypotheses", 0), kw.get("note", "")))

    def add_trial(self, market, hypo, split, m, status, reason=""):
        self._exec("insert into trials values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (market, hypo["id"], json.dumps(hypo["conditions"]), split, m.get("n", 0),
                    m.get("n_unlab", 0), m.get("tp", 0), m.get("fp", 0), m.get("precision"),
                    m.get("recall"), m.get("lift"), m.get("p_value"), m.get("net_mean"),
                    m.get("net_sum"), status, reason))

    def add_failure(self, market, hypo_id, dimension, reason, detail=""):
        self._exec("insert into failures values(?,?,?,?,?)", (market, hypo_id, dimension, reason, str(detail)[:500]))

    def freeze(self, market, hypo, dev_m, val_m, days):
        self._exec("insert into candidates values(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (market, hypo["id"], _now(), json.dumps(hypo["conditions"]), code_hash(hypo),
                    days["dev"][0], days["dev"][-1], days["val"][0], days["val"][-1],
                    days["hold"][0], days["hold"][-1], json.dumps(dev_m), json.dumps(val_m)))

    def add_shadow(self, market, hypo_id, ts, symbol, entry, code, gross, net, label):
        self._exec("insert into shadow values(?,?,?,?,?,?,?,?,?)",
                   (market, hypo_id, int(ts), symbol, entry, code, gross, net, int(label)))

    def holdout_used(self, market, sig):
        r = self.con.execute("select 1 from holdouts where market=? and signature=?", (market, sig)).fetchone()
        return r is not None

    def mark_holdout(self, market, sig, a, b):
        self._exec("insert into holdouts values(?,?,?,?,?)", (market, sig, a, b, _now()))

    def counts(self) -> dict:
        q = lambda t: self.con.execute(f"select count(*) from {t}").fetchone()[0]
        return {t: q(t) for t in ("runs", "trials", "failures", "candidates", "shadow", "holdouts")}

    def close(self):
        self.con.close()


def clean_json(obj):
    """NaN/inf → null (표준 JSON). numpy 스칼라도 기본형으로."""
    if isinstance(obj, dict):
        return {str(k): clean_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [clean_json(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        v = float(obj)
        return v if math.isfinite(v) else None
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, np.ndarray):
        return clean_json(obj.tolist())
    return obj


def _now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S%z")


# ───────────────────────────────────────────────────── 공통 e2e 순환
class MarketAdapter:
    """시장별 어댑터가 구현하는 공통 인터페이스(래퍼)."""

    market: str = ""

    def __init__(self):
        self.calendar = SessionCalendar(self.market)
        self.labeler = EventLabeler(self.market, self.calendar)

    # --- 어댑터가 구현 ---
    def universe(self, days: list[str], n: int) -> list[str]:
        raise NotImplementedError

    def load_bars(self, symbols: list[str], days: list[str]) -> dict:
        raise NotImplementedError

    def blocks(self, bars: dict) -> list[BarBlock]:
        raise NotImplementedError

    def candidate_filter(self, b: BarBlock, idx: np.ndarray) -> np.ndarray:
        """시장 특화 게이트(최소가·유동성·거래정지/VI·가격제한). t 시점 관측값만 사용."""
        return idx

    def relative_strength(self, ts: np.ndarray, sym: np.ndarray, sym_names: list[str],
                          ret5: np.ndarray, ret60: np.ndarray, day: np.ndarray) -> np.ndarray:
        raise NotImplementedError

    def existing_track(self) -> dict:
        """기존 전진 트랙 장부(읽기전용 요약). 재작성 금지 계약의 증거."""
        raise NotImplementedError


def _block_trade_arrays(b: BarBlock, H: int):
    """진입·익절·손절 오프셋을 블록 단위로 벡터화(파이썬 루프 0).

    후보 i: 진입 = c[i+1], 청산 감시 = h/l/c[i+2 .. i+1+H].
    """
    n = len(b)
    ent = np.full(n, np.nan)
    tp_off = np.full(n, -1, np.int32)
    sl_off = np.full(n, -1, np.int32)
    cend = np.full(n, np.nan)
    if n < H + 3:
        return ent, tp_off, sl_off, cend
    ent[:-1] = b.c[1:]
    cend[: n - H - 1] = b.c[H + 1:]
    last = n - H - 2                      # i+2+H-1 <= n-1
    if last <= 0:
        return ent, tp_off, sl_off, cend
    hw = np.lib.stride_tricks.sliding_window_view(b.h, H)   # row j: h[j .. j+H-1]
    lw = np.lib.stride_tricks.sliding_window_view(b.l, H)
    e = b.c[1: last + 1]                                  # 진입가 c[i+1]
    R = hw[2: last + 2] / np.maximum(e[:, None], 1e-12) - 1.0
    L = lw[2: last + 2] / np.maximum(e[:, None], 1e-12) - 1.0
    mh, ml = R >= TP, L <= -SL
    tp_off[:last] = np.where(mh.any(1), mh.argmax(1) + 1, -1)
    sl_off[:last] = np.where(ml.any(1), ml.argmax(1) + 1, -1)
    return ent, tp_off, sl_off, cend


def run_e2e_cycle(adapter: MarketAdapter, workdir: str | Path, n_symbols: int = 40,
                  split_ratio=(0.55, 0.20, 0.25), seed: int = 20261120,
                  max_hypotheses: int = 0) -> dict:
    """한 시장의 격리 end-to-end 1순환.

    누적 데이터 로드 → 급등 사건·비급등 대조군 → 특징 → 가설 생성/평가(DEV) →
    검증(VAL, 1회) → 실패 원장 → 동결 → HOLD Shadow. 반환값은 그 실행의 실측 수치.
    """
    import time as _time
    t0 = _time.time()
    wd = Path(workdir)
    wd.mkdir(parents=True, exist_ok=True)
    ledger = FailureLedger(wd / "ledger.db")
    mkt = adapter.market
    H = HORIZON[mkt]
    fee = FEE[mkt]

    # 1) 누적 데이터: 최근 거래일과 유니버스(유동성 층화)
    days = adapter.trading_days()
    symbols = adapter.universe(days, n_symbols)
    bars = adapter.load_bars(symbols, days)
    blocks = adapter.blocks(bars)

    # 2) 특징·라벨·대조군
    rows = dict(ts=[], sym=[], day=[], sess=[], feats=[], price=[], lab=[], fwd_max=[], fwd_ret=[],
                event_off=[], ent=[], tp_off=[], sl_off=[], cend=[], ret5=[], ret60=[])
    sym_names = sorted(bars.keys())
    sidx = {s: k for k, s in enumerate(sym_names)}
    n_cand_before = 0
    for b in blocks:
        n = len(b)
        if n < 70 + H:
            continue
        idx = np.arange(60, n - 2, 5)                # 5분 격자(꼬리는 censored로 남긴다)
        n_cand_before += len(idx)
        idx = adapter.candidate_filter(b, idx)
        if len(idx) == 0:
            continue
        lab = adapter.labeler.label_block(b, idx)
        if not lab["ok"].any():
            continue
        ft, _sh = OE.compute_feats(mkt, b.ts, b.o, b.h, b.l, b.c, b.v, b.tv, idx)
        ent, tp_off, sl_off, cend = _block_trade_arrays(b, H)
        rows["ts"].append(b.ts[idx]); rows["sym"].append(np.full(len(idx), sidx[b.symbol], np.int32))
        rows["day"].append(np.full(len(idx), b.day, object)); rows["sess"].append(np.full(len(idx), b.session, object))
        rows["feats"].append(ft); rows["price"].append(b.c[idx])
        rows["lab"].append(lab["lab"]); rows["fwd_max"].append(lab["fwd_max"])
        rows["fwd_ret"].append(lab["fwd_ret"]); rows["event_off"].append(lab["event_off"])
        rows["ent"].append(ent[idx]); rows["tp_off"].append(tp_off[idx]); rows["sl_off"].append(sl_off[idx])
        rows["cend"].append(cend[idx])
        rows["ret5"].append(ft[:, 0].astype(np.float64)); rows["ret60"].append(ft[:, 3].astype(np.float64))

    if not rows["ts"]:
        raise RuntimeError(f"{mkt}: 후보 0 — 데이터/게이트 확인")
    cat = lambda k: np.concatenate(rows[k])
    panel = Panel(market=mkt, ts=cat("ts"), sym=cat("sym"), sym_names=sym_names, day=cat("day"),
                  sess=cat("sess"), feats=cat("feats"), price=cat("price"), lab=cat("lab"),
                  fwd_max=cat("fwd_max"), fwd_ret=cat("fwd_ret"), event_off=cat("event_off"),
                  ent=cat("ent"), tp_off=cat("tp_off"), sl_off=cat("sl_off"), cend=cat("cend"),
                  ret60_rel=np.zeros(len(cat("ts"))),
                  meta=dict(n_blocks=len(blocks), n_candidates_before_filter=n_cand_before,
                            n_symbols=len(symbols), split_ratio=list(split_ratio)))
    # 상대강도(시장 또는 BTC)
    panel.ret60_rel = adapter.relative_strength(panel.ts, panel.sym, sym_names, cat("ret5"), cat("ret60"), panel.day)

    # 3) DEV/VAL/HOLD 시점 분리(거래일 단위, 겹침 0)
    dts = sorted(set(str(x) for x in panel.day))
    nd = len(dts)
    i1 = max(1, int(round(nd * split_ratio[0])))
    i2 = max(i1 + 1, int(round(nd * (split_ratio[0] + split_ratio[1]))))
    dev_days, val_days, hold_days = dts[:i1], dts[i1:i2], dts[i2:]
    if not hold_days:
        hold_days = [dts[-1]]
        val_days = [d for d in val_days if d != hold_days[0]]
    mask_dev = np.isin(panel.day.astype(str), dev_days)
    mask_val = np.isin(panel.day.astype(str), val_days)
    mask_hold = np.isin(panel.day.astype(str), hold_days)

    # 4) 가설 생성(DEV 분위수만)
    fd = panel.as_featdict()
    dev_f = {k: v[mask_dev] for k, v in fd.items()}
    gen = HypothesisGenerator(mkt)
    hypos = gen.propose(dev_f)
    if max_hypotheses:
        hypos = hypos[:max_hypotheses]
    rng = np.random.RandomState(seed)

    # 5) DEV 평가 + 실패 원장
    ev = CandidateEvaluator(mkt)
    base_dev = float((panel.lab[mask_dev & (panel.lab >= 0)] == 1).mean())
    alpha = 0.05 / max(len(hypos), 1)
    trials, passed = [], []
    for hyp in hypos:
        m = gen.mask(hyp, fd, len(panel.ts))
        sel = ev.select(panel, m, idx=np.where(mask_dev)[0])
        mm = ev.metrics(panel, sel, mask_dev)
        trials.append((hyp, mm))
        if mm["n"] == 0:
            ledger.add_trial(mkt, hyp, "DEV", mm, "rejected", "no_selection")
            ledger.add_failure(mkt, hyp["id"], "gate", "no_selection", json.dumps(hyp["conditions"]))
            continue
        reason = ""
        if mm["n_unlab"] < 20:
            reason = "too_few_labelled"
        elif mm["lift"] is None or mm["lift"] < 1.15:
            reason = "lift_below_1.15"
        elif mm["p_value"] is None or mm["p_value"] >= alpha:
            reason = "not_significant_after_bonferroni"
        elif mm["net_mean"] is None or mm["net_mean"] <= 0:
            reason = "negative_net_after_cost"
        status = "rejected" if reason else "dev_pass"
        ledger.add_trial(mkt, hyp, "DEV", mm, status, reason)
        if reason:
            ledger.add_failure(mkt, hyp["id"], "gate", reason,
                               json.dumps(dict(n=mm["n"], n_unlab=mm["n_unlab"], lift=mm["lift"],
                                               p=mm["p_value"], net=mm["net_mean"]), default=str))
        else:
            passed.append((hyp, mm, sel))

    # 6) VAL 검증(1회) → 동결(승격) 또는 잠정 비교군 동결(비승격, Shadow만)
    frozen = None
    val_result = None
    promoted = False
    promotion_note = ""
    ordered = sorted(trials, key=lambda x: (-(x[1].get("lift") or 0), x[1].get("p_value") or 1))
    val_pool = [(h, m) for h, m in ordered if m.get("n_unlab", 0) >= 20][:8]
    val_rows = []
    for hyp, dev_m in val_pool:
        m = gen.mask(hyp, fd, len(panel.ts))
        sel = ev.select(panel, m, idx=np.where(mask_val)[0])
        vm = ev.metrics(panel, sel, mask_val, with_recall=True)
        dev_ok = any(h["id"] == hyp["id"] for h, _, _ in passed)
        alpha_val = 0.05 / max(len(val_pool), 1)      # VAL도 다중비교 보정
        vm_ok = bool(dev_ok and vm["n_unlab"] >= 10
                     and (vm["precision"] or 0) >= max(0.10, (dev_m.get("precision") or 0) * 0.6)
                     and (vm["net_mean"] or -1) > 0
                     and (vm["p_value"] is not None and vm["p_value"] < alpha_val))
        val_rows.append((hyp, dev_m, vm, vm_ok))
        ledger.add_trial(mkt, hyp, "VAL", vm, "val_pass" if vm_ok else "rejected",
                         "" if vm_ok else ("dev_not_passed" if not dev_ok else "val_failed"))
        if not vm_ok and dev_ok:
            ledger.add_failure(mkt, hyp["id"], "validation", "val_failed",
                               json.dumps(dict(n=vm["n"], n_unlab=vm["n_unlab"],
                                               prec=vm["precision"], net=vm["net_mean"]), default=str))
    for hyp, dev_m, vm, ok in val_rows:
        if ok:
            frozen = (hyp, dev_m, vm)
            promoted = True
            promotion_note = "DEV 통과 + VAL 통과 → 동결·승격"
            break
    if frozen is None and val_rows:
        # 승격 근거는 없다. 다만 e2e 순환의 Shadow 경로를 검증하기 위해 VAL 최선 후보를
        # **비승격 잠정 비교군**으로 동결하고 HOLD에서 1회만 돌린다(문턱 사후 변경 없음).
        best = max(val_rows, key=lambda x: ((x[2].get("precision") or 0), (x[1].get("lift") or 0)))
        if (best[2].get("n_unlab") or 0) >= 5:
            frozen = (best[0], best[1], best[2])
            promoted = False
            promotion_note = "DEV/VAL 승격 기준 미달 → 잠정 비교군(비승격)으로만 HOLD Shadow 실행"
    if frozen is None:
        promotion_note = "VAL 표본 부족으로 동결·Shadow 생략"

    shadow = None
    if frozen:
        hyp, dev_m, vm = frozen
        ledger.freeze(mkt, hyp, dev_m, vm, dict(dev=dev_days, val=val_days, hold=hold_days))
        sr = ShadowRunner(ledger, mkt)
        shadow = sr.run(panel, hyp, mask_hold, hold_days)
        shadow["promoted"] = promoted
        shadow["promotion_note"] = promotion_note

    # 7) 결과 요약
    n_ev_dev = int((mask_dev & (panel.lab == 1)).sum())
    n_ev_val = int((mask_val & (panel.lab == 1)).sum())
    n_ev_hold = int((mask_hold & (panel.lab == 1)).sum())
    res = dict(
        market=mkt, version=COMMON_VERSION, grid_version=GRID_VERSION,
        db=str(Path(adapter.db_path).relative_to(WS)) if str(adapter.db_path).startswith(str(WS)) else Path(adapter.db_path).name,
        db_access="mode=ro (짧은 블록 SELECT)",
        days=dict(all=dts, dev=dev_days, val=val_days, hold=hold_days),
        split_ratio=list(split_ratio),
        n_symbols=len(symbols), n_blocks=len(blocks),
        n_candidates_raw=int(n_cand_before), n_candidates=int(len(panel.ts)),
        n_events=int((panel.lab == 1).sum()), n_controls=int((panel.lab == 0).sum()),
        n_censored=int((panel.lab < 0).sum()),
        base_rate=round(float((panel.lab[panel.lab >= 0] == 1).mean()), 4),
        dev=dict(rows=int(mask_dev.sum()), events=n_ev_dev,
                 base_rate=round(float((panel.lab[mask_dev & (panel.lab >= 0)] == 1).mean()), 4)),
        val=dict(rows=int(mask_val.sum()), events=n_ev_val,
                 base_rate=round(float((panel.lab[mask_val & (panel.lab >= 0)] == 1).mean()), 4)),
        hold=dict(rows=int(mask_hold.sum()), events=n_ev_hold,
                  base_rate=round(float((panel.lab[mask_hold & (panel.lab >= 0)] == 1).mean()), 4)),
        n_hypotheses=len(hypos), bonferroni_alpha=round(alpha, 6),
        n_dev_pass=len(passed), frozen=(frozen[0]["id"] if frozen else None),
        frozen_conditions=(frozen[0]["conditions"] if frozen else None),
        promoted=promoted, promotion_note=promotion_note,
        dev_metrics=(frozen[1] if frozen else None), val_metrics=(frozen[2] if frozen else None),
        shadow=shadow,
        top_dev=(sorted([(h["id"], m.get("lift"), m.get("n"), m.get("n_unlab"), m.get("net_mean"))
                         for h, m in trials if (m.get("n_unlab") or 0) >= 10],
                        key=lambda x: (-(x[1] or 0)))[:8]),
        ledger=ledger.counts(), elapsed_sec=round(_time.time() - t0, 1),
        adapter=adapter.describe(),
    )
    res["dataset_hash"] = code_hash([mkt, dts, len(panel.ts), int(panel.ts.sum()), len(symbols)])
    ledger.add_run(mkt, dataset_hash=res["dataset_hash"], n_rows=len(panel.ts), n_events=res["n_events"],
                   n_controls=res["n_controls"], dev_days=dev_days, val_days=val_days, hold_days=hold_days,
                   n_hypotheses=len(hypos), note="p1 e2e isolated cycle")
    res["ledger"] = ledger.counts()
    res = clean_json(res)
    (wd / "report.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str))
    ledger.close()
    return res
