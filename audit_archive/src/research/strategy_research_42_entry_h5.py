#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/strategy_research_42_entry_h5.py — 42차 트랙2: 진입 실행방식 · H5 상태변수 · Pickle 자체 신규가설.

무엇을 하나 (전부 신규 독립 스크립트 — 운영 main/전진검증/트랙1 파일 무수정)
  E1. P1(얇은 호가 스퀴즈) 신호가 실제 +5% 급등 **사건 시작(t0)** 대비 몇 분 전/후에 뜨는지 분포.
  E2. 동일 P1 신호에서 ① 다음 봉 시장가(기준선) ② -0.3/-0.5/-1.0% 눌림 지정가(유효창 3/5/10분,
      미체결 0% 포함·체결군 조건부 분리)의 체결률·비용차감 순기대수익·역선택 실측.
  E3. H5 — P1·시장 스퀴즈 강도·거래대금 확산도·시장 확산도·유동성 레짐을 **게이트 상태변수**로 삼아
      ACCEL/ZVOL/모멘텀 신호와 결합할 때 DEV/VAL/신규 OOS 에서 lift·순수익이 개선되는지.
  E4. Pickle 자체 신규 독립가설 12개 후보 설계 → DEV 선택 → VAL 재현 → 신규 OOS 1회 평가,
      각 가설마다 **시간대×유동성 대조군**(같은 30분 버킷·같은 유동성 분위) 대비 유의성 검정.

데이터·경계
  · 운영 1분봉 DB 3시장(업비트·한국·미국)을 `mode=ro` 로만 읽는다. 필드: ts/ohlcv(및 tv=close*volume).
  · 패널·특징·사건정의는 39차 `panel39_common`(단일 출처)을 그대로 import 하고, **프레임만 확장**한다
    (11-20 22:32 이후 신규 1분봉 포함). 39차 캐시는 건드리지 않고 `.p42/` 에 별도 캐시.
  · 분할(§1 표): DEV(가설·문턱 선택) / VAL(재현) / USED(39~40차가 이미 쓴 OOS — 참고 표기만) /
    FRESH(이번 회차 신규 미사용 OOS, 1회 평가).
  · 비용: `market_common.FEE` 왕복(UP 0.20% · KR 0.41% · US 0.20%). 지정가 진입 감도는 수수료만.
  · 실주문·승격 없음. 산출은 JSON 하나 + `.p42/` 캐시(행 단위 검증용).

사용
  python3 research/strategy_research_42_entry_h5.py [--section all,e1,e2,e3,e4] [--rebuild] [--quick]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import panel39_common as P39                      # noqa: E402  패널·특징·사건 정의 단일 출처
import market_common as MC                        # noqa: E402
from market_adapters import ADAPTERS              # noqa: E402
from market_common import FEE, binom_sf           # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
CACHE = RES / ".p42"
EVAL_DIR = RES / "evaluation_summaries"
VERSION = "p42/1.0.0"

# ── 42차 프레임: 39차와 동일 DEV/VAL, 뒤쪽만 신규 1분봉까지 확장 ─────────────────
UNTIL = {"UP": 1795215600,      # 2026-11-21 08:00 KST (DB 최신 08:27 이전의 완결 분)
         "KR": 1795181490,      # 2026-11-20 15:44 KST (금요일 마감, 이후 데이터 없음)
         "US": 1795208400}      # 2026-11-21 06:00 KST = ET 11-20 16:00 (정규장 마감)
FRAME42 = {
    "UP": dict(until_epoch=UNTIL["UP"],
               days=["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-14", "2026-11-15", "2026-11-16",
                     "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20", "2026-11-21"],
               split=dict(dev=["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-14", "2026-11-15",
                               "2026-11-16"],
                          val=["2026-11-17", "2026-11-18"],
                          oos=["2026-11-19", "2026-11-20", "2026-11-21"])),
    "KR": dict(until_epoch=UNTIL["KR"],
               days=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17",
                     "2026-11-18", "2026-11-19", "2026-11-20"],
               split=dict(dev=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16"],
                          val=["2026-11-17", "2026-11-18"],
                          oos=["2026-11-19", "2026-11-20"])),
    "US": dict(until_epoch=UNTIL["US"],
               days=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17",
                     "2026-11-18", "2026-11-19", "2026-11-20"],
               split=dict(dev=["2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13"],
                          val=["2026-11-16", "2026-11-17"],
                          oos=["2026-11-18", "2026-11-19", "2026-11-20"])),
}
# 39~40차가 이미 OOS 로 쓴 구간(참고 표기). UP 은 11-20 22:31:47 이후가 신규.
USED_CUT = {"UP": 1795181507, "KR": 1795181500, "US": None}
FRESH_DAY = {"UP": None, "KR": None, "US": "2026-11-20"}   # US 신규 = ET 11-20 정규장
MARKET_KR = {"UP": "업비트", "KR": "한국주식", "US": "미국주식"}

TP, SL, HOLD = 0.05, 0.03, 60       # 39/40차와 동일 기준선 청산
DIPS = (0.003, 0.005, 0.010)        # 눌림 지정가 폭
WINDOWS = (3, 5, 10)                # 유효창(분)
SPLIT_NAME = {0: "제외", 1: "DEV", 2: "VAL", 3: "USED", 4: "FRESH"}
RNG = np.random.default_rng(20261121)

# 지정가 진입 감도용 비용(수수료만) — `gpt_tpsl_redesign_20261121.json` 의 alt_low 정의를 그대로 사용
FEE_LIMIT = {"UP": 0.0010, "KR": 0.0023, "US": 0.0010}


def kst(ep) -> str | None:
    return dt.datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if ep else None


# ══════════════════════════════════════════════════════════ 패널
def build42(market: str, rebuild: bool = False) -> dict:
    """39차 정의 그대로의 패널을 **확장 프레임**으로 만든다(39차 캐시는 읽지도 쓰지도 않는다)."""
    CACHE.mkdir(parents=True, exist_ok=True)
    p = CACHE / f"panel_{market}_p42.npz"
    mp = CACHE / f"panel_{market}_meta.json"
    if p.exists() and not rebuild:
        z = np.load(p, allow_pickle=True)
        P = {k: z[k] for k in z.files}
        if mp.exists():
            P.update(json.loads(mp.read_text(encoding="utf-8")))
    else:
        P39.FRAME.update(FRAME42)             # 모듈 메모리 안에서만(디스크 파일 무수정)
        P = P39.build_panel(market)
        arrs = {k: v for k, v in P.items() if isinstance(v, np.ndarray)}
        np.savez_compressed(p, **arrs)
        meta = {k: v for k, v in P.items() if not isinstance(v, np.ndarray)}
        mp.write_text(json.dumps(meta, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    P["spl"], P["fresh"] = assign_splits(market, P)
    return P


def assign_splits(market: str, P: dict) -> tuple[np.ndarray, np.ndarray]:
    """1=DEV(선택) 2=VAL(재현) 3=USED(구 OOS, 참고) 4=FRESH(신규 미사용 OOS) 0=제외."""
    day = P["day"].astype(str)
    ts = P["ts"].astype(np.int64)
    cfg = FRAME42[market]["split"]
    s = np.zeros(len(ts), np.int8)
    for k, key in enumerate(("dev", "val", "oos"), start=1):
        s |= (np.isin(day, cfg[key])).astype(np.int8) * k
    for d in P.get("excluded_days", []):          # 39차 데이터품질 규칙(부분수집일 제외) 그대로
        s = np.where(day == d, 0, s).astype(np.int8)
    fresh = np.zeros(len(ts), dtype=bool)
    if market == "UP":
        fresh = ts > USED_CUT["UP"]
    elif FRESH_DAY[market]:
        fresh = day == FRESH_DAY[market]
    s = np.where(fresh, 4, s).astype(np.int8)
    return s, fresh


def p1_mask(P: dict, fd: dict | None = None) -> tuple[np.ndarray, dict]:
    """39/40차와 **완전 동일** P1: N2 DEV대조군 상위20% & ATR5/ATR60 DEV 대조군 중위 이하."""
    fd = fd if fd is not None else P39.featdict(P)
    dev = (P["spl"] == 1) & (~P["censored"])
    ctrl = dev & (P["lab"] == 0)
    q_n2 = float(np.nanquantile(fd["n2_price_per_turnover"][ctrl], 0.8))
    q_atr = float(np.nanquantile(fd["n1_atr_ratio"][ctrl], 0.5))
    m = ((np.nan_to_num(fd["n2_price_per_turnover"], nan=-9) >= q_n2)
         & (np.nan_to_num(fd["n1_atr_ratio"], nan=9) <= q_atr))
    return m, dict(n2_top20=q_n2, atr_median=q_atr, control_rows=int(ctrl.sum()),
                   source="DEV 대조군 분위수만(VAL/FRESH 재조정 없음)")


# ══════════════════════════════════════════════════════════ 봉·블록
def load_bars(market: str) -> dict:
    a = ADAPTERS[market]()
    fr = FRAME42[market]
    uni = json.loads((RES / "reports" / f"universe_predev_{market}_150_20261121.json").read_text(encoding="utf-8"))
    bars = a.load_bars(list(uni["symbols"]), fr["days"])
    cal = MC.SessionCalendar(market)
    gap = 120 if market == "UP" else 180
    for sym, b in bars.items():
        ts = b["ts"]
        if b["tv"] is None or not np.isfinite(b["tv"]).all():
            b["tv"] = b["c"] * b["v"]
        sess = cal.session_of(ts)
        day = cal.day_key(ts)
        b["blk"] = P39._session_end(ts, sess, day, gap)
        b["pos"] = {int(t): i for i, t in enumerate(ts)}
    return bars, a.price_floor


def row_bar_index(P: dict, bars: dict) -> np.ndarray:
    """패널 행 → (심볼 내) 1분봉 인덱스. 봉이 없으면 -1."""
    sym = P["sym"]
    ts = P["ts"]
    names = P["sym_names"]
    out = np.full(len(ts), -1, dtype=np.int64)
    groups = np.flatnonzero(np.diff(sym, prepend=-1) != 0)
    ends = np.append(groups[1:], len(sym))
    for s0, s1 in zip(groups, ends):
        b = bars.get(names[int(sym[s0])])
        if b is None:
            continue
        for j in range(s0, s1):
            out[j] = b["pos"].get(int(ts[j]), -1)
    return out


# ══════════════════════════════════════════════════════════ 공용 통계
def wilson(k: int, n: int, z: float = 1.959964):
    return P39.wilson(k, n, z)


def boot_days(vals: np.ndarray, days: np.ndarray, n_boot: int = 2000):
    """일 단위 부트스트랩 평균 CI(같은 날 행은 서로 독립이 아니다)."""
    m = np.isfinite(vals)
    if m.sum() < 10:
        return None
    v = vals[m].astype(np.float64)
    d = days[m].astype(str)
    uniq = sorted(set(d.tolist()))
    if len(uniq) < 3:
        return dict(mean=round(float(v.mean()), 4), lo=None, hi=None, n_days=len(uniq))
    idx = {u: np.flatnonzero(d == u) for u in uniq}
    means = np.empty(n_boot)
    for i in range(n_boot):
        pick = RNG.integers(0, len(uniq), len(uniq))
        chunks = [v[idx[uniq[k]]] for k in pick]
        means[i] = np.concatenate(chunks).mean()
    return dict(mean=round(float(v.mean()), 4), lo=round(float(np.percentile(means, 2.5)), 4),
                hi=round(float(np.percentile(means, 97.5)), 4), n_days=len(uniq))


def grp(vals, days=None, n_boot=800) -> dict:
    v = np.asarray(vals, dtype=np.float64)
    m = np.isfinite(v)
    if m.sum() == 0:
        return dict(n=0)
    out = dict(n=int(m.sum()), mean=round(float(v[m].mean()), 4),
               median=round(float(np.median(v[m])), 4),
               win=round(float((v[m] > 0).mean()), 4),
               sd=round(float(v[m].std(ddof=1)), 4) if m.sum() > 1 else None)
    if days is not None and n_boot:
        d = np.asarray(days)
        if len(d) != len(v):        # 정렬이 어긋난 호출은 부트스트랩만 생략(값 집계는 유지)
            out["boot_skipped"] = "day_length_mismatch"
        else:
            out["boot"] = boot_days(v, d, n_boot)
    return out


def precision_block(mask: np.ndarray, P: dict, split: int, lab_key: str = "lab") -> dict:
    """구간 내 규칙 정밀도(임박 15분 라벨) + 기저율 + lift + 이항 p + 윌슨 CI."""
    m = mask & (P["spl"] == split) & (~P["censored"])
    base_m = (P["spl"] == split) & (~P["censored"])
    if m.sum() == 0:
        return dict(n=0, hits=0, precision=None,
                    base_rate=round(float((P[lab_key][base_m] == 1).mean()), 4) if base_m.any() else None)
    hits = int((P[lab_key][m] == 1).sum())
    n = int(m.sum())
    base = float((P[lab_key][base_m] == 1).mean()) if base_m.any() else float("nan")
    lo, hi = wilson(hits, n)
    return dict(n=n, hits=hits, precision=round(hits / n, 4),
                ci=[round(lo, 4), round(hi, 4)] if np.isfinite(lo) else None,
                base_rate=round(base, 4) if np.isfinite(base) else None,
                lift=round((hits / n) / base, 3) if np.isfinite(base) and base > 0 else None,
                p=(float("%.4g" % binom_sf(hits, n, base)) if np.isfinite(base) and base > 0 else None))


def net_block(mask: np.ndarray, P: dict, split: int, key: str = "net42", boot: int = 800) -> dict:
    m = mask & (P["spl"] == split)
    v = P[key][m]
    if not np.isfinite(v).any():
        return dict(n=0)
    d = P["day"][m]
    return grp(v, d, boot)


# ══════════════════════════════════════════════════════════ 전방 순손익(진입봉 제외 규약)
def fwd_net_all(P: dict, bars: dict, market: str, tp=TP, sl=SL, H=HOLD) -> dict:
    """모든 패널 행: 진입 c[i+1] → 스캔 i+2..i+1+H(진입봉 제외) → TP/SL/시간청산, 왕복비용 차감."""
    n = len(P["ts"])
    net = np.full(n, np.nan, np.float32)
    code = np.empty(n, dtype=object)
    fmax = np.full(n, np.nan, np.float32)
    retH = np.full(n, np.nan, np.float32)
    fee = FEE[market] * 100.0
    sym = P["sym"]
    groups = np.flatnonzero(np.diff(sym, prepend=-1) != 0)
    ends = np.append(groups[1:], n)
    for s0, s1 in zip(groups, ends):
        b = bars.get(P["sym_names"][int(sym[s0])])
        if b is None:
            continue
        ts, o, h, l, c, be = b["ts"], b["o"], b["h"], b["l"], b["c"], b["blk"]
        target = P["ts"][s0:s1]
        j = np.searchsorted(ts, target)
        jc = np.clip(j, 0, len(ts) - 1)
        ok = (j < len(ts)) & (ts[jc] == target)
        j = np.where(ok, j, -1)
        be_j = be[jc]
        good = (j >= 0) & (j + 1 < be_j) & (j + 1 + H < be_j)
        if not good.any():
            continue
        jj = j[good]
        e = c[jj + 1]
        off = np.arange(2, H + 2)
        hi = h[jj[:, None] + off]
        lo = l[jj[:, None] + off]
        oo = o[jj[:, None] + off]
        fmax[s0:s1][good] = (hi.max(1) / e - 1.0).astype(np.float32)
        retH[s0:s1][good] = (c[jj + 1 + H] / e - 1.0).astype(np.float32)
        hit_tp = hi >= (e * (1 + tp))[:, None]
        hit_sl = lo <= (e * (1 - sl))[:, None]
        BIG = 10 ** 6
        itp = np.where(hit_tp.any(1), hit_tp.argmax(1), BIG)
        isl = np.where(hit_sl.any(1), hit_sl.argmax(1), BIG)
        sl_px = np.where(isl < BIG, np.minimum(e * (1 - sl), oo[np.arange(len(jj)), np.clip(isl, 0, H - 1)]), np.nan)
        g = np.where(itp < isl, tp,
                     np.where(isl < BIG, sl_px / e - 1.0, c[jj + 1 + H] / e - 1.0))
        cd = np.where(itp < isl, "tp", np.where(isl < BIG, "sl", "time"))
        nv = np.where(np.isfinite(g), g * 100.0 - fee, np.nan)
        tgt = np.flatnonzero(good)
        net[s0:s1][tgt] = nv.astype(np.float32)
        code[s0:s1][tgt] = cd
    return dict(net42=net, code42=code, fmax42=fmax, retH42=retH)


# ══════════════════════════════════════════════════════════ E1: P1 vs 사건 시작
def _classify(rel: np.ndarray) -> tuple[str, float | None, float | None]:
    """rel(분, 신호−앵커) 배열 → (분류, 가장 가까운 선행 리드, 가장 가까운 후행 지연)."""
    if len(rel) == 0:
        return "미포착", None, None
    pre = rel[rel > 0]
    post = rel[rel < 0]
    near = float(np.min(np.abs(rel)))
    lead = float(pre.max()) if len(pre) else None      # 앵커 직전 가장 늦은 신호
    lag = float(-post.min()) if len(post) else None     # 앵커 직후 가장 이른 신호
    if near <= 5:
        return "동시", lead, lag
    if lead is not None:
        return "선행", lead, lag
    return "후행", lead, lag


def _bucket_of(cls: str, lead: float | None) -> str:
    if cls == "미포착":
        return "미포착"
    if cls == "동시":
        return "동시(±5분)"
    if cls == "후행":
        return "5분 이후(후행)"
    if lead is None:
        return "0~5분 선행"
    if lead >= 30:
        return "≥30분 선행"
    if lead >= 15:
        return "15~30분 선행"
    if lead >= 5:
        return "5~15분 선행"
    return "0~5분 선행"


BUCKETS = ["≥30분 선행", "15~30분 선행", "5~15분 선행", "0~5분 선행", "동시(±5분)",
           "5분 이후(후행)", "미포착"]


def _agg_events(rows: list[dict], anchor: str) -> dict:
    n = len(rows)
    if not n:
        return dict(n_events=0)
    cls = [r[f"cls_{anchor}"] for r in rows]
    leads = [r[f"lead_{anchor}"] for r in rows if r[f"cls_{anchor}"] == "선행" and r[f"lead_{anchor}"] is not None]
    lags = [r[f"lag_{anchor}"] for r in rows if r[f"cls_{anchor}"] == "후행" and r[f"lag_{anchor}"] is not None]
    buckets = {b: 0 for b in BUCKETS}
    for r in rows:
        buckets[_bucket_of(r[f"cls_{anchor}"], r[f"lead_{anchor}"])] += 1
    exp = [r["expected_hit60"] for r in rows if r.get("expected_hit60") is not None]
    return dict(n_events=n, 선행=cls.count("선행"), 동시=cls.count("동시"), 후행=cls.count("후행"),
                미포착=cls.count("미포착"),
                선행비율=round(cls.count("선행") / n, 4),
                포착비율=round(1 - cls.count("미포착") / n, 4),
                선행리드중앙=round(float(np.median(leads)), 2) if leads else None,
                선행리드P25=round(float(np.percentile(leads, 25)), 2) if len(leads) > 3 else None,
                선행리드P75=round(float(np.percentile(leads, 75)), 2) if len(leads) > 3 else None,
                후행지연중앙=round(float(np.median(lags)), 2) if lags else None,
                기대포착률_무작위=round(float(np.mean(exp)), 4) if exp else None,
                buckets=buckets)


def exp1_lead(market: str, P: dict, bars: dict, p1: np.ndarray, n_null: int = 200) -> dict:
    names = P["sym_names"]
    ok_row = (~P["censored"])
    sig_by_sym, rows_by_sym = {}, {}
    for s_i, nm in enumerate(names):
        m = P["sym"] == s_i
        sig_by_sym[nm] = np.sort(P["ts"][m & p1 & ok_row])
        rows_by_sym[nm] = int((m & ok_row).sum())
    nonhot = p1 & ok_row & (~np.asarray(P["hot15"], bool))
    sig_nonhot = {nm: np.sort(P["ts"][(P["sym"] == i) & nonhot]) for i, nm in enumerate(names)}

    ev = []
    for nm, b in bars.items():
        ts, h, c, l = b["ts"], b["h"], b["c"], b["l"]
        sig = sig_by_sym.get(nm, np.zeros(0, np.int64))
        base_rate = (len(sig) / rows_by_sym[nm]) if rows_by_sym.get(nm) else None
        for s_i, _e_i in P39.symbol_events(ts, h, c, thr=0.05, H=60):
            t0 = int(ts[s_i])
            k5 = np.flatnonzero(h[s_i:] >= c[s_i] * 1.05)
            t5 = int(ts[s_i + int(k5[0])]) if len(k5) else t0
            a = max(s_i - 15, 0)
            base_low = float(np.min(c[a:s_i])) if s_i > a else float(c[s_i])
            seg = c[s_i:min(s_i + 91, len(c))]
            k2 = np.flatnonzero(seg >= base_low * 1.02)
            t2 = int(ts[s_i + int(k2[0])]) if len(k2) else t0
            dk = dt.datetime.fromtimestamp(t0, KST).strftime("%Y-%m-%d")
            if market == "US":
                dk = str(MC.SessionCalendar("US").day_key(np.array([t0]))[0])
            split = 0
            if market == "UP" and t0 > USED_CUT["UP"]:
                split = 4
            elif market == "US" and dk == FRESH_DAY["US"]:
                split = 4
            else:
                for k, key in enumerate(("dev", "val", "oos"), start=1):
                    if dk in FRAME42[market]["split"][key]:
                        split = k
            if dk in P.get("excluded_days", []):
                split = 0
            rec = dict(sym=nm, t0=t0, t0_kst=kst(t0), t5_kst=kst(t5), t2_kst=kst(t2),
                       delay_print_min=round((t5 - t0) / 60.0, 1),
                       delay_actual_min=round((t2 - t0) / 60.0, 1),
                       split=split, p1_rate=round(base_rate, 4) if base_rate is not None else None,
                       expected_hit60=(round(1 - (1 - base_rate) ** 12, 4) if base_rate else None))
            for anchor, ta in (("t0", t0), ("t2", t2), ("t5", t5)):
                rel = (sig - ta) / 60.0
                rel = rel[(rel >= -60) & (rel <= 20)]
                cls, lead, lag = _classify(rel)
                rec[f"cls_{anchor}"], rec[f"lead_{anchor}"], rec[f"lag_{anchor}"] = cls, lead, lag
                rec[f"n_sig_{anchor}"] = int(len(rel))
            # 무작위 이동 귀무분포(같은 종목 신호집합을 시간축에서 무작위로 평행이동)
            if len(sig) and n_null:
                rel0 = (sig - t0) / 60.0
                offs = RNG.uniform(-360.0, 360.0, n_null)
                sh_pre = sh_miss = 0
                for off in offs:
                    r = rel0 - off
                    r = r[(r >= -60) & (r <= 20)]
                    cl, _l, _g = _classify(r)
                    sh_pre += cl == "선행"
                    sh_miss += cl == "미포착"
                rec["null_pre_share"] = round(sh_pre / n_null, 4)
                rec["null_miss_share"] = round(sh_miss / n_null, 4)
                # 진행 중 급등창 신호 제외 판본
                nh = sig_nonhot.get(nm, np.zeros(0, np.int64))
                rn = (nh - t0) / 60.0
                rn = rn[(rn >= -60) & (rn <= 20)]
                rec["cls_t0_nonhot"] = _classify(rn)[0]
            ev.append(rec)

    out = dict(n_events_total=len(ev),
               by_split={SPLIT_NAME[k]: sum(1 for r in ev if r["split"] == k)
                         for k in sorted(set(r["split"] for r in ev))},
               split_agg={anchor: {SPLIT_NAME[k]: _agg_events([r for r in ev if r["split"] == k], anchor)
                                   for k in sorted(set(r["split"] for r in ev))}
                          for anchor in ("t0", "t2", "t5")},
               all={anchor: _agg_events(ev, anchor) for anchor in ("t0", "t2", "t5")},
               delay_stats=dict(
                   event_start_to_print_median=round(float(np.median([r["delay_print_min"] for r in ev])), 1) if ev else None,
                   event_start_to_actual_median=round(float(np.median([r["delay_actual_min"] for r in ev])), 1) if ev else None),
               null=dict(
                   observed_pre_share_t0=(round(float(np.mean([r["cls_t0"] == "선행" for r in ev])), 4) if ev else None),
                   null_pre_share_mean=(round(float(np.mean([r["null_pre_share"] for r in ev if "null_pre_share" in r])), 4)
                                        if any("null_pre_share" in r for r in ev) else None),
                   null_miss_share_mean=(round(float(np.mean([r["null_miss_share"] for r in ev if "null_miss_share" in r])), 4)
                                         if any("null_miss_share" in r for r in ev) else None),
                   draws=n_null,
                   note="같은 종목의 P1 신호집합을 ±6시간 안에서 평행이동(200회)해 얻은 귀무분포. "
                        "관측 선행비율이 귀무 평균보다 높아야 '급등 직전 연관'이 있다."),
               nonhot=dict(
                   counts={c: sum(1 for r in ev if r.get("cls_t0_nonhot") == c) for c in ("선행", "동시", "후행", "미포착")},
                   선행비율=round(float(np.mean([r.get("cls_t0_nonhot") == "선행" for r in ev])), 4) if ev else None),
               p1_signal_stats={SPLIT_NAME[k]: dict(n=int((p1 & (P["spl"] == k) & ok_row).sum()),
                                                    lab_hit=int((p1 & (P["spl"] == k) & ok_row & (P["lab"] == 1)).sum()))
                                for k in (1, 2, 3, 4) if (P["spl"] == k).any()},
               samples=ev[:30])
    return out


# ══════════════════════════════════════════════════════════ E2: 진입 실행방식
def path_exit(o, h, l, c, k, be, fill_px, tp=TP, sl=SL, H=HOLD):
    """k = 체결봉. k+1..k+H 스캔(체결봉 자체 제외). 반환 (gross, code, exit_k)."""
    kk = min(k + H, be - 1, len(c) - 1)
    if kk <= k:
        return None, None, None
    hi = h[k + 1:kk + 1]
    lo = l[k + 1:kk + 1]
    oo = o[k + 1:kk + 1]
    cend = c[kk]
    tp_px = fill_px * (1 + tp)
    sl_px = fill_px * (1 - sl)
    itp = np.flatnonzero(hi >= tp_px)
    isl = np.flatnonzero(lo <= sl_px)
    i_tp = int(itp[0]) if len(itp) else 10 ** 6
    i_sl = int(isl[0]) if len(isl) else 10 ** 6
    if i_tp < i_sl:
        return tp, "tp", k + 1 + i_tp
    if i_sl < 10 ** 6:
        return min(sl_px, oo[i_sl]) / fill_px - 1.0, "sl", k + 1 + i_sl
    return cend / fill_px - 1.0, "time", kk


def exp2_entry(market: str, P: dict, bars: dict, p1: np.ndarray, bidx: np.ndarray) -> dict:
    fee = FEE[market] * 100.0
    rows = []
    sel = np.flatnonzero(p1 & (~P["censored60"]) & np.isin(P["spl"], (1, 2, 3, 4)) & (bidx >= 0))
    for r in sel:
        b = bars.get(P["sym_names"][int(P["sym"][r])])
        if b is None:
            continue
        i = int(bidx[r])
        ts, o, h, l, c, be = b["ts"], b["o"], b["h"], b["l"], b["c"], b["blk"]
        if i + 2 >= len(ts) or i + 1 >= be[i]:
            continue
        ref = c[i + 1]                       # 기준선 시장가 진입가(1분 지연)
        if not np.isfinite(ref) or ref <= 0:
            continue
        g0, cd0, _ = path_exit(o, h, l, c, i + 1, be[i], ref)
        if g0 is None:
            continue
        rec = dict(split=int(P["spl"][r]), day=str(P["day"][r]), ts=int(ts[i]), sym=P["sym_names"][int(P["sym"][r])],
                   base_net=float(g0 * 100 - fee), base_code=cd0,
                   ret60=float(c[i + 61] / ref - 1.0) if i + 61 < len(ts) and i + 61 < be[i] else np.nan,
                   fmax60=float(h[i + 2:i + 62].max() / ref - 1.0) if i + 62 <= len(ts) else np.nan,
                   lab15=int(P["lab"][r]), lab60=int(P["lab60"][r]))
        for d in DIPS:
            for W in WINDOWS:
                limit = ref * (1 - d)
                lo_k = i + 2
                hi_k = min(i + 1 + W, be[i] - 1, len(ts) - 1)
                filled, fk, fpx = False, None, None
                if lo_k <= hi_k:
                    hit = np.flatnonzero(l[lo_k:hi_k + 1] <= limit)
                    if len(hit):
                        fk = lo_k + int(hit[0])
                        fpx = min(limit, o[fk])
                        filled = True
                if filled:
                    g, cd, _ek = path_exit(o, h, l, c, fk, be[i], fpx)
                    gx, _cdx, _ekx = path_exit(o, h, l, c, fk, be[i], fpx, H=(i + 1 + HOLD) - fk)
                    if g is None:
                        net = np.nan
                        cd = "censored"
                    else:
                        net = g * 100 - fee
                    net_fx = gx * 100 - fee if gx is not None else np.nan
                else:
                    net = 0.0
                    net_fx = 0.0
                    cd = "unfilled"
                rec[f"d{d}_w{W}"] = dict(filled=filled, delay=(fk - (i + 1)) if filled else None,
                                         net=net, net_fx=net_fx, code=cd)
        rows.append(rec)
    # 집계
    def agg(ss):
        if not ss:
            return dict(n=0)
        base = np.array([x["base_net"] for x in ss], float)
        out = dict(n=len(ss), base=grp(base, [x["day"] for x in ss]),
                   base_win=round(float((base > 0).mean()), 4),
                   ret60=grp([x["ret60"] for x in ss], None, 0),
                   fmax60=grp([x["fmax60"] for x in ss], None, 0),
                   lab15=round(float(np.mean([x["lab15"] for x in ss])), 4),
                   lab60=round(float(np.mean([x["lab60"] for x in ss])), 4))
        for d in DIPS:
            for W in WINDOWS:
                k = f"d{d}_w{W}"
                fl = np.array([x[k]["filled"] for x in ss], bool)
                net = np.array([x[k]["net"] for x in ss], float)
                cond = net[fl & np.isfinite(net)]
                un = net[~fl]
                ad = [x for x, f in zip(ss, fl) if not f]
                cd_ = [x for x, f in zip(ss, fl) if f]
                paired = paired_arrays(net, base, np.array([x["day"] for x in ss]), 800)
                paired["note"] = "같은 신호 안에서 눌림 진입 순손익 − 기준선(다음 봉 시장가), 미체결=0%"
                out[k] = dict(
                    fill_rate=round(float(fl.mean()), 4), n_filled=int(fl.sum()),
                    cond=grp(cond, [x["day"] for x, f in zip(ss, fl) if f], 400) if len(cond) else dict(n=0),
                    uncond_mean=round(float(np.nanmean(np.where(np.isfinite(net), net, 0.0))), 4),
                    cond_mean_fx=round(float(np.mean([x[k]["net_fx"] for x in ss if x[k]["filled"]
                                                      and np.isfinite(x[k]["net_fx"])])), 4)
                    if any(x[k]["filled"] and np.isfinite(x[k]["net_fx"]) for x in ss) else None,
                    uncond_mean_fx=round(float(np.nanmean(np.where(np.isfinite(np.array([x[k]["net_fx"] for x in ss], float)),
                                                                   np.array([x[k]["net_fx"] for x in ss], float), 0.0))), 4),
                    sum_pp=round(float(np.nansum(net)), 2),
                    delta_vs_base=round(float(np.nanmean(np.where(np.isfinite(net), net, 0.0)) - base.mean()), 4),
                    paired_vs_base=paired,
                    delay_median=(float(np.median([x[k]["delay"] for x in ss if x[k]["filled"]]))
                                  if fl.any() else None),
                    filled_fmax60=grp([x["fmax60"] for x in cd_], None, 0),
                    unfilled_fmax60=grp([x["fmax60"] for x in ad], None, 0),
                    filled_ret60=grp([x["ret60"] for x in cd_], None, 0),
                    unfilled_ret60=grp([x["ret60"] for x in ad], None, 0),
                    filled_lab15=round(float(np.mean([x["lab15"] for x in cd_])), 4) if cd_ else None,
                    unfilled_lab15=round(float(np.mean([x["lab15"] for x in ad])), 4) if ad else None,
                    filled_lab60=round(float(np.mean([x["lab60"] for x in cd_])), 4) if cd_ else None,
                    unfilled_lab60=round(float(np.mean([x["lab60"] for x in ad])), 4) if ad else None,
                    adverse_gap_pp=round(float(np.mean([x["ret60"] for x in ad if np.isfinite(x["ret60"])]) * 100
                                               - np.mean([x["ret60"] for x in cd_ if np.isfinite(x["ret60"])]) * 100), 3)
                    if cd_ and ad else None)
        return out
    by = {SPLIT_NAME[k]: agg([x for x in rows if x["split"] == k]) for k in (1, 2, 3, 4)
          if any(x["split"] == k for x in rows)}
    by["ALL"] = agg(rows)
    # 지정가 비용 감도(수수료만) — 체결군 조건부
    sens = {}
    for d in DIPS:
        for W in WINDOWS:
            k = f"d{d}_w{W}"
            v = [x[k]["net"] + (fee - FEE_LIMIT[market] * 100.0) for x in rows
                 if x[k]["filled"] and np.isfinite(x[k]["net"])]
            sens[k] = round(float(np.mean(v)), 4) if v else None
    return dict(n_signals=int(len(rows)), by_split=by,
                fee_pct=round(fee, 4), fee_limit_pct=round(FEE_LIMIT[market] * 100.0, 4),
                sensitivity_fee_only_cond=sens,
                note_primary="지정가는 기준선 진입봉(c[i+1]) 종가 대비 −d%, 유효창은 그 다음 봉부터 W분, "
                             "체결가=min(지정가, 봉 시가), 체결 후 60분 TP5/SL3/시간청산, 미체결=0%",
                _rows=rows)


def exp2_immediate(market: str, P: dict, bars: dict, p1: np.ndarray, bidx: np.ndarray) -> dict:
    """감도판: 지정가를 신호봉 종가(c[i]) 기준으로 즉시 걸고 i+1봉부터 체결 판정(1분 더 빠른 배치)."""
    fee = FEE[market] * 100.0
    out = {}
    sel = np.flatnonzero(p1 & (~P["censored60"]) & np.isin(P["spl"], (1, 2, 3, 4)) & (bidx >= 0))
    for d in DIPS:
        for W in WINDOWS:
            nets, fills = [], []
            for r in sel:
                b = bars.get(P["sym_names"][int(P["sym"][r])])
                if b is None:
                    continue
                i = int(bidx[r])
                ts, o, h, l, c, be = b["ts"], b["o"], b["h"], b["l"], b["c"], b["blk"]
                if i + 2 >= len(ts) or i + 1 >= be[i]:
                    continue
                ref = c[i]
                limit = ref * (1 - d)
                hi_k = min(i + W, be[i] - 1, len(ts) - 1)
                hit = np.flatnonzero(l[i + 1:hi_k + 1] <= limit) if i + 1 <= hi_k else np.array([])
                if len(hit) == 0:
                    nets.append(0.0)
                    fills.append(False)
                    continue
                fk = i + 1 + int(hit[0])
                fpx = min(limit, o[fk])
                g, cd, _ = path_exit(o, h, l, c, fk, be[i], fpx)
                nets.append(np.nan if g is None else g * 100 - fee)
                fills.append(True)
            nets = np.array(nets, float)
            fills = np.array(fills, bool)
            cond = nets[fills & np.isfinite(nets)]
            out[f"d{d}_w{W}"] = dict(fill_rate=round(float(fills.mean()), 4) if len(fills) else None,
                                     cond_mean=round(float(cond.mean()), 4) if len(cond) else None,
                                     uncond_mean=round(float(np.nanmean(np.where(np.isfinite(nets), nets, 0.0))), 4)
                                     if len(nets) else None)
    return out


# ══════════════════════════════════════════════════════════ E3: H5 게이트
def base_signals(fd: dict) -> dict:
    r5 = fd["ret5"]
    return {
        "ACCEL": (r5 >= 0.02) & (r5 >= 2 * np.nan_to_num(fd["prior15"], nan=0.0)),
        "ZVOL2.5": (np.nan_to_num(fd["z_vol"], nan=-9) >= 2.5) & (r5 >= 0.01),
        "MOM15": (np.nan_to_num(fd["ret15"], nan=0.0) >= 0.015) & (r5 > 0),
    }


def paired_delta(mask_a: np.ndarray, mask_b: np.ndarray, P: dict, split: int,
                 n_boot: int = 1200, key: str = "net42") -> dict:
    """같은 날 안에서 A(게이트 적용) − B(기준 신호) 평균 순손익 차이의 일 단위 짝지은 부트스트랩."""
    m = P["spl"] == split
    a, b = mask_a & m, mask_b & m
    if a.sum() == 0 or b.sum() == 0:
        return dict(n_a=int(a.sum()), n_b=int(b.sum()))
    day = P["day"].astype(str)
    v = P[key].astype(np.float64)
    days = sorted(set(day[b & np.isfinite(v)].tolist()))
    if not days:
        return dict(n_a=int(a.sum()), n_b=int(b.sum()))
    sa, ca, sb, cb = [], [], [], []
    for d in days:
        inb = (day == d)
        va, vb = v[a & inb], v[b & inb]
        sa.append(np.nansum(va)); ca.append(np.isfinite(va).sum())
        sb.append(np.nansum(vb)); cb.append(np.isfinite(vb).sum())
    sa, ca, sb, cb = map(np.asarray, (sa, ca, sb, cb))
    def mean_a(sel):
        n = ca[sel].sum()
        return sa[sel].sum() / n if n else np.nan
    def mean_b(sel):
        n = cb[sel].sum()
        return sb[sel].sum() / n if n else np.nan
    allsel = np.arange(len(days))
    ma, mb = mean_a(allsel), mean_b(allsel)
    per_day = {}
    for j, d in enumerate(days):
        inb = day == d
        va, vb = v[a & inb], v[b & inb]
        va, vb = va[np.isfinite(va)], vb[np.isfinite(vb)]
        if len(va) and len(vb):
            per_day[d] = round(float(va.mean() - vb.mean()), 4)
    diffs = []
    for _ in range(n_boot):
        pick = RNG.integers(0, len(days), len(days))
        x, y = mean_a(pick), mean_b(pick)
        if np.isfinite(x) and np.isfinite(y):
            diffs.append(x - y)
    diffs = np.asarray(diffs)
    return dict(n_a=int(a.sum()), n_b=int(b.sum()), mean_a=round(float(ma), 4), mean_b=round(float(mb), 4),
                delta=round(float(ma - mb), 4),
                delta_ci=[round(float(np.percentile(diffs, 2.5)), 4), round(float(np.percentile(diffs, 97.5)), 4)]
                if len(diffs) > 50 else None,
                p_delta=round(float((diffs <= 0).mean()), 4) if len(diffs) > 50 else None,
                n_days=len(days), days_pos=sum(1 for x in per_day.values() if x > 0),
                days=len(per_day), per_day=per_day)


def paired_arrays(a: np.ndarray, b: np.ndarray, days: np.ndarray, n_boot: int = 1200) -> dict:
    """행 단위 짝(같은 신호) 비교: A−B 평균 차이와 일 단위 부트스트랩 p·일별 부호."""
    a = np.asarray(a, float); b = np.asarray(b, float)
    m = np.isfinite(a) & np.isfinite(b)
    if m.sum() < 10:
        return dict(n=int(m.sum()))
    a, b, d = a[m], b[m], np.asarray(days)[m].astype(str)
    uniq = sorted(set(d.tolist()))
    per_day = {}
    for u in uniq:
        k = d == u
        per_day[u] = round(float(np.nanmean(a[k] - b[k])), 4)
    idx = {u: np.flatnonzero(d == u) for u in uniq}
    diffs = np.empty(n_boot)
    for i in range(n_boot):
        pick = RNG.integers(0, len(uniq), len(uniq))
        diffs[i] = np.concatenate([(a - b)[idx[uniq[k]]] for k in pick]).mean()
    return dict(n=int(m.sum()), delta=round(float(np.mean(a - b)), 4),
                p_delta=round(float((diffs <= 0).mean()), 4),
                ci=[round(float(np.percentile(diffs, 2.5)), 4), round(float(np.percentile(diffs, 97.5)), 4)],
                days_pos=sum(1 for v in per_day.values() if v > 0), days=len(per_day),
                per_day=per_day)


def rule_stat(mask: np.ndarray, P: dict, split: int, boot: int = 800) -> dict:
    m = mask & (P["spl"] == split)
    if m.sum() == 0:
        return dict(n=0)
    base_m = (P["spl"] == split) & (~P["censored"])
    pr15 = precision_block(mask, P, split, "lab")
    pr60 = precision_block(mask, P, split, "lab60")
    fm = P["fmax42"][m]
    nt = net_block(mask, P, split, boot=boot)
    return dict(n=int(m.sum()), tp_rate=round(float(np.nanmean(fm >= TP)), 4) if np.isfinite(fm).any() else None,
                prec15=pr15, prec60=pr60, net=nt,
                base_rate15=pr15.get("base_rate"), base_rate60=pr60.get("base_rate"),
                lift15=pr15.get("lift"), lift60=pr60.get("lift"))


def market_state(P: dict, fd: dict, p1: np.ndarray) -> dict:
    """같은 분의 유니버스 횡단면 상태(시장 국면). 미래정보 없음 — 같은 분 행만 쓴다."""
    ts = P["ts"]
    uniq, inv = np.unique(ts, return_inverse=True)
    def xs(v, fn="mean"):
        num = np.zeros(len(uniq)); cnt = np.zeros(len(uniq))
        ok = np.isfinite(v)
        np.add.at(num, inv[ok], v[ok]); np.add.at(cnt, inv[ok], 1.0)
        out = np.where(cnt >= 5, num / np.maximum(cnt, 1), np.nan)
        return out[inv]
    p1_share = xs(p1.astype(float))
    atr_med = xs(fd["n1_atr_ratio"])
    tv_med = xs(np.log1p(np.maximum(fd["n9_log_tv60"], 0)))
    return dict(p1_share=p1_share, atr_med=atr_med, tv_med=tv_med)


def exp3_gate(market: str, P: dict, fd: dict, p1: np.ndarray) -> dict:
    dev = P["spl"] == 1
    ctrl = dev & (~P["censored"])
    q = lambda k, p_: float(np.nanquantile(fd[k][ctrl], p_))
    MS = market_state(P, fd, p1)
    p1_share_med = float(np.nanmedian(MS["p1_share"][ctrl]))
    atr_med_med = float(np.nanmedian(MS["atr_med"][ctrl]))
    gates = {
        "P1상태": p1,
        "P1아님": ~p1,
        "압축지속(n5≥0.5)": np.nan_to_num(fd["n5_compress_frac"], nan=0) >= 0.5,
        "거래대금확산(n3≥2)": np.nan_to_num(fd["n3_tv_persist"], nan=0) >= 2,
        "시장확산도(≥0.5)": np.nan_to_num(fd["n7_breadth30"], nan=0) >= 0.5,
        "유동성상위(DEV중위↑)": np.nan_to_num(fd["n9_log_tv60"], nan=-9) >= q("n9_log_tv60", 0.5),
        "시장강세(중앙60분↑)": np.nan_to_num(fd["n7_breadth_delta"], nan=0) > 0,
        "시장P1비율↑(H5국면)": np.nan_to_num(MS["p1_share"], nan=-1) >= p1_share_med,
        "시장압축국면(중위ATR↓)": np.nan_to_num(MS["atr_med"], nan=9) <= atr_med_med,
    }
    bases = base_signals(fd)
    out = dict(thresholds=dict(liq_median=round(q("n9_log_tv60", 0.5), 4),
                               p1_share_median=round(p1_share_med, 4),
                               market_atr_median=round(atr_med_med, 4),
                               source="DEV 대조군 분위수만(VAL/FRESH 재조정 없음)"),
               bases={}, combos={},
               gate_coverage={gn: round(float(gm.mean()), 4) for gn, gm in gates.items()})
    n_back = int(((np.isin(P["spl"], (1, 2, 3, 4))) & np.isfinite(P["net42"])).sum())
    out["전체행"] = {SPLIT_NAME[k]: rule_stat(np.ones(len(p1), bool), P, k) for k in (1, 2, 3, 4)
                    if (P["spl"] == k).any()}
    for bn, bm in bases.items():
        out["bases"][bn] = {SPLIT_NAME[k]: rule_stat(bm, P, k) for k in (1, 2, 3, 4) if (P["spl"] == k).any()}
    for bn, bm in bases.items():
        for gn, gm in gates.items():
            mm = bm & gm
            rec = {}
            for k in (1, 2, 3, 4):
                if not (P["spl"] == k).any():
                    continue
                st = rule_stat(mm, P, k, boot=400)
                pd_ = paired_delta(mm, bm, P, k, 800)
                st["vs_base"] = pd_
                st["lift15_vs_base"] = (round(st["prec15"]["precision"] / out["bases"][bn][SPLIT_NAME[k]]["prec15"]["precision"], 3)
                                        if st.get("prec15", {}).get("precision") and
                                        out["bases"][bn][SPLIT_NAME[k]]["prec15"].get("precision") else None)
                st["lift60_vs_base"] = (round(st["prec60"]["precision"] / out["bases"][bn][SPLIT_NAME[k]]["prec60"]["precision"], 3)
                                        if st.get("prec60", {}).get("precision") and
                                        out["bases"][bn][SPLIT_NAME[k]]["prec60"].get("precision") else None)
                rec[SPLIT_NAME[k]] = st
            out["combos"][f"{bn}×{gn}"] = rec
    # 판정: DEV Δ순손익>0(p<0.05, n≥50) & VAL Δ>0 & FRESH Δ>0·순수익>0 → 채택후보
    verdicts = {}
    for key, rec in out["combos"].items():
        d, v, f = rec.get("DEV", {}), rec.get("VAL", {}), rec.get("FRESH", {})
        dd = d.get("vs_base", {})
        ok_dev = (d.get("n", 0) >= 50 and (dd.get("delta") or -9) > 0 and (dd.get("p_delta") or 1) <= 0.05)
        ok_val = (v.get("vs_base", {}).get("delta") or -9) > 0
        ok_f = (f.get("vs_base", {}).get("delta") or -9) > 0 and (f.get("net", {}).get("mean") or -9) > 0
        verdicts[key] = ("채택후보" if (ok_dev and ok_val and ok_f) else
                         ("DEV만 개선(VAL 불일치)" if ok_dev else "보류"))
    out["verdicts"] = verdicts
    out["n_rows_evaluated"] = n_back
    return out


# ══════════════════════════════════════════════════════════ E4: Pickle 자체가설
def derived(P: dict, fd: dict) -> dict:
    """상대강도(같은 분 시장 중앙값 대비)·유동성 분위 등 파생 상태량. 미래정보 없음(같은 분 횡단면만)."""
    ts = P["ts"]
    uniq, inv = np.unique(ts, return_inverse=True)
    def xmedian(v):
        s = np.zeros(len(uniq)); cnt = np.zeros(len(uniq))
        ok = np.isfinite(v)
        np.add.at(s, inv[ok], v[ok]); np.add.at(cnt, inv[ok], 1.0)
        med = np.where(cnt >= 5, s / np.maximum(cnt, 1), np.nan)
        return med[inv]
    rel30 = fd["ret30"] - xmedian(fd["ret30"])
    rel15 = fd["ret15"] - xmedian(fd["ret15"])
    dev = (P["spl"] == 1) & (~P["censored"])
    liq_dev = fd["n9_log_tv60"][dev]
    liq_edges = [float(np.nanquantile(liq_dev, p)) for p in (0.2, 0.4, 0.6, 0.8)]
    liq_q = np.searchsorted(liq_edges, fd["n9_log_tv60"], side="right")
    return dict(rel30=rel30, rel15=rel15, liq_q=liq_q, liq_edges=liq_edges,
                liq_median=float(np.nanquantile(liq_dev, 0.5)))


def candidate_rules(P: dict, fd: dict, D: dict) -> dict:
    """DEV 대조군 분위수로 문턱을 고정한 후보 가설 12종(사전 정의, 선택은 DEV 성적으로만)."""
    dev = (P["spl"] == 1) & (~P["censored"])
    ctrl = dev & (P["lab"] == 0)
    q = lambda k, p_: float(np.nanquantile(fd[k][ctrl], p_))
    absr5 = np.abs(fd["ret5"]) * 100
    absr15 = np.abs(fd["ret15"]) * 100
    q_abs5 = float(np.nanpercentile(absr5[ctrl], 40))
    q_abs15 = float(np.nanpercentile(absr15[ctrl], 40))
    tod = P["tod"]
    open_min = {"UP": 0, "KR": 540, "US": 570}
    close_min = {"UP": 1440, "KR": 930, "US": 960}
    def tod_in(a, b):
        return (tod >= a) & (tod < b)
    verdict = {
        "A1_압축지속+시장후행(코일드래가드)": (np.nan_to_num(fd["n5_compress_frac"], nan=0) >= q("n5_compress_frac", 0.8))
                                        & (np.nan_to_num(D["rel30"], nan=0) <= -q("ret30", 0.2))
                                        & (np.nan_to_num(fd["n7_breadth30"], nan=0) >= 0.5),
        "A2_압축지속+시장선행(코일리더)": (np.nan_to_num(fd["n5_compress_frac"], nan=0) >= q("n5_compress_frac", 0.8))
                                     & (np.nan_to_num(D["rel30"], nan=0) >= q("ret30", 0.8))
                                     & (np.nan_to_num(fd["n7_breadth30"], nan=0) >= 0.5),
        "B1_거래대금가속+가격무반응(흡수)": (np.nan_to_num(fd["n4_tv_accel"], nan=-9) >= q("n4_tv_accel", 0.8))
                                        & (absr15 <= q_abs15)
                                        & (np.nan_to_num(fd["h3_clv_w15"], nan=-9) >= q("h3_clv_w15", 0.6)),
        "B2_거래대금가속강+가격무반응": (np.nan_to_num(fd["n4_tv_accel"], nan=-9) >= q("n4_tv_accel", 0.9))
                                    & (absr5 <= q_abs5),
        "C1_개장30~90분+고유동성+zvol": tod_in(open_min["UP"] + 30, open_min["UP"] + 90)
                                   & (np.nan_to_num(fd["n9_log_tv60"], nan=-9) >= D["liq_median"])
                                   & (np.nan_to_num(fd["z_vol"], nan=-9) >= 1.5),
        "C2_마감전60분+고유동성+양봉": tod_in(close_min["UP"] - 60, close_min["UP"] - 10)
                                  & (np.nan_to_num(fd["n9_log_tv60"], nan=-9) >= D["liq_median"])
                                  & (fd["ret5"] > 0),
        "D1_개별거래대금폭발(시장비동조)": (np.nan_to_num(fd["z_vol"], nan=-9) >= 2.5)
                                    & (np.nan_to_num(fd["n7_breadth30"], nan=1) <= 0.35),
        "D2_시장동조거래대금폭발": (np.nan_to_num(fd["z_vol"], nan=-9) >= 2.5)
                              & (np.nan_to_num(fd["n7_breadth30"], nan=0) >= 0.65),
        "E1_얇은유동성+거래대금대비가격반응극단": (np.nan_to_num(fd["n2_price_per_turnover"], nan=-9) >= q("n2_price_per_turnover", 0.95))
                                        & (np.nan_to_num(fd["n9_log_tv60"], nan=9) <= q("n9_log_tv60", 0.2)),
        "E2_두꺼운유동성+거래대금대비가격반응": (np.nan_to_num(fd["n2_price_per_turnover"], nan=-9) >= q("n2_price_per_turnover", 0.9))
                                      & (np.nan_to_num(fd["n9_log_tv60"], nan=-9) >= q("n9_log_tv60", 0.8)),
        "F1_가격압축+거래대금비축": (np.nan_to_num(fd["n1_atr_ratio"], nan=9) <= q("n1_atr_ratio", 0.3))
                              & (np.nan_to_num(fd["n3_tv_persist"], nan=0) >= 2),
        "F2_고점근접+압축": (np.nan_to_num(fd["dist_high60"], nan=-9) >= -0.005)
                        & (np.nan_to_num(fd["n5_compress_frac"], nan=0) >= q("n5_compress_frac", 0.7)),
    }
    return verdict, dict(q_abs5=q_abs5, q_abs15=q_abs15,
                         n5_80=q("n5_compress_frac", 0.8), rel30_20=q("ret30", 0.2), rel30_80=q("ret30", 0.8))


def matched_control(mask: np.ndarray, P: dict, D: dict, split: int) -> dict:
    """같은 30분 시간대 × 같은 DEV 유동성 분위의 비-규칙 행을 대조군으로 삼아 정밀도를 비교."""
    m = (P["spl"] == split) & (~P["censored"])
    bucket = P["tod"] // 30
    key = bucket.astype(np.int64) * 10 + D["liq_q"].astype(np.int64)
    rule = mask & m
    hit = rule & (P["lab"] == 1)
    n_r = int(rule.sum())
    ctrl_hits, ctrl_n = 0, 0
    if n_r:
        # 같은 (30분 버킷×유동성분위) 셀에서 규칙행을 뺀 나머지를 대조군으로 센다 — bincount 로 O(n)
        _, kinv = np.unique(key[m], return_inverse=True)
        tot_n = np.bincount(kinv)
        tot_h = np.bincount(kinv, weights=(P["lab"][m] == 1).astype(float))
        _, rinv = np.unique(key[rule], return_inverse=True)
        # 규칙행의 셀 인덱스를 전체 셀 인덱스로 매핑
        allkeys = np.unique(key[m])
        r_of_key = np.searchsorted(allkeys, key[rule])
        r_n = np.bincount(r_of_key, minlength=len(allkeys))
        r_h = np.bincount(r_of_key, weights=(P["lab"][rule] == 1).astype(float), minlength=len(allkeys))
        present = r_n > 0
        ctrl_n = int((tot_n[present] - r_n[present]).sum())
        ctrl_hits = int(round((tot_h[present] - r_h[present]).sum()))
    pr = (int(hit.sum()) / n_r) if n_r else None
    pc = (ctrl_hits / ctrl_n) if ctrl_n else None
    return dict(n=n_r, hits=int(hit.sum()), precision=round(pr, 4) if pr is not None else None,
                ctrl_n=ctrl_n, ctrl_hits=ctrl_hits, ctrl_precision=round(pc, 4) if pc is not None else None,
                lift_vs_ctrl=round(pr / pc, 3) if pr and pc else None,
                fisher_p=(P39.fisher_p(int(hit.sum()), n_r - int(hit.sum()), ctrl_hits, ctrl_n - ctrl_hits)
                          if n_r and ctrl_n else None))


def exp4_hypotheses(market: str, P: dict, fd: dict, D: dict) -> dict:
    rules, thr = candidate_rules(P, fd, D)
    n_tests = len(rules)
    scan = {}
    for name, m in rules.items():
        rec = {}
        for k in (1, 2, 3, 4):
            if not (P["spl"] == k).any():
                continue
            mm = m & (P["spl"] == k)
            rec[SPLIT_NAME[k]] = dict(prec=precision_block(m, P, k),
                                      prec60=precision_block(m, P, k, "lab60"),
                                      ctrl=matched_control(m, P, D, k),
                                      net=net_block(m, P, k),
                                      tp_rate=round(float(np.nanmean(P["fmax42"][mm] >= TP)), 4)
                                      if np.isfinite(P["fmax42"][mm]).any() else None,
                                      net_base=net_block(np.ones(len(m), bool), P, k, boot=0))
        scan[name] = rec
    # DEV 성적으로만 상위 3개 선택 — VAL/FRESH 는 선택에 쓰지 않는다.
    # 사전 등록 규칙: DEV n≥100 & 대조군 lift≥1.5 & Fisher p<Bonferroni α → 통과, 통과자 중 lift 순 상위 3.
    # 통과자가 3개 미만이면 p<0.05(비보정) & lift≥1.5 로 채우고 '보정 미통과'로 표시한다.
    def dev_rec(nm):
        d = scan[nm].get("DEV", {})
        return dict(n=d.get("prec", {}).get("n") or 0,
                    lift=d.get("ctrl", {}).get("lift_vs_ctrl") or 0,
                    p=d.get("ctrl", {}).get("fisher_p"))
    strict = sorted([nm for nm in rules if dev_rec(nm)["n"] >= 100 and dev_rec(nm)["lift"] >= 1.5
                     and (dev_rec(nm)["p"] or 1) < 0.05 / n_tests],
                    key=lambda nm: dev_rec(nm)["lift"], reverse=True)
    loose = sorted([nm for nm in rules if nm not in strict and dev_rec(nm)["n"] >= 100
                    and dev_rec(nm)["lift"] >= 1.5 and (dev_rec(nm)["p"] or 1) < 0.05],
                   key=lambda nm: dev_rec(nm)["lift"], reverse=True)
    picked = strict[:3]
    fill = [nm for nm in loose if nm not in picked][:max(0, 3 - len(picked))]
    ranked = strict + [nm for nm in loose if nm not in strict] + \
             [nm for nm in rules if nm not in strict and nm not in loose]
    # Bonferroni 기준(12개 동시검정)
    for nm in rules:
        d = scan[nm].get("DEV", {})
        p = d.get("ctrl", {}).get("fisher_p")
        d["bonferroni_pass"] = bool(p is not None and p < 0.05 / n_tests)
    for nm in fill:
        scan[nm]["DEV"]["selected_uncorrected"] = True
    return dict(n_candidates=n_tests, thresholds=thr, ranked_by_dev=ranked,
                picked=picked, picked_uncorrected=fill, picked_all=picked + fill,
                scan=scan, bonferroni_alpha=round(0.05 / n_tests, 5),
                selection="DEV n≥100 & 대조군 lift≥1.5 & Fisher p<Bonferroni α → 상위3(lift). "
                          "부족분은 비보정 p<0.05 로 채우고 표시")


# ══════════════════════════════════════════════════════════ main
def run(sections=("e1", "e2", "e3", "e4"), markets=("UP", "KR", "US"), quick=False) -> dict:
    out = dict(version=VERSION, generated_at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               frame={mk: dict(until=kst(FRAME42[mk]["until_epoch"]), days=FRAME42[mk]["days"],
                               split=FRAME42[mk]["split"],
                               fresh=("ts>" + kst(USED_CUT["UP"])) if mk == "UP" else
                                     (FRESH_DAY[mk] or "없음(신규 1분봉 없음)")) for mk in markets},
               fees={mk: dict(roundtrip_pct=FEE[mk] * 100, limit_only_pct=FEE_LIMIT[mk] * 100) for mk in markets},
               markets={})
    for mk in markets:
        t0 = time.time()
        print(f"[{mk}] 패널", flush=True)
        P = build42(mk)
        fd = P39.featdict(P)
        p1, thr = p1_mask(P, fd)
        bars, floor = load_bars(mk)
        fw = fwd_net_all(P, bars, mk)
        P.update(fw)
        bidx = row_bar_index(P, bars)
        M = dict(panel=dict(rows=int(len(P["ts"])), syms=len(P["sym_names"]),
                            rows_by_split={SPLIT_NAME[k]: int((P["spl"] == k).sum()) for k in (1, 2, 3, 4)},
                            censored=int(P["censored60"].sum()),
                            p1_signals=int(p1.sum()),
                            p1_by_split={SPLIT_NAME[k]: int((p1 & (P["spl"] == k) & (~P["censored"])).sum())
                                         for k in (1, 2, 3, 4)},
                            p1_thresholds=thr,
                            days_by_split={SPLIT_NAME[k]: sorted(set(P["day"][P["spl"] == k].astype(str)))
                                           for k in (1, 2, 3, 4)},
                            excluded_days=P.get("excluded_days", []),
                            day_coverage=P.get("day_coverage", {}),
                            fresh_rows=int((P["spl"] == 4).sum()),
                            fresh_first_kst=kst(P["ts"][P["spl"] == 4].min()) if (P["spl"] == 4).any() else None,
                            fresh_last_kst=kst(P["ts"][P["spl"] == 4].max()) if (P["spl"] == 4).any() else None,
                            price_floor=floor),
                 baseline_net={SPLIT_NAME[k]: net_block(np.ones(len(p1), bool), P, k, boot=0)
                               for k in (1, 2, 3, 4) if (P["spl"] == k).any()})
        if "e1" in sections:
            print(f"[{mk}] E1 리드타임", flush=True)
            M["e1"] = exp1_lead(mk, P, bars, p1)
        if "e2" in sections:
            print(f"[{mk}] E2 진입방식", flush=True)
            e2 = exp2_entry(mk, P, bars, p1, bidx)
            rows = e2.pop("_rows")
            np.savez_compressed(CACHE / f"e2_rows_{mk}.npz",
                                split=np.array([x["split"] for x in rows], np.int8),
                                day=np.array([x["day"] for x in rows], dtype=object),
                                ts=np.array([x["ts"] for x in rows], np.int64),
                                sym=np.array([x["sym"] for x in rows], dtype=object),
                                base_net=np.array([x["base_net"] for x in rows], float),
                                ret60=np.array([x["ret60"] for x in rows], float),
                                fmax60=np.array([x["fmax60"] for x in rows], float),
                                lab15=np.array([x["lab15"] for x in rows], np.int8),
                                filled=np.array([[x[f"d{d}_w{W}"]["filled"] for d in DIPS for W in WINDOWS]
                                                 for x in rows], bool),
                                net=np.array([[x[f"d{d}_w{W}"]["net"] for d in DIPS for W in WINDOWS]
                                              for x in rows], float),
                                variants=np.array([f"d{d}_w{W}" for d in DIPS for W in WINDOWS], dtype=object),
                                allow_pickle=True)
            e2["immediate_variant"] = exp2_immediate(mk, P, bars, p1, bidx)
            M["e2"] = e2
        if "e3" in sections:
            print(f"[{mk}] E3 H5 게이트", flush=True)
            M["e3"] = exp3_gate(mk, P, fd, p1)
        if "e4" in sections:
            print(f"[{mk}] E4 자체가설", flush=True)
            D = derived(P, fd)
            M["e4"] = exp4_hypotheses(mk, P, fd, D)
            M["e4"]["derived"] = dict(liq_edges=D["liq_edges"], liq_median=D["liq_median"],
                                      rel30_sd=round(float(np.nanstd(D["rel30"])), 5))
        M["elapsed_s"] = round(time.time() - t0, 1)
        out["markets"][mk] = M
        print(f"[{mk}] 완료 {M['elapsed_s']}s", flush=True)
    return out


def json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    return str(o)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--section", default="all")
    ap.add_argument("--markets", default="UP,KR,US")
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--out", default=str(EVAL_DIR / "gpt_42nd_strategy_20261121.json"))
    a = ap.parse_args()
    secs = ("e1", "e2", "e3", "e4") if a.section == "all" else tuple(a.section.split(","))
    mks = tuple(a.markets.split(","))
    if a.rebuild:
        for mk in mks:
            for p in (CACHE / f"panel_{mk}_p42.npz", CACHE / f"panel_{mk}_meta.json"):
                if p.exists():
                    p.unlink()
    res = run(secs, mks)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(res, ensure_ascii=False, indent=1, default=json_default),
                           encoding="utf-8")
    print("wrote", a.out, Path(a.out).stat().st_size, flush=True)
