#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P113 모멘텀(TP5/120m) Shadow — 비거래·관측 전용 5분 주기 전진 검증.

배경
  P113(`research/reports/p113_p108_exit_upgrade_20261129.md`)에서 P108 엔진이
  `p108/1.2.0`(청산 틀 `TP4/5/6 · 손절 없음 · 120분`)으로 바뀌며 **P108 최초 승격 3건**이 나왔다.
  그중 대표 후보 `697beb36a7248202`(`ret_from_open ≥ 3.2189%` 그리고 `ret60 ≥ 4.6296%`)가
  세 규격(x4/x5/x6)을 모두 통과했고, x5 기준 OOS 순손익 **+1.4098%/건**(거래 CI 1.0167~2.1792,
  에피소드 CI 하한 0.3943, n_ep 15, OOS 3일·30건)이었다. 다만 ① OOS 3일 ② 청산 규격 사후 선택
  ③ 세 후보가 한 계열(상호 상관) 이므로 **정식 승격이 아니라 전진 관측**이다.
  이 액션은 그 대표 후보를 **고정 규칙 그대로** 미래 데이터에 이어 붙이는 전진 원장이다.

고정 규격 (바꾸지 않는다 — `p108_promotions.conds_json` 과 비트 단위 일치)
  · 조건 : `ret_from_open ≥ 0.032188840210437775` AND `ret60 ≥ 0.046296294778585434`
           (둘 다 엔진이 `float32` 로 저장한 특징값과 `float64` 문턱의 비교 — `_mask` 와 동일)
  · 특징 : `ret60 = c[i]/c[i-60]-1`, `ret_from_open = c[i]/c[anchor]-1`
           `anchor` = 같은 세션(3분 초과 공백으로 분리) 안에서 **KST 자정 이후 첫 봉**
           (= 엔진 `_feats_1m` 의 `dsys`: 배열 첫 인덱스 또는 그날 첫 봉 중 뒤의 것).
           60봉 직전 창은 같은 세션이고 실제 폭 ≤ 65분이어야 한다(엔진 `LOOK_SPAN_MAX_MIN`).
  · 판단 시각 J : 신호봉의 **실수신 시각**(`bar_receipts.received_at`; 없으면 봉마감+150초).
           `J = max(봉마감, received_at)` — 봉마감 이전 시각으로 소급 체결하지 않는다.
           수신 지연 10분 초과 봉은 판단 불가로 버린다(`STALE_MAX_SEC=600`).
  · 진입 : J 이후 **시작하는** 첫 1분봉 시가(시장가). J+3분 이내 봉이 없으면 `EXPIRED_NO_FILL`.
           진입봉은 판단봉 다음 분(`entry_ts > signal_bar_ts`). 과거 가격 소급 체결 없음.
  · 청산 : +5.00% 지정 매도(고가 터치 = 체결 가정) · 120분 안 미터치면 **120분 시점 종가** ·
           **손절 없음.** 보수 대안(TP 미체결 가정 = 120분 종가)도 `net_pct_c120` 으로 병기한다.
  · 비용 : 판단 시각에 수신 가능했던 실측 스프레드(`upbit_micro.db` 우선, 없으면 `upbit_ob_hf.db`)
           + 왕복 수수료 0.10%. 둘 다 없으면 **보수 0.50%+0.10% = 0.60%**.
           엔진 규약(micro 없으면 0.60%)만 쓴 값도 `net_pct_engine` 으로 병기해 p113 과 대조한다.
  · 예산 : KST 일 10건 FIFO · 종목 30분 쿨다운(자정 넘어 유지) · **종목당 동시 3슬롯**
           (엔진 `_fifo_slots` 와 같은 규칙 — 120분 보유를 실제 계좌처럼 센다).

경계
  · 실주문·추천 발송·예산 집행 없음. 운영 DB 는 **`mode=ro`** 만 쓴다.
  · 쓰기는 이 액션의 `state/` 뿐. 다른 예약 액션의 원장은 읽기만(스펙 대조·selftest) 한다.
  · 스펙 잠금: 매 회차 `p108_engine.db` 의 `p108_promotions` 에서 `cand_id` 의 `conds_json` 을 읽어
    내 상수와 다르면 `status=spec_drift` 로 멈추고 exit 2(수리 턴) — 조용히 다른 규칙을 재는 일을 막는다.

종료 코드: 정상 quiet=1, 판정 표본 성숙(1회)=0, 예외·스펙 불일치=2.

사용
  python3 runner/p113_shadow.py tick --state state [--asof EPOCH] [--max-markets N]
  python3 runner/p113_shadow.py replay --state /tmp/x --from "2026-11-28T00:00" --to "2026-11-29T16:00"
  python3 runner/p113_shadow.py selftest
  python3 runner/p113_shadow.py summary --state state [--out PATH]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np

WS = "<WORKSPACE>"
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
BAR_DBS = (os.path.join(UP_STATE, "upbit_1m.db"), os.path.join(UP_STATE, "upbit_1m.replica.db"))
MICRO_DB = os.path.join(UP_STATE, "upbit_micro.db")
HF_DB = os.path.join(WS, "scheduled-actions", "⚡-업비트-호가-고빈도-수집", "state", "upbit_ob_hf.db")
P108_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "p108_engine.db")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries", "p113_momentum_shadow_latest.json")

VERSION = "p113_mom/1.0.0"
RULE_ID = "P108_P113_TP5_120M"
CAND_ID = "697beb36a7248202"
TIER = "전진검증 중 · 비거래"
COND_TEXT = "ret_from_open ≥ 3.2189% & ret60 ≥ 4.6296%"

# ── 고정 규격 (p108_promotions/p108_trials 의 conds_json 그대로 — 바꾸면 스펙 잠금이 잡는다)
CONDS = (("ret_from_open", ">=", 0.032188840210437775),
         ("ret60", ">=", 0.046296294778585434))
EXIT_KEYS = ("x4", "x5", "x6")
TARGET_EXIT = "x5"                  # 이 액션의 대표 규격(승격 trial 의 spec)
TP_PCT = 5.0                        # +5.00% 지정 매도
TP = 0.05
HOLD_MIN = 120                      # 120분 시간청산
SLOTS = 3                           # 종목당 동시 보유
BUDGET_PER_DAY = 10
COOLDOWN_SEC = 1800
ENTRY_MAX_LAG_SEC = 180             # 진입봉은 판단 후 3분 이내 (엔진 ENTRY_MAX_LAG_SEC)
ENTRY_COLLECT_GRACE_SEC = 600       # 그 봉이 아직 수집되지 않았을 수 있어 미체결 확정은 10분 뒤
STALE_MAX_SEC = 600                 # 수신 지연 상한 (엔진 STALE_MAX_SEC)
SIGNAL_MAX_AGE_SEC = 1800           # 이보다 오래된 신호봉은 소급 관측하지 않는다
GAP_MAX_SEC = 180                   # 3분 초과 공백 = 세션 분리 (엔진 GAP_MAX_MIN=3)
LOOK_SPAN_MAX_SEC = 65 * 60         # 60봉 직전 창 실제 폭 상한
FWD_COV_MIN = 0.75                  # 전방 120분 관측 비율 하한(품질 표시용)
FWD_TAIL_MAX_SEC = 10 * 60          # 120분 종가봉이 지평에서 이내(품질 표시용)
WARM_BARS = 61
FEE_ROUND_TRIP_PCT = 0.10           # 업비트 0.05% × 2
ENGINE_FALLBACK_SPREAD_PCT = 0.50   # 엔진: micro 없으면 0.50%
HF_SPREAD_MAX_AGE_S = 360           # HF 15초 호가 스냅숏 최대 나이(P111 HF_MAX_AGE_S)
FEAT_MAX_AGE_S = 900                # micro 스냅숏 최대 나이(엔진 FEAT_MAX_AGE_S)
EXIT_HORIZON_SEC = HOLD_MIN * 60
EXIT_STALE_SEC = 6 * 3600
TICK_GAP_ALERT_SEC = 30 * 60
FRESH_WINDOW_SEC = 1800
DAY_LOOKBACK_SEC = 24 * 3600
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}

KST = timezone(timedelta(hours=9))
UTC = timezone.utc


# ---------------------------------------------------------------- 공통
def now_s() -> int:
    return int(time.time())


def iso_kst(ep) -> str:
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M:%S")


def iso_kst_short(ep) -> str:
    return datetime.fromtimestamp(int(ep), KST).strftime("%m-%d %H:%M")


def utc_str(ep) -> str:
    return datetime.fromtimestamp(int(ep), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def parse_utc(s) -> int:
    return int(datetime.fromisoformat(str(s)).replace(tzinfo=UTC).timestamp())


def kst_day(ep) -> int:
    return (int(ep) + 9 * 3600) // 86400


def day_start_ep(day_i) -> int:
    return int(day_i) * 86400 - 9 * 3600


def day_label(day_i) -> str:
    return datetime.fromtimestamp(int(day_i) * 86400, UTC).strftime("%Y-%m-%d")


def save_json(path: str, d) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def load_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def log_line(state_dir: str, line: str) -> None:
    p = os.path.join(state_dir, "tick.log")
    try:
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


# ---------------------------------------------------------------- DB
def ro(path: str, timeout=8.0) -> sqlite3.Connection:
    """읽기 전용. WAL -shm 을 못 만드는 샌드박스에서는 immutable=1 로 폴백."""
    last = None
    for uri in (f"file:{path}?mode=ro", f"file:{path}?mode=ro&immutable=1"):
        try:
            con = sqlite3.connect(uri, uri=True, timeout=timeout)
            con.execute("pragma busy_timeout=8000")
            con.execute("pragma cache_size=-65536")
            con.execute("select 1 from sqlite_master limit 1")
            return con
        except sqlite3.Error as exc:
            last = exc
            try:
                con.close()
            except Exception:
                pass
    raise last  # type: ignore[misc]


PROBE = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")


def _probe(con) -> tuple[int, int]:
    latest = recv = 0
    for m in PROBE:
        try:
            r = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            if r and r[0]:
                latest = max(latest, parse_utc(r[0]))
        except sqlite3.Error:
            pass
        try:
            r = con.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
            if r and r[0]:
                recv = max(recv, int(r[0]))
        except sqlite3.Error:
            pass
    return latest, recv


def pick_conn():
    """봉과 수신영수증이 **둘 다 신선한** DB 를 고른다(영수증 없는 복제본으로 넘어가면 판단 시각이
    봉마감으로 되돌아가 소급 체결이 생긴다 — P110 실측)."""
    cands = []
    for p in BAR_DBS:
        if not os.path.exists(p):
            continue
        try:
            con = ro(p)
        except sqlite3.Error:
            continue
        latest, recv = _probe(con)
        t = now_s()
        cands.append(dict(path=p, con=con,
                          bars_fresh=(t - latest) <= FRESH_WINDOW_SEC,
                          recv_fresh=(t - recv) <= FRESH_WINDOW_SEC,
                          latest=latest, recv=recv))
    if not cands:
        raise RuntimeError("upbit 1분봉 DB 없음")
    for want in ((True, True), (True, False), (False, True), (False, False)):
        for c in cands:
            if (c["bars_fresh"], c["recv_fresh"]) == want:
                for o in cands:
                    if o is not c:
                        try:
                            o["con"].close()
                        except Exception:
                            pass
                return c["con"], c["path"], c["latest"], c["recv"]
    raise RuntimeError("upbit 1분봉 DB 선택 실패")


def markets_of(con) -> list[str]:
    try:
        rows = [r[0] for r in con.execute("select market from fetch_log")]
    except sqlite3.Error:
        rows = []
    if not rows:
        rows = [r[0] for r in con.execute("select distinct market from candles_1m")]
    return sorted(m for m in rows if m.startswith("KRW-") and m not in STABLE)


def load_bars(con, market: str, lo_ep: int, hi_ep: int):
    rows = con.execute(
        "select ts_utc,open,high,low,close,volume,trade_price from candles_1m "
        "where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (market, utc_str(lo_ep), utc_str(hi_ep))).fetchall()
    if not rows:
        return None
    ts = np.fromiter((parse_utc(r[0]) for r in rows), dtype=np.int64, count=len(rows))
    def col(k):
        return np.fromiter((float(r[k] or 0.0) for r in rows), dtype=np.float64, count=len(rows))
    return dict(ts=ts, open=col(1), high=col(2), low=col(3), close=col(4), vol=col(5), tv=col(6))


def receipts_of(con, market: str, lo_ep: int, hi_ep: int) -> dict:
    try:
        rows = con.execute("select bar_ts,received_at from bar_receipts "
                           "where market=? and bar_ts>=? and bar_ts<=?",
                           (market, int(lo_ep), int(hi_ep))).fetchall()
    except sqlite3.Error:
        rows = []
    return {int(a): int(b) for a, b in rows}


# ---------------------------------------------------------------- 특징 (p108_engine._feats_1m 과 동일)
def ret60_at(ts: np.ndarray, c: np.ndarray, idx: np.ndarray, segid: np.ndarray) -> np.ndarray:
    """ret60 = c[i]/c[i-60]-1. 같은 세션(3분 초과 공백 없음) + 창 폭 ≤65분인 자리만 값이 있다."""
    out = np.full(len(idx), np.nan)
    ok = (idx >= 60)
    if not ok.any():
        return out
    ii = np.asarray(idx, dtype=np.int64)
    cont = np.zeros(len(ii), dtype=bool)
    cont[ok] = (segid[ii[ok]] == segid[ii[ok] - 60]) & \
               ((ts[ii[ok]] - ts[ii[ok] - 60]) <= LOOK_SPAN_MAX_SEC)
    if cont.any():
        sel = ii[cont]
        out[cont] = (c[sel] / np.maximum(c[sel - 60], 1e-12) - 1.0).astype(np.float32).astype(np.float64)
    return out


def segment_start_index(ts: np.ndarray) -> np.ndarray:
    """각 인덱스가 속한 세션의 첫 인덱스(3분 초과 공백마다 새 세션)."""
    brk = np.flatnonzero(np.diff(ts) > GAP_MAX_SEC) + 1
    starts = np.concatenate([[0], brk])
    seg_of = np.searchsorted(starts, np.arange(len(ts)), side="right") - 1
    return starts[seg_of], starts


def anchor_index(ts: np.ndarray, s_idx: np.ndarray, i: int) -> int:
    """엔진 `dsys` 와 같은 기준봉 인덱스 = max(세션 첫 봉, KST 자정 이후 첫 봉).

    엔진은 세션 배열의 0번(배열 첫 봉)과 날짜가 바뀌는 지점만 기준으로 삼는다.
    배열이 하루 중간에서 시작하면 0번이 기준이 되고(6시간 회차의 특성), 자정 이후 봉이
    배열 안에 있으면 그 봉이 기준이 된다.
    """
    ds = day_start_ep(kst_day(int(ts[i])))
    k = int(np.searchsorted(ts, ds, side="left"))
    return max(int(s_idx[i]), min(k, len(ts) - 1))


def _day_bars(con, market: str, day_i: int, cache: dict | None):
    """그 KST 일자의 봉(자정~다음 자정 전) — 회차 안에서 한 번만 읽는다."""
    key = (market, int(day_i))
    if cache is not None and key in cache:
        return cache[key]
    ds = day_start_ep(day_i)
    b = load_bars(con, market, ds, ds + 86400 - 60)
    if cache is not None:
        cache[key] = b
    return b


def day_anchor_from(bars, bar_ep: int):
    """기준봉 = 같은 세션에서 KST 자정 이후 첫 봉 (엔진 `dsys`). bars 는 그날 것."""
    if bars is None or len(bars["ts"]) == 0:
        return None
    ts = bars["ts"]
    k = int(np.searchsorted(ts, int(bar_ep), side="right") - 1)
    if k < 0 or ts[k] != int(bar_ep):
        return None
    s_idx, _starts = segment_start_index(ts)
    ds = day_start_ep(kst_day(int(bar_ep)))
    a = anchor_index(ts, s_idx, k)
    kind = "segment_start" if ts[a] > ds + 60 else "day_open"
    return (int(ts[a]), float(bars["close"][a]), kind, round((ts[k] - ts[a]) / 60.0, 1))


def day_anchor(con, market: str, bar_ep: int, cache: dict | None = None):
    """`ret_from_open` 의 기준봉 — 엔진 `dsys` 와 같다(같은 세션의 자정 이후 첫 봉).

    반환 (anchor_ep, anchor_close, kind, span_min) — 데이터가 없으면 None.
    """
    bars = _day_bars(con, market, kst_day(int(bar_ep)), cache)
    return day_anchor_from(bars, int(bar_ep))


def match_mask(f: dict) -> np.ndarray:
    """엔진 `_mask` 와 같다: 유한값 + 방향별 비교(특징은 float32 값, 문턱은 float64)."""
    m = np.ones(len(f[CONDS[0][0]]), dtype=bool)
    for name, op, thr in CONDS:
        x = np.asarray(f[name], dtype=np.float64)
        m &= np.isfinite(x)
        m &= (x >= thr) if op == ">=" else (x <= thr)
    return m


def feat_desc(f: dict, k: int) -> dict:
    return {n: (round(float(f[n][k]) * 100.0, 4) if np.isfinite(f[n][k]) else None)
            for n, _o, _t in CONDS}


# ---------------------------------------------------------------- 스펙 잠금
def spec_lock():
    """`p108_promotions` 의 대표 승격 후보와 내 상수를 대조한다(읽기 전용)."""
    out = dict(ok=False, cand_id=CAND_ID, source=os.path.relpath(P108_DB, WS))
    try:
        con = ro(P108_DB, timeout=5.0)
        try:
            row = con.execute("select family,conds_json,status from p108_promotions where cand_id=?",
                              (CAND_ID,)).fetchone()
        finally:
            con.close()
    except sqlite3.Error as exc:
        out["error"] = "%s: %s" % (type(exc).__name__, exc)
        return out
    if not row:
        out["error"] = "cand_id_not_in_p108_promotions"
        return out
    family, conds_json, status = row[0], row[1], row[2]
    try:
        conds = json.loads(conds_json)
    except Exception as exc:
        out["error"] = "conds_json_unreadable: %s" % exc
        return out
    mine = [dict(feature=n, op=o, thr=t) for n, o, t in CONDS]
    same = (len(conds) == len(mine)
            and all(c.get("feature") == m["feature"] and c.get("op") == m["op"]
                    and float(c.get("thr")) == m["thr"] for c, m in zip(conds, mine)))
    out.update(ok=bool(same), family=family, status=status, db_conds=conds, my_conds=mine)
    # cand_id 재현: sha1(family + "|" + cond_key)[:16], cond_key 는 thr:.4g (엔진 _cand_id)
    key = "&".join(f"{c['feature']}{c['op']}{float(c['thr']):.4g}" for c in mine)
    out["cand_id_recomputed"] = hashlib.sha1((str(family) + "|" + key).encode()).hexdigest()[:16]
    out["cand_id_matches"] = bool(out["cand_id_recomputed"] == CAND_ID)
    return out


# ---------------------------------------------------------------- 상태
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "p113_momentum_shadow.json")


def new_state(fwd_ep: int) -> dict:
    return dict(
        version=VERSION, rule_id=RULE_ID, cand_id=CAND_ID, tier=TIER,
        config=dict(
            conditions=[dict(feature=n, op=o, thr=t) for n, o, t in CONDS],
            condition_text=COND_TEXT,
            feature_def="ret60 = c[i]/c[i-60]-1 · ret_from_open = c[i]/c[anchor]-1 · "
                        "anchor = 같은 세션(3분 초과 공백 분리)에서 KST 자정 이후 첫 봉 (엔진 dsys 동일)",
            entry="판단 시각(실수신) 이후 첫 1분봉 시가 · 3분 내 봉 없으면 EXPIRED_NO_FILL",
            exit="+5.00% 지정 매도(터치=체결 가정) · 미터치 시 120분 시점 종가 · 손절 없음",
            cost="실측 스프레드(micro → HF) + 왕복 0.10%; 없으면 보수 0.60%(엔진 규약)",
            budget_per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_SEC // 60, slots=SLOTS,
            universe="업비트 KRW 전 종목(fetch_log, 스테이블 제외)",
            note="비거래·관측 전용. 실주문·추천발송·예산집행 없음.",
        ),
        verdict_plan=dict(
            maturity="청산 표본 ≥100건 또는 경과 14일 중 먼저 오는 쪽, 그리고 관측일 ≥5일",
            pass_="거래 일블록 95% CI 하한 > 0 AND 일평균 t-CI 하한 > 0 AND "
                  "에피소드 95% CI 하한 > 0 AND 상위 3건 제외 평균 > 0",
            reject="누적 평균 < 0 또는 CI 상한 < 0 또는 연속 10일 일평균 < 0",
            record="건당 손실 꼬리(최악 5건)·동시 보유 최대·일별 체결 수·실측 스프레드 비중·"
                   "TP 적중률·보수 대안(120분 종가) 평균·MAE",
        ),
        forward_epoch=int(fwd_ep), forward_at=iso_kst(fwd_ep),
        cursor={}, last_sig={}, obs=[], stats={}, tick_count=0, last_tick_at=None, last_status={},
    )


def load_state(state_dir: str, asof: int) -> dict:
    p = state_path(state_dir)
    if os.path.exists(p):
        try:
            L = load_json(p)
        except (OSError, ValueError):
            bak = p + ".corrupt.%d" % asof
            try:
                os.replace(p, bak)
            except OSError:
                pass
            L = new_state(asof)
            L["recovered_from_corrupt"] = bak
        if not isinstance(L, dict) or "config" not in L:
            L = new_state(asof)
    else:
        L = new_state(asof)
    L.setdefault("obs", [])
    L.setdefault("cursor", {})
    L.setdefault("last_sig", {})
    L.setdefault("forward_epoch", asof)
    return L


# ---------------------------------------------------------------- 스프레드(비용)
def micro_avail_map(con_micro, now: int) -> dict:
    """버킷 ts → 실제 수신 가능 시각(run_ts + elapsed + 5초). 엔진과 동일."""
    if con_micro is None:
        return {}
    try:
        rows = con_micro.execute(
            "select bucket_ts, max(run_ts) as r, max(coalesce(elapsed_ms,0)) as e "
            "from micro_runs where bucket_ts >= ? group by bucket_ts",
            (int(now) - DAY_LOOKBACK_SEC - 3600,)).fetchall()
    except sqlite3.Error:
        return {}
    out = {}
    for bts, run, el in rows:
        if bts is None or run is None:
            continue
        out[int(bts)] = int(run) + int(math.ceil(int(el or 0) / 1000.0)) + 5
    return out


def micro_asof(con_micro, avail: dict, market: str, judge: int):
    if con_micro is None:
        return None
    lo = int(judge) - FEAT_MAX_AGE_S - 600
    try:
        rows = con_micro.execute(
            "select ts,spread_bp10,ask_depth5_krw,bid_depth5_krw from micro_5m "
            "where market=? and ts between ? and ? order by ts",
            (market, lo, int(judge))).fetchall()
    except sqlite3.Error:
        return None
    best = None
    for ts, s10, ask, bid in rows:
        ts = int(ts)
        av = avail.get(ts, ts + 60)
        if av > judge or (judge - av) > FEAT_MAX_AGE_S or s10 is None:
            continue
        if best is None or av > best["avail"]:
            best = dict(avail=av, ts=ts, spread_bp=float(s10) / 10.0,
                        ask_depth5_krw=(float(ask) if ask is not None else None),
                        bid_depth5_krw=(float(bid) if bid is not None else None),
                        age_s=int(judge - av))
    return best


def hf_asof(con_hf, market: str, judge: int):
    """15초 호가 스냅숏의 스프레드(bp) — judge 에 이미 관측된 것만, 나이 ≤ 6분(P111 규약)."""
    if con_hf is None:
        return None
    try:
        row = con_hf.execute(
            "select ts,spread_bp10,ask5_krw,bid5_krw from ob_hf where market=? and ts<=? and ts>=? "
            "order by ts desc limit 1",
            (market, int(judge), int(judge) - HF_SPREAD_MAX_AGE_S)).fetchone()
    except sqlite3.Error:
        return None
    if not row or row[1] is None:
        return None
    return dict(ts=int(row[0]), spread_bp=float(row[1]) / 10.0,
                ask5_krw=(float(row[2]) if row[2] is not None else None),
                bid5_krw=(float(row[3]) if row[3] is not None else None),
                age_s=int(judge) - int(row[0]))


def cost_from_spread(spread_bp: float) -> float:
    return round(float(spread_bp) / 100.0 + FEE_ROUND_TRIP_PCT, 4)


def cost_engine_fallback() -> float:
    return round(ENGINE_FALLBACK_SPREAD_PCT + FEE_ROUND_TRIP_PCT, 4)


# ---------------------------------------------------------------- 신호 스캔
def scan_market(con, market: str, eval_from: int, last_ep: int, now: int, fwd_ep: int,
                day_cache: dict | None = None):
    """한 종목의 신규 신호봉. 반환 (candidates, next_cursor, note)."""
    # 60봉 직전 창의 최대 폭(65분) + 여유 — 이보다 뒤에서 시작하면 i-60 이 배열 밖으로 나간다.
    lo = int(eval_from) - LOOK_SPAN_MAX_SEC - 300
    bars = load_bars(con, market, lo, last_ep)
    if bars is None or len(bars["ts"]) < WARM_BARS:
        return [], last_ep, "short"
    ts, c = bars["ts"], bars["close"]
    segid = np.concatenate([[0], np.cumsum(np.diff(ts) > GAP_MAX_SEC)])
    idx = np.flatnonzero(ts > int(eval_from))
    if len(idx) == 0:
        return [], last_ep, None
    r60 = ret60_at(ts, c, idx, segid)
    cands = []
    next_cursor = last_ep
    for k in np.flatnonzero(np.isfinite(r60)):
        if not (r60[k] >= CONDS[1][2]):
            continue
        i = int(idx[k])
        bar_ep = int(ts[i])
        bar_close = bar_ep + 60
        if bar_close > now:
            next_cursor = min(next_cursor, bar_ep - 60)     # 아직 마감 전 — 다음 회차에
            continue
        if bar_close < fwd_ep or now - bar_close > SIGNAL_MAX_AGE_SEC:
            continue
        anchor = day_anchor(con, market, bar_ep, day_cache)
        if anchor is None:
            continue
        a_ep, a_px, a_kind, a_span = anchor
        rfo = float(np.float32(c[i] / a_px - 1.0))
        if not (rfo >= CONDS[0][2]):
            continue
        recv_map = receipts_of(con, market, bar_ep, bar_ep)
        recv = recv_map.get(bar_ep)
        basis = "receipt"
        if recv is None:
            recv = bar_close + 150
            basis = "bar_close_plus_150s"
        J = max(bar_close, int(recv))
        if J > now:                                          # 영수증이 아직 미래 — 다음 회차
            next_cursor = min(next_cursor, bar_ep - 60)
            continue
        if J - bar_close > STALE_MAX_SEC:
            continue
        cands.append(dict(market=market, bar_ep=bar_ep, bar_close=bar_close, decision=J,
                          receipt=int(recv), receipt_basis=basis,
                          receipt_delay_s=int(recv) - bar_close,
                          close=float(c[i]),
                          feats=dict(ret60=round(float(r60[k]) * 100.0, 4),
                                     ret_from_open=round(rfo * 100.0, 4)),
                          anchor=dict(epoch=a_ep, kind=a_kind, span_min=a_span,
                                      price=round(a_px, 10))))
    return cands, next_cursor, None


def apply_selection(L: dict, cands: list):
    """엔진 `_fifo_slots` 와 **같은** 규칙(일 단위로 상태 초기화).

    · KST 일 10건 예산(FIFO) · 종목 30분 쿨다운 · 종목당 동시 3슬롯(신호 시각 + 120분).
    · 엔진은 날이 바뀔 때 `opens`/`last_sig` 를 비운다(쿨다운이 자정을 넘어 유지되지 않는다).
      승격 trial 의 선택 규칙과 같게 하려고 그대로 따른다.
    · 미수용 후보는 행으로 남기지 않고 건수만 센다(상태 비대 방지).
    """
    by_day: dict[int, list] = {}
    for r in L["obs"]:
        by_day.setdefault(int(r["day_i"]), []).append(r)
    acc, skip_b, skip_c, skip_s = [], 0, 0, 0
    cands_by_day: dict[int, list] = {}
    for c in cands:
        cands_by_day.setdefault(kst_day(c["bar_ep"]), []).append(c)
    for d in sorted(cands_by_day):
        day_obs = by_day.get(d, [])
        used = len(day_obs)
        opens: dict[str, list] = {}
        for r in day_obs:
            opens.setdefault(r["market"], []).append(int(r["signal_epoch"]))
        last = {m: max(v) for m, v in opens.items()}
        for c in sorted(cands_by_day[d], key=lambda x: (x["bar_ep"], x["market"])):
            if used >= BUDGET_PER_DAY:
                skip_b += 1
                continue
            t = int(c["bar_ep"])
            op = [e for e in opens.get(c["market"], []) if e + EXIT_HORIZON_SEC > t]
            opens[c["market"]] = op
            if len(op) >= SLOTS:
                skip_s += 1
                continue
            h = last.get(c["market"])
            if h is not None and t - h < COOLDOWN_SEC:
                skip_c += 1
                continue
            last[c["market"]] = t
            op.append(t)
            used += 1
            acc.append(c)
            L["last_sig"][c["market"]] = t
    return acc, skip_b, skip_c, skip_s


def make_row(c: dict, now: int, ctx: dict) -> dict:
    micro = micro_asof(ctx["micro"], ctx["avail"], c["market"], c["decision"])
    hf = None if micro else hf_asof(ctx["hf"], c["market"], c["decision"])
    if micro is not None:
        spread_bp, src = micro["spread_bp"], "measured_micro"
        cost_e = cost_from_spread(spread_bp)
        cost = cost_e
        src_ts, src_age = micro["ts"], micro["age_s"]
        ask_d = micro["ask_depth5_krw"]
    elif hf is not None:
        spread_bp, src = hf["spread_bp"], "measured_hf15s"
        cost = cost_from_spread(spread_bp)
        cost_e = cost_engine_fallback()
        src_ts, src_age = hf["ts"], hf["age_s"]
        ask_d = hf["ask5_krw"]
    else:
        spread_bp, src, src_ts, src_age, ask_d = None, "fallback_0.60", None, None, None
        cost = cost_engine_fallback()
        cost_e = cost
    return dict(
        id="P113-%s-%d" % (c["market"], c["bar_ep"]),
        market=c["market"], cohort="forward",
        signal_epoch=int(c["bar_ep"]), signal_ts=utc_str(c["bar_ep"]),
        signal_kst=iso_kst(c["bar_ep"]), day_i=kst_day(c["bar_ep"]), day=day_label(kst_day(c["bar_ep"])),
        signal_close=round(c["close"], 10), feats=c["feats"], anchor=c["anchor"],
        receipt_epoch=int(c["receipt"]), receipt_basis=c["receipt_basis"],
        receipt_delay_s=int(c["receipt_delay_s"]), recv_lag_sec=int(c["receipt_delay_s"]),
        decision_epoch=int(c["decision"]), decision_ts=iso_kst(c["decision"]),
        detected_epoch=int(now), observe_lag_s=int(now - c["decision"]),
        spread_bp=(round(spread_bp, 4) if spread_bp is not None else None),
        spread_src=src, spread_ts=src_ts, spread_age_s=src_age, ask_depth5_krw=ask_d,
        cost_pct=cost, cost_pct_engine=cost_e, fee_roundtrip_pct=FEE_ROUND_TRIP_PCT,
        status="awaiting_fill",
        entry_target_epoch=None, entry_epoch=None, entry_ts=None, entry_price=None,
        entry_wait_sec=None, entry_observe_basis=None, no_fill_reason=None,
        tp_target=None, tp_hit=None, tp_epoch=None, tp_gap_through=None,
        ex_epoch=None, ex_ts=None, ex_px=None, ex_kind=None,
        path_bars=None, path_gap_min=None, cov120=None, quality_ok=None,
        fmax120=None, mae120=None, c120_pct=None,
        gross_pct=None, net_pct=None, net_pct_engine=None,
        gross_pct_c120=None, net_pct_c120=None, hold_min=None,
        conservative_note="c120 = +5% 미체결 가정(120분 종가 청산) 보수 대안",
    )


def resolve_fill(o: dict, con, now: int) -> str:
    """판단 시각 이후 **시작하는** 첫 1분봉 시가 체결. 3분 내 봉 없으면 EXPIRED_NO_FILL."""
    J = int(o["decision_epoch"])
    o["entry_target_epoch"] = J
    row = con.execute("select ts_utc,open from candles_1m where market=? and ts_utc>=? "
                      "order by ts_utc asc limit 1", (o["market"], utc_str(J))).fetchone()
    if row:
        ts = parse_utc(row[0])
        px = float(row[1] or 0.0)
        if px > 0 and ts > int(o["signal_epoch"]) and (ts - J) <= ENTRY_MAX_LAG_SEC:
            o["entry_epoch"] = ts
            o["entry_ts"] = utc_str(ts)
            o["entry_price"] = px
            o["entry_wait_sec"] = int(ts - J)
            o["tp_target"] = round(px * (1.0 + TP), 10)
            o["entry_observe_basis"] = ("live" if int(o["detected_epoch"]) <= ts else "backfilled")
            o["status"] = "open"
            return "filled"
        if ts > int(o["signal_epoch"]) and px > 0:
            o["status"] = "no_fill"
            o["no_fill_reason"] = "EXPIRED_NO_FILL(first_bar_after_judge_gt_%ds)" % ENTRY_MAX_LAG_SEC
            return "no_fill"
    # 봉이 아직 수집되지 않았을 수 있으므로(수집기 순환 조회) 10분까지 기다린 뒤 미체결로 확정한다.
    # 3분을 넘겨 나타난 봉은 채우지 않는다(위 분기에서 EXPIRED_NO_FILL).
    if now >= J + ENTRY_MAX_LAG_SEC + ENTRY_COLLECT_GRACE_SEC:
        o["status"] = "no_fill"
        o["no_fill_reason"] = "EXPIRED_NO_FILL(no_bar_within_%ds)" % ENTRY_MAX_LAG_SEC
        return "no_fill"
    return "wait"


def resolve_path(ts: np.ndarray, op: np.ndarray, high: np.ndarray, low: np.ndarray,
                 close: np.ndarray, entry_idx: int, entry_px: float, horizon: int) -> dict:
    """진입봉 → 120분 창의 청산 결과 — **엔진 `_exit_labels` 와 같은 규칙**.

    · 경로 = 진입봉이 속한 **세션**(3분 초과 공백에서 끝난다) 안에서 `ts ≤ entry+120분` 인 봉들.
      세션이 먼저 끝나면 거기서 청산한다(엔진의 `ci` 가 세션 마지막 봉으로 잘리는 것과 같다).
    · +5% 터치(고가) → gross = +5.00% (지정가 체결 가정 — 엔진과 동일하게 정확히 TP).
      갭상승(터치봉 시가 ≥ TP)이면 엔진 규약은 그대로 +5.00% 지만, 현실 체결가를
      `gap_adj_pct` 로 따로 남긴다(순손익에는 쓰지 않는다).
    · 품질: `cov = (경로 봉 수 - 1)/120` ≥ 0.75 이고 마지막 봉이 지평 10분 이내일 때만
      엔진이 표본으로 인정한다(`quality_ok`). 아니면 엔진 규칙상 표본이 아니다.
    """
    seg = np.concatenate([[0], np.cumsum(np.diff(ts) > GAP_MAX_SEC)])
    seg_entry = int(seg[entry_idx])
    m = np.flatnonzero(seg == seg_entry)
    m = m[(m >= entry_idx) & (ts[m] <= horizon)]
    if len(m) == 0:
        m = np.array([entry_idx], dtype=np.int64)
    hi_, lo_ = high[m], low[m]
    tp_px = entry_px * (1.0 + TP)
    hit = np.flatnonzero(hi_ >= tp_px)
    last_idx = int(m[-1])
    out = dict(path_bars=int(len(m)), last_ts=int(ts[last_idx]),
               last_close=float(close[last_idx]),
               cov=round((len(m) - 1) / float(HOLD_MIN), 4),
               tail_min=round((horizon - ts[last_idx]) / 60.0, 1),
               fmax120=round((float(hi_.max()) / entry_px - 1.0) * 100.0, 4),
               mae120=round((float(lo_.min()) / entry_px - 1.0) * 100.0, 4),
               c120_pct=round((float(close[last_idx]) / entry_px - 1.0) * 100.0, 4))
    if len(hit):
        bar = int(m[int(hit[0])])
        gap = bool(float(op[bar]) >= tp_px)
        out.update(tp_hit=True, tp_epoch=int(ts[bar]), tp_gap_through=gap,
                   gross=round(TP_PCT, 4),
                   gap_adj_pct=(round((float(op[bar]) / entry_px - 1.0) * 100.0, 4) if gap else None),
                   close_px=float(tp_px),
                   hold_min=round((ts[bar] + 60 - ts[entry_idx]) / 60.0, 1))
        out["quality_ok"] = True
    else:
        out.update(tp_hit=False, tp_epoch=None, tp_gap_through=None, gap_adj_pct=None,
                   gross=out["c120_pct"], close_px=out["last_close"],
                   hold_min=round((ts[last_idx] + 60 - ts[entry_idx]) / 60.0, 1))
        out["quality_ok"] = bool(out["cov"] >= FWD_COV_MIN
                                 and out["tail_min"] <= FWD_TAIL_MAX_SEC / 60.0)
    return out


def _apply_exit(o: dict, r: dict) -> None:
    cost = float(o["cost_pct"])
    cost_e = float(o["cost_pct_engine"])
    o.update(status="closed", tp_hit=bool(r["tp_hit"]), tp_epoch=r["tp_epoch"],
             tp_gap_through=r["tp_gap_through"], gap_adj_pct=r["gap_adj_pct"],
             ex_epoch=(r["tp_epoch"] + 60 if r["tp_hit"] else r["last_ts"] + 60),
             ex_ts=utc_str(r["tp_epoch"] if r["tp_hit"] else r["last_ts"]),
             ex_px=round(r["close_px"], 10),
             ex_kind=("tp_touch" if r["tp_hit"]
                      else ("time_close" if r["tail_min"] <= 1 else "time_close_gap")),
             path_bars=r["path_bars"],
             path_gap_min=(None if r["tp_hit"] else max(r["tail_min"], 0.0)),
             cov120=r["cov"], quality_ok=r["quality_ok"],
             fmax120=r["fmax120"], mae120=r["mae120"], c120_pct=r["c120_pct"],
             hold_min=r["hold_min"], gross_pct=r["gross"],
             net_pct=round(r["gross"] - cost, 4),
             net_pct_engine=round(r["gross"] - cost_e, 4),
             gross_pct_c120=r["c120_pct"], net_pct_c120=round(r["c120_pct"] - cost, 4))


def resolve_exit(o: dict, con, now: int) -> str:
    """+5% 지정 매도(터치=체결) · 미터치 시 120분 종가 · 손절 없음 (엔진 세션 규칙 그대로).

    미래 봉(ts+60 > now)은 절대 쓰지 않는다.
    """
    entry = int(o["entry_epoch"])
    end = entry + EXIT_HORIZON_SEC
    entry_px = float(o["entry_price"])
    if int(now) - 60 < entry:
        return "wait"
    bars = load_bars(con, o["market"], entry, min(end + 900, int(now) - 60))
    if bars is None or len(bars["ts"]) == 0:
        if now - entry > EXIT_STALE_SEC:
            o.update(status="closed", ex_kind="stale_no_path", ex_px=entry_px, ex_epoch=entry,
                     ex_ts=utc_str(entry), gross_pct=0.0, net_pct=round(-float(o["cost_pct"]), 4),
                     net_pct_engine=round(-float(o["cost_pct_engine"]), 4), gross_pct_c120=0.0,
                     net_pct_c120=round(-float(o["cost_pct"]), 4), hold_min=0.0, tp_hit=False,
                     quality_ok=False, cov120=0.0, path_bars=0, path_gap_min=None)
            return "closed"
        return "wait"
    ts = bars["ts"]
    i0 = int(np.searchsorted(ts, entry))
    if i0 >= len(ts) or ts[i0] != entry:
        return "wait"
    r = resolve_path(ts, bars["open"], bars["high"], bars["low"], bars["close"], i0, entry_px, end)
    if r["tp_hit"]:
        _apply_exit(o, r)
        return "closed"
    if now < end:
        return "wait"
    _apply_exit(o, r)
    return "closed"


# ---------------------------------------------------------------- 통계
def _pf(x: np.ndarray):
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0 or pos == 0:
        return None
    return round(pos / neg, 4)


def block_ci(days: np.ndarray, net: np.ndarray, B=2000, seed=113):
    """일(day) 블록 부트스트랩 95% CI — p108/p110 과 같은 정의(벡터화)."""
    ud, inv = np.unique(days, return_inverse=True)
    if len(ud) < 2 or len(net) < 5:
        return None, None
    sums = np.bincount(inv, weights=net)
    cnts = np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = len(ud)
    idx = rng.integers(0, k, (B, k))
    den = cnts[idx].sum(1)
    means = np.where(den > 0, sums[idx].sum(1) / np.maximum(den, 1), np.nan)
    means = means[np.isfinite(means)]
    if len(means) < 100:
        return None, None
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def daily_t_ci(days: np.ndarray, net: np.ndarray):
    ud, inv = np.unique(days, return_inverse=True)
    if len(ud) < 2:
        return None, None
    dm = np.array([net[inv == k].mean() for k in range(len(ud))])
    m, s = float(dm.mean()), float(dm.std(ddof=1))
    df = len(dm) - 1
    try:
        from scipy import stats as st
        tcrit = float(st.t.ppf(0.975, df))
    except Exception:
        tcrit = 1.96 + 2.4 / max(df, 1) + 0.6 / max(df, 1) ** 2
    se = s / math.sqrt(len(dm))
    return round(m - tcrit * se, 4), round(m + tcrit * se, 4)


def episode_stats(rows, hold_s=EXIT_HORIZON_SEC, B=2000, seed=113):
    """에피소드 단위 95% CI — 같은 종목의 **겹치는 보유**를 1건으로 묶는다(엔진 `_episode_stats`)."""
    n = len(rows)
    if n == 0:
        return dict(n=0, mean=None, ci_lo=None, ci_hi=None)
    ts = np.array([int(r["signal_epoch"]) for r in rows], dtype=np.int64)
    sym = sorted({r["market"] for r in rows})
    si = {s: i for i, s in enumerate(sym)}
    sy = np.array([si[r["market"]] for r in rows], dtype=np.int64)
    net = np.array([float(r["net_pct"]) for r in rows], dtype=np.float64)
    day = np.array([int(r["day_i"]) for r in rows], dtype=np.int64)
    order = np.lexsort((ts, sy))
    eid = np.empty(n, dtype=np.int64)
    cur, last_sym, last_end = -1, None, -1
    for i in order:
        if sy[i] != last_sym or ts[i] > last_end:
            cur += 1
            last_sym, last_end = sy[i], ts[i] + hold_s
        elif ts[i] + hold_s > last_end:
            last_end = ts[i] + hold_s
        eid[i] = cur
    nep = cur + 1
    cnts = np.bincount(eid, minlength=nep)
    sums = np.bincount(eid, weights=net, minlength=nep)
    em = sums / np.maximum(cnts, 1)
    first = np.zeros(nep, dtype=np.int64)
    seen = np.zeros(nep, dtype=bool)
    for i in order:
        e = int(eid[i])
        if not seen[e]:
            seen[e] = True
            first[e] = day[i]
    lo, hi = block_ci(first, em, B=B, seed=seed)
    return dict(n=int(nep), mean=round(float(em.mean()), 4),
                ci_lo=(round(lo, 4) if lo is not None else None),
                ci_hi=(round(hi, 4) if hi is not None else None))


def _concurrency(rows):
    evs = []
    for r in rows:
        if r.get("entry_epoch") and r.get("ex_epoch"):
            evs.append((int(r["entry_epoch"]), 1))
            evs.append((int(r["ex_epoch"]), -1))
    if not evs:
        return None
    evs.sort(key=lambda x: (x[0], x[1]))
    cur = mx = 0
    for _, s in evs:
        cur += s
        mx = max(mx, cur)
    return mx


def compute_stats(L: dict) -> dict:
    """전진 성적. **1차 통계 = 품질 통과(quality_ok) 청산** — 엔진이 표본으로 인정하는 조건
    (세션 경로 cov120 ≥ 0.75·지평 10분 이내)과 같은 문이다. 품질 미달은 따로 센다."""
    allrows = L["obs"]
    closed = [r for r in allrows if r.get("status") == "closed" and r.get("net_pct") is not None]
    rows = [r for r in closed if r.get("quality_ok")]
    n_sel = len(allrows)
    n_fill = sum(1 for r in allrows if r.get("entry_epoch"))
    n_nofill = sum(1 for r in allrows if r.get("status") == "no_fill")
    n_open = sum(1 for r in allrows if r.get("status") == "open")
    st = dict(n_selected=n_sel, n_filled=n_fill, n_no_fill=n_nofill, n_open=n_open,
              n_closed=len(closed), n_quality_ok=len(rows),
              n_quality_fail=len(closed) - len(rows),
              no_fill_rate=(round(n_nofill / n_sel, 3) if n_sel else None))
    if not rows:
        st.update(mean_net=None, median_net=None, win=None, pf=None, top3_excl_mean=None,
                  ci_lo=None, ci_hi=None, daily_t_ci_lo=None, daily_t_ci_hi=None,
                  ep=None, n_days=0, days=[], daily={}, worst5=[], best=None, mean_cost=None,
                  measured_share=None, mean_net_engine=None, mean_net_c120=None,
                  mean_net_all=None, tp_hit_rate=None, conc_max=None, mean_hold=None,
                  mean_mae=None, negative_day_run=None, maturity=None)
        return st
    net = np.array([float(r["net_pct"]) for r in rows], dtype=np.float64)
    days = np.array([int(r["day_i"]) for r in rows], dtype=np.int64)
    net_eng = np.array([float(r["net_pct_engine"] if r.get("net_pct_engine") is not None
                             else r["net_pct"]) for r in rows], dtype=np.float64)
    net_c120 = np.array([float(r["net_pct_c120"] if r.get("net_pct_c120") is not None
                              else r["net_pct"]) for r in rows], dtype=np.float64)
    ud = np.unique(days)
    daily = {}
    for d in ud:
        m = days == d
        daily[str(int(d))] = dict(label=day_label(d), n=int(m.sum()),
                                  mean=round(float(net[m].mean()), 4),
                                  win=round(float((net[m] > 0).mean()), 3),
                                  c120=round(float(net_c120[m].mean()), 4))
    order = np.argsort(net)[::-1]
    top3_excl = float(net[order[3:]].mean()) if len(net) > 3 else None
    lo, hi = block_ci(days, net)
    tlo, thi = daily_t_ci(days, net)
    dm = np.array([net[days == d].mean() for d in ud])
    neg_run = 0
    for v in dm[::-1]:
        if v < 0:
            neg_run += 1
        else:
            break
    meas = sum(1 for r in rows if str(r.get("spread_src", "")).startswith("measured"))
    ep = episode_stats(rows)
    st.update(
        mean_net=round(float(net.mean()), 4), median_net=round(float(np.median(net)), 4),
        win=round(float((net > 0).mean()), 4), pf=_pf(net),
        top3_excl_mean=(round(top3_excl, 4) if top3_excl is not None else None),
        ci_lo=(round(lo, 4) if lo is not None else None),
        ci_hi=(round(hi, 4) if hi is not None else None),
        daily_t_ci_lo=tlo, daily_t_ci_hi=thi, ep=ep,
        n_days=int(len(ud)), days=[int(d) for d in ud], daily=daily,
        worst5=[round(float(x), 3) for x in np.sort(net)[:5]],
        best=round(float(net.max()), 3),
        mean_cost=round(float(np.mean([float(r["cost_pct"]) for r in rows])), 4),
        measured_share=round(meas / len(rows), 3),
        mean_net_engine=round(float(net_eng.mean()), 4),
        mean_net_c120=round(float(net_c120.mean()), 4),
        mean_net_all=round(float(np.mean([float(r["net_pct"]) for r in closed])), 4),
        tp_hit_rate=round(float(np.mean([1.0 if r.get("tp_hit") else 0.0 for r in rows])), 3),
        conc_max=_concurrency(rows),
        mean_hold=round(float(np.mean([r.get("hold_min") or 0.0 for r in rows])), 1),
        mean_mae=round(float(np.mean([r.get("mae120") or 0.0 for r in rows])), 2),
        negative_day_run=neg_run,
        maturity=_maturity(L, len(rows), len(ud), lo, hi, tlo, top3_excl,
                           float(net.mean()), neg_run, ep),
    )
    return st


def _maturity(L, n_closed, n_days, ci_lo, ci_hi, t_lo, top3_excl, mean_net, neg_run, ep) -> dict:
    elapsed_days = (now_s() - int(L.get("forward_epoch") or now_s())) / 86400.0
    sample_ready = (n_closed >= 100 or elapsed_days >= 14) and n_days >= 5
    checks = dict(
        sample=bool(sample_ready),
        ci_lo_pos=bool(ci_lo is not None and ci_lo > 0),
        t_lo_pos=bool(t_lo is not None and t_lo > 0),
        top3_pos=bool(top3_excl is not None and top3_excl > 0),
        ep_ci_lo_pos=bool((ep or {}).get("ci_lo") is not None and (ep or {}).get("ci_lo") > 0),
    )
    reject = dict(mean_neg=bool(mean_net < 0),
                  ci_hi_neg=bool(ci_hi is not None and ci_hi < 0),
                  ten_neg_days=bool(neg_run >= 10))
    if not sample_ready:
        state = "미성숙"
    elif any(reject.values()):
        state = "폐기 기준 도달"
    elif all(checks.values()):
        state = "판정 통과"
    else:
        state = "판정 미달"
    return dict(state=state, sample_ready=bool(sample_ready), checks=checks, reject=reject,
                n_closed=n_closed, n_days=n_days, elapsed_days=round(elapsed_days, 2),
                need="청산 100건 또는 14일, 관측일 5일 이상",
                verdict_ready=bool(sample_ready))


# ---------------------------------------------------------------- tick
def tick(state_dir: str, asof=None, max_markets=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    fwd_ep = int(L.get("forward_epoch") or now)
    L["forward_epoch"] = fwd_ep
    res = dict(status="ok", markets=0, cand=0, sel=0, skip_budget=0, skip_cooldown=0,
               skip_slots=0, fill=0, no_fill=0, closed=0, open=0, sec=0.0, scan_sec=0.0)
    con = con_micro = con_hf = None
    try:
        lock = spec_lock()
        res["spec_lock"] = bool(lock.get("ok"))
        if not lock.get("ok"):
            res["status"] = "spec_drift"
            res["note"] = str(lock.get("error") or "conds_json_mismatch")
            res["db_conds"] = lock.get("db_conds")
            L["last_status"] = res
            log_line(state_dir, "%s status=spec_drift %s" % (iso_kst(now), res["note"][:200]))
            save_json(state_path(state_dir), L)
            res["sec"] = round(time.monotonic() - t0, 2)
            return res
        con, con_path, latest, recv = pick_conn()
        try:
            con_micro = ro(MICRO_DB) if os.path.exists(MICRO_DB) else None
        except sqlite3.Error:
            con_micro = None
        try:
            con_hf = ro(HF_DB) if os.path.exists(HF_DB) else None
        except sqlite3.Error:
            con_hf = None
        res["db"] = os.path.basename(con_path)
        res["db_latest_bar_age_min"] = round((now - latest) / 60.0, 1) if latest else None
        if latest and now - latest > TICK_GAP_ALERT_SEC:
            res["stale_bars"] = 1
            res["gap_min"] = round((now - latest) / 60.0, 1)
        markets = markets_of(con)
        if max_markets:
            markets = markets[:int(max_markets)]
        res["markets"] = len(markets)
        ctx = dict(micro=con_micro, hf=con_hf, avail=micro_avail_map(con_micro, now))

        # ---- 1) 신규 신호 스캔
        t_scan = time.monotonic()
        cands = []
        cursor = L.get("cursor") or {}
        day_cache: dict = {}
        for m in markets:
            try:
                row = con.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            except sqlite3.Error:
                continue
            if not row or not row[0]:
                continue
            last_ep = parse_utc(row[0])
            prev = cursor.get(m)
            if prev and last_ep <= int(prev):
                continue
            eval_from = int(prev) if prev else now - SIGNAL_MAX_AGE_SEC - 120
            eval_from = max(eval_from, now - SIGNAL_MAX_AGE_SEC - 120)
            cs, next_cur, note = scan_market(con, m, eval_from, last_ep, now, fwd_ep, day_cache)
            cursor[m] = int(next_cur)
            if note == "short":
                res["short_bars"] = res.get("short_bars", 0) + 1
            cands.extend(cs)
        L["cursor"] = cursor
        res["scan_sec"] = round(time.monotonic() - t_scan, 2)
        res["cand"] = len(cands)

        # ---- 2) 선택(예산·쿨다운·3슬롯) + 행 생성
        acc, sb, sc, ss = apply_selection(L, cands)
        res["sel"], res["skip_budget"], res["skip_cooldown"], res["skip_slots"] = \
            len(acc), sb, sc, ss
        for c in acc:
            L["obs"].append(make_row(c, now, ctx))

        # ---- 3) 체결·청산
        for o in L["obs"]:
            if o.get("status") == "awaiting_fill":
                r = resolve_fill(o, con, now)
                if r == "filled":
                    res["fill"] += 1
                elif r == "no_fill":
                    res["no_fill"] += 1
            if o.get("status") == "open" and resolve_exit(o, con, now) == "closed":
                res["closed"] += 1

        # ---- 4) 통계·성숙도
        L["stats"] = compute_stats(L)
        st = L["stats"]
        res["open"] = st.get("n_open") or 0
        res["total"] = st.get("n_closed") or 0
        res["mean"] = st.get("mean_net")
        res["ci"] = [st.get("ci_lo"), st.get("ci_hi")]
        res["days"] = st.get("n_days")
        L["last_tick_at"] = iso_kst(now)

        pend = os.path.join(state_dir, "verdict_pending.json")
        if (st.get("maturity") or {}).get("verdict_ready") and not os.path.exists(pend):
            save_json(pend, dict(at=iso_kst(now), rule_id=RULE_ID, cand_id=CAND_ID, stats=st,
                                 tier=TIER,
                                 note="전진 표본 성숙 — 판정 검토 필요. 검토 후 이 파일을 지우면 다시 quiet."))
            res["verdict_due"] = True
            L["last_status"] = res
            log_line(state_dir, "%s status=ok mkt=%d cand=%d sel=%d VERDICT_DUE n=%s days=%s"
                     % (iso_kst(now), res["markets"], res["cand"], res["sel"],
                        st.get("n_closed"), st.get("n_days")))
            save_json(state_path(state_dir), L)
            res["sec"] = round(time.monotonic() - t0, 2)
            return res

        _archive(state_dir, L)
        L["last_status"] = res
        save_json(state_path(state_dir), L)
        log_line(state_dir, "%s status=ok mkt=%d cand=%d sel=%d(b%d/c%d/s%d) fill=%d nofill=%d "
                            "closed=%d open=%d tot=%s mean=%s ci=%s days=%s scan=%ss sec=%s%s"
                 % (iso_kst(now), res["markets"], res["cand"], res["sel"], sb, sc, ss,
                    res["fill"], res["no_fill"], res["closed"], res["open"],
                    st.get("n_closed"), st.get("mean_net"), st.get("ci_lo"), st.get("n_days"),
                    res["scan_sec"], round(time.monotonic() - t0, 2),
                    (" stale=%smin" % res.get("gap_min")) if res.get("stale_bars") else ""))
        res["sec"] = round(time.monotonic() - t0, 2)
    except sqlite3.OperationalError as exc:
        res["status"] = "skipped_lock"
        res["note"] = str(exc)[:200]
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, "%s status=skipped_lock %s" % (iso_kst(now), res["note"]))
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    except Exception as exc:
        res["status"] = "error"
        res["error"] = "%s: %s" % (type(exc).__name__, exc)
        res["sec"] = round(time.monotonic() - t0, 2)
        L["last_status"] = res
        log_line(state_dir, "%s status=error %s" % (iso_kst(now), res["error"][:300]))
        try:
            save_json(state_path(state_dir), L)
        except OSError:
            pass
    finally:
        for c in (con, con_micro, con_hf):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass
    return res


def _archive(state_dir: str, L: dict) -> None:
    """180일 지난 종료 행은 state/closed_archive.jsonl 로 옮긴다(상태 파일 경량 유지)."""
    cutoff = now_s() - 180 * 86400
    keep, move = [], []
    for r in L["obs"]:
        if r.get("status") in ("closed", "no_fill") and int(r.get("signal_epoch") or 0) < cutoff:
            move.append(r)
        else:
            keep.append(r)
    if not move:
        return
    with open(os.path.join(state_dir, "closed_archive.jsonl"), "a", encoding="utf-8") as fh:
        for r in move:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    L["obs"] = keep
    ac = L.get("archive_counts") or dict(n=0)
    ac["n"] = int(ac.get("n") or 0) + len(move)
    L["archive_counts"] = ac


# ---------------------------------------------------------------- replay
def replay(from_ep: int, to_ep: int, out_dir: str, max_markets=None, step=300) -> dict:
    """과거 구간을 tick 과 **같은 함수**로 순차 재생한다(검증·백필용, 운영 상태와 분리).

    `step` 초마다 tick 을 돌린 것과 같다 — 신호봉은 bar_ts 로, 판단·진입·청산은 봉 경로로
    확정되므로 tick 주기는 결과를 바꾸지 않는다(검증 항목 D 가 이를 고정한다).
    """
    os.makedirs(out_dir, exist_ok=True)
    L = new_state(from_ep)
    save_json(state_path(out_dir), L)
    t = int(from_ep)
    last = None
    while t <= int(to_ep):
        r = tick(out_dir, asof=t, max_markets=max_markets)
        if r.get("status") not in ("ok",):
            last = r
        t += int(step)
    L = load_state(out_dir, to_ep)
    return dict(status="ok", n_selected=len(L["obs"]),
                n_closed=(L.get("stats") or {}).get("n_closed"),
                mean_net=(L.get("stats") or {}).get("mean_net"),
                last=last)


# ---------------------------------------------------------------- selftest
def _engine_module():
    sys.path.insert(0, os.path.join(WS, "research"))
    import p108_engine as E          # noqa: E402
    return E


def _synth_series(seed=113, days=3, gap_every=37, gap_min=2):
    """합성 1분봉: 연속 구간 + 주기적 결번. 엔진 `_feats_1m` 대조용."""
    rng = np.random.default_rng(seed)
    t0 = 20784 * 86400 - 9 * 3600
    ts = []
    t = t0
    n = days * 1440
    for k in range(n):
        ts.append(t)
        t += 60
        if gap_every and k % gap_every == gap_every - 1:
            t += 60 * gap_min
    ts = np.array(ts, dtype=np.int64)
    c = 100.0 * np.exp(np.cumsum(rng.normal(0, 0.004, len(ts))))
    h = c * (1 + np.abs(rng.normal(0, 0.003, len(ts))))
    lo = c * (1 - np.abs(rng.normal(0, 0.003, len(ts))))
    o = np.concatenate([[c[0]], c[:-1]])
    v = np.full(len(ts), 1.0)
    tv = c * 10.0
    return ts, o, h, lo, c, v, tv


def selftest() -> dict:
    """P113 대표 후보의 **수식·청산·선택·불변성**을 고정한다.

    A 스펙 잠금(P108 DB 와 비트 단위) · B 특징 수식(엔진 `_feats_1m` 대조) · C 실데이터 표본 대조
    · D 미래 봉 교란 불변성 · E 청산 라벨 대조(엔진 x5_gross) · F 선택 규칙(엔진 `_fifo_slots`)
    """
    checks = []

    def add(name, ok, detail):
        checks.append(dict(name=name, ok=bool(ok), detail=detail))

    # ---- A. 스펙 잠금
    lock = spec_lock()
    add("A.스펙잠금", bool(lock.get("ok") and lock.get("cand_id_matches")),
        dict(cand_id=CAND_ID, db_conds=lock.get("db_conds"), my_conds=lock.get("my_conds"),
             recomputed=lock.get("cand_id_recomputed"), status=lock.get("status"),
             error=lock.get("error")))

    # ---- B. 특징 수식 — 엔진 _feats_1m 과 float32 비트 일치
    E = _engine_module()
    ts, o, h, lo, c, v, tv = _synth_series()
    segid = np.concatenate([[0], np.cumsum(np.diff(ts) > GAP_MAX_SEC)])
    s_idx, _ = segment_start_index(ts)
    idx = np.arange(60, len(ts), 7)
    mine60 = ret60_at(ts, c, idx, segid)
    ef, _ = E._feats_1m(ts, o, h, lo, c, v, tv, idx)
    dif60 = 0
    difrfo = 0
    n_cmp = 0
    for k, i in enumerate(idx):
        if not np.isfinite(mine60[k]):
            continue
        n_cmp += 1
        if np.float32(mine60[k]) != np.float32(ef[k, 3]):
            dif60 += 1
        a = anchor_index(ts, s_idx, i)
        rfo = float(np.float32(c[i] / c[a] - 1.0))
        if rfo != np.float32(ef[k, 13]):
            difrfo += 1
    add("B.특징수식(엔진 _feats_1m 대조)", (dif60 == 0 and difrfo == 0 and n_cmp > 500),
        dict(n_compared=n_cmp, ret60_mismatch=dif60, ret_from_open_mismatch=difrfo,
             target="p108_engine._feats_1m f3/f13 (합성 %d봉·결번 포함)" % len(ts)))

    # ---- C. 실데이터 표본 대조 (p108_samples)
    con = ro(P108_DB)
    bars_con, bars_path, _, _ = pick_conn()
    try:
        days = [r[0] for r in con.execute(
            "select distinct day_i from p108_samples order by day_i desc limit 3")]
        rows = con.execute(
            "select symbol,bar_ts,f3,f13 from p108_samples where day_i>=? order by symbol,bar_ts",
            (min(days),)).fetchall()
        by_sym = {}
        for sym, bt, f3, f13 in rows:
            by_sym.setdefault(sym, []).append((int(bt), f3, f13))
        n_s = n_same = n_skip = 0
        n_win_explained = n_unexplained = 0
        mism = []
        for sym, rs in by_sym.items():
            b = load_bars(bars_con, sym, min(r[0] for r in rs) - DAY_LOOKBACK_SEC - 3600,
                          max(r[0] for r in rs))
            if b is None or len(b["ts"]) < 70:
                n_skip += len(rs)
                continue
            ts2, c2 = b["ts"], b["close"]
            seg2 = np.concatenate([[0], np.cumsum(np.diff(ts2) > GAP_MAX_SEC)])
            s2, _ = segment_start_index(ts2)
            for bt, f3, f13 in rs:
                i = int(np.searchsorted(ts2, bt))
                if i >= len(ts2) or ts2[i] != bt or i < 60 or f13 is None:
                    n_skip += 1
                    continue
                n_s += 1
                ok60 = (np.float32(c2[i] / c2[i - 60] - 1.0) == np.float32(f3)
                        if seg2[i] == seg2[i - 60] and ts2[i] - ts2[i - 60] <= LOOK_SPAN_MAX_SEC
                        else (f3 is None))
                a = anchor_index(ts2, s2, i)
                okr = (np.float32(c2[i] / c2[a] - 1.0) == np.float32(f13))
                if ok60 and okr:
                    n_same += 1
                elif ok60 and not okr:
                    # 엔진이 6~240시간 창으로 적재할 때 **배열 첫 봉**을 기준봉으로 삼는 성질을 확인한다.
                    hit = False
                    for h in range(1, 241):
                        k = int(np.searchsorted(ts2, bt - h * 300))
                        if k >= len(ts2):
                            break
                        if np.float32(c2[i] / c2[k] - 1.0) == np.float32(f13):
                            hit = True
                            break
                    if hit:
                        n_win_explained += 1
                    else:
                        n_unexplained += 1
                    if len(mism) < 5:
                        mism.append(dict(symbol=sym, bar_ts=bt, f3=f3, f13=f13,
                                         anchor_off_min=round((ts2[i] - ts2[a]) / 60.0, 1),
                                         ret60_ok=bool(ok60), ret_from_open_ok=bool(okr)))
        rate = (n_same / n_s) if n_s else 0.0
        add("C.실데이터 표본대조", rate >= 0.90,
            dict(compared=n_s, same=n_same, rate=round(rate, 4), skipped=n_skip,
                 mismatch_explained_by_load_window=n_win_explained,
                 mismatch_unexplained=n_unexplained,
                 days=[int(d) for d in days], first_mismatch=mism,
                 target="p108_samples f3/f13 (최근 3일) — 불일치는 엔진이 적재 창의 첫 봉을 "
                        "기준봉으로 삼는 성질로 설명되는지 확인"))
        # ---- E. 청산 라벨 대조 (엔진 x5_gross) — 같은 (symbol, entry_ts) 는 1회만
        gp = con.execute(
            "select symbol,entry_ts,x5_gross from p108_samples where day_i>=? "
            "and x5_gross is not null group by symbol,entry_ts", (min(days),)).fetchall()
        n_e = n_e_same = n_e_skip = 0
        e_mism = []
        need = sorted({(s_, int(e_)) for s_, e_, _g in gp})
        lo_ep = min(e_ for _s, e_ in need) - 3600
        cache = {}
        for sym, entry_ts, g5 in gp:
            if sym not in cache:
                cache[sym] = load_bars(bars_con, sym, lo_ep, max(e_ for _s, e_ in need) + 9000)
            b = cache[sym]
            if b is None:
                n_e_skip += 1
                continue
            i = int(np.searchsorted(b["ts"], int(entry_ts)))
            if i >= len(b["ts"]) or b["ts"][i] != int(entry_ts):
                n_e_skip += 1
                continue
            r = resolve_path(b["ts"], b["open"], b["high"], b["low"], b["close"], i,
                             float(b["open"][i]), int(entry_ts) + EXIT_HORIZON_SEC)
            if not r["quality_ok"]:
                n_e_skip += 1
                continue
            n_e += 1
            if abs(round(r["gross"], 4) - round(float(g5), 4)) < 1e-6:
                n_e_same += 1
            elif len(e_mism) < 5:
                e_mism.append(dict(symbol=sym, entry_ts=int(entry_ts), mine=round(r["gross"], 4),
                                   engine=round(float(g5), 4), tp_hit=r["tp_hit"],
                                   cov=r["cov"], tail_min=r["tail_min"]))
        add("E.청산라벨대조", (n_e > 100 and n_e_same / max(n_e, 1) >= 0.99),
            dict(compared=n_e, same=n_e_same, rate=round(n_e_same / max(n_e, 1), 4),
                 skipped=n_e_skip, first_mismatch=e_mism,
                 target="p108_samples x5_gross (TP5/120분·손절없음·세션 절단 규칙)"))
    finally:
        try:
            con.close()
        except Exception:
            pass
        try:
            bars_con.close()
        except Exception:
            pass

    # ---- D. 미래 봉 교란 불변성 — T 이후 봉만 바꿔도 T 이전 판단은 그대로
    ts, o, h, lo, c, v, tv = _synth_series(seed=7, days=2, gap_every=53, gap_min=2)
    c = c.copy()
    # T 앞쪽에 급등 구간을 심어 신호가 실제로 생기게 한다(조건: 60분 +4.63%, 자정 이후 +3.22%)
    T = int(ts[int(len(ts) * 0.55)])
    day0 = day_start_ep(kst_day(T))
    base_i = int(np.searchsorted(ts, day0 + 6 * 3600))
    for k in range(20, 55):
        if base_i + k < len(c):
            c[base_i + k] = c[base_i] * (1.0 + 0.012 * (k - 19))
    h = np.maximum(h, c) * 1.0005
    lo = np.minimum(lo, c) * 0.9995
    o = np.concatenate([[c[0]], c[:-1]])
    _ = h
    con2 = sqlite3.connect(":memory:")
    con2.execute("create table candles_1m(market text,ts_utc text,open real,high real,low real,"
                 "close real,volume real,trade_price real)")
    con2.execute("create table bar_receipts(market text,bar_ts integer,received_at integer)")
    con2.execute("create table fetch_log(market text)")

    def _load(cc, mult_after):
        cc.execute("delete from candles_1m")
        cc.execute("delete from bar_receipts")
        cc.execute("insert into fetch_log values('KRW-TST')")
        for k in range(len(ts)):
            m = mult_after if ts[k] > T else 1.0
            cc.execute("insert into candles_1m values(?,?,?,?,?,?,?,?)",
                       ("KRW-TST", utc_str(ts[k]), float(o[k]) * m, float(h[k]) * m,
                        float(lo[k]) * m, float(c[k]) * m, float(v[k]), float(tv[k]) * m))
            cc.execute("insert into bar_receipts values(?,?,?)",
                       ("KRW-TST", int(ts[k]), int(ts[k]) + 60 + (3 if k % 5 == 0 else 1)))
        cc.commit()

    def _scan(cc):
        out = []
        t = int(ts[0]) + 120 * 60
        while t <= T + 60 * 60:
            cs, _n, _note = scan_market(cc, "KRW-TST", t - 300, t, t, int(ts[0]))
            for c_ in cs:
                out.append((c_["bar_ep"], c_["feats"]["ret60"], c_["feats"]["ret_from_open"],
                            c_["decision"]))
            t += 300
        return out

    _load(con2, 1.0)
    base = _scan(con2)
    _load(con2, 3.0)
    pert = _scan(con2)
    before = [x for x in base if x[0] <= T]
    before_p = [x for x in pert if x[0] <= T]
    add("D.미래봉교란불변성", before == before_p and len(before) > 0,
        dict(n=len(before), n_after=len(base) - len(before), same=before == before_p,
             T=iso_kst(T), target="T 이후 봉 3배 교란 → T 이전 신호·특징 비트 동일"))
    con2.close()

    # ---- G. 청산 인과성 — 판단 시점(now) 이후 봉을 바꿔도 같은 now 의 결과는 그대로
    ts3, o3, h3, lo3, c3, v3, tv3 = _synth_series(seed=91, days=1, gap_every=0, gap_min=0)
    c3 = c3.copy()
    o3 = np.concatenate([[c3[0]], c3[:-1]])
    h3 = np.maximum(h3, c3) * 1.001
    lo3 = np.minimum(lo3, c3) * 0.999
    con3 = sqlite3.connect(":memory:")
    con3.execute("create table candles_1m(market text,ts_utc text,open real,high real,low real,"
                 "close real,volume real,trade_price real)")

    def _fill(cc, mult_after):
        cc.execute("delete from candles_1m")
        for k in range(len(ts3)):
            m = mult_after if ts3[k] > mult_after else 1.0
            cc.execute("insert into candles_1m values(?,?,?,?,?,?,?,?)",
                       ("KRW-CAU", utc_str(ts3[k]), float(o3[k]) * m, float(h3[k]) * m,
                        float(lo3[k]) * m, float(c3[k]) * m, 1.0, 1.0))
        cc.commit()

    e_i = 100
    mk = dict(market="KRW-CAU", entry_epoch=int(ts3[e_i]), entry_price=float(o3[e_i]),
              cost_pct=0.55, cost_pct_engine=0.60, tp_target=float(o3[e_i]) * 1.05,
              status="open", signal_epoch=int(ts3[e_i]) - 60)
    keys_cmp = ("status", "ex_kind", "gross_pct", "net_pct", "tp_hit", "hold_min", "ex_px")
    # ① 아직 120분 전 — 같은 now 에서 보유 중이어야 하고, 그 now 이후 봉을 3배로 해도 결과 동일
    now1 = int(ts3[e_i]) + 40 * 60
    _fill(con3, 1e18)
    r1 = dict(mk)
    s1 = resolve_exit(r1, con3, now1)
    _fill(con3, now1)
    r1b = dict(mk)
    s1b = resolve_exit(r1b, con3, now1)
    same1 = (s1 == "wait" and s1b == "wait" and all(r1.get(k) == r1b.get(k) for k in keys_cmp))
    # ② 120분 경과 — 청산 결과가 now2 이후 봉 교란에 흔들리지 않아야 한다
    now2 = int(ts3[e_i]) + 121 * 60
    _fill(con3, 1e18)
    r2 = dict(mk)
    s2 = resolve_exit(r2, con3, now2)
    _fill(con3, now2)
    r2b = dict(mk)
    s2b = resolve_exit(r2b, con3, now2)
    same2 = (s2 == "closed" and s2b == "closed"
             and all(r2.get(k) == r2b.get(k) for k in keys_cmp))
    add("G.청산인과성(미래봉 교란)", bool(same1 and same2),
        dict(hold_same=bool(same1), closed_same=bool(same2), hold_status=s1, closed_status=s2,
             closed_row=({k: r2.get(k) for k in keys_cmp}),
             target="판단 시점 이후 봉 3배 교란 → 같은 시점의 청산 필드 비트 동일"))
    con3.close()

    # ---- F. 선택 규칙 (엔진 _fifo_slots 와 동일)
    E = _engine_module()
    rng = np.random.default_rng(11)
    n = 60
    day = np.repeat([20784, 20785], n // 2)
    ts_s = np.array([day_start_ep(int(d)) + 60 * (k * 7 % 600) for k, d in enumerate(day)],
                    dtype=np.int64)
    sym_pool = ["A", "B", "C", "D"]
    sym_i = rng.integers(0, len(sym_pool), n)
    sym = np.array([sym_pool[i] for i in sym_i])
    order = np.lexsort((ts_s, day))
    eng = E._fifo_slots(order, day, ts_s, np.searchsorted(sym_pool, sym))
    mine = []
    opens, last, used, cur = {}, {}, 0, None
    for i in order:
        d = int(day[i])
        if d != cur:
            cur, used, opens, last = d, 0, {}, {}
        if used >= BUDGET_PER_DAY:
            continue
        s = str(sym[i])
        op = [e for e in opens.get(s, []) if e + EXIT_HORIZON_SEC > int(ts_s[i])]
        opens[s] = op
        if len(op) >= SLOTS:
            continue
        if s in last and int(ts_s[i]) - last[s] < COOLDOWN_SEC:
            continue
        last[s] = int(ts_s[i])
        op.append(int(ts_s[i]))
        mine.append(int(i))
        used += 1
    add("F.선택규칙(엔진 _fifo_slots 대조)", list(eng) == mine,
        dict(n_engine=len(eng), n_mine=len(mine),
             target="일 10건 · 30분 쿨다운 · 종목당 동시 3슬롯"))

    out = dict(version=VERSION, checks=checks, pass_=all(c["ok"] for c in checks),
               checked_at=iso_kst(now_s()))
    return out


def write_selftest(state_dir: str) -> dict:
    r = selftest()
    os.makedirs(state_dir, exist_ok=True)
    save_json(os.path.join(state_dir, "selftest_latest.json"), r)
    return r


# ---------------------------------------------------------------- reset
def reset_state(state_dir: str, at: str | None = None) -> dict:
    """등록 전 시험 tick 의 흔적을 지우고 근거를 남긴다(전진 경계 보존)."""
    os.makedirs(state_dir, exist_ok=True)
    keep = None
    p = state_path(state_dir)
    if os.path.exists(p):
        try:
            keep = load_json(p)
        except (OSError, ValueError):
            keep = None
    ev = dict(at=at or iso_kst(now_s()), reason="reset before registration",
              previous=dict(obs=len((keep or {}).get("obs") or []),
                            forward_at=(keep or {}).get("forward_at"),
                            stats=(keep or {}).get("stats")))
    save_json(os.path.join(state_dir, "prereg_evidence_%s.json"
                           % (at or iso_kst(now_s())).replace(":", "").replace(" ", "_")), ev)
    if os.path.exists(p):
        os.remove(p)
    vp = os.path.join(state_dir, "verdict_pending.json")
    if os.path.exists(vp):
        os.remove(vp)
    return dict(status="reset", evidence=ev)


# ---------------------------------------------------------------- summary
def summary(state_dir: str, out_path: str | None = SUMMARY_OUT) -> dict:
    L = load_state(state_dir, now_s())
    st = L.get("stats") or {}
    out = dict(version=VERSION, tier=L.get("tier"), cand_id=L.get("cand_id"),
               forward_at=L.get("forward_at"), last_tick_at=L.get("last_tick_at"),
               counts=dict(selected=st.get("n_selected"), closed=st.get("n_closed"),
                           open=st.get("n_open"), no_fill=st.get("n_no_fill")),
               mean_net=st.get("mean_net"), ci=[st.get("ci_lo"), st.get("ci_hi")],
               ep=st.get("ep"), tp_hit_rate=st.get("tp_hit_rate"),
               maturity=st.get("maturity"), last_status=L.get("last_status"))
    if out_path:
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        save_json(out_path, out)
        out["out"] = out_path
    return out


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser(description="P113 모멘텀(TP5/120m) Shadow — 비거래 관측")
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("tick")
    t.add_argument("--state", default="state")
    t.add_argument("--asof", type=int, default=None)
    t.add_argument("--max-markets", type=int, default=None)
    r = sub.add_parser("replay")
    r.add_argument("--state", default="/tmp/p113_shadow_replay")
    r.add_argument("--from", dest="frm", required=True)
    r.add_argument("--to", dest="to", required=True)
    r.add_argument("--step", type=int, default=300)
    r.add_argument("--max-markets", type=int, default=None)
    s = sub.add_parser("selftest")
    s.add_argument("--state", default="state")
    sub.add_parser("spec")
    z = sub.add_parser("reset")
    z.add_argument("--state", default="state")
    z.add_argument("--at", default=None)
    m = sub.add_parser("summary")
    m.add_argument("--state", default="state")
    m.add_argument("--out", default=SUMMARY_OUT)
    a = ap.parse_args(argv)

    if a.cmd == "tick":
        res = tick(a.state, asof=a.asof, max_markets=a.max_markets)
        st = res.get("status")
        if res.get("verdict_due"):
            print("P113_VERDICT_DUE %s" % json.dumps(
                (load_state(a.state, now_s()).get("stats") or {}).get("maturity") or {},
                ensure_ascii=False))
            return 0
        if st == "ok":
            print(json.dumps(res, ensure_ascii=False))
            return 1
        # skipped_lock(읽기 경합)은 check.sh 가 한 번 재시도하고, 계속되면 2(수리 턴)로 넘긴다.
        print(json.dumps(res, ensure_ascii=False), file=sys.stderr)
        return 2
    if a.cmd == "replay":
        frm = int(datetime.fromisoformat(a.frm).replace(tzinfo=KST).timestamp())
        to = int(datetime.fromisoformat(a.to).replace(tzinfo=KST).timestamp())
        print(json.dumps(replay(frm, to, a.state, a.max_markets, a.step), ensure_ascii=False))
        return 0
    if a.cmd == "selftest":
        r = write_selftest(a.state)
        print(json.dumps(r, ensure_ascii=False, indent=1))
        return 0 if r["pass_"] else 1
    if a.cmd == "spec":
        print(json.dumps(spec_lock(), ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "reset":
        print(json.dumps(reset_state(a.state, a.at), ensure_ascii=False))
        return 0
    if a.cmd == "summary":
        print(json.dumps(summary(a.state, a.out), ensure_ascii=False))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
