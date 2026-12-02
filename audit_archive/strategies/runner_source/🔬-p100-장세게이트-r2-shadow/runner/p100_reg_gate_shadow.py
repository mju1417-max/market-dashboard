#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P100_REG_GATE_R2 Shadow A/B — 장세(regime) 손실차단 게이트 독립 관측.

비거래·관측 전용. 기존 GEN3/ZVOL 전진 원장과 1분봉 DB 를 mode=ro 로만 읽고,
쓰기는 이 액션의 state/ 안에서만 한다. 주문·추천·발송·원장 수정 없음.

규칙(고정)
  R2 (주): KRW-BTC 60분 수익률 >= 0.0%  → 진입 차단
  R1 (보조): 시장 breadth_60m >= 0.40   → 진입 차단
  R4 (공격형): R1 or R2
특징은 '신호 시점 t 직전에 완료된 봉'까지만 사용한다(완전 인과).
  1분봉 ts 는 봉 시작(UTC)이며, ts 인 봉은 ts+60 에 완료된다.
  as_of=T 의 마지막 완료봉 = ts <= T-60 인 봉. 오래된 봉(>2분)은 결측으로 본다.
  breadth = 60분(15분) 수익률 > 0 인 종목 비율, 유효종목 50개 이상일 때만 값.

A/B
  A(기준선) = 원장이 실제로 진입한 전부.  B(R2 적용) = 그중 R2 미차단만.
  차단군 = R2 가 막았을 진입(=원장에는 존재, 우리는 그 손익만 관측).
  → 진입을 새로 시뮬레이션하지 않으므로 기존 운영·원장과 동일 표본의 paired 비교다.

명령
  tick    : 관측 1회차(5분 예약). 상태는 state/ 에만. 판정 표본 성숙 시에만 rc=0(러너 턴).
  seed    : (오프라인 1회) 원장·archive 이력으로 retro 기준선을 만들고 구현 재현성 검증.
  summary : (오프라인) research/evaluation_summaries/..._latest.json 작성.
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import json
import os
import sqlite3
import sys
import time

import numpy as np

WS = "/workspace"
FT_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
UP_DB = os.path.join(UP_STATE, "upbit_1m.replica.db")
UP_DB_FALLBACK = os.path.join(UP_STATE, "upbit_1m.db")
ARCHIVE = os.path.join(FT_STATE, "forward_trades_closed_archive.jsonl")
ARCH_PART = os.path.join(UP_STATE, "archive", "upbit_1m_hist_pre20261121_20261127T160659.db")
SUMMARY_OUT = os.path.join(WS, "research", "evaluation_summaries", "p100_reg_gate_r2_shadow_latest.json")

KST = dt.timezone(dt.timedelta(hours=9))
RULE_ID = "P100_REG_GATE_R2"
VERSION = "p100/1.0.0"
THR_R2 = 0.0          # BTC 60분 수익률(%) >= 0 이면 차단
THR_R1_BREADTH = 0.40  # breadth_60m >= 0.40 이면 차단
MAX_AGE_MIN = 5       # 봉 신선도 허용(분). 수집기가 종목을 순환 조회하므로(1분봉은 유동 상위 ~70종목만)
MIN_VALID = 50        # breadth 유효종목 최소
CHUNK_SPAN_SEC = 6 * 3600
CHUNK_MAX_EPOCHS = 600
LOOKBACK_SEC = 300 * 60
VERIFY_PLAN = dict(min_labelled=200, min_days=5,
                   criteria=["①차단군 평균 < 잔존군 평균 5일 연속",
                             "②일블록 부트스트랩 95% CI 하한 > 0",
                             "③차단율 <= 35%",
                             "④GEN3·ZVOL 양쪽 같은 부호"],
                   note="p100 리포트 6항 승격조건. 충족 전 표기는 '전진검증 중 · 비거래'. 이 액션은 승격하지 않는다.")
TIER = "전진검증 중 · 비거래"


# ------------------------------------------------------------------ 공통
def now_s() -> int:
    return int(time.time())


def iso(ts=None) -> str:
    return dt.datetime.fromtimestamp(ts if ts is not None else now_s(), KST).strftime("%Y-%m-%dT%H:%M:%S")


def utc_str(ep: int) -> str:
    return dt.datetime.fromtimestamp(int(ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def log_state(state_dir: str, line: str) -> None:
    p = os.path.join(state_dir, "tick.log")
    try:
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        if os.path.getsize(p) > 300_000:
            keep = open(p, encoding="utf-8").read().splitlines()[-1500:]
            open(p, "w", encoding="utf-8").write("\n".join(keep) + "\n")
    except OSError:
        pass


def save_json(path: str, d) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def load_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


# ------------------------------------------------------------------ 원장
LEDGERS = ("gen2", "gen3", "zvol")


def read_ledgers() -> dict:
    """세 전진 원장의 모든 행을 id 로 합친다(읽기 전용)."""
    out = {}
    for t in LEDGERS:
        p = os.path.join(FT_STATE, f"forward_trades_{t}.json")
        if not os.path.exists(p):
            continue
        d = load_json(p)
        for key in ("pending", "open", "closed", "expired"):
            for r in d.get(key) or []:
                if not isinstance(r, dict) or not r.get("id"):
                    continue
                r = dict(r)
                r["_list"] = key
                out[r["id"]] = r
    return out


def read_archive_closed(only_ids=None) -> dict:
    out = {}
    if not os.path.exists(ARCHIVE):
        return out
    with open(ARCHIVE, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if only_ids is not None and r.get("id") not in only_ids:
                continue
            r = dict(r)
            r["_list"] = "closed"
            out[r["id"]] = r
    return out


def ledger_pnl(r: dict):
    v = r.get("pnl_pct")
    return float(v) if isinstance(v, (int, float)) else None


def ledger_status(r: dict) -> str:
    st = (r.get("status") or "").lower()
    if st == "closed" or ledger_pnl(r) is not None:
        return "closed"
    if r.get("_list") == "expired" or st in ("no_fill", "expired"):
        return "no_fill"
    if r.get("entry_ts_epoch") or r.get("entry_price"):
        return "open"
    return "pending"


# ------------------------------------------------------------------ 1분봉
def open_dbs(paths=None):
    """읽기 전용 연결 목록(앞이 오래된 아카이브, 뒤가 현재). 모두 mode=ro."""
    cons = []
    for p in (paths or (UP_DB, UP_DB_FALLBACK)):
        if os.path.exists(p):
            try:
                con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=8)
                con.execute("pragma busy_timeout=8000")
                cons.append((con, p))
            except sqlite3.Error:
                continue
    if not cons:
        raise RuntimeError("upbit_1m DB 없음")
    return cons


def markets_of(cons) -> list:
    if not isinstance(cons, (list, tuple)):
        cons = [(cons, "")]
    syms = []
    for con, _ in cons:
        try:
            rows = [r[0] for r in con.execute("select market from fetch_log")]
            if not rows:
                rows = [r[0] for r in con.execute("select distinct market from candles_1m")]
            syms.extend(rows)
        except sqlite3.Error:
            continue
    return sorted(set(syms))


def load_window(cons, markets, lo_ep: int, hi_ep: int) -> dict:
    """종목별 인덱스(PK market,ts_utc) 범위 조회. 풀 스캔 없음.
    여러 DB 는 ts 기준 병합하며 뒤쪽(최신) 소스가 이긴다."""
    if not isinstance(cons, (list, tuple)):
        cons = [(cons, "")]
    lo, hi = utc_str(lo_ep), utc_str(hi_ep)
    out = {}
    for m in markets:
        tss, cls = [], []
        for con, _ in cons:
            rows = con.execute(
                "select ts_utc, close from candles_1m where market=? and ts_utc>=? and ts_utc<=? "
                "order by ts_utc", (m, lo, hi)).fetchall()
            if rows:
                tss.append(np.array([_parse_utc(r[0]) for r in rows], np.int64))
                cls.append(np.array([float(r[1]) for r in rows], np.float64))
        if not tss:
            continue
        if len(tss) == 1:
            out[m] = (tss[0], cls[0])
            continue
        ts = np.concatenate(tss)
        cl = np.concatenate(cls)
        order = np.argsort(ts, kind="stable")
        ts, cl = ts[order], cl[order]
        # 같은 ts 중복 → 마지막(=최신 소스) 값만 남긴다
        _, idx_rev = np.unique(ts[::-1], return_index=True)
        idx = np.sort(len(ts) - 1 - idx_rev)
        out[m] = (ts[idx], cl[idx])
    return out


def _parse_utc(s: str) -> int:
    """'YYYY-MM-DDTHH:MM:SS'(UTC) → epoch. strptime 보다 약 10배 빠른 정수 파싱."""
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def _price_at(ts: np.ndarray, cl: np.ndarray, ep: np.ndarray, max_age: int):
    """각 ep 시점에 '마지막으로 완료된 봉'(ts+60 <= ep)의 종가. 오래된 봉은 NaN."""
    if len(ts) == 0:
        return np.full(len(ep), np.nan)
    pos = np.searchsorted(ts, ep - 60, side="right") - 1   # ts <= ep-60  ⇔ ts+60 <= ep
    ok = pos >= 0
    idx = np.clip(pos, 0, len(ts) - 1)
    px = np.where(ok, cl[idx], np.nan)
    age_min = np.where(ok, (ep - (ts[idx] + 60)) / 60.0, 1e9)
    return np.where(age_min <= max_age, px, np.nan)


def snapshots(bars: dict, epochs: np.ndarray, btc: str = "KRW-BTC") -> dict:
    """epochs 각 시점의 장세 특징(벡터). 정의는 p100_regime_prep.py regime_table 과 동일."""
    n = len(epochs)
    res = {k: np.full(n, np.nan) for k in
           ("btc_ret_15m", "btc_ret_60m", "btc_ret_240m",
            "breadth_15m", "breadth_60m", "breadth_240m", "n_valid_15m", "n_valid_60m",
            "n_valid_240m")}
    rets = {}
    for h in (15, 60, 240):
        R = np.full((len(bars), n), np.nan)
        for i, (m, (ts, cl)) in enumerate(bars.items()):
            cur = _price_at(ts, cl, epochs, MAX_AGE_MIN)
            prev = _price_at(ts, cl, epochs - h * 60, MAX_AGE_MIN)
            with np.errstate(invalid="ignore", divide="ignore"):
                R[i] = np.where((cur > 0) & (prev > 0), (cur / prev - 1.0) * 100.0, np.nan)
        rets[h] = R
        names = list(bars.keys())
        if btc in names:
            res[f"btc_ret_{h}m"] = R[names.index(btc)]
        valid = ~np.isnan(R)
        nv = valid.sum(axis=0)
        up = np.where(valid, R > 0, False).sum(axis=0)
        res[f"breadth_{h}m"] = np.where(nv >= MIN_VALID, up / np.maximum(nv, 1), np.nan)
        res[f"n_valid_{h}m"] = nv
    return res


def compute_feats(cons, markets: list, epochs) -> dict:
    """필요한 epoch 들만 6시간 창으로 나눠 계산(메모리·시간 상한)."""
    ep_all = np.array(sorted({int(e) for e in epochs}), np.int64)
    out = {k: {} for k in ("btc_ret_15m", "btc_ret_60m", "btc_ret_240m",
                           "breadth_15m", "breadth_60m", "breadth_240m",
                           "n_valid_15m", "n_valid_60m", "n_valid_240m")}
    if len(ep_all) == 0:
        return out
    i = 0
    while i < len(ep_all):
        j = i
        while (j + 1 < len(ep_all) and ep_all[j + 1] - ep_all[i] <= CHUNK_SPAN_SEC
               and (j + 1 - i) < CHUNK_MAX_EPOCHS):
            j += 1
        chunk = ep_all[i:j + 1]
        bars = load_window(cons, markets, int(chunk[0]) - LOOKBACK_SEC, int(chunk[-1]) + 60)
        if bars:
            snap = snapshots(bars, chunk)
            for k, v in snap.items():
                for e, x in zip(chunk, v):
                    out[k][int(e)] = None if not np.isfinite(x) else float(x)
        i = j + 1
    return out


def regime_block(feat: dict) -> dict:
    b60 = feat.get("btc_ret_60m")
    br60 = feat.get("breadth_60m")
    r2 = (None if b60 is None else bool(b60 >= THR_R2))
    r1 = (None if br60 is None else bool(br60 >= THR_R1_BREADTH))
    return dict(r2=r2, r1=r1, r4=(None if r2 is None else bool(r2 or bool(r1))),
                feature_state=("ok" if b60 is not None else "missing"),
                breadth_state=("ok" if br60 is not None else "missing"))


# ------------------------------------------------------------------ 관측 행
FEAT_KEYS = ("btc_ret_15m", "btc_ret_60m", "btc_ret_240m", "breadth_15m", "breadth_60m",
             "breadth_240m", "n_valid_15m", "n_valid_60m", "n_valid_240m")


def make_obs(rec: dict, cohort: str, registered_epoch: int, first_seen: int) -> dict:
    """원장 행 → 관측 행. 게이트의 판단 시점 t = 신호 확정 시각(decision).

    t 가 없으면 신호봉 시작(signal_bar), 그것도 없으면 진입 시각으로 대체하고 feat_basis 에 남긴다.
    """
    sig = rec.get("signal_bar_epoch")
    if sig is None and rec.get("signal_bar_ts"):
        sig = _parse_utc(rec["signal_bar_ts"])
    ent = rec.get("entry_ts_epoch")
    ent = int(ent) if isinstance(ent, (int, float)) else None
    dec = rec.get("decision_epoch")
    dec = int(dec) if isinstance(dec, (int, float)) else None
    if dec:
        asof, basis = dec, "decision_at_signal"
    elif sig:
        asof, basis = int(sig), "signal_bar(decision 없음)"
    elif ent:
        asof, basis = ent, "entry_fallback(신호봉 미기록)"
    else:
        asof, basis = None, "none"
    st = ledger_status(rec)
    return dict(
        id=rec["id"], track=rec.get("track"), strategy=rec.get("strategy"),
        symbol=rec.get("symbol"), ledger_label=rec.get("ledger_label"),
        signal_bar_ts=rec.get("signal_bar_ts"), signal_bar_epoch=sig,
        decision_epoch=dec, entry_ts=rec.get("entry_ts"), entry_epoch=ent,
        entry_price=rec.get("entry_price"), recv_lag_sec=rec.get("recv_lag_sec"),
        cohort=cohort,
        capture=("prospective" if (sig or 0) >= registered_epoch else "at_registration"),
        first_seen_at=iso(first_seen),
        feat_asof_epoch=asof,          # 게이트 판단 시점 t
        feat_asof_kst=iso(asof) if asof else None,
        feat_basis=basis,
        regime=None,                   # t 직전 완료봉의 장세 특징 = 게이트 판정 기준
        regime_at_signal=None,         # 신호봉 직전 완료봉(보수적 변형)
        regime_block_r2=None, regime_block_r1=None, regime_block_r4=None,
        regime_block_r2_at_signal=None,
        gate_state=("features_pending" if asof else "no_signal_epoch"),
        status=st, exit_ts=rec.get("exit_ts"), exit_price=rec.get("exit_price"),
        pnl_pct=ledger_pnl(rec), exit_reason=rec.get("exit_reason"),
        roundtrip_cost_pct=rec.get("roundtrip_cost_pct"),
        hold_sec=rec.get("hold_sec"),
        mfe_pct=rec.get("mfe_pct"), mae_pct=rec.get("mae_pct"),
    )


def _feat_at(feats: dict, ep) -> dict:
    if ep is None:
        return {k: None for k in FEAT_KEYS}
    out = {}
    for k in FEAT_KEYS:
        v = feats.get(k, {}).get(int(ep))
        out[k] = None if v is None else round(float(v), 6)
    return out


def apply_avail(cons, obs_list: list) -> int:
    """판단 시각 t 에 '실제로 수신되어 있던' 마지막 KRW-BTC 봉으로 게이트 기준 시점을 맞춘다.

    바 수신 지연은 원장 실측 중위 161초·p90 282초(11-28 실측). 수신 영수증이 없으면
    판단 시각에 완료된 봉(decision_bar)으로 남기고 feat_basis 로 구분한다.
    """
    cache = {}
    fixed = 0
    cons = cons if isinstance(cons, (list, tuple)) else [(cons, "")]
    for o in obs_list:
        dec = o.get("decision_epoch")
        if not dec:
            continue
        dec = int(dec)
        if dec not in cache:
            got = None
            for con, _ in reversed(cons):
                try:
                    row = con.execute(
                        "select bar_ts, received_at from bar_receipts where market='KRW-BTC' "
                        "and bar_ts<=? and received_at<=? order by bar_ts desc limit 1",
                        (dec - 60, dec)).fetchone()
                except sqlite3.Error:
                    row = None
                if row:
                    got = row
                    break
            cache[dec] = got
        row = cache[dec]
        if not row:
            continue
        bar_ts = int(row[0])
        o["feat_asof_epoch"] = bar_ts + 60
        o["feat_asof_kst"] = iso(bar_ts + 60)
        o["feat_bar_ts"] = bar_ts
        o["feat_bar_received_at"] = int(row[1])
        o["feat_lag_sec"] = int(dec) - (bar_ts + 60)
        o["feat_basis"] = "received_bar(판단시각 수신분)"
        fixed += 1
    return fixed


def fill_gate(obs: dict, feats: dict) -> None:
    """판단 시점 특징으로 게이트를 확정하고, 신호봉 기준 변형도 함께 남긴다."""
    ep = obs.get("feat_asof_epoch")
    if ep is None:
        obs["gate_state"] = "no_signal_epoch"
        return
    f = _feat_at(feats, ep)
    obs["regime"] = f
    g = regime_block(f)
    if g["feature_state"] != "ok":
        obs["gate_state"] = "features_pending"
        return
    obs["regime_block_r2"] = g["r2"]
    obs["regime_block_r1"] = g["r1"]
    obs["regime_block_r4"] = g["r4"]
    obs["gate_state"] = "ok"
    obs["breadth_state"] = g["breadth_state"]
    dec = obs.get("decision_epoch")
    if dec and int(dec) != int(ep):
        fd = _feat_at(feats, dec)
        obs["regime_at_decision"] = {"btc_ret_60m": fd["btc_ret_60m"], "breadth_60m": fd["breadth_60m"]}
        obs["regime_block_r2_at_decision"] = regime_block(fd)["r2"]
    else:
        obs["regime_at_decision"] = {"btc_ret_60m": f["btc_ret_60m"], "breadth_60m": f["breadth_60m"]}
        obs["regime_block_r2_at_decision"] = g["r2"]
    sig = obs.get("signal_bar_epoch")
    if sig and int(sig) not in (int(ep), int(dec or 0)):
        fs = _feat_at(feats, sig)
        obs["regime_at_signal"] = {"btc_ret_60m": fs["btc_ret_60m"], "breadth_60m": fs["breadth_60m"]}
        obs["regime_block_r2_at_signal"] = regime_block(fs)["r2"]
    else:
        obs["regime_at_signal"] = obs["regime_at_decision"]
        obs["regime_block_r2_at_signal"] = obs["regime_block_r2_at_decision"]


def sync_settle(obs: dict, rec: dict) -> bool:
    """원장이 알려준 최신 상태로 관측 행을 갱신. 변경이 있으면 True."""
    changed = False
    st = ledger_status(rec)
    pnl = ledger_pnl(rec)
    for k, v in (("status", st), ("entry_ts", rec.get("entry_ts")),
                 ("entry_epoch", rec.get("entry_ts_epoch")),
                 ("entry_price", rec.get("entry_price")),
                 ("exit_ts", rec.get("exit_ts")), ("exit_price", rec.get("exit_price")),
                 ("pnl_pct", pnl), ("exit_reason", rec.get("exit_reason")),
                 ("hold_sec", rec.get("hold_sec")), ("mfe_pct", rec.get("mfe_pct")),
                 ("mae_pct", rec.get("mae_pct")),
                 ("roundtrip_cost_pct", rec.get("roundtrip_cost_pct")),
                 ("ledger_label", rec.get("ledger_label")),
                 ("recv_lag_sec", rec.get("recv_lag_sec"))):
        if obs.get(k) != v:
            obs[k] = v
            changed = True
    return changed


# ------------------------------------------------------------------ 통계
def _pf(x: np.ndarray):
    pos = float(x[x > 0].sum())
    neg = float(-x[x < 0].sum())
    if neg <= 0:
        return (None if pos == 0 else float("inf"))
    return round(pos / neg, 4)


def _mdd(x: np.ndarray):
    if len(x) == 0:
        return None
    c = np.cumsum(x)
    return round(float(c.max() - c.min()) if len(c) else 0.0, 3)


def _max_consec_below(days: list) -> int:
    best = cur = 0
    for d in days:
        cur = cur + 1 if d else 0
        best = max(best, cur)
    return best


def block_stats(rows: list) -> dict:
    rows = sorted(rows, key=lambda r: (r.get("entry_epoch") or 0, r["id"]))
    n = len(rows)
    pnl = np.array([r["pnl_pct"] for r in rows], float)
    if n == 0:
        return dict(n=0, mean_pct=None, win_rate=None, pf=None, sum_pct=None, mdd_pct=None)
    return dict(n=n, mean_pct=round(float(pnl.mean()), 4),
                win_rate=round(float((pnl > 0).mean()) * 100, 2), pf=_pf(pnl),
                sum_pct=round(float(pnl.sum()), 3), mdd_pct=_mdd(pnl))


def decompose(rows: list, flag: str) -> dict:
    """주어진 차단 플래그로 A(전체)·B(잔존)·차단군 을 분해한다."""
    rows = [r for r in rows if r.get(flag) is not None]
    A = rows
    B = [r for r in rows if not r[flag]]
    X = [r for r in rows if r[flag]]
    sa, sb, sx = block_stats(A), block_stats(B), block_stats(X)
    return dict(flag=flag, A=sa, B=sb, blocked=sx,
                block_rate=(round(len(X) / len(A), 4) if A else None),
                delta_pct=(round(sb["mean_pct"] - sa["mean_pct"], 4)
                           if (sa["mean_pct"] is not None and sb["mean_pct"] is not None) else None),
                sum_gain_pct=(round(sb["sum_pct"] - sa["sum_pct"], 3)
                              if (sa["sum_pct"] is not None and sb["sum_pct"] is not None) else None),
                mdd_reduction_pct=(round(sa["mdd_pct"] - sb["mdd_pct"], 3)
                                   if (sa["mdd_pct"] is not None and sb["mdd_pct"] is not None) else None))


def cohort_stats(obs: list, base_epoch: int = 0) -> dict:
    ok = [r for r in obs if r.get("gate_state") == "ok" and r.get("pnl_pct") is not None
          and r.get("status") == "closed" and r.get("regime_block_r2") is not None]
    empty = dict(basis_mix={}, n_closed=0, n_obs=len(obs), n_gate_ok=0, n_blocked=0, block_rate=None,
                 A=block_stats([]), B=block_stats([]), blocked=block_stats([]),
                 delta_pct=None, by_track={}, by_day=[], criteria={}, variants={})
    if not ok:
        return empty
    main = decompose(ok, "regime_block_r2")
    variants = dict(r2=main, r4=decompose(ok, "regime_block_r4"))
    for k, lab in (("regime_block_r2_at_decision", "r2_at_decision"),
                   ("regime_block_r2_at_signal", "r2_at_signal"),
                   ("regime_block_r2_at_entry", "r2_at_entry")):
        if any(r.get(k) is not None for r in ok):
            variants[lab] = decompose(ok, k)
    by_track = {}
    for t in sorted({r.get("track") or "?" for r in ok}):
        sub = [r for r in ok if (r.get("track") or "?") == t]
        d = decompose(sub, "regime_block_r2")
        by_track[t] = dict(A=d["A"], B=d["B"], blocked_n=d["blocked"]["n"],
                           block_rate=d["block_rate"], delta_pct=d["delta_pct"])
    by_day, day_map = [], {}
    for r in ok:
        d = dt.datetime.fromtimestamp(int(r["entry_epoch"]), KST).strftime("%Y-%m-%d")
        day_map.setdefault(d, []).append(r)
    for d in sorted(day_map):
        v = decompose(day_map[d], "regime_block_r2")
        by_day.append(dict(day=d, n=v["A"]["n"], A_mean=v["A"]["mean_pct"],
                           B_mean=v["B"]["mean_pct"], blocked_n=v["blocked"]["n"],
                           blocked_mean=v["blocked"]["mean_pct"], delta_pct=v["delta_pct"]))
    deltas = [x["delta_pct"] for x in by_day if x["delta_pct"] is not None]
    ci = None
    if len(deltas) >= 4:   # ② 일(day) 블록 부트스트랩 — 평균 일별 개선폭의 95% CI
        rng = np.random.default_rng(20261128)
        arr = np.array(deltas, float)
        boot = rng.choice(arr, size=(2000, len(arr)), replace=True).mean(axis=1)
        ci = [round(float(np.percentile(boot, 2.5)), 4), round(float(np.percentile(boot, 97.5)), 4)]
    worse = [bool(x["blocked_mean"] is not None and x["A_mean"] is not None
                  and x["blocked_mean"] < x["A_mean"]) for x in by_day]
    signs = [v["delta_pct"] for v in by_track.values() if v["delta_pct"] is not None]
    block_rate = main["block_rate"]
    criteria = dict(
        crit1_blocked_worse_consec_days=_max_consec_below(worse[-5:]),
        crit1_pass=bool(_max_consec_below(worse) >= 5),
        crit2_delta_day_ci=ci,
        crit2_pass=bool(ci is not None and ci[0] > 0),
        crit3_block_rate=block_rate,
        crit3_pass=bool(block_rate is not None and block_rate <= 0.35),
        crit4_by_track_signs={k: v["delta_pct"] for k, v in by_track.items()},
        crit4_pass=bool(len(signs) >= 2 and all(s > 0 for s in signs)),
    )
    mix = {}
    for r in ok:
        k = str(r.get("feat_basis") or "?").split("(")[0]
        mix[k] = mix.get(k, 0) + 1
    return dict(n_obs=len(obs), n_gate_ok=len(ok), n_closed=main["A"]["n"], basis_mix=mix,
                n_blocked=main["blocked"]["n"], block_rate=block_rate,
                A=main["A"], B=main["B"], blocked=main["blocked"],
                delta_pct=main["delta_pct"], sum_gain_pct=main["sum_gain_pct"],
                mdd_change_pct=main["mdd_reduction_pct"], variants=variants,
                days=len(by_day), by_track=by_track, by_day=by_day, criteria=criteria)


def r4_stats(obs: list) -> dict:
    ok = [r for r in obs if r.get("gate_state") == "ok" and r.get("pnl_pct") is not None
          and r.get("status") == "closed" and r.get("regime_block_r4") is not None]
    if not ok:
        return dict(n_closed=0)
    d = decompose(ok, "regime_block_r4")
    return dict(n_closed=d["A"]["n"], A=d["A"], B=d["B"], blocked=d["blocked"],
                block_rate=d["block_rate"], delta_pct=d["delta_pct"])


def maturity(obs: list, cs: dict) -> dict:
    days = len([d for d in cs.get("by_day", []) if d.get("n", 0) > 0])
    return dict(n_labelled=cs.get("n_closed", 0), days=days,
                min_labelled=VERIFY_PLAN["min_labelled"], min_days=VERIFY_PLAN["min_days"],
                matured=bool(cs.get("n_closed", 0) >= VERIFY_PLAN["min_labelled"] and days >= VERIFY_PLAN["min_days"]))


# ------------------------------------------------------------------ 상태
def state_path(state_dir: str) -> str:
    return os.path.join(state_dir, "p100_reg_gate_r2_shadow.json")


def new_state(reg_epoch: int) -> dict:
    return dict(version=VERSION, rule_id=RULE_ID,
                gate=dict(r2=dict(field="btc_ret_60m", op=">=", thr=THR_R2, unit="%",
                                  action="진입 차단(R2)"),
                          r1=dict(field="breadth_60m", op=">=", thr=THR_R1_BREADTH,
                                  action="진입 차단(R1)"),
                          r4="R1 or R2 (공격형)"),
                params=dict(feat_asof="신호봉 시작 t 직전 완료봉(ts<=t-60)", max_age_min=MAX_AGE_MIN,
                            min_valid=MIN_VALID, up_db=UP_DB,
                            ledgers=[f"forward_trades_{t}.json" for t in LEDGERS],
                            note="원장·DB mode=ro. 진입 재시뮬레이션 없음 — 원장 실제 진입의 paired 분해."),
                verify_plan=VERIFY_PLAN, tier=TIER,
                registered_at=iso(reg_epoch), registered_epoch=int(reg_epoch),
                last_tick_at=None, tick_count=0,
                obs=[], last_status=None, seed=None)


def retro_path(state_dir: str) -> str:
    return os.path.join(state_dir, "retro_seed.json")


def load_state(state_dir: str, reg_epoch: int) -> dict:
    p = state_path(state_dir)
    if os.path.exists(p):
        try:
            return load_json(p)
        except Exception:
            os.replace(p, p + ".corrupt")
    return new_state(reg_epoch)


# ------------------------------------------------------------------ tick
def _arm_stats_fwd(fwd: list) -> dict:
    """P1 역추출 관측 팔 통계(없거나 실패하면 빈 블록)."""
    try:
        import p100_arms as ARMS_MOD
        return ARMS_MOD.stats(fwd)
    except Exception as exc:  # noqa: BLE001
        return dict(error=str(exc)[:120])


def _arm_scan_stats(L: dict) -> dict:
    try:
        import p100_arms as ARMS_MOD
        return ARMS_MOD.scan_stats(L.get("arm_scan"))
    except Exception as exc:  # noqa: BLE001
        return dict(error=str(exc)[:120])


def tick(state_dir: str, asof=None) -> dict:
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    L["tick_count"] = int(L.get("tick_count") or 0) + 1
    res = dict(status="ok", new=0, updated=0, feats_filled=0, feats_pending=0, sec=0.0)

    led = read_ledgers()
    index = {o["id"]: o for o in L["obs"]}

    # 1) 신규 관측 대상
    retro_ids = set(L.get("retro_ids") or [])
    seed_built = int((L.get("seed") or {}).get("built_epoch") or 0)
    fresh = []
    for tid, rec in led.items():
        if tid in index or tid in retro_ids:
            continue
        st = ledger_status(rec)
        if st == "pending" and not (rec.get("signal_bar_epoch") or rec.get("signal_bar_ts")):
            continue
        sig = rec.get("signal_bar_epoch") or rec.get("signal_bar_ts") or 0
        if isinstance(sig, str):
            sig = _parse_utc(sig)
        # seed 이전에 이미 미체결로 끝난 건(no_fill)은 전진 표본이 아니다.
        if st == "no_fill" and seed_built and sig and sig <= seed_built:
            continue
        fresh.append((rec, tid))
    fresh.sort(key=lambda x: x[0].get("signal_bar_epoch") or 0)
    for rec, tid in fresh:
        o = make_obs(rec, "forward", int(L["registered_epoch"]), now)
        L["obs"].append(o)
        index[tid] = o
        res["new"] += 1

    # 2) 특징 계산(게이트 미확정 + 신규)
    need = [o for o in L["obs"] if o.get("gate_state") in ("features_pending", "no_signal_epoch")
            and o.get("feat_asof_epoch")]
    if need:
        try:
            cons = open_dbs()
            try:
                markets = markets_of(cons)
                apply_avail(cons, need)
                eps = [o["feat_asof_epoch"] for o in need]
                eps += [o["decision_epoch"] for o in need if o.get("decision_epoch")]
                eps += [o["signal_bar_epoch"] for o in need if o.get("signal_bar_epoch")]
                feats = compute_feats(cons, markets, eps)
            finally:
                for con, _ in cons:
                    con.close()
            res["db"] = os.path.basename(cons[-1][1])
            for o in need:
                fill_gate(o, feats)
                if o["gate_state"] == "ok":
                    res["feats_filled"] += 1
                else:
                    res["feats_pending"] += 1
        except sqlite3.OperationalError as exc:
            res["status"] = "skipped_lock"
            res["note"] = str(exc)[:160]

    # 2b) P1 역추출 관측 팔(2026-12-02) — 추가 플래그만 기록. 실패해도 R2 경로·통계에는 영향 없음.
    try:
        import p100_arms as ARMS_MOD
        need_arm = [o for o in L["obs"] if o.get("gate_state") == "ok" and o.get("arm_flags") is None]
        if need_arm and (time.monotonic() - t0) < 25:
            cons_a = open_dbs()
            try:
                ra = ARMS_MOD.fill(need_arm, cons_a, max_n=60)
            finally:
                for con, _ in cons_a:
                    con.close()
            res["arms"] = ra
    except Exception as exc:  # noqa: BLE001 — 관측 팔 실패가 기존 tick 을 막지 않는다
        res["arms_status"] = "error:%s" % str(exc)[:120]

    # 2c) P1-B 전조 상태 전진 관측(경보만 기록, 발송·주문 없음) — 실패해도 무시
    try:
        import p100_arms as ARMS_MOD
        scan = L.setdefault("arm_scan", dict(alerts=[], last_at=None))
        if (time.monotonic() - t0) > 30:
            raise RuntimeError("budget_skip_scan")
        cons_s = open_dbs()
        try:
            res["arm_scan"] = ARMS_MOD.scan_step(cons_s, scan, now, max_symbols=250)
        finally:
            for con, _ in cons_s:
                con.close()
    except Exception as exc:  # noqa: BLE001
        res["arm_scan_status"] = "error:%s" % str(exc)[:120]

    # 3) 원장 상태 동기화(체결·청산·no_fill)
    for o in L["obs"]:
        rec = led.get(o["id"])
        if rec is not None:
            if sync_settle(o, rec):
                res["updated"] += 1
        elif o.get("status") == "pending" and now - (o.get("signal_bar_epoch") or now) > 7200:
            # 원장에서 사라진 미체결 신호 — 진입하지 않은 것으로 확정(손익 없음)
            o["status"] = "gone_no_fill"
            res["updated"] += 1

    # 4) 통계(전진 표본만 — retro 는 state/retro_seed.json 에 고정)
    fwd = [o for o in L["obs"] if o.get("cohort") == "forward"]
    cs_f = cohort_stats(fwd)
    L["stats"] = dict(forward=cs_f, r4_forward=r4_stats(fwd),
                      maturity_forward=maturity(fwd, cs_f),
                      obs_total=len(L["obs"]), obs_forward=len(fwd),
                      gate_ok=sum(1 for o in fwd if o.get("gate_state") == "ok"),
                      arms=_arm_stats_fwd(fwd),
                      arm_scan=_arm_scan_stats(L),
                      retro_summary=L.get("retro_summary"))

    res["forward"] = dict(n=cs_f.get("n_closed"), block_rate=cs_f.get("block_rate"),
                          A=cs_f["A"]["mean_pct"], B=cs_f["B"]["mean_pct"],
                          delta=cs_f.get("delta_pct"))
    if L.get("retro_summary"):
        rs = L["retro_summary"]
        res["retro"] = dict(n=rs.get("n_closed"), block_rate=rs.get("block_rate"),
                            delta=rs.get("delta_pct"), built_at=rs.get("built_at"))
    res["sec"] = round(time.monotonic() - t0, 2)
    L["last_tick_at"] = iso(now)
    L["last_status"] = res

    pend = os.path.join(state_dir, "verdict_pending.json")
    done_marker = os.path.join(state_dir, "verdict_notified.json")
    if L["stats"]["maturity_forward"]["matured"] and not os.path.exists(pend) and not os.path.exists(done_marker):
        save_json(pend, dict(at=iso(now), rule_id=RULE_ID,
                             forward=L["stats"]["forward"], r4=r4_stats(fwd),
                             note="전진 표본 성숙 — 판정 검토 필요. 검토 후 이 파일을 지우면 다시 quiet."))
        res["verdict_due"] = True

    save_json(state_path(state_dir), L)
    log_state(state_dir, f"{iso(now)} status={res['status']} new={res['new']} upd={res['updated']} "
                         f"feat_ok={res['feats_filled']} feat_wait={res['feats_pending']} "
                         f"fwd_n={cs_f.get('n_closed')} fwd_blk={cs_f.get('block_rate')} "
                         f"fwd_d={cs_f.get('delta_pct')} sec={res['sec']}")
    return res


# ------------------------------------------------------------------ seed
def seed(state_dir: str, asof=None) -> dict:
    """원장·archive 이력으로 retro 기준선을 만들고 p100 재현성을 검증한다(오프라인 1회)."""
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    now = int(asof) if asof else now_s()
    L = load_state(state_dir, now)
    led = read_ledgers()
    hist = dict(read_archive_closed())
    hist.update({k: v for k, v in led.items() if ledger_status(v) == "closed"})
    closed = [r for r in hist.values() if ledger_status(r) == "closed" and ledger_pnl(r) is not None
              and (r.get("entry_ts_epoch") or 0) > 0]
    closed.sort(key=lambda r: r["entry_ts_epoch"])
    exist = {o["id"] for o in L["obs"]}
    made = []
    for rec in closed:
        if rec["id"] in exist:
            continue
        o = make_obs(rec, "retro", int(L["registered_epoch"]), now)
        made.append(o)
    cons = open_dbs([ARCH_PART, UP_DB, UP_DB_FALLBACK] if os.path.exists(ARCH_PART)
                    else [UP_DB, UP_DB_FALLBACK])
    try:
        markets = markets_of(cons)
        apply_avail(cons, made)
        eps = [o["feat_asof_epoch"] for o in made if o.get("feat_asof_epoch")]
        eps += [o["decision_epoch"] for o in made if o.get("decision_epoch")]
        eps += [o["signal_bar_epoch"] for o in made if o.get("signal_bar_epoch")]
        # p100 CSV 와의 대조용(진입 시점 기준) — entry_epoch
        eps += [o["entry_epoch"] for o in made if o.get("entry_epoch")]
        feats = compute_feats(cons, markets, eps)
        dbp = os.path.basename(cons[-1][1])
    finally:
        for con, _ in cons:
            con.close()
    for o in made:
        fill_gate(o, feats)
        ep = o.get("entry_epoch")
        if ep is not None:
            o["regime_at_entry"] = {k: feats.get(k, {}).get(int(ep)) for k in
                                    ("btc_ret_60m", "breadth_60m", "breadth_15m", "btc_ret_240m",
                                     "n_valid_15m", "n_valid_60m", "n_valid_240m")}
            b = o["regime_at_entry"].get("btc_ret_60m")
            o["regime_block_r2_at_entry"] = (None if b is None else bool(b >= THR_R2))
    ret = made
    cs = cohort_stats(ret)
    # p100 CSV 대조(원 정의: 진입 시점 직전 완료봉 = p100 이 원장에 붙인 값)
    ok = [o for o in ret if o.get("regime_at_entry") and o["regime_at_entry"].get("btc_ret_60m") is not None]
    A = block_stats([o for o in ok if o.get("pnl_pct") is not None])
    B = block_stats([o for o in ok if o.get("pnl_pct") is not None
                     and o.get("regime_block_r2_at_entry") is False])
    X = block_stats([o for o in ok if o.get("pnl_pct") is not None
                     and o.get("regime_block_r2_at_entry") is True])
    seed_info = dict(built_at=iso(now), built_epoch=int(now), rows=len(made),
                     cohort_n=cs.get("n_closed"),
                     max_entry_epoch=int(max([o.get("entry_epoch") or 0 for o in ret] or [0])),
                     db=os.path.basename(dbp),
                     ledger_decode=dict(n=len(ok), A=A, B=B, blocked=X,
                                        block_rate=(round(X["n"] / A["n"], 4) if A["n"] else None),
                                        delta_pct=(round(B["mean_pct"] - A["mean_pct"], 4)
                                                   if (A["mean_pct"] is not None and B["mean_pct"] is not None) else None)),
                     p100_reference=dict(n=1706, A_mean=-0.0344, B_mean=0.1202, blocked_mean=-0.3276,
                                         block_rate=0.3453, B_pf=1.1645, B_win=46.73,
                                         source="research/reports/p100_regime_loss_gate_20261128.md 4.1 / p100_console.txt"),
                     note=("retro 는 p100 분석 구간 재계산이다 — 판정 표본이 아니고 구현 재현성·현재 그림 확인용. "
                           "ledger_decode 는 p100 과 같은 정의(진입 시점 직전 완료봉)로 계산한 값이다."))
    save_json(retro_path(state_dir),
              dict(built_at=iso(now), n=len(ret), stats=cs, r4=r4_stats(ret), seed=seed_info, obs=ret,
                   note="전진 판정과 분리해 고정한 과거 재계산본. tick 은 이 파일을 쓰지 않는다."))
    # 전진 원장만 남기고 retro 요약만 상태에 복사한다(상태 파일을 가볍게 유지).
    L["obs"] = [o for o in L["obs"] if o.get("cohort") != "retro"]
    recv = [o for o in ret if str(o.get("feat_basis") or "").startswith("received_bar")
            and o.get("pnl_pct") is not None and o.get("regime_block_r2") is not None]
    seed_info["received_only"] = dict(
        note="판단 시각에 실제 수신된 봉만 쓴 부분집합(가장 정직한 변형). 나머지는 영수증 이전 구간이라 decision 대체.",
        **decompose(recv, "regime_block_r2"))
    seed_info["retro_ids_n"] = len(ret)
    L["retro_ids"] = [o["id"] for o in ret]
    L["seed"] = seed_info
    L["retro_summary"] = dict(n_closed=cs.get("n_closed"), n_obs=cs.get("n_obs"),
                              block_rate=cs.get("block_rate"), delta_pct=cs.get("delta_pct"),
                              A_mean=cs["A"]["mean_pct"], B_mean=cs["B"]["mean_pct"],
                              days=cs.get("days"), built_at=iso(now),
                              file=os.path.relpath(retro_path(state_dir), WS))
    fwd = [o for o in L["obs"] if o.get("cohort") == "forward"]
    cs_f = cohort_stats(fwd)
    L["stats"] = dict(forward=cs_f, r4_forward=r4_stats(fwd),
                      maturity_forward=maturity(fwd, cs_f),
                      obs_total=len(L["obs"]), obs_forward=len(fwd),
                      gate_ok=sum(1 for o in fwd if o.get("gate_state") == "ok"),
                      retro_summary=L["retro_summary"])
    L["last_tick_at"] = L.get("last_tick_at") or iso(now)
    save_json(state_path(state_dir), L)
    out = dict(status="ok", seeded=len(made), retro=cs, seed_ledger_decode=seed_info["ledger_decode"],
               sec=round(time.monotonic() - t0, 2))
    log_state(state_dir, f"{iso(now)} status=seed rows={len(made)} retro_n={cs.get('n_closed')} "
                         f"delta={cs.get('delta_pct')} sec={out['sec']}")
    return out


# ------------------------------------------------------------------ summary
def summary(state_dir: str, out_path: str = SUMMARY_OUT) -> dict:
    L = load_json(state_path(state_dir))
    fwd = [o for o in L["obs"] if o.get("cohort") == "forward"]
    cs_f = cohort_stats(fwd)
    mat = maturity(fwd, cs_f)
    retro = None
    rp = retro_path(state_dir)
    if os.path.exists(rp):
        R = load_json(rp)
        retro = dict(n=R.get("n"), stats=R.get("stats"), r4=R.get("r4"), seed=R.get("seed"),
                     built_at=R.get("built_at"))
    d = dict(
        rule_id=RULE_ID, version=VERSION, generated_at=iso(),
        tier=("판정 검토 가능" if mat["matured"] else TIER),
        gate=L["gate"], params=L.get("params"), verify_plan=VERIFY_PLAN,
        registered_at=L.get("registered_at"), last_tick_at=L.get("last_tick_at"),
        forward=cs_f, forward_r4=r4_stats(fwd), maturity=mat,
        arms=_arm_stats_fwd(fwd),
        arm_scan=_arm_scan_stats(L),
        retro=retro,
        counts=dict(obs_total=len(L["obs"]), obs_forward=len(fwd),
                    gate_ok=sum(1 for o in fwd if o.get("gate_state") == "ok"),
                    gate_pending=sum(1 for o in fwd if o.get("gate_state") != "ok")),
        state_file=os.path.relpath(state_path(state_dir), WS),
        retro_file=(os.path.relpath(rp, WS) if os.path.exists(rp) else None),
        note=("retro = p100 분석 구간 재계산(판정 표본 아님, 구현 재현성·현재 그림 확인용). "
              "forward = 이 섀도가 직접 관측한 표본이며 판정은 forward 로만 한다. "
              "차단군 손익은 '원장이 실제로 진입한 그 거래'의 실현 손익이다(차단은 기회 상실만 기록). "
              "주 판정 기준(regime)은 판단 시점 t(신호 확정)에 알 수 있었던 마지막 완료봉이며, "
              "r2_at_signal 은 보수적 변형, r2_at_entry 는 p100 정의와의 대조값이다."),
    )
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    save_json(out_path, d)
    return dict(status="ok", out=out_path, forward_n=cs_f.get("n_closed"),
                forward_delta=cs_f.get("delta_pct"), matured=mat["matured"],
                retro_n=(retro or {}).get("n"), retro_delta=((retro or {}).get("stats") or {}).get("delta_pct"))


# ------------------------------------------------------------------ main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "seed", "summary"])
    ap.add_argument("--state", default="state")
    ap.add_argument("--asof", type=int, default=None)
    ap.add_argument("--out", default=SUMMARY_OUT)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "tick":
            out = tick(a.state, asof=a.asof)
            print(json.dumps(out, ensure_ascii=False))
            return 0 if out.get("verdict_due") else 1
        if a.cmd == "seed":
            print(json.dumps(seed(a.state, asof=a.asof), ensure_ascii=False))
            return 0
        print(json.dumps(summary(a.state, a.out), ensure_ascii=False))
        return 0
    except sqlite3.OperationalError as exc:
        msg = f"lock_skip: {exc}"[:200]
        try:
            log_state(a.state, f"{iso()} status=skipped_lock {msg}")
        except OSError:
            pass
        if a.cmd == "tick":
            print(json.dumps(dict(status="skipped_lock", note=msg), ensure_ascii=False))
            return 1
        print(json.dumps(dict(status="error", error=msg), ensure_ascii=False), file=sys.stderr)
        return 2
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"[:400]
        try:
            log_state(a.state, f"{iso()} status=error {err}")
        except OSError:
            pass
        print(json.dumps(dict(status="error", error=err), ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
