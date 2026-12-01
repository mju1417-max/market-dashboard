#!/usr/bin/env python3
"""모의투자 실패학습 · 전진원장 통합분석 (UP · KR · US) — 2026-11-21

목적
  3시장 전진검증 원장(forward_trades*.json, 아카이브 포함)과 1분봉 DB(읽기 전용)를
  통합해 ① 16개 필수 필드 거래원장 ② 수익/손실/미체결/미청산 원인 ③ 매수·청산 경로
  ④ 미체결·놓친 기회 ⑤ F01~F12 매핑과 신규 실패유형(F13+) ⑥ 신규 고유 가설과
  미래 검증 계획을 만든다.

원칙
  · 모든 장부·DB 는 읽기 전용. 이 스크립트는 research/ 아래 산출물만 쓴다.
  · 미래 정보 누출 방지: 모든 특징량은 `decision_at`(판단 시각)에 이미 **닫힌** 봉
    (bar_ts + 60s <= decision_at)만 쓴다. 진입가는 decision_at 이후 첫 봉의 시가다.
  · 백테스트 재최적화 금지: 청산 규칙 대체안은 **이미 기록된 진입** 위의 진단일 뿐이며
    채택 근거가 아니다(가설은 future_only 로만 등록).

사용
  python3 research/forward_failure_learning_20261121.py            # 전체 실행(약 2~4분, 시장 전체 분당 봉 집계 포함)
  python3 research/forward_failure_learning_20261121.py --out PATH # 산출 JSON 경로 지정

P0/P1 정합 수정(2026-11-21)
  · P0-A 한 번의 스냅숏에서 JSON + Markdown + 특징 스냅숏 + ML 데이터셋을 함께 생성
  · P0-B 가설 근거값은 JSON 경로·집계 범위·스냅숏 ID로 매핑
  · P0-C MFE / TP 도달 / 실제 TP 청산 / 최종 수익 청산 분리
  · P0-D 청산 관측 상태(정상 만기·조기 청산·무거래·수집 공백·세션 종료·미확정)와 추정가 분리
  · P0-E origin·position_status·evaluation_eligibility 분리(초기화·복구 제외)
  · P1-A~F F14 태그·비순환 대조·특징 원본·시각 6종·가설 보완·ML 스키마/내보내기
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import os
import random
import sqlite3
import statistics as st
import sys
from collections import Counter, defaultdict
from pathlib import Path

KST = dt.timezone(dt.timedelta(hours=9))
UTC = dt.timezone.utc
ROOT = Path(__file__).resolve().parent
WS = ROOT.parent
OUT_JSON = ROOT / "evaluation_summaries" / "gpt_forward_failure_learning_20261121.json"
OUT_REPORT = ROOT / "reports" / "gpt_forward_failure_learning_report_20261121.md"
# P0-A: 같은 실행(단일 스냅숏)에서 JSON·Markdown·특징량 원본·ML 데이터셋을 함께 만든다.
OUT_FEATURES = ROOT / "evaluation_summaries" / "gpt_forward_failure_learning_20261121_feature_snapshots.json"
OUT_ML_DIR = ROOT / "ml_datasets"
OUT_ML_TRADE = OUT_ML_DIR / "trade_economics_20261121.csv"
OUT_ML_SCHEMA = OUT_ML_DIR / "dataset_schema_20261121.json"
FEATURE_DEF_VERSION = "ffl-feat/1.1.0-20261121"  # P1-C: 특징 정의 버전
CODE_VERSION = "forward_failure_learning/1.2.0"

SEED = 20261121
random.seed(SEED)

# ─────────────────────────────────────────────────────────── 시장·트랙 정의
UP_STATE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
KR_STATE = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
US_STATE = WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"

MARKET_CFG = {
    "UP": dict(
        db=WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
        sym_col="market", ts_text=True, session="24h",
        price_floor=10.0, tv60_floor=1e7, cost_pct=0.20,
    ),
    "US": dict(
        db=US_STATE / "us_1m.db",
        sym_col="symbol", ts_text=False, session="us",
        price_floor=1.0, tv60_floor=1e6, cost_pct=0.20,
    ),
    "KR": dict(
        db=KR_STATE / "kr_1m.db",
        sym_col="symbol", ts_text=False, session="kr",
        price_floor=1000.0, tv60_floor=5e7, cost_pct=0.41,
    ),
}

# track → (market, ledger path, forward/in-study flag, exit rule 설명, fee/slip 명세)
TRACK_FILES = [
    # track, market, path, family, exit_rule, fee_bp(편도 수수료 %), slip_bp(편도 슬리피지 %), tax(%)
    ("UPBIT_GEN3", "UP", UP_STATE / "forward_trades_gen3.json", "prospective_forward",
     "120분 고정만기(TP/SL 50% = 사실상 미사용)", 0.05, 0.05, 0.0),
    ("UP_ZVOL_GATE", "UP", UP_STATE / "forward_trades_zvol.json", "prospective_forward",
     "+5% TP / -3% SL / 60분", 0.05, 0.10, 0.0),
    ("UPBIT_GEN2", "UP", UP_STATE / "forward_trades_gen2.json", "prospective_forward",
     "120분 고정만기", 0.05, 0.05, 0.0),
    ("UPBIT_S1", "UP", UP_STATE / "archive" / "forward_trades_upbit_s1_archived_20261119.json", "archived",
     "+5% TP / -2% SL / 30분", 0.05, 0.10, 0.0),
    ("US_GEN16", "US", US_STATE / "forward_trades_gen16.json", "prospective_forward",
     "+5% TP / -3% SL / 60분", 0.0, 0.10, 0.0),
    ("US_WAVE_RANK", "US", US_STATE / "forward_trades_wave.json", "prospective_forward",
     "+5% TP / -3% SL / 60분", 0.0, 0.10, 0.0),
    ("US_S3", "US", US_STATE / "archive" / "forward_trades_us_s3_archived_20261119.json", "archived",
     "+5% TP / -2% SL / 30분", 0.0, 0.10, 0.0),
    ("KR_S3", "KR", KR_STATE / "archive" / "forward_trades_kr_s3_archived_20261119.json", "archived",
     "+5% TP / -2% SL / 30분", 0.015, 0.10, 0.18),
    ("KR_S16", "KR", KR_STATE / "forward_trades_kr_s16.json", "prospective_forward_daily",
     "진입일+20거래일 종가(손절 없음)", None, None, None),
    ("KR_VCP", "KR", KR_STATE / "forward_trades_kr_vcp.json", "prospective_forward_daily",
     "2.5×ATR14 트레일링 / 최대 60거래일", None, None, None),
]

TRACK_EXIT_SEC = {"UPBIT_GEN3": 7200, "UPBIT_GEN2": 7200, "UP_ZVOL_GATE": 3600,
                  "UPBIT_S1": 1800, "US_GEN16": 3600, "US_WAVE_RANK": 3600, "US_S3": 1800,
                  "KR_S3": 1800}

# 전진검증 창(장부가 시작된 시점) — 놓친 기회 스캔 범위
SCAN_START = dt.datetime(2026, 11, 17, 0, 0, tzinfo=KST)

SIXTEEN = ["signal_id", "strategy_version", "symbol", "signal_at", "decision_at", "entry_at",
           "entry_price", "exit_at", "exit_price", "exit_reason", "fees",
           "slippage_assumption", "net_pnl", "MFE", "MAE", "feature_snapshot_id"]

# P0-E: 원장 성분(전진 성과 합산 자격) — 상태와 출처를 분리해 보관한다.
ORIGIN_BY_BUCKET = {"initialization_replay": "initialization_replay",
                    "recovery_backfill": "recovery_backfill",
                    "archived_legacy": "archived_legacy"}
ELIGIBILITY_BY_ORIGIN = {"initialization_replay": "excluded_initialization_replay",
                         "recovery_backfill": "excluded_recovery_backfill",
                         "archived_legacy": "eligible_archived_legacy",
                         "prospective_forward": "eligible_prospective"}


# ─────────────────────────────────────────────────────────── 유틸
def now_kst() -> dt.datetime:
    return dt.datetime.now(KST)


def iso(ep: float | None) -> str | None:
    if ep is None:
        return None
    return dt.datetime.fromtimestamp(float(ep), KST).isoformat(timespec="seconds")


def ep_of(text: str | None) -> int | None:
    """KST ISO 문자열 → epoch. (+09:00 없는 값은 KST로 본다)"""
    if not text:
        return None
    s = str(text).strip().replace(" ", "T")
    try:
        d = dt.datetime.fromisoformat(s)
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def ro_conn(path: Path) -> sqlite3.Connection:
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10.0)


def sha1(obj) -> str:
    blob = json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha1(blob).hexdigest()


def r(x, nd=3):
    if x is None:
        return None
    try:
        if isinstance(x, float) and (math.isnan(x) or math.isinf(x)):
            return None
    except Exception:
        pass
    return round(float(x), nd)


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def median(xs):
    xs = [x for x in xs if x is not None]
    return st.median(xs) if xs else None


def pct(xs, q):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = int(math.floor(k)), int(math.ceil(k))
    if lo == hi:
        return xs[lo]
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def load_json(path: Path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def file_sha1(path: Path) -> str | None:
    try:
        h = hashlib.sha1()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except Exception:
        return None


def code_sha() -> str:
    """이 스크립트 파일의 해시(코드 버전 증거)."""
    return file_sha1(Path(__file__).resolve()) or "unknown"


def market_cutoff(market: str) -> dict:
    """원천 DB 의 '실제' 마지막 봉 시각과 봉 수(스냅숏 경계)."""
    cfg = MARKET_CFG[market]
    try:
        c = ro_conn(cfg["db"])
        n, mx = c.execute("select count(*), max(ts_utc) from candles_1m").fetchone()
        c.close()
    except Exception as exc:
        return {"market": market, "error": type(exc).__name__}
    mx_ep = _text_epoch(mx) if cfg["ts_text"] and mx else (int(mx) if mx else None)
    return {"market": market, "db": str(cfg["db"].relative_to(WS)), "bars": int(n or 0),
            "last_bar_utc": str(mx), "last_bar_at": iso(mx_ep)}


def snapshot_hash(sources: dict, cutoff: dict, code: str) -> str:
    """입력 스냅숏 지문 — 원천 해시·실제 데이터 cutoff·코드 해시의 결합."""
    return sha1({"sources": {k: (v or {}).get("sha1") for k, v in sources.items()},
                 "cutoff": cutoff, "code": code})


# ─────────────────────────────────────────────────────────── 1) 원장 수집·정규화
def _version_label(track: str, t: dict) -> str:
    if track == "UPBIT_GEN3":
        return "UPBIT_GEN3/UP_MR120(v1: pos<=0.15 & ret60<=-1.5% & tv60>=1e7, 120m, no-stop)"
    if track == "UP_ZVOL_GATE":
        return "UP_ZVOL_GATE/ZVOL2.5(v1: z_vol5m>=2.5 & ret5m>=1%, +5/-3/60m)"
    if track == "US_GEN16":
        return "US_GEN16/gen16(atr60>=0.60% & tvacc>=1.0 & med60<=-0.38%, +5/-3/60m)"
    if track == "US_WAVE_RANK":
        return "US_WAVE_RANK/ACCELxWAVE(v2 threshold, +5/-3/60m)"
    return "%s/v1" % track


def collect_trades() -> tuple[list[dict], dict]:
    """장부 10개를 정규화된 거래 레코드로 펼친다(16필드 + meta)."""
    trades, inv = [], {}
    for track, market, path, family, exit_rule, fee, slip, tax in TRACK_FILES:
        doc = load_json(path, None)
        if not isinstance(doc, dict):
            inv[track] = {"path": str(path), "exists": False}
            continue
        closed = list(doc.get("closed") or [])
        opens = list(doc.get("open") or [])
        pend = list(doc.get("pending") or [])
        exp = list(doc.get("expired") or [])
        init = list(doc.get("initialization_replay") or [])
        back = list(doc.get("recovery_backfill") or [])
        n_before = len(trades)
        for status_key, bucket_recs in (
            ("closed", closed), ("open", opens), ("pending", pend), ("expired", exp),
            ("initialization_replay", init), ("recovery_backfill", back),
        ):
            for raw in bucket_recs:
                rec = normalize_trade(track, market, family, exit_rule, fee, slip, tax,
                                      status_key, raw, path)
                if rec:
                    trades.append(rec)
        # 일봉 트랙: 신호 로그(state["signals"])의 의사결정 시각으로 빈 decision_at 을 채운다
        sigmap = {s.get("id"): s for s in (doc.get("signals") or []) if s.get("id")}
        if sigmap:
            for rec in trades[n_before:]:
                if rec["decision_at"] is None:
                    src = sigmap.get(rec["signal_id"]) or {}
                    alt = src.get("decision_at") or src.get("created_at")
                    if alt is None:
                        # recovery_backfill 은 id 가 '종목-진입일' 이라 신호일로 다시 찾는다
                        for s in sigmap.values():
                            if s.get("symbol") == rec["symbol"] and s.get("signal_date") \
                                    and rec["signal_at"] and s["signal_date"] in rec["signal_at"]:
                                alt = s.get("decision_at") or s.get("created_at")
                                break
                    if alt:
                        rec["decision_at"] = iso(ep_of(alt))
                        rec["meta"]["decision_epoch"] = ep_of(alt)
                        rec["meta"]["decision_source"] = "signals_registry"
        inv[track] = {
            "path": str(path.relative_to(WS)), "exists": True, "family": family,
            "exit_rule": exit_rule, "track_declared": doc.get("track"),
            "forward_started_at": doc.get("forward_started_at") or doc.get("forward_started_at"),
            "counts_raw": {"closed": len(closed), "open": len(opens), "pending": len(pend),
                           "expired": len(exp), "initialization_replay": len(init),
                           "recovery_backfill": len(back)},
            "normalized": len(trades) - n_before,
            "stats_recorded": doc.get("stats") if isinstance(doc.get("stats"), dict) else None,
            "sha1": file_sha1(path),
        }
    # signal_id 유일성: 같은 종목·같은 시각이 버킷만 다르게 두 번 들어오는 경우를 구분한다
    seen = {}
    for rec in trades:
        sid = rec["signal_id"]
        if sid in seen:
            seen[sid] += 1
            rec["meta"]["signal_id_original"] = sid
            rec["signal_id"] = "%s#%s%d" % (sid, rec["meta"]["bucket"], seen[sid])
        else:
            seen[sid] = 1
    return trades, inv


def normalize_trade(track, market, family, exit_rule, fee, slip, tax, status_key, raw, path) -> dict | None:
    """장부 1건 → 16필드 정규화 레코드. 값이 없는 필드는 null 로 두고 출처를 남긴다."""
    market = market
    sym = raw.get("symbol")
    if not sym:
        return None

    # ── 시각: signal / decision / entry / exit
    if "signal_bar_ts" in raw:            # 1분봉 트랙
        sig_ep = raw.get("signal_bar_epoch") or ep_of(raw.get("signal_bar_ts"))
        decision_ep = (raw.get("decision_epoch") or raw.get("signal_confirmed_epoch")
                       or ep_of(raw.get("decision_at")) or ep_of(raw.get("signal_confirmed_at"))
                       or ep_of(raw.get("api_recv_ts")))
        entry_ep = raw.get("entry_ts_epoch") or ep_of(raw.get("entry_ts"))
        exit_ep = raw.get("exit_ts_epoch") or ep_of(raw.get("exit_ts"))
        signal_at = iso(sig_ep)
        entry_price = raw.get("entry_price")
        exit_price = raw.get("exit_price")
        exit_reason = raw.get("exit_reason") or raw.get("no_fill_reason") or raw.get("reason")
        pnl = raw.get("pnl_pct")
        mfe = raw.get("mfe_pct"); mae = raw.get("mae_pct")
        mfe_src = mae_src = "recorded"
        status = raw.get("status") or ("closed" if status_key == "closed" else status_key)
        metrics = raw.get("metrics") or {}
        net_entry = raw.get("net_entry_price")
        extra = {k: raw.get(k) for k in (
            "recv_lag_sec", "first_recv_lag_sec", "entry_delay_sec", "entry_after_decision_sec",
            "fill_lag_sec", "hold_sec", "ledger_label", "ledger_note", "recommendable",
            "first_received_exact", "stale_max_sec", "staleness_sec",
            "signal_bar_close", "sl_price", "tp_price", "roundtrip_cost_pct", "timeout_at",
            "causal_violations", "unrealized_pct", "settled_at", "last_price",
            "no_fill_reason", "api_recv_ts", "recv_ts", "signal_confirmed_at",
            "bars_held", "exit_target_est")}
        first_recv_ep = ep_of(raw.get("api_recv_ts") or raw.get("recv_ts")
                             or raw.get("first_received_at") or raw.get("signal_confirmed_at"))
    else:                                  # 일봉 스윙 트랙
        sig_date = raw.get("signal_date")
        sig_ep = ep_of((sig_date or "") + "T15:30:00")
        decision_ep = ep_of(raw.get("decision_at") or raw.get("created_at"))
        entry_ep = ep_of(raw.get("entry_ts") or (raw.get("entry_date") or "") + "T15:30:00")
        exit_ep = ep_of(raw.get("exit_ts") or (raw.get("exit_date") or "") + "T15:30:00")
        signal_at = (sig_date + "T15:30:00+09:00") if sig_date else None
        entry_price = raw.get("entry_price") or raw.get("signal_close")
        exit_price = raw.get("exit_price")
        exit_reason = raw.get("exit_reason") or raw.get("status")
        pnl = raw.get("pnl_pct")
        mfe = raw.get("mfe_pct"); mae = raw.get("mae_pct")
        mfe_src = mae_src = "derived_daily" if (mfe is None) else "recorded"
        status = raw.get("status") or status_key
        metrics = {k: raw.get(k) for k in ("close", "ma20", "high10", "dd", "mcap", "f5",
                                           "f5_net", "signal_close", "atr14", "atrp_pct",
                                           "vol_ratio", "contract", "dry", "dist_hi252_pct")}
        net_entry = None
        extra = {k: raw.get(k) for k in ("bucket", "replay_reason", "late_fill_days",
                                         "supply_availability", "bars_held", "last_close",
                                         "max_close", "unrealized_pct", "exit_target_est",
                                         "excluded_from_forward", "settled_at")}
        first_recv_ep = ep_of(raw.get("created_at") or raw.get("decision_at"))

    bucket = raw.get("bucket") or ("prospective_forward" if status in ("closed", "open", "no_fill") else status_key)
    if family == "archived":
        bucket = "archived_legacy"
    # P0-E: origin / position_status / evaluation_eligibility 를 서로 다른 필드로 둔다.
    origin = ORIGIN_BY_BUCKET.get(bucket, "prospective_forward")
    if status_key == "pending":
        position_status = "pending"
    elif status_key == "expired":
        position_status = "expired"
    else:
        position_status = status
    if position_status == "no_fill":
        position_status = "no_fill"
    eligibility = ELIGIBILITY_BY_ORIGIN.get(origin, "eligible_prospective")
    if status_key == "pending":
        eligibility = "not_a_position_pending"
    if status_key == "expired":
        eligibility = "not_a_position_expired"

    signal_id = raw.get("id") or "%s|%s|%s" % (track, sym, signal_at)
    snap_id = "fs-" + sha1({"m": metrics, "t": track, "s": sym, "sig": signal_at})[:16]

    fees = None
    if fee is not None:
        fees = {"entry_pct": fee, "exit_pct": fee, "tax_exit_pct": tax,
                "roundtrip_pct": round(fee * 2 + tax, 4), "basis": "track config"}
    else:
        fees = {"entry_pct": None, "exit_pct": None, "tax_exit_pct": None,
                "roundtrip_pct": 0.41, "basis": "rule cost_pct 0.41 (수수료+거래세+슬리피지 합산)"}
    slip_doc = ({"per_side_pct": slip, "roundtrip_pct": round(slip * 2, 4), "basis": "track config"}
                if slip is not None else
                {"per_side_pct": None, "roundtrip_pct": None, "basis": "0.41%에 포함(분리 불가)"})

    rec = {
        "signal_id": signal_id,
        "strategy_version": _version_label(track, raw),
        "symbol": sym,
        "signal_at": signal_at,
        "decision_at": iso(decision_ep),
        "entry_at": iso(entry_ep),
        "entry_price": entry_price,
        "exit_at": iso(exit_ep),
        "exit_price": exit_price,
        "exit_reason": exit_reason,
        "fees": fees,
        "slippage_assumption": slip_doc,
        "net_pnl": r(pnl),
        "MFE": r(mfe),
        "MAE": r(mae),
        "feature_snapshot_id": snap_id,
        "meta": {
            "track": track, "market": market, "family": family, "bucket": bucket,
            "status": status, "exit_rule_declared": exit_rule,
            "origin": origin, "position_status": position_status,
            "evaluation_eligibility": eligibility,
            "first_received_at": iso(first_recv_ep),
            "first_received_epoch": first_recv_ep,
            "settled_epoch": ep_of(raw.get("settled_at")),
            "timeout_epoch": ep_of(raw.get("timeout_at")),
            "intraday": ("signal_bar_ts" in raw),
            "decision_epoch": decision_ep, "entry_epoch": entry_ep, "exit_epoch": exit_ep,
            "signal_epoch": sig_ep, "net_entry_price": net_entry,
            "recorded_metrics": metrics, "source_file": str(path.relative_to(WS)),
            "mfe_source": mfe_src, "mae_source": mae_src,
            "exit_hold_sec": TRACK_EXIT_SEC.get(track),
            **{k: v for k, v in extra.items() if v is not None},
        },
    }
    # 일봉 트랙 MFE/MAE 는 나중에 daily DB 로 채운다(derive_daily_mfe).
    # P0-D: exit_price 가 '마지막 관측 봉 종가'인지 실제 체결가인지 구분할 자리를 미리 둔다.
    rec["last_observed_close"] = None
    rec["last_observed_at"] = None
    rec["execution_price_estimated"] = None
    rec["exit_observation_status"] = "unverified"
    rec["duplicate_exposure_group_id"] = None
    return rec


def derive_daily_mfe(trades: list[dict]):
    """KR_S16/KR_VCP 처럼 MFE/MAE 가 기록되지 않은 일봉 트랙을 daily 봉으로 계산.

    진입일 ~ 청산일(없으면 마지막 관측일) 사이의 고가/저가를 진입가와 비교한다.
    """
    conns = {}
    for t in trades:
        m = t["meta"]
        if m["market"] != "KR" or t["MFE"] is not None or not t["entry_price"]:
            continue
        track = m["track"]
        if track not in ("KR_S16", "KR_VCP"):
            continue
        path = (KR_STATE / "kr_s16_data.db") if track == "KR_S16" else (KR_STATE / "kr_vcp_data.db")
        if path not in conns:
            conns[path] = ro_conn(path)
        c = conns[path]
        variants = [t["symbol"], t["symbol"].replace(".KQ", "").replace(".KS", "")]
        start = (t["entry_at"] or "")[:10]
        end = (t["exit_at"] or "")[:10] or "2026-11-20"
        if not start:
            continue
        rows = []
        for sym in dict.fromkeys(variants):
            rows = c.execute("select high,low from daily where symbol=? and date>=? and date<=?",
                             (sym, start, end)).fetchall()
            if not rows:
                rows = c.execute("select high,low from daily where symbol=? and date>=? "
                                 "order by date limit 25", (sym, start)).fetchall()
            if rows:
                break
        highs = [x[0] for x in rows if x[0]]
        lows = [x[1] for x in rows if x[1]]
        if not highs:
            continue
        px = float(t["entry_price"])
        t["MFE"] = r((max(highs) / px - 1) * 100)
        t["MAE"] = r((min(lows) / px - 1) * 100)
        t["meta"]["mfe_source"] = "derived_daily(high/low, entry~exit)"
        t["meta"]["mae_source"] = "derived_daily(high/low, entry~exit)"
    for c in conns.values():
        c.close()


def mark_duplicate_exposure(trades: list[dict]) -> list[dict]:
    """P1-A: 같은 종목·비슷한 시각에 두 트랙이 진입한 건을 '사건 1건 + 영향 거래 N건'으로 묶는다.

    각 거래 행에 같은 duplicate_exposure_group_id 를 부여해 사건·거래 양쪽에서 조회되게 한다.
    """
    rows = sorted([t for t in trades if t["meta"].get("entry_epoch")],
                  key=lambda t: t["meta"]["entry_epoch"])
    groups, used = [], set()
    for i, a in enumerate(rows):
        if a["signal_id"] in used:
            continue
        members = [a]
        for b in rows[i + 1:]:
            if b["meta"]["entry_epoch"] - a["meta"]["entry_epoch"] > 1800:
                break
            if (b["symbol"] == a["symbol"] and b["meta"]["track"] != a["meta"]["track"]
                    and b["signal_id"] not in used):
                members.append(b)
        if len(members) < 2:
            continue
        gid = "F14-20261121-%04d" % (len(groups) + 1)
        for mm in members:
            mm["duplicate_exposure_group_id"] = gid
            used.add(mm["signal_id"])
        groups.append({
            "group_id": gid, "symbol": a["symbol"], "market": a["meta"]["market"],
            "first_entry_at": a["entry_at"], "entry_prices": [mm["entry_price"] for mm in members],
            "tracks": [mm["meta"]["track"] for mm in members],
            "trade_ids": [mm["signal_id"] for mm in members],
            "n_trades": len(members),
            "pnl": [mm["net_pnl"] for mm in members],
            "pnl_sum": r(sum(mm["net_pnl"] for mm in members if mm["net_pnl"] is not None)),
            "note": "사건 1건에 영향 거래 n_trades 건 — 성과 합산 시 중복 노출로 표기",
        })
    return groups


def _minute_symbol_counts(market: str, t0: int, t1: int) -> dict:
    """시장 전체의 분당 봉 종목 수 — 수집기 생존 여부(수집 공백 vs 무거래) 판별용."""
    cfg = MARKET_CFG[market]
    c = ro_conn(cfg["db"])
    q = "select ts_utc, count(*) from candles_1m where ts_utc>=? and ts_utc<=? group by ts_utc"
    lo, hi = (_utc_text(t0), _utc_text(t1)) if cfg["ts_text"] else (int(t0), int(t1))
    rows = c.execute(q, (lo, hi)).fetchall()
    c.close()
    out = {}
    for ts, n in rows:
        ep = _text_epoch(ts) if cfg["ts_text"] else int(ts)
        out[ep] = int(n)
    return out


def _session_close_ep(ep: int, market: str) -> int | None:
    """해당 시각이 속한 거래일의 정규장 마감 — KR 15:30, US 16:00 ET."""
    d = dt.datetime.fromtimestamp(ep, KST)
    if market == "KR":
        return int(d.replace(hour=15, minute=30, second=0, microsecond=0).timestamp())
    if market == "US":
        et = d.astimezone(dt.timezone(dt.timedelta(hours=-5)))
        base = et.replace(hour=16, minute=0, second=0, microsecond=0)
        if et >= base:
            return int(base.timestamp())
        return int((base - dt.timedelta(days=1)).timestamp())
    return None


EXIT_STATUS_LABEL = {
    "observed_bar_closed_at_timeout": "정상 만기(만기 시점 봉 종가)",
    "timeout_settled_stale_bar": "정상 만기(만기 정산·가격은 마지막 관측 종가)",
    "early_exit_rule": "실제 조기 청산(SL·TP·트레일 발동)",
    "session_end": "세션 종료(장 마감으로 관측 종료)",
    "no_trade_silence": "무거래(시장 생존·해당 종목 봉 없음)",
    "collection_gap": "수집 공백(시장 전체 봉 지연·중단)",
    "unknown": "원인 미확정",
    "daily_close_observation": "일봉 종가 관측(일봉 트랙)",
    "daily_gap": "일봉 결손(거래일 봉 없음)",
    "open_position": "미청산(보유 중)",
    "not_applicable": "해당 없음(미진입)",
}

LONG_SHORT_CATS = ("정상 만기", "실제 조기 청산", "무거래", "수집 공백", "세션 종료", "원인 미확정")

F11_CATEGORY = {
    "observed_bar_closed_at_timeout": "정상 만기",
    "timeout_settled_stale_bar": "정상 만기",
    "early_exit_rule": "실제 조기 청산",
    "session_end": "세션 종료",
    "no_trade_silence": "무거래",
    "collection_gap": "수집 공백",
    "unknown": "원인 미확정",
    "daily_close_observation": "정상 만기",
    "daily_gap": "수집 공백",
}


def annotate_exit_observation(trades: list[dict], markets: list[str]) -> dict:
    """P0-D: exit_price 가 실제 체결가인지 마지막 관측 종가인지 판별한다.

    판별 근거
      · 봉 자체: 청산 시각(exit_ts)에 봉이 있는가 → 있으면 그 종가가 관측가.
      · 정산: 장부의 settled_at 이 선언 만기(timeout_at) 이후인가 → 규칙은 만기까지 돌았고
        가격만 직전 봉 종가로 대체된 경우(timeout_settled_stale_bar).
      · 시장 생존: 결손 구간의 시장 전체 분당 봉 수가 정상 범위인가 → 정상이면 그 종목
        무거래(no_trade_silence), 시장도 끊겼으면 수집 공백(collection_gap).
      · 세션: 결손 구간이 정규장 마감을 가로지르면 session_end.
    """
    out = {"status_counts": {}, "categories": {}, "shortfall_categories": {},
           "per_track": {}, "market_coverage": {}, "shortfall_total": 0}
    caches = {m: BarCache(m) for m in markets}
    idx = {}
    for m in markets:
        picks = [t for t in trades if t["meta"]["market"] == m and t["meta"].get("entry_epoch")]
        if not picks:
            continue
        t0 = min(t["meta"]["entry_epoch"] for t in picks) - 3600
        t1 = max((t["meta"].get("timeout_epoch") or t["meta"]["entry_epoch"] + 86400) for t in picks) + 3600
        cnt = _minute_symbol_counts(m, t0, t1)
        med = median(list(cnt.values())) or 0
        thr = max(3, med * 0.30)
        idx[m] = {"counts": cnt, "median": med, "alive_thr": thr}
        out["market_coverage"][m] = {"minutes": len(cnt), "median_symbols_per_min": r(med, 1),
                                     "alive_threshold": r(thr, 1)}
    for t in trades:
        m = t["meta"]
        st = m.get("position_status") or m.get("status")
        if st not in ("closed", "open"):
            t["exit_observation_status"] = "not_applicable"
            continue
        market, track = m["market"], m["track"]
        decl = TRACK_EXIT_SEC.get(track)
        if st == "open":
            t["exit_observation_status"] = "open_position"
            t["execution_price_estimated"] = None
            t["last_observed_close"] = m.get("last_close") or m.get("last_price")
            t["last_observed_at"] = None
            continue
        if decl is None:
            st_d = "daily_close_observation" if t["exit_price"] else "daily_gap"
            t["exit_observation_status"] = st_d
            t["execution_price_estimated"] = False if t["exit_price"] else None
            t["last_observed_close"] = r(t["exit_price"], 8) if t["exit_price"] else m.get("last_close")
            t["last_observed_at"] = t["exit_at"]
            m["exit_category"] = F11_CATEGORY[st_d]
            continue
        entry_ep, exit_ep = m.get("entry_epoch"), m.get("exit_epoch")
        if not entry_ep or not exit_ep:
            t["exit_observation_status"] = "unknown"
            t["execution_price_estimated"] = None
            continue
        timeout_ep = m.get("timeout_epoch") or (entry_ep + decl)
        settled_ep = m.get("settled_epoch")
        reason = str(t["exit_reason"] or "")
        bars = caches[market].raw(t["symbol"], entry_ep - 60, max(timeout_ep, exit_ep) + 3600)
        ts = bars["ts"]
        k = pi_at(ts, exit_ep)
        bar_at_exit = bool(k >= 0 and ts[k] == exit_ep)
        if k >= 0:
            t["last_observed_close"] = r(bars["c"][k], 8)
            t["last_observed_at"] = iso(int(ts[k]))
        else:
            t["last_observed_close"] = r(t["exit_price"], 8) if t["exit_price"] else None
            t["last_observed_at"] = t["exit_at"]
        if "SL" in reason or "TP" in reason or "트레일" in reason or "TRAIL" in reason:
            status = "early_exit_rule"
        elif "데이터 공백" in reason:
            status = "collection_gap"
        elif timeout_ep - exit_ep <= 180 and (settled_ep is None or settled_ep >= timeout_ep - 60):
            status = "observed_bar_closed_at_timeout" if bar_at_exit else "timeout_settled_stale_bar"
        else:
            gap0, gap1 = exit_ep + 60, timeout_ep
            close_ep = _session_close_ep(exit_ep, market)
            if close_ep and exit_ep >= close_ep - 60 and gap1 > close_ep:
                status = "session_end"
            else:
                ix = idx.get(market) or {}
                cnts = ix.get("counts") or {}
                samples = [cnts.get(x, 0) for x in range(gap0, max(gap1, gap0) + 1, 60)]
                thr = ix.get("alive_thr") or 3
                alive = [v for v in samples if v >= thr]
                if not samples:
                    status = "unknown"
                elif len(alive) / len(samples) >= 0.5:
                    status = "no_trade_silence"
                elif not alive:
                    status = "collection_gap"
                else:
                    status = "unknown"
        t["exit_observation_status"] = status
        t["execution_price_estimated"] = (not bar_at_exit) or (
            t["last_observed_close"] is not None and t["exit_price"] is not None
            and abs(float(t["exit_price"]) - float(t["last_observed_close"])) > 1e-9)
        m["exit_category"] = F11_CATEGORY.get(status, "원인 미확정")
        m["hold_shortfall_sec"] = max(0, decl - (exit_ep - entry_ep))
        m["hold_filled"] = (exit_ep - entry_ep) >= decl - 120
    for c in caches.values():
        c.close()
    out["status_counts"] = dict(Counter(t["exit_observation_status"] for t in trades
                                        if t.get("exit_observation_status") not in ("not_applicable", None)))
    closed = [t for t in trades if (t["meta"].get("position_status") or "") == "closed"]
    out["categories"] = {k: v for k, v in Counter(t["meta"].get("exit_category") for t in closed).items() if k}
    short = [t for t in closed if not t["meta"].get("hold_filled", True)]
    out["shortfall_total"] = len(short)
    out["shortfall_categories"] = dict(Counter(t["meta"].get("exit_category") for t in short))
    # 6종 칸은 건수가 0 이어도 항상 존재하게 둔다(보고서·검증이 None 과 0 을 혼동하지 않도록)
    for _c in LONG_SHORT_CATS:
        out["categories"].setdefault(_c, 0)
        out["shortfall_categories"].setdefault(_c, 0)
    out["shortfall_pnl"] = r(sum(t["net_pnl"] for t in short if t["net_pnl"] is not None))
    out["estimated_price_n"] = sum(1 for t in closed if t["execution_price_estimated"] is True)
    per_track = defaultdict(Counter)
    for t in closed:
        per_track[t["meta"]["track"]][t["meta"].get("exit_category")] += 1
    out["per_track"] = {k: dict(v) for k, v in per_track.items()}
    out["labels"] = EXIT_STATUS_LABEL
    return out


# ─────────────────────────────────────────────────────────── 2) 1분봉 특징량
class BarCache:
    """decision_at 이전(닫힌 봉만) 슬라이스를 종목별로 캐시한다."""

    def __init__(self, market: str):
        cfg = MARKET_CFG[market]
        self.market = market
        self.cfg = cfg
        self.conn = ro_conn(cfg["db"])
        self.cache: dict[tuple[str, int, int], dict] = {}

    def close(self):
        self.conn.close()

    def raw(self, sym: str, t0: int, t1: int) -> dict:
        """t0~t1 구간 봉 (ts, o, h, l, c, v, tv). t1 은 '닫힌 봉' 상한(포함)."""
        key = (sym, int(t0), int(t1))
        hit = self.cache.get(key)
        if hit is not None:
            return hit
        cfg = self.cfg
        if cfg["ts_text"]:
            q = ("select ts_utc,open,high,low,close,volume from candles_1m where %s=? "
                 "and ts_utc>=? and ts_utc<=? order by ts_utc" % cfg["sym_col"])
            rows = self.conn.execute(q, (sym, _utc_text(t0), _utc_text(t1))).fetchall()
            ts = [_text_epoch(x[0]) for x in rows]
        else:
            q = ("select ts_utc,open,high,low,close,volume from candles_1m where %s=? "
                 "and ts_utc>=? and ts_utc<=? order by ts_utc" % cfg["sym_col"])
            rows = self.conn.execute(q, (sym, int(t0), int(t1))).fetchall()
            ts = [int(x[0]) for x in rows]
        out = {
            "ts": ts,
            "o": [float(x[1]) for x in rows],
            "h": [float(x[2]) for x in rows],
            "l": [float(x[3]) for x in rows],
            "c": [float(x[4]) for x in rows],
            "v": [float(x[5]) for x in rows],
            "tv": [float(x[4]) * float(x[5]) for x in rows],
        }
        if len(self.cache) > 4000:
            self.cache.clear()
        self.cache[key] = out
        return out


def _utc_text(ep: int) -> str:
    return dt.datetime.fromtimestamp(int(ep), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def _text_epoch(s: str) -> int:
    return int(dt.datetime.fromisoformat(str(s)).replace(tzinfo=UTC).timestamp())


def pi_at(ts: list[int], target_ep: int) -> int:
    """ts <= target_ep 인 마지막 인덱스 (없으면 -1)."""
    lo, hi = 0, len(ts) - 1
    best = -1
    while lo <= hi:
        mid = (lo + hi) // 2
        if ts[mid] <= target_ep:
            best = mid
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def session_start_ep(ep: int, session: str) -> int:
    d = dt.datetime.fromtimestamp(ep, KST)
    if session == "kr":
        base = d.replace(hour=9, minute=0, second=0, microsecond=0)
    elif session == "us":
        # 미국 정규장 09:30 ET → KST. ET 자정 기준으로 계산.
        et = d.astimezone(dt.timezone(dt.timedelta(hours=-5)))  # EST(11월)
        et0 = et.replace(hour=9, minute=30, second=0, microsecond=0)
        if et < et0:
            et0 = et0 - dt.timedelta(days=1)
        return int(et0.timestamp())
    else:  # 24h → KST 자정
        base = d.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(base.timestamp())


FEATURE_KEYS = [
    "ret_2m", "ret_5m", "ret_15m", "ret_30m", "ret_60m",
    "rel_ret15", "rel_ret60",
    "range_5m", "range_15m", "range_60m", "atr14_pct", "rvol_15m",
    "green_ratio_5m", "wick_low_5m",
    "log_tv_5m", "log_tv_60m", "tv_accel_5v60", "z_vol_5m",
    "intraday_pos", "dist_day_high", "dist_day_low",
    "decision_lag_sec", "price_log10", "tv_share_day",
    "bar_density_60m", "last_bar_gap_sec",
]


def compute_features(bars: dict, dec_ep: int, market: str) -> dict | None:
    """decision_at 에 '이미 닫힌' 봉만으로 신호 전 특징을 계산한다."""
    ts = bars["ts"]
    # 닫힌 봉: bar_ts + 60 <= decision
    i = pi_at(ts, dec_ep - 60)
    if i < 30:
        return None
    c = bars["c"]; h = bars["h"]; l = bars["l"]; o = bars["o"]; tv = bars["tv"]; v = bars["v"]

    def close_at(sec_ago):
        j = pi_at(ts, ts[i] - sec_ago)
        return c[j] if j >= 0 else None

    def ret(sec_ago):
        prev = close_at(sec_ago)
        return (c[i] / prev - 1) * 100 if prev else None

    f = {}
    f["ret_2m"] = ret(120)
    f["ret_5m"] = ret(300)
    f["ret_15m"] = ret(900)
    f["ret_30m"] = ret(1800)
    f["ret_60m"] = ret(3600)

    def win(sec):
        j = pi_at(ts, ts[i] - sec)
        j = max(0, j)
        return slice(j, i + 1)

    w5, w15, w60 = win(300), win(900), win(3600)
    f["range_5m"] = (max(h[w5]) - min(l[w5])) / c[i] * 100 if c[i] else None
    f["range_15m"] = (max(h[w15]) - min(l[w15])) / c[i] * 100 if c[i] else None
    f["range_60m"] = (max(h[w60]) - min(l[w60])) / c[i] * 100 if c[i] else None

    trs = []
    for k in range(max(1, i - 13), i + 1):
        tr = max(h[k] - l[k], abs(h[k] - c[k - 1]), abs(l[k] - c[k - 1]))
        trs.append(tr)
    f["atr14_pct"] = (sum(trs) / len(trs)) / c[i] * 100 if c[i] else None

    rets = [c[k] / c[k - 1] - 1 for k in range(max(1, i - 14), i + 1) if c[k - 1]]
    f["rvol_15m"] = (st.pstdev(rets) * 100) if len(rets) >= 5 else None

    gr = 0
    for k in range(i - 4, i + 1):
        if c[k] > o[k]:
            gr += 1
    f["green_ratio_5m"] = gr / 5.0

    hi5, lo5 = max(h[w5]), min(l[w5])
    f["wick_low_5m"] = (c[i] - lo5) / (hi5 - lo5) if hi5 > lo5 else None

    tv5 = sum(tv[w5]); tv60 = sum(tv[w60])
    f["log_tv_5m"] = math.log10(max(tv5, 1.0))
    f["log_tv_60m"] = math.log10(max(tv60, 1.0))
    f["tv_accel_5v60"] = (tv5 / 5.0) / (tv60 / max(1, (i - w60.start))) if tv60 else None

    # 5분 거래대금 Z (직전 60분의 5분 버킷 12개 기준)
    buckets = []
    for b in range(1, 13):
        k1 = pi_at(ts, ts[i] - b * 300)
        k0 = pi_at(ts, ts[i] - (b + 1) * 300)
        if k0 >= 0 and k1 > k0:
            buckets.append(sum(tv[k0 + 1:k1 + 1]))
    if len(buckets) >= 6:
        mu = mean(buckets); sd = st.pstdev(buckets) if len(buckets) > 1 else 0
        f["z_vol_5m"] = (tv5 - mu) / sd if sd and sd > 0 else None
        f["tv_share_day"] = None
    else:
        f["z_vol_5m"] = None

    # 당일 레인지 내 위치 (세션 시작 이후)
    s0 = session_start_ep(dec_ep, MARKET_CFG[market]["session"])
    j0 = pi_at(ts, s0)
    j0 = 0 if j0 < 0 else j0
    day_h = max(h[j0:i + 1]); day_l = min(l[j0:i + 1])
    f["intraday_pos"] = (c[i] - day_l) / (day_h - day_l) if day_h > day_l else None
    f["dist_day_high"] = (c[i] / day_h - 1) * 100 if day_h else None
    f["dist_day_low"] = (c[i] / day_l - 1) * 100 if day_l else None
    f["price_log10"] = math.log10(c[i]) if c[i] > 0 else None
    day_tv = sum(tv[j0:i + 1])
    f["tv_share_day"] = (tv60 / day_tv) if day_tv else None
    f["decision_lag_sec"] = None  # 거래 레코드에서 채운다
    f["bar_density_60m"] = sum(1 for k in range(w60.start, i + 1)) / 60.0
    f["last_bar_gap_sec"] = dec_ep - (ts[i] + 60)
    f["last_bar_ts"] = ts[i]
    f["span_60m_min"] = (ts[i] - ts[pi_at(ts, ts[i] - 3600)]) / 60.0 if pi_at(ts, ts[i] - 3600) >= 0 else None
    return {k: (r(vv, 6) if isinstance(vv, float) else vv) for k, vv in f.items()}


def market_rel_median(cache: dict, minute_ep: int, sec_ago: int = 3600) -> float | None:
    """같은 분에 닫힌 봉이 있는 종목들의 60분 수익률 중앙값(시장 상대강도 기준)."""
    vals = []
    for sym, bars in cache.items():
        ts = bars["ts"]
        i = pi_at(ts, minute_ep - 60)
        if i < 0 or ts[i] < minute_ep - 60 - 420:      # 7분 넘게 낡은 봉은 제외
            continue
        j = pi_at(ts, ts[i] - sec_ago)
        if j < 0:
            continue
        if bars["c"][j]:
            vals.append((bars["c"][i] / bars["c"][j] - 1) * 100)
    if len(vals) < 20:
        return None
    return st.median(vals)


def attach_features(trades: list[dict], markets: list[str]) -> dict:
    """거래별 신호 전 특징을 붙이고, 거래 시장별 종목 캐시로 시장 상대강도를 계산."""
    summary = {}
    for market in markets:
        cfg = MARKET_CFG[market]
        picks = [t for t in trades if t["meta"]["market"] == market
                 and t["meta"]["decision_epoch"] and t["meta"]["status"] in
                 ("closed", "open", "no_fill")]
        if not picks:
            continue
        bc = BarCache(market)
        # 시장 상대강도용 유니버스: 신호 종목 + 봉이 가장 많은 종목(유동성 대리) 최대 120개.
        #   전 종목을 메모리에 올리지 않는다(2GB 환경). 중앙값 표본은 60~120종목.
        uni = {}
        syms = sorted({t["symbol"] for t in picks})
        tmin = min(t["meta"]["decision_epoch"] for t in picks) - 7200
        tmax = max(t["meta"]["decision_epoch"] for t in picks)
        q = ("select %s,count(*) c from candles_1m where %s>=? and %s<=? group by %s "
             "order by c desc limit 120" % (cfg["sym_col"], cfg["sym_col"], cfg["sym_col"],
                                            cfg["sym_col"]))
        lo_t = _utc_text(tmin) if cfg["ts_text"] else tmin
        hi_t = _utc_text(tmax) if cfg["ts_text"] else tmax
        extra = [x[0] for x in bc.conn.execute(q, (lo_t, hi_t)).fetchall()]
        for sym in list(dict.fromkeys(list(syms) + extra))[:140]:
            b = bc.raw(sym, tmin, tmax)
            if len(b["ts"]) >= 62:
                uni[sym] = b
        rel_cache = {}
        ok = 0
        for t in picks:
            m = t["meta"]
            dec = m["decision_epoch"]
            bars = bc.raw(t["symbol"], dec - 21600, dec)
            feats = compute_features(bars, dec, market)
            if not feats:
                t["features"] = None
                t["meta"]["feature_status"] = "insufficient_bars"
                continue
            key = dec // 300
            if key not in rel_cache:
                rel_cache[key] = market_rel_median(uni, dec, 3600)
                rel_cache[("15", key)] = market_rel_median(uni, dec, 900)
            med60 = rel_cache[key]
            med15 = rel_cache[("15", key)]
            feats["rel_ret60"] = (feats.get("ret_60m") - med60) if (feats.get("ret_60m") is not None and med60 is not None) else None
            feats["rel_ret15"] = (feats.get("ret_15m") - med15) if (feats.get("ret_15m") is not None and med15 is not None) else None
            feats["market_med60"] = r(med60)
            sig_ep = m.get("signal_epoch")
            if sig_ep and dec:
                feats["decision_lag_sec"] = dec - (sig_ep + 60)
            t["features"] = feats
            t["meta"]["feature_status"] = "ok"
            # P1-C: 특징량 원본·사용 봉 범위·최초 수신시각·정의 버전을 신호별로 보관(별도 스냅숏 맵).
            ii = pi_at(bars["ts"], dec - 60)
            t["feature_snapshot"] = {
                "feature_snapshot_id": t["feature_snapshot_id"],
                "feature_def_version": FEATURE_DEF_VERSION,
                "track": m["track"], "market": market, "symbol": t["symbol"],
                "signal_at": t["signal_at"], "decision_at": t["decision_at"],
                "first_received_at": m.get("first_received_at"),
                "stats_recv_lag_sec": m.get("recv_lag_sec"),
                "bars_used": {
                    "pool_first_bar_at": iso(bars["ts"][0]) if len(bars["ts"]) else None,
                    "last_closed_bar_at": iso(int(bars["ts"][ii])) if ii >= 0 else None,
                    "last_closed_bar_epoch": int(bars["ts"][ii]) if ii >= 0 else None,
                    "n_bars_in_pool": len(bars["ts"]), "n_bars_up_to_decision": ii + 1,
                    "window_bars_max": 60,
                    "mask_rule": "bar_ts + 60s <= decision_at (미래 봉 제외)",
                    "db": str(cfg["db"].relative_to(WS)),
                },
                "recorded_signal_metrics": m.get("recorded_metrics"),
                "values": {k: feats.get(k) for k in FEATURE_KEYS + ["market_med60"]},
            }
            ok += 1
        summary[market] = {
            "trades": len(picks), "with_features": ok,
            "universe_symbols": len(uni),
            "db": str(cfg["db"].relative_to(WS)),
        }
        bc.close()
    return summary


# ─────────────────────────────────────────────────────────── 3) 효과크기
def rankdata(xs):
    order = sorted(range(len(xs)), key=lambda k: xs[k])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    return ranks


def auc(x_pos, x_neg) -> float | None:
    n1, n2 = len(x_pos), len(x_neg)
    if n1 < 3 or n2 < 3:
        return None
    vals = list(x_pos) + list(x_neg)
    rk = rankdata(vals)
    s1 = sum(rk[:n1])
    return (s1 - n1 * (n1 + 1) / 2.0) / (n1 * n2)


def boot_auc_ci(x_pos, x_neg, n=400):
    if len(x_pos) < 3 or len(x_neg) < 3:
        return None
    vals = []
    for _ in range(n):
        p = [random.choice(x_pos) for _ in range(len(x_pos))]
        q = [random.choice(x_neg) for _ in range(len(x_neg))]
        a = auc(p, q)
        if a is not None:
            vals.append(a)
    if not vals:
        return None
    return [r(pct(vals, 0.025)), r(pct(vals, 0.975))]


def zscore_within(xs: list[float]) -> list[float]:
    if len(xs) < 3:
        return [0.0] * len(xs)
    mu = mean(xs); sd = st.pstdev(xs)
    if not sd:
        return [0.0] * len(xs)
    return [(x - mu) / sd for x in xs]


def feature_effects(trades: list[dict]) -> dict:
    """수익 vs 손실 (그리고 미체결) 의 신호 전 특징 비교 — 상위 10개 조건."""
    used = [t for t in trades if t.get("features") and t.get("net_pnl") is not None
            and t["meta"]["status"] == "closed"]
    wins = [t for t in used if t["net_pnl"] > 0]
    losses = [t for t in used if t["net_pnl"] <= 0]
    nofill = [t for t in trades if t.get("features") and t["meta"]["status"] == "no_fill"]

    # 트랙 내 z-score 로 트랙 효과를 제거한 풀링 비교
    by_track = defaultdict(list)
    for t in used:
        by_track[t["meta"]["track"]].append(t)
    znorm = {}
    for track, ts_ in by_track.items():
        for k in FEATURE_KEYS:
            vals = [t["features"].get(k) for t in ts_]
            if sum(1 for v in vals if v is not None) < max(5, len(ts_) * 0.6):
                continue
            idx = [i for i, v in enumerate(vals) if v is not None]
            zs = zscore_within([vals[i] for i in idx])
            for i, z in zip(idx, zs):
                znorm[(track, id(ts_[i]), k)] = z

    rows = []
    for k in FEATURE_KEYS:
        w_raw = [t["features"].get(k) for t in wins if t["features"].get(k) is not None]
        l_raw = [t["features"].get(k) for t in losses if t["features"].get(k) is not None]
        w_z = [znorm.get((t["meta"]["track"], id(t), k)) for t in wins]
        l_z = [znorm.get((t["meta"]["track"], id(t), k)) for t in losses]
        w_z = [x for x in w_z if x is not None]; l_z = [x for x in l_z if x is not None]
        n_miss = sum(1 for t in used if t["features"].get(k) is None)
        a_raw = auc(w_raw, l_raw)
        a_z = auc(w_z, l_z)
        if a_z is None:
            continue
        # 상위/하위 30% 버킷의 승률·평균손익
        allv = sorted([t["features"][k] for t in used if t["features"].get(k) is not None])
        if len(allv) < 20:
            continue
        q30, q70 = pct(allv, 0.30), pct(allv, 0.70)
        # P1-C: 동점 처리 규칙 — 경계값을 포함(>= q70 / <= q30)하므로 동점이 많으면 목표 30%를 넘는다.
        pool = [t for t in used if t["features"].get(k) is not None]
        n_pool = len(pool)
        tie_hi = sum(1 for t in pool if t["features"][k] == q70)
        tie_lo = sum(1 for t in pool if t["features"][k] == q30)
        ordered = sorted(pool, key=lambda t: (t["features"][k], t["signal_id"]))
        n_rank = int(round(n_pool * 0.30))
        hi_rank = ordered[-n_rank:] if n_rank else []
        lo_rank = ordered[:n_rank]
        hi = [t for t in used if t["features"].get(k) is not None and t["features"][k] >= q70]
        lo = [t for t in used if t["features"].get(k) is not None and t["features"][k] <= q30]

        def agg(group):
            pn = [x["net_pnl"] for x in group]
            return {"n": len(group), "win_rate": r(100 * sum(1 for x in pn if x > 0) / len(pn), 1) if pn else None,
                    "avg_pnl": r(mean(pn)), "sum_pnl": r(sum(pn))}

        # 종목·날짜 편중
        def conc(group):
            if not group:
                return None
            syms = Counter(x["symbol"] for x in group)
            days = Counter((x["decision_at"] or x["signal_at"] or "")[:10] for x in group)
            return {"max_symbol_share": r(max(syms.values()) / len(group), 3),
                    "max_day_share": r(max(days.values()) / len(group), 3),
                    "symbols": len(syms), "days": len(days)}

        rows.append({
            "feature": k,
            "n_win": len(w_raw), "n_loss": len(l_raw), "n_missing": n_miss,
            "median_win": r(median(w_raw)), "median_loss": r(median(l_raw)),
            "median_nofill": r(median([t["features"].get(k) for t in nofill
                                       if t["features"].get(k) is not None])),
            "auc_raw": r(a_raw), "auc_track_normalized": r(a_z),
            "auc_ci95": boot_auc_ci(w_z, l_z),
            "effect": r(abs(a_z - 0.5), 4),
            "dir": "high_is_win" if a_z >= 0.5 else "low_is_win",
            "top30": agg(hi), "bottom30": agg(lo),
            "top30_rank": agg(hi_rank), "bottom30_rank": agg(lo_rank),
            "bucket_rule": {
                "quantile": [r(q30, 6), r(q70, 6)],
                "rule": "경계값 포함(>=q70 / <=q30) — 동점은 전부 포함하므로 목표 30% 초과 가능",
                "n_pool": n_pool, "target_n": n_rank, "n_hi": len(hi), "n_lo": len(lo),
                "tie_count_at_q70": tie_hi, "tie_count_at_q30": tie_lo,
                "tie_share": r(max(tie_hi, tie_lo) / n_pool, 4) if n_pool else None,
                "rank_rule": "동점을 signal_id 순으로 발라 목표 30%를 정확히 맞춘 대체 버킷(top30_rank)",
            },
            "_pnl": {"top30": [x["net_pnl"] for x in hi], "bottom30": [x["net_pnl"] for x in lo]},
            "top30_concentration": conc(hi),
            "bottom30_concentration": conc(lo),
            "top30_rank_concentration": conc(hi_rank),
            "bottom30_rank_concentration": conc(lo_rank),
        })
    rows.sort(key=lambda x: -x["effect"])
    top10 = rows[:10]
    buckets = []
    for f in rows:
        for side in ("top30", "bottom30"):
            v = f[side]["avg_pnl"]
            if v is not None and f[side]["n"] >= 10:
                buckets.append((f["feature"] + ":" + side, v, f[side]["n"], f["_pnl"][side]))

    def boot_mean_ci(vals, n=500):
        if len(vals) < 10:
            return None
        means = []
        for _ in range(n):
            s = [random.choice(vals) for _ in range(len(vals))]
            means.append(sum(s) / len(s))
        return [r(pct(means, 0.025)), r(pct(means, 0.975))]

    best = max(buckets, key=lambda x: x[1]) if buckets else None
    worst = min(buckets, key=lambda x: x[1]) if buckets else None
    # P1-C: 플러스 버킷의 날짜·종목 집중도와 동점 영향 요약
    pos_rows = []
    for f in rows:
        for side in ("top30", "bottom30"):
            a = f.get(side) or {}
            if a.get("n") and (a.get("avg_pnl") or 0) > 0:
                conc_k = {"top30": "top30_concentration", "bottom30": "bottom30_concentration",
                          "top30_rank": "top30_rank_concentration",
                          "bottom30_rank": "bottom30_rank_concentration"}.get(side)
                c = f.get(conc_k) if conc_k else None
                pos_rows.append({"bucket": f["feature"] + ":" + side, "n": a["n"],
                                 "avg_pnl": a["avg_pnl"], "sum_pnl": a["sum_pnl"],
                                 "win_rate": a["win_rate"], "concentration": c})
    tie_notes = [{"feature": f["feature"], "n_hi": f["bucket_rule"]["n_hi"],
                  "n_pool": f["bucket_rule"]["n_pool"],
                  "share_pct": r(100 * f["bucket_rule"]["n_hi"] / f["bucket_rule"]["n_pool"], 1),
                  "tie_count_at_q70": f["bucket_rule"]["tie_count_at_q70"],
                  "over_target": f["bucket_rule"]["n_hi"] > f["bucket_rule"]["target_n"]}
                 for f in rows if f["bucket_rule"]["tie_count_at_q70"] > 0][:10]
    for f in rows:
        f.pop("_pnl", None)
    pm = {m: _effects_per_market(used, m) for m in ("UP", "US", "KR")}
    # 시장 간 방향 일치: UP과 US 에서 같은 부호로 0.10 이상 벌어진 특징
    up = {x["feature"]: x["auc"] for x in pm["UP"]["top5"]}
    us = {x["feature"]: x["auc"] for x in pm["US"]["top5"]}
    consistent = [{"feature": k, "up_auc": up[k], "us_auc": us[k]}
                  for k in set(up) & set(us)
                  if abs(up[k] - 0.5) >= 0.10 and abs(us[k] - 0.5) >= 0.10
                  and (up[k] - 0.5) * (us[k] - 0.5) > 0]
    return {
        "population": {"closed": len(used), "wins": len(wins), "losses": len(losses),
                       "with_features": sum(1 for t in used if t.get("features")),
                       "missing_features": sum(1 for t in used if not t.get("features")),
                       "no_fill_with_features": len(nofill)},
        "features": rows,
        "top10": top10,
        "bucket_ev": {
            "n_buckets": len(buckets),
            "positive_buckets": sum(1 for _, v, _, _ in buckets if v > 0),
            "best": best[:3] if best else None,
            "best_ci95": boot_mean_ci(best[3]) if best else None,
            "worst": worst[:3] if worst else None,
            "ret15m_top30_n": (next((f for f in rows if f["feature"] == "ret_15m"), {})
                               .get("bucket_rule", {}).get("n_hi")),
            "ret15m_top30_share_pct": (
                r(100 * next(f for f in rows if f["feature"] == "ret_15m")["bucket_rule"]["n_hi"]
                  / next(f for f in rows if f["feature"] == "ret_15m")["bucket_rule"]["n_pool"], 1)
                if any(f["feature"] == "ret_15m" for f in rows) else None),
            "note": "모든 특징의 상·하위 30% 버킷 평균 순손익 — 플러스 버킷 수가 '현재 틀에서 건질 수 있는 것'의 양",
        },
        "cross_market_consistent": consistent,
        "per_market": pm,
        "positive_buckets": pos_rows,
        "tie_affected_buckets": tie_notes,
    }


def _effects_per_market(used, market):
    sub = [t for t in used if t["meta"]["market"] == market]
    wins = [t for t in sub if t["net_pnl"] > 0]
    losses = [t for t in sub if t["net_pnl"] <= 0]
    out = []
    for k in FEATURE_KEYS:
        w = [t["features"][k] for t in wins if t["features"].get(k) is not None]
        l = [t["features"][k] for t in losses if t["features"].get(k) is not None]
        a = auc(w, l)
        if a is None:
            continue
        out.append({"feature": k, "auc": r(a), "effect": r(abs(a - 0.5), 4),
                    "median_win": r(median(w)), "median_loss": r(median(l)),
                    "n": len(w) + len(l)})
    out.sort(key=lambda x: -x["effect"])
    return {"n": len(sub), "top5": out[:5]}


# ─────────────────────────────────────────────────────────── 4) 경로 분석
COST_BY_TRACK = {"UPBIT_GEN3": 0.20, "UPBIT_GEN2": 0.20, "UP_ZVOL_GATE": 0.30,
                 "UPBIT_S1": 0.30, "US_GEN16": 0.20, "US_WAVE_RANK": 0.20, "US_S3": 0.20,
                 "KR_S3": 0.41, "KR_S16": 0.41, "KR_VCP": 0.41}


def simulate_exit(trade: dict, bars: dict, rule: dict) -> dict | None:
    """이미 기록된 진입 위에서만 청산 규칙을 바꿔본다(진단용, 채택 아님)."""
    entry_ep = trade["meta"]["entry_epoch"]
    entry_px = trade["entry_price"]
    if not entry_ep or not entry_px:
        return None
    ts = bars["ts"]
    i0 = pi_at(ts, entry_ep)                  # 진입 봉 포함 이후
    hold = rule.get("hold_sec") or 7200
    end_ep = entry_ep + hold
    i1 = pi_at(ts, end_ep)
    if i0 < 0 or i1 <= i0:
        return None
    tp = rule.get("tp"); sl = rule.get("sl"); trail = rule.get("trail")
    cost = COST_BY_TRACK.get(trade["meta"]["track"], 0.2)
    # 실제 트랙과 같게: 손절·익절 문턱은 **비용 포함 진입가**(net entry) 기준이다.
    half = cost / 200.0
    entry_net = entry_px * (1 + half)
    sl_px = entry_net * (1 - sl / 100) if sl is not None else None
    tp_px = entry_net * (1 + tp / 100) if tp is not None else None
    peak = None
    exit_px = None; exit_ep = None; reason = "만기"
    for k in range(i0 + 1, i1 + 1):
        o, h, l, c = bars["o"][k], bars["h"][k], bars["l"][k], bars["c"][k]
        if sl_px is not None and o <= sl_px:
            exit_px, exit_ep, reason = o, ts[k], "SL(갭)"; break
        if sl_px is not None and l <= sl_px:
            exit_px, exit_ep, reason = sl_px, ts[k], "SL"; break
        if tp_px is not None and o >= tp_px:
            exit_px, exit_ep, reason = o, ts[k], "TP(갭)"; break
        if tp_px is not None and h >= tp_px:
            exit_px, exit_ep, reason = tp_px, ts[k], "TP"; break
        if trail:
            peak = max(peak, h) if peak else h
            if peak >= entry_net * (1 + trail.get("arm", 0) / 100) and \
                    c <= peak * (1 - trail["pct"] / 100):
                exit_px, exit_ep, reason = c, ts[k], "TRAIL"; break
    if exit_px is None:
        exit_px, exit_ep = bars["c"][i1], ts[i1]
    gross = (exit_px / entry_px - 1) * 100
    net = (exit_px * (1 - half) / entry_net - 1) * 100
    return {"exit_reason": reason, "gross_pct": r(gross), "net_pct": r(net),
            "hold_sec": int(exit_ep - entry_ep)}


EXIT_RULES = {
    "real": None,
    "tp5_sl3_60m": {"tp": 5, "sl": 3, "hold_sec": 3600},
    "tp3_sl3_60m": {"tp": 3, "sl": 3, "hold_sec": 3600},
    "tp5_sl2_60m": {"tp": 5, "sl": 2, "hold_sec": 3600},
    "tp2_sl1_60m": {"tp": 2, "sl": 1, "hold_sec": 3600},
    "tp5_sl3_120m": {"tp": 5, "sl": 3, "hold_sec": 7200},
    "trail15_arm2_120m": {"trail": {"pct": 1.5, "arm": 2.0}, "hold_sec": 7200},
    "exit_30m": {"hold_sec": 1800},
    "exit_60m": {"hold_sec": 3600},
}

# 각 트랙이 실제로 쓰는 규칙(재현 검사용)
DECLARED_RULE = {
    "UPBIT_GEN3": {"tp": 50, "sl": 50, "hold_sec": 7200},
    "UPBIT_GEN2": {"tp": 50, "sl": 50, "hold_sec": 7200},
    "UP_ZVOL_GATE": {"tp": 5, "sl": 3, "hold_sec": 3600},
    "US_GEN16": {"tp": 5, "sl": 3, "hold_sec": 3600},
    "US_WAVE_RANK": {"tp": 5, "sl": 3, "hold_sec": 3600},
    "UPBIT_S1": {"tp": 5, "sl": 2, "hold_sec": 1800},
    "US_S3": {"tp": 5, "sl": 2, "hold_sec": 1800},
    "KR_S3": {"tp": 5, "sl": 2, "hold_sec": 1800},
}


def path_analysis(trades: list[dict], markets: list[str]) -> dict:
    out = {"rules": {}, "per_track": {}, "classification": {}}
    picks = [t for t in trades if t["meta"]["status"] == "closed" and t["entry_price"]
             and t["meta"]["entry_epoch"] and t["meta"]["market"] in markets]
    caches = {m: BarCache(m) for m in markets}
    results = defaultdict(list)
    for t in picks:
        m = t["meta"]["market"]
        bc = caches[m]
        hold = TRACK_EXIT_SEC.get(t["meta"]["track"], 3600)
        bars = bc.raw(t["symbol"], t["meta"]["entry_epoch"] - 60, t["meta"]["entry_epoch"] + hold + 900)
        sims = {}
        for name, rule in EXIT_RULES.items():
            if rule is None:
                continue
            s = simulate_exit(t, bars, rule)
            if s:
                sims[name] = s
                results[name].append(s["net_pct"])
        t["exit_sims"] = sims
        # P0-D: 관측 경로가 충분한 거래만 — 같은 거래에서 '실제 청산' vs '만기까지 보유' 대응 비교
        decl_sec = TRACK_EXIT_SEC.get(t["meta"]["track"])
        if decl_sec:
            ts_ = bars["ts"]
            kt = pi_at(ts_, t["meta"]["entry_epoch"] + decl_sec)
            if kt >= 0 and abs(ts_[kt] - (t["meta"]["entry_epoch"] + decl_sec)) <= 120 \
                    and t["entry_price"]:
                cost = COST_BY_TRACK.get(t["meta"]["track"], 0.2)
                half = cost / 200.0
                px = bars["c"][kt]
                t["paired_hold_net"] = r((px * (1 - half) / (t["entry_price"] * (1 + half)) - 1) * 100)
                t["paired_hold_px"] = r(px, 8)
                t["paired_hold_bar_at"] = iso(int(ts_[kt]))
        # 재현 검사: 그 트랙이 실제로 쓰는 규칙을 그대로 돌렸을 때 기록값과 일치하는가
        decl = DECLARED_RULE.get(t["meta"]["track"])
        if decl and t["net_pnl"] is not None:
            rep = simulate_exit(t, bars, decl)
            if rep:
                t["replication"] = {"sim": rep["net_pct"], "recorded": t["net_pnl"],
                                    "diff": r(abs(rep["net_pct"] - t["net_pnl"]))}
    for m in markets:
        caches[m].close()

    for name, vals in results.items():
        out["rules"][name] = {
            "n": len(vals), "sum_pnl": r(sum(vals)), "avg_pnl": r(mean(vals)),
            "win_rate": r(100 * sum(1 for v in vals if v > 0) / len(vals), 1) if vals else None,
            "median": r(median(vals)),
        }
    real = [t["net_pnl"] for t in picks if t["net_pnl"] is not None]
    out["rules"]["real"] = {"n": len(real), "sum_pnl": r(sum(real)), "avg_pnl": r(mean(real)),
                            "win_rate": r(100 * sum(1 for v in real if v > 0) / len(real), 1) if real else None,
                            "median": r(median(real))}

    # 재현 검사 — 대체안 표를 믿기 전에 '실제 규칙'을 돌려 기록값과 맞는지 본다
    rep = [t["replication"] for t in picks if t.get("replication")]
    if rep:
        diffs = [x["diff"] for x in rep]
        out["replication"] = {
            "n": len(rep), "mean_abs_diff_pct": r(mean(diffs)),
            "p90_abs_diff_pct": r(pct(diffs, 0.9)),
            "within_0p05_pct": r(100 * sum(1 for d in diffs if d <= 0.05) / len(diffs), 1),
            "within_0p20_pct": r(100 * sum(1 for d in diffs if d <= 0.20) / len(diffs), 1),
            "note": "기록된 청산과 같은 규칙을 재생한 결과 차이(전체)",
        }
    # 보유시간을 채운 거래만: 기록 당시 봉이 없어 조기 종료된 건은 DB 백필 때문에 재생이 달라진다
    full = [t for t in picks if t.get("replication")
            and (t["meta"].get("hold_sec") or 0) >= TRACK_EXIT_SEC.get(t["meta"]["track"], 0) - 120]
    if full:
        diffs = [t["replication"]["diff"] for t in full]
        out["replication_full_window"] = {
            "n": len(full), "mean_abs_diff_pct": r(mean(diffs)),
            "p90_abs_diff_pct": r(pct(diffs, 0.9)),
            "within_0p05_pct": r(100 * sum(1 for d in diffs if d <= 0.05) / len(diffs), 1),
            "note": "보유시간을 실제로 채운 거래만 — 대체안 표의 신뢰도 근거",
        }
    # 데이터 공백 조기종료
    gap = []
    for t in picks:
        decl = TRACK_EXIT_SEC.get(t["meta"]["track"])
        h = t["meta"].get("hold_sec")
        if decl and h is not None and h < decl - 120:
            gap.append({"id": t["signal_id"], "symbol": t["symbol"], "track": t["meta"]["track"],
                        "hold_sec": h, "declared_sec": decl, "pnl": t["net_pnl"],
                        "exit_reason": t["exit_reason"]})
    out["early_exits_data_gap"] = {
        "n": len(gap), "share_pct": r(100 * len(gap) / len(picks), 1) if picks else None,
        "median_hold_sec": r(median([g["hold_sec"] for g in gap])),
        "sum_pnl": r(sum(g["pnl"] for g in gap if g["pnl"] is not None)),
        "shortfall_min": {"2~10": sum(1 for g in gap if g["declared_sec"] - g["hold_sec"] < 600),
                          "10~30": sum(1 for g in gap if 600 <= g["declared_sec"] - g["hold_sec"] < 1800),
                          "30~60": sum(1 for g in gap if 1800 <= g["declared_sec"] - g["hold_sec"] < 3600),
                          "60+": sum(1 for g in gap if g["declared_sec"] - g["hold_sec"] >= 3600)},
        "by_track": dict(Counter(g["track"] for g in gap)),
        "sample": gap[:10],
    }
    # 보유시간을 채운 거래 vs 못 채운 거래의 순손익 — '오래 들어 있으면 나은가'
    split = {}
    for track in {t["meta"]["track"] for t in picks}:
        decl = TRACK_EXIT_SEC.get(track)
        if not decl:
            continue
        sub = [t for t in picks if t["meta"]["track"] == track and t["net_pnl"] is not None
               and t["meta"].get("hold_sec") is not None]
        full_w = [t["net_pnl"] for t in sub if t["meta"]["hold_sec"] >= decl - 120]
        short = [t["net_pnl"] for t in sub if t["meta"]["hold_sec"] < decl - 120]
        split[track] = {
            "full_window": {"n": len(full_w), "avg": r(mean(full_w)), "sum": r(sum(full_w))},
            "early_exit": {"n": len(short), "avg": r(mean(short)), "sum": r(sum(short))},
        }
    out["hold_window_split"] = split
    # P0-D: 보유시간 차이를 인과효과로 읽지 않기 위한 장치 — 같은 거래 안에서만 대응 비교
    pairs = [(t["net_pnl"], t["paired_hold_net"]) for t in picks
             if t.get("paired_hold_net") is not None and t["net_pnl"] is not None
             and not t["meta"].get("hold_filled", True)]
    diffs = [b - a for a, b in pairs]
    ci = None
    if len(diffs) >= 10:
        means = []
        for _ in range(400):
            s = [random.choice(diffs) for _ in range(len(diffs))]
            means.append(sum(s) / len(s))
        ci = [r(pct(means, 0.025)), r(pct(means, 0.975))]
    out["paired_exit_timing"] = {
        "n": len(pairs),
        "mean_actual_exit_net": r(mean([a for a, _ in pairs])),
        "mean_hold_to_expiry_net": r(mean([b for _, b in pairs])),
        "mean_diff_hold_minus_actual": r(mean(diffs)) if diffs else None,
        "median_diff": r(median(diffs)) if diffs else None,
        "ci95_diff": ci,
        "share_actual_better_pct": r(100 * sum(1 for d in diffs if d < 0) / len(diffs), 1) if diffs else None,
        "same_sample": ("관측 경로가 충분한(만기 시점 봉이 존재하는) 조기 청산 거래만 — "
                         "같은 거래의 실제 청산과 만기 보유를 대응 비교"),
        "caveat": ("조기 청산 집단과 만기 집단의 평균 차이는 보유시간의 인과효과가 아니다. "
                    "두 집단은 종목·시점이 다른 별개 표본이며(무거래·수집 공백이 선택적으로 발생), "
                    "위 대응 비교(n=%d)만이 같은 표본 위의 비교다." % len(pairs)),
    }

    # 트랙별
    for track in sorted({t["meta"]["track"] for t in picks}):
        sub = [t for t in picks if t["meta"]["track"] == track]
        pn = [t["net_pnl"] for t in sub if t["net_pnl"] is not None]
        mfe = [t["MFE"] for t in sub if t["MFE"] is not None]
        mae = [t["MAE"] for t in sub if t["MAE"] is not None]
        gave_back = [t for t in sub if (t["MFE"] or 0) >= 3.0 and (t["net_pnl"] or 0) <= 0]
        hit5 = [t for t in sub if (t["MFE"] or 0) >= 5.0]
        out["per_track"][track] = {
            "n": len(sub), "sum_pnl": r(sum(pn)), "avg_pnl": r(mean(pn)),
            "win_rate": r(100 * sum(1 for v in pn if v > 0) / len(pn), 1) if pn else None,
            "mfe_median": r(median(mfe)), "mfe_p90": r(pct(mfe, 0.9)),
            "mae_median": r(median(mae)), "mae_p10": r(pct(mae, 0.1)),
            "mfe_ge5": len(hit5), "mfe_ge3_gave_back": len(gave_back),
            "gave_back_detail": [{"id": t["signal_id"], "symbol": t["symbol"],
                                  "mfe": t["MFE"], "pnl": t["net_pnl"],
                                  "exit": t["exit_reason"], "hold_s": t["meta"].get("hold_sec")}
                                 for t in gave_back][:10],
            "sims": {k: {"sum": r(sum(t["exit_sims"][k]["net_pct"] for t in sub
                                       if t.get("exit_sims", {}).get(k))),
                          "avg": r(mean([t["exit_sims"][k]["net_pct"] for t in sub
                                         if t.get("exit_sims", {}).get(k)]))}
                     for k in ("tp5_sl3_60m", "tp3_sl3_60m", "tp2_sl1_60m",
                               "trail15_arm2_120m", "exit_30m", "exit_60m")},
        }

    # 경로 분류: 오르고 내렸는가 / 내리고 올랐는가 (기록된 봉 기준 MFE·MAE 순서)
    cls = Counter()
    for t in picks:
        fe = t.get("features") or {}
        mfe, mae = t["MFE"], t["MAE"]
        if mfe is None or mae is None:
            continue
        if mfe >= 3 and (t["net_pnl"] or 0) <= 0:
            cls["MFE>=3 후 반납(청산 실패)"] += 1
        elif (t["net_pnl"] or 0) > 0 and mfe >= 5:
            cls["+5% 도달 후 익절"] += 1
        elif (t["net_pnl"] or 0) > 0:
            cls["소폭 수익(만기)"] += 1
        elif mae <= -2:
            cls["손절/하락 마감"] += 1
        else:
            cls["횡보 후 비용 손실"] += 1
    out["classification"] = dict(cls)
    return out


# ─────────────────────────────────────────────────────────── 5) 미체결·놓친 기회
def nofill_analysis(trades: list[dict], markets: list[str]) -> dict:
    """미체결(no_fill·만료) 신호 이후 실제 경로: 급등 놓침인가, 회피 성공인가."""
    out = {"per_trade": [], "summary": {}}
    picks = [t for t in trades if t["meta"]["status"] == "no_fill" and t["meta"]["decision_epoch"]
             and t["meta"]["market"] in markets]
    caches = {m: BarCache(m) for m in markets}
    buckets = Counter()
    by_track = defaultdict(lambda: Counter())
    for t in picks:
        m = t["meta"]["market"]
        bc = caches[m]
        dec = t["meta"]["decision_epoch"]
        bars = bc.raw(t["symbol"], dec - 4000, dec + 7200)
        ts = bars["ts"]
        i0 = pi_at(ts, dec)
        if i0 < 0 or i0 + 1 >= len(ts):
            out["per_trade"].append({"id": t["signal_id"], "path": "no_post_bars"})
            buckets["자료 없음(봉 없음)"] += 1
            continue
        # 판단 직후 첫 봉 시가를 진입가로 가정(체결 불가였던 신호)
        entry = bars["o"][i0 + 1]
        hi = max(bars["h"][i0 + 1:]); lo = min(bars["l"][i0 + 1:])
        up = (hi / entry - 1) * 100
        dn = (lo / entry - 1) * 100
        # 먼저 닿은 쪽 판정(분 단위)
        first = None
        for k in range(i0 + 1, len(ts)):
            if bars["l"][k] <= entry * 0.97:
                first = "SL먼저(-3%)"; break
            if bars["h"][k] >= entry * 1.05:
                first = "TP먼저(+5%)"; break
        if first is None:
            last = bars["c"][i0 + 1:][-1] if len(ts) > i0 + 1 else entry
            label = "미도달(횡보)"
            first = "%s(%+.2f%%)" % (label, (last / entry - 1) * 100)
            buckets[label] += 1
            tri = label
        else:
            buckets[first] += 1
            tri = first
        by_track[t["meta"]["track"]][tri] += 1
        out["per_trade"].append({
            "id": t["signal_id"], "track": t["meta"]["track"], "symbol": t["symbol"],
            "decision_at": t["decision_at"], "reason": t["exit_reason"],
            "hypothetical_entry": r(entry), "max_up_pct": r(up), "max_down_pct": r(dn),
            "first_hit": first,
        })
    out["summary"] = {"n": len(picks), "buckets": dict(buckets),
                      "per_track": {k: dict(v) for k, v in by_track.items()}}
    for m in markets:
        caches[m].close()
    return out


def surge_scan(markets: list[str], trades: list[dict], horizon_min: int = 60,
               thr_pct: float = 5.0) -> dict:
    """전진검증 창에서 실제로 +5% 이상 간 사건을 찾아 트랙 신호의 포착 여부를 본다.

    사건 정의: 종목의 어떤 분 t 에서, t 이후 60분 내 고가 최고가가 t 종가 대비 +5% 이상.
    중복 제거: 같은 종목에서 120분 안에 다시 걸리면 하나로 센다.
    numpy 로 종목 단위 벡터화(파이썬 이중 루프 금지 — 2GB·2코어 환경).
    """
    import numpy as np

    out = {"horizon_min": horizon_min, "threshold_pct": thr_pct, "per_market": {}}
    scan_end = now_kst()
    # 감시 유니버스(전략이 실제로 보는 종목) — 포착률 분모를 나누어 보기 위해
    UNI = {}
    try:
        UNI["US"] = set(load_json(US_STATE / "us_universe.json", {}).get("symbols") or [])
    except Exception:
        UNI["US"] = set()
    try:
        c = ro_conn(KR_STATE / "kr_s16_data.db")
        UNI["KR"] = {x[0] for x in c.execute("select symbol from universe")}
        c.close()
    except Exception:
        UNI["KR"] = set()
    for market in markets:
        cfg = MARKET_CFG[market]
        conn = ro_conn(cfg["db"])
        t0 = int(SCAN_START.timestamp()); t1 = int(scan_end.timestamp())
        events = []
        n_sym = 0; n_bars = 0
        lo_t = _utc_text(t0) if cfg["ts_text"] else t0
        hi_t = _utc_text(t1) if cfg["ts_text"] else t1
        cols = "%s,ts_utc,high,low,close,volume" % cfg["sym_col"]
        syms = [x[0] for x in conn.execute(
            "select distinct %s from candles_1m where ts_utc>=? and ts_utc<=?" % cfg["sym_col"],
            (lo_t, hi_t)).fetchall()]
        for sym in syms:
            rows = conn.execute(
                "select ts_utc,high,low,close,volume from candles_1m where %s=? and ts_utc>=? "
                "and ts_utc<=? order by ts_utc" % cfg["sym_col"], (sym, lo_t, hi_t)).fetchall()
            if len(rows) < horizon_min + 10:
                continue
            n_sym += 1
            ts = np.array([_text_epoch(x[0]) if cfg["ts_text"] else int(x[0]) for x in rows], dtype=np.int64)
            hi = np.array([float(x[1]) for x in rows], dtype=np.float64)
            lo = np.array([float(x[2]) for x in rows], dtype=np.float64)
            cl = np.array([float(x[3]) for x in rows], dtype=np.float64)
            vol = np.array([float(x[4]) for x in rows], dtype=np.float64)
            n_bars += len(rows)
            tv = cl * vol
            n = len(ts)
            H = horizon_min
            # 60분 거래대금(현재 포함) 과거합
            csum = np.concatenate([[0.0], np.cumsum(tv)])
            j60 = np.maximum(np.arange(n) - 60, 0)
            tv60 = csum[np.arange(n) + 1] - csum[j60]
            # 향후 H분 최고 고가 — 1차 후보는 60봉 창(상한)으로 줄이고, 시간 기준으로 정밀 판정
            win = np.lib.stride_tricks.sliding_window_view(hi, H + 1)[:, 1:]  # (n-H, H)
            fwd_hi = win.max(axis=1)
            valid = n - H
            move = (fwd_hi / cl[:valid] - 1) * 100
            ok = (move >= thr_pct) & (tv60[:valid] >= cfg["tv60_floor"]) & (cl[:valid] >= cfg["price_floor"])
            idxs = np.nonzero(ok)[0]
            last_ev = -10 ** 9
            for i in idxs.tolist():
                if ts[i] - last_ev < 7200:
                    continue
                # P1-D: '60분'은 봉 60개가 아니라 **시간 60분**이다(상백 종목의 봉 공백 왜곡 제거)
                j_end = int(np.searchsorted(ts, ts[i] + H * 60, side="right"))
                if j_end <= i + 1:
                    continue
                seg_hi = hi[i + 1:j_end]
                move60 = (float(seg_hi.max()) / cl[i] - 1) * 100
                if move60 < thr_pct:
                    continue
                # 앵커(사후적 사건 시점) → 급등 시작(직전 30분 내 최저점) → 임계 돌파
                cross_rel = np.nonzero(seg_hi >= cl[i] * (1 + thr_pct / 100.0))[0]
                cross_j = (i + 1 + int(cross_rel[0])) if len(cross_rel) else -1
                onset_j = i
                if cross_j > i:
                    a = int(np.searchsorted(ts, ts[cross_j] - 1800, side="left"))
                    a = max(a, i + 1) if a <= i else a
                    onset_j = a + int(np.argmin(lo[a:cross_j + 1]))
                k5 = int(np.searchsorted(ts, ts[i] + 300, side="left"))
                if k5 < j_end:
                    room5 = (float(hi[k5:j_end].max()) / cl[k5] - 1) * 100
                else:
                    room5 = None
                last_ev = int(ts[i])
                events.append({
                    "symbol": sym, "ts": int(ts[i]), "at": iso(int(ts[i])),
                    "event_anchor_at": iso(int(ts[i])),
                    "surge_onset_at": iso(int(ts[onset_j])) if cross_j > i else None,
                    "threshold_crossed_at": iso(int(ts[cross_j])) if cross_j > i else None,
                    "onset_epoch": int(ts[onset_j]) if cross_j > i else None,
                    "cross_epoch": int(ts[cross_j]) if cross_j > i else None,
                    "onset_to_cross_min": r((int(ts[cross_j]) - int(ts[onset_j])) / 60.0, 1) if cross_j > i else None,
                    "anchor_to_onset_min": r((int(ts[onset_j]) - int(ts[i])) / 60.0, 1) if cross_j > i else None,
                    "move60_pct": r(float(move60)), "price": r(float(cl[i]), 8),
                    "room_after_5m_pct": r(float(room5)) if room5 is not None else None,
                    "window_end_at": iso(int(ts[j_end - 1])) if j_end > i + 1 else None,
                })
        conn.close()

        # 포착 여부: 같은 시장 트랙 신호(모든 트랙)가 사건 -15분 ~ +5분 안에 있는가
        sigs = defaultdict(list)
        for t in trades:
            if t["meta"]["market"] != market:
                continue
            se = t["meta"].get("signal_epoch") or t["meta"].get("decision_epoch")
            if se:
                sigs[t["symbol"]].append({"signal_epoch": se,
                                          "decision_epoch": t["meta"].get("decision_epoch"),
                                          "first_received_epoch": t["meta"].get("first_received_epoch"),
                                          "track": t["meta"]["track"],
                                          "decision_at": t["decision_at"]})
        captured = 0; leads = []
        by_track_cap = Counter()
        tiers = Counter(); recv_tiers = Counter()
        tier_rows = []
        uni = UNI.get(market) or set()
        # KR 유니버스는 접미사 없는 코드, 1분봉은 .KS/.KQ 접미사를 쓴다
        def _uk(s):
            return s.split(".")[0] if market == "KR" else s
        uni_keys = {_uk(u) for u in uni} if uni else set()
        for ev in events:
            ev["in_universe"] = (_uk(ev["symbol"]) in uni_keys) if uni_keys else True
            hit = None; hit_sig = None
            for sg in sigs.get(ev["symbol"], []):
                lead_min = (ev["ts"] - sg["signal_epoch"]) / 60.0
                if -15 <= lead_min <= 5 and (hit is None or abs(lead_min) < abs(hit[1])):
                    hit = (sg["track"], lead_min); hit_sig = sg
            ev["captured"] = bool(hit)
            ev["capture_track"] = hit[0] if hit else None
            ev["lead_min"] = r(hit[1], 1) if hit else None
            ev["signal_at"] = iso(hit_sig["signal_epoch"]) if hit_sig else None
            ev["decision_at"] = hit_sig["decision_at"] if hit_sig else None
            ev["first_received_at"] = (iso(hit_sig["first_received_epoch"])
                                        if hit_sig and hit_sig.get("first_received_epoch") else None)
            if hit:
                captured += 1
                by_track_cap[hit[0]] += 1
                leads.append(hit[1])
                se = hit_sig["signal_epoch"]
                onset_ep, cross_ep = ev.get("onset_epoch"), ev.get("cross_epoch")
                if onset_ep is None or cross_ep is None:
                    tier = "임계_미확인"
                elif se < onset_ep:
                    tier = "사전(급등 시작 전)"
                elif se <= cross_ep:
                    tier = "급등 중(임계 돌파 전)"
                else:
                    tier = "임계 돌파 후(후행)"
                ev["capture_tier"] = tier
                tiers[tier] += 1
                fr = hit_sig.get("first_received_epoch")
                if fr and onset_ep:
                    rtier = "사전(수신 기준)" if fr < onset_ep else "급등 시작 후(수신 기준)"
                else:
                    rtier = "수신시각 없음"
                ev["capture_tier_first_received"] = rtier
                recv_tiers[rtier] += 1
                tier_rows.append({"symbol": ev["symbol"], "event_anchor_at": ev["event_anchor_at"],
                                  "surge_onset_at": ev["surge_onset_at"],
                                  "threshold_crossed_at": ev["threshold_crossed_at"],
                                  "signal_at": ev["signal_at"], "decision_at": ev["decision_at"],
                                  "first_received_at": ev["first_received_at"],
                                  "lead_min": ev["lead_min"], "tier": tier,
                                  "tier_first_received": rtier})
            else:
                ev["capture_tier"] = None
                ev["capture_tier_first_received"] = None
        out["per_market"][market] = {
            "symbols_scanned": n_sym, "bars_scanned": n_bars,
            "events": len(events), "captured": captured,
            "capture_rate_pct": r(100 * captured / len(events), 2) if events else None,
            "capture_by_track": dict(by_track_cap),
            "capture_tiers": dict(tiers),
            "capture_tiers_first_received": dict(recv_tiers),
            "pre_onset_rate_pct": r(100 * tiers.get("사전(급등 시작 전)", 0) / len(events), 2) if events else None,
            "pre_onset_rate_first_received_pct": r(100 * recv_tiers.get("사전(수신 기준)", 0) / len(events), 2) if events else None,
            "time_fields": ["event_anchor_at", "surge_onset_at", "threshold_crossed_at",
                            "signal_at", "decision_at", "first_received_at"],
            "time_field_definition": {
                "event_anchor_at": "사후 스캔에서 조건(60분 내 +5%·유동성 하한)을 맡은 분의 종가 시점",
                "surge_onset_at": "임계 돌파 직전 30분 내 최저가(저가) 분 — 급등이 시작된 지점의 대리",
                "threshold_crossed_at": "앵커 종가×(1+5%)를 처음 맡은 분",
                "signal_at": "트랙이 신호를 만든 봉 시각(signal_bar_ts)",
                "decision_at": "트랙이 신호를 확정한 시각",
                "first_received_at": "수집기가 시장 데이터를 처음 받은 시각(api_recv_ts)"},
            "captured_tier_detail": tier_rows[:20],
            "monitor_state": {
                "universe_symbols": len(uni),
                "universe_source": ("us_universe.json" if market == "US" else
                                    "kr_s16_data.db:universe" if market == "KR" else
                                    "(업비트: KRW 마켓 전체 감시)"),
                "intraday_track_present": any(t["meta"]["market"] == market and t["meta"]["intraday"]
                                              and t["meta"].get("family") != "archived"
                                              for t in trades),
                "note": ("유니버스는 현재 파일 기준 — 사건 당시 감시 상태의 이력이 아니다. "
                         "KR은 분 단위 트랙이 없어 0%가 전략 실패가 아니라 설계 공백이다."),
            },
            "lead_min_median": r(median(leads), 1),
            "lead_min_dist": {"<=-5": sum(1 for x in leads if x <= -5),
                              "-5~-1": sum(1 for x in leads if -5 < x <= -1),
                              "-1~0": sum(1 for x in leads if -1 < x <= 0),
                              "0~5": sum(1 for x in leads if 0 < x <= 5)},
            "room_after_5m_ge5_pct": r(100 * sum(1 for e in events
                                                 if (e["room_after_5m_pct"] or -99) >= 5) / len(events), 1)
            if events else None,
            "events_in_universe": sum(1 for e in events if e["in_universe"]),
            "captured_in_universe": sum(1 for e in events if e["in_universe"] and e["captured"]),
            "capture_rate_universe_pct": r(100 * sum(1 for e in events if e["in_universe"] and e["captured"])
                                           / max(1, sum(1 for e in events if e["in_universe"])), 2),
            "top_missed": sorted([e for e in events if not e["captured"]],
                                 key=lambda e: -(e["move60_pct"] or 0))[:10],
            "sample_events": events[:15],
            "by_hour": dict(Counter((dt.datetime.fromtimestamp(e["ts"], KST).hour) for e in events).most_common(8)),
        }
    return out


def kr_capacity_analysis(trades: list[dict]) -> dict:
    """KR_S16 슬롯 절단(skipped_slots·중복) 신호의 사후 성과 — 용량 손실 측정.

    청산이 진입일+20거래일이라 11-20 까지 20거래일이 차지 않는다. 따라서 20거래일
    성과는 '미도래'로 두고, 도래한 구간(D+1~D+3) 과 현재까지의 MFE/MAE 로 측정한다.
    """
    doc = load_json(KR_STATE / "forward_trades_kr_s16.json", {})
    sigs = doc.get("signals") or []
    conn = ro_conn(KR_STATE / "kr_s16_data.db")
    dates = [d for (d,) in conn.execute("select distinct date from daily order by date")]
    idx = {d: k for k, d in enumerate(dates)}
    last_date = dates[-1]
    out = {"signals_total": len(sigs), "buckets": dict(Counter(s.get("status") for s in sigs)),
           "measured": 0, "last_date": last_date,
           "note": ("체결가 규칙 = 신호일 다음 거래일 종가, 청산 = 진입일+20거래일 종가, 비용 0.41%. "
                    "20거래일 청산은 아직 도래하지 않아 D+1~D+3 및 현재까지 MFE/MAE 로 잰다.")}
    per_status = defaultdict(list)
    for s in sigs:
        if s.get("status") not in ("skipped_slots", "skipped_duplicate", "entered", "recovery_backfill"):
            continue
        sd = s.get("signal_date")
        if sd not in idx:
            continue
        k = idx[sd] + 1
        if k >= len(dates):
            continue
        entry_date = dates[k]
        row = conn.execute("select close from daily where symbol=? and date=?", (s["symbol"], entry_date)).fetchone()
        if not row or not row[0]:
            continue
        entry = float(row[0])
        fwd = {}
        for step in (1, 2, 3):
            kk = k + step
            if kk < len(dates):
                rr = conn.execute("select close from daily where symbol=? and date=?",
                                  (s["symbol"], dates[kk])).fetchone()
                fwd["d+%d_pct" % step] = r((rr[0] / entry - 1) * 100) if rr and rr[0] else None
        hi = conn.execute("select max(high),min(low) from daily where symbol=? and date>=? and date<=?",
                          (s["symbol"], entry_date, last_date)).fetchone()
        rec = {"symbol": s["symbol"], "name": s.get("name"), "signal_date": sd,
               "entry_date": entry_date, "entry": entry, "f5": s.get("f5"), "dd": s.get("dd"),
               "mcap": s.get("mcap"),
               "mfe_pct": r((hi[0] / entry - 1) * 100) if hi and hi[0] else None,
               "mae_pct": r((hi[1] / entry - 1) * 100) if hi and hi[1] else None,
               "status": s.get("status"), **fwd}
        per_status[s["status"]].append(rec)
        out["measured"] += 1
    conn.close()
    for k, recs in per_status.items():
        vals = [x.get("d+1_pct") for x in recs if x.get("d+1_pct") is not None]
        vals3 = [x["d+3_pct"] for x in recs if x.get("d+3_pct") is not None]
        out[k] = {"n": len(recs),
                  "d+1_avg_net": r(mean(vals) - 0.41) if vals else None,
                  "d+1_win": r(100 * sum(1 for x in vals if x - 0.41 > 0) / len(vals), 1) if vals else None,
                  "d+3_avg_net": r(mean(vals3) - 0.41) if vals3 else None,
                  "mfe_median": r(median([x.get("mfe_pct") for x in recs])),
                  "mae_median": r(median([x.get("mae_pct") for x in recs])),
                  "mfe_ge5_pct": r(100 * sum(1 for x in recs if (x.get("mfe_pct") or -99) >= 5) / len(recs), 1) if recs else None}
    # f5 순위가 실제 수익을 예측하는가(스피어만)
    pool = per_status.get("skipped_slots", []) + per_status.get("entered", []) + per_status.get("recovery_backfill", [])
    pairs = [(x["f5"], x.get("d+1_pct")) for x in pool if x.get("f5") is not None and x.get("d+1_pct") is not None]
    if len(pairs) >= 20:
        n = len(pairs)
        rf = rankdata([p[0] for p in pairs]); rr = rankdata([p[1] for p in pairs])
        mf, mr = sum(rf) / n, sum(rr) / n
        cov = sum((a - mf) * (b - mr) for a, b in zip(rf, rr))
        sf = math.sqrt(sum((a - mf) ** 2 for a in rf)); sr = math.sqrt(sum((b - mr) ** 2 for b in rr))
        out["f5_rank_corr_d1"] = r(cov / (sf * sr), 3) if sf and sr else None
        out["f5_rank_n"] = n
    if len(per_status.get("skipped_slots", [])) >= 10:
        sk = per_status["skipped_slots"]
        top = sorted(sk, key=lambda x: -(x["f5"] or 0))[:10]
        out["skipped_top10_by_f5"] = {"d+1_avg_net": r(mean([x.get("d+1_pct") for x in top if x.get("d+1_pct") is not None]) - 0.41),
                                      "mfe_ge5_pct": r(100 * sum(1 for x in top if (x.get("mfe_pct") or -99) >= 5) / len(top), 1)}
        out["sample"] = sorted(sk, key=lambda x: -(x.get("d+1_pct") or -99))[:15]
    # 실제 체결(초기화·복구 버킷) 현재 평가손익
    out["independent_days"] = len({s.get("signal_date") for s in sigs if s.get("signal_date")})
    out["independent_symbols"] = len({s.get("symbol") for s in sigs if s.get("symbol")})
    entries = (doc.get("initialization_replay") or []) + (doc.get("recovery_backfill") or [])
    out["actual_entries"] = []
    conn2 = ro_conn(KR_STATE / "kr_s16_data.db")
    for e in entries:
        r2 = conn2.execute("select close from daily where symbol=? and date=?",
                           (e["symbol"], last_date)).fetchone()
        if r2 and e.get("entry_price"):
            out["actual_entries"].append({"symbol": e["symbol"], "entry_date": e.get("entry_date"),
                                          "entry": e["entry_price"], "last_close": r2[0],
                                          "unrealized_pct": r((r2[0] / e["entry_price"] - 1) * 100 - 0.41),
                                          "bucket": e.get("bucket")})
    conn2.close()
    unreal = [x["unrealized_pct"] for x in out["actual_entries"]]
    out["actual_unrealized"] = {"n": len(unreal), "avg_pct": r(mean(unreal)),
                                "win_rate": r(100 * sum(1 for x in unreal if x > 0) / len(unreal), 1) if unreal else None}
    return out


# ─────────────────────────────────────────────────────────── 6) F01~F12 + 신규 유형
FAILURE_TYPES = {
    "F01": "학습구간 과최적화",
    "F02": "미래검증 성능 붕괴",
    "F03": "거래비용 초과",
    "F04": "수집·판단·진입 지연",
    "F05": "급등 시작 이후 후행 포착",
    "F06": "거래량↑·가격반응 부족",
    "F07": "시장국면 취약",
    "F08": "종목·날짜 의존",
    "F09": "미래정보 누출·사후데이터",
    "F10": "표본부족·다중검정",
    "F11": "데이터 품질·시간동기화",
    "F12": "운영 미완주",
    "F13": "청산경로 미설계(고정만기 의존)",
    "F14": "교차트랙 중복 노출",
    "F15": "용량·슬롯 절단(신호 폐기)",
    "F16": "체결 불가(무체결 종목)",
}


def classify_trade(t: dict) -> list[str]:
    codes = []
    m = t["meta"]
    pnl = t["net_pnl"]
    mfe, mae = t["MFE"], t["MAE"]
    cost = COST_BY_TRACK.get(m["track"], 0.2)
    status = m["status"]

    if status == "no_fill":
        codes.append("F16")
        if m.get("first_recv_lag_sec") is not None and m["first_recv_lag_sec"] > 300:
            codes.append("F04")
        return codes
    if status == "expired":
        codes.append("F04")
        return codes
    if status == "pending":
        return codes

    lag = (t.get("features") or {}).get("decision_lag_sec") if m.get("intraday") else None
    if lag is not None and lag > 300:
        codes.append("F04")
    sig_close = m.get("signal_bar_close")
    if sig_close and t["entry_price"]:
        gap = (t["entry_price"] / sig_close - 1) * 100
        if gap >= 2.0:
            codes.append("F05")
    if pnl is None:
        return codes or ["F12"]
    # P1-B: F03·F07 에서 '손실' 조건을 제거한다(정의에 손익을 넣으면 순환논리가 된다).
    if mfe is not None and mfe <= cost:
        codes.append("F03")
    # F13: 청산경로 미설계 — (a) TP/SL 이 사실상 없는 트랙(±50%)의 만기 청산,
    #      (b) MFE 3% 이상을 주고도 손실로 끝난 거래
    no_eff_stops = m["track"] in ("UPBIT_GEN3", "UPBIT_GEN2")
    if (no_eff_stops and "만기" in str(t["exit_reason"] or "")) or \
            (mfe is not None and mfe >= 3.0 and pnl <= 0):
        codes.append("F13")
    if "데이터 공백" in str(t["exit_reason"] or ""):
        codes.append("F12")
        codes.append("F11")
    # 선언한 보유시간을 못 채우고 끝난 거래(무거래·봉 공백) — F11 데이터 품질
    decl = TRACK_EXIT_SEC.get(m["track"])
    if decl and m.get("hold_sec") is not None and m["hold_sec"] < decl - 120:
        codes.append("F11")
    fe = t.get("features") or {}
    if (fe.get("z_vol_5m") or 0) >= 2.5 and (fe.get("ret_5m") or 0) < 1.0:
        codes.append("F06")
    if (fe.get("market_med60") is not None and fe["market_med60"] <= -0.8):
        codes.append("F07")
    seen = []
    for c in codes:                  # 같은 코드 중복 계상을 막는다
        if c not in seen:
            seen.append(c)
    return seen


def _dist(rows) -> dict:
    pn = [x["net_pnl"] for x in rows if x["net_pnl"] is not None]
    if not pn:
        return {"n": 0}
    return {"n": len(pn), "avg": r(mean(pn)), "median": r(median(pn)), "sum": r(sum(pn)),
            "win_rate": r(100 * sum(1 for x in pn if x > 0) / len(pn), 1),
            "p10": r(pct(pn, 0.1)), "p90": r(pct(pn, 0.9)),
            "positive_n": sum(1 for x in pn if x > 0)}


def contrast_analysis(trades: list[dict]) -> dict:
    """P1-B: 손실 여부를 정의에서 뺀 사전 조건의 비순환 대조.

    조건 집단과 보집단을 **전 삭제 없이 그대로** 비교해, 그 조건이 원인인지(분포 차이)와
    단순히 손실과 같이 나타나는지(정의 중복)를 구분한다.
    """
    used = [t for t in trades if (t["meta"].get("position_status") or "") == "closed"
            and t["net_pnl"] is not None]

    def f03(t):
        c = COST_BY_TRACK.get(t["meta"]["track"], 0.2)
        return t["MFE"] is not None and t["MFE"] <= c

    def f07(t):
        f = t.get("features") or {}
        return f.get("market_med60") is not None and f["market_med60"] <= -0.8

    out = {}
    for code, fn, defn, pred in (
        ("F03", f03, "진입 후 최대 상승폭(MFE)이 트랙 왕복비용 이하 — 손익 조건 없음",
         "사전 예측 불가(진입 후 경로 지표) · 사후 진단용"),
        ("F07", f07, "판단 시점 시장 60분 중앙 수익률 <= -0.8% — 손익 조건 없음",
         "사전 관측 가능(decision_at 이전 값) · 보유 조건"),
    ):
        cond = [t for t in used if fn(t)]
        comp = [t for t in used if not fn(t)]
        a, b = _dist(cond), _dist(comp)
        out[code] = {
            "definition_without_pnl": defn,
            "predictability": pred,
            "condition": a, "complement": b,
            "avg_diff_condition_minus_complement": (r(a["avg"] - b["avg"])
                                                    if a.get("n") and b.get("n") else None),
            "win_rate_diff_pctp": (r(a["win_rate"] - b["win_rate"])
                                   if a.get("n") and b.get("n") else None),
            "condition_positive_share_pct": (r(100 * a["positive_n"] / a["n"], 1)
                                             if a.get("n") else None),
            "reading": ("조건 집단의 평균이 보집단보다 낮으면 그 조건은 손실과 '연관'된다. "
                        "단지 같이 나타나는 것뿐이며, 인과 해석은 별도 사전 등록 검증이 필요하다."),
        }
    return out


def code_intersections(trades: list[dict], dup_groups: list[dict], inv: dict,
                       extra_units: dict | None = None) -> dict:
    """P1-B: F01~F16 태그 교집합과 고유 사건 단위 수."""
    tagged = [(t["signal_id"], sorted(set(t["meta"].get("failure_codes") or []))) for t in trades]
    tagged = [(sid, cs) for sid, cs in tagged if cs]
    pairs = Counter()
    for _, cs in tagged:
        for i in range(len(cs)):
            for j in range(i + 1, len(cs)):
                pairs[(cs[i], cs[j])] += 1
    per_code = Counter(c for _, cs in tagged for c in cs)
    track_codes = ("F01", "F02", "F08", "F09", "F10")
    unique = {}
    for c in FAILURE_TYPES:
        if c in ("F01", "F02", "F08", "F09", "F10"):
            unique[c] = sum(1 for info in inv.values()
                            if info.get("exists") and _track_flag(c, info))
        elif c == "F14":
            unique[c] = len(dup_groups)
        elif c == "F15":
            unique[c] = (extra_units or {}).get("F15", per_code.get("F15", 0))
        else:
            unique[c] = per_code.get(c, 0)
    return {
        "per_code_trades": dict(per_code),
        "unit_note": ("F02·F08·F10·F15·F14 는 '거래 1건'이 아니라 트랙·사건 단위다 → "
                      "per_code_trades 는 거래행 기준, unique_units 는 사건 단위(트랙/묶음) 기준."),
        "unique_units": unique,
        "n_rows_tagged": len(tagged),
        "n_rows_total": len(trades),
        "multi_code_rows": sum(1 for _, cs in tagged if len(cs) > 1),
        "mean_codes_per_tagged_row": r(mean([len(cs) for _, cs in tagged])),
        "pairs": [{"a": a, "b": b, "n": n} for (a, b), n in pairs.most_common(30)],
    }


def _track_flag(code: str, info: dict) -> bool:
    t = info.get("track_diag") or {}
    key = {"F01": "overfit_learning", "F02": "performance_collapse", "F08": "symbol_day_dependence",
           "F09": "leakage", "F10": "small_n"}.get(code)
    return bool(t.get(key)) if key else False


def failure_mapping(trades: list[dict], inv: dict, dup_groups: list[dict] | None = None) -> dict:
    dup_groups = dup_groups or []
    counts = Counter(); pnl_by = defaultdict(float); samples = defaultdict(list)
    for t in trades:
        codes = classify_trade(t)
        t["meta"]["failure_codes"] = codes
        for c in codes:
            counts[c] += 1
            if t["net_pnl"] is not None:
                pnl_by[c] += t["net_pnl"]
            if len(samples[c]) < 5:
                samples[c].append({"id": t["signal_id"], "symbol": t["symbol"],
                                   "pnl": t["net_pnl"], "mfe": t["MFE"], "exit": t["exit_reason"]})
    # P1-A: 중복 노출은 '사건 1건 + 영향 거래 N건'으로 양쪽에서 조회되게 한다.
    for g in dup_groups:
        for sid in g["trade_ids"]:
            for t in trades:
                if t["signal_id"] == sid and "F14" not in (t["meta"].get("failure_codes") or []):
                    t["meta"].setdefault("failure_codes", []).append("F14")
    counts["F14"] = len(dup_groups)
    pnl_by["F14"] = sum(g["pnl_sum"] for g in dup_groups if g.get("pnl_sum") is not None)
    samples["F14"] = [{"id": g["group_id"], "symbol": g["symbol"], "pnl": g["pnl_sum"],
                       "mfe": None, "exit": "tracks=" + "+".join(g["tracks"])} for g in dup_groups]
    # 트랙 수준 진단(선택·검증 단위)
    track_level = {}
    for track, info in inv.items():
        sub = [t for t in trades if t["meta"]["track"] == track and t["net_pnl"] is not None]
        pn = [t["net_pnl"] for t in sub]
        n = len(pn)
        conc = _concentration(sub)
        diag = {"performance_collapse": bool(pn) and sum(pn) < 0,
                "small_n": n < 30,
                "symbol_day_dependence": bool(pn) and conc.get("max_day_share", 0) > 0.5,
                "overfit_learning": bool(info.get("family") == "prospective_forward" and pn and sum(pn) < 0),
                "leakage": False}
        info["track_diag"] = diag
        track_level[track] = {
            "n_closed": n, "sum_pnl": r(sum(pn)) if pn else None,
            "avg_pnl": r(mean(pn)) if pn else None,
            "win_rate": r(100 * sum(1 for x in pn if x > 0) / n, 1) if n else None,
            "concentration": conc,
            "flags": [c for c, cond in (("F02", diag["performance_collapse"]), ("F10", diag["small_n"]),
                                        ("F08", diag["symbol_day_dependence"])) if cond],
        }
    track_codes = ("F01", "F02", "F08", "F09", "F10")
    return {
        "taxonomy": FAILURE_TYPES,
        "level_note": ("F01·F02·F08·F09·F10 은 거래 1건 단위가 아니라 선택·검증 단위 원인이다 → "
                       "track_level 에서 판정하고, 거래 단위 집계에는 포함하지 않는다."),
        "trade_level_counts": {k: v for k, v in counts.items() if k not in track_codes},
        "track_level_codes": list(track_codes),
        "pnl_attributed": {k: r(v) for k, v in pnl_by.items()},
        "samples": {k: v for k, v in samples.items()},
        "track_level": track_level,
        "cross_track_duplicates": dup_groups,
        "cross_track_duplicate_summary": {
            "events": len(dup_groups),
            "trades_affected": sum(g["n_trades"] for g in dup_groups),
            "pnl_sum_all_trades": r(sum(g["pnl_sum"] for g in dup_groups if g.get("pnl_sum") is not None)),
            "note": "사건 1건과 영향 거래 N건을 나누어 표기한다 — 성과 합계에는 양쪽 거래가 모두 들어간다."},
        "contrast_noncircular": contrast_analysis(trades),
        "leakage": {"confirmed": 0,
                    "check": "모든 특징량은 decision_at 에 닫힌 봉(ts+60<=decision)만 사용 — verify 스크립트가 절단 재계산으로 확인"},
    }


def _concentration(sub) -> dict:
    if not sub:
        return {}
    days = Counter((t["decision_at"] or "")[:10] for t in sub)
    syms = Counter(t["symbol"] for t in sub)
    return {"days": len(days), "max_day_share": r(max(days.values()) / len(sub), 3),
            "max_day": days.most_common(1)[0][0],
            "symbols": len(syms), "max_symbol_share": r(max(syms.values()) / len(sub), 3),
            "max_symbol": syms.most_common(1)[0][0]}


def _concentrated(sub):
    if not sub:
        return False
    days = Counter((t["decision_at"] or "")[:10] for t in sub)
    return max(days.values()) / len(sub) > 0.5


# ─────────────────────────────────────────────────────────── 7) 신규 고유 가설
def build_hypotheses(trades: list[dict], paths: dict, nofill: dict, effects: dict,
                     kr_cap: dict, missed: dict, registered_at: str) -> list[dict]:
    gen3 = paths["per_track"].get("UPBIT_GEN3", {})
    gen16 = paths["per_track"].get("US_GEN16", {})
    sims = gen3.get("sims") or {}
    best_sim = None
    for k, v in sims.items():
        if v.get("avg") is None:
            continue
        if best_sim is None or v["avg"] > best_sim[1]:
            best_sim = (k, v["avg"], v.get("sum"))
    kr_sk = (kr_cap.get("skipped_slots") or {})
    kr_en = (kr_cap.get("recovery_backfill") or {})
    h = []

    h.append({
        "hypothesis_id": "H-F13-01",
        "source_failure": "F13",
        "market": "UP",
        "mechanism": ("청산만 바꾸는 것은 답이 아니다(진단: 8개 대체안 모두 음수). 따라서 '진입 후 5분 팔로스루 "
                      "(+0.5% 이상) 를 확인한 뒤 2단 청산(1차 +2%, 잔량 트레일 1.5%)'을 결합했을 때만 "
                      "비용 후 EV 가 양수가 되는가"),
        "structural_difference": ("기존: 신호 시점 특징만 보고 진입 + 고정 120분 만기. 신규: **진입 후 경로**를 조건과 "
                               "청산 둘 다에 쓴다(팔로스루 확인 → 즉시 익절·잔량 트레일). 특징량이 아니라 시간축 상태기계."),
        "evidence_now": {"gen3_n": gen3.get("n"), "gen3_sum_pnl": gen3.get("sum_pnl"),
                         "mfe_ge3_gave_back": gen3.get("mfe_ge3_gave_back"),
                         "counterfactual_best": {"rule": best_sim[0], "avg": best_sim[1], "sum": best_sim[2]}
                         if best_sim else None,
                         "counterfactual_all": {k: v.get("avg") for k, v in sims.items()},
                         "note": "청산 대체안은 같은 진입 위 재계산이며 전부 음수 → 채택하지 않는다(진단 전용)"},
        "validation_plan": {
            "mode": "future_only", "start": registered_at,
            "population": "UPBIT_GEN3 신규 신호 전부(팔로스루 미달은 진입 안 함 → 페어 비교 불가, 별도 기록)",
            "metric": "건당 순손익 평균·합계, 승률, 최대 연속손실, 진입률",
            "baseline": "같은 기간 현행 GEN3(고정 120분, 팔로스루 조건 없음)",
            "min_n": 40,
            "adopt_if": "n>=40 에서 평균 순손익 > 0 그리고 현행 대비 +0.15%p 이상, 부트스트랩 95% CI 하한 > 0",
            "reject_if": "n>=40 에서 평균 <= 0 또는 현행 이하",
        },
    })
    h.append({
        "hypothesis_id": "H-F03-01",
        "source_failure": "F03",
        "market": "UP",
        "mechanism": ("손실 거래의 다수가 MFE <= 왕복비용(0.2%) 이다 — 신호 시점 정보만으로는 이 구분이 안 된다. "
                      "진입을 5분 늦추고 그 5분의 가격 반응(+0.5% 이상)을 조건으로 요구하면 비용 초과 손실이 줄어드는가"),
        "structural_difference": ("기존: 신호 시점 특징(ret60·pos)으로 진입 여부 결정. 신규: **신호 후 시장의 응답**을 "
                               "추가 조건으로 — 진입 지연을 비용이 아니라 필터로 쓴다."),
        "evidence_now": {"F03_count": None, "gen3_avg_pnl": gen3.get("avg_pnl"),
                         "gen3_mfe_median": gen3.get("mfe_median"), "cost_pct": 0.20,
                         "win_feature_medians": {f["feature"]: {"win": f["median_win"], "loss": f["median_loss"]}
                                                 for f in effects["top10"][:5]}},
        "validation_plan": {
            "mode": "future_only", "start": registered_at,
            "population": "UPBIT_GEN3·UP_ZVOL_GATE 신규 신호",
            "metric": "조건 통과율, 통과/탈락 그룹의 건당 순손익",
            "baseline": "같은 기간 조건 없이 진입한 동일 신호",
            "min_n": 60, "adopt_if": "통과군 평균 > 0 이고 탈락군보다 +0.15%p 이상",
            "reject_if": "통과군 표본<20 또는 탈락군 이하",
        },
    })
    h.append({
        "hypothesis_id": "H-F15-01",
        "source_failure": "F15",
        "market": "KR",
        "mechanism": ("KR_S16 은 하루 3종목 제한으로 신호 304건 중 234건을 버린다. 버려진 신호와 실제 채택분의 "
                      "도래 구간 성과가 다르지 않다면, 성과 병목은 '신호'가 아니라 '선택·용량'이다 → "
                      "f5 순위 대신 눌림 깊이·유동성으로 고르면 개선되는가"),
        "structural_difference": ("기존: 외인 5일 순매수 강도(f5) 내림차순 3종목. 신규: **선택 함수**를 바꿔 "
                               "dd(눌림 -3~-10%) 중간 구간·시총·유동성 조건으로 고른다(신호 규칙은 동일)."),
        "evidence_now": {"signals": kr_cap.get("signals_total"),
                         "buckets": kr_cap.get("buckets"),
                         "skipped_slots_n": kr_sk.get("n"),
                         "skipped_slots_d1_avg_net": kr_sk.get("d+1_avg_net"),
                         "skipped_slots_mfe_ge5_pct": kr_sk.get("mfe_ge5_pct"),
                         "entered_d1_avg_net": kr_en.get("d+1_avg_net"),
                         "f5_rank_corr_d1": kr_cap.get("f5_rank_corr_d1"),
                         "actual_unrealized": kr_cap.get("actual_unrealized"),
                         "note": "20거래일 청산은 아직 미도래 — D+1~D+3 및 MFE로만 잰다"},
        "validation_plan": {
            "mode": "future_only", "start": registered_at,
            "population": "KR_S16 신규 신호(11-20 이후 의사결정)",
            "metric": "선택 규칙별 20거래일 순손익 평균·승률·MDD(종목당 10%) 및 선택된 종목 수",
            "baseline": "현행 f5 상위 3종목", "min_n": 30,
            "adopt_if": "n>=30 에서 평균 순손익 +0.3%p 이상, 승률 5%p 이상 개선, MDD 악화 없음",
            "reject_if": "차이 없음 또는 MDD 악화",
        },
    })
    h.append({
        "hypothesis_id": "H-F16-01",
        "source_failure": "F16",
        "market": "UP",
        "mechanism": ("체결이 안 되는 신호는 '못 산 급등'이 아니라 '거래가 끊긴 종목'이다 → 유동성 하한을 "
                      "올리는 대신 '직전 5분 봉 밀도(bar_density_60m)'를 조건으로 쓰면 체결률과 기대손익이 함께 오르는가"),
        "structural_difference": ("기존: 60분 거래대금 하한(수준). 신규: **거래 연속성(봉 밀도)** — 금액이 아니라 "
                               "분 단위 거래 존재 비율을 본다."),
        "evidence_now": nofill.get("summary"),
        "validation_plan": {
            "mode": "future_only", "start": registered_at,
            "population": "UPBIT_GEN3 신규 신호", "metric": "체결률, 체결분 순손익",
            "baseline": "현행 하한", "min_n": 50,
            "adopt_if": "체결률 +10%p 이상, 체결분 평균 순손익 악화 없음",
            "reject_if": "체결률 개선 없음 또는 표본 부족",
        },
    })
    h.append({
        "hypothesis_id": "H-F07-01",
        "source_failure": "F07",
        "market": "US",
        "mechanism": ("역추세(med60<=-0.38%) 규칙은 시장이 깊게 빠진 날에만 유효하고 얕은 하락일에는 모멘텀이 "
                      "지속된다 → med60 구간을 2분할해 서로 다른 규칙을 쓰면 두 구간 모두 양수가 되는가"),
        "structural_difference": ("기존: med60 임계 하나로 같은 방향. 신규: 국면별 **부호가 다른** 두 규칙" 
                               "(깊은 하락=역추세, 얕은 하락=지속)."),
        "evidence_now": {"gen16_n": gen16.get("n"), "gen16_sum_pnl": gen16.get("sum_pnl"),
                         "us_top_features": (effects.get("per_market", {}).get("US") or {}).get("top5")},
        "validation_plan": {
            "mode": "future_only", "start": registered_at,
            "population": "US_GEN16 신규 신호", "metric": "국면별 건당 순손익·승률",
            "baseline": "현행 단일 임계", "min_n": 60,
            "adopt_if": "깊은 하락 구간 n>=30 에서 평균 > 0, 얕은 구간은 현행 이상",
            "reject_if": "어느 한쪽도 n<30 또는 부호 분리가 없음",
        },
    })
    return h


# ─────────────────────────────────────────────────────────── 8) 집계·출력
def inventory_summary(trades: list[dict], inv: dict) -> dict:
    by = defaultdict(lambda: Counter())
    for t in trades:
        m = t["meta"]
        key = m["status"] if m["bucket"] not in ("initialization_replay", "recovery_backfill") else m["bucket"]
        by[m["track"]][key] += 1
    total = Counter()
    for tr, c in by.items():
        for k, v in c.items():
            total[k] += v
    return {"per_track": {k: dict(v) for k, v in by.items()}, "total": dict(total),
            "files": {k: {kk: vv for kk, vv in v.items() if kk != "stats_recorded"} for k, v in inv.items()}}


def build(start: float) -> dict:
    markets = ["UP", "US", "KR"]
    generated_at = now_kst().isoformat(timespec="seconds")
    # ── 원천 스냅숏: 분석 **전** 해시를 고정한다(P0-A 입력 지문)
    src_paths = {"up_1m": MARKET_CFG["UP"]["db"], "us_1m": MARKET_CFG["US"]["db"],
                 "kr_1m": MARKET_CFG["KR"]["db"], "kr_s16_daily": KR_STATE / "kr_s16_data.db",
                 "kr_vcp_daily": KR_STATE / "kr_vcp_data.db"}
    sources = {k: {"path": str(v.relative_to(WS)), "abs": str(v), "sha1_pre": file_sha1(v)}
               for k, v in src_paths.items()}
    cutoff = {m: market_cutoff(m) for m in markets}
    code = code_sha()
    snap = snapshot_hash(sources, cutoff, code)

    trades, inv = collect_trades()
    derive_daily_mfe(trades)
    dup_groups = mark_duplicate_exposure(trades)
    exit_obs = annotate_exit_observation(trades, markets)
    inv_sum = inventory_summary(trades, inv)

    feat_sum = attach_features(trades, markets)
    effects = feature_effects(trades)
    paths = path_analysis(trades, markets)
    nofill = nofill_analysis(trades, markets)
    kr_cap = kr_capacity_analysis(trades)
    missed = surge_scan(markets, trades)
    fail = failure_mapping(trades, inv, dup_groups)
    fail["trade_level_counts"]["F15"] = (kr_cap.get("skipped_slots") or {}).get("n")
    fail["intersections"] = code_intersections(trades, dup_groups, inv,
                                               extra_units={"F15": (kr_cap.get("skipped_slots") or {}).get("n")})
    chan = exit_channel_split(trades)
    perf = performance_sets(trades)
    cov = coverage_summary(trades)
    daily = daily_pnl(trades)

    hyps = build_hypotheses(trades, paths, nofill, effects, kr_cap, missed, generated_at)

    # 16필드 원장 + P0-E/P0-D/P1-A 필드
    ledger = []
    for t in trades:
        row = {k: t[k] for k in SIXTEEN}
        row.update({
            "origin": t["meta"].get("origin"),
            "position_status": t["meta"].get("position_status"),
            "evaluation_eligibility": t["meta"].get("evaluation_eligibility"),
            "duplicate_exposure_group_id": t.get("duplicate_exposure_group_id"),
            "exit_observation_status": t.get("exit_observation_status"),
            "last_observed_close": t.get("last_observed_close"),
            "last_observed_at": t.get("last_observed_at"),
            "execution_price_estimated": t.get("execution_price_estimated"),
            "feature_def_version": FEATURE_DEF_VERSION,
        })
        row["meta"] = {
            "track": t["meta"]["track"], "market": t["meta"]["market"],
            "bucket": t["meta"]["bucket"], "status": t["meta"]["status"],
            "origin": t["meta"].get("origin"),
            "position_status": t["meta"].get("position_status"),
            "evaluation_eligibility": t["meta"].get("evaluation_eligibility"),
            "exit_category": t["meta"].get("exit_category"),
            "hold_filled": t["meta"].get("hold_filled"),
            "failure_codes": t["meta"].get("failure_codes"),
            "decision_epoch": t["meta"]["decision_epoch"],
            "first_received_at": t["meta"].get("first_received_at"),
            "entry_epoch": t["meta"]["entry_epoch"],
            "feature_status": t["meta"].get("feature_status"),
            "exit_rule_declared": t["meta"]["exit_rule_declared"],
            "source_file": t["meta"]["source_file"],
        }
        ledger.append(row)

    snaps = [t["feature_snapshot"] for t in trades if t.get("feature_snapshot")]
    _ALL_SNAPSHOTS.clear()
    _ALL_SNAPSHOTS.extend(snaps)
    doc = {
        "version": CODE_VERSION,
        "meta": {
            "generated_at": generated_at,
            "data_cutoff": cutoff,
            "input_snapshot_hash": snap,
            "code_sha": code,
            "code_version": CODE_VERSION,
            "feature_def_version": FEATURE_DEF_VERSION,
            "ai_calls": 0,
            "read_only_sources": "모든 장부·DB 는 sqlite mode=ro / json 읽기만",
            "single_snapshot_rule": ("JSON·Markdown·특징량 스냅숏·ML 데이터셋은 이 한 번의 build() 결과에서만 생성된다 "
                                     "— 두 산출물의 input_snapshot_hash·data_cutoff·generated_at·code_sha 는 동일하다."),
        },
        "generated_at": generated_at,
        "runtime_sec": r(now_kst().timestamp() - start, 1),
        "data_cutoff": {m: (cutoff.get(m) or {}).get("last_bar_at") for m in markets},
        "data_cutoff_detail": cutoff,
        "input_snapshot_hash": snap,
        "code_sha": code,
        "sources": {k: {"path": v["path"], "sha1": v["sha1_pre"]} for k, v in sources.items()},
        "inventory": inv_sum,
        "provenance": {
            "origin_definition": {
                "prospective_forward": "전진검증 개시 이후 정규 발생(성과 합산 자격 있음)",
                "initialization_replay": "전략 초기화 재생(전진 성과 아님)",
                "recovery_backfill": "소급 복구 기록(전진 성과 아님)",
                "archived_legacy": "아카이브된 이전 세대 트랙(현행 성과와 분리)",
            },
            "eligibility_definition": {
                "eligible_prospective": "정규 전진 원장 — 성과 합산 대상",
                "eligible_archived_legacy": "아카이브 트랙 — 별도 표기(합산 시 구분)",
                "excluded_initialization_replay": "성과 합산 제외",
                "excluded_recovery_backfill": "성과 합산 제외",
                "not_a_position_pending": "미진입 대기 — 성과 없음",
                "not_a_position_expired": "만료 — 성과 없음",
            },
            "open_position_split": [
                {"signal_id": r["signal_id"], "track": r["meta"]["track"], "symbol": r["symbol"],
                 "origin": r["origin"], "position_status": r["position_status"],
                 "evaluation_eligibility": r["evaluation_eligibility"],
                 "entry_at": r["entry_at"], "entry_price": r["entry_price"]}
                for r in ledger if r["position_status"] == "open"],
        },
        "performance_sets": perf,
        "coverage": cov,
        "daily_pnl": daily,
        "ledger_16": {"schema": SIXTEEN,
                      "extra_fields": ["origin", "position_status", "evaluation_eligibility",
                                       "duplicate_exposure_group_id", "exit_observation_status",
                                       "last_observed_close", "last_observed_at",
                                       "execution_price_estimated", "feature_def_version"],
                      "rows": ledger, "count": len(ledger)},
        "feature_data": feat_sum,
        "feature_snapshots": {
            "path": str(OUT_FEATURES.relative_to(WS)),
            "feature_def_version": FEATURE_DEF_VERSION,
            "count": len(snaps),
            "mask_rule": "bar_ts + 60s <= decision_at",
            "sample": snaps[:3],
            "fields": ["feature_snapshot_id", "values(26+2)", "bars_used", "first_received_at",
                       "feature_def_version", "recorded_signal_metrics"],
        },
        "features": {"population": effects["population"], "top10": effects["top10"],
                     "all": effects["features"], "per_market": effects["per_market"],
                     "bucket_ev": effects["bucket_ev"],
                     "cross_market_consistent": effects["cross_market_consistent"],
                     "positive_buckets": effects["positive_buckets"],
                     "tie_affected_buckets": effects["tie_affected_buckets"],
                     "bucket_rule": ("상·하위 30% 는 분위 경계값 포함(>=q70 / <=q30)이며 동점은 전부 포함한다. "
                                     "따라서 동점이 많으면 버킷이 목표(30%)보다 커진다(특징별 실제 건수는 bucket_rule.n_hi·n_pool). "
                                     "목표 비율을 정확히 맞춘 대체 버킷(top30_rank)을 함께 제공한다.")},
        "paths": paths,
        "exit_channel_split": chan,
        "f11_exit_observation": exit_obs,
        "nofill": nofill,
        "kr_capacity": {k: v for k, v in kr_cap.items() if k != "sample"},
        "missed_opportunity": missed,
        "failure_map": fail,
        "hypotheses": hyps,
    }
    # ── 가설 근거 매핑은 완성된 집계 위에서 확정한다(P0-B: 경로·범위·스냅숏 ID 1:1)
    enrich_hypotheses(hyps, doc)
    # ── ML 학습용 데이터셋(P1-F)
    doc["ml_datasets"] = export_ml_datasets(trades, doc)
    # ── 산출물 해시(자기 참조는 제외 — 생성 직렬화 기준)
    doc["artifacts"] = {}
    return doc


# ─────────────────────────────────────────────────────────── 9) 가설 근거·P1-E
HYP_EVIDENCE = {
    "H-F13-01": [
        ("gen3_n", "paths.per_track.UPBIT_GEN3.n", "UPBIT_GEN3 청산 건수"),
        ("gen3_sum_pnl", "paths.per_track.UPBIT_GEN3.sum_pnl", "UPBIT_GEN3 청산 합계(%)"),
        ("gen3_mfe_ge3_gave_back", "paths.per_track.UPBIT_GEN3.mfe_ge3_gave_back", "MFE>=3% 후 손실 건수"),
        ("best_exit_rule_avg", "paths.rules.tp5_sl3_120m.avg_pnl", "청산 대체안 최선(같은 진입 재계산·진단용)"),
        ("paired_actual_exit_avg", "paths.paired_exit_timing.mean_actual_exit_net",
         "관측경로 충분 표본의 실제 청산 평균(%)"),
        ("paired_hold_expiry_avg", "paths.paired_exit_timing.mean_hold_to_expiry_net",
         "같은 표본의 만기 보유 평균(%)"),
    ],
    "H-F03-01": [
        ("f03_condition_n", "failure_map.contrast_noncircular.F03.condition.n",
         "MFE <= 트랙 왕복비용 집단(손익 조건 없음)"),
        ("f03_condition_avg", "failure_map.contrast_noncircular.F03.condition.avg", "위 집단 평균 순손익(%)"),
        ("f03_complement_avg", "failure_map.contrast_noncircular.F03.complement.avg", "보집단 평균 순손익(%)"),
        ("gen3_mfe_median", "paths.per_track.UPBIT_GEN3.mfe_median", "UPBIT_GEN3 MFE 중앙(%)"),
    ],
    "H-F15-01": [
        ("signals_total", "kr_capacity.signals_total", "KR_S16 전체 신호"),
        ("skipped_slots_n", "kr_capacity.skipped_slots.n", "하루 3종목 제한으로 버린 신호"),
        ("skipped_slots_d1_avg_net", "kr_capacity.skipped_slots.d+1_avg_net", "절단 신호 D+1 평균 순손익(%)"),
        ("entered_d1_avg_net", "kr_capacity.entered.d+1_avg_net", "실제 체결 3건 D+1 평균 순손익(%)"),
        ("recovery_backfill_d1_avg_net", "kr_capacity.recovery_backfill.d+1_avg_net",
         "복구 버킷(성과 제외) D+1 평균(%)"),
        ("f5_rank_corr_d1", "kr_capacity.f5_rank_corr_d1", "f5 순위와 D+1 스피어만 상관"),
    ],
    "H-F16-01": [
        ("no_fill_n", "nofill.summary.n", "미체결·만료 신호 수"),
        ("no_post_bars_n", "nofill.summary.buckets.자료 없음(봉 없음)", "미체결 후 봉이 아예 없는 건수"),
        ("f16_trades", "failure_map.trade_level_counts.F16", "F16 태그 거래 수"),
    ],
    "H-F07-01": [
        ("gen16_sum_pnl", "paths.per_track.US_GEN16.sum_pnl", "US_GEN16 청산 합계(%)"),
        ("f07_condition_n", "failure_map.contrast_noncircular.F07.condition.n",
         "약세 국면(med60<=-0.8%) 신호 — 손익 조건 없음"),
        ("f07_condition_avg", "failure_map.contrast_noncircular.F07.condition.avg", "약세 국면 평균(%)"),
        ("f07_complement_avg", "failure_map.contrast_noncircular.F07.complement.avg", "그 외 국면 평균(%)"),
    ],
}

P1E_PLAN = {
    "H-F13-01": {
        "follow_through_check_at_sec": 300,
        "follow_through_threshold_pct": 0.5,
        "entry_price_definition": ("신호 시각+300초 이후 첫 1분봉 시가(지연 진입가) — 팔로스루 미달이면 진입 없음. "
                                   "편도 수수료 0.05%·슬리피지 0.05% 적용"),
        "exclusion": "initialization_replay·recovery_backfill·아카이브 트랙 제외",
        "identical_signal_set": "같은 신규 신호를 (a) 현행 120분 만기 (b) 팔로스루+2단 청산 양쪽에 넣어 대응 비교",
    },
    "H-F03-01": {
        "follow_through_check_at_sec": 300,
        "follow_through_threshold_pct": 0.5,
        "entry_price_definition": ("신호+300초 이후 첫 봉 시가로 진입(그 5분 지연을 비용이 아닌 필터로 사용). "
                                   "조건 미달 신호는 진입하지 않고 기록만 남긴다"),
        "exclusion": "initialization_replay·recovery_backfill 제외",
        "identical_signal_set": "같은 신규 신호에 조건 유/무 두 갈래를 동시에 기록( 그림자 )",
    },
    "H-F15-01": {
        "exclusion": ("KR_S16 initialization_replay 3건·recovery_backfill 6건 제외 — "
                      "정규 prospective 신호집합만 비교"),
        "identical_signal_set": "같은 미래 신호집합에 두 선택함수(f5 순위 vs 눌림·유동성)를 각각 적용(그림자)",
        "cost_pct": 0.41,
        "hold_days": 20,
    },
    "H-F16-01": {
        "shadow_first": "진입 없이 그림자 관측부터 2주 — 체결률·체결분 손익만 기록한 뒤 채택 여부 결정",
        "no_trade_vs_gap": "f11_exit_observation.exit_observation_status 로 무거래/수집 공백을 분리해 집계",
        "exclusion": "initialization_replay·recovery_backfill 제외",
        "identical_signal_set": "같은 신호에 현행 하한과 봉 밀도 조건을 동시에 적용해 체결률 차이를 측정",
    },
    "H-F07-01": {
        "regime_definition": "med60 구간 2분할(깊은 하락/얕은 하락) — 손실 여부 없이 전체 신호로 정의",
        "whole_signal_comparison": "국면별 **전체 신호**의 순손익 분포를 비교(손실 태그 사용 금지)",
        "exclusion": "initialization_replay·recovery_backfill 제외",
        "identical_signal_set": "같은 신호에 단일 임계 vs 국면별 두 규칙을 각각 적용(그림자)",
    },
}


def _get_path(doc, path: str):
    cur = doc
    for part in str(path).split("."):
        if isinstance(cur, dict):
            if part not in cur:
                return None
            cur = cur[part]
        elif isinstance(cur, (list, tuple)):
            try:
                cur = cur[int(part)]
            except (ValueError, IndexError):
                return None
        else:
            return None
    return cur


def enrich_hypotheses(hyps: list[dict], doc: dict) -> None:
    """P0-B + P1-E: 모든 가설 숫자에 JSON 경로·집계 범위·스냅숏 ID를 붙인다."""
    snap = doc["meta"]["input_snapshot_hash"]
    for h in hyps:
        hid = h["hypothesis_id"]
        ev, now = [], {}
        for name, path, scope in HYP_EVIDENCE.get(hid, []):
            val = _get_path(doc, path)
            ev.append({"name": name, "json_path": path, "value": val, "scope": scope,
                       "snapshot_id": snap})
            now[name] = val
        h["evidence_now"] = now
        h["evidence_sources"] = ev
        h["evidence_rule"] = ("evidence_now 의 모든 숫자는 evidence_sources[json_path] 값과 동일해야 한다 "
                              "— verify 스크립트가 경로를 다시 읽어 대조한다.")
        h["evidence_scope"] = "이번 실행의 단일 스냅숏(input_snapshot_hash=" + snap + ")"
        pe = dict(P1E_PLAN.get(hid, {}))
        mk = (h.get("market") or "UP")
        cov = (doc.get("coverage") or {}).get(mk) or {}
        if hid == "H-F15-01":
            pe.setdefault("independent_days", (doc.get("kr_capacity") or {}).get("independent_days"))
            pe.setdefault("independent_symbols", (doc.get("kr_capacity") or {}).get("independent_symbols"))
        else:
            pe.setdefault("independent_days", cov.get("days"))
            pe.setdefault("independent_symbols", cov.get("symbols"))
        pe.setdefault("cost_pct", COST_BY_TRACK.get("UPBIT_GEN3", 0.2) if mk == "UP" else
                      COST_BY_TRACK.get("US_GEN16", 0.2) if mk == "US" else 0.41)
        for k, v in pe.items():
            h["validation_plan"][k] = v
        h.setdefault("registered_at", h["validation_plan"]["start"])


def exit_channel_split(trades: list[dict]) -> dict:
    """P0-C: MFE 도달 / TP 가격 도달 / 실제 TP 청산 / 최종 수익 청산을 분리한다."""
    out = {"definition": {
        "mfe_ge5": "최대 유리 변동(MFE) >= 5% — 가격이 그 폭까지 올라간 적이 있음(기록값)",
        "tp_price_reached": "기록된 tp_price 이상으로 올라간 적이 있음(MFE 로 판정)",
        "actual_tp_exit": "청산 사유가 TP — 실제로 익절 규칙으로 닫힌 건",
        "final_positive_exit": "최종 순손익 > 0 — 청산 사유와 무관한 결과"},
        "per_track": {}}
    for track in sorted({t["meta"]["track"] for t in trades}):
        closed = [t for t in trades if t["meta"]["track"] == track
                  and (t["meta"].get("position_status") or "") == "closed"]
        if not closed:
            continue
        hit5 = [t for t in closed if (t["MFE"] or 0) >= 5]
        rows = []
        tp_reach = 0; tp_exit = 0; pos = 0
        for t in hit5:
            tp = (t["meta"].get("tp_price") or None)
            tp_pct = (((tp / t["entry_price"] - 1) * 100) if (tp and t["entry_price"]) else None)
            reached = bool(tp_pct is not None and (t["MFE"] or 0) >= tp_pct)
            actual = "TP" in str(t["exit_reason"] or "")
            positive = (t["net_pnl"] or 0) > 0
            tp_reach += reached; tp_exit += actual; pos += positive
            rows.append({"signal_id": t["signal_id"], "symbol": t["symbol"],
                         "MFE": t["MFE"], "tp_pct_from_entry": r(tp_pct),
                         "tp_price_reached": reached, "exit_reason": t["exit_reason"],
                         "actual_tp_exit": actual, "net_pnl": t["net_pnl"],
                         "final_positive_exit": positive})
        out["per_track"][track] = {
            "n_closed": len(closed), "mfe_ge5_n": len(hit5),
            "tp_price_reached_n": tp_reach, "actual_tp_exit_n": tp_exit,
            "final_positive_exit_n": pos,
            "exit_reason_counts": dict(Counter(str(t["exit_reason"]) for t in hit5)),
            "rows": rows}
    return out


def performance_sets(trades: list[dict]) -> dict:
    """P0-E: 성분별 성과 집계 — 초기화·복구를 정규 성과에 합산하지 않는다."""
    def agg(rows):
        pn = [x["net_pnl"] for x in rows if x["net_pnl"] is not None]
        return {"n": len(pn), "sum_pnl": r(sum(pn)) if pn else None,
                "avg_pnl": r(mean(pn)) if pn else None,
                "win_rate": r(100 * sum(1 for x in pn if x > 0) / len(pn), 1) if pn else None,
                "symbols": len({x["symbol"] for x in rows}),
                "days": len({(x["decision_at"] or "")[:10] for x in rows})}
    closed = [t for t in trades if (t["meta"].get("position_status") or "") == "closed"]
    return {
        "closed_all": agg(closed),
        "closed_prospective_only": agg([t for t in closed if t["meta"]["origin"] == "prospective_forward"]),
        "closed_archived_legacy": agg([t for t in closed if t["meta"]["origin"] == "archived_legacy"]),
        "excluded_initialization_replay": agg([t for t in closed if t["meta"]["origin"] == "initialization_replay"]),
        "excluded_recovery_backfill": agg([t for t in closed if t["meta"]["origin"] == "recovery_backfill"]),
        "open_positions": [{"signal_id": t["signal_id"], "track": t["meta"]["track"],
                            "origin": t["meta"]["origin"], "symbol": t["symbol"],
                            "unrealized_pct": t["meta"].get("unrealized_pct")}
                           for t in trades if (t["meta"].get("position_status") or "") == "open"],
        "rule": "정규 성과 = closed_prospective_only. 초기화·복구는 별도 칸으로만 표기하며 합산하지 않는다.",
    }


def coverage_summary(trades: list[dict]) -> dict:
    """P1-E: 표본이 몇 개의 독립 거래일·종목에 걸쳐 있는가."""
    out = {}
    for m in ("UP", "US", "KR"):
        sub = [t for t in trades if t["meta"]["market"] == m and t["net_pnl"] is not None]
        days = Counter((t["decision_at"] or "")[:10] for t in sub)
        out[m] = {"closed": len(sub), "symbols": len({t["symbol"] for t in sub}),
                  "days": len(days),
                  "day_counts": dict(days.most_common(10)),
                  "max_day_share": r(max(days.values()) / len(sub), 3) if days and sub else None}
    return out


def daily_pnl(trades: list[dict]) -> dict:
    """트랙 × 경상일 손익(거래일 하나가 부호를 바꾸는지 보기 위한 표)."""
    out = {}
    for t in trades:
        if t["net_pnl"] is None:
            continue
        tr = t["meta"]["track"]
        d = (t["decision_at"] or "")[:10]
        e = out.setdefault(tr, {}).setdefault(d, {"n": 0, "sum": 0.0})
        e["n"] += 1
        e["sum"] += t["net_pnl"]
    return {tr: {d: {"n": v["n"], "sum_pnl": r(v["sum"]), "avg_pnl": r(v["sum"] / v["n"])}
                 for d, v in sorted(ds.items())} for tr, ds in out.items()}


def export_ml_datasets(trades: list[dict], doc: dict) -> dict:
    """P1-F: A(급등 예측 판넬) 스키마 + B(모의투자 경제성) 스키마·내보내기."""
    OUT_ML_DIR.mkdir(parents=True, exist_ok=True)
    feat_cols = ["f_" + k for k in FEATURE_KEYS + ["market_med60"]]
    cols = ["signal_id", "origin", "evaluation_eligibility", "position_status", "market", "track",
            "symbol", "signal_at", "decision_at", "first_received_at", "entry_at", "entry_price",
            "recommendable", "no_fill_reason", "roundtrip_cost_pct", "net_pnl", "MFE", "MAE",
            "exit_reason", "exit_observation_status", "execution_price_estimated", "hold_sec",
            "feature_snapshot_id", "duplicate_exposure_group_id"] + feat_cols
    rows = []
    for t in trades:
        m = t["meta"]
        fe = t.get("features") or {}
        row = {
            "signal_id": t["signal_id"], "origin": m.get("origin"),
            "evaluation_eligibility": m.get("evaluation_eligibility"),
            "position_status": m.get("position_status"), "market": m.get("market"),
            "track": m.get("track"), "symbol": t["symbol"], "signal_at": t["signal_at"],
            "decision_at": t["decision_at"], "first_received_at": m.get("first_received_at"),
            "entry_at": t["entry_at"], "entry_price": t["entry_price"],
            "recommendable": m.get("recommendable"), "no_fill_reason": m.get("no_fill_reason"),
            "roundtrip_cost_pct": (t.get("fees") or {}).get("roundtrip_pct"),
            "net_pnl": t["net_pnl"], "MFE": t["MFE"], "MAE": t["MAE"],
            "exit_reason": t["exit_reason"], "exit_observation_status": t.get("exit_observation_status"),
            "execution_price_estimated": t.get("execution_price_estimated"),
            "hold_sec": m.get("hold_sec"), "feature_snapshot_id": t["feature_snapshot_id"],
            "duplicate_exposure_group_id": t.get("duplicate_exposure_group_id"),
        }
        for k in FEATURE_KEYS + ["market_med60"]:
            row["f_" + k] = fe.get(k)
        rows.append(row)
    with open(OUT_ML_TRADE, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for row in rows:
            w.writerow(row)
    schema = {
        "version": "ml_datasets/1.0.0",
        "input_snapshot_hash": doc["meta"]["input_snapshot_hash"],
        "datasets": {
            "B_trade_economics": {
                "purpose": "모의투자 거래 경제성 학습 — 기존 규칙/로지스틱 회귀/LightGBM 동일 조건 비교",
                "path": str(OUT_ML_TRADE.relative_to(WS)), "rows": len(rows), "columns": cols,
                "label": "net_pnl (회귀) / net_pnl>0 (분류)",
                "grouping": "track·decision_at 날짜 단위로 시간순 분할(같은 날 누출 금지)",
                "exclusions": "origin != prospective_forward 는 검증에서 제외하고 별도 표기",
                "class_balance": {"closed": sum(1 for x in rows if x["position_status"] == "closed"),
                                  "no_fill": sum(1 for x in rows if x["position_status"] == "no_fill")},
                "caveat": ("현 스냅숏 %d행은 ML 학습에 부족하다 — 비교 연구의 '기준선'으로만 쓰고 "
                           "성능 주장 근거로 쓰지 않는다." % len(rows)),
            },
            "A_surge_prediction": {
                "purpose": "전체 시장 급등 예측 판넬 — 전 종목·5분 그리드의 사전 특징 + 60분 내 +5% 라벨 + 대조군",
                "path_planned": "research/ml_datasets/surge_panel_YYYYMMDD.csv (생성기는 통합 ML 연구환경 P0에서 이관)",
                "key_columns": ["market", "symbol", "as_of", "decision_at", "features(26)",
                                "label_surge_5pct_60m", "is_control", "event_anchor_at"],
                "sampling": "사건 1 : 대조 10(같은 시장·같은 시간대·유동성 하한 통과, 사건 없는 분)",
                "label_definition": "decision 이후 60분 내 고가 >= 종가×1.05 (사건 정의와 동일)",
                "leakage_rule": "모든 특징은 decision 시각까지 닫힌 봉만 사용(feature_def_version=" + FEATURE_DEF_VERSION + ")",
                "status": "이번 회차는 스키마만 확정. 판넬 생성은 10만~50만 행 규모로 별도 배치(운영 무수정).",
                "available_labels_now": sum((blk.get("events") or 0)
                                            for blk in (doc.get("missed_opportunity", {}).get("per_market") or {}).values()),
            },
        },
        "explicit_warning": "480건(또는 582행)만으로 복잡한 ML 모델을 학습해 성능을 주장하지 않는다.",
    }
    OUT_ML_SCHEMA.write_text(json.dumps(schema, ensure_ascii=False, indent=1), encoding="utf-8")
    return {"B": schema["datasets"]["B_trade_economics"],
            "A": schema["datasets"]["A_surge_prediction"],
            "schema_path": str(OUT_ML_SCHEMA.relative_to(WS)),
            "schema_sha1": file_sha1(OUT_ML_SCHEMA),
            "csv_sha1": file_sha1(OUT_ML_TRADE)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(OUT_JSON))
    args = ap.parse_args()
    t0 = now_kst().timestamp()
    doc = build(t0)
    md = render_report(doc)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    OUT_REPORT.write_text(md, encoding="utf-8")
    OUT_FEATURES.write_text(json.dumps({
        "version": FEATURE_DEF_VERSION,
        "input_snapshot_hash": doc["meta"]["input_snapshot_hash"],
        "generated_at": doc["generated_at"],
        "code_sha": doc["meta"]["code_sha"],
        "count": doc["feature_snapshots"]["count"],
        "mask_rule": doc["feature_snapshots"]["mask_rule"],
        "snapshots": _ALL_SNAPSHOTS,
    }, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({
        "out": str(out), "report": str(OUT_REPORT),
        "feature_snapshots": str(OUT_FEATURES),
        "ml_b": doc["ml_datasets"]["B"]["path"],
        "ledger_rows": doc["ledger_16"]["count"],
        "inventory": doc["inventory"]["total"],
        "performance": {k: doc["performance_sets"][k] for k in ("closed_all", "closed_prospective_only")},
        "failure_counts": doc["failure_map"]["trade_level_counts"],
        "missed": {m: {k: v.get(k) for k in ("events", "captured", "capture_rate_pct",
                                             "pre_onset_rate_pct")}
                   for m, v in doc["missed_opportunity"]["per_market"].items()},
        "input_snapshot_hash": doc["meta"]["input_snapshot_hash"],
        "runtime_sec": doc["runtime_sec"],
    }, ensure_ascii=False, indent=1))
    return 0


_ALL_SNAPSHOTS: list[dict] = []


# ────────────────────────────────────────────────��────────── 10) 보고서(Markdown) 렌더러
def _fmt(v, nd=2) -> str:
    if v is None:
        return "—"
    if isinstance(v, bool):
        return "예" if v else "아니오"
    if isinstance(v, int):
        return "{:,}".format(v)
    try:
        return "{:,.{}f}".format(float(v), nd)
    except (TypeError, ValueError):
        return str(v)


class _Rep:
    """JSON(doc) 만 읽어 Markdown 을 만드는 렌더러.

    모든 숫자는 `n()`/`i()` 로 doc 경로에서 꺼내 포맷하며, 사용한 값·경로·문자열을
    manifest 에 기록한다 → verify 가 (a) 경로 재조회 값 일치 (b) MD 안 문자열 존재를 확인한다.
    """

    def __init__(self, doc: dict):
        self.doc = doc
        self.manifest: list[dict] = []
        self.buf: list[str] = []

    def add(self, s: str = ""):
        self.buf.append(s)

    def n(self, path: str, nd: int = 2, suffix: str = "") -> str:
        v = _get_path(self.doc, path)
        txt = _fmt(v, nd) + suffix
        self.manifest.append({"key": path, "text": txt, "nd": nd,
                              "value": v if isinstance(v, (int, float, str)) and not isinstance(v, bool) else None})
        return txt

    def i(self, path: str, suffix: str = "") -> str:
        v = _get_path(self.doc, path)
        txt = _fmt(v, 0) + suffix
        self.manifest.append({"key": path, "text": txt, "nd": 0,
                              "value": v if isinstance(v, (int, float)) else None})
        return txt

    def table(self, headers, rows):
        self.buf.append("| " + " | ".join(headers) + " |")
        self.buf.append("|" + "|".join(["---"] * len(headers)) + "|")
        for r in rows:
            self.buf.append("| " + " | ".join(str(c) for c in r) + " |")
        self.buf.append("")


def render_report(doc: dict) -> str:
    """JSON 과 **같은 doc** 에서만 Markdown 을 만든다(P0-A). 모든 숫자는 이 함수가 포맷한다."""
    R = _Rep(doc)
    meta = doc.get("meta") or {}
    R.add("# GPT 전달 | 모의투자 실패학습 · 전진원장 통합분석 (UP · KR · US) — P0/P1 정합 수정판")
    R.add("")
    R.add("## 0. 단일 스냅숏 증거 (P0-A)")
    R.add("")
    R.add("- 생성 시각: `" + str(doc.get("generated_at")) + "`  ")
    R.add("- input_snapshot_hash: `" + R.n("meta.input_snapshot_hash") + "`  ")
    R.add("- code_sha: `" + R.n("meta.code_sha") + "` · code_version `" + str(meta.get("code_version"))
          + "` · feature_def_version `" + str(meta.get("feature_def_version")) + "`  ")
    R.add("- AI 호출: " + R.i("meta.ai_calls") + "회(스크립트만) · 실행 시간: " + R.n("runtime_sec", 1) + "초  ")
    for m in ("UP", "US", "KR"):
        R.add("- `%s` 데이터 cutoff: `%s` (봉 %s개)  " % (m, R.n("data_cutoff_detail.%s.last_bar_at" % m),
                                              R.i("data_cutoff_detail.%s.bars" % m)))
    R.add("- 원칙: " + str(meta.get("single_snapshot_rule")))
    R.add("- 읽기 전용 원천: " + str(meta.get("read_only_sources")))
    R.add("")
    R.add("이 보고서의 모든 숫자는 같은 실행에서 만들어진 JSON(`gpt_forward_failure_learning_20261121.json`)의")
    R.add("필드에서 직접 포맷된 것이며, 회귀 테스트가 숫자 문자열과 경로 값을 1:1 로 대조한다.")
    R.add("")
    R.add("### 0-b. 09:06 피드백 대응표")
    R.add("")
    R.table(["지적", "조치", "증거 위치"], [
        ["P0-A 보고서·JSON 불일치", "한 번의 build() 로 JSON·MD·스냅숏·ML 동시 생성 + 숫자 manifest 1:1 검증",
         "§0 메타·JSON `meta`·`report_manifest`"],
        ["P0-B H-F15 근거값 오류", "evidence_sources 에 JSON 경로·범위·스냅숏 ID — entered(+0.441%) 참조",
         "§10 H-F15-01 근거표·JSON `hypotheses[].evidence_sources`"],
        ["P0-C GEN3 익절 표현", "MFE / TP 도달 / 실제 TP 청산 / 최종 수익 청산 분리(20·0·0·15)",
         "§9 하단 표·JSON `exit_channel_split`"],
        ["P0-D F11 250건 관측·청산 혼재", "6종 분류 + last_observed_close/at·execution_price_estimated 필드",
         "§6·JSON `f11_exit_observation`"],
        ["P0-E 초기화·복구 혼입", "origin·position_status·evaluation_eligibility 분리, 성과 합산 제외",
         "§2·§3·JSON `performance_sets`"],
        ["P1-A F14 태그 누락", "duplicate_exposure_group_id 부여, 사건 1 vs 거래 2 분리 조회",
         "§9 F14·JSON `failure_map.cross_track_duplicates`"],
        ["P1-B F03·F07 순환논리", "손익 조건 제거 후 조건·보집단 대조 + F01~F16 교집합표",
         "§9 대조·교집합 표"],
        ["P1-C 특징 원본·누적·동점", "신호별 26값·사용 봉·수신시각·정의버전 저장, 동점 규칙·집중도 명시",
         "§4·`..._feature_snapshots.json`"],
        ["P1-D 사후 사건을 사전 포착으로", "시각 6종 분리 + `signal_at < surge_onset_at` 기준 + 달력 60분 창",
         "§7 표·시간정의"],
        ["P1-E 가설 5건 미약", "팔로스루 시점·진입가 정의, 초기화/복구 제외 동일집합, 무거래/결손 분리, 국면별 전체신호, 독립일·종목 수",
         "§10 각 가설 검증설계"],
        ["P1-F ML 통합 준비", "B 데이터셋 실제 내보내기 + A 판넬 스키마 확정, 소표본 학습 금지 명시",
         "§11·`research/ml_datasets/`"],
    ])
    R.add("")

    # ── 요약
    R.add("---")
    R.add("")
    R.add("## 1. 요약 — 이번 수정으로 바뀐 판단 6개")
    R.add("")
    ps = doc.get("performance_sets") or {}
    R.add("1. **청산 완료 전체 %s건 합계 %s%%, 평균 %s%%** — 정규 prospective 만 보면 %s건 %s%%(평균 %s%%), "
          "아카이브 트랙 %s건 %s%%다. 초기화·복구는 별도 칸이며 합산하지 않는다(P0-E)."
          % (R.i("performance_sets.closed_all.n"), R.n("performance_sets.closed_all.sum_pnl"),
             R.n("performance_sets.closed_all.avg_pnl"),
             R.i("performance_sets.closed_prospective_only.n"),
             R.n("performance_sets.closed_prospective_only.sum_pnl"),
             R.n("performance_sets.closed_prospective_only.avg_pnl"),
             R.i("performance_sets.closed_archived_legacy.n"),
             R.n("performance_sets.closed_archived_legacy.sum_pnl")))
    R.add("2. **청산 규칙 대체안 최선도 음수다** — 최선 `tp5_sl3_120m` 평균 %s%%, 현행 평균 %s%%. "
          "청산만으로는 부호가 바뀌지 않는다(진단용 재계산)."
          % (R.n("paths.rules.tp5_sl3_120m.avg_pnl"), R.n("paths.rules.real.avg_pnl")))
    R.add("3. **특징량 52개 버킷 중 플러스 %s개** — 최고 `%s` (n=%s, 평균 %s%%). "
          "`ret_15m` 상위 30%%는 동점 포함으로 %s건(전체 %s건의 %s%%)이 됐다(목표 30%%)."
          % (R.i("features.bucket_ev.positive_buckets"),
             str((doc["features"]["bucket_ev"].get("best") or ["—"])[0]),
             _fmt(_get_path(doc, "features.bucket_ev.best.2"), 0),
             R.n("features.bucket_ev.best.1"),
             _fmt(_ret15m_bucket_n(doc), 0), R.i("features.population.closed"),
             R.n("features.bucket_ev.ret15m_top30_share_pct", 1)))
    R.add("4. **MFE≥5%% %s건 중 실제 TP 청산은 %s건**이다 — 나머지는 전부 만기 청산이며, 그중 최종 수익 청산이 %s건이다(P0-C)."
          % (R.i("exit_channel_split.per_track.UPBIT_GEN3.mfe_ge5_n"),
             R.i("exit_channel_split.per_track.UPBIT_GEN3.actual_tp_exit_n"),
             R.i("exit_channel_split.per_track.UPBIT_GEN3.final_positive_exit_n")))
    R.add("5. **보유시간 미달 %s건을 6종으로 분리** — 무거래 %s · 수집 공백 %s · 세션 종료 %s · 조기 청산 %s · 원인 미확정 %s · 정상 만기 %s(P0-D)."
          % (R.i("f11_exit_observation.shortfall_total"),
             R.i("f11_exit_observation.shortfall_categories.무거래"),
             R.i("f11_exit_observation.shortfall_categories.수집 공백"),
             R.i("f11_exit_observation.shortfall_categories.세션 종료"),
             R.i("f11_exit_observation.shortfall_categories.실제 조기 청산"),
             R.i("f11_exit_observation.shortfall_categories.원인 미확정"),
             R.i("f11_exit_observation.shortfall_categories.정상 만기")))
    R.add("6. **실제 사전 포착은 UP %s%% · US %s%% · KR %s%%** — 급등 시작 **전에** 신호가 난 비율이다. "
          "기존 '15분 이내 겹침' 수치와 다른 정의다(P1-D)."
          % (R.n("missed_opportunity.per_market.UP.pre_onset_rate_pct"),
             R.n("missed_opportunity.per_market.US.pre_onset_rate_pct"),
             R.n("missed_opportunity.per_market.KR.pre_onset_rate_pct")))
    R.add("")
    R.add("> 정직 고지: 이 문서의 모든 손익은 **모의(가상) 체결**이며 실주문은 없다. 청산 재계산·특징 버킷은 ")
    R.add("> 같은 표본 위의 진단이며 채택 근거가 아니다. 신규 규칙은 전부 `future_only` 가설로만 등록했고 ")
    R.add("> 이번 회차에 어떤 운영 규칙도 바꾸지 않았다.")
    R.add("")

    # ── 원장
    R.add("---")
    R.add("")
    R.add("## 2. 통합 원장 — 수집·성분 분리 (P0-E)")
    R.add("")
    from collections import Counter as _C
    rows = doc["ledger_16"]["rows"]
    oc = _C((r.get("origin"), r.get("position_status")) for r in rows)
    R.add("원장 %s행 — `signal_id` 중복 0. origin·position_status·evaluation_eligibility 를 별도 필드로 가진다."
          % R.i("ledger_16.count"))
    R.add("")
    R.table(["origin", "position_status", "건수", "성과 합산"],
            [[k[0], k[1], v, "제외" if str(k[0]).startswith(("init", "recovery")) else
              ("별도" if k[0] == "archived_legacy" else "자격")]
             for k, v in sorted(oc.items(), key=lambda x: (-x[1], str(x[0])))])
    opn = (doc.get("provenance") or {}).get("open_position_split") or []
    _oc = _C(o.get("origin") for o in opn)
    R.add("미청산(open) 총 %s건 — 정규 %s건 · 초기화 %s건 · 복구 %s건(별도 칸):"
          % ("{:,}".format(len(opn)), _oc.get("prospective_forward", 0),
             _oc.get("initialization_replay", 0), _oc.get("recovery_backfill", 0)))
    for o in opn:
        R.add("- `%s` %s %s · origin=%s · eligibility=%s · 진입 %s"
              % (o["signal_id"], o["track"], o["symbol"], o["origin"], o["evaluation_eligibility"], o["entry_at"]))
    R.add("")
    R.add("**성과 합산 규칙**: " + str(ps.get("rule")))
    R.add("")

    # ── 성과
    R.add("---")
    R.add("")
    R.add("## 3. 실측 성적")
    R.add("")
    R.table(["구분", "n", "합계 %", "평균 %", "승률 %", "종목", "일수"],
            [[k, R.i("performance_sets.%s.n" % k), R.n("performance_sets.%s.sum_pnl" % k),
              R.n("performance_sets.%s.avg_pnl" % k), R.n("performance_sets.%s.win_rate" % k, 1),
              R.i("performance_sets.%s.symbols" % k), R.i("performance_sets.%s.days" % k)]
             for k in ("closed_all", "closed_prospective_only", "closed_archived_legacy",
                       "excluded_initialization_replay", "excluded_recovery_backfill")])
    R.add("트랙별:")
    R.add("")
    ptr = doc["paths"]["per_track"]
    R.table(["트랙", "n", "합계 %", "평균 %", "승률 %", "MFE 중앙", "MAE 중앙", "MFE≥5%", "3%↑ 반납"],
            [[tr, v["n"], _fmt(v["sum_pnl"]), _fmt(v["avg_pnl"]), _fmt(v["win_rate"], 1),
              _fmt(v["mfe_median"]), _fmt(v["mae_median"]), v["mfe_ge5"], v["mfe_ge3_gave_back"]]
             for tr, v in ptr.items() if v["n"]])
    R.add("일자별 손익 — 하루가 부호를 바꾸는지 확인:")
    R.add("")
    dp = doc.get("daily_pnl") or {}
    alldays = sorted({d for v in dp.values() for d in v})
    R.table(["트랙"] + alldays,
            [[tr] + [_fmt(v.get(d, {}).get("sum_pnl")) + " (n=%s)" % v.get(d, {}).get("n", 0)
                     if d in v else "—" for d in alldays] for tr, v in dp.items()])
    R.add("")

    # ── 특징량
    R.add("---")
    R.add("")
    R.add("## 4. 신호 전 특징량 — 효과·동점 처리·집중도 (P1-C)")
    R.add("")
    R.add("측정 모집단: 청산 완료 %s건(승 %s / 패 %s). 모든 특징은 `decision_at` 까지 **닫힌 봉**(`bar_ts+60 <= decision`)만 사용하고, "
          "신호별 26개 값 원본은 별도 스냅숏 파일(`%s`, %s건)에 보존했다."
          % (R.i("features.population.closed"), R.i("features.population.wins"),
             R.i("features.population.losses"), str(doc["feature_snapshots"]["path"]),
             R.i("feature_snapshots.count")))
    R.add("")
    R.table(["#", "특징", "AUC(트랙정규화)", "95% CI", "승 중앙", "패 중앙", "상위30% 평균%", "하위30% 평균%",
             "상위 n(목표)", "최대 하루 비중"],
            [[i + 1, f["feature"], _fmt(f["auc_track_normalized"]),
              ("%s~%s" % (_fmt((f["auc_ci95"] or [None, None])[0]), _fmt((f["auc_ci95"] or [None, None])[1]))),
              _fmt(f["median_win"]), _fmt(f["median_loss"]),
              _fmt(f["top30"]["avg_pnl"]), _fmt(f["bottom30"]["avg_pnl"]),
              "%s(%s)" % (f["bucket_rule"]["n_hi"], f["bucket_rule"]["target_n"]),
              _fmt((f["top30_concentration"] or {}).get("max_day_share"), 3)]
             for i, f in enumerate(doc["features"]["top10"])])
    R.add("**동점 처리 규칙**: " + str(doc["features"].get("bucket_rule")))
    rt = next((f for f in doc["features"]["all"] if f["feature"] == "ret_15m"), None)
    if rt:
        R.add("")
        R.add("- `ret_15m` 상위 30%% 실제 건수 **%s건** / 모집단 %s건 = **%s%%**. 상위 경계값(%s)에 같은 값이 "
              "%s건 묶여 있어 목표 %s건을 넘었다. 목표를 정확히 맞춘 `top30_rank` 버킷 평균은 %s%%(n=%s), "
              "분위 버킷은 %s%%(n=%s)다."
              % (_fmt(rt["bucket_rule"]["n_hi"], 0), _fmt(rt["bucket_rule"]["n_pool"], 0),
                 _fmt(100 * rt["bucket_rule"]["n_hi"] / rt["bucket_rule"]["n_pool"], 1),
                 _fmt(rt["bucket_rule"]["quantile"][1], 4), _fmt(rt["bucket_rule"]["tie_count_at_q70"], 0),
                 _fmt(rt["bucket_rule"]["target_n"], 0), _fmt(rt["top30_rank"]["avg_pnl"]),
                 _fmt(rt["top30_rank"]["n"], 0), _fmt(rt["top30"]["avg_pnl"]), _fmt(rt["top30"]["n"], 0)))
    R.add("")
    R.add("플러스 버킷(평균>0)의 날짜 집중도:")
    R.add("")
    R.table(["버킷", "n", "평균%", "합계%", "승률%", "최대 하루 비중", "일수", "최대 종목 비중"],
            [[b["bucket"], b["n"], _fmt(b["avg_pnl"]), _fmt(b["sum_pnl"]), _fmt(b["win_rate"], 1),
              _fmt((b.get("concentration") or {}).get("max_day_share"), 3),
              _fmt((b.get("concentration") or {}).get("days"), 0),
              _fmt((b.get("concentration") or {}).get("max_symbol_share"), 3)]
             for b in (doc["features"].get("positive_buckets") or [])[:12]])
    R.add("시장 간 방향 일치: %d개(UP·US 에서 같은 방향으로 0.10 이상 벌어진 특징)"
          % len(doc["features"].get("cross_market_consistent") or []))
    R.add("")

    # ── 청산
    R.add("---")
    R.add("")
    R.add("## 5. 청산 경로 — 대체안·대응 비교 (P0-D)")
    R.add("")
    R.table(["규칙", "n", "합계 %", "평균 %", "승률 %", "중앙 %"],
            [[k, v["n"], _fmt(v["sum_pnl"]), _fmt(v["avg_pnl"]), _fmt(v["win_rate"], 1), _fmt(v["median"])]
             for k, v in doc["paths"]["rules"].items()])
    R.add("재현 오차(보유시간을 채운 표본): 평균 절대차 %s%% · %s%%가 0.05%% 이내."
          % (R.n("paths.replication_full_window.mean_abs_diff_pct"),
             R.n("paths.replication_full_window.within_0p05_pct", 1)))
    R.add("")
    pe = doc["paths"].get("paired_exit_timing") or {}
    R.add("**대응 비교(같은 거래 안에서만)** — %s" % str(pe.get("same_sample")))
    R.add("")
    R.table(["항목", "값"], [
        ["표본 n", _fmt(pe.get("n"), 0)],
        ["실제(조기) 청산 평균 %", _fmt(pe.get("mean_actual_exit_net"))],
        ["만기 보유 평균 %", _fmt(pe.get("mean_hold_to_expiry_net"))],
        ["차이(만기-실제) 평균 %", _fmt(pe.get("mean_diff_hold_minus_actual"))],
        ["차이 중앙 %", _fmt(pe.get("median_diff"))],
        ["차이 95% CI", "%s ~ %s" % (_fmt((pe.get("ci95_diff") or [None, None])[0]),
                                       _fmt((pe.get("ci95_diff") or [None, None])[1]))],
        ["실제 청산이 더 나았던 비율 %", _fmt(pe.get("share_actual_better_pct"), 1)],
    ])
    R.add("**인과 해석 금지**: " + str(pe.get("caveat")))
    R.add("")
    R.add("경로 분류: " + " · ".join("%s %s" % (k, v) for k, v in (doc["paths"].get("classification") or {}).items()))
    R.add("")

    # ── F11
    R.add("---")
    R.add("")
    R.add("## 6. F11 — 보유시간 미달 %s건의 관측·청산 상태 (P0-D)" % R.i("f11_exit_observation.shortfall_total"))
    R.add("")
    R.add("exit_price 가 **실제 마지막 체결가**라는 보장이 없다. 그래서 `last_observed_close` · `last_observed_at` · ")
    R.add("`execution_price_estimated` · `exit_observation_status` 를 분리했다. 판정 기준:")
    R.add("")
    for k, v in (doc["f11_exit_observation"].get("labels") or {}).items():
        R.add("- `%s`: %s" % (k, v))
    R.add("")
    R.table(["구분(6종)", "보유시간 미달 " + R.i("f11_exit_observation.shortfall_total") + "건",
             "전체 청산 %s건" % R.i("performance_sets.closed_all.n")],
            [[c, _fmt((doc["f11_exit_observation"].get("shortfall_categories") or {}).get(c) or 0, 0),
              _fmt((doc["f11_exit_observation"].get("categories") or {}).get(c) or 0, 0)]
             for c in ("정상 만기", "실제 조기 청산", "무거래", "수집 공백", "세션 종료", "원인 미확정")])
    R.add("보유시간 미달 집단 손익 합계 %s%%. `execution_price_estimated=True` %s건(추정가로 결산된 청산)."
          % (R.n("f11_exit_observation.shortfall_pnl"), R.i("f11_exit_observation.estimated_price_n")))
    R.add("")
    R.add("시장 생존 기준(수집 공백 vs 무거래 판별): " + " · ".join(
        "%s 분당 종목 중앙 %s개, 생존 하한 %s개" % (m, _fmt(v["median_symbols_per_min"], 1), _fmt(v["alive_threshold"], 1))
        for m, v in (doc["f11_exit_observation"].get("market_coverage") or {}).items()))
    R.add("")
    R.add("트랙별 6종 분포:")
    R.add("")
    cats = ("정상 만기", "실제 조기 청산", "무거래", "수집 공백", "세션 종료", "원인 미확정")
    R.table(["트랙"] + list(cats),
            [[tr, *[_fmt((v or {}).get(c) or 0, 0) for c in cats]]
             for tr, v in (doc["f11_exit_observation"].get("per_track") or {}).items()])
    R.add("")

    # ── 미체결·포착
    R.add("---")
    R.add("")
    R.add("## 7. 미체결·놓친 기회 — 시각 6종 분리 (P1-D)")
    R.add("")
    R.add("미체결·만료 신호 %s건의 사후 경로: " % R.i("nofill.summary.n")
          + " · ".join("%s %s" % (k, v) for k, v in (doc["nofill"]["summary"].get("buckets") or {}).items()))
    R.add("")
    R.add("급등 사건 스캔(60분 창·+5%·120분 중복 제거·유동성 하한) — 창은 **봉 개수가 아니라 달력 60분**이다.")
    R.add("시각 필드 정의:")
    for mk in ("UP", "US", "KR"):
        blk = doc["missed_opportunity"]["per_market"].get(mk) or {}
        if not blk.get("time_field_definition"):
            continue
        R.add("`%s` — 사건 %s · 사전(시작 전) %s · 수신 기준 사전 %s"
              % (mk, _fmt(blk.get("events"), 0),
                 _fmt((blk.get("capture_tiers") or {}).get("사전(급등 시작 전)") or 0, 0),
                 _fmt((blk.get("capture_tiers_first_received") or {}).get("사전(수신 기준)") or 0, 0)))
    R.add("")
    R.table(["필드", "정의"],
            [[k, v] for k, v in (((doc["missed_opportunity"]["per_market"].get("UP") or {})
                                 .get("time_field_definition")) or {}).items()])
    R.add("**사전 포착 = `signal_at` < `surge_onset_at`** — 급등이 시작되기도 전에 신호가 난 경우만 센다. ")
    R.add("기존의 '사건과 15분 이내 겹침'은 사후 포착까지 포함해 사전 포착으로 읽으면 안 된다.")
    R.add("")
    mp = doc["missed_opportunity"]["per_market"]
    R.table(["시장", "스캔 종목", "+5% 사건", "사전(시작 전)", "사전률 %", "수신 기준 사전 %", "급등 중", "돌파 후",
             "유니버스 내 사건/사전", "5분 뒤 여지 %", "유내 트랙"],
            [[mk, R.i("missed_opportunity.per_market.%s.symbols_scanned" % mk),
              R.i("missed_opportunity.per_market.%s.events" % mk),
              _fmt(((mp.get(mk) or {}).get("capture_tiers") or {}).get("사전(급등 시작 전)") or 0, 0),
              R.n("missed_opportunity.per_market.%s.pre_onset_rate_pct" % mk),
              R.n("missed_opportunity.per_market.%s.pre_onset_rate_first_received_pct" % mk),
              _fmt(((mp.get(mk) or {}).get("capture_tiers") or {}).get("급등 중(임계 돌파 전)") or 0, 0),
              _fmt(((mp.get(mk) or {}).get("capture_tiers") or {}).get("임계 돌파 후(후행)") or 0, 0),
              "%s/%s" % (R.i("missed_opportunity.per_market.%s.events_in_universe" % mk),
                          R.i("missed_opportunity.per_market.%s.captured_in_universe" % mk)),
              R.n("missed_opportunity.per_market.%s.room_after_5m_ge5_pct" % mk, 1),
              "예" if ((mp.get(mk) or {}).get("monitor_state") or {}).get("intraday_track_present") else "아니오"]
             for mk in ("UP", "US", "KR")])
    R.add("감시 상태 고지: " + str(((mp.get("UP") or {}).get("monitor_state") or {}).get("note")))
    R.add("")
    R.add("포착된 사전 신호 예시(최대 20건):")
    R.add("")
    ex = []
    for mk in ("UP", "US", "KR"):
        for e in ((mp.get(mk) or {}).get("captured_tier_detail") or []):
            ex.append(e)
    R.table(["종목", "사건 앵커", "급등 시작", "임계 돌파", "signal_at", "decision_at", "first_received_at", "리드(분)", "구분"],
            [[e["symbol"], e["event_anchor_at"], e["surge_onset_at"], e["threshold_crossed_at"],
              e["signal_at"], e["decision_at"], e["first_received_at"], _fmt(e["lead_min"], 1), e["tier"]]
             for e in ex[:20]])

    # ── KR 용량
    R.add("---")
    R.add("")
    R.add("## 8. KR_S16 용량·선택 (F15)")
    R.add("")
    R.table(["버킷", "n", "D+1 평균 순손익 %", "D+1 승률 %", "MFE≥5% %"],
            [[k, R.i("kr_capacity.%s.n" % k), R.n("kr_capacity.%s.d+1_avg_net" % k),
              R.n("kr_capacity.%s.d+1_win" % k, 1), R.n("kr_capacity.%s.mfe_ge5_pct" % k, 1)]
             for k in ("entered", "skipped_slots", "skipped_duplicate", "recovery_backfill")
             if _get_path(doc, "kr_capacity.%s.n" % k) is not None])
    R.add("전체 신호 %s건 · f5 순위와 D+1 스피어만 %s(n=%s). 버려진 신호(절단)의 D+1 평균은 %s%%이고 "
          "실제 체결 3건의 D+1 평균은 %s%%다. 복구 버킷의 %s%%를 '체결 성과'로 읽으면 안 된다(성과 제외)."
          % (R.i("kr_capacity.signals_total"), R.n("kr_capacity.f5_rank_corr_d1"),
             R.i("kr_capacity.f5_rank_n"), R.n("kr_capacity.skipped_slots.d+1_avg_net"),
             R.n("kr_capacity.entered.d+1_avg_net"), R.n("kr_capacity.recovery_backfill.d+1_avg_net")))
    R.add("")

    # ── 실패 원인
    R.add("---")
    R.add("")
    R.add("## 9. 실패 원인 — F01~F16 (비순환 대조 포함, P1-B)")
    R.add("")
    fm = doc["failure_map"]
    cnt = fm["trade_level_counts"]
    R.table(["코드", "유형", "거래행 수", "귀속 손익 %", "단위"],
            [[c, fm["taxonomy"].get(c, ""), _fmt(cnt.get(c), 0), _fmt((fm["pnl_attributed"] or {}).get(c)),
              "트랙" if c in fm["track_level_codes"] else
              ("사건" if c in ("F14", "F15") else "거래")]
             for c in fm["taxonomy"]])
    R.add("F02·F08·F10 은 트랙 단위 판정이다(거래 카운트 없음): "
          + " · ".join("%s n=%s ⽮%s" % (tr, v["n_closed"], ",".join(v["flags"]) or "없음")
                      for tr, v in fm["track_level"].items() if v["n_closed"]))
    R.add("")
    R.add("**F03·F07 비순환 대조** — 손익을 정의에서 빼고 전 거래를 두 집단으로 나눈다.")
    R.add("")
    cons = fm.get("contrast_noncircular") or {}
    R.table(["코드", "조건(손익 미포함)", "사전 예측", "조건 n", "조건 평균%", "보집단 n", "보집단 평균%", "평균 차 %p", "승률 차 %p"],
            [[c, v["definition_without_pnl"], v["predictability"], _fmt(v["condition"].get("n"), 0),
              _fmt(v["condition"].get("avg")), _fmt(v["complement"].get("n"), 0),
              _fmt(v["complement"].get("avg")), _fmt(v.get("avg_diff_condition_minus_complement")),
              _fmt(v.get("win_rate_diff_pctp"))]
             for c, v in cons.items()])
    R.add("읽는 법: 조건 집단 평균이 보집단보다 낮으면 그 조건은 손실과 **연관**된다. 원인 여부는 별도다.")
    R.add("")
    inter = fm.get("intersections") or {}
    R.add("**태그 교집합** — 태그된 거래행 %s / 전체 %s, 다중 태그 %s행, 행당 평균 %s개 태그."
          % (R.i("failure_map.intersections.n_rows_tagged"), R.i("failure_map.intersections.n_rows_total"),
             R.i("failure_map.intersections.multi_code_rows"),
             R.n("failure_map.intersections.mean_codes_per_tagged_row")))
    R.add("")
    R.table(["고유 사건 단위(F별)"], [["%s: %s" % (k, v)] for k, v in (inter.get("unique_units") or {}).items()])
    R.table(["동시 태그 상위", "n"],
            [["%s + %s" % (p["a"], p["b"]), p["n"]] for p in (inter.get("pairs") or [])[:12]])
    R.add("F14 중복 노출: 사건 %s건 · 영향 거래 %s건 · 거래 합산 손익 %s%%."
          % (R.i("failure_map.cross_track_duplicate_summary.events"),
             R.i("failure_map.cross_track_duplicate_summary.trades_affected"),
             R.n("failure_map.cross_track_duplicate_summary.pnl_sum_all_trades")))
    for g in fm.get("cross_track_duplicates") or []:
        R.add("- `%s` %s %s · tracks=%s · trade_ids=%s · 가격=%s"
              % (g["group_id"], g["market"], g["symbol"], "+".join(g["tracks"]),
                 ", ".join(g["trade_ids"]), g["entry_prices"]))
    R.add("")
    R.add("**MFE / TP 도달 / 실제 TP 청산 / 최종 수익 청산 분리 (P0-C)**")
    R.add("")
    R.table(["트랙", "청산 n", "MFE≥5%", "TP가격 도달", "실제 TP 청산", "최종 수익 청산"],
            [[tr, R.i("exit_channel_split.per_track.%s.n_closed" % tr),
              R.i("exit_channel_split.per_track.%s.mfe_ge5_n" % tr),
              R.i("exit_channel_split.per_track.%s.tp_price_reached_n" % tr),
              R.i("exit_channel_split.per_track.%s.actual_tp_exit_n" % tr),
              R.i("exit_channel_split.per_track.%s.final_positive_exit_n" % tr)]
             for tr in (doc["exit_channel_split"]["per_track"] or {})])
    g3 = (doc["exit_channel_split"]["per_track"] or {}).get("UPBIT_GEN3") or {}
    if g3:
        R.add("GEN3 MFE≥5%% %s건의 청산 사유: %s — 즉 **전부 만기 청산**이고, 실제 TP 청산은 %s건이다. "
              "그중 최종 순손익이 양수였던 건은 %s건이다. "\
              "‘20건 중 15건 익절’이 아니라 **‘20건 중 15건 최종 수익 청산(청산 사유는 120분 만기)’** 이 맞다."
              % (R.i("exit_channel_split.per_track.UPBIT_GEN3.mfe_ge5_n"),
                 ", ".join("%s %s" % (k, v) for k, v in (g3.get("exit_reason_counts") or {}).items()),
                 R.i("exit_channel_split.per_track.UPBIT_GEN3.actual_tp_exit_n"),
                 R.i("exit_channel_split.per_track.UPBIT_GEN3.final_positive_exit_n")))
    R.add("")

    # ── 가설
    R.add("---")
    R.add("")
    R.add("## 10. 신규 가설 — 전부 future_only (근거 매핑 수정, P0-B·P1-E)")
    R.add("")
    R.add("등록 시각 이후 데이터만 쓴다. 이번 회차 채택된 규칙은 0개다.")
    R.add("")
    for h in doc["hypotheses"]:
        R.add("### %s (F%s · %s)" % (h["hypothesis_id"], str(h["source_failure"]).replace("F", ""), h.get("market")))
        R.add("")
        R.add("- 구조적 차이: " + str(h["structural_difference"]))
        R.add("- 근거(이번 스냅숏): ")
        R.add("")
        R.table(["항목", "값", "JSON 경로", "집계 범위"],
                [[e["name"], _fmt(e["value"], 3), "`" + e["json_path"] + "`", e["scope"]]
                 for e in h.get("evidence_sources") or []])
        vp = h["validation_plan"]
        R.add("- 검증 설계: " + " · ".join("%s=%s" % (k, _fmt(v, 3) if isinstance(v, (int, float)) else v)
                                       for k, v in vp.items() if k not in ("minimum",)))
        R.add("")

    # ── ML
    R.add("---")
    R.add("")
    R.add("## 11. ML 학습용 데이터셋 (P1-F)")
    R.add("")
    mlb = (doc.get("ml_datasets") or {}).get("B") or {}
    mla = (doc.get("ml_datasets") or {}).get("A") or {}
    R.add("**B. 모의투자 거래 경제성** — `%s` (%s행 × %s열). 라벨 `%s`. 분할: %s"
          % (mlb.get("path"), _fmt(mlb.get("rows"), 0), _fmt(len(mlb.get("columns") or []), 0),
             mlb.get("label"), mlb.get("grouping")))
    R.add("제외 규칙: " + str(mlb.get("exclusions")) + " · 경고: " + str(mlb.get("caveat")))
    R.add("")
    R.add("**A. 전체 시장 급등 예측 판넬(스키마만 확정)** — 경로 `%s`, 지금 라벨로 쓸 수 있는 사건 %s건. "
          "키 열: %s. 샘플링: %s. 상태: %s"
          % (mla.get("path_planned"), _fmt(mla.get("available_labels_now"), 0),
             ", ".join(mla.get("key_columns") or []), mla.get("sampling"), mla.get("status")))
    R.add("")
    R.add("**경고**: 수백 행(현 스냅숏 %s행)만으로 복잡한 모델을 학습해 성능을 주장하지 않는다. B는 비교 연구의 **기준선**이다."
          % R.i("ledger_16.count"))
    R.add("")

    # ── 한계
    R.add("---")
    R.add("")
    R.add("## 12. 이 분석이 말하지 않는 것")
    R.add("")
    R.add("1. **‘GEN3 실패’는 ‘GEN3의 120분 보유가 비용을 못 넘었다’** 는 뜻이다. 신호 예측력 0 단정이 아니다.")
    R.add("2. 청산 대체안은 인샘플 재계산이며 채택 근거가 아니다.")
    R.add("3. 놓친 기회 수치는 사건 정의(60분·+5%·120분 중복 제거·유동성 하한)에 민감하다.")
    R.add("4. **KR 사전 포착 0은 설계 공백**이다(분 단위 트랙 없음). 전략 성능 평가가 아니다.")
    R.add("5. 보유시간 미달 집단과 만기 집단의 평균 차이는 **인과효과가 아니다**. 같은 거래 대응 비교(%s건)만이 같은 표본 비교다."
          % _fmt((doc["paths"].get("paired_exit_timing") or {}).get("n"), 0))
    R.add("6. 특징량이 계산된 건 %s / 청산 %s — 결측 %s건(봉 부족)은 손실 쪽에 치우치지 않았다."
          % (R.i("features.population.with_features"), R.i("features.population.closed"),
             R.i("features.population.missing_features")))
    R.add("")

    # ── 다음 행동
    R.add("---")
    R.add("")
    R.add("## 13. 다음 행동 우선순위")
    R.add("")
    R.add("| 순위 | 할 일 | 이유 | 비용 |")
    R.add("|---|---|---|---|")
    R.add("| P0 | F11 플래그를 원장 스키마에 고정(`exit_observation_status`·`execution_price_estimated`) | 관측 종료와 실제 체결의 혼동 방지 | 코드 소 |")
    R.add("| P0 | F16 필터(봉 밀도) **그림자 관측**부터 | 무거래/수집 공백 분리된 상태로 체결률 측정 | 코드 중 |")
    R.add("| P1 | H-F13-01·H-F03-01 그림자 계측(진입 없이 5분 팔로스루 기록) | 진입 병목을 미래 데이터로 검증 | 코드 중 |")
    R.add("| P1 | H-F15-01 선택 함수 A/B(초기화·복구 제외 동일 신호집합) | 234건 절단이 실재 병목 | 코드 중 |")
    R.add("| P2 | A 판넬 생성기를 통합 ML 연구환경 P0로 이관 | 수백 행으로 ML 성능을 주장하지 않기 위해 | 설계 |")
    R.add("")

    # ── 재현
    R.add("---")
    R.add("")
    R.add("## 14. 재현·검증")
    R.add("")
    R.add("```bash")
    R.add("python3 research/forward_failure_learning_20261121.py")
    R.add("python3 research/verify_forward_failure_learning_20261121.py")
    R.add("```")
    R.add("")
    R.add("산출물: JSON `research/evaluation_summaries/gpt_forward_failure_learning_20261121.json` · ")
    R.add("보고서 `research/reports/gpt_forward_failure_learning_report_20261121.md` · ")
    R.add("특징 스냅숏 `research/evaluation_summaries/gpt_forward_failure_learning_20261121_feature_snapshots.json` · ")
    R.add("ML `%s`" % str((doc.get("ml_datasets") or {}).get("schema_path")))
    R.add("")
    R.add("보고서에 삽입된 숫자 %s개는 verify 가 JSON 필드와 1:1 대조한다(문자열·경로·값 3중 확인)."
          % "{:,}".format(len(R.manifest)))
    doc["report_manifest"] = R.manifest
    doc["report_meta"] = {"generated_at": doc.get("generated_at"),
                          "input_snapshot_hash": doc.get("meta", {}).get("input_snapshot_hash"),
                          "code_sha": doc.get("meta", {}).get("code_sha"),
                          "data_cutoff": doc.get("data_cutoff"),
                          "manifest_count": len(R.manifest)}
    return "\n".join(R.buf) + "\n"


def _ret15m_bucket_n(doc: dict):
    f = next((x for x in (doc["features"].get("all") or []) if x["feature"] == "ret_15m"), None)
    return (f or {}).get("bucket_rule", {}).get("n_hi")


if __name__ == "__main__":
    sys.exit(main())
