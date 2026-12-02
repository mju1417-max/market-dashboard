#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_market_link.py — 제84차 트랙B 3항: 추천 파이프라인을 3시장 **실제 신규 입력**에 연결.

하는 일(회차 1회)
  1. 시장·전략별 원장(전진 장부)에서 **새 신호**만 읽는다(커서 = 마지막으로 평가한 decision epoch).
     · 원장이 없거나 오래됐으면  DATA_GAP  = '수신·평가 불가'
     · 원장은 정상인데 새 신호가 없으면 NO_SIGNAL = '평가했으나 유효 추천 없음'
     · 새 신호가 있으면 SIGNALS
  2. 신호마다 12항목(rec_ledger 고정 12 + 확장 30) 예측 기록 + 4등급 판정(`rec_ledger.classify_tier` 단일 함수)
     + 판정 근거(rationale) + 유효시간(valid_sec)을 원장에 남긴다.
  3. 실발송 게이트(`send_gate`)를 **모든 조건**으로 평가한다 — 승인 버전·정확 버전 일치, 독립 전진 표본,
     비용 차감 CI, 기준선 대비 개선(부트스트랩 CI), 비용·지연 스트레스, 낙폭, 가격·신선도·유효시간.
     표본 100건 + CI 하한 양수만으로는 열리지 않는다(그 둘은 필요조건).
  4. 게이트를 통과한 경우에만 발송 큐에 넣는다. 발송 모드 기본값은 `off`(비활성) — 이번 회차는 **비거래·비발송**.
     `mock` 은 TG 모의 응답으로만 나간다(운영 채널 호출 0, GuardedSender). 운영 채널 발송 경로 자체가 없다.
  5. 추천 ID ↔ 발송 message_id ↔ 이후 성과(모의체결·확정)를 원장에서 연결한다.

경계
  · 원장·DB는 읽기 전용(mode=ro). 쓰기는 research/.p84_track_b/rec_live.db 와 상태 JSON 안에서만.
  · 실거래·자동주문·동결 모델 변경 0. 운영 텔레그램 발송 0.

사용
  python3 research/rec_market_link.py --cycle                 # 3시장 1회 평가(발송 비활성)
  python3 research/rec_market_link.py --status                # 커서·회차·게이트 현황
  python3 research/rec_market_link.py --selftest              # 모의 회귀(발송 게이트·통합 시험)
  python3 research/rec_market_link.py --backfill-days 3       # 커서를 과거로 옮겨 재평가(중복은 멱등)
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
sys.path.insert(0, str(ROOT / "research"))
KST = timezone(timedelta(hours=9))

import rec_ledger as R          # noqa: E402
import rec_pipeline as P        # noqa: E402
import rec_lifecycle as L       # noqa: E402  (85차 트랙E: 생애주기·조건변경·이중시각·6분류)
import symbol_names as SN       # noqa: E402
try:                            # 제88차 통합 #18818 1항: 판단 시점 예상 상승폭 추정
    import expected_upside as EU  # noqa: E402
except Exception:                 # 추정 모듈이 없어도 추천 기록은 계속된다(값은 미측정)
    EU = None
try:                            # 2026-11-29: 종목별·조건별 예측치(과거 청산 버킷 매칭)
    import rec_cond_forecast as CF  # noqa: E402
except Exception:                 # 모듈이 없어도 알림은 전략 전체 값으로 나간다
    CF = None

def _p(env, default):
    """예약 check 샌드박스는 자기 state/ 밖이 읽기 전용이므로 경로를 환경변수로 바꿀 수 있게 한다."""
    return Path(os.environ.get(env) or default)


WORK = ROOT / "research" / ".p84_track_b"
WORK85 = _p("REC_WORK_DIR", ROOT / "research" / ".p85_track_e")
DB_DEFAULT = _p("REC_LIVE_DB", WORK / "rec_live.db")
GATE_PATH = _p("REC_GATE_PATH", WORK / "rec_send_gate.json")        # 시장별 개방 스위치(기본 전부 잠김)
APPROVED_PATH = _p("REC_APPROVED_PATH", WORK / "rec_approved_versions.json")
ROUND_LOG = WORK85 / "scheduled_rounds.jsonl"
LOCK_PATH = WORK85 / "cycle.lock"

# ─────────────────────────────────────────────── 시장·전략 정의(원장 = 실제 신규 입력)
SPECS = [
    dict(market="UP", strategy="UP_GEN3", version="UP_GEN3/V3.1",
         ledger="scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
         db="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
         cadence="intraday", stale_sec=1800, valid_sec=900, cost_bp=20.0,
         target_pct=3.0, stop_pct=-2.0, baseline="GEN3 동결 규칙(5분 스캔)",
         drawdown_limit_pct=-25.0),
    dict(market="KR", strategy="KR_S16", version="KR_S16/V1",
         ledger="scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json",
         db="scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
         cadence="daily", stale_sec=36 * 3600, valid_sec=17 * 3600, cost_bp=25.0,
         target_pct=5.0, stop_pct=-3.0, baseline="KR 일봉 기준선(전일 종가 진입)",
         drawdown_limit_pct=-25.0),
    dict(market="KR", strategy="KR_VCP", version="KR_VCP/V1",
         ledger="scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json",
         db="scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
         cadence="daily", stale_sec=36 * 3600, valid_sec=17 * 3600, cost_bp=25.0,
         target_pct=5.0, stop_pct=-3.0, baseline="KR VCP 기준선(신호일 종가 진입)",
         drawdown_limit_pct=-25.0),
    dict(market="US", strategy="US_GEN16", version="US_GEN16/V16",
         ledger="scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
         db="scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
         cadence="intraday", stale_sec=3600, valid_sec=900, cost_bp=20.0,
         target_pct=3.0, stop_pct=-2.0, baseline="US_GEN16 동결 규칙",
         drawdown_limit_pct=-25.0),
    dict(market="US", strategy="US_WAVE", version="US_WAVE/V1",
         ledger="scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json",
         db="scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
         cadence="intraday", stale_sec=3600, valid_sec=900, cost_bp=20.0,
         target_pct=3.0, stop_pct=-2.0, baseline="US_GEN16 동결 규칙",
         drawdown_limit_pct=-25.0),
]

LINK_SCHEMA = """
CREATE TABLE IF NOT EXISTS link_cursor(
  market TEXT NOT NULL, strategy TEXT NOT NULL, last_epoch INTEGER NOT NULL,
  updated_at TEXT NOT NULL, note TEXT, PRIMARY KEY(market, strategy));
CREATE TABLE IF NOT EXISTS cycle_market(
  id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, market TEXT NOT NULL,
  strategy TEXT NOT NULL, status TEXT NOT NULL, detail TEXT,
  n_source INTEGER, n_new INTEGER, n_recorded INTEGER, n_gate_eligible INTEGER);
CREATE TABLE IF NOT EXISTS gate_eval(
  id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, market TEXT NOT NULL,
  strategy TEXT NOT NULL, version TEXT NOT NULL, rec_id TEXT,
  eligible INTEGER NOT NULL, failing TEXT, checks_json TEXT, inputs_json TEXT);
"""


# ─────────────────────────────────────────────────────────── 유틸
def iso(ep):
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S")


def now_epoch():
    return int(time.time())


def parse_ts(value):
    """여러 원장의 시각 표기(KST ISO / epoch / 'YYYY-MM-DDTHH:MM:SS')를 epoch 로."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip()
    if s.isdigit():
        return int(s)
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(s, fmt)
        except ValueError:
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=KST)
        return int(dt.timestamp())
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=KST)
        return int(dt.timestamp())
    except Exception:
        return None


def load_json(path, default=None):
    p = ROOT / path if not Path(path).is_absolute() else Path(path)
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


# ─────────────────────────────────────────────────────────── 원장 읽기
def normalize(market, strategy, rec, status):
    """원장 1행 → 평가용 표준 dict(시장별 필드 차이를 흡수)."""
    dec = (rec.get("decision_epoch") or parse_ts(rec.get("decision_at"))
           or rec.get("signal_bar_epoch") or parse_ts(rec.get("signal_bar_ts"))
           or parse_ts(rec.get("signal_date")) or parse_ts(rec.get("created_at")))
    sig = rec.get("signal_bar_epoch") or parse_ts(rec.get("signal_bar_ts")) or dec
    entry = rec.get("entry_ts_epoch") or parse_ts(rec.get("entry_ts")) or parse_ts(rec.get("entry_date"))
    exit_ = rec.get("exit_ts_epoch") or parse_ts(rec.get("exit_ts")) or parse_ts(rec.get("exit_date"))
    px = (rec.get("signal_bar_close") or rec.get("entry_price") or rec.get("signal_close")
          or rec.get("close"))
    return dict(
        market=market, strategy=strategy, track=rec.get("track") or strategy,
        trade_id=rec.get("id"), symbol=rec.get("symbol"), name=rec.get("name"),
        status=status, decision_epoch=dec, signal_epoch=sig, entry_epoch=entry,
        exit_epoch=exit_, entry_px=rec.get("entry_price") or rec.get("net_entry_price"),
        exit_px=rec.get("exit_price"), observed_px=px,
        pnl_pct=rec.get("pnl_pct") or rec.get("realized_pct"),
        mfe_pct=rec.get("mfe_pct"), mae_pct=rec.get("mae_pct"),
        entry_delay_sec=rec.get("entry_delay_sec"), recv_lag_sec=rec.get("recv_lag_sec"),
        first_received_epoch=(rec.get("first_received_epoch") or parse_ts(rec.get("first_received_at"))
                              or parse_ts(rec.get("created_at")) or parse_ts(rec.get("signal_bar_at"))),
        api_recv_epoch=parse_ts(rec.get("api_recv_ts")),
        last_price=rec.get("last_price"), unrealized_pct=rec.get("unrealized_pct"),
        exit_reason=rec.get("exit_reason"), metrics=rec.get("metrics") or {},
        raw=rec)


def read_source(spec):
    """(doc, rows, age_sec, error). rows = normalize 한 전부(closed/open/pending)."""
    path = ROOT / spec["ledger"]
    if not path.exists():
        return None, [], None, "ledger_missing:%s" % spec["ledger"]
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return None, [], None, "ledger_unreadable:%s" % type(exc).__name__
    rows = []
    for key, status in (("closed", "closed"), ("open", "open"), ("pending", "pending")):
        for rec in (doc.get(key) or []):
            rows.append(normalize(spec["market"], spec["strategy"], rec, status))
    last = parse_ts(doc.get("last_run_at")) or parse_ts(doc.get("last_evaluated_date")) \
        or int(path.stat().st_mtime)
    age = max(0, now_epoch() - int(last))
    return doc, rows, age, None


# ─────────────────────────────────────────────────────────── 통계
def mean_ci(vals, z=1.96):
    n = len(vals)
    if not n:
        return dict(n=0, mean=None, ci_low=None, ci_high=None, sd=None, wins=0, hit=None)
    m = sum(vals) / n
    sd = (sum((v - m) ** 2 for v in vals) / (n - 1)) ** 0.5 if n > 1 else None
    se = sd / math.sqrt(n) if sd else None
    wins = sum(1 for v in vals if v > 0)
    wl, _wh = P.wilson(wins, n)
    return dict(n=n, mean=round(m, 4), sd=round(sd, 4) if sd is not None else None,
                ci_low=round(m - z * se, 4) if se is not None else None,
                ci_high=round(m + z * se, 4) if se is not None else None,
                wins=wins, hit=round(wins / n, 4), hit_ci_low=round(wl, 4) if wl else None)


def max_drawdown(vals):
    """거래 순서대로 누적한 자본곡선의 최대 낙폭(%p)."""
    eq = peak = dd = 0.0
    for v in vals:
        eq += float(v)
        peak = max(peak, eq)
        dd = min(dd, eq - peak)
    return round(dd, 4)


def bootstrap_diff(a, b, *, n_boot=2000, seed=84):
    """평균 차(a−b)의 95% 부트스트랩 CI(독립 표본)."""
    if not a or not b:
        return dict(delta=None, ci_low=None, ci_high=None, n_boot=0)
    rnd = random.Random(seed)
    deltas = []
    for _ in range(n_boot):
        ma = sum(a[rnd.randrange(len(a))] for _ in a) / len(a)
        mb = sum(b[rnd.randrange(len(b))] for _ in b) / len(b)
        deltas.append(ma - mb)
    deltas.sort()
    lo = deltas[int(0.025 * n_boot)]
    hi = deltas[int(0.975 * n_boot) - 1]
    return dict(delta=round(sum(a) / len(a) - sum(b) / len(b), 4),
                ci_low=round(lo, 4), ci_high=round(hi, 4), n_boot=n_boot,
                n_a=len(a), n_b=len(b), method="bootstrap_mean_diff_unpaired")


def strategy_stats(rows):
    closed = [r for r in rows if r["status"] == "closed" and isinstance(r["pnl_pct"], (int, float))]
    vals = [float(r["pnl_pct"]) for r in closed]
    st = mean_ci(vals)
    st["max_dd_pct"] = max_drawdown(vals)
    lat = [r["entry_delay_sec"] for r in closed if isinstance(r["entry_delay_sec"], (int, float))]
    st["entry_delay_median_sec"] = sorted(lat)[len(lat) // 2] if lat else None
    st["n_open"] = sum(1 for r in rows if r["status"] == "open")
    st["n_pending"] = sum(1 for r in rows if r["status"] == "pending")
    return st


# ─────────────────────────────────────────────────────────── 발송 게이트
def gate_config():
    cfg = load_json(GATE_PATH, None) or {}
    cfg.setdefault("version", "rec_send_gate/1.0.0")
    cfg.setdefault("markets", {})       # {"UP": {"enabled": false, ...}}
    cfg.setdefault("required", [
        "version_approved", "market_enabled", "independent_forward_n", "cost_adjusted_ci_low",
        "baseline_improvement", "cost_stress", "latency_stress", "drawdown_ok",
        "price_valid", "freshness_ok", "valid_window"])
    return cfg


def approved_versions():
    doc = load_json(APPROVED_PATH, None) or {}
    return doc.get("approved") or []


def send_gate(*, spec, version, stats, baseline_stats, now, signal_epoch, observed_px,
              valid_until, extra=None):
    """실발송 자격을 **모든 조건**으로 판정한다. 반환 dict(eligible, checks, failing).

    하나라도 실패하면 발송하지 않는다. 표본 100+CI 양수는 필요조건일 뿐이다(제84차 3항).
    """
    cfg = gate_config()
    mkt_cfg = (cfg.get("markets") or {}).get(spec["market"]) or {}
    approved = approved_versions()
    extra = extra or {}
    n = int(stats.get("n") or 0)
    ci_low = stats.get("ci_low")
    ci_high = stats.get("ci_high")
    mean = stats.get("mean")
    stressed = (mean - 0.10) if isinstance(mean, (int, float)) else None   # 왕복비용 +10bp
    latency_pen = extra.get("latency_penalty_pct", 0.15)                    # +5분 지연 가정
    lat_stressed = (mean - latency_pen) if isinstance(mean, (int, float)) else None

    checks = {}
    checks["version_approved"] = {
        "ok": version in approved,
        "detail": ("approved=%s" % approved) if approved else "승인 목록 비어 있음(제84차 신규 미승인)"}
    checks["market_enabled"] = {
        "ok": bool(mkt_cfg.get("enabled")),
        "detail": "market_enabled=%s" % bool(mkt_cfg.get("enabled"))}
    checks["independent_forward_n"] = {
        "ok": n >= 100, "detail": "n=%d (>=100 필요)" % n}
    checks["cost_adjusted_ci_low"] = {
        "ok": isinstance(ci_low, (int, float)) and ci_low > 0,
        "detail": "비용차감 CI=[%s, %s] mean=%s" % (ci_low, ci_high, mean)}
    bd = baseline_stats or {}
    checks["baseline_improvement"] = {
        "ok": bool(bd.get("ci_low") is not None and bd["ci_low"] > 0),
        "detail": ("기준선 대비 Δ=%s CI=[%s, %s] (%s)"
                   % (bd.get("delta"), bd.get("ci_low"), bd.get("ci_high"),
                      bd.get("method") or bd.get("note") or "미측정"))}
    checks["cost_stress"] = {
        "ok": isinstance(stressed, (int, float)) and stressed > 0,
        "detail": "비용 +10bp 후 평균=%s" % (round(stressed, 4) if stressed is not None else None)}
    checks["latency_stress"] = {
        "ok": isinstance(lat_stressed, (int, float)) and lat_stressed > 0,
        "detail": "+5분 지연(−%.2f%%p) 후 평균=%s" % (
            latency_pen, round(lat_stressed, 4) if lat_stressed is not None else None)}
    dd = stats.get("max_dd_pct")
    checks["drawdown_ok"] = {
        "ok": isinstance(dd, (int, float)) and dd >= spec["drawdown_limit_pct"],
        "detail": "MDD=%s%% (한도 %s%%)" % (dd, spec["drawdown_limit_pct"])}
    checks["price_valid"] = {
        "ok": bool(observed_px and float(observed_px) > 0),
        "detail": "관측가=%s" % observed_px}
    age = (now - int(signal_epoch)) if signal_epoch else None
    checks["freshness_ok"] = {
        "ok": age is not None and age <= max(spec["valid_sec"], 300),
        "detail": "신호 후 %s초 (허용 %d초)" % (age, max(spec["valid_sec"], 300))}
    checks["valid_window"] = {
        "ok": now <= int(valid_until or 0),
        "detail": "now=%s valid_until=%s" % (iso(now), iso(valid_until) if valid_until else None)}
    failing = [k for k, v in checks.items() if not v["ok"]]
    return dict(eligible=not failing, failing=failing, checks=checks,
                gate_version=cfg["version"], required=list(cfg["required"]),
                not_required_enforced=[k for k in cfg["required"] if k not in checks])


# ─────────────────────────────────────────────────────────── 메시지(종목명 포함)
def build_rec_message(rec_id, market, symbol, version, tier, observed_px, valid_sec,
                      rationale, name=None, kind="new", zone=None, downside_pct=None,
                      target_pct=None, decided_at=None, n_forward=None, ci_low=None):
    """텔레그램 본문 — 본문 생성은 rec_pipeline 이 단일 출처(종목명 (코드) 보장).

    kind='new' 는 **게이트 11조건을 통과한 경우에만** 호출된다 → `[매수 검토]` 규격(#21914 3항).
    """
    if kind == "new":
        return P.build_buy_review_message(rec_id, market, symbol, version, tier, observed_px,
                                          valid_sec, rationale, name=name, zone=zone,
                                          downside_pct=downside_pct, target_pct=target_pct,
                                          decided_at=decided_at, n_forward=n_forward,
                                          ci_low=ci_low)
    return P.build_change_message(rec_id, market, symbol, version, tier, observed_px, valid_sec,
                                  rationale, name=name, kind=kind)


# ─────────────────────────────────────────────────────────── 파이프라인 확장
class TelegramSender:
    """운영 텔레그램 발송자(3중 잠금을 통과했을 때만 생성된다).

    rec_pipeline.GuardedSender 가 앞에서 한 번 더 막고, 이 클래스는 telegram_reporter.Telegram 의
    **실제 발송 경로**(bot_token/chat_id)만 dict 결과로 감싼다. 시험에서는 절대 생성되지 않는다.
    """

    def __init__(self):
        from telegram_reporter import Telegram     # 지연 import(시험 경로에서 네트워크 모듈 미로드)
        self.tg = Telegram()
        self.ready = bool(getattr(self.tg, "ready", False))

    def send(self, text, refs=None, kind="sendMessage"):
        try:
            ok = bool(self.tg.send(text, refs=refs, kind=kind))
        except Exception as exc:
            return {"ok": False, "mock": False, "message_id": None, "http_status": None,
                    "error": "send_error:%s" % type(exc).__name__}
        last = getattr(self.tg, "last", {}) or {}
        return {"ok": ok, "mock": False, "message_id": (last.get("message_id") if ok else None),
                "http_status": last.get("http_status"),
                "error": None if ok else str(getattr(self.tg, "reason", "send_failed"))[:200]}


def make_sender(send_mode):
    """발송 모드 → (sender, allow_production, 상태 문자열).

    off  : 발송자 없음(기본값). 자격을 통과해도 대기열에만 쌓는다.
    mock : 격리 모의 응답(운영 채널 호출 0).
    live : **세 잠금**을 모두 통과해야만 생성된다.
           ① gate.live_enabled=true ② 승인 버전 목록 비어 있지 않음 ③ 개별 후보의 발송 자격(11조건)
           셋 중 하나라도 없으면 발송자를 만들지 않고 사유만 기록한다.
    """
    if send_mode == "mock":
        return P.MockSender(WORK / "mock_tg"), False, "mock(격리 응답)"
    if send_mode == "live":
        cfg = gate_config()
        if not cfg.get("live_enabled"):
            return None, False, "live_disabled:gate.live_enabled=false"
        if not approved_versions():
            return None, False, "live_disabled:approved_empty"
        sender = TelegramSender()
        if not sender.ready:
            return None, False, "live_disabled:telegram_config_missing"
        return sender, True, "live"
    return None, False, "off(발송 비활성)"


def open_pipeline(db_path, send_mode="off"):
    sender, allow_prod, note = make_sender(send_mode)
    pipe = P.Pipeline(db_path, sender, allow_production=allow_prod)
    pipe.con.executescript(LINK_SCHEMA)
    L.ensure_schema(pipe.con)
    pipe.send_mode_note = note
    pipe.con.commit()
    return pipe


def cursor_get(pipe, market, strategy):
    row = pipe.con.execute("SELECT last_epoch FROM link_cursor WHERE market=? AND strategy=?",
                           (market, strategy)).fetchone()
    return int(row[0]) if row else None


def cursor_set(pipe, market, strategy, epoch, note=""):
    pipe.con.execute("INSERT OR REPLACE INTO link_cursor(market,strategy,last_epoch,updated_at,note)"
                     " VALUES(?,?,?,?,?)", (market, strategy, int(epoch), iso(now_epoch()), note))
    pipe.con.commit()


def items_for(spec, rec, stats, rows, now):
    """12항목 + 확장 항목 — 근거 없는 값은 미측정(None)."""
    closed = [r for r in rows if r["status"] == "closed" and isinstance(r["pnl_pct"], (int, float))]
    mfe = [r["mfe_pct"] for r in closed if isinstance(r["mfe_pct"], (int, float))]
    mae = [r["mae_pct"] for r in closed if isinstance(r["mae_pct"], (int, float))]
    m = rec.get("metrics") or {}
    exp_ret = stats.get("mean")
    exp_max = round(sum(mfe) / len(mfe), 4) if mfe else None
    downside = round(min(mae), 4) if mae else spec["stop_pct"]
    cost_bp = spec["cost_bp"]
    net_exp = (exp_ret - cost_bp / 100.0) if isinstance(exp_ret, (int, float)) else None
    rationale_bits = ["%s 전진 장부 신호" % spec["strategy"]]
    for k, label in (("ret_60m_pct", "60분"), ("intraday_pos", "당일위치"), ("turnover_60m_krw", "60분거래대금")):
        if k in m and m[k] is not None:
            rationale_bits.append("%s %s" % (label, m[k]))
    if rec.get("entry_delay_sec") is not None:
        rationale_bits.append("진입지연 %ss" % rec["entry_delay_sec"])
    horizon_sec = 3600 if spec["cadence"] == "intraday" else 86400
    # 제88차 통합 #18818 1항: **판단 시점** 예상 상승폭(exp_rise_pct).
    #   같은 전략의 과거 청산 MFE 중앙값(walk-forward, 미래정보 없음) → 상태 `estimated`.
    #   표본이 모자라면 None + unmeasured(상수·휴리스틱 대입 금지).
    _eu = {"value_pct": None, "net_pct": None, "basis_n": len(mfe), "state": "unmeasured",
           "version": (getattr(EU, "VERSION", None) or "EXP_UP_MFE_WF1"),
           "note": "추정 모듈 없음"}
    if EU is not None:
        try:
            _eu = EU.estimate_from_mfe(mfe, cost_pct=EU.COST_PCT.get(spec["market"]))
        except Exception as exc:      # 추정 실패가 추천 기록을 깨지 않는다
            _eu["note"] = "estimate_error:%s" % type(exc).__name__
    return {
        # 전조·매수 검토 본문의 '전략명' — 원장 기록(items)에도 같이 남긴다(모델 버전은 아래에서 덮어씀)
        "model_version": spec["version"], "strategy": spec["strategy"],
        # 88차 통합: 판단 시점 예상 상승폭(추정) — 실제 모델 출력이 아니라 MFE 중앙값 추정이다.
        "exp_rise_pct": _eu.get("value_pct"),
        "pred_version": _eu.get("version"),
        "pred_state": ("estimated" if _eu.get("value_pct") is not None else None),
        "exp_rise_basis_n": _eu.get("basis_n"),
        "exp_rise_net_pct": _eu.get("net_pct"),
        "p_up_2": None, "p_up_3": None, "p_up_5": None,          # 보정 모델 없음 → 미측정
        # 87차 트랙C: 3600/86400 은 **예측 기간(horizon)** 이다. 도달 예상 시간(eta)이 아니다.
        "horizon_sec": horizon_sec,
        "horizon_label": ("PT60M" if horizon_sec == 3600 else "PT1440M"),
        "model_prob": None, "model_prob_state": "unmeasured",     # 실제 모델 확률 없음
        "eta_sec": None, "eta_state": "unmeasured",               # 도달 예상 시간 미측정
        "exp_return_pct": exp_ret, "exp_max_return_pct": exp_max,
        "downside_risk_pct": downside, "sell_target_pct": spec["target_pct"],
        "net_expect_pct": round(net_exp, 4) if net_exp is not None else None,
        "cost_bp": cost_bp, "valid_sec": spec["valid_sec"],
        "hist_hit_rate": stats.get("hit"), "hist_n": stats.get("n"),
        "hist_ci_low": stats.get("hit_ci_low"),
        "fwd_hit_rate": stats.get("hit"), "fwd_n": stats.get("n"),
        "fwd_ci_low": stats.get("ci_low"), "fwd_ci_high": stats.get("ci_high"),
        "err_rise_pct": None,
        "invalidation": ("유효시간 %d초 경과 또는 관측가 대비 -%.1f%% 이탈" % (spec["valid_sec"], abs(spec["stop_pct"]))),
        "rationale": " · ".join(rationale_bits)[:300],
    }, " · ".join(rationale_bits)[:300]


def classify(spec, stats, gate_ok, stage=None):
    return R.classify_tier(n_forward=int(stats.get("n") or 0),
                           net_ci_low=stats.get("ci_low"), net_ci_high=stats.get("ci_high"),
                           gate_ok=gate_ok, stage=stage)


# ─────────────────────────────────────────────────────────── 시장 1회 평가
def eval_strategy(pipe, spec, now=None, *, send_mode="off", max_new=40, baseline_rows=None,
                  verbose=False, bars=None):
    now = int(now or now_epoch())
    doc, rows, age, err = read_source(spec)
    out = dict(market=spec["market"], strategy=spec["strategy"], version=spec["version"],
               at=iso(now), n_source=len(rows), n_new=0, n_evaluated=0, n_recorded=0, n_ready=0,
               n_eligible=0, n_sent=0, n_prospective=0, n_backfill=0,
               blocked={}, status=None, detail=None, gate=None, records=[])
    bars = bars or L.Bars()

    def _cycle(status, detail):
        out["status"] = status
        out["detail"] = detail
        pipe.cycle(spec["market"], status, detail)
        pipe.con.execute("INSERT INTO cycle_market(at,market,strategy,status,detail,n_source,n_new,"
                         "n_recorded,n_gate_eligible) VALUES(?,?,?,?,?,?,?,?,?)",
                         (out["at"], spec["market"], spec["strategy"], status, detail,
                          out["n_source"], out.get("n_new", 0), out.get("n_recorded", 0),
                          out.get("n_eligible", 0)))
        pipe.con.commit()
        return out

    if err:
        return _cycle("DATA_GAP", "수신·평가 불가 — %s" % err)
    if age is not None and age > spec["stale_sec"]:
        return _cycle("DATA_GAP", "수신·평가 불가 — 원장 정체 %s초(%s)" % (age, iso(now - age)))

    # 새 입력 = 커서 이후 decision 을 가진 신호(과거 소급 평가는 backfill 로 표기)
    cur = cursor_get(pipe, spec["market"], spec["strategy"])
    if cur is None:
        # 최초 회차는 '최근 창'만 평가한다(장부 시작부터 전량 소급하지 않는다 — 소급은 backfill 옵션).
        window = 1800 if spec["cadence"] == "intraday" else 36 * 3600
        cur = max(int((doc.get("forward_started_at") and parse_ts(doc["forward_started_at"])) or 0),
                  now - window)
    fresh = [r for r in rows if r["decision_epoch"] and int(r["decision_epoch"]) > cur]
    fresh.sort(key=lambda r: (int(r["decision_epoch"]), str(r["symbol"])))
    # 실시간 회차는 **최신** 신호부터 본다(오래된 백로그를 지금 추천처럼 다루지 않는다).
    out["n_backlog_skipped"] = max(0, len(fresh) - max_new)
    fresh = fresh[-max_new:] if max_new else fresh
    out["n_new"] = len(fresh)

    stats = strategy_stats(rows)
    base_stats = strategy_stats(baseline_rows) if baseline_rows is not None else {}
    bd = bootstrap_diff([float(r["pnl_pct"]) for r in rows if r["status"] == "closed"
                         and isinstance(r["pnl_pct"], (int, float))],
                        [float(r["pnl_pct"]) for r in (baseline_rows or []) if r["status"] == "closed"
                         and isinstance(r["pnl_pct"], (int, float))]) if baseline_rows is not None else \
        dict(delta=None, ci_low=None, ci_high=None,
             note="기준선 쌍대 표본 없음 — 시장별 기준선 원장 미분리")
    out["stats"] = stats
    out["baseline"] = bd

    if not fresh:
        # 101차(2026-11-28): '후보 0건'의 사유를 남긴다 — 회차 창에 새 원장 행이 없는 것(정상 무신호)과
        #   원장 자체가 비었는 것(전략 미가동)·백로그 잘림을 같은 '0건'으로 뭉개지 않는다.
        if not rows:
            _zero = "원장 0행 — 전략이 아직 신호를 만들지 않음"
        else:
            _zero = "커서 이후 신규 원장 행 0(커서=%s)" % (iso(cur) if cur else "-")
        return _cycle("NO_SIGNAL",
                      "평가했으나 유효 추천 없음 — 원장 신선(%ss)·신규 신호 0 · 누적 %d건 · 후보0 사유: %s"
                      % (age, len(rows), _zero))

    gate_ok = True
    out["n_prospective"] = 0
    out["n_backfill"] = 0
    out["n_evaluated"] = len(fresh)
    out["n_new"] = 0                     # 실시간 후보만 센다(과거 재생은 n_backfill)
    for rec in fresh:
        items, rationale = items_for(spec, rec, stats, rows, now)
        # 2026-11-29: 전략 전체 평균 대신 **그 종목·그 조건의 과거 청산 버킷** 예측치.
        #   실패해도 알림 경로를 깨지 않는다(그 경우 cond=None → 기존 전략 전체 표기).
        cond = None
        if CF is not None:
            try:
                cond = CF.conditional_forecast(rows, current=(rec.get("metrics") or {}),
                                               symbol=str(rec.get("symbol") or ""),
                                               before_epoch=now)
            except Exception as exc:          # 예측 실패가 추천 평가를 꺾지 않는다
                out.setdefault("cond_errors", []).append("%s:%s" % (type(exc).__name__, exc))
        sig = int(rec["signal_epoch"] or rec["decision_epoch"])
        valid_until = int(rec["decision_epoch"]) + spec["valid_sec"]
        tier, reason = classify(spec, stats, gate_ok)
        # 실시간 포착 = 회차 주기 안에 판단한 신호(장중 7분·일봉 1시간). 그보다 오래된 것은
        # 콜드스타트/백로그 재생이므로 backfill 로 표기해 실시간 실적에 넣지 않는다.
        grace = 420 if spec["cadence"] == "intraday" else 3600
        provenance = ("prospective_shadow" if now - int(rec["decision_epoch"]) <= grace
                      else "backfill_recent")
        out["n_prospective" if provenance == "prospective_shadow" else "n_backfill"] += 1
        is_realtime = (provenance == "prospective_shadow")
        if is_realtime:
            out["n_new"] += 1
        observed = rec["observed_px"]
        symbol = str(rec["symbol"])
        name = SN.name_for(spec["market"], symbol) or symbol
        zone = ((float(observed) * 0.998, float(observed) * 1.002) if observed else None)
        items["first_received_ts"] = rec.get("first_received_epoch")
        # ── 87차 트랙C: 과거 재생(backfill)은 **연구 재생**이다. 원장에는 남기되
        #    준비·게이트·대기열·발송 경로를 아예 타지 않는다(집계·발송에서 구조적으로 제외).
        last_rcv = (bars.last_receipt(spec["market"], symbol, upto_ep=now)
                    if (observed and is_realtime) else None)
        rd = (L.readiness(market=spec["market"], symbol=symbol, symbol_name=name,
                          version=spec["version"], observed_px=observed,
                          zone_low=(zone[0] if zone else None), zone_high=(zone[1] if zone else None),
                          valid_until=valid_until, now=now,
                          first_received_ts=rec.get("first_received_epoch"),
                          last_receipt_ts=last_rcv, stale_sec=spec["stale_sec"],
                          bars_available=(observed is not None))
              if is_realtime else dict(state="NOT_APPLICABLE", checks={}, blocking="provenance:backfill"))
        try:
            rid, st = pipe.record(
                market=spec["market"], symbol=symbol, symbol_name=name,
                model_version=spec["version"], signal_ts=sig,
                recommend_ts=now, observed_price=float(observed) if observed else 0.0,
                entry_zone=zone, valid_sec=spec["valid_sec"], tier=tier, tier_reason=reason,
                rationale=rationale, items=items, data_provenance=provenance,
                handoff_target_pct=spec["target_pct"], handoff_stop_pct=spec["stop_pct"])
        except Exception as exc:                    # 등급 인플레·중복 등은 기록하지 않고 남긴다
            out["records"].append(dict(symbol=symbol, result="record_error:%s" % exc))
            continue
        out["n_recorded"] += 1 if st == "inserted" else 0
        if st == "inserted" and is_realtime:
            pipe.con.execute(
                "INSERT OR REPLACE INTO rec_readiness(rec_id,at,market,strategy,state,checks_json,blocking)"
                " VALUES(?,?,?,?,?,?,?)",
                (rid, iso(now), spec["market"], spec["strategy"], rd["state"],
                 json.dumps(rd["checks"], ensure_ascii=False), rd["blocking"]))
        if st == "inserted":
            pipe.con.execute(
                "INSERT OR REPLACE INTO rec_state(rec_id,market,strategy,symbol,symbol_name,version,"
                "first_received_ts,judged_at,decision_ts,sent_at,valid_until,zone_low,zone_high,observed_px,"
                "stop_pct,target_pct,cost_bp,exp_return_pct,basis_ret_60m,recv_lag_sec,entry_delay_sec,state,"
                "last_px,last_checked_at,n_changes,updated_at) VALUES(?,?,?,?,?,?,?,?,?,NULL,"
                "?,?,?,?,?,?,?,?,?,?,?,'ACTIVE',?,?,0,?)",
                (rid, spec["market"], spec["strategy"], symbol, name, spec["version"],
                 rec.get("first_received_epoch"), now, int(rec["decision_epoch"]), valid_until,
                 zone[0] if zone else None, zone[1] if zone else None, observed,
                 spec["stop_pct"], spec["target_pct"], spec["cost_bp"],
                 items.get("exp_return_pct"), (rec.get("metrics") or {}).get("ret_60m_pct"),
                 rec.get("recv_lag_sec"), rec.get("entry_delay_sec"),
                 observed, now, iso(now)))
            pipe.con.commit()
        if not is_realtime:
            # 과거 재생: 자격 없음(연구 전용) — 자격·발송을 타지 않음을 기록으로 남긴다.
            pipe.con.execute(
                "INSERT INTO gate_eval(at,market,strategy,version,rec_id,eligible,failing,checks_json,inputs_json)"
                " VALUES(?,?,?,?,?,0,'provenance_backfill',?,?)",
                (iso(now), spec["market"], spec["strategy"], spec["version"], rid,
                 json.dumps({"provenance_backfill": dict(ok=False,
                                                         detail="과거 재생 — 실시간 자격·발송 대상 아님")},
                            ensure_ascii=False),
                 json.dumps(dict(n=stats.get("n"), ci_low=stats.get("ci_low")), ensure_ascii=False)))
            pipe.con.commit()
            out["records"].append(dict(rec_id=rid, symbol=symbol, name=name, result=st, tier=tier,
                                       readiness="NOT_APPLICABLE", eligible=False,
                                       failing=["provenance_backfill"],
                                       send_blocked="provenance:backfill",
                                       provenance=provenance, scope="backfill",
                                       first_received_ts=rec.get("first_received_epoch"),
                                       message_sent=False))
            continue
        if rd["state"] == "READY":
            out["n_ready"] += 1
        gate = send_gate(spec=spec, version=spec["version"], stats=stats, baseline_stats=bd,
                         now=now, signal_epoch=sig, observed_px=observed, valid_until=valid_until)
        pipe.con.execute(
            "INSERT INTO gate_eval(at,market,strategy,version,rec_id,eligible,failing,checks_json,inputs_json)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (iso(now), spec["market"], spec["strategy"], spec["version"], rid, 1 if gate["eligible"] else 0,
             ",".join(gate["failing"]), json.dumps(gate["checks"], ensure_ascii=False),
             json.dumps(dict(n=stats.get("n"), ci_low=stats.get("ci_low"), mean=stats.get("mean")),
                        ensure_ascii=False)))
        pipe.con.commit()
        sent = None
        send_block = None
        eligible = bool(gate["eligible"])
        if eligible:
            out["n_eligible"] += 1
            pipe.enqueue(rid, market=spec["market"], symbol=symbol, valid_until=valid_until)
            # 준비 상태까지 READY 여야 실제로 내보낸다(자격과 준비 상태는 별도 관문).
            if rd["state"] != "READY":
                send_block = "readiness:%s" % rd["blocking"]
            elif pipe.sender is None:
                send_block = "send_inactive:%s" % getattr(pipe, "send_mode_note", "off")
            else:
                res = pipe.send_queued(
                    lambda sid, m, s, k, _r=rid: build_rec_message(
                        sid, m, s, spec["version"], tier, observed,
                        spec["valid_sec"], rationale, name=name,
                        # #21914 3항: 현재 가격·진입 범위·하락 위험·전진 근거를 본문에 넣는다
                        zone=zone, downside_pct=items.get("downside_risk_pct"),
                        target_pct=spec["target_pct"],
                        decided_at=int(rec["decision_epoch"]),
                        n_forward=stats.get("n"), ci_low=stats.get("ci_low")), max_attempts=1)
                sent = res
                if not (res and res[0].get("result") == "SERVER_ACCEPTED"):
                    send_block = "send_failed:%s" % (res[0].get("result") if res else "empty")
                    for q in res or []:
                        if q.get("signal_id") == rid:
                            pipe._set_state(rid, "FAILED" if q.get("result") != "UNCERTAIN_ACK"
                                            else "UNCERTAIN_ACK", note="send:%s" % q.get("result"))
        else:
            for f in gate["failing"]:
                out["blocked"][f] = out["blocked"].get(f, 0) + 1
            send_block = "gate:" + ",".join(gate["failing"])
        if sent and sent[0].get("result") == "SERVER_ACCEPTED":
            out["n_sent"] += 1
            pipe.con.execute("UPDATE rec_state SET sent_at=?, updated_at=? WHERE rec_id=?",
                             (now, iso(now), rid))
            pipe.con.commit()
        # ── 지시 #21914: 3단계 알림 기록. 게이트 통과분은 [매수 검토], 검증 등급은 [급등 전조],
        #    그 밖은 미검증 Shadow 로 **원장에만** 남긴다(예외가 회차를 꺾지 않는다).
        alert_res = None
        try:
            import rec_surge_alert as SA
            alert_res = SA.alert_candidate(
                pipe.con, market=spec["market"], symbol=symbol, symbol_name=name,
                rec_id=rid, tier=tier, recv_ts=rec.get("first_received_epoch"),
                decision_ts=int(rec["decision_epoch"]), observed_px=observed,
                valid_until=valid_until, rationale=rationale, items=items, stats=stats,
                zone=zone, gate=gate, gate_eligible=eligible,
                send_ok=bool(sent and sent[0].get("result") == "SERVER_ACCEPTED"),
                send_block=send_block,
                message_id=(sent[0].get("message_id") if sent and sent[0].get("result") == "SERVER_ACCEPTED" else None),
                server_ts=(now if sent and sent[0].get("result") == "SERVER_ACCEPTED" else None),
                now=now, cond=cond)
        except Exception as exc:              # 알림 기록 실패가 추천 평가를 깨지 않는다
            out.setdefault("alert_errors", []).append("%s:%s" % (type(exc).__name__, exc))
        out["records"].append(dict(rec_id=rid, symbol=symbol, name=name, result=st, tier=tier,
                                   readiness=rd["state"], eligible=eligible,
                                   failing=gate["failing"][:4], send_blocked=send_block,
                                   provenance=provenance, scope="realtime",
                                   alert_stage=(alert_res or {}).get("stage"),
                                   alert_state=(alert_res or {}).get("state"),
                                   alert_sent=bool((alert_res or {}).get("sent")),
                                   cond_level=((cond or {}).get("level")),
                                   cond_label=((cond or {}).get("label")),
                                   cond_n=(((cond or {}).get("bucket") or {}).get("n")),
                                   first_received_ts=rec.get("first_received_epoch"),
                                   message_sent=bool(sent and sent[0].get("result") == "SERVER_ACCEPTED")))
        if verbose:
            print("  %s %s %s tier=%s ready=%s eligible=%s" %
                  (spec["strategy"], rid, symbol, tier, rd["state"], gate["eligible"]))
    last_epoch = max(int(r["decision_epoch"]) for r in fresh)
    cursor_set(pipe, spec["market"], spec["strategy"], last_epoch,
               note="%d건 평가(%d 실시간·%d 과거재생)" % (len(fresh), out["n_prospective"], out["n_backfill"]))
    return _cycle("SIGNALS",
                  "평가 %d건(실시간 %d·과거재생 %d) · 기록 %d건 · 준비 %d건 · 발송자격 %d건 · 발송 %d건"
                  % (len(fresh), out["n_prospective"], out["n_backfill"], out["n_recorded"],
                     out["n_ready"], out["n_eligible"], out["n_sent"]))

def expire_queue(pipe, now=None):
    """유효시간이 지난 미발송 추천은 EXPIRED_NO_FILL 로 닫는다(재시작·지연 포함)."""
    now = int(now or now_epoch())
    rows = pipe.con.execute("SELECT signal_id, valid_until, state FROM outbox "
                            "WHERE state IN ('QUEUED','REQUESTED','FAILED')").fetchall()
    out = []
    for sid, valid_until, state in rows:
        if now > int(valid_until):
            pipe._set_state(sid, "EXPIRED_NO_FILL", note="valid_until 경과(발송 비활성 회차)")
            pipe._delivery(sid, "request", False, "expired_before_send")
            out.append(dict(signal_id=sid, action="EXPIRED_NO_FILL", prev=state))
    return out


def link_outcomes(pipe, spec, now=None):
    """추천 → 원장 이후 성과 연결(모의체결·확정). 원장이 닫힌 거래만."""
    doc, rows, _age, err = read_source(spec)
    if err:
        return []
    by_trade = {r["trade_id"]: r for r in rows if r.get("trade_id")}
    out = []
    recs = pipe.con.execute(
        "SELECT rec_id, symbol, signal_ts FROM recommendation WHERE market=? AND strategy=?",
        (spec["market"], spec["version"])).fetchall()   # strategy 컬럼에는 정확 버전 문자열이 들어간다
    for rid, symbol, signal_ts in recs:
        hit = None
        for tid, r in by_trade.items():
            if str(r["symbol"]) == str(symbol) and abs(int(r["signal_epoch"] or 0) - int(signal_ts)) <= 60:
                hit = (tid, r)
                break
        if not hit:
            continue
        tid, r = hit
        have = pipe.con.execute("SELECT 1 FROM fill_link WHERE signal_id=?", (rid,)).fetchone()
        if have:
            continue
        basis = "BAR_MOCK" if r["status"] == "closed" or r["entry_px"] else "MISSING"
        pipe.con.execute(
            "INSERT OR REPLACE INTO fill_link(signal_id,trade_id,fill_basis,filled_px,filled_at,confirmed_at)"
            " VALUES(?,?,?,?,?,?)",
            (rid, tid, basis, r["entry_px"], iso(r["entry_epoch"] or int(now or now_epoch())),
             iso(int(now or now_epoch())) if r["status"] == "closed" else None))
        if r["status"] == "closed" and isinstance(r["pnl_pct"], (int, float)):
            pred = pipe.con.execute("SELECT value FROM rec_item WHERE rec_id=? AND item_key='pred_prob'",
                                    (rid,)).fetchone()
            win = 1 if float(r["pnl_pct"]) > 0 else 0
            pipe.con.execute(
                "INSERT OR REPLACE INTO outcome(rec_id,observed_at,horizon_sec,entry_px,exit_px,mfe_pct,"
                "mae_pct,realized_pct,win,pred_prob,prob_error,target_hit,stop_hit,settle_basis,note)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (rid, iso(now or now_epoch()), int((r["exit_epoch"] or 0) - (r["entry_epoch"] or 0)) or 0,
                 r["entry_px"], r["exit_px"], r["mfe_pct"], r["mae_pct"], float(r["pnl_pct"]), win,
                 pred[0] if pred else None, None, None, None, basis,
                 "원장 %s 청산(%s) 연결" % (tid, r["exit_reason"])))
            pipe._set_state(rid, "CONFIRMED", trade_id=tid, settle_basis=basis)
        pipe.con.commit()
        out.append(dict(rec_id=rid, trade_id=tid, state=r["status"], pnl_pct=r["pnl_pct"]))
    return out


# ─────────────────────────────────────────────── 2~4항: 생애주기 후처리
def _outbox_state(pipe, rid):
    row = pipe.con.execute("SELECT state, message_id, valid_until FROM outbox WHERE signal_id=?",
                           (rid,)).fetchone()
    return row


def process_changes(pipe, spec, ledger_rows, now, *, bars, verbose=False):
    """발송한 추천을 **동일 rec_id** 로 추적해 조건 변경·철회를 만들고, 실제 발송된 것만 알린다.

    · 조건 4종: 가격 검토 범위 이탈 / 상승 근거 약화 / 하락 위험 증가 / 데이터 노후 (+유효시간 경과)
    · 내부 이벤트는 항상 원장에 남기고, 사용자 알림은 **원 추천이 실제 발송된 경우에만** 나간다.
    · 철회·변경은 위험을 줄이는 방향이므로 신규 발송 자격(게이트)과 별개로 보내되,
      운영 채널은 발송자가 실제로 열려 있을 때(3중 잠금 통과)만 호출한다.
    """
    now = int(now or now_epoch())
    by_sym = {}
    for r in ledger_rows:
        prev = by_sym.get(str(r["symbol"]))
        if prev is None or (r["decision_epoch"] or 0) > (prev["decision_epoch"] or 0):
            by_sym[str(r["symbol"])] = r
    out = dict(changed=0, retracted=0, events=0, messages=0, checked=0, details=[])
    recs = pipe.con.execute(
        "SELECT s.rec_id, s.symbol, s.symbol_name, s.zone_low, s.zone_high, s.observed_px, s.stop_pct,"
        " s.target_pct, s.valid_until, s.state, s.n_changes, s.last_px, r.data_provenance,"
        " s.basis_ret_60m"
        " FROM rec_state s LEFT JOIN recommendation r ON r.rec_id=s.rec_id"
        " WHERE s.market=? AND s.strategy=? AND s.state IN ('ACTIVE','CHANGED')"
        " ORDER BY s.judged_at DESC LIMIT 200",
        (spec["market"], spec["strategy"])).fetchall()
    out["skipped_backfill"] = 0
    for (rid, symbol, name, zl, zh, obs, stop_pct, target_pct, valid_until, state, n_changes,
         last_px, prov, basis_ret) in recs:
        if (prov or "") != "prospective_shadow":
            out["skipped_backfill"] += 1      # 백필 후보는 조건 알림 대상이 아니다(연구 전용)
            continue
        out["checked"] += 1
        ob = _outbox_state(pipe, rid)
        visible = bool(ob and ob[1] and ob[0] in ("SERVER_ACCEPTED", "CONFIRMED"))
        close = bars.last_close(spec["market"], symbol, upto_ep=now)
        px = close[0] if close else last_px
        bar_ep = close[1] if close else None
        rcv = bars.last_receipt(spec["market"], symbol, upto_ep=now)
        stale_age = now - max([x for x in (rcv, bar_ep) if x] or [now])
        src = by_sym.get(str(symbol)) or {}
        # 현재 60분 수익률은 **지금 1분봉**으로 계산한다(신호 당시 값은 basis 로 고정 보관).
        upside = bars.ret_60m(spec["market"], symbol, now)
        # '상승 근거 약화'는 **판단 시점 값 대비** 악화로만 판정한다(진입 조건 자체를 약화로 오인 금지).
        weakening = None
        if isinstance(upside, (int, float)) and isinstance(basis_ret, (int, float)):
            weakening = (float(upside) - float(basis_ret) <= -2.0) or float(upside) <= -5.0
        elif isinstance(upside, (int, float)) and basis_ret is None:
            weakening = float(upside) <= -5.0
        cond = L.evaluate_condition(last_px=px, observed_px=obs, zone_low=zl, zone_high=zh,
                                    stop_pct=stop_pct, valid_until=valid_until, now=now,
                                    stale_age_sec=stale_age, stale_sec=spec["stale_sec"],
                                    upside_metric_pct=upside, upside_weak_pct=None,
                                    upside_weakening=weakening)
        if cond["action"] == "KEEP":
            pipe.con.execute("UPDATE rec_state SET last_px=?, last_checked_at=?, updated_at=? WHERE rec_id=?",
                             (px, now, iso(now), rid))
            pipe.con.commit()
            continue
        kind = "change" if cond["action"] == "CHANGE" else "retract"
        new_state = "CHANGED" if kind == "change" else "RETRACTED"
        if kind == "change":
            last = pipe.con.execute("SELECT MAX(at) FROM rec_event WHERE rec_id=? AND event_kind='change'",
                                    (rid,)).fetchone()[0]
            if last and now - int(parse_ts(last) or 0) < 600:
                # 같은 추천에 10분 내 반복 '조건 변경'은 보내지 않는다(알림 소음 방지).
                continue
        already = pipe.con.execute("SELECT 1 FROM rec_event WHERE rec_id=? AND event_kind=? AND reason_code=?",
                                   (rid, kind, cond["reason_code"])).fetchone()
        if already:
            pipe.con.execute("UPDATE rec_state SET last_px=?, last_checked_at=?, updated_at=? WHERE rec_id=?",
                             (px, now, iso(now), rid))
            pipe.con.commit()
            continue
        msg_id, msg_kind = None, None
        text = build_rec_message(rid, spec["market"], symbol, spec["version"],
                                 "원 추천 추적", px, spec["valid_sec"],
                                 "%s · 재확인: %s" % (cond["reason_text"], cond["reason_code"]),
                                 name=name, kind=("change" if kind == "change" else "retract"))
        if visible and pipe.sender is not None:
            res = pipe.alert_change(rid, kind=kind, reason=cond["reason_text"], text=text)
            if res.get("ok"):
                msg_id, msg_kind = res.get("message_id"), kind
                out["messages"] += 1
        L.record_event(pipe.con, rec_id=rid, at=iso(now), event_kind=kind,
                       reason_code=cond["reason_code"], reason_text=cond["reason_text"],
                       detail=dict(cond.get("detail") or {}, px=px,
                                   prior_state=state, sent_message_id=(ob[1] if ob else None)),
                       message_kind=msg_kind, message_id=msg_id, state_after=new_state,
                       visible_to_user=visible)
        nz = cond.get("new_zone")
        pipe.con.execute(
            "UPDATE rec_state SET state=?, n_changes=n_changes+?, zone_low=COALESCE(?,zone_low),"
            " zone_high=COALESCE(?,zone_high), last_px=?, last_checked_at=?, updated_at=? WHERE rec_id=?",
            (new_state, 1 if kind == "change" else 0,
             (nz[0] if nz else None), (nz[1] if nz else None), px, now, iso(now), rid))
        pipe.con.commit()
        out["events"] += 1
        out["changed" if kind == "change" else "retracted"] += 1
        out["details"].append(dict(rec_id=rid, symbol=symbol, action=kind,
                                   reason=cond["reason_code"], visible=visible,
                                   message_id=msg_id))
        if verbose:
            print("  [%s] %s %s %s" % (kind, rid, symbol, cond["reason_code"]))
    return out


def dual_time_pass(pipe, spec, now, *, bars, lookback_sec=6 * 3600, hold_sec=None, limit=40):
    """3항: 판단 시각·발송 시각 각각의 진입 가능가·가정 체결가·지연·모의손익·급등·미체결·만료."""
    now = int(now or now_epoch())
    hold = int(hold_sec or (3600 if spec["cadence"] == "intraday" else 86400))
    rows = pipe.con.execute(
        "SELECT rec_id, symbol, COALESCE(decision_ts, judged_at), sent_at, valid_until, zone_low, zone_high, observed_px,"
        " stop_pct, target_pct, cost_bp, exp_return_pct FROM rec_state"
        " WHERE market=? AND strategy=? AND judged_at>=? ORDER BY judged_at DESC LIMIT ?",
        (spec["market"], spec["strategy"], now - lookback_sec, limit)).fetchall()
    n = 0
    for (rid, symbol, judged_at, sent_at, valid_until, zl, zh, obs, stop_pct, target_pct,
         cost_bp, exp_ret) in rows:
        prov = pipe.con.execute("SELECT data_provenance FROM recommendation WHERE rec_id=?",
                                (rid,)).fetchone()
        # 검토 가격 범위는 **판단 당시 값**(rec_item, append-only)을 쓴다 — 이후 변경이 과거를 덮지 않게.
        zj = dict(pipe.con.execute("SELECT item_key, value FROM rec_item WHERE rec_id=? AND item_key IN "
                                   "('entry_zone_low','entry_zone_high')", (rid,)).fetchall())
        zl = zj.get("entry_zone_low", zl)
        zh = zj.get("entry_zone_high", zh)
        mkt = spec["market"]
        # UP 원장의 종목 코드는 KRW- 접두를 포함한 채로 1분봉 DB(시장 열)와 일치한다.
        ev = L.evaluate_dual_time(bars=bars, market=mkt, symbol=symbol, judged_at=judged_at,
                                  sent_at=sent_at, valid_until=valid_until, zone_low=zl, zone_high=zh,
                                  observed_px=obs, cost_bp=cost_bp, hold_sec=hold,
                                  exp_return_pct=exp_ret, target_pct=target_pct, stop_pct=stop_pct,
                                  provenance=("prospective" if prov and prov[0] == "prospective_shadow"
                                              else "backfill"), at=now)
        ev["rec_id"] = rid
        L.save_dual_time(pipe.con, ev)
        n += 1
    return n


def failure_pass(pipe, spec, now):
    """4항: 확정 결과(또는 미체결·만료)를 6분류로 누적한다. 백필은 is_backfill=1 로 분리."""
    now = int(now or now_epoch())
    rows = pipe.con.execute(
        "SELECT o.rec_id, o.realized_pct, o.entry_px, o.mfe_pct, o.mae_pct, o.win,"
        " r.data_provenance, s.target_pct, s.stop_pct, s.recv_lag_sec, s.entry_delay_sec,"
        " d.latency_sec, d.judged_fillable, d.sent_fillable, d.actual_max_pct"
        " FROM outcome o JOIN recommendation r ON r.rec_id=o.rec_id"
        " LEFT JOIN rec_state s ON s.rec_id=o.rec_id"
        " LEFT JOIN dual_time_eval d ON d.rec_id=o.rec_id"
        " WHERE r.market=? AND r.strategy=? AND NOT EXISTS"
        " (SELECT 1 FROM failure_class f WHERE f.rec_id=o.rec_id) LIMIT 400",
        (spec["market"], spec["version"])).fetchall()   # recommendation.strategy 열에는 정확 버전이 들어간다
    added = 0
    for (rid, pnl, entry, mfe, mae, win, prov, target, stop, recv_lag, entry_delay, latency,
         jf, sf, amax) in rows:
        cls, ev = L.classify_failure(pnl_pct=pnl, filled=(entry is not None), mfe_pct=mfe,
                                     mae_pct=mae, target_pct=target, stop_pct=stop,
                                     judged_fillable=(None if jf is None else bool(jf)),
                                     sent_fillable=(None if sf is None else bool(sf)),
                                     latency_sec=latency, entry_delay_sec=entry_delay,
                                     recv_lag_sec=recv_lag, actual_max_pct=amax)
        if not cls:
            continue
        is_backfill = (prov or "") != "prospective_shadow"
        if L.save_failure(pipe.con, rec_id=rid, class_code=cls, at=iso(now),
                          is_backfill=is_backfill, evidence=ev):
            added += 1
    return added


def lifecycle_post(pipe, specs, now, *, bars, verbose=False):
    """회차 후처리: 조건 변경·철회 → 이중 시각 평가 → 실패 6분류 → 놓친 급등 누적."""
    out = dict(changes={}, dual=0, failures={}, missed={})
    for spec in specs:
        doc, rows, _age, err = read_source(spec)
        if err:
            out["changes"]["%s/%s" % (spec["market"], spec["strategy"])] = dict(error=err)
            continue
        key = "%s/%s" % (spec["market"], spec["strategy"])
        out["changes"][key] = process_changes(pipe, spec, rows, now, bars=bars, verbose=verbose)
        out["dual"] += dual_time_pass(pipe, spec, now, bars=bars)
        out["failures"][key] = failure_pass(pipe, spec, now)
    markets = sorted({s["market"] for s in specs})
    out["missed"] = L.collect_missed_surges(pipe.con, markets=markets, bars=bars, now=now)
    # 87차 트랙C: 미측정 확률·도달시간을 독립 Shadow 채점으로 넘긴다(지평 지난 행만, 회당 상한).
    try:
        import rec_shadow_score as SS
        out["shadow_score"] = SS.score_pass(pipe.con, bars=bars, now=now, limit=10)
        # 88차 트랙C 4항: 지평+1시간 재채점을 **별도 보존**(최초 채점 덮어쓰기 금지, 회당 상한).
        out["shadow_rescore"] = SS.rescore_pass(pipe.con, bars=bars, now=now, limit=5)
    except Exception as exc:
        out["shadow_score_error"] = "%s:%s" % (type(exc).__name__, exc)
    return out


def recompute_derived(db_path=DB_DEFAULT, *, now=None, verbose=False):
    """파생 원장(이중시각·6분류·놓친급등)을 **다시 계산**한다(규칙 변경 시 정합 유지용).

    근거 데이터는 원장 입력(전진 장부·1분봉·급등 로그)이므로 재계산해도 새 사실을 만들지 않는다.
    recommendation/rec_item/rec_event(감사 기록)는 건드리지 않는다.
    """
    now = int(now or now_epoch())
    pipe = open_pipeline(db_path, send_mode="off")
    bars = L.Bars()
    try:
        pipe.con.execute("DELETE FROM dual_time_eval")
        pipe.con.execute("DELETE FROM failure_class")
        pipe.con.execute("DELETE FROM missed_surge")
        pipe.con.commit()
        out = dict(dual=0, failures={})
        for spec in SPECS:
            out["dual"] += dual_time_pass(pipe, spec, now, bars=bars)
            out["failures"]["%s/%s" % (spec["market"], spec["strategy"])] = failure_pass(pipe, spec, now)
        out["missed"] = L.collect_missed_surges(pipe.con, markets=sorted({s["market"] for s in SPECS}),
                                                bars=bars, now=now)
        out["at"] = iso(now)
        return out
    finally:
        bars.close()
        pipe.con.close()


def record_round(pipe, *, now, trigger, send_mode, status, res, lifecycle, elapsed_ms, note=None):
    """예약 회차 1회를 DB·JSONL 에 남긴다(실행 시각·후보·통과·발송·차단 사유)."""
    per = {}
    n_cand = n_ready = n_elig = n_sent = n_chg = n_ret = 0
    n_back = n_eval = 0
    blocked = {}
    for key, r in (res.get("markets") or {}).items():
        per[key] = dict(status=r.get("status"), detail=r.get("detail"),
                        n_new=r.get("n_new", 0), n_evaluated=r.get("n_evaluated"),
                        n_recorded=r.get("n_recorded", 0),
                        n_ready=r.get("n_ready", 0), n_eligible=r.get("n_eligible", 0),
                        n_sent=r.get("n_sent", 0), blocked_reasons=r.get("blocked") or {},
                        n_prospective=r.get("n_prospective", 0), n_backfill=r.get("n_backfill", 0),
                        n_backlog_skipped=r.get("n_backlog_skipped", 0),
                        send_note=getattr(pipe, "send_mode_note", None))
        n_cand += int(r.get("n_new") or 0)          # 실시간 후보만(87차)
        n_back += int(r.get("n_backfill") or 0)
        n_eval += int(r.get("n_evaluated") if r.get("n_evaluated") is not None
                      else (int(r.get("n_new") or 0) + int(r.get("n_backfill") or 0)))
        n_ready += int(r.get("n_ready") or 0)
        n_elig += int(r.get("n_eligible") or 0)
        n_sent += int(r.get("n_sent") or 0)
        for k, v in (r.get("blocked") or {}).items():
            blocked[k] = blocked.get(k, 0) + int(v)
    for key, c in (lifecycle.get("changes") or {}).items():
        if isinstance(c, dict) and "error" not in c:
            n_chg += int(c.get("changed") or 0)
            n_ret += int(c.get("retracted") or 0)
    cur = pipe.con.execute(
        "INSERT INTO scheduled_round(at,trigger,send_mode,status,n_candidates,n_ready,n_eligible,"
        "n_sent,n_changed,n_retracted,elapsed_ms,markets_json,blocked_json,note)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (iso(now), trigger, send_mode, status, n_cand, n_ready, n_elig, n_sent, n_chg, n_ret,
         int(elapsed_ms), json.dumps(per, ensure_ascii=False), json.dumps(blocked, ensure_ascii=False),
         note))
    pipe.con.commit()
    rec = dict(round_id=cur.lastrowid, at=iso(now), trigger=trigger, send_mode=send_mode,
               status=status, n_candidates=n_cand, n_evaluated=n_eval, n_backfill=n_back,
               n_ready=n_ready, n_eligible=n_elig,
               n_sent=n_sent, n_changed=n_chg, n_retracted=n_ret, elapsed_ms=int(elapsed_ms),
               markets=per, blocked=blocked, lifecycle=lifecycle,
               statuses=res.get("statuses"), expired=res.get("expired"),
               send_note=getattr(pipe, "send_mode_note", None), note=note)
    ROUND_LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(ROUND_LOG, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return rec


def acquire_lock():
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.write(fd, str(os.getpid()).encode())
        os.close(fd)
        return True
    except FileExistsError:
        stale = False
        try:
            pid_txt = LOCK_PATH.read_text(encoding="utf-8", errors="ignore").strip()
            if pid_txt.isdigit():
                pid = int(pid_txt)
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    stale = True
                except PermissionError:
                    stale = False
        except OSError:
            pass
        try:
            age = time.time() - LOCK_PATH.stat().st_mtime
        except OSError:
            age = 0
        if stale or age > 90:              # 죽은 프로세스·만료 잠금 즉시 회수
            LOCK_PATH.unlink(missing_ok=True)
            return acquire_lock()
        return False


def release_lock():
    try:
        LOCK_PATH.unlink(missing_ok=True)
    except OSError:
        pass


def scheduled_round(db_path=DB_DEFAULT, *, send_mode="off", trigger="scheduled", now=None,
                    verbose=False, with_lifecycle=True):
    """**예약 회차 진입점** — 3시장 1회 평가 + 생애주기 후처리 + 회차 기록 + 04시 요약 갱신.

    · 겹침 잠금(동시 실행 방지) — 이미 돌고 있으면 SKIPPED_OVERLAP 기록만 남기고 끝난다.
    · AI 호출·과금 0(Python 전용). 60초 상한 안에서 끝나도록 각 단계 상한을 둔다.
    """
    t0 = time.monotonic()
    now = int(now or now_epoch())
    if not acquire_lock():
        return dict(at=iso(now), status="SKIPPED_OVERLAP", trigger=trigger, send_mode=send_mode,
                    detail="이전 회차가 아직 실행 중(잠금)")
    bars = L.Bars()
    pipe = None
    try:
        # ── 지시 #21914 2항: 급등 **진행 중** 알림은 회차 맨 앞에서 처리한다(발견 회차 안 즉시 발송).
        #    생명주기 후처리가 꼬리를 길게 쓰기 전에 보내야 '즉시'가 지켜지고,
        #    10초 예산으로 잠근다(45초 상한 보호). 실패해도 추천 회차는 계속된다.
        surge = None
        try:
            import rec_surge_alert as SA
            pipe0 = open_pipeline(db_path, send_mode=send_mode)
            try:
                cfg_sa = SA.load_config()
                surge = SA.ongoing_pass(pipe0.con, now=now, budget_sec=10.0, verbose=verbose)
                try:
                    # #22455·#22652: 발송(관측) 시점 이후 5·15·30분 가격 경로를 **회차마다** 기록한다.
                    #   진행 중(관측가) + 전조(판단 관측가) 둘 다 — 미검증 참고 발송도 계속 추적된다.
                    surge["paths"] = SA.track_paths(pipe0.con, now=now, cfg=cfg_sa)
                except Exception as exc:          # 경로 기록 실패가 알림·추천 회차를 깨지 않는다
                    surge["paths_error"] = "%s:%s" % (type(exc).__name__, exc)
            finally:
                pipe0.con.close()
        except Exception as exc:                  # 알림 실패가 추천 회차를 깨지 않는다
            surge = dict(error="%s:%s" % (type(exc).__name__, exc), sent=0)
        res = cycle_all(db_path, send_mode=send_mode, now=now, verbose=verbose, bars=bars,
                        keep_open=True)
        pipe = res.pop("_pipe", None) or open_pipeline(db_path, send_mode=send_mode)
        lifecycle = lifecycle_post(pipe, SPECS, now, bars=bars, verbose=verbose) if with_lifecycle \
            else dict(changes={}, dual=0, failures={}, missed={})
        status = ("DATA_GAP" if res.get("statuses") and all(v == "DATA_GAP"
                                                            for v in res["statuses"].values()) else "OK")
        # 재학습 연결: 6시간에 1회 성공·실패·놓친급등 라벨을 내보낸다(연구 전용, 자동 적용 없음).
        try:
            last_exp = pipe.con.execute("SELECT MAX(at) FROM relearn_export").fetchone()[0]
            if not last_exp or now - int(L.parse_ts(last_exp) or 0) >= 6 * 3600:
                lifecycle["relearn"] = L.export_relearn(
                    pipe.con, out_path=WORK85 / "relearn_export.json", at=iso(now))
        except Exception as exc:
            lifecycle["relearn_error"] = "%s:%s" % (type(exc).__name__, exc)
        elapsed = (time.monotonic() - t0) * 1000
        rec = record_round(pipe, now=now, trigger=trigger, send_mode=send_mode, status=status,
                           res=res, lifecycle=lifecycle, elapsed_ms=elapsed, note=None)
        rec["surge_alert"] = surge
        daily = None
        try:
            import rec_daily_status as DS
            daily = DS.write_status(db_path=db_path, now=now, out=None)
        except Exception as exc:
            rec["daily_status_error"] = "%s:%s" % (type(exc).__name__, exc)
        rec["daily_one_lines"] = (daily or {}).get("one_lines")
        rec["surge_lines"] = (daily or {}).get("surge_lines")
        pipe.con.close()
        return rec
    finally:
        bars.close()
        release_lock()


def cycle_all(db_path=DB_DEFAULT, *, send_mode="off", now=None, verbose=False,
              reset_cursor_hours=None, bars=None, keep_open=False):
    pipe = open_pipeline(db_path, send_mode=send_mode)
    bars = bars or L.Bars()
    now = int(now or now_epoch())
    if reset_cursor_hours:
        for spec in SPECS:
            cursor_set(pipe, spec["market"], spec["strategy"], now - int(reset_cursor_hours * 3600),
                       note="cursor_reset_for_replay(%sh)" % reset_cursor_hours)
    # 기준선 원장 = 같은 시장의 첫 전략(UP=GEN3, KR=S16, US=GEN16)
    baseline_by_market = {}
    for spec in SPECS:
        baseline_by_market.setdefault(spec["market"], spec["strategy"])
    out = dict(at=iso(now), send_mode=send_mode, db=str(db_path), markets={}, expired=[],
               linked=[], sendable_markets=[])
    for spec in SPECS:
        base_rows = None
        if spec["strategy"] != baseline_by_market[spec["market"]]:
            bspec = next(s for s in SPECS if s["market"] == spec["market"]
                         and s["strategy"] == baseline_by_market[spec["market"]])
            _d, base_rows, _a, _e = read_source(bspec)
        r = eval_strategy(pipe, spec, now, send_mode=send_mode, baseline_rows=base_rows,
                          verbose=verbose, bars=bars)
        out["markets"]["%s/%s" % (spec["market"], spec["strategy"])] = r
        if r.get("n_eligible"):
            out["sendable_markets"].append("%s/%s" % (spec["market"], spec["strategy"]))
        out["linked"].extend(link_outcomes(pipe, spec, now))
    out["expired"] = expire_queue(pipe, now)
    out["statuses"] = {k: v["status"] for k, v in out["markets"].items()}
    out["readiness"] = P.market_readiness()
    if keep_open:
        out["_pipe"] = pipe
    else:
        pipe.con.close()
    return out


def status_report(db_path=DB_DEFAULT):
    pipe = open_pipeline(db_path)
    con = pipe.con
    out = dict(at=iso(now_epoch()), db=str(db_path), gate=gate_config(),
               approved=approved_versions())
    out["cursors"] = [dict(zip(("market", "strategy", "last_epoch", "updated_at"),
                               (r[0], r[1], r[2], r[3])))
                      for r in con.execute("SELECT market,strategy,last_epoch,updated_at FROM link_cursor")]
    out["cycles"] = [dict(zip(("at", "market", "strategy", "status", "detail", "n_source", "n_new",
                               "n_recorded", "n_eligible"), r))
                     for r in con.execute("SELECT at,market,strategy,status,detail,n_source,n_new,"
                                          "n_recorded,n_gate_eligible FROM cycle_market "
                                          "ORDER BY id DESC LIMIT 10")]
    out["recommendations"] = [dict(zip(("market", "strategy", "provenance", "n"), r))
                              for r in con.execute("SELECT market,strategy,data_provenance,COUNT(*) "
                                                   "FROM recommendation "
                                                   "GROUP BY market,strategy,data_provenance")]
    out["tier_scope"] = dict(
        realtime=R.tier_counts(con, R.SCOPE_REALTIME),
        backfill=R.tier_counts(con, R.SCOPE_BACKFILL),
        review_realtime=R.count_scope(con, R.SCOPE_REALTIME, tier="매수 검토 가능"),
        review_backfill=R.count_scope(con, R.SCOPE_BACKFILL, tier="매수 검토 가능"),
        note=R.SCOPE_NOTE)
    out["judgment"] = dict(realtime=R.judgment_summary(con, R.SCOPE_REALTIME),
                           backfill=R.judgment_summary(con, R.SCOPE_BACKFILL))
    out["outbox"] = [dict(zip(("state", "n"), r))
                     for r in con.execute("SELECT state,COUNT(*) FROM outbox GROUP BY state")]
    out["gates"] = [dict(zip(("eligible", "failing", "n"), r))
                    for r in con.execute("SELECT eligible,failing,COUNT(*) FROM gate_eval "
                                         "GROUP BY eligible,failing ORDER BY 3 DESC LIMIT 8")]
    out["outcomes"] = con.execute("SELECT COUNT(*) FROM outcome").fetchone()[0]
    con.close()
    return out


# ─────────────────────────────────────────────────────────── 생애주기 종단 시험 (#16933 5항)
def lifecycle_test(tmpdir=None):
    """후보 발견 → 기준 통과 → 발송 대기열 → 서버 접수(모의) → 조건 변경·철회 → 결과 확정을
    **동일 rec_id** 로 연결해 검증한다. 운영 텔레그램 호출 0·실제 원장 쓰기 0.

    PASS/FAIL 을 반환하며, 실패 항목은 실제 값과 함께 남긴다.
    """
    tmp = Path(tmpdir or (WORK85 / "lifecycle_test")) / ("run" + datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    tmp.mkdir(parents=True, exist_ok=True)
    checks = []
    global GATE_PATH, APPROVED_PATH, ROUND_LOG
    # #21914: 3단계 알림 모듈이 회귀 시험에서 **실제 텔레그램**을 부르지 않게 한다.
    _surge_env = os.environ.get("REC_SURGE_ALERT_NO_SEND")
    os.environ["REC_SURGE_ALERT_NO_SEND"] = "1"
    _alert_ledger = ROOT / "research" / ".p85_track_e" / "surge_alert_delivery.jsonl"
    _alert_lines_before = (len(_alert_ledger.read_text(encoding="utf-8").splitlines())
                           if _alert_ledger.exists() else 0)

    def chk(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    now = now_epoch()
    prod_before = P.production_ledger_fingerprint()
    saved = (GATE_PATH, APPROVED_PATH, ROUND_LOG)
    GATE_PATH = tmp / "gate.json"
    APPROVED_PATH = tmp / "approved.json"
    ROUND_LOG = tmp / "rounds.jsonl"
    globals().update(GATE_PATH=GATE_PATH, APPROVED_PATH=APPROVED_PATH, ROUND_LOG=ROUND_LOG)
    mock = P.MockSender(tmp / "mock")
    pipe = None
    try:
        # ── 합성 1분봉: A = 판단 시점 100.0(범위 안) → 이후 102.0(범위 이탈)
        bars_db = tmp / "bars.db"
        c = sqlite3.connect(bars_db)
        c.execute("CREATE TABLE candles_1m(market TEXT, ts_utc TEXT, open REAL, high REAL, low REAL,"
                  " close REAL, PRIMARY KEY(market, ts_utc))")
        c.execute("CREATE TABLE bar_receipts(market TEXT, bar_ts INTEGER, received_at INTEGER,"
                  " PRIMARY KEY(market, bar_ts))")
        base = (now // 60) * 60
        t0 = base - 7200
        for i in range(0, 131):                      # t0 ~ base+600(2시간+10분)
            ep = t0 + i * 60
            px = 100.0 if ep <= base - 240 else 102.0
            c.execute("INSERT INTO candles_1m VALUES('KRW-TEST',?,?,?,?,?)",
                      (utc := datetime.fromtimestamp(ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                       px, px + 0.05, px - 0.05, px))
            c.execute("INSERT INTO bar_receipts VALUES('KRW-TEST',?,?)", (ep, ep + 5))
        for i in range(0, 131):                      # B/C/D: 범위 안
            ep = t0 + i * 60
            for sym, px in (("KRW-TEST2", 50.0),
                            ("KRW-TEST3", 20.0 if ep <= base - 120 else 20.02),
                            ("KRW-TEST4", 30.0 if ep <= now else 31.0)):
                c.execute("INSERT INTO candles_1m VALUES(?,?,?,?,?,?)",
                          (sym, datetime.fromtimestamp(ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                           px, px + 0.02, px - 0.02, px))
                c.execute("INSERT INTO bar_receipts VALUES(?,?,?)", (sym, ep, ep + 5))
        c.commit()
        c.close()
        bars = L.Bars({"UP": str(bars_db)})

        # ── 합성 원장: 전진 130건(양수) + 기준선 행 + 신규 후보 3건
        closed = [dict(id="T-%03d" % i, symbol="KRW-OLD", signal_bar_ts="2026-11-20T00:00:00",
                       signal_bar_epoch=now - 5 * 86400 + i * 60, decision_epoch=now - 5 * 86400 + i * 60,
                       signal_bar_close=100.0, entry_price=100.0, exit_price=100.5,
                       exit_ts_epoch=now - 5 * 86400 + i * 60 + 7200,
                       pnl_pct=round(0.30 + (i % 10) * 0.045, 4),
                       mfe_pct=0.8, mae_pct=-0.2, exit_reason="120분 만기", entry_delay_sec=30,
                       first_received_epoch=now - 5 * 86400 + i * 60 + 20, recv_lag_sec=20)
                  for i in range(130)]
        baseline = [dict(x, id="B-%03d" % i, pnl_pct=0.1, symbol="KRW-BASE", status="closed")
                    for i, x in enumerate(closed)]
        open_rows = [
            dict(id="T-A", symbol="KRW-TEST", signal_bar_ts="2026-11-25T00:00:00",
                 signal_bar_epoch=base - 420, decision_epoch=base - 240, signal_bar_close=100.0,
                 first_received_epoch=now - 410, metrics={"ret_60m_pct": -1.8}),
            dict(id="T-B", symbol="KRW-TEST2", signal_bar_ts="2026-11-25T00:00:00",
                 signal_bar_epoch=base - 420, decision_epoch=base - 240, signal_bar_close=50.0,
                 first_received_epoch=now - 410, metrics={"ret_60m_pct": -1.2}),
            dict(id="T-C", symbol="KRW-TEST3", signal_bar_ts="2026-11-25T00:00:00",
                 signal_bar_epoch=base - 420, decision_epoch=base - 240, signal_bar_close=20.0,
                 first_received_epoch=now - 410, metrics={"ret_60m_pct": 3.0}),
        ]
        ledger = tmp / "forward_trades_test.json"
        L.save_json(ledger, dict(last_run_at=iso(now), forward_started_at=iso(now - 30 * 86400),
                                 closed=closed, open=open_rows, pending=[]))
        spec = dict(market="UP", strategy="UP_TEST", version="UP_TEST/V1", ledger=str(ledger),
                    db=str(bars_db), cadence="intraday", stale_sec=1800, valid_sec=900, cost_bp=20.0,
                    target_pct=3.0, stop_pct=-2.0, baseline="test", drawdown_limit_pct=-25.0)

        # ── 1) 게이트 닫힘: 후보 기록·준비 상태 READY · 자격 0 · 발송 0
        L.save_json(GATE_PATH, {"version": "rec_send_gate/1.0.0", "live_enabled": False,
                                "markets": {"UP": {"enabled": False}}, "required": gate_config()["required"]})
        L.save_json(APPROVED_PATH, {"approved": []})
        pipe = P.Pipeline(tmp / "rec.db", mock, allow_production=False)
        pipe.con.executescript(LINK_SCHEMA)
        L.ensure_schema(pipe.con)
        pipe.send_mode_note = "mock(격리 응답)"
        cursor_set(pipe, "UP", "UP_TEST", now - 1000, note="lifecycle_test")
        r1 = eval_strategy(pipe, spec, now, send_mode="mock", baseline_rows=baseline, bars=bars)
        rec_a = next((x for x in r1["records"] if x["symbol"] == "KRW-TEST"), None)
        chk("종단: 후보 발견·기록", r1["status"] == "SIGNALS" and rec_a and rec_a["result"] == "inserted",
            r1["status"])
        chk("종단: 준비 상태 READY(자료 충족)", rec_a and rec_a["readiness"] == "READY",
            rec_a.get("readiness") if rec_a else None)
        chk("종단: 자격 미충족(게이트) 차단 사유 기록",
            rec_a and not rec_a["eligible"] and
            {"version_approved", "market_enabled"} <= set(rec_a["failing"]), rec_a.get("failing") if rec_a else None)
        chk("종단: 자격 없으면 대기열·발송 0",
            pipe.con.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0 and mock.sent == 0,
            {"outbox": pipe.con.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], "mock": mock.sent})
        rid_a = rec_a["rec_id"]
        chk("종단: first_received_ts 원장 기록",
            pipe.con.execute("SELECT value FROM rec_item WHERE rec_id=? AND item_key='first_received_ts'",
                             (rid_a,)).fetchone()[0] == float(now - 410))
        chk("종단: 종목명 '(이름/코드)' 원장 기록",
            bool(pipe.con.execute("SELECT 1 FROM rec_item WHERE rec_id=? AND item_key='symbol_name'",
                                  (rid_a,)).fetchone()))

        # ── 2) 게이트 열림(승인·개방·live) → **새 승인 없이** 자격 통과·모의 접수
        L.save_json(GATE_PATH, {"version": "rec_send_gate/1.0.0", "live_enabled": True,
                                "markets": {"UP": {"enabled": True}}, "required": gate_config()["required"]})
        L.save_json(APPROVED_PATH, {"approved": [spec["version"]]})
        res_round = dict(markets={}, statuses={})
        still = pipe.sender
        pipe.sender = mock
        pipe.guard = P.GuardedSender(mock, allow_production=False)
        cursor_set(pipe, "UP", "UP_TEST", now - 1000, note="lifecycle_test reopen")
        r2 = eval_strategy(pipe, spec, now, send_mode="mock", baseline_rows=baseline, bars=bars)
        res_round["markets"]["UP/UP_TEST"] = r2
        res_round["statuses"] = {"UP/UP_TEST": r2["status"]}
        chk("종단: 게이트 전 조건 통과 시에만 자격", r2["n_eligible"] >= 1, r2["n_eligible"])
        chk("종단: 자격 후 새 승인 없이 모의 서버접수",
            r2["n_sent"] >= 1 and mock.sent >= 1, {"n_sent": r2["n_sent"], "mock": mock.sent})
        rid_c = next(x["rec_id"] for x in r2["records"] if x["symbol"] == "KRW-TEST3")
        rid_b = next(x["rec_id"] for x in r2["records"] if x["symbol"] == "KRW-TEST2")
        ob = pipe.con.execute("SELECT state, message_id FROM outbox WHERE signal_id=?", (rid_a,)).fetchone()
        chk("종단: 같은 rec_id 가 대기열→서버접수로 연결", ob and ob[0] == "SERVER_ACCEPTED" and ob[1], ob)

        # ── 3) 이중 시각 평가 — 판단 시각 진입 가능, 발송 시각(300초 뒤) 불가
        n_dual = dual_time_pass(pipe, spec, now, bars=bars)
        d = pipe.con.execute("SELECT judged_fillable, sent_fillable, latency_sec FROM dual_time_eval"
                             " WHERE rec_id=?", (rid_a,)).fetchone()
        chk("종단: 이중 시각 평가 저장", n_dual >= 1 and d is not None, {"n": n_dual, "row": d})
        chk("종단: 판단/발송 시각 진입 가능성 분리",
            d and d[0] == 1 and d[1] == 0 and d[2] >= 240, d)

        # ── 4) 동일 rec_id 조건 변경(상승 근거 약화) · 철회(가격 범위 이탈)
        _doc, rows, _a, _e = read_source(spec)
        ch = process_changes(pipe, spec, rows, now, bars=bars)
        ev_a = pipe.con.execute("SELECT event_kind,reason_code,message_kind,message_id,visible_to_user"
                                " FROM rec_event WHERE rec_id=? ORDER BY event_id DESC", (rid_a,)).fetchone()
        ev_c = pipe.con.execute("SELECT event_kind,reason_code,message_kind,message_id,visible_to_user"
                                " FROM rec_event WHERE rec_id=?", (rid_c,)).fetchone()
        chk("종단: 철회 사유=가격 검토 범위 이탈", ev_a and ev_a[0] == "retract"
            and ev_a[1] == "price_deviation_up", ev_a)
        chk("종단: 철회 메시지 같은 rec_id·모의 접수", ev_a and ev_a[2] == "retract" and ev_a[3],
            ev_a)
        chk("종단: 조건 변경 사유=상승 근거 약화", ev_c and ev_c[0] == "change"
            and ev_c[1] == "upside_weakening", ev_c)
        chk("종단: 변경 메시지 종목명 포함",
            "KRW-TEST3" in (build_rec_message(rid_c, "UP", "KRW-TEST3", spec["version"], "추적", 20.0, 900,
                                              "상승 근거 약화", name="테스트3", kind="change")), None)

        # 미발송 추천은 알림 없이 내부 기록만
        rid_d, st_d = pipe.record(market="UP", symbol="KRW-TEST4", symbol_name="테스트4",
                                  model_version=spec["version"], signal_ts=now - 400, recommend_ts=now,
                                  observed_price=29.0, entry_zone=(28.94, 29.06), valid_sec=900,
                                  tier="실험 후보", tier_reason="forward_insufficient(n=0)",
                                  rationale="t", items={"fwd_n": 0, "cost_bp": 20.0, "sell_target_pct": 3.0,
                                                        "downside_risk_pct": -2.0})
        pipe.con.execute("INSERT OR REPLACE INTO rec_state(rec_id,market,strategy,symbol,symbol_name,version,"
                         "judged_at,valid_until,zone_low,zone_high,observed_px,stop_pct,target_pct,cost_bp,"
                         "state,last_px,last_checked_at,n_changes,updated_at)"
                         " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'ACTIVE',?,?,0,?)",
                         (rid_d, "UP", "UP_TEST", "KRW-TEST4", "테스트4", spec["version"], now, now + 900,
                          28.94, 29.06, 29.0, -2.0, 3.0, 20.0, 30.0, now, iso(now)))
        pipe.con.commit()
        process_changes(pipe, spec, rows, now, bars=bars)
        ev_d = pipe.con.execute("SELECT event_kind,message_kind,visible_to_user FROM rec_event WHERE rec_id=?",
                                (rid_d,)).fetchone()
        chk("종단: 미발송 추천은 철회 알림 없이 내부 기록만", ev_d and ev_d[1] is None
            and ev_d[2] == 0, ev_d)

        # ── 5) 결과 확정 → 6분류 누적(실시간, 백필 아님)
        closed2 = list(closed) + [dict(open_rows[1], id="T-B", status="closed", entry_price=50.0,
                                       exit_price=49.4, exit_ts_epoch=now, pnl_pct=-1.2, mfe_pct=2.0,
                                       mae_pct=-1.6, exit_reason="120분 만기", entry_delay_sec=30)]
        L.save_json(ledger, dict(last_run_at=iso(now), forward_started_at=iso(now - 30 * 86400),
                                 closed=closed2, open=[open_rows[0], open_rows[2]], pending=[]))
        linked = link_outcomes(pipe, spec, now)
        outrow = pipe.con.execute("SELECT realized_pct, settle_basis FROM outcome WHERE rec_id=?",
                                  (rid_b,)).fetchone()
        fl = pipe.con.execute("SELECT state, trade_id FROM outbox WHERE signal_id=?", (rid_b,)).fetchone()
        chk("종단: 결과 확정·원장 연결(CONFIRMED)", outrow is not None and fl and fl[0] == "CONFIRMED",
            {"outcome": outrow, "outbox": fl})
        n_fail = failure_pass(pipe, spec, now)
        fc = pipe.con.execute("SELECT class_code, is_backfill FROM failure_class WHERE rec_id=?",
                              (rid_b,)).fetchone()
        chk("종단: 실패 6분류 누적(진입 후 반전)", fc and fc[0] == "진입 후 반전", fc)
        chk("종단: 실시간 포착은 백필로 계상하지 않음", fc and fc[1] == 0, fc)

        # ── 6) 재학습 내보내기
        exp = L.export_relearn(pipe.con, out_path=tmp / "relearn.json", at=iso(now))
        chk("종단: 재학습 내보내기(연구 전용·해시)", exp["sha256"] and
            exp["counters"]["failure_by_class"].get("진입 후 반전", {}).get("realtime", 0) >= 1,
            exp["counters"]["failure_by_class"])

        # ── 7) 04시 1줄 요약 — 3구분
        import rec_daily_status as DS
        rd = record_round(pipe, now=now, trigger="lifecycle_test", send_mode="mock", status="OK",
                          res=res_round, lifecycle=dict(changes={}), elapsed_ms=1)
        st_sent = DS.build_status(db_path=str(tmp / "rec.db"), now=now)
        chk("종단: 04시 요약 '발송' 표시", "업비트: 발송" in st_sent["one_lines"][0], st_sent["one_lines"][0])
        pipe.cycle("KR", "DATA_GAP", "수신·평가 불가 — 원장 정체 99999초")
        pipe.con.execute("INSERT INTO cycle_market(at,market,strategy,status,detail) VALUES(?,?,?,?,?)",
                         (iso(now), "KR", "KR_TEST", "DATA_GAP", "수신·평가 불가 — 원장 정체 99999초"))
        pipe.con.commit()
        st_gap = DS.build_status(db_path=str(tmp / "rec.db"), now=now)
        chk("종단: 04시 요약 '분석 공백' 표시", "분석 공백" in st_gap["one_lines"][1], st_gap["one_lines"][1])
        L.save_json(GATE_PATH, {"version": "rec_send_gate/1.0.0", "live_enabled": False,
                                "markets": {"UP": {"enabled": False}}, "required": gate_config()["required"]})
        L.save_json(APPROVED_PATH, {"approved": []})
        rd2 = record_round(pipe, now=now, trigger="lifecycle_test_closed", send_mode="off", status="OK",
                           res={"markets": {"UP/UP_TEST": dict(r2, n_sent=0, n_eligible=0, n_ready=3, n_new=3)}},
                           lifecycle=dict(changes={}), elapsed_ms=1)
        st_off = DS.build_status(db_path=str(tmp / "rec.db"), now=now)
        chk("종단: 04시 요약 '발송 비활성·실패' 표시", "발송 비활성·실패" in st_off["one_lines"][0],
            st_off["one_lines"][0])

        # ── 8) 경계: 운영 원장 무변경
        prod_after = P.production_ledger_fingerprint()
        chk("종단: 운영 텔레그램 원장 무변경", prod_before == prod_after,
            {"before": prod_before, "after": prod_after})
        chk("종단: 모의 응답만 사용", mock.sent >= 3, mock.sent)
    finally:
        try:
            if pipe is not None:
                pipe.con.close()
        except Exception:
            pass
        GATE_PATH, APPROVED_PATH, ROUND_LOG = saved
        globals().update(GATE_PATH=GATE_PATH, APPROVED_PATH=APPROVED_PATH, ROUND_LOG=ROUND_LOG)

    # #21914: 이 시험이 실제 텔레그램으로 아무것도 내보내지 않았는지 확인하고 원복한다.
    try:
        _alert_lines_after = (len(_alert_ledger.read_text(encoding="utf-8").splitlines())
                              if _alert_ledger.exists() else 0)
        chk("종단: 급등 3단계 알림 운영 발송 0", _alert_lines_after == _alert_lines_before,
            {"before": _alert_lines_before, "after": _alert_lines_after})
    finally:
        if _surge_env is None:
            os.environ.pop("REC_SURGE_ALERT_NO_SEND", None)
        else:
            os.environ["REC_SURGE_ALERT_NO_SEND"] = _surge_env

    ok = sum(1 for x in checks if x["ok"])
    return {"kind": "rec_lifecycle_e2e", "at": iso(now_epoch()), "passed": ok, "total": len(checks),
            "all_pass": ok == len(checks), "checks": checks, "tmp": str(tmp),
            "mock_sent": mock.sent}


# ─────────────────────────────────────────────────────────── 회귀·통합 시험
def selftest(tmpdir=None):
    """모의 응답 회귀 — 발송 게이트 전 조건 + 통합 시험 7종. 운영 채널 호출 0."""
    tmp = Path(tmpdir or (WORK / "selftest")) / ("run" + datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    tmp.mkdir(parents=True, exist_ok=True)
    _surge_env = os.environ.get("REC_SURGE_ALERT_NO_SEND")
    os.environ["REC_SURGE_ALERT_NO_SEND"] = "1"
    mock = P.MockSender(tmp / "mock")
    prod_before = P.production_ledger_fingerprint()
    pipe = P.Pipeline(tmp / "t.db", mock, allow_production=False)
    pipe.con.executescript(LINK_SCHEMA)
    checks = []

    def chk(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    spec = SPECS[0]                                    # UP_GEN3
    now = now_epoch()
    good_stats = dict(n=120, mean=0.42, ci_low=0.11, ci_high=0.73, hit=0.56, max_dd_pct=-8.0,
                      hit_ci_low=0.47)
    good_base = dict(delta=0.15, ci_low=0.02, ci_high=0.28, method="bootstrap_mean_diff_unpaired")
    g = send_gate(spec=spec, version=spec["version"], stats=good_stats, baseline_stats=good_base,
                  now=now, signal_epoch=now - 60, observed_px=100.0, valid_until=now + 600)
    chk("표본 100+CI 양수만으로는 발송 불가", not g["eligible"] and
        {"version_approved", "market_enabled"} <= set(g["failing"]), g["failing"])
    chk("게이트 11개 조건 전부 평가", len(g["checks"]) == 11 and not g["not_required_enforced"],
        sorted(g["checks"]))
    chk("미승인 버전 차단", g["checks"]["version_approved"]["ok"] is False)

    # 승인·개방을 켜도 다른 조건이 하나라도 실패하면 막힌다
    cfg_backup = load_json(GATE_PATH, None)
    appr_backup = load_json(APPROVED_PATH, None)
    try:
        save_json(GATE_PATH, {"version": "rec_send_gate/1.0.0",
                              "markets": {"UP": {"enabled": True}},
                              "required": gate_config()["required"]})
        save_json(APPROVED_PATH, {"approved": [spec["version"]],
                                  "note": "selftest (파일은 원복)"})
        g2 = send_gate(spec=spec, version=spec["version"], stats=good_stats,
                       baseline_stats=good_base, now=now, signal_epoch=now - 60,
                       observed_px=100.0, valid_until=now + 600)
        chk("모든 조건 충족 시에만 자격(승인·개방+전 조건)", g2["eligible"] is True, g2["failing"])
        g3 = send_gate(spec=spec, version=spec["version"], stats=good_stats, baseline_stats=good_base,
                       now=now, signal_epoch=now - 60, observed_px=100.0, valid_until=now - 1)
        chk("유효시간 경과 신호 차단", not g3["eligible"] and "valid_window" in g3["failing"], g3["failing"])
        g4 = send_gate(spec=spec, version=spec["version"], stats=dict(good_stats, n=99),
                       baseline_stats=good_base, now=now, signal_epoch=now - 60,
                       observed_px=100.0, valid_until=now + 600)
        chk("표본 99건이면 차단", not g4["eligible"] and "independent_forward_n" in g4["failing"], g4["failing"])
        g5 = send_gate(spec=spec, version=spec["version"], stats=dict(good_stats, ci_low=-0.01),
                       baseline_stats=good_base, now=now, signal_epoch=now - 60,
                       observed_px=100.0, valid_until=now + 600)
        chk("비용차감 CI 하한 음수면 차단", not g5["eligible"] and "cost_adjusted_ci_low" in g5["failing"],
            g5["failing"])
        g6 = send_gate(spec=spec, version=spec["version"], stats=dict(good_stats, mean=0.05, ci_low=0.01),
                       baseline_stats=good_base, now=now, signal_epoch=now - 60,
                       observed_px=100.0, valid_until=now + 600)
        chk("비용 스트레스에서 무너지면 차단", not g6["eligible"] and "cost_stress" in g6["failing"],
            g6["failing"])
        g7 = send_gate(spec=spec, version=spec["version"], stats=good_stats,
                       baseline_stats=dict(delta=0.1, ci_low=-0.05, ci_high=0.3), now=now,
                       signal_epoch=now - 60, observed_px=100.0, valid_until=now + 600)
        chk("기준선 대비 개선 CI가 0 포함이면 차단", not g7["eligible"] and
            "baseline_improvement" in g7["failing"], g7["failing"])
        g8 = send_gate(spec=spec, version="UP_GEN3/V9.9", stats=good_stats, baseline_stats=good_base,
                       now=now, signal_epoch=now - 60, observed_px=100.0, valid_until=now + 600)
        chk("정확 버전 불일치 차단", not g8["eligible"] and "version_approved" in g8["failing"], g8["failing"])
        g9 = send_gate(spec=spec, version=spec["version"], stats=dict(good_stats, max_dd_pct=-40.0),
                       baseline_stats=good_base, now=now, signal_epoch=now - 60,
                       observed_px=100.0, valid_until=now + 600)
        chk("낙폭 한도 초과 차단", not g9["eligible"] and "drawdown_ok" in g9["failing"], g9["failing"])
    finally:
        if cfg_backup is None:
            GATE_PATH.unlink(missing_ok=True)
        else:
            save_json(GATE_PATH, cfg_backup)
        if appr_backup is None:
            APPROVED_PATH.unlink(missing_ok=True)
        else:
            save_json(APPROVED_PATH, appr_backup)

    # ── 상태 구분: 수신·평가 불가(DATA_GAP) vs 평가했으나 0건(NO_SIGNAL)
    spec_bad = dict(SPECS[0], ledger="research/.p84_track_b/__missing_ledger__.json")
    bad = eval_strategy(pipe, spec_bad, now, send_mode="off")
    chk("수신 불가 → DATA_GAP", bad["status"] == "DATA_GAP" and "ledger_missing" in (bad["detail"] or ""),
        bad["detail"])
    spec_live = dict(SPECS[0])
    cursor_set(pipe, spec_live["market"], spec_live["strategy"], now, note="selftest: 최신까지 평가됨")
    none = eval_strategy(pipe, spec_live, now, send_mode="off")
    chk("신선하지만 신규 0건 → NO_SIGNAL",
        none["status"] == "NO_SIGNAL" and "유효 추천 없음" in (none["detail"] or ""), none["detail"])

    # ── 통합 시험: 만료 신호 / 중복 / 재시작 / 응답 유실 / 운영 채널 차단 / 종목명
    items = {"fwd_n": 0, "p_up_3": None, "cost_bp": 20.0, "sell_target_pct": 3.0,
             "downside_risk_pct": -2.0, "rationale": "test"}
    rid, st = pipe.record(market="UP", symbol="KRW-BTC", symbol_name="비트코인",
                          model_version="UP_GEN3/V3.1", signal_ts=now - 120, recommend_ts=now,
                          observed_price=100.0, entry_zone=(99.8, 100.2), valid_sec=900,
                          tier="실험 후보", tier_reason="forward_insufficient(n=0)",
                          rationale="t", items=items)
    chk("신호 ID·원장 기록", st == "inserted" and bool(rid), rid)
    rid2, st2 = pipe.record(market="UP", symbol="KRW-BTC", symbol_name="비트코인",
                            model_version="UP_GEN3/V3.1", signal_ts=now - 120, recommend_ts=now,
                            observed_price=100.0, entry_zone=None, valid_sec=900, tier="실험 후보",
                            tier_reason="x", rationale="t", items=items)
    chk("중복 신호 멱등(같은 rec_id)", st2 == "duplicate" and rid2 == rid)

    pipe.enqueue(rid, market="UP", symbol="KRW-BTC", valid_until=now - 1)
    res = expire_queue(pipe, now)
    chk("만료 신호는 발송하지 않고 닫음", any(x["signal_id"] == rid and x["action"] == "EXPIRED_NO_FILL"
                                    for x in res) and mock.sent == 0, res)

    # 응답 유실(타임아웃) → UNCERTAIN_ACK, 자동 재발송 금지
    class Lost:
        def __init__(self):
            self.calls = 0

        def send(self, text, refs=None, kind="sendMessage"):
            self.calls += 1
            return {"ok": False, "mock": False, "message_id": None, "http_status": None,
                    "error": "timeout(no response)"}
    lost = Lost()
    pipe_lost = P.Pipeline(tmp / "lost.db", lost, allow_production=True)
    rid3, _ = pipe_lost.record(market="US", symbol="NVDA", symbol_name="NVIDIA",
                               model_version="US_GEN16/V16", signal_ts=now - 60, recommend_ts=now,
                               observed_price=165.0, entry_zone=None, valid_sec=600,
                               tier="실험 후보", tier_reason="x", rationale="t", items=items)
    pipe_lost.enqueue(rid3, market="US", symbol="NVDA", valid_until=now + 600)
    r1 = pipe_lost.send_queued(lambda *a: "t")
    r2 = pipe_lost.send_queued(lambda *a: "t")
    chk("서버 응답 유실 = UNCERTAIN_ACK·재발송 금지",
        r1 and r1[0]["result"] == "UNCERTAIN_ACK" and not r2 and lost.calls == 1,
        {"r1": r1, "r2": r2, "calls": lost.calls})

    # 재시작 복구: REQUESTED → UNCERTAIN_ACK, 만료는 닫힘
    pipe.con.execute("UPDATE outbox SET state='REQUESTED' WHERE signal_id=?", (rid3,))
    pipe_lost.con.commit()
    rec = pipe_lost.recover_on_restart()
    chk("재시작 복구(불명확 유지·재발송 0)",
        all(x["action"] in ("EXPIRE", "KEEP_UNCERTAIN", "REQUESTED_TO_UNCERTAIN") for x in rec), rec)

    # 운영 채널 오발송 차단: 모의 모드에서 실제 발송자 호출 0
    guard = P.GuardedSender(P.MockSender(tmp / "m2"), allow_production=False)
    blocked = P.GuardedSender(inner=type("S", (), {"send": lambda *a, **k: {
        "ok": True, "message_id": "x"}})(), allow_production=False)
    bres = blocked.send("t")
    chk("운영 채널 오발송 차단", not bres["ok"] and blocked.blocked == 1 and guard.real_calls == 0,
        bres)

    # 종목명 표기: 모든 메시지/원장에 '이름 (코드)'
    os.environ["SYMBOL_NAMES_OFFLINE"] = "1"
    msg = build_rec_message(rid, "UP", "KRW-BTC", "UP_GEN3/V3.1", "실험 후보", 100.0, 900,
                            "t", name="비트코인")
    chk("추천 메시지에 종목명+코드", "비트코인 (KRW-BTC)" in msg, msg.splitlines()[0])
    chg = build_rec_message(rid, "UP", "KRW-BTC", "UP_GEN3/V3.1", "실험 후보", 100.0, 900,
                            "t", name="비트코인", kind="retract")
    chk("철회 메시지에 종목명+코드", "비트코인 (KRW-BTC)" in chg, chg.splitlines()[0])
    nm = pipe.con.execute("SELECT COALESCE(value, text_value) FROM rec_item "
                          "WHERE rec_id=? AND item_key='symbol_name'", (rid,)).fetchone()
    chk("원장에도 종목명 기록", bool(nm and nm[0]), nm[0] if nm else None)

    prod_after = P.production_ledger_fingerprint()
    chk("운영 텔레그램 원장 무변경", prod_before == prod_after, {"before": prod_before,
                                                          "after": prod_after})
    if _surge_env is None:
        os.environ.pop("REC_SURGE_ALERT_NO_SEND", None)
    else:
        os.environ["REC_SURGE_ALERT_NO_SEND"] = _surge_env
    ok = sum(1 for c in checks if c["ok"])
    return {"kind": "rec_market_link_selftest", "at": iso(now_epoch()), "passed": ok,
            "total": len(checks), "all_pass": ok == len(checks), "checks": checks,
            "mock_sent": mock.sent, "tmp": str(tmp)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cycle", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--lifecycle-test", action="store_true", help="생애주기 종단 회귀(모의)")
    ap.add_argument("--scheduled-round", action="store_true", help="예약 회차 진입점(3시장+후처리+기록)")
    ap.add_argument("--daily-status", action="store_true", help="04시 보고용 시장별 1줄 요약")
    ap.add_argument("--recompute-derived", action="store_true", help="이중시각·6분류·놓친급등 재계산")
    ap.add_argument("--trigger", default="scheduled")
    ap.add_argument("--db", default=str(DB_DEFAULT))
    ap.add_argument("--send-mode", choices=["off", "mock", "live"], default="off")
    ap.add_argument("--out", default=None)
    ap.add_argument("--verbose", action="store_true")
    ap.add_argument("--reset-cursor-hours", type=float, default=None,
                    help="커서를 과거로 옮겨 재평가(중복 신호는 멱등으로 무시)")
    a = ap.parse_args()
    if a.selftest:
        r = selftest()
        out = a.out or str(WORK / "rec_market_link_selftest.json")
        save_json(out, r)
        print(json.dumps({"passed": r["passed"], "total": r["total"], "all_pass": r["all_pass"]},
                         ensure_ascii=False))
        for c in r["checks"]:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
                  ("" if c["ok"] else "  %s" % (c["detail"],)))
        return 0 if r["all_pass"] else 1
    if a.lifecycle_test:
        r = lifecycle_test()
        out = a.out or str(WORK85 / "lifecycle_e2e.json")
        save_json(out, r)
        print(json.dumps({"passed": r["passed"], "total": r["total"], "all_pass": r["all_pass"],
                          "tmp": r["tmp"]}, ensure_ascii=False))
        for c in r["checks"]:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
                  ("" if c["ok"] else "  %s" % (c["detail"],)))
        return 0 if r["all_pass"] else 1
    if a.scheduled_round:
        rec = scheduled_round(a.db, send_mode=a.send_mode, trigger=a.trigger, verbose=a.verbose)
        out = a.out or str(WORK85 / ("round_%s.json" % datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
        save_json(out, rec)
        print(json.dumps({k: rec.get(k) for k in ("at", "status", "trigger", "send_mode", "n_candidates",
                                                 "n_ready", "n_eligible", "n_sent", "n_changed",
                                                 "n_retracted", "elapsed_ms", "send_note",
                                                 "daily_one_lines", "surge_lines")},
                         ensure_ascii=False, indent=1))
        return 0
    if a.recompute_derived:
        r = recompute_derived(a.db, verbose=a.verbose)
        out = a.out or str(WORK85 / "recompute_derived.json")
        save_json(out, r)
        print(json.dumps(r, ensure_ascii=False, indent=1)[:2000])
        return 0
    if a.daily_status:
        import rec_daily_status as DS
        st = DS.write_status(db_path=a.db, out=a.out)
        print(json.dumps({"path": st["path"], "one_lines": st["one_lines"]}, ensure_ascii=False, indent=1))
        return 0
    if a.cycle:
        r = cycle_all(a.db, send_mode=a.send_mode, verbose=a.verbose,
                      reset_cursor_hours=a.reset_cursor_hours)
        out = a.out or str(WORK85 / ("rec_cycle_%s.json" % datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
        save_json(out, r)
        print(json.dumps({k: r[k] for k in ("at", "send_mode", "statuses", "sendable_markets")},
                         ensure_ascii=False, indent=1))
        for k, v in r["markets"].items():
            print("  %-16s %-9s %s" % (k, v["status"], v.get("detail")))
        print("expired=%d linked=%d out=%s" % (len(r["expired"]), len(r["linked"]), out))
        return 0
    if a.status:
        r = status_report(a.db)
        out = a.out or str(WORK / "rec_status.json")
        save_json(out, r)
        print(json.dumps(r, ensure_ascii=False, indent=1)[:6000])
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
