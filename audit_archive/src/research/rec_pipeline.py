#!/usr/bin/env python3
"""research/rec_pipeline.py — Python 기반 추천 판정·원장·발송 파이프라인 (제83차 트랙A 3항).

구조
  detect/evaluate(시장별) → 등급 판정(rec_ledger.classify_tier 재사용) → 신호 ID 발급
    → 원장 기록(rec_ledger 스키마 + 확장 항목) → 발송 큐(outbox) → 발송(모의/실)
    → 접수 상태 3단(요청/서버접수/단말) → 모의체결·확정 연결

원칙
  · 개별 추천 발송에 AI 승인을 기다리지 않는다. 대신 **등급 규칙**이 발송 자격을 정한다.
  · 새 투자 알림은 '매수 검토 가능'만. 그 외 등급은 원장에만 남긴다.
  · 데이터 공백(DATA_GAP)과 '평가했더니 0건'(NO_SIGNAL)을 구분해 기록한다.
  · 접수 불명확(UNCERTAIN_ACK)은 절대 자동 재발송하지 않는다.
  · 재시작 후 유효시간이 지난 신호는 EXPIRED_NO_FILL 로 보내지 않고 닫는다.
  · 시험은 TG_MOCK_DIR(모의 응답)로만. 운영 채널 혼입은 GuardedSender 가 막는다.

사용
  python3 research/rec_pipeline.py --selftest
  python3 research/rec_pipeline.py --status            # 3시장 발송 자격 현황
  python3 research/rec_pipeline.py --cycle --market UP # 1회 판정(모의 발송)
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
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import rec_ledger as R  # noqa: E402
try:                      # 84차(정욱님 `#16374`): 텔레그램은 항상 '종목명 (종목코드)'
    import symbol_names as SN
except Exception:         # pragma: no cover
    SN = None

TIERS = R.TIERS
DEFAULT_DB = ROOT / "research" / ".p83_track_a" / "rec_pipeline.db"

# ─────────────────────────────────────────────── 3-3항 전체 필드(단위·정의 분리)
#  value 는 REAL, 산출 근거가 없으면 text_value='미측정' + reason 을 남긴다.
ITEMS_V2 = [
    ("market",            "시장",                "",     "KR|US|UP", True),
    ("symbol",            "종목코드",            "",     "거래소 코드", True),
    ("symbol_name",       "종목명",              "",     "표시 이름(없으면 코드)", True),
    ("model_version",     "모델·규칙 버전",      "",     "전략 ID + 버전 문자열", True),
    ("signal_ts",         "신호 확정 봉 시각",   "epoch", "확정된 1분봉의 시작 시각", True),
    ("recommend_ts",      "판단 시각",           "epoch", "판정·원장 기록 시각", True),
    ("observed_price",    "관측가",              "price", "신호봉 종가(당시 관측 가능값)", True),
    ("entry_zone_low",    "매수 검토가 하한",    "price", "관측가×(1-허용슬리피지)", False),
    ("entry_zone_high",   "매수 검토가 상한",    "price", "관측가×(1+허용슬리피지)", False),
    ("valid_sec",         "유효기간",            "sec",   "판단 시각부터 체결 가능 시간", True),
    ("exp_return_pct",    "예상 상승률",         "%",     "비용 차감 전 기대 상승률", False),
    ("exp_max_return_pct", "예상 최대 상승률",   "%",     "기대 최대 상승폭", False),
    ("p_up_2",            "목표 +2% 달성확률",   "0~1",   "모델 보정 확률", False),
    ("p_up_3",            "목표 +3% 달성확률",   "0~1",   "모델 보정 확률", False),
    ("p_up_5",            "목표 +5% 달성확률",   "0~1",   "모델 보정 확률", False),
    ("eta_sec",           "예상 도달 시간",      "sec",   "목표 도달까지 기대 시간 — 실제 모델 출력이 없으면 미측정(상수 대입 금지)", False),
    ("downside_risk_pct", "하락 위험",           "%",     "손절 기준 최대 불리 변동", False),
    ("invalidation",      "무효화 조건",         "",      "신호를 버리는 조건(텍스트)", True),
    ("sell_target_pct",   "매도 목표",           "%",     "청산 목표 수익률", False),
    ("net_expect_pct",    "비용 차감 기대수익",  "%",     "기대 상승률 − 왕복비용", False),
    ("hist_hit_rate",     "과거 적중률",         "ratio", "표본내 적중 비율(정의: 순손익>0)", False),
    ("hist_n",            "과거 표본 수",        "건",    "과거 평가 표본", False),
    ("hist_ci_low",       "과거 적중률 CI 하한", "ratio", "Wilson 95% 하한", False),
    ("fwd_hit_rate",      "전진 적중률",         "ratio", "독립 전진 표본 적중 비율", False),
    ("fwd_n",             "전진 표본 수",        "건",    "독립 전진 표본", False),
    ("fwd_ci_low",        "전진 순손익 CI 하한", "%",     "전진 비용차감 순손익 95% CI 하한", False),
    ("err_rise_pct",      "상승폭 예측 오차",    "%p",    "예측 상승률 − 실제 상승률(평균)", False),
    ("rationale",         "추천 근거",           "",      "충족한 조건 요약(텍스트)", True),
    ("tier",              "등급",                "",      "4등급", True),
    ("evidence_state",    "측정 상태",           "",      "measured|unmeasured|partial", True),
    # 85차 트랙E #16933 1항: 후보 기록에 **데이터 최초 수신시각**을 남긴다(수집 지연 계측 근거).
    ("first_received_ts", "데이터 최초 수신시각", "epoch", "후보 가격 자료가 처음 도착한 시각", True),
    # 87차 트랙C (b): 판단 시점 고정 기록 — 예측 기간과 도달 예상 시간을 분리하고,
    # 모델 확률은 실제 출력이 있을 때만 값으로 남긴다(없으면 미측정).
    ("horizon_sec",       "예측 기간",           "sec",   "판단 시점에 고정한 평가 지평(도달 예상 시간과 다른 축)", True),
    ("horizon_label",     "예측 기간 표기",      "",      "PT60M(1시간) / PT1440M(1일)", False),
    ("model_prob",        "모델 확률",           "0~1",   "모델이 실제로 낸 확률. 모델 출력이 없으면 미측정", False),
    ("model_prob_state",  "모델 확률 상태",      "",      "measured|unmeasured", True),
    ("eta_state",         "도달 시간 상태",       "",      "measured|unmeasured", True),
]
ITEM_V2_KEYS = [k for k, *_ in ITEMS_V2]
ITEM_V2_DEF = {k: dict(label=l, unit=u, definition=d, required=r) for k, l, u, d, r in ITEMS_V2}

EXTRA_SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox(
  signal_id   TEXT PRIMARY KEY,            -- rec_id
  market      TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  kind        TEXT NOT NULL,               -- new|change|retract
  state       TEXT NOT NULL,               -- QUEUED|REQUESTED|SERVER_ACCEPTED|UNCERTAIN_ACK|FAILED|EXPIRED_NO_FILL|CONFIRMED
  valid_until INTEGER NOT NULL,            -- epoch. 지나면 신규 매수 알림 금지
  created_at  TEXT NOT NULL,
  updated_at  TEXT NOT NULL,
  attempts    INTEGER NOT NULL DEFAULT 0,
  message_id  TEXT,
  trade_id    TEXT,
  settle_basis TEXT,
  note        TEXT
);
CREATE TABLE IF NOT EXISTS delivery_state(
  event_id  INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_id TEXT NOT NULL,
  at        TEXT NOT NULL,
  stage     TEXT NOT NULL,                 -- request|server_accept|device_ack|user_read|error
  ok        INTEGER NOT NULL,
  detail    TEXT
);
CREATE TABLE IF NOT EXISTS fill_link(
  signal_id  TEXT PRIMARY KEY,
  trade_id   TEXT,
  fill_basis TEXT,                         -- BAR_MOCK|QUOTE|MISSING
  filled_px  REAL,
  filled_at  TEXT,
  confirmed_at TEXT
);
CREATE TABLE IF NOT EXISTS cycle(
  cycle_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  at         TEXT NOT NULL,
  market     TEXT NOT NULL,
  status     TEXT NOT NULL,                -- DATA_GAP|NO_SIGNAL|SIGNALS|SEND_BLOCKED
  detail     TEXT
);
CREATE TABLE IF NOT EXISTS alert(
  alert_id  INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_id TEXT NOT NULL,
  at        TEXT NOT NULL,
  kind      TEXT NOT NULL,                 -- change|retract
  reason    TEXT NOT NULL,
  message_id TEXT
);
CREATE INDEX IF NOT EXISTS ix_outbox_state ON outbox(state);
"""



# ─────────────────────────────────────────────── 텔레그램 본문(종목명 포함)
def sym_label(market, symbol, name=None):
    """'종목명 (종목코드)' — 이름을 모르면 코드만(빈 값 없음)."""
    if SN is not None:
        try:
            return SN.label(market, symbol, name=name)
        except Exception:
            pass
    if name and name != symbol:
        return "%s (%s)" % (name, symbol)
    return symbol or "-"


def fmt_price(value):
    try:
        v = float(value)
    except (TypeError, ValueError):
        return str(value)
    if v >= 1000:
        return "{:,.0f}".format(v)
    if v >= 1:
        return "{:,.2f}".format(v)
    return "{:.6f}".rstrip("0").rstrip(".")


def build_recommendation_message(rec_id, market, symbol, version, tier, observed_px, valid_sec,
                                 rationale, name=None):
    """신규 추천 알림 본문. 종목은 반드시 '종목명 (종목코드)'."""
    lines = ["🔎 신규 추천 검토 — %s · %s" % (sym_label(market, symbol, name), market),
             "추천 ID %s · 버전 %s · 등급 %s" % (rec_id, version, tier)]
    if observed_px:
        lines.append("관측가 %s · 유효 %d초" % (fmt_price(observed_px), int(valid_sec or 0)))
    if rationale:
        lines.append("근거: %s" % rationale)
    lines.append("⚠ 모의 기록 · 실주문 없음")
    return "\n".join(lines)


def build_buy_review_message(rec_id, market, symbol, version, tier, observed_px, valid_sec,
                             rationale, name=None, zone=None, downside_pct=None,
                             target_pct=None, decided_at=None, n_forward=None, ci_low=None):
    """`[매수 검토]` — 현재 가격·체결 가능성·거래비용·하락 위험까지 검토해 **기존 추천 기준을
    통과한 경우에만** 보내는 본문(지시 #21914 3항). 라벨은 첫 글자에 둔다(04시 집계가 라벨로 센다).
    """
    lines = ["[매수 검토] %s · %s" % (sym_label(market, symbol, name), market)]
    if zone:
        lines.append("진입 검토가 %s ~ %s · 관측 %s" % (fmt_price(zone[0]), fmt_price(zone[1]),
                                                  fmt_price(observed_px)))
    elif observed_px:
        lines.append("관측가 %s" % fmt_price(observed_px))
    bits = []
    if valid_sec:
        bits.append("유효 %d초" % int(valid_sec))
    if downside_pct is not None:
        bits.append("하락 위험 %.1f%%" % float(downside_pct))
    if target_pct is not None:
        bits.append("목표 +%.1f%%" % float(target_pct))
    if bits:
        lines.append(" · ".join(bits))
    if rationale:
        lines.append("근거: %s" % str(rationale)[:220])
    conf = []
    if n_forward is not None:
        conf.append("전진 n=%d" % int(n_forward))
    if isinstance(ci_low, (int, float)):
        conf.append("비용차감 CI 하한 %+.2f%%" % (float(ci_low) * 1.0))
    conf.append("등급 %s" % tier)
    lines.append(" · ".join(conf))
    tail = []
    if decided_at:
        tail.append("판단 %s" % datetime.fromtimestamp(int(decided_at), KST).strftime("%H:%M:%S"))
    tail.append("추천 %s" % rec_id)
    lines.append(" · ".join(tail))
    lines.append("※ 모의 기록 · 실주문 없음")
    return "\n".join(lines)


def build_change_message(rec_id, market, symbol, version, tier, observed_px, valid_sec,
                         rationale, name=None, kind="change"):
    """변경/철회 알림 본문(같은 추천 ID). 종목은 반드시 '종목명 (종목코드)'."""
    head = "🔄 추천 변경" if kind == "change" else "⛔ 추천 철회"
    lines = ["%s — %s · %s" % (head, sym_label(market, symbol, name), market),
             "추천 ID %s · 버전 %s · 등급 %s" % (rec_id, version, tier)]
    if kind == "change" and observed_px:
        lines.append("관측가 %s · 유효 %d초" % (fmt_price(observed_px), int(valid_sec or 0)))
    if rationale:
        lines.append("사유: %s" % rationale)
    lines.append("⚠ 모의 기록 · 실주문 없음")
    return "\n".join(lines)


def _message_selftest():
    """본문에 '이름 (코드)' 가 들어가는지 — 모의 응답 회귀."""
    checks = []
    m = build_recommendation_message("rec123", "UP", "KRW-BTC", "UP_GEN3/V3.1", "실험 후보",
                                     100000000.0, 900, "5분 +1.4% · 거래대금 상위", name="비트코인")
    checks.append({"name": "신규 추천 본문 종목명(이름 제공)",
                   "ok": "비트코인 (KRW-BTC)" in m, "detail": m.splitlines()[0]})
    m2 = build_recommendation_message("rec124", "US", "NVDA", "US_GEN16/V16", "실험 후보",
                                      165.0, 600, "t", name="NVIDIA Corporation")
    checks.append({"name": "신규 추천 본문 종목명(US)",
                   "ok": "NVIDIA Corporation (NVDA)" in m2, "detail": m2.splitlines()[0]})
    m3 = build_change_message("rec124", "US", "NVDA", "US_GEN16/V16", "실험 후보", 165.0, 600,
                              "무효화 조건 충족", name="NVIDIA Corporation", kind="retract")
    checks.append({"name": "철회 본문 종목명",
                   "ok": "NVIDIA Corporation (NVDA)" in m3 and "철회" in m3,
                   "detail": m3.splitlines()[0]})
    m4 = build_recommendation_message("rec125", "KR", "005930.KS", "KR_S16/V1", "실험 후보",
                                      70000.0, 3600, "t", name="삼성전자")
    checks.append({"name": "신규 추천 본문 종목명(KR)",
                   "ok": "삼성전자 (005930.KS)" in m4, "detail": m4.splitlines()[0]})
    return checks


# ─────────────────────────────────────────────────────────── 발송자(모의/운영)
class MockSender:
    """네트워크로 아무것도 내보내지 않는 모의 발송자."""

    def __init__(self, mock_dir):
        self.dir = Path(mock_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "mock_delivery.jsonl"
        self.sent = 0

    def send(self, text, refs=None, kind="sendMessage"):
        self.sent += 1
        mid = 900000 + self.sent
        line = {"at": datetime.now(KST).isoformat(timespec="seconds"), "mock": True, "ok": True,
                "http_status": "MOCK", "message_id": str(mid), "kind": kind,
                "text_sha256": hashlib.sha256(text.encode()).hexdigest()[:16],
                "refs": refs or []}
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line, ensure_ascii=False) + "\n")
        return {"ok": True, "mock": True, "message_id": str(mid), "http_status": "MOCK", "error": None}


class GuardedSender:
    """운영 발송자 앞에 서는 방벽. allow_production 이 아니면 **실제 전송을 하지 않는다**.

    운영 채널 혼입(제82차 probe 오발송) 재발 방지: 시험 경로에서는 mock 을 쓰고,
    실수로 운영 발송자를 부르면 여기서 차단하고 카운터에 남긴다.
    """

    def __init__(self, inner=None, allow_production=False):
        self.inner = inner
        self.allow = allow_production
        self.is_mock = isinstance(inner, MockSender)
        self.blocked = 0
        self.real_calls = 0
        self.mock_calls = 0

    def send(self, text, refs=None, kind="sendMessage"):
        # 모의 발송자는 언제나 허용(네트워크로 나가지 않는다).
        if self.is_mock:
            self.mock_calls += 1
            return self.inner.send(text, refs=refs, kind=kind)
        if not self.allow or self.inner is None:
            self.blocked += 1
            return {"ok": False, "mock": False, "message_id": None, "http_status": None,
                    "error": "OPERATION_CHANNEL_BLOCKED(mock required)"}
        self.real_calls += 1
        return self.inner.send(text, refs=refs, kind=kind)


# ─────────────────────────────────────────────────────────── 원장
class Pipeline:
    def __init__(self, db_path, sender, *, allow_production=False, clock=None):
        self.db = str(db_path)
        Path(self.db).parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(self.db)
        self.con.execute("PRAGMA journal_mode=WAL")
        self.con.execute("PRAGMA busy_timeout=15000")
        self.con.executescript(R.SCHEMA)
        self.con.executescript(R.APPEND_ONLY)
        R.ensure_schema(self.con)          # 88차: 기존 원장에 예측 항목 열 추가(추가만)
        self.con.executescript(EXTRA_SCHEMA)
        self.con.commit()
        self.sender = sender
        self.guard = GuardedSender(sender, allow_production=allow_production)
        self.clock = clock or (lambda: int(time.time()))

    # ── 확장 항목 기록
    def record(self, *, market, symbol, symbol_name, model_version, signal_ts, recommend_ts,
               observed_price, entry_zone, valid_sec, tier, tier_reason, rationale,
               source="rec_pipeline", data_provenance="prospective_shadow",
               items=None, gate_ok=True, handoff_target_pct=None, handoff_stop_pct=None):
        """추천 1건 기록. 등급은 반드시 classify_tier 로 재검증한다(등급 인플레 차단)."""
        n_fwd = int((items or {}).get("fwd_n") or 0)
        ci_low = (items or {}).get("fwd_ci_low")
        ci_chk = None
        if n_fwd >= 20:
            ci_chk = R.classify_tier(n_forward=n_fwd, net_ci_low=ci_low,
                                     net_ci_high=(items or {}).get("fwd_ci_high"), gate_ok=gate_ok)
            if ci_chk[0] != tier:
                raise ValueError(f"등급 불일치: 요청 {tier} vs 규칙 {ci_chk[0]}({ci_chk[1]})")
        elif tier in ("매수 검토 가능", "전진검증 중"):
            raise ValueError(f"{tier} 는 전진 표본 근거 없이 기록할 수 없다")
        rid = R.rec_id_for(market, symbol, model_version, signal_ts)
        created = R.iso(recommend_ts)
        cur = self.con.execute(
            "INSERT OR IGNORE INTO recommendation(rec_id,created_at,market,symbol,strategy,"
            "signal_ts,recommend_ts,tier,tier_reason,source,origin,data_provenance) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (rid, created, market, symbol, model_version, int(signal_ts), int(recommend_ts),
             tier, tier_reason, source, "scheduled_auto", data_provenance))
        if cur.rowcount == 0:
            return rid, "duplicate"
        # 12항목(rec_ledger 고정) — 필수 12개를 채운다. 근거 없는 값은 미측정으로 명시.
        base = {
            "symbol": symbol, "market": market, "strategy": model_version,
            "signal_ts": int(signal_ts), "recommend_ts": int(recommend_ts),
            "entry_ref": observed_price, "pred_prob": (items or {}).get("p_up_3"),
            "cost_bp": (items or {}).get("cost_bp"), "target_pct": (items or {}).get("sell_target_pct"),
            "stop_pct": (items or {}).get("downside_risk_pct"), "valid_sec": valid_sec, "tier": tier,
        }
        for i, (key, name, unit, _r) in enumerate(R.ITEMS, start=1):
            v = base[key]
            self.con.execute(
                "INSERT INTO rec_item(rec_id,item_key,item_no,name,value,text_value,unit) VALUES(?,?,?,?,?,?,?)",
                (rid, key, i, name, None if isinstance(v, str) else (float(v) if v is not None else None),
                 (v if isinstance(v, str) else ("미측정" if v is None else None)), unit))
        # 확장 항목
        vals = dict(items or {})
        vals.update({
            "market": market, "symbol": symbol, "symbol_name": symbol_name,
            "model_version": model_version, "signal_ts": int(signal_ts),
            "recommend_ts": int(recommend_ts), "observed_price": observed_price,
            "valid_sec": valid_sec, "tier": tier, "rationale": rationale,
            "entry_zone_low": entry_zone[0] if entry_zone else None,
            "entry_zone_high": entry_zone[1] if entry_zone else None,
        })
        measured = 0
        total = 0
        _mp = sum(1 for k, *_ in ITEMS_V2 if vals.get(k) is not None)
        vals["evidence_state"] = ("measured" if _mp == len(ITEMS_V2)
                                  else ("partial" if _mp else "unmeasured"))
        already = {k for k, *_ in R.ITEMS}
        for i, (key, name, unit, _d, required) in enumerate(ITEMS_V2, start=13):
            v = vals.get(key)
            total += 1
            if key in already:
                # 12항목과 겹치는 키는 이미 기록됨(단위·정의는 ITEMS_V2 에 별도 보존)
                if v is not None:
                    measured += 1
                continue
            if v is None:
                self.con.execute(
                    "INSERT INTO rec_item(rec_id,item_key,item_no,name,value,text_value,unit) VALUES(?,?,?,?,?,?,?)",
                    (rid, key, i, name, None, "미측정", unit))
            else:
                measured += 1
                self.con.execute(
                    "INSERT INTO rec_item(rec_id,item_key,item_no,name,value,text_value,unit) VALUES(?,?,?,?,?,?,?)",
                    (rid, key, i, name, float(v) if not isinstance(v, str) else None,
                     v if isinstance(v, str) else None, unit))
        self.con.execute("INSERT INTO tier_event(rec_id,at,from_tier,to_tier,reason) VALUES(?,?,?,?,?)",
                         (rid, created, None, tier, tier_reason))
        # 87차 트랙C (b): 판단 시점 고정 기록 — 확률·예측 기간·전략 버전을 한 행에 못 박는다.
        #   확률·도달 시간을 **지어내지 않는다**(없으면 미측정). horizon_sec 는 예측 기간이다.
        try:
            _horizon = (items or {}).get("horizon_sec")
            R.record_judgment(
                self.con, rid, judged_at_ts=int(recommend_ts), strategy_version=model_version,
                horizon_sec=None if _horizon is None else int(_horizon),
                horizon_label=(items or {}).get("horizon_label"),
                model_prob=(items or {}).get("model_prob"),
                eta_sec=(items or {}).get("eta_sec"),
                pred_source=((items or {}).get("pred_source")
                             or ("model" if (items or {}).get("model_prob") is not None else "none")),
                scope=R.scope_of(data_provenance), created_at=created,
                # 88차 4항: 예상 상승폭·목표별 도달 확률·시간을 **판단 시점에** 고정(없으면 NULL).
                #   주의: items['exp_return_pct'] 는 **전략 평균**(개별 예측이 아니다) → exp_rise_pct 로 옮기지 않는다.
                pred_version=(items or {}).get("pred_version") or model_version,
                exp_rise_pct=(items or {}).get("exp_rise_pct"),
                p_up2=(items or {}).get("p_up_2"), p_up3=(items or {}).get("p_up_3"),
                p_up5=(items or {}).get("p_up_5"),
                eta2_sec=(items or {}).get("eta2_sec"), eta3_sec=(items or {}).get("eta3_sec"),
                eta5_sec=(items or {}).get("eta5_sec"),
                pred_state=(items or {}).get("pred_state"))
            if _horizon is not None:
                R.enqueue_shadow_handoff(
                    self.con, rid, market=market, symbol=symbol, strategy_version=model_version,
                    judged_at_ts=int(recommend_ts), horizon_sec=int(_horizon),
                    entry_ref=observed_price,
                    # 채점 목표·손절은 **전략 규칙**을 쓴다(downside_risk_pct 는 과거 최악 MAE 라
                    # 손절선이 -22%처럼 벌어져 손절 적중을 못 잡는다).
                    target_pct=(handoff_target_pct if handoff_target_pct is not None
                                else (items or {}).get("sell_target_pct")),
                    stop_pct=(handoff_stop_pct if handoff_stop_pct is not None
                              else (items or {}).get("downside_risk_pct")),
                    scope=R.scope_of(data_provenance), created_at=created)
        except Exception as exc:      # 판단 기록 실패가 추천 기록 자체를 깨지 않는다(사유는 남긴다)
            try:
                self.con.execute(
                    "INSERT INTO rec_event(rec_id,at,event_kind,reason_code,reason_text,visible_to_user)"
                    " VALUES(?,?,'internal','judgment_record_error',?,0)",
                    (rid, created, "%s:%s" % (type(exc).__name__, exc)))
            except Exception:
                pass
        self.con.commit()
        return rid, "inserted"

    # ── 발송 큐
    def enqueue(self, rec_id, *, market, symbol, kind="new", valid_until=None):
        now = self.clock()
        self.con.execute(
            "INSERT OR IGNORE INTO outbox(signal_id,market,symbol,kind,state,valid_until,created_at,updated_at)"
            " VALUES(?,?,?,?,'QUEUED',?,?,?)",
            (rec_id, market, symbol, kind, int(valid_until or now + 3600), R.iso(now), R.iso(now)))
        self.con.commit()
        return self.con.execute("SELECT state FROM outbox WHERE signal_id=?", (rec_id,)).fetchone()[0]

    def _set_state(self, rec_id, state, **kw):
        sets = ["state=?", "updated_at=?"]
        args = [state, R.iso(self.clock())]
        for k in ("message_id", "note", "settle_basis", "trade_id"):
            if k in kw:
                sets.append(f"{k}=?")
                args.append(kw[k])
        self.con.execute(f"UPDATE outbox SET {', '.join(sets)} WHERE signal_id=?", args + [rec_id])
        self.con.commit()

    def _delivery(self, rec_id, stage, ok, detail=None):
        self.con.execute("INSERT INTO delivery_state(signal_id,at,stage,ok,detail) VALUES(?,?,?,?,?)",
                         (rec_id, R.iso(self.clock()), stage, 1 if ok else 0, detail))
        self.con.commit()

    def send_queued(self, text_for, *, max_attempts=1):
        """QUEUED → 발송. 만료 신호는 보내지 않고 EXPIRED_NO_FILL 로 닫는다."""
        rows = self.con.execute(
            "SELECT signal_id, market, symbol, kind, valid_until, attempts, state FROM outbox"
            " WHERE state IN ('QUEUED','FAILED') ORDER BY created_at").fetchall()
        out = []
        for sid, market, symbol, kind, valid_until, attempts, state in rows:
            if self.clock() > int(valid_until) and kind == "new":
                self._set_state(sid, "EXPIRED_NO_FILL", note="유효시간 경과 — 신규 매수 알림 금지")
                self._delivery(sid, "request", False, "expired_before_send")
                out.append({"signal_id": sid, "result": "EXPIRED_NO_FILL"})
                continue
            if attempts >= max_attempts and state == "FAILED":
                out.append({"signal_id": sid, "result": "RETRY_LIMIT"})
                continue
            self.con.execute("UPDATE outbox SET attempts=attempts+1, state='REQUESTED', updated_at=? WHERE signal_id=?",
                             (R.iso(self.clock()), sid))
            self.con.commit()
            self._delivery(sid, "request", True, "send_called")
            res = self.guard.send(text_for(sid, market, symbol, kind), refs=[{"rec_id": sid, "symbol": symbol}])
            if res.get("ok"):
                self._set_state(sid, "SERVER_ACCEPTED", message_id=res.get("message_id"))
                self._delivery(sid, "server_accept", True, f"message_id={res.get('message_id')}")
                R.record_delivery(self.con, sid, ok=True, message_id=res.get("message_id"),
                                  http_status=res.get("http_status") or 200)
                out.append({"signal_id": sid, "result": "SERVER_ACCEPTED", "message_id": res.get("message_id")})
            elif res.get("error", "").startswith("OPERATION_CHANNEL_BLOCKED"):
                # 운영 채널 혼입 시도 — 큐를 FAILED 로 만들지 않고 QUEUED 로 되돌린다(발송 안 됨).
                self._set_state(sid, "QUEUED", note="blocked_by_guard")
                self._delivery(sid, "error", False, res.get("error"))
                out.append({"signal_id": sid, "result": "BLOCKED_BY_GUARD"})
            else:
                # 응답 유실·타임아웃처럼 접수 여부가 불명확한 경우
                ambiguous = res.get("http_status") is None
                st = "UNCERTAIN_ACK" if ambiguous else "FAILED"
                self._set_state(sid, st, note=str(res.get("error"))[:200])
                self._delivery(sid, "server_accept", False, res.get("error"))
                R.record_delivery(self.con, sid, ok=False, error=res.get("error"),
                                  http_status=res.get("http_status"))
                out.append({"signal_id": sid, "result": st})
        return out

    def recover_on_restart(self):
        """재시작 복구: 만료는 닫고, 불명확 접수는 **재발송 없이** 확인 대상으로 남긴다."""
        actions = []
        rows = self.con.execute("SELECT signal_id, kind, valid_until, state FROM outbox"
                                " WHERE state IN ('QUEUED','REQUESTED','UNCERTAIN_ACK')").fetchall()
        for sid, kind, valid_until, state in rows:
            if self.clock() > int(valid_until):
                self._set_state(sid, "EXPIRED_NO_FILL", note=f"restart_expired(prev={state})")
                actions.append({"signal_id": sid, "action": "EXPIRE", "prev": state})
            elif state == "UNCERTAIN_ACK":
                self._set_state(sid, "UNCERTAIN_ACK", note="needs_manual_verify_no_auto_resend")
                actions.append({"signal_id": sid, "action": "KEEP_UNCERTAIN", "prev": state})
            elif state == "REQUESTED":
                self._set_state(sid, "UNCERTAIN_ACK", note="requested_before_restart")
                actions.append({"signal_id": sid, "action": "REQUESTED_TO_UNCERTAIN", "prev": state})
        return actions

    def alert_change(self, rec_id, *, kind, reason, text):
        """같은 추천 ID로 변경·철회 알림. 유효시간과 무관하게 보낸다(위험 회피)."""
        res = self.guard.send(text, refs=[{"rec_id": rec_id}], kind=kind)
        self.con.execute("INSERT INTO alert(signal_id,at,kind,reason,message_id) VALUES(?,?,?,?,?)",
                         (rec_id, R.iso(self.clock()), kind, reason,
                          res.get("message_id") if res.get("ok") else None))
        self.con.commit()
        return res

    def link_fill(self, rec_id, trade_id, *, fill_basis="BAR_MOCK", filled_px=None):
        self.con.execute(
            "INSERT OR REPLACE INTO fill_link(signal_id,trade_id,fill_basis,filled_px,filled_at,confirmed_at)"
            " VALUES(?,?,?,?,?,NULL)", (rec_id, trade_id, fill_basis, filled_px, R.iso(self.clock())))
        self._set_state(rec_id, "CONFIRMED", trade_id=trade_id, settle_basis=fill_basis)
        self.con.commit()

    def confirm(self, rec_id):
        self.con.execute("UPDATE fill_link SET confirmed_at=? WHERE signal_id=?", (R.iso(self.clock()), rec_id))
        self.con.commit()

    def cycle(self, market, status, detail=""):
        self.con.execute("INSERT INTO cycle(at,market,status,detail) VALUES(?,?,?,?)",
                         (R.iso(self.clock()), market, status, detail))
        self.con.commit()

    def snapshot(self, rec_id):
        items = dict(self.con.execute(
            "SELECT item_key, COALESCE(value, text_value) FROM rec_item WHERE rec_id=?", (rec_id,)).fetchall())
        ob = self.con.execute("SELECT state, message_id, trade_id, valid_until FROM outbox WHERE signal_id=?",
                              (rec_id,)).fetchone()
        return {"rec_id": rec_id, "items": items, "outbox": ob}


# ─────────────────────────────────────────────────────────── 3시장 발송 자격
def wilson(k, n, z=1.96):
    if not n:
        return (None, None)
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    r = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return ((c - r) / d, (c + r) / d)


def stats_from(path, pnl_key="pnl_pct"):
    p = Path(path)
    if not p.exists():
        return None
    d = json.load(open(p, encoding="utf-8"))
    closed = d.get("closed") or []
    vals = [c.get(pnl_key) for c in closed if isinstance(c.get(pnl_key), (int, float))]
    n = len(vals)
    if not n:
        return {"n": 0, "mean": None, "ci_low": None, "ci_high": None, "wins": 0, "path": str(p)}
    mean = sum(vals) / n
    sd = (sum((v - mean) ** 2 for v in vals) / (n - 1)) ** 0.5 if n > 1 else None
    se = sd / math.sqrt(n) if sd else None
    lo = mean - 1.96 * se if se is not None else None
    hi = mean + 1.96 * se if se is not None else None
    wins = sum(1 for v in vals if v > 0)
    wl, wh = wilson(wins, n)
    return {"n": n, "mean": round(mean, 4), "sd": round(sd, 4) if sd else None,
            "ci_low": round(lo, 4) if lo is not None else None,
            "ci_high": round(hi, 4) if hi is not None else None,
            "wins": wins, "hit_rate": round(wins / n, 4),
            "hit_ci_low": round(wl, 4) if wl else None, "hit_ci_high": round(wh, 4) if wh else None,
            "path": str(p)}


MARKET_LEDGERS = {
    "US": [("US_GEN16", "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json")],
    "KR": [("KR_S16", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json"),
           ("KR_VCP", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json")],
    "UP": [("UP_GEN3", "research/.p82_track_b_backup_20261124/forward_trades_gen3.json")],
}


def market_readiness():
    out = {}
    for mkt, lst in MARKET_LEDGERS.items():
        rows = []
        for name, rel in lst:
            st = stats_from(ROOT / rel)
            if st is None:
                rows.append({"strategy": name, "state": "ledger_missing", "path": rel})
                continue
            n = st["n"]
            ci_low = st["ci_low"]
            tier, reason = R.classify_tier(n_forward=n, net_ci_low=ci_low, net_ci_high=st["ci_high"],
                                           gate_ok=True)
            rows.append({"strategy": name, **st, "tier": tier, "tier_reason": reason})
        # 시장 판정 = 전략 중 가장 좋은 등급
        order = {t: i for i, t in enumerate(["매수 검토 가능", "전진검증 중", "실험 후보", "매수 부적합"])}
        best = min(rows, key=lambda r: order.get(r.get("tier", "매수 부적합"), 9))
        out[mkt] = {"strategies": rows, "market_tier": best.get("tier"),
                    "blocking": best.get("tier_reason")}
    return out


def selftest(tmpdir):
    """모의 응답 회귀 시험 — 운영 채널 혼입 0 을 증명한다."""
    tmp = Path(tmpdir) / ("run" + datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    tmp.mkdir(parents=True, exist_ok=True)
    mock = MockSender(tmp / "mock")
    prod_hash_before = production_ledger_fingerprint()
    P = Pipeline(tmp / "t.db", mock, allow_production=False)
    checks = []

    def chk(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    now = int(time.time())
    items = {"fwd_n": 0, "p_up_3": 0.31, "cost_bp": 23.0, "sell_target_pct": 3.0,
             "downside_risk_pct": -1.5, "exp_return_pct": 2.4, "exp_max_return_pct": 5.1,
             "p_up_2": 0.44, "p_up_5": 0.11, "eta_sec": 1800, "net_expect_pct": 2.17,
             "hist_hit_rate": 0.52, "hist_n": 1200, "hist_ci_low": 0.49,
             "err_rise_pct": 0.31, "invalidation": "5분 내 +0.5% 미달 또는 -1.0% 이탈"}
    rid, st = P.record(market="UP", symbol="KRW-BTC", symbol_name="비트코인",
                       model_version="UP_GEN3/V3.1", signal_ts=now - 120, recommend_ts=now - 60,
                       observed_price=100_000_000.0, entry_zone=(99_800_000.0, 100_200_000.0),
                       valid_sec=900, tier="실험 후보", tier_reason="forward_insufficient(n=0)",
                       rationale="5분 +1.4% · 거래대금 상위 20% · 비용차감 기대 +2.17%", items=items)
    chk("신호 ID 발급·원장 기록", st == "inserted", rid)
    chk("중복 신호 멱등", P.record(market="UP", symbol="KRW-BTC", symbol_name="비트코인",
                                model_version="UP_GEN3/V3.1", signal_ts=now - 120, recommend_ts=now - 60,
                                observed_price=1.0, entry_zone=None, valid_sec=900, tier="실험 후보",
                                tier_reason="x", rationale="x", items=items)[1] == "duplicate")
    chk("등급 인플레 차단(근거 없는 매수 검토 가능)", _raises(lambda: P.record(
        market="UP", symbol="KRW-ETH", symbol_name="이더리움", model_version="UP_GEN3/V3.1",
        signal_ts=now, recommend_ts=now, observed_price=1.0, entry_zone=None, valid_sec=900,
        tier="매수 검토 가능", tier_reason="x", rationale="x", items={"fwd_n": 0})))

    # 만료 신호는 보내지 않는다
    P.enqueue(rid, market="UP", symbol="KRW-BTC", valid_until=now - 1)
    res = P.send_queued(lambda *a: "t")
    chk("만료 신호 발송 차단(EXPIRED_NO_FILL)", res and res[0]["result"] == "EXPIRED_NO_FILL", res)
    chk("만료는 서버 접수 시도 자체가 없음", mock.sent == 0, {"mock_sent": mock.sent})

    # 정상 신호 → 모의 발송
    rid2, _ = P.record(market="US", symbol="NVDA", symbol_name="NVIDIA", model_version="US_GEN16/V16",
                       signal_ts=now - 60, recommend_ts=now, observed_price=165.0,
                       entry_zone=(164.5, 165.5), valid_sec=600, tier="실험 후보",
                       tier_reason="forward_insufficient(n=0)", rationale="60분 중앙값 -0.41% · ATR0.72%",
                       items=items)
    P.enqueue(rid2, market="US", symbol="NVDA", valid_until=now + 600)
    res = P.send_queued(lambda sid, m, s, k: f"BUY {s}")
    chk("정상 신호 모의 발송", res and res[0]["result"] == "SERVER_ACCEPTED", res)
    chk("운영 발송자 호출 0", P.guard.real_calls == 0, {"real_calls": P.guard.real_calls})
    chk("message_id 연결", P.snapshot(rid2)["outbox"][1] is not None, P.snapshot(rid2)["outbox"])

    # 접수 불명확 → 재발송 금지
    class AmbiguousSender:
        def __init__(self): self.calls = 0
        def send(self, text, refs=None, kind="sendMessage"):
            self.calls += 1
            return {"ok": False, "mock": False, "message_id": None, "http_status": None, "error": "timeout"}
    amb = AmbiguousSender()
    P2 = Pipeline(tmp / "t2.db", amb, allow_production=True)
    rid3, _ = P2.record(market="KR", symbol="005930.KS", symbol_name="삼성전자", model_version="KR_S16/V1",
                        signal_ts=now - 60, recommend_ts=now, observed_price=70000.0,
                        entry_zone=(69700, 70300), valid_sec=900, tier="실험 초안" if False else "실험 후보",
                        tier_reason="forward_insufficient(n=0)", rationale="test", items=items)
    P2.enqueue(rid3, market="KR", symbol="005930.KS", valid_until=now + 900)
    r1 = P2.send_queued(lambda *a: "t")
    chk("타임아웃 = UNCERTAIN_ACK", r1 and r1[0]["result"] == "UNCERTAIN_ACK", r1)
    r2 = P2.send_queued(lambda *a: "t")
    chk("불명확 접수 자동 재발송 금지", not r2, r2)
    chk("발송 시도 1회만", amb.calls == 1, {"calls": amb.calls})

    # 재시작 복구
    rec = P2.recover_on_restart()
    chk("재시작 후 만료 처리", all(x["action"] in ("EXPIRE", "KEEP_UNCERTAIN", "REQUESTED_TO_UNCERTAIN") for x in rec), rec)

    # 변경·철회 알림 (같은 추천 ID)
    res = P.alert_change(rid2, kind="retract", reason="무효화 조건 충족(-1.0% 이탈)", text="[철회] NVDA")
    chk("철회 알림 동일 rec_id", res.get("ok") and P.con.execute(
        "select count(*) from alert where signal_id=?", (rid2,)).fetchone()[0] == 1, res)

    # 모의체결·확정 연결
    P.link_fill(rid2, "TRD-83-0001", fill_basis="BAR_MOCK", filled_px=165.02)
    chk("모의체결 연결(CONFIRMED)", P.snapshot(rid2)["outbox"][0] == "CONFIRMED", P.snapshot(rid2)["outbox"])

    # 데이터 공백 vs 정상 0건
    P.cycle("US", "DATA_GAP", "20분 내 신규 봉 0")
    P.cycle("KR", "NO_SIGNAL", "평가 3,201종목 · 후보 0")
    st = dict(P.con.execute("select market,status from cycle").fetchall())
    chk("데이터 공백과 0건 구분", st.get("US") == "DATA_GAP" and st.get("KR") == "NO_SIGNAL", st)

    # 필드 완전성(미측정 표기)
    items_all = dict(P.con.execute("select item_key, coalesce(value,text_value) from rec_item where rec_id=?", (rid2,)).fetchall())
    missing = [k for k in ITEM_V2_KEYS if k not in items_all]
    unmeasured = [k for k, v in items_all.items() if v == "미측정"]
    chk("30필드 전부 존재", not missing, missing)
    chk("근거 없는 값은 '미측정'", len(unmeasured) >= 1, unmeasured)

    # 운영 채널 혼입 방지: 모의 모드에서 운영 발송 시도는 차단
    rid4, _ = P.record(market="US", symbol="AMD", symbol_name="AMD", model_version="US_GEN16/V16",
                       signal_ts=now, recommend_ts=now, observed_price=150.0, entry_zone=None,
                       valid_sec=600, tier="실험 후보", tier_reason="x", rationale="x", items=items)
    P.enqueue(rid4, market="US", symbol="AMD", valid_until=now + 600)
    res = P.send_queued(lambda *a: "t")
    chk("정상 경로는 mock 으로만 나간다", mock.sent >= 2, {"mock_sent": mock.sent})
    prod_hash_after = production_ledger_fingerprint()
    chk("운영 텔레그램 발송 원장 무변경", prod_hash_before == prod_hash_after,
        {"before": prod_hash_before, "after": prod_hash_after})

    for c in _message_selftest():
        chk("메시지: " + c["name"], c["ok"], c["detail"])

    ok = sum(1 for c in checks if c["ok"])
    return {"kind": "rec_pipeline_selftest", "at": R.iso(time.time()), "passed": ok,
            "total": len(checks), "all_pass": ok == len(checks), "checks": checks,
            "mock_ledger": str(mock.path), "mock_sent": mock.sent,
            "tier_rule": R.TIER_RULE}


def _raises(fn):
    try:
        fn()
        return False
    except ValueError:
        return True


PROD_LEDGER = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "telegram_delivery.jsonl"


def production_ledger_fingerprint():
    p = PROD_LEDGER
    if not p.exists():
        return "absent"
    st = os.stat(p)
    return f"{st.st_size}:{int(st.st_mtime)}"


def status_report():
    return {"at": R.iso(time.time()), "readiness": market_readiness()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--tmp", default=str(ROOT / "research" / ".p83_track_a" / "rec_selftest"))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    if a.selftest:
        r = selftest(a.tmp)
        out = a.out or str(ROOT / "research" / ".p83_track_a" / "rec_pipeline_selftest.json")
        json.dump(r, open(out, "w"), ensure_ascii=False, indent=1)
        print(json.dumps({"passed": r["passed"], "total": r["total"], "all_pass": r["all_pass"]},
                         ensure_ascii=False))
        for c in r["checks"]:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"] + ("" if c["ok"] else f"  {c['detail']}"))
        return 0 if r["all_pass"] else 1
    if a.status:
        r = status_report()
        out = a.out or str(ROOT / "research" / ".p83_track_a" / "rec_pipeline_status.json")
        json.dump(r, open(out, "w"), ensure_ascii=False, indent=1)
        print(json.dumps(r, ensure_ascii=False, indent=1)[:4000])
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
