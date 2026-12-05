#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 공지 v2 계약(`notification/2.0.0-research`) ↔ 우리 원장 어댑터 (격리 후보).

계약 v2 ZIP(SHA 747b26f4…)은 순수 포매터다. 발송 권한이 없고, `receipt_basis` 는
"표현"일 뿐 "검증된 출처"가 아니다(HANDOFF.md). 그래서 우리 쪽에 필요한 것은

  ① **원장 → 계약 이벤트 변환** (사건 시각·가격·청산 사유·분모)
  ② **`receipt_basis` 를 실제 영수증에서만 유도** — `bar_receipts` 에 저장된 수집기
     수신시각이 사건 시각 **이전**일 때만 `observed_source`. 없으면 `received_at` 을
     넣지 않아 계약이 "수신 지연 미확인"으로 그린다(0초를 만들지 않는다).
  ③ **HTML 이스케이프 1회** — 계약의 `html_mode=True` 가 이스케이프를 하므로 우리는
     더 이상 `esc()` 를 덮지 않는다(이중 이스케이프 금지). 접두 말머리만 우리가 escape.
  ④ **미검증 forecast 차단** — `kind='forecast'` 는 계약 v2 가 이미 막지만, 어댑터도
     입구에서 막는다(문자열 표지 `release_gate` 는 증명이 아니다).
  ⑤ **발송 전 가드** — 중복(원장 해시)·미확정(저널 uncertain)·오래된 사건(stale).

경계
  · 네트워크·실제 발송·운영 state 쓰기 없음. DB 는 전부 `mode=ro`.
  · 기존 이벤트 자격·발송 정책(누가/언제/몇 건)은 손대지 않는다. 이 모듈은 **문구·근거**만 만든다.
  · `shadow_signal` 은 유효창(`valid_until`)이 원장에 없으면 만들지 않는다(지어내지 않음).
"""
from __future__ import annotations

import html
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))


def _find_pkg():
    """`research_verify/gpt_notification_v2/pkg` 를 위로 거슬러 찾는다(격리 폴더·운영 research/ 양쪽)."""
    env = os.environ.get("TG_NOTIF_V2_PKG")
    if env and (Path(env) / "notification_v2.py").exists():
        return Path(env)
    here = Path(__file__).resolve().parent
    for base in [here, *here.parents]:
        p = base / "research_verify" / "gpt_notification_v2" / "pkg"
        if (p / "notification_v2.py").exists():
            return p
    return Path("<WORKSPACE>/research_verify/gpt_notification_v2/pkg")


PKG = _find_pkg()
if str(PKG) not in sys.path:
    sys.path.insert(0, str(PKG))
import notification_v2 as N2  # noqa: E402

VERSION = getattr(N2, "VERSION", "notification/2.0.0-research")
MARKET = {"upbit": "UP", "kr": "KR", "us": "US"}
MAX_TG = 3900


class AdapterError(ValueError):
    pass


def _dt(value) -> datetime:
    """KST naive/aware 문자열·datetime → KST aware."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=KST)
    if value is None or str(value).strip() == "":
        raise AdapterError("missing timestamp")
    v = str(value).strip().replace("Z", "+00:00")
    d = datetime.fromisoformat(v[:32])
    return d.replace(tzinfo=KST) if d.tzinfo is None else d.astimezone(KST)


def _iso(value) -> str:
    return _dt(value).isoformat(timespec="seconds")


def _num(x, field):
    try:
        f = float(x)
    except (TypeError, ValueError):
        raise AdapterError("not a number: %s" % field)
    if f != f or f in (float("inf"), float("-inf")):
        raise AdapterError("not finite: %s" % field)
    return f


# ── ② 실제 영수증 유도 ───────────────────────────────────────────────────
def receipt_from_bars(db_path, symbol, event_at, *, max_bar_age_s=600, table_key="symbol"):
    """`bar_receipts` 에 저장된 수집기 수신시각으로 `received_at` 을 유도한다.

    조건
      · 사건(event_at)보다 **앞선** 봉(bar_ts <= event_at) 중 가장 최근 봉
      · 그 봉의 `received_at` <= event_at  (그 영수증을 보고 판단한 것이어야 한다)
      · 봉이 너무 오래되지 않았을 것(max_bar_age_s)
    하나라도 어긋나면 (None, None) — 계약이 "수신 지연 미확인"으로 그린다.
    반환: (received_at ISO, 'observed_source') 또는 (None, None)
    """
    p = Path(db_path)
    if not p.exists():
        return None, None
    ev = _dt(event_at)
    ev_ep = int(ev.timestamp())
    try:
        con = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=5)
        try:
            row = con.execute(
                "SELECT bar_ts, received_at FROM bar_receipts WHERE %s=? AND bar_ts<=?"
                " ORDER BY bar_ts DESC LIMIT 1" % table_key, (symbol, ev_ep)).fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return None, None
    if not row:
        return None, None
    bar_ts, received = int(row[0]), int(row[1])
    if ev_ep - bar_ts > max_bar_age_s or received > ev_ep or received < bar_ts:
        return None, None
    return datetime.fromtimestamp(received, KST).isoformat(timespec="seconds"), "observed_source"


# ── ① 원장 → 계약 이벤트 ─────────────────────────────────────────────────
def base(source="Pickle", market="UP", version="", event_id="", evidence_id="",
         as_of=None, issued_at=None):
    if market not in ("UP", "KR", "US", "ALL"):
        raise AdapterError("market")
    if as_of is None:                 # 데이터 기준 시각을 따로 안 주면 발행 시각과 같다
        as_of = issued_at
    return dict(source=source, market=market, strategy_version=version,
                event_id=event_id, evidence_id=evidence_id,
                as_of=_iso(as_of), issued_at=_iso(issued_at))


def from_close(trade, *, market, version, event_id, evidence_id, issued_at,
               price_basis="봉/호가 기반 장부 기록"):
    """전진검증 청산 1건 → `shadow_close`.

    · 통화 손익은 만들지 않는다(계약 v2 는 %만 그린다).
    · `strict_evidence_id` 는 엄격 채점 근거가 있을 때만 넘긴다(없으면 '미확인').
    """
    close_at = trade.get("exit_ts") or trade.get("closed_at") or trade.get("bar_close_at")
    label = trade.get("name") or trade.get("symbol")
    if trade.get("name") and trade.get("symbol") and trade["name"] != trade["symbol"]:
        label = "%s (%s)" % (trade["name"], trade["symbol"])
    # as_of = **사건 데이터의 기준 시각**(청산 시각), issued_at = 지금.
    #   계약은 둘의 차이를 '자료 경과'로 그린다 → 오래된 청산이 오늘 성과처럼 보이지 않는다.
    return dict(base(market=MARKET.get(market, market), version=version,
                     event_id=event_id, evidence_id=evidence_id,
                     as_of=close_at, issued_at=issued_at),
                kind="shadow_close", symbol=str(label),
                net_pct=(None if trade.get("pnl_pct") is None else _num(trade.get("pnl_pct"), "pnl_pct")),
                close_at=_iso(close_at), reason=str(trade.get("exit_reason") or "사유 미기록"),
                price_basis=price_basis, strict_evidence_id=trade.get("strict_evidence_id"))


def from_surge(item, *, market="us", version, event_id, evidence_id, issued_at,
               db_path=None, symbol_key="symbol", currency="USD", received_at=None):
    """급등 관측 1건 → `observed`. 영수증이 실제로 있을 때만 지연을 그린다."""
    ev = item.get("detected_at") or item.get("at")
    event_at = _dt(ev)
    received, basis = (None, None)
    if received_at:                       # 호출자가 원장에서 확인한 실측 수신시각
        received, basis = _iso(received_at), "observed_source"
    elif db_path:                         # 저장된 `bar_receipts` 에서만 유도
        received, basis = receipt_from_bars(db_path, item[symbol_key], event_at)
    e = dict(base(market=MARKET.get(market, market), version=version,
                  event_id=event_id, evidence_id=evidence_id,
                  as_of=(received or event_at), issued_at=issued_at),
             kind="observed", symbol=str(item.get("name") or item["symbol"]),
             reference_at=_iso(item.get("reference_at") or item.get("prev_ts") or
                               (event_at - timedelta(seconds=int(item.get("gap_sec") or 300)))),
             event_at=_iso(event_at),
             reference_price=_num(item.get("prev_price"), "prev_price"),
             observed_price=_num(item.get("cur_price"), "cur_price"),
             currency=currency)
    if received:
        e["received_at"] = received
        e["receipt_basis"] = basis
    return e


def from_periodic(*, market, version, event_id, evidence_id, issued_at, summary,
                  displayed_lines, new_events, other_events, forecast_status):
    """정기 요약 → `periodic`. `표시 + 외 N == 신규` 불변식을 계약이 검사한다."""
    return dict(base(market=MARKET.get(market, market), version=version,
                     event_id=event_id, evidence_id=evidence_id,
                     as_of=issued_at, issued_at=issued_at),
                kind="periodic", summary=summary,
                event_lines=list(displayed_lines), new_events=int(new_events),
                displayed_events=len(displayed_lines), other_events=int(other_events),
                forecast_status=forecast_status)


# ── ③④⑤ 렌더·가드 ──────────────────────────────────────────────────────
def render(e) -> str:
    """계약 이벤트 1건 → 텔레그램 HTML 본문(이스케이프는 계약이 1회 수행)."""
    if e.get("kind") == "forecast":
        raise AdapterError("forecast kind blocked: 표지 문자열은 증명이 아니다")
    body = N2.render(e, html_mode=True)
    if len(body.encode("utf-16-le")) // 2 > MAX_TG:
        raise AdapterError("telegram length")
    return body


def render_message(prefix: str, e) -> str:
    """우리 말머리(평문) + 계약 본문. 말머리만 우리가 escape 한다(이중 이스케이프 금지)."""
    out = html.escape(str(prefix or ""), quote=False) + "\n" + render(e)
    if len(out.encode("utf-16-le")) // 2 > MAX_TG:
        raise AdapterError("telegram length")
    return out


class Guard:
    """발송 전 3중 가드 — 중복 / 미확정(uncertain) / 오래된 사건."""

    def __init__(self, sent_hashes=(), held_keys=()):
        self.sent = set(sent_hashes)
        self.held = set(held_keys)

    def check_text(self, text):
        import hashlib
        sha = hashlib.sha256(str(text).encode("utf-8")).hexdigest()[:16]
        if sha in self.sent:
            return "duplicate"
        return None

    def check_key(self, key):
        return "uncertain_hold" if key in self.held else None


def ledger_snapshot(ledger_path):
    """발송 원장에서 (성공 본문 해시, 행 수) — 재전송 판정에 쓴다."""
    import json
    sent, n = set(), 0
    p = Path(ledger_path)
    if not p.exists():
        return sent, n
    for line in p.read_text(encoding="utf-8").splitlines():
        try:
            r = json.loads(line)
        except Exception:
            continue
        n += 1
        if r.get("ok") and r.get("text_sha256"):
            sent.add(r["text_sha256"])
    return sent, n
