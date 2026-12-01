#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_stale_gate_20261120.py — 30차 P1-C 검증 (staleness 게이트).

검사
  S1  동결값: US 트랙의 stale_max_sec 가 사전 동결 파일과 일치하고 해시가 고정됐다.
  S2  신선한 봉: 봉 마감 후 120초에 판단 → 신호 생성, staleness=120, 시각 순서 보존.
  S3  오래된 봉: 봉 마감 후 800초 → **신호를 만들지 않고** expired 로 남는다(누락 수치 보존).
  S4  대안 규칙: '최신 봉 재평가'는 새 전략 ID로만 등록되고 라이브 스캔에 연결되지 않는다.
  S5  시각 보존: bar_close ≤ first_received ≤ decision ≤ entry_available.

사용: python3 research/verify_stale_gate_20261120.py
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import forward_tracker as FT  # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
results = []


def check(name, cond, detail=None):
    results.append(dict(name=name, pass_=bool(cond), detail=detail))
    print(("PASS " if cond else "FAIL ") + name + ("  " + json.dumps(detail, ensure_ascii=False)[:220] if detail else ""))


class FakeDB:
    """한 종목의 1분봉을 돌려주는 최소 가짜 DB(bars(sym, since))."""

    def __init__(self, bars):
        self._bars = bars

    def bars(self, sym, since):
        return [b for b in self._bars if b[0] >= since]


def make_bars(t_signal: int, n=140, price=10.0):
    """t_signal 앞뒤로 1분봉. US 정규장(ET 09:30~16:00) 안의 시각을 넣는다."""
    out = []
    for k in range(n):
        ts = t_signal - (n - 1 - k) * 60
        px = price * (1 + 0.0001 * (k % 7))
        out.append((ts, px, px * 1.0005, px * 0.9995, px, 1000.0, px * 1000.0))
    return out


def run_scan(now_ep, t_signal, cfg_extra=None):
    bars = make_bars(t_signal)
    db = FakeDB(bars)
    cfg = dict(track="TEST", strategy="X", min_bars=70, max_per_day=5, session="us",
               liquidity_min=0.0, liquidity_mode="price_volume", scan_min_idx=60,
               day_seed=False, history_sec=9000,
               fee_entry=0.0, fee_exit=0.0, tax_exit=0.0, slip=0.001,
               sl_pct=3.0, tp_pct=5.0, hold_sec=3600)
    cfg.update(cfg_extra or {})
    state = FT.empty_state("TEST", FT.iso(now_ep - 7200))
    state["forward_started_at"] = FT.iso(now_ep - 7200)
    got = FT._scan_symbol(state, db, cfg, "TESTX", now_ep, now_ep - 3600,
                          now_ep - 9000, lambda b, i, ctx=None: {"ok": 1},
                          set(), set(), ctx=None)
    tr = got[2] if isinstance(got, tuple) else got
    return state, tr


def main():
    # S1 — 동결값
    fz = RES / "stale_gate_freeze_20261120.json"
    check("S1_freeze_file_exists", fz.exists(), dict(path=fz.name))
    doc = json.loads(fz.read_text(encoding="utf-8")) if fz.exists() else {}
    vals = (doc.get("values") or {})
    live = {k: (FT.TRACKS[k].get("stale_max_sec") if k in FT.TRACKS else None)
            for k in ("US_GEN16", "US_WAVE_RANK")}
    check("S1_live_matches_freeze", vals.get("US") == 420 and live == {"US_GEN16": 420, "US_WAVE_RANK": 420},
          dict(freeze=vals, live=live))
    h = hashlib.sha1(json.dumps({k: v for k, v in doc.items() if k != "hash"}, sort_keys=True).encode()).hexdigest()[:16] if doc else None
    check("S1_hash_matches_recorded", h and h == doc.get("hash"), dict(computed=h, recorded=doc.get("hash")))

    # 기준 시각: 2026-11-20 10:00 ET = 15:00 UTC = 24:00 KST
    base = int(dt.datetime(2026, 11, 20, 10, 0, tzinfo=dt.timezone.utc).timestamp())
    t_sig = base - 60                      # 신호봉(09:59 ET 마감 10:00 ET)

    # S2 — 신선한 판단(마감+120초)
    now_fresh = t_sig + 60 + 120
    st, tr = run_scan(now_fresh, t_sig, dict(stale_max_sec=420))
    check("S2_fresh_signal_created", tr is not None, dict(trade_id=(tr or {}).get("id")))
    if tr:
        order = (tr["bar_close_epoch"] <= tr["first_received_epoch"] <= tr["decision_epoch"]
                 <= tr["entry_available_epoch"])
        check("S5_time_order", order, {k: tr.get(k) for k in
              ("bar_close_epoch", "first_received_epoch", "decision_epoch",
               "entry_available_epoch", "staleness_sec")})
        check("S2_staleness_recorded", tr.get("staleness_sec") == 120 and tr.get("stale_max_sec") == 420,
              dict(staleness=tr.get("staleness_sec"), stale_max=tr.get("stale_max_sec")))
    else:
        check("S5_time_order", False, "신호 없음")
        check("S2_staleness_recorded", False, "신호 없음")

    # S3 — 오래된 판단(마감+800초) → expired
    now_stale = t_sig + 60 + 800
    st, tr = run_scan(now_stale, t_sig, dict(stale_max_sec=420))
    exp = st.get("expired") or []
    check("S3_stale_no_signal", tr is None, dict(trade=tr))
    check("S3_expired_recorded", len(exp) == 1, dict(n=len(exp)))
    if exp:
        e = exp[0]
        check("S3_expired_numbers_preserved",
              e.get("staleness_sec") == 800 and e.get("would_be", {}).get("signal_bar_close") is not None
              and e.get("stale_max_sec") == 420,
              dict(stale=e.get("staleness_sec"), would_be=list((e.get("would_be") or {}).keys())))
        check("S3_not_counted_as_signal", (st.get("stats") or {}).get("signals_detected", 0) == 0
              and (st.get("stats") or {}).get("expired_stale") == 1,
              dict(stats=st.get("stats")))
    else:
        check("S3_expired_numbers_preserved", False, "expired 없음")
        check("S3_not_counted_as_signal", False, "expired 없음")

    # S4 — 대안 규칙은 새 전략 ID로만 등록, 라이브 TRACKS 미연결
    alt = RES / "stale_fill_strategies_20261120.json"
    check("S4_alt_file_exists", alt.exists(), dict(path=alt.name))
    adoc = json.loads(alt.read_text(encoding="utf-8")) if alt.exists() else {}
    ids = [s.get("strategy_id") for s in (adoc.get("strategies") or [])]
    check("S4_alt_ids_new_and_future_only",
          all(s.get("status") == "future_only" for s in (adoc.get("strategies") or []))
          and not any(i in FT.TRACKS for i in ids),
          dict(ids=ids, live_tracks=[k for k in FT.TRACKS if k in ids]))
    check("S4_no_live_wiring", all(s.get("wired_to_live") is False for s in (adoc.get("strategies") or [])),
          dict(rows=len(adoc.get("strategies") or [])))

    ok = sum(1 for r in results if r["pass_"])
    out = RES / "verify_stale_gate_20261120.json"
    out.write_text(json.dumps(dict(total=len(results), passed=ok, results=results), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    print("\n%d/%d PASS → %s" % (ok, len(results), out.name))
    return 0 if ok == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
