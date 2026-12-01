#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p84_track_b/test_reporter_names.py — 텔레그램 본문 '종목명 (종목코드)' 회귀 시험.

정욱님 요청(2026-11-24 `#16374`): 종목코드만 나가던 곳을 찾아 이름을 함께 표기.
  · 운영 채널 발송 0 — `TG_MOCK_DIR` 모의 응답 경로만 쓴다(네트워크 차단, 운영 원장 무변경).
  · 실제 운영 원장(forward_trades_*.json)을 읽어 **실제 본문**을 만들고 검사한다.
"""
from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
RES = WS / "research"

MOCK_DIR = Path(tempfile.mkdtemp(prefix="p84_tg_mock_"))
os.environ["TG_MOCK_DIR"] = str(MOCK_DIR)          # 운영 발송 차단(모든 send 는 mock)
PROD_LEDGER = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "telegram_delivery.jsonl"
PROD_BEFORE = (PROD_LEDGER.stat().st_size, int(PROD_LEDGER.stat().st_mtime)) if PROD_LEDGER.exists() else None

import telegram_reporter as T          # noqa: E402
import symbol_names as SN              # noqa: E402

KST = timezone(timedelta(hours=9))
CHECKS = []


def chk(name, ok, detail=None):
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    return ok


def code_without_name(text, codes, market):
    """'이름 (코드)' 형태가 없는 종목을 찾는다.

    이름 자체에 코드 문자열이 들어가는 경우(예: 'IREN Limited (IREN)')를 코드 누락으로
    오판하지 않도록, 본문에 '(코드)' 괄호 표기가 있는지로만 판정한다.
    """
    bad = []
    for code in codes:
        if f"({code})" not in text:
            bad.append(code)
    return bad


def main():
    now = datetime.now(KST)
    market_keys = {"upbit": "UP", "kr": "KR", "us": "US"}

    # ① 체결·청산 이벤트 줄 — 실제 트랙 장부에서 최근 이벤트를 강제로 뽑는다
    for key, mkt in market_keys.items():
        tracks = T.load_tracks(WS / T.MARKETS[key]["state"], key)
        if not tracks:
            continue
        tr = max(tracks, key=lambda t: len(t.get("settled") or []))
        fake_prev = {"tracks": {tr["track"]: {"closed_n": 0, "open_ids": [], "last_run_at": None}}}
        events = T.new_events([tr], fake_prev)
        if not events:
            continue
        lines = T.event_lines(events, limit=8)
        body = "\n".join(lines)
        codes = [e.get("symbol") for e in events[:8] if e.get("symbol")]
        bad = code_without_name(body, codes, mkt)
        chk("체결·청산 줄 종목명(%s)" % key, not bad, {"codes": codes[:5], "bad": bad,
                                                 "line": lines[0] if lines else None})
        # 실제 이름이 붙었는지(코드만 남은 것이 없는지) + 이름 해석 성공 여부
        named = [c for c in codes if SN.name_for(mkt, c)]
        chk("체결·청산 줄 이름 해석(%s)" % key, len(named) == len(codes),
            {"named": len(named), "of": len(codes), "missing": [c for c in codes if c not in named][:5]})

    # ② 보유·대기 줄
    for key, mkt in market_keys.items():
        tracks = T.load_tracks(WS / T.MARKETS[key]["state"], key)
        for tr in tracks:
            if tr.get("open"):
                bits = T.track_holdings(tr["open"], tr["track"])
                codes = [p.get("symbol") for p in tr["open"][:6] if p.get("symbol")]
                bad = code_without_name(" , ".join(bits), codes, mkt)
                chk("보유 줄 종목명(%s/%s)" % (key, tr["track"]), not bad, {"bits": bits[:3], "bad": bad})
                break
            if tr.get("pending"):
                bits = [T.sym_label(tr["track"], p.get("symbol"), p.get("name")) for p in tr["pending"][:4]]
                codes = [p.get("symbol") for p in tr["pending"][:4] if p.get("symbol")]
                bad = code_without_name(" , ".join(bits), codes, mkt)
                chk("대기 줄 종목명(%s/%s)" % (key, tr["track"]), not bad, {"bits": bits[:3], "bad": bad})
                break

    # ③ 오늘 급등 대표 종목(surge_today)
    for key, mkt in market_keys.items():
        s = T.surge_today(key, now)
        if not s["top"]:
            continue
        names = [t[1] for t in s["top"]]
        chk("급등 대표 종목명(%s)" % key,
            all("(" in n and ")" in n for n in names), names)

    # ④ 미국 급등 상세 줄(build_market_report)
    rep = {"market": "us", "universe_size": 1500,
           "new_surges_detail": [{"symbol": "NVDA", "jump_pct": 6.2, "at": "22:31"},
                                 {"symbol": "AAPL", "jump_pct": 5.4, "at": "22:35"}]}
    try:
        msg = T.build_market_report("us", rep, [], [], now, head_kind="정기")
        body = "\n".join(msg) if isinstance(msg, (list, tuple)) else str(msg)
        bad = code_without_name(body, ["NVDA", "AAPL"], "US")
        chk("미국 급등 상세 종목명", not bad, {"bad": bad,
                                       "lines": [l for l in body.splitlines() if "NVDA" in l][:2]})
    except Exception as exc:
        chk("미국 급등 상세 종목명", False, "%s: %s" % (type(exc).__name__, exc))

    # ⑤ 모의 발송 경로 — 운영 채널로 나가지 않는다
    tg = T.Telegram()
    sent = tg.send("[회귀] 종목명 표기 시험 — 비트코인 (KRW-BTC)")
    mock_file = MOCK_DIR / "mock_delivery.jsonl"
    chk("모의 응답으로만 발송(TG_MOCK_DIR)", sent and mock_file.exists(),
        {"sent": sent, "mock": str(mock_file)})
    prod_after = (PROD_LEDGER.stat().st_size, int(PROD_LEDGER.stat().st_mtime)) \
        if PROD_LEDGER.exists() else None
    chk("운영 발송 원장 무변경", PROD_BEFORE == prod_after, {"before": PROD_BEFORE, "after": prod_after})

    ok = sum(1 for c in CHECKS if c["ok"])
    res = {"kind": "reporter_symbol_names", "at": now.isoformat(timespec="seconds"),
           "passed": ok, "total": len(CHECKS), "all_pass": ok == len(CHECKS),
           "mock_dir": str(MOCK_DIR), "checks": CHECKS}
    out = RES / ".p84_track_b" / "test_reporter_names.json"
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"passed": ok, "total": len(CHECKS), "all_pass": res["all_pass"]},
                     ensure_ascii=False))
    for c in CHECKS:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"] +
              ("" if c["ok"] else "  %s" % json.dumps(c["detail"], ensure_ascii=False)[:300]))
    return 0 if res["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
