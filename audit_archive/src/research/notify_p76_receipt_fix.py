#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p76_receipt_fix.py — 76차 P0(bar_receipts 영수증 매칭 수정) 변경적용 알림 1건.

  --dry-run : 본문만 출력(발송 안 함)
  --force   : 중복 가드 무시

가드: research/.p76_receipt_fix/telegram_sent.json — 'receipt_fix' 1회만 발송.
토큰은 읽기만 하고 어떤 출력에도 찍지 않는다(telegram_reporter 가 처리).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

W = WS / "research/.p76_receipt_fix"
MARK = W / "telegram_sent.json"
REPORT = W / "receipt_fix_report_20261123.json"


def build() -> str:
    R = json.loads(REPORT.read_text(encoding="utf-8"))
    ba = R["before_after"]["classify_saved"]
    up = ba["after"]["by_market"]["UP"]
    us = ba["after"]["by_market"]["US"]
    dist = R["distribution"]["after"]
    led = R["ledger_now"]
    return "\n".join([
        "<b>[변경적용 · bar_receipts 영수증 매칭 수정]</b>",
        "",
        "<b>1) 원인 확정 — 수집 실패 아님</b>",
        "· <code>_receipts()</code>가 <code>where symbol=?</code> 고정 조회인데 <b>업비트 bar_receipts 키는 market</b>",
        "· UP 75/75 <code>no such column: symbol</code> → <code>except</code>가 삼켜 '미측정'처럼 보임",
        "",
        "<b>2) 수정 · 실측</b>",
        "· 스키마(PRAGMA table_info)로 키 컬럼 자동 판별 + 실패 사유 기록(삼키지 않음)",
        f"· 영수증 매칭 <b>UP 0/75 → {up['first_received']}/75</b> · US 10/35 → {us['first_received']}/35(백필 6건 제외)",
        f"· 판단 이후 수신(인과 위반) <b>6건 → 0건</b> · 수신 지연 중앙값 <b>27,856초 → 138초</b>",
        f"· UP 지연 {dist['UP']['min']}~{dist['UP']['max']}초(중앙 {dist['UP']['p50']}초) — <b>수신은 빨랐고 스캔이 늦었다</b>",
        "· <code>capture_class</code> 분포 불변(8/67/35) — 기존 75건 <b>진단용 유지·승격 0</b>",
        "",
        "<b>3) 회귀검증 0건 오류</b>",
        "· <code>py_compile</code> · 격리 원장 classify/scan · 운영 원장 읽기전용 status · 실제 샌드박스 check <b>quiet(정상)</b>",
        "· 변경 파일 <b>1개</b>(<code>production_connected.py</code>) · 백업·패치·롤백 스크립트 보관",
        "",
        "<b>4) 남은 결정</b>",
        f"· 운영 원장은 아직 first_received {led['first_received']}/{led['rows']} — <code>--stage classify</code> 1회면 44/110 채워짐(지시 대기)",
        "· 채워도 75건은 사후 관측 → 성과 분모 사용 금지",
    ])


def main() -> int:
    dry = "--dry-run" in sys.argv
    force = "--force" in sys.argv
    text = build()
    if dry:
        print(text)
        return 0
    state = json.loads(MARK.read_text(encoding="utf-8")) if MARK.exists() else {}
    key = "receipt_fix"
    if state.get(key, {}).get("sent") and not force:
        print(json.dumps({"skipped": True, "reason": "already_sent", "at": state[key].get("at")},
                         ensure_ascii=False))
        return 0
    tg = T.Telegram()
    ok = tg.send(text)
    state[key] = {"sent": bool(ok), "at": str(T.now_kst()), "chars": len(text),
                  "reason": None if ok else getattr(tg, "reason", "unknown")}
    MARK.parent.mkdir(parents=True, exist_ok=True)
    MARK.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(state[key], ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
