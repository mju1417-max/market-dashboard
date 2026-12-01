#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_notify.py — 제70차 트랙A 완료 통지(중복 가드 1회)."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402

GUARD = C.OUT70 / "telegram_sent.json"

TEXT = ("[제70차 트랙A 완료] "
        "진입 인과성: 재생 134,530건 중 114,327건(85.0%)이 decision 이전(98~120초) 진입, LIVE 315건 중 273건(86.7%)이 생성 전 진입 → "
        "인과 규칙(결정 이후 첫 5분봉 시가)으로 3시장 재산출, top-1% 순수익 −0.01~+0.52%p 변동·10/10셀 여전히 음수(역행이 성적 부풀림 아님). "
        "LIVE 중복: 생성시각 제외한 결정적 pred_id + 개정 전용 테이블, 10회반복·예약재시도·SIGKILL·동시4프로세스·확률개정 9/9 PASS·중복 0. "
        "운영: GEN3·SQLite 패치 현재 원본 적용가능(임시사본), knowledge.db 무결성 ok, UP prod 미편입(기본 KR·US) — 3건 전부 미적용(승인 대기). "
        "SQLite 15초 상한 실측 16.74초(청크 1회 초과)·사다리 최악 29초 예산 반영. 운영·예약·push·자동매매 0.")


def main():
    prev = C.jload(GUARD) or {}
    if (prev.get("sent") or {}).get("sent"):
        print("already sent:", prev.get("at"), "-- skip (중복 가드)")
        return 0
    r = C.send_telegram(TEXT)
    out = {"sent": r, "at": C.now_kst(), "text": TEXT, "count": 1}
    if not r.get("sent"):
        out["count"] = 0
    C.jsave(GUARD, out)
    print(r)
    return 0 if r.get("sent") else 1


if __name__ == "__main__":
    sys.exit(main())
