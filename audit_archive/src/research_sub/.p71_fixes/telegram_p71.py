#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 완료 통지 — `[제71차 코드수정 완료]` 1회 발송(중복 가드).

실행: python3 research/.p71_fixes/telegram_p71.py [--dry]
산출: research/.p71_fixes/logs/telegram_sent.json
"""
import sys
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402

MESSAGE = (
    "[제71차 코드수정 완료]\n"
    "· P0-A TP/SL 선도달: 299건 전수 재계산 → 변경 2건(NEITHER→SL_FIRST)·hit5 변경 0 · 4사례 시험 8/8\n"
    "· P1-A LIVE 이력: 10회 처리 80→8건(중복 0) · 실운영 2회차 dup 115·이력 +0\n"
    "· P1-B 캐시: 세대별 원자 저장+SHA·SIGKILL 11/11 · 3시장 이관 SHA 동일\n"
    "· P1-C 미완결 봉: 제외 95봉=95예측(UP), 확정 후 도착 126예측 — 0 대신 UNKNOWN 보존\n"
    "· pred_id 트랙A·B 통일 · 독립검증 22/22 · 운영 수집기·예약·실거래 변경 0"
)


def main(send=True):
    guard = ROOT / ".p71_fixes" / "logs" / "telegram_sent.json"
    prev = C.jload(guard) or {}
    if prev.get("sent", {}).get("sent"):
        print("이미 발송됨(중복 가드):", prev.get("at"))
        return {"skipped": True, "prev": prev}
    res = C.send_telegram(MESSAGE) if send else {"sent": False, "reason": "dry"}
    C.jsave(guard, {"at": C.now_kst(), "sent": res, "text": MESSAGE, "tag": "[제71차 코드수정 완료]"})
    print(res)
    return res


if __name__ == "__main__":
    main(send="--dry" not in sys.argv)
