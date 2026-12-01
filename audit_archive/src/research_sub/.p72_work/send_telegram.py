#!/usr/bin/env python3
"""제72차 완료 텔레그램 1회 발송(중복 가드: 같은 메시지 해시는 다시 보내지 않는다)."""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
W = RES / ".p72_work"
GUARD = W / "telegram_sent.json"
sys.path.insert(0, str(RES))
from telegram_reporter import Telegram  # noqa: E402

TEXT = """<b>[제72차 KR패치·진단 완료]</b>
• <b>P0-1 원인</b>: KR 유니버스 캐시 재생성이 <code>research/reports/</code>에 쓰려다 예약 샌드박스 읽기전용에서 <code>Errno 30</code>. 오늘 13:38·15:38·16:38·17:08 4회 연속 실패 → KR이 rotate에 고정.
• <b>패치</b>: 쓰기 경로만 <code>state/universe_cache/</code>로 이동(2파일 7헌크, +원자 교체). <b>격리검증 17/17 PASS</b>, 150종목 순서·SHA·컷오프 100% 동일. <b>운영 미적용(승인 대기)</b>.
• <b>P0-2</b>: SQLite 신규 회차 14개 평가 확인(16:35~17:50, 후보·신호 0). GEN3 게시 스냅숏 재생 12회 → 시드·비절단·스캔 12/12 통과, 수집봉 게이트 5건은 status.json 30분 캐시 아티팩트(실 DB는 2분 지연 정상).
• <b>P1-3</b>: venv+LD_LIBRARY_PATH에서 lightgbm import·모델적재·1 tick(6.17s) 성공.
• 보고서: research/reports/gpt_72nd_p0_diag_and_patch_20261123.md
• 백데이터: research/evaluation_summaries/gpt_72nd_p0_diag_and_patch_20261123.json"""


def main() -> int:
    h = hashlib.sha256(TEXT.encode()).hexdigest()[:16]
    done = json.loads(GUARD.read_text(encoding="utf-8")) if GUARD.exists() else {}
    if done.get(h):
        print("skip: already sent", done[h])
        return 0
    tg = Telegram()
    if not tg.ready:
        print("telegram not ready:", tg.reason)
        return 3
    ok = tg.send(TEXT)
    print("sent", ok, "reason", tg.reason)
    if ok:
        done[h] = __import__("datetime").datetime.now().astimezone().isoformat()
        GUARD.write_text(json.dumps(done, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0 if ok else 3


if __name__ == "__main__":
    raise SystemExit(main())
