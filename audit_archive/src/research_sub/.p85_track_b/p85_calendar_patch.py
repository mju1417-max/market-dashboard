#!/usr/bin/env python3
"""85차 트랙B — US 수집기(check.sh)에 거래소 달력 게이트를 배포하는 패치.

· 원본 백업: research/.p85_track_b/check_sh_pre_p85calendar.sh
· 교체는 원자적(tmp → os.replace). 실행 중인 회차는 열어 둔 fd 로 계속 돈다.
· 변경 요점
  1) 셸에서 US_RESEARCH_DIR 를 넘긴다.
  2) KST 요일·시각 게이트 → `us_session_gate()`(ET 달력) + 폴백.
  3) 판정 결과를 state/session_gate.json 에 1줄 남긴다(운영 회차 대조용).
"""
from __future__ import annotations

import hashlib
import os
import shutil
import sys
from pathlib import Path

ROOT = Path("<WORKSPACE>")
CHECK = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "check.sh"
BACKUP = ROOT / "research" / ".p85_track_b" / "check_sh_pre_p85calendar.sh"

OLD_SHELL = 'CHECK_T0=$(date +%s 2>/dev/null)\nset +e\npython3 - <<\'PY\'\n'
NEW_SHELL = ('CHECK_T0=$(date +%s 2>/dev/null)\nset +e\n'
             '# 85차 트랙B: 거래소(ET) 달력 모듈 경로 — check.sh 는 research/ 를 읽기만 한다.\n'
             'US_RESEARCH_DIR="$CHECK_DIR/../../research"\n'
             'export US_RESEARCH_DIR CHECK_DIR\n'
             "python3 - <<'PY'\n")

OLD_GATE = '''    now = datetime.now(KST)
    wd = now.weekday()  # 0=Mon .. 6=Sun
    hm = (now.hour, now.minute)
    # US pre-market (18:00 KST) + regular (23:30-06:00) + after-hours (06:00-10:15 KST): Mon 18:00 ~ Sat 10:15 KST
    in_session = (
        (wd == 0 and hm >= (18, 0))
        or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
        or (wd == 5 and hm <= (10, 15))
    )
    if not in_session and not FORCE_RUN:
        sys.exit(1)
'''

NEW_GATE = '''    now = datetime.now(KST)
    # 85차 트랙B: 요일·KST 시각 게이트 → **거래소 현지(ET) 달력** 판정.
    #   종전에는 11-26(ET 휴장) 16시간 15분, 11-27(ET 13:00 조기폐장) 3시간을 장중으로 오판했다.
    #   달력 모듈을 못 읽으면 옛 요일 게이트로 폴백한다(수집이 멈추지 않게).
    in_session, session_info, gate_src = us_session_gate(now)
    try:
        (STATE_DIR / "session_gate.json").write_text(
            json.dumps(dict(session_info, source=gate_src, checked_at=now.isoformat()), ensure_ascii=False),
            encoding="utf-8")
    except Exception:
        pass
    if not in_session and not FORCE_RUN:
        sys.exit(1)
'''

FUNC = '''

def us_session_gate(now_kst):
    """85차 트랙B — 거래소(ET) 달력으로 세션 판정. (in_session, info, source) 반환.

    research/us_market_calendar.py 가 단일 기준이다. 읽지 못하면 옛 KST 요일 게이트로
    폴백하고 source="legacy" 로 남긴다(게이트가 죽어 수집이 멈추는 일은 없게).
    """
    try:
        import sys as _sys
        _cands = [os.environ.get("US_RESEARCH_DIR")]
        if os.environ.get("CHECK_DIR"):
            _cands.append(os.path.join(os.environ["CHECK_DIR"], "..", "..", "research"))
        _cands.append("<WORKSPACE>/research")
        _rd = None
        for _c in _cands:
            if _c and os.path.isdir(_c):
                _rd = os.path.abspath(_c)
                break
        if _rd and _rd not in _sys.path:
            _sys.path.insert(0, _rd)
        import us_market_calendar as _cal
        ok, info = _cal.gate(now_kst)
        return bool(ok), info, "calendar"
    except Exception as _exc:
        wd = now_kst.weekday()  # 0=Mon .. 6=Sun
        hm = (now_kst.hour, now_kst.minute)
        ok = (
            (wd == 0 and hm >= (18, 0))
            or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
            or (wd == 5 and hm <= (10, 15))
        )
        return bool(ok), {"kind": "legacy", "reason": "달력 모듈 읽기 실패 → 요일 폴백",
                          "error": "%s: %s" % (type(_exc).__name__, str(_exc)[:160]),
                          "in_session": bool(ok)}, "legacy"

'''


def main() -> int:
    src = CHECK.read_text(encoding="utf-8")
    have = src
    if "us_session_gate" in src:
        print("already patched")
        return 0
    BACKUP.parent.mkdir(parents=True, exist_ok=True)
    if not BACKUP.exists():
        shutil.copy2(CHECK, BACKUP)
    assert OLD_SHELL in src, "shell anchor not found"
    assert OLD_GATE in src, "gate anchor not found"
    out = src.replace(OLD_SHELL, NEW_SHELL, 1)
    # 게이트 함수는 **try: 블록 앞**(모듈 수준)에 넣는다. 게이트 본문은 try 안이라 들여쓰기가 있다.
    try_anchor = "\n\ntry:\n    if PENDING_PATH.exists():"
    assert try_anchor in out, "try anchor not found"
    out = out.replace(try_anchor, "\n" + FUNC.strip("\n") + try_anchor, 1)
    out = out.replace(OLD_GATE, NEW_GATE, 1)
    tmp = CHECK.with_suffix(".sh.p85tmp")
    tmp.write_text(out, encoding="utf-8")
    os.replace(tmp, CHECK)
    print("patched", CHECK)
    print("sha256_before", hashlib.sha256(have.encode()).hexdigest())
    print("sha256_after ", hashlib.sha256(CHECK.read_bytes()).hexdigest())
    return 0


if __name__ == "__main__":
    sys.exit(main())
