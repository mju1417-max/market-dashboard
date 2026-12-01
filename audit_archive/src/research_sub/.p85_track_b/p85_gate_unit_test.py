#!/usr/bin/env python3
"""check.sh 안에 들어간 us_session_gate() 를 그대로 잘라내 실행하는 단위시험."""
import json, os, sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
KST = timezone(timedelta(hours=9))
s = Path("scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh").read_text()
a = s.index("def us_session_gate(now_kst):")
b = s.index("\n\ntry:", a)
src = s[a:b]
ns = {"os": os}
exec(src, ns)
gate = ns["us_session_gate"]
cases = [
    ("now (after-hours 11-25 ET)", datetime.now(KST), True, "after"),
    ("11-26 09:00 KST (ET 11-25 19:00 after)", datetime(2026,11,26,9,0,tzinfo=KST), True, "after"),
    ("11-26 18:00 KST (ET 11-26 04:00 휴장)", datetime(2026,11,26,18,0,tzinfo=KST), False, "holiday"),
    ("11-27 01:00 KST (ET 11-26 11:00 휴장)", datetime(2026,11,27,1,0,tzinfo=KST), False, "holiday"),
    ("11-27 18:00 KST (ET 11-27 04:00 pre)", datetime(2026,11,27,18,0,tzinfo=KST), True, "pre"),
    ("11-28 03:00 KST (ET 11-27 13:00 종가)", datetime(2026,11,28,3,0,tzinfo=KST), True, "regular"),
    ("11-28 07:16 KST (ET 11-27 17:16 유예 밖)", datetime(2026,11,28,7,16,tzinfo=KST), False, "closed"),
]
res = []
for name, when, want_on, want_kind in cases:
    ok, info, src_name = gate(when)
    good = (ok == want_on and info["kind"] == want_kind)
    res.append({"case": name, "got": [ok, info["kind"], src_name], "want": [want_on, want_kind], "pass": good})
    print(("PASS " if good else "FAIL ") + name, ok, info["kind"], src_name)
print("--- 폴백 시험 (모든 후보 경로 없음)")
class _FakePath:
    @staticmethod
    def isdir(_p):
        return False
class _FakeOS:
    path = _FakePath()
    environ = {"US_RESEARCH_DIR": "/nonexistent", "CHECK_DIR": "/nonexistent"}
ns["os"] = _FakeOS()
ok, info, src_name = gate(datetime(2026,11,26,1,0,tzinfo=KST))
ns["os"] = os
fb = (src_name == "legacy" and ok is True and "error" in info)
print(("PASS" if fb else "FAIL"), "fallback", ok, info.get("kind"), src_name)
res.append({"case": "fallback", "pass": fb, "got": [ok, info.get("kind"), src_name]})
print("TOTAL", sum(1 for r in res if r["pass"]), "/", len(res))
Path("research/.p85_track_b/gate_unit_test.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
sys.exit(0 if all(r["pass"] for r in res) else 1)
