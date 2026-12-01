#!/usr/bin/env python3
"""P110 과업2 검증 — 마이크로/HF 블록의 경계(파일 없음·깨진 JSON·이상값)에서 보고가 깨지지 않는지.

실제 액션 state 파일은 건드리지 않는다(임시 디렉터리에 가짜 파일을 만들어 모듈 상수만 패치).
"""
import json
import importlib.util
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
spec = importlib.util.spec_from_file_location("drg", "<WORKSPACE>/research/daily_report_generator.py")
drg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drg)

now = datetime(2026, 11, 29, 7, 30, tzinfo=KST)
ctx = {"now_dt": now, "lo_ep": int((now - timedelta(hours=24)).timestamp()),
       "hi_ep": int(now.timestamp())}
fails = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + ((" — " + detail) if detail else ""))
    if not cond:
        fails.append(name)


tmp = Path(tempfile.mkdtemp())

# ── 1) HF 상태 파일 없음 → 줄을 넣지 않는다
drg.HF_STATS = tmp / "nope" / "upbit_ob_hf_stats.json"
r = drg.upbit_hf_block(ctx)
check("HF 파일 없음: lines 비어 있음", r["lines"] == [], str(r["lines"]))
check("HF 파일 없음: status=missing", r["data"]["status"] == "missing")

# ── 2) 깨진 JSON → 한 줄 '미확인', 예외 없음
bad = tmp / "bad.json"
bad.write_text("{not json", encoding="utf-8")
drg.HF_STATS = bad
r = drg.upbit_hf_block(ctx)
check("HF 깨진 JSON: 1줄", len(r["lines"]) == 1, str(r["lines"])[:120])
check("HF 깨진 JSON: unreadable", r["data"]["status"] == "unreadable")

# ── 3) 정상 파일(문자열·null 섞임) → 숫자 변환 실패 없이 1줄
good = tmp / "good.json"
good.write_text(json.dumps({
    "generated_at": now.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
    "snaps_24h": 55, "coverage_24h_pct": 4.77, "recent_snap_gap_max_s": 340,
    "spacing_s": 15, "snapshots_per_run": 4, "rows_total": 16610, "snaps_total": 55,
    "db_bytes": 1163264, "universe": 302, "fail_streak": 0,
    "last_run": {"snaps_ok": 4, "snaps_planned": 4, "errors": []},
}, ensure_ascii=False), encoding="utf-8")
drg.HF_STATS = good
r = drg.upbit_hf_block(ctx)
check("HF 정상: 1줄", len(r["lines"]) == 1, str(r["lines"])[:160])
check("HF 정상: 분모 1,152", r["data"]["snaps_24h_target"] == 1152, str(r["data"]["snaps_24h_target"]))
check("HF 정상: 정상 판정", r["data"]["status"] == "정상", r["data"]["status"])

# ── 3b) 문자열/null 이상값 → 예외 없이 1줄
weird = tmp / "weird.json"
weird.write_text(json.dumps({"generated_at": None, "snaps_24h": "many", "coverage_24h_pct": None,
                             "recent_snap_gap_max_s": None, "spacing_s": None,
                             "snapshots_per_run": None, "fail_streak": "x", "last_run": {}},
                            ensure_ascii=False), encoding="utf-8")
drg.HF_STATS = weird
r = drg.upbit_hf_block(ctx)
check("HF 이상값: 예외 없이 1줄", len(r["lines"]) == 1, str(r["lines"])[:160])
check("HF 이상값: 미확인", r["data"]["status"] == "미확인", r["data"]["status"])

# ── 4) 마이크로: 요약·DB 모두 없음 → 미확인 한 줄(0으로 계상하지 않음)
drg.MICRO_STATS = tmp / "no_stats.json"
drg.MICRO_DB = tmp / "no.db"
r = drg.upbit_micro_block(ctx)
check("마이크로 둘 다 없음: 1줄", len(r["lines"]) == 1, str(r["lines"])[:120])
check("마이크로 둘 다 없음: status=missing", r["data"].get("status") == "missing", str(r["data"]))

# ── 5) 마이크로: 실 DB + 창 안 버킷 → 누적과 24시간이 분리 표기
drg.MICRO_STATS = drg.MICRO_STATS  # 그대로
real_db = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db")
if real_db.exists():
    drg.MICRO_DB = real_db
    r = drg.upbit_micro_block(ctx)
    line = r["lines"][0]
    check("마이크로 실 DB: 누적·24시간 분리", ("누적(전 기간) 버킷" in line and "보고 창 24시간" in line), line[:200])
    check("마이크로 실 DB: coverage 키 존재",
          r["data"].get("coverage_24h_pct") is not None and r["data"].get("target_24h") == 288,
          str({k: r["data"].get(k) for k in ("buckets", "buckets_24h", "target_24h", "coverage_24h_pct")}))
else:
    print("SKIP 마이크로 실 DB (파일 없음)")

print()
print("실패 %d건: %s" % (len(fails), fails))
sys.exit(1 if fails else 0)
