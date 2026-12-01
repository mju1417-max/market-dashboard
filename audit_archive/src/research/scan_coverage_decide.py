#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/scan_coverage_decide.py — 스캔 커버리지 감지 결과를 '예약 check 의 개폐'로 바꾼다.

`research/scan_coverage.py --no-write --json` 의 출력(JSON)을 읽어
  · 새 이상(scan_drop / carryover_repeat / round_yield_low)이 있으면        → exit 0 (조건 성립, 실행 열림)
  · 새 이상이 없거나 이미 본 이상이면                                        → exit 1 (quiet, AI 호출 0)
  · 입력을 읽지 못하면                                                      → exit 2 (관측 실패)
로 답한다. 같은 이상을 매일 다시 열지 않도록 `--state` 안에 서명(sig)과 마지막 통지일을 남긴다.

상태 파일: <state>/alert_state.json
  {"seen": {sig: "YYYY-MM-DD"}, "last_fire": "YYYY-MM-DD", "repeat_days": 3}
같은 서명이 계속 열려 있으면 repeat_days(기본 3)일 간격으로만 다시 연다.

사용
  python3 research/scan_coverage.py --no-write --json | python3 research/scan_coverage_decide.py --state <state>
  python3 research/scan_coverage_decide.py --input doc.json --state /tmp/st   # 지난 데이터로 분기 검증
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
REPEAT_DAYS = 3


def load(p: Path, default):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p: Path, d):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--input", default=None, help="scan_coverage JSON 파일(없으면 stdin)")
    ap.add_argument("--repeat-days", type=int, default=REPEAT_DAYS)
    a = ap.parse_args(argv)
    raw = Path(a.input).read_text(encoding="utf-8") if a.input else sys.stdin.read()
    try:
        doc = json.loads(raw)
    except ValueError as exc:
        print("scan_coverage: JSON 파싱 실패 %s" % exc, file=sys.stderr)
        return 2
    if not isinstance(doc, dict) or "markets" not in doc:
        print("scan_coverage: 예상 스키마 아님(markets 없음)", file=sys.stderr)
        return 2
    today = doc.get("date") or datetime.now(KST).strftime("%Y-%m-%d")
    alerts = doc.get("alerts") or []
    state_path = Path(a.state) / "alert_state.json"
    st = load(state_path, {}) or {}
    seen = st.get("seen") or {}
    fresh = []
    for al in alerts:
        sig = al.get("sig") or "?"
        last = seen.get(sig)
        if not last:
            fresh.append(al)
            continue
        try:
            gap = (datetime.strptime(today, "%Y-%m-%d") - datetime.strptime(last[:10], "%Y-%m-%d")).days
        except ValueError:
            gap = 999
        if gap >= a.repeat_days:
            al = dict(al, repeat=True, last_seen=last)
            fresh.append(al)
    stores = doc.get("markets") or {}
    kr = stores.get("KR") or {}
    lines = ["scan_coverage %s cut=%s verdict=%s" % (today, doc.get("cut"),
                                                    (doc.get("recovery") or {}).get("verdict") or "n/a")]
    for k in ("UP", "KR", "US"):
        m = stores.get(k) or {}
        if m.get("ok"):
            lines.append("%s target=%s completed=%s(%s%%) unprocessed=%s state=%s" % (
                k, m.get("target"), m.get("completed"), m.get("coverage_pct"),
                m.get("unprocessed"), m.get("session_state")))
    for al in fresh:
        lines.append("NEW %s %s %s :: %s" % (al.get("market"), al.get("kind"), al.get("sig"),
                                            (al.get("cause") or "")[:200]))
    if not fresh:
        # 커버리지가 회복 기준(90%)을 넘었으면 열린 이상을 닫는 것도 이 회차의 일이다(안내만).
        for k in ("UP", "KR", "US"):
            m = stores.get(k) or {}
            if m.get("ok") and (m.get("coverage_pct") or 0) >= 90:
                st.setdefault("recovered", {})[k] = today
        save(state_path, {**st, "seen": seen, "last_checked": today,
                          "last_verdict": {k: (stores.get(k) or {}).get("coverage_pct")
                                           for k in ("UP", "KR", "US")}})
        return 1
    for al in fresh:
        seen[al.get("sig")] = today
    save(state_path, {**st, "seen": seen, "last_checked": today, "last_fire": today,
                      "repeat_days": a.repeat_days,
                      "last_fired_kinds": [f"{x.get('market')}:{x.get('kind')}" for x in fresh]})
    print("\n".join(lines))
    print("등록: cd <WORKSPACE> && python3 research/scan_coverage.py --cut 15:45   (대기열·knowledge.db 기록)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
