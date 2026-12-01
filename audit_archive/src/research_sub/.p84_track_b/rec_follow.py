#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p84_track_b/rec_follow.py — GEN3 원장 갱신을 감시해 **신규 신호가 들어온 즉시** 평가 회차를 돌린다.

목적: '실제 신규 입력에 연결'의 증거. 원장 mtime 이 바뀌는 순간 `rec_market_link.py --cycle` 을 실행해,
      신호 확정 → 원장 기록까지의 지연(초)과 data_provenance 를 남긴다(≤300초면 prospective_shadow).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
SRC = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
DB = WS / "research" / ".p84_track_b" / "rec_live.db"
OUT = WS / "research" / ".p84_track_b" / "rec_follow_log.json"


def mtime():
    try:
        return SRC.stat().st_mtime
    except FileNotFoundError:
        return None


def main():
    minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 6.0
    want = int(sys.argv[2]) if len(sys.argv) > 2 else 2
    deadline = time.time() + minutes * 60
    base = mtime()
    print("watch start", time.strftime("%H:%M:%S"), "mtime", base, flush=True)
    runs = []
    while time.time() < deadline and len(runs) < want:
        time.sleep(15)
        cur = mtime()
        if cur and base and cur != base:
            t0 = time.time()
            p = subprocess.run([sys.executable, str(WS / "research" / "rec_market_link.py"),
                                "--cycle", "--db", str(DB)],
                               cwd=str(WS), capture_output=True, text=True, timeout=240)
            rec = {"at": time.strftime("%H:%M:%S"), "source_mtime": cur, "rc": p.returncode,
                   "cycle_seconds": round(time.time() - t0, 1),
                   "stdout_tail": p.stdout.strip().splitlines()[-6:] if p.stdout else [],
                   "cycle_json": None}
            try:
                files = sorted((WS / "research" / ".p84_track_b").glob("rec_cycle_*.json"),
                               key=lambda f: f.stat().st_mtime)
                rec["cycle_json"] = str(files[-1].relative_to(WS)) if files else None
                doc = json.loads(files[-1].read_text(encoding="utf-8"))
                rec["statuses"] = doc.get("statuses")
                rec["up_detail"] = (doc.get("markets") or {}).get("UP/UP_GEN3", {}).get("detail")
                rec["up_records"] = (doc.get("markets") or {}).get("UP/UP_GEN3", {}).get("records", [])[:6]
            except Exception as exc:
                rec["err"] = repr(exc)
            runs.append(rec)
            print(json.dumps(rec, ensure_ascii=False), flush=True)
            base = cur
    doc = {"started": base, "runs": runs, "checked_at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", OUT, "runs", len(runs))


if __name__ == "__main__":
    main()
