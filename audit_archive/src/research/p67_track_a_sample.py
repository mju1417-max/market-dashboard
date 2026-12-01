#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_a_sample.py — GEN3 라이브 상태 1행 샘플(읽기 전용).

읽는 것: `📊-업비트-전진검증-채점/state/forward_trades_gen3.json` 의 last_scan.
쓰는 것: `research/.p67_track_a/live_samples.jsonl` (한 줄 append).

왜: last_scan 은 마지막 1회만 남는다. 시간 간격을 두고 샘플링해야
    '간헐적 정상'의 실제 비율을 말할 수 있다.
"""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
SF = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
OUT = WS / "research" / ".p67_track_a" / "live_samples.jsonl"


def main() -> int:
    d = json.loads(SF.read_text(encoding="utf-8"))
    ls = d.get("last_scan") or {}
    ds = ls.get("day_seed") or {}
    row = {
        "sampled_at": datetime.now(KST).isoformat(timespec="seconds"),
        "last_run_at": d.get("last_run_at"),
        "run_count": d.get("run_count"),
        "seed_ok": ds.get("ok"),
        "seed_symbols": ds.get("symbols"),
        "universe": ls.get("universe"),
        "scanned": ls.get("scanned"),
        "new_signals": ls.get("new_signals"),
        "signal_ms": ls.get("signal_ms"),
        "cache_until": (d.get("day_seed") or {}).get("until"),
        "state_mtime": datetime.fromtimestamp(SF.stat().st_mtime, KST).isoformat(timespec="seconds"),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(json.dumps(row, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
