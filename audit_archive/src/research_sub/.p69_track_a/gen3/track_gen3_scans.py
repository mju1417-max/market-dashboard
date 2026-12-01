#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p69_track_a/gen3/track_gen3_scans.py — GEN3 적용 후 12회 이상 스캔률 추적.

하는 일
  · 매 관측마다 `forward_trades_gen3.json` 의 (run_count, last_run_at, universe, scanned,
    truncated, day_seed.ok/reason) 를 자기 로그(`scan_track.jsonl`)에 한 줄씩 남긴다(중복 run_count 무시).
  · 마지막 N(=12)관측에 대해 90% 기준 스캔률을 판정하고 3분류한다:
        seed_fail  : day_seed.ok=false (탐지 생략)          → 결함
        partial    : 0 < scanned/universe < 0.9             → 결함
        no_signal  : 스캔률 >= 0.9 인데 신규 신호 0         → **정상**(시장이 조용함)
        ok_signal  : 스캔률 >= 0.9 이고 신규 신호 있음
  · 즉시 중지 트리거 5종을 계산한다(아래 ROLLBACK_TRIGGERS).
  · 종료코드: 0=정상, 2=결함(중지 검토), 3=관측 부족(<12).

사용: python3 research/.p69_track_a/gen3/track_gen3_scans.py [--watch N] [--json PATH]
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
STATE = next((WS / "scheduled-actions").glob("*업비트-전진검증*")) / "state" / "forward_trades_gen3.json"
LOG = Path(__file__).resolve().parent / "scan_track.jsonl"
SCAN_MIN = 0.90
ROLLBACK_TRIGGERS = [
    "day_seed.ok=false 연속 2회",
    "실제 스캔/전체 < 0.5 연속 3회",
    "scan_ms > 5000 연속 3회",
    "같은 입력에서 신호·체결·청산 1건이라도 불일치",
    "rc=124(timeout) 또는 예외 1회",
]


def read_state():
    d = json.loads(STATE.read_text(encoding="utf-8"))
    ls = d.get("last_scan") or {}
    seed = ls.get("day_seed") or {}
    return dict(run_count=d.get("run_count"), at=d.get("last_run_at"),
                universe=ls.get("universe") or 0, scanned=ls.get("scanned") or 0,
                truncated=bool(ls.get("truncated")), scan_ms=ls.get("scan_ms"),
                seed_ok=bool(seed.get("ok")), seed_reason=seed.get("reason"),
                new_signals=ls.get("new_signals"), scanned_ratio=(
                    (ls.get("scanned") or 0) / ls.get("universe") if ls.get("universe") else 0.0))


def append(row):
    seen = set()
    if LOG.exists():
        for line in LOG.read_text(encoding="utf-8").splitlines():
            try:
                seen.add(json.loads(line).get("run_count"))
            except Exception:
                pass
    if row.get("run_count") in seen:
        return False
    with LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return True


def classify(r):
    if not r.get("seed_ok"):
        return "seed_fail"
    ratio = r.get("scanned_ratio") or 0.0
    if ratio < SCAN_MIN:
        return "partial"
    return "ok_signal" if (r.get("new_signals") or 0) > 0 else "no_signal"


def summary(n=12):
    rows = []
    if LOG.exists():
        for line in LOG.read_text(encoding="utf-8").splitlines():
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    rows = rows[-n:]
    for r in rows:
        r["class"] = classify(r)
    cnt = {}
    for r in rows:
        cnt[r["class"]] = cnt.get(r["class"], 0) + 1
    scanned = [r for r in rows if r.get("seed_ok")]
    ratio_avg = sum(r.get("scanned_ratio") or 0 for r in scanned) / len(scanned) if scanned else 0.0
    # 즉시 중지 트리거 계산
    def streak(key, pred):
        best = cur = 0
        for r in rows:
            cur = cur + 1 if pred(r) else 0
            best = max(best, cur)
        return best
    trig = dict(
        seed_fail_streak=streak("seed", lambda r: not r.get("seed_ok")),
        partial_lt05_streak=streak("p", lambda r: r.get("seed_ok") and (r.get("scanned_ratio") or 0) < 0.5),
        scan_ms_gt5000_streak=streak("s", lambda r: (r.get("scan_ms") or 0) > 5000),
    )
    fire = []
    if trig["seed_fail_streak"] >= 2:
        fire.append("day_seed.ok=false 연속 %d회 → 적용 중지" % trig["seed_fail_streak"])
    if trig["partial_lt05_streak"] >= 3:
        fire.append("스캔률<0.5 연속 %d회 → 적용 중지" % trig["partial_lt05_streak"])
    if trig["scan_ms_gt5000_streak"] >= 3:
        fire.append("scan_ms>5000 연속 %d회 → 적용 중지" % trig["scan_ms_gt5000_streak"])
    if len(rows) < n:
        fire.append("관측 부족 %d/%d — 아직 판정 유보" % (len(rows), n))
    defect = cnt.get("seed_fail", 0) + cnt.get("partial", 0)
    return dict(observations=len(rows), want=n, classes=cnt, scanned_ratio_avg=round(ratio_avg, 4),
                scan_rate_ge_90=(ratio_avg >= SCAN_MIN), defect_runs=defect,
                verdict=("DEFECT" if defect else ("PENDING" if len(rows) < n else "PASS")),
                triggers=trig, rollback_fire=fire, rollback_trigger_rules=ROLLBACK_TRIGGERS,
                rows=rows)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--watch", type=int, default=12)
    ap.add_argument("--json", default=str(Path(__file__).resolve().parent / "scan_track_summary.json"))
    args = ap.parse_args()
    row = read_state()
    row["observed_at"] = datetime.now(KST).isoformat(timespec="seconds")
    append(row)
    out = summary(args.watch)
    Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("run_count=%s seed_ok=%s universe=%s scanned=%s (%.1f%%) class=%s"
          % (row.get("run_count"), row.get("seed_ok"), row.get("universe"), row.get("scanned"),
             100 * (row.get("scanned_ratio") or 0), classify(row)))
    print("verdict=%s observations=%d/%d ratio_avg=%.3f defect=%d"
          % (out["verdict"], out["observations"], out["want"], out["scanned_ratio_avg"], out["defect_runs"]))
    for f in out["rollback_fire"]:
        print("!", f)
    return 2 if out["verdict"] == "DEFECT" else (3 if out["verdict"] == "PENDING" else 0)


if __name__ == "__main__":
    sys.exit(main())
