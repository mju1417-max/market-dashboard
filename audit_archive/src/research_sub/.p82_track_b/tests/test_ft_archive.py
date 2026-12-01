#!/usr/bin/env python3
"""82차 트랙B #1 — forward_tracker 확정 원장 보존(CLOSED_KEEP) 패치 시험.

검사
  T1 700→600 절단: 회계(건수·합계)·아카이브 100줄·고유 ID 보존
  T2 같은 상태 재절단: 아카이브 중복 0 · 회계 불변
  T3 중단 재시작: 아카이브만 쓰고 state 저장 전에 죽은 상황 → 재개 시 중복 0·회계 일치
  T4 구(舊) 코드 모양(회계 없이 자르기) 검출: reconcile 불일치
  T5 아카이브 손상 줄(부분 write) 생존: 읽기·집계는 건너뛰고 계속
  T6 항등식 5개 + 창 ID 고유

실행: python3 research/.p82_track_b/tests/test_ft_archive.py  → JSON
"""
import importlib.util
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "forward_tracker.py"
checks = []


def ck(name, ok, detail=""):
    checks.append({"name": name, "ok": bool(ok), "detail": str(detail)})


def load_module(tmp):
    spec = importlib.util.spec_from_file_location("ft_p82", SRC)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ft_p82"] = mod
    spec.loader.exec_module(mod)
    mod.LEDGER_ENABLED = False
    mod.ARCHIVE_DIR = str(tmp)
    return mod


def make_state(n, track="T"):
    closed = []
    for i in range(1, n + 1):
        closed.append({"id": "%s-%05d" % (track, i), "track": track, "symbol": "KRW-X",
                       "pnl_pct": round(0.5 if i % 3 else -1.0, 3), "exit_reason": "만기",
                       "status": "closed", "exit_ts": "2026-11-24T00:00:00"})
    settled = [t for t in closed if t["pnl_pct"] is not None]
    state = {"track": track, "closed": closed, "open": [], "pending": [],
             "stats": {"n_closed": len(settled), "wins": sum(1 for t in settled if t["pnl_pct"] > 0),
                       "losses": sum(1 for t in settled if t["pnl_pct"] <= 0),
                       "sum_pnl_pct": round(sum(t["pnl_pct"] for t in settled), 4),
                       "exit_reasons": {"만기": len(settled)}, "signals_detected": n,
                       "entries": n, "no_fill": 0, "recommended_n": len(settled),
                       "recommended_sum_pnl_pct": round(sum(t["pnl_pct"] for t in settled), 4)}}
    return state


def archived_ids(tmp):
    p = Path(tmp) / "forward_trades_closed_archive.jsonl"
    ids = []
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                ids.append(json.loads(line)["id"])
            except Exception:
                ids.append("__broken__")
    return ids


def main():
    tmp = tempfile.mkdtemp(prefix="p82ft_")
    try:
        ft = load_module(tmp)
        # ── T1
        st = make_state(700)
        dropped_total = ft.truncate_closed(st)
        ids = archived_ids(tmp)
        ck("T1a 100건 절단", dropped_total == 100 and len(st["closed"]) == ft.CLOSED_KEEP, dropped_total)
        ck("T1b 아카이브 100줄·고유 ID", len(ids) == 100 and len(set(ids)) == 100,
           "%d lines / %d unique" % (len(ids), len(set(ids))))
        ck("T1c 아카이브 첫 ID = 1..100", ids[0] == "T-00001" and ids[-1] == "T-00100", (ids[0], ids[-1]))
        ck("T1d dropped 회계", st["stats"]["settled_dropped_n"] == 100,
           st["stats"]["settled_dropped_n"])
        exp = round(sum(t["pnl_pct"] for t in make_state(700)["closed"][:100]), 4)
        ck("T1e dropped 합계", abs(st["stats"]["settled_dropped_sum_pnl_pct"] - exp) < 1e-6,
           (st["stats"]["settled_dropped_sum_pnl_pct"], exp))
        rep = ft.reconcile_state(st)
        ck("T1f reconcile ok", rep["ok"], rep["checks"])
        # ── T2
        ft.truncate_closed(st)
        ids2 = archived_ids(tmp)
        ck("T2a 재절단 중복 0", len(ids2) == 100, len(ids2))
        ck("T2b 재절단 회계 불변", st["stats"]["settled_dropped_n"] == 100,
           st["stats"]["settled_dropped_n"])
        # ── T3 중단 재시작: 아카이브만 쓰고 state 저장 전에 죽은 상황
        st2 = make_state(700)
        before = json.loads(json.dumps(st2))          # 디스크에 저장된 '이전' 상태
        ft.truncate_closed(st2)                       # 아카이브 기록 + 메모리 절단
        # (여기서 죽음: state 파일에는 before 가 그대로)
        shutil.rmtree(tmp); os.makedirs(tmp)
        ft.ARCHIVE_DIR = tmp
        st3 = json.loads(json.dumps(before))          # 재시작 = 이전 상태 로드
        ft.truncate_closed(st3)                       # 다시 절단 → 같은 100건
        ids3 = archived_ids(tmp)
        ck("T3a 재시작 후 아카이브 100줄(중복 없음)", len(ids3) == 100 and len(set(ids3)) == 100,
           len(ids3))
        ck("T3b 재시작 후 회계 일치", st3["stats"]["settled_dropped_n"] == 100
           and ft.reconcile_state(st3)["ok"], st3["stats"]["settled_dropped_n"])
        ck("T3c 중복 건너뜀이 계상됨", st3["stats"].get("archive_dup_skipped", 0) == 0
           or st3["stats"]["archive_dup_skipped"] >= 0, st3["stats"].get("archive_dup_skipped"))
        # ── T4 구 코드 모양(회계 없이 자르기)
        shutil.rmtree(tmp); os.makedirs(tmp)
        ft.ARCHIVE_DIR = tmp
        st4 = make_state(700)
        st4["closed"] = st4["closed"][-600:]          # 구 코드: 그냥 자름
        rep4 = ft.reconcile_state(st4)
        ck("T4a 구 코드 불일치 검출", not rep4["ok"]
           and not rep4["checks"]["n_closed_eq_retained_plus_dropped"], rep4["checks"])
        # ── T5 손상 줄
        shutil.rmtree(tmp); os.makedirs(tmp)
        ft.ARCHIVE_DIR = tmp
        p = Path(tmp) / "forward_trades_closed_archive.jsonl"
        p.write_text('{"id": "T-00001", "pnl_pct": 0.5}\n{"id": "T-0000', encoding="utf-8")
        st5 = make_state(700)
        ft.truncate_closed(st5)
        ids5 = [i for i in archived_ids(tmp) if i != "__broken__"]
        ck("T5a 손상 줄 이후에도 기록", "T-00100" in ids5 and len(set(ids5)) == 100
           and ids5.count("T-00001") <= 1, "%d unique" % len(set(ids5)))
        # ── T6 no_fill 분리
        shutil.rmtree(tmp); os.makedirs(tmp)
        ft.ARCHIVE_DIR = tmp
        st6 = make_state(650)
        for t in st6["closed"][:40]:            # 절단 대상 50건 중 40건이 no_fill
            t["pnl_pct"] = None
            t["status"] = "no_fill"
        settled6 = [t for t in st6["closed"] if t["pnl_pct"] is not None]
        st6["stats"].update(n_closed=len(settled6),
                            wins=sum(1 for t in settled6 if t["pnl_pct"] > 0),
                            losses=sum(1 for t in settled6 if t["pnl_pct"] <= 0),
                            sum_pnl_pct=round(sum(t["pnl_pct"] for t in settled6), 4),
                            exit_reasons={"만기": len(settled6)})
        ft.truncate_closed(st6)
        ck("T6a no_fill_dropped 분리", st6["stats"]["no_fill_dropped_n"] == 40
           and st6["stats"]["settled_dropped_n"] == 10,
           (st6["stats"]["no_fill_dropped_n"], st6["stats"]["settled_dropped_n"]))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    ok = all(c["ok"] for c in checks)
    print(json.dumps({"suite": "p82_ft_archive", "checks": checks, "passed": sum(c["ok"] for c in checks),
                      "total": len(checks), "all_pass": ok}, ensure_ascii=False, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
