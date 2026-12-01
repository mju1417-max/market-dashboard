#!/usr/bin/env python3
"""장부 초기화 방지 가드 단위 테스트 (2026-11-30 18:17:54 사고 대응).

실행: python3 research/test_ledger_guard.py
각 항목 PASS/FAIL 을 출력하고, 하나라도 실패하면 exit 1.
"""
import json
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import forward_tracker as ft  # noqa: E402

TRACK = "UPBIT_GEN3"
RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS  " if cond else "FAIL  ") + name + (("  — " + detail) if detail and not cond else ""))


def mkstate(n_closed=100, started="2026-11-18T17:29:11", wins=None, pend=0.0):
    st = ft.empty_state(TRACK, started)
    st["stats"].update({"n_closed": n_closed, "wins": wins if wins is not None else n_closed,
                        "losses": 0, "sum_pnl_pct": pend, "signals_detected": n_closed + 5,
                        "entries": n_closed, "exit_reasons": {"120분 만기": n_closed}})
    st["closed"] = [{"id": "UPBIT_GEN3-%05d" % (i + 1), "pnl_pct": 0.0, "status": "closed"}
                    for i in range(min(n_closed, 600))]
    st["trade_seq"] = n_closed + 5
    return st


def write(path, state):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")


def main():
    tmp = Path(tempfile.mkdtemp(prefix="ledgerguard_"))
    ft.ARCHIVE_DIR = str(tmp)
    path = tmp / "forward_trades_gen3.json"

    # 1) 정상 증가(100 → 105): 통과하고 파일이 갱신되며 .lastgood 이 이전 본을 보존
    write(path, mkstate(100))
    new = mkstate(105)
    ok, verdict = ft.guarded_save(path, new)
    disk = json.loads(path.read_text(encoding="utf-8"))
    lg = Path(str(ft.lastgood_path(path)))
    check("정상 증가(100→105) 통과", ok and verdict == "ok", verdict)
    check("정상 증가 후 디스크에 105 반영", disk["stats"]["n_closed"] == 105)
    check(".lastgood 에 직전 정상본(100) 보존",
          lg.exists() and json.loads(lg.read_text(encoding="utf-8"))["stats"]["n_closed"] == 100)

    # 2) 0건 덮어쓰기 차단 — 디스크는 그대로, 가드백업·로그 남김
    before = path.read_text(encoding="utf-8")
    zero = ft.empty_state(TRACK, "2026-12-01T07:00:00")
    ok, verdict = ft.guarded_save(path, zero)
    after = path.read_text(encoding="utf-8")
    backups = list(tmp.glob("forward_trades_gen3.guard-backup-*.json"))
    glog = [json.loads(x) for x in (tmp / "ledger_guard.jsonl").read_text(encoding="utf-8").splitlines()]
    check("0건 덮어쓰기 차단", (not ok) and verdict.startswith("closed_zeroed"), verdict)
    check("차단 후 디스크 장부 불변", before == after)
    check("차단 시 가드백업 생성", len(backups) == 1, str(backups))
    check("차단 기록이 ledger_guard.jsonl 에 남음",
          any(r.get("event") == "save_blocked" for r in glog))

    # 3) 급감(2,402 → 1,200) 차단
    write(path, mkstate(2402))
    ok, verdict = ft.guarded_save(path, mkstate(1200))
    check("청산 급감(2402→1200) 차단", (not ok) and verdict.startswith("closed_shrank"), verdict)

    # 4) forward_started_at 리셋 차단(건수 유지)
    prev = mkstate(2402, started="2026-11-18T17:29:11")
    write(path, prev)
    bad = mkstate(2402, started="2026-12-01T07:00:00")
    ok, verdict = ft.guarded_save(path, bad)
    check("forward_started_at 리셋 차단", (not ok) and verdict.startswith("forward_started_at_reset"),
          verdict)

    # 5) --reset(allow_reset) 이면 의도적 초기화는 통과
    ok, verdict = ft.guarded_save(path, ft.empty_state(TRACK, "2026-12-01T07:00:00"), allow_reset=True)
    disk = json.loads(path.read_text(encoding="utf-8"))
    check("--reset 이면 0건 저장 통과", ok and verdict == "reset_requested" and disk["stats"]["n_closed"] == 0,
          verdict)

    # 6) 파일이 사라져도 .lastgood 으로 자동 복구(빈 장부로 새로 시작하지 않는다)
    write(path, mkstate(2464, started="2026-11-18T17:29:11"))
    ft.guarded_save(path, mkstate(2464, started="2026-11-18T17:29:11"))   # .lastgood = 2464
    path.unlink()                                                          # 18:17:54 재현
    state, recovered = ft.load_state(path, TRACK, "2026-12-01T07:00:00")
    check("파일 미보임 → .lastgood 자동 복구", state["stats"]["n_closed"] == 2464 and recovered is True,
          "n_closed=%s recovered=%s" % (state["stats"]["n_closed"], recovered))
    check("복구 시 forward_started_at 유지", state["forward_started_at"] == "2026-11-18T17:29:11")
    ok, verdict = ft.guarded_save(path, state)
    check("자동 복구본 저장 통과", ok, verdict)

    # 7) 파일도 .lastgood 도 없고 과거 흔적만 있으면 빈 장부 저장 차단
    tmp2 = Path(tempfile.mkdtemp(prefix="ledgerguard2_"))
    ft.ARCHIVE_DIR = str(tmp2)
    p2 = tmp2 / "forward_trades_gen3.json"
    (tmp2 / "forward_trades_gen3.json.bak_p122cost_20261130T133518").write_text("{}", encoding="utf-8")
    torn = ft.empty_state(TRACK, "2026-12-01T07:00:00")
    ok, verdict = ft.guarded_save(p2, torn)
    check("과거 흔적 있는데 빈 장부 저장 시도 → 차단",
          (not ok) and verdict == "fresh_start_over_existing_history", verdict)
    check("차단 시 디스크에 장부를 새로 만들지 않음", not p2.exists())

    # 8) 진짜 신규 트랙(흔적 없음)은 첫 저장 허용
    tmp3 = Path(tempfile.mkdtemp(prefix="ledgerguard3_"))
    ft.ARCHIVE_DIR = str(tmp3)
    p3 = tmp3 / "forward_trades_gen3.json"
    ok, verdict = ft.guarded_save(p3, ft.empty_state(TRACK, "2026-12-01T07:00:00"))
    check("신규 트랙 첫 저장 허용", ok and verdict == "no_previous_file", verdict)

    # 9) 파일이 깨져 있으면 덮어쓰지 않고 보존
    tmp4 = Path(tempfile.mkdtemp(prefix="ledgerguard4_"))
    ft.ARCHIVE_DIR = str(tmp4)
    p4 = tmp4 / "forward_trades_gen3.json"
    p4.write_text("{not json", encoding="utf-8")
    st, recovered = ft.load_state(p4, TRACK, "2026-12-01T07:00:00")
    corrupt = list(tmp4.glob("forward_trades_gen3.corrupt-*.json"))
    check("깨진 장부는 corrupt 로 보존", recovered is True and len(corrupt) == 1, str(corrupt))
    ok, verdict = ft.guarded_save(p4, ft.empty_state(TRACK, "2026-12-01T07:00:00"))
    check("깨진 장부 뒤 빈 저장 차단(corrupt 흔적)", (not ok) and verdict == "fresh_start_over_existing_history",
          verdict)

    # 10) 정상 거래가 이어지는 경우(청산 +1, 시작시각 동일) 통과
    write(path, mkstate(2464, started="2026-11-18T17:29:11"))
    ok, verdict = ft.guarded_save(path, mkstate(2465, started="2026-11-18T17:29:11"))
    check("정상 1건 증가 통과", ok and verdict == "ok", verdict)

    fails = [r for r in RESULTS if not r[1]]
    print("\n%d/%d PASS" % (len(RESULTS) - len(fails), len(RESULTS)))
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
