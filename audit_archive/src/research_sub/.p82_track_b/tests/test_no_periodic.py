#!/usr/bin/env python3
"""#15737 — 30분 정기 텔레그램 보고 중단 시험(모의, 실발송 0).

T1 정기(신호·이벤트 없음) → 발송하지 않는다(코드 1, '정기 보고 생략')
T2 급등 속보(new_surges >= surge_burst) → 종전처럼 만든다
T3 체결·청산 이벤트가 있으면 → 만든다
T4 일일결산(daily_due)은 이 변경과 무관하게 유지된다
T5 --periodic(수동) 이면 종전 동작(정기 보고 생성)
"""
import importlib.util
import json
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
TG = WS / "research" / "telegram_reporter.py"
checks = []


def ck(n, ok, d=""):
    checks.append({"name": n, "ok": bool(ok), "detail": str(d)})


def load():
    spec = importlib.util.spec_from_file_location("tg_p82b", TG)
    m = importlib.util.module_from_spec(spec)
    sys.modules["tg_p82b"] = m
    spec.loader.exec_module(m)
    m.CONFIG_PATH = Path("/nonexistent.json")
    return m


class Args:
    def __init__(self, **kw):
        self.state_dir = kw["state_dir"]
        self.pending_path = None
        self.dry_run = True
        self.delete_on_success = False
        self.force = False
        self.no_gate = True          # 게이트를 우회해 '정기/속보' 분기 자체를 시험
        self.daily_direct = kw.get("daily_direct", False)
        self.periodic = kw.get("periodic", False)


def run(m, args, tg, report):
    st = Path(args.state_dir)
    st.mkdir(parents=True, exist_ok=True)
    (st / "pending_report.json").write_text(json.dumps(report, ensure_ascii=False), encoding="utf-8")
    args.pending_path = str(st / "pending_report.json")
    return m.run_market("upbit", args, tg)


def main():
    m = load()
    tg = m.Telegram()
    tmp = tempfile.mkdtemp()
    base = {"timestamp": "2026-11-24 07:50 KST", "new_surges_since_last_report": 0,
            "total_surge_samples": 1700, "stats": {"wins": 1, "losses": 1, "total_pnl_krw": 0},
            "open_positions": [], "closed_now": []}
    code, note = run(m, Args(state_dir=tmp + "/a"), tg, dict(base))
    ck("T1a 정기 보고 생략", code == 1 and "생략" in note, (code, note))
    code, note = run(m, Args(state_dir=tmp + "/b"), tg, dict(base, new_surges_since_last_report=6))
    ck("T2a 급등 속보는 유지(만들어진다)", code == 0 and note == "dry-run", (code, note))
    code, note = run(m, Args(state_dir=tmp + "/c"), tg, dict(base, new_surges_since_last_report=99))
    ck("T2b 큰 급등도 유지", code == 0 and note == "dry-run", (code, note))
    code, note = run(m, Args(state_dir=tmp + "/c2"), tg, dict(base, new_surges_since_last_report=6))
    ck("T2c 속보 문턱(6건)이면 유지", code == 0 and note == "dry-run", (code, note))
    code, note = run(m, Args(state_dir=tmp + "/c3"), tg, dict(base, new_surges_since_last_report=4))
    ck("T2d 속보 문턱 미만(4건)은 생략(문턱 정확성)", code == 1 and "생략" in note, (code, note))
    # T3: 체결·청산 이벤트가 있으면 정기 중단과 무관하게 만들어진다(new_events 를 대체)
    _orig = m.new_events
    m.new_events = lambda tracks, snap: [{"id": "UPBIT_GEN3-00700", "track": "UPBIT_GEN3",
                                          "kind": "close", "symbol": "KRW-A",
                                          "pnl_pct": 1.2, "exit_ts": "2026-11-24T07:49:00"}]
    code, note = run(m, Args(state_dir=tmp + "/t3"), tg, dict(base))
    m.new_events = _orig
    ck("T3a 체결·청산 이벤트는 유지", code == 0 and note == "dry-run", (code, note))
    code, note = run(m, Args(state_dir=tmp + "/d", periodic=True), tg, dict(base))
    ck("T5a --periodic 이면 종전 동작", code == 0 and note == "dry-run", (code, note))
    # T4: daily_due 는 게이트(daily_direct) 경로 — no_gate 를 끄고 시험
    a = Args(state_dir=tmp + "/e", daily_direct=True)
    a.no_gate = False
    st = Path(a.state_dir); st.mkdir(parents=True, exist_ok=True)
    rep = dict(base, daily_due=True)
    (st / "pending_report.json").write_text(json.dumps(rep, ensure_ascii=False), encoding="utf-8")
    a.pending_path = str(st / "pending_report.json")
    code, note = m.run_market("upbit", a, tg)
    ck("T4a 일일결산은 유지(정기 중단과 무관)", note in ("dry-run", "오늘 일일결산 이미 직송"), (code, note))
    ok = all(c["ok"] for c in checks)
    print(json.dumps({"suite": "p82_no_periodic", "checks": checks,
                      "passed": sum(c["ok"] for c in checks), "total": len(checks),
                      "all_pass": ok, "real_sends": 0}, ensure_ascii=False, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
