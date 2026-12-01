#!/usr/bin/env python3
"""#2 원장 단일화 패치 시험 — `ft_patched.py`(forward_tracker 패치 사본)의 절단·회계·대조만 검사.

운영 파일은 읽지도 쓰지도 않는다. 합성 state 로만 검증한다.
"""
import importlib.util
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("ft_patched", os.path.join(HERE, "ft_patched.py"))
FT = importlib.util.module_from_spec(spec)
spec.loader.exec_module(FT)

checks = []


def ok(name, cond, detail=""):
    checks.append((name, bool(cond), str(detail)))


def mk(i, pnl):
    rec = {"id": "UPBIT_GEN3-%05d" % i, "symbol": "KRW-X", "status": "closed",
           "exit_reason": "120분 만기"}
    if pnl is not None:
        rec["pnl_pct"] = pnl
    else:
        rec["status"] = "no_fill"
        rec.pop("exit_reason", None)
    return rec


def state_with(records):
    st = FT.empty_state("UPBIT_GEN3", "2026-11-18T17:29:11")
    st["closed"] = list(records)
    return st


def apply_truncation(state, keep=None):
    """실제 절단 지점과 같은 함수로 자른다(테스트에서 창 크기만 바꾼다)."""
    old = FT.CLOSED_KEEP
    if keep:
        FT.CLOSED_KEEP = keep
    try:
        return FT.truncate_closed(state)
    finally:
        FT.CLOSED_KEEP = old


def run():
    tmp = tempfile.mkdtemp(prefix="ftarch_")
    FT.ARCHIVE_DIR = tmp

    # T1 700건(확정 680 + no_fill 20) → 창 600 절단. 버려진 확정 80건이 회계·아카이브에 남는다.
    recs = [mk(i, (0.5 if i % 2 else -0.3)) for i in range(1, 681)]
    recs += [mk(i, None) for i in range(681, 701)]
    st = state_with(recs)
    for t in recs:
        if t.get("pnl_pct") is not None:
            st["stats"]["n_closed"] += 1
            st["stats"]["sum_pnl_pct"] = round(st["stats"]["sum_pnl_pct"] + t["pnl_pct"], 4)
            st["stats"]["wins" if t["pnl_pct"] > 0 else "losses"] += 1
            st["stats"]["exit_reasons"]["120분 만기"] = st["stats"]["exit_reasons"].get("120분 만기", 0) + 1
    dropped = apply_truncation(st)
    rep = FT.reconcile_state(st)
    ok("T1a 100건 절단", dropped == 100, dropped)
    ok("T1b 창 600 유지", len(st["closed"]) == 600, len(st["closed"]))
    ok("T1c 버려진 확정 건수 회계", st["stats"]["settled_dropped_n"] > 0,
       st["stats"]["settled_dropped_n"])
    ok("T1d 버려진 no_fill 회계",
       st["stats"]["settled_dropped_n"] + st["stats"]["no_fill_dropped_n"] == 100,
       (st["stats"]["settled_dropped_n"], st["stats"]["no_fill_dropped_n"]))
    ok("T1e 항등식 닫힘", rep["ok"] is True, rep["checks"])
    arc = os.path.join(tmp, FT.CLOSED_ARCHIVE_FILE)
    lines = [json.loads(l) for l in open(arc, encoding="utf-8")] if os.path.exists(arc) else []
    ok("T1f 아카이브 100줄", len(lines) == 100, len(lines))
    ok("T1g 아카이브 첫 줄 = 창 밖 첫 레코드", lines and lines[0]["id"] == "UPBIT_GEN3-00001",
       lines[0]["id"] if lines else None)
    ok("T1h lifetime 통계 보존(창 축소로 줄지 않음)", st["stats"]["n_closed"] == 680,
       st["stats"]["n_closed"])

    # T2 절단 없음 → 변화 0, 항등식 성립
    st2 = state_with([mk(i, 0.1) for i in range(1, 51)])
    for _ in st2["closed"]:
        st2["stats"]["n_closed"] += 1
        st2["stats"]["wins"] += 1
        st2["stats"]["sum_pnl_pct"] = round(st2["stats"]["sum_pnl_pct"] + 0.1, 4)
        st2["stats"]["exit_reasons"]["120분 만기"] = st2["stats"]["exit_reasons"].get("120분 만기", 0) + 1
    d2 = apply_truncation(st2)
    ok("T2a 절단 0", d2 == 0)
    ok("T2b 항등식", FT.reconcile_state(st2)["ok"] is True, FT.reconcile_state(st2)["checks"])

    # T3 회계 없이 창만 줄인 (구 코드 모양) 상태는 불일치로 **잡혀야** 한다
    st3 = state_with(recs)
    st3["stats"]["n_closed"] = 680
    st3["stats"]["wins"] = 340
    st3["stats"]["losses"] = 340
    st3["stats"]["sum_pnl_pct"] = 68.0
    st3["stats"]["exit_reasons"] = {"120분 만기": 680}
    st3["closed"] = st3["closed"][-600:]      # 구 코드처럼 그냥 자름(회계 없음)
    rep3 = FT.reconcile_state(st3)
    ok("T3 구 코드 모양은 불일치로 검출", rep3["ok"] is False,
       {k: v for k, v in rep3["checks"].items() if not v})

    # T4 아카이브에 같은 레코드가 두 번 쓰이지 않는다(절단은 1회성)
    n_before = len(open(arc, encoding="utf-8").read().splitlines())
    apply_truncation(st)
    n_after = len(open(arc, encoding="utf-8").read().splitlines())
    ok("T4 재절단 시 추가 기록 없음", n_before == n_after, (n_before, n_after))

    # T5 summarize 가 두 범위를 함께 노출
    summ = FT.summarize(st)
    ok("T5a closed_scope", summ.get("closed_scope") == "lifetime", summ.get("closed_scope"))
    ok("T5b records_kept/records_settled",
       summ.get("records_kept") == 600 and summ.get("records_settled", 0) > 0,
       (summ.get("records_kept"), summ.get("records_settled")))
    ok("T5c dropped 노출", summ.get("settled_dropped_n") == st["stats"]["settled_dropped_n"],
       summ.get("settled_dropped_n"))
    ok("T5d lifetime closed = stats",
       summ.get("closed") == st["stats"]["n_closed"], summ.get("closed"))
    return rep, rep3


def main():
    rep, rep3 = run()
    passed = sum(1 for _, c, _ in checks if c)
    for name, c, detail in checks:
        print("%s %s%s" % ("PASS" if c else "FAIL", name, "" if c else "  <- " + detail))
    print("selftest: %d/%d PASS" % (passed, len(checks)))
    out = {"checks": [{"name": n, "ok": c, "detail": d} for n, c, d in checks],
           "passed": passed, "total": len(checks), "all_pass": passed == len(checks),
           "reconcile_example": rep, "old_shape_example": rep3}
    json.dump(out, open(os.path.join(HERE, "ft_unify_selftest.json"), "w"),
              ensure_ascii=False, indent=1)
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
