#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🕒 KR 1시간봉 스윙 Shadow — 실제 경로 모의실험 (합성 봉 · 네트워크 0).

selftest 가 P119 수식 재현을 맡고, 이 스크립트는 **전진 경로 전체**를 확인한다:
  신호 탐지(확정 봉만) → 판단 시각 최신가 진입 → 락/거래량 재확인 → +10% 지정가/72h 종가 청산 →
  5슬롯 배정 · 미체결(갭 · 락) 분류 · 청산 뒤 원장 불변.

사용: python3 runner/simulate.py [--state <임시 폴더>]
종료 코드 0 = 전부 통과 / 3 = 실패.
"""
import argparse
import json
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kr_1h_swing_shadow as M

KST = M.KST
BASE = 9800.0          # 평시 종가(±2% 레인지) — 신호봉과 함께 24봉 레인지 21.4%+ 를 만든다
SPIKE = dict(o=10000.0, h=12420.0, l=10010.0, c=12400.0, v=9000.0)   # 몸통 +24% (<25%), 고점 −0.16%


def _prev_slot(dt):
    if dt.hour > 9:
        return dt - timedelta(hours=1)
    d = dt.date() - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return datetime(d.year, d.month, d.day, 14, 0, tzinfo=KST)


def synth(last_dt, nbars=180, spike=SPIKE):
    """last_dt(월 09:00)를 마지막 봉으로 하는 평일 09:00~14:00 1h 합성 봉."""
    slots, d = [], last_dt
    while len(slots) < nbars:
        if d.weekday() < 5 and 9 <= d.hour <= 14:
            slots.append(d)
        d = _prev_slot(d)
    slots.reverse()
    rows = []
    for i, dt in enumerate(slots):
        if i == len(slots) - 1 and spike is not None:
            o, h, l, c, v = spike["o"], spike["h"], spike["l"], spike["c"], spike["v"]
        else:
            o, h, l, c, v = BASE * 1.005, BASE * 1.02, BASE * 0.98, BASE, 8000.0
        rows.append((int(dt.timestamp()), float(o), float(h), float(l), float(c), float(v), float(c) * v))
    return rows


def seed(state_dir, series_by_symbol):
    con = M.open_overlay(state_dir)
    for sym, bars in series_by_symbol.items():
        M.write_rows(con, "KR", {sym: bars}, "2026-11-01T00:00:00+09:00")
    con.close()


def run_tick(state_dir, at):
    """check.sh 와 같은 경로(main → lock 해제까지)로 1회차를 돌린다."""
    M.now_kst = lambda: at
    M.fetch_yf = lambda *a, **k: {}
    try:
        return M.main(["tick", "--state", str(state_dir)])
    except Exception:
        import traceback
        traceback.print_exc()
        return 99


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", default="<WORKSPACE>/tmp/krswing_sim")
    a = ap.parse_args()
    st = Path(a.state)
    if st.exists():
        shutil.rmtree(st)
    st.mkdir(parents=True)

    sig_dt = datetime(2026, 11, 30, 9, 0, tzinfo=KST)      # 월요일 09:00 — 신호봉
    data = {sym: synth(sig_dt) for sym in ("A.KS", "B.KS", "C.KS")}
    seed(st, data)

    def add(sym, day, hr, o, h, l, c, v=9000.0):
        ts = int(datetime(day.year, day.month, day.day, hr, 0, tzinfo=KST).timestamp())
        data[sym].append((ts, float(o), float(h), float(l), float(c), float(v), float(c) * float(v)))
        return ts

    d0 = sig_dt
    add("A.KS", d0, 10, 12400, 12500, 12300, 12450)        # 진입봉(판단 10:05 최신가 12450)
    add("A.KS", d0, 11, 12450, 12600, 12400, 12500)
    add("A.KS", d0, 12, 12500, 12700, 12480, 12650)
    add("A.KS", d0, 13, 12650, 14000, 12600, 13900)        # 목표 12450×1.10 = 13695 도달
    add("B.KS", d0, 10, 12400, 12400, 12400, 12400)        # 진입봉 가격고정 = 상한가 락
    add("C.KS", d0, 10, 13500, 13600, 13400, 13550)        # 신호 종가 대비 +9.3% 갭
    seed(st, data)

    out = []
    run_tick(st, sig_dt.replace(hour=9, minute=40))
    out.append(("진행 중 봉은 신호가 되지 않는다",
                len(json.load(open(st / "kr_1h_swing_shadow.json"))["signals"]) == 0))

    run_tick(st, sig_dt.replace(hour=10, minute=5))
    led = json.load(open(st / "kr_1h_swing_shadow.json"))
    sigs = {s["symbol"]: s for s in led["signals"]}
    out.append(("신호 3건 탐지", len(led["signals"]) == 3))
    out.append(("진입가 = 판단 시각 최신가(12450)",
                (sigs.get("A.KS", {}).get("live") or {}).get("entry") == 12450.0))
    out.append(("C 갭 +5% 초과 미체결",
                sigs.get("C.KS", {}).get("status") == "no_fill_gap_gt_5pct"))

    run_tick(st, sig_dt.replace(hour=11, minute=5))
    led = json.load(open(st / "kr_1h_swing_shadow.json"))
    sigs = {s["symbol"]: s for s in led["signals"]}
    out.append(("B 진입봉 가격고정 미체결",
                sigs.get("B.KS", {}).get("status") == "no_fill_locked_price"))
    out.append(("A 보유 유지", sigs.get("A.KS", {}).get("status") == "open"))

    run_tick(st, sig_dt.replace(hour=13, minute=5))
    led = json.load(open(st / "kr_1h_swing_shadow.json"))
    sg = {s["symbol"]: s for s in led["signals"]}["A.KS"]
    out.append(("A +10% 지정가 체결", sg.get("reason") == "tp"
                and abs(sg.get("exit_px", 0) - 13695.0) < 1e-6))
    out.append(("A 순손익 = +10% − 0.25%", abs(sg.get("net", 0) - (0.10 - 0.0025)) < 1e-6))
    out.append(("A 슬롯 배정", sg.get("slot_status") == "filled"))
    out.append(("슬롯5 수익률 = 20% × 순손익",
                abs(led["portfolio"]["return_pct"] - 100 * 0.2 * (0.10 - 0.0025)) < 1e-6))
    out.append(("미체결 2건은 슬롯을 차지하지 않는다", led["portfolio"]["n_filled"] == 1))

    run_tick(st, sig_dt.replace(hour=10, minute=5) + timedelta(days=4))
    led = json.load(open(st / "kr_1h_swing_shadow.json"))
    sg2 = {s["symbol"]: s for s in led["signals"]}["A.KS"]
    out.append(("청산 뒤 원장 불변", sg2.get("exit_px") == sg.get("exit_px")
                and sg2.get("net") == sg.get("net") and sg2.get("slot_status") == sg.get("slot_status")))

    # --- 타임아웃: 목표 미달 → 72h 안 마지막 봉 종가
    st2 = Path(str(st) + "_to")
    if st2.exists():
        shutil.rmtree(st2)
    st2.mkdir(parents=True)
    d = {"D.KS": synth(sig_dt)}
    for k in range(0, 8):
        day = sig_dt + timedelta(days=k)
        if day.weekday() >= 5:
            continue
        for hr in range(10, 15):
            ts = int(datetime(day.year, day.month, day.day, hr, 0, tzinfo=KST).timestamp())
            if ts > int(sig_dt.timestamp()) + 72 * 3600:
                break
            px = 12400 + 50 * (hr - 10)
            d["D.KS"].append((ts, px, px + 60, px - 60, px + 20, 8000.0, px * 8000))
    seed(st2, d)
    run_tick(st2, sig_dt.replace(hour=9, minute=40))
    run_tick(st2, sig_dt.replace(hour=10, minute=5))
    run_tick(st2, sig_dt.replace(hour=9, minute=5) + timedelta(days=6))
    led2 = json.load(open(st2 / "kr_1h_swing_shadow.json"))
    sg3 = led2["signals"][0] if led2["signals"] else {}
    last = [b for b in d["D.KS"] if b[0] <= int(sig_dt.timestamp()) + 72 * 3600][-1]
    out.append(("D 72h 시간청산", sg3.get("reason") == "timeout"))
    out.append(("D 청산가 = 72h 안 마지막 봉 종가",
                abs((sg3.get("exit_px") or 0) - last[4]) < 1e-6))
    out.append(("D 목표 미달 · 손절 없음", sg3.get("hit") is False))

    # --- 판정 턴 문턱(사전 고정 4기준) + 정체 판정
    def vchecks():
        now = datetime(2026, 12, 20, 10, 0, tzinfo=KST)
        good = dict(n=30, mean=0.01, ci_lo=0.002, mean_ex_top5=0.004, slot5=dict(n=30, sum=0.3),
                    n_closed=30)
        bad = dict(n=30, mean=0.01, ci_lo=-0.002, mean_ex_top5=0.004, slot5=dict(n=30, sum=0.3),
                   n_closed=30)
        led = dict(created_at=(now - timedelta(days=30)).isoformat(timespec="seconds"),
                   signals=[], verdict_marker={}, verdict_created_at=None)
        led["stats"] = dict(rules={"KR_INDEXDIP_RANGE": good, "KR_BREAK_VR25": bad,
                                   "KR_PARAB_H72": dict(n=3)},
                            maturity=M.maturity_state(led, {"KR_INDEXDIP_RANGE": good,
                                                            "KR_BREAK_VR25": bad,
                                                            "KR_PARAB_H72": dict(n=3)}, now))
        led["portfolio"] = {}
        f1 = M.maybe_verdict(led, now) is not None
        led2 = dict(created_at=(now - timedelta(days=30)).isoformat(timespec="seconds"),
                    signals=[], verdict_marker={}, verdict_created_at=None)
        led2["stats"] = dict(rules={"KR_INDEXDIP_RANGE": bad}, maturity=M.maturity_state(
            led2, {"KR_INDEXDIP_RANGE": bad}, now))
        f2 = M.maybe_verdict(led2, now) is None
        led3 = dict(created_at=(now - timedelta(days=5)).isoformat(timespec="seconds"),
                    signals=[], verdict_marker={}, verdict_created_at=None)
        led3["stats"] = dict(rules={"KR_INDEXDIP_RANGE": good}, maturity=M.maturity_state(
            led3, {"KR_INDEXDIP_RANGE": good}, now))
        f3 = M.maybe_verdict(led3, now) is None
        return f1, f2, f3

    f1, f2, f3 = vchecks()
    out.append(("4기준 충족 + 25건/21일 → 판정 턴 열림", f1))
    out.append(("CI 하한 < 0 이면 판정하지 않는다", f2))
    out.append(("21일 미만이면 판정하지 않는다", f3))
    out.append(("정체 2영업일 초과 판정",
                M._stale_days(int(datetime(2026, 11, 27, 14, 0, tzinfo=KST).timestamp()),
                              datetime(2026, 12, 1, 9, 5, tzinfo=KST)) == 2
                and M._stale_days(int(datetime(2026, 11, 27, 14, 0, tzinfo=KST).timestamp()),
                                  datetime(2026, 12, 2, 9, 5, tzinfo=KST)) == 3))

    ok = True
    for name, v in out:
        print(("PASS " if v else "FAIL ") + name)
        ok = ok and bool(v)
    print("\n종합", "PASS" if ok else "FAIL")
    return 0 if ok else 3


if __name__ == "__main__":
    sys.exit(main())
