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
IDX_BASE = 2500.0      # 합성 지수(^KS11) 평시 값 — 마지막 봉에서만 급락시켜 idx_r24 를 만든다
SPIKE = dict(o=10000.0, h=12420.0, l=10010.0, c=12400.0, v=9000.0)   # 몸통 +24% (<25%), 고점 −0.16%


def _prev_slot(dt):
    if dt.hour > 9:
        return dt - timedelta(hours=1)
    d = dt.date() - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return datetime(d.year, d.month, d.day, 14, 0, tzinfo=KST)


def synth(last_dt, nbars=400, spike=SPIKE):
    """last_dt(월 09:00)를 마지막 봉으로 하는 평일 09:00~14:00 1h 합성 봉.

    nbars ≥ 361 이어야 한다 — H1 필터(`idx_ma60` = 지수/360봉 평균 − 1)가 유한해지려면
    종목 봉이 360개 이상이어야 한다(2026-12-13 H1 적용).
    """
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


def synth_index(last_dt, nbars=400, dip=None, uptrend=False):
    """`synth` 와 같은 시각 슬롯의 합성 지수(^KS11) 봉. (H1 필터 · idx_r24 통제용)

    idx_r24 는 봉 시각 as-of 정렬 뒤 **배열 24칸 전** 값과 비교하므로(같은 슬롯 6봉/일),
    24칸 전 = 4거래일 전 09:00 봉이다.
      · uptrend=False: 평탄 경로 → 마지막 봉만 dip 만큼 급락. `idx_ma60` 도 dip 만큼 내려간다
        (지수 < 60일선 → H1 통과). dip −4% → RANGE, −6% → DEEP5.
      · uptrend=True : 마지막 24봉 직전까지 **상승 경로**(0.85 → 1.05배) → 마지막 24봉 평탄,
        마지막 봉만 dip. 그러면 `idx_r24` 는 급락인데 지수는 60일선 **위**다 → H1 이 막아야 한다.
    """
    slots, d = [], last_dt
    while len(slots) < nbars:
        if d.weekday() < 5 and 9 <= d.hour <= 14:
            slots.append(d)
        d = _prev_slot(d)
    slots.reverse()
    n = len(slots)
    rows = []
    for i, dt in enumerate(slots):
        if uptrend:
            lvl = 0.85 + 0.20 * (min(i, n - 25) / float(max(n - 25, 1)))
        else:
            lvl = 1.0
        c = IDX_BASE * lvl * (1.0 + dip) if (dip is not None and i == n - 1) else IDX_BASE * lvl
        rows.append((int(dt.timestamp()), c, c * 1.001, c * 0.999, c, 1e6, c * 1e6))
    return rows


def sim_sig_bar():
    """기준 DB 마지막 봉 **다음 거래일 09:00**(KST) — DB 가 자라도 모의 신호봉이 커서 뒤에 남는다.

    2026-12-13 이전 고정일(11-30)로 만들었을 때는 DB 가 12-11 까지 자라자 커서가 모의 봉을
    지나쳐 신호가 0건이 되었다(기존 코드로도 재현). 그래서 날짜를 DB 에서 계산한다.
    """
    con = M.base_con()
    try:
        last = con.execute("select max(ts) from bars where market=? and interval='1h'",
                           (M.MARKET,)).fetchone()[0]
    finally:
        con.close()
    d = datetime.fromtimestamp(int(last), KST).date() + timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return datetime(d.year, d.month, d.day, 9, 0, tzinfo=KST)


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

    sig_dt = sim_sig_bar()                                   # 기준 DB 다음 거래일 09:00 — 신호봉
    data = {sym: synth(sig_dt) for sym in ("A.KS", "B.KS", "C.KS")}
    seed(st, data)
    # 합성 지수 — 실지수(^KS11) 수준에 기대지 않도록 "지수 −4% 급락 · 60일선 아래"를 깔아 둔다.
    # (H1 적용 뒤엔 실지수가 60일선 위면 신호가 하나도 안 생기므로 모의가 환경에 의존하게 된다.)
    con = M.open_overlay(st)
    M.write_rows(con, "REF", {M.IDX_TICKER: synth_index(sig_dt, dip=-0.04)},
                 "2026-11-01T00:00:00+09:00")
    con.close()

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
    out.append(("지수 봉이 종목봉보다 뒤처지면(합성 지수는 09:00 까지) 결측으로 기록된다",
                (led.get("idx_guard") or {}).get("status") == "MISSING"
                and int((led.get("idx_guard") or {}).get("last", {}).get("lag_bars") or 0) >= 1))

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
    con = M.open_overlay(st2)
    M.write_rows(con, "REF", {M.IDX_TICKER: synth_index(sig_dt, dip=-0.04)},
                 "2026-11-01T00:00:00+09:00")
    con.close()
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

    # --- 5번째 규칙 KR_INDEXDIP_DEEP5 — 지수 급락 깊이에 따른 태그 경쟁(합성 · 우선순위)
    def tag_case(name, dip, uptrend=False):
        stx = Path("%s_%s" % (st, name))
        if stx.exists():
            shutil.rmtree(stx)
        stx.mkdir(parents=True)
        seed(stx, {"E.KS": synth(sig_dt)})
        con = M.open_overlay(stx)
        M.write_rows(con, "REF", {M.IDX_TICKER: synth_index(sig_dt, dip=dip, uptrend=uptrend)},
                     "2026-11-01T00:00:00+09:00")
        con.close()
        run_tick(stx, sig_dt.replace(hour=9, minute=40))
        run_tick(stx, sig_dt.replace(hour=10, minute=5))
        led = json.load(open(stx / "kr_1h_swing_shadow.json"))
        return [s["rule"] for s in led["signals"]]

    seen = tag_case("deep5", -0.06)
    out.append(("지수 −6% 급락 + 레인지 21%↑ → DEEP5 태그(같은 봉의 RANGE·BREAK 를 이긴다)",
                seen == ["KR_INDEXDIP_DEEP5"]))
    seen2 = tag_case("deep4", -0.04)
    out.append(("지수 −4%(DEEP5 문턱 −5% 미달) → RANGE 태그", seen2 == ["KR_INDEXDIP_RANGE"]))
    # --- H1 필터(2026-12-13 적용) — 60일선 위 신호는 정확히 0건, 아래는 그대로 통과
    #     같은 봉이어도 PARAB(모멘텀 돌파)는 지수 조건이 없으므로 그대로 남는다 → H1 은 RANGE·DEEP5 만 막는다.
    seen3 = tag_case("h1above", -0.04, uptrend=True)
    out.append(("H1: 지수 60일선 위(idx_ma60 +4.3%)에서 −4% 급락 → RANGE·DEEP5 0건",
                [r for r in seen3 if r.startswith("KR_INDEXDIP")] == []))
    out.append(("H1: 같은 봉에서도 발동 조건이 다른 PARAB 는 막지 않는다(범위 = RANGE·DEEP5)",
                seen3 == ["KR_PARAB_H72"]))
    out.append(("H1: 60일선 아래 −4% 급락은 그대로 RANGE", seen2 == ["KR_INDEXDIP_RANGE"]))
    out.append(("H1 필터 정의가 RANGE·DEEP5 양쪽에 있고 DEEP5 태그가 여전히 최우선",
                tuple(M.H1_FILTER) in [tuple(c) for c in M.RULES["KR_INDEXDIP_RANGE"]["conds"]]
                and tuple(M.H1_FILTER) in [tuple(c) for c in M.RULES["KR_INDEXDIP_DEEP5"]["conds"]]
                and [k for k, _ in M._rules_by_priority()][0] == "KR_INDEXDIP_DEEP5"))
    out.append(("DEEP5 기대수치 문서 연결",
                str(M.RULES["KR_INDEXDIP_DEEP5"].get("f2", "")).endswith("§10")
                and "+3.70%" in str(M.RULES["KR_INDEXDIP_DEEP5"].get("f2_oos"))))

    # --- 지수 봉 결측 감사(2026-12-13 수리) — 조용한 침묵 금지 · 커서 유지 · 신호 복구
    stg = Path(str(st) + "_idxguard")
    if stg.exists():
        shutil.rmtree(stg)
    stg.mkdir(parents=True)
    # 신호봉 시각을 "2종목 이상이 본 정각 봉"으로 인정받게 두 종목을 깐다(실데이터는 전종목 정각 봉)
    seed(stg, {"F.KS": synth(sig_dt), "G.KS": synth(sig_dt, spike=None)})
    idx_bars = synth_index(sig_dt, dip=-0.04)
    con = M.open_overlay(stg)
    M.write_rows(con, "REF", {M.IDX_TICKER: idx_bars[:-1]}, "2026-11-01T00:00:00+09:00")
    con.close()
    run_tick(stg, sig_dt.replace(hour=9, minute=40))          # 원장 생성(신호봉 아직 진행 중)
    rc1 = run_tick(stg, sig_dt.replace(hour=10, minute=5))    # 신호봉 확정 · 지수 봉만 결측
    led_g = json.load(open(stg / "kr_1h_swing_shadow.json"))
    g1 = led_g.get("idx_guard") or {}
    out.append(("지수 결측 1회차: status MISSING 으로 기록되고 rc=1(조용한 통과 아님)",
                g1.get("status") == "MISSING" and rc1 == 1))
    out.append(("지수 결측: 결측봉 신호는 원장에 넣지 않고 커서도 넘기지 않는다",
                len(led_g["signals"]) == 0
                and int(led_g["detected_through_ts"]) < int(sig_dt.timestamp())))
    out.append(("지수 결측: state/idx_health.txt 1줄이 남는다",
                (stg / "idx_health.txt").exists()
                and "MISSING" in (stg / "idx_health.txt").read_text(encoding="utf-8")))
    rc2 = run_tick(stg, sig_dt.replace(hour=10, minute=20))   # 연속 2회차 → 수리 턴
    out.append(("지수 결측 연속 2회차: rc=2 경보(수리 턴)", rc2 == 2))
    # 지수 봉이 늦게 도착 — 붙잡아 둔 봉을 다시 평가해 신호가 살아난다
    con = M.open_overlay(stg)
    M.write_rows(con, "REF", {M.IDX_TICKER: idx_bars[-1:]}, "2026-12-14T10:22:00+09:00")
    con.close()
    rc3 = run_tick(stg, sig_dt.replace(hour=10, minute=22))
    led_g = json.load(open(stg / "kr_1h_swing_shadow.json"))
    g2 = led_g.get("idx_guard") or {}
    out.append(("지수 봉 도착 뒤: 경보 해제 · 결측봉 신호가 살아난다(RANGE)",
                g2.get("status") == "OK"
                and not any(x in str((led_g.get("last_status") or {}).get("note") or "")
                            for x in ("idx_missing", "idx_empty"))
                and [s["rule"] for s in led_g["signals"]] == ["KR_INDEXDIP_RANGE"]
                and not (stg / "idx_health.txt").exists()))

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
