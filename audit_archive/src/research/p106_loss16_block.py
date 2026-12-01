#!/usr/bin/env python3
"""P106 — 04시 보고용 블록: GEN3 손실 16건 진입전 회피 vs 진입후 축소.

원천(읽기 전용): `research/evaluation_summaries/p106_gen3_loss16_attribution_20261128.json`
 (P106 분석 스크립트가 생성. 이 블록은 파일만 읽고 DB·원장을 건드리지 않는다.)
호출부(`daily_report_generator.py`)가 try/except 로 감싸므로, 파일이 없거나 형식이 달라도
보고 작성을 깨지 않고 '미확인' 한 줄만 남긴다.
"""
from __future__ import annotations

import json
from pathlib import Path

WS = Path("<WORKSPACE>")
SRC = WS / "research" / "evaluation_summaries" / "p106_gen3_loss16_attribution_20261128.json"


def _jload(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return None


def _f(x, nd=3, sign=True):
    if x is None:
        return "-"
    try:
        v = float(x)
    except Exception:
        return "-"
    s = ("{:,.%df}" % nd).format(v)
    return ("+" + s) if (sign and v > 0) else s


def p106_loss16_block(ctx=None) -> dict:
    d = _jload(SRC)
    L = []
    A = L.append
    A("## 8-5. GEN3 손실 16건 — 원장 재현 · 진입전 회피 vs 진입후 축소 (P106 / #22081)")
    A("")
    A("- 분석 기준: `%s` · 표본: 오늘 12:00~15:12 진입 전부 + 11-25~27 진입분(원장 보존 창 600건)"
      % (d.get("as_of") or "-"))
    A("")
    if not d:
        A("- `p106_gen3_loss16_attribution_20261128.json` 을 읽지 못했다 — 이번 회차 **미확인**.")
        A("")
        return {"lines": L, "data": {"error": "source_missing", "path": str(SRC.relative_to(WS))}}

    wr = d.get("window_repro") or {}
    a, b, c = wr.get("A") or {}, wr.get("B") or {}, wr.get("C") or {}
    pop = d.get("population") or {}
    A("**① 구간 1:1 재현** — A(14:08→15:13) **%d건 %s%%p**(목표 14건 −48.683) · "
      "B(15:13→15:23) **%d건 %s%%p**(WLFI −39.779·BIGTIME −6.545) · C(15:23→17:03) %d건 %s%%p → "
      "**합 %d건 %s%%p = 14:08 −39.087 → 17:03 −192.317**(1,744→1,817). "
      "가격은 16/16 원장=1분봉(진입봉 시가·청산봉 종가) 일치."
      % (a.get("n") or 0, _f(a.get("sum_pnl")), b.get("n") or 0, _f(b.get("sum_pnl")),
         c.get("n") or 0, _f(c.get("sum_pnl")),
         (wr.get("total") or {}).get("n") or 0, _f((wr.get("total") or {}).get("sum_pnl"))))
    A("")
    tb = d.get("time_buckets") or {}
    A("**② 원인은 종목이 아니라 시간대** — 12:05~13:15 진입 17건이 **전패(0승, −95.564%p)**, 13:44 이후 68건은 22승 46패. "
      "BTC는 당일 0.57% 범위(81.11~81.57백만원)로 보합, 16건 진입 시 BTC 60분 **−0.44~+0.14%** → "
      "‘시장 동반 하락’이 아니다. 시장 폭(15분 상승 비율)은 15.7~49.4%로 이미 약세였고, "
      "그 약세장에서 GEN3가 30분 사이 14건을 연속 진입했다.")
    A("")
    conc = d.get("concurrency") or {}
    A("**③ 동시 노출** — 16건 진입 시 동시 보유 **17~26건**(당일 중앙 %s·최대 %s, 4일 최대 **%s**). "
      "같은 종목 중복 진입 0건. 문제는 중복이 아니라 **무제한 동시 보유**다."
      % (conc.get("n_open_at_entry_median"), conc.get("n_open_at_entry_max"), conc.get("max_open_4day")))
    A("")
    cap3 = next((x for x in (conc.get("cap_sim_today_fresh") or []) if x.get("cap") == 3), None)
    cap4 = next((x for x in (conc.get("cap_sim_4day") or []) if x.get("cap") in (3, None)), None)
    if cap3:
        base4 = next((x for x in (conc.get("cap_sim_4day") or []) if x.get("cap") is None), {})
        c3 = next((x for x in (conc.get("cap_sim_4day") or []) if x.get("cap") == 3), {})
        A("- 동시 보유 상한 시뮬(FIFO): 오늘 3슬롯이면 **%d건 %s%%p**(무제한 %s) · 4일 3슬롯 **%s%%p**"
          "(무제한 %s). 슬롯 상한은 효과가 가장 큰 레버지만, 신호 대부분을 버리는 전략 재정의라 "
          "**결정 대기 ① 3슬롯 MDD 게이트** 안건과 함께 판단할 사안이다."
          % (cap3.get("taken_n"), _f(cap3.get("taken_sum")),
             _f((next((x for x in (conc.get("cap_sim_today_fresh") or []) if x.get("cap") is None), {})).get("taken_sum")),
             _f(c3.get("taken_sum")), _f(base4.get("taken_sum"))))
        A("")

    A("**④ 16건 판정** (%d건 중 진입전 회피 %d · 진입후 축소 %d · 판단 불가 %d)"
      % (len(d.get("verdicts") or []),
         sum(1 for v in d.get("verdicts") or [] if v.get("verdict") == "진입 전 회피 가능"),
         sum(1 for v in d.get("verdicts") or [] if v.get("verdict") == "진입 후 손실 축소 가능"),
         sum(1 for v in d.get("verdicts") or [] if v.get("verdict") == "당시 데이터로 판단 불가")))
    A("")
    A("| 거래 | 종목 | 진입 | 손익 | 판정 | 근거 |")
    A("|---|---|---|---|---|---|")
    for v in (d.get("verdicts") or []):
        ev = v.get("best_exit_evidence") or {}
        why = []
        if v.get("applied"):
            why.append("차단 " + ", ".join(x.split(" ")[0] for x in v["applied"]))
        if v.get("verdict") != "진입 전 회피 가능" and v.get("best_exit"):
            why.append("%s %s(%s → %s%%)" % (v["best_exit"], _f(v.get("best_exit_delta"), 2),
                                             ev.get("ts") or "-", _f(ev.get("pnl"), 2)))
        if not why:
            why.append("사전 규칙 미발동 + −2% 이전 관통 없음")
        short = v["verdict"].replace("진입 전 회피 가능", "진입전 회피") \
                            .replace("진입 후 손실 축소 가능", "진입후 축소") \
                            .replace("당시 데이터로 판단 불가", "판단 불가")
        A("| `%s` | %s | %s | %s%% | %s | %s |"
          % (v["id"].split("-")[-1], v["symbol"].replace("KRW-", ""), (v.get("entry_ts") or "")[11:16],
             _f(v.get("pnl")), short, "; ".join(why)))
    A("")

    ent = d.get("entry_rules_today") or {}
    ent_hist = d.get("entry_rules_hist") or {}
    ex = d.get("exit_rules_today") or {}
    ex_hist = d.get("exit_rules_hist") or {}
    A("**⑤ 반사실 — 피한 손실 vs 놓친 수익** (오늘 12:00~15:12 진입 %s건 %s%%p / 4일 %s건 %s%%p)"
      % (pop.get("today_n"), _f(pop.get("today_sum_ledger")), pop.get("hist_n"), _f(pop.get("hist_sum_sim"))))
    A("")
    A("| 축 | 규칙 | 오늘 차단/발동 | 피한 손실 | 포기한 상승분 | 오늘 순효과 | 11-25~27 순효과(상위3 제외) |")
    A("|---|---|---|---|---|---|---|")
    rows = (("진입", "R2 BTC60≥0 (사전등록)", "R2_btc60_ge0 (사전등록)"),
            ("진입", "N4 pos≥0.10 차단", "N4_daypos_ge0.10"),
            ("진입", "N3 당일범위≥10% 차단", "N3_dayrange_ge10"),
            ("진입", "N6 시장대비 −1%p 차단", "N6_rel15_le_m1"))
    for axis, label, key in rows:
        t = ent.get(key) or {}
        h = ent_hist.get(key) or {}
        if not t.get("n_blocked"):
            continue
        A("| %s | %s | %d | %s | %s | **%s** | %s (%s) |"
          % (axis, label, t.get("n_blocked") or 0, _f(t.get("avoided_loss_pct"), 1),
             _f(t.get("missed_gain_pct"), 2), _f(t.get("net_pct"), 1),
             _f(h.get("net_pct"), 1), _f(h.get("net_ex_top3"), 1)))
    for key, label in (("X3_TR3", "트레일 3%"), ("X2_T60", "60분 컷"), ("X2_T90", "90분 컷")):
        t = ex.get(key) or {}
        h = ex_hist.get(key) or {}
        A("| 청산 | %s | %d | %s | %s | **%s** | %s (%s) |"
          % (label, t.get("n_triggered") or 0, _f(t.get("saved_pct"), 1),
             _f(t.get("give_up_on_winners_pct"), 1), _f(t.get("net_delta_pct"), 1),
             _f(h.get("net_delta_pct"), 1), _f(h.get("net_ex_top3"), 1)))
    A("")
    A("- 하루만 보고 고른 규칙은 4일에서 무너진다: 15분 컷은 오늘 %s%%p지만 4일 %s%%p, 급행 손절 −2%%는 "
      "오늘 %s%%p지만 4일 상위3 제외 %s%%p. 4일에서도 양수인 청산 축은 **트레일 3%%·90분 컷**뿐이다."
      % (_f((ex.get("X2_T15") or {}).get("net_delta_pct"), 1), _f((ex_hist.get("X2_T15") or {}).get("net_delta_pct"), 1),
         _f((ex.get("X1_SL2") or {}).get("net_delta_pct"), 1), _f((ex_hist.get("X1_SL2") or {}).get("net_ex_top3"), 1)))
    A("")
    A("**⑥ 다음 Shadow 우선 1건 — GEN3 청산: 고점 대비 트레일 3%** (120분 상한 유지, 진입·비용 동일).")
    A("- 왜 청산인가: 진입 축은 이미 3개 Shadow(R2 장세게이트·A/B 눌림제거·2×2 할인15)가 돌고 있고, "
      "R2가 16건 중 3건(**0G·BIGTIME·WLFI −50.863%p**)을 이미 막는다. 가장 큰 손실 WLFI(당일 범위 위치 0.081)는 "
      "pos 문턱 강화(N4)로는 안 걸러진다. GEN3 청산은 SL/TP 없이 120분 고정이라 **청산 축에 Shadow가 없다**.")
    A("- 실측: 트레일 3%%가 16건 중 10건에서 발동해 −95.006%%p를 **−33.6%%p**로 줄이고(그중 WLFI −39.779→−2.162), "
      "오늘 26건 %s%%p(발동 시 매도 여유: 상위5 매수잔량 8~339배, 발동분 1분 거래대금 0.4~49.8백만원). "
      "4일 %s%%p·상위3 제외 %s%%p. 단 11-27 하루 −15.1%%p라 전진 판정은 **일별 부호**까지 본다."
      % (_f((ex.get("X3_TR3") or {}).get("net_delta_pct"), 1),
         _f((ex_hist.get("X3_TR3") or {}).get("net_delta_pct"), 1),
         _f((ex_hist.get("X3_TR3") or {}).get("net_ex_top3"), 1)))
    A("- 대안(진입 축을 원하면): N4 `pos ≥ 0.10 차단` — 4일 4/4 양수(+138.4%p, 상위3 제외 +34.3/+31.2)이나 "
      "WLFI를 못 막고 신호의 33~37%를 버린다.")
    A("")
    A("- 경계: 원장·DB·호가 `mode=ro`, 운영 원장·동결 전략·발송·예약 수정 0, AI 호출 0. "
      "표본은 4일(오늘 %s건 + 11-25~27 %s건)이며 새 진입 규칙은 같은 표본에서 고른 후보라 **전진 검증 전에는 후보**다."
      % (pop.get("today_n"), pop.get("hist_n")))
    A("")
    return {"lines": L, "data": {
        "window": {"A": a.get("sum_pnl"), "B": b.get("sum_pnl"), "C": c.get("sum_pnl"),
                   "total_n": (wr.get("total") or {}).get("n"),
                   "total_sum": (wr.get("total") or {}).get("sum_pnl")},
        "population": pop,
        "verdict_counts": {k: sum(1 for v in d.get("verdicts") or [] if v.get("verdict") == k)
                           for k in ("진입 전 회피 가능", "진입 후 손실 축소 가능", "당시 데이터로 판단 불가")},
        "next_shadow": "X3_TR3_GEN3_TRAIL3",
    }}


if __name__ == "__main__":
    r = p106_loss16_block()
    print("\n".join(r["lines"]))
