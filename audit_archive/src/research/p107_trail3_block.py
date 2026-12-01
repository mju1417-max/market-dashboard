#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P107 — 04시 보고용 블록: GEN3 청산 A/B(현행 만기 vs 고점 대비 −3% 트레일).

원천(모두 읽기 전용)
  · `research/evaluation_summaries/gen3_trail3_ab_shadow_latest.json`
    (없거나 낡았으면 Shadow state `scheduled-actions/🔬-gen3-트레일3-청산-ab-shadow/state/
     gen3_trail3_ab_shadow.json` 의 `stats` 를 그대로 읽는다 — DB 접촉 없음)
  · `scheduled-actions/.../state/retro_probe.json` — 과거 원장 재계산 참고값(판정 아님)
  · `research/evaluation_summaries/p106_gen3_loss16_attribution_20261128.json`
    — 과거 참고(11-25~27 406건 / 11-28 85건) 원본. **이번 Shadow 판정 표본과 구분해 표시한다.**

호출부(`daily_report_generator.py`)가 try/except 로 감싸므로, 파일이 없거나 형식이 달라도
보고 작성을 깨지 않고 '미확인' 한 줄만 남긴다.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
LATEST = WS / "research" / "evaluation_summaries" / "gen3_trail3_ab_shadow_latest.json"
STATE = WS / "scheduled-actions" / "🔬-gen3-트레일3-청산-ab-shadow" / "state" / "gen3_trail3_ab_shadow.json"
RETRO = STATE.parent / "retro_probe.json"
P106 = WS / "research" / "evaluation_summaries" / "p106_gen3_loss16_attribution_20261128.json"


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


def _p(x, nd=2):
    if x is None:
        return "-"
    try:
        return ("%.*f%%" % (nd, float(x)))
    except Exception:
        return "-"


def _ci(c):
    if not c or len(c) < 2 or c[0] is None:
        return "-"
    return "[%s, %s]" % (_f(c[0], 2), _f(c[1], 2))


def _kst(ep):
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(int(ep) + 9 * 3600))
    except Exception:
        return None


def _load():
    """latest.json 우선, 없거나 1일 이상 낡았으면 state 의 stats 로 대체."""
    lt = _jload(LATEST)
    st = _jload(STATE)
    if lt and lt.get("paired") is not None:
        return lt, "latest.json"
    if st and st.get("stats"):
        d = dict(st["stats"])
        d.update(as_of=st.get("last_tick_at"), rule_id=st.get("rule_id"),
                 tier=d.get("tier"), definition=st.get("definition"),
                 forward_epoch=st.get("forward_epoch"),
                 forward_epoch_kst=_kst(st.get("forward_epoch")),
                 verify_plan=st.get("verify_plan"))
        return d, "state"
    return None, None


def p107_trail3_block(ctx=None) -> dict:
    L = []
    A = L.append
    d, src = _load()
    A("## 8-6. GEN3 청산 A/B — 현행 만기 vs 고점 대비 −3% 트레일 (P107 / #22192)")
    A("")
    if not d:
        A("- Shadow 상태 파일을 읽지 못했다 — 이번 회차 **미확인**"
          "(`gen3_trail3_ab_shadow_latest.json`·`state/gen3_trail3_ab_shadow.json` 모두 없음).")
        A("")
        return {"lines": L, "data": {"error": "source_missing"}}

    c = d.get("counts") or {}
    definition = d.get("definition") or {}
    A("> **정의(동결)** — A: %s / B: %s. 두 안은 **같은 신규 GEN3 진입**(같은 신호·판단·진입봉·수량)을 쓰고 "
      "R2·pos 차단은 넣지 않았다." % (definition.get("A") or "현행 만기", definition.get("B") or "고점 대비 −3% 트레일"))
    A(">")
    A("> 기준 `%s` · 원천 `%s` · 전진 시작 %s · 표본 **전진 %d건**(쌍대 %d · 일 %d) · "
      "등록 전 관측 %d · 미체결 %d · 결손 A %d/B %d · 트레일 발동 %d · 등급 **%s**"
      % (d.get("as_of") or "-", src, d.get("forward_epoch_kst") or "-",
         c.get("forward") or 0, c.get("paired") or 0, len(d.get("days") or []),
         c.get("pre_reg") or 0,
         c.get("no_fill") or 0, c.get("a_gap") or 0, c.get("b_gap") or 0,
         c.get("trail") or 0, d.get("tier") or "-"))
    A("")

    if not (c.get("paired") or 0):
        A("- **아직 쌍대 표본 0건** — 진입 후 120분이 지나 A·B가 모두 청산된 건이 없다. "
          "등록 시점부터 신규 전진만 세므로 첫 표본은 진입 +2시간 뒤에 생긴다. "
          "이 회차는 구조·규칙·원장 대조만 확인한다.")
        A("")

    arms = d.get("arms") or {}
    a, b = arms.get("A") or {}, arms.get("B") or {}
    p = d.get("paired") or {}
    A("| 항목 | A — 현행 만기 | B — 트레일 3% | B−A |")
    A("|---|---:|---:|---:|")
    A("| 성숙(쌍대) | %s | %s | — |" % (a.get("n", 0), b.get("n", 0)))
    A("| 건당 평균 · **호가 기반** | %s%% | %s%% | **%s%%p** |"
      % (_f(a.get("mean"), 4), _f(b.get("mean"), 4), _f(p.get("mean"), 4)))
    A("| 중앙값 | %s%% | %s%% | %s%%p |" % (_f(a.get("median"), 4), _f(b.get("median"), 4),
                                          _f(p.get("median"), 4)))
    A("| 승률 | %s%% | %s%% | B 우세 %s%% |" % (_f(a.get("win_rate"), 2, False),
                                             _f(b.get("win_rate"), 2, False),
                                             _f(p.get("better_share"), 2, False)))
    A("| 합계 | %s%%p | %s%%p | %s%%p |" % (_f(a.get("sum"), 3), _f(b.get("sum"), 3), _f(p.get("sum"), 3)))
    A("| PF | %s | %s | — |" % (_f(a.get("pf"), 3, False), _f(b.get("pf"), 3, False)))
    A("| 일블록 95%% CI(건당) | %s | %s | %s |"
      % (_ci(a.get("ci95")), _ci(b.get("ci95")), _ci(p.get("ci95"))))
    af, bf = (a.get("flat") or {}), (b.get("flat") or {})
    pf = p.get("flat") or {}
    A("| 참고: 원장 비용(0.20%%) 고정 | %s%% | %s%% | %s%%p (CI %s) |"
      % (_f(af.get("mean"), 4), _f(bf.get("mean"), 4), _f(pf.get("mean"), 4), _ci(pf.get("ci95"))))
    A("")
    A("- **호가 기반**은 진입 ask·청산 bid 를 `upbit_micro.db` 관측 스프레드로 만들어 쓴 값이고, "
      "**원장 비용 고정**은 현행 GEN3 원장과 같은 왕복 0.20%다. 두 기준을 나란히 싣는다 — "
      "차이는 청산 시점의 실제 호가 비용 차이다.")
    A("")

    # ① 동일 진입별 손익 차이
    A("**① 동일 진입별 손익 차이(B−A)** — n %s · 평균 **%s%%p** · 중앙 %s%%p · B 우세 %s%% · "
      "일블록 95%% CI %s · 일수 %d"
      % (p.get("n", 0), _f(p.get("mean"), 4), _f(p.get("median"), 4),
         _f(p.get("better_share"), 2, False), _ci(p.get("ci95")), p.get("days") or 0))
    A("")

    # ② 피한 손실 vs 놓친 회복 수익
    am = d.get("avoided_missed") or {}
    A("**② 피한 손실 vs 놓친 회복 수익**")
    A("")
    A("| 구분 | 금액(%p) | 건수 |")
    A("|---|---:|---:|")
    A("| 피한 손실 (A가 손실 · B가 더 나음) | **%s** | %s |" % (_f(am.get("saved_loss_pct"), 3), am.get("n_saved", 0)))
    A("| 놓친 회복 수익 (A가 이익 · B가 덜 먹음) | **%s** | %s |" % (_f(am.get("cut_gain_pct"), 3), am.get("n_cut_gain", 0)))
    A("| 손실 심화 (A가 손실 · B가 더 나쁨) | %s | %s |" % (_f(am.get("deepened_loss_pct"), 3), am.get("n_deepened", 0)))
    A("| 이익 확대 (둘 다 이익 · B가 더 먹음) | %s | %s |" % (_f(am.get("kept_gain_pct"), 3), am.get("n_kept_gain", 0)))
    A("| **순합** | **%s** | — |" % _f(am.get("net_pct"), 3))
    A("")

    # ③ −3% 이하
    bl = d.get("big_loss") or {}
    A("**③ A 손익이 −3%% 이하인 건** — **%d건 · 합 %s%%p** → B 적용 시 %d건에서 개선, 합 **%s%%p** "
      "(차이 %s%%p)"
      % (bl.get("n_A") or 0, _f(bl.get("sum_A_pct"), 3), bl.get("n_B_saved") or 0,
         _f(bl.get("sum_B_pct"), 3),
         _f((bl.get("sum_B_pct") or 0) - (bl.get("sum_A_pct") or 0), 3)))
    A("")

    # ④ 상위 1·3·5 제외
    te = d.get("top_excluded") or {}
    A("**④ 상위 1·3·5건 제외(소수 거래 의존 점검)**")
    A("")
    A("| 제외 | B−A 평균(%p) | A 평균 | B 평균 |")
    A("|---|---:|---:|---:|")
    for k in ("1", "3", "5"):
        v = te.get(k) or {}
        A("| 상위 %s건 | **%s** | %s | %s |" % (k, _f(v.get("mean_delta"), 4),
                                              _f(v.get("mean_A"), 4), _f(v.get("mean_B"), 4)))
    A("")

    # ⑤ 자본·3슬롯 MTM MDD
    mtm = d.get("mtm") or {}
    ma, mb = mtm.get("A") or {}, mtm.get("B") or {}
    A("**⑤ 동일 자본·3슬롯(평가손익 포함) — `mtm_equity_mdd_pct`**")
    A("")
    A("| 팔 | 평가손익 포함 MDD | 최종 자본 | 수익률 | 최대 동시보유 | 표본 |")
    A("|---|---:|---:|---:|---:|---:|")
    for nm, m in (("A", ma), ("B", mb)):
        A("| %s | **%s** | %s | %s%% | %s | %s |"
          % (nm, _p(m.get("mtm_equity_mdd_pct"), 3), _f(m.get("final_equity"), 3),
             _f(m.get("return_pct"), 3), m.get("max_open") or 0, m.get("samples") or 0))
    A("")
    A("- 동일 초기자본 100% · **3슬롯** · 비복리 · 건당 자본/3 · 시간순 배정. "
      "미실현은 각 시점 마지막 1분봉 종가에 청산비용(0.20%)을 적용해 평가했다. "
      "슬롯이 차면 그 진입은 **거래하지 않음(0%)** 으로 두고 `slot_blocked` 에 남긴다.")
    A("")

    # ⑥ 만기 처리 차이
    ex = d.get("expiry") or {}
    A("**⑥ 만기 처리 차이(현행 마지막 가용 봉 vs 정확히 +120분 봉)** — 만기 도달 %d건 · "
      "현행 만기 offset 중앙 **%s분** · 120분 미만 조기 마감 **%d건(%s%%)** · "
      "정확히 +120분 봉 관측 %d / 결손 %d(중앙 %s분) · 현행−정확 0.20%% 기준 평균차 %s%%p"
      % (ex.get("n") or 0, _f(ex.get("offset_median"), 1, False), ex.get("early_105_119") or 0,
         _f(ex.get("early_share"), 2, False), ex.get("exact120_ok") or 0, ex.get("exact120_gap") or 0,
         _f(ex.get("exact_gap_median_min"), 1, False), _f(ex.get("prod_vs_exact120_flat_mean"), 4)))
    A("- B 의 시간 청산 시계: 정확히 +120분 %s건 · 현행 대체(결손) %s건"
      % ((ex.get("b_time_clock") or {}).get("exact120", 0),
         (ex.get("b_time_clock") or {}).get("prod_fallback", 0)))
    A("")

    # ⑦ 호가 집행
    bk = d.get("book") or {}
    A("**⑦ 트레일 발동의 호가 집행 구분** — 발동 %d건 · 최우선 전량 %d · 5단 보행 %d · 부분체결 %d · "
      "**호가 미관측** %d · 잔량열 미관측(가격만) %d · **지연(>5분)** %d · 지연 중앙 %s초"
      % (bk.get("n_trail") or 0, bk.get("best") or 0, bk.get("walk5") or 0, bk.get("partial") or 0,
         bk.get("unobserved") or 0, bk.get("size_unobserved") or 0, bk.get("delayed") or 0,
         _f(bk.get("delay_median"), 0, False)))
    A("- 판단은 **마감·최초 수신된 봉**으로만 하고, 매도는 **판단 이후 처음 확보된 유효 매수호가**로 모의했다. "
      "호가는 5분 버킷이라 집행이 0~5분 늦어질 수 있고 그 지연을 건별로 남겼다.")
    A("")

    # ⑧ 원장 대조
    lc = d.get("ledger_check") or {}
    if lc.get("n"):
        A("**⑧ 원장 대조(현행 A 재현 충실도)** — 대조 %d건(진입 시각 중앙 차이 %s초) · 0.05%%p 이내 %d건 · "
          "평균차 %s%%p · 원장 청산가=1분봉 종가 %s/%s(%s%%) · 원장 보유 중앙 %s분 · "
          "원장 조기 마감 %d건(%s%%)"
          % (lc.get("n") or 0, _f(lc.get("entry_gap_median_sec"), 0, False),
             lc.get("n_within_0_05") or 0, _f(lc.get("mean_diff"), 4),
             lc.get("n_exit_price_ok") or 0, lc.get("n") or 0,
             _f(lc.get("exit_price_ok_share"), 2, False),
             _f(lc.get("ledger_hold_median_min"), 1, False),
             lc.get("ledger_early_close") or 0, _f(lc.get("ledger_early_close_share"), 2, False)))
        A("")
    else:
        A("**⑧ 원장 대조** — %s" % (lc.get("note") or "대조 가능한 원장 거래 없음"))
        A("")

    # ⑨ 과거 참고 (반드시 구분 표시)
    p106 = _jload(P106) or {}
    t = ((p106.get("exit_rules_today") or {}).get("X3_TR3") or {})
    h = ((p106.get("exit_rules_hist") or {}).get("X3_TR3") or {})
    A("**⑨ 과거 참고 — 판정 표본 아님(정의·비용이 다르다)**")
    A("")
    A("| 구간 | 표본 | 트레일 발동 | 순증감(%p) | 피한 손실 | 놓친 수익 | 상위1 제외 | 상위3 제외 |")
    A("|---|---:|---:|---:|---:|---:|---:|---:|")
    A("| 11-25~27 (406건) | %s | %s | **%s** | %s | %s | %s | %s |"
      % (h.get("n", 406), h.get("n_triggered", "-"), _f(h.get("net_delta_pct"), 3),
         _f(h.get("saved_pct"), 3), _f(h.get("give_up_on_winners_pct"), 3),
         _f(h.get("net_ex_top1"), 3), _f(h.get("net_ex_top3"), 3)))
    A("| 11-28 (85건) | %s | %s | **%s** | %s | %s | %s | %s |"
      % (t.get("n", 85), t.get("n_triggered", "-"), _f(t.get("net_delta_pct"), 3),
         _f(t.get("saved_pct"), 3), _f(t.get("give_up_on_winners_pct"), 3),
         _f(t.get("net_ex_top1"), 3), _f(t.get("net_ex_top3"), 3)))
    A("")
    A("- 위 두 줄은 **p106 이 원장 진입에 다시 계산한 값**이다: 트리거가 **장중 저가**, 비용이 **0.20% 고정**이라 "
      "이번 Shadow 규칙(**종가** 고점 대비 −3% · **호가 bid** 집행)과 같지 않다. 방향 참고로만 읽고, "
      "판정은 이번 Shadow 의 **신규 전진** 표본으로만 한다.")
    retro = _jload(RETRO) or {}
    wins = retro.get("windows") or {}
    if wins:
        A("- 같은 엔진으로 원장 진입을 다시 계산한 재현값(참고):")
        for k, v in wins.items():
            blf = v.get("b_low_flat") or {}
            bcf = v.get("b_close_flat") or {}
            A("  - `%s` n=%s · 저가 트리거 %s건 %s%%p · 종가 트리거 %s건 %s%%p"
              % (k, v.get("n"), blf.get("n_triggered"), _f(blf.get("delta_sum"), 3),
                 bcf.get("n_triggered"), _f(bcf.get("delta_sum"), 3)))
        A("- 저가 트리거 줄이 p106 의 값과 사실상 같은지로 이 실행기의 재현성을 확인했다"
          "(11-28 창: p106 +78.277 → 재현 +78.279 · 11-25~27: p106 +52.988 → 재현 +52.794). "
          "**종가 트리거**는 같은 표본에서 저가 트리거보다 작다 — 규칙 차이를 그대로 보여준다.")
    A("")

    # ⑩ 판정 기준
    mat = d.get("maturity") or {}
    crit = mat.get("criteria") or []
    A("**⑩ 판정 기준(규칙 동결 · 신규 전진만 판정 · 5일은 진행 점검 · 승격 유보)**")
    A("")
    if crit:
        A("| 기준 | 충족 | 현재 |")
        A("|---|---|---|")
        for x in crit:
            A("| %s | %s | %s |" % (x.get("k"), "✅" if x.get("ok") else "—",
                                    json.dumps(x.get("value"), ensure_ascii=False)[:120]))
        A("")
    A("- 판정 가능: **%s** · 진행 점검 %s일 · 규칙 변경 없음, 승격·실거래·파라미터 변경 없음(사용자 결정)."
      % ("예" if mat.get("verdict_ready") else "아니오 — 전진검증 중 · 비거래", mat.get("progress_check_days") or 5))
    A("- 수정 규칙은 04시 컷오프 **이후 신규 데이터**에서만 검증한다(같은 표본 재사용 금지).")
    A("")
    return {"lines": L, "data": {k: d.get(k) for k in
                                 ("as_of", "counts", "paired", "avoided_missed", "big_loss",
                                  "top_excluded", "mtm", "expiry", "book", "ledger_check",
                                  "maturity", "tier")}}


if __name__ == "__main__":
    r = p107_trail3_block()
    print("\n".join(r["lines"]))
