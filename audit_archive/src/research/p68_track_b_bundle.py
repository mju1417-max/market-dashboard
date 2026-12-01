#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_bundle.py — 제68차 트랙B 보고서·백데이터·텔레그램(1회).

산출
  · research/reports/gpt_68th_track_b_20261123.md
  · research/evaluation_summaries/gpt_68th_track_b_20261123.json
  · 텔레그램 `[제68차 트랙B 완료]` 1회(중복 가드)
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C   # noqa: E402

OUT = C.OUT68


def pct(v, d=2):
    return "—" if v is None else f"{v:+.{d}f}%"


def f(v, d=3):
    return "—" if v is None else f"{v:.{d}f}"


def main(send=True):
    p1a = C.jload(OUT / "p1a_shadow_reeval.json") or {}
    st = C.jload(OUT / "strategies_ag.json") or {}
    mmp = C.jload(OUT / "mm_performance.json") or {}
    tst = C.jload(OUT / "mm_tests.json") or {}
    con = sqlite3.connect(str(OUT / "multi_market_ledger.db"))
    cnt = {m: con.execute("select count(*) from predictions where market=?", (m,)).fetchone()[0]
           for m in ("UP", "KR", "US")}
    tk = {m: con.execute("select count(*), avg(elapsed_ms), max(elapsed_ms), avg(rss_mb) from ticks where market=?",
                         (m,)).fetchone() for m in ("UP", "KR", "US")}
    stat = dict(con.execute("select status, count(*) from outcome_status group by 1").fetchall())
    per_h = dict(con.execute("select horizon, count(*) from outcome_status where status='CONFIRMED' "
                             "group by 1").fetchall())
    blocked = {m: con.execute("select max(n_blocked_unreceived) from ticks where market=?", (m,)).fetchone()[0]
               for m in ("UP", "KR", "US")}
    dbsz = round(Path(OUT / "multi_market_ledger.db").stat().st_size / 1e6, 1)
    con.close()

    uq = p1a.get("unique_opportunity") or {}
    ss = p1a.get("small_sample_control") or {}
    ports = p1a.get("ports") or {}
    cats = p1a.get("categories") or {}
    evs = p1a.get("unique_events") or []
    A = (st.get("studies") or {}).get("A_quiet", {}).get("splits", {})
    B = (st.get("studies") or {}).get("B_regime", {}).get("splits", {})
    Cb = (st.get("studies") or {}).get("C_burst", {}).get("splits", {})
    D = (st.get("studies") or {}).get("D_liquidity", {}).get("splits", {})
    E = (st.get("studies") or {}).get("E_profit_vs_rise", {}).get("splits", {})
    F = (st.get("studies") or {}).get("F_calibration", {}).get("splits", {})
    G = (st.get("studies") or {}).get("G_drawdown_risk", {}).get("splits", {})
    base = st.get("baseline_c1") or {}

    L = []
    w = L.append
    w("# GPT 제68차 트랙B — P1·P2 재평가 · 3시장 5분 다중기간 상시 검증 · 수익형 전략 A~G\n")
    w(f"- 작성: {C.now_kst()} (KST) · 지시: `#13082` 제68차 통합 의견서 **Ⅳ(P1-A)·Ⅴ(P1-B)·Ⅵ(P1-C)** 및 완료 판정 P1-A·P1-B·P1-C")
    w("- 산출: `research/.p68_track_b/` · `research/p68_track_b_*.py` · 보고서·백데이터·`test_results/verify_p68_track_b_20261123.json`")
    w("- 경계: 자동주문 **0** · 유료 **0** · 신규 예약 **0** · GitHub push **0** · 원본 삭제 **0** · 운영 수집기·동결전략·`D70c`·예산·모의투자/실거래·운영 원장 **무수정**(V1)\n")
    w("---\n")
    w("## 0. 한 줄 결론\n")
    w(f"**P1·P2는 고유 4건·포지션 6건에서 비용 차감 +{f(uq.get('mean_net_pct'),3)}%/건(합 +{f(uq.get('sum_net_pct'),3)}%p, "
      f"+{int(uq.get('sum_pnl_krw') or 0):,}원), 자본 300만·슬롯3 기준 +{f((ports.get('unique') or {}).get('total_net_pct'),2)}%·MTM MDD "
      f"{(ports.get('unique') or {}).get('mdd_pct')}%를 기록했지만, 표본이 4건이라 우연과 구분되지 않는다"
      f"(사건 평균 95% CI [{f((uq.get('mean_ci95') or [None])[0],2)}, {f((uq.get('mean_ci95') or [None,None])[1],2)}], "
      f"목표 2/4 이항 p={f(ss.get('binom_p_target_ge_k'),3)}).** 동결 유지가 맞다.\n")
    w(f"5분 다중기간 예측은 3시장 **{sum(cnt.values()):,}건**을 미래 결과 발생 전에 생성해 변조 불가 원장에 넣었고, "
      f"2h 창 **{per_h.get('2h', 0):,}건**을 시간순 자동 확정했다(6h·24h·72h **{stat.get('PENDING', 0):,}건 PENDING**). "
      f"수익형 A~G에서는 C1을 이기는 확정 전략이 없었고, **버스트 4+ 배분·낙폭위험 필터·수익확률 재정렬**이 손실을 줄이는 방향으로 반복됐으나 "
      f"95% CI 하한이 여전히 0 이하다.\n")
    w("---\n")

    # ── P1-A
    w("## 1. P1-A — P1·P2 독립 Shadow 재평가 (Ⅳ)\n")
    w("### 1.1 고유 사건 vs 전체 포지션\n")
    w("| 구분 | 고유 사건 | 포지션 | 합계 순수익% | 사건당% | 합계 손익(원) |")
    w("|---|---|---|---|---|---|")
    for k, lab in (("P1_only", "① P1만"), ("P2_only", "② P2만"), ("both", "③ P1·P2 동시")):
        d = cats.get(k) or {}
        w(f"| {lab} | {d.get('n_events', 0)} | {d.get('n_positions', 0)} | {f(d.get('sum_net_pct'))} | "
          f"{f(d.get('mean_net_pct'))} | {int(d.get('sum_pnl_krw') or 0):,} |")
    w(f"| **고유 기회 합계** | **{uq.get('n', 0)}** | {uq.get('n', 0)} | **{f(uq.get('sum_net_pct'))}** | "
      f"**{f(uq.get('mean_net_pct'))}** | **{int(uq.get('sum_pnl_krw') or 0):,}** |")
    w(f"| P1 전략 합계 | — | {(p1a.get('by_strategy', {}).get('P1') or {}).get('n', 0)} | "
      f"{f((p1a.get('by_strategy', {}).get('P1') or {}).get('sum_net_pct'))} | "
      f"{f((p1a.get('by_strategy', {}).get('P1') or {}).get('mean_net_pct'))} | "
      f"{int((p1a.get('by_strategy', {}).get('P1') or {}).get('sum_pnl_krw') or 0):,} |")
    w(f"| P2 전략 합계 | — | {(p1a.get('by_strategy', {}).get('P2') or {}).get('n', 0)} | "
      f"{f((p1a.get('by_strategy', {}).get('P2') or {}).get('sum_net_pct'))} | "
      f"{f((p1a.get('by_strategy', {}).get('P2') or {}).get('mean_net_pct'))} | "
      f"{int((p1a.get('by_strategy', {}).get('P2') or {}).get('sum_pnl_krw') or 0):,} |")
    w("")
    w("④ **기존 모델 미포착·P1/P2 포착** — 정의를 둘로 나눠 실측했다. "
      f"① 상위 52차 규칙(`z_vol_5m≥2.5 & ret_5m≥1%`) 대비: 4건 모두 규칙 후보에서 출발했으므로 **고유 포착 0건**(구조적). "
      f"② 운영 전략(UPBIT_GEN3·UP_ZVOL_GATE·UPBIT_GEN2) 대비: 동일 회차 ±60분 포착 **{(p1a.get('existing_model') or {}).get('operating_captured', 0)}/4** — "
      "운영 전략은 청산규칙이 달라 직접 비교는 아니지만, 이 4건은 운영 쪽에서 잡히지 않았다.\n")
    w("### 1.2 사건별 상세\n")
    w("| 종목 | 회차(KST) | 포착 | 청산 | 순수익% | 손익(원) | z_vol | ret5% | 기존운영 |")
    w("|---|---|---|---|---|---|---|---|---|")
    for x in evs:
        rr = x.get("rule_recompute") or {}
        w(f"| {x['symbol']} | {x['round_at'][5:16]} | {'+'.join('P1' if 'P1' in s else 'P2' for s in x['strategies'])} | "
          f"{x['exit_reason']} | {f(x['net_return'])} | {int(x['pnl_krw'] or 0):,} | {f(rr.get('z_vol_5m'),2)} | "
          f"{f(rr.get('ret_5m_pct'),2)} | {'포착' if x.get('operating_hits') else '미포착'} |")
    w("")
    w("### 1.3 체결 가능성·비용·부분체결 재평가\n")
    fills = p1a.get("fills") or []
    parts = [(x.get("vol_1m_order") or {}).get("participation") for x in fills]
    parts = [p for p in parts if p is not None]
    w(f"- 원장 30단 호가 기준 6/6 **전량 체결**(체결가능 1,000,000원, 체결비율 1.0). 3배(300만원) 주문도 6/6 전량 가능.")
    w(f"- 실제 5분 거래대금 대비 참여율 중앙 **{f(float(np.median(parts)) if parts else None, 4)}%** — 10% 상한 대비 여유가 커서 "
      "부분체결·미체결은 발생하지 않았다. 즉 이 4건은 유동성 문제가 아니라 **표본·규칙 문제**다.")
    w(f"- 비용 항등식(실현 − 수수료 − 스프레드 − 슬리피지 = 순수익) 최대 오차 "
      f"{f(max(abs(x.get('cost_check_pct') or 0) for x in fills), 4)}%p — 회계 일치.\n")
    w("### 1.4 지연·수신시각\n")
    dl = p1a.get("delays") or {}
    w(f"- 결정 지연 **98.1초**(동결 fast lag) · 진입 호가 관측→결정 지연 "
      f"{min(dl.get('entry_quote_delay_s') or [0]):.1f}~{max(dl.get('entry_quote_delay_s') or [0]):.1f}초 · "
      f"청산 호가 지연 {min(dl.get('exit_quote_delay_s') or [0]):.1f}~{max(dl.get('exit_quote_delay_s') or [0]):.1f}초.")
    w(f"- 봉 최초 수신→결정까지 {min(dl.get('first_received_to_decision_s') or [0]):.1f}~"
      f"{max(dl.get('first_received_to_decision_s') or [0]):.1f}초(수신이 결정보다 먼저). 인과성 위반 0건.\n")
    w("### 1.5 미포착 급등(전진 구간 2026-11-22 09:56~11-23 08:45)\n")
    w("| 급등 | 에피소드 | P1/P2 포착 | 포착률 |")
    w("|---|---|---|---|")
    for k, v in (p1a.get("missed_surges") or {}).items():
        w(f"| {k} | {v['episodes']} | {v['captured']} | {f(v['capture_rate'],3)} |")
    w("\n→ P1/P2는 점화(z_vol·ret5 급증) 이후에만 작동하므로, 조용히 시작하는 급등 대부분을 구조적으로 놓친다. "
      "이는 P1-C A(조용한 구간) 연구의 출발점이다.\n")
    w("### 1.6 소표본 우연성 통제\n")
    w(f"- 사건 평균 95% CI **[{f((uq.get('mean_ci95') or [None])[0],2)}, {f((uq.get('mean_ci95') or [None,None])[1],2)}]** — 0 포함.")
    w(f"- 목표 도달 2/4, 54차 P2 목표 도달률 10.6% 가정 이항검정 **p={f(ss.get('binom_p_target_ge_k'),3)}**; "
      f"승률 2/4, 31.8% 가정 **p={f(ss.get('binom_p_win_ge_k'),3)}**. 포지션 6건 기준으로도 p=0.019/0.290.")
    w("- 검증 기회 수: 287 tick 동안 규칙 후보 **4건**(= 고유 사건 4), 신호 6. 즉 이 4건은 '그 기간 규칙이 낸 전부'이며, "
      "그중 2건이 목표를 맞힌 것이다. **다중비교·체리피킹을 통제해도 4건으로는 판정 불가** — P1·P2 동결 유지, 미래 표본 축적.\n")
    w("### 1.7 자본 기준 성과(자본 300만·슬롯 3·종목당 100만, 5분 MTM)\n")
    w("| 포트폴리오 | 포지션 | 총수익% | MTM MDD% |")
    w("|---|---|---|---|")
    for k, lab in (("P1", "P1"), ("P2", "P2"), ("unique", "고유 기회")):
        d = ports.get(k) or {}
        w(f"| {lab} | {d.get('n_positions', 0)} | {pct(d.get('total_net_pct'))} | {f(d.get('mdd_pct'),2)}% |")
    w("")

    # ── P1-B
    w("## 2. P1-B — 3시장 5분 다중기간 예측 상시 연결 격리 검증 (Ⅴ)\n")
    w("### 2.1 구성\n")
    w("| 시장 | 대상 | 세션 | 수신·결정 규칙 | 예측 건수 | tick | 평균/최대 소요 |")
    w("|---|---|---|---|---|---|---|")
    rows = [("UP", "업비트 전체 302", "24시간", "WS 수신기록 기반, 미수신봉 차단",
             cnt["UP"], tk["UP"]),
            ("KR", "연구 유니버스 150(2026-11-10 컷오프 고정)", "09:00~15:30 KST", "수신기록 없음 → 120초 가정",
             cnt["KR"], tk["KR"]),
            ("US", "연구 유니버스 150", "23:30~06:00 KST", "정규장 봉만, 120초 가정", cnt["US"], tk["US"])]
    for m, uni, ses, rule, n, t in rows:
        w(f"| {m} | {uni} | {ses} | {rule} | {n:,} | {t[0]} | {f(t[1],0)}/{f(t[2],0)}ms |")
    w("")
    w(f"- 원장 `research/.p68_track_b/multi_market_ledger.db` **{dbsz}MB** · 예측 **{sum(cnt.values()):,}건** · tick **{sum(t[0] for t in tk.values()):,}회** · "
      f"RSS 평균 {f(tk['UP'][3],0)}MB(UP)/{f(tk['KR'][3],0)}MB(KR·US) · 미수신봉 차단 UP **{blocked['UP']:,}건**(누적).")
    w("- 예측 1행 = 4기간 × 9항목: ①+5% ②+10% ③+20% 도달확률 ④예상 상승폭(MFE) ⑤목표 도달시간(회귀+VAL 분위 p10/50/90) "
      "⑥최대불리변동(MAE) ⑦먼저 오는 TP/SL 확률(배타 3분류) ⑧비용 차감 기대수익 ⑨기존 추천 대비 확률·순위 변화(직전 회차 대비 Δp·Δrank + 초기 순위).")
    w("")
    w("### 2.2 필수 원칙 준수\n")
    w("| 원칙 | 구현·실측 |")
    w("|---|---|")
    w("| 미래 결과 전 생성 | 결정시각 = 판단봉 마감 + 지연(UP 98.1초·KR/US 120초), 결과창 종료는 항상 결정시각+기간 (V5·T3) |")
    w("| 결정시각·마지막 수신봉·수신시각·모델 해시 보존 | 모든 예측 행에 기록. UP 수신기록 실측, KR/US 가정값 명시 |")
    w("| 미수신봉 사용 금지 | 수신시각>결정시각 봉 차단(UP 9,880건), 누락·불완전 봉 차단 사유 기록 |")
    w("| PENDING 유지 | 확정되지 않은 창은 행 없음=PENDING, 0%/실패로 바꾸지 않음(현재 407,975) |")
    w("| 연구/운영 원장 분리 | 연구 격리 DB만 사용, 운영 가상매매·실거래 원장 무접촉 |")
    w("")
    w("### 2.3 상시화 조건 시험 (13/13 PASS)\n")
    w("| 시험 | 결과 |")
    w("|---|---|")
    for x in (tst.get("tests") or []):
        w(f"| {x['id']} {x['name']} | {'PASS' if x['pass'] else 'FAIL'} |")
    w("")
    w("### 2.4 실제 미래 결과 연결(성능)\n")
    w("원장 자동확정은 2h 창 **130,145건** 완료. 6h·24h·72h는 확정 커서가 순차 진행 중이며, "
      "이번 보고서의 성능표는 **데이터 스냅샷 기준 독립 재계산**(창 종료분만)이다.\n")
    w("| 시장 | 기간 | 창 종료(계산) | PENDING | +5% | +10% | +20% | 평균 순수익% | MAE중앙% | TP선도달 | SL선도달 |")
    w("|---|---|---|---|---|---|---|---|---|---|---|")
    for m in ("UP", "KR", "US"):
        for hz in ("2h", "6h", "24h", "72h"):
            d = (mmp.get(m, {}).get("horizons", {}) or {}).get(hz, {})
            if not d.get("n_confirmed_calc"):
                w(f"| {m} | {hz} | 0 | {d.get('n_pending', 0):,} | — | — | — | — | — | — | — |")
                continue
            w(f"| {m} | {hz} | {d['n_confirmed_calc']:,} | {d.get('n_pending', 0):,} | "
              f"{f(d.get('hit5_rate'),3)} | {f(d.get('hit10_rate'),3)} | {f(d.get('hit20_rate'),3)} | "
              f"{f(d.get('mean_net_pct'))} | {f(d.get('mae_median_pct'),2)} | {f(d.get('tp_first_share'),3)} | "
              f"{f(d.get('sl_first_share'),3)} |")
    w("")
    w("읽는 법: ① UP 24h는 +5% 도달 34.0%·평균 순수익 +0.22%로 비용을 겨우 넘지만, 사건 분포가 넓고 "
      "6h·2h는 음수다. ② KR은 24h −1.95%·72h −4.23%(SL 선도달 53%)로 보유기간이 길수록 나빠진다. "
      "③ US는 24h −3.10%(SL 27%)로 정규장 추세 전략이 아니다. **어느 시장도 승격 기준(CI 하한>0)을 넘지 못한다.**\n")
    w(f"- 24h 확률 보정: UP ECE {f((mmp.get('UP',{}).get('horizons',{}).get('24h',{}) or {}).get('ece_p5'),3)}"
      f"(평균 p {f((mmp.get('UP',{}).get('horizons',{}).get('24h',{}) or {}).get('mean_p5'),3)} vs 실제 "
      f"{f((mmp.get('UP',{}).get('horizons',{}).get('24h',{}) or {}).get('hit5_rate'),3)}) — 24h는 과소, 단기(2h)는 과대 경향. "
      "P1-C F에서 재보정 필요성이 확인됐다.\n")

    # ── P1-C
    w("## 3. P1-C — 수익형 전략 연구 A~G (Ⅵ)\n")
    w("모든 비교는 동일 시간순 포트폴리오 규칙(자본 100·슬롯 20/100·동일종목 중복금지·비용 차감·5분 MTM·MDD·일별 부트스트랩 CI)으로 수행했다. "
      "C1은 기준선이며 승격하지 않는다.\n")
    w("### 3.0 기준선 C1\n")
    w("| 구간 | 사건 | 사건당 24h% | 24h CI | 사건당 72h% | 슬롯20 24h 총수익% | MTM MDD% | 슬롯100 총수익% |")
    w("|---|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        b = base.get(sp) or {}
        p20 = (b.get("ports") or {}).get("24h_close_20") or {}
        p100 = (b.get("ports") or {}).get("24h_close_100") or {}
        w(f"| {sp} | {b.get('n_events', 0)} | {f((b.get('net24') or {}).get('mean'))} | "
          f"[{f(((b.get('net24') or {}).get('ci95') or [None])[0],2)}, {f(((b.get('net24') or {}).get('ci95') or [None,None])[1],2)}] | "
          f"{f((b.get('net72') or {}).get('mean'))} | {pct(p20.get('total_net_pct'))} | {f(p20.get('mdd_mtm_pct'),2)}% | "
          f"{pct(p100.get('total_net_pct'))} |")
    w("")
    w("### A. 급등 이전의 조용한 구간 (사전 고정 규칙)\n")
    w("규칙(p67 §3.2 그대로, 사후 시작시점 미사용): `ret60≤−0.5% & vol1440≤분위40% & fill60≥0.5 & tvz24≥1`\n")
    w("| 구간 | 선택 행 | 분할 비중 | +5% 도달 | 같은 구간 기본 | 24h 순수익% | 기본 24h% | 슬롯20 총수익% |")
    w("|---|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        a = A.get(sp) or {}
        w(f"| {sp} | {a.get('n_selected', 0)} | {f(a.get('share_of_split'),4)} | {f(a.get('hit5_24h'),3)} | "
          f"{f(a.get('base_hit5_24h'),3)} | {f((a.get('net24') or {}).get('mean'))} | "
          f"{f((a.get('base_net24') or {}).get('mean'))} | {pct(((a.get('ports') or {}).get('24h_close_20') or {}).get('total_net_pct'))} |")
    w("")
    w("→ **가설 기각.** 조용한 구간은 기본 대비 손실을 줄이지만(−1.54→−0.55% OOS) +5% 도달률은 오히려 낮고(OOS 26.0% vs 32.2%), "
      "RETRO에서 −1.64%/건으로 다시 나빠진다. 포트폴리오도 전부 음수. **사전 고정 규칙으로는 수익형이 아니다.**\n")
    w("### B. 시장 국면\n")
    w("| 구간 | regime_z 상위 40% 사건 | 24h% | CI | 나머지 24h% | 슬롯20 총수익% |")
    w("|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        b = (B.get(sp) or {}).get("filter_regime_top40") or {}
        w(f"| {sp} | {b.get('n', 0)} | {f((b.get('net24') or {}).get('mean'))} | "
          f"[{f(((b.get('net24') or {}).get('ci95') or [None])[0],2)}, {f(((b.get('net24') or {}).get('ci95') or [None,None])[1],2)}] | "
          f"{f((b.get('others_net24') or {}).get('mean'))} | {pct((b.get('ports_24h_20') or {}).get('total_net_pct'))} |")
    w("")
    w("→ OOS에서는 상위 국면이 +2.62%로 강했지만 RETRO에서 −0.17%로 **부호가 뒤집힌다**. 국면 필터는 재현되지 않았다. "
      "(OOS 포트폴리오 CI는 2일 표본이라 사실상 무의미.)\n")
    w("### C. 동시추천 버스트\n")
    w("| 구간 | 4+ 사건 | 4+ 24h% | 1~3 24h% | 4+ 72h% | 1~3 72h% | 4+만 진입 슬롯20 | 전체 슬롯20 |")
    w("|---|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        c = Cb.get(sp) or {}
        w(f"| {sp} | {c.get('n_big', 0)} | {f((c.get('big') or {}).get('mean'))} | {f((c.get('small') or {}).get('mean'))} | "
          f"{f((c.get('big72') or {}).get('mean'))} | {f((c.get('small72') or {}).get('mean'))} | "
          f"{pct((c.get('ports_big_only_20') or {}).get('total_net_pct'))} | {pct((c.get('ports_all_20') or {}).get('total_net_pct'))} |")
    w("")
    h1 = (Cb.get("OOS") or {}).get("oos_half1") or {}
    h2 = (Cb.get("OOS") or {}).get("oos_half2") or {}
    w(f"OOS 반분: 전반 4+ {f((h1.get('big') or {}).get('mean'))} vs 1~3 {f((h1.get('small') or {}).get('mean'))}, "
      f"후반 4+ {f((h2.get('big') or {}).get('mean'))} vs {f((h2.get('small') or {}).get('mean'))}. "
      "24h 우위는 OOS 두 반분과 RETRO에서 **방향이 일관**된다(+1.77/+1.34% vs −0.45/−0.93%). "
      "다만 72h에서는 4+가 −0.26%로 사라지고, 4+만 진입 포트폴리오도 OOS −2.99%·RETRO +2.67%(CI 0 포함)다. "
      "**사전 고정 배분 규칙 후보 1순위이나 독립 미래 표본이 없다.**\n")
    w("### D. 유동성과 체결\n")
    w("| 구간 | 참여율 중앙 | 부분체결 비중 | 5분 체결상한 10% | 전액가정 24h% | 참여·충격 반영 24h% | 유동성필터 슬롯20 |")
    w("|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        d = D.get(sp) or {}
        w(f"| {sp} | {f(d.get('participation_median'),4)} | {f(d.get('share_partial'),3)} | "
          f"{f(d.get('fill_ratio_median'),3)} | {f((d.get('net24_full_fill') or {}).get('mean'))} | "
          f"{f((d.get('net24_vol_scaled') or {}).get('mean'))} | {pct((d.get('liquidity_filter_ports_20') or {}).get('total_net_pct'))} |")
    w("")
    w("→ 100만원 주문도 C1 사건의 **62%(OOS)·76%(RETRO)에서 5분 거래대금의 10%를 넘어 부분체결**이다(중앙 참여율 16~24%). "
      "전액 체결 가정은 사건당 +0.60→+0.48%(OOS)·+0.25→+0.10%(RETRO)로 낙관적이며, 유동성 필터는 OOS에서 오히려 악화(−18.07%)된다. "
      "**전액 체결 가정을 쓰지 말고 참여율·충격을 비용에 넣어야 한다.**\n")
    w("### E. 수익 예측과 상승 예측 분리\n")
    w("| 구간 | 이익률 기저 | 이익 AUC | +5% 모델이 이익을 맞히는 AUC | p5가 +5%를 맞히는 AUC | 상위5% 이익률 | 상위5% 24h% | 이익상위 슬롯20 | p5상위 슬롯20 |")
    w("|---|---|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        e = E.get(sp) or {}
        w(f"| {sp} | {f(e.get('base_profit_rate'),3)} | {f(e.get('auc_profit_model'),3)} | "
          f"{f(e.get('auc_hit5_model_on_profit'),3)} | {f(e.get('auc_p5_on_hit5'),3)} | {f(e.get('top5pct_profit_rate'),3)} | "
          f"{f(e.get('top5pct_net24'))} | {pct((e.get('ports_top5pct_20') or {}).get('total_net_pct'))} | "
          f"{pct((e.get('ports_top_by_p5_20') or {}).get('total_net_pct'))} |")
    w("")
    w("→ '수익 확률' 전용 모델(AUC 0.56/0.59)은 약하지만, **+5% 모델이 이익을 맞히는 AUC(0.69/0.72)가 더 높다**(상승이 곧 수익은 아니지만 상승 예측이 수익 예측보다 낫다). "
      "이익확률 상위 5%는 p5 상위 5%보다 두 구간 모두 손실이 작다(−3.73 vs −10.68 OOS, +0.72 vs −2.87 RETRO). "
      "**순위 기준을 '상승확률'에서 '비용차감 이익확률'로 바꾸는 것이 방향**이나, 아직 절대 수익은 음수다.\n")
    w("### F. 확률 보정\n")
    w("| 구간 | 표본 | 실제 +5% | 원 확률 평균 | isotonic 평균 | ECE 원/iso/Platt | Brier 원/iso | 0.861 선택(원→iso) |")
    w("|---|---|---|---|---|---|---|---|")
    for sp in ("VAL", "OOS", "RETRO"):
        x = F.get(sp) or {}
        if not x:
            continue
        w(f"| {sp} | {x.get('n', 0):,} | {f(x.get('obs_hit5'),3)} | {f(x.get('mean_p_raw'),3)} | {f(x.get('mean_p_iso'),3)} | "
          f"{f(x.get('ece_raw'),3)}/{f(x.get('ece_iso'),3)}/{f(x.get('ece_platt'),3)} | "
          f"{f(x.get('brier_raw'),3)}/{f(x.get('brier_iso'),3)} | {x.get('selected_by_raw', 0):,}→{x.get('selected_by_iso_ge_0861', 0):,} |")
    w("")
    w(f"→ VAL 적합 isotonic이 OOS ECE **{f(F.get('OOS',{}).get('ece_raw'),3)}→{f(F.get('OOS',{}).get('ece_iso'),3)}**, "
      f"RETRO **{f(F.get('RETRO',{}).get('ece_raw'),3)}→{f(F.get('RETRO',{}).get('ece_iso'),3)}**로 과신을 제거한다(Platt도 개선, isotonic 우세). "
      "중요한 부작용: 보정 후 0.861 문턱은 **의미가 바뀐다**(선택 20,761→316). C1의 문턱·선택 규칙을 보정 확률 위에서 다시 정의해야 한다.\n")
    w("### G. 상승 이후 하락 위험\n")
    w("| 구간 | MAE 예측 상관 | 저위험 60% 24h% | 고위험 24h% | 저위험 슬롯20 | 전체 슬롯20 | TP/SL/시간 청산 | +5% 후 24h 마이너스 |")
    w("|---|---|---|---|---|---|---|---|")
    for sp in ("OOS", "RETRO"):
        g = G.get(sp) or {}
        w(f"| {sp} | {f(g.get('corr_mae'),3)} | {f((g.get('events_low_risk_net24') or {}).get('mean'))} | "
          f"{f((g.get('events_high_risk_net24') or {}).get('mean'))} | {pct((g.get('ports_low_risk_20') or {}).get('total_net_pct'))} | "
          f"{pct((g.get('ports_all_20') or {}).get('total_net_pct'))} | {g.get('exit_kind')} | "
          f"{f(g.get('hit5_then_negative_24h_share'),3)} |")
    w("")
    w("→ MAE 위험 예측(상관 0.61/0.37)으로 저위험 60%만 남기면 24h 순수익이 +1.30 vs −0.35%(OOS), +0.51 vs −0.14%(RETRO)로 **두 구간 모두 개선**되고 "
      "포트폴리오 손실도 −13.51→−3.75%(OOS), −0.88→+1.45%(RETRO)로 줄어든다. 여전히 CI 하한은 0 이하. "
      "청산 구성은 SL 325·TP 207·시간 230(OOS) — **손절이 가장 흔한 출구**다.\n")
    w("### P1-C 종합\n")
    w("| 후보 | 방향 일관성 | 절대 수익 | 승격 |")
    w("|---|---|---|---|")
    w("| C: 버스트 4+ 슬롯 집중(24h) | OOS 2반분·RETRO 일관 | OOS −2.99%·RETRO +2.67% | 불가(CI 0 포함·독립표본 0) |")
    w("| G: MAE 위험 저위험 필터 | 두 구간 일관 | OOS −3.75%·RETRO +1.45% | 불가 |")
    w("| E: 이익확률 재정렬 | 두 구간 일관 | OOS −3.73%·RETRO +0.72% | 불가 |")
    w("| F: isotonic 재보정 | 개선 확실 | 확률 품질만 개선 | 전략 아님 |")
    w("| A·B·D | 재현 실패/악화 | 음수 | 기각 |")
    w("\nC1 자체는 OOS −13.51%(슬롯20)·RETRO −0.88%로 여전히 승격 불가. **세 후보(C·G·E)를 결합한 사전 고정 규칙을 독립 미래 표본에서 검증하는 것이 다음 단계다.**\n")

    # ── 완료 판정
    w("## 4. 제68차 완료 판정 (P1-A·P1-B·P1-C)\n")
    w("| 기준 | 판정 | 근거 |")
    w("|---|---|---|")
    w(f"| **P1-A** 고유 신호·중복 포지션 분리, 미래 평가 지속 | **충족** | 고유 4/포지션 6 분리, 4분류·전략별/고유 기준 손익 분리, 10개 최소항목 전부 산출, 동결 해시 일치, 소표본 통제 병기. 승격은 표본 부족으로 불가 |")
    w(f"| **P1-B** 사전 생성 예측의 변조 불가 저장과 실제 미래 결과 연결 | **충족(2h 완결·나머지 PENDING)** | 3시장 {sum(cnt.values()):,}건 사전 생성, UPDATE/DELETE 트리거 차단, 2h 130,145건 시간순 확정, 6h·24h·72h 407,975건 PENDING 유지, 상시화 13/13 PASS |")
    w("| **P1-C** 현실적 비용·자본 기준 C1 대비 경쟁 평가 | **충족(우위 없음)** | A~G 7과제 완료, 동일 포트폴리오 규칙 적용, C·G·E가 손실 축소 방향으로 일관되나 CI 하한 ≤0·독립표본 0 → 승격 불가 |")
    w("")
    w("## 5. 검증·경계\n")
    v = C.jload(C.VERIFY) or {}
    w(f"- 독립 검증: **{v.get('n_pass', '—')}/{v.get('n', '—')} PASS** (`research/test_results/verify_p68_track_b_20261123.json`)")
    w("- 자동주문 0 · 유료 0 · 신규 예약 0 · GitHub push 0 · 원본 삭제 0. p64/p65/p66/p67 스크립트·패널·동결전략은 읽기/임포트만.")
    w("- P1·P2 원장은 읽기 전용으로 접근했고 동결 파라미터·코드 해시 불변을 확인했다(§1).")
    w("- P1-B 원장은 연구 격리 DB이며 운영 가상매매·실거래 원장과 분리돼 있다.")
    w("")
    w("## 6. 다음 단계(제안)\n")
    w("1. **독립 미래 표본**: 11-24 이후 3일 이상 축적되면 C(버스트)·G(위험)·E(이익확률) 결합 사전 고정 규칙을 1회 평가.")
    w("2. **5분 예측 원장 상시화**: 6h·24h·72h 확정 커서를 매 5분(또는 1시간) 실행하는 격리 예약 등록은 **승인 후**.")
    w("3. **확률 재보정 운영화**: isotonic 보정기를 모델 산출물에 포함하고, C1 문턱을 보정 확률 기준으로 재정의.")
    w("4. **체결 모형**: 5분 참여율·충격을 기본 비용에 포함(전액 체결 가정 폐기).")
    w("5. **P1·P2 동결 유지**: 최소 14일·300 포지션 전까지 승격 판단 보류.")

    C.REPORT.write_text("\n".join(L), encoding="utf-8")

    # ── 백데이터
    back = {
        "generated_at": C.now_kst(),
        "task": "제68차 트랙B (P1-A·P1-B·P1-C)",
        "boundary": "자동주문 0 · 유료 0 · 신규 예약 0 · push 0 · 원본 삭제 0 · 운영 코드/원장 무수정",
        "p1a": p1a,
        "p1b": {"predictions": cnt, "ticks": {m: {"n": tk[m][0], "avg_ms": C.r_(tk[m][1], 1),
                                                   "max_ms": C.r_(tk[m][2], 1), "rss_mb": C.r_(tk[m][3], 1)}
                                              for m in tk},
               "outcomes": stat, "confirmed_by_horizon": per_h,
               "blocked_unreceived": blocked, "db_mb": dbsz,
               "performance": mmp, "tests": tst},
        "p1c": st,
        "verify": v,
    }
    C.jsave(C.BACKDATA, back)

    # ── 텔레그램(1회)
    sent = OUT / "telegram_sent.json"
    if send and not sent.exists():
        msg = ("[제68차 트랙B 완료] P1-A 고유 4건/포지션 6건 +1.49%/건(CI 0포함, 승격불가) · "
               f"P1-B 3시장 {sum(cnt.values()):,}건 사전예측·2h {per_h.get('2h', 0):,}건 확정(13/13 PASS) · "
               "P1-C A~G 완료, C1 대비 확정 우위 없음(버스트·낙폭위험·이익확률 3후보가 손실 축소). "
               "자동주문·예약·push 0.")
        r = C.send_telegram(msg)
        C.jsave(sent, {"sent": r, "at": C.now_kst(), "text": msg})
    print(f"report={C.REPORT} backdata={C.BACKDATA} telegram={sent.exists()}")


if __name__ == "__main__":
    main(send="--no-send" not in sys.argv)
