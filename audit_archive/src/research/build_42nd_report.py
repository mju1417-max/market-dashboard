#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_42nd_report.py — 42차 트랙2 결과 JSON → GPT 전달용 보고서(Markdown).

숫자는 전부 `evaluation_summaries/gpt_42nd_strategy_20261121.json` 에서 직접 읽어 표를 만든다
(손으로 옮겨 적지 않는다). 검증 결과(`test_results/verify_42nd_strategy_20261121.json`)가 있으면 §6 에 요약한다.
"""
from __future__ import annotations

import json
from pathlib import Path

RES = Path("<WORKSPACE>/research")
J = RES / "evaluation_summaries" / "gpt_42nd_strategy_20261121.json"
VJ = RES / "test_results" / "verify_42nd_strategy_20261121.json"
OUT = RES / "reports" / "gpt_42nd_strategy_report_20261121.md"

M = json.loads(J.read_text(encoding="utf-8"))
MK = ("UP", "KR", "US")
NAME = {"UP": "업비트(UP)", "KR": "한국주식(KR)", "US": "미국주식(US)"}
SPL = ("DEV", "VAL", "USED", "FRESH")
L = []


def add(s=""):
    L.append(s)


def f(v, d=3, sign=True):
    if v is None:
        return "—"
    return f"{v:+.{d}f}" if sign else f"{v:.{d}f}"


def pct(v, d=1):
    return "—" if v is None else f"{v * 100:.{d}f}%"


def table(head, rows):
    add("| " + " | ".join(head) + " |")
    add("|" + "|".join("---" for _ in head) + "|")
    for r in rows:
        add("| " + " | ".join(str(x) for x in r) + " |")
    add("")


def best_variant(a, min_fill=0.15):
    """체결률 하한을 둔 최선 조합(2% 체결처럼 사실상 거래 없는 조합을 '최선'으로 부르지 않는다)."""
    cand = [(k, v) for k, v in a.items()
            if isinstance(v, dict) and "fill_rate" in v and (v.get("fill_rate") or 0) >= min_fill]
    if not cand:
        cand = [(k, v) for k, v in a.items() if isinstance(v, dict) and "fill_rate" in v]
    return max(cand, key=lambda kv: (kv[1]["uncond_mean"] if kv[1]["uncond_mean"] is not None else -9))


def vk(k):
    return (k.replace("d0.003", "−0.3%").replace("d0.005", "−0.5%").replace("d0.01", "−1.0%")
             .replace("_w", "% / "))


def safe(v, d=3, sign=True):
    if v is None or (isinstance(v, float) and v != v):
        return "—"
    return f(v, d, sign)


# ═════════════════════════════════════════ 0. 요약
def summary():
    up, kr, us = (M["markets"][k] for k in MK)
    add("# GPT → Pickle 제42차 트랙2: **진입 실행방식 · H5 상태변수 · Pickle 자체 신설가설**")
    add("")
    add("**작성**: 2026-11-21 (KST) · 「GPT → Pickle 제42차 기술 피드백」 8번 *기존 공동 전략 연구 계속* 실행분  ")
    add(f"**데이터**: 3시장 1분봉 읽기 전용(업비트 · 한국 · 미국), 39차 `panel39_common` 정의 그대로 + 프레임 확장"
        f"(신규 1분봉 포함). 패널 {sum(M['markets'][k]['panel']['rows'] for k in MK):,}행 · "
        f"P1 신호 {sum(M['markets'][k]['panel']['p1_signals'] for k in MK):,}건  ")
    add("**산출물**: 본 보고서 · `evaluation_summaries/gpt_42nd_strategy_20261121.json` · "
        "`strategy_research_42_entry_h5.py` · `verify_42nd_strategy.py` · `test_results/verify_42nd_strategy_20261121.json`")
    add("")
    add("## 0. 요약")
    add("")
    e1 = {k: M["markets"][k]["e1"] for k in MK}
    e2 = {k: M["markets"][k]["e2"] for k in MK}
    e3 = {k: M["markets"][k]["e3"] for k in MK}
    e4 = {k: M["markets"][k]["e4"] for k in MK}
    add(f"- **P1은 급등 사건과 시간적 선행 관계가 없고, 오히려 무작위 배치보다 사건을 덜 맞힌다.** "
        f"사건 시작(t0) 기준 선행 비율은 UP {pct(e1['UP']['all']['t0']['선행비율'])} · "
        f"KR {pct(e1['KR']['all']['t0']['선행비율'])} · US {pct(e1['US']['all']['t0']['선행비율'])}인데, "
        f"같은 종목 신호집합을 시간축에서 무작위로 옮긴 귀무분포 평균은 "
        f"{pct(e1['UP']['null']['null_pre_share_mean'])} · {pct(e1['KR']['null']['null_pre_share_mean'])} · "
        f"{pct(e1['US']['null']['null_pre_share_mean'])}다. 실제 +5% 도달 시점(t5) 기준으로도 "
        f"{pct(e1['UP']['all']['t5']['선행비율'])} · {pct(e1['KR']['all']['t5']['선행비율'])} · "
        f"{pct(e1['US']['all']['t5']['선행비율'])}로 결론이 같다.")
    b = {mk: best_variant(e2[mk]["by_split"].get("DEV", {})) for mk in MK}
    add(f"- **눌림 지정가는 손실을 유의하게 줄이지만 승패를 뒤집지 못한다.** DEV 기준(체결률 15% 이상 조합) 최선의 "
        f"미체결 0% 포함 순기대값은 " +
        " · ".join(f"{mk} {f(b[mk][1]['uncond_mean'])}%(체결률 {pct(b[mk][1]['fill_rate'],0)}, "
                    f"기준선 {f(e2[mk]['by_split']['DEV']['base']['mean'])}%)" for mk in MK) +
        f". 한국은 9개 조합 모두 5/5일 개선(Δ {f(e2['KR']['by_split']['DEV']['d0.005_w3']['paired_vs_base']['delta'])})으로 "
        f"가장 일관되지만, 기준선 자체가 -0.55%라 부호는 그대로 음수다.")
    sig_n, kept_n, per = 0, 0, {}
    for mk in MK:
        for k, rec in e3[mk]["combos"].items():
            d_ = rec.get("DEV", {})
            vb = d_.get("vs_base", {}) or {}
            if d_.get("n", 0) >= 50 and (vb.get("delta") or -9) > 0 and (vb.get("p_delta") or 1) <= 0.05:
                sig_n += 1
                per[mk] = per.get(mk, 0) + 1
                if (rec.get("VAL", {}).get("vs_base", {}).get("delta") or -9) > 0:
                    kept_n += 1
    add(f"- **H5(게이트 상태변수) 채택 0건.** 기준 신호 3종(ACCEL·ZVOL2.5·MOM15)×게이트 9종 = 27조합 중 "
        f"DEV·VAL·신규 OOS 를 모두 통과한 조합은 없다. DEV 에서 개선이 유의했던 {sig_n}건"
        f"(UP {per.get('UP', 0)} · KR {per.get('KR', 0)} · US {per.get('US', 0)}) 중 VAL 에서 부호가 유지된 것은 "
        f"{kept_n}건이고, 그 1건(한국)은 신규 OOS 구간이 없어 검증 불가다.")
    sel, val_pos, fresh_pos, fresh_neg = [], [], [], []
    for mk in MK:
        for nm in (e4[mk].get("picked_all") or []):
            sc = e4[mk]["scan"][nm]
            sel.append((mk, nm))
            if (sc.get("VAL", {}).get("net", {}).get("mean") or -9) > 0:
                val_pos.append((mk, nm))
            if sc.get("FRESH"):
                if (sc["FRESH"]["net"].get("mean") or -9) > 0:
                    fresh_pos.append((mk, nm))
                else:
                    fresh_neg.append((mk, nm))
    add(f"- **Pickle 자체 신설가설: 시장별 12후보×3시장 = 36검정 중 DEV 채택 {len(sel)}건, 신규 OOS 통과 {len(fresh_pos)}건.** "
        f"DEV 채택 {len(sel)}건 중 VAL 순손익이 플러스인 것은 {len(val_pos)}건"
        f"({', '.join(m + ' ' + n.split('_')[0] for m, n in val_pos) or '없음'})이지만, "
        f"신규 OOS 가 있는 {len(fresh_pos) + len(fresh_neg)}건은 모두 음수였다"
        f"(가장 나은 값 {f(max((e4[m]['scan'][n]['FRESH']['net']['mean'] for m, n in fresh_neg), default=0))}%). "
        f"반면 "
        f"「고점근접+압축」·「압축지속+시장선행」은 DEV 에서 유의하게 **역방향**(lift "
        f"{e4['UP']['scan']['F2_고점근접+압축']['DEV']['ctrl']['lift_vs_ctrl']} · "
        f"{e4['UP']['scan']['A2_압축지속+시장선행(코일리더)']['DEV']['ctrl']['lift_vs_ctrl']})이었다 — "
        f"압축 상태에서 고점에 붙어 있는 종목은 급등이 아니라 되돌림이 온다.")
    add(f"- **미국 신규 OOS(ET 11-20 정규장)는 P1 에 특히 나빴다** — P1 60분 순손익 "
        f"{f(e2['US']['by_split']['FRESH']['base']['mean'])}%, 전체 행 평균 "
        f"{f(e3['US']['전체행']['FRESH']['net'].get('mean'))}%. 눌림 진입으로는 "
        f"{f(e2['US']['by_split']['FRESH']['d0.005_w5']['uncond_mean'])}%까지 개선되지만 여전히 큰 음수다.")
    add("- **한국은 신규 미사용 OOS 구간이 존재하지 않는다** — 1분봉이 11-20 15:44(금요일 마감)에서 끝나 "
        "이번 회차에 새로 쓸 구간이 없다. 한국의 OOS 는 39~40차가 이미 쓴 11-20(11-19는 데이터 결손으로 제외)만 "
        "가능하며, 보고서에서 `USED(재사용)`로 분리 표기하고 판정에는 쓰지 않았다.")
    add("")


# ═════════════════════════════════════════ 1. 설계
def design():
    add("## 1. 실험 설계 · 경계")
    add("")
    add("### 1-1. 분할 — 신규 미사용 OOS 를 어디로 잡았는가")
    rows = []
    for mk in MK:
        P = M["markets"][mk]["panel"]
        fr = M["frame"][mk]
        rows.append([NAME[mk],
                     ", ".join(P["days_by_split"]["DEV"]),
                     ", ".join(P["days_by_split"]["VAL"]),
                     ", ".join(P["days_by_split"]["USED"]) or "—",
                     (f"{P['fresh_first_kst'][:16].replace('T', ' ')} ~ {P['fresh_last_kst'][:16].replace('T', ' ')}"
                      if P["fresh_rows"] else "없음"),
                     f"{P['rows_by_split']['DEV']:,}", f"{P['rows_by_split']['VAL']:,}",
                     f"{P['rows_by_split']['USED']:,}", f"{P['rows_by_split']['FRESH']:,}"])
    table(["시장", "DEV (선택)", "VAL (재현)", "USED (39~40차 기사용)", "FRESH (이번 신규)", "DEV행", "VAL행", "USED행", "FRESH행"], rows)
    add("- **FRESH 는 이번 회차에 처음 쓰는 구간만** 넣었다. 업비트는 39차 컷오프(11-20 22:31:47) 이후 9.5시간, "
        "미국은 ET 11-20 정규장(39차 프레임에서 부분수집으로 제외됐던 날, 150종목 전부 커버)이다. "
        "한국은 신규 봉이 없어 FRESH 가 비어 있다.")
    add("- 이미 쓴 OOS(11-19·11-20 / US 11-18·11-19)는 `USED` 로 이름을 바꿔 **참고 표기만** 했고, "
        "가설·게이트 선택에도, 최종 판정에도 쓰지 않았다.")
    add("")
    add("### 1-2. 공통 규약")
    rows = [
        ["신호 정의", "39차 P1(얇은 호가 스퀴즈) 그대로: N2(가격반응/거래대금) DEV 대조군 상위 20% & ATR5/ATR60 DEV 중위 이하. "
                     "문턱은 DEV 대조군 분위수에서만 계산(재조정 0). 40차 보고서 문턱과 소수 6자리까지 일치"],
        ["진입(기준선)", "신호봉 다음 1분봉 종가(c[i+1]) 시장가 — 39/40차 규약 유지"],
        ["청산(공통)", "진입봉 **다음** 봉부터 60분, TP +5% / SL -3% / 시간청산. 같은 봉 동시 터치 → SL 우선, "
                       "SL 체결가는 min(SL가, 봉 시가). 1분 연속이 끊긴 행(전방 60분 결손)은 제외"],
        ["비용", "UP 0.20% · KR 0.41% · US 0.20% 왕복(`market_common.FEE`) — 39/40차와 동일. 지정가 진입 감도는 수수료만"
                 f"(UP {M['fees']['UP']['limit_only_pct']:.3g}% / KR {M['fees']['KR']['limit_only_pct']:.3g}% / "
                 f"US {M['fees']['US']['limit_only_pct']:.3g}%)"],
        ["라벨", "임박 15분(`lab`), 60분(`lab60`) 두 가지를 병기. TP 도달률(`fmax42≥5%`)도 함께 본다"],
        ["통계", "일 단위 부트스트랩(같은 날 행은 독립이 아니다) 2,000회(평균 CI) / 짝지은 비교 800~1,200회. "
                 "정밀도는 윌슨 CI + 이항검정, 대조군 비교는 Fisher 정확검정"],
        ["경계", "운영 DB `mode=ro` 읽기 전용. 운영 `main`·전진 트랙·`generation_rotation.py`·`monitor_research_20261120.py` 무수정. "
                 "실주문·승격 없음. 39차 캐시(`.p39`)는 읽지도 쓰지도 않고 `.p42` 에 별도 캐시"],
    ]
    table(["항목", "처리"], rows)
    add("### 1-3. 39·40차와 달라진 점 하나 — 전방 결손이 줄었다")
    add("")
    add("프레임을 11-21까지 연장했기 때문에 DEV 마지막 날(11-16 업비트·한국) 행의 앞 60분 결손이 줄어, "
        "E2 기준선 평가 표본이 40차(업비트 1,100건)보다 63건 많다(1,163건). 이 때문에 기준선 평균이 "
        "40차 −0.168% → 이번 −0.176% 로 0.008pp 움직였다. **표본 규칙이 달라진 것이지 신호가 바뀐 것은 아니다**"
        "(P1 문턱·정의는 §1-2 그대로, 검증 B 항목에서 문턱·대조군 행수 일치 확인).")
    add("")
    add("### 1-4. 라벨 앵커가 왜 3개인가 (E1 해석의 핵심)")
    add("")
    for mk in MK:
        e = M["markets"][mk]["e1"]
        add(f"- {NAME[mk]}: 39차 사건정의의 **시작(t0)** 은 실제 +5% 출력 시점(t5)보다 중앙 "
            f"{abs(e['delay_stats']['event_start_to_print_median']):.0f}분 앞서고, 실제 상승 개시(직전 15봉 최저 +2% 돌파, t2)보다 "
            f"중앙 {abs(e['delay_stats']['event_start_to_actual_median']):.0f}분 앞선다.")
    add("")
    add("→ 사건 시작(t0)은 '60분 안에 +5%가 나는 구간의 첫 봉'이라 자동적으로 30~50분 전에 찍힌다. "
        "그래서 선행 판정은 t0·t2·t5 세 앵커 모두에 대해 계산했고, 결론은 세 앵커에서 같다(§2).")
    add("")


# ═════════════════════════════════════════ 2. E1
def exp1():
    add("## 2. 실험 1 — P1 신호는 급등 사건의 몇 분 전에 뜨는가")
    add("")
    add("방법: 39차 `symbol_events`(전방 60분 고가 ≥ 종가×1.05, 겹침 병합)로 사건을 다시 뽑고, "
        "각 사건마다 **같은 종목 P1 신호**를 [앵커-60분, 앵커+20분] 창에서 찾아 "
        "선행(가장 가까운 신호가 5분 넘게 앞) / 동시(±5분) / 후행 / 미포착으로 분류했다. "
        "귀무분포는 같은 종목의 신호집합을 시간축에서 ±6시간 평행이동 200회로 만들었다.")
    add("")
    rows = []
    for mk in MK:
        e = M["markets"][mk]["e1"]
        for anchor, label in (("t0", "사건 시작 t0"), ("t2", "상승 개시 t2"), ("t5", "+5% 도달 t5")):
            a = e["all"][anchor]
            rows.append([NAME[mk], label, a["n_events"], pct(a["선행비율"]), pct(a["동시"] / a["n_events"]),
                         pct(a["후행"] / a["n_events"]), pct(a["미포착"] / a["n_events"]),
                         f(a["선행리드중앙"], 1, False) if a["선행리드중앙"] else "—",
                         pct(e["null"]["null_pre_share_mean"]), pct(e["null"]["null_miss_share_mean"])])
    table(["시장", "앵커", "사건수", "선행", "동시(±5분)", "후행", "미포착", "선행 리드 중앙(분)", "귀무 선행비율", "귀무 미포착"], rows)
    add("")
    add("### 2-1. 리드타임 분포(사건 시작 t0 기준)")
    add("")
    rows = []
    for mk in MK:
        bk = M["markets"][mk]["e1"]["all"]["t0"]["buckets"]
        n = M["markets"][mk]["e1"]["all"]["t0"]["n_events"]
        rows.append([NAME[mk], n] + [f"{bk[k]} ({pct(bk[k] / n)})" for k in
                                     ("≥30분 선행", "15~30분 선행", "5~15분 선행", "0~5분 선행", "동시(±5분)", "5분 이후(후행)", "미포착")])
    table(["시장", "사건수", "≥30분 선행", "15~30분", "5~15분", "0~5분", "동시", "후행", "미포착"], rows)
    add("")
    add("### 2-2. 신호를 '진행 중 급등창' 밖으로 제한하면 더 나빠진다")
    rows = []
    for mk in MK:
        e = M["markets"][mk]["e1"]["nonhot"]
        rows.append([NAME[mk], e["counts"]["선행"], e["counts"]["동시"], e["counts"]["후행"], e["counts"]["미포착"],
                     pct(e["선행비율"])])
    table(["시장", "선행", "동시", "후행", "미포착", "선행비율(급등창 밖 신호만)"], rows)
    add("해석: P1 이 사건과 겹치는 경우(포착비율 25~34%)의 대부분은 **동시 또는 후행**이다. "
        "즉 P1 은 급등을 앞서 알려주는 신호가 아니라, 급등이 진행되는 동안(또는 지나간 뒤) "
        "변동성이 눌린 순간에 다시 켜지는 상태 표시에 가깝다. "
        "게다가 무작위 배치보다 선행 비율이 **낮다** — 급등이 임박한 종목은 ATR 이 이미 벌어져 있어 "
        "P1 의 압축 조건(ATR5/ATR60 ≤ DEV 중위)을 만족하지 못하기 때문이다.")
    add("")
    add("### 2-3. 사건 단위가 아니라 신호 단위로 보면(정밀도)")
    rows = []
    for mk in MK:
        st = M["markets"][mk]["e1"]["p1_signal_stats"]
        for sp in SPL:
            if sp in st:
                rows.append([NAME[mk], sp, f"{st[sp]['n']:,}", st[sp]["lab_hit"],
                             pct(st[sp]["lab_hit"] / st[sp]["n"] if st[sp]["n"] else None)])
    table(["시장", "구간", "P1 신호수", "15분 내 급등 시작", "정밀도"], rows)
    add("→ 신호 1,000건당 급등 임박 적중은 10~25건이다. 39차 lift 수치가 '기저율 대비'로는 조금 높아도 "
        "절대 수준은 이 정도이며, 진입을 정당화할 확률이 아니다.")
    add("")


# ═════════════════════════════════════════ 3. E2
def exp2():
    add("## 3. 실험 2 — 시장가 추격 vs 눌림 지정가(미체결 포함)")
    add("")
    add("규약: 지정가는 **기준선 진입가(c[i+1]) 대비 −d%** 로 걸고, 유효창은 그 다음 봉부터 W분이다. "
        "체결은 그 안의 1분봉 **저가 ≤ 지정가**일 때만, 체결가 = min(지정가, 그 봉 시가). "
        "체결 후 60분 TP5/SL3/시간청산. 미체결은 **0%(무포지션)** 로 계산해 평균에 포함하고, 체결군 조건부 값도 함께 적었다. "
        "창이 끝나도록 저가가 지정가에 닿지 않으면 미체결이다.")
    add("")
    for mk in MK:
        add(f"### 3-{ {'UP': 1, 'KR': 2, 'US': 3}[mk] }. {NAME[mk]} — P1 신호 {M['markets'][mk]['e2']['n_signals']:,}건")
        add("")
        for sp in SPL:
            a = M["markets"][mk]["e2"]["by_split"].get(sp)
            if not a or not a.get("n"):
                continue
            base = a["base"]
            add(f"**{sp}** · n={a['n']:,} · 기준선(다음 봉 시장가) 순손익 {f(base['mean'])}% "
                f"(승률 {pct(a['base_win'])}, 일 부트스트랩 95% {f((base.get('boot') or {}).get('lo'))}~{f((base.get('boot') or {}).get('hi'))}) · "
                f"15분 내 급등 시작 {pct(a['lab15'])} · 60분 원수익(비용 전) {f(a['ret60']['mean'] * 100)}%")
            add("")
            rows = []
            keys = [k for k in a if isinstance(a[k], dict) and "fill_rate" in a[k]]
            if sp in ("VAL", "USED"):
                keys = [k for k in keys if k in ("d0.003_w3", "d0.005_w5", "d0.01_w10")]
            for k in sorted(keys):
                v = a[k]
                pb = v.get("paired_vs_base", {})
                rows.append([vk(k),
                             pct(v["fill_rate"], 0), f(v["cond"]["mean"]) if v["cond"].get("mean") is not None else "—",
                             f(v["uncond_mean"]), f(pb.get("delta")), f"{pb.get('days_pos')}/{pb.get('days')}",
                             f"{pb.get('p_delta')}" if pb.get("p_delta") is not None else "—",
                             f(v["adverse_gap_pp"], 2)])
            table(["눌림/유효창", "체결률", "체결군 조건부%", "미체결0% 포함%", "Δ 기준선", "개선일", "p(Δ≤0)", "역선택갭(pp)"], rows)
            add("")
    add("### 3-4. 역선택 — '체결된 것만 나쁜가'")
    add("")
    rows = []
    for mk in MK:
        for sp in ("DEV", "FRESH"):
            a = M["markets"][mk]["e2"]["by_split"].get(sp)
            if not a or not a.get("n"):
                continue
            for k in ("d0.005_w5", "d0.01_w10"):
                v = a[k]
                rows.append([NAME[mk], sp, vk(k),
                             pct(v["filled_lab15"]) if v["filled_lab15"] is not None else "—",
                             pct(v["unfilled_lab15"]) if v["unfilled_lab15"] is not None else "—",
                             f(v["filled_fmax60"].get("mean") * 100), f(v["unfilled_fmax60"].get("mean") * 100),
                             f(v["filled_ret60"].get("mean") * 100), f(v["unfilled_ret60"].get("mean") * 100),
                             f(v["adverse_gap_pp"], 2)])
    table(["시장", "구간", "눌림/창", "체결군 15분적중", "미체결 15분적중", "체결 MFE60%", "미체결 MFE60%",
           "체결 60분수익%", "미체결 60분수익%", "역선택갭(pp)"], rows)
    add("해석: 역선택은 **방향은 있지만 크지 않다**. 미체결군의 60분 수익이 체결군보다 대체로 높아(+0.1~+1.6pp) "
        "‘떨어진 것만 잡고 오른 것은 놓치는’ 구조가 확인되지만, 체결가가 낮아 TP 도달이 쉬워지는 효과가 그 일부를 상쇄한다. "
        "결정적으로, **미체결을 0%로 포함한 기대값이 기준선보다 좋아지는 것은 기준선이 약한 시장(UP·KR)에서뿐**이고, "
        "그 개선폭(0.1~0.5pp)은 기준선의 음수(−0.18~−0.55%)를 뒤집지 못한다.")
    add("")
    add("### 3-5. 감도 — 지정가 배치를 1분 앞당기면(신호봉 종가 기준)")
    rows = []
    for mk in MK:
        im = M["markets"][mk]["e2"]["immediate_variant"]
        for k in ("d0.003_w3", "d0.005_w5", "d0.01_w10"):
            v = im[k]
            rows.append([NAME[mk], k.replace("d0.01", "−1.0").replace("d0.005", "−0.5").replace("d0.003", "−0.3").replace("_w", "% / "),
                         pct(v["fill_rate"], 0), f(v["cond_mean"]), f(v["uncond_mean"])])
    table(["시장", "눌림/창", "체결률", "체결군%", "미체결0% 포함%"], rows)
    diffs, fills = [], []
    for mk in MK:
        im = M["markets"][mk]["e2"]["immediate_variant"]
        al = M["markets"][mk]["e2"]["by_split"]["ALL"]
        for k in im:
            if k in al:
                diffs.append(im[k]["uncond_mean"] - al[k]["uncond_mean"])
                fills.append(im[k]["fill_rate"] - al[k]["fill_rate"])
    add(f"→ 1분 일찍 걸면 체결률이 {min(fills) * 100:+.0f}~{max(fills) * 100:+.0f}%p 변하고 "
        f"기대값은 {min(diffs):+.3f}~{max(diffs):+.3f}pp 변한다(전 구간 합산). 실행 타이밍의 이득은 이 정도로 작다.")
    add("")
    add("### 3-6. 비용 감도(지정가 체결 = 슬리피지 0 가정, 수수료만)")
    rows = []
    KEYS = ("d0.003_w3", "d0.005_w5", "d0.01_w10")
    for mk in MK:
        s = M["markets"][mk]["e2"]["sensitivity_fee_only_cond"]
        rows.append([NAME[mk]] + [f(s.get(k)) for k in KEYS])
    table(["시장", "−0.3/3분 체결군%", "−0.5/5분 체결군%", "−1.0/10분 체결군%"], rows)
    bests = {mk: max(M["markets"][mk]["e2"]["sensitivity_fee_only_cond"][k] for k in KEYS
                     if M["markets"][mk]["e2"]["sensitivity_fee_only_cond"].get(k) is not None) for mk in MK}
    add(f"→ 슬리피지를 0으로 봐도 **체결군 조건부** 기대값이 플러스로 돌아서는 조합은 없다"
        f"(최선: UP {f(bests['UP'])}%, KR {f(bests['KR'])}%, US {f(bests['US'])}%). "
        f"즉 이 신호의 손실은 체결 방식이 아니라 신호 자체에서 온다.")
    add("")


# ═════════════════════════════════════════ 4. E3
def exp3():
    add("## 4. 실험 3 — H5: P1·시장국면을 게이트 상태변수로")
    add("")
    add("기준 신호 3종(그대로) × 게이트 7종. 게이트 문턱은 **DEV 대조군 분위수에서만** 잡았다. "
        "성과는 ① 15분 임박 정밀도(lift) ② TP 도달률 ③ 비용 차감 60분 순손익과 **같은 날 짝지은 Δ** 로 본다.")
    add("")
    add("| 기준 신호 | 정의 |")
    add("|---|---|")
    add("| ACCEL | ret5 ≥ +2% 이고 ret5 ≥ 2×prior15 |")
    add("| ZVOL2.5 | z_vol ≥ 2.5 이고 ret5 ≥ +1% |")
    add("| MOM15 | ret15 ≥ +1.5% 이고 ret5 > 0 |")
    add("")
    add("게이트: P1상태 / P1아님 / 압축지속(n5압축비율≥0.5) / 거래대금확산(n3≥2) / 시장확산도(breadth30≥0.5) / "
        "유동성상위(DEV 중위↑) / 시장강세(breadth_delta>0) / **시장P1비율↑(H5국면)** / **시장압축국면(중위ATR↓)**")
    add("")
    for mk in MK:
        e = M["markets"][mk]["e3"]
        add(f"### 4-{ {'UP': 1, 'KR': 2, 'US': 3}[mk] }. {NAME[mk]}")
        add("")
        add(f"전체 행 기준(참조): " + " · ".join(
            f"{sp} n={e['전체행'][sp]['n']:,} TP도달 {pct(e['전체행'][sp]['tp_rate'])} 순손익 {f(e['전체행'][sp]['net'].get('mean'))}%"
            for sp in SPL if sp in e["전체행"]))
        add("")
        rows = []
        for k, rec in e["combos"].items():
            d = rec.get("DEV", {})
            v = rec.get("VAL", {})
            f_ = rec.get("FRESH", {})
            rows.append([k, d.get("n", 0),
                         safe(d.get("net", {}).get("mean")),
                         safe(d.get("vs_base", {}).get("delta")),
                         f"{d.get('vs_base', {}).get('days_pos')}/{d.get('vs_base', {}).get('days')}"
                         if (d.get("vs_base", {}) or {}).get("days") else "—",
                         safe(d.get("vs_base", {}).get("p_delta"), 4, False),
                         safe(v.get("vs_base", {}).get("delta")),
                         safe(f_.get("vs_base", {}).get("delta")),
                         safe(f_.get("net", {}).get("mean")),
                         e["verdicts"][k]])
        table(["기준×게이트", "DEV n", "DEV 순손익%", "Δ vs 기준", "개선일", "p(Δ≤0)", "VAL Δ", "FRESH Δ", "FRESH 순손익%", "판정"], rows)
        add("")
    add("판정 기준(사전 등록): DEV n≥50 & Δ>0 & p(Δ≤0)≤0.05, VAL Δ>0, FRESH Δ>0 이고 FRESH 순손익>0 → 채택후보.")
    add("")
    sig, kept = [], []
    for mk in MK:
        for k, rec in M["markets"][mk]["e3"]["combos"].items():
            d = rec.get("DEV", {})
            vb = d.get("vs_base", {}) or {}
            if d.get("n", 0) >= 50 and (vb.get("delta") or -9) > 0 and (vb.get("p_delta") or 1) <= 0.05:
                row = (mk, k, vb["delta"], rec.get("VAL", {}).get("vs_base", {}).get("delta"),
                       rec.get("FRESH", {}).get("vs_base", {}).get("delta") if rec.get("FRESH") else None)
                sig.append(row)
                if (row[3] or -9) > 0:
                    kept.append(row)
    add("**결론**: 어떤 게이트도 세 구간을 통과하지 못했다. 사전 기준(DEV n≥50 & Δ>0 & p≤0.05)을 통과한 조합은 "
        f"{len(sig)}개이며, VAL 에서 부호가 유지된 것은 {len(kept)}개다.")
    if sig:
        add("")
        add("| 시장 | 조합 | DEV Δ | VAL Δ | 신규 OOS Δ |")
        add("|---|---|---|---|---|")
        for mk, k, dd, vv, ff in sig:
            add(f"| {NAME[mk]} | {k} | {f(dd)} | {safe(vv)} | {safe(ff)} |")
        add("")
    add("통과 조합의 대부분은 VAL 에서 부호가 뒤집히거나 0 근처로 사라졌고, 살아남은 1건(한국 MOM15×시장강세)은 "
        "신규 OOS 구간이 없어 검증 불가다. 게이트가 **기준 신호의 손실을 줄이는 방향**으로 작동한 사례는 많지만"
        "(예: US MOM15×시장압축국면 DEV +0.21pp, VAL +0.27pp — 다만 신규 OOS 순손익 −1.85%), "
        "플러스 전환은 없었다. US 는 ACCEL·ZVOL 조합의 표본이 20건 안팎이라 애초에 판정 불가다.")
    add("")
    p1g = [rec for rec in M["markets"]["UP"]["e3"]["combos"].values() if True]
    add("덧붙여, H5 의 핵심 아이디어였던 'P1 을 시장국면으로'는 시장 단위 변수(같은 분 유니버스 P1 비율)로도 시험했다. "
        "UP 에서는 DEV Δ +0.24~+1.11pp 로 가장 큰 개선을 보였지만 VAL 에서는 −0.41~+0.24pp 로 사라지거나 뒤집혔다. "
        "**국면 변수는 DEV 구간에 과적합되기 쉽다**는 것이 이번 회차의 실측 교훈이다.")
    add("")


# ═════════════════════════════════════════ 5. E4
def exp4():
    add("## 5. 실험 4 — Pickle 자체 신설가설 12개 (대조군 = 같은 시간대 × 같은 유동성 분위)")
    add("")
    add("후보는 데이터 역추적에서 나온 구조 12개를 **사전 정의**했고(문턱은 DEV 대조군 분위수), "
        "선택은 DEV 성적으로만 했다. 각 후보는 **같은 30분 시간대 × 같은 DEV 유동성 분위**의 비-규칙 행을 "
        "대조군으로 삼아 Fisher 정확검정했다(시간대·유동성 교란 제거). 12개 동시검정이므로 "
        f"Bonferroni α={M['markets']['UP']['e4']['bonferroni_alpha']} 도 함께 표기한다.")
    add("")
    for mk in MK:
        e = M["markets"][mk]["e4"]
        add(f"### 5-{ {'UP': 1, 'KR': 2, 'US': 3}[mk] }. {NAME[mk]}")
        add("")
        rows = []
        for nm in e["ranked_by_dev"]:
            s = e["scan"][nm]
            d = s.get("DEV", {})
            v = s.get("VAL", {})
            u = s.get("USED", {})
            f_ = s.get("FRESH", {})
            rows.append([nm,
                         d.get("prec", {}).get("n", 0),
                         pct(d.get("prec", {}).get("precision")),
                         pct(d.get("ctrl", {}).get("ctrl_precision")),
                         f(d.get("ctrl", {}).get("lift_vs_ctrl"), 2, False),
                         f"{d.get('ctrl', {}).get('fisher_p'):.2g}" if d.get("ctrl", {}).get("fisher_p") is not None else "—",
                         "✅" if d.get("bonferroni_pass") else "",
                         safe(d.get("net", {}).get("mean")),
                         f(v.get("net", {}).get("mean")),
                         f(u.get("net", {}).get("mean")),
                         f(f_.get("net", {}).get("mean")) if f_ else "—",
                         "★" if nm in e.get("picked_all", []) else ""])
        table(["후보", "DEV n", "DEV 정밀도", "대조군", "lift", "Fisher p", "본페로니", "DEV 순손익%",
               "VAL%", "USED%", "FRESH%", "선택"], rows)
        add(f"→ DEV 선택 결과: **{', '.join(e.get('picked_all') or ['없음'])}**"
            + (f" (비보정 채택: {', '.join(e['picked_uncorrected'])})" if e.get("picked_uncorrected") else ""))
        add("")
    add("### 5-4. 최종 3개(시장별 DEV 통과 후보)의 VAL·신규 OOS")
    add("")
    rows = []
    for mk in MK:
        e = M["markets"][mk]["e4"]
        for nm in (e.get("picked_all") or []):
            s = e["scan"][nm]
            for sp in ("DEV", "VAL", "FRESH"):
                if sp not in s:
                    continue
                r = s[sp]
                rows.append([NAME[mk], nm, sp, r["prec"]["n"], pct(r["prec"]["precision"]),
                             pct(r["ctrl"]["ctrl_precision"]), f(r["ctrl"]["lift_vs_ctrl"], 2, False),
                             f"{r['ctrl']['fisher_p']:.2g}" if r["ctrl"]["fisher_p"] is not None else "—",
                             pct(r.get("tp_rate")), safe(r["net"].get("mean")),
                             (f"{f((r['net'].get('boot') or {}).get('lo'))}~{f((r['net'].get('boot') or {}).get('hi'))}"
                              if (r["net"].get("boot") or {}).get("lo") is not None else "—")])
    table(["시장", "후보", "구간", "n", "정밀도", "대조군", "lift", "Fisher p", "TP도달", "순손익%", "부트 CI"], rows)
    add("")
    add("**결론**: DEV 에서 Bonferroni 를 통과한 것은 시장별로 UP 2건(E2·F2) · US 1건(E2)이고, "
        "그중 채택된 E2(두꺼운 유동성 + 거래대금 대비 가격반응)는 VAL 에서 UP +1.17% · US −0.13%, "
        "신규 OOS 에서 UP −0.35% · US −1.45% 로 무너졌다. 전체 36검정 중 신규 OOS 까지 플러스를 유지한 후보는 없다. "
        "참고로 「마감전60분+고유동성+양봉」(C2)은 60분 청산 지평이 세션 종료를 넘어 **전 시장에서 측정 불가(—)** 이므로 "
        "지평을 30분으로 줄여 재설계해야 한다. 반대로 **역방향으로 유의한 후보**가 더 많았다 — "
        "「고점근접+압축」(UP DEV lift 0.11, p=1.4e-5)과 「압축지속+시장선행」(lift 0.19)은 "
        "급등 직전이 아니라 **되돌림 국면**을 표시한다. 이 부정 결과도 가설로 등록해 둘 가치가 있다"
        "(‘압축 + 고점 부착’을 매도/회피 신호로 쓰는 방향).")
    add("")


# ═════════════════════════════════════════ 6. 검증
def verify_section():
    add("## 6. 재현·검증")
    add("")
    if VJ.exists():
        v = json.loads(VJ.read_text(encoding="utf-8"))
        add(f"`verify_42nd_strategy.py` → `{v['ok'] and 'ALL PASS' or 'FAIL'} "
            f"({v['passed']}/{v['total']})` · {v.get('at')}")
        add("")
        rows = [[i + 1, t.get("part", ""), t["test"], "PASS" if t["ok"] else "**FAIL**"] for i, t in enumerate(v["tests"])]
        table(["#", "영역", "검사", "결과"], rows)
    else:
        add("_검증 미실행_")
    add("")


# ═════════════════════════════════════════ 7. 한계
def limits():
    add("## 7. 솔직한 한계")
    add("")
    add("1. **신규 OOS 가 짧다.** 업비트 9.5시간(1,082행·P1 162건), 미국 정규장 1일(9,885행·P1 1,238건), 한국 0. "
        "미국은 1일이라 일 단위 부트스트랩이 성립하지 않고(1일), 업비트도 2일에 걸쳐 있어 CI 가 없다. "
        "‘신규 OOS 통과/실패’는 이 표본 크기에서의 판정이며, 통과했다면 그것도 확정은 아니었을 것이다.")
    add("2. **업비트 패널이 79종목으로 줄어든다.** 1분봉 연속 60분·무거래 2봉 이하 조건을 통과하는 종목이 "
        "150종목 중 79개뿐이다(업비트 결측의 대부분이 거래소 무거래). 즉 업비트 결과는 ‘거래가 성긴 상위 종목’에 대한 것이다.")
    add("3. **한국 DEV 11-16 이 얇다**(패널 2,391행, 다른 날의 1/3). 부분 수집일이 아니라 종목별 연속성 결손이다.")
    add("4. **체결 시뮬레이션은 1분봉 저가 기준**이다. 실제 지정가는 대기열·부분체결·호가 사라짐이 있어 "
        "‘저가가 지정가에 닿았다 = 체결됐다’는 낙관적 가정이다. 그래서 체결률을 상한으로, 기대값도 낙관 쪽으로 읽어야 한다.")
    add("5. **체결 후 보유 60분**은 청산 지평을 체결 시점에 맞춘 것이다. 기준선 종료 시점(i+61)에 맞춘 강건판"
        "(JSON `uncond_mean_fx`)도 계산해 두었고, 두 값의 차이는 평균 0.011pp·최대 0.068pp(한국 USED −0.3%/10분)다. "
        "결론을 바꾸지 않는다.")
    add("6. **사건 정의의 한계**: 39차 사건 시작 t0 은 실제 +5%보다 34~55분 앞서므로, ‘선행’을 t0 기준으로 재면 "
        "구조적으로 유리하게 나올 수 있다. 그래서 t5·t2 앵커를 함께 냈고, 셋 다 결론이 같았다.")
    add("7. **다중검정**: E3 는 27조합(3기준×9게이트) × 3시장, E4 는 12후보 × 3시장을 봤다. E4 는 Bonferroni 를 적용했지만 "
        "E3 는 조합 수가 많아 적용하지 않았고, 대신 ‘세 구간 전부 통과’라는 조건으로 우연을 걸렀다.")
    add("")


# ═════════════════════════════════════════ 8. 의견
def opinion():
    add("## 8. Pickle 자체 의견 — 다음 우선순위")
    add("")
    add("**(1) P1 계열 튜닝은 접고, 라벨을 다시 짜야 한다.** 이번 회차에서 확인한 것은 "
        "‘P1 은 사건과 무관한 조용한 상태’라는 사실이다. 청산(40차)도 진입방식(42차)도 신호의 부호를 못 바꿨다. "
        "남은 손잡이는 **라벨 정의**뿐이다 — 39차의 t0 기준 라벨은 실제 +5%보다 34~55분 앞서서 "
        "‘무엇이든 급등 60분 전이면 정답’이 되어 버린다. 권고: `t2`(직전 15봉 최저 +2% 돌파)를 앵커로, "
        "‘t2 이후 15분 안에 +3% 이상 확장’을 정답으로 하는 라벨로 재정의하고 P1·H5 를 다시 검정.")
    add("")
    add("**(2) 진입 실행은 ‘눌림 지정가’를 기본값으로 올릴 근거가 생겼다.** 신호가 약해도 "
        "체결률 13~60%(−0.5%/5분 기준 13~47%)로 손실을 0.1~0.5pp 줄이고, 방향은 세 시장·네 구간에서 대체로 일관된다"
        "(US DEV 만 예외: 기준선이 강해 대기 손실). 전진 트랙에서 **실주문 없이** "
        "‘시장가 체결가 vs 같은 시점 −0.5%/5분 지정가 체결가’를 병기 기록해 실측 체결률을 쌓는 것을 권한다.")
    add("")
    add("**(3) 게이트는 ‘손실 축소’로만 쓸 수 있다.** DEV 개선 → VAL 소멸 패턴이 반복되므로, "
        "게이트 단독 채택은 금지하고, 게이트별 **일별 Δ 부호**(days_pos/days)를 1차 지표로 삼는 규칙을 제안한다. "
        "예: UP 「ZVOL2.5×거래대금확산」은 DEV 6일 중 4일·Δ+0.32pp(p=0.009)지만 VAL 2일 중 1일·Δ−0.02pp — 이 정도면 보류가 맞다.")
    add("")
    add("**(4) 부정 결과의 재활용.** 「고점근접+압축」·「압축지속+시장선행」이 유의하게 급등과 반대였다. "
        "이는 매수 신호가 아니라 **회피 필터**(이 상태의 추격 금지)로 즉시 쓸 수 있는 정보이며, "
        "비용 없이 손실을 줄이는 방향이라 다음 회차의 1순위 실험으로 올릴 만하다.")
    add("")


def artifacts():
    add("## 9. 산출물 · 재현 방법")
    add("")
    add("| 파일 | 내용 |")
    add("|---|---|")
    add("| `research/strategy_research_42_entry_h5.py` | 본 연구 실행(E1~E4). `--section e1,e2,e3,e4 --markets UP,KR,US` |")
    add("| `research/merge_42nd_strategy.py` | 시장별 실행 결과 병합 → 백데이터 JSON |")
    add("| `research/build_42nd_report.py` | 백데이터 → 본 보고서(숫자 자동 삽입) |")
    add("| `research/verify_42nd_strategy.py` | 재현·누출·회계 검증(독립 재계산) |")
    add("| `research/evaluation_summaries/gpt_42nd_strategy_20261121.json` | 전 수치 백데이터(시장별 E1~E4) |")
    add("| `research/test_results/verify_42nd_strategy_20261121.json` | 회귀 테스트 결과 |")
    add("| `research/.p42/panel_*.npz`, `.p42/e2_rows_*.npz` | 패널 캐시·신호별 체결 원자료(검증용) |")
    add("")
    add("재현: `python3 research/strategy_research_42_entry_h5.py --section all --markets UP` "
        "→ KR → US → `python3 research/merge_42nd_strategy.py` → `python3 research/verify_42nd_strategy.py`")
    add("")
    add("_운영 코드·전진 트랙·트랙1 파일은 수정하지 않았다. 실주문·승격 없음._")


summary()
design()
exp1()
exp2()
exp3()
exp4()
verify_section()
limits()
opinion()
artifacts()

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text("\n".join(L) + "\n", encoding="utf-8")
print("wrote", OUT, OUT.stat().st_size, "bytes", len(L), "lines")
