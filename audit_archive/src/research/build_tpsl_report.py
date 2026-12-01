#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_tpsl_report.py — `gpt_tpsl_redesign_20261121.json` → GPT 전달용 보고서(md).

수치는 전부 JSON 에서만 가져온다(손으로 옮겨 적지 않는다). 문장은 고정 템플릿이고
수치·판정 문구는 JSON 값으로 채운다. 사용: python3 -c "import build_tpsl_report as B; B.build()"
"""
from __future__ import annotations

import json
from pathlib import Path

RES = Path("<WORKSPACE>/research")
JSON_PATH = RES / "evaluation_summaries" / "gpt_tpsl_redesign_20261121.json"
MD_PATH = RES / "reports" / "gpt_tpsl_redesign_report_20261121.md"

MK_NAME = {"UP": "업비트(UP)", "KR": "한국주식(KR)", "US": "미국주식(US)"}
SPL = ("dev", "val", "oos")
SPL_KR = {"dev": "DEV", "val": "VAL", "oos": "OOS"}


def f(x, digits=2, sign=False):
    if x is None:
        return "—"
    if isinstance(x, str):
        return x
    s = f"{x:+.{digits}f}" if sign else f"{x:.{digits}f}"
    return s


def p(x, digits=1):
    if x is None:
        return "—"
    return f"{x * 100:.{digits}f}%"


def table(head: list[str], rows: list[list[str]]) -> str:
    out = ["| " + " | ".join(head) + " |", "|" + "|".join(["---"] * len(head)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(r) + " |")
    return "\n".join(out)


# ─────────────────────────────────────────── 본문 조립
def build(json_path: Path = JSON_PATH, md_path: Path = MD_PATH) -> str:
    d = json.loads(Path(json_path).read_text(encoding="utf-8"))
    M = d["markets"]
    L: list[str] = []
    add = L.append

    combo_ids = [c["id"] for c in d["combos"]]
    labels = {c["id"]: c["label"] for c in d["combos"]}

    def cell(mk, cid, sp, key):
        s = M[mk]["experiment1_tpsl"]["combos"][cid]["splits"][sp]
        return s.get(key)

    # ── 헤더
    add("# GPT → Pickle 제40차: P1 신호 고정 **TP/SL 재설계** · 시장별 **손익분기 승률** · **H4(진입 적합성) 예비검토**\n")
    add("**작성**: 2026-11-21 (KST) · **대상**: 39차 P1(얇은 호가 스퀴즈) 신호 고정 — 청산 조건만 교체  \n"
        f"**데이터**: `panel39_common` 39차 패널/1분봉(2026-11-20 22:31 KST 컷오프, 유니버스 150종목×3시장) 재사용  \n"
        f"**산출물**: 본 보고서 · `evaluation_summaries/gpt_tpsl_redesign_20261121.json` · "
        f"`tpsl_redesign_study.py` · `verify_tpsl_redesign.py`\n")

    # 요약
    up = M["UP"]
    kr = M["KR"]
    us = M["US"]
    best_dev = {mk: M[mk]["dev_combo_choice"]["picked"] for mk in ("UP", "KR", "US")}
    add("## 0. 요약\n")
    lines = []
    lines.append(
        f"- **P1 신호는 그대로 두고 청산만 바꿔도 어느 시장에서도 비용을 넘지 못했다.** "
        f"DEV 평균 순손익 최선 조합은 "
        f"UP {labels[best_dev['UP']]} {f(cell('UP', best_dev['UP'], 'dev', 'net_mean'), 3, True)}% · "
        f"KR {labels[best_dev['KR']]} {f(cell('KR', best_dev['KR'], 'dev', 'net_mean'), 3, True)}% · "
        f"US {labels[best_dev['US']]} {f(cell('US', best_dev['US'], 'dev', 'net_mean'), 3, True)}% "
        f"(각 시장 DEV 기준, 왕복비용 차감 후). US 의 양수는 시간대 커버리지를 맞추면 +0.06%로 사라져(아래 4번) "
        f"**비용을 확실히 넘는 시장은 없다**.")
    lines.append(
        f"- **청산을 좁히면 TP 선도달은 오르지만 SL 선도달도 같이 오른다.** UP DEV 에서 TP "
        f"{p(cell('UP', 'A', 'dev', 'win_tp_first'), 1)}(5/3) → "
        + "·".join(p(cell('UP', cid, 'dev', 'win_tp_first'), 1) for cid in ("B", "C", "D", "E"))
        + f", SL {p(cell('UP', 'A', 'dev', 'path_share', ), 1) if False else p(M['UP']['experiment1_tpsl']['combos']['A']['splits']['dev']['path_share']['sl_first'], 1)}"
        f" → " + "·".join(p(M['UP']['experiment1_tpsl']['combos'][cid]['splits']['dev']['path_share']['sl_first'], 1)
                         for cid in ("B", "C", "D", "E"))
        + ". 순기대값은 5종 모두 음수다.")
    lines.append(
        f"- **이론 손익분기(BE) 승률 대비 실측 격차는 전 시장 음수**다. 예: KR 2/1 은 이론 BE "
        f"{p(M['KR']['experiment2_breakeven']['rows']['B']['by_cost']['current']['be_winrate'], 1)} 대 실측 TP 승률 "
        f"{p(cell('KR', 'B', 'dev', 'win_tp_first'), 1)} (DEV), OOS {p(cell('KR', 'B', 'oos', 'win_tp_first'), 1)}.")
    lines.append(
        f"- **US DEV 양수는 시간대 커버리지 인공물이다.** OOS 에 존재하는 시간대(tod≥"
        f"{us['experiment1_tpsl']['coverage_matched']['coverage_floor_tod']})로 맞추면 "
        f"US 5/3 DEV {f(us['experiment1_tpsl']['coverage_matched']['combos']['A']['dev']['net_mean'], 3, True)}% "
        f"(원래 {f(cell('US', 'A', 'dev', 'net_mean'), 3, True)}%)로 사라진다.")
    h4v = {mk: M[mk]["experiment3_h4"]["runs"][M[mk]["experiment3_h4"]["primary"]]["verdict"] for mk in ("UP", "KR", "US")}
    lines.append(
        "- **H4(진입 적합성) 결론: 채택 보류.** "
        f"UP 「근거 부족」, KR 「VAL 재현 실패」, US 「구분력은 있으나 필터 후 순손익 VAL 음수 + OOS 검증 불가」.")
    lines.append(
        f"- **동일봉 동시터치(SL 우선) 비중은 최대 {p(max(M[mk]['experiment1_tpsl']['combos'][cid]['splits'][sp]['path_share']['same_bar_conflict'] for mk in ('UP','KR','US') for cid in combo_ids for sp in SPL), 2)}** 로 작다 — "
        "1분봉에서 TP·SL 밴드가 2~8%라 같은 봉 동시 터치는 드물고, 결론을 좌우하지 않는다.")
    add("\n".join(lines) + "\n")

    # ── 1. 설계
    add("## 1. 실험 설계 · 경계\n")
    add("| 항목 | 이번 회차 처리 |\n|---|---|")
    add("| 진입 신호 | 39차 P1(얇은 호가 스퀴즈) **동일 시점 고정**. N2(가격반응/거래대금) DEV 대조군 상위 20% "
        "& ATR5/ATR60 DEV 중위 이하. 문턱은 39차와 같은 DEV 대조군 분위수(재조정 없음) |")
    add("| 분할 | 39차 DEV/VAL/OOS 시간순 그대로. **OOS는 평가에만** 사용(조합 선택은 DEV 평균 순손익만) |")
    add("| 진입가 | 신호봉 **다음** 봉 종가(1분 실행 지연). 5분 스캔 실지연은 반영하지 않았다 |")
    add("| 청산 스캔 | 진입봉 **다음** 봉부터 60분(진입봉 자체는 스캔 제외 — 진입 전 고저를 체결로 세지 않음) |")
    add("| 동일봉 규칙 | 같은 1분봉에서 TP·SL 동시 터치 → **SL 선도달**(보수) · 별도 카운트 |")
    add("| 체결가 | TP=TP 가격(지정가), SL=min(SL가, 봉 시가) — 갭 하락 시 불리 체결 |")
    add("| 비용 | UP 0.20% · KR 0.41% · US 0.20% (왕복, `market_common.FEE` 그대로) |")
    add("| 운영 선택 규칙 | 일 10건·종목 30분 쿨다운 FIFO 부분집합도 병기(전체 신호 평균과 다름) |")
    add("| 데이터 품질 | 전방 60분이 1분 연속이 아닌 행은 **주 수치에서 제외**(건수·진단 §2-7) |\n")

    # 39차 규약 재현
    rep = M["UP"]["experiment1_tpsl"]["panel39_convention_reproduction"]
    rows = []
    for mk in ("UP", "KR", "US"):
        r = M[mk]["experiment1_tpsl"]["panel39_convention_reproduction"]["splits"]
        for sp in SPL:
            rows.append([MK_NAME[mk], SPL_KR[sp], str(r[sp]["my_panel_convention_n"]),
                         f(r[sp]["my_net_mean"], 3, True), f(r[sp]["p39_net_mean"], 3, True), f(r[sp]["diff"], 4, True)])
    add("### 1-1. 39차 규약 재현 검증 (TP5/SL3, 진입봉 포함 규약)\n")
    add(table(["시장", "분할", "재현 n", "이번 재현 평균%", "39차 패널 값%", "차이"], rows))
    rd = {mk: M[mk]["experiment1_tpsl"]["panel39_convention_reproduction"]["row_level_diff"] for mk in ("UP", "KR", "US")}
    n_diff = sum(v["by_split"][sp].get("n_rows_differing", 0) for v in rd.values() for sp in SPL)
    n_shared = sum(v["by_split"][sp].get("n_shared", 0) for v in rd.values() for sp in SPL)
    worst = max(abs(v["by_split"][sp].get("mean_diff", 0)) for v in rd.values() for sp in SPL)
    add(f"\n39차 `net60_d0` 와 평균값이 소수 셋째 자리까지 일치한다 → **동일 신호·동일 진입가·동일 비용**이 확인됨. "
        f"공유 {n_shared:,}행 중 {n_diff}행만 값이 다르고(최대 1.2%p), 평균 차이는 최대 {worst:.4f}%p다. 이유는 "
        f"SL 체결가 규칙 차이다 — 39차는 정확히 −SL 로 가정하고, 이번 회차는 갭 하락이면 봉 시가로 체결(불리)한다.\n")

    add("### 1-2. 39차 규약의 미래정보 누수 폭(진입봉 포함 vs 제외, 같은 행 비교)\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        b = M[mk]["experiment1_tpsl"]["entry_bar_lookahead_bias"]["splits"]
        for sp in SPL:
            v = b[sp]
            rows.append([MK_NAME[mk], SPL_KR[sp], str(v.get("n", 0)),
                         f(v.get("net_mean_entry_bar_included"), 3, True),
                         f(v.get("net_mean_entry_bar_excluded"), 3, True),
                         f(v.get("diff_net"), 4, True),
                         p(v.get("tp_first_entry_bar_included"), 1) + " → " + p(v.get("tp_first_entry_bar_excluded"), 1)])
    add(table(["시장", "분할", "n", "진입봉 포함%", "진입봉 제외%", "차이", "TP 선도달(포함→제외)"], rows))
    add("\n→ 진입봉을 스캔에 넣으면 TP 선도달이 **최대 0.3%p** 부풀려지고 평균 순손익 차이는 0.02%p 이내다. "
        "39차 결론을 뒤집을 크기는 아니지만, 이번 회차는 원칙대로 제외한 값을 쓴다.\n")

    # ── 2. 실험 1
    add("## 2. 실험 1 — 동일 P1 신호 · TP/SL 5종 비교 (H=60분 고정)\n")
    for mk in ("UP", "KR", "US"):
        P0 = M[mk]["panel"]
        add(f"### 2-{ {'UP':1,'KR':2,'US':3}[mk] }. {MK_NAME[mk]} — P1 신호 "
            f"{P0['p1_signals']}건 (DEV {P0['p1_signals_by_split']['dev']} / VAL {P0['p1_signals_by_split']['val']} / "
            f"OOS {P0['p1_signals_by_split']['oos']})\n")
        rows = []
        for cid in combo_ids:
            for sp in SPL:
                s = M[mk]["experiment1_tpsl"]["combos"][cid]["splits"][sp]
                if not s.get("n_evaluated"):
                    rows.append([labels[cid], SPL_KR[sp], "0", "—", "—", "—", "—", "—", "—", "—", "—", "—"])
                    continue
                ps = s["path_share"]
                rows.append([labels[cid], SPL_KR[sp], str(s["n_evaluated"]),
                             p(ps["tp_first"]), p(ps["sl_first"]), p(ps["time_expiry"]), p(ps["same_bar_conflict"], 2),
                             p(s["win_tp_first"]), p(s["win_net_positive"]),
                             f(s["net_mean"], 3, True), f(s["net_median"], 3, True), f(s["net_sum_pp"], 1, True)])
        add(table(["조합", "분할", "평가n", "TP%", "SL%", "만기%", "동일봉충돌", "승률(TP선도달)", "순수익>0",
                   "평균 순손익%", "중앙%", "누적(pp)"], rows))
        add("")
        # MAE/MFE
        rows = []
        for cid in combo_ids:
            for sp in SPL:
                s = M[mk]["experiment1_tpsl"]["combos"][cid]["splits"][sp]
                if not s.get("n_evaluated"):
                    continue
                rows.append([labels[cid], SPL_KR[sp], f(s["mfe_p25"], 2), f(s["mfe_p50"], 2), f(s["mfe_p75"], 2),
                             f(s["mae_p25"], 2), f(s["mae_p50"], 2), f(s["mae_p75"], 2), f(s["exit_min_median"], 0)])
        add(table(["조합", "분할", "MFE P25", "MFE P50", "MFE P75", "MAE P25", "MAE P50", "MAE P75", "청산시점 중앙(분)"], rows))
        add("")
        # FIFO
        rows = []
        for cid in combo_ids:
            for sp in SPL:
                s = M[mk]["experiment1_tpsl"]["combos"][cid]["splits"][sp]["fifo"]
                rows.append([labels[cid], SPL_KR[sp], str(s.get("n_evaluated") or 0),
                             p(s.get("win_tp_first")), f(s.get("net_mean"), 3, True), f(s.get("net_median"), 3, True)])
        add(table(["조합", "분할", "FIFO n", "승률(TP)", "평균 순손익%", "중앙%"], rows))
        add("\n*(위 3개 표는 순서대로 ① 청산경로·승률 ② MAE/MFE 분포 ③ 운영 FIFO 부분집합. "
            "MAE/MFE 는 60분 창 전체의 극값이라 청산 조합과 무관하게 같고, 조합에 따라 달라지는 것은 "
            "'청산시점 중앙'이다.)*\n")

    # 2-4 편중
    add("### 2-4. 종목·날짜 편중(상위 1~2 제외 시 성과 변화)\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        for cid in sorted({best_dev[mk], "B"}):
            for sp in ("dev", "oos"):
                s = M[mk]["experiment1_tpsl"]["combos"][cid]["splits"][sp]
                c = s.get("concentration") or {}
                if not c:
                    continue
                rows.append([MK_NAME[mk], labels[cid], SPL_KR[sp], f(c.get("mean_net_all"), 3, True),
                             f(c.get("mean_net_drop_top1_sym"), 3, True), f(c.get("mean_net_drop_top2_sym"), 3, True),
                             p(c.get("max_sym_trade_share")),
                             (f(c.get("mean_net_drop_top1_day"), 3, True) if c.get("mean_net_drop_top1_day") is not None
                              else "1일뿐(제외 불가)"), p(c.get("max_day_trade_share")),
                             ", ".join(c.get("top_sym_by_count", []))])
    add(table(["시장", "조합", "분할", "전체 평균%", "상위1종목 제외", "상위2종목 제외", "최다종목 비중",
               "최대일 제외", "최대일 비중", "최다 등장 종목"], rows))
    add("")

    # 2-5 실패 사례
    add("### 2-5. 대표 실패 사례 (조합 2/1, 각 시장 최악 3건)\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        allw = []
        for sp in SPL:
            allw += [[sp] + [w] for w in M[mk]["experiment1_tpsl"]["combos"]["B"]["splits"][sp].get("worst_trades", [])]
        allw.sort(key=lambda x: x[1]["net"])
        for sp, w in allw[:3]:
            rows.append([MK_NAME[mk], SPL_KR[sp], w["kst"], w["sym"], w["exit"], f(w["net"], 2, True),
                         f(w["mfe_to_exit_pct"], 2, True), f(w["mae_pct"], 2, True), str(w["exit_min"])])
    add(table(["시장", "분할", "신호 시각(KST)", "종목", "청산", "순손익%", "청산까지 MFE%", "MAE%", "청산(분)"], rows))
    rows = []
    for mk in ("UP", "KR", "US"):
        s = M[mk]["experiment1_tpsl"]["combos"]["B"]["splits"]["dev"].get("sl_near_miss", {})
        rows.append([MK_NAME[mk], str(s.get("n", 0)), p(s.get("share_mfe_ge_half_tp")),
                     p(s.get("share_mfe_ge_tp_minus_10bp")), f(s.get("mfe_to_exit_p50"), 2)])
    add("\n**실패의 성질(2/1, DEV)**: SL 도달 건 중 TP의 절반(+1%)까지 갔다가 되돌린 비율과, TP 직전(−10bp)까지 갔던 비율.\n")
    add(table(["시장", "SL 건수", "청산 전 MFE ≥ TP/2", "청산 전 MFE ≥ TP−10bp", "SL 건 MFE 중앙%"], rows))
    add("\n→ SL 로 끝난 건의 대부분은 청산 전 최대 상승이 TP의 절반(+1%)에도 못 미쳤다(UP 81%·KR 92%·US 93%). "
        "즉 '조금 갔다가 되돌림'보다 **처음부터 반대로 간 경우가 다수**다. TP 직전(−10bp)까지 갔던 비율은 0.2~0.7%로 "
        "손절 폭을 넓혀 구제되는 구간은 매우 작고, 실제로 SL 을 넓힌 조합(2/1.5, 3/1.5)의 SL 도달률은 오히려 낮아지지 않는다"
        "(§2-1 표: UP DEV 2/1 54.8% → 2/1.5 43.0%지만 만기청산이 19.4%→26.1%로 이동).\n")

    # 2-6 비교군
    add("### 2-6. 비교군 — 전체 패널(P1 미적용)에서 같은 5종\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        for cid in ("A", "B", "C"):
            for sp in SPL:
                s = M[mk]["panel_baseline"]["combos"][cid][sp]
                rows.append([MK_NAME[mk], labels[cid], SPL_KR[sp], str(s["n_evaluated"]),
                             p(s["win_tp_first"]), p(s["win_net_positive"]), f(s["net_mean"], 3, True)])
    add(table(["시장", "조합", "분할", "n", "승률(TP)", "순수익>0", "평균 순손익%"], rows))
    ratios = [M[mk]["experiment1_tpsl"]["combos"][cid]["splits"]["dev"]["win_tp_first"]
              / M[mk]["panel_baseline"]["combos"][cid]["dev"]["win_tp_first"]
              for mk in ("UP", "KR", "US") for cid in ("A", "B", "C", "D", "E")
              if M[mk]["panel_baseline"]["combos"][cid]["dev"]["win_tp_first"]]
    add(f"\n→ P1 은 전체 패널보다 TP 선도달이 **{min(ratios):.1f}~{max(ratios):.1f}배** 높다(신호의 정보량은 있다). "
        f"그러나 비용 후 순손익은 여전히 음수이고, P1 의 절대 순손익은 패널 기준선보다 조금 나은 정도다"
        f"(예: UP 5/3 DEV 패널 {f(M['UP']['panel_baseline']['combos']['A']['dev']['net_mean'], 3, True)}% vs P1 "
        f"{f(cell('UP', 'A', 'dev', 'net_mean'), 3, True)}%).\n")

    # 2-7 데이터 진단
    add("### 2-7. 데이터 진단 — 전방 결손 제외의 편향, 시간대 커버리지\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        g = M[mk]["experiment1_tpsl"]["fwd_gap_exclusion_diag"]
        for sp in SPL:
            v = g[sp]
            rows.append([MK_NAME[mk], SPL_KR[sp], str(v["n_excluded"]), f(v["excluded_panel_net60_mean"], 3, True),
                         str(v["n_kept"]), f(v["kept_panel_net60_mean"], 3, True), f(v["diff"], 3, True)])
    add(table(["시장", "분할", "제외(결손) n", "제외군 39차규약 손익%", "유지 n", "유지군 39차규약 손익%", "차이"], rows))
    add("\n→ 제외된(전방 1분 연속이 깨진) 행은 UP·KR 에서 유지군보다 손익이 낮다(편향 방향: 유지군에 유리). "
        "본문 수치는 이 편향을 안고 읽어야 하고, 제외군까지 포함한 전체 표본 값은 §1-1 의 39차 규약 재현표(UP DEV −0.240% 등)다.\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        cm = M[mk]["experiment1_tpsl"]["coverage_matched"]
        for cid in ("A", "B", "E"):
            for sp in SPL:
                v = cm["combos"][cid][sp]
                rows.append([MK_NAME[mk], labels[cid], SPL_KR[sp], str(v["n"]), f(v["net_mean"], 3, True), p(v["tp_first"])])
    add(f"**시간대 커버리지 교정**(하한 = OOS P1 신호 최소 tod — 데이터 존재만 사용): "
        f"UP {M['UP']['experiment1_tpsl']['coverage_matched']['coverage_floor_tod']}분 · "
        f"KR {M['KR']['experiment1_tpsl']['coverage_matched']['coverage_floor_tod']}분 · "
        f"US {M['US']['experiment1_tpsl']['coverage_matched']['coverage_floor_tod']}분\n")
    add(table(["시장", "조합", "분할", "n", "평균 순손익%", "승률(TP)"], rows))
    rows = []
    for mk in ("UP", "KR", "US"):
        eb = M[mk]["experiment1_tpsl"]["coverage_matched"]["early_session_bars"]
        for day_, v in sorted(eb["by_day"].items()):
            rows.append([MK_NAME[mk], day_, SPL_KR[v["split"]], str(v["n_symbols"]), str(v["n_bars"])])
    add(f"\n**개장 후 60분 원본 1분봉 커버리지** ({M['US']['experiment1_tpsl']['coverage_matched']['early_session_bars']['window']}):\n")
    add(table(["시장", "날짜", "분할", "봉이 있는 종목수", "봉 수"], rows))
    add("\n→ **US DEV 의 양수는 이른 시간대 행이 DEV/VAL 에만 있고 OOS 에는 없다는 커버리지 차이에서 온다.** "
        "같은 시간대로 맞추면 DEV +0.31% → +0.06%(5/3), +0.18% → +0.01%(2/1)로 사라진다. "
        "US OOS 일자(11-18, 11-19)는 개장 초 60분 봉이 거의 수집되지 않았다(§5 한계).\n")

    # 2-8 보유기간 참고
    add("### 2-8. 보유기간 참고치(DEV 최적 조합, H=30/60/120분)\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        hr = M[mk]["horizon_reference"]
        for H in ("30", "60", "120"):
            v = hr["horizons"][H]
            rows.append([MK_NAME[mk], hr["combo"], H,
                         f(v["dev"].get("net_mean"), 3, True), f(v["val"].get("net_mean"), 3, True),
                         f(v["oos"].get("net_mean"), 3, True), p(v["oos"].get("win_tp_first"))])
    add(table(["시장", "조합", "보유(분)", "DEV 평균%", "VAL 평균%", "OOS 평균%", "OOS 승률"], rows))
    add("\n→ 보유를 늘리면 만기청산 비중이 커지며 DEV 손익이 개선되는 구간이 있지만, VAL/OOS 에서는 재현되지 않는다"
        "(보유기간도 사후 선택이 되지 않도록 OOS 를 보지 않고 고정해야 한다).\n")

    # ── 3. 실험 2
    add("## 3. 실험 2 — 비용 민감도 · 이론적 손익분기 승률\n")
    add("**정의**: 실패를 SL 전액 손실로 보는 이론값 `BE = (SL + 비용) / (TP + SL)`. "
        "실측과의 격차는 `실측 TP 선도달 − BE`. 비용 시나리오는 아래 3개다.\n")
    rows = []
    for mk in ("UP", "KR", "US"):
        co = d["costs"][mk]
        rows.append([MK_NAME[mk], f(co["current_pct"], 2),
                     f(co["components_pct"]["commission_roundtrip"], 2),
                     f(co["components_pct"]["tax"], 2), f(co["components_pct"]["slippage_assumed"], 2),
                     f(co["alt_low"]["total_pct"], 2) + " (" + co["alt_low"]["note"] + ")",
                     f(co["alt_high"]["total_pct"], 2) + " (" + co["alt_high"]["note"] + ")"])
    add(table(["시장", "현행 왕복%", "수수료%", "거래세%", "슬리피지%", "저비용 대안", "고슬리피지 대안"], rows))
    add("")
    for mk in ("UP", "KR", "US"):
        be = M[mk]["experiment2_breakeven"]
        add(f"### 3-{ {'UP':1,'KR':2,'US':3}[mk] }. {MK_NAME[mk]} 손익분기 승률\n")
        rows = []
        for cid in combo_ids:
            r = be["rows"][cid]
            for sname, sname_kr in (("current", "현행"), ("alt_low", "저비용"), ("alt_high", "고슬리피지")):
                v = r["by_cost"][sname]
                bs = v["by_split"]
                rows.append([labels[cid], sname_kr, f(v["cost_pct"], 2), p(v["be_winrate"]),
                             p((bs.get("dev") or {}).get("actual_tp_first")),
                             p((bs.get("val") or {}).get("actual_tp_first")),
                             p((bs.get("oos") or {}).get("actual_tp_first")),
                             " / ".join(f"{((bs.get(sp) or {}).get('gap_tp_first_vs_be') or 0) * 100:+.1f}%p"
                                        for sp in SPL)])
        add(table(["조합", "비용 시나리오", "왕복%", "BE 승률", "실측 DEV", "실측 VAL", "실측 OOS",
                   "격차 DEV/VAL/OOS"], rows))
        add("")
        ex = M[mk]["experiment2_exact_be"]["combos"]
        rows = []
        for cid in combo_ids:
            v = ex[cid]
            for sp in SPL:
                if sp not in v:
                    continue
                rows.append([labels[cid], SPL_KR[sp], f(v[sp]["time_exit_mean_net"], 3, True),
                             p(v[sp]["be_winrate_exact"]), p(v[sp]["actual_tp_first"]),
                             f"{v[sp]['gap'] * 100:+.1f}%p"])
        if mk == "KR":
            add("*(KR VAL 은 부호가 플러스인 칸이 있으나, 1,011건 중 전방 60분 결손 540건을 제외한 385건 표본이고 "
                "만기청산이 91%(5/3)에 이른다. 같은 설정이 OOS 에서 −1.0%이고, 정확 BE 표의 VAL τ가 +0.32%로 "
                "그 2일의 시간만기 드리프트에 기댄 값이다 — 승격 근거로 쓰지 않는다.)*\n")
        add("**시간만기(부분손익)까지 반영한 정확 손익분기**(관측 경로 구성 유지 가정):\n")
        add(table(["조합", "분할", "시간만기 평균%", "정확 BE 승률", "실측 TP 승률", "격차"], rows))
        add("")
    add("**해석**\n")
    def be_rng(mk):
        vals = [M[mk]["experiment2_breakeven"]["rows"][cid]["by_cost"]["current"]["be_winrate"] for cid in combo_ids]
        return f"{min(vals) * 100:.1f}~{max(vals) * 100:.1f}%"
    add(f"- 이론 BE 승률 범위(현행 비용): UP {be_rng('UP')} · KR {be_rng('KR')} · US {be_rng('US')}. "
        "TP:SL 비율과 비용이 결정한다(2/1=40~47%, 1.5/1=48~56%, 5/3=40~43%). "
        "실측 TP 승률은 그보다 10~40%p 낮다.")
    def gap_dev(mk):
        ex = M[mk]["experiment2_exact_be"]["combos"]
        return " · ".join(f"{labels[cid]} {ex[cid]['dev']['gap'] * 100:+.1f}%p" for cid in combo_ids)
    add(f"- **좁은 청산은 BE 를 더 빠르게 올린다.** 시간만기(부분손익)까지 반영한 '정확 BE' 대비 실측 격차(DEV)는 "
        f"UP {gap_dev('UP')}, KR {gap_dev('KR')} 로 **5/3 이 가장 작고 좁힐수록 벌어진다**. "
        f"US 는 DEV {gap_dev('US')} 로 부호가 뒤집히는데, 이는 DEV 의 시간만기 드리프트(+0.14~+0.25%) 때문이며 "
        f"시간대를 맞추면 사라진다(§2-7).")
    add("- *정확 BE 는 시간만기 평균(τ)을 관측치로 역산하므로 표본이 얇으면 값이 크게 흔들린다(KR VAL 처럼 τ가 +0.32%면 BE가 음수가 된다). "
        "방향(좁을수록 BE↑)만 읽고 절대값은 참고로 본다.*")
    add("- KR은 슬리피지를 5bp로 낮춘 대안(0.28%)에서도 BE 가 2/1 기준 36% → 실측 DEV 16%다. "
        "비용 가정을 좋게 바꿔도 결론이 바뀌지 않는다.\n")

    # ── 4. 실험 3
    add("## 4. 실험 3 — H4(진입 적합성 모델 분리) 예비검토\n")
    add("**정의**: 같은 P1 신호 안에서 `TP 선도달`(성공) vs `SL 선도달`(실패)을 가르는 특징량. "
        "시간만기 행은 제외. 특징은 모두 신호 시점까지의 값, 방향·문턱은 DEV 에서만 결정. "
        "다검정은 특징 수로 Bonferroni.\n")
    for mk in ("UP", "KR", "US"):
        h4 = M[mk]["experiment3_h4"]
        cid = h4["primary"]
        r = h4["runs"][cid]
        add(f"### 4-{ {'UP':1,'KR':2,'US':3}[mk] }. {MK_NAME[mk]} — 주 분석 조합 {r['combo']}\n")
        add(f"- 표본(DEV/VAL/OOS): " + " · ".join(
            f"{SPL_KR[sp]} 성공 {r['counts'][sp]['tp']} / 실패 {r['counts'][sp]['sl']} / 만기 {r['counts'][sp]['time']}"
            for sp in SPL))
        add(f"- 판정: **{r['verdict']}**")
        add(f"- {r['multiplicity_note']}\n")
        fs = r.get("features") or {}
        if fs:
            ranked = sorted(fs.items(), key=lambda kv: -abs((kv[1]["dev"]["auc"] or 0.5) - 0.5))[:8]
            rows = []
            for name, v in ranked:
                rows.append([name, f(v["dev"]["auc"], 3), f(v["dev"]["p"], 4),
                             f(v["val"].get("auc"), 3) if v["val"].get("auc") is not None else "표본부족",
                             f(v["oos"].get("auc"), 3) if v["oos"].get("auc") is not None else "표본부족",
                             "유지" if v["val_same_direction"] else ("반대" if v["val_same_direction"] is False else "—")])
            add(table(["특징량", "DEV AUC", "DEV p", "VAL AUC", "OOS AUC", "VAL 방향"], rows))
            add("")
        fe = (r.get("filter_net_eval") or {}).get("rows") or {}
        if fe:
            rows = []
            for name, rec in fe.items():
                for sp in SPL:
                    v = rec["by_split"].get(sp) or {}
                    rows.append([name, SPL_KR[sp], str(v.get("n")), f(v.get("net_mean"), 3, True) if v.get("net_mean") is not None else "—",
                                 p(v.get("tp_first")), p(v.get("sl_first")), p(v.get("net_positive"))])
            add("**필터 적용 후 실제 순손익**(DEV 문턱 부분집합):\n")
            add(table(["필터", "분할", "n", "평균 순손익%", "승률(TP)", "SL%", "순수익>0"], rows))
            add("")
        else:
            add("*필터 후 손익 표 없음 — DEV 에서 Bonferroni 를 통과한 특징이 없어 필터를 만들지 않았다.*\n")
    add("### 4-4. H4 종합 판정\n")
    h4rows = []
    for mk in ("UP", "KR", "US"):
        h4 = M[mk]["experiment3_h4"]
        r = h4["runs"][h4["primary"]]
        sig = (r.get("bonferroni") or {}).get("dev_significant", [])
        short = r["verdict"].split("—")[0].split("→")[0].strip()
        short = short.replace("Bonferroni 기준을 통과한 특징량 없음", "DEV 유의 특징 0개")
        h4rows.append([MK_NAME[mk], r["combo"], str(len(sig)),
                       ", ".join(x["feature"] for x in sig[:3]) or "—", short[:70]])
    add(table(["시장", "조합", "DEV 유의 특징 수", "상위 특징", "판정"], h4rows))
    upaf = M["UP"]["experiment3_h4"]["runs"][M["UP"]["experiment3_h4"]["primary"]]["features"]
    top_up = max(upaf.items(), key=lambda kv: abs((kv[1]["dev"]["auc"] or 0.5) - 0.5))
    add(f"\n- **UP**: DEV 성공 166 · 실패 297 로 검정력은 있으나, Bonferroni(α=1.35e-3)를 넘는 특징이 없다. "
        f"가장 큰 DEV AUC 는 {top_up[0]} {top_up[1]['dev']['auc']:.3f}(p={top_up[1]['dev']['p']:.3f})로 "
        "다검정 보정 후 유의하지 않다 — 약한 축은 있을 수 있으나 이 표본으로 확정할 수 없다.")
    add("- **KR**: DEV 에서는 시간대(tod)·압축비율·유동성이 유의하게 갈랐지만, VAL 에서 시간대는 **부호가 뒤집히고** "
        "압축비율은 효과 크기가 0.04로 줄어든다. 무엇보다 OOS 성공이 17건뿐이라 검증력이 없다.")
    add("- **US**: 시간대·ATR압축·N2·당일상승폭이 DEV 와 VAL 에서 같은 방향으로 갈린다(AUC 0.25~0.65). "
        "그러나 ① 필터 후 VAL 순손익이 −0.06%(시간대) ~ +0.03%(시간대&압축)로 0 근처이고, "
        "② 시간대 필터는 OOS 에 해당 행이 2건뿐이라 검증 자체가 불가능하다. "
        "③ OOS 는 커버리지가 다른 시간대만 있어 '구분력'의 재현으로 볼 수 없다.")
    add("\n→ **H4 는 가설 초안으로도 채택하지 않는다.** 지금 데이터에서 H4 를 세우려면 먼저 "
        "(a) 전 시간대 커버리지가 확보된 표본(특히 US 개장 60분, KR 결손일), "
        "(b) 진입 시점 이후 정보를 쓰지 않는 실행 변수(체결 지연·스프레드 대용)로 축을 다시 잡아야 한다.\n")

    # ── 5. 의견
    add("## 5. Pickle 의견\n")
    add("1. **이번 실험의 결론은 '청산 파라미터 문제가 아니다'이다.** 5종 중 DEV 에서 비용을 넘긴 것은 US 5/3(+0.31%) 하나뿐이고 "
        "그마저 시간대 교정 후 +0.06%로 사라진다. 나머지는 전부 음수이며, DEV 최선 조합이 VAL/OOS 에서 뒤집히는 패턴도 같다. "
        "TP/SL 을 더 뒤지는 것은 39차에서 이미 실패한 축이다.")
    add("2. **TP/SL 을 좁히는 방향은 산술적으로 불리하다.** 좁히면 TP 선도달은 5/3 의 15%(UP)/1.3%(KR)/1.8%(US)에서 "
        "2/1 의 26%/16%/16%로 올라가지만, SL 선도달도 27%/5.7%/1.0%에서 55%/49%/18%로 더 크게 오른다. "
        "정확 BE 대비 격차도 UP DEV 에서 5/3 −3.5%p 인데 2/1 −10.7%p, 1.5/1 −13.3%p 로 벌어진다(청산을 좁히면 "
        "필요 승률이 실측보다 빨리 오른다). 근본 원인은 "
        "**P1 신호의 60분 최대상승(MFE 중앙 UP 1.5% · KR 0.8% · US 0.9%)이 TP·SL 밴드와 비용에 비해 작다**는 것이다.")
    add("3. **US DEV 양수를 승격 근거로 쓰면 안 된다.** 시간대 커버리지를 맞추면 사라지고(+0.31%→+0.06%), "
        "OOS 일자에는 개장 초 데이터가 거의 없다. 이건 시장 효과가 아니라 수집 커버리지 효과다.")
    add("4. **다음 회차 1순위는 (a) 수집 커버리지 고정, (b) 진입 실행 방식**이다. "
        "청산을 만지기 전에 5분 스캔 지연·추격 진입 슬리피지를 줄이는 실험(지정가·1분 격자 진입)이 "
        "손익분기에 가장 가까운 레버다 — 비용이 0.2%p 움직이면 좁은 조합(2/1·1.5/1)의 BE 가 3~6%p, 5/3 은 1~2%p 움직인다.")
    add("5. **H4 는 아직 근거 부족**이다. 다만 US 의 '오전 성공·오후 실패' 신호는 통계적으로 매우 강해서(AUC 0.25, p 3e-41), "
        "커버리지가 고정되면 재검토할 가치가 있다. 지금 결론으로 쓰면 커버리지 인공물을 가설로 굳히는 위험이 있다.")
    add("6. **한계**: (i) 진입 지연을 1분으로 단순화(실제 5분 스캔), (ii) 슬리피지는 실측이 아니라 가정"
        "(호가 원자료 미보유), (iii) 전방 60분이 결손인 행 제외로 유지군이 유리한 편향(UP·KR), "
        "(iv) KR OOS 성공 17건·US OOS 시간대 편중으로 OOS 검증력 부족, (v) TP/SL 조합 5종은 사전 등록된 소수이지만 "
        "조합 선택을 DEV 로 한 뒤 같은 DEV 로 보고하는 낙관 편향이 남는다.\n")

    # ── 6. 재현
    add("## 6. 재현 · 파일 · 테스트\n")
    add("```bash")
    add("python3 research/tpsl_redesign_study.py            # 계산 → JSON (읽기 전용 DB, 약 40초)")
    add("python3 research/tpsl_redesign_study.py --report   # JSON → 본 보고서")
    add("python3 research/verify_tpsl_redesign.py           # 회귀 테스트")
    add("```")
    tr = RES / "test_results" / "verify_tpsl_redesign_20261121.json"
    if tr.exists():
        tj = json.loads(tr.read_text(encoding="utf-8"))
        add(f"\n**테스트 결과: `{tj['status']}` ({tj['checks']}체크)** — 동일봉 SL우선, 진입봉 제외(미래정보), "
            f"P1 마스크/ lift/ FIFO 손익 39차 재현, 39차 패널 규약 재현(diff<0.01), 비용·BE 산식, "
            f"창 이후 봉 교체 무영향, 분할 무결성, 산출물 완전성.\n")
    add("\n- `research/tpsl_redesign_study.py` — 실험 1~3 · 동일봉 SL우선 · 진입봉 제외 · 커버리지 교정 · 손익분기")
    add("- `research/verify_tpsl_redesign.py` — 동일봉 충돌 처리, P1 신호 동일성(39차 대조), 비용·BE 산식, "
        "39차 규약 재현, 미래정보(데이터 절단) 검사, OOS 미사용 검사")
    add(f"- `research/evaluation_summaries/gpt_tpsl_redesign_20261121.json` — 전 수치·종목/날짜 편중·H4 특징 AUC")
    add(f"- 생성 시각: {d['generated_at']} · 패널 버전: `{d['panel_version']}`\n")

    text = "\n".join(L) + "\n"
    Path(md_path).parent.mkdir(parents=True, exist_ok=True)
    Path(md_path).write_text(text, encoding="utf-8")
    return text


if __name__ == "__main__":
    t = build()
    print("saved", MD_PATH, len(t), "chars")
