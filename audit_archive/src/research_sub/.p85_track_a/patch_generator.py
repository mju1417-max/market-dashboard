#!/usr/bin/env python3
"""daily_report_generator.py 패치 — MD·JSON·텔레그램 요약이 같은 계산에서 나오게 (제85차 1항).

① m["pnl"] 에 04:00 확정 기준 3슬롯·MDD·승수 추가
② (7) 문단: 04:00 확정(390) 우선 + 이벤트 재구성(432) 분리
③ 첫 문장: rec_id 10건의 시장 분해(UP 7·KR 3)와 실전 추천 0건 명시
④ 3절: 제82차(이전 창) vs 이번 창 분리 — '불일치' 판정 제거
⑤ 한계 문단: 하드코딩 133/127 제거 → 계산값
"""
import re, sys
from pathlib import Path

P = Path("<WORKSPACE>/research/daily_report_generator.py")
s = P.read_text(encoding="utf-8")
n0 = len(s)

# ① 확정 기준 슬롯·MDD·승수
old = '''        conf_sum = sum(tb["confirmed_sum_pnl_window"] or 0.0 for tb in m["tracks"])
        conf_n = sum(tb["confirmed_by_cutoff"] for tb in m["tracks"])
'''
new = '''        conf_sum = sum(tb["confirmed_sum_pnl_window"] or 0.0 for tb in m["tracks"])
        conf_n = sum(tb["confirmed_by_cutoff"] for tb in m["tracks"])
        # 85차 1항: 04:00 확정 인지분만의 3슬롯·MDD·승수 (이벤트 기준 값과 섞지 않는다)
        conf_rows = []
        for tb in m["tracks"]:
            _st = {t.get("id"): t.get("status") for t in tb.get("liquidation_timeline") or []}
            for r in tb["trades_window"]:
                if _st.get(r["id"]) == "4시 확정 포함":
                    conf_rows.append(dict(entry_ep=r["entry_ep"], exit_ep=r["exit_ep"],
                                          pnl=r["pnl"], symbol=r["symbol"]))
        c_ret, c_mdd, _c_skip = capital_curve(conf_rows) if conf_rows else (None, None, 0)
        c_pnl = [r["pnl"] for r in conf_rows]
'''
assert old in s
s = s.replace(old, new, 1)

old = '''                    "slot3_return": ret, "slot3_mdd": mdd, "slot3_skipped": skipped,
                    "n": len(pnl_all), "wins": sum(1 for x in pnl_all if x > 0),'''
new = '''                    "slot3_return": ret, "slot3_mdd": mdd, "slot3_skipped": skipped,
                    "slot3_return_confirmed": c_ret, "slot3_mdd_confirmed": c_mdd,
                    "wins_confirmed": sum(1 for x in c_pnl if x > 0) if c_pnl else None,
                    "n": len(pnl_all), "wins": sum(1 for x in pnl_all if x > 0),'''
assert old in s
s = s.replace(old, new, 1)

# ② (7) 문단
old = '''        A("**(7) 비용 차감 손익·낙폭** — %s" % (
            ("합계 %s%%p · 건당 %s%%p · 3슬롯 자본곡선 %s%% · 실현 MDD %s%% · 승 %s/%s" % (
                f(m["pnl"]["sum_window"], 3), f(m["pnl"]["mean_window"], 4),
                f(m["pnl"]["slot3_return"], 4), f(m["pnl"]["slot3_mdd"], 3, sign=False),
                n(m["pnl"]["wins"]), n(m["pnl"]["n"])))
            if m["pnl"]["n"] else "이 창에 확정 청산 0건 → 손익·MDD `해당없음`(0으로 계상하지 않음)"))'''
new = '''        if m["pnl"]["n_confirmed"]:
            A("**(7) 비용 차감 손익·낙폭** — **04:00 확정 %s건 기준**: 합계 **%s%%p** · 건당 **%s%%p** · "
              "3슬롯 자본곡선 **%s%%** · 실현 MDD **%s%%** · 승 **%s/%s**" % (
                  n(m["pnl"]["n_confirmed"]), f(m["pnl"]["sum_confirmed"], 3),
                  f(m["pnl"]["mean_confirmed"], 4),
                  f(m["pnl"]["slot3_return_confirmed"], 4),
                  f(m["pnl"]["slot3_mdd_confirmed"], 3, sign=False),
                  n(m["pnl"]["wins_confirmed"]), n(m["pnl"]["n_confirmed"])))
            if m["pnl"]["n"]:
                A("  - **이벤트 시각 재구성(%s건, 04:00 확정 지표 아님·별도 열)**: 합계 %s%%p · 건당 %s%%p · "
                  "3슬롯 %s%% · MDD %s%% · 승 %s/%s" % (
                      n(m["pnl"]["n"]), f(m["pnl"]["sum_window"], 3), f(m["pnl"]["mean_window"], 4),
                      f(m["pnl"]["slot3_return"], 4), f(m["pnl"]["slot3_mdd"], 3, sign=False),
                      n(m["pnl"]["wins"]), n(m["pnl"]["n"])))
        else:
            A("**(7) 비용 차감 손익·낙폭** — 04:00 확정 청산 0건 → 손익·MDD `해당없음`(0으로 계상하지 않음)%s" % (
                (" · 이벤트 시각 재구성 %s건: 합계 %s%%p · 건당 %s%%p (확정 지표 아님)" % (
                    n(m["pnl"]["n"]), f(m["pnl"]["sum_window"], 3), f(m["pnl"]["mean_window"], 4)))
                if m["pnl"]["n"] else ""))'''
assert old in s
s = s.replace(old, new, 1)

# ③ 첫 문장
old = '''    A("%s~%s 사이 **04:00까지 확정 인지된 모의 청산 %s건(UP) · KR %s건 · US %s건**, 비용 차감 건당 평균 UP %s%%/건, "
      "`message_link`로 발송이 증명된 rec_id는 **%s건(UP)**입니다(모의 청산과 합산 금지). "'''
new = '''    _up_rec = len(((delivery["by_market"] or {}).get("UP") or {}).get("rec_ids") or [])
    _kr_rec = len(((delivery["by_market"] or {}).get("KR") or {}).get("rec_ids") or [])
    A("%s~%s 사이 **04:00까지 확정 인지된 모의 청산 %s건(UP) · KR %s건 · US %s건**, 비용 차감 건당 평균 UP %s%%/건, "
      "`message_link` 참조 목록 rec_id는 **%s건**(UP %s·KR %s)이며 **전부 점검·모의 체결/청산 속보 경유 — 실전 추천 발송은 0건**입니다"
      "(모의 청산과 합산 금지). "'''
assert old in s
s = s.replace(old, new, 1)

old = '''          f(ups["pnl"]["mean_confirmed"], 4),'''
new = '''          f(ups["pnl"]["mean_confirmed"], 4),
          n((delivery["by_market"].get("UP", {}).get("rec_ids") or []).__len__()
            + (delivery["by_market"].get("KR", {}).get("rec_ids") or []).__len__()),
          n(_up_rec), n(_kr_rec),'''
assert old in s
s = s.replace(old, new, 1)

# ④ 3절 제목·판정
old = '''    A("## 3. 7-3 수치 정합 (제82차)")'''
new = '''    A("## 3. 창 분리 — 제82차(이전 창) vs 이번 창 (제85차 1항)")
    A("")
    A("> 서로 **다른 기간**의 결과를 같은 표에서 '불일치'로 판정하지 않는다. 제82차 창은 기록값을 그대로 보존하고, "
      "이번 창 수치는 별도 절(2절)에서 04:00 확정/이벤트 재구성으로 나눠 적는다.")'''
assert old in s
s = s.replace(old, new, 1)

for a, b in (('"일치" if c[0]["ok"] else "불일치"', '"일치" if c[0]["ok"] else "이전 창 값(비교 대상 아님)"'),
             ('"일치" if c[1]["ok"] else "불일치"', '"일치" if c[1]["ok"] else "이전 창 값(비교 대상 아님)"'),
             ('"일치" if c[2]["ok"] else "불일치"', '"일치" if c[2]["ok"] else "이전 창 값(비교 대상 아님)"'),
             ('"일치" if c[3]["ok"] else "불일치"', '"일치" if c[3]["ok"] else "이전 창 값(비교 대상 아님)"')):
    s = s.replace(a, b)

# ⑤ 한계 문단
old = '''                  "이번 창은 이벤트 133건 중 127건 확정, 6건이 04:00 이후 확정이다. 확정 인지 시각이 없는 장부"'''
new = '''                  "이번 창은 이벤트 %s건 중 %s건이 04:00까지 확정, %s건이 04:00 이후 확정, %s건은 확정시각 미확인"
                  "(별도 모의 포트폴리오 장부)이다. 확정 인지 시각이 없는 장부"
                  % (n(sum(m2["event_in_window"] for m2 in markets["UP"]["tracks"]) + _pf_ev),
                     n(sum(m2["confirmed_by_cutoff"] for m2 in markets["UP"]["tracks"])),
                     n(sum(m2["confirmed_after_cutoff"] for m2 in markets["UP"]["tracks"])),
                     n(_pf_unk)) +'''
assert old in s
s = s.replace(old, new, 1)

# _pf_ev/_pf_unk 정의를 limits 계산 직전에 넣는다
old = '''    limits = []
    for mk in ("UP", "KR", "US"):'''
new = '''    limits = []
    _pf = markets["UP"].get("portfolio") or {}
    _pf_ev = int(_pf.get("event_in_window") or 0)
    _pf_unk = int(_pf.get("confirm_unknown") or 0)
    for mk in ("UP", "KR", "US"):'''
assert old in s
s = s.replace(old, new, 1)

P.write_text(s, encoding="utf-8")
print("patched", n0, "->", len(s))
