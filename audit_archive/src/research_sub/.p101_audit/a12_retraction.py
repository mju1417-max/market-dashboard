#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑫ 오염 추적·철회 표시 + 정정 전후 대조표(retraction_summary).

- 코드 스캔으로 roll_max_end 의존 실험을 전수 목록화(정적 증거).
- 원 보고서·백데이터에 **철회 배너만 추가**(기존 수치 보존).
- 04시 보고/GitHub 용 retraction_summary 를 out_retraction.json 으로 저장.
"""
from __future__ import annotations

import json
import os
import re

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys_dir = os.path.join(HERE, "..")
import sys
sys.path.insert(0, HERE)
import audit_common as A  # noqa: E402

RES = "<WORKSPACE>/research"


# ── 1. 오염 추적 (정적 코드 스캔)
DEPENDENTS = [
    {"report": "research/reports/p101_holding_asymmetric_20261128.md",
     "backdata": "research/evaluation_summaries/p101_holding_asymmetric_20261128.json",
     "engine": ["research/.p101/p101_core2.py", "research/.p101/p101_extract.py", "research/.p101/p101_analyze.py"],
     "kind": "direct"},
    {"report": "research/reports/gpt_99th_90d_conditional_exit_20261128.md",
     "backdata": "research/evaluation_summaries/gpt_99th_90d_conditional_exit_20261128.json",
     "engine": ["research/.p103_path/build_paths.py", "research/.p103_path/build_e1_mat.py"],
     "kind": "inherited_E1"},
    {"report": "research/reports/gpt_99th_r2_usds_and_micro_20261128.md",
     "backdata": "research/evaluation_summaries/gpt_99th_r2_usds_and_micro_20261128.json",
     "engine": ["research/.p103/build_r2.py", "research/.p103/micro_cov.py", "research/.p103/build_panel.py",
                "research/.p103/micro_analysis.py", "research/.p103/micro_extra.py", "research/.p103/assemble.py"],
     "kind": "independent"},
    {"report": "scheduled-actions/🔬-p101-깊은할인-트레일-shadow/action.md",
     "backdata": "scheduled-actions/🔬-p101-깊은할인-트레일-shadow/state/p101_deep_disc_trail12_shadow.json",
     "engine": ["scheduled-actions/🔬-p101-깊은할인-트레일-shadow/runner/p101_deep_disc_trail12_shadow.py"],
     "kind": "independent_live"},
]
PAT = re.compile(r"roll_max_end|roll_min_end|p101_core2|p101_extract|\.p101/out|deep_UP90")


def scan(paths):
    hits = []
    for p in paths:
        fp = os.path.join("<WORKSPACE>", p)
        if not os.path.exists(fp):
            hits.append({"file": p, "exists": False, "matches": []})
            continue
        txt = open(fp, encoding="utf-8", errors="ignore").read()
        m = []
        for ln, line in enumerate(txt.splitlines(), 1):
            if PAT.search(line):
                m.append({"line": ln, "text": line.strip()[:160]})
        hits.append({"file": p, "exists": True, "matches": m})
    return hits


trace = []
for d in DEPENDENTS:
    h = scan(d["engine"])
    n_hit = sum(len(x["matches"]) for x in h)
    uses_buggy = any(re.search(r"roll_max_end|roll_min_end", x["text"]) for y in h for x in y["matches"])
    uses_core = any("p101_core2" in x["text"] for y in h for x in y["matches"])
    uses_npz = any(".p101/out" in x["text"] or "deep_UP90" in x["text"] for y in h for x in y["matches"])
    verdict = {"direct": "RETRACTED", "inherited_E1": "PARTIAL_RETRACTED",
               "independent": "VALID", "independent_live": "VALID_LIVE"}[d["kind"]]
    trace.append(dict(report=d["report"], backdata=d.get("backdata"), kind=d["kind"], engine=d["engine"],
                      matched_lines=n_hit, uses_roll_max_end=bool(uses_buggy), imports_p101_core2=bool(uses_core),
                      loads_p101_npz=bool(uses_npz), verdict=verdict, evidence=h))
    print(f"{verdict:18s} {d['report']}  (roll={uses_buggy} core={uses_core} npz={uses_npz}, hits={n_hit})")

# ── 2. 철회 배너 삽입(수치 보존)
BANNER_P101 = """
> ## ⚠ 철회 (RETRACTED) — 2026-11-28 15:10 KST
> **이 보고서·백데이터의 수치는 유효하지 않습니다.** `research/.p101/p101_core2.py roll_max_end()` 의 **look-ahead 버그**(i 시점에 최대 1,439분 뒤 고가 참조)로, `dist_hi1440`(24h 고점 대비) 기반 표본 선택 전체가 오염됐습니다.
> - 원 표본 UP90 1,583건 중 **48.0%(760건)** 가 인과 기준 −10% 미달(가짜 신호)
> - 정정 후(인과): UP90 OOS 24h **+0.02%** / 트레일12% **+0.13%** (원 +3.14 / +3.22), 라이브 UP 19일 **−0.88 / −0.59**
> - 검증·정정 원문: `research/reports/gpt_99th_p101_audit_and_gen3_20261128.md` · 백데이터 `research/evaluation_summaries/gpt_99th_p101_audit_and_gen3_20261128.json`
> - **아래 본문 수치는 삭제하지 않고 보존합니다. 인용·재사용 금지.**
"""
BANNER_90D = """
> ## ⚠ 부분 철회 (PARTIALLY RETRACTED) — 2026-11-28 15:10 KST
> **E1(24h 고점 −10% 진입, 1,583건) 계열 결론은 유효하지 않습니다.** E1 은 `research/.p101/out/deep_UP90.npz`(=`p101_core2.roll_max_end` look-ahead 버그로 만들어진 표본)를 그대로 사용하므로 오염을 승계합니다. 대상: **결론 1~4**, 경로 분해·조건부 청산·오라클 상한·정책표, "1440분 > 120분" 및 "오라클 +2.43 < 24h +3.14" 비교.
> - E1 표본의 48.0%가 인과 기준 −10% 미달. 인과 재계산 시 E1 OOS 24h는 +3.14 → **+0.02%**.
> - **E2(현행 GEN3 눌림, `pos_day`·`r60`·거래대금 기반)는 `roll_max_end` 를 쓰지 않아 유효**합니다(결론 5). 단 "24h +3.14"와의 비교는 무효.
> - 근거: `research/reports/gpt_99th_p101_audit_and_gen3_20261128.md` §9.
"""
BANNER_R2 = """
> ## ✅ 무관·유효 (UNAFFECTED) — 2026-11-28 15:10 KST
> 이 보고서의 엔진(`research/.p103/*`)은 `roll_max_end`·`roll_min_end`·`p101_core2`·`.p101/out/*.npz` 를 **전혀 사용하지 않습니다**(정적 코드 스캔 일치 0건, §9 trace). 원장·1분봉·호가 DB 기반 독립 계산이므로 **P101 look-ahead 정정의 영향을 받지 않습니다.**
"""
BANNERS = [
    ("reports/p101_holding_asymmetric_20261128.md", BANNER_P101),
    ("reports/gpt_99th_90d_conditional_exit_20261128.md", BANNER_90D),
    ("reports/gpt_99th_r2_usds_and_micro_20261128.md", BANNER_R2),
]


def insert_banner(rel, banner):
    fp = os.path.join(RES, rel)
    txt = open(fp, encoding="utf-8").read()
    if "RETRACTED) — 2026-11-28 15:10" in txt or "UNAFFECTED) — 2026-11-28 15:10" in txt:
        return "already"
    # YAML front matter 끝(두 번째 ---) 뒤에 삽입
    parts = txt.split("\n---\n", 1)
    if txt.startswith("---") and len(parts) == 2:
        new = "---\n" + parts[0][3:] + "\n---\n" + banner + parts[1]
    else:
        new = banner + "\n" + txt
    open(fp, "w", encoding="utf-8").write(new)
    return "inserted"


for rel, b in BANNERS:
    st = insert_banner(rel, b)
    print(f"banner {rel}: {st}")

for rel, key, banner in (
        ("evaluation_summaries/p101_holding_asymmetric_20261128.json", "_retraction", BANNER_P101),
        ("evaluation_summaries/gpt_99th_90d_conditional_exit_20261128.json", "_retraction", BANNER_90D),
        ("evaluation_summaries/gpt_99th_r2_usds_and_micro_20261128.json", "_validation", BANNER_R2)):
    fp = os.path.join(RES, rel)
    d = json.load(open(fp, encoding="utf-8"))
    if key in d:
        print(f"json {rel}: already")
        continue
    txt = " ".join(l.strip("> ").strip() for l in banner.strip().splitlines())
    d[key] = {"status": "RETRACTED" if key == "_retraction" else "UNAFFECTED",
              "at_kst": "2026-11-28T15:10+09:00", "note": txt,
              "evidence": "research/reports/gpt_99th_p101_audit_and_gen3_20261128.md §9",
              "numbers_preserved": True}
    json.dump(d, open(fp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"json {rel}: added {key}")

# ── 3. 정정 전후 대조표
meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
RS = {"generated_kst": "2026-11-28", "title": "P101 look-ahead 정정 전후 대조",
      "note": "비용 차감 순수익(%p). before=원 표본(버그 피처 선택), after=인과 재추출 표본. CI=일블록 부트스트랩 3,000회 95%.",
      "markets": {}, "totals": {}}

for mkt in ["UP90", "UP", "KR", "US"]:
    split = int(meta[mkt]["split_day"])
    old = A.load_exact(A.DEEP_FILES[mkt])
    new = np.load(os.path.join(HERE, "causal", f"deepc_{mkt}.npz"))
    g = A.Grid(mkt)
    old_keys = {(g.syms[int(s)], int(t)) for s, t in zip(old["sym"], old["t"])}
    new_keys = {(g.syms[int(s)], int(t)) for s, t in zip(new["sym"], new["t"])}
    common = old_keys & new_keys
    removed = old_keys - new_keys
    added = new_keys - old_keys

    def mask(keys_arr, syms_arr, t_arr, want):
        return np.array([(g.syms[int(s)], int(t)) in want for s, t in zip(syms_arr, t_arr)])

    # 제거군 세분: 인과 dist(같은 분)로 '가짜' vs '조건은 맞지만 쿨다운 재배치' 구분
    from a7_causal_extract import ffill_close, roll_max_trailing
    need = {int(s_) for s_, t_ in zip(old["sym"], old["t"])
            if (g.syms[int(s_)], int(t_)) in removed}
    dmap = {}
    for s_ in need:
        nm = g.syms[int(s_)]
        j = g.col_of.get(nm)
        if j is None:
            continue
        C_ = g.close[:, j].astype(np.float64)
        H_ = g.high[:, j].astype(np.float64)
        K_ = g.keep[:, j]
        hi_ = roll_max_trailing(np.where(K_, H_, -np.inf), 1440)
        with np.errstate(invalid="ignore"):
            dmap[int(s_)] = (ffill_close(C_, K_) / hi_ - 1.0) * 100.0
    fake = cond_only = 0
    for s_, t_ in zip(old["sym"], old["t"]):
        if (g.syms[int(s_)], int(t_)) not in removed:
            continue
        arr = dmap.get(int(s_))
        if arr is None or not np.isfinite(arr[int(t_)]):
            continue
        if arr[int(t_)] > -10.0:
            fake += 1
        else:
            cond_only += 1

    m_old = mask(None, old["sym"], old["t"], common)
    m_rem = mask(None, old["sym"], old["t"], removed)
    m_new = mask(None, new["sym"], new["t"], added)
    m_com = mask(None, new["sym"], new["t"], common)

    day_o = old["day"].astype(int)
    day_n = new["day"].astype(int)

    def stat(day, x, sub=None):
        if sub is not None:
            day, x = day[sub], x[sub]
        return A.dayboot(day, x)

    blk = dict(
        before=dict(n=int(len(old["day"])), is_=int((day_o < split).sum()), oos=int((day_o >= split).sum()),
                    h1440=stat(day_o, old["hold1440"]), tr12=stat(day_o, old["tr12"]),
                    h1440_oos=stat(day_o, old["hold1440"], day_o >= split),
                    tr12_oos=stat(day_o, old["tr12"], day_o >= split)),
        after=dict(n=int(len(new["day"])), is_=int((day_n < split).sum()), oos=int((day_n >= split).sum()),
                   h1440=stat(day_n, new["ret1440"]), tr12=stat(day_n, new["ret_tr12"]),
                   h1440_oos=stat(day_n, new["ret1440"], day_n >= split),
                   tr12_oos=stat(day_n, new["ret_tr12"], day_n >= split)),
        common=dict(n=int(len(common)),
                    h1440_before=stat(day_o, old["hold1440"], m_old), h1440_after=stat(day_n, new["ret1440"], m_com)),
        removed=dict(n=int(len(removed)), h1440=stat(day_o, old["hold1440"], m_rem),
                     dist_bug_p50=float(np.nanmedian(old["dist_hi1440"][m_rem])) if m_rem.any() else None,
                     n_fake=int(fake), n_condition_only=int(cond_only)),
        added=dict(n=int(len(added)), h1440=stat(day_n, new["ret1440"], m_new)),
    )
    blk["delta_h1440_oos"] = (blk["after"]["h1440_oos"]["mean"] or 0) - (blk["before"]["h1440_oos"]["mean"] or 0)
    blk["delta_tr12_oos"] = (blk["after"]["tr12_oos"]["mean"] or 0) - (blk["before"]["tr12_oos"]["mean"] or 0)
    RS["markets"][mkt] = blk
    print(f"\n{mkt}: before {blk['before']['n']} / after {blk['after']['n']} | 공통 {len(common)} · 제외(가짜) {len(removed)} · 신규 {len(added)}")
    print(f"  OOS 24h  {blk['before']['h1440_oos']['mean']:+.2f} → {blk['after']['h1440_oos']['mean']:+.2f} (Δ{blk['delta_h1440_oos']:+.2f})"
          f" | 트레일 {blk['before']['tr12_oos']['mean']:+.2f} → {blk['after']['tr12_oos']['mean']:+.2f}")
    print(f"  제외군 24h(원 표본 기준) {blk['removed']['h1440']['mean']:+.2f}% | 신규군 24h(인과) {blk['added']['h1440']['mean']:+.2f}%")

RS["totals"] = {
    "n_before": int(sum(v["before"]["n"] for v in RS["markets"].values())),
    "n_after": int(sum(v["after"]["n"] for v in RS["markets"].values())),
    "n_common": int(sum(v["common"]["n"] for v in RS["markets"].values())),
    "n_removed": int(sum(v["removed"]["n"] for v in RS["markets"].values())),
    "n_added": int(sum(v["added"]["n"] for v in RS["markets"].values())),
    "up90_oos_before": RS["markets"]["UP90"]["before"]["h1440_oos"]["mean"],
    "up90_oos_after": RS["markets"]["UP90"]["after"]["h1440_oos"]["mean"],
    "up19_before": RS["markets"]["UP"]["before"]["h1440"]["mean"],
    "up19_after": RS["markets"]["UP"]["after"]["h1440"]["mean"],
}
json.dump({"trace": trace, "retraction_summary": RS}, open(os.path.join(HERE, "out_retraction.json"), "w"),
          ensure_ascii=False, indent=1, default=str)
print("\nwrote out_retraction.json")
