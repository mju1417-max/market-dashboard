#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_tpsl_redesign.py — 40차 P1 TP/SL 재설계 산출물 자체검증(무과금, 20~40초).

검사 항목
  1) 합성 봉 단위검사 — 동일봉 TP·SL 동시 터치 → SL 선도달(보수), 갭 SL 체결, TP 지정가 체결, 시간만기
  2) 진입봉 제외(미래정보 차단) — 진입봉의 고점이 TP를 넘어도 체결로 세지 않는다
  3) 전방 결손·세션경계 — 창이 모자란 행은 '무효'로 빠진다
  4) P1 신호 동일성 — 39차 `n1_n9_lift_study` P1 마스크와 완전 일치, lift/FIFO 손익 재현(39차 JSON)
  5) 39차 패널 규약 재현 — `net60_d0` 와 차이 < 0.01
  6) 비용·손익분기 산식 — FEE 분해 합, BE 정의(w·net_tp+(1−w)·net_sl=0), 정확 BE 항등식
  7) 미래정보 없음(구현) — 창 이후 봉을 극단값으로 바꿔도 결과 동일
  8) 분할·선택 규칙 — DEV/VAL/OOS 날짜 중복 없음, 조합 선택은 DEV 최대값(=VAL/OOS 미사용)
  9) 산출물 완전성 — JSON 필수 키·5조합×3분할, 보고서 존재·핵심 수치 일치

사용: python3 research/verify_tpsl_redesign.py
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc          # noqa: E402
import n1_n9_lift_study as n9        # noqa: E402
import tpsl_redesign_study as T      # noqa: E402
from market_common import FEE         # noqa: E402

JSON_PATH = RES / "evaluation_summaries" / "gpt_tpsl_redesign_20261121.json"
REPORT = RES / "reports" / "gpt_tpsl_redesign_report_20261121.md"
LIFT39 = RES / "evaluation_summaries" / "n1_n9_lift_study_20261121.json"

fails: list[str] = []
PASS_COUNT = [0]
TS = "2026-11-21"


def check(name: str, cond: bool, detail: str = "") -> None:
    print(("PASS " if cond else "FAIL ") + name + (f" | {detail}" if detail else ""))
    if cond:
        PASS_COUNT[0] += 1
    else:
        fails.append(name)


# ─────────────────────────────────────────── 합성 봉 헬퍼
def synth(n: int = 200, start_tod: int = 9 * 60) -> dict:
    """UP(24h) 합성 1분봉. ts는 KST 09:00 부터 1분 간격."""
    base = 1763600000                    # 2025-11-20 근처 임의 시각(연속성만 중요)
    ts = np.array([base + 60 * i for i in range(n)], dtype=np.int64)
    o = np.full(n, 100.0)
    h = np.full(n, 100.4)
    l = np.full(n, 99.6)
    c = np.full(n, 100.0)
    v = np.full(n, 10.0)
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=c * v)


def fake_P(bars: dict) -> dict:
    """패널 행 인덱스 = 봉 인덱스 인 가짜 패널(단위검사 전용)."""
    n = len(bars["ts"])
    return dict(sym=np.zeros(n, dtype=np.int32), sym_names=["SYN"], ts=bars["ts"].astype(np.int64),
                day=np.array(["2026-11-20"] * n, dtype=object))


def run_synth(bars: dict, rows: np.ndarray, tp: float, sl: float, fee: float = 0.20,
              H: int = 60, lag: int = 1, include_entry_bar: bool = False) -> dict:
    ctx = T.BarCtx("UP", {"SYN": bars})
    P = fake_P(bars)
    return T.simulate(ctx, P, rows, tp, sl, fee, H=H, lag=lag, include_entry_bar=include_entry_bar)


def test_units() -> None:
    print("\n[1~3] 합성 봉 단위검사")
    # 1) 동일봉 TP·SL 동시 터치 → SL 우선
    b = synth()
    r = 100
    b["h"][r + 3] = 102.5      # 진입가 100 → +2% 이상
    b["l"][r + 3] = 98.5       # −1% 이하도 같은 봉
    sim = run_synth(b, np.array([r]), 0.02, 0.01)
    check("동일봉 동시터치 → SL 선도달", int(sim["code"][0]) == 2 and bool(sim["same_bar"][0]),
          f"code={int(sim['code'][0])} same={bool(sim['same_bar'][0])}")
    check("동일봉 SL 체결가 = −SL", abs(sim["gross"][0] + 1.0) < 1e-9, f"gross={sim['gross'][0]:.4f}")

    # 2) TP만 터치 → TP 지정가 체결
    b = synth()
    b["h"][r + 5] = 102.3
    sim = run_synth(b, np.array([r]), 0.02, 0.01)
    check("TP 선도달 & 체결가=TP", int(sim["code"][0]) == 1 and abs(sim["gross"][0] - 2.0) < 1e-9,
          f"code={int(sim['code'][0])} gross={sim['gross'][0]:.4f}")
    check("net = gross − 비용", abs(sim["net"][0] - (2.0 - 0.20)) < 1e-9, f"net={sim['net'][0]:.4f}")

    # 3) 갭 하락: 봉 시가가 SL 아래 → 시가 체결(불리)
    b = synth()
    b["o"][r + 4] = 97.5
    b["h"][r + 4] = 98.0
    b["l"][r + 4] = 96.0
    sim = run_synth(b, np.array([r]), 0.02, 0.01)
    check("갭 하락 SL → 봉 시가 체결", int(sim["code"][0]) == 2 and abs(sim["gross"][0] + 2.5) < 1e-9,
          f"gross={sim['gross'][0]:.3f}")

    # 4) 60분 내 미도달 → 시간만기(진입 후 60분 봉 종가)
    b = synth()
    b["c"][r + 1 + 60] = 100.7
    sim = run_synth(b, np.array([r]), 0.05, 0.03)
    check("시간만기 코드·가격", int(sim["code"][0]) == 3 and abs(sim["gross"][0] - 0.7) < 1e-9,
          f"code={int(sim['code'][0])} off={int(sim['exit_off'][0])} gross={sim['gross'][0]:.3f}")
    check("시간만기 오프셋 = 61분(신호봉 기준)", int(sim["exit_off"][0]) == 61, str(int(sim["exit_off"][0])))

    # 5) 진입봉 제외: 진입봉 고점이 TP를 넘어도 체결 아님
    b = synth()
    b["h"][r + 1] = 103.0      # 진입봉 자체의 고점(진입 전에 지나간 값)
    sim_clean = run_synth(b, np.array([r]), 0.02, 0.01, include_entry_bar=False)
    sim_panel = run_synth(b, np.array([r]), 0.02, 0.01, include_entry_bar=True)
    check("진입봉 고점은 체결로 세지 않음", int(sim_clean["code"][0]) == 3, f"code={int(sim_clean['code'][0])}")
    check("(대조) 39차 규약은 진입봉 고점을 체결로 셈", int(sim_panel["code"][0]) == 1,
          f"code={int(sim_panel['code'][0])}")

    # 6) 전방 창이 모자란 행(배열 끝) → 무효
    b = synth()
    sim = run_synth(b, np.array([len(b["ts"]) - 10]), 0.02, 0.01)
    check("전방 창 부족 행은 무효 처리", not bool(sim["valid"][0]), f"valid={bool(sim['valid'][0])}")

    # 7) 전방 1분 결손(중간 봉 누락) → 무효 + gap_fwd 표시
    b = synth()
    keep = np.ones(len(b["ts"]), dtype=bool)
    keep[r + 3] = False                      # 1분 누락
    b2 = {k: v[keep] for k, v in b.items()}
    rows = np.array([int(np.searchsorted(b2["ts"], b["ts"][r]))])
    sim = run_synth(b2, rows, 0.02, 0.01)
    check("전방 결손 행은 gap_fwd 로 제외", bool(sim["gap_fwd"][0]) and not bool(sim["valid"][0]),
          f"gap={bool(sim['gap_fwd'][0])}")


# ─────────────────────────────────────────── P1 동일성
def test_p1_identity(doc: dict) -> None:
    print("\n[4] P1 신호 동일성(39차 대조)")
    lift39 = json.loads(LIFT39.read_text(encoding="utf-8"))
    for mk in ("UP", "KR", "US"):
        P = pc.load_or_build(mk)
        fd = pc.featdict(P)
        mine, thr = T.p1_mask(P)
        theirs = n9.hypothesis_rules(P, fd)["P1_Pickle_얇은호가_스퀴즈"]["mask"]
        check(f"{mk} P1 마스크 39차와 완전 일치", bool(np.array_equal(mine, theirs)),
              f"n={int(mine.sum())} vs {int(theirs.sum())}")
        sig = mine & (P["split"] > 0) & (~P["censored"])
        # lift / trigger_share 재계산 → 39차 JSON 과 비교
        ref = lift39["markets"][mk]["hypotheses"]["P1_Pickle_얇은호가_스퀴즈"]
        ok_lift = True
        det = []
        for part, key in ((1, "dev"), (2, "val"), (3, "oos")):
            pr = (P["split"] == part) & (~P["censored"])
            t = mine & pr
            n, K, N = int(t.sum()), int((pr & (P["lab"] == 1)).sum()), int(pr.sum())
            k = int((t & (P["lab"] == 1)).sum())
            lift = (k / n) / (K / N) if n and K and N else None
            det.append(f"{key}={lift:.3f}/{ref['lift'][key]}")
            if lift is None or abs(lift - ref["lift"][key]) > 5e-3:
                ok_lift = False
        check(f"{mk} P1 lift 39차 값 재현", ok_lift, " ".join(det))
        ts_share = float((mine & (~P["censored"])).mean())   # 39차 정의: censored 제외 분모
        check(f"{mk} P1 trigger_share 재현", abs(ts_share - ref["trigger_share"]) < 5e-4,
              f"{ts_share:.4f} vs {ref['trigger_share']}")
        # FIFO 순손익(39차 net60_d0 규약) 재현
        ok_net = True
        det = []
        for part, key in ((1, "dev"), (2, "val"), (3, "oos")):
            sel = pc.select_fifo(mine & (P["split"] == part) & (~P["censored"]), P)
            v = P["net60_d0"][sel]
            v = v[np.isfinite(v)]
            m = float(v.mean()) if len(v) else None
            det.append(f"{key}={m:.3f}/{ref['net'][key]['d0']}" if m is not None else f"{key}=—")
            if m is None or abs(m - ref["net"][key]["d0"]) > 1e-3:
                ok_net = False
        check(f"{mk} P1 FIFO 순손익 39차 값 재현", ok_net, " ".join(det))
        check(f"{mk} P1 문턱은 DEV 대조군에서만", "DEV" in thr["threshold_source"],
              f"n2>={thr['n2_price_per_turnover_top20']} atr<={thr['n1_atr_ratio_median']}")


# ─────────────────────────────────────────── 39차 규약 재현
def test_panel_reproduction(doc: dict) -> None:
    print("\n[5] 39차 패널 규약 재현")
    for mk in ("UP", "KR", "US"):
        rep = doc["markets"][mk]["experiment1_tpsl"]["panel39_convention_reproduction"]["splits"]
        worst = max(abs(rep[sp]["diff"] or 0) for sp in ("dev", "val", "oos"))
        check(f"{mk} 5/3 재현 차이 < 0.01", worst < 0.01, f"max|diff|={worst:.4f}")
    # 진입봉 포함/제외 차이가 과도하지 않은지(누수 폭 보고값의 상식성)
    for mk in ("UP", "KR", "US"):
        b = doc["markets"][mk]["experiment1_tpsl"]["entry_bar_lookahead_bias"]["splits"]
        worst = max(abs(v.get("diff_net") or 0) for v in b.values())
        check(f"{mk} 진입봉 누수 폭 < 0.05%p", worst < 0.05, f"max|diff|={worst:.4f}")


# ─────────────────────────────────────────── 비용·BE
def test_cost_be(doc: dict) -> None:
    print("\n[6] 비용 분해 · 손익분기 산식")
    for mk in ("UP", "KR", "US"):
        c = doc["costs"][mk]
        check(f"{mk} 비용 분해 합 = FEE", abs(sum(c["components_pct"].values()) - FEE[mk] * 100) < 1e-9,
              f"{sum(c['components_pct'].values()):.4f} vs {FEE[mk] * 100:.4f}")
        check(f"{mk} 현행 비용 = FEE", abs(c["current_pct"] - FEE[mk] * 100) < 1e-9)
        check(f"{mk} 저비용 < 현행 < 고슬리피지",
              c["alt_low"]["total_pct"] < c["current_pct"] < c["alt_high"]["total_pct"])
        # BE 정의: w*(TP−c) + (1−w)*(−SL−c) = 0
        for cid in doc["markets"][mk]["experiment2_breakeven"]["rows"]:
            row = doc["markets"][mk]["experiment2_breakeven"]["rows"][cid]
            for sname in ("current", "alt_low", "alt_high"):
                cell_ = row["by_cost"][sname]
                w = cell_["be_winrate"]
                tp, sl, cost = row["tp_pct"], row["sl_pct"], cell_["cost_pct"]
                resid = w * (tp - cost) + (1 - w) * (-sl - cost)
                check(f"{mk}-{cid}-{sname} BE 정의 만족", abs(resid) < 5e-4, f"resid={resid:.2e}")
                check(f"{mk}-{cid}-{sname} BE 범위(0,1)", 0 < w < 1, f"{w:.4f}")
        # 정확 BE 항등식: w·net_tp + sl·net_sl + (1−w−sl)·τ = 0
        for cid in doc["markets"][mk]["experiment2_exact_be"]["combos"]:
            rec = doc["markets"][mk]["experiment2_exact_be"]["combos"][cid]
            row = doc["markets"][mk]["experiment2_breakeven"]["rows"][cid]
            for part in ("dev", "val", "oos"):
                v = rec.get(part)
                if not v or v["be_winrate_exact"] is None:
                    continue
                cost = doc["costs"][mk]["current_pct"]
                net_tp = row["tp_pct"] - cost
                net_sl = -row["sl_pct"] - cost
                ps = doc["markets"][mk]["experiment1_tpsl"]["combos"][cid]["splits"][part]["path_share"]
                w = v["be_winrate_exact"]
                tau = v["time_exit_mean_net"]
                resid = w * net_tp + ps["sl_first"] * net_sl + (1 - w - ps["sl_first"]) * tau
                check(f"{mk}-{cid}-{part} 정확 BE 항등식", abs(resid) < 2e-3, f"resid={resid:.2e}")


# ─────────────────────────────────────────── 미래정보 없음(구현)
def test_no_lookahead_impl() -> None:
    """청산 창이 끝난 뒤 봉을 극단값으로 바꿔도 결과가 같은지(종목 단위로 따로 검사)."""
    print("\n[7] 구현 미래정보 검사(창 이후 봉 교체)")
    for mk in ("UP", "KR", "US"):
        P, ctx = T.load_market(mk)
        sig, _ = T.p1_mask(P)
        cand = np.where(sig & (P["split"] > 0) & (~P["censored"]))[0]
        c = T.COMBOS[1]                                   # 2/1
        seen, picks = set(), []
        for r in cand[np.linspace(0, len(cand) - 1, min(400, len(cand))).astype(int)]:
            s_ = int(P["sym"][r])
            if s_ in seen:
                continue
            seen.add(s_)
            picks.append(int(r))
            if len(picks) >= 10:
                break
        ok_all, det = True, []
        for r in picks:
            sym = str(P["sym_names"][int(P["sym"][r])])
            a = ctx.bars[sym]
            one = {sym: {k: v for k, v in a.items()}}
            base = T.simulate(T.BarCtx(mk, one), P, np.array([r]), c["tp"], c["sl"], FEE[mk] * 100)
            if not base["valid"][0]:
                continue
            p = int(np.searchsorted(a["ts"], P["ts"][r]))
            cut = p + 2 + 61                              # 청산 창(진입봉 다음~+60분)의 다음 봉
            if cut >= len(a["ts"]):
                continue
            mod = {k: v.copy() for k, v in a.items()}
            mod["h"][cut:] = 1e6
            mod["l"][cut:] = 1e-6
            mod["o"][cut:] = 12345.0
            mod["c"][cut:] = 12345.0
            alt = T.simulate(T.BarCtx(mk, {sym: mod}), P, np.array([r]), c["tp"], c["sl"], FEE[mk] * 100)
            same = (int(base["code"][0]) == int(alt["code"][0])
                    and abs(float(base["net"][0]) - float(alt["net"][0])) < 1e-9)
            if not same:
                ok_all = False
                det.append(f"{sym}:{int(base['code'][0])}->{int(alt['code'][0])}")
        check(f"{mk} 창 이후 봉 변경에도 결과 동일", ok_all, f"검사 {len(picks)}종목 {';'.join(det[:3])}")


# ─────────────────────────────────────────── 분할·선택 규칙
def test_split_selection(doc: dict) -> None:
    print("\n[8] 분할 무결성 · 선택 규칙(DEV only)")
    for mk in ("UP", "KR", "US"):
        sp = pc.FRAME[mk]["split"]
        sets = [set(sp[k]) for k in ("dev", "val", "oos")]
        check(f"{mk} DEV/VAL/OOS 날짜 중복 없음",
              not (sets[0] & sets[1]) and not (sets[0] & sets[2]) and not (sets[1] & sets[2]))
        check(f"{mk} 시간순(DEV<VAL<OOS)",
              max(sets[0]) < min(sets[1]) and max(sets[1]) < min(sets[2]),
              f"{max(sets[0])} < {min(sets[1])} < ... < {max(sets[2])}")
        dm = doc["markets"][mk]["dev_combo_choice"]
        best = max(dm["candidates"].items(), key=lambda kv: (kv[1]["net_mean"], kv[1]["n"]))[0]
        check(f"{mk} 조합 선택 = DEV 최대(재계산)", dm["picked"] == best, f"{dm['picked']} vs {best}")
        check(f"{mk} 선택 규칙에 VAL/OOS 미사용 명시", "VAL" in dm["rule"] and "OOS" in dm["rule"])
        # OOS 는 파라미터 선택에 쓰이지 않아야 한다 → 선택 값이 DEV 통계로만 설명되는지
        picked = dm["picked"]
        dev_net = doc["markets"][mk]["experiment1_tpsl"]["combos"][picked]["splits"]["dev"]["net_mean"]
        check(f"{mk} 선택 조합의 DEV 평균 = 후보표 값", abs(dev_net - dm["candidates"][picked]["net_mean"]) < 1e-9)


# ─────────────────────────────────────────── 산출물 완전성
def test_outputs(doc: dict) -> None:
    print("\n[9] 산출물 완전성")
    check("JSON 존재", JSON_PATH.exists())
    check("보고서 존재", REPORT.exists())
    need = ("design", "combos", "costs", "markets")
    check("JSON 최상위 키", all(k in doc for k in need), str([k for k in need if k not in doc]))
    for mk in ("UP", "KR", "US"):
        M = doc["markets"][mk]
        for k in ("experiment1_tpsl", "experiment2_breakeven", "experiment2_exact_be",
                  "experiment3_h4", "panel", "dev_combo_choice", "panel_baseline"):
            check(f"{mk} {k} 존재", k in M)
        ids = [c["id"] for c in doc["combos"]]
        check(f"{mk} coverage_matched 존재", "coverage_matched" in M["experiment1_tpsl"])
        ok = all(set(M["experiment1_tpsl"]["combos"][cid]["splits"].keys()) == {"dev", "val", "oos"} for cid in ids)
        check(f"{mk} 5조합×3분할 완비", ok and len(ids) == 5, f"{len(ids)} combos")
        keys = ("n_evaluated", "win_tp_first", "win_net_positive", "net_mean", "net_median", "path_share",
                "mfe_p50", "mae_p50", "concentration", "worst_trades")
        miss = [k for k in keys if k not in M["experiment1_tpsl"]["combos"]["B"]["splits"]["dev"]]
        check(f"{mk} 실험1 필수 지표", not miss, str(miss))
        for cid in ids:
            ps = M["experiment1_tpsl"]["combos"][cid]["splits"]["dev"]["path_share"]
            tot = ps["tp_first"] + ps["sl_first"] + ps["time_expiry"]
            check(f"{mk}-{cid} 경로 4분해 합 = 1", abs(tot - 1.0) < 5e-4, f"{tot:.5f}")
    # 보고서 핵심 수치 일치
    txt = REPORT.read_text(encoding="utf-8")
    us_floor = doc["markets"]["US"]["experiment1_tpsl"]["coverage_matched"]["coverage_floor_tod"]
    checks = [
        ("보고서: P1 신호 수", "3050" in txt),
        ("보고서: US 커버리지 하한", f"tod≥{us_floor}" in txt),
        ("보고서: 동일봉 규칙", "SL 선도달" in txt),
        ("보고서: 손익분기 공식", "(SL + 비용) / (TP + SL)" in txt),
        ("보고서: H4 결론", "채택 보류" in txt),
        ("보고서: Pickle 의견", "## 5. Pickle 의견" in txt),
        ("보고서: 재현 절차", "verify_tpsl_redesign.py" in txt),
    ]
    for name, cond in checks:
        check(name, cond)
    for mk in ("UP", "KR", "US"):
        v = doc["markets"][mk]["experiment1_tpsl"]["combos"]["A"]["splits"]["dev"]["net_mean"]
        check(f"보고서: {mk} 5/3 DEV 평균 표기", f"{v:.3f}" in txt, f"{v:.3f}")


def main() -> int:
    print("=== 40차 TP/SL 재설계 자체검증 ===")
    if not JSON_PATH.exists():
        print("FAIL 산출물 JSON 없음 — 먼저 tpsl_redesign_study.py 실행")
        return 1
    doc = json.loads(JSON_PATH.read_text(encoding="utf-8"))
    test_units()
    test_p1_identity(doc)
    test_panel_reproduction(doc)
    test_cost_be(doc)
    test_no_lookahead_impl()
    test_split_selection(doc)
    test_outputs(doc)
    print("\n=== 결과 ===")
    out = RES / "test_results" / "verify_tpsl_redesign_20261121.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    if fails:
        print(f"FAIL {len(fails)}건: " + ", ".join(fails[:10]))
        out.write_text(json.dumps(dict(status="FAIL", fails=fails, timestamp=TS), ensure_ascii=False, indent=1),
                       encoding="utf-8")
        return 1
    print("ALL PASS")
    out.write_text(json.dumps(dict(status="ALL PASS", checks=PASS_COUNT[0], fails=[], timestamp=TS,
                                  target="gpt_tpsl_redesign_20261121.json"), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
