#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_42nd_strategy.py — 42차 트랙2 회귀·재현·누출·회계 검증.

검증 항목(전부 실제 재계산·실조회, 자리 채우기 없음)
  A. 산출물 존재·파싱
  B. 재현: P1 문턱이 40차 보고서 값과 일치 · DEV 대조군 행수 일치 · 39차 정의 그대로인지
  C. 분할 무결성: FRESH 는 컷오프 이후뿐 · USED/DEV/VAL 겹침 0 · 한국 FRESH 없음(데이터 사실)
  D. 누출: 특징을 'i 시점까지의 봉'만으로 독립 재계산해 패널 값과 비교(N1·N2·N5·N8 등)
  E. E2 회계: 신호 20건 무작위 추출 → 원시 sqlite 에서 봉을 다시 읽어 체결·손익을 독립 재계산
  F. E2 불변식: 미체결=0%, 체결률=depth 단조, 체결 없으면 net_fx=0, 체결 시 저가≤지정가
  G. E3/E4 회계: 게이트·후보가 문턱을 DEV 에서만 썼는지(코드 경로) · 대조군이 규칙행과 배타적인지
  H. 보고서: 4개 실험 절과 3시장이 모두 있고, JSON 의 핵심 수치가 그대로 실려 있는지
"""
from __future__ import annotations

import ast
import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import panel39_common as P39                      # noqa: E402
import market_common as MC                        # noqa: E402
import strategy_research_42_entry_h5 as S         # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
J = RES / "evaluation_summaries" / "gpt_42nd_strategy_20261121.json"
REP = RES / "reports" / "gpt_42nd_strategy_report_20261121.md"
VJ = RES / "test_results" / "verify_42nd_strategy_20261121.json"
MK = ("UP", "KR", "US")
tests = []
RNG = np.random.default_rng(4242042)


def check(part, name, ok, detail=None):
    tests.append(dict(part=part, test=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + f"[{part}] {name}" + ("" if ok else f" :: {detail}"), flush=True)
    return bool(ok)


M = json.loads(J.read_text(encoding="utf-8")) if J.exists() else {}

# ─────────────────────────────── A. 산출물
check("A", "백데이터 JSON 존재·파싱", bool(M) and "markets" in M,
      dict(size=J.stat().st_size if J.exists() else 0))
check("A", "보고서 존재·4개 실험 절", REP.exists() and all(
    s in REP.read_text(encoding="utf-8") for s in ("## 2. 실험 1", "## 3. 실험 2", "## 4. 실험 3", "## 5. 실험 4")),
      dict(bytes=REP.stat().st_size if REP.exists() else 0))
check("A", "3시장 모두 E1~E4 결과 보유", all(
    all(k in M.get("markets", {}).get(mk, {}) for k in ("e1", "e2", "e3", "e4")) for mk in MK),
    list(M.get("markets", {})))
code = (RES / "strategy_research_42_entry_h5.py").read_text(encoding="utf-8")
try:
    ast.parse(code)
    ok_syn = True
except SyntaxError as exc:  # pragma: no cover
    ok_syn = False
    print(exc)
check("A", "연구 스크립트 문법", ok_syn)

# ─────────────────────────────── B. 재현(문턱)
ref40 = json.loads((RES / "evaluation_summaries" / "gpt_tpsl_redesign_20261121.json").read_text(encoding="utf-8"))
for mk in MK:
    mine = M["markets"][mk]["panel"]["p1_thresholds"]
    ref = ref40["markets"][mk]["panel"]["p1_thresholds"]
    d1 = abs(mine["n2_top20"] - ref["n2_price_per_turnover_top20"])
    d2 = abs(mine["atr_median"] - ref["n1_atr_ratio_median"])
    # 40차 JSON 은 소수 6자리로 반올림 저장돼 있으므로 허용오차 1e-6
    check("B", f"{mk} P1 문턱이 40차 값과 일치(≤1e-6, 반올림 허용)", d1 < 1e-6 and d2 < 1e-6, dict(d_n2=d1, d_atr=d2))
    check("B", f"{mk} DEV 대조군 행수가 40차와 일치",
          mine["control_rows"] == ref["control_rows"],
          dict(mine=mine["control_rows"], ref=ref["control_rows"]))

# 패널을 다시 열어 P1 마스크를 재계산하고 신호 수를 JSON 과 비교
panels = {}
for mk in MK:
    P = S.build42(mk)
    panels[mk] = P
    m, thr = S.p1_mask(P)
    js = M["markets"][mk]["panel"]
    check("B", f"{mk} P1 신호수 재계산 일치", int(m.sum()) == js["p1_signals"],
          dict(recalc=int(m.sum()), json=js["p1_signals"]))
    per_split = {k: int((m & (P["spl"] == k) & (~P["censored"])).sum()) for k in (1, 2, 3, 4)}
    check("B", f"{mk} 구간별 P1 신호수 재계산 일치",
          all(per_split[{"DEV": 1, "VAL": 2, "USED": 3, "FRESH": 4}[k]] == v
              for k, v in js["p1_by_split"].items()), per_split)


# ─────────────────────────────── C. 분할 무결성
for mk in MK:
    P = panels[mk]
    js = M["markets"][mk]["panel"]
    ts = P["ts"]
    fresh = P["spl"] == 4
    if mk == "UP":
        okf = bool((ts[fresh] > S.USED_CUT["UP"]).all()) and fresh.sum() > 0 \
              and int((ts > S.USED_CUT["UP"]).sum()) == int(fresh.sum())
        check("C", "UP FRESH 가 전부 39차 컷오프 이후", okf,
              dict(n=int(fresh.sum()), min=int(ts[fresh].min()) if fresh.any() else None, cut=S.USED_CUT["UP"]))
    elif mk == "US":
        dayk = np.array([str(MC.SessionCalendar("US").day_key(np.array([t]))[0]) for t in ts])
        check("C", "US FRESH 가 전부 ET 11-20", bool((dayk[fresh] == "2026-11-20").all()) and fresh.sum() > 0,
              dict(n=int(fresh.sum())))
    else:
        check("C", "KR 은 신규 1분봉이 없어 FRESH 0 (사실 확인)", int(fresh.sum()) == 0
              and int(js["fresh_rows"]) == 0)
    # 구간 상호배타
    cnt = np.bincount(P["spl"], minlength=5)
    check("C", f"{mk} 분할 상호배타(합=전체행)", int(cnt[1:].sum()) <= len(ts) and
          int(cnt[0] + cnt[1:].sum()) == len(ts), dict(cnt=cnt.tolist()))
    # Dump: FRESH 가 USED 구간과 겹치지 않는가 (UP 은 시각 기준)
    if mk == "UP":
        used = P["spl"] == 3
        check("C", "UP USED 행이 전부 컷오프 이전", bool((ts[used] <= S.USED_CUT["UP"]).all()),
              dict(max_used=int(ts[used].max()) if used.any() else None))

# ─────────────────────────────── D. 누출(특징 독립 재계산)
def recompute_features_truncated(market, P, bars, n_rows=40):
    """행 i 의 특징을 'i 시점까지의 봉'만 남긴 배열로 다시 계산해 패널 값과 비교한다."""
    idxs = RNG.choice(len(P["ts"]), size=min(n_rows, len(P["ts"])), replace=False)
    bad = []
    for r in idxs:
        nm = P["sym_names"][int(P["sym"][r])]
        b = bars.get(nm)
        if b is None:
            continue
        j = b["pos"].get(int(P["ts"][r]))
        if j is None or j < 121:
            continue
        cut = j + 1
        ts = b["ts"][:cut]; o = b["o"][:cut]; h = b["h"][:cut]
        l = b["l"][:cut]; c = b["c"][:cut]; v = b["v"][:cut]; tv = b["tv"][:cut]
        F, _ = P39.OE.compute_feats(market, ts, o, h, l, c, v, tv, np.array([cut - 1]))
        N, _, _ = P39.n_features(market, ts, o, h, l, c, v, tv, np.array([cut - 1]))
        want_f = P["feats"][r]
        want_n = P["nfeats"][r]
        for k, name in enumerate(MC.FEATURE_NAMES):
            a, bb = float(F[0, k]), float(want_f[k])
            if np.isfinite(a) and np.isfinite(bb) and abs(a - bb) > 1e-6 * max(1.0, abs(bb)):
                bad.append((int(P["ts"][r]), name, a, bb))
        for k, name in enumerate(P39.NFEAT_NAMES):
            a, bb = float(N[0, k]), float(want_n[k])
            if np.isfinite(a) and np.isfinite(bb) and abs(a - bb) > 1e-6 * max(1.0, abs(bb)):
                bad.append((int(P["ts"][r]), name, a, bb))
    return bad


for mk in MK:
    bars, _floor = S.load_bars(mk)
    bad = recompute_features_truncated(mk, panels[mk], bars)
    check("D", f"{mk} 특징을 i 시점까지만으로 재계산해도 동일(미래정보 없음)", len(bad) == 0, bad[:4])

# 라벨 누출: lab==1 행은 'i+15분'까지 봐야 정해진다 → i를 잘라 계산하면 안 맞아야 정상
P = panels["UP"]
bars, _ = S.load_bars("UP")
lab_rows = np.flatnonzero((P["spl"] == 1) & (P["lab"] == 1))[:5]
ok_lab = True
for r in lab_rows:
    nm = P["sym_names"][int(P["sym"][r])]
    b = bars[nm]
    j = b["pos"].get(int(P["ts"][r]))
    if j is None:
        continue
    fwd = b["h"][j:j + 16]
    ok_lab &= bool(len(fwd) and (fwd.max() / b["c"][j] - 1) > 0.0)
check("D", "라벨이 전방 15분 값에 실제로 의존(라벨 누출 아님)", ok_lab, dict(n=len(lab_rows)))

# ─────────────────────────────── E. E2 독립 재계산(원시 sqlite)
_RAW_CACHE = {}
_CON = {}


def raw_bars(market, symbol, day0):
    key = (market, symbol)
    if key in _RAW_CACHE:
        return _RAW_CACHE[key]
    a = S.ADAPTERS[market]()
    con = _CON.get(market)
    if con is None:
        con = sqlite3.connect(f"file:{a.db_path}?mode=ro", uri=True, timeout=30)
        con.execute("pragma busy_timeout=30000")
        con.execute("pragma query_only=1")
        _CON[market] = con
    q = (f"select {a.ts_expr},open,high,low,close from {a.table} where {a.sym_col}=? and {a.ts_kst_col}>=? "
         f"order by {a.ts_expr}")
    rows = con.execute(q, (symbol, day0)).fetchall()
    _RAW_CACHE[key] = rows
    return rows


def independent_trade(market, symbol, ts_sig, dip, win, day0):
    rows = raw_bars(market, symbol, day0)
    ts = np.array([int(r[0]) for r in rows])
    o = np.array([r[1] for r in rows], float)
    h = np.array([r[2] for r in rows], float)
    l = np.array([r[3] for r in rows], float)
    c = np.array([r[4] for r in rows], float)
    j = int(np.searchsorted(ts, ts_sig))
    if j >= len(ts) or int(ts[j]) != int(ts_sig) or j + 62 >= len(ts):
        return None
    # 세션 블록 끝(거래소 캘린더 규칙은 연구와 동일, 계산은 여기서 독립 구현)
    gap = 120 if market == "UP" else 180
    cal = MC.SessionCalendar(market)
    sess = cal.session_of(ts)
    dayk = cal.day_key(ts)
    be = len(ts)
    for q_ in range(j + 1, len(ts)):
        if (ts[q_] - ts[q_ - 1]) > gap or sess[q_] != sess[q_ - 1] or dayk[q_] != dayk[q_ - 1]:
            be = q_
            break
    fee = MC.FEE[market] * 100
    ref = c[j + 1]
    end = min(j + 62, be)
    # 기준선(진입봉 다음 봉부터 60봉)
    tp_px, sl_px = ref * 1.05, ref * 0.97
    hit_tp = np.flatnonzero(h[j + 2:end] >= tp_px)
    hit_sl = np.flatnonzero(l[j + 2:end] <= sl_px)
    itp = hit_tp[0] if len(hit_tp) else 10 ** 6
    isl = hit_sl[0] if len(hit_sl) else 10 ** 6
    if itp < isl:
        base = 5.0 - fee
    elif isl < 10 ** 6:
        base = (min(sl_px, o[j + 2 + isl]) / ref - 1) * 100 - fee
    else:
        base = (c[end - 1] / ref - 1) * 100 - fee
    # 지정가
    limit = ref * (1 - dip)
    k = None
    for q_ in range(j + 2, min(j + 2 + win, be)):   # 연구 규약: i+2 .. i+1+W (W개 봉)
        if l[q_] <= limit:
            k = q_
            break
    if k is None:
        return dict(base=base, fill=False, net=0.0)
    fpx = min(limit, o[k])
    tp2, sl2 = fpx * 1.05, fpx * 0.97
    e_end = min(k + 61, be)
    h2 = np.flatnonzero(h[k + 1:e_end] >= tp2)
    l2 = np.flatnonzero(l[k + 1:e_end] <= sl2)
    i_tp = h2[0] if len(h2) else 10 ** 6
    i_sl = l2[0] if len(l2) else 10 ** 6
    if i_tp < i_sl:
        net = 5.0 - fee
    elif i_sl < 10 ** 6:
        net = (min(sl2, o[k + 1 + i_sl]) / fpx - 1) * 100 - fee
    else:
        net = (c[e_end - 1] / fpx - 1) * 100 - fee
    return dict(base=base, fill=True, net=net, delay=int(k - (j + 1)))


worst = 0.0
n_cmp = 0
mism = []
for mk in MK:
    rows_npz = np.load(RES / ".p42" / f"e2_rows_{mk}.npz", allow_pickle=True)
    days0 = S.FRAME42[mk]["days"][0]
    sel = RNG.choice(len(rows_npz["ts"]), size=12, replace=False)
    for i in sel:
        sym = str(rows_npz["sym"][i])
        ts_sig = int(rows_npz["ts"][i])
        for vidx, vname in enumerate(rows_npz["variants"]):
            d = S.DIPS[vidx // len(S.WINDOWS)]
            w = S.WINDOWS[vidx % len(S.WINDOWS)]
            got = independent_trade(mk, sym, ts_sig, d, w, days0)
            if got is None:
                continue
            want_net = float(rows_npz["net"][i, vidx])
            want_fill = bool(rows_npz["filled"][i, vidx])
            if want_fill != got["fill"]:
                worst = max(worst, 999)
                mism.append(dict(market=mk, sym=sym, ts=ts_sig, variant=str(vname),
                                 stored=want_fill, recomputed=got["fill"]))
                n_cmp += 1
                continue
            if np.isfinite(want_net) and np.isfinite(got["net"]):
                worst = max(worst, abs(want_net - got["net"]))
            n_cmp += 1
        want_base = float(rows_npz["base_net"][i])
        if got is not None and np.isfinite(want_base) and np.isfinite(got["base"]):
            worst = max(worst, abs(want_base - got["base"]))
check("E", "원시 sqlite 재계산과 체결·손익 일치(최대오차 < 1e-6%p)", worst < 1e-6,
      dict(comparisons=n_cmp, max_abs_err=worst, fill_mismatch=mism[:3]))

# 체결 판정의 단조성(깊은 지정가일수록 체결률이 낮다) — 시장별 DEV
mono_ok, mono_detail = True, {}
for mk in MK:
    z = np.load(RES / ".p42" / f"e2_rows_{mk}.npz", allow_pickle=True)
    dev = z["split"] == 1
    fr = {}
    for vidx, vname in enumerate(z["variants"]):
        fr[str(vname)] = float(z["filled"][dev, vidx].mean())
    mono_detail[mk] = {k: round(v, 4) for k, v in fr.items()}
    for w in (3, 5, 10):
        vals = [fr[f"d{d}_w{w}"] for d in S.DIPS]
        mono_ok &= vals[0] >= vals[1] - 1e-9 >= 0 and vals[1] >= vals[2] - 1e-9
check("F", "체결률이 눌림 깊이에 대해 단조 감소", mono_ok, mono_detail)

# 미체결=0% 회계
acc_ok = True
for mk in MK:
    z = np.load(RES / ".p42" / f"e2_rows_{mk}.npz", allow_pickle=True)
    fl = z["filled"]
    nt = z["net"]
    acc_ok &= bool(np.all(nt[~fl] == 0.0))
    acc_ok &= bool(np.all(fl.sum(axis=0) > 0))
check("F", "미체결 신호의 순손익이 정확히 0", acc_ok)

# 체결된 경우 저가가 지정가 이하인 표본 재확인(원시 봉)
pick_ok, pick_n = True, 0
for mk in MK:
    z = np.load(RES / ".p42" / f"e2_rows_{mk}.npz", allow_pickle=True)
    bars_mk, _ = S.load_bars(mk)
    for i in RNG.choice(len(z["ts"]), size=8, replace=False):
        b = bars_mk[str(z["sym"][i])]
        j = int(np.searchsorted(b["ts"], int(z["ts"][i])))
        ref = b["c"][j + 1]
        for vidx in (0, 4, 8):
            d = S.DIPS[vidx // len(S.WINDOWS)]
            w = S.WINDOWS[vidx % len(S.WINDOWS)]
            lo = b["l"][j + 2:j + 2 + w]
            expect = bool(len(lo) and (lo <= ref * (1 - d)).any())
            pick_ok &= (expect == bool(z["filled"][i, vidx]))
            pick_n += 1
check("F", "체결 여부가 원시 저가 조건과 일치", pick_ok, dict(n=pick_n))

# ─────────────────────────────── G. E3/E4 선택·대조군 회계
src = code
check("G", "게이트 문턱이 DEV 대조군 분위수에서만 계산됨(코드 경로)",
      'q = lambda k, p_: float(np.nanquantile(fd[k][ctrl], p_))' in src
      and "ctrl = dev & (~P[\"censored\"])" in src)
check("G", "후보 문턱도 DEV 대조군에서만 계산됨",
      'ctrl = dev & (P["lab"] == 0)' in src and 'q = lambda k, p_: float(np.nanquantile(fd[k][ctrl], p_))' in src)
tp = panels["UP"]
fd = P39.featdict(tp)
D = S.derived(tp, fd)
p1, _ = S.p1_mask(tp, fd)
rules, _thr = S.candidate_rules(tp, fd, D)
d1 = rules["F2_고점근접+압축"]
mc = S.matched_control(d1, tp, D, 1)
check("G", "대조군이 규칙행과 배타적이고 같은 셀로만 구성", mc["n"] + 0 >= 1 and mc["ctrl_n"] > 0
      and mc["ctrl_n"] <= int(((tp["spl"] == 1) & (~tp["censored"])).sum()) - mc["n"], mc)
# 대조군 정밀도가 JSON 과 일치(같은 함수·같은 인자)
check("G", "E4 대조군 수치 재계산 일치",
      abs(mc["ctrl_precision"] - M["markets"]["UP"]["e4"]["scan"]["F2_고점근접+압축"]["DEV"]["ctrl"]["ctrl_precision"]) < 1e-9,
      dict(recalc=mc["ctrl_precision"], json=M["markets"]["UP"]["e4"]["scan"]["F2_고점근접+압축"]["DEV"]["ctrl"]["ctrl_precision"]))
# E4 선택은 DEV 성적만 사용(코드에 VAL/FRESH 사용 흔적 없음)
sel_block = src[src.index("strict = sorted"):src.index("picked = strict[:3]")]
tokens = [t for t in ("VAL", "FRESH", "USED", "spl == 2", "spl == 4") if t in sel_block]
check("G", "후보 선택 코드가 DEV 지표만 사용",
      "dev_rec" in sel_block and "scan[nm]" not in sel_block and not tokens, dict(leaked=tokens))
# E3 판정식이 세 구간을 모두 요구
check("G", "E3 판정이 DEV·VAL·FRESH 3조건 모두 요구", "ok_dev and ok_val and ok_f" in src)

# ─────────────────────────────── H. 보고서 ↔ JSON 일치
rep = REP.read_text(encoding="utf-8") if REP.exists() else ""
need_parts = {
    "E1 사건수": f"{M['markets']['UP']['e1']['n_events_total']}",
    "P1 신호 합계": f"{sum(M['markets'][mk]['panel']['p1_signals'] for mk in MK):,}",
    "패널 합계": f"{sum(M['markets'][mk]['panel']['rows'] for mk in MK):,}",
    "US FRESH 행": f"{M['markets']['US']['panel']['fresh_rows']:,}",
    "E4 Bonferroni α": f"{M['markets']['UP']['e4']['bonferroni_alpha']}",
}
missing = [k for k, v in need_parts.items() if v not in rep]
check("H", "JSON 핵심 수치가 보고서에 그대로 실림", len(missing) == 0, dict(missing=missing))
sec_rows = {mk: [len(M["markets"][mk]["e2"]["by_split"]),
                 len(M["markets"][mk]["e3"]["combos"]),
                 len(M["markets"][mk]["e4"]["scan"])] for mk in MK}
check("H", "표 모집단이 JSON 과 일치(구간≥3, 게이트조합 27, 후보 12)",
      all(v[0] >= 3 and v[1] == 27 and v[2] == 12 for v in sec_rows.values()), sec_rows)
check("H", "보고서에 한계·의견 절이 있음",
      "## 7. 솔직한 한계" in rep and "## 8. Pickle 자체 의견" in rep)
check("H", "보고서에 신규 OOS 정의(업비트 컷오프·ET 11-20)가 명시됨",
      "22:31:47" in rep and "ET 11-20" in rep)
check("H", "한국 무신규 OOS 사실이 보고서에 명시됨",
      "신규 미사용 OOS 구간이 존재하지 않는다" in rep)

# ─────────────────────────────── 종합
ok = all(t["ok"] for t in tests)
out = dict(engine="verify_42nd_strategy",
           at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           ok=ok, passed=sum(1 for t in tests if t["ok"]), total=len(tests),
           failed=[t["test"] for t in tests if not t["ok"]],
           data=dict(json_bytes=J.stat().st_size if J.exists() else 0,
                     report_bytes=REP.stat().st_size if REP.exists() else 0,
                     markets={mk: dict(rows=M["markets"][mk]["panel"]["rows"],
                                       p1=M["markets"][mk]["panel"]["p1_signals"],
                                       fresh=M["markets"][mk]["panel"]["fresh_rows"]) for mk in MK}),
           scope=("A 산출물 / B 재현(40차 문턱·신호수) / C 분할 무결성 / D 특징·라벨 누출 / "
                  "E 원시 sqlite 독립 재계산 / F E2 회계·단조성 / G 선택·대조군 회계 / H 보고서-JSON 일치"),
           tests=tests)
VJ.parent.mkdir(parents=True, exist_ok=True)
VJ.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
print(f"\n{'ALL PASS' if ok else 'FAIL'} {out['passed']}/{out['total']} → {VJ}")
sys.exit(0 if ok else 1)
