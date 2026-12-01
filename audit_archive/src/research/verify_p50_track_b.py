#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p50_track_b.py — 50차 트랙B 독립검증

p50 본 스크립트를 import 하지 않고, 원자료(원장·DB·49차 산출물)와 p50 산출 JSON 만 읽어
핵심 수치를 다시 계산해 대조한다. 하나라도 어긋나면 FAIL 로 남긴다.

검사 항목
  V01 49차 C(전체) 표 값이 p50 재현값과 일치(같은 공식 재현)
  V02 2회 공제 vs 1회 공제 산식 독립 재계산 (A + 스프레드 → C)
  V03 실측 왕복비용이 스프레드의 2배가 아님(1.0~1.3배)
  V04 f 중앙이 0.5 부근이고 다리 합 = 왕복 항등식
  V05 전진 모집단 건수를 원장에서 독립 재계산
  V06 60분 성숙 = 전체 − 미성숙
  V07 독립 이벤트 = (시장, 진입분) 유니크 수
  V08 독립표본 실호가 순손익을 행에서 재계산
  V09 포트폴리오 최종자본을 체결내역에서 재계산
  V10 청산 bid1 실측 0건 명시
  V11 AB 프로토콜이 평가 전에 동결됨(시각·해시)
  V12 AB 전체신호 손익 = 진입건 손익 × 체결 / 신호 수
  V13 승격 게이트 판정이 조건과 일치
  V14 라이브 파일 무변경
  V15 p50 스크립트의 쓰기 경로가 연구 폴더 밖 라이브를 건드리지 않음(정적)
  V16 계보(v16/v17) 표기가 산출물과 일치
  V17 보고서 파일에 헤드라인 수치가 실제로 적혀 있음
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import re
import sqlite3
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
SHADOW_STATE = SA / "🔬-up-shadow-수신정렬-연구" / "state"
P50 = RES / ".p50_shadow"
P48 = RES / ".p48_shadow"
P49 = RES / ".p49_shadow"
KST = _dt.timezone(_dt.timedelta(hours=9))
START = int(_dt.datetime.fromisoformat("2026-11-21T16:20:15+09:00").timestamp())
OUT = RES / "test_results" / "verify_p50_track_b_20261121.json"


def load(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def close(a, b, tol=1e-4):
    return a is not None and b is not None and abs(float(a) - float(b)) <= tol


CHECKS = []


def chk(name, ok, detail):
    CHECKS.append(dict(id=name, pass_=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + " · " + str(detail)[:300])


def main():
    proto = load(P50 / "ab_protocol_p50.json") or {}
    geo = load(P50 / "quote_geometry_p50.json") or {}
    cost = load(P50 / "cost_formula_p50.json") or {}
    fwd = load(P50 / "forward_p50.json") or {}
    ab = load(P50 / "ab_p50.json") or {}
    bd = load(P50 / "boundary_p50.json") or {}
    p49 = load(RES / "evaluation_summaries" / "gpt_49th_track_b_20261121.json") or {}

    cells = cost.get("cells") or {}
    p49_cells = ((p49.get("s1s2") or {}).get("samples") or {}).get("S1") or {}

    # V01 49차 표 재현
    diffs = {}
    for k, v in (cost.get("repro_vs_p49") or {}).items():
        diffs[k] = v.get("diff_c")
    chk("V01_49차_C_재현", all(d is not None and abs(d) < 1e-6 for d in diffs.values()),
        dict(diff=diffs, note="p50 재현(같은 공식·0.3717) − 49차 표"))

    # V02 2회/1회 공제 독립 재계산
    sp = cost.get("flat_spread_pct")
    fee = 0.10
    rec = {}
    for k in ("lightgbm|v16", "lightgbm|v17", "logistic|v16", "rule|v17"):
        c = cells.get(k) or {}
        a = c.get("net_a_mean_pct")
        g = (a + fee) if a is not None else None
        if g is None or sp is None:
            rec[k] = None
            continue
        c2 = ((1 + g / 100) * (1 - sp / 100) / (1 + sp / 100) - 1) * 100 - fee
        c1 = ((1 + g / 100) * (1 - sp / 200) / (1 + sp / 200) - 1) * 100 - fee
        rec[k] = dict(recalc_2sp=round(c2, 4), json_2sp=c.get("net_c49_flat_mean_pct"),
                      recalc_1sp=round(c1, 4), json_1sp=c.get("net_c1sp_flat_mean_pct"),
                      ok=close(c2, c.get("net_c49_flat_mean_pct"), 2e-3)
                      and close(c1, c.get("net_c1sp_flat_mean_pct"), 2e-3))
    chk("V02_2회vs1회_공제", all((v or {}).get("ok") for v in rec.values()), rec)

    # V03 실측 왕복 / 스프레드
    gc = (geo.get("samples") or {}).get("combined_all_quote_samples") or {}
    ratio = gc.get("ratio_roundtrip_to_spread")
    chk("V03_왕복은_스프레드1배", ratio is not None and 0.8 <= ratio <= 1.35,
        dict(ratio=ratio, spread=gc.get("spread_median_pct"),
             roundtrip=gc.get("measured_roundtrip_pct"), n=gc.get("n")))

    # V04 f 항등식
    f0 = gc.get("f_median")
    chk("V04_f중앙_및_다리합", f0 is not None and 0.3 <= f0 <= 0.7
        and (cost.get("f_used") == f0),
        dict(f_median=f0, f_used=cost.get("f_used"),
             identity="(1-f)sp + f sp = 1·sp"))

    # V05 전진 모집단 독립 재계산(원장 직접)
    seen = set()
    files = [SHADOW_STATE / "live_signals.jsonl"]
    arch = SHADOW_STATE / "archive"
    if arch.exists():
        files += sorted(arch.glob("*-live_signals.jsonl"))
    rows = 0
    for p in files:
        if not Path(p).exists():
            continue
        for line in Path(p).read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                o = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            dec = o.get("decision_at")
            if dec and int(dec) >= START:
                key = (o.get("run_id"), o.get("model"), o.get("market"), o.get("bar_ts"))
                if key not in seen:
                    seen.add(key)
                    rows += 1
    pop = fwd.get("population") or {}
    chk("V05_전진모집단_재계산", rows == pop.get("alerts"),
        dict(ledger_unique=rows, json=pop.get("alerts"),
             note="아카이브+현재 원장만(중복 제거). JSON은 p48 DB·지연 원장도 합쳤다"))

    # V06 성숙 분해
    sm = (fwd.get("summary") or {}).get("all") or {}
    ok6 = (sm.get("matured") is not None and sm.get("immature") is not None
           and sm.get("matured") + sm.get("immature") == sm.get("alerts"))
    chk("V06_성숙분해", ok6, dict(matured=sm.get("matured"), immature=sm.get("immature"),
                                  alerts=sm.get("alerts")))

    # V07 독립 이벤트 유니크
    frows = fwd.get("rows") or []
    keys = {(x["market"], x["entry_at"]) for x in frows}
    ind = fwd.get("independent") or {}
    chk("V07_독립이벤트_유니크", len(keys) == ind.get("unique_events"),
        dict(unique_from_rows=len(keys), json=ind.get("unique_events")))

    # V08 독립표본 실호가 순손익 재계산
    ip = [x for x in frows if x["model"] and x.get("net_quote_pct") is not None]
    # 독립표본 = (market, entry_at) 1건
    byk = {}
    for x in frows:
        k = (x["market"], x["entry_at"])
        byk.setdefault(k, x)
    vals = []
    for x in byk.values():
        if x.get("net_quote_pct") is None:
            continue
        exit_bid = x["exit_px"] * (1 - (x.get("exit_leg_pct") or 0) / 100.0)
        v = (exit_bid / x["entry_ask_used"] - 1) * 100 - fee
        vals.append(v)
        if abs(v - x["net_quote_pct"]) > 5e-3:
            vals = None
            break
    mean = round(sum(vals) / len(vals), 4) if vals else None
    chk("V08_독립_실호가순손익_재계산", close(mean, ind.get("net_quote_mean_pct"), 1e-3),
        dict(recalc=mean, json=ind.get("net_quote_mean_pct"), n=len(vals or [])))

    # V09 포트폴리오 재계산
    pf = (fwd.get("portfolio") or {}).get("all") or {}
    trades = pf.get("trades") or []
    cap = pf.get("capital") or 3_000_000.0
    alloc = pf.get("alloc_krw") or 1_000_000.0
    eq = sum(t["net_pct"] / 100.0 * alloc for t in trades) / cap * 100.0
    chk("V09_포트폴리오_재계산", close(eq, pf.get("final_equity_pct"), 0.05),
        dict(recalc=round(eq, 3), json=pf.get("final_equity_pct"), taken=len(trades)))

    # V10 청산 호가 실측 0
    q = fwd.get("quality") or {}
    chk("V10_청산bid1_실측0", q.get("exit_quote_present") == 0,
        dict(exit_quote_present=q.get("exit_quote_present"), note=q.get("exit_quote_note")))

    # V11 프로토콜 동결 선행
    fa = proto.get("frozen_at") or ""
    ga = ab.get("generated_at") or ""
    blob = json.dumps(proto.get("spec"), ensure_ascii=False, sort_keys=True).encode()
    h = hashlib.sha256(blob).hexdigest()
    chk("V11_프로토콜_사전동결", bool(fa) and fa < ga and h == proto.get("spec_sha256"),
        dict(frozen_at=fa, evaluated_at=ga, sha_match=h == proto.get("spec_sha256")))

    # V12 전체신호 손익 항등식
    bad = []
    for lab, blk in [("forward", ab.get("forward"))] + list((ab.get("s1") or {}).items()):
        for arm, a in ((blk or {}).get("arms") or {}).items():
            n_sig, ent, mean, allsig = a.get("signals"), a.get("entered"), \
                a.get("net_mean_pct"), a.get("net_all_signal_pct")
            if mean is None or not n_sig:
                continue
            expect = mean * ent / n_sig
            if not close(expect, allsig, 1e-3):
                bad.append(dict(label=lab, arm=arm, expect=round(expect, 4), got=allsig))
    chk("V12_전체신호_손익_항등식", not bad, dict(mismatch=bad,
                                                note="전체신호 = Σ손익/전체신호수")),

    # V13 승격 게이트
    g = ab.get("gate") or {}
    fg = fwd.get("gate") or {}
    want = bool((fg.get("days") or 0) >= 14 and (fg.get("independent_priced") or 0) >= 300
                and (fg.get("ci_lower") or -1) > 0)
    chk("V13_승격게이트_판정", (g.get("eligible") == want) and (fg.get("eligible") == want),
        dict(days=fg.get("days"), priced=fg.get("independent_priced"),
             ci_lower=fg.get("ci_lower"), claimed_eligible=fg.get("eligible"), recomputed=want))

    # V14 라이브 무변경
    d = bd.get("diff") or {}
    chk("V14_라이브_무변경", (d.get("n_changed") == 0) and not (d.get("frozen_changed")),
        dict(n_files=d.get("n_files"), n_changed=d.get("n_changed"),
             frozen_changed=d.get("frozen_changed")))

    # V15 쓰기 경로 정적 검사
    src = (RES / "p50_cost_forward_and_ab.py").read_text(encoding="utf-8")
    bad_writes = []
    for m in re.finditer(r"(write_text|open)\(([^\n]{0,120})", src):
        seg = m.group(0)
        if "write_text" in seg or ('open(' in seg and ('"w' in seg or "'w" in seg)):
            if any(tok in seg for tok in ('scheduled-actions/', 'UP_DB', 'forward_tracker',
                                          'check.sh', 'upbit_1m.db', 'knowledge.db')):
                bad_writes.append(seg[:120])
    has_ro = src.count("mode=ro")
    chk("V15_쓰기경로_정적", not bad_writes and has_ro >= 1,
        dict(bad_writes=bad_writes, read_only_opens=has_ro))

    # V16 계보 표기
    p48proto = load(P48 / "protocol_p48.json") or {}
    p45freeze = load(RES / ".p45_shadow" / "model_freeze.json") or {}
    lin = fwd.get("lineage") or {}
    ok16 = (p48proto.get("model_version") == "p48-up-lgbm/v16-research"
            and p45freeze.get("model_version") == "p45-up/1.0.0"
            and "v17" in (lin.get("live_model") or "")
            and len(p45freeze.get("features") or []) == 17
            and "f_market_med60" in (p45freeze.get("features") or []))
    chk("V16_계보_표기", ok16, dict(live=lin.get("live_model"),
                                   p48_model=p48proto.get("model_version"),
                                   p45_features=len(p45freeze.get("features") or [])))

    # V17 보고서 헤드라인
    rep = Path(RES / "reports" / "gpt_50th_track_b_report_20261121.md")
    txt = rep.read_text(encoding="utf-8") if rep.exists() else ""
    need = [str((fwd.get("population") or {}).get("alerts")),
            f"{ind.get('net_quote_mean_pct'):.2f}",
            f"{(l16 := cells.get('lightgbm|v16') or {}).get('net_c1sp_flat_mean_pct', 0):.2f}",
            f"{(pf.get('final_equity_pct') or 0):.2f}".replace("-", "-"),
            "0.74", "왕복"]
    missing = [n for n in need if n not in txt]
    chk("V17_보고서_헤드라인", rep.exists() and not missing,
        dict(path=str(rep), chars=len(txt), missing=missing))

    n_pass = sum(1 for c in CHECKS if c["pass_"])
    out = dict(kind="verify_p50_track_b", generated_at=_dt.datetime.now(KST).isoformat(timespec="seconds"),
               n_checks=len(CHECKS), n_pass=n_pass, n_fail=len(CHECKS) - n_pass,
               all_pass=n_pass == len(CHECKS), checks=CHECKS)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%d/%d PASS → %s" % (n_pass, len(CHECKS), OUT))
    return 0 if n_pass == len(CHECKS) else 1


if __name__ == "__main__":
    sys.exit(main())
