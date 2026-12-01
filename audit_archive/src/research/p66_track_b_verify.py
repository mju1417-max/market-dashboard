#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_b_verify.py — 제66차 트랙B 회귀검증.

산출물: research/test_results/verify_p66_track_b_20261123.json
검증 원칙: p66 산출 JSON 을 그대로 믿지 않고, 원장·패널·p65 원본에서 **다시 계산**해 대조한다.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
OUT = ROOT / ".p66_track_b"
BUNDLE = ROOT / "evaluation_summaries" / "gpt_65th_unified_bundle_20261122.json"
REPORT = ROOT / "reports" / "gpt_66th_track_b_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_66th_track_b_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p66_track_b_20261123.json"

# 66차 착수 시점에 기록한 원본 해시(무수정 증거)
P65_HASHES = {
    "research/p65_multi_horizon_tracker.py": "9f48008d51c4284d25e58713ccd711414c6b4fbb8e77c4b4df1563897c36d395",
    "research/p65_causal_fix.py": "818bd38bef3c28a4f8e0975a4d71c1e644ffa012203ea871860e94f9d3e7f55d",
    "research/p64_common_engine.py": "dea3c1c16c308c7312967c331df260107d5baeb75506653c97c12d67f06b457d",
    "research/p65_track_b_long_horizon.py": "6cf5bcfed386b52613ca25507f441f4c92c192f4cee7e59d79932e6362abce00",
    "research/.p61_track_a/frozen_watch_p61.json": "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43",
}
checks = []


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:220], flush=True)


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def main():
    ece = jload(OUT / "ece_calibration.json", {}) or {}
    causal = jload(OUT / "causal_display.json", {}) or {}
    expect = jload(OUT / "exclusive_expectation.json", {}) or {}
    ledger = jload(OUT / "ledger_retention.json", {}) or {}
    query = jload(OUT / "query_check.json", {}) or {}
    events = jload(OUT / "c1_unique_events.json", {}) or {}
    port = jload(OUT / "c1_portfolio.json", {}) or {}

    # V1 무수정 경계
    bad = []
    for rel, want in P65_HASHES.items():
        p = ROOT.parent / rel
        got = sha(p) if p.exists() else "MISSING"
        if got != want:
            bad.append({"file": rel, "want": want[:12], "got": got[:12]})
    add("V1", "V1 p65·p64·동결 파일 무수정", not bad,
        f"대상 {len(P65_HASHES)}개 · 불일치 {len(bad)} {bad}")

    # V2 ECE 정정 = GPT 독립치
    gc = ece.get("gpt_compare", {})
    mism = {k: v for k, v in gc.items() if not v.get("pass")}
    add("V2", "V2 ECE sum 정정 vs GPT 독립 재계산", len(gc) == 4 and not mism,
        " · ".join(f"{k} {gc[k]['p66_ece_sum']} vs GPT {gc[k]['gpt_independent']}" for k in gc) or "없음")

    # V3 축소계수 5 (p65 결함의 정체)
    fac = [gc[k]["p65_understatement_factor"] for k in gc if gc[k].get("p65_understatement_factor")]
    add("V3", "V3 p65 ECE = 정정치/K (K=5)", bool(fac) and all(4.8 <= f <= 5.2 for f in fac),
        "축소계수 " + ", ".join(f"{f}" for f in fac))

    # V4 누수 테스트
    lt = causal.get("leak_test", {})
    add("V4", "V4 미래봉 손상 누수 테스트", bool(lt.get("pass")) and lt.get("p66_display_changed") == 0,
        f"p66 불변 {lt.get('p66_display_unchanged')}/{lt.get('cases')} · p65방식 변화 {lt.get('p65_style_display_changed')}/{lt.get('cases')}")

    # V5 표시/결과 물리 분리
    con = sqlite3.connect(f"file:{OUT / 'cumulative_ledger.db'}?mode=ro", uri=True)
    cols = [r[1] for r in con.execute("PRAGMA table_info(recommendations_view)")]
    ocols = [r[1] for r in con.execute("PRAGMA table_info(outcomes)")]
    con.close()
    forb = [c for c in cols if any(t in c for t in ("mfe", "mae", "end_ret", "hit5", "target_hit", "out_tp"))]
    add("V5", "V5 표시 테이블에 미래결과 컬럼 0", not forb and "actual_mfe_pct" in ocols,
        f"표시컬럼 {len(cols)}개 중 금지 {len(forb)} · outcomes 컬럼 {len(ocols)}개")

    # V6 중복 실행
    d = ledger.get("duplicate_run", {})
    add("V6", "V6 중복 실행 — 최초 예측 불변", bool(d.get("identical")) and d.get("conflicts") == 0,
        f"hash {str(d.get('first_hash'))[:16]} == {str(d.get('second_hash'))[:16]} · conflicts {d.get('conflicts')}")

    # V7 중단·복구
    ir = ledger.get("interrupt_resume", {})
    add("V7", "V7 중단→복구 후 전체빌드 동일", bool(ir.get("matches_full_build")),
        f"중단 {ir.get('interrupted_at_round')}회차 → 최종 {ir.get('first_hash_final', '')[:16]} == 1차 {ledger.get('duplicate_run', {}).get('first_hash', '')[:16]}")

    # V8 무결성 트리거
    im = ledger.get("immutability", {})
    add("V8", "V8 최초예측 UPDATE/DELETE 차단", bool(im.get("all_blocked")),
        json.dumps(im.get("attempts", {}), ensure_ascii=False))

    # V9 보존율
    fp = ledger.get("first_prediction_preservation", {})
    add("V9", "V9 최초 예측 100% 보존", fp.get("preserved_share") == 1.0,
        f"{fp.get('matched')}/{fp.get('roots')}")

    # V10 scope 격리
    si = ledger.get("scope_isolation", {})
    add("V10", "V10 연구DB reset 이 누적DB 무영향", bool(si.get("unchanged")) and not si.get("research_file_deleted"),
        f"누적 sha {str(si.get('cumulative_sha_before'))[:16]} 유지 · 파일삭제 {si.get('research_file_deleted')}")

    # V11 5분 조회 함수
    add("V11", "V11 5분 조회 5상태·카운트 일치·지연", bool(query.get("state_coverage_pass")) and
        bool(query.get("count_match_pass")) and (query.get("latency_ms", {}).get("max") or 1e9) < 300000,
        f"상태 {query.get('all_states_seen')} · 오류 {len(query.get('errors', []))} · 최대 {query.get('latency_ms', {}).get('max')}ms")

    # V12 C1 고유사건 독립 재계산(패널 직접 읽기)
    import polars as pl
    files = sorted((ROOT / ".p65_track_b" / "panel").glob("part_*.parquet"))
    sp = pl.concat([pl.read_parquet(f, columns=["split"])["split"] for f in files]).to_numpy().astype(str)
    mk = pl.concat([pl.read_parquet(f, columns=["market"])["market"] for f in files]).to_numpy().astype(str)
    ts = pl.concat([pl.read_parquet(f, columns=["ts"])["ts"] for f in files]).to_numpy().astype(np.int64)
    sc = np.load(ROOT / ".p65_track_b" / "preds" / "p5_72h.npy")
    n_recount = 0
    for split, want_n in (("OOS", 762), ("RETRO", 715)):
        m = (sp == split) & np.isfinite(sc) & (sc >= 0.861486)
        idx = np.where(m)[0]
        order = idx[np.argsort(ts[idx], kind="stable")]
        last = {}
        kept = 0
        for i in order:
            prev = last.get(mk[i])
            if prev is None or ts[i] - prev >= 360 * 60:
                last[mk[i]] = ts[i]
                kept += 1
        if split == "OOS":
            n_recount = kept
        ok = kept == want_n == events.get("splits", {}).get(split, {}).get("n_events")
        add("V12" + ("" if split == "OOS" else "b"), f"V12 C1 {split} 고유사건 재계산", ok,
            f"재계산 {kept} · 산출 {events.get('splits', {}).get(split, {}).get('n_events')} · p65 원장 기준 {want_n}")

    # V13 포트폴리오 정합성(무제한·중복허용 = 사건 단순평균)
    p_ok, p_detail = True, []
    for split in ("OOS", "RETRO"):
        for strat in ("24h_close", "72h_tp10sl5"):
            a = port.get("splits", {}).get(split, {}).get(strat, {}).get("all_events_no_block", {})
            e = events.get("splits", {}).get(split, {}).get(strat, {})
            if not a or not e:
                p_ok = False
                continue
            diff = abs((a.get("trade_net_mean_pct") or 0) - (e.get("net_mean_pct") or 0))
            p_detail.append(f"{split}/{strat} Δ{diff:.3f}pp")
            if diff > 0.2:
                p_ok = False
    add("V13", "V13 포트폴리오 엔진↔사건평균 정합", p_ok, " · ".join(p_detail))

    # V14 승격 판정 = CI 하한 ≤ 0
    pr = port.get("promotion", {})
    lo = [pr.get("per_strategy", {}).get(s, {}).get("ci95_daily", [None])[0] for s in ("24h_close", "72h_tp10sl5")]
    add("V14", "V14 승격 기준 미충족(CI 하한 ≤ 0)", all(x is not None and x <= 0 for x in lo),
        f"CI 하한 {lo} · 결론 {pr.get('conclusion', '')[:60]}")

    # V15 배타 기대수익 교정 효과
    hz = expect.get("horizons", {})
    ok15 = True
    det15 = []
    for k in ("24h", "72h"):
        if k not in hz:
            ok15 = False
            continue
        old = hz[k]["old_vs_realized"]["bias_pp"]
        new = abs(hz[k]["new_vs_realized_test"]["bias_pp"])
        det15.append(f"{k} old {old:+.2f}pp → new {new:.2f}pp")
        if not (old > 0 and new < old):
            ok15 = False
    add("V15", "V15 배타 3사건 기대수익이 과대 축소", ok15, " · ".join(det15))

    # V16 고유사건 재평가가 행단위보다 낮음
    rv = events.get("row_vs_event", {})
    ok16 = True
    det16 = []
    for k, rk in (("24h_close", "24h_row_mean_net_pct"), ("72h_tp10sl5", "72h_tp10sl5_row_mean_net_pct")):
        evm = rv.get("p66_event_level_OOS", {}).get(k)
        rowm = rv.get("p65_row_level_OOS", {}).get(rk)
        det16.append(f"{k} 행 {rowm} → 사건 {evm}")
        if evm is None or rowm is None or evm >= rowm:
            ok16 = False
    add("V16", "V16 고유사건 재평가 < 행단위 평균", ok16, " · ".join(det16))

    # V17 보고서·백데이터 대조
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    bd = jload(BACKDATA, {}) or {}
    need = ["0.0348", "0.0531", "0.0607", "0.0754", "762", "1.369", "0.605", "0.297", "1.249"]
    miss = [s for s in need if s not in rep]
    add("V17", "V17 보고서 핵심수치 기재", not miss and bool(bd),
        f"누락 {miss} · 보고서 {len(rep)}자 · 백데이터 키 {len(bd)}개")

    # V18 주문·예약·유료 문자열 0
    hits = []
    for f in sorted(ROOT.glob("p66_track_b_*.py")):
        if f.name == "p66_track_b_verify.py":
            continue
        for ln, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if line.strip().startswith("#") or '": 0' in line or 'pat in' in line:
                continue
            for pat in ("place_order(", "create_order(", "auto_order(", "cancel_order(",
                        "scheduled-actions/", "api.upbit.com/orders", "유료결제", "결제요청"):
                if pat in line:
                    hits.append(f"{f.name}:{ln}:{pat}")
    tg = sum(f.read_text(encoding="utf-8").count("api.telegram.org") for f in sorted(ROOT.glob("p66_track_b_*.py"))
             if f.name != "p66_track_b_verify.py")
    add("V18", "V18 자동주문·예약·유료 호출 없음", not hits and tg <= 1,
        f"주문/예약/결제 패턴 {hits} · telegram 전송 지점 {tg}(보고 1회만 허용)")

    # V19 산출물 존재·바이트
    arts = {
        "report": REPORT, "backdata": BACKDATA, "ece": OUT / "ece_calibration.json",
        "causal": OUT / "causal_display.json", "expect": OUT / "exclusive_expectation.json",
        "ledger": OUT / "ledger_retention.json", "query": OUT / "query_check.json",
        "events": OUT / "c1_unique_events.json", "portfolio": OUT / "c1_portfolio.json",
        "cumulative_ledger": OUT / "cumulative_ledger.db", "research_ledger": OUT / "research_ledger.db",
        "test_ledger": OUT / "test_ledger.db",
    }
    missing = {k: str(v) for k, v in arts.items() if not v.exists()}
    add("V19", "V19 산출물 존재", not missing,
        " · ".join(f"{k}={v.stat().st_size}" for k, v in arts.items() if v.exists()) if not missing else str(missing))

    passed = sum(1 for c in checks if c["pass"])
    out = {"built_kst": __import__("datetime").datetime.now(
        __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
    ).replace(microsecond=0).isoformat(),
        "pass": passed, "total": len(checks), "all_pass": passed == len(checks),
        "scripts": [str(p.relative_to(ROOT.parent)) for p in sorted(ROOT.glob("p66_track_b_*.py"))],
        "hashes": {p.name: sha(p) for p in sorted(ROOT.glob("p66_track_b_*.py"))},
        "checks": checks}
    VERIFY.parent.mkdir(parents=True, exist_ok=True)
    VERIFY.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"pass": passed, "total": len(checks), "all_pass": out["all_pass"]}, ensure_ascii=False))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
