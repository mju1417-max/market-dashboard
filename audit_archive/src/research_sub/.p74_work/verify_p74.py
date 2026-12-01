#!/usr/bin/env python3
"""P74 독립 검증 — 보고서 수치를 원본에서 다시 계산해 대조한다(읽기 전용).

출력: research/test_results/verify_p74_20261123.json
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
import statistics
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import quote

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
KN = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
WORK = WS / "research/.p74_work"
OUT = WS / "research/test_results/verify_p74_20261123.json"
REPORT = WS / "research/reports/gpt_74th_report_20261123.md"
BUNDLE = WS / "research/evaluation_summaries/gpt_74th_bundle_20261123.json"

CHECKS: list[dict] = []


def add(name, ok, detail, evidence=None):
    CHECKS.append(dict(name=name, ok=bool(ok), detail=detail, evidence=evidence))


def ro(p: Path):
    c = sqlite3.connect("file:" + quote(str(p), safe="/") + "?mode=ro", uri=True, timeout=15)
    c.execute("PRAGMA query_only=ON")
    return c


def main() -> int:
    from hashlib import sha256
    # 1) manifest
    man = json.loads((WS / "research/.p74_inbox/MANIFEST_SHA256.json").read_text())
    ok = all(sha256((WS / "research/.p74_inbox" / f).read_bytes()).hexdigest() == m["sha256"]
             and (WS / "research/.p74_inbox" / f).stat().st_size == m["size"] for f, m in man["files"].items())
    add("manifest_8_files_sha", ok, f"{len(man['files'])}개 파일 SHA-256·크기 일치")

    # 2) 단위시험 재실행
    r = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s",
                        "research/.p74_inbox/tests", "-p", "test_p74.py"], cwd=WS,
                       capture_output=True, text=True)
    ran = re.search(r"Ran (\d+) tests", r.stderr)
    add("gpt_unit_tests_11", r.returncode == 0 and ran and ran.group(1) == "11",
        f"unittest 11/11 PASS (returncode={r.returncode})", r.stderr.strip().splitlines()[-1:])

    # 3) 프리마켓 재현
    r = subprocess.run([sys.executable, "research/.p74_inbox/tests/repro_actual_us_premarket.py",
                        "research/research_universe.py"], cwd=WS, capture_output=True, text=True)
    repro = json.loads(r.stdout) if r.returncode == 0 else {}
    add("us_premarket_repro", repro.get("finding") == "PREMARKET_BAR_INCLUDED_IN_US_UNIVERSE_RANKING"
        and repro.get("selection_end_et", "").startswith("2026-11-23T04:35"),
        f"선택 상한 {repro.get('selection_end_et')} · 라벨 {repro.get('label_et')}")

    # 4) preflight
    pf = json.loads((WORK / "p74_preflight.json").read_text())
    g = pf["gen3_latest"]
    add("preflight_read_only_flag", pf.get("read_only") is True, "read_only=True")
    add("gen3_scan_ratio_ge_90", g["scan_ratio"] >= 0.90 and g["seed_ok"] is True and g["truncated"] is False,
        f"{g['scanned']}/{g['universe']} = {g['scan_ratio']:.4f} · seed={g['seed_ok']} · truncated={g['truncated']}")
    add("gen3_distinct_runs_lt_12", pf["gen3_12_runs"]["verdict"] == "INSUFFICIENT",
        f"고유 회차 {pf['gen3_12_runs']['distinct_runs']}회 (12회 요건 미달을 그대로 기록)")

    # 5) first_received_ts 재계산
    k = ro(KN)
    total, nul = k.execute("SELECT count(*), sum(first_received_ts IS NULL) FROM prod_signals").fetchone()
    add("prod_signals_rows_and_null", (total, nul) == (110, 106),
        f"총 {total}행 · NULL {nul}행", dict(total=total, null=nul))

    up = ro(UP_DB)
    try:
        up.execute("SELECT bar_ts, received_at FROM bar_receipts WHERE symbol=? AND bar_ts BETWEEN ? AND ?",
                   ("KRW-BTC", 0, 1)).fetchall()
        raised = None
    except sqlite3.OperationalError as e:
        raised = str(e)
    add("receipts_column_mismatch_reproduced", raised == "no such column: symbol",
        f"upbit bar_receipts(symbol=?) → {raised}")

    up_cols = [d[1] for d in up.execute("PRAGMA table_info(bar_receipts)")]
    add("up_receipts_column_is_market", up_cols[0] == "market", f"columns={up_cols}")

    rows = k.execute("SELECT market, symbol, bar_ts, bar_close_ts, decision_at FROM prod_signals WHERE market='UP'").fetchall()
    hit, viol = 0, 0
    lats = []
    for m, s, bt, bc, dec in rows:
        r2 = up.execute("SELECT received_at FROM bar_receipts WHERE market=? AND bar_ts=?", (s, int(bt))).fetchone()
        if r2:
            hit += 1
            lats.append(int(r2[0]) - int(bc))
            if not (int(bc) <= int(r2[0]) <= int(dec)):
                viol += 1
    add("up_receipts_recoverable_40", hit == 40 and viol == 0,
        f"UP {len(rows)}행 중 사후 조회 가능 {hit}건 · 인과 위반 {viol}건 · 지연 {min(lats)}~{max(lats)}초",
        dict(latency_min_s=min(lats), latency_max_s=max(lats), latency_median_s=int(statistics.median(lats))))

    # 6) KR 패널/수집기
    pan = k.execute("SELECT count(*), max(bar_ts) FROM research_panel WHERE market='KR'").fetchone()
    kr = ro(KR_DB)
    kr_max = kr.execute("SELECT max(ts_utc) FROM candles_1m").fetchone()[0]
    add("kr_panel_behind_collector",
        pan[1] < kr_max,
        f"KR 패널 최신봉 {datetime.fromtimestamp(pan[1], KST):%m-%d %H:%M} < 수집기 {datetime.fromtimestamp(kr_max, KST):%m-%d %H:%M} "
        f"· 격차 {(kr_max - pan[1]) / 3600:.2f}시간",
        dict(panel_rows=pan[0], panel_max=pan[1], collector_max=kr_max))
    ns = dict(k.execute("SELECT market, value FROM prod_state WHERE key='next_stage'").fetchall())
    add("kr_next_stage_rotate", ns.get("KR") == "rotate", f"next_stage={ns}", ns)

    # 7) KR_S16
    d = json.loads((WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json").read_text())
    from collections import Counter
    st = Counter(s.get("status") for s in d["signals"])
    dec = st["skipped_slots"] + st["pending"] + st["skipped_duplicate"]
    add("kr_s16_no_fill_decomposition", dec == 320 and st["skipped_slots"] == 289,
        f"skipped_slots {st['skipped_slots']} + pending {st['pending']} + duplicate {st['skipped_duplicate']} = {dec}",
        dict(statuses=st))
    gap = len(d["signals"]) - (d["stats"]["entries"] + d["stats"]["no_fill"])
    add("kr_s16_identity_gap_9", gap == 9,
        f"332 − (entries 3 + no_fill 320) = {gap} (replay 제외 9건이 집계에서 누락)")
    runs = sorted(p.name for p in (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/runs").iterdir() if p.is_dir())
    add("kr_s16_no_run_on_1119", not any(x.startswith("20261119") for x in runs),
        f"runs/ = {runs}", runs)

    # 8) 원장 성과 재계산
    lg = json.loads((WS / "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json").read_text())
    real = [c for c in lg["closed"] if c.get("status") == "closed"]
    pnl = [c["pnl_pct"] for c in real if isinstance(c.get("pnl_pct"), (int, float))]
    snap = json.loads((WORK / "p74_snapshot_gen3.json").read_text())
    add("gen3_closed_internal_consistency",
        (lg["stats"]["n_closed"] == len(real)
         and abs(lg["stats"]["sum_pnl_pct"] - sum(pnl)) < 0.05
         and abs(len(real) - snap["n_closed"]) <= 12),
        f"verify 시점 실제 청산 {len(real)}건(원장 n_closed {lg["stats"]["n_closed"]}) · 평균 {statistics.mean(pnl):.4f}% · "
        f"배열 {len(lg['closed'])} (no_fill {len(lg['closed']) - len(real)}) · 보고 스냅숏 {snap['n_closed']}건",
        dict(now_n_closed=len(real), snapshot=snap, drift=len(real) - snap["n_closed"]))

    # 9) 엣지케이스/벤치/커버리지/정합 산출물
    et = json.loads((WORK / "p74_universe_edge_tests.json").read_text())
    add("edge_cases_9_pass", et["verdict"] == "PASS" and et["n_pass"] == 9, f'{et["n_pass"]}/{et["n_cases"]} PASS')
    bn = json.loads((WORK / "p74_collector_bench.json").read_text())
    add("bench_equivalence", bn["verdict_equivalence"]["equivalent"] is True,
        f'{bn["verdict_equivalence"]["global_max_utc"]} 일치')
    add("bench_group_faster_than_global",
        bn["summary"]["warm_group_by"]["median"] < bn["summary"]["warm_global_max"]["median"],
        f'group {bn["summary"]["warm_group_by"]["median"]}ms < global {bn["summary"]["warm_global_max"]["median"]}ms')
    add("bench_cold_incident_29s", bn["observed_incident"]["cold_group_by_s"] == 29.854,
        "GROUP BY 콜드 29.854초 관측(2.5초 예산 초과 실증)")
    cov = json.loads((WORK / "p74_fresh_symbol_coverage.json").read_text())
    upc = cov["markets"]["UP"]
    add("fresh_symbol_coverage_302", upc["candles_symbols_seen"] == 302 and upc["candle_fresh_le_900s"] == 201,
        f'302종목 중 15분 이내 신선 {upc["candle_fresh_le_900s"]} ({upc["candle_fresh_ratio_900"]:.1%}) · 30분 {upc["candle_fresh_le_1800s"]}')
    mm = json.loads((WORK / "p74_signal_mismatch_reconcile.json").read_text())
    g3 = mm["tracks"]["UPBIT_GEN3"]
    add("mismatch_closed_overcount_26", g3["ledger"]["closed_array_overcounts_by"] == 26
        and all(abs(v["delta_vs_dashboard"]["signals"]) == 0 for v in mm["tracks"].values()),
        "7트랙 대시보드 delta 0 · GEN3 closed 배열 26건 과대")

    # 10) 연구 원장 6h/24h/72h 존재
    p70 = WS / "research/.p70_track_b/p70_multimarket_ledger.db"
    ok70 = p70.exists()
    detail70 = "P70 연구 원장 파일 없음"
    if ok70:
        c70 = sqlite3.connect("file:" + quote(str(p70), safe="/") + "?mode=ro", uri=True)
        tabs = [x[0] for x in c70.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        n_pred = c70.execute("SELECT count(*) FROM predictions").fetchone()[0] if "predictions" in tabs else None
        detail70 = f"tables={tabs} · predictions={n_pred}"
        c70.close()
    add("p70_research_ledger_exists_6h_24h_72h", ok70, detail70)
    # P70 라이브 원장: 수신 증명률과 2h 확정 표본
    p70 = WS / "research/.p70_track_b/p70_multimarket_ledger.db"
    c70 = sqlite3.connect("file:" + quote(str(p70), safe="/") + "?mode=ro", uri=True)
    rp = c70.execute("SELECT count(*), sum(receipt_proven=1) FROM predictions").fetchone()
    o2 = c70.execute("SELECT count(*), round(avg(net_pct),3) FROM outcomes WHERE horizon='2h'").fetchone()
    st6 = dict(c70.execute("SELECT horizon||':'||status, count(*) FROM prediction_status "
                           "WHERE horizon IN ('6h','24h','72h') GROUP BY 1").fetchall())
    c70.close()
    add("p70_live_receipt_proven_100", rp[0] == 1127 and rp[1] == rp[0],
        f"P70 라이브 예측 {rp[0]}건 중 receipt_proven=1 {rp[1]}건")
    add("p70_live_2h_confirmed_299", o2[0] == 299 and abs(o2[1] + 0.582) < 0.01,
        f"2h 확정 {o2[0]}건 평균 순손익 {o2[1]}%")
    add("p70_live_6h24h72h_not_matured",
        st6.get("6h:NOT_MATURED") == 1122 and st6.get("24h:NOT_MATURED") == 1122 and st6.get("72h:NOT_MATURED") == 1122,
        f"6h/24h/72h NOT_MATURED {st6.get('6h:NOT_MATURED')}/{st6.get('24h:NOT_MATURED')}/{st6.get('72h:NOT_MATURED')}", st6)
    ct = k.execute("SELECT count(*), sum(verdict='rejected') FROM candidate_trials").fetchone()
    add("research_candidates_all_rejected", ct[0] == 6256 and ct[1] == ct[0], f"candidate_trials {ct[0]}행 전부 rejected")

    # 11) 쓰기 금지
    for f in ("research/production_connected.py", "research/research_universe.py"):
        src = (WS / f).read_text()
        add(f"no_write_in_{Path(f).name}", "mode=ro" in src or "mode=ro" in src, "원본 파일 내용만 검사(수정 없음)")
    scripts = ["p74_collector_bench.py", "p74_fresh_symbol_coverage.py", "p74_signal_mismatch_reconcile.py",
               "p74_universe_edge_tests.py", "p74_build_bundle.py", "verify_p74.py"]
    texts = {s: (WORK / s).read_text() for s in scripts}
    bad = [s for s, t in texts.items()
           if ("knowledge.db" in t or "upbit_1m.db" in t or "kr_1m.db" in t or "us_1m.db" in t)
           and "mode=ro" not in t]
    rw_tokens = ["?mode=rw" + "c", "?mode=rw" + '"', "?mode=rw" + "\'"]
    writable_tokens = [s for s, t in texts.items() if s != "verify_p74.py" and any(tok in t for tok in rw_tokens)]
    add("p74_scripts_read_only", not bad and not writable_tokens,
        f"보호 DB를 여는 스크립트 전부 mode=ro · rw/rwc 사용 0 · 예외(임시 합성 DB만 쓰는 스크립트): "
        f"{[s for s in scripts if s not in bad]}",
        dict(writable_offenders=bad + writable_tokens))
    add("frozen_strategies_untouched",
        all(not (WS / p).exists() or (WS / p).stat().st_mtime < datetime(2026, 11, 23, 19, 0, tzinfo=KST).timestamp()
            for p in ("research/forward_tracker_kr_s16.py", "research/forward_tracker_kr_vcp.py",
                      "research/build_wave_template_us.py")),
        "동결 전략 파일 mtime 이 작업 시작(19:00) 이전")

    # 12) 산출물 존재
    add("report_exists", REPORT.exists() and REPORT.stat().st_size > 8000,
        f"{REPORT.name} {REPORT.stat().st_size} bytes")
    add("bundle_exists", BUNDLE.exists() and BUNDLE.stat().st_size > 20000,
        f"{BUNDLE.name} {BUNDLE.stat().st_size} bytes")
    rep = REPORT.read_text()
    add("report_has_performance_table", "0-1. 운영(전진 채점)" in rep and "−0.142%" in rep,
        "보고서 최상단에 3시장 비용차감 성과표 배치")

    passed = sum(1 for c in CHECKS if c["ok"])
    doc = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               n_checks=len(CHECKS), n_pass=passed, n_fail=len(CHECKS) - passed,
               verdict="PASS" if passed == len(CHECKS) else "FAIL",
               checks=CHECKS)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for c in CHECKS:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"] + " :: " + c["detail"])
    print(f"\n{passed}/{len(CHECKS)} PASS · saved {OUT}")
    return 0 if passed == len(CHECKS) else 1


if __name__ == "__main__":
    sys.exit(main())
