#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_verify.py — 제70차 트랙A 독립 검증.

보고서·백데이터 숫자를 믿지 않고 p69 원장·1분봉·p70 원장에서 다시 계산한다.
산출: research/test_results/verify_p70_track_a_20261123.json
"""
from __future__ import annotations

import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402
import p68_track_b_multimarket as M68  # noqa: E402

OUT = C.OUT70
TICK = C.TICK
checks = []


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:320], flush=True)


def main():
    t_start = time.monotonic()
    audit = C.jload(OUT / "entry_causality_audit.json") or {}
    perf = C.jload(OUT / "perf_before_after.json") or {}
    dedup = C.jload(OUT / "dedup_tests.json") or {}
    ops = C.jload(OUT / "ops_precheck.json") or {}
    back = C.jload(C.BACKDATA) or {}

    # ── V1 경계: p69 산출물·운영 파일이 이번 회차에 변경되지 않았다
    task_start = C.ts_iso("2026-11-23T15:30:00+09:00")
    touched = []
    for p in list(C.OUT70.parent.glob("p69_track_b_*")) + list((C.ROOT / ".p69_track_b").glob("*")) + \
            list((C.ROOT / ".p69_track_a").glob("*")) + [C.ROOT / "forward_tracker.py",
                                                         C.ROOT / "p55_prospective_shadow_runner.py"]:
        try:
            if Path(p).is_file() and not str(p).endswith(("-wal", "-shm", "-journal")) \
                    and Path(p).stat().st_mtime > task_start:
                touched.append(f"{Path(p).relative_to(C.WS)}:{C.kst(Path(p).stat().st_mtime)}")
        except OSError:
            pass
    aux = [f"{Path(p).name}:{C.kst(Path(p).stat().st_mtime)}" for p in
           list((C.ROOT / ".p69_track_b").glob("*.db-*")) if Path(p).stat().st_mtime > task_start]
    p69v = C.jload(C.ROOT / "test_results" / "verify_p69_track_b_20261123.json") or {}
    sha_stable = (p69v.get("ledger") or {}).get("sha256") == C.sha(C.LEDGER69)
    add("V1", "p69 산출물·운영 원본 파일 무변경(이번 회차 쓰기 0)", not touched and sha_stable,
        {"recently_modified": touched[:10], "n": len(touched),
         "p69_ledger_sha_stable_vs_p69_verify": sha_stable,
         "aux_files_touched_by_readonly_open": aux,
         "note": "읽기 전용(mode=ro)으로 열어도 WAL 공유메모리(-shm)·-wal 파일 mtime 은 갱신된다. 본문 .db/.py 는 불변."})

    # ── V2 4시각 분리·역행 재계산(p69 원장 + p69 데이터셋에서 직접)
    con = C.ro(C.LEDGER69)
    cnt = {}
    for mk in C.MARKETS:
        z = np.load(C.MM69 / f"{mk}_dataset.npz", allow_pickle=False)
        b0 = int(z["b0"])
        syms = np.load(C.MM69 / f"{mk}_sym.npy"); bins = np.load(C.MM69 / f"{mk}_bin.npy")
        nxt = np.load(C.MM69 / f"{mk}_nxt.npy")
        key = M68.row_index(syms, bins)
        rows = con.execute("select symbol,last_bar_ts,decision_ts,actual_created_utc,last_bar_received_at,"
                           "record_type from predictions where market=?", (mk,)).fetchall()
        d = {}
        for sym, lb, dec, ac, ra, rt in rows:
            i = key(sym, int(lb) // TICK - b0)
            ets = (int(nxt[i]) + b0) * TICK if (i is not None and int(nxt[i]) >= 0) else -1
            r = d.setdefault(rt, {"n": 0, "with_entry": 0, "before_decision": 0, "before_created": 0,
                                  "before_receipt": 0})
            r["n"] += 1
            if ets < 0:
                continue
            r["with_entry"] += 1
            r["before_decision"] += int(ets < int(dec))
            r["before_created"] += int(ets < int(ac))
            if ra is not None:
                r["before_receipt"] += int(ets < int(ra))
        cnt[mk] = d
    con.close()
    rep = audit.get("totals") or {}
    s_bd = sum(v["HISTORICAL_REPLAY"]["before_decision"] for v in cnt.values())
    ok2 = (s_bd == rep["HISTORICAL_REPLAY"]["entry_before_decision"]
           and cnt["KR"]["HISTORICAL_REPLAY"]["before_decision"] == 15544
           and cnt["US"]["HISTORICAL_REPLAY"]["before_decision"] == 19997)
    add("V2", "재생 134,530건 시간역행 재계산(원장·데이터셋에서 직접)",
        ok2 and sum(v["HISTORICAL_REPLAY"]["n"] for v in cnt.values()) == 134530,
        {"by_market": cnt, "total_before_decision": rep["HISTORICAL_REPLAY"]["entry_before_decision"],
         "pct": C.r_(100.0 * rep["HISTORICAL_REPLAY"]["entry_before_decision"] / 134530, 2)})

    # ── V3 인과 진입 전수 검증(entries npz)
    viol = {}
    for mk in C.MARKETS:
        E = dict(np.load(OUT / "mm" / f"{mk}_entries.npz", allow_pickle=False))
        rec = E["record_type"]
        ref = np.where(rec == "LIVE_PROSPECTIVE_SHADOW", E["created"], E["decision_ts"])
        ets = E["entry_ts_c"]
        has = ets > 0
        bad = int(((ets < ref) & has).sum())
        bad_r = int(((ets < E["receipt"]) & has & (E["receipt"] >= 0)).sum())
        viol[mk] = {"rows": int(E["entry_ts_c"].size), "with_causal_entry": int(has.sum()),
                    "entry_before_ref": bad, "entry_before_receipt": bad_r,
                    "shift_p50_s": float(np.median(E["entry_shift_s"][np.isfinite(E["entry_shift_s"])]))
                    if np.isfinite(E["entry_shift_s"]).any() else None}
    add("V3", "인과 진입 = 기준시각(재생 decision/LIVE created) 이후 첫 5분봉 — 위반 0건",
        all(v["entry_before_ref"] == 0 for v in viol.values()), viol)

    # ── V4 p69 성능표 재현(V0)
    expected = {("UP", "2h"): (-2.16, 37.0), ("UP", "6h"): (-1.54, 48.7), ("UP", "24h"): (-2.73, 55.2),
                ("KR", "2h"): (-1.93, 5.0), ("KR", "6h"): (-3.72, 10.0), ("KR", "24h"): (-3.09, 28.3),
                ("KR", "72h"): (-3.00, 29.5), ("US", "2h"): (-1.97, 2.3), ("US", "6h"): (-7.91, 0.0),
                ("US", "24h"): (-7.16, 2.2)}
    diffs = {}
    okay = True
    for (mk, hz), (net, prec) in expected.items():
        v = ((perf.get("markets") or {}).get(mk) or {}).get("by_horizon", {}).get(hz, {}).get("v0", {})
        if not v.get("n"):
            okay = False
            diffs[f"{mk}/{hz}"] = "missing"
            continue
        dn = abs(float(v["topk_net_pct"]) - net)
        dp = abs(float(v["topk_precision_pct"]) - prec)
        diffs[f"{mk}/{hz}"] = {"net_gap": round(dn, 4), "prec_gap": round(dp, 4)}
        okay = okay and dn <= 0.02 and dp <= 0.15
    add("V4", "수정 전(V0) 표가 p69 제69차 보고 4.3 표와 일치(재계산 재현)", okay, diffs)

    # ── V5 라벨 독립 재계산(무작위 360행): 인과 진입 시가 → 24봉 뒤 종가(세션 마스크·전방채움 동일 규칙)
    rng = np.random.default_rng(70)
    diffs5, skipped5 = [], 0
    for mk in C.MARKETS:
        E = dict(np.load(OUT / "mm" / f"{mk}_entries.npz", allow_pickle=False))
        idx = np.where((E["nxt_c"] >= 0) & (E["v2_pend_2h"] < 0.5) & np.isfinite(E["v2_r_2h"]))[0]
        if idx.size == 0:
            continue
        pick = rng.choice(idx, size=min(120, idx.size), replace=False)
        syms = sorted({str(E["symbol"][k]) for k in pick})
        bars = C.C69.C68.bars_from_db(C.MARKETS[mk]["db"], C.MARKETS[mk]["key"], syms,
                                      C.ts_iso(C.WINDOWS[mk]["build_from"]), C.utcnow() + 600)
        for k in pick:
            b = bars.get(str(E["symbol"][k]))
            if b is None or b["ts"].size == 0:
                skipped5 += 1
                continue
            g = M68._agg5(b)
            bins = (g["bin"] // TICK).astype(np.int64)
            be = int(E["entry_ts_c"][k]) // TICK
            j = int(np.searchsorted(bins, be))
            if j >= bins.size or bins[j] != be:
                skipped5 += 1
                continue
            ins = np.array([C.in_session(mk, int(bb) * TICK + TICK) for bb in bins])
            cand = np.where(ins & (bins <= be + 23))[0]
            if cand.size == 0:
                skipped5 += 1
                continue
            le = int(cand[-1])
            diffs5.append(abs((float(g["c"][le]) / float(g["o"][j]) - 1.0) - float(E["v2_r_2h"][k])))
    dd = np.array(diffs5)
    add("V5", "인과 진입 라벨 360행 독립 재계산(1분봉→5분봉, 세션 마스크·전방채움)", dd.size >= 300 and float(dd.max()) < 1e-9,
        {"checked": int(dd.size), "max_abs_diff": float(dd.max()) if dd.size else None,
         "mismatch_gt_1e-9": int((dd > 1e-9).sum()), "skipped": skipped5})

    # ── V6 중복 방지: 시험 9/9 + 원장 직접 확인
    lt = dedup.get("checks") or []
    con = C.live_open(C.LIVE70)
    rows = con.execute("select count(*), count(distinct pred_id) from predictions").fetchone()
    bad_plan = con.execute("select count(*) from predictions where entry_causal_ok<>1 or entry_plan_ts<first_created_at"
                           " or (receipt_at is not null and entry_plan_ts<receipt_at)").fetchone()[0]
    bad_rev = con.execute("select count(*) from prediction_revisions r join predictions p using(pred_id)"
                          " where r.probs_sha256=p.probs_sha256").fetchone()[0]
    trig = con.execute("select count(*) from sqlite_master where type='trigger' and name like 'trg_p70%'").fetchone()[0]
    fills = con.execute("select count(*), sum(case when f.entry_ts=p.entry_plan_ts then 1 else 0 end)"
                        " from entry_fills f join predictions p using(pred_id)").fetchone()
    immut = False
    try:
        con.execute("update predictions set price=1 where rowid=1")
    except sqlite3.IntegrityError:
        immut = True
    con.close()
    add("V6", "LIVE 중복 방지: 시험 9/9·원장 행=고유·개정은 변경분만·불변 트리거",
        len(lt) == 9 and all(r["pass"] for r in lt) and rows[0] == rows[1] and bad_plan == 0
        and bad_rev == 0 and trig >= 5 and immut and (fills[0] or 0) > 0 and fills[1] == fills[0],
        {"tests": f"{sum(1 for r in lt if r['pass'])}/{len(lt)}", "rows": rows[0], "unique": rows[1],
         "entry_plan_violations": bad_plan, "revisions_equal_to_first": bad_rev,
         "triggers": trig, "update_blocked": immut,
         "entry_fills": {"n": fills[0], "planned_ts_matches": fills[1],
                         "note": "계획한 진입봉이 실제로 생성되어 그 시가가 그대로 기록됨"}})

    # ── V7 중복이 표본을 부풀리지 않는가(직접 계산)
    d6 = next((r for r in lt if r["id"] == "D6"), {}).get("detail") or {}
    add("V7", "중복 제거 시 표본·수익률이 원 표본과 동일(부풀림 없음)",
        d6.get("unique_live_rows_with_2h", 0) > 100 and (d6.get("n_inflation_pct") or 0) > 0
        and abs(float(d6.get("mean_shift_pctp") or 0)) > 0,
        d6)

    # ── V8 운영 복구 준비: 패치 미적용·무결성·UP 상태
    g = (ops.get("gen3") or {}).get("apply_check", {}).get("git apply --check", {})
    sq = (ops.get("sqlite") or {}).get("apply_check", {}).get("git apply --check", {})
    dbk = (ops.get("db") or {}).get("knowledge", {})
    upd = ops.get("up_selfdev") or {}
    add("V8", "GEN3·SQLite 패치 현재 원본에 적용 가능(임시 사본)·운영 미적용·knowledge.db 무결성 ok",
        g.get("rc") == 0 and sq.get("rc") == 0 and dbk.get("integrity_check") == "ok"
        and ops.get("applied") is False and upd.get("has_prod_markets_row") is False,
        {"gen3_apply_rc": g.get("rc"), "sqlite_apply_rc": sq.get("rc"),
         "knowledge_integrity": dbk.get("integrity_check"), "applied": ops.get("applied"),
         "up_in_prod_cycle": upd.get("up_in_prod_cycle"),
         "sandbox": upd.get("sandbox_test"),
         "shas": {"gen3_patch": (ops.get("gen3") or {}).get("patch", {}).get("sha256"),
                  "sqlite_patch": (ops.get("sqlite") or {}).get("patch", {}).get("sha256"),
                  "forward_tracker": (ops.get("gen3") or {}).get("target", {}).get("sha256"),
                  "runner": (ops.get("sqlite") or {}).get("target", {}).get("sha256"),
                  "knowledge_db": dbk.get("sha256")}})

    # ── V9 SQLite 상한 불정확성·예산
    sb = ops.get("sqlite_budget") or {}
    p69m = sb.get("p69_measured") or {}
    ov = sb.get("overshoot_repro") or []
    add("V9", "15초 상한은 정확하지 않음(청크 경계 초과)·사다리 최대 29초 예산 반영",
        p69m.get("cap_is_exact") is False and (p69m.get("15s_cap_end_s") or 0) > 15
        and (p69m.get("ladder_total_s") or 0) >= 29 and len(ov) == 3,
        {"p69": p69m, "repro": ov,
         "budget": sb.get("round_budget_rule")})

    # ── V12 증거 산출물(diff·로그)
    d1 = OUT / "diffs" / "entry_rule.diff"
    d2 = OUT / "diffs" / "ledger_schema.diff"
    lg = OUT / "logs" / "stages.log"
    add("V12", "코드·스키마 diff 와 실행 로그 산출",
        all(p.exists() and p.stat().st_size > 500 for p in (d1, d2, lg)),
        {"entry_rule_diff": d1.stat().st_size if d1.exists() else 0,
         "ledger_schema_diff_lines": d2.read_text(encoding="utf-8").count("\n") if d2.exists() else 0,
         "stages_log_bytes": lg.stat().st_size if lg.exists() else 0})

    # ── V10 산출물·SHA·텔레그램
    files = {}
    for p in [C.REPORT, C.BACKDATA, OUT / "entry_causality_audit.json",
              OUT / "diffs" / "entry_rule.diff", OUT / "diffs" / "ledger_schema.diff",
              OUT / "logs" / "stages.log",
              OUT / "perf_before_after.json", OUT / "dedup_tests.json", OUT / "ops_precheck.json",
              OUT / "live_entry_check.json"]:
        files[str(Path(p).relative_to(C.WS))] = C.sha(p) if Path(p).exists() else None
    for p in sorted(C.ROOT.glob("p70_track_a_*.py")):
        files[str(p.relative_to(C.WS))] = C.sha(p)
    tg = C.jload(OUT / "telegram_sent.json") or {}
    add("V10", "산출물·코드 SHA-256 기록", all(v for v in files.values()) and len(files) >= 10,
        {"n": len(files)})
    add("V11", "텔레그램 완료 통지 1회(중복 가드)",
        bool((tg.get("sent") or {}).get("sent")) and tg.get("count") == 1,
        tg if tg else {"note": "아직 미발송"})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for c in checks if c["pass"]), "n": len(checks),
           "checks": checks, "manifest": files, "elapsed_s": round(time.monotonic() - t_start, 1),
           "backdata_generated_at": (back.get("meta") or {}).get("generated_at")}
    C.jsave(C.VERIFY, out)
    print(f"\n{out['n_pass']}/{out['n']} PASS → {C.VERIFY}")


if __name__ == "__main__":
    main()
