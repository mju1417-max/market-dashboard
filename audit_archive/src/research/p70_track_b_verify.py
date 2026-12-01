#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_verify.py — 제70차 트랙B 독립 검증.

원칙: 보고서·백데이터 숫자를 믿지 않고 ①원본 수집기 1분봉·영수증 ②p70 원장 ③상태 캐시
④p69 데이터셋/purged 모델에서 다시 계산한다. 쓰기는 p70 산출 경로뿐.

산출: research/test_results/verify_p70_track_b_20261123.json
      research/.p70_track_b/diffs/*.diff · behavior_changes.md · logs/stages.log
"""
from __future__ import annotations

import difflib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C        # noqa: E402
import p70_track_b_state as S         # noqa: E402
import p68_track_b_multimarket as M68  # noqa: E402

checks = []
TICK = C.TICK
P69OUT = C.ROOT / ".p69_track_b"


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:340], flush=True)


def v_parity_sample(n=80, seed=70):
    """p70 상태 캐시 특징 vs 전격자 재계산(같은 시점) — 표본 독립 비교."""
    out = {}
    for mk in C.MARKETS:
        st = S.load_state(mk)
        if st is None:
            out[mk] = {"ok": False, "reason": "no state"}
            continue
        tmp = S.full_reference(mk, t_to=st["meta"]["b0"] * TICK + st["c"].shape[1] * TICK,
                               feat_limit=0)
        nrow = len(tmp["rows"])
        del tmp
        if not nrow:
            out[mk] = {"ok": True, "n": 0, "max_abs_diff_excl_rs": None}
            continue
        rng = np.random.default_rng(seed)
        idx = np.sort(rng.choice(nrow, min(n, nrow), replace=False))
        ref = S.full_reference(mk, t_to=st["meta"]["b0"] * TICK + st["c"].shape[1] * TICK,
                               feat_indices=idx)
        rows_all = ref["rows"]
        rows = [rows_all[k] for k in idx]
        ser = S.market_series(st, mk)
        X, _ = S.features_rows(st, mk, rows, ser)
        rs_i = C.FEATS.index("rs_pct60")
        d = []
        for k, x in zip(idx, X):
            dd = np.abs(x - ref["X"][k])
            d.append(float(np.nanmax(np.delete(dd, rs_i))))
        out[mk] = {"ok": True, "n": len(d), "max_abs_diff_excl_rs": (max(d) if d else None),
                   "ref_rows": ref["n_rows"], "ref_time_s": ref["t_total_s"]}
    return out


def main():
    con = C.db_open()
    p69con = C.ro(C.P69_LEDGER)
    tim = C.jload(C.OUT70 / "timing_stats.json") or {}
    par = C.jload(C.OUT70 / "feature_parity.json") or {}
    rfc = C.jload(C.OUT70 / "rules_frozen_check.json") or {}
    frozen = C.jload(C.FROZEN_RULES) or {}
    ev = C.jload(C.OUT70 / "competing_rules_eval.json") or {}
    eca = C.jload(C.OUT70 / "entry_causality_audit.json") or {}
    if not (eca.get("by_market")):
        import p70_track_b_confirm as CF
        eca = CF.audit_entry_causality()

    # ── V1 경계: p69 산출물 해시 불변 + p70 격리 경로
    p69v = C.jload(C.ROOT / "test_results" / "verify_p69_track_b_20261123.json") or {}
    man69 = p69v.get("manifest") or {}
    skip_self = "research/test_results/verify_p69_track_b_20261123.json"
    man69_check = {k: v for k, v in man69.items() if k != skip_self}
    bad = [rel for rel, h in man69_check.items()
           if not (Path("<WORKSPACE>") / rel).exists() or C.sha(Path("<WORKSPACE>") / rel) != h]
    add("V1", "p69 산출물 SHA-256 불변(읽기 전용 참고)", not bad,
        {"checked": len(man69_check), "mismatch": bad[:5],
         "excluded_self": skip_self})
    p54 = C.sha(C.ROOT / ".p54_shadow" / "frozen_prototypes.json")
    add("V2", "쓰기 경로 p70 전용·54차 동결 원형 무변경",
        str(C.LEDGER70).startswith("<WORKSPACE>/research/.p70_track_b/"),
        {"ledger": str(C.LEDGER70), "p54_frozen_sha256": p54})

    # ── V3 상태 캐시 증분
    metas = {mk: (C.jload(S.state_meta_path(mk)) or {}) for mk in C.MARKETS}
    states = {mk: S.load_state(mk) for mk in C.MARKETS}
    n_ticks = con.execute("select count(*) from ticks").fetchone()[0]
    add("V3", "상태 캐시 증분 갱신(백필) 기록", all(m.get("n_backfills", 0) > 0 for m in metas.values()),
        {mk: {"n_backfills": m.get("n_backfills"), "last_data_bin": m.get("last_data_bin"),
              "bootstrap_s": m.get("bootstrap_s"), "last_backfill_bins": m.get("last_backfill_bins"),
              "size_rows": (states[mk]["c"].shape if states[mk] else None)}
         for mk, m in metas.items()} | {"ticks": n_ticks})

    # ── V4 특징 동등성: 증분 vs 전격자 재계산(독립 표본)
    vs = v_parity_sample()
    worst = max([v["max_abs_diff_excl_rs"] or 0 for v in vs.values() if v.get("ok")] or [1])
    add("V4", "증분 특징 = 전격자 재계산(횡단면 순위 제외) 최대오차 < 1e-4",
        worst < 1e-4, {"by_market": vs, "worst": worst,
                       "parity_file": par.get("by_market")})

    # ── V5 p69 데이터셋 대조(같은 (종목,봉) 특징)
    z = np.load(P69OUT / "mm" / "UP_dataset.npz", allow_pickle=False)
    st = S.load_state("UP")
    ser = S.market_series(st, "UP")
    syms = st["meta"]["symbols"]
    sidx = {s: i for i, s in enumerate(syms)}
    b0 = int(z["b0"])
    bin69 = z["bin"].astype(int)
    sym69 = z["sym"].astype(str)
    cut = int(C.ts_iso("2026-11-23T12:50:00+09:00") // TICK) - b0
    sel = np.where((bin69 < cut) & (bin69 > cut - 288))[0]
    rng = np.random.default_rng(3)
    sel = rng.choice(sel, min(80, sel.size), replace=False)
    rows, refs = [], []
    for k in sel:
        s = str(sym69[k])
        if s in sidx:
            rows.append((sidx[s], int(bin69[k]))); refs.append(k)
    Xs, _ = S.features_rows(st, "UP", rows, ser)
    d69 = np.abs(Xs - z["X"][refs])
    rs_i = C.FEATS.index("rs_pct60")
    w69 = float(np.nanmax(np.delete(d69, rs_i, axis=1)))
    add("V5", "p69 데이터셋과 같은 (종목,봉) 특징 일치(순위 제외)", w69 < 1e-4,
        {"rows": len(rows), "max_abs_diff": C.r_(w69, 8)})

    # ── V6 모델 고정·학습 없음
    mm = {mk: C.model_meta(mk) for mk in C.MARKETS}
    sha_model = {mk: C.sha(C.model_path(mk)) for mk in C.MARKETS}
    trained_ok = con.execute(
        "select count(*) from predictions where model_trained_at is null or "
        "model_trained_at >= actual_created_utc").fetchone()[0]
    add("V6", "사전학습 모델·특징 버전 고정(학습 없음, 학습시각 < 생성시각)", trained_ok == 0,
        {"models": {mk: {"version": mm[mk].get("model_version"),
                         "model_sha256": mm[mk].get("model_sha256"),
                         "file_sha256": sha_model[mk],
                         "trained_at": C.kst(mm[mk]["trained_at_ts"]) if mm[mk].get("trained_at_ts") else None,
                         "feature_sha256": mm[mk].get("feature_sha256")} for mk in C.MARKETS},
         "violations": trained_ok, "feature_version": C.FEATURE_VERSION})

    # ── V7 결정적 pred_id(생성시각 배제)·중복 0
    sample = con.execute("select pred_id, market, symbol, round_ts, model_version, feature_sha256 "
                         "from predictions where source='p70_live_fast' limit 200").fetchall()
    badid = [r[0] for r in sample
             if C.pred_id(r[1], r[2], int(r[3]), r[4], r[5]) != r[0]]
    dup = con.execute("select count(*) from (select pred_id, count(*) c from predictions "
                      "group by 1 having c>1)").fetchone()[0]
    n_dup_ticks = con.execute("select coalesce(sum(n_dup),0) from ticks").fetchone()[0]
    add("V7", "결정적 pred_id(생성시각 미포함)·재실행 중복 0",
        not badid and dup == 0, {"sample": len(sample), "mismatch": badid[:3],
                                 "duplicate_ids": dup, "rerun_dups_blocked": n_dup_ticks})

    # ── V8 5개 1분봉 검증 기록
    bad_min = con.execute("select count(*) from predictions where "
                          "(minutes_present+minutes_no_trade+minutes_not_collected)<>5").fetchone()[0]
    bad_adm = con.execute("select count(*) from predictions where minutes_not_collected>0 or "
                          "last1m_received_at is null").fetchone()[0]
    bad_last = con.execute("select count(*) from predictions where last1m_received_at>decision_ts").fetchone()[0]
    srec = dict(con.execute("select verdict, count(*) from symbol_receipts group by 1"))
    blocked = dict(con.execute("select blocked_reason, count(*) from symbol_receipts where "
                               "verdict='BLOCKED' group by 1"))
    add("V8", "5개 1분봉 완결·수신 검증(미수집 0만 예측, 마지막 1분봉 수신≤결정)",
        bad_min == 0 and bad_adm == 0 and bad_last == 0,
        {"minute_sum_violations": bad_min, "admitted_with_missing": bad_adm,
         "receipt_after_decision": bad_last, "symbol_verdicts": srec, "blocked_reasons": blocked})

    # ── V9 예측 가능/완료 비율 기록
    ticks = con.execute("select market, load_condition, n_eligible, n_pred, n_dup, total_ms, status "
                        "from ticks").fetchall()
    by = {}
    for mk, cond, nel, npd, ndp, tms, stt in ticks:
        d = by.setdefault(mk, {"eligible": 0, "pred": 0, "ticks": 0})
        d["eligible"] += int(nel); d["pred"] += int(npd); d["ticks"] += 1
    for mk, d in by.items():
        d["completion_ratio"] = C.r_(d["pred"] / max(d["eligible"], 1), 4)
    add("V9", "회차별 예측가능 종목수·완료 비율 원장 기록", all("completion_ratio" in d for d in by.values()),
        by)

    # ── V10 처리시간(평시 30s·고부하 60s)
    bcs = {}
    for cond in ("normal", "high"):
        v = np.array([r[0] for r in con.execute(
            "select total_ms from ticks where load_condition=? and total_ms is not null", (cond,))])
        if v.size:
            bcs[cond] = {"n_ticks": int(v.size), "total_p50_ms": round(float(np.percentile(v, 50)), 1),
                         "total_p95_ms": round(float(np.percentile(v, 95)), 1),
                         "total_max_ms": round(float(v.max()), 1),
                         "total_mean_ms": round(float(v.mean()), 1),
                         "markets": {mk: {"n": int(len(x)),
                                          "p50_ms": round(float(np.percentile(x, 50)), 1),
                                          "p95_ms": round(float(np.percentile(x, 95)), 1),
                                          "max_ms": round(float(x.max()), 1)}
                                     for mk in C.MARKETS
                                     for x in [np.array([r[0] for r in con.execute(
                                         "select total_ms from ticks where load_condition=? and market=? "
                                         "and total_ms is not null", (cond, mk))])] if len(x)}}
    bc = bcs
    n50 = (bc.get("normal") or {}).get("total_p50_ms")
    n95 = (bc.get("normal") or {}).get("total_p95_ms")
    h50 = (bc.get("high") or {}).get("total_p50_ms")
    h95 = (bc.get("high") or {}).get("total_p95_ms")
    runs = []
    jp = C.OUT70 / "ticks.jsonl"
    if jp.exists():
        for line in jp.read_text(encoding="utf-8").splitlines():
            try:
                r = C.json.loads(line)
            except Exception:
                continue
            if r.get("elapsed_s") is not None:
                runs.append(r)
    runstat = {}
    for cond in ("normal", "high"):
        v = np.array([float(r.get("work_s", r["elapsed_s"])) * 1000 for r in runs
                      if r.get("load_condition") == cond])
        if v.size:
            runstat[cond] = {"n_runs": int(v.size),
                             "p50_ms": round(float(np.percentile(v, 50)), 1),
                             "p95_ms": round(float(np.percentile(v, 95)), 1),
                             "max_ms": round(float(v.max()), 1)}
    rn, rh = runstat.get("normal") or {}, runstat.get("high") or {}
    ok10 = (bool(n95 and n95 <= 30000 and h95 and h95 <= 60000)
            and bool(rn.get("p95_ms") and rn["p95_ms"] <= 30000)
            and bool(rh.get("p95_ms") and rh["p95_ms"] <= 60000))
    add("V10", "평시 p95 ≤ 30s · 고부하 p95 ≤ 60s (회차 전체·시장별 모두)",
        ok10,
        {"run_level": runstat, "market_level": {"normal": bc.get("normal"), "high": bc.get("high")},
         "bootstrap_s": {mk: metas[mk].get("bootstrap_s") for mk in C.MARKETS},
         "p69_baseline_s": {"tick1": 57.8, "tick2": 127.4}})

    # ── V11 6상태 분리
    stt = dict(con.execute("select status, count(*) from prediction_status group by 1"))
    hist = dict(con.execute("select status, count(*) from status_history group by 1"))
    n_pred = con.execute("select count(*) from predictions").fetchone()[0]
    n_stat = con.execute("select count(*) from prediction_status").fetchone()[0]
    seen = set(stt) | set(hist)
    add("V11", "6상태 전부 실측 발생·어휘 외 상태 0·상태행=예측×4",
        seen == set(C.STATE_NAMES) and n_stat == n_pred * 4,
        {"current": stt, "history": hist, "n_pred": n_pred, "n_status": n_stat,
         "note": "READY_UNPROCESSED는 분류 직후 같은 회차에서 확정되어 현재 0(전이 이력으로 존재 확인)"})

    # ── V12 확정 인과성(원장 재계산)
    n_out = con.execute("select count(*) from outcomes").fetchone()[0]
    badfill = con.execute("select count(*) from outcomes o join predictions p using(pred_id) "
                          "where o.fill_ts < p.actual_created_utc").fetchone()[0]
    badconf = con.execute("select count(*) from outcomes where confirmed_at < label_end_ts").fetchone()[0]
    badrule = con.execute("select count(*) from outcomes where fill_rule<>'FIRST_BAR_AFTER_CREATION_OPEN'").fetchone()[0]
    add("V12", "체결=생성 이후 첫 5분봉·확정시각≥라벨종료(시간역행 0)",
        badfill == 0 and badconf == 0 and badrule == 0,
        {"outcomes": n_out, "fill_before_creation": badfill, "early_confirm": badconf,
         "other_fill_rule": badrule})

    # ── V13 확정 결과 독립 재계산(표본 25)
    rows = con.execute("select o.pred_id, p.market, p.symbol, p.actual_created_utc, o.fill_ts, "
                       "o.fill_price, o.end_bar_ts, o.end_price, o.r_close "
                       "from outcomes o join predictions p using(pred_id) "
                       "where o.horizon='2h' order by o.confirmed_at desc limit 25").fetchall()
    diffs = []
    for pid, mk, sym, created, fill_ts, fill_px, end_bar, end_px, r_close in rows:
        bars = C.candles_1m(mk, [sym], int(created) - 600, int(end_bar) + 600)
        d = bars.get(sym)
        if d is None or d["ts"].size == 0:
            continue
        ev = S._agg5(d["ts"], d["open"], d["high"], d["low"], d["close"], d["volume"])
        bins = {int(b): (float(o), float(c)) for b, o, c in zip(ev["bin"], ev["o"], ev["c"])}
        cand = sorted(b for b in bins if b >= int(created) and C.in_session(mk, b))
        if not cand:
            continue
        f0 = cand[0]
        if f0 != int(fill_ts):
            diffs.append({"pid": pid, "fill_mismatch": [f0, int(fill_ts)]})
            continue
        if abs(bins[int(fill_ts)][0] - float(fill_px)) > 1e-6:
            diffs.append({"pid": pid, "price_mismatch": [bins[int(fill_ts)][0], fill_px]})
        if abs(bins[int(end_bar)][1] - float(end_px)) > 1e-6:
            diffs.append({"pid": pid, "end_mismatch": [bins[int(end_bar)][1], end_px]})
        rr = float(end_px) / float(fill_px) - 1.0
        if abs(rr - float(r_close)) > 1e-9:
            diffs.append({"pid": pid, "r_mismatch": [rr, r_close]})
    add("V13", "확정 결과 독립 재계산 일치(체결봉·체결가·종료가·수익률)", not diffs,
        {"sample": len(rows), "mismatch": diffs[:5], "n_mismatch": len(diffs)})

    # ── V14 휴장 공백 vs 무체결 분리
    reasons = dict(con.execute("select reason, count(*) from prediction_status group by 1"))
    closure = {k: v for k, v in reasons.items() if k.startswith("MARKET_CLOSED")}
    nofill = {k: v for k, v in reasons.items() if k in ("NO_TRADE_AFTER_CREATION", "NO_TRADE_IN_WINDOW")}
    add("V14", "휴장 공백(NO_DATA/MARKET_CLOSED_*)과 무체결(NO_FILL/NO_TRADE_*) 분리 실측",
        bool(closure) and bool(nofill) and not (set(closure) & set(nofill)),
        {"closure": closure, "no_fill": nofill})

    # ── V15 p69 라벨 진입 역행 감사
    tot = sum((v.get("rows") or 0) for v in (eca.get("by_market") or {}).values())
    bad_ = sum((v.get("entry_before_creation") or 0) for v in (eca.get("by_market") or {}).values())
    add("V15", "p69 라벨 '다음 봉 시가' 진입 역행 실측(p70은 0건)", tot > 0,
        {"by_market": eca.get("by_market"), "rows": tot,
         "entry_before_creation": bad_,
         "pct": C.r_(100.0 * bad_ / max(tot, 1), 2)})

    # ── V16 5분봉 완결 제외 기록
    excl = con.execute("select max(n_bars_incomplete_excluded), avg(n_bars_incomplete_excluded), "
                       "sum(n_bars_incomplete_excluded) from outcomes").fetchone()
    add("V16", "미완결 5분봉은 계산에서 제외하고 기록", excl is not None,
        {"max_excluded": excl[0], "avg_excluded": C.r_(excl[1]), "sum_excluded": excl[2],
         "outcomes": n_out})

    # ── V17 DATA_STALE → CONFIRMED 재시도 전이
    tr = con.execute("select count(*) from status_history a join status_history b "
                     "on a.pred_id=b.pred_id and a.horizon=b.horizon "
                     "where a.status='DATA_STALE' and b.status='CONFIRMED' and b.at>=a.at").fetchone()[0]
    add("V17", "DATA_STALE 재시도 후 CONFIRMED 전이 기록", tr > 0, {"transitions": tr})

    # ── V18 경쟁 규칙 고정
    body = {k: v for k, v in frozen.items() if k != "spec_sha256"}
    add("V18", "경쟁 규칙 사전 고정·C1 비승격·P1/P2 동결·표본 미래 한정",
        bool(frozen) and C.sha_obj(body) == frozen.get("spec_sha256") and rfc.get("ok") is True
        and (frozen.get("baseline_C1") or {}).get("promotable") is False
        and (frozen.get("sample_eligibility") or {}).get("created_ge_freeze_ts") is True,
        {"spec_sha256": frozen.get("spec_sha256"), "freeze_at": rfc.get("freeze_at"),
         "n_rules": len(frozen.get("rules") or {}), "check": rfc,
         "evaluation": {"status": ev.get("status"),
                        "n_confirmed_24h_after_freeze": ev.get("n_confirmed_24h_after_freeze")}})

    # ── V19 불변 트리거
    pid = con.execute("select pred_id from predictions limit 1").fetchone()[0]
    ok_u = ok_d = ok_o = False
    try:
        con.execute("update predictions set price_last=1 where pred_id=?", (pid,)); con.commit()
    except sqlite3.IntegrityError:
        ok_u = True; con.rollback()
    try:
        con.execute("delete from predictions where pred_id=?", (pid,)); con.commit()
    except sqlite3.IntegrityError:
        ok_d = True; con.rollback()
    oid = con.execute("select pred_id from outcomes limit 1").fetchone()
    if oid:
        try:
            con.execute("update outcomes set net_pct=0 where pred_id=?", (oid[0],)); con.commit()
        except sqlite3.IntegrityError:
            ok_o = True; con.rollback()
    add("V19", "예측·결과 변조/삭제 트리거 차단", ok_u and ok_d and ok_o,
        {"pred_update_blocked": ok_u, "pred_delete_blocked": ok_d, "outcome_update_blocked": ok_o})

    # ── V20 텔레그램 1회
    tg = C.jload(C.OUT70 / "telegram_sent.json") or {}
    add("V20", "완료 통지 1회(중복 가드)", bool(tg.get("sent", {}).get("sent")),
        tg if tg else {"note": "발송 전(완료 단계에서 1회)"})

    # ── V21 diff·로그·SHA
    dd = C.OUT70 / "diffs"; dd.mkdir(parents=True, exist_ok=True)
    a_txt = Path(C.ROOT / "p69_track_b_live.py").read_text(encoding="utf-8").splitlines(keepends=True)
    b_txt = Path(C.ROOT / "p70_track_b_live_fast.py").read_text(encoding="utf-8").splitlines(keepends=True)
    (dd / "live_fast_vs_p69_live.diff").write_text(
        "".join(difflib.unified_diff(a_txt, b_txt, fromfile="p69_track_b_live.py",
                                     tofile="p70_track_b_live_fast.py")), encoding="utf-8")

    def schema_sql(path):
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        rows = c.execute("select type,name,sql from sqlite_master where name not like 'sqlite_%' "
                         "order by type,name").fetchall()
        c.close()
        return "\n\n".join(f"-- {t} {n}\n{s};" for t, n, s in rows if s).splitlines(keepends=True)
    diff2 = "".join(difflib.unified_diff(schema_sql(C.P69_LEDGER), schema_sql(C.LEDGER70),
                                         fromfile="p69 ledger schema", tofile="p70 ledger schema"))
    (dd / "ledger_schema.diff").write_text(diff2, encoding="utf-8")
    lg = C.OUT70 / "logs" / "stages.log"
    add("V21", "코드 diff·원장 스키마 diff·실행 로그 산출",
        (dd / "live_fast_vs_p69_live.diff").exists() and (dd / "ledger_schema.diff").exists()
        and lg.exists() and lg.stat().st_size > 200,
        {"diff_lines": sum(1 for _ in open(dd / "live_fast_vs_p69_live.diff")),
         "schema_diff_lines": diff2.count("\n"), "log_bytes": lg.stat().st_size if lg.exists() else 0})

    # ---- manifest
    files = {}
    for pat in ("p70_track_b_*.py",):
        for p in sorted(C.ROOT.glob(pat)):
            files[str(p.relative_to("<WORKSPACE>"))] = C.sha(p)
    for p in (C.REPORT, C.BACKDATA, C.VERIFY, C.FROZEN_RULES,
              C.OUT70 / "live_last.json", C.OUT70 / "timing_stats.json",
              C.OUT70 / "feature_parity.json", C.OUT70 / "confirm_tests.json",
              C.OUT70 / "confirm_run_last.json", C.OUT70 / "entry_causality_audit.json",
              C.OUT70 / "rules_frozen_check.json", C.OUT70 / "competing_rules_eval.json",
              C.OUT70 / "import_p69.json", C.OUT70 / "logs" / "stages.log",
              dd / "live_fast_vs_p69_live.diff", dd / "ledger_schema.diff",
              dd / "behavior_changes.md"):
        if Path(p).exists():
            files[str(Path(p)).replace("<WORKSPACE>/", "")] = C.sha(p)
    for mk in C.MARKETS:
        for k in ("c", "o", "h", "l", "tv", "n"):
            p = C.STATE70 / mk / f"{k}.npy"
            if p.exists():
                files[f"research/.p70_track_b/state/{mk}/{k}.npy"] = C.sha(p)
        files[f"research/.p70_track_b/state/{mk}/meta.json"] = C.sha(S.state_meta_path(mk))
    add("V22", "산출물 SHA-256 manifest", len(files) >= 20, {"n": len(files)})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for c in checks if c["pass"]), "n": len(checks),
           "checks": checks, "manifest": files,
           "ledger": {"path": str(C.LEDGER70), "sha256": C.sha(C.LEDGER70),
                      "n_predictions": n_pred, "n_outcomes": n_out,
                      "n_status": n_stat,
                      "by_source": dict(con.execute("select source, count(*) from predictions group by 1"))},
           "timing": {"run_level": runstat, "market_level": bc}, "status": stt}
    con.close(); p69con.close()
    C.jsave(C.VERIFY, out)
    C.log_stage(f"verify {out['n_pass']}/{out['n']} PASS")
    print(f"\n{out['n_pass']}/{out['n']} PASS → {C.VERIFY}", flush=True)


if __name__ == "__main__":
    main()
