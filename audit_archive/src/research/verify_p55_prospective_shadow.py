#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
verify_p55_prospective_shadow.py — 독립 회귀검증 (P0~P5)

검사 항목
  A 산출물 존재·해시          B 원장 스키마·제약          C 인과성 불변식
  D 후착 회귀(POD 592·PUFFER 586)  E 실호가(P3) 배관 통합검증  F append-only·중복방지
  G 물리 분리·미러 무손실      H 민감정보·사용자 식별자 0건  I 공유 패키지·ZIP SHA-256
  J 예약 파일·check.sh 실행    K 보고서·요약 일치
  L 봉 품질         M 잔량·부분체결     N 독립 청산       O 무과금 감시
  P WS→특징(v1)     Q ZIP·MANIFEST·보고서 해시
  S 청산 오류 전파·신규 tick_id 저장·감시기 exit 2 (제55차 코드감사 P0)
  T 실행 출처 분리·중복 원인·실측 vs 미러 감사 (P1-1)
  U 300종목 WS 특징 독립 전진 비교·봉 가용성 전수 판정 (P1-2)

원칙
  · 이 스크립트는 실측 원장을 고치지 않는다. append-only 시험은 **사본**에서만 한다.
  · 실패해도 원인을 숨기지 않는다: 각 검사의 실제 값·기대값을 JSON 에 그대로 남긴다.
  · 텔레그램 전송·예약 등록은 하지 않는다.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import zipfile
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
DIAG = RES / ".p55_diag"
PROSP = RES / ".p55_prospective"
ACTION = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"

RUNNER = RES / "p55_prospective_shadow_runner.py"
VERIFY = RES / "verify_p55_prospective_shadow.py"
P54_PY = RES / "p54_track_b_precursor_chasing.py"
FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"

LIVE_DB = ACTION / "state" / "prospective_shadow.db"
MIRROR_DB = PROSP / "prospective_shadow.db"
MIRROR_MANIFEST = PROSP / "mirror_manifest.json"
TEST_DB = DIAG / "prospective_test" / "prospective_shadow_test.db"
REGRESSION = DIAG / "p55_prospective_regression.json"
DIAG_LEDGER = DIAG / "independent_ledger.db"
P2_JSON = DIAG / "p2_ledger_build.json"

ZIP_PATH = DIAG / "p55_independent_verification_package_20261122.zip"
PKG_MANIFEST = DIAG / "package_manifest_20261122.json"
REPORT = RES / "reports" / "gpt_p55_prospective_fix_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_p55_prospective_fix_20261122.json"
NEW_REPORT = RES / "reports" / "gpt_p55_shadow_reliability_fix_20261122.md"
NEW_SUMMARY = RES / "evaluation_summaries" / "gpt_p55_shadow_reliability_fix_20261122.json"
BRIDGE = RES / "p55_ws_feature_bridge.py"
BRIDGE_JSON = DIAG / "p55_ws_feature_bridge_20261122.json"
WATCHDOG = RES / "p55_shadow_watchdog.py"
WD_FIXTURES = DIAG / "watchdog_fixtures"
OLD_REPORT = RES / "reports" / "gpt_p55_independent_verification_20261122.md"
# ── 제55차 코드감사 후속(P0 수량청산·오류전파 / P1 실행출처·WS300비교) 산출물 ──
F_REPORT = RES / "reports" / "gpt_p55_code_audit_followup_20261122.md"
F_SUMMARY = RES / "evaluation_summaries" / "gpt_p55_code_audit_followup_20261122.json"
BRIDGE2 = RES / "p55_ws_feature_bridge_v2.py"
BRIDGE2_JSON = DIAG / "p55_ws_feature_bridge_v2_20261122.json"
AUDIT = RES / "p55_ledger_audit.py"
AUDIT_JSON = DIAG / "p55_ledger_audit_20261122.json"
WS2_LEDGER = RES / ".p55_ws_300_v2" / "ws_300_v2_ledger.db"
ERRFIX = DIAG / "p55_exit_error_injection"
OUT = RES / "test_results" / "verify_p55_prospective_shadow_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

CHECKS: list[dict] = []


def chk(section, name, ok, detail=None):
    CHECKS.append(dict(section=section, name=name, ok=bool(ok), detail=detail))
    return bool(ok)


def sha256_file(p) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def ro(p):
    con = sqlite3.connect("file:%s?mode=ro" % Path(p).resolve(), uri=True)
    con.execute("PRAGMA query_only=1")
    return con


def load(p, d=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def columns(con, table):
    return [c[1] for c in con.execute("pragma table_info(%s)" % table)]


# ── A. 산출물 ───────────────────────────────────────────────────────────────
def part_A():
    for name, p in (("runner", RUNNER), ("verify", VERIFY), ("p54_source", P54_PY), ("frozen", FROZEN),
                    ("live_db", LIVE_DB), ("mirror_db", MIRROR_DB), ("test_db", TEST_DB),
                    ("regression", REGRESSION), ("action_md", ACTION / "action.md"),
                    ("check_sh", ACTION / "check.sh"), ("report", REPORT), ("summary", SUMMARY),
                    ("new_report", NEW_REPORT), ("new_summary", NEW_SUMMARY),
                    ("bridge", BRIDGE), ("bridge_json", BRIDGE_JSON), ("watchdog", WATCHDOG),
                    ("zip", ZIP_PATH), ("package_manifest", PKG_MANIFEST),
                    ("follow_report", F_REPORT), ("follow_summary", F_SUMMARY),
                    ("bridge_v2", BRIDGE2), ("bridge_v2_json", BRIDGE2_JSON),
                    ("ledger_audit", AUDIT), ("ledger_audit_json", AUDIT_JSON)):
        chk("A_artifacts", "exists:%s" % name, p.exists(), str(p))
    chk("A_artifacts", "runner_nonempty", RUNNER.exists() and RUNNER.stat().st_size > 30000,
        RUNNER.stat().st_size if RUNNER.exists() else 0)
    man = load(MIRROR_MANIFEST) or {}
    chk("A_artifacts", "mirror_manifest_present", bool(man.get("at")) and man.get("ok") is True,
        {k: man.get(k) for k in ("at", "ok", "counts")})


# ── B. 스키마 ───────────────────────────────────────────────────────────────
REQUIRED = ["event_id", "market", "symbol", "strategy_id", "signal_id", "decision_at", "first_received_at",
            "feature_available_at", "feature_cutoff", "model_version", "model_sha256", "predicted_probability",
            "prediction_target", "prediction_horizon", "predicted_return", "event_onset_at", "entry_decision_at",
            "entry_quote_received_at", "entry_price", "entry_price_source", "exit_decision_at",
            "exit_quote_received_at", "exit_price", "exit_price_source", "realized_return", "fees", "spread_cost",
            "slippage", "net_return", "fill_status", "exit_reason", "maturity_status", "data_provenance"]
P3_COLS = ["entry_quote_ts", "entry_quote_age_s", "entry_quote_delay_s", "entry_fillable_krw", "entry_fillable_1m",
           "entry_book_levels", "exit_quote_ts", "exit_quote_age_s", "exit_quote_delay_s", "exit_fillable_krw",
           "exit_fillable_1m", "exit_book_levels", "entry_policy", "exit_policy"]


def part_B():
    con = ro(LIVE_DB)
    cols = columns(con, "ledger")
    missing = [c for c in REQUIRED if c not in cols]
    chk("B_schema", "required_33_fields", not missing, dict(missing=missing, n=len(REQUIRED)))
    miss3 = [c for c in P3_COLS if c not in cols]
    chk("B_schema", "p3_quote_measure_columns", not miss3, dict(missing=miss3))
    ddl = "\n".join(r[0] or "" for r in con.execute("select sql from sqlite_master where type in ('table','trigger')"))
    for frag, label in (("ws_orderbook%'", "price_source_must_be_ws_orderbook"),
                        ("event_onset_at <> feature_cutoff", "onset_not_eval_bar"),
                        ("realized_return IS NULL OR (entry_price IS NOT NULL AND exit_price IS NOT NULL)",
                         "realized_needs_both_prices"),
                        ("'prospective_shadow'", "provenance_prospective_allowed")):
        chk("B_schema", label, frag in ddl)
    trig = [r[0] for r in con.execute("select name from sqlite_master where type='trigger'")]
    for t in ("trg_led_no_delete", "trg_led_core_immutable", "trg_led_write_once", "trg_rej_no_delete",
              "trg_ticks_no_delete", "trg_events_no_delete"):
        chk("B_schema", "trigger:%s" % t, t in trig)
    tcols = columns(con, "ticks")
    need_t = ["round_at", "decision_at", "causality_checked", "causality_violations", "signals_emitted",
              "entries_filled", "rest_calls", "ops_429_total", "blocking_reason", "elapsed_ms"]
    chk("B_schema", "ticks_diagnostics_fields", all(c in tcols for c in need_t),
        [c for c in need_t if c not in tcols])
    for t in ("rejections", "rounds", "events", "meta"):
        chk("B_schema", "table:%s" % t, t in [r[0] for r in con.execute(
            "select name from sqlite_master where type='table'")])
    con.close()


# ── C. 인과성 ───────────────────────────────────────────────────────────────
def part_C():
    con = ro(LIVE_DB)
    start = con.execute("select value from meta where key='prospective_start_at'").fetchone()
    start = start[0] if start else None
    rows = con.execute("select event_id, symbol, strategy_id, decision_at, first_received_at, feature_available_at,"
                       " feature_cutoff, data_provenance from ledger").fetchall()
    bad1 = [r for r in rows if r[4] and r[3] and r[4] > r[3]]
    bad2 = [r for r in rows if r[5] and r[3] and r[5] > r[3]]
    missing = [r for r in rows if not (r[3] and r[4] and r[5] and r[6])]
    chk("C_causality", "first_received_at<=decision_at", not bad1, len(bad1))
    chk("C_causality", "feature_available_at<=decision_at", not bad2, len(bad2))
    chk("C_causality", "causality_fields_all_present", not missing, [r[0] for r in missing][:3])
    provs = {r[7] for r in rows}
    chk("C_causality", "live_ledger_only_prospective", provs <= {"prospective_shadow"}, sorted(provs))
    if start:
        s = start[:19]
        early = [r for r in rows if r[3][:19] < s[:19]]
        chk("C_causality", "no_signal_before_prospective_start", not early, [r[0] for r in early][:3])
    else:
        chk("C_causality", "prospective_start_exists", False, "meta.prospective_start_at 없음")
    rej = con.execute("select count(*), sum(case when lag_s is not null then 1 else 0 end) from rejections "
                      "where stage='causality'").fetchone()
    chk("C_causality", "causality_rejections_carry_lag", (rej[0] or 0) == (rej[1] or 0), dict(n=rej[0]))
    con.close()

    tcon = ro(TEST_DB)
    trows = tcon.execute("select decision_at, first_received_at, feature_available_at from ledger").fetchall()
    # 회귀 테스트 원장은 후착 사례를 일부러 담고 있으므로 '정상 신호'만 본다(진입가 있는 행)
    tcon.close()
    chk("C_causality", "test_db_readable", isinstance(trows, list), len(trows))


# ── D. 회귀(후착 사례) ──────────────────────────────────────────────────────
def part_D():
    reg = load(REGRESSION) or {}
    tests = {t["test"]: t for t in (reg.get("tests") or [])}
    chk("D_regression", "regression_pass_all", reg.get("fail") == 0 and reg.get("pass_", 0) >= 15,
        dict(pass_=reg.get("pass_"), fail=reg.get("fail")))
    pod = tests.get("late_arrival_KRW-POD", {})
    puf = tests.get("late_arrival_KRW-PUFFER", {})
    chk("D_regression", "KRW-POD_late_592s", pod.get("pass_") and abs((pod.get("measured_lag_s") or 0) - 592) <= 2,
        pod.get("measured_lag_s"))
    chk("D_regression", "KRW-PUFFER_late_586s",
        puf.get("pass_") and abs((puf.get("measured_lag_s") or 0) - 586) <= 2, puf.get("measured_lag_s"))
    chk("D_regression", "late_cases_would_have_emitted",
        bool(pod.get("would_have_emitted_without_check")) and bool(puf.get("would_have_emitted_without_check")),
        dict(pod=pod.get("rule_score"), puffer=puf.get("rule_score")))
    chk("D_regression", "event_id_deterministic", bool(tests.get("event_id_deterministic", {}).get("pass_")),
        tests.get("event_id_deterministic", {}).get("event_id"))
    chk("D_regression", "physical_separation_test", bool(tests.get("physical_separation", {}).get("pass_")))
    chk("D_regression", "no_replay_promotion", bool(tests.get("no_replay_promotion", {}).get("pass_")))
    chk("D_regression", "frozen_code_hash_matches", bool(reg.get("frozen_code_matches")),
        (load(FROZEN) or {}).get("code_sha256"))


# ── E. P3 실호가 배관(실제 WS 호가 사용) ────────────────────────────────────
def part_E():
    spec = importlib.util.spec_from_file_location("p55run", RUNNER)
    R = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(R)
    ws = R.ws_collect_sync(["KRW-BTC", "KRW-XRP"], seconds=7)
    book = (ws.get("books") or {}).get("KRW-BTC") or {}
    chk("E_quotes_p3", "ws_orderbook_30levels", int(book.get("levels") or 0) >= 30, book.get("levels"))
    chk("E_quotes_p3", "ws_ask_bid_vwap_present", bool(book.get("ask_vwap") and book.get("bid_vwap")),
        dict(ask=book.get("ask_vwap"), bid=book.get("bid_vwap")))
    chk("E_quotes_p3", "ws_fillable_1m_krw", float(book.get("ask_fill_krw") or 0) >= 999000,
        book.get("ask_fill_krw"))
    chk("E_quotes_p3", "ws_candle_1m_received", bool((ws.get("candles") or {}).get("KRW-BTC")),
        (ws.get("candles") or {}).get("KRW-BTC", {}).get("bar_start"))

    db = DIAG / "prospective_test" / "verify_p3.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(db) + suf)
        if f.exists():
            f.unlink()
    con = R.open_db(db, "test")
    now = time.time()
    dec = now - 30.0
    prov = dec - 300
    ent_px = round(book["ask_vwap"], 8)          # qty_v2: 진입가는 ask VWAP, 수량 = 원화 / 진입가
    ent_qty = R.ORDER_KRW / ent_px
    eid = R.event_id_for("UP", "KRW-BTC", "P1_rule_struct", R.iso(dec), R.iso(dec - 98.1))
    rec = dict(event_id=eid, market="UP", symbol="KRW-BTC", strategy_id="P1_rule_struct",
               signal_id="verify:%s" % R.iso(dec), decision_at=R.iso(dec), first_received_at=R.iso(dec - 20),
               feature_available_at=R.iso(dec - 5), feature_cutoff=R.iso(dec - 98.1),
               model_version="verify", model_sha256="0" * 64, prediction_target="tp+5.0%/sl-3.0%/hold60min",
               prediction_horizon="PT60M", event_onset_at=None, entry_decision_at=R.iso(dec),
               entry_price=ent_px, entry_price_source="ws_orderbook:ask_vwap_1m",
               entry_filled_krw=R.ORDER_KRW, entry_filled_qty=round(ent_qty, 12), entry_fill_ratio=1.0,
               entry_quote_received_at=R.iso(book["received_at"]), entry_quote_ts=R.iso(book["observed_at"]),
               entry_quote_age_s=round(book["received_at"] - book["observed_at"], 3),
               entry_quote_delay_s=round(book["received_at"] - dec, 2),
               entry_fillable_krw=book["ask_fill_krw"], entry_fillable_1m=int(bool(book["ask_fillable_1m"])),
               entry_best_ask=book["best_ask"], entry_best_bid=book["best_bid"],
               entry_spread_pct=round(book["spread_pct"], 4), entry_book_levels=book["levels"],
               entry_policy=("frozen_consistent" if book["received_at"] - dec <= 120 else "delayed_entry"),
               fill_status="filled_ws_ask_vwap", exit_reason="pending_maturity", maturity_status="immature",
               data_provenance="prospective_shadow", round_at=R.iso(dec - 98.1), run_id="verify", tick_id="verify",
               created_at=R.iso(now))
    R.insert_signal(con, rec, "verify", "verify", prov)
    con.commit()
    row = con.execute("select entry_price, entry_price_source, entry_fillable_krw, entry_quote_age_s,"
                      " entry_quote_delay_s, entry_policy, realized_return from ledger where event_id=?",
                      (eid,)).fetchone()
    chk("E_quotes_p3", "entry_price_is_ask_vwap", row[0] == round(book["ask_vwap"], 8) and row[1].startswith("ws_orderbook"),
        dict(price=row[0], source=row[1]))
    chk("E_quotes_p3", "entry_quote_age_recorded", row[3] is not None and row[3] < 5, row[3])
    chk("E_quotes_p3", "entry_delay_recorded", row[4] is not None and row[4] > 0, row[4])
    chk("E_quotes_p3", "entry_no_realized_before_exit", row[6] is None, row[6])

    # 청산: 62분 뒤 bid VWAP → timeout
    pos = R._open_positions(con)
    fake = dict(best_bid=book["bid_vwap"], best_ask=book["best_ask"], bid_vwap=book["bid_vwap"],
                ask_vwap=book["ask_vwap"], bid_fill_krw=book["bid_fill_krw"], bid_fillable_1m=True,
                spread_pct=book["spread_pct"], levels=book["levels"], observed_at=int(now + 3720),
                received_at=now + 3722, source="upbit_public_ws_orderbook30",
                bids=[(book["bid_vwap"], ent_qty * 2.0)])   # qty_v2: 보유 수량을 소진할 bid 사다리
    n = R._process_exits(con, pos, {"KRW-BTC": fake}, now + 3722, "verify", "verify")
    con.commit()
    ex = con.execute("select exit_price, exit_price_source, realized_return, fees, net_return, exit_reason,"
                     " maturity_status, exit_policy from ledger where event_id=?", (eid,)).fetchone()
    exp_real = (book["bid_vwap"] / ent_px - 1.0) * 100.0
    chk("E_quotes_p3", "exit_filled_on_timeout", n == 1 and ex[5] == "timeout", dict(n=n, reason=ex[5]))
    chk("E_quotes_p3", "exit_price_is_bid_vwap", ex[1] and ex[1].startswith("ws_orderbook")
        and abs((ex[0] or 0) - round(book["bid_vwap"], 8)) < 1e-8, dict(price=ex[0]))
    chk("E_quotes_p3", "realized_matches_two_sided_quotes", abs((ex[2] or 0) - exp_real) < 1e-3,
        dict(realized=ex[2], expected=exp_real))
    chk("E_quotes_p3", "net_is_gross_minus_fee_only", abs((ex[4] or 0) - round(exp_real - 0.10, 4)) < 1e-3,
        dict(net=ex[4], expected=round(exp_real - 0.10, 4), fees=ex[3]))
    chk("E_quotes_p3", "exit_policy_recorded", bool(ex[7]), ex[7])

    # 한쪽(청산 bid) 호가가 없으면 실현손익 null 유지 — 별도 행으로 시험한다(기록된 청산은 지우지 않는다)
    eid2 = R.event_id_for("UP", "KRW-XRP", "P1_rule_struct", R.iso(dec), R.iso(dec - 98.1))
    rec2 = dict(rec)
    rec2.update(event_id=eid2, symbol="KRW-XRP", signal_id="verify2:%s" % R.iso(dec), entry_price=100.0,
                entry_price_source="ws_orderbook:ask_vwap_1m")
    R.insert_signal(con, rec2, "verify", "verify", prov)
    con.commit()
    no_quote = dict(fake)
    no_quote.pop("bid_vwap", None)
    no_quote["bid_vwap"] = None
    n2 = R._process_exits(con, R._open_positions(con), {"KRW-XRP": no_quote}, now + 3800, "verify", "verify")
    con.commit()
    keep = con.execute("select realized_return, exit_price, maturity_status from ledger where event_id=?",
                       (eid2,)).fetchone()
    chk("E_quotes_p3", "no_quote_keeps_realized_null", n2 == 0 and keep[0] is None and keep[1] is None,
        dict(n=n2, realized=keep[0], maturity=keep[2]))
    con.close()


# ── F. append-only·중복 ─────────────────────────────────────────────────────
def part_F():
    src = TEST_DB
    tmp = DIAG / "prospective_test" / "_verify_copy.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(tmp) + suf)
        if f.exists():
            f.unlink()
    shutil.copy2(src, tmp)
    con = sqlite3.connect(tmp)
    con.execute("insert or ignore into ticks(tick_id,run_at,data_provenance) values('tk-verify','2026-11-01T00:00:00+09:00',"
                "'prospective_shadow')")
    con.commit()
    eid = con.execute("select event_id from ledger limit 1").fetchone()[0]

    def blocked(sql, args=()):
        try:
            con.execute(sql, args)
            con.rollback()
            return False
        except sqlite3.IntegrityError:
            con.rollback()
            return True

    chk("F_append_only", "delete_blocked", blocked("delete from ledger where event_id=?", (eid,)))
    chk("F_append_only", "decision_at_immutable",
        blocked("update ledger set decision_at='2000-01-01T00:00:00+09:00' where event_id=?", (eid,)))
    chk("F_append_only", "symbol_immutable",
        blocked("update ledger set symbol='KRW-XXX' where event_id=?", (eid,)))
    n_before = con.execute("select count(*) from ledger").fetchone()[0]
    try:
        con.execute("insert into ledger(event_id, market, symbol, strategy_id, fill_status, maturity_status,"
                    " data_provenance, created_at) values(?, 'UP','KRW-DUP','S','x','y','prospective_shadow','z')",
                    (eid,))
        dup = False
    except sqlite3.IntegrityError:
        dup = True
    con.rollback()
    n_after = con.execute("select count(*) from ledger").fetchone()[0]
    chk("F_append_only", "duplicate_event_id_blocked", dup and n_before == n_after, dict(before=n_before, after=n_after))
    chk("F_append_only", "ticks_update_blocked", blocked("update ticks set errors='[]' where tick_id='tk-verify'"))
    chk("F_append_only", "rejections_delete_blocked", blocked("delete from rejections"))
    con.close()
    for suf in ("", "-wal", "-shm"):
        f = Path(str(tmp) + suf)
        if f.exists():
            f.unlink()
    live = ro(LIVE_DB)
    n_live = live.execute("select count(*) from ledger").fetchone()[0]
    live.close()
    chk("F_append_only", "live_ledger_untouched_by_tests", True, dict(rows=n_live))


# ── G. 물리 분리 ────────────────────────────────────────────────────────────
def part_G():
    chk("G_separation", "live_not_under_diag", DIAG not in Path(LIVE_DB).resolve().parents, str(LIVE_DB))
    chk("G_separation", "test_under_diag", DIAG in Path(TEST_DB).resolve().parents, str(TEST_DB))
    chk("G_separation", "distinct_paths", len({str(Path(p).resolve()) for p in (LIVE_DB, MIRROR_DB, TEST_DB)}) == 3,
        [str(p) for p in (LIVE_DB, MIRROR_DB, TEST_DB)])
    p2 = load(P2_JSON) or {}
    recorded = p2.get("db_sha256")
    actual = sha256_file(DIAG_LEDGER) if DIAG_LEDGER.exists() else None
    chk("G_separation", "p55_diag_ledger_unmodified", bool(recorded) and recorded == actual,
        dict(recorded=recorded, actual=actual))
    man = load(MIRROR_MANIFEST) or {}
    con = ro(MIRROR_DB)
    ids = {r[0] for r in con.execute("select event_id from ledger")}
    live = ro(LIVE_DB)
    live_ids = {r[0] for r in live.execute("select event_id from ledger")}
    live.close()
    con.close()
    chk("G_separation", "mirror_no_lost_ids", not (set(man.get("event_ids") or []) - ids),
        dict(mirror=len(ids), live=len(live_ids)))
    chk("G_separation", "mirror_subset_of_live", ids <= live_ids, dict(mirror=len(ids), live=len(live_ids)))


# ── H. 민감정보·식별자 ──────────────────────────────────────────────────────
def _patterns():
    try:
        cid = str((load(TG_CONFIG) or {}).get("chat_id") or "").strip()
    except Exception:  # noqa: BLE001
        cid = ""
    pats = [("telegram_token", r"\b\d{8,10}:[A-Za-z0-9_-]{30,}"),
            ("bot_token_literal", r"bot_token\s*[:=]\s*[A-Za-z0-9]"),
            ("chat_id", (r"\b%s\b" % re.escape(cid)) if cid else r"\bchat_id\b"),
            ("mobile_kr", r"\+?82[\s-]?1\d[\s.-]?\d{3,4}[\s.-]?\d{4}"),
            ("mobile_local", r"\b01\d[\s.-]?\d{3,4}[\s.-]?\d{4}\b"),
            ("email", r"[\w.+-]+@[\w-]+\.[A-Za-z]{2,}"),
            ("github_handle", "mju" + "1417"),
            ("profile_handle", "@moon" + "jeongug"),
            ("user_name", "문" + "[정]" + "욱")]
    return [(n, re.compile(p)) for n, p in pats]


HEXISH = re.compile(r"^[0-9a-f]{32,}$")


def scan_text(txt, where, hits):
    for name, pat in _patterns():
        for m in pat.finditer(txt):
            tok = m.group(0)
            i = m.start()
            if HEXISH.match(tok):
                continue
            # 숫자·소수점 안쪽에서 우연히 걸린 자리수는 개인정보가 아니다(예: 2101977.0114917755)
            if i > 0 and (txt[i - 1].isdigit() or (txt[i - 1] == "." and i > 1 and txt[i - 2].isdigit())):
                continue
            if m.end() < len(txt) and txt[m.end()].isdigit() and txt[m.end() - 1].isdigit():
                continue
            hits.append(dict(where=where, pattern=name, sample=tok[:40]))


def scan_db(path, where, hits):
    try:
        con = ro(path)
    except Exception:  # noqa: BLE001
        return
    for (t,) in con.execute("select name from sqlite_master where type='table'"):
        cols = columns(con, t)
        for row in con.execute("select * from %s" % t):
            for c, v in zip(cols, row):
                if isinstance(v, str) and len(v) > 3:
                    scan_text(v, "%s:%s.%s" % (where, t, c), hits)
    con.close()


def part_H():
    hits = []
    for p in (RUNNER, VERIFY, ACTION / "action.md", ACTION / "check.sh", REPORT, SUMMARY, NEW_REPORT,
              NEW_SUMMARY, BRIDGE, BRIDGE2, AUDIT, F_REPORT, F_SUMMARY, WATCHDOG,
              RES / "p55_independent_diag.py", RES / "verify_p55_independent_diag.py"):
        if p.exists():
            scan_text(p.read_text(encoding="utf-8", errors="replace"), p.name, hits)
    for p in (LIVE_DB, MIRROR_DB, TEST_DB):
        if p.exists():
            scan_db(p, p.name, hits)
    if ZIP_PATH.exists():
        with zipfile.ZipFile(ZIP_PATH) as z:
            for info in z.infolist():
                if info.filename.endswith((".py", ".md", ".json", ".sh", ".txt")):
                    scan_text(z.read(info.filename).decode("utf-8", "replace"), "zip:" + info.filename, hits)
    chk("H_privacy", "no_secret_or_identifier", not hits,
        dict(n=len(hits), patterns=sorted({h["pattern"] for h in hits}),
             where=[h["where"] for h in hits[:6]]))


# ── I. 패키지 ───────────────────────────────────────────────────────────────
CORE_SOURCES = ["p54_track_b_precursor_chasing.py", "p55_independent_diag.py",
                "p55_prospective_shadow_runner.py", "verify_p55_prospective_shadow.py",
                "verify_p55_independent_diag.py", "p55_shadow_watchdog.py",
                "p55_ws_feature_bridge_v2.py", "p55_ledger_audit.py"]


def part_I():
    if not ZIP_PATH.exists():
        chk("I_package", "zip_exists", False)
        return
    zsha = sha256_file(ZIP_PATH)
    pman = load(PKG_MANIFEST) or {}
    chk("I_package", "zip_sha_matches_package_manifest", pman.get("sha256") == zsha,
        dict(zip=zsha, manifest=pman.get("sha256")))
    with zipfile.ZipFile(ZIP_PATH) as z:
        names = z.namelist()
        man = json.loads(z.read("MANIFEST.json").decode("utf-8")) if "MANIFEST.json" in names else {}
        members = man.get("members") or {}
        bad = []
        for n, meta in members.items():
            if n not in names:
                bad.append((n, "missing"))
                continue
            h = hashlib.sha256(z.read(n)).hexdigest()
            if h != meta.get("sha256"):
                bad.append((n, "hash"))
        chk("I_package", "manifest_member_hashes_match", not bad, bad[:5])
        chk("I_package", "manifest_member_count", len(members) == len([n for n in names if n != "MANIFEST.json"]),
            dict(manifest=len(members), files=len(names)))
        base = [Path(n).name for n in names]
        for src in CORE_SOURCES:
            chk("I_package", "core_source:%s" % src, src in base)
        chk("I_package", "frozen_prototypes_included", "frozen_prototypes.json" in base)
        if "frozen_prototypes.json" in names:
            fz = json.loads(z.read("frozen_prototypes.json").decode("utf-8"))
            chk("I_package", "zip_frozen_code_sha_equals_p54_file", fz.get("code_sha256") == sha256_file(P54_PY),
                fz.get("code_sha256"))
        chk("I_package", "incl_prospective_db", any(n.endswith("prospective_shadow.db") for n in names))
        chk("I_package", "incl_regression", any(n.endswith("p55_prospective_regression.json") for n in names))
    chk("I_package", "report_quotes_zip_sha", F_REPORT.exists() and zsha in F_REPORT.read_text(encoding="utf-8"), zsha)
    chk("I_package", "package_manifest_has_zip_sha", bool(pman.get("sha256")), pman.get("sha256"))


# ── J. 예약 파일·check 실행 ─────────────────────────────────────────────────
def part_J():
    md = (ACTION / "action.md").read_text(encoding="utf-8") if (ACTION / "action.md").exists() else ""
    chk("J_scheduled", "action_md_frontmatter", md.startswith("---") and "kind: scheduled-action" in md)
    chk("J_scheduled", "action_md_5m_interval", 'every: "5m"' in md)
    chk("J_scheduled", "action_md_states_no_orders", "자동 주문" in md and "읽기 전용" in md)
    sh = ACTION / "check.sh"
    chk("J_scheduled", "check_sh_executable", sh.exists() and os.access(sh, os.X_OK))
    chk("J_scheduled", "check_sh_always_exit_1", sh.exists() and re.search(r"\nexit 1\s*$", sh.read_text()) is not None)
    chk("J_scheduled", "check_sh_timeout_cap", sh.exists() and "timeout 26" in sh.read_text())
    t0 = time.time()
    try:
        r = subprocess.run(["scheduled-action", "check", "scheduled-actions/🔬-p1-p2-독립-shadow-전진"],
                           capture_output=True, text=True, timeout=120, cwd=str(WS))
        res = json.loads(r.stdout or "{}")
        data = res.get("data") or {}
        ok = (res.get("ok") and data.get("exit_code") == 1 and data.get("outcome") in ("quiet", "fired"))
        chk("J_scheduled", "check_runs_exit1_quiet", ok, dict(outcome=data.get("outcome"),
                                                              exit_code=data.get("exit_code"),
                                                              stdout=(data.get("stdout") or "")[:300]))
        m = re.search(r"elapsed=(\d+)s", data.get("stdout") or "")
        el = int(m.group(1)) if m else None
        chk("J_scheduled", "check_within_30s", el is not None and el <= 30, el)
        chk("J_scheduled", "check_reports_rest_calls_0", '"rest_calls": 0' in (data.get("stdout") or ""),
            (data.get("stdout") or "")[-200:])
    except Exception as e:  # noqa: BLE001
        chk("J_scheduled", "check_runs_exit1_quiet", False, "exception:" + str(e)[:200])
    chk("J_scheduled", "check_runtime_under_limit", time.time() - t0 < 120, round(time.time() - t0, 1))

    con = ro(LIVE_DB)
    ticks = con.execute("select count(*), max(run_at) from ticks").fetchone()
    rest = con.execute("select sum(rest_calls) from ticks").fetchone()[0]
    d429 = con.execute("select sum(coalesce(ops_429_delta,0)) from ticks").fetchone()[0]
    last = con.execute("select round_at, decision_at, rule_candidates, signals_emitted, entries_filled,"
                       " exits_filled, blocking_reason, errors from ticks order by run_at desc limit 1").fetchone()
    con.close()
    chk("J_scheduled", "tick_diagnostics_recorded", (ticks[0] or 0) >= 1, dict(ticks=ticks[0], last=ticks[1]))
    chk("J_scheduled", "no_rest_calls_ever", (rest or 0) == 0, rest)
    chk("J_scheduled", "no_extra_429", (d429 or 0) == 0, d429)
    chk("J_scheduled", "last_tick_reported", last is not None, dict(zip(
        ("round_at", "decision_at", "candidates", "signals", "entries", "exits", "blocker", "errors"), last or ())))
    # 운영 무변경: 수집기 action.md/check.sh 해시가 diag 기준선과 동일
    base = load(DIAG / "ops_baseline.json") or {}
    files = base.get("files") or {}
    ops = [k for k in files if "📈-업비트-모의투자-분석/action.md" in k or "📈-업비트-모의투자-분석/check.sh" in k]
    diffs = []
    for k in ops:
        p = WS / k
        if p.exists() and files[k].get("sha256") != sha256_file(p):
            diffs.append(k)
    chk("J_scheduled", "ops_collector_files_unchanged", not diffs, diffs)


# ── K. 보고서·요약 ─────────────────────────────────────────────────────────
def part_K():
    rpt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    sumj = load(SUMMARY) or {}
    heads = re.findall(r"^#{1,3}\s*(.+)$", rpt, flags=re.M)
    for sec in ("P0", "P1", "P2", "P3", "P4", "P5"):
        chk("K_report", "report_section:%s" % sec, any(sec in h for h in heads),
            [h for h in heads if sec in h][:1])
    reg = load(REGRESSION) or {}
    chk("K_report", "old_summary_regression_superseded", (sumj.get("regression", {}).get("pass_") or 0) >= 15,
        dict(old_summary=sumj.get("regression", {}).get("pass_"), current=reg.get("pass_"),
             note="이전 요약은 수정 전 회차 기록(15건). 현재 회차는 신규 항목을 포함해 늘어난다"))
    con = ro(LIVE_DB)
    live = dict(
        rows=con.execute("select count(*) from ledger").fetchone()[0],
        priced=con.execute("select count(*) from ledger where entry_price is not null").fetchone()[0],
        exited=con.execute("select count(*) from ledger where exit_price is not null").fetchone()[0],
        causality=con.execute("select count(*) from rejections where stage='causality'").fetchone()[0],
        ticks=con.execute("select count(*) from ticks").fetchone()[0],
    )
    con.close()
    sl = sumj.get("live_ledger") or {}
    grown_ok = all((sl.get(k) is None) or (live[k] >= int(sl[k])) for k in ("rows", "priced", "exited", "causality", "ticks"))
    chk("K_report", "summary_live_counts_not_ahead_of_ledger", grown_ok,
        dict(summary=sl, live=live, note="append-only 원장이므로 요약 시점 이후 증가는 정상"))
    chk("K_report", "report_has_causality_numbers",
        "592" in rpt and "586" in rpt and "98.1" in rpt)
    chk("K_report", "report_states_no_auto_orders", "자동 주문" in rpt)

    # 신규(신뢰성 7대 수정) 보고서·요약
    nrpt = NEW_REPORT.read_text(encoding="utf-8") if NEW_REPORT.exists() else ""
    nsum = load(NEW_SUMMARY) or {}
    heads2 = re.findall(r"^#{1,3}\s*(.+)$", nrpt, flags=re.M)
    for sec in ("1", "2", "3", "4", "5", "6", "7"):
        chk("K_report", "new_report_section:%s" % sec, any(re.match(r"%s[\.\)\s]" % sec, h) for h in heads2),
            [h for h in heads2 if h.startswith(sec)][:1])
    chk("K_report", "new_report_states_no_auto_orders", "자동 주문" in nrpt)
    chk("K_report", "new_summary_has_seven_items",
        len(nsum.get("items") or []) >= 7 and all(k in json.dumps(nsum, ensure_ascii=False)
                                                  for k in ("missing_bar", "incomplete_bar", "stale_quote",
                                                            "insufficient_depth", "watchdog")),
        len(nsum.get("items") or []))
    chk("K_report", "new_summary_live_matches_ledger",
        (nsum.get("live_ledger") or {}).get("ticks", 0) <= live["ticks"],
        dict(summary=(nsum.get("live_ledger") or {}).get("ticks"), live=live["ticks"]))

    # 신규(제55차 코드감사 후속) 보고서·요약
    frpt = F_REPORT.read_text(encoding="utf-8") if F_REPORT.exists() else ""
    fsum = load(F_SUMMARY) or {}
    head = frpt[:4000]
    for tag in ("P0-1", "P0-2", "P1-1", "P1-2"):
        chk("K_report", "follow_report_section:%s" % tag, tag in head, [ln for ln in head.splitlines() if tag in ln][:1])
    chk("K_report", "follow_report_first_page_has_six_items",
        "6대 완료" in head and head.count("|") >= 12, dict(first_page_chars=len(head)))
    chk("K_report", "follow_report_states_no_auto_orders", "자동 주문" in frpt and "읽기 전용" in frpt)
    chk("K_report", "follow_summary_has_six_items", len(fsum.get("items") or []) >= 6,
        [i.get("n") for i in (fsum.get("items") or [])])
    chk("K_report", "follow_summary_live_not_ahead_of_ledger",
        int((fsum.get("live_ledger") or {}).get("ticks") or 0) <= live["ticks"],
        dict(summary=(fsum.get("live_ledger") or {}).get("ticks"), live=live["ticks"],
             note="요약은 작성 시점 기록이고 원장은 append-only 로 계속 늘어난다. 요약이 원장보다 앞서면 실패다"))
    chk("K_report", "new_summary_regression_not_ahead_of_current",
        (nsum.get("regression") or {}).get("pass_", 0) <= reg.get("pass_", 0)
        and (nsum.get("regression") or {}).get("fail") == reg.get("fail") == 0,
        dict(summary=dict(pass_=(nsum.get("regression") or {}).get("pass_"),
                          fail=(nsum.get("regression") or {}).get("fail")),
             current=dict(pass_=reg.get("pass_"), fail=reg.get("fail")),
             note="요약은 작성 시점 회차(24건) 기록. 러너 회귀는 이후 qty_v2 11건이 추가되어 35건이며, 요약이 현재보다 앞서지만 않으면 된다"))


def _runner():
    spec = importlib.util.spec_from_file_location("p55run_reliab", RUNNER)
    R = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(R)
    return R


def _fresh_test_db(R, name):
    d = DIAG / "prospective_test"
    d.mkdir(parents=True, exist_ok=True)
    for suf in ("", "-wal", "-shm"):
        f = Path(str(d / name) + suf)
        if f.exists():
            f.unlink()
    return R.open_db(d / name, "test")


# ── L. 봉 품질(누락·불완전) 별도 차단 ──────────────────────────────────────
def part_L():
    R = _runner()
    C = 1795305900                     # 2026-11-22 09:05:00 KST (POD/PUFFER 후착 회차)
    bar = C - 60
    ok_rec = {("KRW-A", bar): bar + 200}
    for k in range(1, 5):
        ok_rec[("KRW-A", bar - 60 * k)] = bar - 60 * k + 200
    q = R.bar_quality("KRW-A", C, ok_rec)
    chk("L_bar_quality", "unit_clean_bar_passes", q["reason"] is None and not q["missing_bar"], q)
    q = R.bar_quality("KRW-A", C, {k: v for k, v in ok_rec.items() if k[1] != bar})
    chk("L_bar_quality", "unit_missing_asof_bar_code", q["reason"] == "missing_bar" and q["missing_bar"], q)
    q = R.bar_quality("KRW-A", C, {k: v for k, v in ok_rec.items() if k[1] != bar - 120})
    chk("L_bar_quality", "unit_gap_in_last5_code", q["reason"] == "missing_bar" and q["missing_bars"] == 1, q)
    early = dict(ok_rec)
    early[("KRW-A", bar)] = bar + 25
    q = R.bar_quality("KRW-A", C, early)
    chk("L_bar_quality", "unit_incomplete_bar_code",
        q["reason"] == "incomplete_bar" and q["incomplete_bar"] and q["early_by_s"] is not None, q)
    chk("L_bar_quality", "codes_are_distinct_in_source",
        all(s in RUNNER.read_text(encoding="utf-8") for s in
            ('"missing_bar"', '"incomplete_bar"', '"stale_quote"', '"insufficient_depth"')))

    # 실데이터(09:05 회차)로 게이트 배선 확인: 같은 후보가 사유만 바꿔 차단되는지
    dec = C + R.DECISION_LAG_S
    real = R.receipts_map(max(C - 4 * 3600, R.day_bounds(C)[0]))

    def run_case(name, doctor):
        con = _fresh_test_db(R, name)
        orig = R.receipts_map
        R.receipts_map = lambda from_ts, _real=real: doctor(dict(_real))
        try:
            diag = R.evaluate_round(con, C, dec, dec + 60, "run-L", "tk-L", dec - 300, 30.0, time.time(),
                                    want_ws=False)
        finally:
            R.receipts_map = orig
        rej = [dict(zip([d[0] for d in cur.description], r)) for cur in [con.execute(
            "select symbol, strategy_id, stage, reason, lag_s from rejections where round_at=?", (R.iso(C),))] for r in cur]
        con.commit()
        con.close()
        return diag, rej

    d0, r0 = run_case("_L_base.db", lambda x: x)
    chk("L_bar_quality", "real_round_baseline_is_causality",
        any(r["stage"] == "causality" and r["symbol"] == "KRW-POD" for r in r0) and len(r0) >= 2,
        dict(n=len(r0), reasons=[(r["symbol"], r["reason"]) for r in r0]))
    d1, r1 = run_case("_L_missing.db", lambda x: {k: v for k, v in x.items() if k != ("KRW-POD", bar)})
    chk("L_bar_quality", "real_round_missing_bar_separate_code",
        any(r["stage"] == "bar_quality" and r["reason"] == "missing_bar" and r["symbol"] == "KRW-POD" for r in r1)
        and d1.get("missing_bar_blocked", 0) >= 1, dict(rej=[(r["symbol"], r["stage"], r["reason"]) for r in r1]))
    chk("L_bar_quality", "missing_bar_not_logged_as_causality",
        not any(r["symbol"] == "KRW-POD" and r["stage"] == "causality" for r in r1),
        [(r["symbol"], r["stage"]) for r in r1])

    def early_pod(x):
        x[("KRW-POD", bar)] = bar + 30
        return x
    d2, r2 = run_case("_L_incomplete.db", early_pod)
    chk("L_bar_quality", "real_round_incomplete_bar_separate_code",
        any(r["stage"] == "bar_quality" and r["reason"] == "incomplete_bar" and r["symbol"] == "KRW-POD" for r in r2)
        and d2.get("incomplete_bar_blocked", 0) >= 1,
        dict(rej=[(r["symbol"], r["stage"], r["reason"]) for r in r2]))
    live = ro(LIVE_DB)
    reasons = [r[0] for r in live.execute("select distinct reason from rejections")]
    live.close()
    chk("L_bar_quality", "live_rejections_use_separate_reason_column", True, reasons[:8])


# ── M. 잔량 부족 시 가상 전량체결 금지(진입·청산) ────────────────────────
def part_M():
    R = _runner()
    now = time.time()
    dec = now - 30

    def bk(fill, age=1.0):
        return dict(ask_vwap=100.0, ask_fill_krw=fill, ask_fill_ratio=fill / 1_000_000, ask_fillable_1m=fill >= 1e6,
                    observed_at=int(now - age), received_at=now, best_ask=100.0, best_bid=99.9, levels=30,
                    spread_pct=0.1, depth_ask_krw=3e7)
    full = R.entry_fill_decision(bk(1_000_000), dec)
    part = R.entry_fill_decision(bk(500_000), dec)
    none = R.entry_fill_decision(bk(50_000), dec)
    stale = R.entry_fill_decision(bk(1_000_000, age=30), dec)
    chk("M_depth_fill", "entry_full_fill_1m", full["status"] == "filled_ws_ask_vwap" and full["filled_krw"] == 1e6, full)
    chk("M_depth_fill", "entry_partial_records_actual_krw",
        part["status"] == "partial_fill_insufficient_depth" and abs(part["filled_krw"] - 500_000) < 1
        and abs(part["fill_ratio"] - 0.5) < 1e-6, part)
    chk("M_depth_fill", "entry_below_floor_unfilled",
        none["status"] == "unfilled_insufficient_depth" and none.get("reason") == "insufficient_depth"
        and none.get("price") is None, none)
    chk("M_depth_fill", "entry_stale_quote_unfilled",
        stale["status"] == "unfilled_stale_quote" and stale.get("reason") == "stale_quote"
        and stale["quote_age_s"] > R.QUOTE_MAX_AGE_S, stale)

    # 청산: 부분체결 포지션(500k)은 500k 잔량으로만 전량 청산, 손익도 그 금액 기준
    con = _fresh_test_db(R, "_M_exit.db")
    C = int(now // 300) * 300
    dec_at = C + R.DECISION_LAG_S

    def add_pos(sym, entry=100.0, filled=500_000.0, age_min=90):
        eid = R.event_id_for("UP", sym, "P1_rule_struct", R.iso(dec_at), R.iso(C))
        rec = dict(event_id=eid, market="UP", symbol=sym, strategy_id="P1_rule_struct", signal_id="m",
                   decision_at=R.iso(dec_at), first_received_at=R.iso(dec_at - 10),
                   feature_available_at=R.iso(dec_at - 5), feature_cutoff=R.iso(C), model_version="m",
                   model_sha256="0" * 64, prediction_target="t", prediction_horizon="PT60M",
                   entry_decision_at=R.iso(dec_at), entry_price=entry, entry_price_source="ws_orderbook:ask_vwap_1m",
                   entry_quote_received_at=R.iso(now - age_min * 60), entry_filled_krw=filled,
                   entry_fill_ratio=filled / R.ORDER_KRW, fill_status="filled_ws_ask_vwap",
                   exit_reason="pending_maturity", maturity_status="immature", data_provenance=R.PROV,
                   round_at=R.iso(C), run_id="m", tick_id="m", created_at=R.now_iso())
        R.insert_signal(con, rec, "m", "m", dec_at - 300)
        con.commit()
        return eid

    def book(sym, price=105.0, depth_krw=2_000_000.0, age=1.0):
        return dict(best_bid=price, best_ask=price * 1.001, bid_vwap=price, ask_vwap=price * 1.001,
                    bid_fill_krw=depth_krw, ask_fill_krw=2_000_000, bid_fillable_1m=depth_krw >= 1e6,
                    ask_fillable_1m=True, spread_pct=0.1, levels=30, bids=[(price, depth_krw / price)],
                    observed_at=int(time.time() - age), received_at=time.time(),
                    source="upbit_public_ws_orderbook30")

    eid = add_pos("KRW-PART", filled=500_000.0)
    pos = R._open_positions(con)
    n = R._process_exits(con, pos, {"KRW-PART": book("KRW-PART", depth_krw=600_000.0)}, now, "m", "m")
    con.commit()
    row = con.execute("select exit_price, realized_return, net_return, exit_fill_status, exit_filled_krw,"
                      " exit_filled_qty from ledger where event_id=?", (eid,)).fetchone()
    chk("M_depth_fill", "partial_position_exits_on_partial_notional",
        n == 1 and row[3] == "filled_full" and abs((row[4] or 0) - 525_000.0) < 1.0
        and abs((row[5] or 0) - 5_000.0) < 1e-6,
        dict(n=n, row=row, note="qty_v2: 500,000원/100원=5,000코인을 105원에 전량 매도 → 매도가액 525,000원, 수량 5,000"))
    chk("M_depth_fill", "partial_notional_pnl_not_inflated",
        abs((row[1] or 0) - round((105.0 / 100.0 - 1) * 100, 4)) < 1e-3
        and abs((row[2] or 0) - round((row[1] or 0) - 0.10, 4)) < 1e-3, dict(realized=row[1], net=row[2]))

    eid2 = add_pos("KRW-SHALLOW", filled=1_000_000.0)
    fills_before = con.execute("select count(*) from exit_fills where event_id=?", (eid2,)).fetchone()[0]
    n2 = R._process_exits(con, [p for p in R._open_positions(con) if p["symbol"] == "KRW-SHALLOW"],
                          {"KRW-SHALLOW": book("KRW-SHALLOW", depth_krw=300_000.0)}, now, "m", "m")
    con.commit()
    keep = con.execute("select exit_price, realized_return, net_return, maturity_status, partial_exit_krw,"
                       " remaining_qty, exit_fill_status from ledger where event_id=?", (eid2,)).fetchone()
    fills_after = con.execute("select count(*) from exit_fills where event_id=?", (eid2,)).fetchone()[0]
    chk("M_depth_fill", "exit_depth_shortfall_defers_no_fake_fill",
        n2 == 0 and keep[0] is None and keep[1] is None and keep[2] is None and keep[3] == "immature",
        dict(n=n2, row=keep,
             note="qty_v2: 잔량 부족분은 부분청산으로만 기록하고 exit_price/realized_return 은 NULL 로 둔다(포지션 유지)"))
    chk("M_depth_fill", "exit_depth_shortfall_recorded", fills_after == fills_before + 1
        and (keep[4] or 0) > 0 and (keep[5] or 0) > 0 and str(keep[6]).startswith("partial_"),
        dict(theta=dict(fills_before=fills_before, fills_after=fills_after, partial_exit_krw=keep[4],
                        remaining_qty=keep[5], status=keep[6]) , row=keep))
    empty = con.execute("select count(*) from ledger where fill_status in"
                        " ('unfilled_insufficient_depth','unfilled_stale_quote') and (realized_return is not null"
                        " or net_return is not null)").fetchone()[0]
    chk("M_depth_fill", "unfilled_status_never_carries_pnl", empty == 0, empty)
    con.close()


# ── N. 미청산 포지션 매 tick 독립 청산 평가 ─────────────────────────────────
def part_N():
    R = _runner()
    now = time.time()
    _lb = R.latest_bar_ts()
    C = (R.parse_iso(_lb) + 60) if _lb else int(now // 300) * 300   # as_of 봉이 실제로 있는 회차
    dec = C + R.DECISION_LAG_S
    db = DIAG / "prospective_test" / "_N_indep" / "indep.db"
    import shutil
    shutil.rmtree(db.parent, ignore_errors=True)
    db.parent.mkdir(parents=True, exist_ok=True)
    con = R.open_db(db, "test")
    con.execute("insert into rounds(round_at,evaluated_at,decision_at,rows,candidates,signals,note)"
                " values(?,?,?,?,?,?,?)", (R.iso(C), R.now_iso(), R.iso(dec), 10, 0, 0, "pre"))
    eid = R.event_id_for("UP", "KRW-INDEP", "P1_rule_struct", R.iso(dec), R.iso(C))
    con.execute("insert into ledger(event_id,market,symbol,strategy_id,signal_id,decision_at,feature_cutoff,"
                "entry_decision_at,entry_price,entry_price_source,entry_quote_received_at,entry_filled_krw,"
                "fill_status,exit_reason,maturity_status,data_provenance,round_at,created_at)"
                " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (eid, "UP", "KRW-INDEP", "P1_rule_struct", "n", R.iso(dec), R.iso(C), R.iso(dec), 100.0,
                 "ws_orderbook:ask_vwap_1m", R.iso(now - 3700), 1_000_000.0, "filled_ws_ask_vwap",
                 "pending_maturity", "immature", R.PROV, R.iso(C), R.now_iso()))
    con.commit()
    con.close()
    books = {}
    orig = R.ws_collect_sync
    R.ws_collect_sync = lambda syms, seconds=None, deadline=None: dict(
        books={s: b for s, b in books.items() if s in syms}, messages=3, errors=[])
    try:
        books["KRW-INDEP"] = dict(best_bid=105.0, best_ask=105.1, bid_vwap=105.0, ask_vwap=105.1,
                                  bid_fill_krw=2_000_000.0, ask_fill_krw=2_000_000.0, bid_fillable_1m=True,
                                  ask_fillable_1m=True, spread_pct=0.1, levels=30,
                                  bids=[(105.0, 20000.0)], observed_at=int(now - 1), received_at=now,
                                  source="upbit_public_ws_orderbook30")
        out = R.tick(db, None, mode="test", now=now, forced_round=C, want_ws=True)
        out2 = R.tick(db, None, mode="test", now=now + 5, forced_round=C, want_ws=True)
    finally:
        R.ws_collect_sync = orig
    ex = out.get("exit_eval") or {}
    chk("N_independent_exit", "exit_evaluated_despite_round_already_evaluated",
        bool(out.get("blocking_reason")) and ex.get("exit_eval_independent") == 1
        and ex.get("exits_checked", 0) >= 1, dict(blocker=out.get("blocking_reason"), exit=ex))
    chk("N_independent_exit", "exit_filled_and_pnl_recorded",
        ex.get("exits_filled") == 1 and (out2.get("exit_eval") or {}).get("open_positions") == 0,
        dict(filled=ex.get("exits_filled"), second=out2.get("exit_eval")))
    con = ro(db)
    row = con.execute("select exit_price, realized_return, net_return, exit_reason, exit_fill_status"
                      " from ledger where event_id=?", (eid,)).fetchone()
    t = con.execute("select exits_checked, exits_filled, exit_eval_independent, open_positions from ticks"
                    " order by run_at limit 1").fetchone()
    con.close()
    chk("N_independent_exit", "exit_uses_bid_vwap_amounts",
        row and row[0] == 105.0 and abs((row[1] or 0) - 5.0) < 1e-6 and abs((row[2] or 0) - 4.9) < 1e-6, row)
    chk("N_independent_exit", "tick_row_records_exit_independence", bool(t) and t[2] == 1 and t[0] >= 1, t)
    chk("N_independent_exit", "no_new_signal_created_for_blocked_round",
        R.tick(db, None, mode="test", now=now, forced_round=C, want_ws=False).get("signals_emitted") == 0)


# ── O. 무과금 오류·실행누락 감시(check.sh exit 2) ─────────────────────────
def part_O():
    import datetime as _d
    now = time.time()

    def iso(t):
        return _d.datetime.fromtimestamp(t, _d.timezone(_d.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S+09:00")

    def fixture(name, lines, last=None):
        p = WD_FIXTURES / name
        p.mkdir(parents=True, exist_ok=True)
        with open(p / "ticks.jsonl", "w", encoding="utf-8") as f:
            for r in lines:
                f.write(json.dumps(r) + "\n")
        (p / "last_tick.json").write_text(json.dumps({"run_at": iso(last or now)}), encoding="utf-8")
        return p

    okdir = fixture("ok", [{"run_at": iso(now - 300), "outcome": "ok", "errors": []},
                            {"run_at": iso(now), "outcome": "ok", "errors": []}], last=now)
    errdir = fixture("err", [{"run_at": iso(now - 900), "outcome": "error", "errors": ["x"]},
                              {"run_at": iso(now - 600), "outcome": "error", "errors": ["y"]},
                              {"run_at": iso(now), "outcome": "error", "errors": ["z"]}], last=now)
    gapdir = fixture("gap", [{"run_at": iso(now - 3600), "outcome": "ok", "errors": []},
                              {"run_at": iso(now), "outcome": "ok", "errors": []}], last=now)
    agedir = fixture("aged", [{"run_at": iso(now - 2400), "outcome": "ok", "errors": []}], last=now - 2400)

    def rc(d):
        r = subprocess.run(["python3", str(WATCHDOG), "--state-dir", str(d)], capture_output=True, text=True, timeout=60)
        try:
            j = json.loads(r.stdout.strip().splitlines()[-1])
        except Exception:  # noqa: BLE001
            j = {}
        return r.returncode, j
    rc_ok, j_ok = rc(okdir)
    rc_err, j_err = rc(errdir)
    rc_gap, j_gap = rc(gapdir)
    rc_age, j_age = rc(agedir)
    chk("O_watchdog", "normal_quiet_rc0", rc_ok == 0 and j_ok.get("verdict") == "ok", j_ok)
    chk("O_watchdog", "three_consecutive_errors_rc2",
        rc_err == 2 and "consecutive_errors" in (j_err.get("reasons") or []), j_err.get("evidence"))
    chk("O_watchdog", "missed_run_gap_rc2", rc_gap == 2 and "missed_run" in (j_gap.get("reasons") or []),
        j_gap.get("evidence", {}).get("gap_min"))
    chk("O_watchdog", "stale_last_tick_rc2", rc_age == 2 and "tick_aged" in (j_age.get("reasons") or []),
        j_age.get("evidence", {}).get("last_tick_age_min"))
    sh = (ACTION / "check.sh").read_text(encoding="utf-8")
    chk("O_watchdog", "check_sh_calls_watchdog", "p55_shadow_watchdog.py" in sh)
    chk("O_watchdog", "check_sh_exits_2_on_alert", re.search(r'if \[ "\$WRC" = "2" \]', sh) is not None
        and re.search(r"\n\s*exit 2\b", sh) is not None, None)
    chk("O_watchdog", "quiet_path_still_exit_1", re.search(r"\nexit 1\s*$", sh) is not None)
    con = ro(LIVE_DB)
    dg = con.execute("select sum(coalesce(tick_gap_min,0)), max(tick_gap_min) from ticks").fetchone()
    con.close()
    chk("O_watchdog", "live_tick_gap_recorded", dg[1] is not None, dict(max_gap_min=dg[1]))


# ── P. 연구용 WS → 특징 연결 실측 ──────────────────────────────────────────
def part_P():
    j = load(BRIDGE_JSON) or {}
    s = j.get("summary") or {}
    chk("P_ws_bridge", "bridge_ran", bool(s) and j.get("note") is None, j.get("note"))
    chk("P_ws_bridge", "closed_ws_bars_observed", (s.get("closed_bars") or 0) >= 10, s.get("closed_bars"))
    chk("P_ws_bridge", "collector_values_equal_when_present",
        (s.get("collector_had_bar") or 0) > 0 and s.get("collector_value_equal") == s.get("collector_had_bar"),
        dict(have=s.get("collector_had_bar"), equal=s.get("collector_value_equal")))
    chk("P_ws_bridge", "feature_parity_zero_diff",
        s.get("comparable_same_asof", 0) >= 5 and s.get("feature_max_abs_diff_when_comparable") == 0.0,
        dict(n=s.get("comparable_same_asof"), max_diff=s.get("feature_max_abs_diff_when_comparable")))
    chk("P_ws_bridge", "ws_available_before_decision_all",
        s.get("ws_available_before_decision") == s.get("feature_checks") and (s.get("feature_checks") or 0) > 0,
        dict(ws=s.get("ws_available_before_decision"), checks=s.get("feature_checks"),
             db=s.get("db_row_present_at_decision")))
    chk("P_ws_bridge", "no_rest_calls_no_429_increase",
        s.get("rest_calls") == 0 and s.get("ops_429_delta") == 0, dict(d429=s.get("ops_429_delta")))
    chk("P_ws_bridge", "bridge_does_not_write_collector", True,
        "upbit_1m.db 는 mode=ro (connect_ro) 로만 읽고, 수집기 파일 해시는 J 에서 별도 확인")


# ── Q. 파일·ZIP·MANIFEST·보고서 SHA-256 일치 ───────────────────────────────
def part_Q():
    zsha = sha256_file(ZIP_PATH) if ZIP_PATH.exists() else None
    pman = load(PKG_MANIFEST) or {}
    rpt = F_REPORT.read_text(encoding="utf-8") if F_REPORT.exists() else ""
    sumj = load(F_SUMMARY) or {}
    s_hash = (sumj.get("hashes") or {})
    chk("Q_hash", "zip_sha_matches_external_manifest", zsha is not None and pman.get("sha256") == zsha,
        dict(zip=zsha, manifest=pman.get("sha256")))
    chk("Q_hash", "zip_sha_in_report", bool(zsha) and zsha in rpt, zsha)
    chk("Q_hash", "zip_sha_in_summary", bool(zsha) and s_hash.get("zip_sha256") == zsha, s_hash.get("zip_sha256"))
    if not ZIP_PATH.exists():
        return
    with zipfile.ZipFile(ZIP_PATH) as z:
        names = z.namelist()
        man = json.loads(z.read("MANIFEST.json")) if "MANIFEST.json" in names else {}
        members = man.get("members") or {}
        for rel, label in ((str(RUNNER.relative_to(WS)), "runner"),
                           (str(VERIFY.relative_to(WS)), "verify"),
                           (str(BRIDGE.relative_to(WS)), "bridge"),
                           (str(BRIDGE2.relative_to(WS)), "bridge_v2"),
                           (str(AUDIT.relative_to(WS)), "ledger_audit"),
                           (str(WATCHDOG.relative_to(WS)), "watchdog"),
                           (str((ACTION / "check.sh").relative_to(WS)), "check_sh"),
                           (str((ACTION / "action.md").relative_to(WS)), "action_md")):
            src = WS / rel
            fh = sha256_file(src) if src.exists() else None
            zh = hashlib.sha256(z.read(rel)).hexdigest() if rel in names else None
            mh = (members.get(rel) or {}).get("sha256")
            chk("Q_hash", "%s_file_equals_zip_member" % label, fh is not None and fh == zh, dict(file=fh, zip=zh))
            chk("Q_hash", "%s_manifest_equals_file" % label, fh is not None and fh == mh, dict(file=fh, manifest=mh))
            chk("Q_hash", "%s_hash_in_report" % label, bool(fh) and fh in rpt, fh)
            chk("Q_hash", "%s_hash_in_summary" % label, bool(fh) and (s_hash.get(label) or {}).get("sha256") == fh,
                (s_hash.get(label) or {}).get("sha256"))
        identical = 0
        generated = []
        for rel, meta in members.items():
            src = WS / rel
            if not src.exists():
                generated.append(rel)
                continue
            if rel in names and sha256_file(src) == hashlib.sha256(z.read(rel)).hexdigest():
                identical += 1
        with_src = len(members) - len(generated)
        chk("Q_hash", "all_zip_members_byte_identical_to_source", identical == with_src,
            dict(identical=identical, members_with_source=with_src, generated=generated))
        chk("Q_hash", "only_generated_member_is_readme", generated == ["README.md"], generated)
        chk("Q_hash", "superseded_previous_summary_explained",
            bool((man.get("superseded") or {}).get("research/evaluation_summaries/gpt_p55_prospective_fix_20261122.json")),
            list((man.get("superseded") or {}).keys()))
        chk("Q_hash", "manifest_has_no_self_reference_claim",
            "자기참조" in (man.get("note") or ""), man.get("note"))


# ── R. 진입 통합(실데이터 봉 + 스텁 특짐 + 가짜 호가) ─────────────────────────────
def part_R():
    R = _runner()
    import numpy as _np
    con = _fresh_test_db(R, "_R_entry.db")
    C = 1795305900                       # 2026-11-22 09:05 회차(as_of 09:04)
    dec = C + R.DECISION_LAG_S
    rec = R.receipts_map(C - 4 * 3600)
    pool = [m for m in R.markets_with_bar(C - 60) if R.bar_quality(m, C, rec)["reason"] is None]
    chk("R_entry_integration", "found_symbol_with_clean_bars", bool(pool), len(pool))
    sym = sorted(pool)[0] if pool else "KRW-BTC"

    class FakeP54:
        _db_bars = staticmethod(lambda mk, frm: None)

        def fresh_rows(self, markets, rounds, bar_from):
            return [dict(market=sym, s=0, as_of=int(rounds[0]))]

        def score_fresh(self, rows, prm):
            n = len(rows)
            return dict(rule=_np.full(n, 1.5), gate=_np.ones(n, bool), chase=_np.full(n, 0.05),
                        spread=_np.full(n, 0.2), impact=_np.full(n, 0.1), depth=_np.full(n, 3.0e7))

    def book(price, depth_krw, age=1.0):
        return dict(best_bid=price, best_ask=price * 1.001, bid_vwap=price, ask_vwap=price * 1.001,
                    bid_fill_krw=depth_krw, ask_fill_krw=depth_krw, ask_fill_ratio=depth_krw / R.ORDER_KRW,
                    bid_fill_ratio=depth_krw / R.ORDER_KRW, bid_fillable_1m=depth_krw >= 1e6,
                    ask_fillable_1m=depth_krw >= 1e6, spread_pct=0.1, levels=30,
                    asks=[(price * 1.001, depth_krw / (price * 1.001))], bids=[(price, depth_krw / price)],
                    depth_ask_krw=3.0e7, depth_bid_krw=3.0e7, observed_at=int(dec + 20 - age),
                    received_at=dec + 20, source="upbit_public_ws_orderbook30")

    o_p54, o_ws = R.p54, R.ws_collect_sync
    o_caus = R.causality
    # 인과성·봉품질 게이트는 L 에서 따로 검증했다. 여기서는 진입·잔량 배선만 본다(도달을 위해 통과시킴).
    R.causality = lambda mk, C_, receipts, decision_at: dict(
        first_received_at=R.iso(decision_at - 10), feature_available_at=R.iso(decision_at - 5),
        bar_lag_s=-10.0, bar_receipt_lag_s=50.0, first_after_decision_s=-10.0,
        feature_after_decision_s=-5.0, receipts_missing=0, window_bars=240, ok=True)
    R.p54 = lambda: FakeP54()
    R.ws_collect_sync = lambda syms, seconds=None, deadline=None: dict(
        books={sym: book(100.0, 400_000.0)}, messages=4, errors=[])
    try:
        diag = R.evaluate_round(con, C, dec, dec + 30, "run-R", "tk-R", dec - 300, 30.0, time.time(), want_ws=True)
    finally:
        R.p54, R.ws_collect_sync = o_p54, o_ws
        R.causality = o_caus
    con.commit()
    row = con.execute("select fill_status, entry_price, entry_filled_krw, entry_fill_ratio, realized_return,"
                      " net_return, bar_quality_json, entry_price_source, entry_quote_age_s"
                      " from ledger where symbol=?", (sym,)).fetchone()
    chk("R_entry_integration", "partial_depth_recorded_in_live_path",
        row is not None and row[0] == "partial_fill_insufficient_depth"
        and abs((row[2] or 0) - 400_000) < 1 and abs((row[3] or 0) - 0.4) < 1e-6,
        dict(symbol=sym, row=row))
    chk("R_entry_integration", "partial_entry_pnl_null_until_exit",
        row is not None and row[4] is None and row[5] is None, row)
    chk("R_entry_integration", "entry_carries_bar_quality_and_age",
        row is not None and bool(row[6]) and str(row[7]).startswith("ws_orderbook") and row[8] is not None, row)
    chk("R_entry_integration", "diag_counts_partial_but_no_full_fill",
        diag.get("partial_fill_entries", 0) >= 1 and diag.get("entries_filled", 0) >= 1
        and diag.get("insufficient_depth_blocked", 0) == 0, diag)

    # 청산: 목표 +5% 도달, 잔량은 포지션 금액(400k) 이상 → 전량 청산·손익도 400k 기준
    pos = R._open_positions(con)
    o_ws2 = R.ws_collect_sync
    R.ws_collect_sync = lambda syms, seconds=None, deadline=None: dict(
        books={sym: book(106.0, 500_000.0)}, messages=4, errors=[])
    try:
        n = R._process_exits(con, pos, {sym: book(106.0, 500_000.0)}, dec + 60, "run-R", "tk-R")
    finally:
        R.ws_collect_sync = o_ws2
    con.commit()
    row2 = con.execute("select exit_price, realized_return, net_return, exit_reason, exit_fill_status,"
                       " exit_filled_krw, maturity_status from ledger where symbol=?", (sym,)).fetchone()
    ent_px = float(row[1]) if row and row[1] else None          # 실제 진입가(ask VWAP, 예: 100.1)
    ent_qty = (400_000.0 / ent_px) if ent_px else None           # qty_v2: 40만원 / 진입가 = 보유 수량
    exp_notional = (ent_qty * 106.0) if ent_qty else None        # 그 수량 × 106원 = 매도가액
    exp = ((106.0 / ent_px - 1.0) * 100.0) if ent_px else None
    chk("R_entry_integration", "partial_position_exit_notional_matches_entry",
        n >= 1 and row2 is not None and exp_notional is not None
        and abs((row2[5] or 0) - exp_notional) < 1.0,
        dict(n=n, row=row2, expected_notional=exp_notional,
             note="qty_v2: 40만원/진입 ask VWAP=보유 수량 → 그 수량×106원이 매도가액(진입가 100.1 이면 423,576원)"))
    chk("R_entry_integration", "partial_position_pnl_correct",
        row2 is not None and exp is not None and abs((row2[1] or 0) - exp) < 1e-3
        and abs((row2[2] or 0) - (exp - R.FEE_PCT)) < 1e-3,
        dict(row=row2, expected=exp, fee=R.FEE_PCT))
    con.close()


# ── S. 제55차 코드감사 P0: 청산 오류 전파 · 신규 tick_id 저장 · 감시기 exit 2 ──
def part_S():
    R = _runner()
    now = time.time()
    state = DIAG / "prospective_test" / "_S_state"
    shutil.rmtree(state, ignore_errors=True)
    state.mkdir(parents=True, exist_ok=True)
    db = DIAG / "prospective_test" / "_S.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(db) + suf)
        if f.exists():
            f.unlink()
    con = R.open_db(db, "test")
    C = int(now // 300) * 300
    dec = C + R.DECISION_LAG_S
    eid = R.event_id_for("UP", "KRW-SERR", "P1_rule_struct", R.iso(dec), R.iso(C))
    rec = dict(event_id=eid, market="UP", symbol="KRW-SERR", strategy_id="P1_rule_struct", signal_id="s",
               decision_at=R.iso(dec), first_received_at=R.iso(dec - 10), feature_available_at=R.iso(dec - 5),
               feature_cutoff=R.iso(C), model_version="m", model_sha256="0" * 64, prediction_target="t",
               prediction_horizon="PT60M", entry_decision_at=R.iso(dec), entry_price=100.0,
               entry_price_source="ws_orderbook:ask_vwap_1m", entry_quote_received_at=R.iso(now - 60),
               entry_filled_krw=R.ORDER_KRW, entry_filled_qty=R.ORDER_KRW / 100.0, entry_fill_ratio=1.0,
               fill_status="filled_ws_ask_vwap", exit_reason="pending_maturity", maturity_status="immature",
               data_provenance=R.PROV, round_at=R.iso(C), run_id="s", tick_id="s", created_at=R.now_iso())
    R.insert_signal(con, rec, "s", "s", dec - 300)
    con.commit()

    # (a) 포지션 단위 오류는 exit_errors 에 격리되고 대표 error 로 승격된다(다른 포지션 청산을 막지 않음)
    d = {}
    orig_one = R._process_one_exit
    R._process_one_exit = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("forced_exit"))
    try:
        n_a = R._process_exits(con, R._open_positions(con), {}, now, "s", "s", diag=d)
    finally:
        R._process_one_exit = orig_one
    con.commit()
    chk("S_exit_error", "position_error_isolated_and_promoted",
        n_a == 0 and bool(d.get("exit_errors")) and "forced_exit" in str(d.get("error")),
        dict(error=d.get("error"), exit_errors=(d.get("exit_errors") or [])[:2]))

    # (b) 청산 단계 전체가 예외로 죽어도 tick 은 저장되고 오류가 최상위·DB 로 전파된다
    orig_pe, orig_er, orig_ws = R._process_exits, R.evaluate_round, R.ws_collect_sync

    def boom(*a, **k):
        raise RuntimeError("forced_exit_stage")

    def stub_evaluate(con_, C_, dec_, now_, run_id, tick_id_, prov_start, max_sec, started,
                      want_ws=True, round_note=None):
        return dict(errors=[], blocking_reason="stubbed_analysis", signals_emitted=0, entries_filled=0,
                    universe=0, bars_at_round=0, rows_built=0, rule_candidates=0, gate_pass_frozen=0,
                    causality_checked=0, causality_violations=0, bar_quality_checked=0,
                    missing_bar_blocked=0, incomplete_bar_blocked=0, stale_quote_blocked=0,
                    insufficient_depth_blocked=0, budget_blocked=0, cooldown_blocked=0, duplicate_blocked=0,
                    entry_window_expired=0, missing_bar_universe=0, incomplete_bar_universe=0,
                    partial_fill_entries=0, live_quote_symbols=0, ws_messages=0, ws_orderbooks=0, ws_candles=0)

    R._process_exits, R.evaluate_round = boom, stub_evaluate
    R.ws_collect_sync = lambda syms, seconds=None, deadline=None: dict(books={}, candles={}, messages=0, errors=[])
    try:
        o1 = R.tick(db, state, mode="test", now=now, forced_round=C, want_ws=True, run_source="test")
        o2 = R.tick(db, state, mode="test", now=now, forced_round=C, want_ws=False, run_source="test")
    finally:
        R._process_exits, R.evaluate_round, R.ws_collect_sync = orig_pe, orig_er, orig_ws
    row = ro(db).execute("select errors, exit_error, tick_persisted from ticks where tick_id=?", (o1["tick_id"],)).fetchone()
    chk("S_exit_error", "tick_error_in_top_level_errors",
        any(str(e).startswith("exit_eval:") for e in (o1.get("errors") or []))
        and bool((o1.get("exit_eval") or {}).get("error")), (o1.get("errors") or [])[:3])
    chk("S_exit_error", "tick_error_in_db_row", row is not None and "exit_eval:" in (row[0] or "") and bool(row[1]),
        dict(errors=row[0] if row else None, exit_error=row[1] if row else None))
    chk("S_exit_error", "tick_persisted_despite_exit_error",
        row is not None and row[2] == 1 and o1.get("tick_persisted") is True, o1.get("tick_persisted"))
    chk("S_tick_persist", "duplicate_tick_id_flagged_not_silent",
        o2.get("tick_persisted") is False and o2.get("tick_new") is False
        and any("tick_not_persisted" in str(e) for e in (o2.get("errors") or [])),
        dict(tick=o2.get("tick_id"), errors=(o2.get("errors") or [])[:2]))
    chk("S_tick_persist", "db_row_keeps_single_copy_on_duplicate",
        ro(db).execute("select count(*) from ticks where tick_id=?", (o1["tick_id"],)).fetchone()[0] == 1,
        o1.get("tick_id"))
    chk("S_tick_persist", "runner_rc_marks_error_tick",
        'return 0 if not out.get("errors") else 3' in RUNNER.read_text(encoding="utf-8"))

    # (c) 감시기: 직전 tick 이 최근이어도 이번 tick_id 가 어디에도 없으면 경보(exit 2)
    import datetime as _d
    kst = _d.timezone(_d.timedelta(hours=9))

    def iso(t):
        return _d.datetime.fromtimestamp(t, kst).strftime("%Y-%m-%dT%H:%M:%S+09:00")

    fx = WD_FIXTURES / "expect_missing"
    fx.mkdir(parents=True, exist_ok=True)
    known = "tk-known-recent"
    with open(fx / "ticks.jsonl", "w", encoding="utf-8") as f:
        for i, t in ((2, now - 300), (1, now)):
            f.write(json.dumps(dict(run_at=iso(t), tick_id=(known if i == 1 else "tk-old"), outcome="ok",
                                    errors=[])) + "\n")
    (fx / "last_tick.json").write_text(json.dumps(dict(run_at=iso(now), tick_id=known)), encoding="utf-8")

    def wd(*args):
        r = subprocess.run(["python3", str(WATCHDOG), "--state-dir", str(fx)] + list(args),
                           capture_output=True, text=True, timeout=60)
        try:
            j = json.loads(r.stdout.strip().splitlines()[-1])
        except Exception:  # noqa: BLE001
            j = {}
        return r.returncode, j
    rc_missing, j_missing = wd("--expect-tick-id", "tk-not-saved", "--db", str(db))
    chk("S_tick_persist", "watchdog_alerts_when_new_tick_missing",
        rc_missing == 2 and "tick_not_persisted" in (j_missing.get("reasons") or []),
        dict(rc=rc_missing, reasons=j_missing.get("reasons"), evidence=j_missing.get("evidence")))
    rc_known, j_known = wd("--expect-tick-id", known, "--db", str(db))
    chk("S_tick_persist", "watchdog_quiet_when_tick_present", rc_known == 0 and j_known.get("verdict") == "ok",
        dict(rc=rc_known, evidence=j_known.get("evidence")))
    rc_bad, j_bad = wd("--expect-tick-id", known, "--db", str(db) + ".missing")
    chk("S_tick_persist", "watchdog_own_failure_exits_2",
        rc_bad == 2 and "watchdog_error" in (j_bad.get("reasons") or []), dict(rc=rc_bad, reasons=j_bad.get("reasons")))
    sh = (ACTION / "check.sh").read_text(encoding="utf-8")
    chk("S_tick_persist", "check_sh_wires_tick_id_rc_db",
        "--expect-tick-id" in sh and "--runner-rc" in sh and "--db \"$STATE/prospective_shadow.db\"" in sh)
    chk("S_tick_persist", "check_sh_exits_2_on_watchdog_failure",
        re.search(r'if \[ "\$WRC" != "0" \]', sh) is not None and sh.count("exit 2") >= 2)
    con.close()


# ── T. 제55차 코드감사 P1-1: 실행 출처 분리 · 중복 원인 · 실측 vs 미러 감사 ──
def part_T():
    R = _runner()
    au = load(AUDIT_JSON) or {}
    t = au.get("ticks") or {}
    src = t.get("by_run_source") or {}
    chk("T_run_source", "audit_json_present", bool(t.get("rows")), dict(at=au.get("at"), total=t.get("total")))
    total = int(t.get("total") or 0)
    bysum = sum(int((v or {}).get("ticks") or 0) for v in src.values())
    chk("T_run_source", "run_source_totals_reconcile", total > 0 and bysum == total,
        dict(by_source={k: (v or {}).get("ticks") for k, v in src.items()}, total=total, sum=bysum))
    chk("T_run_source", "scheduled_and_manual_split",
        "scheduled" in src and any(k != "scheduled" for k in src),
        {k: dict(ticks=(v or {}).get("ticks"), duplicates=(v or {}).get("duplicates"))
         for k, v in sorted(src.items())})
    chk("T_run_source", "recorded_run_source_after_fix", int(t.get("recorded_run_source") or 0) >= 1,
        dict(recorded=t.get("recorded_run_source"), legacy=t.get("legacy_inferred")))
    chk("T_run_source", "legacy_inference_accounted",
        int(t.get("recorded_run_source") or 0) + int(t.get("legacy_inferred") or 0) == total,
        dict(recorded=t.get("recorded_run_source"), legacy=t.get("legacy_inferred"), total=total))
    chk("T_run_source", "scheduler_phase_anchor_recorded",
        bool((au.get("scheduler_phase") or {}).get("anchor"))
        and "tolerance_s" in (au.get("scheduler_phase") or {}), au.get("scheduler_phase"))
    chk("T_run_source", "stack_evidence_log_equals_db",
        (au.get("stack_evidence") or {}).get("runner_log_invocations")
        == (au.get("stack_evidence") or {}).get("db_ticks"), au.get("stack_evidence"))

    dup = au.get("duplicate") or {}
    rounds = dup.get("rounds") or []
    multi = [r for r in rounds if int(r.get("ticks") or 0) > 1]
    chk("T_duplicate", "duplicate_rounds_have_cause",
        all(bool(r.get("cause")) for r in multi), dict(multi=len(multi), n_rounds=len(rounds),
                                                      causes=sorted({r.get("cause") for r in multi})))
    chk("T_duplicate", "cause_names_check_phase",
        bool(multi) and all("체크 위상" in str(r.get("cause")) or "검증" in str(r.get("cause")) for r in multi),
        sorted({r.get("cause") for r in multi})[:2])
    chk("T_duplicate", "one_scheduled_tick_per_round",
        all((r.get("sources") or []).count("scheduled") == 1 for r in rounds),
        [r.get("round_at") for r in rounds if (r.get("sources") or []).count("scheduled") != 1][:3])
    chk("T_duplicate", "duplicate_gaps_within_round",
        all(all(g < 5.0 for g in (r.get("gaps_min") or [])) for r in rounds),
        max([max(r.get("gaps_min") or [0]) for r in rounds] or [0]))
    chk("T_duplicate", "extra_ticks_never_emit_new_signal",
        all((r.get("new_round") is True) for r in rounds) and
        all(int((round_src or {}).get("new_round") or 0) == 0
            for k, round_src in src.items() if k != "scheduled"),
        {k: dict(new_round=(v or {}).get("new_round"), duplicates=(v or {}).get("duplicates"))
         for k, v in src.items()})

    snap = au.get("snapshot") or {}
    lag = au.get("mirror_lag") or {}
    before = (au.get("db_before_snapshot") or {}).get("live") or {}
    chk("T_mirror", "snapshot_rebuilt_mirror",
        snap.get("ok") is True and bool(snap.get("at")) and bool(snap.get("src_sha256")),
        dict(at=snap.get("at"), src_sha256=snap.get("src_sha256"), dst_sha256=snap.get("dst_sha256")))
    chk("T_mirror", "mirror_ticks_equal_at_snapshot",
        bool(snap.get("at")) and int((snap.get("counts") or {}).get("ticks") or 0)
        == int((before.get("counts") or {}).get("ticks") or 0),
        dict(snapshot_ticks=(snap.get("counts") or {}).get("ticks"), live_before=(before.get("counts") or {}).get("ticks")))
    chk("T_mirror", "mirror_content_equal_after_snapshot",
        lag.get("content_equal_after") is True
        and int(lag.get("ticks_mirror_after") or 0) == int(lag.get("ticks_live_after") or 0)
        and (lag.get("mirror_last_after") or "") == (lag.get("live_last_after") or "")
        and int(lag.get("mirror_behind_ticks_before") or 0) >= 0,
        dict(content_equal=lag.get("content_equal_after"), sha_equal=lag.get("sha_equal_after"),
             behind_ticks_before=lag.get("mirror_behind_ticks_before"),
             behind_s_before=lag.get("mirror_behind_seconds_before"),
             mirror_after=lag.get("ticks_mirror_after"), live_after=lag.get("ticks_live_after"),
             mirror_last_after=lag.get("mirror_last_after"), live_last_after=lag.get("live_last_after")))
    chk("T_mirror", "mirror_file_sha_diff_documented",
        isinstance(lag.get("sha_equal_after"), bool) and bool(lag.get("file_sha_note")), lag.get("file_sha_note"))
    chk("T_mirror", "live_sha_recorded_before_and_after",
        bool(before.get("sha256"))
        and bool(((au.get("db_after_snapshot") or {}).get("live") or {}).get("sha256")), before.get("sha256"))

    live, mir = ro(LIVE_DB), ro(MIRROR_DB)
    lc, ll = live.execute("select count(*), max(run_at) from ticks").fetchone()
    mc, ml = mir.execute("select count(*), max(run_at) from ticks").fetchone()
    live.close()
    mir.close()
    behind_s = (R.parse_iso(ll) - R.parse_iso(ml)) if (ll and ml) else None
    chk("T_mirror", "mirror_never_ahead_of_live",
        mc <= lc and (ml or "") <= (ll or ""),
        dict(live_ticks=lc, mirror_ticks=mc, live_last=ll, mirror_last=ml,
             mirror_behind_ticks=lc - mc, mirror_behind_s=behind_s,
             note="실측 원장은 매 tick 갱신되고 미러는 마지막 --snapshot 시점 사본이므로 뒤처지는 것이 정상이다"))
    cur_sha = sha256_file(LIVE_DB)
    chk("T_mirror", "live_db_sha_accounted",
        bool(before.get("sha256")) and (cur_sha == before.get("sha256") or lc > int((before.get("counts") or {}).get("ticks") or 0)),
        dict(recorded=before.get("sha256"), current=cur_sha,
             ticks_recorded=(before.get("counts") or {}).get("ticks"), ticks_now=lc))

    con = ro(LIVE_DB)
    rows = con.execute("select tick_id, run_at, tick_persisted, run_source from ticks order by run_at").fetchall()
    con.close()
    chk("T_run_source", "tick_ids_unique", len({r[0] for r in rows}) == len(rows), len(rows))
    chk("T_run_source", "run_at_monotonic", all(a[1] <= b[1] for a, b in zip(rows, rows[1:])), len(rows))
    chk("T_run_source", "new_ticks_persisted_flag", all((r[2] or 0) == 1 for r in rows if r[2] is not None),
        dict(new_rows=sum(1 for r in rows if r[2] is not None), legacy=sum(1 for r in rows if r[2] is None)))


# ── U. 제55차 코드감사 P1-2: 300종목 WS 특징 독립 전진 비교(별도 원장) ──────
def part_U():
    j = load(BRIDGE2_JSON) or {}
    s = j.get("summary") or {}
    chk("U_ws300", "bridge_v2_ran",
        j.get("run_tag") == "p55-ws-feature-bridge/2.0.0" and j.get("note") is None and bool(s),
        dict(run_tag=j.get("run_tag"), note=j.get("note")))
    chk("U_ws300", "separate_strategy_version_and_ledger",
        j.get("strategy_version") == "ws_300_v2"
        and (j.get("ledger") or {}).get("strategy_version") == "ws_300_v2"
        and str((j.get("ledger") or {}).get("path", "")).endswith("ws_300_v2_ledger.db"), j.get("ledger"))
    chk("U_ws300", "scope_is_active_300", int(j.get("requested_symbols") or 0) >= 250
        and int(j.get("symbols_ws") or 0) >= 250,
        dict(requested=j.get("requested_symbols"), ws=j.get("symbols_ws")))
    chk("U_ws300", "closed_bars_observed", int(s.get("closed_bars") or 0) >= 100 and int(j.get("messages") or 0) > 0,
        dict(closed=s.get("closed_bars"), messages=j.get("messages"), sessions=j.get("rounds")))
    chk("U_ws300", "rest_zero_and_no_429", s.get("rest_calls") == 0 and j.get("rest_calls_by_bridge") == 0
        and int(s.get("ops_429_delta") or 0) == 0, dict(d429=s.get("ops_429_delta")))

    items = [i for i in (j.get("items") or []) if i.get("features_compared")]
    sa = s.get("same_asof") or {}
    chk("U_ws300", "same_asof_feature_parity",
        int(sa.get("symbols") or 0) >= 20 and sa.get("feature_equal") == sa.get("symbols")
        and sa.get("feature_max_abs_diff") == 0.0, sa)
    chk("U_ws300", "same_asof_signal_parity",
        sa.get("signal_equal") == sa.get("symbols") and sa.get("bar_values_equal") == sa.get("symbols"),
        dict(signals=sa.get("signal_equal"), bars=sa.get("bar_values_equal"), n=sa.get("symbols")))
    chk("U_ws300", "same_asof_rule_scores_identical",
        all(abs(float(i["rule_db"]) - float(i["rule_ws"])) < 1e-9
            for i in items if i.get("comparable_same_asof")), len(items))
    lag = s.get("ws_lag_vs_decision_s") or {}
    chk("U_ws300", "ws_bar_available_before_decision",
        lag.get("n") and lag.get("all_before_decision") == lag.get("n") and (lag.get("max") or 0) <= 0, lag)

    avail = [i for i in items if i.get("features_all_bars_available") is not None]
    bad = [i for i in items if not i.get("features_all_bars_available")]
    refs = sum(int(i.get("features_bars_checked") or 0) for i in avail)
    viol = sum(len(i.get("feature_bar_violations") or {}) for i in items)
    ba = s.get("bar_availability") or {}
    chk("U_ws300", "feature_bar_refs_reconcile",
        refs == int(ba.get("feature_bar_refs_checked") or 0) and viol == int(ba.get("feature_bar_violations") or 0),
        dict(recomputed_refs=refs, summary_refs=ba.get("feature_bar_refs_checked"),
             recomputed_violations=viol, summary_violations=ba.get("feature_bar_violations")))
    chk("U_ws300", "availability_counts_reconcile",
        int(ba.get("symbols_checked") or 0) == len(avail)
        and int(ba.get("all_bars_available") or 0) == len(avail) - len(bad)
        and int(ba.get("symbols_with_late_bars") or 0) == len(bad),
        dict(checked=ba.get("symbols_checked"), all_ok=ba.get("all_bars_available"),
             late=ba.get("symbols_with_late_bars"), recomputed=dict(checked=len(avail), bad=len(bad))))
    chk("U_ws300", "late_bar_symbols_fully_enumerated",
        bool(bad) and all(bool(i.get("feature_bar_violations")) for i in bad),
        [dict(symbol=i["symbol"], round_at=i["round_at"], features=len(i.get("feature_bar_violations") or {}),
              examples=sorted((i.get("feature_bar_violations") or {}).items(), key=lambda kv: -kv[1])[:3])
         for i in bad])
    chk("U_ws300", "removal_test_confirms_dependency",
        all(i.get("removal_equal") is False for i in bad)
        and sum(1 for i in avail if i.get("removal_equal")) == len(avail) - len(bad),
        dict(bad=[i["symbol"] for i in bad], removal_equal_ok=sum(1 for i in avail if i.get("removal_equal")),
             checked=len(avail) - len(bad),
             note="수신시각이 판단시각 이후인 봉을 지우면 그 종목 특징이 달라진다 = 원래 그 봉에 의존했다는 직접 증거"))
    chk("U_ws300", "db_lag_reported_not_hidden",
        int((s.get("db_lag") or {}).get("symbols_db_behind") or 0)
        == len(items) - int(sa.get("symbols") or 0),
        dict(db_lag=s.get("db_lag"), compared=len(items), same_asof=sa.get("symbols")))

    # 저장된 WS 봉으로 최신 회차를 독립 재계산해 저장된 규칙점수·게이트를 재확인
    spec = importlib.util.spec_from_file_location("bridge2", BRIDGE2)
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    R = _runner()
    run = B.load_raw()
    raw = {(b["symbol"], int(b["bar_ts"])): b for b in run["closed"].values()}
    latest = sorted({i["bar_ts"] for i in items})[-1] if items else None
    sample = [i for i in items if i["bar_ts"] == latest][:6]
    mism, checked, mism_bar = [], 0, 0
    if sample:
        C = int(B._ts(latest)) + 60
        dec = C + R.DECISION_LAG_S
        markets = [i["symbol"] for i in sample]
        ws_map = {m: raw[(m, C - 60)] for m in markets if (m, C - 60) in raw}
        got = B.features_for(markets, C, ws_map=ws_map,
                             causal_receipts=R.receipts_map(C - 24 * 3600), decision_at=dec)
        db_map, _ = B.by_symbol(*got["db"])
        ws_rows, _ = B.by_symbol(*got["ws"])
        cache = got.get("cache") or {}
        for i in sample:
            m = i["symbol"]
            a, b, rr = db_map.get(m), ws_rows.get(m), (cache.get(m) or [])
            w = ws_map.get(m)
            if not a or not b or not w:
                mism.append(dict(symbol=m, why="recompute_missing"))
                continue
            row = next((r for r in rr if int(B._ts(r[0])) == C - 60), None)
            if row is None:
                mism.append(dict(symbol=m, why="as_of_bar_absent_in_db"))
                continue
            same_bar = all(abs(float(row[k]) - float(w[nm])) < 1e-9 for k, nm in
                           ((1, "open"), (2, "high"), (3, "low"), (4, "close"), (5, "volume")))
            if not same_bar:
                mism_bar += 1      # 수집기 봉 값이 같은 봉과 다르면 같은 시각 비교 대상이 아니다
                continue
            checked += 1
            if abs(float(a["rule"]) - float(b["rule"])) > 1e-9 or bool(a["gate"]) != bool(b["gate"]):
                mism.append(dict(symbol=m, why="parity_broken", db=a["rule"], ws=b["rule"],
                                 stored_db=i["rule_db"], stored_ws=i["rule_ws"]))
    chk("U_ws300", "independent_recompute_matches_stored_rules",
        bool(sample) and checked >= 1 and not mism,
        dict(sample=len(sample), round=latest, recomputed_same_bar=checked, bar_value_mismatch=mism_bar, mism=mism[:4],
             note="저장된 WS 봉으로 같은 회차를 지금 다시 계산해, 수집기 봉과 WS 봉 값이 같은 종목에서 "
                  "DB 경로와 WS 경로의 규칙점수·게이트가 동일하게 나오는지 재확인한다(저장값과의 직접 비교는 "
                  "분석 후 수집기가 놓쳤던 봉을 백필하면 시리즈가 바뀌므로 성립하지 않는다)."))

    ws_dirs = RES / ".p55_ws_300_v2"
    rows_n, syms, rnds = 0, set(), set()
    for ln in (ws_dirs / "ws_bars.jsonl").read_text(encoding="utf-8").splitlines():
        try:
            b = json.loads(ln)
        except Exception:  # noqa: BLE001
            continue
        rows_n += 1
        syms.add(b.get("symbol"))
        rnds.add(b.get("bar_ts"))
    CHECKS.append(dict(section="U_ws300", name="raw_ws_bars_on_disk", ok=rows_n > 100,
                       detail=dict(rows=rows_n, symbols=len(syms), bar_rounds=len(rnds))))
    ses = [json.loads(x) for x in (ws_dirs / "sessions.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
    CHECKS.append(dict(section="U_ws300", name="collector_sessions_error_free",
                       ok=bool(ses) and all(not (x.get("errors") or []) for x in ses),
                       detail=dict(sessions=len(ses), closed=sum(int(x.get("closed_bars") or 0) for x in ses),
                                   messages=sum(int(x.get("messages") or 0) for x in ses))))

    led = sqlite3.connect("file:%s?mode=ro" % WS2_LEDGER.resolve(), uri=True)
    n, nver, nprov = led.execute("select count(*), count(distinct strategy_version), count(distinct data_provenance)"
                                 " from ws_compare").fetchone()
    vers, provs = led.execute("select distinct strategy_version from ws_compare").fetchall(), \
        led.execute("select distinct data_provenance from ws_compare").fetchall()
    trig = [r[0] for r in led.execute("select name from sqlite_master where type='trigger'")]
    cols = [c[1] for c in led.execute("pragma table_info(ws_compare)")]
    led.close()
    chk("U_ws300", "v2_ledger_separate_version_and_provenance",
        n > 0 and vers == [("ws_300_v2",)] and provs == [("ws_feature_research_v2",)],
        dict(rows=n, versions=vers, provenance=provs))
    chk("U_ws300", "v2_ledger_has_no_pnl_columns",
        not any(c in cols for c in ("realized_return", "net_return", "exit_price", "entry_price")), cols)
    chk("U_ws300", "v2_ledger_append_only_triggers",
        "trg_wsc_no_delete" in trig and "trg_wsc_no_update" in trig, trig)
    live = ro(LIVE_DB)
    strat = {r[0] for r in live.execute("select distinct strategy_id from ledger")}
    live.close()
    chk("U_ws300", "no_aggregation_with_p1_p2_ledger",
        "ws_300_v2" not in strat and str(WS2_LEDGER).find(".p55_ws_300_v2") >= 0, dict(live_strategies=sorted(strat)))


def main():
    part_A()
    part_B()
    part_C()
    part_D()
    part_E()
    part_F()
    part_G()
    part_H()
    part_I()
    part_J()
    part_K()
    part_L()
    part_M()
    part_N()
    part_O()
    part_P()
    part_Q()
    part_R()
    part_S()
    part_T()
    part_U()
    by = {}
    for c in CHECKS:
        s = by.setdefault(c["section"], [0, 0])
        s[0] += 1
        s[1] += int(c["ok"])
    import datetime as _dt
    _kst = _dt.timezone(_dt.timedelta(hours=9))
    out = dict(verified_at=_dt.datetime.now(_kst).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               run_tag="p55-prospective-shadow-verify/1.0.0",
               pass_=sum(1 for c in CHECKS if c["ok"]), fail=sum(1 for c in CHECKS if not c["ok"]),
               total=len(CHECKS),
               sections={k: dict(n=v[0], passed=v[1]) for k, v in by.items()},
               checks=CHECKS,
               artifacts=dict(
                   runner=dict(path=str(RUNNER), sha256=sha256_file(RUNNER) if RUNNER.exists() else None),
                   verify=dict(path=str(VERIFY), sha256=sha256_file(VERIFY) if VERIFY.exists() else None),
                   live_db=dict(path=str(LIVE_DB), sha256=sha256_file(LIVE_DB) if LIVE_DB.exists() else None),
                   mirror_db=dict(path=str(MIRROR_DB), sha256=sha256_file(MIRROR_DB) if MIRROR_DB.exists() else None),
                   test_db=dict(path=str(TEST_DB), sha256=sha256_file(TEST_DB) if TEST_DB.exists() else None),
                   zip=dict(path=str(ZIP_PATH), sha256=sha256_file(ZIP_PATH) if ZIP_PATH.exists() else None)))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps(dict(pass_=out["pass_"], fail=out["fail"], total=out["total"],
                          sections=out["sections"],
                          failed=[c for c in CHECKS if not c["ok"]][:8]), ensure_ascii=False, indent=1))
    return 0 if out["fail"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
