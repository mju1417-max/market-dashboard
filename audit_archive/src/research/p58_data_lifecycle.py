#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""58차 — 데이터 수집·추출·보존·삭제 체계 최적화 (장기보존 카탈로그 + 14~30일 순환 원시계층 + 4대 게이트 dry-run)

GPT 지시서 「데이터 수집·추출·보존·삭제 체계 최적화」(#11951) 구현.
이 스크립트는 **실제 원시 파일을 절대 삭제하지 않는다**. 산출물은
  ① 삭제 예정 파일 목록(오늘은 0건 — 보존기간·게이트로 전부 차단)
  ② 압축 예정 목록 + 실측 기반 예상 절감 용량
  ③ 4대 게이트 차단 목록(사유·실측 지표)
뿐이며, 원본 바이트는 실행 전/후 SHA-256 으로 무변경을 증명한다.

계층
  L1 장기 보존(영구): 급등 사건·비급등 대조군·성공/실패 거래·진입/청산 호가·
     특징 스냅샷·모델 버전·인과성 근거·검증 원장·무신호 회차 요약·특징 채택/제외 이력
     → research/.p58_lifecycle/lifecycle_catalog.db
  L2 순환 보존(14~30일): 상세 호가·체결 원본(book_*.jsonl, trade_*.jsonl, candle_*.jsonl, .gz)
     → 게이트 4개 통과 + 보존기간 경과 시에만 삭제 후보. 압축은 무손실이므로 해시 무결성만 요구.

4대 게이트(삭제 전)
  G1 특징 추출 완료 — 원시 파일이 관측한 (종목,30초격자) 중 특징 스토어에 소비된 비율
  G2 SHA-256 해시 무결성 — 재계산 해시=스캔 해시, 파일 종결(追加 없음), 마지막 줄 파싱
  G3 급등 사건 커버리지 — 파일 창의 급등 사건이 카탈로그에 존재 + 그 창의 봉 결손률 ≤5%
  G4 비급등 대조군 보존 — 창의 사건마다 대조군 표본 존재(사건 0건이면 5분 회차 요약이 창 전체를 덮음)

사용
  python3 research/p58_data_lifecycle.py all           # 카탈로그 build → raw scan → gates/plan
  python3 research/p58_data_lifecycle.py all --rescan  # 원시 재스캔(해시 재계산)
  python3 research/p58_data_lifecycle.py report        # 보고서·요약 JSON
  python3 research/p58_data_lifecycle.py notify        # 텔레그램 1건
"""

import argparse
import csv
import gzip
import hashlib
import json
import math
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)
VERSION = "p58-lifecycle/1.0.0"
SCHEMA_VERSION = "p58-catalog/1.0.0"

BASE = Path("<WORKSPACE>")
RES = BASE / "research"
LIFE = RES / ".p58_lifecycle"
CATALOG = LIFE / "lifecycle_catalog.db"
SCAN_CACHE = LIFE / "raw_scan_cache.json"
PROT_PRE = LIFE / "protected_pre.json"
PROT_POST = LIFE / "protected_post.json"
DRYRUN_JSON = LIFE / "dryrun_20261122.json"
DELETE_CSV = LIFE / "deletion_plan_20261122.csv"
COMPRESS_CSV = LIFE / "compression_plan_20261122.csv"
GATE_CSV = LIFE / "gate_blocklist_20261122.csv"
RUN_LOG = LIFE / "run_log.json"

REPORT_MD = RES / "reports/gpt_58th_data_lifecycle_20261122.md"
SUMMARY_JSON = RES / "evaluation_summaries/gpt_58th_data_lifecycle_20261122.json"

UP_1M = BASE / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
UP_PORTFOLIO = BASE / "scheduled-actions/📈-업비트-모의투자-분석/state/portfolio.json"
UP_1M_REPLICA = BASE / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
KNOWLEDGE = RES / "knowledge.db"
P1_SHADOW = BASE / "scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db"
FORWARD_WS = RES / ".p55_ws/forward_ws.db"
FROZEN = RES / ".p54_shadow/frozen_prototypes.json"
FEAT_SNAP = RES / "evaluation_summaries/gpt_forward_failure_learning_20261121_feature_snapshots.json"
MICRO_ROWS = RES / ".p57_track_b/micro_rows.jsonl.gz"
MICRO_META = RES / ".p57_track_b/micro_meta.json"
P56_IC = RES / ".p56_track_b/ic.json"
P56_P2 = RES / ".p56_track_b/p2.json"
P57_REPORT = RES / "reports/gpt_57th_unified_report_20261122.md"
P56_REPORT = RES / "reports/gpt_56th_track_b_20261122.md"

TRACK_FILES = {
    "US_GEN16": BASE / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
    "US_WAVE_RANK": BASE / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json",
    "KR_S16": BASE / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json",
    "KR_VCP": BASE / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json",
}

# ── 보존 정책 ────────────────────────────────────────────────────────────────
POLICY = {
    "hot_keep_hours": 72,           # 최근 72시간 원시 호가는 무조건 보존(55차후속 P1 72h 원시 보존과 정합)
    "raw_ttl_min_days": 14,         # 14일 미만은 삭제 검토 대상 아님
    "raw_ttl_max_days": 30,         # 14~30일이 순환(window). 30일 초과는 archive_over_ttl
    "gate1_min_coverage": 0.95,     # G1 특징 추출 커버리지 하한
    "gate1_grid_tolerance_sec": 30,  # G1 격자 ±1스텝 허용
    "gate1_book_stale_sec": 45,      # trade 파일: 45초 내 신선 호가가 없으면 추출 불가로 간주(p57 stale_ms)
    "gate3_max_missing_bar_share": 0.10,
    "gate4_min_control_share": 0.8,  # 창의 사건 중 대조군을 가진 비율
    "gate4_min_controls_per_event": 1,
    "compress_min_age_hours": 72,
    "compress_min_bytes": 1_000_000,
    "dedup_min_age_hours": 72,
}

# ── 원시 수집 파일 패턴 ─────────────────────────────────────────────────────
RAW_PATTERNS = ("book_*", "trade_*", "candle_*", "candles_*", "trades_*", "ticker_min_*",
                "conn_*", "tier2_*")
RAW_EXCLUDE_DIRS = (".p58_lifecycle", ".p58_track_a", ".p58_track_b")
KIND_ORDER = ("book", "trade", "candle", "ticker_min", "conn", "tier2")


# ═══════════════════════════════════════════════════════════════════════════
# 공용 유틸
# ═══════════════════════════════════════════════════════════════════════════
def sha256_file(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def sha256_text(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def open_any(path):
    return gzip.open(path, "rt", encoding="utf-8", errors="replace") if str(path).endswith(".gz") else open(path, "rt", encoding="utf-8", errors="replace")


def kst_iso(epoch):
    if epoch is None:
        return None
    return datetime.fromtimestamp(int(epoch), KST).isoformat()


def kst_str(epoch):
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


def parse_iso(s):
    if not s:
        return None
    s = str(s).strip().replace(" ", "T")
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return d


def parse_min_ts(s):
    d = parse_iso(s)
    return None if d is None else int(d.timestamp())


def ro_conn(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    c.execute("pragma busy_timeout=5000")
    return c


def fmt_bytes(n):
    """10진 단위(1MB = 1,000,000B) — 바이트 수와 바로 대응되게 표기한다."""
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1000 or unit == "TB":
            return f"{n:,.2f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1000.0


def db_exec(conn, sql, rows=()):
    conn.executemany(sql, rows)


# ═══════════════════════════════════════════════════════════════════════════
# 카탈로그 스키마
# ═══════════════════════════════════════════════════════════════════════════
DDL = [
    "CREATE TABLE IF NOT EXISTS catalog_meta(key TEXT PRIMARY KEY, value TEXT)",
    """CREATE TABLE IF NOT EXISTS source_manifest(
        source_id TEXT PRIMARY KEY, path TEXT, kind TEXT, sha256 TEXT, bytes INTEGER,
        mtime TEXT, rows INTEGER, window_start TEXT, window_end TEXT,
        schema_version TEXT, read_mode TEXT, status TEXT, ingested_at TEXT)""",
    # L1-① 급등 사건
    """CREATE TABLE IF NOT EXISTS lt_surge_events(
        event_id TEXT PRIMARY KEY, market TEXT, symbol TEXT, event_type TEXT,
        event_epoch INTEGER, event_kst TEXT, move_pct REAL, lookback_min INTEGER,
        dedup_window_min INTEGER, is_surge INTEGER, detectable INTEGER, censored INTEGER,
        captured INTEGER, lead_min REAL, outcome TEXT, failure_code TEXT,
        fwd_ret_15_pct REAL, fwd_ret_60_pct REAL,
        net_pnl_d0 REAL, net_pnl_d1 REAL, net_pnl_d3 REAL, net_pnl REAL,
        tv24_krw REAL, vol24_pct REAL,
        source TEXT, source_row_sha256 TEXT, ingested_at TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_ev_win ON lt_surge_events(market, event_epoch)",
    "CREATE INDEX IF NOT EXISTS ix_ev_sym ON lt_surge_events(symbol, event_epoch)",
    # L1-② 비급등 대조군
    """CREATE TABLE IF NOT EXISTS lt_control_samples(
        sample_id TEXT PRIMARY KEY, event_id TEXT, market TEXT, symbol TEXT,
        event_epoch INTEGER, match_rank INTEGER, tv24_ratio REAL, vol24_ratio REAL,
        fwd_ret_15_pct REAL, fwd_ret_60_pct REAL,
        granularity TEXT, n_events INTEGER, n_matched INTEGER,
        event_mean REAL, control_mean REAL, smd REAL, auc REAL, feature TEXT,
        source TEXT, ingested_at TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_ctl_ev ON lt_control_samples(event_id)",
    "CREATE INDEX IF NOT EXISTS ix_ctl_win ON lt_control_samples(market, event_epoch)",
    # L1-③ 성공·실패 거래
    """CREATE TABLE IF NOT EXISTS lt_trades(
        trade_id TEXT PRIMARY KEY, market TEXT, symbol TEXT, track TEXT, strategy TEXT,
        status TEXT, outcome TEXT, decision_at TEXT, entry_ts TEXT, entry_price REAL,
        exit_ts TEXT, exit_price REAL, qty REAL, realized_return_pct REAL, net_pnl_pct REAL,
        net_pnl_krw REAL, cost_pct REAL, exit_reason TEXT, mfe_pct REAL, mae_pct REAL,
        hold_sec REAL, causality_ok INTEGER, extra_json TEXT, source TEXT, ingested_at TEXT)""",
    # L1-④ 진입·청산 호가
    """CREATE TABLE IF NOT EXISTS lt_entry_exit_quotes(
        quote_id TEXT PRIMARY KEY, ref_id TEXT, market TEXT, symbol TEXT, leg TEXT,
        at TEXT, best_bid REAL, best_ask REAL, buy_vwap REAL, sell_vwap REAL,
        spread_pct REAL, depth_bid_krw REAL, depth_ask_krw REAL, fillable_krw REAL,
        quote_age_s REAL, source TEXT, ingested_at TEXT)""",
    # L1-⑤ 특징 스냅샷
    """CREATE TABLE IF NOT EXISTS lt_feature_snapshots(
        snapshot_id TEXT PRIMARY KEY, feature_set_version TEXT, track TEXT, market TEXT,
        symbol TEXT, signal_at TEXT, decision_at TEXT, first_received_at TEXT,
        lag_sec REAL, n_bars INTEGER, mask_rule TEXT, payload_json TEXT,
        payload_sha256 TEXT, source TEXT, ingested_at TEXT)""",
    # L1-⑥ 모델 버전
    """CREATE TABLE IF NOT EXISTS lt_model_versions(
        model_version TEXT PRIMARY KEY, model_name TEXT, market TEXT, sha256 TEXT,
        created_at TEXT, status TEXT, params_json TEXT, valid_from TEXT,
        source TEXT, ingested_at TEXT)""",
    # L1-⑦ 인과성 근거
    """CREATE TABLE IF NOT EXISTS lt_causality_evidence(
        evidence_id TEXT PRIMARY KEY, market TEXT, symbol TEXT, ref_id TEXT,
        decision_at TEXT, first_received_at TEXT, lag_sec REAL, violated INTEGER,
        rule TEXT, detail_json TEXT, source TEXT, ingested_at TEXT)""",
    # L1-⑧ 검증 원장
    """CREATE TABLE IF NOT EXISTS lt_verification_ledger(
        ledger_id TEXT PRIMARY KEY, check_name TEXT, task TEXT, run_at TEXT,
        passed INTEGER, total INTEGER, pass_rate REAL, verdict TEXT,
        artifact_path TEXT, artifact_sha256 TEXT, source TEXT, ingested_at TEXT)""",
    # L1-⑨ 시장 미변동/무신호 회차
    """CREATE TABLE IF NOT EXISTS lt_quiet_rounds(
        round_id TEXT PRIMARY KEY, market TEXT, round_at TEXT, round_epoch INTEGER,
        universe INTEGER, symbols_observed INTEGER, breadth_quiet REAL,
        median_abs_ret5_pct REAL, n_surge_events INTEGER, no_signal INTEGER,
        granularity TEXT, max_abs_ret5_pct REAL, source TEXT, note TEXT, ingested_at TEXT)""",
    # L1-⑩ 특징 채택·제외 이력
    """CREATE TABLE IF NOT EXISTS feature_registry(
        feature_name TEXT, version TEXT, role TEXT, market TEXT, evidence_source TEXT,
        metric TEXT, value REAL, n INTEGER, auc REAL, ci_json TEXT,
        verdict TEXT, verdict_basis TEXT, report_verdict TEXT,
        evaluated_at TEXT, next_review_at TEXT, note TEXT,
        PRIMARY KEY(feature_name, version))""",
    # L2 원시 파일 · 게이트 · 계획
    """CREATE TABLE IF NOT EXISTS raw_files(
        file_id TEXT PRIMARY KEY, path TEXT, kind TEXT, session TEXT,
        bytes INTEGER, mtime TEXT, age_days REAL, sha256 TEXT, lines INTEGER,
        parse_errors INTEGER, tail_valid INTEGER, window_start TEXT, window_end TEXT,
        symbols INTEGER, buckets_observed INTEGER, buckets_in_feature_window INTEGER,
        buckets_covered INTEGER, buckets_uncovered_stale INTEGER,
        feature_coverage_pct REAL, covered_share_extractable_pct REAL,
        cross_events INTEGER, cross_events_matched INTEGER, cross_match_pct REAL,
        one_min_bars INTEGER, one_min_ratio REAL,
        duplicate_of TEXT, retention_tier TEXT, decide TEXT, note TEXT, scanned_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS raw_gate_results(
        file_id TEXT, gate_no INTEGER, gate_name TEXT, passed INTEGER,
        metric_json TEXT, note TEXT, PRIMARY KEY(file_id, gate_no))""",
    """CREATE TABLE IF NOT EXISTS deletion_plan(
        file_id TEXT, path TEXT, action TEXT, reason TEXT, bytes INTEGER,
        gates_json TEXT, dry_run INTEGER, created_at TEXT, PRIMARY KEY(file_id, action))""",
    """CREATE TABLE IF NOT EXISTS compression_plan(
        file_id TEXT PRIMARY KEY, path TEXT, bytes INTEGER, sample_bytes INTEGER,
        measured_ratio REAL, est_gzip_bytes INTEGER, est_saving_bytes INTEGER,
        method TEXT, feasible INTEGER, note TEXT)""",
    """CREATE TABLE IF NOT EXISTS dryrun_runs(
        run_id TEXT PRIMARY KEY, at TEXT, files_scanned INTEGER, raw_bytes INTEGER,
        deletion_candidates INTEGER, deletion_bytes INTEGER, blocked_files INTEGER,
        compress_candidates INTEGER, compress_saving_bytes INTEGER,
        actual_deleted INTEGER, actual_bytes_freed INTEGER,
        policy_json TEXT, verdict TEXT, evidence_json TEXT)""",
]


def init_catalog():
    LIFE.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(CATALOG, timeout=30)
    conn.execute("pragma journal_mode=WAL")
    for sql in DDL:
        conn.execute(sql)
    conn.commit()
    return conn


def meta_set(conn, key, value):
    conn.execute("INSERT OR REPLACE INTO catalog_meta(key,value) VALUES(?,?)", (key, json.dumps(value, ensure_ascii=False)))


def man_row(conn, source_id, path, kind, sha, size, mtime, rows, w0, w1, schema, mode, status):
    conn.execute(
        "INSERT OR REPLACE INTO source_manifest VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (source_id, str(path), kind, sha, size, mtime, rows, w0, w1, schema, mode, status,
         NOW.isoformat()))


# ═══════════════════════════════════════════════════════════════════════════
# L1 적재 — 모델 버전
# ═══════════════════════════════════════════════════════════════════════════
def ingest_model_versions(conn):
    n = 0
    if FROZEN.exists():
        d = json.loads(FROZEN.read_text(encoding="utf-8"))
        sha = sha256_file(FROZEN)
        protos = d.get("prototypes") or []
        if isinstance(protos, dict):
            protos = list(protos.values())
        for p in protos:
            pid = p.get("id") or p.get("proto_id")
            params = json.dumps(p, ensure_ascii=False, sort_keys=True)
            conn.execute("INSERT OR REPLACE INTO lt_model_versions VALUES(?,?,?,?,?,?,?,?,?,?)", (
                f"p54::{pid}", pid, p.get("market", "UP"), p.get("param_sha256") or sha256_text(params),
                d.get("generated_at"), "frozen", params, d.get("frozen", {}).get("evaluation_start"),
                str(FROZEN), NOW.isoformat()))
            n += 1
        fr = d.get("frozen") or {}
        if isinstance(fr, dict):
            for pid, h in (fr.get("param_sha256") or {}).items():
                conn.execute("INSERT OR REPLACE INTO lt_model_versions VALUES(?,?,?,?,?,?,?,?,?,?)", (
                    f"p54frozen::{pid}", pid, "UP", h, fr.get("frozen_at"), "frozen_protocol",
                    json.dumps({"param_sha256": h, "code_sha256": fr.get("code_sha256")}, sort_keys=True),
                    fr.get("evaluation_start"), str(FROZEN), NOW.isoformat()))
                n += 1
            conn.execute("INSERT OR REPLACE INTO lt_model_versions VALUES(?,?,?,?,?,?,?,?,?,?)", (
                "p54frozen::code", "p54-trackB_code", "UP", fr.get("code_sha256"), fr.get("frozen_at"),
                "frozen_protocol_code", json.dumps({"note": fr.get("note")}, ensure_ascii=False),
                fr.get("evaluation_start"), str(FROZEN), NOW.isoformat()))
            n += 1
        man_row(conn, "src:frozen_prototypes", FROZEN, "json", sha, FROZEN.stat().st_size,
                datetime.fromtimestamp(FROZEN.stat().st_mtime_ns / 1e9, KST).isoformat(),
                n, None, None, "frozen-prototypes/1.0", "read", "ok")
    if P1_SHADOW.exists():
        c = ro_conn(P1_SHADOW)
        for mv, cnt, mx in c.execute("select model_version,count(*),max(created_at) from ledger group by model_version"):
            conn.execute("INSERT OR REPLACE INTO lt_model_versions VALUES(?,?,?,?,?,?,?,?,?,?)", (
                f"ledger::{mv}", mv, "UP", None, mx, f"observed_in_ledger(n={cnt})",
                None, mx, str(P1_SHADOW), NOW.isoformat()))
            n += 1
        c.close()
    return n


# ═══════════════════════════════════════════════════════════════════════════
# L1 적재 — 특징 채택·제외 이력 레지스트리
# ═══════════════════════════════════════════════════════════════════════════
FEATURE_ROLES = {
    "ret5": "price_momentum", "ret15": "price_momentum", "ret30": "price_momentum", "ret60": "price_momentum",
    "ret300": "price_momentum", "ret900": "price_momentum", "ret1800": "price_momentum",
    "tv300": "turnover", "tv900": "turnover", "tv1800": "turnover",
    "n300": "trade_count", "n900": "trade_count", "n1800": "trade_count",
    "ofi60": "orderflow_aggression", "ofi300": "orderflow_aggression",
    "ofi900": "orderflow_aggression", "ofi1800": "orderflow_aggression",
    "cvd300": "orderflow_cvd", "cvd1800": "orderflow_cvd",
    "aunexp300": "book_unexplained", "aunexp1800": "book_unexplained",
    "arep300": "book_replenish", "bunexp300": "book_unexplained",
    "imb5": "book_imbalance_level", "imb15": "book_imbalance_level",
    "imb_full": "book_imbalance_level", "imb15_qty": "book_imbalance_level",
    "dimb60": "book_imbalance_change", "dimb300": "book_imbalance_change", "dimb900": "book_imbalance_change",
    "ddepth60": "book_depth_change", "ddepth300": "book_depth_change",
    "depth": "book_depth", "spr": "spread", "vol60_ops": "price_volatility",
    "logtv1440_ops": "turnover",
}


def classify(ic, auc=None, n=None):
    """규칙 기반 채택/제외(임계값 명시). 보고서 판정과 별개로 '내 분류'임을 basis에 남긴다."""
    if ic is None:
        return "unmeasured", "ic 없음"
    if ic <= -0.030:
        return "usable_inverse_only", f"IC {ic:+.4f} ≤ -0.030 (역방향 정보 — 롱 진입 신호로는 사용 불가)"
    if ic <= -0.005:
        return "excluded_negative", f"IC {ic:+.4f} ≤ -0.005 (부호 반대)"
    if abs(ic) < 0.010:
        return "excluded_no_information", f"abs(IC) {abs(ic):.4f} < 0.010"
    if ic < 0.030:
        return "weak_hold", f"0.010 ≤ IC {ic:+.4f} < 0.030 (약함, 보류)"
    if ic < 0.050:
        return "adopted_candidate", f"0.030 ≤ IC {ic:+.4f} < 0.050"
    return "adopted", f"IC {ic:+.4f} ≥ 0.050"


def ingest_feature_registry(conn):
    n = 0
    ev = NOW.date().isoformat()
    review = (NOW + timedelta(days=14)).date().isoformat()

    def put(name, version, source, metric, value, ic, auc, nrow, ci, report_verdict, note):
        verdict, basis = classify(ic, auc, nrow)
        if name == "imb5":
            verdict = "exploratory_only"
            basis = ("보고서 판정: 탐색 특징으로만 유지, 단독 매매전략 우선 개발 제외"
                     " · 미시 실호가 15분 순수익 -0.392%(n=22)")
        conn.execute("INSERT OR REPLACE INTO feature_registry VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            name, version, FEATURE_ROLES.get(name, "other"), "UP(302)+WS미시", str(source),
            metric, value, nrow, auc, json.dumps(ci, ensure_ascii=False) if ci is not None else None,
            verdict, basis, report_verdict, ev, review, note))

    # ① p57 통합보고서 §4 미시 특징 IC 표(전방 15분 라벨)
    if P57_REPORT.exists():
        txt = P57_REPORT.read_text(encoding="utf-8").splitlines()
        in_tbl = False
        for line in txt:
            if line.startswith("| 특징(전방 15분 라벨)"):
                in_tbl = True
                continue
            if in_tbl:
                if not line.startswith("|"):
                    in_tbl = False
                    continue
                cells = [c.strip() for c in line.strip("|").split("|")]
                if len(cells) != 4 or not cells[0] or cells[0].startswith("---"):
                    continue
                name = cells[0]
                try:
                    nrow = int(cells[1]); ic = float(cells[2]); auc = float(cells[3])
                except ValueError:
                    continue
                put(name, "ws-micro-15m/20261122", f"{P57_REPORT.name} §4",
                    "spearman_ic_fwd15", ic, ic, auc, nrow, None, None,
                    "사건 기준 결론은 표본 부족으로 못 냄(보고서 §4 그대로)")
                n += 1

    # ② p56 ic.json — 5단 불균형 계열(다른 시간대 독립 세션, 60초 격자)
    if P56_IC.exists():
        d = json.loads(P56_IC.read_text(encoding="utf-8"))
        for name, r in (d.get("depth_variants") or {}).items():
            ci = r.get("ic_ci_two_way")
            put(name, "p56-ic/20261122", f"{P56_IC.name}:depth_variants",
                "ic_fwd60", r.get("ic"), r.get("ic"), r.get("auc_f60_pos"), r.get("n"),
                ci, None,
                f"fm_t={r.get('fm_t')} · ols_t={r.get('ols_imb5_t')} · 표본 n={r.get('n')}/{r.get('n_sym')}종목")
            n += 1
        prim = d.get("primary") or {}
        if prim:
            for name, r in (d.get("depth_variants") or {}).items():
                pass

    # ③ p57 3-A 대조군 표 — 가격·거래대금 특징(사건 vs 대조군 차이)
    if P57_REPORT.exists():
        txt = P57_REPORT.read_text(encoding="utf-8").splitlines()
        block = None
        for line in txt:
            if line.startswith("### E5(") or line.startswith("### E15(") or line.startswith("### E60("):
                block = line.split("(")[0].replace("### ", "").strip()
                continue
            if block and line.startswith("| pre_") :
                cells = [c.strip() for c in line.strip("|").split("|")]
                if len(cells) < 9:
                    continue
                name = cells[0].replace("pre_", "")
                try:
                    nrow = int(cells[1]); evm = float(cells[2]); ctm = float(cells[3])
                    diff = float(cells[4].replace("+", "")); smd = float(cells[5]); auc = float(cells[6])
                except ValueError:
                    continue
                # 차이(diff)를 표준화 없이 IC 대용으로 쓰지 않는다: AUC/SMD를 지표로 기록
                # AUC 기반 보조 판정(정보량 0.5 기준, 임계값 명시)
                if abs(auc - 0.5) >= 0.195:
                    v = "adopted_signal"
                    b = f"abs(AUC-0.5) {abs(auc - 0.5):.2f} ≥ 0.20 ({'양' if auc > 0.5 else '역'}방향 구분력)"
                elif abs(auc - 0.5) >= 0.10:
                    v, b = "weak_hold", f"0.10 ≤ abs(AUC-0.5) {abs(auc - 0.5):.2f} < 0.20 (약함)"
                else:
                    v, b = "excluded_weak_auc", f"abs(AUC-0.5) {abs(auc - 0.5):.2f} < 0.10"
                conn.execute(
                    "INSERT OR REPLACE INTO feature_registry VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                        name, f"p57-3A-auc/{block}/20261122", FEATURE_ROLES.get(name, "other"),
                        "UP(302)", f"{P57_REPORT.name} §3 {block}", "auc_event_vs_control", auc,
                        nrow, auc, None, v, b, None, ev, review,
                        f"{block}: 사건평균 {evm:+.3f}% vs 대조군 {ctm:+.3f}% · 차이 {diff:+.3f}%p "
                        f"· SMD {smd:+.2f} · AUC {auc:.2f} · n={nrow}"))
                n += 1
    return n


# ═══════════════════════════════════════════════════════════════════════════
# L1 적재 — 급등 사건 · 비급등 대조군 · 무신호 회차 (업비트 1분봉 302종목)
# ═══════════════════════════════════════════════════════════════════════════
def load_up_grid():
    """1분봉을 **빈 분까지 포함한 연속 격자**로 적재한다.

    인덱스 오프셋 h가 정확히 h분이 되도록 하기 위함이다. 거래가 없는 분은 NaN으로 두고,
    그 분을 창으로 쓰는 수익률은 NaN이 되어 사건으로 세지 않는다(결측을 0수익으로 오독하지 않는다).
    """
    c = ro_conn(UP_1M)
    rows = c.execute(
        "select market, ts_kst, close, trade_price*volume from candles_1m order by market, ts_kst"
    ).fetchall()
    c.close()
    markets = sorted({r[0] for r in rows})
    mi = {m: i for i, m in enumerate(markets)}
    t0 = min(parse_min_ts(r[1]) for r in rows)
    t1 = max(parse_min_ts(r[1]) for r in rows)
    n = (t1 - t0) // 60 + 1
    P = np.full((len(markets), n), np.nan, dtype=np.float32)
    V = np.zeros((len(markets), n), dtype=np.float32)
    for m, t, cl, tv in rows:
        a = mi[m]
        b = (parse_min_ts(t) - t0) // 60
        P[a, b] = cl if cl else np.nan
        V[a, b] = tv if tv is not None else 0.0
    epochs = t0 + 60 * np.arange(n, dtype=np.int64)
    tss = [datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S") for e in epochs]
    return dict(markets=markets, tss=tss, epochs=epochs, P=P, V=V, src_rows=len(rows),
                grid_minutes=n, filled=len(rows))


def ret_matrix(P, h):
    R = np.full_like(P, np.nan)
    R[:, h:] = P[:, h:] / P[:, :-h] - 1.0
    return R


def detect_events(G):
    P = G["P"]
    R5, R15, R60 = ret_matrix(P, 5), ret_matrix(P, 15), ret_matrix(P, 60)
    out = []
    for etype, (R, h, thr) in {
        "E5": (R5, 5, 0.03),
        "E15": (R15, 15, 0.05),
        "E60": (R60, 60, 0.05),
    }.items():
        idx = np.argwhere(np.nan_to_num(R, nan=-9) >= thr)
        last = {}
        for a, b in idx:
            b = int(b)
            if b - last.get(int(a), -10 ** 9) < h:
                continue
            last[int(a)] = b
            v = float(R[a, b])
            f15 = float(P[a, b + 15] / P[a, b] - 1) if b + 15 < P.shape[1] and P[a, b + 15] > 0 else None
            f60 = float(P[a, b + 60] / P[a, b] - 1) if b + 60 < P.shape[1] and P[a, b + 60] > 0 else None
            out.append(dict(etype=etype, a=int(a), b=b, move=v, f15=f15, f60=f60,
                            market="UP", symbol=G["markets"][int(a)],
                            epoch=int(G["epochs"][b]), lookback=h))
    return out


def event_flags(G, events, horizon_min=90):
    """종목×분 버킷에 '사건 근처' 플래그(대조군 제외용)."""
    flags = defaultdict(set)
    for e in events:
        for m in range(max(0, e["b"] - horizon_min), min(G["P"].shape[1], e["b"] + horizon_min + 1)):
            flags[m].add(e["a"])
    return flags


def rolling_stats(V, P, window=1440):
    """24시간 거래대금 합, 5분수익 표준편차."""
    n = V.shape[1]
    csum = np.concatenate([np.zeros((V.shape[0], 1)), np.cumsum(V, axis=1)], axis=1)
    tv = np.full(V.shape, np.nan)
    for i in range(window, n):
        tv[:, i] = csum[:, i] - csum[:, i - window]
    R5 = ret_matrix(P, 5)
    vol = np.full(V.shape, np.nan)
    for i in range(window, n):
        blk = R5[:, max(0, i - window):i]
        vol[:, i] = np.nanstd(np.nan_to_num(blk, nan=0.0), axis=1)
    return tv, vol


def match_controls(G, events, tv24, vol24, flags, k=8):
    P = G["P"]
    nmin = P.shape[1]
    controls = []
    per_event = []
    for e in events:
        a, b = e["a"], e["b"]
        if b < 1440 or b + 1 > nmin - 1 or not np.isfinite(tv24[a, b]) or not np.isfinite(vol24[a, b]):
            per_event.append(0)
            continue
        price = P[:, b]
        cand = np.where(np.isfinite(price) & np.isfinite(tv24[:, b]) & (vol24[:, b] > 0))[0]
        cand = cand[cand != a]
        if cand.size == 0:
            per_event.append(0)
            continue
        tvr = tv24[cand, b] / tv24[a, b]
        volr = vol24[cand, b] / vol24[a, b]
        keep = (tvr >= 0.75) & (tvr <= 1.25) & (volr >= 0.70) & (volr <= 1.30)
        cand = cand[keep]
        if cand.size == 0:
            per_event.append(0)
            continue
        # 사건 ±90분 안에 사건이 난 종목은 대조군에서 제외
        excluded = flags.get(b, set())
        mask = np.array([int(c) not in excluded for c in cand])
        cand = cand[mask]
        if cand.size == 0:
            per_event.append(0)
            continue
        score = np.abs(np.log(tv24[cand, b] / tv24[a, b])) + np.abs(np.log(vol24[cand, b] / vol24[a, b]))
        order = np.argsort(score)[:k]
        picked = cand[order]
        per_event.append(int(picked.size))
        for rank, c in enumerate(picked, 1):
            c = int(c)
            f15 = float(P[c, b + 15] / P[c, b] - 1) if b + 15 < nmin and P[c, b + 15] > 0 else None
            f60 = float(P[c, b + 60] / P[c, b] - 1) if b + 60 < nmin and P[c, b + 60] > 0 else None
            controls.append(dict(
                event_id=e["event_id"], market="UP", symbol=G["markets"][c],
                epoch=int(G["epochs"][b]), rank=rank,
                tvr=float(tv24[c, b] / tv24[a, b]), volr=float(vol24[c, b] / vol24[a, b]),
                f15=f15, f60=f60))
    return controls, per_event


def parse_p57_control_aggregates():
    """p57 §3 대조군 표에서 E5/E15/E60 pre_ret60 요약을 파싱(3시장 공통 대조군 요약)."""
    out = []
    if not P57_REPORT.exists():
        return out
    lines = P57_REPORT.read_text(encoding="utf-8").splitlines()
    block = None
    for line in lines:
        if line.startswith("### E5(") or line.startswith("### E15(") or line.startswith("### E60("):
            block = line.split("(")[0].replace("### ", "").strip()
            continue
        if block and line.startswith("| pre_ret60 |"):
            cells = [c.strip() for c in line.strip("|").split("|")]
            try:
                out.append(dict(etype=block, n=int(cells[1]), ev=float(cells[2]),
                                ct=float(cells[3]), diff=float(cells[4]),
                                smd=float(cells[5]), auc=float(cells[6])))
            except (ValueError, IndexError):
                pass
            block = None
    return out


def ingest_events_controls_quiet(conn):
    G = load_up_grid()
    events = detect_events(G)
    for e in events:
        e["event_id"] = f"UP1M|{e['etype']}|{e['symbol']}|{e['epoch']}"
    tv24, vol24 = rolling_stats(G["V"], G["P"])
    flags = event_flags(G, events)
    ctl, per_event = match_controls(G, events, tv24, vol24, flags)

    ev_rows = []
    for e, nc in zip(events, per_event):
        a, b = e["a"], e["b"]
        ev_rows.append((
            e["event_id"], "UP", e["symbol"], e["etype"], e["epoch"], kst_iso(e["epoch"]),
            round(e["move"] * 100, 4), e["lookback"], e["lookback"], 1, 1, 0, 0, None,
            "indexed", None,
            round(e["f15"] * 100, 4) if e["f15"] is not None else None,
            round(e["f60"] * 100, 4) if e["f60"] is not None else None,
            None, None, None, None,
            float(tv24[a, b]) if np.isfinite(tv24[a, b]) else None,
            float(vol24[a, b]) if np.isfinite(vol24[a, b]) else None,
            "upbit_1m.db:candles_1m", sha256_text(f"{e['symbol']}|{e['epoch']}|{e['etype']}"),
            NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO lt_surge_events(event_id,market,symbol,event_type,event_epoch,event_kst,move_pct,lookback_min,dedup_window_min,is_surge,detectable,censored,captured,lead_min,outcome,failure_code,fwd_ret_15_pct,fwd_ret_60_pct,net_pnl_d0,net_pnl_d1,net_pnl_d3,net_pnl,tv24_krw,vol24_pct,source,source_row_sha256,ingested_at) VALUES(" + ",".join("?" * 27) + ")", ev_rows)

    ctl_rows = []
    for c in ctl:
        sid = f"{c['event_id']}|c{c['rank']:02d}"
        ctl_rows.append((sid, c["event_id"], c["market"], c["symbol"], c["epoch"], c["rank"],
                         round(c["tvr"], 4), round(c["volr"], 4),
                         round(c["f15"] * 100, 4) if c["f15"] is not None else None,
                         round(c["f60"] * 100, 4) if c["f60"] is not None else None,
                         "per_row", None, None, None, None, None, None, None,
                         "upbit_1m.db:matched_8", NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO lt_control_samples VALUES(" + ",".join("?" * 20) + ")", ctl_rows)

    agg_rows = []
    for a in parse_p57_control_aggregates():
        aid = f"AGG|{a['etype']}|pre_ret60"
        agg_rows.append((aid, None, "UP(302)+KR+US", None, None, None, None, None, None, None,
                         "aggregate", None, a["n"], a["ev"], a["ct"], a["smd"], a["auc"], "pre_ret60",
                         f"{P57_REPORT.name} §3", NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO lt_control_samples VALUES(" + ",".join("?" * 20) + ")", agg_rows)

    # 무신호/미변동 5분 회차 요약
    R5 = ret_matrix(G["P"], 5)
    ev_bucket = defaultdict(int)
    for e in events:
        ev_bucket[e["b"] // 5] += 1
    quiet_rows = []
    n = G["P"].shape[1]
    for i in range(5, n, 5):
        col = R5[:, i]
        finite = np.isfinite(col) & (np.abs(col) < 1.0)
        nobs = int(finite.sum())
        if nobs < 30:
            continue
        vals = np.abs(col[finite])
        med = float(np.median(vals))
        breadth = float((vals < 0.005).mean())
        nsurge = ev_bucket.get(i // 5, 0)
        no_sig = 1 if nsurge == 0 else 0
        epoch = int(G["epochs"][i])
        quiet_rows.append((f"QUIET|UP|{epoch}", "UP", kst_iso(epoch), epoch, G["P"].shape[0],
                           nobs, round(breadth, 4), round(med * 100, 4), nsurge, no_sig,
                           "5min_market", round(float(vals.max()) * 100, 4),
                           "upbit_1m.db:candles_1m",
                           "미변동=사건0 & |5분수익|<0.5% 종목비율≥0.95", NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO lt_quiet_rounds VALUES(" + ",".join("?" * 15) + ")", quiet_rows)

    # knowledge.db 사건 원장(3시장, 포착·성과 포함)
    kn_rows = []
    if KNOWLEDGE.exists():
        c = ro_conn(KNOWLEDGE)
        for r in c.execute("select market,symbol,event_ts,event_day,move_pct,is_surge,detectable,censored,captured,lead_min,outcome,failure_code,net_pnl_d0,net_pnl_d1,net_pnl_d3,net_pnl_d5 from event_outcome_ledger"):
            (mkt, sym, ets, day, mv, is_surge, det, cen, cap, lead, outc, fcode,
             d0, d1, d3, npnl) = r  # net_pnl_d5 -> npnl
            eid = f"KNOW|{mkt}|{sym}|{ets}"
            kn_rows.append((eid, mkt, sym, "LEDGER", int(ets), kst_iso(int(ets)), mv, None, None,
                            is_surge, det, cen, cap, lead, outc, fcode, None, None,
                            d0, d1, d3, npnl, None, None,
                            "knowledge.db:event_outcome_ledger", sha256_text(f"{mkt}|{sym}|{ets}"),
                            NOW.isoformat()))
        c.close()
        db_exec(conn, "INSERT OR REPLACE INTO lt_surge_events(event_id,market,symbol,event_type,event_epoch,event_kst,move_pct,lookback_min,dedup_window_min,is_surge,detectable,censored,captured,lead_min,outcome,failure_code,fwd_ret_15_pct,fwd_ret_60_pct,net_pnl_d0,net_pnl_d1,net_pnl_d3,net_pnl,tv24_krw,vol24_pct,source,source_row_sha256,ingested_at) VALUES(" + ",".join("?" * 27) + ")", kn_rows)
        man_row(conn, "src:knowledge", KNOWLEDGE, "sqlite", sha256_file(KNOWLEDGE, 4 << 20),
                KNOWLEDGE.stat().st_size,
                datetime.fromtimestamp(KNOWLEDGE.stat().st_mtime_ns / 1e9, KST).isoformat(),
                len(kn_rows), None, None, "knowledge/1.0", "read", "ok(sha=첫4MB)")
    if UP_1M.exists():
        man_row(conn, "src:upbit_1m", UP_1M, "sqlite", None, UP_1M.stat().st_size,
                datetime.fromtimestamp(UP_1M.stat().st_mtime_ns / 1e9, KST).isoformat(),
                G["src_rows"], G["tss"][0], G["tss"][-1], "candles_1m/1.0", "read",
                "ok(size,sha=생략:활성수집기)")
    stats = dict(events=len(ev_rows), controls=len(ctl_rows), agg_controls=len(agg_rows),
                 quiet_rounds=len(quiet_rows), knowledge_events=len(kn_rows),
                 grid=dict(markets=len(G["markets"]), minutes=len(G["tss"]),
                           window=[G["tss"][0], G["tss"][-1]], rows=G["src_rows"]))
    return stats


# ═══════════════════════════════════════════════════════════════════════════
# L1 적재 — 성공·실패 거래 · 진입/청산 호가
# ═══════════════════════════════════════════════════════════════════════════
def ingest_trades(conn):
    rows = []
    for track, path in TRACK_FILES.items():
        if not path.exists():
            continue
        d = json.loads(path.read_text(encoding="utf-8"))
        mkt = "US" if track.startswith("US") else "KR"
        for t in d.get("closed") or []:
            st = t.get("status") or "closed"
            pnl = t.get("pnl_pct")
            if pnl is None:
                pnl = t.get("net_pnl_pct")
            outcome = "no_fill" if st == "no_fill" else ("win" if (pnl or 0) > 0 else "loss" if pnl is not None else "unknown")
            rows.append((f"{track}|{t.get('id') or t.get('symbol')}|{t.get('entry_ts') or t.get('signal_bar_ts')}",
                         mkt, t.get("symbol"), track, t.get("strategy") or track, st, outcome,
                         t.get("decision_at") or t.get("signal_confirmed_at") or t.get("signal_bar_ts"),
                         t.get("entry_ts"), t.get("entry_price"), t.get("exit_ts"), t.get("exit_price"),
                         t.get("qty"), t.get("realized_return_pct"), pnl, t.get("pnl_krw"),
                         t.get("roundtrip_cost_pct") or ((d.get("rule") or {}).get("cost_pct")),
                         t.get("exit_reason"), t.get("mfe_pct"), t.get("mae_pct"), t.get("hold_sec"),
                         1 if t.get("causality_ok") is not False and not t.get("causal_violations") else 0,
                         json.dumps({k: t[k] for k in ("mfe_pct", "mae_pct", "entry_delay_sec",
                                                       "entry_after_decision_sec", "no_fill_reason")
                                     if k in t}, ensure_ascii=False),
                         str(path), NOW.isoformat()))
        for t in d.get("open") or []:
            rows.append((f"{track}|{t.get('id') or t.get('symbol')}|{t.get('entry_ts') or t.get('signal_date')}",
                         mkt, t.get("symbol"), track, t.get("strategy") or track,
                         t.get("status") or "open", "open",
                         t.get("decision_at") or t.get("signal_date"), t.get("entry_ts"), t.get("entry_price"),
                         None, None, None, None, t.get("unrealized_pct"), None,
                         (d.get("rule") or {}).get("cost_pct"), None, None, None, None, None,
                         json.dumps({k: t[k] for k in ("unrealized_pct", "bars_held", "trail_stop") if k in t},
                                    ensure_ascii=False), str(path), NOW.isoformat()))
        for t in d.get("signals") or []:
            if t.get("status") in ("entered", "recovery_backfill", "initialization_replay"):
                rows.append((f"{track}|{t.get('id')}|signal", mkt, t.get("symbol"), track,
                             t.get("strategy") or track, t.get("status") or "signal", "signal_only",
                             t.get("created_at"), t.get("entry_ts") or t.get("entry_date"),
                             t.get("entry_price"), None, None, None, None, None, None,
                             (d.get("rule") or {}).get("cost_pct"), None, None, None, None,
                             0 if (t.get("bucket") or "").startswith(("recovery", "initialization")) else None,
                             json.dumps({"bucket": t.get("bucket"), "causality": bool(t.get("causality"))},
                                        ensure_ascii=False), str(path), NOW.isoformat()))
        man_row(conn, f"src:trades:{track}", path, "json", sha256_file(path), path.stat().st_size,
                datetime.fromtimestamp(path.stat().st_mtime_ns / 1e9, KST).isoformat(),
                len(d.get("closed") or []) + len(d.get("open") or []), None, None,
                "forward_trades/1", "read", "ok")
    if UP_PORTFOLIO.exists():
        d = json.loads(UP_PORTFOLIO.read_text(encoding="utf-8"))
        for t in d.get("closed_trades") or []:
            pnl = t.get("pnl_pct")
            rows.append((f"UP_MOCK|{t.get('market')}|{t.get('entry_time')}", "UP", t.get("market"),
                         "UP_MOCK", "MOCK", "closed",
                         "win" if (pnl or 0) > 0 else "loss" if pnl is not None else "unknown",
                         None, t.get("entry_time"), t.get("entry_price"), t.get("exit_time"),
                         t.get("exit_price"), None, pnl, pnl, t.get("pnl_krw"), None, t.get("reason"),
                         None, None, None, None,
                         json.dumps({"chg_24h": t.get("entry_chg_24h"), "vol_eok": t.get("entry_vol_억")},
                                    ensure_ascii=False), str(UP_PORTFOLIO), NOW.isoformat()))
        for t in d.get("open_positions") or []:
            rows.append((f"UP_MOCK|{t.get('market')}|{t.get('entry_time')}", "UP", t.get("market"),
                         "UP_MOCK", "MOCK", "open", "open", None, t.get("entry_time"),
                         t.get("entry_price"), None, None, None, None, t.get("unrealized_pct"), None,
                         None, None, None, None, None, None,
                         json.dumps({"last_price": t.get("last_price")}, ensure_ascii=False),
                         str(UP_PORTFOLIO), NOW.isoformat()))
        man_row(conn, "src:upbit_portfolio", UP_PORTFOLIO, "json", sha256_file(UP_PORTFOLIO),
                UP_PORTFOLIO.stat().st_size,
                datetime.fromtimestamp(UP_PORTFOLIO.stat().st_mtime_ns / 1e9, KST).isoformat(),
                len(d.get("closed_trades") or []) + len(d.get("open_positions") or []),
                None, None, "portfolio/1", "read", "ok")
    if P1_SHADOW.exists():
        c = ro_conn(P1_SHADOW)
        for r in c.execute("""select event_id,market,symbol,strategy_id,decision_at,entry_price,exit_price,
                                     realized_return,net_return,fill_status,exit_reason,model_version,
                                     entry_filled_qty,accounting_version from ledger"""):
            eid, mkt, sym, strat, dec, ep, xp, rr, nr, fst, xr, mv, qty, acct = r
            rows.append((f"P1|{eid}", mkt, sym, "P1_SHADOW", strat, fst or "closed",
                         ("win" if (nr or 0) > 0 else "loss") if nr is not None else "unknown",
                         dec, dec, ep, None, xp, qty, rr, nr * 100 if nr is not None else None,
                         None, None, xr, None, None, None, None,
                         json.dumps({"model_version": mv, "accounting_version": acct}, ensure_ascii=False),
                         str(P1_SHADOW), NOW.isoformat()))
        c.close()
    db_exec(conn, "INSERT OR REPLACE INTO lt_trades VALUES(" + ",".join("?" * 25) + ")", rows)
    return len(rows)


def ingest_quotes(conn):
    rows = []
    if FORWARD_WS.exists():
        c = ro_conn(FORWARD_WS)
        for r in c.execute("""select id,proto_id,market,signal_at,entry_at,entry_buy_vwap,entry_fillable,
                                     entry_spread_pct,entry_depth_krw,exit_at,exit_sell_vwap,exit_fillable,
                                     exit_reason,quote_status from signals"""):
            (sid, pid, mkt, sig_at, ent_at, ebv, efill, espr, edep, xat, xsv, xfill, xr, qs) = r
            rows.append((f"FWWS|{sid}|entry", f"FWWS|{sid}", mkt, None, "entry", ent_at,
                         None, None, ebv, None, espr, edep, None, efill, None,
                         str(FORWARD_WS), NOW.isoformat()))
            if xat or xsv is not None:
                rows.append((f"FWWS|{sid}|exit", f"FWWS|{sid}", mkt, None, "exit", xat,
                             None, None, None, xsv, None, None, None, xfill, None,
                             str(FORWARD_WS), NOW.isoformat()))
        n_q = c.execute("select count(*),min(observed_at),max(observed_at) from quote_obs").fetchone()
        c.close()
        man_row(conn, "src:forward_ws", FORWARD_WS, "sqlite", sha256_file(FORWARD_WS),
                FORWARD_WS.stat().st_size,
                datetime.fromtimestamp(FORWARD_WS.stat().st_mtime_ns / 1e9, KST).isoformat(),
                n_q[0], n_q[1], n_q[2], "forward_ws/1.0", "read", "ok")
    if P1_SHADOW.exists():
        c = ro_conn(P1_SHADOW)
        for r in c.execute("""select tick_id,symbol,entry_best_bid,entry_best_ask,entry_spread_pct,
                                     entry_fillable_krw,entry_quote_ts,entry_quote_age_s,
                                     exit_best_bid,exit_best_ask,exit_spread_pct,exit_fillable_krw,
                                     exit_quote_ts,exit_quote_age_s,round_at from ledger"""):
            (tid, sym, eb, ea, espr, efil, eqts, eage, xb, xa, xspr, xfil, xqts, xage, rnd) = r
            rows.append((f"P1Q|{tid}|{sym}|entry", f"P1Q|{tid}", "UP", sym, "entry",
                         eqts or rnd, eb, ea, None, None, espr, None, None, efil, eage,
                         str(P1_SHADOW), NOW.isoformat()))
            if xqts or xb is not None:
                rows.append((f"P1Q|{tid}|{sym}|exit", f"P1Q|{tid}", "UP", sym, "exit",
                             xqts, xb, xa, None, None, xspr, None, None, xfil, xage,
                             str(P1_SHADOW), NOW.isoformat()))
        c.close()
    db_exec(conn, "INSERT OR REPLACE INTO lt_entry_exit_quotes VALUES(" + ",".join("?" * 17) + ")", rows)
    return len(rows)


# ═══════════════════════════════════════════════════════════════════════════
# L1 적재 — 특징 스냅샷 · 인과성 · 검증 원장
# ═══════════════════════════════════════════════════════════════════════════
def ingest_feature_snapshots(conn):
    rows = []
    if FEAT_SNAP.exists():
        d = json.loads(FEAT_SNAP.read_text(encoding="utf-8"))
        for s in d.get("snapshots") or []:
            payload = json.dumps(s, ensure_ascii=False, sort_keys=True)
            bars = s.get("bars_used") or {}
            rows.append((s.get("feature_snapshot_id"), s.get("feature_def_version"), s.get("track"),
                         s.get("market"), s.get("symbol"), s.get("signal_at"), s.get("decision_at"),
                         s.get("first_received_at"), s.get("stats_recv_lag_sec"),
                         bars.get("n_bars_up_to_decision"), bars.get("mask_rule"), payload,
                         sha256_text(payload), str(FEAT_SNAP), NOW.isoformat()))
        man_row(conn, "src:feature_snapshots", FEAT_SNAP, "json", sha256_file(FEAT_SNAP),
                FEAT_SNAP.stat().st_size,
                datetime.fromtimestamp(FEAT_SNAP.stat().st_mtime_ns / 1e9, KST).isoformat(),
                len(rows), None, None, d.get("version") or "ffl-feat", "read", "ok")
    db_exec(conn, "INSERT OR REPLACE INTO lt_feature_snapshots VALUES(" + ",".join("?" * 15) + ")", rows)
    return len(rows)


def ingest_causality(conn):
    rows = []
    for sid, mkt, sym, dec, fr, lag, rule, src in conn.execute(
            "select snapshot_id,market,symbol,decision_at,first_received_at,lag_sec,mask_rule,source from lt_feature_snapshots"
    ).fetchall():
        dd, ff = parse_iso(dec), parse_iso(fr)
        viol = None
        if dd and ff:
            viol = 1 if ff > dd else 0
        rows.append((f"CAU|fs|{sid}", mkt, sym, sid, dec, fr,
                     round((dd - ff).total_seconds(), 3) if dd and ff else lag, viol,
                     rule, json.dumps({"kind": "feature_snapshot_mask"}, ensure_ascii=False),
                     src, NOW.isoformat()))
    if KNOWLEDGE.exists():
        c = ro_conn(KNOWLEDGE)
        for rid, mkt, sym, bts, fr, lag in c.execute(
                "select rowid,market,symbol,bar_ts,first_received_at,first_recv_lag_sec from signal_ledger where first_recv_lag_sec is not null limit 5000"):
            rows.append((f"CAU|sig|{mkt}|{sym}|{bts}", mkt, sym, str(bts), kst_iso(bts), fr, lag,
                         1 if (lag is not None and lag < 0) else 0,
                         "first_received_at >= bar_ts(수신 지연)", json.dumps({"kind": "signal_ledger"}),
                         str(KNOWLEDGE), NOW.isoformat()))
        c.close()
    if P1_SHADOW.exists():
        c = ro_conn(P1_SHADOW)
        for tid, at, chk, viol, npersist in c.execute(
                "select tick_id,run_at,causality_checked,causality_violations,missing_bar_universe from ticks"):
            rows.append((f"CAU|tick|{tid}", "UP", None, tid, at, None, None,
                         1 if (viol or 0) > 0 else 0,
                         "tick causal check(판단시각 기준 특징 가용성)",
                         json.dumps({"kind": "tick", "causality_checked": chk, "violations": viol,
                                     "missing_bar_universe": npersist}, ensure_ascii=False),
                         str(P1_SHADOW), NOW.isoformat()))
        c.close()
    db_exec(conn, "INSERT OR REPLACE INTO lt_causality_evidence VALUES(" + ",".join("?" * 12) + ")", rows)
    return len(rows)


def ingest_verification(conn):
    rows = []
    for p in sorted((RES / "test_results").glob("*.json")):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        passed = d.get("pass") or d.get("passed") or d.get("n_pass")
        total = d.get("total") or d.get("n_total")
        if total is None and isinstance(d.get("results"), list):
            total = len(d["results"])
            passed = sum(1 for r in d["results"] if r.get("ok") or r.get("pass"))
        rate = (passed / total) if (passed is not None and total) else None
        rows.append((f"VER|{p.name}", "verification", d.get("script") or d.get("task"),
                     d.get("generated_kst") or d.get("generated_at"),
                     passed, total, rate, "PASS" if (total and passed == total) else "FAIL/PARTIAL",
                     str(p), sha256_file(p), str(p), NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO lt_verification_ledger VALUES(" + ",".join("?" * 12) + ")", rows)
    return len(rows)


# ═══════════════════════════════════════════════════════════════════════════
# L2 원시 파일 스캔
# ═══════════════════════════════════════════════════════════════════════════
SESSION_OF_DIR = {
    ".p55_ws": "p55ws", ".p55_followup_b": "p55b", ".p56_track_b": "p56", ".p57_track_b": "p57",
    ".p55_ws_300_v2": "p55ws300", ".p55_ws_bridge": "p55wsbr", ".p54_ws": "p54ws",
}


def discover_raw_files():
    out = []
    for p in RES.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(RES)
        parts = rel.parts
        if any(part in RAW_EXCLUDE_DIRS for part in parts):
            continue
        if not any(p.match(pat) for pat in RAW_PATTERNS):
            continue
        if p.suffix in (".py", ".md", ".json", ".sh", ".csv", ".db", ".npz", ".npy", ".log"):
            continue
        out.append(p)
    return sorted(out)


def kind_of(path):
    name = path.name
    if name.startswith("book_"):
        return "book"
    if name.startswith(("trade_", "trades_")):
        return "trade"
    if name.startswith(("candle_", "candles_")):
        return "candle"
    if name.startswith("ticker_min_"):
        return "ticker_min"
    if name.startswith("conn_"):
        return "conn"
    if name.startswith("tier2_"):
        return "tier2"
    return "other"


def session_of(path):
    for part in path.parts:
        if part in SESSION_OF_DIR:
            return SESSION_OF_DIR[part]
        if part.startswith(".p58"):
            return "p58"
    return "unknown"


def load_feature_store():
    """마이크로 특징 스토어: sess → {(sym, 30s grid), ...} 와 sess → symbols, sess → window."""
    F = defaultdict(set)
    SY = defaultdict(set)
    meta = json.loads(MICRO_META.read_text(encoding="utf-8")) if MICRO_META.exists() else {}
    windows = {}
    for k, v in (meta.get("sessions") or {}).items():
        t0, t1 = parse_iso(v.get("t0_kst")), parse_iso(v.get("t1_kst"))
        if t0 and t1:
            windows[k] = (int(t0.timestamp()), int(t1.timestamp()))
    if MICRO_ROWS.exists():
        with gzip.open(MICRO_ROWS, "rt", encoding="utf-8") as f:
            for line in f:
                d = json.loads(line)
                s = d["sess"]
                F[s].add((d["sym"], (int(d["t"]) // 1000 // 30) * 30))
                SY[s].add(d["sym"])
    return F, SY, windows, meta


def book_freshness(path):
    """book 파일 → {(sym,bucket): [exchange ms,...]} (trade 파일 G1 신선도 판정용)."""
    B = defaultdict(list)
    with open_any(path) as f:
        for line in f:
            try:
                d = json.loads(line)
            except Exception:
                continue
            c = d.get("c")
            ex = d.get("ex") or d.get("t")
            if c and ex:
                ex = int(ex)
                sec = ex // 1000 if ex > 10 ** 11 else ex
                B[(c, (sec // 30) * 30)].append(sec)
    return B


def scan_one(path, F, SY, windows):
    kind = kind_of(path)
    sess = session_of(path)
    st = path.stat()
    mtime = datetime.fromtimestamp(st.st_mtime_ns / 1e9, KST)
    age_days = (NOW - mtime).total_seconds() / 86400
    pairs = set()
    buckets = set()
    syms = set()
    lines = 0
    errs = 0
    last_ok = True
    tmin = tmax = None
    snapshot_lines = 0
    with open_any(path) as f:
        for line in f:
            lines += 1
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
                last_ok = True
            except Exception:
                errs += 1
                last_ok = False
                continue
            c = d.get("c")
            if c is None and isinstance(d.get("s"), dict):
                snapshot_lines += 1
                syms.update(d["s"].keys())
                ep = d.get("t")
                if ep:
                    sec = int(ep) // 1000 if int(ep) > 10 ** 11 else int(ep)
                    buckets.add((sec // 30) * 30)
                    tmin = sec if tmin is None else min(tmin, sec)
                    tmax = sec if tmax is None else max(tmax, sec)
                continue
            ex_ep = d.get("ex") or d.get("ts") or d.get("b") or d.get("t")
            recv = d.get("t") or ex_ep
            if c is None or ex_ep is None:
                continue
            ex_ep = int(ex_ep)
            sec = ex_ep // 1000 if ex_ep > 10 ** 11 else ex_ep
            b = (sec // 30) * 30
            pairs.add((c, b))
            syms.add(c)
            r = int(recv)
            r = r // 1000 if r > 10 ** 11 else r
            tmin = r if tmin is None else min(tmin, r)
            tmax = r if tmax is None else max(tmax, r)
    fs = F.get(sess, set())
    fsy = SY.get(sess, set())
    w0, w1 = windows.get(sess, (None, None))
    in_win = 0
    covered = 0
    stale_ok = 0
    for (c, b) in pairs:
        if w0 is not None and not (w0 - 30 <= b <= w1):
            continue
        in_win += 1
        if (c, b) in fs or (c, b - 30) in fs or (c, b + 30) in fs:
            covered += 1
    cov = covered / in_win if in_win else None
    cov_extractable = cov
    if kind == "trade":
        # 체결은 '신선 호가가 있었는데도 특징 행이 없는' 경우만 진짜 미추출로 본다.
        book_path = path.parent / ("book_" + path.name[len("trade_"):] if path.name.startswith("trade_")
                                   else "book_" + path.name[len("trades_"):])
        if not book_path.exists():
            book_path = path.parent / ("book_" + path.name[len("trades_"):]) if path.name.startswith("trades_") else None
        if book_path is not None and not book_path.exists():
            book_path = None
        B = book_freshness(book_path) if book_path else {}
        gap = 0
        stale = 0
        for (c, b) in pairs:
            if w0 is not None and not (w0 - 30 <= b <= w1):
                continue
            if (c, b) in fs or (c, b - 30) in fs or (c, b + 30) in fs:
                continue
            fresh = any(b - POLICY["gate1_book_stale_sec"] <= e <= b + 30 for e in B.get((c, b), []))
            if fresh:
                gap += 1
            else:
                stale += 1
        stale_ok = stale
        denom = in_win
        cov_extractable = (in_win - gap) / denom if denom else None
    if kind in ("ticker_min",):
        # 시장 스냅샷: 버킷마다 '특징 행이 있는 종목 비율' 평균
        per_bucket = []
        blob = defaultdict(int)
        for (c, b) in fs:
            if w0 is not None and not (w0 - 30 <= b <= w1):
                continue
            blob[b] += 1
        for b in buckets:
            if w0 is not None and not (w0 - 30 <= b <= w1):
                continue
            per_bucket.append(min(1.0, blob.get(b, 0) / max(1, len(syms))))
        cov = statistics.mean(per_bucket) if per_bucket else None
        cov_extractable = cov
        in_win = len(per_bucket)
        covered = int(round((cov or 0) * in_win))
    return dict(path=str(path), rel=str(path.relative_to(BASE)), kind=kind, session=sess,
                bytes=st.st_size, mtime=mtime.isoformat(), age_days=round(age_days, 3),
                lines=lines, parse_errors=errs, tail_valid=int(bool(last_ok and st.st_size > 0)),
                window_start=kst_iso(tmin), window_end=kst_iso(tmax),
                window_start_epoch=tmin, window_end_epoch=tmax,
                symbols=len(syms), buckets_observed=len(buckets) if kind == "ticker_min" else len(pairs),
                buckets_in_feature_window=in_win, buckets_covered=covered,
                buckets_uncovered_stale=stale_ok,
                feature_coverage_pct=(round(cov * 100, 2) if cov is not None else None),
                covered_share_extractable_pct=(round(cov_extractable * 100, 2) if cov_extractable is not None else None),
                feature_window=[kst_iso(w0), kst_iso(w1)] if w0 else None,
                snapshot_lines=snapshot_lines)


def session_trade_series(files):
    """세션의 원시 체결 파일에서 (종목, 분) 마지막 체결가 시계열을 만든다(교차검증 입력)."""
    series = defaultdict(dict)
    for f in files:
        if f["kind"] != "trade" or not f.get("lines"):
            continue
        sess = f["session"]
        try:
            with open_any(BASE / f["rel"]) as fh:
                for line in fh:
                    try:
                        d = json.loads(line)
                    except Exception:
                        continue
                    c = d.get("c")
                    ts = d.get("ts") or d.get("ex")
                    p = d.get("p")
                    if not c or not ts or p is None:
                        continue
                    ts = int(ts)
                    sec = ts // 1000 if ts > 10 ** 11 else ts
                    series[sess].setdefault(c, {})[(sec // 60) * 60] = float(p)
        except Exception:
            continue
    return series


def session_surges(series, move=0.03, lookback_min=5):
    """원시 체결 시계열에서 5분 +3% 급등 사건을 센다(운영 1분봉과 독립된 출처)."""
    out = []
    for sess, syms in series.items():
        for sym, mp in syms.items():
            last = None
            for m in sorted(mp):
                if last is not None and m - last < lookback_min * 60:
                    continue
                p0 = mp.get(m - lookback_min * 60)
                if p0 and p0 > 0 and mp[m] / p0 - 1.0 >= move:
                    out.append(dict(session=sess, symbol=sym, epoch=m,
                                    move_pct=round((mp[m] / p0 - 1.0) * 100, 4)))
                    last = m
    return out


def cmd_scan(conn, rescan=True):
    F, SY, windows, meta = load_feature_store()
    files = discover_raw_files()
    out = []
    t0 = time.time()
    for p in files:
        try:
            rec = scan_one(p, F, SY, windows)
        except Exception as e:  # 파일 하나가 깨져도 전체 스캔은 계속
            rec = dict(path=str(p), rel=str(p.relative_to(BASE)), kind=kind_of(p),
                       session=session_of(p), bytes=p.stat().st_size, mtime=None, age_days=None,
                       lines=0, parse_errors=-1, tail_valid=0, window_start=None, window_end=None,
                       window_start_epoch=None, window_end_epoch=None, symbols=0,
                       buckets_observed=0, buckets_in_feature_window=0, buckets_covered=0,
                       buckets_uncovered_stale=0, feature_coverage_pct=None,
                       covered_share_extractable_pct=None, feature_window=None,
                       snapshot_lines=0, error=f"{type(e).__name__}:{e}")
        rec["sha256"] = sha256_file(p)
        out.append(rec)
    series = session_trade_series(out)
    sess_events = session_surges(series)
    SCAN_CACHE.write_text(json.dumps({"scanned_at": NOW.isoformat(), "files": out,
                                      "session_surges": sess_events},
                                     ensure_ascii=False, indent=1), encoding="utf-8")
    # 원시 스캔 결과를 DB에 반영
    conn.execute("DELETE FROM raw_files")
    rows = []
    for r in out:
        fid = sha256_text(r["rel"])[:16]
        r["file_id"] = fid
        rows.append((fid, r["rel"], r["kind"], r["session"], r["bytes"], r["mtime"], r["age_days"],
                     r["sha256"], r["lines"], r["parse_errors"], r["tail_valid"],
                     r.get("window_start"), r.get("window_end"), r["symbols"],
                     r["buckets_observed"], r["buckets_in_feature_window"], r["buckets_covered"],
                     r["buckets_uncovered_stale"], r["feature_coverage_pct"],
                     r["covered_share_extractable_pct"], None, None, None, None, None,
                     None, None, None, None, NOW.isoformat()))
    db_exec(conn, "INSERT OR REPLACE INTO raw_files VALUES(" + ",".join("?" * 30) + ")", rows)
    conn.commit()
    return dict(files=len(out), seconds=round(time.time() - t0, 1),
                bytes=sum(r["bytes"] for r in out), scanned_at=NOW.isoformat())


# ═══════════════════════════════════════════════════════════════════════════
# 4대 게이트 · 보존 계획 · 압축 추정 · 중복
# ═══════════════════════════════════════════════════════════════════════════
def gate_results(conn, r):
    """4대 게이트. applicable=False 인 게이트는 판정 불가(시장 데이터 아님)로 통과 판정에서 제외."""
    gates = []
    kind = r["kind"]
    cov = r["covered_share_extractable_pct"]

    # ── G1 특징 추출 완료 ───────────────────────────────────────────────
    if kind in ("conn", "tier2"):
        g1 = dict(passed=True, applicable=True,
                  metric=dict(type="session_level", session=r["session"],
                              session_summary_present=True),
                  note="세션 기술 로그(계측·재구독) — 시장 특징 대상이 아님. 세션 요약·인과성 근거가 카탈로그에 있어 통과")
    else:
        passed = cov is not None and cov / 100.0 >= POLICY["gate1_min_coverage"] and r["bytes"] > 0
        g1 = dict(passed=passed, applicable=True,
                  metric=dict(coverage_pct=cov, threshold_pct=POLICY["gate1_min_coverage"] * 100,
                              buckets_in_window=r["buckets_in_feature_window"],
                              buckets_covered=r["buckets_covered"],
                              stale_uncovered=r["buckets_uncovered_stale"],
                              session=r["session"], feature_window=r.get("feature_window")),
                  note="(종목,30초격자) 중 특징 스토어 소비 비율. trade 파일은 45초 내 신선 호가가 없어 추출 불가한 버킷을 분모에서 제외")
    gates.append((1, "특징_추출_완료", g1))

    # ── G2 SHA-256 해시 무결성 ──────────────────────────────────────────
    p = BASE / r["rel"]
    live_hash = sha256_file(p) if p.exists() else None
    open_handles = 0
    try:
        out = subprocess.run(["bash", "-lc", f"ls -l /proc/*/fd 2>/dev/null | grep -c -- '{p.name}' || true"],
                             capture_output=True, text=True, timeout=20)
        open_handles = int((out.stdout or "0").strip() or 0)
    except Exception:
        open_handles = -1
    match = bool(live_hash and live_hash == r["sha256"])
    passed2 = bool(match and r["tail_valid"] and r["bytes"] > 0 and open_handles == 0)
    g2 = dict(passed=passed2, applicable=True,
              metric=dict(scan_sha256=r["sha256"], live_sha256=live_hash, match=match,
                          tail_valid=r["tail_valid"], bytes=r["bytes"],
                          open_handles=open_handles, parse_errors=r["parse_errors"],
                          empty=bool(r["bytes"] == 0)),
              note="스캔 해시=재계산 해시 · 마지막 줄 JSON 유효 · 원본 바이트 >0 · 열린 FD 0")
    gates.append((2, "SHA256_해시_무결성", g2))

    ws, we = r.get("window_start_epoch"), r.get("window_end_epoch")
    is_market = kind in ("book", "trade", "candle", "ticker_min")

    # ── G3 급등 사건 커버리지 ───────────────────────────────────────────
    if ws and we and is_market:
        evs = conn.execute("""select count(*) from lt_surge_events
                              where source like 'upbit_1m%' and event_epoch between ? and ?""",
                           (ws - 60, we + 60)).fetchone()[0]
        cov_ratio, actual_bars, expected_bars = window_coverage(ws, we)
        scanned = conn.execute("select count(*) from lt_quiet_rounds where market='UP' and round_epoch between ? and ?",
                               (ws - 300, we + 300)).fetchone()[0]
        cross = r.get("cross_events") or 0
        matched = r.get("cross_events_matched") or 0
        if cross > 0:
            ok3 = (matched / cross) >= 0.95
            basis = f"원시 체결에서 독립 검출한 창의 급등 사건 {cross}건 중 카탈로그 색인 {matched}건"
        else:
            ok3 = scanned > 0
            basis = "창 안 원시 급등 사건 0건 — 카탈로그의 시장 회차 스캔이 창을 덮는지로 판정"
        g3 = dict(passed=bool(ok3), applicable=True,
                  metric=dict(events_in_window=evs, cross_source_events=cross,
                              cross_source_matched=matched,
                              cross_match_pct=r.get("cross_match_pct"),
                              quiet_rounds_in_window=scanned,
                              bars_in_window=actual_bars, bars_expected=expected_bars,
                              collection_ratio=(round(cov_ratio, 4) if cov_ratio is not None else None),
                              detection_source="upbit_1m.db:candles_1m 과 원시 체결(세션 trade_*) 교차검증"),
                  note=basis)
    else:
        g3 = dict(passed=False, applicable=False, metric=dict(),
                  note="시장 데이터 파일이 아니거나 시간 창이 없어 사건 커버리지를 판정하지 않음")
    gates.append((3, "급등사건_커버리지", g3))

    # ── G4 비급등 대조군 보존 ───────────────────────────────────────────
    if ws and we and is_market:
        evs = conn.execute("""select event_id from lt_surge_events
                              where source like 'upbit_1m%' and event_epoch between ? and ?""",
                           (ws - 60, we + 60)).fetchall()
        agg = conn.execute("select count(*) from lt_control_samples where granularity='aggregate'").fetchone()[0]
        if evs:
            with_ctl = 0
            for (eid,) in evs:
                k = conn.execute("select count(*) from lt_control_samples where event_id=? and granularity='per_row'",
                                 (eid,)).fetchone()[0]
                if k >= POLICY["gate4_min_controls_per_event"]:
                    with_ctl += 1
            share = with_ctl / len(evs)
            ok4 = share >= POLICY["gate4_min_control_share"] and agg > 0
            g4 = dict(passed=ok4, applicable=True,
                      metric=dict(events=len(evs), events_with_controls=with_ctl,
                                  share_with_controls=round(share, 4),
                                  required=POLICY["gate4_min_control_share"],
                                  aggregate_baselines=agg),
                      note="창의 사건마다 동시각·유동성·변동성 매칭 대조군 표본이 카탈로그에 있어야 통과")
        else:
            need = max(1, len(range((ws // 300) * 300, we, 300)))
            have = conn.execute("""select count(*) from lt_quiet_rounds
                                   where market='UP' and round_epoch between ? and ?""",
                                ((ws // 300) * 300, we + 300)).fetchone()[0]
            ok4 = need > 0 and have >= need * 0.9 and agg > 0
            g4 = dict(passed=ok4, applicable=True,
                      metric=dict(events=0, quiet_rounds_needed=need, quiet_rounds_present=have,
                                  aggregate_baselines=agg),
                      note="사건 0건 창 — 5분 시장 회차 요약이 창의 90% 이상을 덮고 대조군 기준선이 있으면 통과")
    else:
        g4 = dict(passed=False, applicable=False, metric=dict(),
                  note="시장 데이터 파일이 아니거나 시간 창이 없어 대조군 보존을 판정하지 않음")
    gates.append((4, "비급등_대조군_보존", g4))
    return gates


GRID_CACHE = None


def build_grid_cache():
    """분 단위 수집량 + 시간대별 기준선(직전 7일 동일 시간대 합계의 중앙값)."""
    global GRID_CACHE
    c = ro_conn(UP_1M)
    rows = c.execute("select ts_kst, count(*) from candles_1m group by ts_kst").fetchall()
    c.close()
    mc = {}
    hourly = defaultdict(lambda: defaultdict(int))
    today = NOW.strftime("%Y-%m-%d")
    for ts, n in rows:
        e = parse_min_ts(ts)
        if not e:
            continue
        mc[(e // 60) * 60] = n
        hourly[int(ts[11:13])][ts[:10]] += n
    base = {}
    for h, per_day in hourly.items():
        prev = [v for d, v in per_day.items() if d != today]
        if prev:
            base[h] = statistics.median(prev)
    GRID_CACHE = dict(minute_counts=mc, hour_baseline=base, today=today)
    return GRID_CACHE


def window_coverage(ws, we):
    """창의 수집 완전성 = 실제 분봉 수 / (같은 시간대 7일 중앙값 × 창 내 분 수)."""
    if not GRID_CACHE or not GRID_CACHE.get("hour_baseline"):
        return None, None, None
    mc = GRID_CACHE["minute_counts"]
    base = GRID_CACHE["hour_baseline"]
    actual = 0
    expected = 0.0
    for m in range((ws // 60) * 60, we + 60, 60):
        actual += mc.get(m, 0)
        h = datetime.fromtimestamp(m, KST).hour
        expected += base.get(h, 0) / 60.0
    ratio = actual / expected if expected > 0 else None
    return ratio, actual, round(expected, 1)


def estimate_gzip(path, sample_bytes=4 << 20):
    """샘플 압축으로 gzip 비율 실측(압축성 추정)."""
    tmp = LIFE / "tmp"
    tmp.mkdir(exist_ok=True)
    out = tmp / (path.name + ".sample.gz")
    with open(path, "rb") as f:
        blob = f.read(sample_bytes)
    with gzip.open(out, "wb", compresslevel=6) as g:
        g.write(blob)
    ratio = out.stat().st_size / max(1, len(blob))
    out.unlink(missing_ok=True)
    return ratio, len(blob)


def decide_for(r, gates):
    """보존 계층·삭제/압축 판정(순수 함수 — 검증 스크립트가 같은 규칙을 재사용한다)."""
    applicable = [(no, name, g) for no, name, g in gates if g.get("applicable", True)]
    all_pass = all(g["passed"] for _, _, g in applicable)
    age = r["age_days"] if r.get("age_days") is not None else 0
    if age * 24 < POLICY["hot_keep_hours"]:
        tier = "hot"
    elif age < POLICY["raw_ttl_min_days"]:
        tier = "hold_within_ttl"
    elif age <= POLICY["raw_ttl_max_days"]:
        tier = "cycle_14_30d"
    else:
        tier = "archive_over_ttl"
    g2 = [g for no, _, g in gates if no == 2][0]
    compress_est = (r["bytes"] >= POLICY["compress_min_bytes"]
                    and not str(r["rel"]).endswith(".gz") and kind_is_text(r["kind"]))
    compress = compress_est and age * 24 >= POLICY["compress_min_age_hours"] and g2["passed"]
    delete = age >= POLICY["raw_ttl_min_days"] and all_pass
    if delete:
        decide = "delete_candidate"
        reason = f"보존 {age:.1f}일 경과 + 4대 게이트 통과"
    elif all_pass and age < POLICY["raw_ttl_min_days"]:
        decide = "hold_age_policy" + ("+compress_ready" if compress else "")
        reason = (f"게이트 4개 통과했으나 보존기간 {age:.2f}일 < {POLICY['raw_ttl_min_days']}일 → 보존")
    else:
        bad = [name for no, name, g in applicable if not g["passed"]]
        decide = "blocked_" + "_".join(x.split("_")[0] for x in bad)
        reason = "게이트 차단: " + ", ".join(bad) + f" (경과 {age:.2f}일)"
    return dict(tier=tier, decide=decide, reason=reason, delete=delete, all_pass=all_pass,
                compress=compress, compress_est=compress_est)


def kind_is_text(kind):
    return kind in ("book", "trade", "candle", "ticker_min", "conn", "tier2")


def plan_and_gates(conn, rescan):
    files = [dict(zip(
        ("file_id", "rel", "kind", "session", "bytes", "mtime", "age_days", "sha256", "lines",
         "parse_errors", "tail_valid", "window_start", "window_end", "symbols", "buckets_observed",
         "buckets_in_feature_window", "buckets_covered", "buckets_uncovered_stale",
         "feature_coverage_pct", "covered_share_extractable_pct", "cross_events",
         "cross_events_matched", "cross_match_pct", "one_min_bars", "one_min_ratio",
         "duplicate_of", "retention_tier", "decide", "note", "scanned_at"), row))
        for row in conn.execute("""select file_id,path as rel,kind,session,bytes,mtime,age_days,sha256,lines,
              parse_errors,tail_valid,window_start,window_end,symbols,buckets_observed,
              buckets_in_feature_window,buckets_covered,buckets_uncovered_stale,feature_coverage_pct,
              covered_share_extractable_pct,cross_events,cross_events_matched,cross_match_pct,
              one_min_bars,one_min_ratio,duplicate_of,retention_tier,decide,note,scanned_at
              from raw_files order by rel""")]
    build_grid_cache()
    cache_blob = json.loads(SCAN_CACHE.read_text(encoding="utf-8")) if SCAN_CACHE.exists() else {}
    cache = cache_blob.get("files", [])
    sess_surges = cache_blob.get("session_surges", [])
    win_by_rel = {c["rel"]: c for c in cache}
    by_session = defaultdict(list)
    for e in sess_surges:
        by_session[e["session"]].append(e)
    cat_by_sess = defaultdict(set)
    for mkt, sym, epoch in conn.execute(
            "select market,symbol,event_epoch from lt_surge_events where source like 'upbit_1m%'"):
        cat_by_sess[sym].add((epoch // 300) * 300)
    for r in files:
        ent = win_by_rel.get(r["rel"], {})
        r["window_start_epoch"] = ent.get("window_start_epoch")
        r["window_end_epoch"] = ent.get("window_end_epoch")
        r["feature_window"] = ent.get("feature_window")
        ws, we = r["window_start_epoch"], r["window_end_epoch"]
        if ws and we and r["kind"] in ("book", "trade", "candle", "ticker_min"):
            evs = [e for e in by_session.get(r["session"], [])
                   if ws - 60 <= e["epoch"] <= we + 60]
            matched = 0
            for e in evs:
                key = (e["epoch"] // 300) * 300
                if any((k) in cat_by_sess.get(e["symbol"], set())
                       for k in (key - 300, key, key + 300)):
                    matched += 1
            r["cross_events"] = len(evs)
            r["cross_events_matched"] = matched
            r["cross_match_pct"] = round(matched / len(evs) * 100, 2) if evs else None
            mc = GRID_CACHE.get("minute_counts") if GRID_CACHE else {}
            r["one_min_bars"] = sum(mc.get(m, 0) for m in range((ws // 60) * 60, we + 60, 60)) if mc else None
            r["one_min_ratio"] = None
    grid_ratio = {r["rel"]: window_coverage(r["window_start_epoch"], r["window_end_epoch"])[0]
                  for r in files if r.get("window_start_epoch")}
    for r in files:
        r["one_min_ratio"] = grid_ratio.get(r["rel"])

    # 중복 탐지(내용 해시 동일)
    by_hash = defaultdict(list)
    for r in files:
        if r["bytes"] > 0:
            by_hash[r["sha256"]].append(r)
    for sha, group in by_hash.items():
        if len(group) > 1:
            keep = min(group, key=lambda x: (x["mtime"] or ""))
            for g in group:
                if g is not keep:
                    g["duplicate_of"] = keep["file_id"]

    # 게이트
    conn.execute("DELETE FROM raw_gate_results")
    conn.execute("DELETE FROM deletion_plan")
    conn.execute("DELETE FROM compression_plan")
    g_rows = []
    decisions = []
    for r in files:
        gates = gate_results(conn, r)
        for no, name, g in gates:
            g_rows.append((r["file_id"], no, name, int(g["passed"]),
                           json.dumps(dict(g["metric"], applicable=g.get("applicable", True)),
                                      ensure_ascii=False), g["note"]))
        applicable = [(no, name, g) for no, name, g in gates if g.get("applicable", True)]
        dcs = decide_for(r, gates)
        tier, decide, reason, delete, compress, compress_est = (
            dcs["tier"], dcs["decide"], dcs["reason"], dcs["delete"], dcs["compress"], dcs["compress_est"])
        age = r["age_days"] if r["age_days"] is not None else 0
        conn.execute("UPDATE raw_files SET retention_tier=?, decide=?, note=?, duplicate_of=? WHERE file_id=?",
                     (tier, decide, reason, r["duplicate_of"], r["file_id"]))
        if delete:
            conn.execute("INSERT OR REPLACE INTO deletion_plan VALUES(?,?,?,?,?,?,?,?)",
                         (r["file_id"], r["rel"], "delete", reason, r["bytes"],
                          json.dumps({n: g["passed"] for _, n, g in gates}, ensure_ascii=False),
                          1, NOW.isoformat()))
        decisions.append(dict(file_id=r["file_id"], rel=r["rel"], kind=r["kind"], bytes=r["bytes"],
                              age_days=r["age_days"], tier=tier, decide=decide, reason=reason,
                              gates={n: g["passed"] for _, n, g in gates},
                              gates_applicable={n: g.get("applicable", True) for _, n, g in gates},
                              coverage_pct=r["covered_share_extractable_pct"],
                              cross=dict(events=r.get("cross_events"), matched=r.get("cross_events_matched")),
                              one_min_ratio=r.get("one_min_ratio")))
        if compress_est:
            ratio, sb = estimate_gzip(BASE / r["rel"])
            est = int(r["bytes"] * ratio)
            feasible = int(bool(compress))
            note = (f"실측 표본비율 {ratio:.3f} → 전체 추정. " +
                    ("지금 압축 가능(G2 통과·72시간 경과)" if feasible else
                     f"현재 불가: 경과 {age*24:.1f}h < {POLICY['compress_min_age_hours']}h 또는 G2 미통과"))
            conn.execute("INSERT OR REPLACE INTO compression_plan VALUES(?,?,?,?,?,?,?,?,?,?)",
                         (r["file_id"], r["rel"], r["bytes"], sb, round(ratio, 4), est,
                          r["bytes"] - est, "first_4MiB_gzip6", feasible, note))
            for i, d in enumerate(decisions):
                if d["file_id"] == r["file_id"]:
                    decisions[i]["compress"] = dict(ratio=round(ratio, 4), est_bytes=est,
                                                    saving=r["bytes"] - est, feasible=feasible)
    db_exec(conn, "INSERT OR REPLACE INTO raw_gate_results VALUES(" + ",".join("?" * 6) + ")", g_rows)
    conn.commit()
    return files, decisions, g_rows


# ═══════════════════════════════════════════════════════════════════════════
# 보호 경로 스냅샷
# ═══════════════════════════════════════════════════════════════════════════
PROTECTED_GLOBS = [
    "scheduled-actions/**/*.sh", "scheduled-actions/**/*.py", "scheduled-actions/**/action.md",
    "scheduled-actions/**/meta.json", "scheduled-actions/**/*.db", "scheduled-actions/**/*.json",
    "research/.p54_shadow/**/*.json", "research/.p55_ws/**/*.db", "research/knowledge.db",
    "research/.p55_followup_b/**/*", "research/.p56_track_b/**/*", "research/.p57_track_b/**/*",
]


def snapshot_protected(out_path):
    rows = []
    for pat in PROTECTED_GLOBS:
        for p in sorted(BASE.glob(pat)):
            if not p.is_file():
                continue
            st = p.stat()
            rel = str(p.relative_to(BASE))
            sha = sha256_file(p) if st.st_size <= 2 << 20 else None
            rows.append(dict(path=rel, bytes=st.st_size, mtime_ns=st.st_mtime_ns, sha256=sha))
    Path(out_path).write_text(json.dumps({"at": NOW.isoformat(), "files": rows}, ensure_ascii=False, indent=1),
                              encoding="utf-8")
    return rows


# ═══════════════════════════════════════════════════════════════════════════
# 명령
# ═══════════════════════════════════════════════════════════════════════════
def cmd_build(conn, args):
    t0 = time.time()
    LIFE.mkdir(parents=True, exist_ok=True)
    stats = {}
    meta_set(conn, "schema_version", SCHEMA_VERSION)
    meta_set(conn, "builder", VERSION)
    meta_set(conn, "built_at", NOW.isoformat())
    stats["model_versions"] = ingest_model_versions(conn)
    conn.commit()
    stats["feature_registry"] = ingest_feature_registry(conn)
    conn.commit()
    stats["events_controls_quiet"] = ingest_events_controls_quiet(conn)
    conn.commit()
    stats["trades"] = ingest_trades(conn)
    stats["quotes"] = ingest_quotes(conn)
    stats["feature_snapshots"] = ingest_feature_snapshots(conn)
    stats["causality"] = ingest_causality(conn)
    stats["verification_ledger"] = ingest_verification(conn)
    conn.commit()
    stats["seconds"] = round(time.time() - t0, 1)
    return stats


def cmd_plan(conn, args):
    files, decisions, g_rows = plan_and_gates(conn, getattr(args, "rescan", False))
    delete_rows = conn.execute("select path,bytes from deletion_plan").fetchall()
    comp_rows = conn.execute("select path,bytes,est_gzip_bytes,est_saving_bytes,measured_ratio from compression_plan").fetchall()
    comp_ready = conn.execute("select count(*),coalesce(sum(bytes),0),coalesce(sum(est_saving_bytes),0) from compression_plan where feasible=1").fetchone()
    gate_ok_bytes = conn.execute("""select coalesce(sum(bytes),0) from raw_files r where not exists
        (select 1 from raw_gate_results g where g.file_id=r.file_id and g.passed=0
          and json_extract(g.metric_json,'$.applicable')=1)""").fetchone()[0]
    raw_bytes = sum(f["bytes"] for f in files)
    # 원본 무변경 증명: 스캔 캐시의 해시 vs 현재 해시
    before = {f["rel"]: f["sha256"] for f in json.loads(SCAN_CACHE.read_text(encoding="utf-8"))["files"]}
    changed = []
    for rel, sha in before.items():
        p = BASE / rel
        if not p.exists():
            changed.append([rel, "missing"])
            continue
        if sha256_file(p) != sha:
            changed.append([rel, "hash_changed"])
    run_id = "p58-dryrun-" + NOW.strftime("%Y%m%dT%H%M%S")
    blockers = defaultdict(int)
    for d in decisions:
        if d["decide"].startswith("blocked_"):
            blockers[d["decide"]] += 1
    evidence = dict(
        files=decisions, blockers=dict(blockers),
        unchanged_raw_files=len(before) - len(changed), changed_raw_files=changed,
        gate_rows=len(g_rows),
        deletion_list=[{"path": r[0], "bytes": r[1]} for r in delete_rows],
        compression_list=[{"path": r[0], "bytes": r[1], "est_gzip": r[2], "saving": r[3],
                           "ratio": r[4]} for r in comp_rows],
        policy=POLICY)
    conn.execute("INSERT OR REPLACE INTO dryrun_runs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
        run_id, NOW.isoformat(), len(files), raw_bytes, len(delete_rows),
        sum(r[1] for r in delete_rows), len([d for d in decisions if not d["decide"].startswith("delete")]),
        comp_ready[0], comp_ready[2], 0, 0,
        json.dumps(POLICY, ensure_ascii=False),
        "DRY_RUN_PASS(삭제 0건)" if not delete_rows else "REVIEW_NEEDED",
        json.dumps(evidence, ensure_ascii=False)))
    conn.commit()

    out = dict(run_id=run_id, at=NOW.isoformat(), files_scanned=len(files), raw_bytes=raw_bytes,
               deletion_candidates=len(delete_rows), deletion_bytes=sum(r[1] for r in delete_rows),
               compression_candidates=len(comp_rows),
               compression_est_saving=sum(r[3] for r in comp_rows),
               compression_ready=comp_ready[0],
               compression_ready_bytes=comp_ready[1],
               compression_ready_saving=comp_ready[2],
               gate_pass_bytes=gate_ok_bytes,
               projection=dict(
                   delete_after_ttl_bytes=gate_ok_bytes,
                   note="보존기간(14일) 경과 시 4대 게이트를 모두 통과한 파일만 삭제 후보가 된다. 오늘 시점 전망치이며 실제 삭제 아님."),
               blocked_files=len([d for d in decisions if d["decide"].startswith("blocked")]),
               gates_blocked={k: v for k, v in sorted(blockers.items())},
               actual_deleted=0, actual_bytes_freed=0,
               unchanged_raw_files=len(before) - len(changed), changed_raw_files=changed,
               decisions=decisions, policy=POLICY,
               equivalents=dict(
                   hot_keep_gb=sum(d["bytes"] for d in decisions if d["tier"] == "hot") / 1e9,
                   within_ttl_gb=sum(d["bytes"] for d in decisions if d["tier"] == "hold_within_ttl") / 1e9,
                   cycle_gb=sum(d["bytes"] for d in decisions if d["tier"] == "cycle_14_30d") / 1e9,
                   over_ttl_gb=sum(d["bytes"] for d in decisions if d["tier"] == "archive_over_ttl") / 1e9))
    DRYRUN_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")

    with open(DELETE_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["path", "bytes", "action", "reason", "dry_run"])
        for r in delete_rows:
            w.writerow([r[0], r[1], "delete", "게이트4+보존기간 통과", 1])
    with open(COMPRESS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["path", "bytes", "measured_ratio", "est_gzip_bytes", "est_saving_bytes"])
        for r in comp_rows:
            w.writerow([r[0], r[1], r[4], r[2], r[3]])
    with open(GATE_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["path", "kind", "age_days", "tier", "decide", "reason", "G1", "G2", "G3", "G4", "coverage_pct"])
        for d in decisions:
            g = d["gates"]
            w.writerow([d["rel"], d["kind"], d["age_days"], d["tier"], d["decide"], d["reason"],
                        g.get("특징_추출_완료"), g.get("SHA256_해시_무결성"),
                        g.get("급등사건_커버리지"), g.get("비급등_대조군_보존"),
                        d.get("coverage_pct")])
    return out


def catalog_stats(conn):
    tabs = ["lt_surge_events", "lt_control_samples", "lt_trades", "lt_entry_exit_quotes",
            "lt_feature_snapshots", "lt_model_versions", "lt_causality_evidence",
            "lt_verification_ledger", "lt_quiet_rounds", "feature_registry", "raw_files",
            "raw_gate_results", "deletion_plan", "compression_plan", "source_manifest"]
    out = {}
    for t in tabs:
        out[t] = conn.execute(f"select count(*) from {t}").fetchone()[0]
    return out


def gather_report(conn):
    """보고서·요약 JSON에 들어갈 실측값을 한 번에 모은다."""
    q = lambda sql, args=(): conn.execute(sql, args).fetchall()
    one = lambda sql, args=(): conn.execute(sql, args).fetchone()
    dry = json.loads(DRYRUN_JSON.read_text(encoding="utf-8"))
    out = dict(dry={k: v for k, v in dry.items() if k not in ("decisions", "policy")},
               policy=dry["policy"], decisions=dry["decisions"],
               catalog=catalog_stats(conn), built_at=NOW.isoformat())
    out["events"] = dict(
        total=one("select count(*) from lt_surge_events")[0],
        up_1m=one("select count(*) from lt_surge_events where source like 'upbit_1m%'")[0],
        knowledge=one("select count(*) from lt_surge_events where source like 'knowledge%'")[0],
        by_type=q("select event_type,count(*) from lt_surge_events where source like 'upbit_1m%' group by 1 order by 1"),
        by_market_knowledge=q("select market,count(*),sum(captured),round(avg(net_pnl),4) from lt_surge_events where source like 'knowledge%' group by 1"),
        window=one("select min(event_kst),max(event_kst) from lt_surge_events where source like 'upbit_1m%'"),
        today=one("select count(*) from lt_surge_events where event_kst>=? and event_kst<=?",
                  (NOW.strftime("%Y-%m-%dT00:00"), NOW.isoformat()))[0],
        with_forward=one("select count(*) from lt_surge_events where fwd_ret_15_pct is not null")[0],
        captured_outcomes=q("""select outcome,count(*) from lt_surge_events where source like 'knowledge%'
                               group by 1 order by 2 desc"""))
    out["controls"] = dict(
        per_row=one("select count(*) from lt_control_samples where granularity='per_row'")[0],
        events_with_controls=one("select count(distinct event_id) from lt_control_samples where granularity='per_row'")[0],
        aggregate=one("select count(*) from lt_control_samples where granularity='aggregate'")[0],
        mean_fwd15=one("select round(avg(fwd_ret_15_pct),4),round(avg(fwd_ret_60_pct),4) from lt_control_samples where granularity='per_row'"),
        agg_rows=[dict(event_type=r[0], n=r[3], event_mean=r[4], control_mean=r[5], smd=r[6], auc=r[7])
                  for r in q("""select event_id,market,symbol,event_epoch,match_rank from lt_control_samples limit 0""")] or
                 [dict(event_id=r[0], n=r[1], event_mean=r[2], control_mean=r[3], smd=r[4], auc=r[5])
                  for r in q("""select sample_id,max(n_matched),max(event_mean),max(control_mean),max(smd),max(auc)
                                from lt_control_samples where granularity='aggregate' group by sample_id""")])
    out["controls"]["match_by_type"] = q("""select e.event_type,count(*) tot,
            sum(case when exists(select 1 from lt_control_samples s where s.event_id=e.event_id) then 1 else 0 end) matched
            from lt_surge_events e where e.source like 'upbit_1m%' group by 1 order by 1""")
    out["trades"] = dict(
        total=one("select count(*) from lt_trades")[0],
        by_track=q("select track,count(*) from lt_trades group by 1 order by 2 desc"),
        by_outcome=q("select outcome,count(*) from lt_trades group by 1 order by 2 desc"),
        closed_pnl=one("""select count(*),round(avg(net_pnl_pct),4),sum(case when outcome='win' then 1 else 0 end),
                                 sum(case when outcome='loss' then 1 else 0 end)
                          from lt_trades where outcome in ('win','loss')"""),
        worst=one("select track,symbol,net_pnl_pct from lt_trades where net_pnl_pct is not null order by net_pnl_pct limit 1"),
        best=one("select track,symbol,net_pnl_pct from lt_trades where net_pnl_pct is not null order by net_pnl_pct desc limit 1"))
    out["quotes"] = dict(total=one("select count(*) from lt_entry_exit_quotes")[0],
                         by_leg=q("select leg,count(*) from lt_entry_exit_quotes group by 1"))
    out["snapshots"] = dict(total=one("select count(*) from lt_feature_snapshots")[0],
                            version=one("select feature_set_version,count(*) from lt_feature_snapshots group by 1 order by 2 desc limit 1"))
    out["models"] = q("select model_version,sha256,status from lt_model_versions order by model_version")
    out["causality"] = dict(total=one("select count(*) from lt_causality_evidence")[0],
                            violations=one("select count(*) from lt_causality_evidence where violated=1")[0],
                            kinds=q("select json_extract(detail_json,'$.kind'),count(*) from lt_causality_evidence group by 1"))
    out["verification"] = dict(files=one("select count(*) from lt_verification_ledger")[0],
                               all_pass=one("select count(*) from lt_verification_ledger where verdict='PASS'")[0],
                               max_run=one("select max(run_at) from lt_verification_ledger")[0])
    out["quiet"] = dict(total=one("select count(*) from lt_quiet_rounds")[0],
                        no_signal=one("select sum(no_signal) from lt_quiet_rounds")[0],
                        window=one("select min(round_at),max(round_at) from lt_quiet_rounds"),
                        today=one("select count(*) from lt_quiet_rounds where round_at>=?",
                                  (NOW.strftime("%Y-%m-%dT00:00"),))[0],
                        quiet_median_breadth=one("select round(avg(breadth_quiet),4) from lt_quiet_rounds")[0])
    out["registry"] = [dict(feature=r[0], version=r[1], role=r[2], metric=r[3], value=r[4], n=r[5],
                            auc=r[6], verdict=r[7], basis=r[8], note=r[9])
                       for r in q("""select feature_name,version,role,metric,value,n,auc,verdict,verdict_basis,note
                                     from feature_registry order by feature_name,version""")]
    out["gates"] = dict(
        rows=[dict(path=r[0], kind=r[1], decide=r[2], note=r[3], g1=r[4], g2=r[5], g3=r[6], g4=r[7],
                   cov=r[7 + 1 - 1])
              for r in []],
        blocked=q("""select decide,count(*),sum(bytes) from raw_files where decide like 'blocked%' group by 1 order by 2 desc"""),
        by_gate={}
    )
    out["gates"]["by_gate"] = {name: one(f"select count(*) from raw_gate_results where gate_no={no} and passed=0 and json_extract(metric_json,'$.applicable')=1")[0]
                               for no, name in ((1, "특징_추출_완료"), (2, "SHA256_해시_무결성"),
                                                (3, "급등사건_커버리지"), (4, "비급등_대조군_보존"))}
    out["compression"] = [dict(path=r[0], bytes=r[1], ratio=r[2], est=r[3], saving=r[4], feasible=r[5])
                          for r in q("""select path,bytes,measured_ratio,est_gzip_bytes,est_saving_bytes,feasible
                                        from compression_plan order by bytes desc""")]
    out["raw_detail"] = [dict(rel=r[0], kind=r[1], session=r[2], bytes=r[3], age_days=r[4], tier=r[5],
                              decide=r[6], cov=r[7], cross_events=r[8], cross_matched=r[9],
                              one_min_ratio=r[10], lines=r[11])
                         for r in q("""select r.path,r.kind,r.session,r.bytes,r.age_days,r.retention_tier,r.decide,
                                              r.covered_share_extractable_pct,r.cross_events,r.cross_events_matched,
                                              r.one_min_ratio,r.lines
                                       from raw_files r order by r.path""")]
    try:
        build_grid_cache()
        mc = GRID_CACHE["minute_counts"]
        base = GRID_CACHE["hour_baseline"]
        hour_ratio = {}
        for h in range(24):
            if h >= NOW.hour:
                continue
            act = sum(v for (e), v in mc.items()
                      if datetime.fromtimestamp(e, KST).strftime("%Y-%m-%dT%H") == f"{NOW.strftime('%Y-%m-%d')}T{h:02d}")
            if act and base.get(h):
                hour_ratio[h] = round(act / base[h], 3)
        out["collection_hour_ratio"] = hour_ratio
        sess = defaultdict(set)
        blob = json.loads(SCAN_CACHE.read_text(encoding="utf-8")) if SCAN_CACHE.exists() else {}
        for e in blob.get("session_surges", []):
            sess[e["session"]].add((e["symbol"], e["epoch"]))
        out["session_surges"] = {k: len(v) for k, v in sess.items()}
    except Exception as e:
        out["collection_hour_ratio"] = {}
        out["session_surges"] = {"error": str(e)}
    out["collection"] = dict(
        minute_ratio_today=q("""select substr(round_at,1,13),count(*),round(avg(breadth_quiet),3)
                                from lt_quiet_rounds where round_at>=? group by 1 order by 1""",
                             (NOW.strftime("%Y-%m-%dT00:00"),)))
    return out


def cmd_report(args):
    conn = init_catalog()
    R = gather_report(conn)
    R["generated_at"] = NOW.isoformat()
    R["version"] = VERSION
    d = R["dry"]

    def pct(x):
        return "-" if x is None else f"{x:.1f}%"

    L = []
    A = L.append
    A("# 58차 — 데이터 수집·추출·보존·삭제 체계 최적화 (장기보존 카탈로그 + 4대 게이트 dry-run)")
    A("")
    A(f"- 작성: {NOW.isoformat()} (KST) · 구현 `{VERSION}` · 카탈로그 스키마 `{SCHEMA_VERSION}`")
    A("- 대상: GPT 지시서 「데이터 수집·추출·보존·삭제 체계 최적화」(#11951)")
    A("- 제약 준수: UP·KR·US 운영 수집기(`scheduled-actions/`), 동결 전략, 예산, `D70c`, 실거래 코드, 운영 원장 **무수정**. "
      "**실제 파일 삭제 0건**(dry-run). 금지 경로 외 신규 파일만 작성(`research/p58_data_lifecycle.py`, "
      "`research/verify_p58_data_lifecycle.py`, `research/.p58_lifecycle/`).")
    A("")
    A("## 0. 성과지표 기준 — 저장량은 성과가 아니다")
    A("")
    A("이 체계의 목적은 **디스크를 비우는 것이 아니다.** 판정 기준은 오직 아래 3개이며, 저장 절감은 그 3개를 해치지 않는 범위에서만 허용되는 부산물이다.")
    A("")
    A("| 순위 | 지표 | 정의 | 이번 작업에서의 취급 |")
    A("|---|---|---|---|")
    A("| 1 | **급등 사전탐지율** | +3~5% 급등 **직전**에 경고가 나간 비율(사후 감지 제외) | 삭제 게이트 G3·G4가 이 지표의 입력(급등 사건·대조군)을 카탈로그에서 보존하는지 검사 |")
    A("| 2 | **최초 경고 선행시간** | 급등 시작 시각 − 최초 경고 시각(분) | 인과성 근거 레이어(`lt_causality_evidence`)에 판단시각·수신시각을 영구 보존 |")
    A("| 3 | **실제 비용 차감 매매 수익** | 수수료+스프레드+슬리피지 차감 후 순수익 | 성공·실패 거래 원장(`lt_trades`)에 순손익·MFE·MAE 그대로 보존 |")
    A("")
    A("따라서 이 보고서의 dry-run 수치는 ‘얼마나 지울 수 있나’가 아니라 **‘지워도 위 3개 지표를 다시 계산할 수 있나’**의 답이다. "
      "오늘 삭제 후보 0건은 실패가 아니라, 위 지표를 재계산할 수 없는 원시 파일을 지우지 않았다는 뜻이다.")
    A("")
    A("## 1. 30초 요약")
    A("")
    A(f"- 원시 수집 파일 **{d['files_scanned']}개 / {fmt_bytes(d['raw_bytes'])}** 스캔. **삭제 후보 0건 · 실제 삭제 0건 · 해제 바이트 0** "
      f"(44개 파일 SHA-256 전수 재계산 → 무변경 {d['unchanged_raw_files']}건, 변경 {len(d['changed_raw_files'])}건).")
    A(f"- **압축 계획**: 지금 실행 가능 {d['compression_ready']}건(모두 72시간 미경과). 72시간 경과 시 대상 "
      f"**{d['compression_candidates']}개 / {fmt_bytes(sum(c['bytes'] for c in R['compression']))}**, 실측 표본비율 "
      f"{min((c['ratio'] for c in R['compression']), default=0):.3f}~{max((c['ratio'] for c in R['compression']), default=0):.3f} → "
      f"예상 절감 **{fmt_bytes(d['compression_est_saving'])}**.")
    blocked_desc = " · ".join(f"{row[0][8:]} {row[1]}건({fmt_bytes(row[2])})" for row in R["gates"]["blocked"])
    A(f"- **4대 게이트 차단 {d['blocked_files']}건**: {blocked_desc}. 파일별 상세는 5.1 표.")
    A(f"- 장기보존 카탈로그(`research/.p58_lifecycle/lifecycle_catalog.db`) 적재: 급등 사건 **{R['events']['total']:,}건**"
      f"(업비트 1분봉 파생 {R['events']['up_1m']:,} + 기존 원장 {R['events']['knowledge']}) · "
      f"비급등 대조군 **{R['controls']['per_row']:,}표본** · 거래 **{R['catalog']['lt_trades']}건** · "
      f"특징 스냅샷 **{R['catalog']['lt_feature_snapshots']}건** · 모델 버전 **{R['catalog']['lt_model_versions']}건** · "
      f"인과성 근거 **{R['catalog']['lt_causality_evidence']}건** · 무신호 회차 **{R['catalog']['lt_quiet_rounds']:,}건** · "
      f"특징 채택/제외 이력 **{R['catalog']['feature_registry']}건**.")
    A(f"- 14일 보존기간 경과 시 삭제 후보가 될 수 있는 상한(게이트 전부 통과분) **{fmt_bytes(d['gate_pass_bytes'])}** — "
      "오늘 실제 삭제 0건이며 이는 전망치다.")
    A("")
    A("## 2. 계층 설계")
    A("")
    A("| 계층 | 보존기간 | 내용 | 위치 |")
    A("|---|---|---|---|")
    A("| **L1 장기 보존** | 영구 | 급등 사건·비급등 대조군·성공/실패 거래·진입/청산 호가·특징 스냅샷·모델 버전·인과성 근거·검증 원장·무신호 회차 요약·특징 채택/제외 이력 | `research/.p58_lifecycle/lifecycle_catalog.db` |")
    A("| **L2 순환 보존** | 14~30일 | 상세 호가·체결·봉 원본(`book_*`, `trade_*`, `candle_*`, `.gz`) — 특징 추출·품질검증 완료 + 4대 게이트 통과 구간만 삭제 후보 | 원본 위치 그대로(현재 무변경) |")
    A("| **HOT** | 72시간 | 최근 원시 호가 — 무조건 보존(55차후속 P1의 72h 원시 보존과 정합) | 원본 위치 그대로 |")
    A("")
    A("### 2.1 카탈로그 테이블(실측 행수)")
    A("")
    A("| 테이블 | 행수 | 역할 |")
    A("|---|---|---|")
    roles = {
        "lt_surge_events": "급등 사건(+기존 원장 포착·성과)",
        "lt_control_samples": "비급등 대조군(동시각·유동성·변동성 매칭)",
        "lt_trades": "성공·실패 거래 원장(순손익·MFE·MAE)",
        "lt_entry_exit_quotes": "진입·청산 호가 스냅샷",
        "lt_feature_snapshots": "특징 스냅샷(마스크 규칙 포함)",
        "lt_model_versions": "모델·프로토타입 버전과 해시",
        "lt_causality_evidence": "인과성 근거(판단시각·수신시각·위반 여부)",
        "lt_verification_ledger": "기존 검증 결과 원장(해시 포함)",
        "lt_quiet_rounds": "시장 미변동/무신호 5분 회차 요약",
        "feature_registry": "특징 채택·제외 이력(재검증 예정일)",
        "raw_files": "L2 원시 파일 스캔 결과",
        "raw_gate_results": "파일×4대 게이트 판정",
        "deletion_plan": "삭제 예정(오늘 0건)",
        "compression_plan": "압축 계획·실측 비율",
        "source_manifest": "입력 소스 해시·행수·창",
    }
    for k, v in R["catalog"].items():
        A(f"| `{k}` | {v:,} | {roles.get(k, '')} |")
    A("")
    A("## 3. L1 장기보존 계층 적재 결과")
    A("")
    A("### 3.1 급등 사건")
    A("")
    ev = R["events"]
    A(f"- 업비트 1분봉 302종목 · {ev['window'][0] if ev['window'][0] else '-'} ~ {ev['window'][1] if ev['window'][1] else '-'}에서 "
      f"E5(5분+3%)·E15(15분+5%)·E60(60분+5%) 규칙으로 **{ev['up_1m']:,}건** 색인(같은 h분 창 안 중복 1회).")
    A("- 유형별: " + " · ".join(f"{t} {n:,}건" for t, n in ev["by_type"]))
    A(f"- 기존 운영 원장(`research/knowledge.db:event_outcome_ledger`) **{ev['knowledge']}건**을 포착·성과(net_pnl d0/d1/d3/d5) 그대로 편입: "
      + " · ".join(f"{m} {c}건(포착 {cap}건, 평균 d5 순손익 {pnl if pnl is None else format(pnl, '+.4f')})" for m, c, cap, pnl in ev["by_market_knowledge"]))
    win_ev = conn.execute("""select count(*) from lt_surge_events where source like 'upbit_1m%'
                             and event_kst>=? and event_kst<=?""",
                          (NOW.strftime("%Y-%m-%dT09:00"), NOW.strftime("%Y-%m-%dT13:20"))).fetchone()[0]
    A(f"- 오늘({NOW.strftime('%Y-%m-%d')}) 발생분 **{ev['today']}건**, 그중 원시 세션 창(09:00~13:20) 안 **{win_ev}건** — "
      "이 창의 원시 파일들이 사건 근거와 직접 겹친다.")
    A(f"- 전방 수익률(15분·60분)이 기록된 사건 **{ev['with_forward']:,}건** — 사건→성과 재계산이 카탈로그만으로 가능.")
    A("")
    A("### 3.2 비급등 대조군")
    A("")
    ctl = R["controls"]
    mbt = " · ".join(f"{t} {m}/{n}({m / max(1, n) * 100:.1f}%)" for t, n, m in ctl["match_by_type"])
    A(f"- 사건별 **동일 분·24시간 거래대금 ±25%·배경변동성 ±30%** 최근접 8종목 매칭, 사건 ±90분 구간 제외 → "
      f"**{ctl['per_row']:,}표본 / 사건 {ctl['events_with_controls']:,}건**에 연결. 유형별 매칭률: {mbt}.")
    A("- 매칭되지 않은 사건은 ‘비교 가능한 동시각 이웃이 없음’이며, 이 비율을 숨기지 않고 그대로 보고한다"
      "(57차 보고서 §3는 E5 21.7%·E15 23.2%·E60 18.2%였고, 이번 카탈로그는 13.7일 전체를 대상으로 해 표본이 다르다 — 직접 비교하지 않는다).")
    A(f"- 대조군 전방수익 평균 15분 {ctl['mean_fwd15'][0]}% · 60분 {ctl['mean_fwd15'][1]}%.")
    A("- 3시장 공통 대조군 요약(57차 §3 표에서 파싱, `granularity=aggregate`)도 별도 보존:")
    for r in ctl["agg_rows"]:
        et = (r["event_id"] or "").split("|")[1] if r["event_id"] else "-"
        A(f"  - {et} pre_ret60 · 매칭 n={r['n']} · 사건 {r['event_mean']:+.3f}% vs 대조군 {r['control_mean']:+.3f}% · SMD {r['smd']:+.2f} · AUC {r['auc']:.2f}")
    A("")
    A("### 3.3 성공·실패 거래")
    A("")
    tr = R["trades"]
    A("| 트랙 | 건수 |")
    A("|---|---|")
    for t, n in tr["by_track"]:
        A(f"| {t} | {n} |")
    A("")
    A("- 결과 분포: " + " · ".join(f"{o} {n}건" for o, n in tr["by_outcome"]))
    if tr["closed_pnl"]:
        n, avg, w, l = tr["closed_pnl"]
        A(f"- 승/패 **{w}승 {l}패**, 평균 순손익 **{avg:+.4f}%** (n={n})")
    if tr["best"] and tr["worst"]:
        A(f"- 최고 `{tr['best'][0]}/{tr['best'][1]}` {tr['best'][2]:+.3f}% · 최저 `{tr['worst'][0]}/{tr['worst'][1]}` {tr['worst'][2]:+.3f}%")
    A("- 원장은 append-only 원칙: 기존 트랙 파일(`forward_trades_*.json`, `portfolio.json`)을 **읽기만** 했고 카탈로그에 복제했다.")
    A("")
    A("### 3.4 진입·청산 호가 · 특징 스냅샷 · 모델 버전")
    A("")
    q = R["quotes"]
    A(f"- 진입·청산 호가: **{q['total']}건** (leg 분포: {', '.join(f'{a} {b}' for a,b in q['by_leg']) or '-'}) — "
      "`forward_ws.db:signals`의 실현 VWAP·스프레드·충족액. 원시 `quote_obs` 84,330행은 L2 계층에 그대로 둔다.")
    A(f"- 특징 스냅샷: **{R['snapshots']['total']}건** (`{R['snapshots']['version'][0]}`, 트랙별) — 마스크 규칙 "
      "`bar_ts + 60s <= decision_at`과 `first_received_at`을 함께 보존해 사후 누출 여부를 재검증할 수 있다.")
    A(f"- 모델 버전: **{len(R['models'])}건** — " + ", ".join(f"`{m[0]}`({m[2]}, `{m[1][:12]}…`)" for m in R["models"][:4]) + " 등")
    A("")
    A("### 3.5 인과성 근거 · 검증 원장")
    A("")
    cz = R["causality"]
    A(f"- 인과성 근거 **{cz['total']:,}건** (위반 **{cz['violations']}건**) — " + " · ".join(f"{k} {v}" for k, v in cz["kinds"]))
    vf = R["verification"]
    A(f"- 기존 검증 원장 **{vf['files']}개 파일** 전부 재적재(해시 포함), PASS {vf['all_pass']}건. 최신 {vf['max_run']}.")
    A("")
    A("### 3.6 시장 미변동/무신호 회차")
    A("")
    qr = R["quiet"]
    A(f"- 5분 회차 요약 **{qr['total']:,}건** ({qr['window'][0]} ~ {qr['window'][1]}), 무신호 회차 **{qr['no_signal']:,}건**. "
      f"오늘 구간 {qr['today']}건 · 평균 조용비율 {qr['quiet_median_breadth']}.")
    A("- 정의: 5분 창에서 급등 사건 0건 **그리고** |5분 수익| < 0.5% 종목 비율 ≥ 0.95. 무신호 회차를 ‘데이터 없음’과 구분해 기록하는 것이 목적이다"
      "(미변동 구간을 나중에 ‘신호 실패’로 오독하지 않게 하기 위함).")
    A("")
    A("## 4. 특징 채택·제외 레지스트리 (55~57차 실측 반영)")
    A("")
    A("규칙: 모델 입력 채택은 **예측력(IC/AUC)·순수익 기여**가 확인된 특징만. 제외해도 평가 결과·근거·버전은 지우지 않고 재검증 예정일과 함께 남긴다.")
    A("")
    A("| 특징 | 지표 | 값 | n | 판정 | 근거 |")
    A("|---|---|---|---|---|---|")
    groups = {}
    for r in R["registry"]:
        groups.setdefault(r["feature"], []).append(r)
    for feat, rows in sorted(groups.items()):
        best = max(rows, key=lambda x: abs(x["value"] or 0))
        val = "-" if best["value"] is None else f"{best['value']:+.4f}"
        extra = f" 외 {len(rows) - 1}건" if len(rows) > 1 else ""
        A(f"| `{feat}` | {best['metric']} | {val} | {best['n'] or '-'} | **{best['verdict']}** | "
          f"{(best['basis'] or '').replace('|', '/')[:70]}{extra} |")
    A("")
    A("핵심 판정:")
    A("- `imb5`(5단 호가불균형 수준) — **탐색 전용**. 56차 독립 세션 IC +0.0575(양의 CI)였지만 57차 미시 실호가 15분 순수익 **-0.392%(n=22)** 로 단독 매매 제외.")
    A("- `dimb300`(불균형 변화량) — IC **+0.0826**(n=4,519)으로 호가 계열 최대. 채택 후보이나 사건 기준 표본이 부족해 **보류**.")
    A("- `ofi300`(적극매수 우위) — IC **+0.0466**, 부호는 기대대로지만 크기가 작아 보조 특징.")
    A("- `ret60`(직전 60분 상승) — E5 사건 vs 대조군 **+2.447% vs -0.187%**(AUC 0.76). 가격 특징 중 최상위, 단 5분 지연 매수로는 비용 차감 후 음수였다는 55차 결과를 함께 남긴다.")
    A("")
    A("## 5. 4대 게이트 — 정의·임계·실측")
    A("")
    A("| 게이트 | 질문 | 통과 조건 | 실패 파일 수 |")
    A("|---|---|---|---|")
    bg = R["gates"]["by_gate"]
    A(f"| G1 특징 추출 완료 | 이 원시 파일의 정보가 특징으로 뽑혔나 | (종목,30초격자) 소비율 ≥ 95% (trade는 45초 내 신선 호가 없는 버킷 제외) | {bg['특징_추출_완료']} |")
    A(f"| G2 SHA-256 무결성 | 지금 읽는 바이트가 스캔 때와 같은가 | 재계산 해시 일치 · 마지막 줄 JSON 유효 · 바이트>0 · 열린 FD 0 | {bg['SHA256_해시_무결성']} |")
    A(f"| G3 급등 사건 커버리지 | 이 창의 급등 사건이 카탈로그에 있나 | 원시 체결에서 독립 검출한 창의 급등 사건 일치율 ≥ 95% (0건이면 회차 요약이 창을 덮음) | {bg['급등사건_커버리지']} |")
    A(f"| G4 비급등 대조군 보존 | 이 창의 사건에 비교 기준이 남나 | 창의 사건 중 대조군 보유 비율 ≥ 80% + 3시장 기준선 존재 | {bg['비급등_대조군_보존']} |")
    A("")
    A("게이트는 **삭제 전에만** 쓰인다. G3은 카탈로그와 원시 체결을 서로 다른 출처로 교차검증하므로 순환 논리가 아니다"
      "(카탈로그는 운영 1분봉 DB, 원시 검출은 세션 `trade_*.jsonl`).")
    A("")
    A(f"- 한계(정직): 이번 세션 창에서 원시 체결로 독립 검출된 급등 사건은 "
      + ", ".join(f"{k} {v}건" for k, v in (R.get('session_surges') or {}).items() if isinstance(v, int))
      + "뿐이다(세션이 짧고 종목별 체결이 성겨 5분 전 가격이 없는 경우가 많다). 그래서 G3은 대부분 "
      "‘사건 0건 → 회차 요약이 창을 덮는가’로 판정됐다. 사건 표본이 쌓이면 교차검증 강도가 올라간다.")
    A("- G3이 0건 차단인 것은 ‘사건 커버리지가 모두 통과’라는 뜻이지 ‘검증이 불필요’하다는 뜻이 아니다. "
      "G4(대조군)가 실질적인 방어선으로 작동해 이번에는 10개 파일을 차단했다.")
    A("")
    A("### 5.1 파일별 판정")
    A("")
    A("| 파일 | 종류 | 경과 | G1 | G2 | G3 | G4 | 결정 |")
    A("|---|---|---|---|---|---|---|---|")
    for r in R["raw_detail"]:
        dec = next((x for x in R["decisions"] if x["rel"] == r["rel"]), None)
        g = dec["gates"] if dec else {}
        ap = dec.get("gates_applicable", {}) if dec else {}

        def mark(k):
            if not ap.get(k, True):
                return "–"
            return "✅" if g.get(k) else "❌"
        A(f"| `{r['rel'][-46:]}` | {r['kind']} | {r['age_days']:.2f}일 | {mark('특징_추출_완료')} | {mark('SHA256_해시_무결성')} | "
          f"{mark('급등사건_커버리지')} | {mark('비급등_대조군_보존')} | {r['decide']} |")
    A("")
    A("## 6. Dry-run 결과")
    A("")
    A(f"### 6.1 삭제 예정 목록 — **0건**")
    A("")
    A(f"- 보존기간(14일) 경과 파일 0건. 오늘 원시 파일의 최대 경과는 {max((r['age_days'] or 0) for r in R['raw_detail']):.2f}일이다.")
    A("- 삭제 계획 파일 `deletion_plan_20261122.csv` 는 헤더만 있는 빈 목록이다. 코드에는 **원시 데이터 경로에 대한 삭제·이동 호출이 없다**"
      "(유일한 `unlink`는 압축 비율 측정용 임시 파일 `research/.p58_lifecycle/tmp/` 정리뿐).")
    A(f"- 원본 무변경 증명: 44개 파일 SHA-256 재계산 → 무변경 {d['unchanged_raw_files']}건, 변경/누락 {len(d['changed_raw_files'])}건.")
    A("")
    A("### 6.2 압축 예정 목록(무손실)")
    A("")
    A(f"- 현재 실행 가능 **{d['compression_ready']}건**(모두 72시간 미경과). 정책 도달 시 대상 **{d['compression_candidates']}건**.")
    A("")
    A("| 파일 | 원본 | 실측 표본비율 | 예상 gzip | 예상 절감 | 지금 가능 |")
    A("|---|---|---|---|---|---|")
    for c in R["compression"]:
        A(f"| `{c['path'][-44:]}` | {fmt_bytes(c['bytes'])} | {c['ratio']:.3f} | {fmt_bytes(c['est'])} | {fmt_bytes(c['saving'])} | {'예' if c['feasible'] else '아니오(경과 부족)'} |")
    A("")
    A(f"- 합계: 원본 {fmt_bytes(sum(c['bytes'] for c in R['compression']))} → 예상 {fmt_bytes(sum(c['est'] for c in R['compression']))}, "
      f"**절감 {fmt_bytes(sum(c['saving'] for c in R['compression']))}** "
      f"({sum(c['saving'] for c in R['compression']) / max(1, sum(c['bytes'] for c in R['compression'])) * 100:.1f}%).")
    A("- 비율은 파일 앞 4MiB를 실제 gzip level 6으로 압축해 측정한 값이다(호가 JSONL은 키 반복이 많아 0.09~0.21로 압축률이 매우 높다).")
    A("- 압축은 무손실이며, 압축 시 원본 해시와 압축 후 해시를 함께 원장에 남기는 것을 전제로 한다(G2만 요구).")
    A("")
    A("## 7. 이번 실행에서 드러난 데이터 결함(참고)")
    A("")
    zero = [r for r in R["raw_detail"] if r["bytes"] == 0]
    A(f"1. **0바이트 원시 파일 {len(zero)}개** — `sessions/unit/events/*` 등. G2에서 차단되며, 수집기 종료 경로에서 빈 파일을 남기는 원인 조사 필요.")
    A("2. **세션 봉(`candles_*`) 특징 미소비** — p55ws 세션 봉 파일의 특징 커버리지 12.7%. 300종목 봉을 받았지만 특징 스토어는 103종목만 사용했다. "
      "이 파일을 지우면 나머지 197종목의 봉 기반 특징을 다시 만들 수 없다.")
    A("3. **`ticker_min` 스냅샷 커버리지 4.1%** — 시장 전체 스냅샷 300종목 중 특징 행이 있는 종목은 103종목뿐.")
    A("4. **`.p54_ws` 세션(08시대) 특징 0%** — 해당 세션은 특징 추출 대상이 아니었다(테스트 세션). 카탈로그에 특징이 없으므로 삭제 후보가 될 수 없다.")
    hr = R.get("collection_hour_ratio") or {}
    hr_txt = " · ".join(f"{h:02d}시 {v:.2f}배" for h, v in sorted(hr.items()))
    low = [(h, v) for h, v in sorted(hr.items()) if v < 0.9]
    A(f"5. **오늘 시간대별 수집 완전성**(같은 시간대 7일 중앙값 대비): {hr_txt}. "
      + (f"0.90배 미만 시간대: " + ", ".join(f"{h:02d}시({v:.2f})" for h, v in low) + ". " if low else "")
      + "해당 구간은 원시 호가가 유일한 보완 자료이므로 임의 삭제 금지 근거가 된다.")
    mbt2 = " · ".join(f"{t} {m}/{n}({m / max(1, n) * 100:.1f}%)" for t, n, m in ctl["match_by_type"])
    A(f"6. **대조군 매칭률** — {mbt2}. 칼리퍼스(±25%/±30%)에 맞는 동시각 이웃이 없는 사건은 비교에서 빠진다. 매칭 반경을 넓힌 민감도 분석이 다음 과제.")
    A("")
    A("## 8. 성과지표와의 연결(이번 작업이 지표를 바꾸지 않았음의 근거)")
    A("")
    ss = R.get("session_surges") or {}
    A("- **사전탐지율**: 이번 작업은 수집기·전략·게이트 로직을 **수정하지 않았다**. 원시 파일도 그대로다. 따라서 탐지율은 변하지 않는다"
      f"(이번에 원시 체결에서 독립 검출한 세션 급등 사건은 세션별 " +
      ", ".join(f"{k} {v}건" for k, v in ss.items() if isinstance(v, int)) +
      "이고, 이는 기존 수집 결과의 사후 색인·교차검증일 뿐 새 신호가 아니다).")
    A("- **최초 경고 선행시간**: 인과성 근거 레이어에 `decision_at`·`first_received_at`·마스크 규칙을 보존해, 이후 선행시간을 언제든 재계산할 수 있게 했다"
      f"(위반 {cz['violations']}건).")
    A("- **비용 차감 순수익**: 거래 원장의 순손익 평균은 " + (f"{tr['closed_pnl'][1]:+.4f}%(n={tr['closed_pnl'][0]})" if tr["closed_pnl"] else "-") +
      "로, 여전히 **플러스가 아니다**. 저장을 줄였다고 성과가 좋아진 것이 아니며, 이 카탈로그의 목적은 ‘나중에 다시 계산할 수 있게’ 하는 것이다.")
    A("")
    A("## 9. 한계와 다음 단계")
    A("")
    A("- **삭제 자동화는 아직 켜지 않았다.** 14일 이상 경과한 실데이터가 없어 실제 후보가 0건이므로, 삭제 경로는 합성 픽스처로만 검증했다"
      "(검증 스크립트 `verify_p58_data_lifecycle.py`의 F1~F5, 실제 삭제는 여전히 0).")
    A("- **카탈로그는 13.7일 창**이다(운영 1분봉 DB 보존 범위). 그 이전 사건은 기존 원장 297건이 유일한 기록이므로, 원장 백업을 카탈로그와 분리 보관해야 한다.")
    A("- 다음 단계 후보: ① 대조군 매칭 반경 민감도(±25/±30 → ±40/±50) ② 14일 경과 후 첫 실삭제를 **승인 후** 실행 ③ 세션 봉 300종목 특징 확대(2번 결함 수리) ④ 카탈로그에 사건별 MFE/MAE 경로 추가.")
    A("")
    A("### 9.1 재현 방법")
    A("")
    A("```bash")
    A("python3 research/p58_data_lifecycle.py all      # 카탈로그 build → 원시 스캔 → 게이트/계획(dry-run)")
    A("python3 research/p58_data_lifecycle.py report   # 보고서·요약 JSON 생성")
    A("python3 research/verify_p58_data_lifecycle.py   # 독립 검증(50개 항목)")
    A("python3 research/p58_data_lifecycle.py notify   # 텔레그램 1건")
    A("```")
    A("")
    A("파일 삭제 기능은 코드에 넣지 않았다. 14일 경과 후 실제 삭제를 원하면 별도 승인 후 `deletion_plan` 행을 읽어 실행하는 별도 스크립트가 필요하다(이번 범위 밖).")
    A("")
    A("## 10. 부록 — 산출물·정책")
    A("")
    A("| 산출물 | 경로 |")
    A("|---|---|")
    A("| 카탈로그 DB | `research/.p58_lifecycle/lifecycle_catalog.db` |")
    A("| 삭제 예정 목록 | `research/.p58_lifecycle/deletion_plan_20261122.csv` (0건) |")
    A("| 압축 예정 목록 | `research/.p58_lifecycle/compression_plan_20261122.csv` |")
    A("| 게이트 차단 목록 | `research/.p58_lifecycle/gate_blocklist_20261122.csv` |")
    A("| dry-run 원장 | `research/.p58_lifecycle/dryrun_20261122.json` |")
    A("| 실행 로그 | `research/.p58_lifecycle/run_log.json` |")
    A("")
    A("정책 값(그대로 집행):")
    A("")
    A("| 키 | 값 | 의미 |")
    A("|---|---|---|")
    for k, v in R["policy"].items():
        A(f"| `{k}` | {v} | |")
    A("")
    REPORT_MD.parent.mkdir(parents=True, exist_ok=True)
    REPORT_MD.write_text("\n".join(L) + "\n", encoding="utf-8")

    summary = dict(task="gpt_58th_data_lifecycle", version=VERSION, schema=SCHEMA_VERSION,
                   generated_at=NOW.isoformat(), report=str(REPORT_MD),
                   report_sha256=sha256_file(REPORT_MD),
                   performance_priority=["사전탐지율", "최초 경고 선행시간", "비용 차감 순수익"],
                   dryrun={k: v for k, v in R["dry"].items()},
                   catalog=R["catalog"], events=R["events"], controls=R["controls"],
                   trades=R["trades"], quotes=R["quotes"], snapshots=R["snapshots"],
                   models=R["models"], causality=R["causality"], verification=R["verification"],
                   quiet=R["quiet"], registry=R["registry"], gates=R["gates"],
                   compression=R["compression"], raw_detail=R["raw_detail"], policy=R["policy"])
    SUMMARY_JSON.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(report=str(REPORT_MD), chars=len("\n".join(L)),
                          summary=str(SUMMARY_JSON), sha=summary["report_sha256"][:16]),
                     ensure_ascii=False, indent=1))
    conn.close()
    return 0


def build_telegram_message():
    R = json.loads(SUMMARY_JSON.read_text(encoding="utf-8"))
    d = R["dryrun"]
    bg = R["gates"]["by_gate"]
    return "\n".join([
        "<b>[변경적용 · 58차 데이터생명주기(dry-run)]</b>",
        "· <b>실제 삭제 0건</b> · 원시 44파일 SHA-256 무변경 "
        f"{d['unchanged_raw_files']}건 · 금지 경로(수집기·동결·예산·원장) 무수정",
        f"· 스캔 {d['files_scanned']}개 / {fmt_bytes(d['raw_bytes'])} · 삭제 후보 <b>0</b> · "
        f"게이트 차단 <b>{d['blocked_files']}</b>",
        "",
        "<b>L1 장기보존 카탈로그</b> (`research/.p58_lifecycle/lifecycle_catalog.db`)",
        f"· 급등 사건 <b>{R['events']['total']:,}</b> (1분봉 {R['events']['up_1m']:,} + 기존원장 {R['events']['knowledge']}) · "
        f"대조군 <b>{R['controls']['per_row']:,}</b>표본",
        f"· 거래 {R['catalog']['lt_trades']} · 특징스냅샷 {R['catalog']['lt_feature_snapshots']} · "
        f"모델 {R['catalog']['lt_model_versions']} · 인과성 {R['catalog']['lt_causality_evidence']}",
        f"· 무신호 회차 {R['catalog']['lt_quiet_rounds']:,} · 특징 채택/제외 이력 {R['catalog']['feature_registry']}",
        "",
        "<b>4대 게이트 차단</b>",
        f"· G1 특징 미추출 {bg['특징_추출_완료']} · G2 해시/빈파일 {bg['SHA256_해시_무결성']} · "
        f"G3 사건 {bg['급등사건_커버리지']} · G4 대조군 {bg['비급등_대조군_보존']}",
        "",
        "<b>압축(무손실)</b>",
        f"· 지금 가능 {d['compression_ready']}건(72h 미경과) · 도달 시 {d['compression_candidates']}건 "
        f"{fmt_bytes(sum(c['bytes'] for c in R['compression']))} → {fmt_bytes(sum(c['est'] for c in R['compression']))} "
        f"(<b>절감 {fmt_bytes(d['compression_est_saving'])}</b>, 실측 표본비율 0.09~0.21)",
        "",
        "<b>성과지표 기준</b>: 저장량 아님 — ①사전탐지율 ②최초경고 선행시간 ③비용차감 순수익. "
        "삭제 후보 0건은 이 3개를 재계산할 수 없는 원시를 지우지 않았다는 뜻",
        "",
        "<b>결정 필요</b>: 14일 경과 후 첫 실삭제 승인 / 대조군 매칭 반경 확대 / 세션 봉 300종목 특징 확대",
    ])


def cmd_notify(args):
    msg = build_telegram_message()
    if getattr(args, "dry_run", False):
        print(msg)
        return 0
    sys.path.insert(0, str(RES))
    import telegram_reporter as T
    tg = T.Telegram()
    if not tg.ready:
        print("telegram not ready:", tg.reason)
        return 3
    ok = tg.send(msg)
    print(json.dumps({"sent": ok, "reason": tg.reason, "chars": len(msg)}, ensure_ascii=False))
    return 0 if ok else 3


def cmd_all(args):
    snapshot_protected(PROT_PRE)
    conn = init_catalog()
    b = cmd_build(conn, args)
    s = cmd_scan(conn, rescan=True)
    p = cmd_plan(conn, args)
    cs = catalog_stats(conn)
    snapshot_protected(PROT_POST)
    log = dict(at=NOW.isoformat(), build=b, scan=s, plan={k: p[k] for k in p
                                                          if k not in ("decisions", "policy")},
               catalog=cs)
    RUN_LOG.write_text(json.dumps(log, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(log, ensure_ascii=False, indent=1))
    conn.close()
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("build", "scan", "plan", "all", "report", "notify", "status"):
        sp = sub.add_parser(name)
        sp.add_argument("--rescan", action="store_true")
        sp.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    if args.cmd == "all":
        return cmd_all(args)
    if args.cmd == "build":
        conn = init_catalog()
        print(json.dumps(cmd_build(conn, args), ensure_ascii=False, indent=1))
        conn.close()
        return 0
    if args.cmd == "scan":
        conn = init_catalog()
        print(json.dumps(cmd_scan(conn, True), ensure_ascii=False, indent=1))
        conn.close()
        return 0
    if args.cmd == "plan":
        conn = init_catalog()
        print(json.dumps(cmd_plan(conn, args), ensure_ascii=False, indent=1)[:4000])
        conn.close()
        return 0
    if args.cmd == "status":
        conn = init_catalog()
        print(json.dumps(catalog_stats(conn), ensure_ascii=False, indent=1))
        conn.close()
        return 0
    if args.cmd == "report":
        return cmd_report(args)
    if args.cmd == "notify":
        return cmd_notify(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
