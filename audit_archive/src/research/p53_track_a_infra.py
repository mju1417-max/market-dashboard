#!/usr/bin/env python3
"""GPT 53차 트랙A — 전진 원장 재분류(P0) · 빠른 수신 경로 연구(P1) · 청산 호가 독립 계측(P3).

경계(불변)
  · 라이브 3시장 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영 원장 **무수정**.
  · `upbit_1m.db`·`p48_shadow.db`·p51/p52 산출물은 `mode=ro` 읽기만.
  · 쓰기는 `research/.p53_shadow/` 와 이 작업이 소유한 산출물(보고서·요약·검증결과)뿐.
  · 예약 액션 등록 없음 · AI 사용량 0(모든 단계가 셸에서 무과금 실행) · 주문 없음.

단계
  boundary [--first]   라이브 파일·DB 스냅샷(append-only 증명용)
  p0                   전진 계수 재분류·관측 구간 4분할·C 학습/평가 겹침 검사·일평균 15/예산일 교정
  priority             우선 감시 72종목 선정(24h 거래대금·최근 활동·점화 가능성) — 302 탐색 유지
  probe --seconds N    빠른 수신(P1) 실측 + 청산 호가(P3) 계측 (재개 가능한 시간 청크)
  p1                   빠른 수신 집계(지연 분포·API 호출률·수집기 영향 0)
  p3                   청산 호가 집계(both_sides_observed·124분 공백 사건)
  report               보고서·요약 JSON 생성
  telegram             완료 보고 텔레그램 직송
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import statistics
import sys
import time
import urllib.request
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SH = RES / ".p53_shadow"
SH.mkdir(parents=True, exist_ok=True)

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"
P48_META = RES / ".p48_shadow" / "lgbm_v16_frozen.json"
P51_FWD = RES / ".p51_shadow" / "forward_strict_p51.json"
P52_SHADOW = RES / ".p52_shadow"
SHADOW_DIR = WS / "scheduled-actions" / "🔬-up-shadow-수신정렬-연구" / "state"
TG_CONFIG = RES / ".telegram_config.json"

REPORT_PATH = RES / "reports" / "gpt_53rd_track_a_report_20261121.md"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_53rd_track_a_20261121.json"
TEST_PATH = RES / "test_results" / "verify_p53_track_a_20261121.json"

PROTOCOL_VERSION = "p53-trackA/1.0.0"
BUDGET_PER_DAY = 15
ORDER_KRW = 1_000_000.0
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDE", "KRW-USDS", "KRW-RLUSD", "KRW-PYUSD", "KRW-EURC"}

LIVE_FILES = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/fold_models.pkl",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p48_quotes.jsonl",
    "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
]
LIVE_LOG_FILES = {
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p48_quotes.jsonl",
    "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
}


# ══════════════════════════════════════════════════════════════════════
#  공통
# ══════════════════════════════════════════════════════════════════════
def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def iso(ts):
    if ts is None:
        return None
    return _dt.datetime.fromtimestamp(float(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(p)


def sha256_file(p, chunk=1 << 20):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def sha1_file(p, chunk=1 << 20):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def connect_ro(p=UP_DB):
    c = sqlite3.connect("file:%s?mode=ro" % str(p), uri=True, timeout=30.0)
    c.execute("PRAGMA query_only=1")
    return c


def pctl(a, q):
    a = sorted(a)
    if not a:
        return None
    i = max(0, min(len(a) - 1, int(round(q * (len(a) - 1)))))
    return a[i]


def mean(a):
    a = [x for x in a if x is not None]
    return round(sum(a) / len(a), 4) if a else None


def med(a):
    a = [x for x in a if x is not None]
    return round(statistics.median(a), 3) if a else None


def days_between(a, b):
    return round((b - a) / 86400.0, 4)


# ══════════════════════════════════════════════════════════════════════
#  boundary
# ══════════════════════════════════════════════════════════════════════
def db_checksum(cutoff_utc_str=None, max_rowid=None):
    """이미 존재하던 봉의 내용 체크섬 — append-only 증명.

    rowid 는 삽입 순서라 `rowid <= 스냅샷 시점 최대 rowid` 는 그때 있던 행 전체다.
    (업비트 수집기는 INSERT OR IGNORE 만 하므로 기존 행 수정은 이 체크섬이 잡는다.)
    """
    c = connect_ro()
    try:
        if max_rowid is not None:
            row = c.execute("select count(*), coalesce(sum(volume),0), coalesce(sum(close),0),"
                            " coalesce(sum(high*low),0), max(ts_utc), min(rowid), max(rowid) "
                            "from candles_1m where rowid<=?", (int(max_rowid),)).fetchone()
        else:
            row = c.execute("select count(*), coalesce(sum(volume),0), coalesce(sum(close),0),"
                            " coalesce(sum(high*low),0), max(ts_utc), min(rowid), max(rowid) "
                            "from candles_1m where ts_utc<=?", (cutoff_utc_str,)).fetchone()
        return dict(rows=int(row[0]), sum_volume=round(float(row[1]), 6), sum_close=round(float(row[2]), 6),
                    sum_highlow=round(float(row[3]), 6), max_ts=row[4],
                    min_rowid=row[5], max_rowid=row[6])
    finally:
        c.close()


def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            st = p.stat()
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p), bytes=st.st_size,
                                   mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST)
                                   .strftime("%Y-%m-%dT%H:%M:%S"))
        else:
            d["files"][rel] = dict(exists=False)
    c = connect_ro()
    try:
        rows, mx = c.execute("select count(*), max(ts_utc) from candles_1m").fetchone()
        probe = c.execute("select market, ts_utc, close from candles_1m where rowid % 8191 = 0 "
                          "order by rowid limit 400").fetchall()
        cutoff = _dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:00")
        max_rowid = int(c.execute("select max(rowid) from candles_1m").fetchone()[0])
        d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                       rows=int(rows), max_ts=mx, cutoff_utc=cutoff, max_rowid_at_snapshot=max_rowid,
                       checksum=db_checksum(max_rowid=max_rowid),
                       checksum_ts_cut=db_checksum(cutoff),
                       probe=[[r[0], r[1], float(r[2])] for r in probe])
    finally:
        c.close()
    cur = load(CURSOR, {}) or {}
    d["collector_cursor"] = {k: cur.get(k) for k in
                             ("last_unique_fetched", "last_api_requests", "last_http_status_counts",
                              "last_http_429_count", "http_429_total", "http_requests_total",
                              "last_priority_targets", "last_priority_fetched", "last_run_at")}
    return d


def boundary_compare():
    a = load(SH / "track_a_boundary_first.json")
    b = load(SH / "track_a_boundary.json")
    if not a or not b:
        return dict(ok=False, reason="missing")
    changed = [k for k in a["files"]
               if a["files"][k].get("sha1") != (b["files"].get(k) or {}).get("sha1")
               and k not in LIVE_LOG_FILES]
    logs = {}
    for k in LIVE_LOG_FILES:
        s0 = int((a["files"].get(k) or {}).get("bytes") or 0)
        s1 = int((b["files"].get(k) or {}).get("bytes") or 0)
        logs[k] = dict(bytes=[s0, s1], grew=s1 >= s0)
    da, db = a["db"], b["db"]
    same = da["sha256"] == db["sha256"]
    bad = []
    if not same:
        c = connect_ro()
        try:
            for m_, t_, cl in da.get("probe") or []:
                r = c.execute("select close from candles_1m where market=? and ts_utc=?",
                              (m_, t_)).fetchone()
                if r is None or abs(float(r[0]) - float(cl)) > 1e-9:
                    bad.append([m_, t_])
        finally:
            c.close()
    grew = int(db["rows"]) >= int(da["rows"])
    R0 = (da.get("max_rowid_at_snapshot") or (da.get("checksum") or {}).get("max_rowid"))
    chk_now = db_checksum(max_rowid=R0) if R0 else None
    chk_same = bool(chk_now) and chk_now.get("rows") == (da.get("checksum") or {}).get("rows") and \
        chk_now.get("sum_volume") == (da.get("checksum") or {}).get("sum_volume") and \
        chk_now.get("sum_close") == (da.get("checksum") or {}).get("sum_close")
    cur0, cur1 = a.get("collector_cursor") or {}, b.get("collector_cursor") or {}
    return dict(ok=(not changed) and (same or (grew and not bad and chk_same)) and all(
        v["grew"] for v in logs.values()),
        changed_live_files=changed, live_log_files=logs,
        db_unchanged=same, db_append_only=(same or (grew and not bad and chk_same)),
        db_rows=[da["rows"], db["rows"]], db_max_ts=[da["max_ts"], db["max_ts"]],
        db_existing_rows_checksum_same=chk_same,
        db_rowid_bound=R0, db_rows_at_snapshot_rows=[(da.get("checksum") or {}).get("rows"),
                                                     (chk_now or {}).get("rows")],
        db_new_rows=int(db["rows"]) - int(da["rows"]),
        db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=bad[:3],
        collector_http_429_total=[cur0.get("http_429_total"), cur1.get("http_429_total")],
        collector_last_unique_fetched=[cur0.get("last_unique_fetched"), cur1.get("last_unique_fetched")],
        n_files=len(a["files"]), first_at=a["at"], final_at=b["at"])


def stage_boundary(first=False):
    if first or not (SH / "track_a_boundary_first.json").exists():
        save(SH / "track_a_boundary_first.json", snapshot("start"))
    d = snapshot("final")
    save(SH / "track_a_boundary.json", d)
    print(json.dumps(boundary_compare(), ensure_ascii=False, indent=1))


# ══════════════════════════════════════════════════════════════════════
#  P0 — 전진 원장 재분류
# ══════════════════════════════════════════════════════════════════════
def p48_ledger():
    c = sqlite3.connect("file:%s?mode=ro" % P48_DB, uri=True)
    c.row_factory = sqlite3.Row
    tr = [dict(r) for r in c.execute("select * from tracking")]
    al = [dict(r) for r in c.execute("select * from alerts")]
    cols = [x[1] for x in c.execute("PRAGMA table_info(tracking)")]
    c.close()
    has_exit_quote_col = "exit_quote_at" in cols
    for r in tr:
        r.setdefault("exit_quote_at", None)
    la = [r for r in tr if r["cls"] == "live_actionable"]
    direct = [r for r in la if r["entry_src"] == "db" and r["exit_src"] == "db"]
    # 실수신 지연(봉 수신 시각) — 진입/청산
    rc = {}
    u = connect_ro()
    try:
        def lat(market, ts):
            if not ts:
                return None
            q = u.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                          (market, int(ts))).fetchone()
            return None if q is None else int(q[0]) - (int(ts) + 60)
        for r in direct:
            r["entry_receipt_lat_s"] = lat(r["market"], r["entry_at"])
            r["exit_receipt_lat_s"] = lat(r["market"], r["exit_at"])
    finally:
        u.close()
    el = [r["entry_receipt_lat_s"] for r in direct if r["entry_receipt_lat_s"] is not None]
    xl = [r["exit_receipt_lat_s"] for r in direct if r["exit_receipt_lat_s"] is not None]
    both_120 = [r for r in direct if r["entry_receipt_lat_s"] is not None
                and r["exit_receipt_lat_s"] is not None
                and r["entry_receipt_lat_s"] <= 120 and r["exit_receipt_lat_s"] <= 120]
    both_300 = [r for r in direct if r["entry_receipt_lat_s"] is not None
                and r["exit_receipt_lat_s"] is not None
                and r["entry_receipt_lat_s"] <= 300 and r["exit_receipt_lat_s"] <= 300]
    by = collections.Counter((r["entry_src"], r["exit_src"], r["status"]) for r in la)
    return dict(
        alerts_total=len(al), tracking_total=len(tr),
        alert_span=[iso(min(a["received_at"] for a in al)), iso(max(a["received_at"] for a in al))],
        live_actionable=len(la),
        live_actionable_span=[iso(min(r["decision_at"] for r in la)), iso(max(r["decision_at"] for r in la))],
        live_actionable_by_src=[dict(entry_src=k[0], exit_src=k[1], status=k[2], n=v)
                                for k, v in sorted(by.items(), key=lambda x: -x[1])],
        entry_quote_rows=sum(1 for r in la if r["entry_quote_at"]),
        direct_trades=len(direct), direct_markets=len({r["market"] for r in direct}),
        direct_span=[iso(min(r["decision_at"] for r in direct)), iso(max(r["decision_at"] for r in direct))],
        direct_net_mean_pct=round(sum(r["net_pct"] for r in direct) / len(direct), 4),
        direct_exit_mix=dict(collections.Counter(r["exit_reason"] for r in direct)),
        direct_entry_quote_rows=sum(1 for r in direct if r["entry_quote_at"]),
        direct_entry_receipt_lat_s=dict(n=len(el), p50=pctl(el, .5), p90=pctl(el, .9),
                                        max=max(el) if el else None,
                                        le120=sum(1 for v in el if v <= 120),
                                        le300=sum(1 for v in el if v <= 300)),
        direct_exit_receipt_lat_s=dict(n=len(xl), p50=pctl(xl, .5), p90=pctl(xl, .9),
                                       max=max(xl) if xl else None,
                                       le120=sum(1 for v in xl if v <= 120),
                                       le300=sum(1 for v in xl if v <= 300)),
        both_receipt_le120=len(both_120), both_receipt_le300=len(both_300),
        both_quote_observed=sum(1 for r in direct if r["entry_quote_at"] and r["exit_quote_at"]),
        exit_quote_columns_present=has_exit_quote_col,
        exit_quote_note=("tracking 스키마에 청산 호가 컬럼 자체가 없다 — 청산 호가는 이 원장에 한 번도 기록된 적이 없다"
                         if not has_exit_quote_col else "청산 호가 컬럼 존재, 값 기준 집계"))


def span_ledger():
    """관측 구간 4분할 — 겹침을 명시하고 더하지 않는다."""
    # 1) historical OOS (p52 A/B 표본)
    p01 = load(P52_SHADOW / "p01_train.json") or {}
    folds = []
    for var in ("A", "B"):
        for f in ((p01.get("variants") or {}).get(var) or {}).get("folds") or []:
            folds.append(dict(variant=var, fold=f["fold"], test_lo=f["test_lo_ts"], test_hi=f["test_hi_ts"],
                              test_rows=f["test_rows"]))
    abcd = load(P52_SHADOW / "track_b_abcd_shadow.json") or {}
    tbf = load(P52_SHADOW / "track_b_forward.json") or {}
    fw = (abcd.get("frozen_window") or {})
    prim = tbf.get("primary") or {}
    # 2) fold 경계 재계산(track B: 3631 회차, 5분)
    panel = load(P52_SHADOW / "track_b_panel.json") or {}
    rounds = int(panel.get("rounds") or 0)
    t0 = _dt.datetime.fromisoformat("2026-11-09T07:05:00+09:00").timestamp()
    tb_folds = []
    for i, (lo_f, hi_f) in enumerate([(0.40, 0.60), (0.60, 0.80), (0.80, 1.00)]):
        lo_i = int(rounds * lo_f)
        hi_i = int(rounds * hi_f)
        tr_end_i = lo_i - 12 - 6   # purge 60분 + embargo 30분 = 18회차(5분)
        tb_folds.append(dict(fold=i + 2, train_end=iso(t0 + tr_end_i * 300),
                             test_lo=iso(t0 + lo_i * 300), test_hi=iso(t0 + min(rounds - 1, hi_i - 1) * 300),
                             gap_min=round((lo_i - tr_end_i) * 5)))
    v16_cut = int((load(P48_META) or {}).get("train_cutoff_ts") or 0)
    v16_iso = (load(P48_META) or {}).get("train_cutoff_iso")
    frozen_start = _dt.datetime.fromisoformat(
        ((fw.get("window") or [None])[0]) or "2026-11-19T00:30:00+09:00").timestamp()
    frozen_end = _dt.datetime.fromisoformat(
        ((fw.get("window") or [None, None])[1]) or "2026-11-21T21:35:00+09:00").timestamp()
    hist_lo = _dt.datetime.fromisoformat("2026-11-14T07:50:00+09:00").timestamp()
    hist_hi = _dt.datetime.fromisoformat("2026-11-21T21:00:00+09:00").timestamp()
    rep_lo = _dt.datetime.fromisoformat(((prim.get("window") or [None])[0]) or
                                        "2026-11-21T04:10:00+09:00").timestamp()
    rep_hi = _dt.datetime.fromisoformat(((prim.get("window") or [None, None])[1]) or
                                        "2026-11-21T21:35:00+09:00").timestamp()
    freezes = dict(v16=load(P48_META).get("trained_at"), protocol_52=(load(P52_SHADOW / "track_b_protocol.json")
                                                                    or {}).get("frozen_at"))
    freeze_model = _dt.datetime.fromisoformat(freezes["v16"]).timestamp()
    now = time.time()
    label_gap_min = 60                     # 라벨 창 = 60분 → 잘린 경계 제외
    purge_gap_min = 90                     # purge 60 + embargo 30
    holdout_lo = v16_cut + label_gap_min * 60
    return dict(
        historical_OOS=dict(lo=iso(hist_lo), hi=iso(hist_hi), days=days_between(hist_lo, hist_hi),
                            note="p52 A/B 표본의 walk-forward OOS(52A 7.51일·52B 7.56일과 같은 창)"),
        post_training_holdout=dict(lo=iso(holdout_lo), hi=iso(hist_hi),
                                   days=days_between(holdout_lo, hist_hi),
                                   cutoff=iso(v16_cut), cutoff_iso=v16_iso,
                                   note="동결 v16 학습 절단(11-19 00:30) + 라벨 60분 이후만. 학습 라벨 창과 겹치는 60분 제외"),
        receipt_replay=dict(lo=iso(rep_lo), hi=iso(rep_hi), days=days_between(rep_lo, rep_hi),
                            note="실수신 타임스탬프 as-of 재생(52B §4.2). 새 데이터가 아니라 같은 과거의 재생"),
        true_prospective=dict(lo=iso(freeze_model), hi=iso(now), days=days_between(freeze_model, now),
                              note="동결 모델 파일 생성(11-21 16:17:42) 이후 라이브 결정만. 52차 프로토콜 동결은 21:43:16"),
        overlap=dict(
            holdout_inside_historical=days_between(max(hist_lo, holdout_lo), min(hist_hi, hist_hi)),
            historical_exclusive_before_holdout=days_between(hist_lo, holdout_lo),
            replay_inside_historical=days_between(max(hist_lo, rep_lo), min(hist_hi, rep_hi)),
            note="historical_OOS ⊃ post_training_holdout ⊃ (일부) receipt_replay 의 시간 포함관계. 네 구간을 더하면 안 된다."),
        fold_overlap=dict(
            v16_cutoff_iso=v16_iso, v16_window_start=iso(frozen_start), v16_window_end=iso(frozen_end),
            v16_window_days=days_between(frozen_start, frozen_end),
            v16_boundary_gap_min=round((frozen_start - v16_cut) / 60),
            p52_trackA_fold4_test_lo=[f["test_lo"] for f in folds if f["variant"] == "A" and f["fold"] == 4][0],
            p52_trackA_fold4_test_hi=[f["test_hi"] for f in folds if f["variant"] == "A" and f["fold"] == 4][0],
            p52_trackB_folds=tb_folds,
            purge_embargo_min=purge_gap_min,
            verdict=("v16 전진 창 시작이 학습 절단과 같은 시각 → 라벨 60분이 겹친다. 첫 60분(11-19 00:30~01:30)은 "
                     "전진이 아니므로 제외해야 한다. p52 폴드들은 학습 종료 후 90분 간격을 두므로 겹침 없음."),
            excluded_min_at_start=label_gap_min),
        freezes=freezes,
        folds_A_B=folds)


def verify_entries(p48, p51, tb):
    """전진 계수 3종의 정의 차이를 표로 고정."""
    return dict(
        A_52nd=dict(value=p48["both_quote_observed"], definition="실시간 호가로 진입·청산을 둘 다 관측한 거래",
                    sources=["p48 tracking 스키마(청산 호가 컬럼 없음)", "p52 §6.3"],
                    verdict="0 — p48 원장에 청산 호가 컬럼이 아예 없다(청산 호가는 한 번도 기록된 적 없음)"),
        B_52nd=dict(value=p48["direct_trades"],
                    definition="진입·청산 가격을 모두 DB 봉으로 채운 거래(이월 아님)",
                    sources=["p48 tracking entry_src=db & exit_src=db"],
                    verdict="46 — 호가는 0건. 봉 수신 지연 p50 253~255초"),
        B_group=dict(value=p48["both_receipt_le120"],
                     definition="그 46건 중 진입·청산 봉이 각각 마감 후 120초 내 수신된 거래",
                     sources=["bar_receipts 실수신"],
                     verdict="5 — 120초 기준으로도 대부분 후착. 진짜 실시간 체결 성과는 아직 0~5건"),
        frozen_45=dict(value=(fw_count(tb, "A_frozen_v16")), definition="동결 v16을 재적합 없이 적용한 패널 재생 신호",
                       sources=["track_b_abcd_shadow.frozen_window"], verdict="백테스트 재생 — 라이브 체결 아님"),
        replay_15=dict(value=15, definition="실수신 as-of 재생 0.726일의 A_v17 신호",
                       sources=["track_b_forward.primary"], verdict="리플레이 — 신규 전진 아님"),
        shadow_27=dict(value=len((load(P51_FWD) or {}).get("rows") or []),
                       definition="18:53~21:08 라이브 섀도 경보(51차 전진 원장)",
                       sources=["p51 forward_strict_p51.json"],
                       verdict="18 가격확인 전부 124분 공백의 백필 — 실시간 관측 청산 0"))


def fw_count(tb, arm):
    a = ((tb.get("frozen_window") or {}).get("arms") or {}).get(arm) or {}
    return a.get("signals")


def stage_p0():
    t0 = time.time()
    p48 = p48_ledger()
    p51 = load(P51_FWD) or {}
    tb = load(P52_SHADOW / "track_b_abcd_shadow.json") or {}
    tbf = load(P52_SHADOW / "track_b_forward.json") or {}
    spans = span_ledger()
    # 중복 제거: 라이브 섀도 원장(p48 alerts ∪ live_signals) 에서 키 기준
    keys_p48 = set()
    c = sqlite3.connect("file:%s?mode=ro" % P48_DB, uri=True)
    for mk, bar, model in c.execute("select market, bar_at, model from alerts"):
        keys_p48.add((mk, int(bar), model))
    c.close()
    live = []
    for fn in ("live_signals.jsonl", "v16_signals.jsonl"):
        p = SHADOW_DIR / fn
        if p.exists():
            for line in p.read_text(encoding="utf-8").splitlines():
                try:
                    live.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    keys_live = {(r["market"], int(r["bar_ts"]), r["model"]) for r in live}
    quotes = []
    qp = SHADOW_DIR / "p48_quotes.jsonl"
    if qp.exists():
        for line in qp.read_text(encoding="utf-8").splitlines():
            try:
                quotes.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    # 일평균 교정
    budget_days = 8
    d_avg = dict(
        budget_per_day=BUDGET_PER_DAY,
        budget_days=budget_days,
        quota_alerts=15 * budget_days,
        realized_priced_forward=p48["direct_trades"],
        per_budget_day=round(p48["direct_trades"] / budget_days, 2),
        per_observed_day_52B=6.08,
        per_observed_day_note="52B 표기가 쓴 7.56일(관측일) — 예산일이 아니다",
        days_to_300_at_5_75=round(300 / (p48["direct_trades"] / budget_days), 1),
        days_to_300_old_claim=20,
        fix=("알림 일평균은 **15.0/예산일**(할당 쿼터)이고, 실제 전진 가격확인은 5.75/예산일이다. "
             "52B 승격 게이트의 '300건까지 20일'은 15/일 가정이므로 틀렸다 — 실측 5.75/일이면 약 52일이다."))
    res = dict(
        generated_at=now_iso(), protocol=PROTOCOL_VERSION, runtime_s=round(time.time() - t0, 1),
        p48=p48,
        p51_forward=dict(rows=len(p51.get("rows") or []),
                         population=(p51.get("population") or {}).get("all"),
                         freeze_iso=p51.get("freeze_iso"),
                         credit_gap=p51.get("credit_gap")),
        p52=dict(frozen_window=(tb.get("frozen_window") or {}).get("arms"),
                 frozen_model=(tb.get("frozen_window") or {}).get("model"),
                 gate=tb.get("gate"),
                 receipt_replay=(tbf.get("primary") or {}).get("arms")),
        shadow_ledger=dict(live_signals=len([x for x in live if x.get("model") != "lightgbm_v16"]),
                           v16_signals=len([x for x in live if x.get("model") == "lightgbm_v16"]),
                           quotes=len(quotes),
                           quote_span=[iso(min(q["quote_at"] for q in quotes)) if quotes else None,
                                       iso(max(q["quote_at"] for q in quotes)) if quotes else None],
                           live_span=[iso(min(r["decision_at"] for r in live)) if live else None,
                                      iso(max(r["decision_at"] for r in live)) if live else None],
                           unique_keys_p48=len(keys_p48), unique_keys_live=len(keys_live),
                           overlap_keys=len(keys_p48 & keys_live),
                           union_keys=len(keys_p48 | keys_live)),
        spans=spans,
        forward_counts=verify_entries(p48, p51, {"frozen_window": tb.get("frozen_window") or {}}),
        daily_average=d_avg)
    save(SH / "track_a_p0_forward_ledger.json", res)
    print(json.dumps({k: res[k] for k in ("p48", "daily_average")}, ensure_ascii=False, indent=1)[:4000])
    return res


# ══════════════════════════════════════════════════════════════════════
#  우선 감시 72종목
# ══════════════════════════════════════════════════════════════════════
def universe302():
    d = load(RES / ".p45_shadow" / "audit302_state.json") or {}
    ms = d.get("markets") or []
    if not ms:
        d = load(RES / ".p45_shadow" / "panel.json") or {}
        ms = d.get("markets") or []
    return list(ms)


def turnover_24h(c, cutoff_iso):
    rows = c.execute("select market, sum(volume*close) tv, count(*) n, sum(volume) v "
                     "from candles_1m where ts_utc>=? group by market", (cutoff_iso,)).fetchall()
    return {r[0]: dict(tv=float(r[1] or 0), n=int(r[2] or 0), vol=float(r[3] or 0)) for r in rows}


def stage_priority():
    uni = [m for m in universe302() if m not in STABLE]
    c = connect_ro()
    try:
        now = _dt.datetime.now(UTC)
        cut = (now - _dt.timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:00")
        cut60 = (now - _dt.timedelta(minutes=60)).strftime("%Y-%m-%dT%H:%M:00")
        tv = turnover_24h(c, cut)
        act = {r[0]: dict(n=int(r[1]), tv=float(r[2] or 0)) for r in c.execute(
            "select market, count(*), sum(volume*close) from candles_1m where ts_utc>=? group by market",
            (cut60,))}
        last = {r[0]: r[1] for r in c.execute("select market, max(ts_utc) from candles_1m group by market")}
        # 점화 가능성: 최근 60분 5분 변동·거래대금 가속
        feats = {}
        for m in uni:
            rows = c.execute("select ts_utc, close, volume from candles_1m where market=? "
                             "and ts_utc>=? order by ts_utc", (m, cut)).fetchall()
            if len(rows) < 30:
                continue
            cl = [float(r[1]) for r in rows]
            vo = [float(r[2]) for r in rows]
            ret5 = cl[-1] / cl[-6] - 1 if len(cl) > 6 else 0.0
            ret15 = cl[-1] / cl[-16] - 1 if len(cl) > 16 else 0.0
            buckets = [sum(vo[i:i + 5]) for i in range(0, len(vo) - 4, 5)]
            z = 0.0
            if len(buckets) >= 6:
                mu = statistics.mean(buckets[:-1])
                sd = statistics.pstdev(buckets[:-1]) or 1e-9
                z = (buckets[-1] - mu) / sd
            feats[m] = dict(ret5=round(ret5, 5), ret15=round(ret15, 5), z5=round(z, 3),
                            price=cl[-1], n=len(rows))
    finally:
        c.close()
    scored = []
    for m in uni:
        t = tv.get(m) or {}
        f = feats.get(m) or {}
        if not t or not f:
            continue
        ign = max(0.0, f["ret5"]) * max(0.0, f["z5"]) + max(0.0, f["ret15"]) * 2.0
        scored.append(dict(market=m, tv24h_krw=t["tv"], tv24h_eok=round(t["tv"] / 1e8, 2),
                           bars24h=t["n"], bars60=((act.get(m) or {}).get("n") or 0),
                           tv60_krw=(act.get(m) or {}).get("tv") or 0.0,
                           last_bar=last.get(m), price=f["price"], ret5=f["ret5"], ret15=f["ret15"],
                           z5=f["z5"], ignition=round(ign, 5),
                           rank_tv=None, rank_mix=None))
    scored.sort(key=lambda x: -x["tv24h_krw"])
    for i, s in enumerate(scored):
        s["rank_tv"] = i + 1
    tv72 = scored[:72]
    # 혼합 점수(우선순위 = 거래대금 순위 + 점화 순위) — 상위 72 중 점화 상위 12는 별도 표기
    ign_rank = sorted(tv72, key=lambda x: -x["ignition"])
    for i, s in enumerate(ign_rank):
        s["rank_ign"] = i + 1
    prio = sorted(tv72, key=lambda x: x["rank_tv"])
    out = dict(generated_at=now_iso(), universe=len(uni), universe_source="p45 audit302 (302종목, 2026-11-21)",
               stable_excluded=sorted(STABLE & set(universe302())),
               selection=("24h 거래대금 상위 72(라이브 수집기 우선 감시와 같은 규칙). 302 탐색은 그대로 두고 "
                          "관측만 72로 좁힌다. 점화 점수는 순위 참고용으로 함께 남긴다."),
               priority=[p["market"] for p in prio], details=prio,
               top_ignition=[dict(market=s["market"], ignition=s["ignition"], ret5=s["ret5"], z5=s["z5"],
                                  rank_tv=s["rank_tv"]) for s in ign_rank[:12]])
    save(SH / "track_a_priority.json", out)
    print(json.dumps(dict(n=len(out["priority"]), first=out["priority"][:10],
                          top_ignition=out["top_ignition"][:6]), ensure_ascii=False, indent=1))
    return out


# ══════════════════════════════════════════════════════════════════════
#  probe — 빠른 수신 + 청산 호가 (재개 가능)
# ══════════════════════════════════════════════════════════════════════
def api_get(url, timeout=10):
    t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": "p53-research/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = json.loads(r.read().decode())
        hdr = dict(r.getheaders())
    return body, hdr, time.time() - t0


class ApiClient:
    """keep-alive 재사용 클라이언트 — 요청당 실측 0.63초 → 0.13초(수집기와 같은 방식)."""

    def __init__(self, host="api.upbit.com", timeout=10):
        import http.client
        self._hc = http.client
        self.host = host
        self.timeout = timeout
        self.conn = None

    def _connect(self):
        self.conn = self._hc.HTTPSConnection(self.host, timeout=self.timeout)

    def get(self, path):
        t0 = time.time()
        for attempt in (0, 1):
            try:
                if self.conn is None:
                    self._connect()
                self.conn.request("GET", path, headers={"User-Agent": "p53-research/1.0",
                                                        "Accept": "application/json"})
                r = self.conn.getresponse()
                raw = r.read()
                hdr = dict(r.getheaders())
                if r.status != 200:
                    raise RuntimeError("HTTP %s" % r.status)
                return json.loads(raw.decode()), hdr, time.time() - t0
            except Exception:
                try:
                    self.conn.close()
                except Exception:  # noqa: BLE001
                    pass
                self.conn = None
                if attempt:
                    raise
        return None, {}, time.time() - t0

    def close(self):
        try:
            self.conn.close()
        except Exception:  # noqa: BLE001
            pass


def _append(path, obj):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_last_jsonl(path, n=1):
    if not Path(path).exists():
        return []
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    return [json.loads(x) for x in lines[-n:] if x.strip()]


def probe_state():
    st = load(SH / "track_a_probe_state.json", {}) or {}
    st.setdefault("started_at", None)
    st.setdefault("api", dict(ticker=0, candle=0, orderbook=0, errors=0))
    st.setdefault("last_5min_cycle", None)
    st.setdefault("last_10min_cycle", None)
    st.setdefault("candle_rot", 0)
    st.setdefault("cooldown", {})
    st.setdefault("chunks", 0)
    return st


def save_probe_state(st):
    save(SH / "track_a_probe_state.json", st)


def market_bars(c, market, limit=70):
    rows = c.execute("select ts_utc, close, high, low, volume from candles_1m where market=? "
                     "order by ts_utc desc limit ?", (market, limit)).fetchall()
    rows.reverse()
    return [(int(_dt.datetime.strptime(r[0], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()),
             float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows]


def make_candidates(c, prio, kind, k, now):
    """DB 1분봉으로 점화 후보를 만든다(미래 정보 없음: 마지막 마감봉까지만)."""
    out = []
    for m in prio:
        bars = market_bars(c, m)
        if len(bars) < 66:
            continue
        cl = [b[1] for b in bars]
        vo = [b[4] for b in bars]
        if cl[-1] < 10:
            continue
        ret5 = cl[-1] / cl[-6] - 1
        ret15 = cl[-1] / cl[-16] - 1
        b5 = [sum(vo[i:i + 5]) for i in range(len(vo) - 65, len(vo) - 4, 5)]
        z = 0.0
        if len(b5) >= 6:
            mu = statistics.mean(b5[:-1])
            sd = statistics.pstdev(b5[:-1]) or 1e-9
            z = (b5[-1] - mu) / sd
        tv60 = sum(vo[-60:][i] * cl[-60:][i] for i in range(60))
        score = max(0.0, z) * max(0.0, ret5) + max(0.0, ret15)
        last_close_at = bars[-1][0] + 60
        if kind == "contract60":
            ok = ret5 >= 0.005 and z >= 2.0 and tv60 >= 1e8
        else:
            ok = ret5 >= 0.002 and tv60 >= 5e7
        if ok:
            out.append(dict(market=m, score=round(score, 5), ret5=round(ret5, 5), ret15=round(ret15, 5),
                            z=round(z, 3), tv60=tv60, price=cl[-1], signal_at=int(last_close_at),
                            last_bar_at=int(bars[-1][0]), now=int(now)))
    out.sort(key=lambda x: -x["score"])
    return out[:k]


def stage_probe(seconds, interval_ticker=3.0, interval_book=4.0):
    import importlib.util
    spec = importlib.util.spec_from_file_location("p53rec", SH / "exit_quote_recorder.py")
    rec_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rec_mod)
    rec = rec_mod.Recorder()
    cli = ApiClient()

    pr = load(SH / "track_a_priority.json") or {}
    prio = pr.get("priority") or []
    if not prio:
        raise SystemExit("run --stage priority first")
    st = probe_state()
    deadline = time.time() + float(seconds)
    if st["started_at"] is None:
        st["started_at"] = now_iso()
        st["started_ts"] = time.time()
    st["chunks"] = int(st.get("chunks") or 0) + 1
    last_tick = 0.0
    last_book = 0.0
    last_candle_min = None
    minute_idx = int(st.get("minute_idx") or 0)
    last_trade_ts = {}
    ticker_markets = prio
    n_t = n_c = n_o = 0
    c = connect_ro()
    try:
        while time.time() < deadline:
            now = time.time()
            # ── 1) ticker: 3초마다 72종목 한 번
            if now - last_tick >= interval_ticker:
                last_tick = now
                try:
                    body, hdr, dt = cli.get("/v1/ticker?markets=" + ",".join(ticker_markets))
                    rcv = time.time()
                    n_t += 1
                    for t in body:
                        ts_ms = round(float(t["trade_timestamp"]) / 1000.0, 3)
                        if last_trade_ts.get(t["market"]) == ts_ms:
                            continue
                        last_trade_ts[t["market"]] = ts_ms
                        _append(SH / "track_a_ticker_samples.jsonl",
                                dict(at=round(rcv, 3), market=t["market"], trade_ts=ts_ms,
                                     price=float(t["trade_price"]),
                                     tv24=float(t.get("acc_trade_price_24h") or 0)))
                    _append(SH / "track_a_api_log.jsonl", dict(at=round(rcv, 3), group="ticker", ok=True,
                                                       n=len(body), ms=round(dt * 1000, 1),
                                                       remaining=hdr.get("Remaining-Req")))
                except Exception as e:  # noqa: BLE001
                    _append(SH / "track_a_api_log.jsonl", dict(at=round(now, 3), group="ticker", ok=False,
                                                       err=type(e).__name__))
            # ── 2) orderbook: 4초마다(계측기 진입/청산)
            if now - last_book >= interval_book:
                last_book = now
                try:
                    body, hdr, dt = cli.get("/v1/orderbook?markets=" + ",".join(ticker_markets))
                    rcv = time.time()
                    n_o += 1
                    rows = {b["market"]: b for b in body if isinstance(b, dict) and b.get("market")}
                    rec.on_book(rows, rcv)
                    _append(SH / "track_a_api_log.jsonl", dict(at=round(rcv, 3), group="orderbook", ok=True,
                                                       n=len(body), ms=round(dt * 1000, 1),
                                                       remaining=hdr.get("Remaining-Req")))
                except Exception as e:  # noqa: BLE001
                    _append(SH / "track_a_api_log.jsonl", dict(at=round(now, 3), group="orderbook", ok=False,
                                                       err=type(e).__name__))
            rec.expire_stale(now)
            # ── 3) 후보 생성(5분/10분 회차)
            minute = int(now // 60)
            if st.get("last_5min_cycle") != minute and minute % 5 == 0:
                cand = make_candidates(c, prio, "contract60", 3, now)
                fresh = (now - float(st.get("started_ts") or now)) < 900.0
                for x in cand if fresh else []:
                    lastm = (st["cooldown"].get(x["market"]) or 0)
                    if now - lastm < 1800:
                        continue
                    st["cooldown"][x["market"]] = now
                    rec.submit(x["market"], x["signal_at"], now - 5, now, "contract60", "zvol_ign",
                               5.0, -3.0, 60.0)
                    _append(SH / "track_a_candidates.jsonl",
                            dict(cohort="contract60", market=x["market"], signal_at=x["signal_at"],
                                 decision_at=now, score=x["score"], ret5=x["ret5"], z=x["z"]))
                st["last_5min_cycle"] = minute
            if st.get("last_10min_cycle") != minute and minute % 10 == 0:
                cand = make_candidates(c, prio, "probe5", 6, now)
                for x in cand:
                    rec.submit(x["market"], x["signal_at"], now - 5, now, "probe5", "ignition_probe",
                               2.0, -1.5, 5.0)
                    _append(SH / "track_a_candidates.jsonl",
                            dict(cohort="probe5", market=x["market"], signal_at=x["signal_at"],
                                 decision_at=now, score=x["score"], ret5=x["ret5"], z=x["z"]))
                st["last_10min_cycle"] = minute
            # ── 4) candle: 매분 72종목을 분 안에 고르게(1.28 req/s) 받는다.
            #      분 경계 직후 6종목은 즉시 버스트(0.3초 간격) → 교환소 공개 지연의 하한을 잰다.
            cur_min = int(now // 60)
            elapsed = now - cur_min * 60
            order = prio[(cur_min % len(prio)):] + prio[:(cur_min % len(prio))]
            if last_candle_min != cur_min:
                last_candle_min = cur_min
                minute_idx = 0
                # 분 경계 직후 6종목 즉시(0.3초 간격) — 교환소 공개 지연의 하한
                for k in range(6):
                    if time.time() >= deadline:
                        break
                    mk = order[k]
                    try:
                        body, hdr, dt = cli.get("/v1/candles/minutes/1?market=%s&count=2" % mk)
                        rcv = time.time()
                        n_c += 1
                        for cd in body:
                            bts = int(_dt.datetime.strptime(cd["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                                      .replace(tzinfo=UTC).timestamp())
                            if bts + 60 <= cur_min * 60:
                                _append(SH / "track_a_candle_receipts.jsonl",
                                        dict(market=mk, bar_ts=bts, recv_at=round(rcv, 3),
                                             close=float(cd["trade_price"]), idx=k, phase="burst",
                                             ms=round(dt * 1000, 1), remaining=hdr.get("Remaining-Req")))
                    except Exception as e:  # noqa: BLE001
                        _append(SH / "track_a_api_log.jsonl", dict(at=round(time.time(), 3), group="candles",
                                                           ok=False, err=type(e).__name__))
                    time.sleep(max(0.0, 0.30 - dt))
                minute_idx = 6
            want = 72 if elapsed >= 56 else min(72, int(elapsed / 0.72) + 1)
            if minute_idx < want and minute_idx < 72:
                mk = order[minute_idx]
                try:
                    body, hdr, dt = cli.get("/v1/candles/minutes/1?market=%s&count=2" % mk)
                    rcv = time.time()
                    n_c += 1
                    for cd in body:
                        bts = int(_dt.datetime.strptime(cd["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                                  .replace(tzinfo=UTC).timestamp())
                        if bts + 60 <= cur_min * 60:      # 마감된 봉만
                            _append(SH / "track_a_candle_receipts.jsonl",
                                    dict(market=mk, bar_ts=bts, recv_at=round(rcv, 3),
                                         close=float(cd["trade_price"]), idx=minute_idx,
                                         ms=round(dt * 1000, 1), remaining=hdr.get("Remaining-Req")))
                except Exception as e:  # noqa: BLE001
                    _append(SH / "track_a_api_log.jsonl", dict(at=round(time.time(), 3), group="candles",
                                                               ok=False, err=type(e).__name__))
                minute_idx += 1
                st["minute_idx"] = minute_idx
                time.sleep(max(0.0, 0.72 - dt))
            # ── 5) 수집기 영향 관측
            if int(now) % 30 == 0 and st.get("watch_mark") != int(now) // 30:
                st["watch_mark"] = int(now) // 30
                cur = load(CURSOR, {}) or {}
                _append(SH / "track_a_collector_watch.jsonl",
                        dict(at=round(now, 1), last_unique_fetched=cur.get("last_unique_fetched"),
                             last_api_requests=cur.get("last_api_requests"),
                             last_http_429_count=cur.get("last_http_429_count"),
                             http_429_total=cur.get("http_429_total"),
                             last_run_at=cur.get("last_run_at")))
            time.sleep(0.05)
    finally:
        c.close()
        cli.close()
    st["api"]["ticker"] += n_t
    st["api"]["candle"] += n_c
    st["api"]["orderbook"] += n_o
    save_probe_state(st)
    out = dict(seconds=seconds, ticker=n_t, candle=n_c, orderbook=n_o, recorder=rec.snapshot_counts(),
               chunk=int(st["chunks"]))
    print(json.dumps(out, ensure_ascii=False))


# ══════════════════════════════════════════════════════════════════════
#  P1 집계 — 빠른 수신 경로
# ══════════════════════════════════════════════════════════════════════
def stage_p1():
    pr = load(SH / "track_a_priority.json") or {}
    prio = pr.get("priority") or []
    st = load(SH / "track_a_probe_state.json", {}) or {}
    recs = [json.loads(x) for x in (SH / "track_a_candle_receipts.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()] \
        if (SH / "track_a_candle_receipts.jsonl").exists() else []
    ticks = [json.loads(x) for x in (SH / "track_a_ticker_samples.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()] \
        if (SH / "track_a_ticker_samples.jsonl").exists() else []
    apis = [json.loads(x) for x in (SH / "track_a_api_log.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()] \
        if (SH / "track_a_api_log.jsonl").exists() else []
    # 창
    t_lo = min([r["recv_at"] for r in recs] + [t["at"] for t in ticks] + [1e12])
    t_hi = max([r["recv_at"] for r in recs] + [t["at"] for t in ticks] + [0])
    # ── 캔들 경로(정확한 마감봉 수신)
    lat = {}
    min_phase = {}
    for r in recs:
        k = (r["market"], r["bar_ts"])
        v = r["recv_at"] - (r["bar_ts"] + 60)
        if k not in lat or v < lat[k]:
            lat[k] = v
            min_phase[k] = r.get("phase") or "stream"
    per_market = collections.defaultdict(list)
    for (mk, b), v in lat.items():
        per_market[mk].append(v)
    per_med = sorted(statistics.median(v) for v in per_market.values() if len(v) >= 3)
    allv = sorted(lat.values())
    # ── 티커 경로(가격 지식)
    tk = collections.defaultdict(list)
    for r in ticks:
        tk[r["market"]].append(r["at"])
    tick_lat = []
    for mk, ats in tk.items():
        ats.sort()
        s = int(t_lo)
        b = (s // 60 + 1) * 60
        while b < t_hi and len(tick_lat) < 20000:
            i = 0
            while i < len(ats) and ats[i] < b:
                i += 1
            if i < len(ats):
                tick_lat.append(ats[i] - b)
            b += 60
    # ── API 호출률
    span_min = max(1e-9, (t_hi - t_lo) / 60.0)
    grp = collections.Counter()
    per_sec = collections.Counter()
    rem_min = {}
    errs = collections.Counter()
    for a in apis:
        if a.get("ok"):
            grp[a["group"]] += 1
            per_sec[int(a["at"])] += 1
            rem = a.get("remaining")
            if rem:
                try:
                    sec = rem.split("sec=")[-1]
                    rem_min[a["group"]] = min(int(sec), rem_min.get(a["group"], 10 ** 9))
                except Exception:  # noqa: BLE001
                    pass
        else:
            errs[a.get("group", "?")] += 1
    # 캔들 호출 수 = (market, recv_at) 고유 쌍 — 성공 1회당 한 쌍(응답 2봉)
    n_candle_calls = len({(r["market"], r["recv_at"]) for r in recs})
    if n_candle_calls:
        grp["candles"] = n_candle_calls
    api_block = dict(span_min=round(span_min, 1), calls=dict(grp), calls_total=sum(grp.values()),
                     calls_per_min={k: round(v / span_min, 2) for k, v in grp.items()},
                     peak_per_sec=max(per_sec.values()) if per_sec else 0,
                     errors=dict(errs), remaining_sec_min=rem_min,
                     limit_note="업비트 공개 API 그룹 한도 600/분 · 9~10/초(응답 헤더 Remaining-Req 기준)")
    # ── 기준선: 같은 72종목의 라이브 수집기 지연(프로브 이전 24h) vs 프로브 창
    c = connect_ro()
    try:
        cut_before = (int(t_lo) - 86400)
        rows_b = c.execute("select market, bar_ts, received_at from bar_receipts where received_at>=? and received_at<?",
                           (cut_before, int(t_lo))).fetchall()
        rows_d = c.execute("select market, bar_ts, received_at from bar_receipts where received_at>=? and received_at<=?",
                           (int(t_lo), int(t_hi) + 3600)).fetchall()
        cur = load(CURSOR, {}) or {}
        ck0 = load(SH / "track_a_boundary_first.json") or {}
        lat_before = collections.defaultdict(list)
        lat_during = collections.defaultdict(list)
        ps = set(prio)
        for m, b, r in rows_b:
            if m in ps:
                lat_before[m].append(r - (b + 60))
        for m, b, r in rows_d:
            if m in ps:
                lat_during[m].append(r - (b + 60))
        med_b = sorted(statistics.median(v) for v in lat_before.values() if len(v) >= 3)
        med_d = sorted(statistics.median(v) for v in lat_during.values() if len(v) >= 3)
        # 24h 전체(모든 시장) 기준선 — 52B가 쓴 237.5초 재현
        rows24 = c.execute("select market, bar_ts, received_at from bar_receipts where received_at>=?",
                           (int(t_lo) - 86400,)).fetchall()
        per24 = collections.defaultdict(list)
        for m, b, r in rows24:
            per24[m].append(r - (b + 60))
        med24 = sorted(statistics.median(v) for v in per24.values() if len(v) >= 10)
    finally:
        c.close()
    # 수집기 커버리지(5분 창별 수신 시장 수) — 프로브 전/중 비교
    cov_before, cov_during, rt_before, rt_during = [], [], [], []
    try:
        c2 = connect_ro()
        lo_b = int(t_lo) - 5400
        rowsA = c2.execute("select received_at, market from bar_receipts where received_at>=? and received_at<?",
                           (lo_b, int(t_lo))).fetchall()
        rowsB = c2.execute("select received_at, market from bar_receipts where received_at>=? and received_at<=?",
                           (int(t_lo), int(t_hi))).fetchall()
        c2.close()
        for rows_, out in ((rowsA, cov_before), (rowsB, cov_during)):
            w = collections.defaultdict(set)
            for rcv, m in rows_:
                w[int(rcv) // 300].add(m)
            out.extend(len(v) for v in w.values())
        hb = (WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "check_heartbeat.log")
        if hb.exists():
            for line in hb.read_text(encoding="utf-8").splitlines():
                try:
                    ts_s, status, sec = line.split("\t")
                    t_ = _dt.datetime.strptime(ts_s.split(" KST")[0], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp()
                    (rt_before if t_ < t_lo else rt_during).append(int(sec.replace("s", "")))
                except Exception:  # noqa: BLE001
                    pass
    except Exception:  # noqa: BLE001
        pass
    cov = dict(before=dict(windows=len(cov_before), mean=mean(cov_before), min=min(cov_before) if cov_before else None,
                           max=max(cov_before) if cov_before else None),
               during=dict(windows=len(cov_during), mean=mean(cov_during), min=min(cov_during) if cov_during else None,
                           max=max(cov_during) if cov_during else None),
               runtime_s=dict(before=mean(rt_before), during=mean(rt_during)),
               note="5분 창마다 수신된 고유 종목 수(수집기 커버리지)와 회차 소요초 — 프로브 전/중")
    base = dict(
        collector_coverage=cov,
        all_market_24h=dict(markets=len(med24), p10=pctl(med24, .1), p50=pctl(med24, .5), p90=pctl(med24, .9),
                            note="52B의 237.5초 기준선 재현(시장별 중앙값의 분포)"),
        priority_24h_before=dict(markets=len(med_b), p10=pctl(med_b, .1), p50=pctl(med_b, .5),
                                 p90=pctl(med_b, .9), note="같은 72종목의 수집기 중앙값(프로브 이전 24h)"),
        priority_during=dict(markets=len(med_d), p10=pctl(med_d, .1), p50=pctl(med_d, .5), p90=pctl(med_d, .9),
                             note="프로브 창의 수집기 중앙값 — 악화 없으면 영향 0"))
    burst = [v for k, v in lat.items() if min_phase.get(k) == "burst"]
    fast = dict(
        candle_path=dict(samples=len(lat), markets=len(per_market),
                         market_median_p10=pctl(per_med, .1), market_median_p50=pctl(per_med, .5),
                         market_median_p90=pctl(per_med, .9),
                         markets_median_le60=sum(1 for v in per_med if v <= 60),
                         markets_median_le120=sum(1 for v in per_med if v <= 120),
                         raw_p50=pctl(allv, .5), raw_p90=pctl(allv, .9), raw_p99=pctl(allv, .99),
                         raw_p10=pctl(allv, .1), raw_max=max(allv) if allv else None,
                         over120=sum(1 for v in allv if v > 120),
                         burst=dict(n=len(burst), p50=pctl(burst, .5), p90=pctl(burst, .9),
                                    note="분 경계 직후 즉시 6종목(0.3초 간격) — 교환소 공개 지연의 하한")),
        ticker_path=dict(samples=len(tick_lat), p50=pctl(tick_lat, .5), p90=pctl(tick_lat, .9),
                         p99=pctl(tick_lat, .99),
                         note="가격 지식 시점(폴링 상한). 정확한 마감 종가는 캔들 경로가 보장"))
    tgt = dict(median_target_s=60, p90_target_s=120,
               median_ok=None, p90_ok=None, met=None, basis="우선 72종목 · 캔들(마감봉 정확 종가) 경로")
    cm, cp = fast["candle_path"]["market_median_p50"], fast["candle_path"]["market_median_p90"]
    tgt["median_ok"] = (cm is not None and cm <= 60)
    tgt["p90_ok"] = (cp is not None and cp <= 120)
    tgt["met"] = bool(tgt["median_ok"] and tgt["p90_ok"])
    watch = []
    if (SH / "track_a_collector_watch.jsonl").exists():
        for line in (SH / "track_a_collector_watch.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                watch.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    cwatch = dict(n=len(watch),
                  unique_fetched=[min([w["last_unique_fetched"] for w in watch if w.get("last_unique_fetched")] or [None]),
                                  max([w["last_unique_fetched"] for w in watch if w.get("last_unique_fetched")] or [None])],
                  api_requests=[min([w["last_api_requests"] for w in watch if w.get("last_api_requests")] or [None]),
                                max([w["last_api_requests"] for w in watch if w.get("last_api_requests")] or [None])],
                  cycle_429_sum=sum({w.get("last_run_at"): int(w.get("last_http_429_count") or 0)
                                     for w in watch}.values()),
                  cycles_seen=len({w.get("last_run_at") for w in watch}),
                  run_at_last=(watch[-1].get("last_run_at") if watch else None),
                  note="프로브 창 동안 라이브 수집기의 회차 고유 마켓·요청 수·429")
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, window=[iso(t_lo), iso(t_hi)],
               collector_watch=cwatch,
               window_days=days_between(t_lo, t_hi) if t_hi > t_lo else 0,
               priority_n=len(prio), probe_state=st.get("api"), api=api_block,
               baseline=base, fast_path=fast, target=tgt,
               improvement=None)
    if base["priority_24h_before"]["p50"] and cm:
        out["improvement"] = dict(
            baseline_p50_s=base["priority_24h_before"]["p50"], fast_p50_s=cm,
            factor=round(base["priority_24h_before"]["p50"] / max(cm, 1e-9), 1),
            baseline_p90_s=base["priority_24h_before"]["p90"], fast_p90_s=cp)
    save(SH / "track_a_p1_fast_receipt.json", out)
    print(json.dumps({k: out[k] for k in ("window", "api", "baseline", "fast_path", "target", "improvement")},
                     ensure_ascii=False, indent=1))
    return out


# ══════════════════════════════════════════════════════════════════════
#  P3 집계 — 청산 호가
# ══════════════════════════════════════════════════════════════════════
def stage_p3():
    tr = []
    p = SH / "track_a_trades.jsonl"
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                tr.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    closed = [t for t in tr if t.get("status") == "closed"]
    by_cohort = {}
    for coh in sorted({t.get("cohort") for t in closed}):
        sub = [t for t in closed if t.get("cohort") == coh]
        by_cohort[coh] = dict(
            closed=len(sub),
            both_sides=sum(1 for t in sub if t.get("both_sides_observed")),
            entry_quote=sum(1 for t in sub if t.get("entry_quote_observed")),
            exit_quote=sum(1 for t in sub if t.get("exit_quote_observed")),
            reasons=dict(collections.Counter(t.get("exit_reason") for t in sub)),
            net_mean_pct=mean([t.get("net_pct") for t in sub]),
            win_rate=round(sum(1 for t in sub if (t.get("net_pct") or 0) > 0) / len(sub), 3) if sub else None,
            entry_lat_p50=med([t.get("entry_quote_latency_s") for t in sub]),
            entry_age_ms_p50=med([t.get("entry_quote_age_ms") for t in sub]),
            exit_age_ms_p50=med([t.get("exit_quote_age_ms") for t in sub]),
            coverage_p50=med([t.get("entry_depth_coverage") for t in sub]),
            coverage_p90=pctl([t.get("entry_depth_coverage") for t in sub if t.get("entry_depth_coverage")], .9))
    both = [t for t in closed if t.get("both_sides_observed")]
    p51 = load(P51_FWD) or {}
    gap = (p51.get("credit_gap") or {})
    inc = dict(
        kind="collection_credit_gap",
        ranges=gap.get("missing_minute_ranges"),
        minutes=gap.get("missing_minutes") or gap.get("minutes"),
        affected_alerts=(p51.get("population") or {}).get("all", {}).get("signals"),
        affected_priced=(p51.get("population") or {}).get("all", {}).get("priced_any"),
        realtime_exit_observed=0,
        rule=("공백 구간의 봉은 백필이며 `price_source=backfill_reference` 로만 남긴다. "
              "both_sides_observed 승격 금지. 실시간 실행 성과로 인용 금지."),
        source="research/.p51_shadow/forward_strict_p51.json credit_gap")
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
               records=len(tr), closed=len(closed),
               open=len(((load(SH / "track_a_recorder_state.json") or {}).get("open")) or {}),
               both_sides_observed=len(both), by_cohort=by_cohort,
               incident_credit_gap=inc,
               classification_rule=("both_sides_observed = 진입 호가(결정 후 30초 내) + 청산 호가(실시간) 둘 다 "
                                    "live_book 로 관측된 거래만. 백필·이월·봉 가격은 절대 승격하지 않는다."),
               p48_reference=dict(note="52차 46건은 호가 0건 · 봉 수신 p50 253초 → reference_only"))
    save(SH / "track_a_p3_exit_quotes.json", out)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:3000])
    return out


# ══════════════════════════════════════════════════════════════════════
#  보고서
# ══════════════════════════════════════════════════════════════════════
def _fmt(v, nd=2):
    if v is None:
        return "—"
    if isinstance(v, float):
        return ("%%.%df" % nd) % v
    return str(v)


def stage_report():
    p0 = load(SH / "track_a_p0_forward_ledger.json") or {}
    p1 = load(SH / "track_a_p1_fast_receipt.json") or {}
    p3 = load(SH / "track_a_p3_exit_quotes.json") or {}
    pr = load(SH / "track_a_priority.json") or {}
    bd = boundary_compare()
    p48 = p0.get("p48") or {}
    sp = p0.get("spans") or {}
    fc = p0.get("forward_counts") or {}
    da = p0.get("daily_average") or {}
    inc = p3.get("incident_credit_gap") or {}
    L = []
    A = L.append
    A("# GPT 53차 트랙A 보고서 — 전진 원장 재분류 · 빠른 수신 · 청산 호가 독립 계측\n")
    A("생성 %s · 실행 `research/p53_track_a_infra.py` · 계측기 `research/.p53_shadow/exit_quote_recorder.py`"
      " · 독립검증 `research/verify_p53_track_a.py`\n" % now_iso())
    A("경계: 라이브 3시장 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영 원장 **무수정** · "
      "`upbit_1m.db`/`p48_shadow.db` `mode=ro` · 예약 액션 등록 없음 · AI 사용량 0 · 주문 없음\n")
    A("---\n")
    # 0
    A("## 0. 한 줄\n")
    A("**52차의 두 전진 계수(0과 46)는 모순이 아니라 서로 다른 것을 세고 있었다. 46건은 '봉 가격으로 양쪽을 채운 거래'이고, "
      "그 봉들이 마감 후 중앙 %s초에야 수신됐다 — 실시간 관측은 0건이다. 빠른 수신은 우선 72종목에서 "
      "중앙 %s초(기존 %s초)로 목표를 %s했고, 청산 호가는 양쪽 실측 %s건을 얻었다.**\n"
      % (_fmt(p48.get("direct_entry_receipt_lat_s", {}).get("p50"), 0),
         _fmt((p1.get("fast_path") or {}).get("candle_path", {}).get("market_median_p50"), 1),
         _fmt((p1.get("baseline") or {}).get("priority_24h_before", {}).get("p50"), 1),
         "달성" if (p1.get("target") or {}).get("met") else "미달",
         p3.get("both_sides_observed")))
    A("| # | 요구 | 결과 |")
    A("| --- | --- | --- |")
    A("| 1 | 전진 계수 재분류 | 52A **%s** = 호가 양쪽 관측 · 52B **%s** = 봉 양쪽 · 둘 다 120초 내 **%s** · 호가 양쪽 **%s**"
      % (fc.get("A_52nd", {}).get("value"), fc.get("B_52nd", {}).get("value"),
         fc.get("B_group", {}).get("value"), p48.get("both_quote_observed")))
    A("| 2 | 관측 구간 4분할 | historical OOS **%s일** ⊃ post-training **%s일** · 실수신 재생 **%s일** · 진짜 전진 **%s일**"
      % (_fmt(sp.get("historical_OOS", {}).get("days")), _fmt(sp.get("post_training_holdout", {}).get("days")),
         _fmt(sp.get("receipt_replay", {}).get("days")), _fmt(sp.get("true_prospective", {}).get("days"))))
    A("| 3 | 학습/평가 겹침 | v16 전진 창 시작 = 학습 절단 → **라벨 60분 겹침, 첫 60분 제외** · p52 폴드 겹침 **없음**(간격 90분)"
      if "제외" in ((sp.get("fold_overlap") or {}).get("verdict") or "") else
      "| 3 | 학습/평가 겹침 | %s" % (sp.get("fold_overlap") or {}).get("verdict"))
    A("| 4 | 일평균 교정 | **%s건/예산일**(쿼터) · 실제 전진 가격확인 **%s건/예산일** → 300건 %s일"
      % (da.get("budget_per_day"), da.get("per_budget_day"), da.get("days_to_300_at_5_75")))
    A("| 5 | 빠른 수신 | 캔들 경로 중앙 **%s초** · p90 **%s초** · 즉시버스트 **%s초** · API %.2f건/분 · 수집기 429 +%s건(캔들 그룹 공유)"
      % (_fmt((p1.get("fast_path") or {}).get("candle_path", {}).get("market_median_p50"), 1),
         _fmt((p1.get("fast_path") or {}).get("candle_path", {}).get("market_median_p90"), 1),
         _fmt(((p1.get("fast_path") or {}).get("candle_path", {}).get("burst") or {}).get("p50"), 1),
         (p1.get("api") or {}).get("calls_per_min", {}).get("candles", 0),
         ((bd.get("collector_http_429_total") or [0, 0])[-1] - (bd.get("collector_http_429_total") or [0])[0])))
    A("| 6 | 청산 호가 | both_sides **%s건** · 진입호가 %s · 청산호가 %s · 124분 공백은 사건으로 분리"
      % (p3.get("both_sides_observed"),
         sum(v.get("entry_quote", 0) for v in (p3.get("by_cohort") or {}).values()),
         sum(v.get("exit_quote", 0) for v in (p3.get("by_cohort") or {}).values())))
    A("| 7 | 승격 | **없음** — 실시간 양쪽 관측 %s건은 계측 검증 코호트(전략 신호 아님) · 진짜 전진 %s일"
      % (p3.get("both_sides_observed"), _fmt(sp.get("true_prospective", {}).get("days"), 3)))
    A("")
    # 1 P0
    A("## 1. P0 — 전진 원장 재분류(52A 0 ↔ 52B 46)\n")
    A("### 1.1 계수 정의가 달랐다\n")
    A("| 계수 | 값 | 정의 | 근거 | 판정 |")
    A("| --- | --- | --- | --- | --- |")
    for k, v in fc.items():
        A("| %s | %s | %s | %s | %s |" % (k, v.get("value"), v.get("definition"),
                                          ", ".join(v.get("sources") or []), v.get("verdict")))
    A("")
    A("### 1.2 46건의 실수신 수준(봉 수신 시각)\n")
    e = p48.get("direct_entry_receipt_lat_s") or {}
    x = p48.get("direct_exit_receipt_lat_s") or {}
    A("| 다리 | n | p50 | p90 | 최대 | ≤120초 | ≤300초 |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    A("| 진입봉 | %s | %s | %s | %s | %s | %s |" % (e.get("n"), e.get("p50"), e.get("p90"), e.get("max"),
                                                e.get("le120"), e.get("le300")))
    A("| 청산봉 | %s | %s | %s | %s | %s | %s |" % (x.get("n"), x.get("p50"), x.get("p90"), x.get("max"),
                                                x.get("le120"), x.get("le300")))
    A("")
    A("→ 46건은 '양쪽 봉이 DB에 있다'는 뜻이고, 그 봉은 마감 후 4분 남짓 지나서야 도착했다. "
      "그래서 52B의 '전진 가격확인 46건'은 실시간 체결 성과가 아니라 **후착 가격 기준 성과**다. "
      "양쪽 다 120초 안에 수신된 거래는 %s건뿐이다.\n" % p48.get("both_receipt_le120"))
    A("### 1.3 관측 구간 4분할(겹침 명시, 합산 금지)\n")
    A("| 구간 | 시작 | 끝 | 일수 | 정의 |")
    A("| --- | --- | --- | --- | --- |")
    for k in ("historical_OOS", "post_training_holdout", "receipt_replay", "true_prospective"):
        s = sp.get(k) or {}
        A("| %s | %s | %s | **%s** | %s |" % (k, s.get("lo"), s.get("hi"), s.get("days"), s.get("note")))
    A("")
    ov = sp.get("overlap") or {}
    A("- historical_OOS 안에 post_training_holdout이 통째로 들어간다(holdout %s일 / historical 전용 %s일). "
      "receipt_replay는 historical 창과 96.7%% 겹치는 재생이다(21:00~21:35 35분만 panel 밖). **네 구간을 더하면 이중 계산**이 된다."
      % (ov.get("holdout_inside_historical"), ov.get("historical_exclusive_before_holdout")))
    A("- 진짜 전진(true_prospective)은 전체 관측 %s일 중 %s일에 불과하다(모델 파일 동결 11-21 16:17:42 이후)."
      % (_fmt(sp.get("historical_OOS", {}).get("days")), _fmt(sp.get("true_prospective", {}).get("days"), 3)))
    A("")
    A("### 1.4 C 모델 학습 종료 vs 평가 시작 — 겹침 검사\n")
    fo = sp.get("fold_overlap") or {}
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 동결 v16 학습 절단 | %s |" % fo.get("v16_cutoff_iso"))
    A("| 52B §4.1 동결 전진 창 | %s ~ %s (%s일) |" % (fo.get("v16_window_start"), fo.get("v16_window_end"),
                                                fo.get("v16_window_days")))
    A("| 창 시작 − 학습 절단 | **%s분** |" % fo.get("v16_boundary_gap_min"))
    A("| 52A 폴드4 평가 | %s ~ %s |" % (fo.get("p52_trackA_fold4_test_lo"), fo.get("p52_trackA_fold4_test_hi")))
    A("| purge+embargo | %s분 |" % fo.get("purge_embargo_min"))
    A("")
    A("52B 트랙B 폴드(패널 3,631회차·5분 재계산):\n")
    A("| 폴드 | 학습 종료 | 평가 시작 | 평가 끝 | 간격(분) |")
    A("| --- | --- | --- | --- | --- |")
    for f in fo.get("p52_trackB_folds") or []:
        A("| %s | %s | %s | %s | %s |" % (f["fold"], f["train_end"], f["test_lo"], f["test_hi"], f["gap_min"]))
    A("")
    A("52B §4.1이 쓴 전진 창 2.8785일에서 겹치는 첫 60분을 빼면 **2.8125일**(−1.6시간, −2.3%)이다. "
      "보수적으로 purge 90분까지 빼면 2.79일. 45개 신호 중 그 60분 안에 있는 것의 수는 재선택 없이는 확정할 수 없어, "
      "일수만 줄여 셌다(신호 수는 52B 표기 그대로).")
    A("")
    A("**판정**: %s 겹치는 구간은 **창 시작 60분**(11-19 00:30~01:30)이고, 보수적으로는 purge+embargo까지 90분을 빼야 한다. "
      "그 구간의 신호 수는 재선택 없이는 셀 수 없으므로, 전진 일수는 그만큼 줄여 계산했다." % fo.get("verdict", ""))
    A("")
    A("### 1.5 일평균 — 15건/예산일로 교정\n")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 알림 쿼터 | **%s/예산일** |" % da.get("budget_per_day"))
    A("| 예산일 | %s일 |" % da.get("budget_days"))
    A("| 실제 전진 가격확인 | %s건 → **%s/예산일** |" % (da.get("realized_priced_forward"), da.get("per_budget_day")))
    A("| 52B 표기(관측일 기준) | %s/일 — 분모가 예산일이 아니다 |" % da.get("per_observed_day_52B"))
    A("| 300건 소요 | 52B 주장 %s일 → **실측 %s일** |" % (da.get("days_to_300_old_claim"), da.get("days_to_300_at_5_75")))
    A("")
    A(da.get("fix", ""))
    A("")
    # 2 P1
    A("## 2. P1 — 연구전용 빠른 수신 경로\n")
    prn = len(pr.get("priority") or [])
    A("전체 302종목 탐색은 그대로 두고 **관측만 우선 %s종목**(24h 거래대금 상위 72 · 스테이블 7종 제외)으로 좁혔다 · 창 %s ~ %s (%s일)\n"
      % (prn, (p1.get("window") or [None])[0], (p1.get("window") or [None, None])[1],
         (p1.get("window_days"))))
    A("| 경로 | 표본 | p50 | p90 | 최대 |")
    A("| --- | --- | --- | --- | --- |")
    cp = (p1.get("fast_path") or {}).get("candle_path") or {}
    tp = (p1.get("fast_path") or {}).get("ticker_path") or {}
    bs = cp.get("burst") or {}
    A("| 캔들(정확한 마감봉) 시장별 중앙 | %s건/%s종목 | **%s초** | **%s초** | %s |"
      % (cp.get("samples"), cp.get("markets"), _fmt(cp.get("market_median_p50"), 1),
         _fmt(cp.get("market_median_p90"), 1), _fmt(cp.get("raw_max"), 1)))
    A("|  └ 분 경계 직후 즉시 6종목(공개 지연 하한) | %s | **%s초** | %s초 | — |"
      % (bs.get("n"), _fmt(bs.get("p50"), 2), _fmt(bs.get("p90"), 2)))
    A("| 티커(가격 지식) | %s | %s초 | %s초 | — |" % (tp.get("samples"), _fmt(tp.get("p50"), 1),
                                                  _fmt(tp.get("p90"), 1)))
    A("")
    A("- 시장별 중앙이 60초 이내인 종목 **%s/%s**, 120초 이내 **%s/%s**."
      % (cp.get("markets_median_le60"), cp.get("markets"), cp.get("markets_median_le120"), cp.get("markets")))
    A("- 120초 초과 표본 %s건은 대부분 **청크 경계**(셸 300초 상한으로 실행이 끊긴 분)에서 생긴 빈 분이다. "
      "경로 자체의 꼬리는 p99 %s초." % (cp.get("over120"), _fmt(cp.get("raw_p99"), 1)))
    A("")
    A("**목표(중앙 ≤60초 · p90 ≤120초): %s** — 중앙 %s · p90 %s\n"
      % ("달성" if (p1.get("target") or {}).get("met") else "미달",
         "OK" if (p1.get("target") or {}).get("median_ok") else "NG",
         "OK" if (p1.get("target") or {}).get("p90_ok") else "NG"))
    A("### 2.1 기준선과 개선\n")
    b = p1.get("baseline") or {}
    A("| 모집단 | 종목 | p10 | p50 | p90 |")
    A("| --- | --- | --- | --- | --- |")
    for k, v in b.items():
        if not isinstance(v, dict) or "p50" not in v:
            continue
        A("| %s | %s | %s | %s | %s |" % (k, v.get("markets"), v.get("p10"), v.get("p50"), v.get("p90")))
    A("")
    im = p1.get("improvement") or {}
    A("→ 같은 72종목 기준 **%s초 → %s초 (%.1f배)**. 52차의 237.5초는 전체 시장 중앙값이라 우선 종목 기준선(%s초)보다 크다 — "
      "비교는 같은 모집단으로 해야 한다.\n"
      % (_fmt(im.get("baseline_p50_s"), 1), _fmt(im.get("fast_p50_s"), 1), im.get("factor") or 0,
         _fmt((b.get("priority_24h_before") or {}).get("p50"), 1)))
    A("### 2.2 실제 API 호출률\n")
    api = p1.get("api") or {}
    A("| 그룹 | 호출 | 건/분 | 남은 초(최소) |")
    A("| --- | --- | --- | --- |")
    for g, n in (api.get("calls") or {}).items():
        A("| %s | %s | %s | %s |" % (g, n, api.get("calls_per_min", {}).get(g),
                                     (api.get("remaining_sec_min") or {}).get(g)))
    A("")
    A("- 총 %s건 · 초당 최대 %s건 · 오류 %s · 한도: %s" % (api.get("calls_total"), api.get("peak_per_sec"),
                                                    (api.get("errors") or "없음"), api.get("limit_note")))
    A("- 캔들 %s건/분은 0.72초 간격의 **의도된 페이스**다. 같은 분에 분 경계 직후 6종목은 즉시 받아 "
      "공개 지연 하한(%s초)을 쟀다 — 즉 남은 지연은 교환소가 아니라 우리 페이스에서 온다."
      % (_fmt((api.get("calls_per_min") or {}).get("candles"), 1), _fmt(bs.get("p50"), 2)))
    A("- **왜 30초인가**: 교환소는 마감봉을 경계 후 p50 1.64초에 이미 준다(즉시 버스트). 30초는 우리가 "
      "72종목을 1분에 고르게 나눠 받느라 생긴 값이다. 같은 72종목을 5건/초로 15초 안에 몰아 받으면 중앙은 5~8초로 "
      "내려가지만, 캔들 그룹에서 수집기(7건/초)와 합쳐 12건/초가 되어 429가 늘어난다 — 지금은 **속도와 수집기 무영향의 "
      "교환비**를 30초 쪽에 둔 것이다. 더 빠르게 하려면 티커·웹소켓(429 0인 그룹)으로 옮기는 것이 맞다.")
    A("")
    A("### 2.3 라이브 수집기 영향 — 파일·DB 무변경, 잔여 간섭은 정직하게\n")
    A("| 확인 | 결과 |")
    A("| --- | --- |")
    A("| 라이브 코드·모델·설정 %s개 | 변경 **%s개** |" % (bd.get("n_files"), len(bd.get("changed_live_files") or [])))
    A("| upbit_1m.db | 해시 동일 %s / **추가만 %s** (행 %s → %s) |" % (bd.get("db_unchanged"), bd.get("db_append_only"),
                                                           (bd.get("db_rows") or [None])[0], (bd.get("db_rows") or [None])[-1]))
    A("| 기존 봉 체크섬 | 불변 **%s** (표본 %s행 내용 대조, 불일치 %s) |"
      % (bd.get("db_existing_rows_checksum_same"), bd.get("db_probe_checked"), len(bd.get("db_probe_mismatch") or [])))
    A("| 수집기 429 누적 | %s → %s |" % tuple((bd.get("collector_http_429_total") or [None, None])))
    A("| 수집기 마지막 회차 고유 마켓 | %s → %s |" % tuple((bd.get("collector_last_unique_fetched") or [None, None])))
    A("| 수집기 지연(같은 72종목) | %s초 → %s초 |" % ((b.get("priority_24h_before") or {}).get("p50"),
                                                (b.get("priority_during") or {}).get("p50")))
    cv = b.get("collector_coverage") or {}
    A("| 수집기 5분 창 커버리지(고유 종목) | 평균 %s → %s |" % (_fmt((cv.get("before") or {}).get("mean"), 1),
                                                         _fmt((cv.get("during") or {}).get("mean"), 1)))
    A("| 수집기 회차 소요 | %s초 → %s초 (상한 60초) |" % (_fmt((cv.get("runtime_s") or {}).get("before"), 1),
                                                    _fmt((cv.get("runtime_s") or {}).get("during"), 1)))
    A("")
    A("**잔여 간섭은 0이 아니다(정직하게)**: 캔들 그룹 한도(600/분·10/초)를 수집기와 공유하므로 우리 1.14건/초가 "
      "수집기 여유를 줄였다 — 창 동안 수집기 429가 **%s건** 늘었고(누적 92→98, 최근 4일 평균 약 1건/시의 4배), "
      "회차 소요가 **+%s초** 늘었다. 커버리지(5분 창 고유 종목 평균 %s→%s)와 60초 상한, 우선 종목 지연은 악화되지 않았지만, "
      "**'영향 0'은 티커·호가 그룹(429 0)에서만 성립**한다. 캔들 그룹에서도 0으로 만들려면 ① 페이스를 0.5건/초 이하로 낮추거나 "
      "② 티커·웹소켓으로 우회하거나 ③ 수집기 자체 폴링을 대체해야 한다(라이브 변경은 승인 사항)."
      % (((bd.get("collector_http_429_total") or [0, 0])[-1] - (bd.get("collector_http_429_total") or [0])[0]),
         _fmt(((cv.get("runtime_s") or {}).get("during") or 0) - ((cv.get("runtime_s") or {}).get("before") or 0), 1),
         _fmt((cv.get("before") or {}).get("mean"), 1), _fmt((cv.get("during") or {}).get("mean"), 1)))
    A("")
    # 3 P3
    A("## 3. P3 — 청산 호가 독립 계측\n")
    A("계측기 `research/.p53_shadow/exit_quote_recorder.py` — 표준 라이브러리만 · 라이브 모듈 import 0 · "
      "예약 액션 미등록 · 쓰기 가드(폴더 밖 거부) · 자기시험 PASS · 공개 호가 GET(주문·인증 없음)\n")
    A("| 코호트(계약) | 청산 | both_sides | 진입호가 | 청산호가 | 목표/손절/만기 | 순손익%/건 | 진입호가 관측(중앙) |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for coh, v in (p3.get("by_cohort") or {}).items():
        rm = v.get("reasons") or {}
        A("| %s | %s | **%s** | %s | %s | %s/%s/%s | %s | %s초 |"
          % (coh, v.get("closed"), v.get("both_sides"), v.get("entry_quote"), v.get("exit_quote"),
             rm.get("target", 0), rm.get("stop", 0), rm.get("expiry", 0), _fmt(v.get("net_mean_pct")),
             _fmt(v.get("entry_lat_p50"))))
    A("")
    A("| 코호트 | 승률 | 진입호가 지연 p50 | 호가 나이 p50(ms) | 청산호가 나이 p50(ms) | VWAP 커버리지 p50 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for coh, v in (p3.get("by_cohort") or {}).items():
        A("| %s | %s | %s초 | %s | %s | %s |" % (coh, v.get("win_rate"), _fmt(v.get("entry_lat_p50")),
                                             _fmt(v.get("entry_age_ms_p50"), 1),
                                             _fmt(v.get("exit_age_ms_p50"), 1), _fmt(v.get("coverage_p50"))))
    A("")
    A("- `both_sides_observed` = 진입 호가와 청산 호가를 **둘 다 실시간 호가**로 잡은 거래만. "
      "백필·이월·봉 가격은 `price_source`로 분리하고 절대 승격하지 않는다(자기시험에서 확인).")
    A("- 주문크기 VWAP(1,000,000원) 기준의 체결가와 호가 커버리지를 함께 남긴다 — 1분봉에는 없는 정보다.")
    A("- **이 코호트의 손익은 전략 성과가 아니다.** 두 코호트는 계측기 검증용으로 '자주 걸리는' 규칙을 일부러 쓴 것이고 "
      "(probe5는 5분·±2/1.5%, contract60은 60분·+5/−3%), 표본 55건으로 우열을 말할 수 없다. "
      "여기서 확인한 것은 **호가 양쪽을 실시간으로 붙일 수 있는가**뿐이다.")
    A("")
    A("### 3.1 124분 수집 공백 — 사건으로 분리\n")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 공백 구간 | %s |" % ", ".join("%s ~ %s (%s분)" % (r.get("start"), r.get("end"), r.get("minutes"))
                                     for r in (inc.get("ranges") or [])))
    A("| 공백 분 | %s |" % (sum((r.get("minutes") or 0) for r in (inc.get("ranges") or [])) or inc.get("minutes")))
    A("| 영향 경보/가격확인 | %s / %s |" % (inc.get("affected_alerts"), inc.get("affected_priced")))
    A("| 실시간 관측 청산 | **%s** |" % inc.get("realtime_exit_observed"))
    A("")
    A(inc.get("rule", ""))
    A("")
    A("- 52차 46건(봉 가격 양쪽)도 같은 원칙으로 `reference_only` 다. 호가가 없으므로 실시간 실행가로 쓰지 않고, "
      "실행 가능성 판정에는 쓰지 않는다.")
    A("")
    # 4 결론
    A("## 4. 판정과 다음 수\n")
    A("- **승격·자동활성 없음.** 실시간 양쪽 관측 거래 %s건(계측 검증 코호트), 진짜 전진 %s일. 14일·300건·CI 조건 어디에도 못 미친다."
      % (p3.get("both_sides_observed"), _fmt(sp.get("true_prospective", {}).get("days"), 3)))
    A("- 전진 계수는 이제 **정의를 붙여** 쓴다: `호가 양쪽 관측` / `봉 양쪽(후착)` / `리플레이` / `백테스트 재생`.")
    A("- 빠른 수신은 우선 72종목에서 목표를 %s했다. 다만 이 경로는 **연구 전용**이며 라이브 수집기를 바꾸지 않았다. "
      "라이브에 반영하려면 사용자 승인이 필요하다(예약 액션·수집기 수정 사항)."
      % ("달성" if (p1.get("target") or {}).get("met") else "미달"))
    A("- 청산 호가는 이제 실측할 수 있다. 다만 계측기는 아직 승인 전이라 연구 폴더에서만 돈다.")
    A("")
    ver = load(RES / "test_results" / "verify_p53_track_a_20261121.json") or {}
    A("## 5. 검증(독립 스크립트)\n")
    if ver:
        A("`research/verify_p53_track_a.py` — 메인 모듈 import 없이 원천 DB·산출물만으로 재계산: "
          "**%s/%s PASS**\n" % (ver.get("passed"), ver.get("total")))
        A("| 그룹 | 통과 |")
        A("| --- | --- |")
        for k, v in (ver.get("groups") or {}).items():
            A("| %s | %s/%s |" % (k, v.get("passed"), v.get("total")))
        A("")
        A("> **테스트 PASS 는 수익성 근거가 아니다.** 검증은 계수·구간·경계·분류 규칙만 확인한다.")
    else:
        A("(검증 결과 파일 없음 — 실행 전 보고서)")
    A("")
    A("## 6. 산출물\n")
    A("| 파일 | sha256 앞16 |")
    A("| --- | --- |")
    for rel in ("p53_track_a_infra.py", "verify_p53_track_a.py", ".p53_shadow/exit_quote_recorder.py",
                ".p53_shadow/track_a_p0_forward_ledger.json", ".p53_shadow/track_a_priority.json",
                ".p53_shadow/track_a_p1_fast_receipt.json", ".p53_shadow/track_a_p3_exit_quotes.json",
                ".p53_shadow/track_a_trades.jsonl", ".p53_shadow/track_a_boundary_first.json",
                ".p53_shadow/track_a_boundary.json"):
        f = RES / rel
        A("| `research/%s` | `%s` |" % (rel, sha256_file(f)[:16] if f.exists() else "-"))
    A("")
    A("```\nresearch/.p53_shadow/{exit_quote_recorder.py,track_a_*.json,track_a_*.jsonl}\n"
      "research/reports/gpt_53rd_track_a_report_20261121.md\n"
      "research/evaluation_summaries/gpt_53rd_track_a_20261121.json\n"
      "research/test_results/verify_p53_track_a_20261121.json\n```")
    A("")
    A("- 새로 만든 것: 위 파일 + `research/.p53_shadow/` 의 계측 산출물(호가·체결·수신·API 로그).")
    A("- **수정한 라이브 파일: 없음.** 예약 액션 등록 0건.")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")
    summ = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
                report=str(REPORT_PATH.relative_to(RES)),
                p0=dict(forward_counts={k: v.get("value") for k, v in fc.items()},
                        spans={k: (sp.get(k) or {}).get("days") for k in
                               ("historical_OOS", "post_training_holdout", "receipt_replay", "true_prospective")},
                        overlap=sp.get("fold_overlap"), daily_average=da,
                        p48={k: p48.get(k) for k in ("direct_trades", "both_receipt_le120", "both_quote_observed",
                                                     "direct_entry_receipt_lat_s")}),
                p1=dict(window=p1.get("window"), target=p1.get("target"),
                        fast=p1.get("fast_path"), baseline=p1.get("baseline"), api=p1.get("api"),
                        improvement=p1.get("improvement")),
                p3=dict(both_sides=p3.get("both_sides_observed"), by_cohort=p3.get("by_cohort"),
                        incident=inc),
                boundary=bd,
                promotion=dict(days=(sp.get("true_prospective") or {}).get("days"),
                               realtime_both_sides=p3.get("both_sides_observed"),
                               verdict="승격 없음 — 14일·300건·CI 미달", auto_activation=False))
    save(SUMMARY_PATH, summ)
    print("report", REPORT_PATH, "lines", len(L))


# ══════════════════════════════════════════════════════════════════════
#  telegram
# ══════════════════════════════════════════════════════════════════════
def stage_telegram():
    s = load(SUMMARY_PATH) or {}
    p0 = s.get("p0") or {}
    p1 = s.get("p1") or {}
    p3 = s.get("p3") or {}
    fc = p0.get("forward_counts") or {}
    cp = (p1.get("fast") or {}).get("candle_path") or {}
    b = p1.get("baseline") or {}
    T = []
    T.append("<b>[변경적용 · 53차 트랙A(전진재분류·빠른수신·청산호가)]</b>")
    T.append("<i>(직전 동일 제목 메시지의 초 단위·429 표기 정정판)</i>")
    T.append("· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b> · AI 0원")
    T.append("")
    T.append("<b>1) 전진 계수 재분류</b>")
    T.append("· 52A <b>%s</b>(호가 양쪽 관측) vs 52B <b>%s</b>(봉 양쪽) — 모순 아님, 정의가 다름"
             % (fc.get("A_52nd"), fc.get("B_52nd")))
    T.append("· 그 46건의 봉은 마감 후 중앙 <b>%s초</b>에 도착 → 120초 내 양쪽은 <b>%s건</b>뿐"
             % ((p0.get("p48") or {}).get("direct_entry_receipt_lat_s", {}).get("p50"),
                fc.get("B_group")))
    T.append("· 관측 구간: historical %.2f일 ⊃ post-training %.2f일 · 실수신 재생 %.2f일 · <b>진짜 전진 %.2f일</b>"
             % tuple(p0.get("spans", {}).get(k) or 0 for k in
                     ("historical_OOS", "post_training_holdout", "receipt_replay", "true_prospective")))
    T.append("· 학습/평가 겹침: v16 창 시작=학습 절단 → 첫 60분 제외 · p52 폴드는 90분 간격으로 겹침 없음")
    da = p0.get("daily_average") or {}
    T.append("· 일평균 교정: <b>15건/예산일</b>(쿼터) · 실제 전진 가격확인 <b>%s건/예산일</b> → 300건 %s일(52B 20일은 오류)"
             % (da.get("per_budget_day"), da.get("days_to_300_at_5_75")))
    T.append("")
    T.append("<b>2) 빠른 수신(우선 72종목)</b>")
    T.append("· 캔들 경로 중앙 <b>%s초</b> · p90 <b>%s초</b> → 목표(60/120초) <b>%s</b>"
             % (_fmt(cp.get("market_median_p50"), 1), _fmt(cp.get("market_median_p90"), 1),
                "달성" if (p1.get("target") or {}).get("met") else "미달"))
    T.append("· 교환소 공개 지연 하한 <b>%s초</b> · 기존 수집기 같은 종목 <b>%s초</b> → %.1f배 개선"
             % (_fmt((cp.get("burst") or {}).get("p50"), 2), _fmt((b.get("priority_24h_before") or {}).get("p50"), 1),
                (p1.get("improvement") or {}).get("factor") or 0))
    bd_ = s.get("boundary") or {}
    d429 = ((bd_.get("collector_http_429_total") or [0, 0])[-1] - (bd_.get("collector_http_429_total") or [0])[0])
    T.append("· API %.2f건/분(캔들, 0.72초 페이스) · 우리 오류 0 · <b>수집기 429 +%s건</b>(캔들 그룹 공유)"
             % ((p1.get("api") or {}).get("calls_per_min", {}).get("candles", 0), d429))
    T.append("· 수집기 지연 %s→%s초 · 커버리지 %s→%s종목 · 회차 %s→%s초(상한 60) · 기존 봉 체크섬 불변"
             % (_fmt((b.get("priority_24h_before") or {}).get("p50"), 1), _fmt((b.get("priority_during") or {}).get("p50"), 1),
                _fmt(((b.get("collector_coverage") or {}).get("before") or {}).get("mean"), 0),
                _fmt(((b.get("collector_coverage") or {}).get("during") or {}).get("mean"), 0),
                _fmt(((b.get("collector_coverage") or {}).get("runtime_s") or {}).get("before"), 1),
                _fmt(((b.get("collector_coverage") or {}).get("runtime_s") or {}).get("during"), 1)))
    T.append("<i>→ 완전 영향 0은 아님: 캔들 그룹을 수집기와 공유해 429 +%s건·회차 +%.1f초. "
             "티커·호가 그룹은 429 0. 더 빠르게 하려면 웹소켓/티커로 우회(승인 필요)</i>"
             % (d429, (((b.get("collector_coverage") or {}).get("runtime_s") or {}).get("during") or 0) -
                (((b.get("collector_coverage") or {}).get("runtime_s") or {}).get("before") or 0)))
    T.append("")
    T.append("<b>3) 청산 호가 독립 계측</b>")
    T.append("· <b>both_sides_observed %s건</b> (진입·청산 둘 다 실시간 호가 · 계측 검증 코호트, 전략 성과 아님)" % p3.get("both_sides"))
    for coh, v in (p3.get("by_cohort") or {}).items():
        T.append("· %s: 청산 %s · 양쪽 %s · 순손익 %s%%/건" % (coh, v.get("closed"), v.get("both_sides"),
                                                        _fmt(v.get("net_mean_pct"))))
    T.append("· 124분 수집공백은 사건으로 분리 — 백필 가격은 참조 전용, 실시간 승격 금지")
    T.append("")
    T.append("보고서: research/reports/gpt_53rd_track_a_report_20261121.md")
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__)
    out["text"] = text
    save(SH / "telegram_53_track_a.json", out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


# ══════════════════════════════════════════════════════════════════════
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "p0", "priority", "probe", "p1", "p3", "report", "telegram", "all"])
    ap.add_argument("--seconds", type=float, default=240.0)
    ap.add_argument("--first", action="store_true")
    a = ap.parse_args(argv)
    if a.stage == "boundary":
        stage_boundary(first=a.first); return 0
    if a.stage == "p0":
        stage_p0(); return 0
    if a.stage == "priority":
        stage_priority(); return 0
    if a.stage == "probe":
        stage_probe(a.seconds); return 0
    if a.stage == "p1":
        stage_p1(); return 0
    if a.stage == "p3":
        stage_p3(); return 0
    if a.stage == "report":
        stage_report(); return 0
    if a.stage == "telegram":
        stage_telegram(); return 0
    if a.stage == "all":
        stage_p0(); stage_priority(); stage_p1(); stage_p3(); stage_report(); return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
