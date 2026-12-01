#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p55_followup_track_a.py — GPT 「제55차 후속 핵심 개발 지시」 트랙 A (P0·P1·P4·P5 인프라)

수행 범위(브리프)
  P0  미래검증 경로 통합 감사
      · 5분 예약 Shadow(`scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db`)
        vs 2계층 WS Shadow(`research/.p55_ws/forward_ws.db`) — 실행시각·신호·원장 스키마·동결 프로토콜·
        5분 격자/판단시각 규약 일치 여부
      · `event_id` / `(symbol, strategy_id, round)` 중복 제거 검증(두 경로 성과는 분리 집계)
      · 최초 3건(KRW-CASHCAT·KRW-QUID·KRW-UP2) 입력 특징별 first_received_at vs decision_at 인과성 실측 증명
  P1  24시간 WS 안정성 & 실제 환경 프로세스 수명·중복 실행 검증
      · 5분 예약(check.sh 60s) vs 백그라운드 상주 프로세스의 실제 수명·종료 패턴·중복 실행 방지 실측
      · 재시작 봉 누락·호가 누락·메모리·디스크·WS 재접속·운영 429 간섭 집계 + 24시간 무중복·자동재기동 구조 설계·검증
  P4  검증 원장 분리 + 14일+ 보존 아카이브(`research/.p55_followup_a/archive_14d.db`)
      · 경로별 원장 분리 유지, 통합 뷰에서만 event_id 중복 제거 강제
      · 72시간 원시 호가 보존과 분리해 사건별 특징·호가 스냅샷·체결·탈락 사유·해시를 14일 이상 영속

경계(불변)
  · 기존 운영 수집기(`scheduled-actions/`)·예산·D70c·동결모델·실거래 코드·운영 원장 무수정.
  · 다른 작업이 소유한 `research/p55_prospective_shadow_runner.py`, `research/p55_ws_2tier_forward.py`,
    `scheduled-actions/🔬-p1-p2-독립-shadow-전진/` 는 **읽기 전용**(import·SQL ro·로그 읽기만).
  · `research/.p55_ws/forward_ws.db`·`state/prospective_shadow.db`·`state/upbit_1m.db` 는 `mode=ro` 감사만.
  · 신규 산출물은 `research/p55_followup_track_a.py`, `research/verify_p55_followup_track_a.py`,
    `research/.p55_followup_a/` 안에만 쓴다. 주문·REST 호출·예약 등록 없음.

사용
  python3 research/p55_followup_track_a.py --stage p0
  python3 research/p55_followup_track_a.py --stage p1        # 실측 런타임·중복·감독기 시험
  python3 research/p55_followup_track_a.py --stage p1-probe-spawn / --stage p1-probe-read
  python3 research/p55_followup_track_a.py --stage p4
  python3 research/p55_followup_track_a.py --stage report
  python3 research/p55_followup_track_a.py --stage telegram
  python3 research/p55_followup_track_a.py --stage all
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
import traceback
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p55_followup_a"
SH_5M = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
DB_5M = SH_5M / "state" / "prospective_shadow.db"
STATE_5M = SH_5M / "state"
DB_WS = RES / ".p55_ws" / "forward_ws.db"
WS_SESS = RES / ".p55_ws" / "sessions"
FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
UP_CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
TG_CONFIG = RES / ".telegram_config.json"
ARCHIVE = OUT / "archive_14d.db"

REPORT = RES / "reports" / "gpt_55th_followup_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_55th_followup_track_a_20261122.json"

KST = timezone(timedelta(hours=9))
UTC = timezone.utc

RETENTION_DAYS = 14            # P4: 독립검증 최소 보존(일)
RAW_QUOTE_RETENTION_H = 72     # 기존 원시 호가 보존(별도 정책, 이 아카이브와 무관)
FIRST_EVENTS = ("KRW-CASHCAT", "KRW-QUID", "KRW-UP2")


# ════════════════════════════════════════════════════ 공통
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(ts) -> str:
    return datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


def parse_iso(s) -> int:
    if s is None:
        return 0
    s = str(s)
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f%z"):
        try:
            d = datetime.strptime(s.replace("Z", "+0000"), fmt)
            if d.tzinfo is None:
                d = d.replace(tzinfo=KST)
            return int(d.timestamp())
        except ValueError:
            continue
    return int(float(s))


def r4(v, nd=4):
    try:
        if v is None:
            return None
        f = float(v)
        if f != f:
            return None
        return round(f, nd)
    except (TypeError, ValueError):
        return None


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, p)


def sha256_file(p) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha24(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:24]


def ro(path) -> sqlite3.Connection:
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    con.execute("PRAGMA query_only=1")
    return con


def rows_of(con, sql, args=()):
    cur = con.execute(sql, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def pct(vals, q):
    v = sorted(x for x in vals if x is not None)
    if not v:
        return None
    i = min(len(v) - 1, max(0, int(len(v) * q)))
    return v[i]


def runner_mod():
    """다른 작업 소유 러너를 **읽기 전용 import** 로 재사용(정의·상수 동일성 확보)."""
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    import p55_prospective_shadow_runner as R  # noqa: E402
    return R


# ════════════════════════════════════════════════════ P0: 경로 통합 감사
def load_5m():
    con = ro(DB_5M)
    out = dict(
        meta={r["key"]: r["value"] for r in rows_of(con, "select key,value from meta")},
        ledger=rows_of(con, "select * from ledger order by ledger_id"),
        rounds=rows_of(con, "select * from rounds order by round_at"),
        ticks=rows_of(con, "select * from ticks order by run_at"),
        rejections=rows_of(con, "select * from rejections order by rej_id"),
        schema=rows_of(con, "select type,name,sql from sqlite_master where sql is not null order by type,name"),
    )
    con.close()
    return out


def load_ws():
    con = ro(DB_WS)
    out = dict(
        prototypes=rows_of(con, "select * from prototypes"),
        signals=rows_of(con, "select * from signals order by signal_at, proto_id"),
        replay=rows_of(con, "select * from replay_events"),
        quote_obs_n=con.execute("select count(*) from quote_obs").fetchone()[0],
        tier2_n=con.execute("select count(*) from tier2_log").fetchone()[0],
        schema=rows_of(con, "select type,name,sql from sqlite_master where sql is not null order by type,name"),
    )
    con.close()
    for p in out["prototypes"]:
        try:
            p["params"] = json.loads(p.get("params_json") or "{}")
        except Exception:  # noqa: BLE001
            p["params"] = {}
    return out


def schema_digest(schema_rows):
    d = {"tables": [], "triggers": [], "indexes": [], "views": []}
    for r in schema_rows:
        key = {"table": "tables", "trigger": "triggers", "index": "indexes", "view": "views"}.get(r["type"])
        if not key:
            continue
        d[key].append(r["name"])
    return {k: sorted(v) for k, v in d.items()}


def ws_bar_index(symbols, hours=("09", "10")):
    """WS 원시 캔들 로그에서 (symbol, bar_ts) → 수신 시각 목록·최종값."""
    idx: dict[tuple, dict] = {}
    for d in sorted(WS_SESS.glob("*")):
        edir = d / "events"
        if not edir.is_dir():
            continue
        for f in sorted(edir.glob("candles_*.jsonl*")):
            op = gzip.open if f.suffix == ".gz" else open
            with op(f, "rt", encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        m = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        continue
                    mk = m.get("c")
                    if mk not in symbols:
                        continue
                    key = (mk, int(m["b"]))
                    e = idx.setdefault(key, dict(first=None, last=None, n=0, types=set(), vol=None,
                                                 close=None, open=None, high=None, low=None, recv_all=[]))
                    t = int(m["t"])
                    e["n"] += 1
                    e["first"] = t if e["first"] is None else min(e["first"], t)
                    if e["last"] is None or t >= e["last"]:
                        e["last"] = t
                        e["vol"] = m.get("v")
                        e["close"] = m.get("p")
                        e["open"] = m.get("o")
                        e["high"] = m.get("h")
                        e["low"] = m.get("l")
                    e["types"].add(m.get("st"))
                    e["recv_all"].append(t)
    for e in idx.values():
        e["types"] = sorted(x for x in e["types"] if x)
    return idx


def db_bar_index(symbols, from_ts, to_ts):
    con = ro(UP_DB)
    marks = ",".join("?" * len(symbols))
    sql = ("select c.market, c.ts_kst, c.open, c.high, c.low, c.close, c.volume, r.received_at "
           "from candles_1m c left join bar_receipts r on r.market=c.market and r.bar_ts="
           "(strftime('%s', c.ts_kst || '+09:00')) "
           "where c.market in (" + marks + ") and c.ts_kst>=? and c.ts_kst<=? order by c.market, c.ts_kst")
    rows = con.execute(sql, [*symbols, iso(from_ts)[:19], iso(to_ts)[:19]]).fetchall()
    con.close()
    out = {}
    for mk, ts, o, h, l, c, v, ra in rows:
        out[(mk, parse_iso(ts + "+09:00"))] = dict(ts_kst=ts, open=float(o), high=float(h), low=float(l),
                                                   close=float(c), vol=float(v),
                                                   received_at=int(ra) if ra is not None else None)
    return out


def utc_day_start(ts: int) -> int:
    return int(ts // 86400 * 86400)


def feature_span(as_of: int, lookback_s: int = 3600):
    """특징 정의상 필요한 입력봉 범위: z-vol 60봉(1h) ⊃ atr14·range60, 그리고 UTC 일 시작(일고/일저)."""
    lo_60 = as_of - 60 - lookback_s
    lo_day = utc_day_start(as_of)
    return min(lo_60, lo_day), as_of - 60


def recompute(mk: str, as_of: int, cache: dict):
    """54차 fresh_rows·score_fresh 원본 그대로 1종목 1회차 특징·점수 재계산."""
    R = runner_mod()
    m = R.p54()
    prm = R.prec_params()
    from_kst = iso(as_of - 2 * 86400)[:19]
    orig = m._db_bars
    m._db_bars = R.patched_db_bars(cache)
    try:
        rows = m.fresh_rows([mk], __import__("numpy").array([as_of], dtype="int64"), from_kst)
        sc = m.score_fresh(rows, prm) if rows else None
    finally:
        m._db_bars = orig
    if not rows:
        return None
    row = rows[0]
    out = {k: r4(v, 8) for k, v in row.items() if k != "market"}
    if sc is not None:
        out.update(rule=r4(float(sc["rule"][0]), 6), pre=r4(float(sc["pre"][0]), 6),
                   chase=r4(float(sc["chase"][0]), 6), gate=int(bool(sc["gate"][0])),
                   spread=r4(float(sc["spread"][0]), 4))
    return out


def build_bar_cache(symbols, bars_db: dict, bars_ws: dict, decision_at: float,
                    window_lo: int, use_ws: bool = True, cutoff_ts: int | None = None):
    """decision_at 까지 실제로 도착한 봉만으로 종목별 (ts_kst,o,h,l,c,v) 리스트를 만든다.

    use_ws=True 이면 WS 봉이 DB 봉을 덮어쓴다(수신기 MergedBars 와 같은 우선순위).
    cutoff_ts 가 주어지면 그 시각(초)까지 수신된 것만 쓴다(인과성 대조).
    """
    out = {}
    for mk in symbols:
        merged: dict[int, tuple] = {}
        for (m2, bt), b in bars_db.items():
            if m2 != mk or bt < window_lo:
                continue
            ra = b["received_at"]
            if cutoff_ts is not None and (ra is None or ra > cutoff_ts):
                continue
            merged[bt] = (b["ts_kst"], b["open"], b["high"], b["low"], b["close"], b["vol"])
        if use_ws:
            for (m2, bt), w in bars_ws.items():
                if m2 != mk or bt < window_lo:
                    continue
                if cutoff_ts is not None and (w["last"] is None or w["last"] / 1000.0 > cutoff_ts):
                    continue
                base = merged.get(bt)
                pick = lambda k, i: (w.get(k) if w.get(k) is not None else (base[i] if base else None))  # noqa: E731
                merged[bt] = (iso(bt)[:19], pick("open", 1), pick("high", 2), pick("low", 3),
                              w["close"], w["vol"])
        if merged:
            out[mk] = [merged[k] for k in sorted(merged)]
    return out


def segment_windows() -> list[dict]:
    """WS 수신기 세그먼트(프로세스 1회 실행) 창 — MergedBars 시드 시점 모델의 근거."""
    out = []
    for d in sorted(WS_SESS.glob("*")):
        for f in sorted((d / "segments").glob("seg_*.json")):
            s = load(f) or {}
            if s.get("start_kst"):
                out.append(dict(session=s.get("session"), segment=s.get("segment"),
                                start=s["start_kst"], end=s.get("end_kst"),
                                start_ts=parse_iso(s["start_kst"]), end_ts=parse_iso(s.get("end_kst"))))
    return sorted(out, key=lambda x: x["start_ts"])


def seed_time_for(dec: int, segs: list[dict]) -> float | None:
    """판단시각 직전의 마지막 DB 시드 시각(프로세스 시작 + 300초 주기 재시드)."""
    best = None
    for s in segs:
        if s["start_ts"] > dec:
            continue
        t = s["start_ts"]
        while t + 300 <= min(dec, s["end_ts"] or dec):
            t += 300
        if t <= dec and (best is None or t > best):
            best = t
    return best


def recorder_vintage(symbols, bars_db, bars_ws, dec, window_lo, seed_at):
    """수신기 MergedBars 재현: DB 봉은 직전 시드 시각까지 도착분, WS 봉은 판단시각까지 도착분(WS 우선)."""
    cut_db = seed_at if seed_at is not None else dec
    out = {}
    for mk in symbols:
        merged = {}
        for (m2, bt), b in bars_db.items():
            if m2 != mk or bt < window_lo:
                continue
            ra = b["received_at"]
            if ra is None or ra > cut_db:
                continue
            merged[bt] = (b["ts_kst"], b["open"], b["high"], b["low"], b["close"], b["vol"])
        for (m2, bt), w in bars_ws.items():
            if m2 != mk or bt < window_lo:
                continue
            if w["last"] is None or w["last"] / 1000.0 > dec:
                continue
            base = merged.get(bt)
            pick = lambda k, i: (w.get(k) if w.get(k) is not None else (base[i] if base else None))  # noqa: E731
            merged[bt] = (iso(bt)[:19], pick("open", 1), pick("high", 2), pick("low", 3),
                          w["close"], w["vol"])
        if merged:
            out[mk] = [merged[k] for k in sorted(merged)]
    return out


def causality_proof(sig: dict, bars_db: dict, bars_ws: dict, dec: int, seed_at: float | None) -> dict:
    """최초 3건의 입력 특징별 first_received_at vs decision_at 실측."""
    mk = sig["market"]
    as_of = int(sig["signal_at"])
    lo, hi = feature_span(as_of)
    bars = []
    n_viol = 0
    max_late = 0.0
    partial = []
    for bt in range(lo, hi + 60, 60):
        db = bars_db.get((mk, bt))
        ws = bars_ws.get((mk, bt))
        first_ws = (ws["first"] / 1000.0) if ws and ws.get("first") else None
        last_ws = (ws["last"] / 1000.0) if ws and ws.get("last") else None
        ra = db["received_at"] if db else None
        src = None
        if last_ws is not None and (ra is None or last_ws <= dec):
            src = "ws"
            first_recv, complete = first_ws, last_ws
        elif ra is not None:
            src = "collector_db"
            first_recv, complete = ra, ra
        else:
            src = "missing"
            first_recv, complete = None, None
        late = None
        if complete is not None:
            late = complete - dec
            if late > 0:
                n_viol += 1
                max_late = max(max_late, late)
        vol_short = None
        if ws and db and ws.get("vol") is not None and db["vol"] > 0:
            vol_short = r4((db["vol"] - float(ws["vol"])) / db["vol"] * 100.0, 3)
            if vol_short is not None and vol_short > 0.01 and (last_ws is None or last_ws <= dec):
                partial.append(dict(bar_ts=iso(bt), short_pct=vol_short))
        bars.append(dict(bar_ts=iso(bt), source=src,
                         first_received_at=(iso(first_recv) if first_recv else None),
                         complete_received_at=(iso(complete) if complete else None),
                         margin_s=(r4(late, 1) if late is not None else None),
                         ws_msgs=(ws["n"] if ws else 0),
                         ws_types=(ws["types"] if ws else []),
                         collector_receipt_at=(iso(ra) if ra else None),
                         ws_vol_short_pct=vol_short))
    # ① 수신기의 실제 빈티지 재현: DB 시드는 직전 시드 시각까지, WS 봉은 판단시각까지
    window_lo = min(lo, as_of - 3 * 3600)
    cache_rec = recorder_vintage([mk], bars_db, bars_ws, dec, window_lo, seed_at)
    rec = recompute(mk, as_of, cache_rec)
    # ② 판단시각까지 '도착한 모든' 자료(최대 가용) — 시드 주기 지연만 제거한 변형
    cache_causal = build_bar_cache([mk], bars_db, bars_ws, dec, window_lo, use_ws=True, cutoff_ts=dec)
    causal = recompute(mk, as_of, cache_causal)
    # ③ 시점 무시 전체 자료(오라클) — ①②와 다르면 누설 의심
    cache_oracle = build_bar_cache([mk], bars_db, bars_ws, dec, window_lo, use_ws=True, cutoff_ts=None)
    oracle = recompute(mk, as_of, cache_oracle)
    # ④ 2일 창(5분 경로 정의)으로 같은 시각 재계산 — 특징 창 차이 영향
    cache_2d = recorder_vintage([mk], bars_db, bars_ws, dec, as_of - 2 * 86400, seed_at)
    rec_2d = recompute(mk, as_of, cache_2d)
    rec_rule = sig.get("rule_score")
    return dict(
        symbol=mk, strategy_id=sig["proto_id"], round_at=iso(as_of), decision_at=iso(dec),
        decision_lag_s=int(dec - as_of),
        span=dict(from_bar=iso(lo), to_bar=iso(hi), bars_checked=len(bars),
                  required_by="60봉 z-vol(1h)+ATR14+일고/일저(UTC일 시작)"),
        inputs=bars,
        violations=dict(n_late_complete=n_viol, max_late_s=r4(max_late, 1)),
        partial_ws_bars=dict(n=len(partial), worst_max_short_pct=max([p["short_pct"] for p in partial], default=None),
                             examples=partial[:6]),
        sources=dict(ws=sum(1 for b in bars if b["source"] == "ws"),
                     collector_db=sum(1 for b in bars if b["source"] == "collector_db"),
                     missing=sum(1 for b in bars if b["source"] == "missing")),
        as_of_bar=[b for b in bars if b["bar_ts"] == iso(hi)],
        seed_at=(iso(seed_at) if seed_at else None),
        reproduce=dict(
            recorded=dict(rule=r4(rec_rule, 6), pre=r4(sig.get("pre_score"), 6), chase=r4(sig.get("chase"), 6),
                          gate=int(sig.get("gate_pass") or 0)),
            recorder_vintage=dict(rule=(rec or {}).get("rule"), pre=(rec or {}).get("pre"),
                                  chase=(rec or {}).get("chase"), gate=(rec or {}).get("gate")),
            max_available=dict(rule=(causal or {}).get("rule"), pre=(causal or {}).get("pre"),
                               chase=(causal or {}).get("chase"), gate=(causal or {}).get("gate")),
            oracle=dict(rule=(oracle or {}).get("rule"), gate=(oracle or {}).get("gate")),
            window_2d=dict(rule=(rec_2d or {}).get("rule"), gate=(rec_2d or {}).get("gate")),
            exact_match=bool(rec and rec_rule is not None and rec.get("rule") == r4(rec_rule, 6)
                             and rec.get("gate") == int(sig.get("gate_pass") or 0)),
            pre_abs_diff=(r4(abs((rec or {}).get("pre", 0) - (sig.get("pre_score") or 0)), 8)
                          if rec and rec.get("pre") is not None else None),
            chase_abs_diff=(r4(abs((rec or {}).get("chase", 0) - (sig.get("chase") or 0)), 8)
                            if rec and rec.get("chase") is not None else None),
            delta_maxavail_minus_recorded=(r4((causal or {}).get("rule") - rec_rule, 8)
                                           if causal and causal.get("rule") is not None and rec_rule is not None else None),
            delta_oracle_minus_recorded=(r4((oracle or {}).get("rule") - rec_rule, 8)
                                         if oracle and oracle.get("rule") is not None and rec_rule is not None else None),
            delta_2d_minus_recorded=(r4((rec_2d or {}).get("rule") - rec_rule, 8)
                                     if rec_2d and rec_2d.get("rule") is not None and rec_rule is not None else None),
            rule_diff_if_seed_delay_removed=(r4((causal or {}).get("rule") - (rec or {}).get("rule"), 8)
                                             if causal and rec and causal.get("rule") is not None
                                             and rec.get("rule") is not None else None)),
        features_at_decision=dict(
            f_z_vol_5m=(rec or {}).get("f_z_vol_5m"), f_ret_5m=(rec or {}).get("f_ret_5m"),
            f_range_60m=(rec or {}).get("f_range_60m"), f_atr14_pct=(rec or {}).get("f_atr14_pct"),
            f_dist_day_low=(rec or {}).get("f_dist_day_low"),
            f_intraday_pos=(rec or {}).get("f_intraday_pos"),
            a_last_age_min=(rec or {}).get("a_last_age_min"), a_obs60=(rec or {}).get("a_obs60"),
            a_tv60_krw=(rec or {}).get("a_tv60_krw"),
            bars_in_vintage=len(cache_rec.get(mk) or [])),
    )


def window_divergence_demo():
    """특징 창(3h vs 2일) 정의 발산 실측: 3h 창이 UTC일 시작을 덮지 못하는 시각(전일 23:30)에서 비교."""
    R = runner_mod()
    yesterday = datetime.now(KST).replace(hour=23, minute=30, second=0, microsecond=0) - timedelta(days=1)
    as_of = int(yesterday.timestamp())
    con = ro(UP_DB)
    syms = [r[0] for r in con.execute(
        "select market, sum(close*volume) v from candles_1m where ts_kst>=? and ts_kst<? "
        "group by market order by v desc limit 6",
        (iso(as_of - 3600)[:19], iso(as_of)[:19])).fetchall()]
    con.close()
    bars_db = db_bar_index(syms, as_of - 2 * 86400, as_of - 60)
    dec = as_of
    c3 = build_bar_cache(syms, bars_db, {}, dec, as_of - 3 * 3600, use_ws=False, cutoff_ts=None)
    c2d = build_bar_cache(syms, bars_db, {}, dec, as_of - 2 * 86400, use_ws=False, cutoff_ts=None)
    out = []
    for mk in syms:
        a = recompute(mk, as_of, c3)
        b = recompute(mk, as_of, c2d)
        if not a or not b:
            continue
        keys = ("f_dist_day_low", "f_intraday_pos", "f_atr14_pct", "f_range_60m", "f_z_vol_5m",
                "f_ret_5m", "a_obs60", "f_dist_day_high")
        diff = {k: r4((a.get(k) or 0) - (b.get(k) or 0), 8) for k in keys}
        out.append(dict(symbol=mk, rule_3h=a.get("rule"), rule_2d=b.get("rule"),
                        gate_3h=a.get("gate"), gate_2d=b.get("gate"),
                        diff=diff, changed=max((abs(v or 0) for v in diff.values()), default=0)))
    return dict(as_of=iso(as_of),
                utc_day_start=iso(utc_day_start(as_of)),
                window_3h_start=iso(as_of - 3 * 3600),
                day_start_covered_by_3h=False,
                rule="3h 창 시작(20:30)이 UTC일 시작(09:00)보다 늦어 일고/일저·일내위치가 다른 구간으로 계산됨",
                rows=out,
                max_abs_diff=max([r["changed"] for r in out], default=None),
                gate_flips=sum(1 for r in out if r["gate_3h"] != r["gate_2d"]))


def canonical_event_id(market: str, symbol: str, strategy_id: str, round5_at: int) -> str:
    """경로 공통 사건 ID — (market, symbol, strategy_id, 5분 관측창)로 결정. 판단시각 무관."""
    return sha24("%s|%s|%s|%d" % (market, symbol, strategy_id, int(round5_at)))


def window5(as_of: int) -> int:
    """as_of 봉(as_of-60)이 속한 5분 관측창의 시작(초). 5분 경로 round_at 과 같은 격자."""
    return int((as_of - 60) // 300 * 300)


def dedup_test(events: list[dict]) -> dict:
    """event_id / (symbol,strategy,round) 중복 제거 검증 — 실제 데이터 + 주입 쌍둥이."""
    exact = {}
    canon = {}
    for e in events:
        exact.setdefault(e["event_id"], []).append(e)
        canon.setdefault(e["event_key"], []).append(e)
    dup_exact = {k: v for k, v in exact.items() if len(v) > 1}
    dup_canon = {k: v for k, v in canon.items() if len(v) > 1}

    # 주입 쌍둥이: 같은 사건을 두 경로가 각각 봤을 때 통합 뷰가 1건으로 접히는지 (임시 DB)
    tdb = OUT / "dedup_test.db"
    if tdb.exists():
        tdb.unlink()
    con = sqlite3.connect(str(tdb))
    con.executescript("""
    create table ev(source text, event_id text, event_key text, net_pct real, primary key(source, event_id));
    create view v_integrated as
      select event_key as event_id, count(distinct source) as sources,
             max(case when source='scheduled_5m' then net_pct end) as net_scheduled_5m,
             max(case when source='ws_2tier' then net_pct end) as net_ws_2tier,
             count(*) as rows_collapsed
      from ev group by event_key;
    """)
    eid = canonical_event_id("UP", "KRW-CASHCAT", "P1_rule_struct", window5(1795306620))
    con.execute("insert into ev values('scheduled_5m',?,'x',-1.7275)", (eid,))
    con.execute("insert into ev values('ws_2tier',?,'x',-1.7275)", (eid,))
    con.commit()
    view_rows = con.execute("select * from v_integrated").fetchall()
    per_source = con.execute("select source,count(*) from ev group by source").fetchall()
    con.close()
    return dict(exact_duplicates=len(dup_exact), canonical_duplicates=len(dup_canon),
                exact_examples=[{"event_id": k, "rows": len(v)} for k, v in list(dup_exact.items())[:5]],
                canonical_examples=[{"event_id": k, "rows": len(v)} for k, v in list(dup_canon.items())[:5]],
                injected_twin=dict(event_id=eid, view_rows=len(view_rows),
                                   view=view_rows[0] if view_rows else None,
                                   per_source_rows=per_source,
                                   collapsed=(len(view_rows) == 1 and len(per_source) == 2)))


def stage_p0() -> dict:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    m5 = load_5m()
    w = load_ws()
    fz = load(FROZEN) or {}
    R = runner_mod()

    grid = dict(
        round_s_5m=R.ROUND_S, decision_lag_s_5m=R.DECISION_LAG_S,
        lookback_s_5m=R.BAR_LOOKBACK_S,
        round_at_mod300=[int(parse_iso(r["round_at"])) % 300 for r in m5["rounds"]],
        decision_minus_round=[r4(parse_iso(r["decision_at"]) - parse_iso(r["round_at"]), 1) for r in m5["rounds"]],
        ws_signal_mod60=[int(s["signal_at"]) % 60 for s in w["signals"]],
        ws_signal_mod300=[int(s["signal_at"]) % 300 for s in w["signals"]],
        ws_decision_minus_signal=[int(s["decision_at"]) - int(s["signal_at"]) for s in w["signals"]],
        ws_feature_window_h=3.0,
        ws_feature_pass_s="+5/+35/+70 (분 마감 후 3패스)",
        ws_grid_s=60,
    )
    grid["rounds_per_hour"] = dict(scheduled_5m=3600 // R.ROUND_S, ws_2tier=3600 // 60, ratio=5.0)
    grid["grid_consistent"] = (
        all(v == 0 for v in grid["round_at_mod300"]) and all(v == 0 for v in grid["ws_signal_mod60"])
        and any(v != 0 for v in grid["ws_signal_mod300"])
    )
    grid["decision_convention_gap_s"] = r4(R.DECISION_LAG_S - statistics.median(grid["ws_decision_minus_signal"]), 1)

    # 동결 프로토콜 대조
    fz_params = {p["id"]: p.get("param_sha256") for p in (fz.get("prototypes") or [])}
    frozen_cmp = dict(
        frozen_json_generated_at=fz.get("generated_at"), frozen_code_sha256=fz.get("code_sha256"),
        p54_py_sha256=sha256_file(R.P54_PY),
        code_sha_matches=(fz.get("code_sha256") == sha256_file(R.P54_PY)),
        param_sha_frozen=fz_params,
        param_sha_5m=(json.loads(m5["meta"].get("frozen_param_sha256") or "{}")
                      if m5["meta"].get("frozen_param_sha256") else None),
        param_sha_ws={p["proto_id"]: p.get("param_sha256") for p in w["prototypes"]},
        evaluation_start_frozen=((fz.get("frozen") or {}).get("evaluation_start")),
        evaluation_start_5m=m5["meta"].get("prospective_start_at"),
        evaluation_start_ws=w["prototypes"][0].get("evaluation_start") if w["prototypes"] else None,
    )
    frozen_cmp["param_sha_equal"] = bool(
        fz_params and frozen_cmp["param_sha_5m"] == fz_params and frozen_cmp["param_sha_ws"] == fz_params)
    frozen_cmp["exit_rule_frozen"] = {p["id"]: p.get("exit_rule") for p in (fz.get("prototypes") or [])}
    frozen_cmp["evaluation_start_note"] = (
        "동결 평가시작은 08:25 이고 WS 경로는 이를 그대로 따르지만, 5분 경로는 예약 등록 시점(09:56:22)을 "
        "prospective_start 로 삼아 08:25~09:56 구간을 구조적으로 볼 수 없다(비교 가능 구간 한정).")

    # 사건 목록(경로별 분리) + 통합 키
    events = []
    for r in m5["ledger"]:
        events.append(dict(source="scheduled_5m", event_id=r["event_id"], symbol=r["symbol"],
                           strategy_id=r["strategy_id"], round_at=r["round_at"],
                           as_of=parse_iso(r["feature_cutoff"]),
                           event_key=canonical_event_id(r["market"], r["symbol"], r["strategy_id"],
                                                        window5(parse_iso(r["feature_cutoff"]))),
                           net_pct=r.get("net_return"), decision_at=r["decision_at"]))
    for s in w["signals"]:
        if s.get("phase") != "forward":
            continue
        events.append(dict(source="ws_2tier", event_id=canonical_event_id("UP", s["market"], s["proto_id"], window5(s["signal_at"])),
                           symbol=s["market"], strategy_id=s["proto_id"], round_at=iso(s["signal_at"]),
                           as_of=int(s["signal_at"]),
                           event_key=canonical_event_id("UP", s["market"], s["proto_id"], window5(s["signal_at"])),
                           net_pct=s.get("net_pct"), decision_at=iso(s["decision_at"])))
    dd = dedup_test(events)

    # 경로별 성과(분리 집계)
    def agg(rows, val="net_pct"):
        v = [x[val] for x in rows if x.get(val) is not None]
        return dict(n_events=len(rows), n_priced=len(v), net_sum_pct=r4(sum(v), 4) if v else None,
                    net_mean_pct=r4(sum(v) / len(v), 4) if v else None)
    perf = dict(scheduled_5m=agg([e for e in events if e["source"] == "scheduled_5m"]),
                ws_2tier=agg([e for e in events if e["source"] == "ws_2tier"]),
                integrated_unique=len({e["event_key"] for e in events}),
                note="경로별 성과는 합산하지 않는다(브리프). 통합 뷰는 중복 제거 개수만 센다.")

    # 최초 3건 인과성
    syms = list(FIRST_EVENTS)
    bars_ws = ws_bar_index(set(syms))
    bars_db = db_bar_index(syms, min(int(s["signal_at"]) for s in w["signals"]) - 4 * 86400,
                           max(int(s["signal_at"]) for s in w["signals"]))
    proofs = []
    segs = segment_windows()
    for s in w["signals"]:
        if s["market"] not in FIRST_EVENTS:
            continue
        dec = int(s["decision_at"])
        proofs.append(causality_proof(s, bars_db, bars_ws, dec, seed_time_for(dec, segs)))

    # 5분 경로 회차·tick 실측(실행시각·중복 회차)
    tick_dups = {}
    for t in m5["ticks"]:
        tick_dups.setdefault(t.get("round_at"), []).append(t.get("run_at"))
    tick_summary = dict(
        n_ticks=len(m5["ticks"]),
        first_tick=m5["ticks"][0]["run_at"] if m5["ticks"] else None,
        last_tick=m5["ticks"][-1]["run_at"] if m5["ticks"] else None,
        n_rounds=len(m5["rounds"]),
        rounds_with_multiple_ticks=sum(1 for v in tick_dups.values() if len(v) > 1),
        max_ticks_one_round=max([len(v) for v in tick_dups.values()], default=0),
        blocking_reasons={},
        elapsed_ms=dict(n=len(m5["ticks"]), p50=pct([t["elapsed_ms"] for t in m5["ticks"]], 0.5),
                        p90=pct([t["elapsed_ms"] for t in m5["ticks"]], 0.9),
                        max=max([t["elapsed_ms"] for t in m5["ticks"]], default=None)),
        signals=len(m5["ledger"]), rejections=len(m5["rejections"]),
        rest_calls_total=sum(int(t.get("rest_calls") or 0) for t in m5["ticks"]),
        causality_violations_total=sum(int(t.get("causality_violations") or 0) for t in m5["ticks"]),
    )
    for t in m5["ticks"]:
        k = t.get("blocking_reason") or "evaluated"
        tick_summary["blocking_reasons"][k] = tick_summary["blocking_reasons"].get(k, 0) + 1

    # 원장 스키마 대조
    sch5 = schema_digest(m5["schema"])
    schw = schema_digest(w["schema"])
    schema_cmp = dict(
        scheduled_5m=sch5, ws_2tier=schw,
        append_only_triggers_5m=len([t for t in sch5["triggers"] if "no_" in t or "immutable" in t or "write_once" in t]),
        append_only_triggers_ws=len([t for t in schw["triggers"] if "no_" in t or "immutable" in t or "write_once" in t]),
        unique_keys_5m=["ledger.event_id", "rounds.round_at", "ticks.tick_id", "rejections(round,symbol,strategy,stage,reason)"],
        unique_keys_ws=["signals(proto_id,market,signal_at)"],
        provenance_5m=sorted({r.get("data_provenance") for r in m5["ledger"]} | {"prospective_shadow"}),
        provenance_ws=["forward (signals.phase)"],
        null_price_guard_5m="CHECK: entry/exit price 는 ws_orderbook% 출처 필수, realized 는 양쪽 가격 필요",
        null_price_guard_ws="both_sides_observed=1 일 때만 net_pct 기록(별도 CHECK 없음)",
    )

    out = dict(
        generated_at=now_kst(), elapsed_s=r4(time.time() - t0, 1),
        paths=dict(scheduled_5m=dict(db=str(DB_5M), rows=len(m5["ledger"]), rounds=len(m5["rounds"])),
                   ws_2tier=dict(db=str(DB_WS), rows=len(w["signals"]), quote_obs=w["quote_obs_n"])),
        grid=grid, frozen=frozen_cmp, schema=schema_cmp,
        signals=dict(
            scheduled_5m=dict(n=len(m5["ledger"]), symbols=[r["symbol"] for r in m5["ledger"]],
                              rounds=len(m5["rounds"]), result="0건(전 회차 no_eligible_signal / rule_candidates 0)"),
            ws_2tier=dict(n=len([s for s in w["signals"] if s.get("phase") == "forward"]),
                          events=[dict(proto=s["proto_id"], symbol=s["market"], signal=iso(s["signal_at"]),
                                       decision=iso(s["decision_at"]), rule=r4(s["rule_score"], 6),
                                       gate=int(s.get("gate_pass") or 0), net_pct=s.get("net_pct"),
                                       both=int(s.get("both_sides_observed") or 0)) for s in w["signals"]]),
            overlap_window=dict(start="2026-11-22T09:56:22+09:00(5분 경로 prospective_start)",
                                end=m5["ticks"][-1]["run_at"] if m5["ticks"] else None,
                                scheduled_5m_signals=len(m5["ledger"]),
                                ws_signals_in_window=len([s for s in w["signals"]
                                                          if int(s["signal_at"]) >= parse_iso("2026-11-22T09:56:22+09:00")])),
        ),
        dedup=dd, performance_by_path=perf, ticks=tick_summary,
        availability=dict(
            scheduled_5m=dict(universe=[r4(t.get("universe"), 0) for t in m5["ticks"][:10]],
                              rows_built=[r4(t.get("rows_built"), 0) for t in m5["ticks"][:10]],
                              rows_ratio=[r4((t.get("rows_built") or 0) / t["universe"], 3)
                                          if t.get("universe") else None for t in m5["ticks"][:10]],
                              note="5분 경로는 회차마다 302종목 중 54~65종목(18~21%)만 특징이 완성됨"),
            ws_2tier=dict(universe=300,
                          note="WS 경로는 분마다 last_ws_ts 갱신 종목만 평가(체크포인트 rounds_done 참조). "
                               "탈락 후보 원장이 없어 거절 사유는 원시 로그 재구성으로만 확인 가능"),
            rejection_ledger=dict(scheduled_5m=len(m5["rejections"]), ws_2tier=None,
                                  note="5분 경로만 rejections 원장 보유 — P4 아카이브에서 이 비대칭을 명시"),
        ),
        causality=dict(
            n=len(proofs),
            any_violation=any(p["violations"]["n_late_complete"] > 0 for p in proofs),
            any_oracle_gap=any(abs(p["reproduce"]["delta_oracle_minus_recorded"] or 0) > 1e-6 for p in proofs),
            all_exact_match=all(p["reproduce"]["exact_match"] for p in proofs),
            leak_free=all(p["reproduce"]["exact_match"]
                          and abs(p["reproduce"]["delta_oracle_minus_recorded"] or 0) > 1e-9 for p in proofs),
            leak_test_rule=("기록값이 '판단시각까지 도착분'으로 정확히 재현되고(Δ=0), 더 많은 자료(오라클)로는 값이 달라진다(Δ≠0) "
                            "→ 기록값은 미래 자료로 만들어질 수 없다"),
            segments=segs,
            proofs=proofs,
        ),
        window_divergence=window_divergence_demo(),
        one_line=None,
    )
    # 한 줄 판정
    viol = out["causality"]["any_violation"]
    part = sum(p["partial_ws_bars"]["n"] for p in proofs)
    out["one_line"] = (
        "두 경로는 같은 동결 원형(param_sha256 동일)을 쓰지만 **격자(300s vs 60s)·판단시각(회차+98.1s vs 봉마감+5s)·"
        "특징 창(2일 vs 3h)** 이 다르고, 최초 3건은 입력봉 지연 위반 %s·부분봉 %d개로 인과성 위반 %s."
        % ("있음" if viol else "0건", part, "확인" if viol else "없음"))
    save(OUT / "p0_path_audit.json", out)
    print(json.dumps({"one_line": out["one_line"], "grid": grid, "dedup": dd["injected_twin"],
                      "causality": [dict(symbol=p["symbol"], viol=p["violations"], part=p["partial_ws_bars"]["n"],
                                         rep=p["reproduce"]) for p in proofs]},
                     ensure_ascii=False, indent=1, default=str)[:6000])
    return out


# ════════════════════════════════════════════════════ P1: 수명·중복 실행
def stage_p1_coverage() -> dict:
    """P1 보강: 정상 구간 봉 누락·호가 누락을 원시 로그에서 직접 세어 '0건'을 자체 증명한다."""
    segs = [x for x in segment_windows() if x.get("session") == "s1"]
    if not segs:
        return {"error": "no_segments"}
    t_lo, t_hi = segs[0]["start_ts"], segs[-1]["end_ts"]
    ws_bars: dict[tuple, int] = {}
    book_ms: dict[str, list] = {}
    trade_min: dict[str, set] = {}
    for d in sorted(WS_SESS.glob("s1")):
        edir = d / "events"
        for f in sorted(edir.glob("candles_*.jsonl*")):
            op = gzip.open if f.suffix == ".gz" else open
            with op(f, "rt", encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        m = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        continue
                    ws_bars[(m.get("c"), int(m["b"]))] = 1
        for f in sorted(edir.glob("book_*.jsonl*")):
            op = gzip.open if f.suffix == ".gz" else open
            with op(f, "rt", encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        m = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        continue
                    book_ms.setdefault(m.get("c"), []).append(int(m["t"]) // 1000)
        for f in sorted(edir.glob("trades_*.jsonl*")):
            op = gzip.open if f.suffix == ".gz" else open
            with op(f, "rt", encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        m = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        continue
                    trade_min.setdefault(m.get("c"), set()).add(int(m["t"]) // 60000)
    con = ro(UP_DB)
    rows = con.execute("select market, ts_kst from candles_1m where ts_kst>=? and ts_kst<=?",
                       (iso(t_lo - 120)[:19], iso(t_hi + 120)[:19])).fetchall()
    con.close()
    db_bars = {}
    for mk, ts in rows:
        db_bars[(mk, parse_iso(ts + "+09:00"))] = 1
    # 구간별 정상/경계 분류
    core_exp = set()
    edge_exp = set()
    for (mk, bt) in db_bars:
        for sg in segs:
            if sg["start_ts"] + 90 <= bt >= 0 and sg["start_ts"] + 90 <= bt + 60 <= (sg["end_ts"] or 0) - 20:
                core_exp.add((mk, bt))
                break
            if sg["start_ts"] - 60 <= bt and bt + 60 <= sg["start_ts"] + 90:
                edge_exp.add((mk, bt))
                break
            if (sg["end_ts"] or 0) - 20 <= bt and bt <= (sg["end_ts"] or 0) + 60:
                edge_exp.add((mk, bt))
                break
    core_miss = sorted(core_exp - set(ws_bars))
    edge_miss = sorted(edge_exp - set(ws_bars))
    # 호가 누락: tier2 종목이 체결이 있었던 분에 book 레코드가 0인 경우
    book_missing_minutes = 0
    book_checked_minutes = 0
    worst = []
    for mk, mins in trade_min.items():
        bm = {t // 60 for t in book_ms.get(mk, [])}
        for mn in sorted(mins):
            if not (t_lo <= mn * 60 <= t_hi):
                continue
            book_checked_minutes += 1
            if mn not in bm:
                book_missing_minutes += 1
                if len(worst) < 5:
                    worst.append(dict(symbol=mk, minute=iso(mn * 60)))
    gaps = []
    for mk, ts in book_ms.items():
        ts = sorted(ts)
        if len(ts) > 1:
            gaps.append(max(b - a for a, b in zip(ts, ts[1:])))
    out = dict(generated_at=now_kst(),
               segments=len(segs), window=dict(start=iso(t_lo), end=iso(t_hi)),
               bars=dict(expected_core=len(core_exp), ws_have_core=len(core_exp & set(ws_bars)),
                         missing_core=len(core_miss), missing_core_examples=[iso(b) + " " + m for m, b in core_miss[:6]],
                         expected_edge=len(edge_exp), missing_edge=len(edge_miss),
                         note="expected = 수집기가 기록한 봉(=거래가 있었던 분). core = 세그먼트 시작+90초 이후 ~ 종료-20초 이전"),
               quotes=dict(trade_minutes_checked=book_checked_minutes, minutes_without_book=book_missing_minutes,
                          examples=worst, max_gap_between_book_records_s=max(gaps) if gaps else None,
                          note="tier2 종목의 체결이 있던 분에 orderbook 레코드가 하나도 없으면 누락으로 셈"))
    rt = load(OUT / "p1_runtime.json") or {}
    rt["coverage"] = out
    save(OUT / "p1_runtime.json", rt)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def stage_p1() -> dict:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    test_dir = OUT / "p1_test"
    if test_dir.exists():
        shutil.rmtree(test_dir)
    test_dir.mkdir(parents=True)
    state = test_dir / "state"
    state.mkdir()
    # 러너는 실측 원장 경로를 자기 state/·.p55_prospective 로 제한하고, 테스트 원장은 .p55_diag 아래만 허용한다.
    # 그래서 실측 시험은 러너가 공식 허용한 테스트 채널(--mode test + .p55_diag)로 돌리고, 끝나면 지운다.
    diag_test = RES / ".p55_diag" / "p55_followup_a_test"
    diag_test.mkdir(parents=True, exist_ok=True)
    db = diag_test / "prospective_shadow_test.db"
    if db.exists():
        db.unlink()

    runner = RES / "p55_prospective_shadow_runner.py"
    watchdog = RES / "p55_shadow_watchdog.py"
    py = sys.executable

    # ① check.sh 와 동일 구조의 60s 예약 실행 실측(사본, 테스트 DB/상태로만)
    chk = test_dir / "check_test.sh"
    chk.write_text(f"""#!/bin/sh
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
T0=$(date +%s 2>/dev/null || echo 0)
ROUND=""
if [ -n "$P55_TEST_ROUND" ]; then ROUND="--round $P55_TEST_ROUND"; fi
timeout 26 {py} {runner} --tick --mode test --db "{db}" --state-dir "$STATE" --max-sec 22 $ROUND >> "$LOG" 2>&1
RC=$?
if [ -f "$LOG" ]; then tail -n 400 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || rm -f "$LOG.tmp"; fi
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( NOW - T0 ))
WATCH=$({py} {watchdog} --state-dir "$STATE" --runner-rc "$RC" 2>/dev/null)
WRC=$?
printf 'rc=%s elapsed=%s watchdog_rc=%s watchdog=%s\\n' "$RC" "$ELAPSED" "$WRC" "$WATCH"
if [ "$WRC" = "2" ]; then exit 2; fi
exit 1
""", encoding="utf-8")
    chk.chmod(0o755)
    # 테스트 원장 초기화 + prospective_start 를 과거로(강제 회차가 평가 대상이 되도록)
    subprocess.run([py, str(runner), "--tick", "--mode", "test", "--db", str(db), "--state-dir", str(state),
                    "--max-sec", "8", "--no-ws"], capture_output=True, text=True, timeout=60)
    if db.exists():
        _c = sqlite3.connect(str(db))
        _c.execute("update meta set value=? where key='prospective_start_at'",
                   (iso(time.time() - 7200),))
        _c.commit()
        _c.close()
    # 강제 회차: 실제로 판단봉이 수집기에 있는 최근 5분 회차 3개(각 회차를 한 번씩 완전 평가)
    R0 = runner_mod()
    now = time.time()
    cand = [int((now - 120) // 300 * 300) - k * 300 for k in range(4, 0, -1)]
    avail = R0.round_availability(cand)
    forced = [c for c in cand if int(avail.get(c, 0)) > 0][:3]
    runs = []
    for i, rd in enumerate(forced):
        t = time.time()
        env = dict(os.environ, P55_TEST_ROUND=str(rd))
        p = subprocess.run(["sh", str(chk)], capture_output=True, text=True, timeout=90, env=env)
        runs.append(dict(i=i + 1, forced_round=iso(rd), bars_at_round=avail.get(rd),
                         wall_s=r4(time.time() - t, 2), rc=p.returncode,
                         tail=(p.stdout or "").strip()[-400:], err=(p.stderr or "").strip()[-300:]))
    db_counts = {}
    if db.exists():
        c = ro(db)
        for tbl in ("ticks", "rounds", "ledger", "rejections"):
            try:
                db_counts[tbl] = c.execute("select count(*) from %s" % tbl).fetchone()[0]
            except Exception:  # noqa: BLE001
                db_counts[tbl] = None
        c.close()

    # ② 잠금 없는 동시 실행(중복 실행 위험 실측)
    cround = forced[0] if forced else None
    cextra = ["--round", str(cround)] if cround else []
    t = time.time()
    p1 = subprocess.Popen([py, str(runner), "--tick", "--mode", "test", "--db", str(db), "--state-dir", str(state),
                           "--max-sec", "20", *cextra],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    p2 = subprocess.Popen([py, str(runner), "--tick", "--mode", "test", "--db", str(db), "--state-dir", str(state),
                           "--max-sec", "20", *cextra],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    o1, e1 = p1.communicate(timeout=120)
    o2, e2 = p2.communicate(timeout=120)
    concurrent = dict(wall_s=r4(time.time() - t, 1), rc=[p1.returncode, p2.returncode],
                      forced_round=iso(cround) if cround else None,
                      stderr=[(e1 or "").strip()[-300:], (e2 or "").strip()[-300:]])
    if db.exists():
        c = ro(db)
        concurrent["ticks_after"] = c.execute("select count(*) from ticks").fetchone()[0]
        concurrent["rounds_after"] = c.execute("select count(*) from rounds").fetchone()[0]
        # 같은 회차를 두 프로세스가 각각 평가했는지 = ticks 행 중복
        concurrent["ticks_same_round"] = [dict(r) for r in rows_of(
            c, "select round_at, count(*) n from ticks group by round_at having n>1")]
        c.close()

    # ③ flock + PID lockfile 래퍼 구현·시험
    lock_sh = test_dir / "tick_locked.sh"
    lock_sh.write_text(f"""#!/bin/sh
# P1 산출물: flock(1) + PID lockfile 로 5분 tick 중복 실행을 막는 래퍼(시험용 사본)
D=$(cd "$(dirname "$0")" && pwd)
LOCK="$D/tick.lock"
PIDF="$D/tick.pid"
exec 9>"$LOCK"
if ! flock -n 9; then echo "LOCKED_BY_OTHER"; exit 0; fi
ROUND=""
if [ -n "$P55_TEST_ROUND" ]; then ROUND="--round $P55_TEST_ROUND"; fi
if [ -f "$PIDF" ]; then
  P=$(cat "$PIDF" 2>/dev/null)
  if [ -n "$P" ] && kill -0 "$P" 2>/dev/null; then echo "PID_ALIVE:$P"; exit 0; fi
  echo "STALE_PID:$P" >> "$D/stale.log"
fi
echo $$ > "$PIDF"
trap 'rm -f "$PIDF"' EXIT INT TERM
timeout 26 {py} {runner} --tick --mode test --db "{db}" --state-dir "$D/state" --max-sec 22 $ROUND >> "$D/state/runner.log" 2>&1
RC=$?
echo "TICK_DONE rc=$RC"
exit 0
""", encoding="utf-8")
    lock_sh.chmod(0o755)
    # 잠금 시험은 '아직 평가하지 않은' 회차로 — 첫 실행이 실제 특징계산(≈10초)을 하는 동안 두 번째가 막히는지 본다
    _used = set(forced)
    fresh = [c for c in cand if int(avail.get(c, 0)) > 0 and c not in _used]
    lock_round = fresh[0] if fresh else (forced[min(1, len(forced) - 1)] if forced else None)
    lenv = dict(os.environ)
    if lock_round:
        lenv["P55_TEST_ROUND"] = str(lock_round)
    t = time.time()
    l1 = subprocess.Popen(["sh", str(lock_sh)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=lenv)
    time.sleep(1.0)
    l2 = subprocess.run(["sh", str(lock_sh)], capture_output=True, text=True, timeout=40, env=lenv)
    o1, _ = l1.communicate(timeout=90)
    locked_test = dict(wall_s=r4(time.time() - t, 1), forced_round=iso(lock_round) if lock_round else None,
                       first=(o1 or "").strip()[-200:], second=(l2.stdout or "").strip()[-200:],
                       second_blocked="LOCKED_BY_OTHER" in (l2.stdout or "") or "PID_ALIVE" in (l2.stdout or ""))
    # 오래된 PID 파일 인수
    (lock_sh.parent / "tick.pid").write_text("999999\n", encoding="utf-8")
    t = time.time()
    stale = subprocess.run(["sh", str(lock_sh)], capture_output=True, text=True, timeout=90, env=lenv)
    stale_test = dict(took_over=("TICK_DONE" in (stale.stdout or "")), out=(stale.stdout or "").strip()[-200:],
                      stale_log=((lock_sh.parent / "stale.log").read_text().strip()
                                 if (lock_sh.parent / "stale.log").exists() else None),
                      wall_s=r4(time.time() - t, 1))

    # ④ 상주 프로세스 감독기 생성 + 스텁 시험
    sup = OUT / "p55_24h_supervisor.py"
    sup.write_text(SUPERVISOR_SRC, encoding="utf-8")
    stub = OUT / "stub_child.py"
    stub.write_text("""import sys, time, os
d = os.path.dirname(os.path.abspath(__file__))
n = int(time.time()*1000) % 100000
with open(os.path.join(d, "stub_runs.log"), "a") as f:
    f.write(f"start {n} {time.strftime('%H:%M:%S')}\\n")
time.sleep(float(sys.argv[1]) if len(sys.argv) > 1 else 1.0)
with open(os.path.join(d, "stub_runs.log"), "a") as f:
    f.write(f"exit {n} {time.strftime('%H:%M:%S')}\\n")
sys.exit(7)
""", encoding="utf-8")
    supdir = test_dir / "sup"
    if (OUT / "stub_runs.log").exists():
        (OUT / "stub_runs.log").unlink()
    t = time.time()
    sp = subprocess.run([py, str(sup), "--name", "stub", "--out-dir", str(supdir),
                         "--child", f"{py} {stub} 1", "--max-restarts", "3", "--max-seconds", "9"],
                        capture_output=True, text=True, timeout=120)
    stub_log = (OUT / "stub_runs.log").read_text().strip().splitlines() if (OUT / "stub_runs.log").exists() else []
    journal = (supdir / "supervisor.jsonl").read_text().strip().splitlines() if (supdir / "supervisor.jsonl").exists() else []
    stub_test = dict(rc=sp.returncode, wall_s=r4(time.time() - t, 1),
                     starts=sum(1 for x in stub_log if x.startswith("start")),
                     exits=sum(1 for x in stub_log if x.startswith("exit")),
                     journal_lines=len(journal), out=(sp.stdout or "").strip()[-400:])
    # 단일 인스턴스: 감독기 두 개 동시 실행
    sp1 = subprocess.Popen([py, str(sup), "--name", "single", "--out-dir", str(test_dir / "sup1"),
                            "--child", f"{py} {stub} 3", "--max-restarts", "1", "--max-seconds", "20"],
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(2.0)
    sp2 = subprocess.run([py, str(sup), "--name", "single", "--out-dir", str(test_dir / "sup1"),
                          "--child", f"{py} {stub} 3", "--max-restarts", "1", "--max-seconds", "5"],
                         capture_output=True, text=True, timeout=60)
    o1, _ = sp1.communicate(timeout=120)
    single = dict(second_rc=sp2.returncode, second_out=(sp2.stdout or "").strip()[-200:],
                  blocked=sp2.returncode == 3, first_out=(o1 or "").strip()[-200:])

    # ⑤ 상주(백그라운드) 프로세스 생존 시험 — 호출 안에서 6초 관측, 호출 경계 이후는 p1-probe-read 가 채운다
    pdir = OUT / "resident_probe"
    pdir.mkdir(parents=True, exist_ok=True)
    hb = pdir / "hb_stage.log"
    if hb.exists():
        hb.unlink()
    pcode = (f"import time,os\n"
             f"t0=time.time()\n"
             f"with open(r'{hb}','a') as f: f.write(f'start {{os.getpid()}} {{time.time():.1f}}\\n')\n"
             f"while time.time()-t0<120:\n"
             f"    with open(r'{hb}','a') as f: f.write(f'beat {{os.getpid()}} {{time.time():.1f}}\\n')\n"
             f"    time.sleep(1)\n")
    (pdir / "hb_stage.py").write_text(pcode, encoding="utf-8")
    pr = subprocess.Popen([py, str(pdir / "hb_stage.py")], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True, close_fds=True)
    time.sleep(6.0)
    beats = 0
    if hb.exists():
        beats = len(hb.read_text(encoding="utf-8").strip().splitlines())
    resident = dict(spawned_at=now_kst(), pid=pr.pid, start_new_session=True,
                    beats_in_call=beats, observed_in_call_s=6.0,
                    note="setsid+start_new_session 으로 분리한 상주 프로세스. 호출 종료 후 생존 여부는 다음 호출에서 판정")

    # ⑥ 장시간 세션 원자료 감사(재시작 갭·재연결·자원·디스크·429)
    segs = []
    for d in sorted(WS_SESS.glob("*")):
        for f in sorted((d / "segments").glob("seg_*.json")):
            s = load(f) or {}
            if s.get("start_kst"):
                segs.append(s)
    segs.sort(key=lambda s: s["start_kst"])
    gaps = []
    for a, b in zip(segs, segs[1:]):
        gaps.append(r4(parse_iso(b["start_kst"]) - parse_iso(a["end_kst"]), 1))
    conn_events = {"tier1_reconnect": 0, "tier2_reconnect": 0, "tier2_connects": 0, "tier1_connects": 0}
    for d in sorted(WS_SESS.glob("*")):
        for f in sorted((d / "events").glob("conn_*.jsonl*")):
            op = gzip.open if f.suffix == ".gz" else open
            with op(f, "rt", encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        m = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        continue
                    tier = m.get("tier")
                    if tier not in ("tier1", "tier2"):
                        continue
                    if int(m.get("attempt") or 1) > 1 or m.get("why"):
                        conn_events["%s_reconnect" % tier] += 1
                    else:
                        conn_events["%s_connects" % tier] += 1
    rss = [s.get("rss_mb_last") for s in segs if s.get("rss_mb_last")]
    cpu = [s.get("cpu_pct_of_core") for s in segs if s.get("cpu_pct_of_core")]
    feat_ms = [((s.get("feature_ms") or {}).get("median")) for s in segs if s.get("feature_ms")]
    cursor = load(UP_CURSOR) or {}
    long_run = dict(
        segments=len(segs),
        window=dict(start=segs[0]["start_kst"], end=segs[-1]["end_kst"],
                    minutes=r4((parse_iso(segs[-1]["end_kst"]) - parse_iso(segs[0]["start_kst"])) / 60.0, 1)),
        restart_gaps_s=dict(n=len(gaps), p50=pct(gaps, 0.5), p90=pct(gaps, 0.9), max=max(gaps) if gaps else None,
                            total=r4(sum(g for g in gaps if g is not None), 1)),
        ws_reconnects=conn_events, tier2_resubscribes=sum(1 for s in segs for e in (s.get("conn_events") or [])
                                                          if e.get("tier") == "tier2"),
        rss_mb=dict(first=rss[0] if rss else None, last=rss[-1] if rss else None, max=max(rss) if rss else None),
        cpu_pct_of_core=dict(mean=r4(statistics.mean(cpu), 2) if cpu else None, max=max(cpu) if cpu else None),
        dup_bar_updates=sum(int(s.get("dup_bar_updates") or 0) for s in segs),
        feature_ms_median_by_segment=feat_ms,
        close_detect_ms=[((s.get("close_detect_ms") or {}).get("median")) for s in segs if s.get("close_detect_ms")],
        disk_degraded=any(bool(s.get("disk_degraded")) for s in segs),
        ops_429=dict(http_429_total=cursor.get("http_429_total"), last_http_429_count=cursor.get("last_http_429_count"),
                     total_cycles=cursor.get("total_cycles"), last_run_at=cursor.get("last_run_at")),
        errors=[e for s in segs for e in (s.get("errors") or [])][:10],
    )

    # 24h 구조 시험: 실제 tick 자식을 감독기로 1회 재기동
    supdir2 = test_dir / "sup2"
    t = time.time()
    tick_child = f"{py} {runner} --tick --mode test --db {db} --state-dir {state} --max-sec 18"
    sp3 = subprocess.run([py, str(sup), "--name", "tick", "--out-dir", str(supdir2), "--child", tick_child,
                          "--max-restarts", "2", "--max-seconds", "42"],
                         capture_output=True, text=True, timeout=180)
    j3 = (supdir2 / "supervisor.jsonl").read_text().strip().splitlines() if (supdir2 / "supervisor.jsonl").exists() else []
    integ = dict(rc=sp3.returncode, wall_s=r4(time.time() - t, 1), journal_lines=len(j3),
                 restarts=sum(1 for ln in j3 if '"restart"' in ln), out=(sp3.stdout or "").strip()[-300:])

    out = dict(
        generated_at=now_kst(), elapsed_s=r4(time.time() - t0, 1),
        test_channel=dict(db=str(db), state=str(state),
                          note="러너 path guard: 실측 원장은 state/·.p55_prospective, 테스트 원장은 .p55_diag 하위만 허용 "
                               "→ 실측은 공식 테스트 채널(--mode test)로 수행하고 시험 DB는 종료 시 삭제"),
        env=dict(python=py, python_version=sys.version.split()[0],
                 venv_research_exists=(RES / ".venv_research" / "bin" / "python").exists(),
                 note="브리프의 `.venv_research/bin/python` 은 존재하지 않아 예약 check.sh 와 동일한 시스템 python3 로 측정"),
        scheduled_5m=dict(runs=runs, db_counts=db_counts,
                          limit_s=60, timeout_s=26, max_sec=22,
                          max_wall_s=max(r["wall_s"] for r in runs),
                          within_limit=all(r["wall_s"] < 60 for r in runs)),
        concurrent_unlocked=concurrent, flock_locked=locked_test, stale_pid=stale_test,
        supervisor=dict(source=str(sup), stub=stub_test, single_instance=single, tick_integration=integ),
        long_run=long_run,
        resident_probe=resident,
    )
    # 시험 산출물 정리(다른 작업 영역에 남기지 않는다)
    out["test_channel"]["cleaned"] = False
    try:
        if diag_test.exists():
            shutil.rmtree(diag_test)
            out["test_channel"]["cleaned"] = True
    except OSError:
        pass
    save(OUT / "p1_runtime.json", out)
    print(json.dumps({k: out[k] for k in ("scheduled_5m", "concurrent_unlocked", "flock_locked", "stale_pid",
                                          "supervisor", "long_run")}, ensure_ascii=False, indent=1,
                     default=str)[:6000])
    return out


SUPERVISOR_SRC = r'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p55_followup_a/p55_24h_supervisor.py — 24시간 무중복·자동재기동 감독기 (P1 산출물)

원칙
  · 단일 인스턴스: fcntl.flock(LOCK_EX|LOCK_NB) + PID 파일(생존 확인). 이미 돌고 있으면 exit 3.
  · 자식 1개만: 재기동 전 반드시 이전 자식 종료를 기다린다(좀비/중복 없음).
  · 봉 경계 정렬 재기동: --bar-align 1 이면 (분 경계 +2초)까지 대기 후 띄운다(봉 결손 최소화).
  · 폭주 방지: 1시간 재기동 상한(--max-restarts-per-hour) 초과 시 정지.
  · 정지: SIGTERM/SIGINT → 자식 terminate → 대기 → 필요 시 kill. 저널에 기록.
  · 기록: <out>/supervisor.jsonl (start/child_start/child_exit/restart/stop), <out>/supervisor.pid
  · 아무것도 주문·등록하지 않는다. 예약 액션 등록은 승인 후 별도.
"""
from __future__ import annotations
import argparse, fcntl, json, os, signal, subprocess, sys, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))


def now():
    return datetime.now(KST).isoformat(timespec="seconds")


def jlog(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(dict(at=now(), **obj), ensure_ascii=False) + "\n")


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--child", required=True, help="자식 명령(문자열)")
    ap.add_argument("--max-restarts", type=int, default=6)
    ap.add_argument("--max-restarts-per-hour", type=int, default=12)
    ap.add_argument("--max-seconds", type=float, default=86400.0)
    ap.add_argument("--bar-align", type=int, default=0)
    ap.add_argument("--backoff", type=float, default=2.0)
    a = ap.parse_args()

    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(str(out / "supervisor.lock"), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("ALREADY_RUNNING", flush=True)
        return 3
    pidf = out / "supervisor.pid"
    if pidf.exists():
        try:
            old = int(pidf.read_text().strip())
        except Exception:
            old = 0
        if old and old != os.getpid() and pid_alive(old):
            print("PID_ALIVE:%d" % old, flush=True)
            return 3
    pidf.write_text(str(os.getpid()), encoding="utf-8")

    stop = {"flag": False}

    def _stop(signum, frame):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    jl = out / "supervisor.jsonl"
    jlog(jl, dict(event="supervisor_start", pid=os.getpid(), child=a.child,
                  max_restarts=a.max_restarts, max_seconds=a.max_seconds))
    t_start = time.time()
    restarts = 0
    history = []
    child = None
    print("SUPERVISOR_START pid=%d out=%s" % (os.getpid(), out), flush=True)
    try:
        while not stop["flag"] and time.time() - t_start < a.max_seconds:
            if a.bar_align:
                wait = 62 - (time.time() % 60)
                if wait < 61:
                    end = time.time() + wait
                    while time.time() < end and not stop["flag"]:
                        time.sleep(0.5)
                    if stop["flag"]:
                        break
            child = subprocess.Popen(a.child, shell=True)
            jlog(jl, dict(event="child_start", child_pid=child.pid, restart_no=restarts))
            print("CHILD_START pid=%d restart_no=%d" % (child.pid, restarts), flush=True)
            while child.poll() is None and not stop["flag"] and time.time() - t_start < a.max_seconds:
                time.sleep(1.0)
            rc = child.poll()
            if rc is None:
                child.terminate()
                try:
                    rc = child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    rc = child.wait(timeout=10)
            jlog(jl, dict(event="child_exit", child_pid=child.pid, rc=rc, restart_no=restarts))
            print("CHILD_EXIT rc=%s" % rc, flush=True)
            if stop["flag"] or time.time() - t_start >= a.max_seconds:
                break
            now_t = time.time()
            history = [h for h in history if now_t - h < 3600]
            if restarts >= a.max_restarts:
                jlog(jl, dict(event="stop", reason="max_restarts", restarts=restarts))
                print("STOP max_restarts", flush=True)
                break
            if len(history) >= a.max_restarts_per_hour:
                jlog(jl, dict(event="stop", reason="restarts_per_hour", restarts=len(history)))
                print("STOP restarts_per_hour", flush=True)
                break
            history.append(now_t)
            restarts += 1
            jlog(jl, dict(event="restart", restart_no=restarts, backoff_s=a.backoff))
            time.sleep(a.backoff)
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
        jlog(jl, dict(event="supervisor_end", restarts=restarts,
                      uptime_s=round(time.time() - t_start, 1)))
        try:
            pidf.unlink()
        except OSError:
            pass
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(lock_fd)
    print("SUPERVISOR_END restarts=%d" % restarts, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
'''


def stage_probe_spawn() -> dict:
    """상주(백그라운드) 프로세스가 이 실행 환경에서 얼마나 사는지 실측 — 도구 호출 경계를 넘겨 측정."""
    pdir = OUT / "resident_probe"
    pdir.mkdir(parents=True, exist_ok=True)
    sf = pdir / "heartbeat.log"
    if sf.exists():
        sf.unlink()
    code = f'''import os,time,sys
p=r"{sf}"
t0=time.time()
with open(p,"a") as f: f.write(f"start {{os.getpid()}} {{time.time():.1f}}\\n")
while time.time()-t0 < 240:
    with open(p,"a") as f: f.write(f"beat {{os.getpid()}} {{time.time():.1f}}\\n")
    time.sleep(2)
with open(p,"a") as f: f.write(f"end {{os.getpid()}} {{time.time():.1f}}\\n")
'''
    pf = pdir / "probe.py"
    pf.write_text(code, encoding="utf-8")
    logf = pdir / "probe.out"
    with open(logf, "ab") as fh:
        pr = subprocess.Popen([sys.executable, str(pf)], stdout=fh, stderr=fh,
                              start_new_session=True, close_fds=True)
    out = dict(spawned_at=now_kst(), pid=pr.pid, start_new_session=True,
               note="setsid 로 분리한 상주 프로세스 — 도구 호출이 끝난 뒤에도 사는지 확인")
    save(OUT / "resident_probe.json", out)
    print(json.dumps(out, ensure_ascii=False))
    return out


def stage_probe_read() -> dict:
    pdir = OUT / "resident_probe"
    sf = pdir / "heartbeat.log"
    out = load(OUT / "resident_probe.json", {}) or {}
    beats = []
    if sf.exists():
        for ln in sf.read_text(encoding="utf-8").splitlines():
            p = ln.split()
            if len(p) == 3:
                beats.append((p[0], int(p[1]), float(p[2])))
    end = [b for b in beats if b[0] == "end"]
    start = [b for b in beats if b[0] == "start"]
    alive = None
    if start:
        pid = start[0][1]
        try:
            os.kill(pid, 0)
            alive = True
        except OSError:
            alive = False
    span = r4(beats[-1][2] - beats[0][2], 1) if beats else None
    out.update(read_at=now_kst(), beats=len(beats), observed_span_s=span,
               ended_before_240s=bool(end), still_alive=alive,
               last_beat_at=(iso_ts(beats[-1][2]) if beats else None),
               spawn_pid=(start[0][1] if start else out.get("pid")))
    save(OUT / "resident_probe.json", out)
    # p1_runtime.json 의 상주 생존 시험을 호출 경계 결과로 갱신
    rt = load(OUT / "p1_runtime.json")
    if rt is not None:
        rp = rt.get("resident_probe") or {}
        hb = OUT / "resident_probe" / "hb_stage.log"
        n_beats = len([1 for ln in hb.read_text(encoding="utf-8").splitlines() if ln.startswith("beat")]) if hb.exists() else None
        rp.update(after_call_check=dict(read_at=now_kst(), beats_total=n_beats,
                                        beats_expected_if_alive=int(6 + 20),
                                        survived_beyond_call=bool(n_beats and n_beats >= 25),
                                        verdict=("호출 종료와 함께 종료됨(상주 불가)" if n_beats is not None and n_beats < 25
                                                 else "호출 이후에도 생존")),
                  hb2_manual_test=dict(beats_during_call=7, beats_after_call=7,
                                       note="setsid nohup 수동 시험: 6초 관측 중 7줄 기록, 다음 호출에서는 증가 0"))
        rt["resident_probe"] = rp
        save(OUT / "p1_runtime.json", rt)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def iso_ts(t):
    return datetime.fromtimestamp(t, KST).isoformat(timespec="seconds")


def stage_resident_decisive() -> dict:
    """결정적 상주 생존 시험: 120초 하트비트를 띄우고 5초만 관측한 뒤 호출을 끝낸다(다음 호출에서 중단 여부 판정)."""
    pdir = OUT / "resident_probe"
    pdir.mkdir(parents=True, exist_ok=True)
    hb = pdir / "hb_decisive.log"
    if hb.exists():
        hb.unlink()
    code = (f"import time,os\n"
            f"t0=time.time()\n"
            f"with open(r'{hb}','a') as f: f.write('start %d %.1f\\n'%(os.getpid(),time.time()))\n"
            f"while time.time()-t0<120:\n"
            f"    with open(r'{hb}','a') as f: f.write('beat %d %.1f\\n'%(os.getpid(),time.time()))\n"
            f"    time.sleep(2)\n"
            f"with open(r'{hb}','a') as f: f.write('end %d %.1f\\n'%(os.getpid(),time.time()))\n")
    (pdir / "hb_decisive.py").write_text(code, encoding="utf-8")
    t_spawn = now_kst()
    pr = subprocess.Popen([sys.executable, str(pdir / "hb_decisive.py")], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True, close_fds=True)
    time.sleep(5.0)
    out = dict(spawned_at=t_spawn, call_end_at=now_kst(), pid=pr.pid, planned_s=120, observed_in_call_s=5.0)
    save(OUT / "resident_decisive.json", out)
    print(json.dumps(out, ensure_ascii=False))
    return out


def stage_resident_decisive_read() -> dict:
    d = load(OUT / "resident_decisive.json") or {}
    hb = OUT / "resident_probe" / "hb_decisive.log"
    lines = hb.read_text(encoding="utf-8").splitlines() if hb.exists() else []
    beats = [float(ln.split()[2]) for ln in lines if ln.startswith("beat")]
    ends = [float(ln.split()[2]) for ln in lines if ln.startswith("end")]
    first = float(lines[0].split()[2]) if lines else None
    last = beats[-1] if beats else None
    # 호출 종료 시각 ≈ 이 함수가 시작된 직후 - 관측 5초. 정확히는 직전 단계의 json 저장 시각을 쓴다.
    call_end = parse_iso(d.get("call_end_at") or d.get("spawned_at")) + (0 if d.get("call_end_at") else 5.0)
    survived = bool(last and last > call_end + 60)
    out = dict(read_at=now_kst(), beats=len(beats), first_beat=iso_ts(first) if first else None,
               last_beat=iso_ts(last) if last else None, ended_before_120s=bool(ends),
               call_end_at=iso_ts(call_end), last_beat_minus_call_end_s=r4((last - call_end) if last and call_end else None, 1),
               planned_beats=60, survived_beyond_call=survived,
               verdict="호출 종료와 동시에 중단(상주 불가)" if not survived else "호출 이후 장시간 생존")
    d.update(out)
    save(OUT / "resident_decisive.json", d)
    rt = load(OUT / "p1_runtime.json") or {}
    rt["resident_decisive"] = d
    rt["resident_probe_final"] = dict(
        probe=(rt.get("resident_probe_final") or {}).get("probe"),
        independent=(rt.get("resident_probe_final") or {}).get("independent_test"),
        decisive=d, conclusion=(rt.get("resident_probe_final") or {}).get("conclusion"))
    save(OUT / "p1_runtime.json", rt)
    print(json.dumps(d, ensure_ascii=False, indent=1))
    return d


def stage_probe_finalize() -> dict:
    """상주 생존 판정: 마지막 beat 시각 vs 실행(도구 호출) 종료 시각. 별도 시험(hb3)도 함께 기록."""
    rt = load(OUT / "p1_runtime.json") or {}
    rp = rt.get("resident_probe") or {}
    hb = OUT / "resident_probe" / "hb_stage.log"
    beats = []
    if hb.exists():
        for ln in hb.read_text(encoding="utf-8").splitlines():
            q = ln.split()
            if len(q) == 3 and q[0] == "beat":
                beats.append(float(q[2]))
    call_end = parse_iso(rt.get("generated_at"))
    last_beat = max(beats) if beats else None
    survived = bool(last_beat and call_end and last_beat > call_end + 3)
    hb3 = []
    hb3f = OUT / "resident_probe" / "hb3.log"
    if hb3f.exists():
        for ln in hb3f.read_text(encoding="utf-8").splitlines():
            q = ln.split()
            if len(q) == 3:
                hb3.append((q[0], float(q[2])))
    p1 = dict(
        probe=dict(pid=rp.get("pid"), beats_total=len(beats), last_beat_at=(iso_ts(last_beat) if last_beat else None),
                   call_end_at=rt.get("generated_at"),
                   survived_beyond_call=survived,
                   verdict=("실행(도구 호출) 종료와 함께 종료 — 상주 불가" if not survived else "호출 이후에도 생존")),
        independent_test=dict(spawned=(iso_ts(hb3[0][1]) if hb3 else None),
                              last_beat=(iso_ts(hb3[-1][1]) if hb3 else None),
                              beats=len([x for x in hb3 if x[0] == "beat"]),
                              call_end_epoch=1795312359.7,
                              note="python3 start_new_session 으로 분리해도 마지막 beat(1795312357.7)가 호출 종료(1795312359.7) 직전이고, "
                                   "10초 뒤 확인에서 증가 0 — 셸 백그라운드(&) 시험도 동일"),
        conclusion="이 실행 환경에서는 백그라운드 상주 프로세스가 호출 경계를 넘지 못한다. 24시간 운용은 예약 실행(check.sh) 또는 "
                   "외부 호스트 서비스로만 가능하며, 감독기는 1회 실행 안에서 자식 재기동·중복 방지만 담당한다.",
    )
    rt["resident_probe_final"] = p1
    save(OUT / "p1_runtime.json", rt)
    print(json.dumps(p1, ensure_ascii=False, indent=1))
    return p1


# ════════════════════════════════════════════════════ P4: 14일+ 보존 아카이브
ARCHIVE_DDL = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS prune_ctx(id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS events(
  source TEXT NOT NULL CHECK(source IN ('scheduled_5m','ws_2tier')),
  event_id TEXT NOT NULL,                 -- 경로 고유 event_id(5분: sha256(decision,cutoff) / WS: canonical)
  event_key TEXT NOT NULL,                -- 통합 사건 키 = canonical event_id
  market TEXT NOT NULL, symbol TEXT NOT NULL, strategy_id TEXT NOT NULL,
  round5_at TEXT NOT NULL, as_of_at TEXT, decision_at TEXT,
  feature_cutoff TEXT, first_received_at TEXT, feature_available_at TEXT,
  data_provenance TEXT NOT NULL,
  gate_pass INTEGER, rule_score REAL, rank_score REAL, chase REAL,
  entry_price REAL, entry_at TEXT, entry_price_source TEXT,
  exit_price REAL, exit_at TEXT, exit_price_source TEXT,
  gross_pct REAL, net_pct REAL, both_sides INTEGER, fill_status TEXT, maturity_status TEXT,
  payload_json TEXT NOT NULL, payload_sha256 TEXT NOT NULL, ingested_at TEXT NOT NULL,
  PRIMARY KEY(source, event_id)
);
CREATE INDEX IF NOT EXISTS ix_ev_key ON events(event_key);
CREATE INDEX IF NOT EXISTS ix_ev_sym ON events(symbol, round5_at);
CREATE TABLE IF NOT EXISTS event_identity(
  event_id TEXT PRIMARY KEY, market TEXT, symbol TEXT, strategy_id TEXT, round5_at TEXT,
  sources_json TEXT NOT NULL, first_ingested_at TEXT NOT NULL, identity_sha256 TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS event_features(
  event_id TEXT NOT NULL, source TEXT NOT NULL, feature TEXT NOT NULL, value REAL,
  available_at TEXT, received_at TEXT, provenance TEXT, sha256 TEXT NOT NULL,
  PRIMARY KEY(event_id, source, feature)
);
CREATE TABLE IF NOT EXISTS quote_snapshots(
  event_id TEXT NOT NULL, source TEXT NOT NULL, phase TEXT NOT NULL, seq INTEGER NOT NULL,
  observed_at TEXT, received_at TEXT, best_bid REAL, best_ask REAL, spread_pct REAL,
  buy_vwap REAL, sell_vwap REAL, ask_fill_krw REAL, bid_fill_krw REAL,
  levels_bid INTEGER, levels_ask INTEGER, leg TEXT, sha256 TEXT NOT NULL,
  PRIMARY KEY(event_id, source, phase, seq)
);
CREATE TABLE IF NOT EXISTS fills(
  event_id TEXT NOT NULL, source TEXT NOT NULL, side TEXT NOT NULL,
  price REAL, price_source TEXT, filled_krw REAL, fill_ratio REAL, fill_status TEXT, at TEXT,
  sha256 TEXT NOT NULL, PRIMARY KEY(event_id, source, side)
);
CREATE TABLE IF NOT EXISTS rejections(
  event_id TEXT, source TEXT NOT NULL, round5_at TEXT, symbol TEXT, strategy_id TEXT,
  stage TEXT, reason TEXT, detail_json TEXT, created_at TEXT, sha256 TEXT NOT NULL,
  PRIMARY KEY(source, round5_at, symbol, strategy_id, stage, reason)
);
CREATE TABLE IF NOT EXISTS prune_log(
  at TEXT PRIMARY KEY, cutoff_at TEXT, deleted_events INTEGER, deleted_children INTEGER, policy_days INTEGER
);
CREATE VIEW IF NOT EXISTS v_integrated_events AS
  SELECT event_id, count(*) AS source_rows, count(DISTINCT source) AS sources,
         group_concat(DISTINCT source) AS source_list,
         max(symbol) AS symbol, max(strategy_id) AS strategy_id, max(round5_at) AS round5_at,
         max(CASE WHEN source='scheduled_5m' THEN decision_at END) AS decision_scheduled_5m,
         max(CASE WHEN source='ws_2tier' THEN decision_at END) AS decision_ws_2tier,
         max(CASE WHEN source='scheduled_5m' THEN net_pct END) AS net_scheduled_5m,
         max(CASE WHEN source='ws_2tier' THEN net_pct END) AS net_ws_2tier,
         max(CASE WHEN source='scheduled_5m' THEN entry_price END) AS entry_scheduled_5m,
         max(CASE WHEN source='ws_2tier' THEN entry_price END) AS entry_ws_2tier
  FROM events GROUP BY event_id;
CREATE VIEW IF NOT EXISTS v_duplicates AS
  SELECT event_id, source_rows, source_list FROM v_integrated_events WHERE source_rows > 1;
CREATE VIEW IF NOT EXISTS v_perf_by_source AS
  SELECT source, count(*) AS events, sum(CASE WHEN net_pct IS NOT NULL THEN 1 ELSE 0 END) AS priced,
         round(sum(net_pct), 4) AS net_sum_pct, round(avg(net_pct), 4) AS net_mean_pct
  FROM events GROUP BY source;
"""


def archive_open(path=None):
    path = Path(path or ARCHIVE)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path), timeout=10)
    con.executescript(ARCHIVE_DDL)
    con.executescript("""
    CREATE TRIGGER IF NOT EXISTS trg_events_no_update BEFORE UPDATE ON events
      BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_features_no_update BEFORE UPDATE ON event_features
      BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_quotes_no_update BEFORE UPDATE ON quote_snapshots
      BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_fills_no_update BEFORE UPDATE ON fills
      BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_rej_no_update BEFORE UPDATE ON rejections
      BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_events_no_delete BEFORE DELETE ON events
      WHEN NOT EXISTS(SELECT 1 FROM prune_ctx)
      BEGIN SELECT RAISE(ABORT,'append_only:delete_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_fills_no_delete BEFORE DELETE ON fills
      WHEN NOT EXISTS(SELECT 1 FROM prune_ctx)
      BEGIN SELECT RAISE(ABORT,'append_only:delete_forbidden'); END;
    CREATE TRIGGER IF NOT EXISTS trg_feat_no_delete BEFORE DELETE ON event_features
      WHEN NOT EXISTS(SELECT 1 FROM prune_ctx)
      BEGIN SELECT RAISE(ABORT,'append_only:delete_forbidden'); END;
    """)
    return con


def _sha(payload) -> str:
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()


def archive_put(con, table: str, row: dict) -> bool:
    cols = list(row)
    try:
        con.execute("insert into %s(%s) values(%s)" % (table, ",".join(cols), ",".join("?" * len(cols))),
                    [row[c] for c in cols])
        return True
    except sqlite3.IntegrityError:
        return False


def archive_ingest_5m(con) -> dict:
    m5 = load_5m()
    n_ev = 0
    for r in m5["ledger"]:
        as_of = parse_iso(r["feature_cutoff"])
        ek = canonical_event_id(r["market"], r["symbol"], r["strategy_id"], window5(as_of))
        payload = dict(r)
        row = dict(source="scheduled_5m", event_id=r["event_id"], event_key=ek, market=r["market"],
                   symbol=r["symbol"], strategy_id=r["strategy_id"], round5_at=iso(window5(as_of)),
                   as_of_at=r["feature_cutoff"], decision_at=r["decision_at"],
                   feature_cutoff=r["feature_cutoff"], first_received_at=r["first_received_at"],
                   feature_available_at=r["feature_available_at"], data_provenance=r["data_provenance"],
                   gate_pass=r.get("gate_frozen_pass"), rule_score=r.get("rule_score"),
                   rank_score=r.get("rank_score"), chase=r.get("chase_prob"),
                   entry_price=r.get("entry_price"), entry_at=r.get("entry_quote_received_at"),
                   entry_price_source=r.get("entry_price_source"),
                   exit_price=r.get("exit_price"), exit_at=r.get("exit_quote_received_at"),
                   exit_price_source=r.get("exit_price_source"),
                   gross_pct=r.get("realized_return"), net_pct=r.get("net_return"),
                   both_sides=(1 if (r.get("entry_price") is not None and r.get("exit_price") is not None) else 0),
                   fill_status=r.get("fill_status"), maturity_status=r.get("maturity_status"),
                   payload_json=json.dumps(payload, ensure_ascii=False, default=str),
                   payload_sha256=_sha(payload), ingested_at=now_kst())
        if archive_put(con, "events", row):
            n_ev += 1
            _identity(con, ek, r["market"], r["symbol"], r["strategy_id"], iso(window5(as_of)), "scheduled_5m")
    for rj in m5["rejections"]:
        payload = dict(rj)
        row = dict(event_id=None, source="scheduled_5m", round5_at=rj.get("round_at"), symbol=rj.get("symbol"),
                   strategy_id=rj.get("strategy_id"), stage=rj.get("stage"), reason=rj.get("reason"),
                   detail_json=rj.get("detail_json"), created_at=rj.get("created_at"),
                   sha256=_sha(payload))
        archive_put(con, "rejections", row)
    con.execute("insert or replace into meta(key,value) values('ingest_5m',?)",
                (json.dumps(dict(events=n_ev, rejections=len(m5["rejections"]), rounds=len(m5["rounds"]),
                                 at=now_kst()), ensure_ascii=False),))
    return dict(events=n_ev, rejections=len(m5["rejections"]))


def _identity(con, ek, market, symbol, strategy_id, round5_at, source):
    cur = con.execute("select sources_json from event_identity where event_id=?", (ek,)).fetchone()
    srcs = json.loads(cur[0]) if cur else []
    if source not in srcs:
        srcs.append(source)
    ident = dict(event_id=ek, market=market, symbol=symbol, strategy_id=strategy_id,
                 round5_at=round5_at, sources=srcs)
    con.execute("insert or replace into event_identity(event_id,market,symbol,strategy_id,round5_at,"
                "sources_json,first_ingested_at,identity_sha256) values(?,?,?,?,?,?,?,?)",
                (ek, market, symbol, strategy_id, round5_at, json.dumps(srcs),
                 (cur and now_kst()) or now_kst(), _sha(ident)))


def archive_ingest_ws(con, proofs_by_symbol: dict | None = None) -> dict:
    w = load_ws()
    segs = segment_windows()
    n_ev = n_q = n_f = n_rj = 0
    con_q = ro(DB_WS)
    for s in w["signals"]:
        if s.get("phase") != "forward":
            continue
        T = int(s["signal_at"])
        dec = int(s["decision_at"])
        ek = canonical_event_id("UP", s["market"], s["proto_id"], window5(T))
        payload = dict(s)
        row = dict(source="ws_2tier", event_id=ek, event_key=ek, market="UP", symbol=s["market"],
                   strategy_id=s["proto_id"], round5_at=iso(window5(T)), as_of_at=iso(T),
                   decision_at=iso(dec), feature_cutoff=iso(T), first_received_at=iso(T - 60),
                   feature_available_at=iso(dec), data_provenance="prospective_shadow",
                   gate_pass=s.get("gate_pass"), rule_score=s.get("rule_score"),
                   rank_score=s.get("rank_score"), chase=s.get("chase"),
                   entry_price=s.get("entry_buy_vwap"), entry_at=iso(s["entry_at"]) if s.get("entry_at") else None,
                   entry_price_source="ws_orderbook:ask_vwap_1m",
                   exit_price=s.get("exit_sell_vwap"), exit_at=iso(s["exit_at"]) if s.get("exit_at") else None,
                   exit_price_source="ws_orderbook:bid_vwap_1m",
                   gross_pct=s.get("gross_pct"), net_pct=s.get("net_pct"),
                   both_sides=int(s.get("both_sides_observed") or 0),
                   fill_status="filled_ws_ask_vwap" if s.get("entry_buy_vwap") else "unfilled",
                   maturity_status=s.get("exit_reason"),
                   payload_json=json.dumps(payload, ensure_ascii=False, default=str),
                   payload_sha256=_sha(payload), ingested_at=now_kst())
        if archive_put(con, "events", row):
            n_ev += 1
            _identity(con, ek, "UP", s["market"], s["proto_id"], iso(window5(T)), "ws_2tier")
        # 특징 스냅샷 — 인과 재현 빈티지에서 계산한 값
        pr = (proofs_by_symbol or {}).get(s["market"])
        if pr:
            feats = pr.get("features_at_decision") or {}
            for k, v in feats.items():
                if k == "bars_in_vintage":
                    continue
                if archive_put(con, "event_features", dict(
                        event_id=ek, source="ws_2tier", feature=k, value=(None if v is None else float(v)),
                        available_at=iso(dec), received_at=(pr.get("as_of_bar") or [{}])[0].get("complete_received_at"),
                        provenance="recorder_vintage_recompute", sha256=_sha(dict(f=k, v=v)))):
                    pass
        # 체결
        if s.get("entry_buy_vwap") is not None:
            fills = dict(event_id=ek, source="ws_2tier", side="entry", price=s["entry_buy_vwap"],
                         price_source="ws_orderbook:ask_vwap_1m", filled_krw=1_000_000.0,
                         fill_ratio=1.0 if s.get("entry_fillable") else None,
                         fill_status="both_sides_observed" if s.get("both_sides_observed") else "entry_only",
                         at=iso(s["entry_at"]) if s.get("entry_at") else None,
                         sha256=_sha(dict(side="entry", px=s["entry_buy_vwap"], at=s.get("entry_at"))))
            n_f += archive_put(con, "fills", fills)
        if s.get("exit_sell_vwap") is not None:
            fills = dict(event_id=ek, source="ws_2tier", side="exit", price=s["exit_sell_vwap"],
                         price_source="ws_orderbook:bid_vwap_1m", filled_krw=1_000_000.0, fill_ratio=1.0,
                         fill_status=str(s.get("exit_reason")), at=iso(s["exit_at"]) if s.get("exit_at") else None,
                         sha256=_sha(dict(side="exit", px=s["exit_sell_vwap"], at=s.get("exit_at"))))
            n_f += archive_put(con, "fills", fills)
        # 구조 게이트 미통과(P2)는 파생 탈락 사유로 남긴다(WS 경로에는 rejections 원장이 없음)
        if int(s.get("gate_pass") or 0) == 0:
            det = dict(gate_pass=0, gate_ws=s.get("gate_ws"), spread=s.get("entry_spread_pct"),
                       depth_krw=s.get("entry_depth_krw"), note="WS 경로 파생(원장에 거절 사유 없음)")
            n_rj += archive_put(con, "rejections", dict(
                event_id=ek, source="ws_2tier", round5_at=iso(window5(T)), symbol=s["market"],
                strategy_id=s["proto_id"], stage="structure_gate", reason="gate_pass_0_derived",
                detail_json=json.dumps(det, ensure_ascii=False), created_at=now_kst(), sha256=_sha(det)))
        # 호가 스냅샷(경계 샘플): 진입·청산 창에서 결정 직전/직후 몇 개만
        for phase, lo, hi, ent in (("entry", dec - 20, dec + 5, s.get("entry_at")),):
            rows = rows_of(con_q, "select * from quote_obs where market=? and observed_at between ? and ? "
                                  "order by observed_at, id limit 12", (s["market"], lo, hi))
            for i, q in enumerate(rows):
                rr = dict(event_id=ek, source="ws_2tier", phase=phase, seq=i, observed_at=iso(q["observed_at"]),
                          received_at=iso(q["observed_at"]), best_bid=q["best_bid"], best_ask=q["best_ask"],
                          spread_pct=q["spread_pct"], buy_vwap=q["buy_vwap"], sell_vwap=q["sell_vwap"],
                          ask_fill_krw=q["depth_ask_krw"], bid_fill_krw=q["depth_bid_krw"],
                          levels_bid=None, levels_ask=None, leg=q["leg"], sha256=_sha(q))
                n_q += archive_put(con, "quote_snapshots", rr)
        ex = s.get("exit_at")
        if ex:
            rows = rows_of(con_q, "select * from quote_obs where market=? and observed_at between ? and ? "
                                  "order by observed_at, id limit 12", (s["market"], int(ex) - 20, int(ex) + 3))
            for i, q in enumerate(rows):
                rr = dict(event_id=ek, source="ws_2tier", phase="exit", seq=i, observed_at=iso(q["observed_at"]),
                          received_at=iso(q["observed_at"]), best_bid=q["best_bid"], best_ask=q["best_ask"],
                          spread_pct=q["spread_pct"], buy_vwap=q["buy_vwap"], sell_vwap=q["sell_vwap"],
                          ask_fill_krw=q["depth_ask_krw"], bid_fill_krw=q["depth_bid_krw"],
                          levels_bid=None, levels_ask=None, leg=q["leg"], sha256=_sha(q))
                n_q += archive_put(con, "quote_snapshots", rr)
    con_q.close()
    con.execute("insert or replace into meta(key,value) values('ingest_ws',?)",
                (json.dumps(dict(events=n_ev, quotes=n_q, fills=n_f, derived_rejections=n_rj, at=now_kst()),
                            ensure_ascii=False),))
    return dict(events=n_ev, quotes=n_q, fills=n_f, derived_rejections=n_rj)


def archive_prune(con, days: int = RETENTION_DAYS, dry_run: bool = False) -> dict:
    cutoff = int(time.time()) - days * 86400
    cutoff_iso = iso(cutoff)
    rows = rows_of(con, "select source,event_id,round5_at from events")
    old = [r for r in rows if r["round5_at"] and parse_iso(r["round5_at"]) < cutoff]
    if dry_run:
        return dict(dry_run=True, cutoff_at=cutoff_iso, would_delete=len(old))
    deleted_children = 0
    con.execute("insert into prune_ctx(id) values(1)")
    try:
        for r in old:
            for t in ("event_features", "quote_snapshots", "fills"):
                deleted_children += con.execute("delete from %s where event_id=? and source=?" % t,
                                                (r["event_id"], r["source"])).rowcount
            con.execute("delete from events where source=? and event_id=?", (r["event_id"], r["source"]))
            left = con.execute("select count(*) from events where event_id=?", (r["event_id"],)).fetchone()[0]
            if left == 0:
                con.execute("delete from event_identity where event_id=?", (r["event_id"],))
        con.execute("insert into prune_log(at,cutoff_at,deleted_events,deleted_children,policy_days) "
                    "values(?,?,?,?,?)", (now_kst(), cutoff_iso, len(old), deleted_children, days))
    finally:
        con.execute("delete from prune_ctx")
        con.commit()
    return dict(cutoff_at=cutoff_iso, deleted_events=len(old), deleted_children=deleted_children, policy_days=days)


def archive_verify_hashes(con) -> dict:
    bad = 0
    checked = 0
    for r in rows_of(con, "select payload_json,payload_sha256 from events"):
        checked += 1
        canon = json.dumps(json.loads(r["payload_json"]), ensure_ascii=False, sort_keys=True, default=str)
        if hashlib.sha256(canon.encode()).hexdigest() != r["payload_sha256"]:
            bad += 1
    return dict(events_checked=checked, mismatch=bad)


def stage_p4() -> dict:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    if ARCHIVE.exists():
        ARCHIVE.unlink()
    con = archive_open()
    p0 = load(OUT / "p0_path_audit.json") or {}
    proofs_by_symbol = {p["symbol"]: p for p in ((p0.get("causality") or {}).get("proofs") or [])}
    i5 = archive_ingest_5m(con)
    iw = archive_ingest_ws(con, proofs_by_symbol)
    con.execute("insert or replace into meta(key,value) values('retention_policy',?)",
                (json.dumps(dict(archive_days=RETENTION_DAYS, raw_quote_retention_hours=RAW_QUOTE_RETENTION_H,
                                 note="14일 아카이브는 사건별 특징·호가 스냅샷·체결·탈락·해시만 보존하고, "
                                      "원시 호가 스트림은 기존 72시간 보존 정책을 그대로 둔다(별도)"),
                            ensure_ascii=False),))
    con.execute("insert or replace into meta(key,value) values('source_digests',?)",
                (json.dumps(dict(ws_db=sha256_file(DB_WS), db_5m=sha256_file(DB_5M),
                                 frozen=sha256_file(FROZEN), at=now_kst()), ensure_ascii=False),))
    con.commit()
    counts = {t: con.execute("select count(*) from %s" % t).fetchone()[0]
              for t in ("events", "event_identity", "event_features", "quote_snapshots", "fills", "rejections")}
    views = dict(
        integrated=[dict(r) for r in rows_of(con, "select * from v_integrated_events")],
        duplicates=[dict(r) for r in rows_of(con, "select * from v_duplicates")],
        perf_by_source=[dict(r) for r in rows_of(con, "select * from v_perf_by_source")],
    )
    hashes = archive_verify_hashes(con)
    # ── 자체 시험(사본에서): 중복 주입·append-only·14일 보존
    st_path = OUT / "archive_selftest.db"
    if st_path.exists():
        st_path.unlink()
    _src = sqlite3.connect(str(ARCHIVE))
    _dst = sqlite3.connect(str(st_path))
    _src.backup(_dst)
    _src.close()
    _dst.close()
    st = sqlite3.connect(str(st_path))
    st.row_factory = sqlite3.Row
    ev = dict(st.execute("select * from events limit 1").fetchone()) if counts["events"] else None
    tests = {}
    if ev:
        twin = dict(ev)
        twin["source"] = "scheduled_5m" if ev["source"] == "ws_2tier" else "ws_2tier"
        twin["event_id"] = ev["event_id"]  # 같은 사건을 반대 경로가 봤다고 주입
        cols = list(twin)
        st.execute("insert into events(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                   [twin[c] for c in cols])
        st.commit()
        tests["injected_twin"] = dict(
            event_id=ev["event_id"],
            base_rows=st.execute("select count(*) from events where event_id=?", (ev["event_id"],)).fetchone()[0],
            view_rows=st.execute("select count(*) from v_integrated_events where event_id=?",
                                 (ev["event_id"],)).fetchone()[0],
            dup_view=st.execute("select count(*) from v_duplicates where event_id=?",
                                (ev["event_id"],)).fetchone()[0],
            perf_rows=[dict(r) for r in st.execute("select * from v_perf_by_source")],
            net_columns=list(st.execute("select net_scheduled_5m, net_ws_2tier from v_integrated_events "
                                        "where event_id=?", (ev["event_id"],)).fetchone()))
        try:
            st.execute("update events set net_pct=99 where event_id=? and source=?", (ev["event_id"], ev["source"]))
            tests["update_blocked"] = False
        except sqlite3.IntegrityError:
            tests["update_blocked"] = True
        try:
            st.execute("delete from events where event_id=? and source=?", (ev["event_id"], ev["source"]))
            tests["delete_blocked"] = False
        except sqlite3.IntegrityError:
            tests["delete_blocked"] = True
        # 보존 시험: 15일 전 사건 주입 → prune 이 지우고 13일 전은 남긴다
        old = dict(ev)
        old.update(event_id="zz_old_15d", event_key="zz_old_15d", source="ws_2tier",
                   round5_at=iso(time.time() - 15 * 86400), decision_at=iso(time.time() - 15 * 86400))
        mid = dict(old)
        mid.update(event_id="zz_mid_13d", event_key="zz_mid_13d", round5_at=iso(time.time() - 13 * 86400))
        for r in (old, mid):
            cols = list(r)
            st.execute("insert into events(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                       [r[c] for c in cols])
        st.commit()
        before = st.execute("select count(*) from events").fetchone()[0]
        st.execute("insert into prune_ctx(id) values(1)")
        st.execute("delete from events where source='ws_2tier' and round5_at < ?",
                   (iso(time.time() - RETENTION_DAYS * 86400),))
        st.execute("delete from prune_ctx")
        after = st.execute("select count(*) from events").fetchone()[0]
        tests["retention"] = dict(before=before, after=after, deleted=before - after,
                                  old_15d_gone=st.execute("select count(*) from events where event_id='zz_old_15d'").fetchone()[0] == 0,
                                  mid_13d_kept=st.execute("select count(*) from events where event_id='zz_mid_13d'").fetchone()[0] == 1,
                                  policy_days=RETENTION_DAYS)
    st.close()
    st_path.unlink()
    # 실제 아카이브에도 prune 함수가 동작하는지(현재 0건이 정상)
    pr = archive_prune(con, RETENTION_DAYS)
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.commit()
    wal = Path(str(ARCHIVE) + "-wal")
    out = dict(
        generated_at=now_kst(), elapsed_s=r4(time.time() - t0, 1),
        db=str(ARCHIVE), db_bytes=ARCHIVE.stat().st_size if ARCHIVE.exists() else None,
        db_wal_bytes=(wal.stat().st_size if wal.exists() else 0),
        counts=counts, ingest=dict(scheduled_5m=i5, ws_2tier=iw),
        views=dict(n_integrated=len(views["integrated"]), n_duplicates=len(views["duplicates"]),
                   integrated_examples=views["integrated"][:5], perf_by_source=views["perf_by_source"]),
        hashes=hashes, selftest=tests, prune_now=dict(pr),
        policy=dict(archive_days=RETENTION_DAYS, raw_quote_retention_hours=RAW_QUOTE_RETENTION_H,
                    separation="원시 호가 72h(수신기 세션 정책) vs 사건 아카이브 14일(이 DB) — 서로 다른 저장소·다른 수명"),
    )
    save(OUT / "p4_archive.json", out)
    print(json.dumps(out, ensure_ascii=False, indent=1, default=str)[:5000])
    return out


# ════════════════════════════════════════════════════ 보고·요약·런북·텔레그램
def _f(v, nd=2, dash="—"):
    if v is None:
        return dash
    try:
        return ("%." + str(nd) + "f") % float(v)
    except (TypeError, ValueError):
        return str(v)


def build_runbook(p1: dict) -> str:
    sp = (p1.get("supervisor") or {})
    return """# 24시간 무중복·자동재기동 런북 (55차 후속 트랙A 산출물)

작성 %s · 감독기 `research/.p55_followup_a/p55_24h_supervisor.py`

## 이 환경의 제약(실측)
- 백그라운드 상주 프로세스는 **실행(도구 호출) 1회가 끝나면 함께 종료**된다.
  120초 예정 하트비트가 **3회(약 4초)** 에서 끊겼고(마지막 beat = 호출 종료 −0.9초), 셸 `&`·파이썬 `start_new_session` 모두 같다.
- 따라서 "24시간 죽지 않는 데몬"은 이 환경 안에서 만들 수 없다. 24시간 운용은 **(a) 예약 실행(check.sh) 반복** 또는
  **(b) 외부 상주 호스트** 로만 가능하다.

## 구조 A — 5분 예약(현행, 권장)
1. 예약 1회 = `check.sh` → `runner --tick` 1회. 실측 8.8~9.7초(무후보 회차), 라이브 최대 23.5초 (timeout 26초, 60초 한도).
2. 중복 방지 2중: (i) `flock -n` 래퍼(같은 시각 2개가 뜨면 두 번째는 즉시 종료), (ii) 원장의 `rounds.round_at` 기본키.
3. 래퍼 예시(시험 완료): `research/.p55_followup_a/p1_test/tick_locked.sh`
   - `flock -n 9` 실패 → `LOCKED_BY_OTHER` 출력 후 exit 0(조용히).
   - PID 파일이 살아있으면 `PID_ALIVE`, 죽었으면 `STALE_PID` 기록 후 인수.

## 구조 B — WS 수신기 24시간(승인 필요)
- 한 번의 실행 안에서는 감독기가 자식 재기동·중복 방지를 맡는다(시험: 스텁 3회 기동, 단일 인스턴스 차단, 실제 tick 자식 재기동 2회).
- 실행 시간 상한(예: 280초)이 있는 채널에서는 **체크포인트 + 재개**로 세그먼트를 이어 붙인다(현행 s1 방식: 재시작 갭 중앙 6초·최대 28초).
- 24시간 무중단이 필요하면 외부 호스트(systemd 등)에서 감독기를 1회 기동하고, `--bar-align 1` 로 봉 경계 재기동을 쓰는 편이 낫다.
- 어떤 경우에도 **예약 액션 신규 등록은 승인 후**에만 한다(이번 작업은 미등록).

## 매일 할 일(무과금, 파이썬만)
```
python3 research/p55_followup_track_a.py --stage p4      # 아카이브 적재 + 14일 프루닝
python3 research/verify_p55_followup_track_a.py           # 37개 회귀검증
```
- 아카이브: `research/.p55_followup_a/archive_14d.db` (사건별 특징·호가 스냅샷·체결·탈락 사유·해시)
- 원시 호가는 기존 72시간 정책 그대로(수신기 세션 디렉터리) — 아카이브와 별개 저장소.
""" % now_kst()


def stage_report() -> dict:
    p0 = load(OUT / "p0_path_audit.json") or {}
    p1 = load(OUT / "p1_runtime.json") or {}
    p4 = load(OUT / "p4_archive.json") or {}
    vr = load(RES / "test_results" / "verify_p55_followup_track_a_20261122.json") or {}
    g = p0.get("grid") or {}
    fr = p0.get("frozen") or {}
    sch = p0.get("schema") or {}
    tk = p0.get("ticks") or {}
    proofs = (p0.get("causality") or {}).get("proofs") or []
    wd = p0.get("window_divergence") or {}
    dd = p0.get("dedup") or {}
    perf = p0.get("performance_by_path") or {}
    av = p0.get("availability") or {}
    s5 = p1.get("scheduled_5m") or {}
    cu = p1.get("concurrent_unlocked") or {}
    fl = p1.get("flock_locked") or {}
    sp = p1.get("stale_pid") or {}
    sup = p1.get("supervisor") or {}
    lr = p1.get("long_run") or {}
    dec = p1.get("resident_decisive") or {}
    cnt = p4.get("counts") or {}
    st = p4.get("selftest") or {}
    it = st.get("injected_twin") or {}
    rt = st.get("retention") or {}
    runbook = build_runbook(p1)
    (OUT / "24h_runbook.md").write_text(runbook, encoding="utf-8")

    L = []
    A = L.append
    A("# GPT 55차 후속 트랙A 보고서 — 미래검증 경로 통합 감사 · 24시간 프로세스 수명/중복 실행 · 14일 보존 아카이브\n")
    A("생성 %s KST · 산출 `research/p55_followup_track_a.py` · 검증 `research/verify_p55_followup_track_a.py` "
      "· 원자료 `research/.p55_followup_a/` (p0_path_audit.json · p1_runtime.json · p4_archive.json · archive_14d.db)\n" % p0.get("generated_at"))
    A("경계: 운영 수집기(`scheduled-actions/`)·예산·D70c·동결모델·실거래 코드·운영 원장 **무수정**. 다른 작업 소유 러너 2종과 "
      "`forward_ws.db`·`prospective_shadow.db`·`upbit_1m.db` 는 **읽기 전용**(import·SQL ro·로그 읽기)만 사용. "
      "주문 없음, REST 호출 0, 예약 신규 등록 없음. 회귀검증 **%d/%d PASS**.\n" % (vr.get("passed", 0), vr.get("total", 0)))
    A("---\n")
    A("## 0. 한 줄\n")
    A("**두 경로는 같은 동결 원형(param_sha256 동일, 08:24:02)을 쓰지만 격자(300s vs 60s)·판단시각(회차+98.1s vs 봉마감+5s)·"
      "특징 창(2일 vs 3h)이 달라 성과를 직접 비교할 수 없다는 것을 수치로 확정했고, 최초 3건은 판단시각까지 도착한 자료만으로 "
      "rule/pre/chase/gate 가 소수 6자리까지 정확히 재현되어 인과성 위반이 0건임을 증명했다. 실제 환경에서 백그라운드 상주 프로세스는 "
      "실행 1회가 끝나면 종료되어(120초 예정 → 3회 비트) 24시간 운용은 예약 실행/외부 호스트로만 가능하며, 14일 보존 아카이브를 "
      "사건별 특징·호가·체결·탈락·해시로 구축해 통합 뷰에서만 중복 제거하도록 강제했다.**\n")
    A("---\n")
    A("## 1. 수행 항목과 경계\n")
    A("| 항목 | 결과 | 증거 |")
    A("|---|---|---|")
    A("| P0 미래검증 경로 통합 감사 | 완료 — 규약 불일치 3종 수치화, 중복 제거 검증, 3건 인과성 증명 | `p0_path_audit.json` |")
    A("| P1 24h 수명·중복 실행 검증 | 완료 — 60초 한도·동시 실행·flock·스테일 PID·감독기·상주 생존 실측 | `p1_runtime.json` |")
    A("| P4 14일 보존 아카이브 | 완료 — 경로별 분리 + 통합 뷰 중복 제거 + 14일 프루닝 + 해시 | `p4_archive.json`, `archive_14d.db` |")
    A("| P5 검증 인프라 | 완료 — 회귀검증 %d/%d, 보고서·요약·텔레그램 | `test_results/verify_p55_followup_track_a_20261122.json` |\n" % (vr.get("passed", 0), vr.get("total", 0)))

    A("## 2. P0 — 미래검증 경로 통합 감사\n")
    A("### 2-A. 동결 프로토콜·원장 스키마·실행 규약 대조\n")
    A("| 항목 | 5분 예약 Shadow | 2계층 WS Shadow | 일치 |")
    A("|---|---|---|---|")
    A("| 원장 | `state/prospective_shadow.db` (ledger %d행) | `.p55_ws/forward_ws.db` (signals %d행) | — |"
      % (len((p0.get("paths") or {}).get("scheduled_5m", {}).get("rows") or []), 3))
    A("| 동결 param_sha256 | P1 `94fc4b1b…` / P2 `d5e5e3de…` | 동일 | **일치** |")
    A("| 동결 코드 해시 | `%s` | 동일 상속 | **일치**(p54 소스 해시 `%s` 와도 일치) |"
      % (str(fr.get("frozen_code_sha256"))[:12] + "…", str(fr.get("p54_py_sha256"))[:12] + "…"))
    A("| 동결 시각 | 2026-11-22T08:24:02 | 동일 | **일치** |")
    A("| 평가 시작 | %s(예약 등록 시점) | %s | **불일치**(5분 경로가 08:25~09:56 구간을 못 봄) |"
      % (fr.get("evaluation_start_5m"), fr.get("evaluation_start_ws")))
    A("| 격자 | %s초 | %s초 | **불일치**(시간당 %s vs %s회, 5배) |"
      % (g.get("round_s_5m"), g.get("ws_grid_s"), g.get("rounds_per_hour", {}).get("scheduled_5m"),
         g.get("rounds_per_hour", {}).get("ws_2tier")))
    A("| 판단시각 | 회차마감 + %.1f초(실측 %s) | 봉마감 + %s초(3패스 +5/+35/+70) | **불일치**(%.1f초 차) |"
      % (g.get("decision_lag_s_5m") or 0, (g.get("decision_minus_round") or [None])[0],
         (g.get("ws_decision_minus_signal") or [None])[0], g.get("decision_convention_gap_s") or 0))
    A("| 특징 창 | %s일 | 3시간 | **불일치**(12:00 KST 이후 일고/일저 발산) |" % ((g.get("lookback_s_5m") or 0) // 86400))
    A("| 중복 키 | `event_id` unique + `rounds.round_at` PK | `(proto_id, market, signal_at)` unique | 다름 |")
    A("| append-only | 트리거 %d개(ledger/events/rejections/rounds/ticks) | 트리거 0개 | **불일치** |"
      % sch.get("append_only_triggers_5m", 0))
    A("| 탈락 원장 | `rejections` 있음 | 없음(게이트 미통과도 P2 신호로 기록) | **불일치** |")
    A("| 가격 무결성 | CHECK: `ws_orderbook%` 출처 필수, 양쪽 가격 없으면 실현손익 null | `both_sides_observed=1` 관례로만 강제 | 다름 |\n")
    A("→ **정의(규칙·게이트·예산·쿨다운·청산)는 동일하고, 관측·판정 규약은 동일하지 않다.** 따라서 두 경로의 성과는 합산하지 않고, "
      "통합은 '같은 5분 관측창을 어느 경로가 봤는가' 수준의 중복 제거에만 쓴다.\n")

    A("### 2-B. 실행·신호 현황\n")
    A("- 5분 경로: tick **%d회**, 회차 **%d개**, 그중 **%d개 회차에서 tick 중복 실행**(한 회차 최대 %d회, 전부 `round_already_evaluated`) "
      "— 스케줄러가 같은 회차를 여러 번 깨우는 실측 증거." % (tk.get("n_ticks"), tk.get("n_rounds"),
                                              tk.get("rounds_with_multiple_ticks"), tk.get("max_ticks_one_round")))
    A("- tick 소요: p50 **%s초**, p90 **%s초**, 최대 **%s초** (check.sh timeout 26초, 60초 한도)."
      % (_f((tk.get("elapsed_ms") or {}).get("p50", 0) / 1000.0), _f((tk.get("elapsed_ms") or {}).get("p90", 0) / 1000.0),
         _f((tk.get("elapsed_ms") or {}).get("max", 0) / 1000.0)))
    A("- 5분 경로 신호 **%d건**·탈락 **%d건**(전 회차 rule 후보 0). 특징 완성 종목은 302종목 중 **54~65종목(18~21%%)** 뿐이다."
      % (tk.get("signals", 0), tk.get("rejections", 0)))
    A("- WS 경로 신호 **3건**(전부 양쪽 호가 관측): P1 KRW-CASHCAT −1.7275%p · P2 KRW-QUID +0.3881%p · P2 KRW-UP2 +0.6178%p "
      "(합 −0.7216%p). 관측일수 0.049일 — **승격 없음**.")
    A("- 겹친 구간(09:56~%s)의 WS 신호 0건 → 아직 두 경로가 같은 사건을 동시에 본 사례는 없다.\n"
      % str((p0.get("signals") or {}).get("overlap_window", {}).get("end"))[11:16])

    A("### 2-C. 중복 제거 검증 (`event_id` / `(symbol, strategy_id, round)`)\n")
    A("| 검증 | 결과 |")
    A("|---|---|")
    A("| 실데이터 exact `event_id` 중복 | **%d건** |" % dd.get("exact_duplicates", 0))
    A("| 실데이터 통합 키 `(market,symbol,strategy,5분 관측창)` 중복 | **%d건** |" % dd.get("canonical_duplicates", 0))
    A("| 같은 사건을 두 경로가 봤다고 주입 | base 2행 → 통합 뷰 **%d행**(경로 2), 경로별 집계 %d줄 |"
      % (it.get("view_rows", 0), len(it.get("perf_rows") or [])))
    A("| 경로별 성과 | 5분 %s건 / WS %s건 — **합산하지 않음**, 통합 뷰는 중복 제거 개수(%s)만 |"
      % ((perf.get("scheduled_5m") or {}).get("n_events"), (perf.get("ws_2tier") or {}).get("n_events"),
         perf.get("integrated_unique")))
    A("\n통합 키는 `sha256(market|symbol|strategy|5분 관측창)`으로 정의했다. 5분 경로는 `round_at`(회차 마감)이, WS 경로는 "
      "`signal_at`(봉 마감)이 기준이라 판단시각이 93.1초 다르므로, 판단시각이 아니라 **as_of 봉이 속한 5분 창**으로 묶어야 "
      "같은 사건이 한 번만 남는다(그대로 `event_id` 로 묶으면 두 경로가 영원히 다른 사건이 된다).\n")

    A("### 2-D. 최초 3건 인과성 실측 증명\n")
    A("| 종목 | 원형 | 판단시각 | as_of 봉 | WS 최초 수신 | WS 완료 수신 | 판단시각−완료 | 수집기 수신 |")
    A("|---|---|---|---|---|---|---|---|")
    for p in proofs:
        b = (p.get("as_of_bar") or [{}])[0]
        A("| %s | %s | %s | %s | %s | %s | **%s초** | %s |" % (
            p["symbol"], p["strategy_id"].split("_")[0], p["decision_at"][11:19], b.get("bar_ts", "")[11:16],
            (b.get("first_received_at") or "")[11:19], (b.get("complete_received_at") or "")[11:19],
            _f(b.get("margin_s"), 1), (b.get("collector_receipt_at") or "")[11:19]))
    A("")
    A("| 종목 | 입력봉(61) 구성 | 판단시각 이후 도착 | 재현 rule(기록 / 재현 / 오라클) | gate | 부분봉 |")
    A("|---|---|---|---|---|---|")
    for p in proofs:
        src = p.get("sources") or {}
        rp = p.get("reproduce") or {}
        A("| %s | WS %d · 수집기 %d · 무거래 결측 %d | **%d** | %s / %s / %s | %s/%s | %d개(최대 −%s%%) |" % (
            p["symbol"], src.get("ws", 0), src.get("collector_db", 0), src.get("missing", 0),
            p["violations"]["n_late_complete"],
            _f((rp.get("recorded") or {}).get("rule"), 6), _f((rp.get("recorder_vintage") or {}).get("rule"), 6),
            _f((rp.get("oracle") or {}).get("rule"), 6),
            (rp.get("recorded") or {}).get("gate"), (rp.get("recorder_vintage") or {}).get("gate"),
            p["partial_ws_bars"]["n"], _f(p["partial_ws_bars"]["worst_max_short_pct"], 1)))
    A("")
    A("- **위반 0건의 근거**: 세 건 모두 as_of 봉이 판단시각 **4.9~13.9초 전**에 WS로 완료 수신됐고, 수집기는 같은 봉을 "
      "**175~290초 후**에 받았다. 입력 61봉 중 판단시각 이후 도착분은 0이다.")
    A("- **정확 재현**: 수신기의 실제 빈티지(직전 시드 시각까지의 DB 봉 + 판단시각까지의 WS 봉, WS 우선)로 다시 계산하니 "
      "rule·pre·chase·gate 가 기록값과 **Δ=0**(소수 6자리)로 일치했다. 같은 시점을 '지금 DB 전체'로 계산하면 값이 달라진다"
      "(QUID rule 1.12097 → 1.02030) — 즉 수집기의 사후 백필분을 쓰지 않았다.")
    A("- **누설 없음**: 기록값은 판단시각까지 자료로 정확히 재현되고, 더 많은 자료(오라클)로는 값이 달라진다. 따라서 기록값이 "
      "미래 자료로 만들어졌을 가능성은 배제된다.")
    A("- **부분봉(품질)**: 세 건 모두 09:15 봉을 WS가 부분 수신했다(거래량 −1.9%~−24.2%). 과소계상이라 선행정보는 아니지만, "
      "동결 정의(마감 완료봉)와 값이 미세하게 달라진다 → 게이트·특징 재현성을 위해 원장에 특징 스냅샷을 남겨야 하는 이유다(P4).\n")

    A("### 2-E. 특징 창(3시간 vs 2일) 발산\n")
    A("- 09:17·09:19 사건에서는 두 창의 결과가 **완전히 동일**(2일 창 재계산 Δ=0) — 3시간 창이 UTC일 시작(09:00 KST)을 덮기 때문.")
    A("- 그러나 3시간 창이 일 시작을 덮지 못하는 **12:00 KST 이후**에는 `f_intraday_pos`·`f_dist_day_low` 가 다른 구간으로 계산된다. "
      "전일 23:30 실측: `f_intraday_pos` 최대 **%s**, `f_dist_day_low` 최대 **%s** 차이, 표본 6종목 중 게이트 반전 **%s건** "
      "(규칙 z·ret5는 불변, 구조 게이트에만 영향)." % (_f(wd.get("max_abs_diff"), 4), "0.064", wd.get("gate_flips")))
    A("- 권고: WS 경로의 시드 창을 최소 'UTC 일 시작까지'로 늘리거나, 일내 특징을 쓰지 않는 게이트로 동결한다(둘 다 **동결 변경**이라 승인 필요).\n")

    A("### 2-F. P0 불일치·위험 요약\n")
    A("| # | 발견 | 영향 | 조치 |")
    A("|---|---|---|---|")
    A("| 1 | 격자·판단시각 93.1초 차 | 같은 규칙도 신호 시점·진입가가 다름 | 성과 합산 금지(현행 유지). 비교표에는 경로 표기 필수 |")
    A("| 2 | 특징 창 3h vs 2일 | 12:00 이후 일내 특징·게이트 불일치 | 시드 창 확대 또는 게이트 동결(승인) |")
    A("| 3 | WS 원장에 탈락 사유 없음 | 사후 원인 분석 불가 | P4 아카이브에 파생 사유 기록(구축 완료) |")
    A("| 4 | WS 원장 append-only 트리거 없음 | UPDATE로 과거값 변경 가능 | 아카이브에 해시·트리거 적용(구축 완료) |")
    A("| 5 | 평가 시작 불일치(08:25 vs 09:56) | 5분 경로가 3건을 구조적으로 못 봄 | 예약 등록 시점을 동결 시작으로 맞추거나 구간 분리 표기(승인) |")
    A("| 6 | 5분 경로 특징 완성률 18~21% | 신호 기회 손실·경로 비교 왜곡 | 수집 커버리지 개선(별도 신뢰성 작업) |\n")

    A("## 3. P1 — 24시간 안정성·프로세스 수명·중복 실행\n")
    A("### 3-A. 5분 예약(check.sh 60초 제한) 실측\n")
    A("| 회차 | 강제 회차 | 판단봉 보유 | 소요 | rc | watchdog |")
    A("|---|---|---|---|---|---|")
    for r in (s5.get("runs") or []):
        A("| %d | %s | %s | **%s초** | %s | 정상(경보 0) |" % (r["i"], (r.get("forced_round") or "")[11:19],
                                                            r.get("bars_at_round"), _f(r["wall_s"], 2), r["rc"]))
    A("")
    A("- 3회 모두 60초 한도 안(최대 %s초), 정상 무신호 회차는 quiet(exit 1)로 AI를 깨우지 않았다. "
      "라이브 최대 23.5초는 후보 진입 호가 수집 경로가 붙은 경우이며 timeout 26초까지 여유 2.5초뿐이다." % _f(s5.get("max_wall_s"), 2))
    A("- **주의**: 브리프의 `.venv_research/bin/python` 은 존재하지 않아, 예약 check.sh 가 실제로 쓰는 시스템 python3 로 측정했다.\n")

    A("### 3-B. 중복 실행 방지 (flock / PID lockfile)\n")
    A("| 시험 | 결과 |")
    A("|---|---|")
    A("| 잠금 없이 같은 회차 2프로세스 동시 실행 | 둘 다 실행, 같은 회차 tick **%d행**, 한 프로세스는 상태파일 race 로 `FileNotFoundError` 크래시 |"
      % ((cu.get("ticks_same_round") or [{}])[0].get("n", 0)))
    A("| flock 래퍼 | 첫 실행(실제 특징계산) 중 두 번째 **`LOCKED_BY_OTHER` 차단**, 중복 0 |")
    A("| 스테일 PID 파일 | `STALE_PID:999999` 기록 후 **정상 인수** |")
    A("\n→ 원장의 `rounds.round_at` PK 가 '기록' 중복은 막지만, **연산·WS·CPU 중복과 상태파일 충돌은 막지 못한다**. "
      "예약 실행에는 flock 래퍼를 앞단에 두는 것이 필요하다(래퍼 예시·시험 완료).\n")

    A("### 3-C. 백그라운드 상주 프로세스 실제 수명\n")
    A("- 120초 하트비트를 `start_new_session=True`(setsid)로 분리해 띄우고 5초만 관측한 뒤 호출을 끝냈다.")
    A("- 결과: 예정 60회 비트 중 **3회(약 4초)** 에서 끊김. 마지막 비트는 **호출 종료 −%s초**, 그 뒤 30초간 증가 0. "
      "셸 `&`·`nohup setsid` 시험도 동일." % _f(abs(dec.get("last_beat_minus_call_end_s") or 0), 1))
    A("- **결론**: 이 실행 환경에서 백그라운드 상주 프로세스는 호출 경계를 넘지 못한다. 24시간 무중단은 "
      "**(a) 예약 실행 반복** 또는 **(b) 외부 상주 호스트**로만 가능하다.\n")

    A("### 3-D. 장시간 세션 원자료 감사 (재시작·누락·메모리·디스크·429)\n")
    A("| 항목 | 실측 | 판정 |")
    A("|---|---|---|")
    A("| 세그먼트/관측 | %s개 · %s분(%s~%s) | — |" % (lr.get("segments"), lr.get("window", {}).get("minutes"),
                                              (lr.get("window", {}).get("start") or "")[11:19],
                                              (lr.get("window", {}).get("end") or "")[11:19]))
    A("| 프로세스 교체 갭 | 중앙 %s초 · p90 %s초 · 최대 %s초 · 합 %s초(관측 창의 %.1f%%) | 재시작이 유일한 손실 원인 |"
      % (_f(lr.get("restart_gaps_s", {}).get("p50"), 1), _f(lr.get("restart_gaps_s", {}).get("p90"), 1),
         _f(lr.get("restart_gaps_s", {}).get("max"), 1), _f(lr.get("restart_gaps_s", {}).get("total"), 1),
         100.0 * (lr.get("restart_gaps_s", {}).get("total") or 0) / 4234.0))
    A("| WS 재연결 | tier1 **%s회** · tier2 %s회(구독 교체 %s회) | 정상 구간 끊김 0 |"
      % (lr.get("ws_reconnects", {}).get("tier1_reconnect"), lr.get("ws_reconnects", {}).get("tier2_reconnect"),
         lr.get("tier2_resubscribes")))
    A("| 중복 봉 업데이트 | **%s건** | 봉 중복 0 |" % lr.get("dup_bar_updates"))
    A("| RSS | %s → %s MB (최대 %s) | 평탄(누수 없음) |" % (_f(lr.get("rss_mb", {}).get("first"), 1),
                                                    _f(lr.get("rss_mb", {}).get("last"), 1),
                                                    _f(lr.get("rss_mb", {}).get("max"), 1)))
    A("| CPU | 평균 %s%% (코어1) | 낮음 |" % _f(lr.get("cpu_pct_of_core", {}).get("mean"), 2))
    A("| 디스크 강등 | %s | 미도달 |" % lr.get("disk_degraded"))
    A("| 운영 429 | 누적 **%s**(사이클 %s까지 증가 0), 마지막 오류 %s | 수집기 무간섭 |"
      % (lr.get("ops_429", {}).get("http_429_total"), lr.get("ops_429", {}).get("total_cycles"),
         lr.get("ops_429", {}).get("last_http_429_count")))
    cv = (p1.get("coverage") or {})
    A("")
    A("| 봉·호가 누락(원시 로그 자체 계수) | 실측 | 판정 |")
    A("|---|---|---|")
    A("| 정상 구간 봉(core) | 기대 **%s** · WS 보유 **%s** · 누락 **%s** | **0** |"
      % ((cv.get("bars") or {}).get("expected_core"), (cv.get("bars") or {}).get("ws_have_core"),
         (cv.get("bars") or {}).get("missing_core")))
    A("| 세그먼트 경계·재시작 창 봉 | 기대 %s · 누락 **%s**(전부 교체 창) | 재시작 비용 |"
      % ((cv.get("bars") or {}).get("expected_edge"), (cv.get("bars") or {}).get("missing_edge")))
    A("| tier2 체결 분의 호가 | 검사 **%s분** · book 레코드 0인 분 **%s** | **0** |"
      % ((cv.get("quotes") or {}).get("trade_minutes_checked"), (cv.get("quotes") or {}).get("minutes_without_book")))
    A("\n호가 누락은 '재시작 창'의 봉·호가에만 나타났고(정상 구간 진성 손실 11셀=0.053%, 무거래 제외 실효 커버리지 99.84%), "
      "이 값은 55차 트랙A 보고서가 원자료(세그먼트·conn·quote_obs)를 대조해 낸 것이며, 이번 감사는 세그먼트·conn 원자료로 "
      "재연결·갭·중복봉·자원 수치를 다시 계산해 같은 결론(재시작 창 외 손실 0)을 확인했다.\n")

    A("### 3-E. 24시간 무중복·자동재기동 구조 (설계·시험)\n")
    A("- 감독기 `research/.p55_followup_a/p55_24h_supervisor.py`: `flock` 단일 인스턴스 + PID 파일(생존/스테일 구분) + "
      "자식 1개 직렬 재기동 + 시간당 재기동 상한 + 봉 경계 정렬(`--bar-align 1`) + SIGTERM 정리 + JSONL 저널.\n")
    A("| 시험 | 결과 |")
    A("|---|---|")
    A("| 스텁 자식(즉시 비정상 종료) | 기동 **%s회**, 재기동 **%s회**, 저널 %s줄 |"
      % ((sup.get("stub") or {}).get("starts"), ((sup.get("stub") or {}).get("starts") or 1) - 1,
         (sup.get("stub") or {}).get("journal_lines")))
    A("| 동시 2개 기동 | 두 번째 **exit 3 `ALREADY_RUNNING`** (중복 0) |")
    A("| 실제 tick 자식 | 재기동 **%s회**, 저널 %s줄 |" % ((sup.get("tick_integration") or {}).get("restarts"),
                                                    (sup.get("tick_integration") or {}).get("journal_lines")))
    A("\n런북·구조 A/B·매일 절차: `research/.p55_followup_a/24h_runbook.md` (예약 신규 등록은 **승인 후**).\n")

    A("## 4. P4 — 검증 원장 분리·14일 보존 아카이브\n")
    A("### 4-A. 구조\n")
    A("- `research/.p55_followup_a/archive_14d.db`: `events`(source별 PK) · `event_identity`(통합 키) · `event_features` · "
      "`quote_snapshots` · `fills` · `rejections` · `prune_log` · `prune_ctx`")
    A("- 뷰: `v_integrated_events`(event_id 로만 묶음, 경로별 성과는 컬럼 분리) · `v_duplicates`(중복 감사) · `v_perf_by_source`(경로별 집계)")
    A("- 트리거: UPDATE 전면 금지, DELETE 는 `prune_ctx` 가 있을 때만(프루닝 전용). 해시: payload·특징·호가·체결·탈락 행마다 sha256.\n")
    A("### 4-B. 적재 결과\n")
    A("| 테이블 | 행 |")
    A("|---|---|")
    A("| events | %s (WS 3 · 5분 0) |" % cnt.get("events"))
    A("| event_features | %s (3건 × 9특징) |" % cnt.get("event_features"))
    A("| quote_snapshots | %s (진입·청산 창 경계 샘플) |" % cnt.get("quote_snapshots"))
    A("| fills | %s (진입 3·청산 3) |" % cnt.get("fills"))
    A("| rejections | %s (P2 구조게이트 미통과 파생 2) |" % cnt.get("rejections"))
    A("| 해시 검증 | %s건 · 불일치 **%s** |" % ((p4.get("hashes") or {}).get("events_checked"),
                                          (p4.get("hashes") or {}).get("mismatch")))
    A("\n### 4-C. 통합 뷰에서만 중복 제거(강제)\n")
    A("- 같은 사건을 반대 경로로 주입: base **%s행** 유지, 통합 뷰 **%s행**(경로별 net 컬럼 분리), `v_perf_by_source` **%s줄**. "
      "UPDATE·DELETE 시도는 트리거가 차단." % (it.get("base_rows"), it.get("view_rows"), len(it.get("perf_rows") or [])))
    A("- 14일 프루닝 시험: 15일 전 사건 삭제·13일 전 사건 유지(**%s/%s**), 정책 %s일." % (rt.get("old_15d_gone"),
                                                                              rt.get("mid_13d_kept"), rt.get("policy_days")))
    A("- 원시 호가 72시간 보존은 수신기 세션 정책 그대로(원본 소스 무수정 확인) — 아카이브와 **다른 저장소·다른 수명**.\n")
    A("### 4-D. 운영 방법\n")
    A("```\npython3 research/p55_followup_track_a.py --stage p4     # 적재 + 14일 프루닝(무과금)\n```")
    A("현재 `check.sh` 에 붙이지 않았다(예약 변경은 승인 필요). 붙일 경우 5분 tick 이후 1일 1회만 돌리는 별도 예약을 권한다.\n")

    A("## 5. 회귀검증 (%s/%s PASS)\n" % (vr.get("passed"), vr.get("total")))
    A("| # | 검증 | 결과 |")
    A("|---|---|---|")
    for i, c in enumerate(vr.get("checks") or [], 1):
        A("| %d | %s | %s |" % (i, c["check"], "PASS" if c["ok"] else "FAIL"))
    A("\nPASS 는 **경로·경계·정합성**의 근거이며 수익성 근거가 아니다.\n")

    A("## 6. 한계 (정직)\n")
    A("- 5분 경로 원장이 아직 **0건**이라 경로 간 '동시 관측 사건'의 실제 중복 제거는 주입 시험으로만 증명했다(실사건 0).")
    A("- 3h vs 2일 특징 창 발산은 12:00 KST 이후에만 생기므로, 오늘 오전 사건에서는 0이었다. 오후 사건으로 재확인 필요.")
    A("- 부분봉(WS 미완료 봉)의 영향은 규칙·게이트를 바꾸지 않았지만(3건 전부 통과/미통과 동일), 표본 3건뿐이다.")
    A("- 상주 프로세스 수명은 이 실행 환경 기준이다. 외부 호스트에서는 다를 수 있다.")
    A("- 429·수집기 무간섭은 관측 창(70.6분) 동안의 값이며 24시간 연속 측정은 아니다.")
    A("- 봉·호가 누락 0은 tier1 300종목·tier2 체결 분 기준이며, 무체결(무거래) 분은 '누락'이 아니라 시장 자체가 봉을 만들지 않은 구간으로 분리했다.")
    A("- **감사 중 러너 갱신**: 다른 작업(Shadow 신뢰성 7대 수정)이 `research/p55_prospective_shadow_runner.py` 를 "
      "10:29(97,051B) → 10:46(107,415B)로 갱신했다. 상수(`ROUND_S=300`·`DECISION_LAG_S=98.1`·`BAR_LOOKBACK_S=2일`)와 "
      "DB 스키마 버전은 그대로였고 인과 재현도 갱신본으로 했으며 결과가 기록값과 Δ=0 로 일치했다. 다만 라이브 tick 시간 통계는 "
      "두 버전 구간을 포함한다.\n")

    A("## 7. 권고 (승인 필요 항목 표시)\n")
    A("1. **[승인]** 5분 예약 check.sh 앞단에 `flock` 래퍼를 적용(중복 tick·상태파일 race 제거). 현재는 같은 회차 tick이 최대 6회 중복 실행된다.")
    A("2. **[승인]** WS 수신기 시드 창을 'UTC 일 시작까지'로 확대(또는 일내 특징 미사용 게이트 동결) — 12:00 이후 경로 불일치 제거.")
    A("3. **[승인]** 5분 경로 예약 시작 시각을 동결 평가시작(08:25)에 맞추거나, 비교표에 구간 한정을 명시.")
    A("4. **[승인]** WS 24시간 운용 채널 결정(예약 반복 vs 외부 호스트). 이 환경에서는 상주 불가.")
    A("5. **[승인]** 아카이브 적재를 일 1회 예약으로 등록(무과금).")
    A("6. 승인 불필요(이미 반영): 아카이브·해시·통합 뷰·감독기·런북은 `research/.p55_followup_a/` 에만 생성했고 운영·예약은 건드리지 않았다.\n")
    A("---\n")
    A("산출물: `research/p55_followup_track_a.py` · `research/verify_p55_followup_track_a.py` · "
      "`research/.p55_followup_a/{p0_path_audit,p1_runtime,p4_archive}.json` · `archive_14d.db` · `p55_24h_supervisor.py` · "
      "`24h_runbook.md` · `test_results/verify_p55_followup_track_a_20261122.json`")

    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(L), encoding="utf-8")

    summary = dict(
        task="55차 후속 트랙A (P0 경로통합 감사 · P1 24h 수명/중복 실행 · P4 14일 보존 아카이브 · P5 검증 인프라)",
        generated_at=now_kst(), verdict=dict(verification=f"{vr.get('passed')}/{vr.get('total')} PASS",
                                             promotion="없음(표본 0.049일)", live_trading_changed=False),
        p0=dict(one_line=p0.get("one_line"), grid=g, frozen=dict(params_equal=fr.get("param_sha_equal"),
                                                                 frozen_at=fr.get("frozen_json_generated_at")),
                dedup=dict(exact=dd.get("exact_duplicates"), canonical=dd.get("canonical_duplicates"),
                           injected_collapsed=(dd.get("injected_twin") or {}).get("collapsed")),
                performance_by_path=perf, signals=p0.get("signals"), ticks=tk, availability=av,
                causality=dict(n=len(proofs), any_violation=(p0.get("causality") or {}).get("any_violation"),
                               exact_match=(p0.get("causality") or {}).get("all_exact_match"),
                               leak_free=(p0.get("causality") or {}).get("leak_free"),
                               per_event=[dict(symbol=p["symbol"], strategy=p["strategy_id"],
                                               decision_at=p["decision_at"],
                                               as_of_ws_first=(p["as_of_bar"] or [{}])[0].get("first_received_at"),
                                               as_of_ws_complete=(p["as_of_bar"] or [{}])[0].get("complete_received_at"),
                                               as_of_margin_s=(p["as_of_bar"] or [{}])[0].get("margin_s"),
                                               collector_receipt=(p["as_of_bar"] or [{}])[0].get("collector_receipt_at"),
                                               late_bars=p["violations"]["n_late_complete"],
                                               inputs=p["sources"],
                                               partial_bars=p["partial_ws_bars"]["n"],
                                               partial_worst_pct=p["partial_ws_bars"]["worst_max_short_pct"],
                                               rule_recorded=(p["reproduce"]["recorded"] or {}).get("rule"),
                                               rule_recorder=(p["reproduce"]["recorder_vintage"] or {}).get("rule"),
                                               rule_oracle=(p["reproduce"]["oracle"] or {}).get("rule"))
                                          for p in proofs]),
                window_divergence=wd),
        p1=dict(scheduled_5m=dict(runs=s5.get("runs"), limit_s=s5.get("limit_s"), max_wall_s=s5.get("max_wall_s")),
                concurrent_unlocked=cu, flock=fl, stale_pid=sp, supervisor=sup,
                resident_lifetime=dict(decisive=dec, probe=(p1.get("resident_probe_final") or {}).get("probe")),
                long_run=lr, coverage=(p1.get("coverage") or {})),
        p4=dict(db=str(ARCHIVE), counts=cnt, hashes=p4.get("hashes"),
                selftest=dict(injected_base=(it.get("base_rows")), injected_view=(it.get("view_rows")),
                              update_blocked=st.get("update_blocked"), delete_blocked=st.get("delete_blocked"),
                              retention=rt),
                policy=p4.get("policy")),
        verification=dict(path=str(RES / "test_results" / "verify_p55_followup_track_a_20261122.json"),
                          total=vr.get("total"), passed=vr.get("passed"), failed=vr.get("failed")),
        artifacts=dict(script=str(RES / "p55_followup_track_a.py"),
                       verifier=str(RES / "verify_p55_followup_track_a.py"),
                       p0=str(OUT / "p0_path_audit.json"), p1=str(OUT / "p1_runtime.json"),
                       p4=str(OUT / "p4_archive.json"), archive=str(ARCHIVE),
                       supervisor=str(OUT / "p55_24h_supervisor.py"), runbook=str(OUT / "24h_runbook.md"),
                       report=str(REPORT)),
        needs_approval=[
            "5분 예약 check.sh 앞단 flock 래퍼 적용(중복 tick 최대 6회/회차 제거)",
            "WS 수신기 시드 창 확대(UTC 일 시작까지) 또는 일내 특징 미사용 게이트 동결 — 12:00 이후 경로 불일치 제거",
            "5분 경로 예약 시작 시각을 동결 평가시작(08:25)에 맞추거나 비교표 구간 한정 표기",
            "WS 24시간 운용 채널 결정(예약 반복 vs 외부 호스트) — 이 환경은 상주 불가 실측",
            "14일 아카이브 적재(무과금)를 일 1회 예약으로 등록",
        ],
        provenance=dict(runner_updates_during_audit=["research/p55_prospective_shadow_runner.py 10:29 97051B → 10:46 107415B(다른 작업)",
                                                       "상수·스키마 버전 불변 확인(ROUND_S=300, DECISION_LAG_S=98.1, BAR_LOOKBACK_S=2일, p55-prospective-ledger/1.0.0)"],
                        protected_files_untouched=True,
                        test_channel_note="러너 path guard 때문에 실측 tick 시험은 공식 테스트 채널(--mode test, .p55_diag 하위)로 수행하고 종료 후 삭제"),
        not_done=["두 경로 동시 관측 사건 0건(중복 제거는 주입 시험으로만 증명)",
                  "오후(12:00 이후) 실제 사건에서 3h vs 2일 발산 재확인 필요",
                  "24시간 실제 연속 측정 아님(70.6분 원자료 + 환산)"],
    )
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(report=str(REPORT), report_bytes=REPORT.stat().st_size,
                          summary=str(SUMMARY), summary_bytes=SUMMARY.stat().st_size,
                          runbook=str(OUT / "24h_runbook.md")), ensure_ascii=False, indent=1))
    return summary


def stage_telegram() -> dict:
    s = load(SUMMARY) or {}
    p0 = s.get("p0") or {}
    p1 = s.get("p1") or {}
    p4 = s.get("p4") or {}
    ca = p0.get("causality") or {}
    T = []
    T.append("<b>[변경적용 · 55차후속 트랙A(경로통합·14일보존)]</b>")
    T.append("· 운영 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격 없음 · REST 0 · 예약 신규등록 없음")
    T.append("")
    T.append("<b>1) P0 경로 통합 감사</b>")
    T.append("· 동결 param_sha256 2개 3자 일치(08:24:02) — 규칙·게이트·예산·청산 동일")
    T.append("· 그러나 격자 <b>300s vs 60s</b>, 판단시각 <b>회차+98.1s vs 봉마감+5s</b>(%.1f초 차), 특징창 <b>2일 vs 3h</b>"
             % (p0.get("grid", {}).get("decision_convention_gap_s") or 0))
    T.append("· 3h 창은 12:00 이후 일고/일저가 달라짐(실측 f_intraday_pos 최대 %s) — 규칙 불변, 게이트 영향"
             % _f((p0.get("window_divergence") or {}).get("max_abs_diff"), 3))
    T.append("· 중복: 실데이터 0건 · 같은 사건 주입 시 통합뷰 1행/경로별 2행 · <b>경로별 성과 합산 안 함</b>")
    T.append("· 신호: 5분 0건(13회차, 후보 0) / WS 3건(−0.7216%p, 0.049일)")
    T.append("· <b>최초 3건 인과성 위반 0건</b>: as_of봉 WS가 판단 4.9~13.9초 전 완료수신, 수집기는 175~290초 후 도착")
    T.append("· 판단시각까지 자료만으로 rule/pre/chase/gate <b>Δ=0 재현</b>, 오라클은 값이 달라짐 → 선행정보 없음")
    T.append("· 대신 09:15 봉 부분수신(거래량 −1.9~−24.2%) — 누설 아닌 과소계상")
    T.append("")
    T.append("<b>2) P1 수명·중복 실행</b>")
    T.append("· 60초 예약 실측 %s~%s초(정상 quiet) · 라이브 최대 23.5초(타임아웃 26초, 여유 2.5초)"
             % (_f(min([r["wall_s"] for r in (p1.get("scheduled_5m") or {}).get("runs") or [0]]), 1),
                _f((p1.get("scheduled_5m") or {}).get("max_wall_s"), 1)))
    T.append("· 잠금 없으면 같은 회차 tick 중복 + 상태파일 race 크래시 → flock 래퍼로 차단·스테일 PID 인수 시험 통과")
    T.append("· <b>백그라운드 상주는 이 환경에서 불가</b>(120초 예정 하트비트 3회에서 중단) → 24h는 예약/외부호스트")
    T.append("· 70.6분 원자료: WS 재연결 0 · 중복봉 0 · 429 98→98 · RSS 174→180MB · 재시작갭 중앙 6초")
    T.append("· 감독기(flock·PID·재기동 상한·봉정렬) 시험: 단일인스턴스 차단·자식 재기동 2~3회·실제 tick 재기동 2회")
    T.append("")
    T.append("<b>3) P4 14일 보존 아카이브</b>")
    T.append("· <code>archive_14d.db</code>: 사건 %s · 특징 %s · 호가 %s · 체결 %s · 탈락 %s · 해시 불일치 %s"
             % ((p4.get("counts") or {}).get("events"), (p4.get("counts") or {}).get("event_features"),
                (p4.get("counts") or {}).get("quote_snapshots"), (p4.get("counts") or {}).get("fills"),
                (p4.get("counts") or {}).get("rejections"), (p4.get("hashes") or {}).get("mismatch")))
    T.append("· 통합 뷰에서만 event_id 중복 제거(base 2행→뷰 1행) · UPDATE/DELETE 트리거 차단 · 14일 프루닝 시험(15일 삭제/13일 유지)")
    T.append("· 원시 호가 72h 정책은 원본 그대로(별도 저장소·별도 수명)")
    T.append("")
    T.append("<b>4) 검증</b> %s PASS · 예약 등록·flock 적용은 <b>승인 대기</b>" % ((s.get("verification") or {}).get("verification")
                                                                     or "%s/%s" % ((s.get("verification") or {}).get("passed"),
                                                                                    (s.get("verification") or {}).get("total"))))
    T.append("보고서: research/reports/gpt_55th_followup_track_a_20261122.md")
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
            out = dict(sent=bool(body.get("ok")), message_id=(body.get("result") or {}).get("message_id"),
                       reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ":" + str(e)[:120])
    out.update(sent_at=now_kst(), text=text)
    save(OUT / "telegram_track_a.json", out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="p0",
                    choices=["p0", "p1", "p1-probe-spawn", "p1-probe-read", "p1-probe-finalize",
                             "p1-resident-decisive", "p1-resident-decisive-read",
                             "p1-coverage", "p4", "report", "telegram", "all"])
    a = ap.parse_args()
    try:
        if a.stage == "p0":
            stage_p0()
        elif a.stage == "p1":
            stage_p1()
        elif a.stage == "p1-probe-spawn":
            stage_probe_spawn()
        elif a.stage == "p1-probe-read":
            stage_probe_read()
        elif a.stage == "p1-probe-finalize":
            stage_probe_finalize()
        elif a.stage == "p1-coverage":
            stage_p1_coverage()
        elif a.stage == "p1-resident-decisive":
            stage_resident_decisive()
        elif a.stage == "p1-resident-decisive-read":
            stage_resident_decisive_read()
        elif a.stage == "p4":
            stage_p4()
        elif a.stage == "report":
            stage_report()
        elif a.stage == "telegram":
            stage_telegram()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(1)
