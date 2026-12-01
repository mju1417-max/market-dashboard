#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p56_ws_feature_v3.py — 제56차 P1(WS): 특징 입력 봉의 시각 정합성을 강제한 연구버전 `ws_300_v3`

제55차 v2(`p55_ws_feature_bridge_v2.py`, 수정 없음)에서 250건 중 3건(KRW-BLEND·KRW-ENS·KRW-ETC)이
"특징 입력 봉이 판단시각 이후에 수집기에 들어왔다"는 시각 가용성 위반이었다. v3 는 **동결 P1·P2 를
바꾸지 않고**(54차 동결 정의·게이트·예산 그대로) 그 입력 봉 선택 규칙만 고친 새 연구 버전이다.

v3 의 5가지 규칙
  1) 모든 특징 입력 봉의 **실제 이용 가능 시각**을 개별 검사한다: 수집기 봉은 `bar_receipts.received_at`
     (최초 수신), WS 실시간 봉은 마감을 실제로 확인한 `close_detected_at`.
  2) `available_at > decision_at` 인 봉은 **판단시각 이후 데이터**로 취급해 특징 계산에서 제외한다.
     as_of 봉이 제외되면 그 종목의 판단은 **이전 가용 봉으로 후퇴**하고(=`as_of_shift`), 후퇴 폭과 사유를 남긴다.
     (판단시각 이후 데이터로 결정하지 않는다 — 신호를 만들지 않는 쪽이 안전하다.)
  3) **부분봉(incomplete)과 확정봉(final)을 분리**한다. WS 봉은 다음 봉 첫 메시지(롤오버)로 마감이 확인된
     것만 확정봉이고, 미확인 봉은 저장·판단에서 제외한다(카운트는 남긴다). 수집기 봉은 현재 분 미만만
     적재하므로 확정봉이다(코드 근거: collector check.sh 의 `candle_date_time_utc < current_minute_utc`).
  4) **3시간 시드와 2일 시드의 차이를 없앤다**: 시드·수신기록 창을 2일(`BAR_LOOKBACK_S`)로 통일한다.
     (5m 경로의 4시간, WS 2tier 경로의 3시간, v2 의 24시간 창을 쓰지 않는다.) 3시간 창과 2일 창의
     실제 차이(일내 특징 f_intraday_pos·f_dist_day_low)도 같은 250건에서 측정해 남긴다.
  5) **원장 분리**: `research/.p56_track_a/ws_v3_ledger.db` · `strategy_version='ws_300_v3'` ·
     `data_provenance='ws_feature_research_v3'` · append-only 트리거. 손익 컬럼 자체가 없어 5분 P1·P2
     실적(`prospective_shadow`)과 합산 불가능하다.

실행
  python3 research/p56_ws_feature_v3.py --from-raw       # v2 가 저장한 WS 마감봉(.p55_ws_300_v2/ws_bars.jsonl)로 재분석
  python3 research/p56_ws_feature_v3.py --seconds 250    # 새 WS 세션 수집 후 분석(=v2 와 같은 활성 300종목)
결과
  research/.p56_track_a/p1_ws_v3.json · research/.p56_track_a/ws_v3_ledger.db
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R          # noqa: E402  (동결 원형·경로·특징 연결 재사용, 수정 없음)
import p55_ws_feature_bridge_v2 as V2              # noqa: E402  (v2 는 읽기용 — 함수 재사용만)

ROOT = RES / ".p56_track_a"
OUT = ROOT / "p1_ws_v3.json"
LEDGER = ROOT / "ws_v3_ledger.db"
V2_RAW = RES / ".p55_ws_300_v2" / "ws_bars.jsonl"
V2_DIAG = RES / ".p55_diag" / "p55_ws_feature_bridge_v2_20261122.json"

STRATEGY_VERSION = "ws_300_v3"
PROV = "ws_feature_research_v3"
SEED_S = R.BAR_LOOKBACK_S                       # ★ 2일 통일 (3h·4h·24h 창을 쓰지 않는다)
MAX_ROUNDS = 12
COLLECTOR_LAG_BOUND_S = 3 * 3600                # 수신기록이 없는 봉의 '판단 전 도착' 보수 상한(실측 p99 6,304s < 3h)

FEATURE_NAMES = V2.FEATURE_NAMES

LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS ws_v3(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at TEXT NOT NULL, strategy_version TEXT NOT NULL, symbol TEXT NOT NULL, round_at TEXT NOT NULL,
  decision_at TEXT NOT NULL, bar_ts TEXT NOT NULL,
  as_of_available INTEGER, as_of_shift_min REAL, decision_blocked INTEGER, block_reason TEXT,
  ws_bar_final INTEGER, ws_close_detected_at TEXT, ws_lag_vs_decision_s REAL,
  collector_bar_present INTEGER, collector_receipt_at TEXT,
  feature_refs_checked INTEGER, feature_refs_late_before INTEGER, feature_refs_violation INTEGER,
  feature_refs_unaudited INTEGER, unaudited_min_age_h REAL,
  features_compared INTEGER, feature_equal_vs_leaked INTEGER, feature_max_abs_diff REAL,
  rule_leaked REAL, rule_audited REAL, gate_leaked INTEGER, gate_audited INTEGER, signal_equal INTEGER,
  seed_3h_vs_2d_max_abs_diff REAL, seed_3h_vs_2d_gate_flip INTEGER,
  bars_dropped_late INTEGER, bars_in_audited_series INTEGER,
  data_provenance TEXT NOT NULL, note TEXT
);
CREATE INDEX IF NOT EXISTS ix_wsv3_round ON ws_v3(round_at, symbol);
CREATE TRIGGER IF NOT EXISTS trg_wsv3_no_delete BEFORE DELETE ON ws_v3
BEGIN SELECT RAISE(ABORT,'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_wsv3_no_update BEFORE UPDATE ON ws_v3
BEGIN SELECT RAISE(ABORT,'append_only:update_forbidden'); END;
"""


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tmp.replace(p)


def now_iso():
    return R.now_iso()


# ── WS 봉 로드·확정/부분 분리 ───────────────────────────────────────────────
def load_raw(final_split=True):
    """v2 가 append 한 WS 마감봉을 읽고 **확정봉/부분봉을 분리**한다.

    v2 는 다음 봉 첫 메시지(롤오버)를 관측했을 때만 직전 봉을 저장하므로 저장분은 모두 확정봉이다.
    그래도 규칙을 코드로 강제한다: `close_detected_at` 이 없거나 봉 마감(bar_ts+60) 이전이면 부분봉으로
    분류해 **판단 입력에서 제외**하고 카운트한다(부분봉을 확정봉처럼 쓰지 않는다).
    """
    final, incomplete = {}, []
    if not V2_RAW.exists():
        return dict(final=final, incomplete=[], errors=["raw_missing"])
    for ln in V2_RAW.read_text(encoding="utf-8").splitlines():
        try:
            b = json.loads(ln)
            code, bt = b["symbol"], int(b["bar_ts"])
        except Exception:  # noqa: BLE001
            continue
        cd = b.get("close_detected_at")
        ok = (cd is not None and float(cd) >= bt + 60.0 and b.get("close") is not None
              and b.get("volume") is not None)
        rec = dict(symbol=code, bar_ts=bt, open=b.get("open"), high=b.get("high"), low=b.get("low"),
                   close=b.get("close"), volume=b.get("volume"),
                   close_detected_at=(float(cd) if cd is not None else None),
                   messages=b.get("messages"), final=bool(ok))
        if ok and final_split:
            final[(code, bt)] = rec
        elif ok:
            final[(code, bt)] = rec
        else:
            incomplete.append(dict(symbol=code, bar_ts=bt, close_detected_at=cd,
                                   reason="no_rollover_confirmation" if cd is None else "close_detected_before_bar_close"))
    return dict(final=final, incomplete=incomplete, errors=[])


def collect_live(seconds, top_n=300, conns=4):
    syms = V2.top_symbols(top_n)
    run = V2.collect(syms, seconds, conns)
    bars = {k: dict(v, final=True) for k, v in (run.get("closed") or {}).items()}
    return dict(final=bars, incomplete=[], errors=run.get("errors") or [], messages=run.get("messages"),
                symbols=len(syms), seconds=seconds, live=True)


# ── 가용성(이용 가능 시각) ─────────────────────────────────────────────────
def receipts_two_days(con, from_ts):
    """시드·수신기록 창을 **2일로 통일**해 (market, bar_ts) → 첫 수신시각을 읽는다."""
    rows = con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts>=?",
                       (int(from_ts),)).fetchall()
    return {(m, int(b)): int(t) for m, b, t in rows}


def audited_series(cache, receipts, dec, ws_map):
    """수집기 캐시에서 판단시각 이후에 도착한 봉을 제거하고, 확정 WS 봉만 덮어쓴다.

    반환: (감사 통과 캐시, 통계). 통계에는 제거 봉 수·사유·수신기록 없는 봉 수를 남긴다.
    """
    out, avail, stat = {}, {}, dict(dropped_late=0, dropped_no_receipt_far=0, unaudited=0, ws_used=0,
                                    unaudited_min_age_h=None, dropped_examples=[])
    for mk, rr in cache.items():
        keep = []
        for row in rr:
            bt = int(V2._ts(row[0]))
            ra = receipts.get((mk, bt))
            if ra is not None:
                if ra > dec:
                    stat["dropped_late"] += 1
                    if len(stat["dropped_examples"]) < 5:
                        stat["dropped_examples"].append(dict(symbol=mk, bar=R.iso(bt), received_at=R.iso(ra),
                                                             late_s=ra - dec))
                    continue
            else:
                # 수신기록이 없는 구간: 판단시각보다 충분히 오래된 봉만 '감사 밖(unaudited)'으로 남긴다.
                age = dec - (bt + 60)
                if age < COLLECTOR_LAG_BOUND_S:
                    stat["dropped_no_receipt_far"] += 1
                    continue
                stat["unaudited"] += 1
                h = age / 3600.0
                stat["unaudited_min_age_h"] = h if stat["unaudited_min_age_h"] is None else min(
                    stat["unaudited_min_age_h"], h)
            keep.append(row)
            avail[(mk, bt)] = ra          # 판단입력 봉의 이용 가능 시각(실측)
        w = (ws_map or {}).get(mk)
        if w:
            keep = [r for r in keep if int(V2._ts(r[0])) != int(w["bar_ts"])]
            if float(w["close_detected_at"]) <= dec:      # 확정 WS 봉이 판단시각 전에 손에 있었을 때만
                keep.append((R.iso(int(w["bar_ts"]))[:19], w["open"], w["high"], w["low"], w["close"], w["volume"]))
                avail[(mk, int(w["bar_ts"]))] = float(w["close_detected_at"])   # 이 봉은 WS 경로로 손에 있었다
                stat["ws_used"] += 1
        keep.sort(key=lambda r: r[0])
        out[mk] = keep
    return out, avail, stat


def feature_refs(series, mk, C):
    """특징이 실제로 참조하는 봉 인덱스를 열거한다(v2 와 같은 인덱스 규칙, 시리즈만 교체)."""
    rr = series.get(mk) or []
    if not rr:
        return {}, None
    ts = np.array([int(V2._ts(r[0])) for r in rr], dtype=np.int64)
    return V2.feature_bars(ts, C)


def run_features(cache, markets, C):
    """54차 동결 특징·규칙·게이트를 주어진 캐시로 계산(v2 와 동일 경로, 정의 변경 0)."""
    m = R.p54()
    prm = R.prec_params()
    from_kst = R.iso(C - SEED_S)[:19]
    orig = m._db_bars
    m._db_bars = V2.fast_patched_db_bars(cache)
    try:
        rows = m.fresh_rows(markets, np.array([C], dtype=np.int64), from_kst)
        sc = m.score_fresh(rows, prm) if rows else None
    finally:
        m._db_bars = orig
    return V2.by_symbol(rows, sc)


def seed3h_cache(cache, C):
    lo = C - 3 * 3600
    return {mk: [r for r in rr if int(V2._ts(r[0])) >= lo] for mk, rr in cache.items()}


def last_session_rounds(by_round):
    """raw 에 여러 세션이 누적돼 있으므로 **마지막 수집 세션의 회차**만 비교 단위로 고른다.

    v2 와 같은 250건 비교가 되도록 session 기록(sessions.jsonl 마지막 줄의 closed_bars)을 역산한다.
    세션 기록이 없으면 bar_ts 간격(>120s)으로 세션을 나눈다.
    """
    ts = sorted(by_round)
    if not ts:
        return []
    n_expect = None
    sp = RES / ".p55_ws_300_v2" / "sessions.jsonl"
    if sp.exists():
        try:
            last = [json.loads(x) for x in sp.read_text(encoding="utf-8").splitlines() if x.strip()][-1]
            n_expect = int(last.get("closed_bars") or 0)
        except Exception:  # noqa: BLE001
            n_expect = None
    if n_expect:
        out, acc = [], 0
        for t in reversed(ts):
            out.append(t)
            acc += len(by_round[t])
            if acc >= n_expect:
                break
        if out:
            return sorted(out)
    last = [ts[-1]]
    for t in reversed(ts[:-1]):
        if last[-1] - t > 120:
            break
        last.append(t)
    return sorted(last)


def avail_view(series, receipts, ws_map):
    """시리즈의 봉별 이용 가능 시각: WS 로 대체된 봉은 WS 마감확인 시각, 나머지는 수집기 최초수신 시각."""
    out = {}
    for mk, rr in (series or {}).items():
        w = (ws_map or {}).get(mk)
        wts = int(w["bar_ts"]) if w else None
        for row in rr:
            bt = int(V2._ts(row[0]))
            if wts is not None and bt == wts:
                out[(mk, bt)] = float(w["close_detected_at"])
            else:
                out[(mk, bt)] = receipts.get((mk, bt))
    return out


def _refs_stats(series, mk, avail, dec, C):
    rr = series.get(mk) or []
    if not rr:
        return dict(late=0, unaudited=0, checked=0, bars=set())
    ts = np.array([int(V2._ts(r[0])) for r in rr], dtype=np.int64)
    refs, j = V2.feature_bars(ts, C)
    late = unaudited = 0
    bars = set()
    for name, idxs in (refs or {}).items():
        for i in idxs:
            bt = int(ts[i])
            bars.add(bt)
            a = avail.get((mk, bt))
            if a is None:
                unaudited += 1
            elif a > dec:
                late += 1
    return dict(late=late, unaudited=unaudited, checked=len(bars), bars=bars)


def analyze(run, seconds, top_n):
    at = now_iso()
    res = dict(at=at, run_tag="p56-ws-feature-v3/1.0.0", strategy_version=STRATEGY_VERSION,
               provenance=PROV, requested_symbols=top_n, seconds=seconds,
               messages=run.get("messages"), closed_bars=len(run.get("final") or {}),
               incomplete_bars=len(run.get("incomplete") or []), errors=run.get("errors") or [],
               seed_s=SEED_S, seed_policy="2일 통일(3h·4h·24h 창 사용 안 함)",
               collector_lag_bound_s=COLLECTOR_LAG_BOUND_S, items=[], rounds=[])
    fin = run.get("final") or {}
    if not fin:
        res["note"] = "WS 마감봉이 없어 분석 불가"
        res["summary"] = dict(compared=0, note=res["note"])
        return res
    con = R.connect_ro()
    by_round = {}
    for (code, bt), b in fin.items():
        by_round.setdefault(int(bt), {})[code] = b
    v2_items = {}
    if V2_DIAG.exists():
        try:
            for it in (json.loads(V2_DIAG.read_text(encoding="utf-8")).get("items") or []):
                if it.get("features_compared"):
                    v2_items[(it.get("symbol"), it.get("round_at"))] = it
        except Exception:  # noqa: BLE001
            v2_items = {}
    all_items, rounds = [], []
    sel = last_session_rounds(by_round)
    for bar_ts in sel:
        ws_all = by_round[bar_ts]
        C = int(bar_ts) + 60
        dec = C + R.DECISION_LAG_S
        ws_map = {k: v for k, v in ws_all.items()
                  if v.get("final", True) and v.get("close_detected_at") is not None
                  and float(v["close_detected_at"]) <= dec}
        if not ws_map:
            continue
        markets = sorted(ws_map)
        cache = R.bulk_bars(markets, C - SEED_S)                     # ★ 2일 시드(통일)
        receipts = receipts_two_days(con, C - SEED_S)                # ★ 2일 수신기록 창(통일)
        leaked = {mk: list(rr) for mk, rr in cache.items()}
        for mk, w in ws_map.items():
            leaked[mk] = [r for r in leaked[mk] if int(V2._ts(r[0])) != int(w["bar_ts"])]
            leaked[mk].append((R.iso(int(w["bar_ts"])) [:19], w["open"], w["high"], w["low"], w["close"], w["volume"]))
            leaked[mk].sort(key=lambda r: r[0])
        audited, avail, st = audited_series(cache, receipts, dec, ws_map)
        leak_avail = avail_view(leaked, receipts, ws_map)
        leak_map, _ = run_features(leaked, markets, C)
        aud_map, _ = run_features(audited, markets, C)
        s3_map, _ = run_features(seed3h_cache(audited, C), markets, C)
        nitems = []
        for mk in markets:
            a, b, c = leak_map.get(mk), aud_map.get(mk), s3_map.get(mk)
            w = ws_map[mk]
            if not (a and b):
                continue                      # 특징 행이 없으면 비교 단위가 아니다(v2 와 같은 기준)
            keys = [k for k in FEATURE_NAMES if a["row"].get(k) is not None and b["row"].get(k) is not None]
            if not keys:
                continue
            if v2_items and (mk, R.iso(C)) not in v2_items:
                continue                      # v2 와 '같은 250건'만 비교(전수 비교 가능성 확보)
            diffs = {k: abs(float(a["row"][k]) - float(b["row"][k])) for k in keys}
            mx = max(diffs.values()) if diffs else None
            lb = _refs_stats(leaked, mk, leak_avail, dec, C)
            la = _refs_stats(audited, mk, avail, dec, C)
            rr = audited.get(mk) or []
            as_of_aud = int(V2._ts(rr[-1][0])) if rr else None
            shift_min = ((int(bar_ts) - as_of_aud) / 60.0) if as_of_aud is not None else None
            rule_eq = R.r4(a["rule"], 6) == R.r4(b["rule"], 6)
            gate_eq = bool(a["gate"]) == bool(b["gate"])
            s3diff = abs(float(b["rule"]) - float(c["rule"])) if c else None
            s3feat = None
            if c:
                fd = [abs(float(b["row"][k]) - float(c["row"][k])) for k in ("f_intraday_pos", "f_dist_day_low")
                      if b["row"].get(k) is not None and c["row"].get(k) is not None]
                s3feat = max(fd) if fd else None
            s3flip = 1 if (c and bool(b["gate"]) != bool(c["gate"])) else 0
            blocked = 1 if (shift_min is not None and shift_min > 0) else 0
            nitems.append(dict(
                symbol=mk, round_at=R.iso(C), decision_at=R.iso(dec), bar_ts=R.iso(bar_ts),
                as_of_available=(R.iso(as_of_aud) if as_of_aud else None), as_of_shift_min=shift_min,
                decision_blocked=blocked,
                block_reason=("as_of_bar_unavailable_at_decision" if blocked else None),
                ws_bar_final=1, ws_close_detected_at=R.iso(float(w["close_detected_at"])),
                ws_lag_vs_decision_s=R.r4(float(w["close_detected_at"]) - dec, 2),
                collector_bar_present=1,
                collector_receipt_at=(R.iso(receipts[(mk, int(bar_ts))]) if (mk, int(bar_ts)) in receipts else None),
                feature_refs_checked=la["checked"], feature_refs_late_before=lb["late"],
                feature_refs_violation=la["late"], feature_refs_unaudited=la["unaudited"],
                features_compared=len(keys), feature_max_abs_diff=(R.r4(mx, 12) if mx is not None else None),
                feature_equal_vs_leaked=bool(mx is not None and mx < 1e-9),
                rule_leaked=R.r4(a["rule"], 6), rule_audited=R.r4(b["rule"], 6),
                gate_leaked=bool(a["gate"]), gate_audited=bool(b["gate"]),
                signal_equal=bool(rule_eq and gate_eq),
                seed_3h_vs_2d_max_abs_diff=(R.r4(s3diff, 12) if s3diff is not None else None),
                seed_3h_vs_2d_intraday_diff=(R.r4(s3feat, 12) if s3feat is not None else None),
                seed_3h_vs_2d_gate_flip=s3flip,
                bars_dropped_late=st["dropped_late"], bars_in_audited_series=len(rr),
                feature_diffs={k: R.r4(v, 12) for k, v in sorted(diffs.items(), key=lambda kv: -kv[1])[:4]},
                note=None))
        rounds.append(dict(round_at=R.iso(C), decision_at=R.iso(dec), bar_ts=R.iso(bar_ts),
                           ws_symbols=len(markets), compared=len(nitems), dropped_late=st["dropped_late"],
                           undeclared_no_receipt=st["dropped_no_receipt_far"], unaudited_bars=st["unaudited"],
                           unaudited_min_age_h=st["unaudited_min_age_h"], ws_used=st["ws_used"]))
        all_items.extend(nitems)
    con.close()
    res["items"] = all_items
    res["rounds"] = rounds
    res["selected_rounds"] = [R.iso(t) for t in sel]
    res["v2_items_matched"] = sum(1 for i in all_items if (i["symbol"], i["round_at"]) in v2_items)
    res["summary"] = summarize(res)
    res["summary"]["seed_gap_now"] = seed_gap_now()
    res["ledger_rows_written"] = write_ledger(all_items, at)
    res["ledger"] = dict(path=str(LEDGER), strategy_version=STRATEGY_VERSION, provenance=PROV,
                         note="5분 Shadow(prospective_shadow)와 파일·테이블·버전·컬럼이 모두 달라 실적 합산 불가")
    res["design"] = ("수집기 2일 시드 + 확정 WS 마감봉. 특징 입력 봉은 개별 가용성(수집기 최초수신 / WS 마감확인)을 "
                     "검사해 판단시각 이후 봉을 배제하고, as_of 가 후퇴하면 그 종목 판단을 차단 표시한다. "
                     "동결 P1·P2 정의·게이트·예산은 변경하지 않는다(버전만 신규).")
    return res


def v2_before():
    """v2 원본 산출물(당시 실측)에서 '수정 전' 위반을 그대로 읽는다 — 재계산으로 역사를 바꾸지 않는다."""
    try:
        v2 = json.loads(V2_DIAG.read_text(encoding="utf-8"))
        items = [i for i in (v2.get("items") or []) if i.get("features_compared")]
        syms = sorted({i["symbol"] for i in items if (i.get("feature_bar_violations") or {})})
        nfeat = sum(len(i.get("feature_bar_violations") or {}) for i in items)
        return dict(at=v2.get("at"), compared=len(items), symbols_with_late_feature_bars=len(syms),
                    symbols=syms, late_feature_refs=nfeat,
                    ratio="%d/%d" % (len(syms), len(items)),
                    source="research/.p55_diag/p55_ws_feature_bridge_v2_20261122.json (v2 원본, 재계산 아님)")
    except Exception as e:  # noqa: BLE001
        return dict(error=type(e).__name__ + ":" + str(e)[:120])


def summarize(res):
    it = res.get("items") or []
    late_before = sum(i["feature_refs_late_before"] for i in it)
    late_after = sum(i["feature_refs_violation"] for i in it)
    sym_before = sorted({i["symbol"] for i in it if i["feature_refs_late_before"] > 0})
    sym_after = sorted({i["symbol"] for i in it if i["feature_refs_violation"] > 0})
    blocked = [i for i in it if i["decision_blocked"]]
    changed = [i for i in it if i.get("feature_equal_vs_leaked") is False]
    sig_changed = [i for i in it if i.get("signal_equal") is False]
    s3 = [i["seed_3h_vs_2d_max_abs_diff"] for i in it if i.get("seed_3h_vs_2d_max_abs_diff") is not None]
    s3f = [i["seed_3h_vs_2d_intraday_diff"] for i in it if i.get("seed_3h_vs_2d_intraday_diff") is not None]
    s3flip = sum((i.get("seed_3h_vs_2d_gate_flip") or 0) for i in it)
    n = len(it)
    return dict(
        compared=n, distinct_symbols=len({i["symbol"] for i in it}), rounds=len(res.get("rounds") or []),
        selected_rounds=res.get("selected_rounds"),
        before_v2_as_measured=v2_before(),
        before_db_now_rule=dict(symbols_with_late_feature_bars=len(sym_before), symbols=sym_before,
                                late_feature_refs=late_before,
                                ratio="%d/%d" % (len(sym_before), n),
                                note="같은 250건을 **지금 DB** 로 다시 계산한 값. 판단 이후 백필된 봉까지 들어와 "
                                     "위반 종목이 늘어난다(수정 전 규칙에는 필터가 없어 그 봉을 그대로 썼다)."),
        after_v3_rule=dict(symbols_with_late_feature_bars=len(sym_after), symbols=sym_after,
                           late_feature_refs=late_after, ratio="%d/%d" % (len(sym_after), n)),
        decisions_blocked=dict(count=len(blocked), symbols=sorted({i["symbol"] for i in blocked}),
                               max_shift_min=(max([i["as_of_shift_min"] for i in blocked], default=0.0)),
                               note="as_of 봉이 판단시각에 손에 없음 → 그 종목은 이전 가용 봉 기준(신호 생성 금지)"),
        feature_changed_vs_leaked=len(changed),
        feature_max_abs_diff=(max([i["feature_max_abs_diff"] for i in changed
                                   if i.get("feature_max_abs_diff") is not None], default=None)),
        signal_changed_vs_leaked=len(sig_changed),
        seed_3h_vs_2d=dict(compared=len(s3), max_abs_rule_diff=(max(s3) if s3 else None),
                           intraday_feature_diffs=sum(1 for x in s3f if x and x > 1e-12),
                           max_intraday_feature_diff=(max(s3f) if s3f else None), gate_flips=s3flip,
                           note="3시간 시드는 UTC 일 시작(09:00 KST)을 덮지 못하는 시각 이후 일내 특징"
                                "(f_intraday_pos·f_dist_day_low)이 달라진다. v3 는 2일 시드로 통일한다."),
        unaudited=dict(refs=sum(i["feature_refs_unaudited"] for i in it),
                       bars=sum(r.get("unaudited_bars") or 0 for r in (res.get("rounds") or [])),
                       min_age_h=min([r["unaudited_min_age_h"] for r in (res.get("rounds") or [])
                                      if r.get("unaudited_min_age_h") is not None], default=None),
                       note="수신기록 이전 구간 봉(판단보다 최소 이 시간 이상 오래된 봉만 유지). 위반 카운트와 분리."),
        incomplete_bars_excluded=res.get("incomplete_bars"),
        total_late_bars_dropped=sum((r.get("dropped_late") or 0) for r in (res.get("rounds") or [])),
        ws_bars_used=sum((r.get("ws_used") or 0) for r in (res.get("rounds") or [])))


def seed_gap_now():
    """지금(12:00 KST 이후) 시드 3시간 vs 2일 차이를 수집기 DB 만으로 측정한다(네트워크 0).

    회차 기준시각을 최근 5분으로 잡고 활성 상위 150종목의 특징·규칙·게이트를 두 시드로 계산해
    규칙점수 최대차·게이트 반전 수를 남긴다(동결 정의는 그대로, 시드 창만 바꾼 비교).
    """
    try:
        import datetime as dt
        now = time.time()
        C = int(now // 300) * 300 - 300
        con = R.connect_ro()
        hi = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        h = dt.datetime.strptime(hi, "%Y-%m-%dT%H:%M:%S")
        lo = (h - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")
        mkts = [r[0] for r in con.execute(
            "select market, sum(close*volume) v from candles_1m where ts_kst>=? group by market"
            " order by v desc limit 150", (lo,)).fetchall()]
        con.close()
        cache = R.bulk_bars(mkts, C - SEED_S)
        m2, _ = run_features(cache, mkts, C)
        m3, _ = run_features(seed3h_cache(cache, C), mkts, C)
        diffs, feats, flips = [], [], 0
        for mk in mkts:
            a, b = m2.get(mk), m3.get(mk)
            if not (a and b):
                continue
            diffs.append(abs(float(a["rule"]) - float(b["rule"])))
            fd = [abs(float(a["row"][k]) - float(b["row"][k])) for k in ("f_intraday_pos", "f_dist_day_low")
                  if a["row"].get(k) is not None and b["row"].get(k) is not None]
            if fd:
                feats.append(max(fd))
            if bool(a["gate"]) != bool(b["gate"]):
                flips += 1
        return dict(at=R.iso(now), round_at=R.iso(C), markets=len(mkts), compared=len(diffs),
                    max_abs_rule_diff=(max(diffs) if diffs else None),
                    mean_abs_rule_diff=(sum(diffs) / len(diffs) if diffs else None),
                    intraday_feature_diffs=sum(1 for x in feats if x > 1e-12),
                    max_intraday_feature_diff=(max(feats) if feats else None), gate_flips=flips,
                    note="UTC 일 시작(09:00 KST)을 3시간 창이 덮지 못하는 시각대의 실측 차이")
    except Exception as e:  # noqa: BLE001
        return dict(error=type(e).__name__ + ":" + str(e)[:160])


def write_ledger(items, at):
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(LEDGER))
    con.executescript(LEDGER_DDL)
    n = 0
    for i in items:
        con.execute(
            "insert into ws_v3(at,strategy_version,symbol,round_at,decision_at,bar_ts,as_of_available,"
            "as_of_shift_min,decision_blocked,block_reason,ws_bar_final,ws_close_detected_at,ws_lag_vs_decision_s,"
            "collector_bar_present,collector_receipt_at,feature_refs_checked,feature_refs_late_before,"
            "feature_refs_violation,feature_refs_unaudited,unaudited_min_age_h,features_compared,"
            "feature_equal_vs_leaked,feature_max_abs_diff,rule_leaked,rule_audited,gate_leaked,gate_audited,"
            "signal_equal,seed_3h_vs_2d_max_abs_diff,seed_3h_vs_2d_gate_flip,bars_dropped_late,"
            "bars_in_audited_series,data_provenance,note) values(" + ",".join("?" * 34) + ")",
            (at, STRATEGY_VERSION, i["symbol"], i["round_at"], i["decision_at"], i["bar_ts"], i["as_of_available"],
             i["as_of_shift_min"], i["decision_blocked"], i["block_reason"], i["ws_bar_final"],
             i["ws_close_detected_at"], i["ws_lag_vs_decision_s"], i["collector_bar_present"],
             i["collector_receipt_at"], i["feature_refs_checked"], i["feature_refs_late_before"],
             i["feature_refs_violation"], i["feature_refs_unaudited"], None,
             i["features_compared"], None if i["feature_equal_vs_leaked"] is None else int(bool(i["feature_equal_vs_leaked"])),
             i["feature_max_abs_diff"], i["rule_leaked"], i["rule_audited"],
             None if i["gate_leaked"] is None else int(bool(i["gate_leaked"])),
             None if i["gate_audited"] is None else int(bool(i["gate_audited"])),
             None if i["signal_equal"] is None else int(bool(i["signal_equal"])),
             i["seed_3h_vs_2d_max_abs_diff"], i["seed_3h_vs_2d_gate_flip"], i["bars_dropped_late"],
             i["bars_in_audited_series"], PROV, i["note"]))
        n += 1
    con.commit()
    con.close()
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-raw", action="store_true", help="v2 가 저장한 WS 마감봉으로 재분석(네트워크 0)")
    ap.add_argument("--seconds", type=float, default=250.0)
    ap.add_argument("--top", type=int, default=300)
    ap.add_argument("--conns", type=int, default=4)
    a = ap.parse_args()
    if a.from_raw:
        run = load_raw()
        seconds = 0.0
        top = 300
    else:
        run = collect_live(a.seconds, a.top, a.conns)
        seconds, top = a.seconds, a.top
    res = analyze(run, seconds, top)
    res["replayed"] = bool(a.from_raw)
    res["v2_reference"] = {}
    if V2_DIAG.exists():
        try:
            v2 = json.loads(V2_DIAG.read_text(encoding="utf-8"))
            res["v2_reference"] = dict(at=v2.get("at"), summary=v2.get("summary"),
                                       ledger_rows_written=v2.get("ledger_rows_written"))
        except Exception:  # noqa: BLE001
            pass
    save(OUT, res)
    print(json.dumps(dict(summary=res.get("summary"), errors=res.get("errors"),
                          ledger_rows=res.get("ledger_rows_written")), ensure_ascii=False, indent=1)[:5000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
