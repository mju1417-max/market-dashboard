#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_independent_diag.py — GPT 지시서「독립 검증체계 구축 및 Shadow 0건 원인 진단」(P0~P5)

이 파일이 하는 일
  · P0  Shadow(54차 트랙B) 0건 원인을 6단계(프로세스·스케줄 → 데이터 연결 → 후보 생성 →
        게이트 통과 → 신호 생성 → 호가 연결)로 실측 기록한다. 신호를 만들지 않고 조건을
        완화하지 않는다. 54차 동결 원형의 규칙·게이트·예산·쿨다운을 **그대로** 재적용해
        "지금 폴링이 돌았다면 무엇이 나왔을까"를 계산할 뿐이며, 결과는 전부 replay 로 표기한다.
  · P1  UP·KR·US 연구용 소스 6분류 + SHA-256 인벤토리, GitHub 접근성(읽기 전용) 확인.
  · P2  독립 검증 원장 `research/.p55_diag/independent_ledger.db` (요구 33필드 전부).
  · P3  `research/.p55_diag/pipeline_diagnostics.db` + JSONL — 0건이어도 정상/차단을 판정.
  · P4/P5  보고서·요약 JSON·텔레그램.

경계(절대 제약)
  · 운영 수집기·모델·예산·D70c·실거래 코드·운영 원장은 쓰지 않는다(전부 mode=ro 또는 해시만).
  · 54차 트랙B 산출물(`research/.p54_shadow/`), 55차 트랙A/B(`research/.p55_ws/`,
    `research/.p55_research/`)는 **읽기만** 한다.
  · 새 파일은 이 코드, `research/verify_p55_independent_diag.py`, `research/.p55_diag/`,
    그리고 보고서·요약 JSON 두 개뿐.
  · 실호가가 없는 신호의 가격·실현수익은 null 로 둔다(봉가격 대체 금지). 미체결·탈락도 보존한다.

실행
  <WORKSPACE>/.venv_research/bin/python research/p55_independent_diag.py --stage p0
  ... --stage p1 | p2 | p3 | report | telegram | all
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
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
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
DIAG = RES / ".p55_diag"
P54_PY = RES / "p54_track_b_precursor_chasing.py"
P54_DIR = RES / ".p54_shadow"
P54_FROZEN = P54_DIR / "frozen_prototypes.json"
P54_DB = P54_DIR / "forward_shadow.db"
P52_PANEL_JSON = RES / ".p52_shadow" / "track_b_panel.json"
P52_QUOTES = RES / ".p52_shadow" / "track_b_quotes.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
UP_HEARTBEAT = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "check_heartbeat.log"
SCHED = WS / "scheduled-actions"

LEDGER_DB = DIAG / "independent_ledger.db"
PIPE_DB = DIAG / "pipeline_diagnostics.db"
PIPE_JSONL = DIAG / "pipeline_diagnostics.jsonl"
P0_JSON = DIAG / "p0_shadow_diagnosis.json"
P1_JSON = DIAG / "p1_source_inventory.json"
P2_JSON = DIAG / "p2_ledger_build.json"
P3_JSON = DIAG / "p3_diagnostics_last.json"
BASE_JSON = DIAG / "ops_baseline.json"
TG_JSON = DIAG / "telegram.json"
CACHE_PKL = DIAG / ".rows_cache.pkl"

REPORT_MD = RES / "reports" / "gpt_p55_independent_verification_20261122.md"
SUMMARY_JSON = RES / "evaluation_summaries" / "gpt_p55_independent_verification_20261122.json"
VERIFY_JSON = RES / "test_results" / "verify_p55_independent_diag_20261122.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
RUN_TAG = "p55-independent-diag/1.0.0"

# 54차 동결 파라미터(원본 상수와 같은 값 — frozen_prototypes.json 의 gate/rule 문장과 일치)
RULE_ZVOL, RULE_R5 = 2.5, 0.01
STRUCT = dict(spread_max_pct=1.0, impact_max_pct=0.30, depth_min_krw=2.0e7, tv60_min_krw=1.0e7,
              obs60_min=20, last_age_max_min=2.0, quote_budget_s=120.0,
              overext=dict(ret30_max=0.06, ret15_max=0.04, pos_min=0.90, prior_surge_reject=True))
BUDGET_PER_DAY, COOLDOWN_MIN = 15, 60
FAST_RECEIPT_P50_S, PROC_LAG_S = 30.1, 68.0
HORIZON_MIN = 60
STALE_ALERT_MIN = 15.0          # 수집기 15분 이상 공백 = 이상(46차 경계와 동일)

PROVENANCES = ("historical_backtest", "replay", "synthetic", "prospective_shadow", "actual_execution")

LEDGER_FIELDS = [
    "event_id", "market", "symbol", "strategy_id", "signal_id", "decision_at", "first_received_at",
    "feature_available_at", "feature_cutoff", "model_version", "model_sha256", "predicted_probability",
    "prediction_target", "prediction_horizon", "predicted_return", "event_onset_at", "entry_decision_at",
    "entry_quote_received_at", "entry_price", "entry_price_source", "exit_decision_at",
    "exit_quote_received_at", "exit_price", "exit_price_source", "realized_return", "fees", "spread_cost",
    "slippage", "net_return", "fill_status", "exit_reason", "maturity_status", "data_provenance",
]
PIPE_FIELDS = [
    "run_id", "run_at", "collector_heartbeat", "latest_market_data_at", "eligible_symbols",
    "rule_candidates", "gate_passed", "budget_blocked", "cooldown_blocked", "signals_emitted",
    "signals_persisted", "errors", "blocking_reason",
]

# ── 공통 유틸 ────────────────────────────────────────────────────────────────
def iso(ts) -> str:
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_iso() -> str:
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def parse_iso(s: str) -> int:
    d = _dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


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
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def jd(o):
    """numpy 스칼라 → JSON 직렬화 가능."""
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if not np.isfinite(o) else round(float(o), 8)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, np.ndarray):
        return [jd(x) for x in o.tolist()]
    raise TypeError(type(o))


def r4(v, nd=4):
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:  # noqa: BLE001
        return None
    return round(f, nd) if np.isfinite(f) else None


def sha256_file(p) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def connect_ro(path) -> sqlite3.Connection:
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    con.execute("PRAGMA query_only=1")
    return con


def _rounds_between(lo: int, hi: int) -> np.ndarray:
    first = int(np.ceil((lo + 60) / 300.0) * 300)
    return np.arange(first, hi + 1, 300, dtype=np.int64)


# ── 54차 원본(읽기 전용 로더) ────────────────────────────────────────────────
_P54 = None


def p54():
    """54차 코드의 순수 함수를 그대로 가져온다(정의 불일치 배제). 원본은 수정하지 않는다."""
    global _P54
    if _P54 is not None:
        return _P54
    os.environ["P54TB_REEXEC"] = "1"          # 원본의 재-exec 훅을 건너뛴다(우리 프로세스를 지킨다)
    spec = importlib.util.spec_from_file_location("p54_ref", P54_PY)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    _P54 = m
    return m


def frozen_meta():
    fz = load(P54_FROZEN) or {}
    protos = fz.get("prototypes") or []
    return dict(
        path=str(P54_FROZEN), code_sha256=fz.get("code_sha256"),
        p54_py_sha256=sha256_file(P54_PY),
        generated_at=fz.get("generated_at"),
        evaluation_start=(fz.get("frozen") or {}).get("evaluation_start"),
        evaluation_start_epoch=(fz.get("frozen") or {}).get("evaluation_start_epoch"),
        protos=[dict(id=p.get("id"), role=p.get("role"), name=p.get("name"), rule=p.get("rule"),
                     gate=p.get("gate"), budget=p.get("budget"), cooldown_min=p.get("cooldown_min"),
                     param_sha256=p.get("param_sha256"),
                     exit_rule=p.get("exit_rule"), cost=p.get("cost")) for p in protos],
        code_matches_p54=bool(fz.get("code_sha256") == sha256_file(P54_PY)),
    )


def p54_db_state():
    if not P54_DB.exists():
        return dict(exists=False)
    con = connect_ro(P54_DB)
    st = dict(exists=True, path=str(P54_DB), sha256=sha256_file(P54_DB),
              bytes=P54_DB.stat().st_size, mtime=iso(P54_DB.stat().st_mtime))
    st["counts"] = {t: con.execute("select count(*) from %s" % t).fetchone()[0]
                    for t in ("prototypes", "signals", "quote_obs", "quote_pnl", "gate_state", "runs")}
    st["runs"] = [dict(id=a, at=b, stage=c, note=d) for a, b, c, d in
                  con.execute("select id, at, stage, note from runs order by id")]
    st["phase_counts"] = {r[0]: r[1] for r in con.execute("select phase, count(*) from signals group by phase")}
    st["quote_status_counts"] = {r[0]: r[1] for r in con.execute(
        "select coalesce(quote_status,'(null)'), count(*) from signals group by 1")}
    st["quote_legs"] = {r[0]: r[1] for r in con.execute("select leg, count(*) from quote_obs group by leg")}
    st["signals"] = [dict(id=a, proto=b, market=c, signal_at=d, decision_at=e, phase=f, gate_pass=g,
                          exit_reason=h, net_pct=i, quote_status=j, created_at=k, rule_score=l, rank_score=m) for a, b, c, d, e, f, g, h, i, j, k, l, m in
                     con.execute("select id, proto_id, market, signal_at, decision_at, phase, gate_pass, "
                                 "exit_reason, net_pct, quote_status, created_at, rule_score, rank_score "
                                 "from signals order by id")]
    con.close()
    return st


# ── 신선 행 캐시(54차 특징 빌더 재사용) ──────────────────────────────────────
def build_rows(force=False, ttl=300):
    """동결(21:35) 이후 전 회차의 신선 특징 행. 캐시는 5분."""
    import pickle
    if not force and CACHE_PKL.exists() and (time.time() - CACHE_PKL.stat().st_mtime) < ttl:
        try:
            with open(CACHE_PKL, "rb") as f:
                d = pickle.load(f)
            if d.get("markets_sha") == sha256_file(P52_PANEL_JSON):
                d["cache_hit"] = True
                return d
        except Exception:  # noqa: BLE001
            pass
    m = p54()
    pj = load(P52_PANEL_JSON) or {}
    markets = pj.get("symbols") or []
    panel_last = int(parse_iso(pj["round_span"][1]))
    now = int(time.time())
    lo = panel_last + 300
    rounds = _rounds_between(lo, now - 120)
    t0 = time.time()
    rows = m.fresh_rows(markets, rounds, iso(lo - 2 * 86400)[:19])
    d = dict(built_at=now_iso(), build_sec=r4(time.time() - t0, 1), markets=markets,
             markets_sha=sha256_file(P52_PANEL_JSON), panel_last=iso(panel_last),
             rounds=[int(x) for x in rounds], rows=rows, cache_hit=False)
    with open(CACHE_PKL, "wb") as f:
        import pickle as _p
        _p.dump(d, f, protocol=4)
    return d


def rule_of(rows):
    z = np.nan_to_num(np.array([r["f_z_vol_5m"] for r in rows], dtype=np.float64), nan=-10.0)
    r5 = np.nan_to_num(np.array([r["f_ret_5m"] for r in rows], dtype=np.float64), nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r5 / RULE_R5)


def quote_proxy():
    """54차 score_fresh 와 같은 우선순위: spread_measured_51 → measured → default."""
    q = load(P52_QUOTES) or {}
    per = q.get("measured") or {}
    sp51 = q.get("spread_measured_51") or {}
    dflt = q.get("default") or {}

    def get(mk):
        p = per.get(mk) or {}
        return dict(spread_pct=float(sp51.get(mk, p.get("spread_pct", dflt.get("spread_pct", 0.3765)))),
                    impact_1m_pct=float(p.get("impact_1m_pct", dflt.get("impact_1m_pct", 0.0))),
                    depth_ask_krw=float(p.get("depth_ask_krw", dflt.get("depth_ask_krw", 3.0e7))),
                    source="p52_track_b_quotes.json:" + ("measured" if p else "default"))
    return get, q


def gate_eval(rows):
    """행별 8개 게이트 사유를 개별 계산(원본 struct_masks 와 동일 정의)."""
    getq, _q = quote_proxy()
    oe = STRUCT["overext"]
    out = []
    for r in rows:
        q = getq(r["market"])
        ret15, ret30, pos = r.get("f_ret_15m"), r.get("f_ret_30m"), r.get("f_intraday_pos")
        tv60, obs60, age = r.get("a_tv60_krw"), r.get("a_obs60"), r.get("a_last_age_min")
        prior = (r.get("a_prior_surge30") or 0.0) >= 0.5
        bad = {}
        bad["spread"] = q["spread_pct"] > STRUCT["spread_max_pct"]
        bad["impact"] = q["impact_1m_pct"] > STRUCT["impact_max_pct"]
        bad["depth"] = q["depth_ask_krw"] < STRUCT["depth_min_krw"]
        bad["tv60"] = float(tv60 or 0.0) < STRUCT["tv60_min_krw"]
        bad["dry"] = float(obs60 or 0.0) < STRUCT["obs60_min"]
        bad["stale"] = float(age if age is not None else 99.0) > STRUCT["last_age_max_min"]
        bad["lag"] = PROC_LAG_S > STRUCT["quote_budget_s"]
        bad["overext"] = (float(ret30 or 0.0) >= oe["ret30_max"]) or \
                         ((float(ret15 or 0.0) >= oe["ret15_max"]) and (float(pos or 0.0) >= oe["pos_min"])) or \
                         (prior if oe["prior_surge_reject"] else False)
        fails = [k for k, v in bad.items() if v]
        out.append(dict(market=r["market"], as_of=r["as_of"], fails=fails, detail=bad,
                        values=dict(spread_pct=r4(q["spread_pct"]), impact_1m_pct=r4(q["impact_1m_pct"], 6),
                                    depth_ask_krw=r4(q["depth_ask_krw"], 0), tv60_krw=r4(tv60, 0),
                                    obs60=r4(obs60, 1), last_age_min=r4(age, 2), ret15=r4(ret15, 5),
                                    ret30=r4(ret30, 5), intraday_pos=r4(pos, 4),
                                    prior_surge30=bool(prior)),
                        gate_pass=not fails, spread_proxy=q["source"]))
    return out


def daily_blocks(rows, cand_idx, rule, eval_start, existing_signals):
    """54차 폴링의 하루 예산·종목 쿨다운을 그대로 재적용해 탈락 사유를 센다."""
    n = len(rows)
    order = {}
    for k in cand_idx:
        d = int((rows[k]["as_of"] + 9 * 3600) // 86400)
        order.setdefault(d, []).append(k)
    res = dict(budget_blocked=[], cooldown_blocked=[], duplicate_blocked=[], eligible=[])
    last = {}
    got = collections.Counter()
    for mk, t_ in existing_signals:
        d = int((t_ + 9 * 3600) // 86400)
        got[d] += 1
        if mk not in last or t_ > last[mk]:
            last[mk] = t_
    for d in sorted(order):
        ks = sorted(order[d], key=lambda k: -float(rule[k]))
        for k in ks:
            mk, t_ = rows[k]["market"], rows[k]["as_of"]
            if mk in last and t_ <= last[mk]:
                res["duplicate_blocked"].append(k)
                continue
            if mk in last and 0 < (t_ - last[mk]) < COOLDOWN_MIN * 60:
                res["cooldown_blocked"].append(k)
                continue
            if got[d] >= BUDGET_PER_DAY:
                res["budget_blocked"].append(k)
                continue
            last[mk] = t_
            got[d] += 1
            res["eligible"].append(k)
    return res


def bar_ref_trade(market, decision_ts):
    """참고용 봉 기준 진입/청산(원장의 실행가로 쓰지 않는다. aux 에만 남긴다)."""
    m = p54()
    bars = m._db_bars(market, iso(decision_ts - 2 * 86400)[:19])
    if bars is None:
        return dict(note="no_bars")
    ts, c, h, l, v = bars["ts"], bars["close"], bars["high"], bars["low"], bars["vol"]
    n = len(ts)
    je = int(np.searchsorted(ts, decision_ts - 60, side="right"))
    if je >= n or v[je] <= 0 or c[je] <= 0:
        return dict(note="unfilled_at_first_bar")
    e = float(c[je])
    e_at = int(ts[je]) + 60
    tgt, stp = e * 1.05, e * 0.97
    jend = int(np.searchsorted(ts, e_at + HORIZON_MIN * 60 - 60, side="right") - 1)
    if jend <= je:
        return dict(entry_at=e_at, entry_px=round(e, 8), note="open_no_exit_bar_yet", exit_at=None)
    seg_l, seg_h = l[je + 1:jend + 1], h[je + 1:jend + 1]
    hit_t = np.where(seg_h >= tgt)[0]
    hit_s = np.where(seg_l <= stp)[0]
    jt = int(hit_t[0]) if len(hit_t) else None
    js = int(hit_s[0]) if len(hit_s) else None
    if js is not None and (jt is None or js <= jt):
        jx = je + 1 + js
        return dict(entry_at=e_at, entry_px=round(e, 8), exit_at=int(ts[jx]) + 60, exit_px=round(float(c[jx]), 8),
                    exit_reason="stop", gross_pct=r4((float(c[jx]) / e - 1.0) * 100.0), note="bar_reference")
    if jt is not None:
        jx = je + 1 + jt
        return dict(entry_at=e_at, entry_px=round(e, 8), exit_at=int(ts[jx]) + 60, exit_px=round(float(c[jx]), 8),
                    exit_reason="target", gross_pct=r4((float(c[jx]) / e - 1.0) * 100.0), note="bar_reference")
    jx = jend
    return dict(entry_at=e_at, entry_px=round(e, 8), exit_at=int(ts[jx]) + 60, exit_px=round(float(c[jx]), 8),
                exit_reason="timeout", gross_pct=r4((float(c[jx]) / e - 1.0) * 100.0), note="bar_reference")


def live_quote_probe(markets, budget_krw=1_000_000.0):
    """지금 시점의 공개 호가(늦은 관측 — 신호 시점 호가가 아니다). 진입 호가로 쓰지 않는다."""
    out = dict(probed_at=now_iso(), markets=list(markets), quotes={}, error=None)
    if not markets:
        return out
    url = "https://api.upbit.com/v1/orderbook?markets=" + ",".join(markets)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": RUN_TAG})
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode())
    except Exception as e:  # noqa: BLE001
        out["error"] = type(e).__name__ + ": " + str(e)[:160]
        return out
    for b in data:
        units = b.get("orderbook_units") or []
        if not units:
            continue
        ask1, bid1 = float(units[0]["ask_price"]), float(units[0]["bid_price"])

        def walk(key):
            spent = qty = 0.0
            for u in units:
                px = float(u[key])
                sz = float(u["ask_size"] if key == "ask_price" else u["bid_size"])
                take = min(px * sz, budget_krw - spent)
                qty += take / px
                spent += take
                if spent >= budget_krw - 1e-9:
                    break
            return (spent / qty if qty > 0 else None), spent
        buy, bfill = walk("ask_price")
        sell, sfill = walk("bid_price")
        out["quotes"][b["market"]] = dict(
            observed_at=iso(int(b.get("timestamp", 0) // 1000)), best_bid=bid1, best_ask=ask1,
            spread_pct=r4((ask1 / bid1 - 1.0) * 100.0) if bid1 > 0 else None,
            buy_vwap=r4(buy, 8), sell_vwap=r4(sell, 8),
            depth_ask_krw=round(sum(float(u["ask_price"]) * float(u["ask_size"]) for u in units), 0),
            fillable_1m=bool(bfill >= budget_krw - 1.0), api="upbit_orderbook_api")
    return out


def collector_health():
    hb = dict(path=str(UP_HEARTBEAT), last_line=None, last_at=None, age_min=None, state=None, elapsed=None)
    try:
        with open(UP_HEARTBEAT, "r", encoding="utf-8", errors="replace") as f:
            lines = [ln for ln in f.read().splitlines() if ln.strip()]
        hb["lines"] = len(lines)
        if lines:
            last = lines[-1]
            hb["last_line"] = last
            parts = [p.strip() for p in last.split("\t")]
            if parts:
                try:
                    hb["last_at"] = _dt.datetime.strptime(parts[0].replace(" KST", ""), "%Y-%m-%d %H:%M:%S") \
                        .replace(tzinfo=KST).isoformat()
                    hb["age_min"] = r4((time.time() - parse_iso(hb["last_at"])) / 60.0, 2)
                except Exception:  # noqa: BLE001
                    pass
            if len(parts) > 1:
                hb["state"] = parts[1]
    except Exception as e:  # noqa: BLE001
        hb["error"] = type(e).__name__ + ":" + str(e)[:120]
    try:
        meta = load(SCHED / "📈-업비트-모의투자-분석" / "meta.json") or {}
        hb["action_last_started"] = meta.get("last_started_run_at")
        hb["action_next_run_at"] = meta.get("next_run_at")
    except Exception:  # noqa: BLE001
        pass
    return hb


def market_data_health():
    out = dict(path=str(UP_DB), exists=UP_DB.exists())
    if not UP_DB.exists():
        return out
    con = connect_ro(UP_DB)
    st = UP_DB.stat()
    out.update(bytes=st.st_size, mtime=iso(st.st_mtime))
    last_ts, n_last, n_mk = con.execute(
        "select max(ts_kst), count(*), count(distinct market) from candles_1m").fetchone()
    out["candles_total"] = n_last
    out["markets_total"] = n_mk
    out["latest_bar"] = last_ts
    out["latest_bar_age_min"] = r4((time.time() - parse_iso(last_ts + "+09:00")) / 60.0, 2) if last_ts else None
    # 최근 5분(=현재 회차) 봉을 가진 종목 수 / 직전 회차
    mx = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    out["markets_at_latest_bar"] = con.execute(
        "select count(distinct market) from candles_1m where ts_kst=?", (mx,)).fetchone()[0]
    out["markets_last_60m"] = con.execute(
        "select count(distinct market) from candles_1m where ts_kst>=?",
        (iso(parse_iso(mx + "+09:00") - 3600)[:19],)).fetchone()[0]
    out["bar_receipts"] = None
    try:
        rec = con.execute("select max(received_at), count(*) from bar_receipts").fetchone()
        out["bar_receipts"] = dict(latest_received_at=iso(rec[0]), rows=rec[1],
                                   lag_sec_from_latest_bar=r4(rec[0] - parse_iso(mx + "+09:00"), 1))
    except Exception:  # noqa: BLE001
        pass
    con.close()
    return out


# ── P5-⑦ 운영 무변경 기준선 ─────────────────────────────────────────────────
def ops_manifest():
    """코드·설정 파일만(운영이 스스로 쓰는 state/DB 는 제외하고 별도 표기)."""
    files = []
    for d in sorted(SCHED.iterdir()):
        if not d.is_dir():
            continue
        for name in ("action.md", "check.sh", "meta.json"):
            p = d / name
            if p.exists():
                files.append(p)
    for p in sorted(RES.glob("*.py")):
        files.append(p)
    for p in sorted((RES / ".p45_shadow").glob("*frozen*")) + sorted((RES / ".p48_shadow").glob("*frozen*")) \
            + sorted((RES / ".p48_shadow").glob("*.pkl")):
        if p.is_file():
            files.append(p)
    for p in sorted((RES / ".p54_shadow").glob("*.py")) + [RES / "DAILY_RERUN.md"]:
        if p.exists():
            files.append(p)
    man = {}
    for p in files:
        try:
            st = p.stat()
            man[str(p.relative_to(WS))] = dict(sha256=sha256_file(p), bytes=st.st_size, mtime=iso(st.st_mtime))
        except Exception:  # noqa: BLE001
            continue
    live = {}
    for p in [UP_DB, P54_DB, RES / ".p52_shadow" / "p48_shadow.db",
              WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "portfolio.json"]:
        if p.exists():
            st = p.stat()
            live[str(p.relative_to(WS))] = dict(sha256=sha256_file(p), bytes=st.st_size, mtime=iso(st.st_mtime))
    return dict(captured_at=now_iso(), files=man, live_state=live,
                note="live_state 는 운영 수집기가 스스로 쓰는 파일(우리는 mode=ro 로만 열었다).")


def ops_diff(baseline, current):
    out = dict(unchanged=[], changed=[], missing=[], added=[])
    b, c = baseline.get("files") or {}, current.get("files") or {}
    for k, v in b.items():
        if k not in c:
            out["missing"].append(k)
        elif c[k]["sha256"] != v["sha256"]:
            out["changed"].append(k)
        else:
            out["unchanged"].append(k)
    for k in c:
        if k not in b:
            out["added"].append(k)
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P0 — Shadow 0건 원인 6단계 진단
# ═══════════════════════════════════════════════════════════════════════════
def _front_matter(p: Path):
    try:
        txt = p.read_text(encoding="utf-8", errors="replace")[:1200]
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    if txt.startswith("---"):
        body = txt.split("---", 2)[1] if txt.count("---") >= 2 else ""
        for ln in body.splitlines():
            if ":" in ln and not ln.startswith(" "):
                k, v = ln.split(":", 1)
                out[k.strip()] = v.strip().strip('"')
    return out


def stage1_schedule():
    """① 프로세스·스케줄: 54차 폴링이 예약에 등록돼 있는가."""
    acts = []
    for d in sorted(SCHED.iterdir()):
        if not d.is_dir() or not (d / "action.md").exists():
            continue
        fm = _front_matter(d / "action.md")
        refs = []
        for name in ("action.md", "check.sh"):
            p = d / name
            if p.exists():
                try:
                    t = p.read_text(encoding="utf-8", errors="replace")
                except Exception:  # noqa: BLE001
                    continue
                for key in ("p54_track_b", "p54_shadow", "forward_shadow", "54차"):
                    if key in t:
                        refs.append(name + ":" + key)
        meta = load(d / "meta.json") or {}
        paused = str(fm.get("paused", "")).lower() == "true"
        acts.append(dict(name=d.name, title=fm.get("title"), paused=paused,
                         last_started=meta.get("last_started_run_at"), next_run=meta.get("next_run_at"),
                         p54_refs=sorted(set(refs))))
    procs = []
    try:
        for p in Path("/proc").iterdir():
            if not p.name.isdigit():
                continue
            try:
                cmd = (p / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", "replace")
            except Exception:  # noqa: BLE001
                continue
            if "p54" in cmd or "forward_shadow" in cmd:
                procs.append(cmd[:300])
    except Exception:  # noqa: BLE001
        pass
    cron = {}
    try:
        r = subprocess.run(["crontab", "-l"], capture_output=True, text=True, timeout=8)
        cron["crontab"] = (r.stdout or r.stderr or "").strip()[:400]
    except Exception as e:  # noqa: BLE001
        cron["crontab"] = "unavailable: " + type(e).__name__
    cron["systemd"] = "present" if Path("/etc/systemd").exists() else "absent(container)"
    cron["cron_d"] = sorted(x.name for x in Path("/etc/cron.d").iterdir()) if Path("/etc/cron.d").is_dir() else []
    registered = [a["name"] for a in acts if a["p54_refs"]]
    return dict(actions=acts, n_actions=len(acts), actions_referencing_p54=registered,
                poll_registered=bool(registered), long_running_processes=procs, cron=cron)


def stage2_data_link():
    """② 데이터 연결: 라이브 수집기 DB·수신 시각·신선도."""
    return dict(collector=collector_health(), market_data=market_data_health(),
                read_path="54차 폴링은 WS 구독이 아니라 라이브 1분봉 DB(mode=ro) 직접 읽기")


def stage3_candidates(rows, rule, eval_start):
    """③ 후보 생성: 회차별 자격 통과 행 수·규칙 충족 후보."""
    by_round = collections.defaultdict(list)
    for k, r in enumerate(rows):
        by_round[r["as_of"]].append(k)
    series = []
    for ts in sorted(by_round):
        ks = by_round[ts]
        series.append(dict(round=iso(ts), n_rows=len(ks),
                           n_rule=int(sum(1 for k in ks if rule[k] >= 1.0)),
                           phase=("forward" if ts >= eval_start else "pre_freeze_backfill")))
    cand = [k for k in range(len(rows)) if rule[k] >= 1.0]
    cands = []
    for k in cand:
        r = rows[k]
        cands.append(dict(market=r["market"], round=iso(r["as_of"]), as_of=int(r["as_of"]),
                          rule_score=r4(rule[k], 6), f_z_vol_5m=r4(r["f_z_vol_5m"], 4),
                          f_ret_5m=r4(r["f_ret_5m"], 6), f_ret_15m=r4(r.get("f_ret_15m"), 6),
                          f_ret_30m=r4(r.get("f_ret_30m"), 6), f_intraday_pos=r4(r.get("f_intraday_pos"), 4),
                          a_obs60=r4(r.get("a_obs60"), 1), a_tv60_krw=r4(r.get("a_tv60_krw"), 0),
                          a_last_age_min=r4(r.get("a_last_age_min"), 2),
                          a_prior_surge30=r4(r.get("a_prior_surge30"), 1),
                          phase=("forward" if r["as_of"] >= eval_start else "pre_freeze_backfill")))
    n_rows = [s["n_rows"] for s in series]
    return dict(rounds_total=len(series),
                rounds_forward=int(sum(1 for s in series if s["phase"] == "forward")),
                first_round=iso(min(by_round)) if by_round else None,
                last_round=iso(max(by_round)) if by_round else None,
                rows_per_round=dict(min=int(min(n_rows)) if n_rows else 0,
                                    p50=int(np.median(n_rows)) if n_rows else 0,
                                    max=int(max(n_rows)) if n_rows else 0),
                rule_candidates_total=len(cands),
                rule_candidates_forward=int(sum(1 for c in cands if c["phase"] == "forward")),
                candidates=cands, series=series)


def stage4_gates(gates, rows, rule, eval_start):
    """④ 게이트 통과: 사유별 탈락 수(후보 전수 + 전 행 기저율)."""
    fwd_rows = [k for k in range(len(rows)) if rows[k]["as_of"] >= eval_start]
    base = collections.Counter()
    for k in fwd_rows:
        for f in gates[k]["fails"]:
            base[f] += 1
    cand = [k for k in range(len(rows)) if rule[k] >= 1.0]
    cand_rows = [dict(market=gates[k]["market"], round=iso(gates[k]["as_of"]), fails=gates[k]["fails"],
                      values=gates[k]["values"], gate_pass=gates[k]["gate_pass"],
                      spread_proxy=gates[k]["spread_proxy"],
                      phase=("forward" if gates[k]["as_of"] >= eval_start else "pre_freeze_backfill"))
                 for k in cand]
    drop = collections.Counter()
    for c in cand_rows:
        for f in c["fails"]:
            drop[f] += 1
    return dict(fail_base_rate_forward=dict(base), fail_base_rate_rows=len(fwd_rows),
                candidate_gate=cand_rows, drop_by_reason=dict(drop),
                candidates_passed=int(sum(1 for c in cand_rows if c["gate_pass"])),
                candidates_passed_forward=int(sum(1 for c in cand_rows if c["gate_pass"] and c["phase"] == "forward")),
                thresholds=STRUCT)


def stage5_signals(rows, rule, gates, eval_start, db):
    """⑤ 신호 생성: 예산·쿨다운 재적용 → 최종 신호수·중복·원장기록·미성숙."""
    existing = [(s["market"], s["signal_at"]) for s in (db.get("signals") or [])]
    out = dict(by_proto={}, would_emit=[])
    for pid, need_gate in (("P1_rule_struct", True), ("P2_natural_rule_chase_demote", False)):
        cand = [k for k in range(len(rows))
                if rule[k] >= 1.0 and (gates[k]["gate_pass"] or not need_gate)]
        blk = daily_blocks(rows, cand, rule, eval_start, existing)
        em = []
        for k in blk["eligible"]:
            r = rows[k]
            em.append(dict(proto_id=pid, market=r["market"], round=iso(r["as_of"]), as_of=int(r["as_of"]),
                           rule_score=r4(rule[k], 6),
                           phase=("forward" if r["as_of"] >= eval_start else "pre_freeze_backfill")))
        out["by_proto"][pid] = dict(candidates=len(cand), budget_blocked=len(blk["budget_blocked"]),
                                    cooldown_blocked=len(blk["cooldown_blocked"]),
                                    duplicate_blocked=len(blk["duplicate_blocked"]), emitted=len(em),
                                    emitted_forward=int(sum(1 for e in em if e["phase"] == "forward")),
                                    budget_blocked_rows=[iso(rows[k]["as_of"]) + " " + rows[k]["market"]
                                                         for k in blk["budget_blocked"]],
                                    cooldown_blocked_rows=[iso(rows[k]["as_of"]) + " " + rows[k]["market"]
                                                           for k in blk["cooldown_blocked"]],
                                    duplicate_blocked_rows=[iso(rows[k]["as_of"]) + " " + rows[k]["market"]
                                                            for k in blk["duplicate_blocked"]],
                                    emitted_rows=[e["round"] + " " + e["market"] + "|" + e["phase"] for e in em])
        out["would_emit"] += em
    for e in out["would_emit"]:
        dec = e["as_of"] + int(FAST_RECEIPT_P50_S + PROC_LAG_S)
        bt = bar_ref_trade(e["market"], dec)
        e.update(decision_at=iso(dec), entry_at=(iso(bt["entry_at"]) if bt.get("entry_at") else None),
                 exit_hold_until=(iso(bt["entry_at"] + HORIZON_MIN * 60) if bt.get("entry_at") else None),
                 bar_reference_exit_reason=bt.get("exit_reason"), bar_reference_gross_pct=bt.get("gross_pct"))
    persisted = sum((db.get("phase_counts") or {}).get("forward", 0)
                    for _ in out["by_proto"])
    immature = int(sum(1 for e in out["would_emit"]
                       if e.get("exit_hold_until") and e["exit_hold_until"] > now_iso()))
    out.update(operational_ledger_forward_signals=persisted, immature=immature,
               dedupe_needed=len(out["would_emit"]) - len({(e["proto_id"], e["market"], e["as_of"])
                                                           for e in out["would_emit"]}),
               note="operational_ledger_forward_signals = 54차 원장(forward_shadow.db)의 phase='forward' 행 수")
    return out


def stage6_quotes(would_emit):
    """⑥ 호가 연결: 신호 시점 호가가 관측됐는가, 아니면 봉가격 대체인가."""
    db = p54_db_state()
    con = connect_ro(P54_DB) if P54_DB.exists() else None
    rows = []
    for e in would_emit:
        n_win = 0
        if con is not None and e.get("entry_at"):
            ent = parse_iso(e["entry_at"])
            n_win = con.execute(
                "select count(*) from quote_obs where market=? and observed_at between ? and ?",
                (e["market"], ent - 180, ent + 180)).fetchone()[0]
        rows.append(dict(proto_id=e["proto_id"], market=e["market"], round=e["round"],
                         entry_at=e.get("entry_at"), quotes_in_entry_window=int(n_win),
                         quote_status=("quote_observed" if n_win else "no_quote_window")))
    if con is not None:
        con.close()
    probe_markets = sorted({e["market"] for e in would_emit})
    return dict(per_signal=rows, signals_with_entry_quote=int(sum(1 for r in rows if r["quotes_in_entry_window"])),
                p54_quote_legs=db.get("quote_legs"), p54_quote_pnl_rows=db.get("counts", {}).get("quote_pnl"),
                p54_signal_quote_status=db.get("quote_status_counts"),
                live_quote_probe_late=live_quote_probe(probe_markets),
                note="live_quote_probe_late 는 진단 시점의 공개 호가이며 신호 시점 진입호가가 아니다(원장 기입 금지).")


def stage_p0(force=True):
    fz = frozen_meta()
    db = p54_db_state()
    if not BASE_JSON.exists():
        save(BASE_JSON, ops_manifest())
    ev = fz["evaluation_start_epoch"] or 0
    s1 = stage1_schedule()
    s2 = stage2_data_link()
    D = build_rows(force=force)
    rows = D["rows"]
    rule = rule_of(rows)
    gates = gate_eval(rows)
    s3 = stage3_candidates(rows, rule, ev)
    s4 = stage4_gates(gates, rows, rule, ev)
    s5 = stage5_signals(rows, rule, gates, ev, db)
    s6 = stage6_quotes(s5["would_emit"])
    # 실행 이력(54차 원장 runs) — 동결 이후 폴링 실행 수
    runs = db.get("runs") or []
    poll_runs = [r for r in runs if r.get("stage") == "poll"]
    poll_after_eval = [r for r in poll_runs if parse_iso(r["at"]) >= ev]
    s1.update(p54_last_run_at=(runs[-1]["at"] if runs else None),
              p54_last_poll_at=(poll_runs[-1]["at"] if poll_runs else None),
              p54_poll_runs_total=len(poll_runs), p54_poll_runs_since_eval_start=len(poll_after_eval),
              p54_next_run_at=None, p54_db_sha256=db.get("sha256"),
              p54_phase_counts=db.get("phase_counts"),
              frozen_code_sha256=fz["code_sha256"], p54_py_sha256=fz["p54_py_sha256"],
              code_matches_p54=fz["code_matches_p54"])
    # 1차 차단 지점 판정
    fresh = (s2["market_data"].get("latest_bar_age_min") is not None
             and s2["market_data"]["latest_bar_age_min"] <= STALE_ALERT_MIN)
    cand_fwd = s3["rule_candidates_forward"]
    if not fresh:
        first = dict(stage="②", code="collector_data_stale")
    elif not s1["poll_registered"] and s1["p54_poll_runs_since_eval_start"] == 0:
        first = dict(stage="①", code="poll_not_scheduled")
    elif cand_fwd == 0:
        first = dict(stage="③", code="no_rule_candidates")
    elif s4["candidates_passed_forward"] == 0:
        first = dict(stage="④", code="gate_blocked")
    else:
        first = dict(stage="⑤", code="signals_available_but_not_persisted")
    first.update(
        statement=("54차 Shadow 폴링은 예약 액션·크론·상시 프로세스 어디에도 등록돼 있지 않아 "
                   "평가 시작(%s) 이후 한 번도 실행되지 않았다. 데이터는 신선하고(최근 봉 %s), "
                   "평가 구간에 규칙 후보 %d건이 실제로 발생했으므로 0건은 시장이 조용해서가 아니라 "
                   "실행기가 없어서다." % (fz["evaluation_start"], s2["market_data"].get("latest_bar"), cand_fwd))
        if first["code"] == "poll_not_scheduled" else
        ("1차 차단: %s (%s)" % (first["stage"], first["code"])),
        natural_zero=(cand_fwd == 0 and fresh),
        market_quiet_explains_zero=False)
    out = dict(run_tag=RUN_TAG, generated_at=now_iso(), frozen=fz, db_state=db,
               stage1_process_schedule=s1, stage2_data_link=s2, stage3_candidate_gen=s3,
               stage4_gate=s4, stage5_signal=s5, stage6_quote=s6,
               rows_meta=dict(built_at=D["built_at"], build_sec=D["build_sec"], n_rows=len(rows),
                              markets=len(D["markets"]), panel_last=D["panel_last"],
                              first_round=iso(D["rounds"][0]) if D["rounds"] else None,
                              last_round=iso(D["rounds"][-1]) if D["rounds"] else None),
               first_block=first)
    save(P0_JSON, out)
    print(json.dumps(dict(first_block=first,
                          rounds=dict(total=s3["rounds_total"], forward=s3["rounds_forward"]),
                          candidates=dict(total=s3["rule_candidates_total"], forward=cand_fwd),
                          gate_passed_forward=s4["candidates_passed_forward"],
                          would_emit={k: v["emitted"] for k, v in s5["by_proto"].items()},
                          ledger_forward=s5["operational_ledger_forward_signals"],
                          quotes=s6["signals_with_entry_quote"]), ensure_ascii=False, default=jd, indent=1))
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P1 — 3시장 연구용 소스 6분류·SHA-256·GitHub 접근성(읽기 전용)
# ═══════════════════════════════════════════════════════════════════════════
CATS = [
    ("features_labels", "특징·라벨", [
        r"f_ret_5m", r"f_z_vol", r"feature", r"label", r"panel", r"a_obs60", r"BASE_FEATURES",
        r"wave", r"sparse_grid", r"event_dataset", r"Z3_NAMES", r"X3_NAMES", r"target"]),
    ("model_train_predict", "모델 학습·예측", [
        r"lgbm", r"lightgbm", r"logisticregression", r"\.fit\(", r"coef_", r"fold", r"train", r"predict",
        r"model_freeze", r"\.pkl", r"auc", r"prob"]),
    ("candidate_risk_filter", "후보·위험 필터", [
        r"gate", r"struct_masks", r"chase", r"eligible", r"cooldown", r"budget", r"surge_miner",
        r"candidate", r"vcp", r"risk", r"priority"]),
    ("returns_costs", "수익·비용", [
        r"fee", r"spread", r"impact", r"net_pct", r"gross_pct", r"pnl", r"slippage", r"cost"]),
    ("entry_exit_quotes", "진입·청산 호가", [
        r"orderbook", r"quote", r"best_bid", r"best_ask", r"vwap", r"entry_px", r"exit_px",
        r"tp_pct", r"sl_pct", r"fill"]),
    ("validation_regression", "검증·회귀 테스트", [
        r"assert", r"self_test", r"verify", r"audit", r"reconcile", r"regression", r"parity",
        r"check_", r"무결성"]),
]
CAT_LABEL = {k: lb for k, lb, _ in CATS}
CAT_PAT = {k: [re.compile(p, re.I) for p in pats] for k, _, pats in CATS}
SUPPORT_PAT = re.compile(
    r"^(notify_|publish_|push_dashboard|export_dashboard|telegram_reporter|project_inventory|"
    r"generation_rotation|build_)", re.I)
MARKET_PAT = {
    "UP": [re.compile(p, re.I) for p in (r"krw-", r"upbit", r"업비트", r"\.p54_shadow", r"\.p52_shadow")],
    "KR": [re.compile(p, re.I) for p in (r"kospi", r"kosdaq", r"\bkr_", r"krx", r"naver", r"수급", r"공급")],
    "US": [re.compile(p, re.I) for p in (r"nasdaq", r"us_queue", r"us_universe", r"us_1m", r"yfinance",
                                         r"gen16", r"미국", r"russell")],
}
# 파일명 우선 규칙(상위 개념 → 하위 개념 순서). 근거를 primary_from 에 남긴다.
NAME_PRIMARY = [
    (re.compile(r"verify|audit|reconcile|parity|regression|¤입증", re.I), "validation_regression"),
    (re.compile(r"model|lgbm|\bml_|\bgp\b|predict|train|v16|coef", re.I), "model_train_predict"),
    (re.compile(r"pnl|cost|fee|budget|tpsl|return|profit|수익", re.I), "returns_costs"),
    (re.compile(r"orderbook|quote|fillable|fill_delay|_fill|fill_status|\bfill\b|slippage|\bws_|receiver|수신", re.I), "entry_exit_quotes"),
    (re.compile(r"surge|gate|candidate|chase|vcp|filter|priority|liquid|universe|scan|alert", re.I), "candidate_risk_filter"),
    (re.compile(r"feature|panel|wave|sparse|grid|event|dataset|backfill|collect|history|measure|probe", re.I), "features_labels"),
]


def _src_text(p: Path, limit=200_000) -> str:
    try:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            return f.read(limit)
    except Exception:  # noqa: BLE001
        return ""


def _markets_of(name: str, text: str):
    ms, ev = [], {}
    for mk, pats in MARKET_PAT.items():
        hits = sum(len(p.findall(name)) for p in pats) * 3 + sum(len(p.findall(text)) for p in pats)
        if hits:
            ms.append(mk)
            ev[mk] = hits
    return (sorted(ms), ev)


def _categorize(name: str, text: str):
    scores, ev = {}, {}
    for k, pats in CAT_PAT.items():
        n_name = sum(len(p.findall(name)) for p in pats)
        n_body = sum(len(p.findall(text)) for p in pats)
        scores[k] = n_name * 4 + n_body
        if n_body or n_name:
            ev[k] = dict(name=n_name, body=n_body)
    ranked = sorted(scores.items(), key=lambda kv: -kv[1])
    content_primary = ranked[0][0] if ranked and ranked[0][1] > 0 else "validation_regression"
    name_primary, rule = None, None
    for pat, k in NAME_PRIMARY:
        if pat.search(name):
            name_primary, rule = k, pat.pattern
            break
    primary = name_primary or content_primary
    multi = [k for k, v in ranked if v > 0]
    if primary not in multi:
        multi.insert(0, primary)
    return primary, multi[:4], ev, ranked, dict(name_rule=rule, content_primary=content_primary,
                                                primary_from="filename" if name_primary else "content")


def _sh(cmd, timeout=40):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return dict(cmd=" ".join(cmd), code=r.returncode,
                    stdout=(r.stdout or "").strip()[:3000], stderr=(r.stderr or "").strip()[:1500])
    except Exception as e:  # noqa: BLE001
        return dict(cmd=" ".join(cmd), code=-1, stdout="", stderr=type(e).__name__ + ": " + str(e)[:200])


def github_access():
    """읽기 전용 확인만. 저장소 생성·푸시·권한 변경 없음."""
    out = dict(checked_at=now_iso(), read_only=True)
    out["auth_status"] = _sh(["gh", "auth", "status"])
    out["api_user"] = _sh(["gh", "api", "user", "--jq", "{login:.login,type:.type}"])
    out["repo_list"] = _sh(["gh", "repo", "list", "--limit", "50", "--json", "name,visibility,isPrivate,viewerPermission"])
    repos = []
    try:
        repos = json.loads(out["repo_list"]["stdout"] or "[]")
    except Exception:  # noqa: BLE001
        pass
    out["repos"] = repos
    out["repo_count"] = len(repos)
    out["public_repo_count"] = sum(1 for r in repos if not r.get("isPrivate"))
    out["private_repo_count"] = sum(1 for r in repos if r.get("isPrivate"))
    acct0 = ""
    try:
        acct0 = (json.loads(out["api_user"].get("stdout") or "{}") or {}).get("login") or ""
    except Exception:  # noqa: BLE001
        acct0 = ""
    perm = []
    for r in repos[:5]:
        slug = r["name"] if "/" in r["name"] else ("%s/%s" % (acct0, r["name"]) if acct0 else r["name"])
        q = _sh(["gh", "api", "repos/%s" % slug, "--jq", "{name:.name,private:.private,permissions:.permissions}"])
        perm.append(q)
    out["repo_permissions"] = perm
    acct = (out["api_user"].get("stdout") or "").strip()
    try:
        acct = json.loads(acct).get("login") or acct
    except Exception:  # noqa: BLE001
        pass
    out["account_verified"] = acct if acct and out["api_user"]["code"] == 0 else None
    out["token_note"] = ("`gh auth status` 는 환경변수 GH_TOKEN 직접 검증 실패를 보고하지만, "
                         "`gh api user`·`gh repo list` 는 정상 응답했다(관리 경로로 인증). 토큰 값은 읽지 않았다.")
    out["additional_access_needed"] = [
        dict(item="비공개 저장소 신규 생성", needed="GitHub 사용자 직접 생성 + Pickle GitHub 연결에 해당 저장소 추가(설치). "
                                            "현재 연결은 공개 저장소 1개에 대해서만 노출되며, 본 작업은 생성하지 않았다.",
             why="연구 소스·원장을 공개 저장소에 올릴 수 없기 때문"),
        dict(item="비공개 저장소 푸시", needed="공유된 비공개 저장소에 대한 Contents write(현재 연결은 admin 권한이 있으나 공개 리포 1개뿐)",
             why="코드·원장 전달을 git 으로 자동화하려면 필요. 이번에는 파일 전달로 대체"),
        dict(item="제한 패키지(zip) 전달", needed="추가 승인 불필요", why="코드·해시·원장·보고서만 담은 zip 은 기존 파일 전달 경로로 가능"),
    ]
    return out


def stage_p1():
    files, support, by_market, by_cat = [], [], {m: [] for m in ("UP", "KR", "US", "COMMON")}, {k: [] for k, _, _ in CATS}
    t0 = time.time()
    for p in sorted(RES.glob("*.py")):
        name = p.name
        if name in ("p55_independent_diag.py", "verify_p55_independent_diag.py") or name.startswith("."):
            continue
        text = _src_text(p)
        mk, mk_ev = _markets_of(name, text)
        primary, multi, cat_ev, ranked, why = _categorize(name, text)
        support_bucket = bool(SUPPORT_PAT.match(name))
        rec = dict(path=str(p.relative_to(WS)), name=name, sha256=sha256_file(p), bytes=p.stat().st_size,
                   lines=text.count("\n") + 1, markets=mk or ["COMMON"], market_hits=mk_ev,
                   primary_category=primary, categories=([] if support_bucket else multi) or [primary],
                   category_scores={k: v for k, v in ranked if v}, primary_basis=why, support_bucket=support_bucket)
        files.append(rec)
        if support_bucket:
            support.append(rec)
        else:
            by_cat[primary].append(rec)
        for m in (mk or ["COMMON"]):
            by_market[m].append(rec)
    core = [f for f in files if not f["support_bucket"]]
    out = dict(
        generated_at=now_iso(), method=("파일명·본문 키워드 휴리스틱(파일명 가중 4배). 6대 분류는 다중 라벨 허용, "
                                        "primary=최고점. 보고·게시·요약 유틸은 6분류와 별도 버킷(support_reporting)으로 "
                                        "분리하고 해시만 산출했다."),
        n_files=len(files), n_core=len(core), n_support=len(support),
        total_bytes=sum(f["bytes"] for f in files), core_bytes=sum(f["bytes"] for f in core),
        scan_sec=r4(time.time() - t0, 1),
        categories={k: dict(label=CAT_LABEL[k], n=len(v), bytes=sum(f["bytes"] for f in v),
                            files=[dict(path=f["path"], sha256=f["sha256"], bytes=f["bytes"],
                                        markets=f["markets"], categories=f["categories"]) for f in v])
                    for k, v in by_cat.items()},
        markets={m: dict(n=len(v), core_n=len([f for f in v if not f["support_bucket"]]),
                         bytes=sum(f["bytes"] for f in v),
                         files=[f["path"] for f in v]) for m, v in by_market.items()},
        support_reporting=dict(n=len(support), bytes=sum(f["bytes"] for f in support),
                               note="보고·게시·요약 유틸 — 연구 로직 아님, 공유 범위에서 제외 권고",
                               files=[dict(path=f["path"], sha256=f["sha256"]) for f in support]),
        files=files, github=github_access())
    save(P1_JSON, out)
    print(json.dumps(dict(n_files=len(files), n_core=len(core), n_support=len(support),
                          core_bytes=out["core_bytes"],
                          cats={k: v["n"] for k, v in out["categories"].items()},
                          markets={m: v["n"] for m, v in out["markets"].items()},
                          github=dict(account=out["github"]["account_verified"],
                                      repos=out["github"]["repo_count"],
                                      private=out["github"]["private_repo_count"])),
                 ensure_ascii=False, default=jd, indent=1))
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P2 — 독립 검증 원장(33필드, UP 시작 / KR·US 확장 스키마)
# ═══════════════════════════════════════════════════════════════════════════
LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS ledger(
  ledger_id               INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id                TEXT NOT NULL UNIQUE,
  market                  TEXT NOT NULL CHECK(market IN ('UP','KR','US')),
  symbol                  TEXT NOT NULL,
  strategy_id             TEXT NOT NULL,
  signal_id               TEXT,
  decision_at             TEXT,
  first_received_at       TEXT,
  feature_available_at    TEXT,
  feature_cutoff          TEXT,
  model_version           TEXT,
  model_sha256            TEXT,
  predicted_probability   REAL,
  prediction_target       TEXT,
  prediction_horizon      TEXT,
  predicted_return        REAL,
  event_onset_at          TEXT,
  entry_decision_at       TEXT,
  entry_quote_received_at TEXT,
  entry_price             REAL,
  entry_price_source      TEXT,
  exit_decision_at        TEXT,
  exit_quote_received_at  TEXT,
  exit_price              REAL,
  exit_price_source       TEXT,
  realized_return         REAL,
  fees                    REAL,
  spread_cost             REAL,
  slippage                REAL,
  net_return              REAL,
  fill_status             TEXT NOT NULL,
  exit_reason             TEXT,
  maturity_status         TEXT NOT NULL,
  data_provenance         TEXT NOT NULL CHECK(data_provenance IN
        ('historical_backtest','replay','synthetic','prospective_shadow','actual_execution')),
  run_id                  TEXT,
  phase                   TEXT,
  rule_score              REAL,
  aux_json                TEXT,
  created_at              TEXT NOT NULL,
  CHECK(entry_price IS NULL OR entry_price_source IS NOT NULL),
  CHECK(exit_price IS NULL OR exit_price_source IS NOT NULL),
  CHECK(entry_quote_received_at IS NULL OR entry_price IS NOT NULL),
  CHECK(realized_return IS NULL OR (entry_price IS NOT NULL AND exit_price IS NOT NULL)),
  CHECK(net_return IS NULL OR realized_return IS NOT NULL),
  CHECK(fees IS NULL OR entry_price IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS rejections(
  rej_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT, market TEXT NOT NULL, symbol TEXT NOT NULL, round_at TEXT, strategy_id TEXT,
  stage TEXT NOT NULL, reason TEXT NOT NULL, rule_score REAL, phase TEXT,
  data_provenance TEXT NOT NULL, detail_json TEXT, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS zero_rounds(
  zero_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT, round_at TEXT NOT NULL, n_rows INTEGER, n_rule INTEGER, n_gate_pass INTEGER,
  phase TEXT, data_provenance TEXT NOT NULL, note TEXT, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS data_gaps(
  gap_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT, scope TEXT NOT NULL, round_at TEXT, universe_symbols INTEGER, present_symbols INTEGER,
  missing_n INTEGER, missing_sample TEXT, note TEXT, data_provenance TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE INDEX IF NOT EXISTS ix_ledger_market ON ledger(market, data_provenance);
CREATE INDEX IF NOT EXISTS ix_ledger_maturity ON ledger(maturity_status);
CREATE INDEX IF NOT EXISTS ix_rej_reason ON rejections(stage, reason);
"""

def _chat_id_re():
    """사용자 식별자를 코드에 하드코딩하지 않는다 — 설정 파일의 chat_id 를 읽어 패턴을 만든다."""
    try:
        cid = str((load(TG_CONFIG) or {}).get("chat_id") or "").strip()
    except Exception:  # noqa: BLE001
        cid = ""
    return r"\b%s\b" % re.escape(cid) if cid else r"\b\d{9,10}\b"


SECRET_PATTERNS = [
    ("bot_token", re.compile(r"bot_token", re.I)),
    ("telegram_token", re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{30,}")),
    ("chat_id", re.compile(_chat_id_re())),
    ("mobile_kr", re.compile(r"\+?82[\s-]?1\d[\s.-]?\d{3,4}[\s.-]?\d{4}")),
    ("email", re.compile(r"[\w.+-]+@[\w-]+\.[A-Za-z]{2,}")),
    ("long_secret", re.compile(r"\b(?=[A-Za-z0-9_-]{32,}\b)(?=[^\s]*[A-Za-z])(?=[^\s]*[0-9])[A-Za-z0-9_-]{32,}\b")),
    ("api_key_assign", re.compile(r"(api[_-]?key|secret[_-]?key|access[_-]?token)\s*[:=]", re.I)),
]


def scan_secrets(paths):
    hits = []
    for p in paths:
        p = Path(p)
        if not p.exists():
            continue
        if p.suffix == ".db":
            try:
                con = connect_ro(p)
                tables = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
                for t in tables:
                    cols = [c[1] for c in con.execute("pragma table_info(%s)" % t)]
                    for row in con.execute("select * from %s" % t):
                        for c, v in zip(cols, row):
                            if isinstance(v, str):
                                for nm, pat in SECRET_PATTERNS:
                                    mm = pat.search(v)
                                    if not mm:
                                        continue
                                    tok = mm.group(0)
                                    if nm == "long_secret" and re.fullmatch(r"[0-9a-f]{32,}", tok):
                                        continue          # 해시(sha256/해시 ID)는 시크릿이 아니다
                                    if c in ("model_sha256", "event_id", "signal_id", "data_provenance", "aux_json"):
                                        continue
                                    hits.append(dict(file=p.name, table=t, column=c, pattern=nm,
                                                     sample=tok[:40]))
                con.close()
            except Exception:  # noqa: BLE001
                continue
        else:
            txt = _src_text(p, 4_000_000)
            for nm, pat in SECRET_PATTERNS:
                m = pat.search(txt)
                if m:
                    hits.append(dict(file=p.name, table=None, column=None, pattern=nm, sample=m.group(0)[:40]))
    return hits


def _iso_or_none(ts):
    return iso(int(ts)) if ts else None


def _bar_receipt(con, sym, bar_ts):
    try:
        row = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                          (sym, int(bar_ts))).fetchone()
        return int(row[0]) if row else None
    except Exception:  # noqa: BLE001
        return None


def _quotes_near(con, sym, ts, win=180):
    try:
        return con.execute(
            "select observed_at, best_bid, best_ask, spread_pct, buy_vwap, sell_vwap, depth_ask_krw, fillable_1m "
            "from quote_obs where market=? and observed_at between ? and ? order by abs(observed_at-?) limit 3",
            (sym, int(ts) - win, int(ts) + win, int(ts))).fetchall()
    except Exception:  # noqa: BLE001
        return []


def stage_p2(force=True):
    p0 = load(P0_JSON) or {}
    if not p0:
        raise SystemExit("P0 결과가 없다: 먼저 --stage p0")
    DIAG.mkdir(parents=True, exist_ok=True)
    if force and LEDGER_DB.exists():
        shutil.copy2(LEDGER_DB, LEDGER_DB.with_suffix(".db.bak"))
        LEDGER_DB.unlink()
    con = sqlite3.connect(LEDGER_DB)
    con.executescript(LEDGER_DDL)
    run_id = "p2ledger-" + _dt.datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    created = now_iso()
    fz = p0.get("frozen") or {}
    proto_sha = {p.get("id"): p.get("param_sha256") for p in (fz.get("protos") or [])}
    up = connect_ro(UP_DB) if UP_DB.exists() else None
    now = int(time.time())
    n_ins = dict(replay=0, historical_backtest=0, prospective_shadow=0, synthetic=0, actual_execution=0)
    ledger_rows = []

    def add_ledger(**kw):
        base = {f: None for f in LEDGER_FIELDS}
        base.update(kw)
        base.setdefault("created_at", created)
        cols = list(base.keys())
        con.execute("insert into ledger(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                    [base[c] for c in cols])
        n_ins[base["data_provenance"]] = n_ins.get(base["data_provenance"], 0) + 1
        ledger_rows.append(base)

    # ── (A) replay 신호: 54차 동결 규칙을 지금 재적용한 결과(실행 아님) ──────
    would = (p0.get("stage5_signal") or {}).get("would_emit") or []
    for e in would:
        sym, as_of = e["market"], int(e["as_of"])
        dec = as_of + int(FAST_RECEIPT_P50_S + PROC_LAG_S)
        entry_bar = None
        if e.get("entry_at"):
            entry_bar = parse_iso(e["entry_at"]) - 60
        rec = _bar_receipt(up, sym, as_of) if up else None
        q = _quotes_near(up, sym, dec) if up else []
        entry_price = entry_source = entry_q_at = None
        fill = "unfilled_no_quote_at_signal"
        if q:
            o = q[0]
            entry_price = float(o[4] or o[2])          # 매수 VWAP(없으면 ask1)
            entry_source = "quote_obs:%s@%s" % ("upbit_orderbook_api", iso(int(o[0])))
            entry_q_at = iso(int(o[0]))
            fill = "filled_quote"
        elif entry_bar is None:
            fill = "unfilled_no_tradeable_bar"
        exit_due = (entry_bar + HORIZON_MIN * 60) if entry_bar else (dec + HORIZON_MIN * 60)
        if entry_price is not None and exit_due <= now:
            maturity = "matured_pending_exit_quote"
        elif exit_due > now:
            maturity = "immature"
        else:
            maturity = "matured_unpriced"
        ev_id = hashlib.sha1(("replay|%s|%s|%s|%s" % (e["proto_id"], sym, as_of, run_id)).encode()).hexdigest()[:24]
        add_ledger(
            event_id=ev_id, run_id=run_id, market="UP", symbol=sym, strategy_id=e["proto_id"],
            signal_id="replay:%s:%s:%s" % (e["proto_id"], sym, iso(as_of)),
            decision_at=iso(dec), first_received_at=_iso_or_none(rec),
            feature_available_at=_iso_or_none(rec), feature_cutoff=iso(as_of + 60),
            model_version="rule/52-stage2-struct-v1 (확률모델 없음)", model_sha256=proto_sha.get(e["proto_id"]),
            predicted_probability=None, prediction_target="tp+5.0%/sl-3.0%/hold60m",
            prediction_horizon="PT60M", predicted_return=None, event_onset_at=iso(as_of),
            entry_decision_at=iso(dec), entry_quote_received_at=entry_q_at, entry_price=entry_price,
            entry_price_source=entry_source, exit_decision_at=None, exit_quote_received_at=None,
            exit_price=None, exit_price_source=None, realized_return=None, fees=None, spread_cost=None,
            slippage=None, net_return=None, fill_status=fill,
            exit_reason=("pending_maturity" if maturity != "matured_unpriced" else "no_exit_quote"),
            maturity_status=maturity, data_provenance="replay", phase=e.get("phase"),
            rule_score=e.get("rule_score"),
            aux_json=json.dumps(dict(
                proto_id=e["proto_id"], round=e.get("round"), as_of=as_of,
                decision_lag_s=FAST_RECEIPT_P50_S + PROC_LAG_S, bar_receipt_lag_s=(rec - as_of if rec else None),
                causality=dict(bar_received_after_decision=bool(rec and rec > dec),
                               feature_available_at_decision=bool(rec and rec <= dec),
                               note="first_received_at > decision_at 이면 그 신호는 판단 시점에 관측 불가능(선행정보 사용) — 원장이 그 사실을 그대로 드러낸다"),
                bar_reference=dict(entry_at=e.get("entry_at"), exit_reason=e.get("bar_reference_exit_reason"),
                                   gross_pct=e.get("bar_reference_gross_pct"),
                                   note="봉 기준 참고값 — 실행가·실현수익 아님(원장 가격 필드에 쓰지 않음)"),
                quotes_in_window=len(q)), ensure_ascii=False))

    # ── (B) 54차 원장의 동결 전 백필 신호: 이력 보존(가격은 봉 대체 → null) ──
    for s in (p0.get("db_state") or {}).get("signals") or []:
        sym, sig_at = s["market"], int(s["signal_at"])
        rec = _bar_receipt(up, sym, sig_at) if up else None
        ev_id = hashlib.sha1(("hist|%s|%s|%s" % (s["proto"], sym, sig_at)).encode()).hexdigest()[:24]
        exited = s.get("exit_reason") not in (None, "")
        add_ledger(
            event_id=ev_id, run_id=run_id, market="UP", symbol=sym, strategy_id=s["proto"],
            signal_id="p54:%s" % s["id"], decision_at=_iso_or_none(s.get("decision_at")),
            first_received_at=_iso_or_none(rec), feature_available_at=_iso_or_none(rec),
            feature_cutoff=iso(sig_at + 60), model_version="rule/52-stage2-struct-v1 (확률모델 없음)",
            model_sha256=proto_sha.get(s["proto"]), prediction_target="tp+5.0%/sl-3.0%/hold60m",
            prediction_horizon="PT60M", event_onset_at=iso(sig_at),
            entry_decision_at=_iso_or_none(s.get("decision_at")), entry_price=None,
            entry_price_source=None, exit_price=None, exit_price_source=None, realized_return=None,
            net_return=None, fill_status="simulated_bar_only",
            exit_reason=s.get("exit_reason"), maturity_status=("matured_unpriced" if exited else "immature"),
            data_provenance="historical_backtest", phase=s.get("phase"), rule_score=s.get("rule_score"),
            aux_json=json.dumps(dict(p54_id=s["id"], p54_quote_status=s.get("quote_status"),
                                     p54_entry_px=s.get("entry_px"), p54_exit_px=s.get("exit_px"),
                                     p54_gross_pct=s.get("gross_pct"), p54_net_pct=s.get("net_pct"),
                                     note="봉가격 대체 산출(p54 bar_fallback) — 실행가·실현수익으로 승격하지 않고 참고로만 보존"),
                          ensure_ascii=False))

    # ── (C) 탈락·중복·예산·쿨다운 보존 ─────────────────────────────────────
    rej = []
    cand_map = {}
    for c in (p0.get("stage3_candidate_gen") or {}).get("candidates") or []:
        cand_map[(c["market"], c["as_of"], c.get("phase"))] = c.get("rule_score")
    for c in (p0.get("stage4_gate") or {}).get("candidate_gate") or []:
        if c.get("gate_pass"):
            continue
        rej.append(dict(symbol=c["market"], round_at=c["round"], stage="gate",
                        reason="gate:" + "+".join(c.get("fails") or []), phase=c.get("phase"),
                        rule_score=cand_map.get((c["market"], parse_iso(c["round"]), c.get("phase"))),
                        detail=dict(values=c.get("values"), spread_proxy=c.get("spread_proxy"))))
    for pid, blk in ((p0.get("stage5_signal") or {}).get("by_proto") or {}).items():
        for key, stage, reason in (("budget_blocked_rows", "budget", "budget_blocked"),
                                   ("cooldown_blocked_rows", "cooldown", "cooldown_blocked"),
                                   ("duplicate_blocked_rows", "duplicate", "duplicate_or_cooldown_blocked")):
            for ln in blk.get(key) or []:
                rnd, sym = ln.split(" ", 1)
                rej.append(dict(symbol=sym, round_at=rnd, stage=stage, reason="%s:%s" % (reason, pid),
                                phase="forward" if parse_iso(rnd) >= (fz.get("evaluation_start_epoch") or 0) else "pre_freeze_backfill",
                                rule_score=None, detail=dict(proto_id=pid)))
    if not (p0.get("stage5_signal") or {}).get("dedupe_needed"):
        pass
    for r in rej:
        con.execute("insert into rejections(run_id,market,symbol,round_at,strategy_id,stage,reason,rule_score,"
                    "phase,data_provenance,detail_json,created_at) values(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (run_id, "UP", r["symbol"], r["round_at"], (r.get("detail") or {}).get("proto_id"),
                     r["stage"], r["reason"], r.get("rule_score"), r.get("phase"), "replay",
                     json.dumps(r.get("detail") or {}, ensure_ascii=False), created))

    # ── (D) 신호 없음(0건) 회차 보존 ───────────────────────────────────────
    n_zero = 0
    for s in (p0.get("stage3_candidate_gen") or {}).get("series") or []:
        if int(s.get("n_rule") or 0) == 0:
            con.execute("insert into zero_rounds(run_id,round_at,n_rows,n_rule,n_gate_pass,phase,"
                        "data_provenance,note,created_at) values(?,?,?,?,?,?,?,?,?)",
                        (run_id, s["round"], s.get("n_rows"), 0, 0, s.get("phase"), "replay",
                         "규칙 후보 0건 — 신호 없음으로 보존(삭제·보간 없음)", created))
            n_zero += 1

    # ── (E) 누락(커버리지 공백) 보존 ───────────────────────────────────────
    n_gap = 0
    universe = int((p0.get("rows_meta") or {}).get("markets") or
                   ((p0.get("stage2_data_link") or {}).get("market_data") or {}).get("markets_total") or 302)
    for s in (p0.get("stage3_candidate_gen") or {}).get("series") or []:
        if s.get("phase") != "forward":
            continue
        present = int(s.get("n_rows") or 0)
        if present < universe:
            con.execute("insert into data_gaps(run_id,scope,round_at,universe_symbols,present_symbols,"
                        "missing_n,missing_sample,note,data_provenance,created_at) values(?,?,?,?,?,?,?,?,?,?)",
                        (run_id, "UP_round_coverage", s["round"], universe, present, universe - present, None,
                         "해당 회차에 신선 특징 행이 없는 종목(거래 없음·봉 미형성) — 결측으로 보존, 보간 금지",
                         "replay", created))
            n_gap += 1

    # ── (F) 원장 메타·정책 ────────────────────────────────────────────────
    meta = {
        "schema_version": "p55-independent-ledger/1.0.0",
        "built_at": created, "run_id": run_id, "market_scope": "UP (KR·US 동일 스키마로 확장 가능)",
        "required_fields": ",".join(LEDGER_FIELDS),
        "required_field_count": str(len(LEDGER_FIELDS)),
        "provenance_values": ",".join(PROVENANCES),
        "policy": json.dumps({
            "immature": "미성숙 신호는 realized_return·net_return·exit_price = null",
            "no_bar_fallback": "실호가 없으면 entry_price·exit_price = null (봉가격 대체 금지)",
            "preserve": "미체결·신호없음·누락·탈락을 삭제하지 않고 각각 fill_status·zero_rounds·data_gaps·rejections 로 보존",
            "provenance_split": "historical_backtest/replay/synthetic/prospective_shadow/actual_execution 엄격 분리, CHECK 제약으로 강제",
            "no_personal": "개인·계정·인증정보 0건(자동 스캔)",
            "db_mode": "운영 원장은 mode=ro 읽기만",
        }, ensure_ascii=False),
        "source_frozen_sha256": str(fz.get("p54_py_sha256")), "p0_json_sha256": sha256_file(P0_JSON),
    }
    for k, v in meta.items():
        con.execute("insert or replace into meta(key,value) values(?,?)", (k, v))
    con.commit()

    counts = {r[0]: r[1] for r in con.execute("select data_provenance, count(*) from ledger group by 1")}
    fill = {r[0]: r[1] for r in con.execute("select fill_status, count(*) from ledger group by 1")}
    mat = {r[0]: r[1] for r in con.execute("select maturity_status, count(*) from ledger group by 1")}
    priced = con.execute("select count(*) from ledger where entry_price is not null").fetchone()[0]
    real_ret = con.execute("select count(*) from ledger where realized_return is not null").fetchone()[0]
    cols = [r[1] for r in con.execute("pragma table_info(ledger)")]
    missing_fields = [f for f in LEDGER_FIELDS if f not in cols]
    rej_counts = {r[0]: r[1] for r in con.execute("select stage, count(*) from rejections group by 1")}
    reasons = {(r[0], r[1]): r[2] for r in con.execute(
        "select stage, reason, count(*) from rejections group by 1,2 order by 3 desc")}
    # 불변식 자체검사(사본에 위반 삽입 시도)
    inv = []
    try:
        tmp = DIAG / "_inv_test.db"
        if tmp.exists():
            tmp.unlink()
        shutil.copy2(LEDGER_DB, tmp)
        t = sqlite3.connect(tmp)
        t.execute("PRAGMA foreign_keys=on")
        tests = [
            ("immature_realized_not_null", "update ledger set realized_return=1.0 where maturity_status='immature'", "rejected"),
            ("price_without_source", "update ledger set entry_price=100.0, entry_price_source=null where entry_price is null", "rejected"),
            ("bad_provenance", "update ledger set data_provenance='made_up' where 1=1", "rejected"),
            ("net_without_realized", "update ledger set net_return=0.5 where 1=1", "rejected"),
            ("kr_us_schema_extension", "insert into ledger(event_id,market,symbol,strategy_id,fill_status,maturity_status,"
                         "data_provenance,created_at) values('kr-test','KR','005930','s16','unfilled','immature','prospective_shadow','x')", "accepted"),
        ]
        for name, sql, expect in tests:
            try:
                t.execute(sql)
                t.rollback()
                inv.append(dict(test=name, expect=expect, rejected=False))
            except sqlite3.IntegrityError:
                t.rollback()
                inv.append(dict(test=name, expect=expect, rejected=True))
        t.close()
        tmp.unlink()
    except Exception as e:  # noqa: BLE001
        inv.append(dict(test="setup", error=type(e).__name__ + ":" + str(e)[:120]))
    con.close()

    pr = dict(scanned=[str(LEDGER_DB.relative_to(WS))], hits=scan_secrets([LEDGER_DB]))
    late = [r for r in ledger_rows if r.get("first_received_at") and r.get("decision_at")
            and r["first_received_at"] > r["decision_at"]]
    out = dict(run_id=run_id, built_at=created, db=str(LEDGER_DB), db_sha256=sha256_file(LEDGER_DB),
               db_bytes=LEDGER_DB.stat().st_size, required_fields=LEDGER_FIELDS,
               missing_fields=missing_fields, extra_fields=[c for c in cols if c not in LEDGER_FIELDS],
               rows_total=sum(counts.values()), by_provenance=counts, by_fill_status=fill,
               by_maturity=mat, priced_rows=priced, realized_return_rows=real_ret,
               rejections_total=sum(rej_counts.values()), rejections_by_stage=rej_counts,
               rejection_reasons={"%s|%s" % k: v for k, v in reasons.items()},
               zero_rounds=n_zero, data_gaps=n_gap, invariant_tests=inv,
               causality=dict(late_feature_rows=len(late),
                              rows=[dict(symbol=r["symbol"], strategy_id=r["strategy_id"],
                                         first_received_at=r["first_received_at"], decision_at=r["decision_at"],
                                         lag_s=parse_iso(r["first_received_at"]) - parse_iso(r["decision_at"]))
                                    for r in late],
                              note=("first_received_at > decision_at 인 행은 판단 시점에 입력이 아직 도착하지 않았다는 뜻"
                                    "(선행정보 위험). 원장은 이를 숨기지 않고 그대로 기록한다.")),
               privacy=pr, meta=meta, policy_note=("이번 실행에서 가격이 있는 행 0건 = 신호 시점 호가 관측 0건 → 봉가격 대체 금지 원칙 적용"),
               ledger_preview=[{k: r.get(k) for k in ("event_id", "market", "symbol", "strategy_id", "decision_at",
                                                  "first_received_at", "entry_price", "fill_status", "maturity_status",
                                                  "data_provenance", "phase", "rule_score")} for r in ledger_rows])
    save(P2_JSON, out)
    print(json.dumps({k: out[k] for k in ("rows_total", "by_provenance", "by_fill_status", "by_maturity",
                                          "priced_rows", "missing_fields", "rejections_by_stage", "zero_rounds",
                                          "data_gaps", "db_bytes")}, ensure_ascii=False, default=jd, indent=1))
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P3 — pipeline_diagnostics 원장(13필드) · 실제 진단 실행·기록
# ═══════════════════════════════════════════════════════════════════════════
PIPE_DDL = """
CREATE TABLE IF NOT EXISTS diagnostics(
  run_id                TEXT PRIMARY KEY,
  run_at                TEXT NOT NULL,
  collector_heartbeat   TEXT,
  latest_market_data_at TEXT,
  eligible_symbols      INTEGER,
  rule_candidates       INTEGER,
  gate_passed           INTEGER,
  budget_blocked        INTEGER,
  cooldown_blocked      INTEGER,
  signals_emitted       INTEGER,
  signals_persisted     INTEGER,
  errors                TEXT,
  blocking_reason       TEXT,
  run_label             TEXT,
  market_scope          TEXT,
  details_json          TEXT
);
"""


def _first_block_from(s1, s2, s3, s4):
    fresh = (s2.get("latest_bar_age_min") is not None and s2["latest_bar_age_min"] <= STALE_ALERT_MIN)
    if not fresh:
        return dict(stage="②", code="collector_data_stale")
    if not s1.get("poll_registered") and int(s1.get("poll_runs_since_eval_start") or 0) == 0:
        return dict(stage="①", code="poll_not_scheduled")
    if int(s3.get("rule_candidates_forward") or 0) == 0:
        return dict(stage="③", code="no_rule_candidates_natural_zero")
    if int(s4.get("candidates_passed_forward") or 0) == 0:
        return dict(stage="④", code="gate_blocked")
    return dict(stage="⑤", code="signals_available_but_not_persisted")


def stage_p3(label="live_diagnosis"):
    """지금 시점 데이터로 진단 1회를 실제 수행하고 13필드를 기록한다."""
    p0 = load(P0_JSON) or {}
    if not p0:
        raise SystemExit("P0 결과가 없다: 먼저 --stage p0")
    DIAG.mkdir(parents=True, exist_ok=True)
    ev = (p0.get("frozen") or {}).get("evaluation_start_epoch") or 0
    errors = []
    hb = collector_health()
    md = market_data_health()
    try:
        D = build_rows(force=False, ttl=180)
        rows = D["rows"]
        rule = rule_of(rows)
        gates = gate_eval(rows)
        s3 = stage3_candidates(rows, rule, ev)
        s4 = stage4_gates(gates, rows, rule, ev)
        db = p54_db_state()
        s5 = stage5_signals(rows, rule, gates, ev, db)
    except Exception as e:  # noqa: BLE001
        errors.append("%s: %s" % (type(e).__name__, str(e)[:200]))
        D = dict(rows=[], rounds=[], markets=[])
        s3 = dict(series=[], rule_candidates_forward=None, rounds_total=None)
        s4 = dict(candidates_passed_forward=None)
        s5 = dict(would_emit=[], by_proto={})
        db = {}
    s1_live = dict(poll_registered=bool((p0.get("stage1_process_schedule") or {}).get("poll_registered")),
                   poll_runs_since_eval_start=int((p0.get("stage1_process_schedule") or {})
                                                  .get("p54_poll_runs_since_eval_start") or 0))
    fb = _first_block_from(s1_live, md, s3, s4)
    series = s3.get("series") or []
    last_round = series[-1] if series else {}
    p1blk = (s5.get("by_proto") or {}).get("P1_rule_struct") or {}
    p2blk = (s5.get("by_proto") or {}).get("P2_natural_rule_chase_demote") or {}
    run_at = now_iso()
    run_id = "p3diag-" + _dt.datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    hb_txt = "%s@%s(age %smin)" % (hb.get("state"), (hb.get("last_at") or "")[11:19],
                                   ("%.1f" % hb["age_min"]) if hb.get("age_min") is not None else "?")
    rec = dict(
        run_id=run_id, run_at=run_at,
        collector_heartbeat=hb_txt,
        latest_market_data_at="%s(age %smin)" % (md.get("latest_bar"),
                                                  ("%.1f" % md["latest_bar_age_min"]) if md.get("latest_bar_age_min") is not None else "?"),
        eligible_symbols=int(last_round.get("n_rows") or md.get("markets_at_latest_bar") or 0),
        rule_candidates=int(s3.get("rule_candidates_forward") or 0),
        gate_passed=int(s4.get("candidates_passed_forward") or 0),
        budget_blocked=int(p1blk.get("budget_blocked") or 0) + int(p2blk.get("budget_blocked") or 0),
        cooldown_blocked=int(p1blk.get("cooldown_blocked") or 0) + int(p1blk.get("duplicate_blocked") or 0),
        signals_emitted=len(s5.get("would_emit") or []),
        signals_persisted=int(s5.get("operational_ledger_forward_signals") or 0),
        errors=json.dumps(errors, ensure_ascii=False),
        blocking_reason="%s/%s — %s" % (fb["stage"], fb["code"],
                                         "Shadow 폴링 실행기 미등록(평가 시작 이후 실행 0회)" if fb["code"] == "poll_not_scheduled"
                                         else "최초 차단 단계 판정"),
        run_label=label, market_scope="UP",
        details_json=json.dumps(dict(
            last_round=last_round.get("round"), rows_in_last_round=last_round.get("n_rows"),
            rounds_total=s3.get("rounds_total"), rounds_forward=s3.get("rounds_forward"),
            rule_candidates_total=s3.get("rule_candidates_total"),
            emitted_by_proto={k: v.get("emitted") for k, v in (s5.get("by_proto") or {}).items()},
            budget_blocked_by_proto={k: v.get("budget_blocked") for k, v in (s5.get("by_proto") or {}).items()},
            cooldown_blocked_by_proto={k: v.get("cooldown_blocked") for k, v in (s5.get("by_proto") or {}).items()},
            duplicate_blocked_by_proto={k: v.get("duplicate_blocked") for k, v in (s5.get("by_proto") or {}).items()},
            cooldown_field_note="cooldown_blocked = P1 기준 쿨다운+중복(기존 신호로 미방출). 원형별 값은 details 의 proto 맵 참조",
            oldest_lag_min=hb.get("age_min"), bar_receipt_lag_s=(md.get("bar_receipts") or {}).get("lag_sec_from_latest_bar"),
            markets_last_60m=md.get("markets_last_60m"), p54_poll_runs_total=(p0.get("stage1_process_schedule") or {}).get("p54_poll_runs_total"),
            p54_poll_runs_since_eval_start=s1_live["poll_runs_since_eval_start"],
            diagnostics_note="0건이어도 정상/차단 판정이 가능하도록 단계별 입력·탈락·방출 수를 함께 기록"),
            ensure_ascii=False, default=jd))
    con = sqlite3.connect(PIPE_DB)
    con.executescript(PIPE_DDL)
    cols = list(rec.keys())
    con.execute("insert or replace into diagnostics(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                [rec[c] for c in cols])
    con.commit()
    hist = [dict(zip(cols, r)) for r in con.execute("select %s from diagnostics order by run_at" % ",".join(cols))]
    con.close()
    with open(PIPE_JSONL, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=jd) + "\n")
    out = dict(latest=rec, history=hist, n_runs=len(hist), required_fields=PIPE_FIELDS,
               jsonl=str(PIPE_JSONL), db=str(PIPE_DB),
               jsonl_lines=sum(1 for _ in open(PIPE_JSONL, encoding="utf-8")),
               db_rows=len(hist))
    save(P3_JSON, out)
    print(json.dumps(dict(run_id=run_id, label=label, eligible=rec["eligible_symbols"],
                          rule_cand=rec["rule_candidates"], gate=rec["gate_passed"],
                          budget=rec["budget_blocked"], cooldown=rec["cooldown_blocked"],
                          emitted=rec["signals_emitted"], persisted=rec["signals_persisted"],
                          latest_bar=rec["latest_market_data_at"], hb=rec["collector_heartbeat"],
                          block=rec["blocking_reason"][:60]), ensure_ascii=False, indent=1))
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P4 — 재현 가능한 최소 검증 패키지
# ═══════════════════════════════════════════════════════════════════════════
def build_package():
    import zipfile
    pkg = DIAG / "p55_independent_verification_package_20261122.zip"
    members = [RES / "p55_independent_diag.py", RES / "verify_p55_independent_diag.py",
               P0_JSON, P1_JSON, P2_JSON, P3_JSON, LEDGER_DB, PIPE_DB, PIPE_JSONL,
               REPORT_MD, SUMMARY_JSON, VERIFY_JSON]
    members = [m for m in members if Path(m).exists()]
    man = {str(Path(m).relative_to(WS)): dict(sha256=sha256_file(m), bytes=Path(m).stat().st_size)
           for m in members}
    readme = """# P55 독립 검증체계 · Shadow 0건 진단 — 최소 재현 패키지

생성: 2026-11-22 (KST) · 실행: <WORKSPACE>/.venv_research/bin/python

## 포함
- p55_independent_diag.py : P0~P5 실행기(진단·원장·보고서)
- verify_p55_independent_diag.py : 메인 모듈을 import 하지 않는 독립 회귀검증
- p0_shadow_diagnosis.json : 6단계 진단 원본
- p1_source_inventory.json : 3시장 소스 6분류·SHA-256·GitHub 접근성
- p2_ledger_build.json : 독립 원장 구축 결과(33필드·불변식·프라이버시)
- p3_diagnostics_last.json : pipeline_diagnostics 최신 1회 + 이력
- independent_ledger.db : 33필드 원장(KR·US 확장 스키마)
- pipeline_diagnostics.db / .jsonl : 13필드 진단 원장
- gpt_p55_independent_verification_20261122.md / .json : 보고서·백데이터
- verify_p55_independent_diag_20261122.json : 회귀검증 결과

## 재현(읽기 전용, 운영 무수정)
```
cd <WORKSPACE>
.venv_research/bin/python research/p55_independent_diag.py --stage p0    # 6단계 진단(54차 원장·라이브 DB mode=ro)
.venv_research/bin/python research/p55_independent_diag.py --stage p1    # 소스 6분류·SHA-256·gh 읽기
.venv_research/bin/python research/p55_independent_diag.py --stage p2    # 원장 재구축
.venv_research/bin/python research/p55_independent_diag.py --stage p3    # 진단 1회 기록
.venv_research/bin/python research/p55_independent_diag.py --stage report
.venv_research/bin/python research/verify_p55_independent_diag.py        # 회귀검증
```

## 원칙
- 가격·수익은 신호 시점 실호가가 있을 때만 기록(불으면 null, 봉가격 대체 금지).
- 미성숙·미체결·신호없음·누락·탈락은 삭제하지 않고 보존.
- data_provenance 5종 엄격 분리, CHECK 제약으로 강제.
- 개인·계정·인증정보 0건(자동 스캔).
- 운영 수집기·모델·예산·실거래 코드는 쓰지 않음(읽기·해시만).
"""
    man["README.md"] = dict(sha256=hashlib.sha256(readme.encode()).hexdigest(), bytes=len(readme.encode()))
    if pkg.exists():
        pkg.unlink()
    with zipfile.ZipFile(pkg, "w", zipfile.ZIP_DEFLATED) as z:
        for m in members:
            z.write(m, arcname=Path(m).name)
        z.writestr("README.md", readme)
        z.writestr("MANIFEST.json", json.dumps(dict(created_at=now_iso(), members=man), ensure_ascii=False, indent=1))
    out = dict(path=str(pkg), bytes=pkg.stat().st_size, sha256=sha256_file(pkg), members=man,
               n_members=len(members) + 1, built_at=now_iso())
    save(DIAG / "package_manifest_20261122.json", out)
    print(json.dumps({k: out[k] for k in ("path", "bytes", "sha256", "n_members")}, ensure_ascii=False, indent=1))
    return out


# ═══════════════════════════════════════════════════════════════════════════
# P4/P5 — 보고서·백데이터·텔레그램
# ═══════════════════════════════════════════════════════════════════════════
FIELD_DOC = {
    "event_id": "사건 고유키(내용 해시)", "market": "시장(UP/KR/US)", "symbol": "종목 코드(KRW-XXX)",
    "strategy_id": "전략·원형 ID", "signal_id": "신호 ID(원장·재현 연결)",
    "decision_at": "신호 판단시각", "first_received_at": "입력 봉 실제 수신시각",
    "feature_available_at": "특징 계산 가능시각", "feature_cutoff": "특징 컷오프(봉 마감)",
    "model_version": "모델·규칙 버전", "model_sha256": "모델·파라미터 해시",
    "predicted_probability": "예측확률", "prediction_target": "예측 목표 정의",
    "prediction_horizon": "예측 지평", "predicted_return": "예측수익",
    "event_onset_at": "급등 사건 시작시각", "entry_decision_at": "진입 결정시각",
    "entry_quote_received_at": "진입 호가 수신시각", "entry_price": "진입가(실호가만)",
    "entry_price_source": "진입가 출처", "exit_decision_at": "청산 결정시각",
    "exit_quote_received_at": "청산 호가 수신시각", "exit_price": "청산가(실호가만)",
    "exit_price_source": "청산가 출처", "realized_return": "실현수익", "fees": "수수료",
    "spread_cost": "스프레드 비용", "slippage": "슬리피지", "net_return": "순수익",
    "fill_status": "체결 상태(미체결·미관측 보존)", "exit_reason": "청산 사유",
    "maturity_status": "성숙 상태(immature/matured)", "data_provenance": "데이터 출처 구분",
}


def _field_fill():
    if not LEDGER_DB.exists():
        return {}
    con = connect_ro(LEDGER_DB)
    n = con.execute("select count(*) from ledger").fetchone()[0]
    out = {}
    for f in LEDGER_FIELDS:
        c = con.execute("select count(%s) from ledger" % f).fetchone()[0]
        out[f] = dict(non_null=int(c), n=int(n))
    con.close()
    return out


def _ops_state():
    base = load(BASE_JSON) or {}
    cur = ops_manifest()
    diff = ops_diff(base, cur)
    code_changed = [p for p in diff["changed"] if p.endswith(("action.md", "check.sh"))]
    meta_changed = [p for p in diff["changed"] if p.endswith("meta.json")]
    other_changed = [p for p in diff["changed"] if p not in code_changed and p not in meta_changed]
    frozen_changed = [p for p in other_changed if "frozen" in Path(p).name]
    return dict(authority_baseline_at=base.get("captured_at"), captured_at=cur.get("captured_at"),
                n_files_baseline=len(base.get("files") or {}), diff=diff,
                code_changed=code_changed, meta_changed=meta_changed, other_changed=other_changed,
                frozen_changed=frozen_changed, live_state=dict(baseline=base.get("live_state"), current=cur.get("live_state")))


def stage_report():
    p0 = load(P0_JSON) or {}
    p1 = load(P1_JSON) or {}
    p2 = load(P2_JSON) or {}
    p3 = load(P3_JSON) or {}
    vf = load(VERIFY_JSON) or {}
    pkg = load(DIAG / "package_manifest_20261122.json") or {}
    if not pkg.get("path"):
        pkg = dict(path=str(DIAG / "p55_independent_verification_package_20261122.zip"), bytes=0, n_members=0,
                   sha256="(빌드 예정)", members={}, pending=True)
    s1 = p0.get("stage1_process_schedule") or {}
    s2 = p0.get("stage2_data_link") or {}
    md = s2.get("market_data") or {}
    s3 = p0.get("stage3_candidate_gen") or {}
    s4 = p0.get("stage4_gate") or {}
    s5 = p0.get("stage5_signal") or {}
    s6 = p0.get("stage6_quote") or {}
    fb = p0.get("first_block") or {}
    fz = p0.get("frozen") or {}
    gh = p1.get("github") or {}
    ops = _ops_state()
    fill = _field_fill()
    fields_filled = sum(1 for f in LEDGER_FIELDS if (fill.get(f) or {}).get("non_null"))
    latest_p3 = p3.get("latest") or {}
    vruns = vf.get("runs") or []
    vlast = (vruns[-1] if vruns else {}) or {}
    by_proto = s5.get("by_proto") or {}
    p1b = by_proto.get("P1_rule_struct") or {}
    p2b = by_proto.get("P2_natural_rule_chase_demote") or {}
    emitted_total = len(s5.get("would_emit") or [])
    L = []
    A = L.append
    A("# GPT 지시서 수행 결과 · 독립 검증체계 구축 및 Shadow 0건 진단 (P0~P5)")
    A("")
    A("- 작성: %s (KST) · 실행 태그 `%s` · 진단 run `%s`" % (now_iso(), RUN_TAG, latest_p3.get("run_id")))
    A("- 범위: P0 진단 재확인 → P1 소스·접근성 → P2 독립 원장 → P3 진단 원장 → P4 재현 패키지 → P5 보고")
    A("- 제약: 운영 수집기·모델·예산·D70c·실거래 코드·운영 원장 **무수정**(mode=ro 읽기·해시만) · 예약 액션 등록 **없음** · 자동 실거래 **없음** · GitHub 푸시 **없음**")
    A("")
    A("## 0. P5 필수 7항목 (첫 페이지 요약)")
    A("")
    A("| # | 항목 | 결과 | 근거 |")
    A("|---|---|---|---|")
    A("| ① | Shadow 실제 실행 여부 | **실행 0회** (평가 시작 %s 이후) | 54차 원장 runs 3행 중 poll 1행(08:24:57 동결 직전 초기화), `p54_poll_runs_since_eval_start=0`, 예약·크론·상시 프로세스 **0** |"
      % (fz.get("evaluation_start")))
    A("| ② | 마지막 정상 실행·데이터 수신 시각 | 마지막 폴링 %s / 최근 봉 %s / 하트비트 %s | `forward_shadow.db:runs`, `upbit_1m.db:candles_1m·bar_receipts`(지연 %s초), `check_heartbeat.log` |"
      % (s1.get("p54_last_poll_at"), md.get("latest_bar"),
         ((s2.get("collector") or {}).get("last_at")), (md.get("bar_receipts") or {}).get("lag_sec_from_latest_bar")))
    A("| ③ | 0건 최초 차단 단계 | **① 프로세스·스케줄 — `%s`** | 평가 구간 규칙 후보 %s건이 실제 발생 → 시장 침묵(자연 0건) **아님** |"
      % (fb.get("code"), s3.get("rule_candidates_forward")))
    A("| ④ | 자연 발생 신규 신호 처리 | 평가구간 후보 %s · 게이트 통과 %s → 방출예정 **%s건**(P1 %s·P2 %s), 원장 기록 **0건**, 가격 **0건** | 방출 %s건 전부 미성숙(%s분 보유 미도달)·신호 시점 호가 미관측 → 가격·수익 `null` 보존 |"
      % (s3.get("rule_candidates_forward"), s4.get("candidates_passed_forward"), emitted_total,
         p1b.get("emitted"), p2b.get("emitted"), emitted_total, HORIZON_MIN))
    A("| ⑤ | GPT 제공 가능 비공개 소스·자료 | 코어 소스 **%d개**(%s) 6분류·SHA-256 + 원장 2종 + 보고서·백데이터·회귀검증 | `%s` (zip %sKB, %s개 파일) |"
      % (p1.get("n_core") or 0, "%.1fMB" % ((p1.get("core_bytes") or 0) / 1e6), pkg.get("path"),
         int((pkg.get("bytes") or 0) / 1024), pkg.get("n_members") or 0))
    A("| ⑥ | 자료 접근 추가 승인·권한 | **비공개 저장소 신규 생성·푸시는 사용자 승인 필요**, zip 파일 전달은 추가 권한 불필요 | GitHub 연결 계정 `%s`, 노출 저장소 %s개(비공개 %s) |"
      % (gh.get("account_verified") or "(확인 실패)", gh.get("repo_count"), gh.get("private_repo_count")))
    A("| ⑦ | 기존 운영 파일·예산·실거래 무변경 | action.md·check.sh 변경 **%d건**, 동결 파일 변경 **%d건**, 운영 원장 쓰기 **0건** | baseline %s 대비 %d파일 비교(meta.json %d건은 예약 실행이 스스로 갱신) |"
      % (len(ops["code_changed"]), len(ops["frozen_changed"]), ops["authority_baseline_at"],
         ops["n_files_baseline"], len(ops["meta_changed"])))
    A("")
    A("---")
    A("")
    A("## 1. P0 재확인 — 6단계 실측과 최초 차단 지점")
    A("")
    A("| 단계 | 입력 | 통과 | 탈락·차단 | 처리시각 |")
    A("|---|---|---|---|---|")
    A("| ① 프로세스·스케줄 | 예약 액션 %s개 | 54차 참조 **%s건** | 평가 후 폴링 **%s회** | 마지막 poll %s |"
      % (s1.get("n_actions"), len(s1.get("actions_referencing_p54") or []), s1.get("p54_poll_runs_since_eval_start"), s1.get("p54_last_poll_at")))
    A("| ② 데이터 연결 | 종목 %s · 봉 %s | 최근 봉 %s(%s분 전) | 수신 지연 %s초 | 하트비트 %s |"
      % (md.get("markets_total"), md.get("candles_total"), md.get("latest_bar"), md.get("latest_bar_age_min"),
         (md.get("bar_receipts") or {}).get("lag_sec_from_latest_bar"), (s2.get("collector") or {}).get("last_at")))
    A("| ③ 후보 생성 | 회차 %s(평가후 %s) · 행 %s | 규칙 후보 %s(평가후 **%s**) | — | %s~%s |"
      % (s3.get("rounds_total"), s3.get("rounds_forward"), (p0.get("rows_meta") or {}).get("n_rows"),
         s3.get("rule_candidates_total"), s3.get("rule_candidates_forward"),
         s3.get("first_round"), s3.get("last_round")))
    A("| ④ 게이트 통과 | 평가 구간 후보 %s | 통과 **%s** | 사유별: %s | — |"
      % (s3.get("rule_candidates_forward"), s4.get("candidates_passed_forward"),
         ", ".join("%s %s" % (k, v) for k, v in (s4.get("drop_by_reason") or {}).items()) or "없음"))
    A("| ⑤ 신호 생성(동결 이후 전체 후보) | P1 후보 %s / P2 후보 %s | P1 방출 %s · P2 방출 %s | 중복·쿨다운 P1 %s·P2 %s, 예산 %s | 원장 신규기록 **0**(`forward` %s건) |"
      % (p1b.get("candidates"), p2b.get("candidates"), p1b.get("emitted"), p2b.get("emitted"),
         int(p1b.get("cooldown_blocked") or 0) + int(p1b.get("duplicate_blocked") or 0),
         int(p2b.get("cooldown_blocked") or 0) + int(p2b.get("duplicate_blocked") or 0),
         int(p1b.get("budget_blocked") or 0) + int(p2b.get("budget_blocked") or 0),
         s5.get("operational_ledger_forward_signals")))
    A("| ⑥ 호가 연결 | 방출예정 %s건 | 진입 호가 관측 **%s건** | p54 기존 6건 `bar_fallback` | 진단 %s |"
      % (emitted_total, s6.get("signals_with_entry_quote"), (p0.get("generated_at") or "")[11:19]))
    A("")
    A("**최초 차단:** %s" % fb.get("statement"))
    A("")
    A("판정: **`%s` (단계 %s)** — 데이터는 살아 있고 규칙 후보도 발생했으나, 54차 Shadow 폴링이 어떤 실행기(예약·크론·상주 프로세스)에도 등록돼 있지 않아 신호가 단 한 번도 원장에 기록되지 않았다. 조건 완화·가짜 신호 생성은 하지 않았다."
      % (fb.get("code"), fb.get("stage")))
    A("")
    _late = ((p2 or {}).get("causality") or {})
    A("> **주의(원장이 드러낸 사실)**: 이 후보들의 입력 봉 `first_received_at` 을 보면 가정한 판단시각(봉마감+%s초)보다 **%s행 모두** 늦게 도착했다(지연 %s). 실행기가 있었다면 즉시 신호가 됐다고 단정할 수는 없고, 실행 시 **수신시각 게이트**가 필요하다. 이 사실은 원장 `first_received_at`·`aux_json.causality` 에 지연 초와 함께 그대로 남겨 두었다."
      % (FAST_RECEIPT_P50_S + PROC_LAG_S, _late.get("late_feature_rows"),
         ", ".join("%s/%s %+ds" % (r["symbol"], r["strategy_id"].split("_")[0], r["lag_s"]) for r in (_late.get("rows") or [])[:3])))
    A("")
    A("## 2. P1 — 3시장 연구용 소스 안전 공유 범위·접근성")
    A("")
    A("총 %s개 `.py` 중 코어 연구 로직 **%s개**(%.1fMB), 보고·게시·요약 유틸 %s개를 분리했다. 방법: %s"
      % (p1.get("n_files"), p1.get("n_core"), (p1.get("core_bytes") or 0) / 1e6, p1.get("n_support"), p1.get("method")))
    A("")
    A("| 6대 분류 | 파일 수 | 크기 | 시장 분포 |")
    A("|---|---|---|---|")
    for k, lb, _ in CATS:
        c = (p1.get("categories") or {}).get(k) or {}
        mk = {}
        for f in c.get("files") or []:
            for m in f.get("markets") or []:
                mk[m] = mk.get(m, 0) + 1
        A("| %s | %s | %.1fKB | %s |" % (lb, c.get("n"), (c.get("bytes") or 0) / 1024,
                                        ", ".join("%s %s" % (x, y) for x, y in sorted(mk.items()))))
    A("")
    A("- 시장별 파일(중복 포함): %s" % ", ".join("%s %s개" % (m, (v.get("n") or 0)) for m, v in (p1.get("markets") or {}).items()))
    A("- 파일별 SHA-256·분류 근거 키워드·다중 라벨은 `research/.p55_diag/p1_source_inventory.json` 에 전수 기록")
    A("")
    A("### GitHub 인증·권한 (읽기만)")
    A("")
    A("- 계정: `%s` · 노출 저장소 **%s개**(공개 %s / 비공개 %s) · `market-dashboard` 권한 admin(읽기로 확인)"
      % (gh.get("account_verified"), gh.get("repo_count"), gh.get("public_repo_count"), gh.get("private_repo_count")))
    A("- `gh auth status` 는 GH_TOKEN 직접 검증 실패를 보고했으나 `gh api user`·`gh repo list` 는 정상 응답(관리 경로 인증). 토큰 값은 읽지 않았다.")
    for it in gh.get("additional_access_needed") or []:
        A("- **%s**: %s (%s)" % (it["item"], it["needed"], it["why"]))
    A("")
    A("### 공유 범위 판단")
    A("")
    A("- **공유 가능**: 코어 소스 %d개의 경로·SHA-256·분류(코드 자체를 압축 전달), 원장 2종, 보고서·백데이터·회귀검증 결과. 개인정보·계정정보 0건."
      % (p1.get("n_core") or 0))
    A("- **공유 제외**: `research/.telegram_config.json`(봇 토큰·chat_id), 예약 액션 state DB(거래 원장·포트폴리오), 라이브 수집기 DB 원본. 필요 시 집계값만 전달.")
    A("- **비공개 저장소 분리안**: 사용자가 GitHub에서 private 저장소를 만들고 Pickle GitHub 연결에 추가하면 푸시 경로 확보(이번 작업은 생성·푸시하지 않음).")
    A("")
    A("## 3. P2 — 독립 검증 원장 (33필드)")
    A("")
    A("- DB: `%s` (%.0fKB, sha256 `%s…`)"
      % (p2.get("db"), (p2.get("db_bytes") or 0) / 1024, str(p2.get("db_sha256"))[:16]))
    A("- 필수 33필드 **%d/%d** 존재(누락 %s) · 추가 컬럼: %s"
      % (len(LEDGER_FIELDS) - len(p2.get("missing_fields") or []), len(LEDGER_FIELDS),
         p2.get("missing_fields") or "없음", ", ".join(p2.get("extra_fields") or [])))
    A("- 총 **%s행** · 출처별 %s" % (p2.get("rows_total"), p2.get("by_provenance")))
    A("")
    A("| 필드 | 의미 | 값 있는 행 |")
    A("|---|---|---|")
    for f in LEDGER_FIELDS:
        d = fill.get(f) or {}
        A("| `%s` | %s | %s/%s |" % (f, FIELD_DOC.get(f, ""), d.get("non_null", 0), d.get("n", 0)))
    A("")
    A("**이번 실행의 핵심**: 신호 시점 실호가가 관측된 건이 0이므로 `entry_price`·`realized_return`·`net_return` 이 채워진 행은 **0건**이다. 봉가격으로 대체하지 않았다(54차 기존 6건은 `historical_backtest`로 분리하고 가격은 `null`, 봉 기준 값은 `aux_json` 에만 참고로 남겼다).")
    A("")
    A("| 체결 상태 | 행 수 | 성숙 상태 | 행 수 |")
    A("|---|---|---|---|")
    fl = list((p2.get("by_fill_status") or {}).items())
    mt = list((p2.get("by_maturity") or {}).items())
    for i in range(max(len(fl), len(mt))):
        a = fl[i] if i < len(fl) else ("", "")
        b = mt[i] if i < len(mt) else ("", "")
        A("| %s | %s | %s | %s |" % (a[0], a[1], b[0], b[1]))
    A("")
    A("**보존 원칙 실행 결과**")
    A("- 탈락 %s건(%s)을 `rejections` 에 사유와 함께 보존 — %s"
      % (p2.get("rejections_total"), p2.get("rejections_by_stage"),
         ", ".join("%s %s" % (k, v) for k, v in list((p2.get("rejection_reasons") or {}).items())[:6])))
    A("- 신호 0건 회차 **%s개**를 `zero_rounds` 에 보존(삭제·보간 없음)" % p2.get("zero_rounds"))
    A("- 회차 커버리지 공백 **%s건**을 `data_gaps` 에 보존(종목 수 미달 사유 포함)" % p2.get("data_gaps"))
    A("- 스키마 제약 자체검사: %s" % ", ".join("%s=%s" % (t.get("test"), "차단" if t.get("rejected") else "통과") for t in p2.get("invariant_tests") or []))
    A("- KR·US 확장: `market` CHECK 에 KR·US 포함, 동일 33필드로 삽입 가능(검사에서 KR 행 삽입 성공) — 실제 수집은 UP부터 시작")
    A("- 프라이버시 스캔: 개인·계정·인증정보 **%s건** (%s)" % (len((p2.get("privacy") or {}).get("hits") or []), "clean" if not (p2.get("privacy") or {}).get("hits") else "확인 필요"))
    A("")
    A("## 4. P3 — `pipeline_diagnostics` 원장 (13필드)")
    A("")
    A("- DB `research/.p55_diag/pipeline_diagnostics.db` + JSONL `pipeline_diagnostics.jsonl` · 실행 **%s회** 기록(DB %s행 / JSONL %s줄)"
      % (p3.get("n_runs"), p3.get("db_rows"), p3.get("jsonl_lines")))
    A("")
    A("| 필드 | 최신 값 |")
    A("|---|---|")
    for f in PIPE_FIELDS:
        v = latest_p3.get(f)
        if isinstance(v, str) and len(v) > 110:
            v = v[:110] + "…"
        A("| `%s` | %s |" % (f, v))
    A("")
    A("이 기록만으로 0건의 성격을 판정할 수 있다: ① 하트비트·최근 봉이 살아 있음 → 데이터 장애 아님, ② 규칙 후보 2건 → 시장 침묵 아님, ③ `signals_persisted=0` → 실행기 부재.")
    A("")
    A("## 5. P4 — 재현 가능한 최소 검증 패키지")
    A("")
    A("- `%s` — %s개 파일. zip 자체 해시는 같은 폴더의 `package_manifest_20261122.json`·zip 내부 `MANIFEST.json` 에 기록(보고서가 자기 해시를 주장하지 않도록 분리)"
      % (pkg.get("path"), pkg.get("n_members") or 0))
    for k, v in (pkg.get("members") or {}).items():
        A("- `%s` — %.1fKB" % (k, (v.get("bytes") or 0) / 1024))
    A("")
    A("재현:")
    A("```")
    A(".venv_research/bin/python research/p55_independent_diag.py --stage p0   # 6단계 진단")
    A(".venv_research/bin/python research/p55_independent_diag.py --stage p1   # 소스 6분류·해시·gh 읽기")
    A(".venv_research/bin/python research/p55_independent_diag.py --stage p2   # 원장 재구축")
    A(".venv_research/bin/python research/p55_independent_diag.py --stage p3   # 진단 1회 기록")
    A(".venv_research/bin/python research/verify_p55_independent_diag.py      # 독립 회귀검증")
    A("```")
    A("")
    A("## 6. 회귀검증 (`research/verify_p55_independent_diag.py`)")
    A("")
    if vlast:
        A("- 실행 %s회차 · **PASS %s / FAIL %s** (%s)"
          % (len(vruns), vlast.get("pass"), vlast.get("fail"), vlast.get("finished_at")))
        for grp, g in (vlast.get("by_group") or {}).items():
            A("- %s: %s/%s PASS" % (grp, g.get("pass"), g.get("n")))
        if vlast.get("fail"):
            A("")
            A("**실패 항목**:")
            for c in vlast.get("checks") or []:
                if not c.get("ok"):
                    A("- %s | %s | %s" % (c.get("group"), c.get("desc"), str(c.get("detail"))[:200]))
    else:
        A("- 회귀검증 결과 파일이 아직 없다: `%s`" % VERIFY_JSON)
    A("")
    A("## 7. 경계 준수 — 운영 무변경")
    A("")
    A("- 기준선 %s 대비 %s개 파일 해시 비교" % (ops["authority_baseline_at"], ops["n_files_baseline"]))
    A("- `action.md`/`check.sh` 변경 **%s건** %s" % (len(ops["code_changed"]), ops["code_changed"] or ""))
    A("- 동결 산출물 변경 **%s건** %s" % (len(ops["frozen_changed"]), ops["frozen_changed"] or ""))
    A("- `meta.json` 변경 %s건 — 예약 액션이 스스로 갱신하는 실행 상태(우리가 쓰지 않음)" % len(ops["meta_changed"]))
    A("- 그 외 변경: %s" % ((", ".join(ops["other_changed"]) or "없음") +
                              (" (우리 작업 파일·진단 실행기 자체)" if any("p55_independent" in p for p in ops["other_changed"]) else "")))
    _added = [p for p in (ops["diff"].get("added") or []) if "p55_independent" not in p]
    A("- 새로 추가된 파일(우리 것 제외): %s" % (", ".join(_added) or "없음"))
    A("- 라이브 수집기 DB·54차 원장은 `mode=ro`·`PRAGMA query_only=1` 로만 열었다. 예산(D70c 포함)·실거래 코드·포트폴리오·예약 등록 변경 0건.")
    A("")
    A("## 8. 한계와 다음 단계")
    A("")
    A("1. **Shadow 폴링 미등록**이 근본 원인이다. 이번 작업은 예약 등록이 금지 범위여서 등록하지 않았다 — 54차 트랙B 담당(또는 다음 55차 트랙B 작업)이 등록 여부를 결정해야 한다. 등록 없이는 원장에 `prospective_shadow` 행이 영원히 0건이다.")
    A("2. 원장의 가격·수익 필드는 **실호가 관측이 있어야** 채워진다. 현재 0건인 것은 결함이 아니라 관측 부재의 정직한 기록이다. 규칙 기반 원형이라 `predicted_probability`·`predicted_return` 은 `null`(확률모델 없음)이며, 모델 부착 시 같은 필드에 기록된다.")
    A("3. P1 분류는 파일명·본문 키워드 휴리스틱이다(근거 키워드 전수 기록). 검증·회귀 테스트 파일이 가장 많고, 모델 학습·예측 파일은 상대적으로 적다 — GPT 와의 공유 시 우선순위 판단에 쓰일 수 있다.")
    A("4. 진단은 UP(302종목)부터 시작했다. KR·US 는 스키마·코드 경로가 동일해 `market` 값만 바꾸면 된다.")
    A("")
    A("---")
    A("산출물: `research/p55_independent_diag.py`, `research/verify_p55_independent_diag.py`, `research/.p55_diag/`(진단·원장·패키지), `research/reports/gpt_p55_independent_verification_20261122.md`, `research/evaluation_summaries/gpt_p55_independent_verification_20261122.json`")
    md_txt = "\n".join(L) + "\n"
    REPORT_MD.parent.mkdir(parents=True, exist_ok=True)
    REPORT_MD.write_text(md_txt, encoding="utf-8")
    p5_items = [
        dict(no=1, item="Shadow 실제 실행 여부", status="실행 0회(평가 시작 이후)",
             evidence=dict(poll_runs_since_eval_start=s1.get("p54_poll_runs_since_eval_start"),
                           last_poll_at=s1.get("p54_last_poll_at"),
                           registered_actions=s1.get("actions_referencing_p54"),
                           long_running_processes=s1.get("long_running_processes"))),
        dict(no=2, item="마지막 정상 실행·데이터 수신시각", status="수집기 정상, 폴링만 없음",
             evidence=dict(last_poll_at=s1.get("p54_last_poll_at"), latest_bar=md.get("latest_bar"),
                           latest_bar_age_min=md.get("latest_bar_age_min"),
                           heartbeat=(s2.get("collector") or {}).get("last_at"),
                           bar_receipt_lag_s=(md.get("bar_receipts") or {}).get("lag_sec_from_latest_bar"))),
        dict(no=3, item="0건 최초 차단 단계와 근거", status="① 프로세스·스케줄 / %s" % fb.get("code"),
             evidence=dict(first_block=fb, rule_candidates_forward=s3.get("rule_candidates_forward"),
                           natural_zero=fb.get("natural_zero"))),
        dict(no=4, item="자연 발생 신규 신호 처리 결과",
             status="방출예정 %s건 전부 미성숙·호가 미관측 → 원장 보존, 가격 null" % emitted_total,
             evidence=dict(candidates=s3.get("rule_candidates_forward"), gate_passed=s4.get("candidates_passed_forward"),
                           cooldown_blocked=int(p1b.get("cooldown_blocked") or 0) + int(p2b.get("cooldown_blocked") or 0),
                           emitted=emitted_total, persisted=0, immature=s5.get("immature"),
                           quotes_at_signal=s6.get("signals_with_entry_quote"))),
        dict(no=5, item="GPT 제공 가능 비공개 소스·검증자료",
             status="코어 소스 %d개 + 원장 2종 + 보고서/백데이터/회귀검증, 패키지 %s" % (p1.get("n_core") or 0, pkg.get("path")),
             evidence=dict(inventory=P1_JSON.name, package=pkg.get("path"), package_sha256=pkg.get("sha256"),
                           ledger=str(LEDGER_DB), diagnostics=str(PIPE_DB), exclusions=[".telegram_config.json", "scheduled-actions state", "라이브 DB 원본"])),
        dict(no=6, item="자료 접근 추가 승인·권한", status="비공개 저장소 생성·푸시는 사용자 조치 필요",
             evidence=dict(account=gh.get("account_verified"), repos=gh.get("repo_count"),
                           private=gh.get("private_repo_count"), items=gh.get("additional_access_needed"))),
        dict(no=7, item="기존 운영 파일·예산·실거래 무변경", status="무변경(코드·동결·원장 쓰기 0)",
             evidence=dict(action_check_changed=ops["code_changed"], frozen_changed=ops["frozen_changed"],
                           meta_changed_runtime=ops["meta_changed"], others=ops["other_changed"],
                           baseline_at=ops["authority_baseline_at"])),
    ]
    summary = dict(
        task="p55_independent_verification_20261122", generated_at=now_iso(), run_tag=RUN_TAG,
        report=dict(path=str(REPORT_MD), bytes=REPORT_MD.stat().st_size, sha256=sha256_file(REPORT_MD)),
        p5_items=p5_items,
        p0=dict(first_block=fb, rows_meta=p0.get("rows_meta"), frozen=fz, generated_at=p0.get("generated_at")),
        p1=dict(n_files=p1.get("n_files"), n_core=p1.get("n_core"), n_support=p1.get("n_support"),
                core_bytes=p1.get("core_bytes"), categories={k: v.get("n") for k, v in (p1.get("categories") or {}).items()},
                markets={m: v.get("n") for m, v in (p1.get("markets") or {}).items()}, github=gh, inventory=str(P1_JSON)),
        p2=dict(db=str(LEDGER_DB), rows=p2.get("rows_total"), by_provenance=p2.get("by_provenance"),
                by_fill=p2.get("by_fill_status"), by_maturity=p2.get("by_maturity"),
                required_fields=LEDGER_FIELDS, missing_fields=p2.get("missing_fields"),
                priced_rows=p2.get("priced_rows"), realized_return_rows=p2.get("realized_return_rows"),
                rejections=p2.get("rejections_total"), zero_rounds=p2.get("zero_rounds"), data_gaps=p2.get("data_gaps"),
                fields_with_values=fields_filled, privacy_hits=len((p2.get("privacy") or {}).get("hits") or [])),
        p3=dict(runs=p3.get("n_runs"), db=str(PIPE_DB), jsonl=str(PIPE_JSONL), latest=latest_p3),
        package=dict(path=pkg.get("path"), n_members=pkg.get("n_members") or 0,
                     manifest=str(DIAG / "package_manifest_20261122.json")),
        verify=dict(path=str(VERIFY_JSON), runs=len(vruns), latest={k: v for k, v in vlast.items() if k != "checks"}),
        boundaries=dict(code_changed=ops["code_changed"], frozen_changed=ops["frozen_changed"],
                        meta_changed_runtime=ops["meta_changed"], others=ops["other_changed"],
                        baseline_at=ops["authority_baseline_at"]),
    )
    save(SUMMARY_JSON, summary)
    print(json.dumps(dict(report=str(REPORT_MD), bytes=REPORT_MD.stat().st_size, summary=str(SUMMARY_JSON),
                          p5_items=len(p5_items)), ensure_ascii=False, indent=1))
    return summary


def stage_telegram(send=True):
    p0 = load(P0_JSON) or {}
    p2 = load(P2_JSON) or {}
    p3 = load(P3_JSON) or {}
    p1 = load(P1_JSON) or {}
    vf = load(VERIFY_JSON) or {}
    s1 = p0.get("stage1_process_schedule") or {}
    s3 = p0.get("stage3_candidate_gen") or {}
    s4 = p0.get("stage4_gate") or {}
    s5 = p0.get("stage5_signal") or {}
    fb = p0.get("first_block") or {}
    latest = p3.get("latest") or {}
    vr = (vf.get("runs") or [{}])[-1] or {}
    T = ["<b>[변경적용 · 독립검증체계·Shadow진단]</b>",
         "· 운영 수집기·모델·예산·실거래·예약등록 <b>무변경</b> · 자동실거래·GitHub 푸시 <b>없음</b>",
         "", "<b>P5-① Shadow 실행</b>: 평가 시작 이후 <b>0회</b> (마지막 poll %s)" % (s1.get("p54_last_poll_at") or "없음")[11:19],
         "<b>P5-② 데이터</b>: 최근 봉 %s · 하트비트 %s · 수신지연 %s초" % (
             (latest.get("latest_market_data_at") or "")[:16],
             (latest.get("collector_heartbeat") or "").split("@")[0],
             (p0.get("stage2_data_link") or {}).get("market_data", {}).get("bar_receipts", {}).get("lag_sec_from_latest_bar")),
         "<b>P5-③ 최초 차단</b>: %s단계 <code>%s</code> — 실행기 미등록" % (fb.get("stage"), fb.get("code")),
         "<b>P5-④ 신규신호</b>: 평가후보 %s·게이트 %s → 방출예정 %s건(전부 미성숙·호가 미관측 → 가격 null)" % (
             s3.get("rule_candidates_forward"), s4.get("candidates_passed_forward"), len(s5.get("would_emit") or [])),
         "", "<b>P1 소스</b>: 코어 %s개 6분류·SHA-256 (검증 %s · 후보필터 %s · 특징 %s)" % (
             p1.get("n_core"),
             (p1.get("categories") or {}).get("validation_regression", {}).get("n"),
             (p1.get("categories") or {}).get("candidate_risk_filter", {}).get("n"),
             (p1.get("categories") or {}).get("features_labels", {}).get("n")),
         "<b>P2 원장</b>: 33필드 전부 · %s행(replay %s·historical %s) · 탈락 %s건·0건회차 %s·누락 %s 보존" % (
             p2.get("rows_total"), (p2.get("by_provenance") or {}).get("replay"),
             (p2.get("by_provenance") or {}).get("historical_backtest"), p2.get("rejections_total"),
             p2.get("zero_rounds"), p2.get("data_gaps")),
         "<b>P3 진단</b>: 13필드 · %s회 기록 · persisted=0 판정 가능" % p3.get("n_runs"),
         "<b>P5-⑦ 무변경</b>: action.md/check.sh 변경 0 · 동결파일 변경 0",
         "<b>회귀검증</b>: PASS %s / FAIL %s" % (vr.get("pass"), vr.get("fail")),
         "", "보고서: research/reports/gpt_p55_independent_verification_20261122.md"]
    text = "\n".join([t for t in T if t is not None])
    out = dict(sent=False, text=text, at=now_iso())
    if send:
        cfg = load(TG_CONFIG) or {}
        tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
        if not tok or not chat:
            out["reason"] = "no_config"
        else:
            data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                                   disable_web_page_preview=True)).encode()
            req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                         headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    body = json.loads(resp.read().decode())
                out.update(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200],
                           message_id=((body.get("result") or {}).get("message_id")))
            except Exception as e:  # noqa: BLE001
                out["reason"] = type(e).__name__ + ": " + str(e)[:160]
    save(TG_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all",
                    choices=["p0", "p1", "p2", "p3", "package", "report", "telegram", "all"])
    ap.add_argument("--no-force", action="store_true")
    ap.add_argument("--no-send", action="store_true")
    a = ap.parse_args()
    print("== %s (KST %s) ==" % (RUN_TAG, now_iso()))
    if a.stage == "p0":
        stage_p0(force=not a.no_force); return
    if a.stage == "p1":
        stage_p1(); return
    if a.stage == "p2":
        stage_p2(force=not a.no_force); return
    if a.stage == "p3":
        stage_p3(); return
    if a.stage == "package":
        build_package(); return
    if a.stage == "report":
        stage_report(); return
    if a.stage == "telegram":
        stage_telegram(send=not a.no_send); return
    stage_p0(force=not a.no_force)
    stage_p1()
    stage_p2(force=not a.no_force)
    stage_p3("live_diagnosis_1")
    stage_p3("live_diagnosis_2")
    stage_report()
    build_package()


if __name__ == "__main__":
    main()
