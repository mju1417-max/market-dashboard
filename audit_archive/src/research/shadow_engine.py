#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/shadow_engine.py — 25차 3순위-B: **Shadow 자동 연결** 엔진.

GPT 제25차 §5-2 요구의 구현. 개발(DEV) 평가를 통과해 동결(`strategy_registry.status='candidate'`)된
후보를 Shadow 로 승격하고, **등록 이후 실제 신규 데이터**로 신호·성과를 수집해 유지/기각을 자동 판정한다.

파이프라인 (한 방향, 되돌림 없음)
  candidate → frozen(shadow 등록 시 조건·해시 동결) → shadow
            → 미래 신호 수집(first_received_ts·decision_at 기록)
            → 성과 확정(전방 60분 +5%/-3%, 비용 차감)
            → 유지(watching, 계속 관측) / 자동 기각(rejected)

경계 (지키지 않으면 이 모듈은 의미가 없다)
  · 운영 데이터는 `mode=ro` 로만 읽는다. 쓰기는 --db(원장) 하나.
  · 예산 규약은 기존과 동일: **@market 일 10건**(전 종목 합계) + 종목별 30분 쿨다운.
  · 검증 조건(최소 표본·기각 임계)은 **등록 시점에 고정**해 verify_plan_json 에 남긴다.
    관측 중 성적을 보고 사후에 바꾸지 않는다(바꾸려면 새 shadow_id 로 등록해야 한다).
  · 자동 **기각**만 허용. 사용자 알림·실거래 승격·전략 status 'active' 전환은 코드에 없다.
  · 개발 통과 후보가 0개면 실제 Shadow 등록도 0건이다(기준 완화 금지). 0건도 정상 결과로 남긴다.
  · 합성(synthetic) 결과는 `research/.shadow_synth/` 의 **격리 원장**에서만 만들고,
    모든 행에 source='synthetic' 을 박는다. 운영 원장에는 합성 행이 0건이어야 한다.

표기
  shadow_registry.market  = 시장 코드(UP)
  shadow_signals.market   = **종목 코드**(KRW-BTC …) — 신호 한 건의 실제 대상
  → 예산은 시장 단위(@market 10/day), 쿨다운은 종목 단위(30분)로 건다.

사용
  python3 research/shadow_engine.py --db <원장> --sync                 # 동결 후보 → Shadow 등록
  python3 research/shadow_engine.py --db <원장> --scan --settle --evaluate
  python3 research/shadow_engine.py --db <원장> --status
  python3 research/shadow_engine.py --synth-demo                       # 격리 합성 end-to-end
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import online_evaluator as OE          # noqa: E402
import sparse_grid as SG               # noqa: E402

ENGINE_VERSION = "shadow_engine/1.0.0"
OP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KR_DB = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
US_DB = WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"

# 30차 P1-E: 3시장 Shadow. UP 만 보던 경로를 시장별 DB·컬럼·시각형식·비용으로 분리한다.
MARKET_CFG = {
    "UP": dict(db=OP_DB, sym_col="market", ts_text=True, fee=0.0020, sessions=("24h",), max_gap=120),
    "KR": dict(db=KR_DB, sym_col="symbol", ts_text=False, fee=0.0041, sessions=("reg",), max_gap=180),
    "US": dict(db=US_DB, sym_col="symbol", ts_text=False, fee=0.0020, sessions=("reg",), max_gap=180),
}
SYNTH_DIR = RESEARCH / ".shadow_synth"

TP, SL, HOLD = OE.TP, OE.SL, OE.HOLD           # +5% / -3% / 60분
FEE = OE.FEE
COOLDOWN_SEC = 1800
BUDGET_PER_DAY = 10

# 등록 시 고정하는 검증 계획(사후 변경 금지). 기존 평가 게이트와 같은 방향
# (정밀도·순손익이 기준선 이하로 떨어지면 기각) + 표본이 모자라면 판정하지 않고 계속 관측.
DEFAULT_VERIFY_PLAN = dict(
    min_labelled=20,          # 라벨 확정 신호가 이만큼 모여야 판정
    min_days=2,               # 최소 관측 일수(하루 몰림 방지)
    reject_precision_below=0.15,
    reject_mean_net_below=-0.50,
    horizon_bars=HOLD,
    fee_pct=round(FEE["UP"] * 100, 3),
    note="등록 시점 고정. 관측 중 사후 변경 금지(변경 필요 시 새 shadow_id 재등록).",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS shadow_registry(
  shadow_id      TEXT PRIMARY KEY,
  rule_id        TEXT NOT NULL,
  market         TEXT NOT NULL,
  candidate_hash TEXT,
  feature_hash   TEXT,
  feature_def    TEXT,
  params_json    TEXT NOT NULL,
  found_at       TEXT,
  data_cutoff_ts INTEGER,
  dev_period_start TEXT, dev_period_end TEXT,
  budget_json    TEXT NOT NULL,
  verify_plan_json TEXT NOT NULL,
  status         TEXT NOT NULL CHECK(status IN ('shadow','watching','rejected','inconclusive','retired')),
  registered_at  TEXT NOT NULL,
  shadow_start_ts INTEGER,
  last_scanned_ts INTEGER,
  n_signals      INTEGER NOT NULL DEFAULT 0,
  n_labelled     INTEGER NOT NULL DEFAULT 0,
  n_tp           INTEGER NOT NULL DEFAULT 0,
  n_fp           INTEGER NOT NULL DEFAULT 0,
  source         TEXT NOT NULL DEFAULT 'live',
  evidence_json  TEXT,
  updated_at     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shadow_signals(
  shadow_id      TEXT NOT NULL,
  market         TEXT NOT NULL,          -- 종목 코드
  bar_ts         INTEGER NOT NULL,
  first_received_ts INTEGER NOT NULL,
  decision_at    INTEGER NOT NULL,
  decision_latency_sec INTEGER NOT NULL DEFAULT 60,
  first_received_exact INTEGER NOT NULL DEFAULT 0,   -- 27차 P0-E: 1=실측, 0=재생·가정(bar_close+지연)
  latency_source TEXT,                                -- 'measured:…' / 'estimated:…' / 'assumed:default_60s'
  entry_price    REAL,
  rule_hash      TEXT,
  lab            INTEGER,
  net_pct        REAL,
  code           TEXT,
  censored       INTEGER NOT NULL DEFAULT 0,
  source         TEXT NOT NULL DEFAULT 'live',
  recorded_at    TEXT NOT NULL,
  settled_at     TEXT,
  PRIMARY KEY(shadow_id, market, bar_ts)
);
CREATE INDEX IF NOT EXISTS ix_shadow_sig_day ON shadow_signals(shadow_id, bar_ts);
CREATE TABLE IF NOT EXISTS shadow_evaluations(
  shadow_id      TEXT NOT NULL,
  evaluated_at   TEXT NOT NULL,
  n_labelled     INTEGER NOT NULL,
  n_tp           INTEGER NOT NULL,
  precision      REAL,
  mean_net       REAL,
  verdict        TEXT NOT NULL,
  reason         TEXT,
  metrics_json   TEXT,
  source         TEXT NOT NULL DEFAULT 'live',
  PRIMARY KEY(shadow_id, evaluated_at)
);
CREATE TABLE IF NOT EXISTS shadow_runs(
  run_id         TEXT PRIMARY KEY,
  market         TEXT,
  kind           TEXT NOT NULL,
  status         TEXT NOT NULL,
  detail_json    TEXT,
  source         TEXT NOT NULL DEFAULT 'live',
  at             TEXT NOT NULL
);
"""


def now_s():
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def connect(db, ro=False):
    if ro:
        return sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    os.makedirs(str(Path(db).parent), exist_ok=True)
    c = sqlite3.connect(str(db), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    # 41차 P1-A: 작은 TMPDIR(tmpfs)에서 정렬 임시파일이 CANTOPEN(14)으로 터지지 않게 메모리 사용.
    try:
        c.execute("PRAGMA temp_store=MEMORY")
    except sqlite3.Error:
        pass
    c.execute("PRAGMA busy_timeout=15000")
    c.execute("PRAGMA synchronous=NORMAL")
    c.executescript(SCHEMA)
    # 27차 P0-E 마이그레이션 — 기존 원장에 시각 출처 열을 더한다(값은 보존).
    _migrate(c)
    c.commit()
    return c


def _migrate(c):
    cols = {r[1] for r in c.execute("pragma table_info(shadow_signals)")}
    if "first_received_exact" not in cols:
        c.execute("alter table shadow_signals add column first_received_exact INTEGER NOT NULL DEFAULT 0")
    if "latency_source" not in cols:
        c.execute("alter table shadow_signals add column latency_source TEXT")
    c.execute("update shadow_signals set latency_source=coalesce(latency_source, 'assumed:legacy') "
              "where latency_source is null")


def _sane(o):
    if isinstance(o, dict):
        return {str(k): _sane(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_sane(x) for x in o]
    if isinstance(o, (str, int, float, bool)) or o is None:
        return o
    return str(o)


def log_line(c, market, kind, status, detail, source="live"):
    rid = hashlib.sha1(f"{kind}|{market}|{now_s()}|{json.dumps(detail, sort_keys=True, default=str)}"
                       .encode()).hexdigest()[:16]
    c.execute("insert or replace into shadow_runs(run_id,market,kind,status,detail_json,source,at)"
              " values(?,?,?,?,?,?,?)",
              (rid, market, kind, status,
               json.dumps(_sane(detail), ensure_ascii=False, sort_keys=True, default=str),
               source, now_s()))
    c.commit()
    return rid


# ───────────────────────────────────────────── 후보 → Shadow 등록
def _is_synthetic(evidence_json):
    try:
        ev = json.loads(evidence_json or "{}")
    except Exception:
        return False
    return str(ev.get("source", "")).startswith("synthetic") or bool(ev.get("synthetic"))


def candidates(c, market):
    return c.execute(
        "select rule_id, market, params_json, code_hash, first_found_at, design_period_start,"
        " design_period_end, evidence_json from strategy_registry"
        " where market=? and status='candidate'", (market,)).fetchall()


def register_one(c, row, source="live", shadow_start_ts=None, commit=True):
    rule_id, market, params_json, code_hash, found_at, dv_s, dv_e, ev_json = row
    params = json.loads(params_json or "[]")
    if not params:
        return None
    try:
        ev = json.loads(ev_json or "{}")
    except Exception:
        ev = {}
    cut = None
    for k in ("data_cutoff_ts", "watermark_ts"):
        if ev.get(k):
            cut = int(ev[k])
            break
    sid = "SH_" + hashlib.sha1(f"{rule_id}|{market}|{code_hash}|{now_s()}".encode()).hexdigest()[:12]
    feature_hash = hashlib.sha1(json.dumps(
        dict(feature_def="OE.compute_feats f0..f17", panel=ev.get("panel_version")),
        sort_keys=True).encode()).hexdigest()[:16]
    start = int(shadow_start_ts) if shadow_start_ts is not None else int(time.time())
    mfee = (MARKET_CFG.get(market) or MARKET_CFG["UP"])["fee"]
    plan = dict(DEFAULT_VERIFY_PLAN, fee_pct=round(mfee * 100, 3))
    c.execute("""insert into shadow_registry
      (shadow_id, rule_id, market, candidate_hash, feature_hash, feature_def, params_json,
       found_at, data_cutoff_ts, dev_period_start, dev_period_end, budget_json, verify_plan_json,
       status, registered_at, shadow_start_ts, last_scanned_ts, n_signals, n_labelled, n_tp, n_fp,
       source, evidence_json, updated_at)
      values(?,?,?,?,?,?,?,?,?,?,?,?,?,'shadow',?,?,?,0,0,0,0,?,?,?)""",
              (sid, rule_id, market, code_hash, feature_hash, "OE.compute_feats f0..f17",
               json.dumps(params, ensure_ascii=False), found_at, cut, dv_s, dv_e,
               json.dumps(dict(per_day=BUDGET_PER_DAY, unit="market", cooldown_sec=COOLDOWN_SEC,
                               tp_pct=round(TP * 100, 1), sl_pct=round(abs(SL) * 100, 1),
                               hold_min=HOLD, fee_pct=round(mfee * 100, 3)), sort_keys=True),
               json.dumps(plan, sort_keys=True), now_s(), start, None,
               source, ev_json, now_s()))
    # 동결: candidate → shadow (실거래 'active' 로는 절대 올리지 않는다)
    c.execute("update strategy_registry set status='shadow', updated_at=?"
              " where rule_id=? and market=? and status='candidate'", (now_s(), rule_id, market))
    if commit:
        c.commit()
    return dict(shadow_id=sid, rule_id=rule_id, market=market, shadow_start_ts=start,
                verify_plan=plan)


def sync(c, market="UP", source="live", include_synthetic=False, shadow_start_ts=None):
    """원장 동기화: 아직 shadow 로 등록되지 않은 동결 후보를 등록한다(멱등)."""
    rows = candidates(c, market)
    synth = [r for r in rows if _is_synthetic(r[7])]
    live = [r for r in rows if not _is_synthetic(r[7])]
    if not include_synthetic:
        rows = live
    done = {r[0] for r in c.execute("select rule_id from shadow_registry where market=?", (market,))}
    reg, skipped = [], []
    for r in rows:
        if r[0] in done:
            skipped.append(dict(rule_id=r[0], why="already_registered"))
            continue
        got = register_one(c, r, source, shadow_start_ts)
        if got:
            reg.append(got)
        else:
            skipped.append(dict(rule_id=r[0], why="no_params"))
    c.commit()
    detail = dict(candidates=len(rows), synthetic_candidates_excluded=(len(synth) if not include_synthetic else 0),
                  registered=len(reg), shadow_ids=[r["shadow_id"] for r in reg], skipped=skipped,
                  note=("동결 후보 0건 → Shadow 등록 0건(기준 완화 금지, 정상 결과)" if not rows else None))
    log_line(c, market, "sync", "ok", detail, source=source)
    return detail


# ───────────────────────────────────────────── 신호 수집
def market_symbols(conn, market):
    """시장 코드면 전 종목, 종목 코드면 그 종목 하나(기존 의미 유지)."""
    cfg = MARKET_CFG.get(market)
    if cfg:
        return [r[0] for r in conn.execute(
            f"select distinct {cfg['sym_col']} from candles_1m order by {cfg['sym_col']}")]
    return [market]


def _ts_expr(market):
    cfg = MARKET_CFG.get(market)
    return "cast(strftime('%s', ts_utc) as integer)" if (cfg and cfg["ts_text"]) else "ts_utc"


def _max_ts(conn, market):
    return conn.execute(f"select max({_ts_expr(market)}) from candles_1m").fetchone()[0]


def _read_sym(conn, market, sym, lo, hi):
    """시장별 DB 형식에 맞춰 한 종목 구간을 읽는다(읽기전용 연결 전제)."""
    cfg = MARKET_CFG.get(market)
    if not cfg:
        cfg = MARKET_CFG["UP"]
    tsx = _ts_expr(market)
    k = cfg["sym_col"]
    # trade_price(체결대금)는 업비트 DB에만 있다. KR·US 는 close×volume 으로 근사한다.
    tp_col = ",trade_price" if market == "UP" else ""
    rows = conn.execute(
        f"select {tsx},open,high,low,close,volume{tp_col} from candles_1m "
        f"where {k}=? and {tsx}>=? and {tsx}<=? order by {tsx}",
        (sym, int(lo), int(hi))).fetchall()
    if not rows:
        return None
    a = np.array(rows, dtype=object)
    ts = np.array([int(x) for x in a[:, 0]], dtype=np.int64)
    o = a[:, 1].astype(np.float64); h = a[:, 2].astype(np.float64)
    l = a[:, 3].astype(np.float64); c = a[:, 4].astype(np.float64)
    v = a[:, 5].astype(np.float64)
    try:
        tv = a[:, 6].astype(np.float64)
    except Exception:
        tv = c * v
    if market != "UP":
        tv = c * v
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=tv)


def _feat_at(A, idx, market="UP"):
    return OE.compute_feats(market, A["ts"], A["o"], A["h"], A["l"], A["c"], A["v"], A["tv"],
                            np.asarray(idx, dtype=np.int64))[0]


def _sessions(market, ts):
    """세션 배열(UP 24h / KR·US reg). 시장 모듈이 없으면 전부 통과."""
    try:
        from market_common import SessionCalendar
        return SessionCalendar(market).session_of(np.asarray(ts))
    except Exception:
        return np.array(["24h"] * len(np.asarray(ts)), dtype=object)


def _mask_from_params(F, params):
    m = np.ones(len(F), bool)
    for p in params:
        col, op, thr = int(p["col"]), p["op"], float(p["thr"])
        x = F[:, col]
        m &= (x >= thr) if op == ">=" else (x <= thr)
    return m


def decision_latency_sec(cutoff_ts=None):
    """실측 결정지연(신호봉 마감 → first_received) — **cutoff 이전에 관측된 것만** 쓴다.

    27차 P0-E: 지연분포를 검증 구간보다 미래의 관측으로 사후 보정하지 않는다.
    cutoff(보통 shadow_start_ts 또는 스캔 시작 시각) 뒤에 관측된 지연은 버린다.
    실측이 없으면 60초로 두고 **가정값**임을 출처에 남긴다(`exact=0`).
    """
    import glob as _glob
    pats = [f"{OE.SCORE_STATE}/forward_trades*.json"]
    lags, cand = [], []
    for p in sorted(sum((_glob.glob(x) for x in pats), [])):
        try:
            d = json.load(open(p))
        except Exception:
            continue
        for b in ("pending", "open", "closed"):
            for t in d.get(b) or []:
                sb, fr = t.get("signal_bar_epoch"), t.get("first_received_epoch")
                if sb is None or fr is None or not t.get("first_received_exact"):
                    continue
                lag = float(fr) - (float(sb) + 60.0)
                if lag < 0 or lag > 360:
                    continue
                cand.append((float(fr), lag))
    if cutoff_ts is not None:
        cand = [(at, lg) for at, lg in cand if at <= float(cutoff_ts)]
    lags = sorted(lg for _at, lg in cand)
    if lags:
        med = lags[len(lags) // 2]
        return float(med), f"measured:median(n={len(lags)},cutoff={cutoff_ts})", 1
    return 60.0, "assumed:default_60s(실측 지연 없음)", 0


def scan(c, market="UP", source="live", op_db=None, upto=None, only_shadow=None, symbols=None):
    """등록 이후 신규 봉에서 규칙 조건을 찾아 @market 10/day + 종목별 30분 쿨다운으로 확정한다."""
    op_db = op_db or (MARKET_CFG.get(market) or MARKET_CFG["UP"])["db"]
    conn = sqlite3.connect(f"file:{op_db}?mode=ro", uri=True, timeout=30)
    # 27차 P0-E: 지연 표본은 **그 shadow 가 관측을 시작한 시점 이전**에 관측된 것만 쓴다(미래 정보 사후 보정 금지).
    lat, lat_src, lat_exact = decision_latency_sec(None)
    q = "select * from shadow_registry where market=? and status in ('shadow','watching')"
    args = [market]
    if only_shadow:
        q += " and shadow_id=?"
        args.append(only_shadow)
    rows = c.execute(q, args).fetchall()
    cols = [d[0] for d in c.execute("select * from shadow_registry limit 0").description]
    mx = _max_ts(conn, market)
    if isinstance(mx, str):
        mx_ts = int(_dt.datetime.strptime(mx[:19], "%Y-%m-%dT%H:%M:%S")
                    .replace(tzinfo=_dt.timezone.utc).timestamp()) if mx else None
    else:
        mx_ts = int(mx) if mx is not None else None
    syms = symbols or market_symbols(conn, market)
    added, details = 0, []
    for r in rows:
        d = dict(zip(cols, r))
        if d["source"] != source:
            continue
        sid = d["shadow_id"]
        params = json.loads(d["params_json"])
        start = int(d["shadow_start_ts"] or 0)
        # 이 shadow 의 관측 시작(또는 마지막 스캔) 이전에 관측된 지연만 사용한다.
        lat, lat_src, lat_exact = decision_latency_sec(max(start, int(d["last_scanned_ts"] or start)))
        lo = max(start, int(d["last_scanned_ts"] or start)) - 3600
        hi = int(upto) if upto else (mx_ts or start + 86400)
        if hi <= max(start, lo):
            details.append(dict(shadow_id=sid, added=0, why="no_range"))
            continue
        # 온라인 상태(예산·쿨다운 이력)를 원장에서 복원
        hist = c.execute("select market, bar_ts from shadow_signals where shadow_id=?"
                         " order by bar_ts", (sid,)).fetchall()
        last_sym, day_used = {}, {}
        for sm, bt in hist:
            day = (int(bt) + 9 * 3600) // 86400
            day_used[day] = day_used.get(day, 0) + 1
            last_sym[sm] = max(last_sym.get(sm, -10 ** 12), int(bt))
        cand = []
        for sm in syms:
            A = _read_sym(conn, market, sm, lo - 7200, hi + 7200)
            if A is None or len(A["ts"]) < 130:
                continue
            ts = A["ts"]
            i0 = int(np.searchsorted(ts, start))
            i1 = int(np.searchsorted(ts, hi, side="right"))
            idx = np.arange(max(60, i0), min(i1, len(ts)))
            if len(idx) == 0:
                continue
            # 세션 밖(프리/애프터·장외) 봉은 신호로 만들지 않는다 — KR·US 연구 규칙과 같은 경계.
            sess = _sessions(market, ts[idx])
            idx = idx[sess == ("24h" if market == "UP" else "reg")]
            if len(idx) == 0:
                continue
            F = _feat_at(A, idx, market)
            hit = idx[_mask_from_params(F, params)]
            for i in hit:
                cand.append((int(ts[i]), sm, float(A["c"][i])))
        cand.sort()
        new = 0
        for bt, sm, px in cand:
            day = (bt + 9 * 3600) // 86400
            if day_used.get(day, 0) >= BUDGET_PER_DAY:
                continue
            if bt - last_sym.get(sm, -10 ** 12) < COOLDOWN_SEC:
                continue
            day_used[day] = day_used.get(day, 0) + 1
            last_sym[sm] = bt
            c.execute("""insert or ignore into shadow_signals
              (shadow_id,market,bar_ts,first_received_ts,decision_at,decision_latency_sec,
               first_received_exact,latency_source,entry_price,
               rule_hash,lab,net_pct,code,censored,source,recorded_at)
              values(?,?,?,?,?,?,?,?,?,NULL,NULL,NULL,0,?,?,?)""",
                      (sid, sm, bt, bt + 60, bt + 60 + int(round(lat)), int(round(lat)),
                       0, lat_src, px, d["candidate_hash"], source, now_s()))
            new += 1
        c.execute("update shadow_registry set last_scanned_ts=?, updated_at=? where shadow_id=?",
                  (hi, now_s(), sid))
        c.commit()
        added += new
        details.append(dict(shadow_id=sid, added=new, candidates=len(cand), symbols=len(syms),
                            latency_sec=lat, latency_source=lat_src, scanned_to=hi))
    conn.close()
    log_line(c, market, "scan", "ok", dict(added=added, shadows=len(rows), details=details), source)
    return dict(added=added, details=details, latency_sec=lat, latency_source=lat_src)


# ───────────────────────────────────────────── 성과 확정
def settle(c, market="UP", source="live", op_db=None, upto=None):
    """신호봉 이후 60분이 실제로 지난 신호만 라벨 확정한다(미래 누출 없음).

    종목별로 필요한 구간을 '한 번' 읽어 그 안에서 인덱스를 찾는다(캐시 키를 날짜로 잡아
    다른 신호에 잘린 배열을 재사용하면 라벨이 조용히 누락된다 — 2026-11-20 수리).
    """
    op_db = op_db or (MARKET_CFG.get(market) or MARKET_CFG["UP"])["db"]
    conn = sqlite3.connect(f"file:{op_db}?mode=ro", uri=True, timeout=30)
    rows = c.execute("select shadow_id,market,bar_ts,entry_price from shadow_signals"
                     " where lab is null and source=?", (source,)).fetchall()
    rows = [r for r in rows if not (upto and int(r[2]) + HOLD * 60 > int(upto))]
    skipped = 0
    by_sym = {}
    for r in rows:
        by_sym.setdefault(r[1], []).append(r)
    done = 0
    for sm, rs in by_sym.items():
        lo = min(int(r[2]) for r in rs) - 7200
        hi = max(int(r[2]) for r in rs) + (HOLD + 5) * 60 + 7200
        A = _read_sym(conn, market, sm, lo, hi)
        if A is None:
            skipped += len(rs)
            continue
        ts = A["ts"]
        for sid, _sm, bt, entry in rs:
            bt = int(bt)
            k = int(np.searchsorted(ts, bt))
            if k >= len(ts) or int(ts[k]) != bt:
                k = int(np.searchsorted(ts, bt, side="right")) - 1
                if k < 0:
                    skipped += 1
                    continue
            if k + HOLD >= len(ts):
                skipped += 1
                continue
            # 세션·날짜 경계를 넘는 라벨은 만들지 않는다(장 마감 뒤 프리장 가격으로 +5%를 세지 않음).
            sess = _sessions(market, A["ts"][k:k + HOLD + 1])
            if market != "UP" and (len(set(sess)) != 1 or sess[0] != "reg"):
                c.execute("""update shadow_signals set lab=null, net_pct=null, code='session_boundary',
                             censored=1, settled_at=? where shadow_id=? and market=? and bar_ts=?""",
                          (now_s(), sid, sm, bt))
                done += 1
                continue
            e = float(entry or A["c"][k])
            feep = (MARKET_CFG.get(market) or MARKET_CFG["UP"])["fee"] * 100
            lab, code, amb, net = SG.label_forward_bars(
                e, A["h"][k + 1:k + HOLD + 1], A["l"][k + 1:k + HOLD + 1],
                float(A["c"][k + HOLD]), fee_pct=feep)
            c.execute("""update shadow_signals set lab=?, net_pct=?, code=?, censored=?, settled_at=?
                         where shadow_id=? and market=? and bar_ts=?""",
                      (lab, net, code, 1 if lab is None else 0, now_s(), sid, sm, bt))
            done += 1
    c.commit()
    conn.close()
    log_line(c, market, "settle", "ok", dict(settled=done, pending=skipped), source)
    return dict(settled=done, pending=skipped)


# ───────────────────────────────────────────── 유지/기각 판정
def evaluate(c, market="UP", source="live"):
    """등록 시 고정한 검증계획으로 판정한다. **자동 기각만** 하고 승격은 하지 않는다."""
    rows = c.execute("select shadow_id, params_json, verify_plan_json from shadow_registry"
                     " where market=? and source=? and status in ('shadow','watching')",
                     (market, source)).fetchall()
    out = []
    for sid, pj, vj in rows:
        plan = json.loads(vj)
        agg = c.execute("""select count(*),
                                  sum(case when lab=1 then 1 else 0 end),
                                  sum(case when lab=0 then 1 else 0 end),
                                  avg(net_pct),
                                  count(distinct (bar_ts + 32400) / 86400)
                           from shadow_signals where shadow_id=? and lab is not null""",
                        (sid,)).fetchone()
        n_lab, n_tp, n_fp, mean_net, n_days = (int(agg[0] or 0), int(agg[1] or 0),
                                               int(agg[2] or 0), agg[3], int(agg[4] or 0))
        prec = (n_tp / n_lab) if n_lab else None
        verdict, reason = "keep", "관측 계속(표본 부족 또는 기각 기준 미달 아님)"
        if n_lab >= plan["min_labelled"] and n_days >= plan["min_days"]:
            if prec is not None and prec < plan["reject_precision_below"]:
                verdict, reason = "reject", f"정밀도 {prec:.3f} < {plan['reject_precision_below']}"
            elif mean_net is not None and mean_net < plan["reject_mean_net_below"]:
                verdict, reason = "reject", f"평균 순손익 {mean_net:.2f}% < {plan['reject_mean_net_below']}%"
        new_status = "rejected" if verdict == "reject" else ("watching" if n_lab else "shadow")
        met = dict(n_labelled=n_lab, n_tp=n_tp, n_fp=n_fp, precision=prec, mean_net=mean_net,
                   n_days=n_days, plan=plan)
        # 27차 P0-E: 시각 출처 분리 — 실측(first_received_exact=1)과 재생·가정(0)을 섞지 않는다.
        src = c.execute("select sum(first_received_exact=1), sum(first_received_exact=0),"
                        "       group_concat(distinct latency_source)"
                        " from shadow_signals where shadow_id=?", (sid,)).fetchone()
        met["time_basis"] = dict(n_measured=int(src[0] or 0), n_estimated=int(src[1] or 0),
                                 latency_sources=src[2],
                                 note="first_received_exact=0 은 봉 마감+지연 가정값이며 실측 수신시각이 아니다")
        c.execute("""insert or replace into shadow_evaluations
          (shadow_id,evaluated_at,n_labelled,n_tp,precision,mean_net,verdict,reason,metrics_json,source)
          values(?,?,?,?,?,?,?,?,?,?)""",
                  (sid, now_s(), n_lab, n_tp, prec, mean_net, verdict, reason,
                   json.dumps(met, ensure_ascii=False), source))
        c.execute("""update shadow_registry set status=?, n_signals=(select count(*) from
                     shadow_signals where shadow_id=?), n_labelled=?, n_tp=?, n_fp=?, updated_at=?
                     where shadow_id=?""",
                  (new_status, sid, n_lab, n_tp, n_fp, now_s(), sid))
        if verdict == "reject":
            c.execute("""update strategy_registry set status='rejected', updated_at=?,
                         evidence_json=json_set(coalesce(evidence_json,'{}'), '$.shadow_reject', ?)
                         where rule_id=(select rule_id from shadow_registry where shadow_id=?)
                         and market=?""", (now_s(), reason, sid, market))
        c.commit()
        out.append(dict(shadow_id=sid, status=new_status, verdict=verdict, reason=reason,
                        n_labelled=n_lab, precision=prec, mean_net=mean_net))
    log_line(c, market, "evaluate", "ok", dict(judged=len(out), results=out), source)
    return dict(judged=len(out), results=out)


def status(db):
    c = connect(db, ro=True)
    try:
        tabs = {t: c.execute(f"select count(*) from {t}").fetchone()[0]
                for t in ("shadow_registry", "shadow_signals", "shadow_evaluations", "shadow_runs")}
        cols = [x[0] for x in c.execute("select * from shadow_registry limit 0").description]
        reg = []
        for r in c.execute("select * from shadow_registry order by registered_at"):
            d = dict(zip(cols, r))
            d.pop("params_json", None)
            d.pop("evidence_json", None)
            reg.append(d)
        synth = c.execute("select count(*) from shadow_registry where source='synthetic'").fetchone()[0]
    finally:
        c.close()
    return dict(engine=ENGINE_VERSION, counts=tabs, synthetic_rows=synth, registry=reg)


# ───────────────────────────────────────────── 격리 합성 end-to-end
SYNTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS candles_1m (
  market TEXT NOT NULL, ts_utc TEXT NOT NULL, ts_kst TEXT NOT NULL,
  open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
  volume REAL NOT NULL, trade_price REAL NOT NULL, PRIMARY KEY(market, ts_utc));
"""


def _iso(sec):
    return _dt.datetime.fromtimestamp(int(sec), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _ks(sec):
    return _dt.datetime.fromtimestamp(int(sec), _dt.timezone(_dt.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S")


def build_synth_bars(db_path, t0=None, days=2, seed=25, good_prob=0.08):
    """합성 1분봉 — '거래대금만 터지고 가격은 아직 안 오른' 뒤 대부분은 실패, 일부만 급등.

    합성 후보 규칙: compute_feats col7(거래대금 배율 vol_ratio) >= 3.0.
    신호 분에는 가격이 횡보(선행 조건)하고, 이후 60분 경로가 good/bad 로 갈린다.
    """
    rng = np.random.default_rng(seed)
    t0 = int(t0 if t0 is not None else _dt.datetime(2026, 11, 1, tzinfo=_dt.timezone.utc).timestamp())
    n = days * 1440
    syms = ["KRW-SYN1", "KRW-SYN2", "KRW-SYN3"]
    if Path(db_path).exists():
        Path(db_path).unlink()
    con = sqlite3.connect(str(db_path))
    con.executescript(SYNTH_SCHEMA)
    plan = {}
    for si, sym in enumerate(syms):
        sig_minutes = sorted({d * 1440 + h * 60 + int(rng.integers(5, 40))
                              for d in range(days) for h in (1, 5, 9, 13, 17, 21)})
        # 합성 결과를 결정적으로 만든다: 종목마다 **첫 신호 1건만** 급등(good), 나머지는 실패.
        # → 정밀도가 등록 시 고정한 기각 임계(0.15) 아래로 떨어져 '자동 기각' 경로까지 간다.
        good = {m: (k == 0) for k, m in enumerate(sig_minutes)}
        px = 100.0 + si * 10
        rows = []
        for i in range(n):
            spike = 6.0 if any(m - 4 <= i <= m for m in sig_minutes) else 1.0
            drift = 0.0
            for m, g in good.items():
                if m < i <= m + 60:
                    drift = 0.0011 if g else -0.0002
            px *= (1 + drift + float(rng.normal(0, 0.0003)))
            hi = px * (1 + 0.0005)
            lo = px * (1 - 0.0005)
            op = px * (1 - 0.0002)
            vol = spike * (1 + float(rng.random()) * 0.5)
            ts = t0 + i * 60
            rows.append((sym, _iso(ts), _ks(ts), op, hi, lo, px, vol, px * vol))
        con.executemany("insert or replace into candles_1m values(?,?,?,?,?,?,?,?,?)", rows)
        plan[sym] = dict(signal_minutes=len(sig_minutes), good=sum(good.values()))
    con.commit()
    con.close()
    return dict(db=str(db_path), days=days, symbols=syms, plan=plan)


def synth_demo(keep=True):
    """candidate → frozen → shadow → 신호 수집 → 성과 확정 → 자동 기각 전체 경로(격리).

    운영 원장·운영 DB는 읽지도 쓰지도 않는다(별도 디렉터리의 합성 봉·합성 원장만 사용).
    """
    SYNTH_DIR.mkdir(parents=True, exist_ok=True)
    work = SYNTH_DIR / _dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    work.mkdir(parents=True, exist_ok=True)
    bars_db = work / "synth_bars.db"
    led = work / "synth_knowledge.db"
    sb = build_synth_bars(bars_db)
    c = connect(led)
    c.execute("""create table if not exists strategy_registry(
      rule_id TEXT NOT NULL, market TEXT NOT NULL, params_json TEXT NOT NULL, code_hash TEXT NOT NULL,
      first_found_at TEXT NOT NULL, design_period_start TEXT, design_period_end TEXT,
      status TEXT NOT NULL, evaluator_version TEXT, evidence_json TEXT, updated_at TEXT NOT NULL,
      PRIMARY KEY(rule_id, market))""")
    params = [dict(cond="volr_3", col=7, op=">=", thr=3.0)]
    ev = dict(source="synthetic_isolation", synthetic=True, data_cutoff_ts=0,
              panel_version="panel/1.0.0", note="합성 후보 — 실제 성적과 무관")
    c.execute("""insert or replace into strategy_registry
      (rule_id,market,params_json,code_hash,first_found_at,design_period_start,design_period_end,
       status,evaluator_version,evidence_json,updated_at)
      values(?,?,?,?,?,?,?,'candidate',?,?,?)""",
              ("SYNTH_SHADOW_001", "UP", json.dumps(params), "synthhash", now_s(),
               "2026-11-01", "2026-11-01", ENGINE_VERSION, json.dumps(ev), now_s()))
    c.commit()
    reg = sync(c, "UP", source="synthetic", include_synthetic=True, shadow_start_ts=0)
    sc = scan(c, "UP", source="synthetic", op_db=bars_db)
    st = settle(c, "UP", source="synthetic", op_db=bars_db)
    evl = evaluate(c, "UP", source="synthetic")
    stt = status(led)
    out = dict(work=str(work), bars=sb, register=reg, scan=sc, settle=st, evaluate=evl,
               status=stt, isolated=True,
               note="합성 결과는 격리 원장에만 존재하며 실제 성적과 완전 분리된다")
    (work / "synth_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str))
    c.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="Shadow 자동 연결 엔진")
    ap.add_argument("--db", default=str(RESEARCH / "knowledge.db"), help="지식 원장 경로")
    ap.add_argument("--market", default="UP")
    ap.add_argument("--sync", action="store_true", help="동결 후보 → Shadow 등록")
    ap.add_argument("--scan", action="store_true")
    ap.add_argument("--settle", action="store_true")
    ap.add_argument("--evaluate", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--op-db", default=None, help="운영 1분봉 DB(기본 운영 경로·읽기전용)")
    ap.add_argument("--include-synthetic", action="store_true", help="[격리 전용] 합성 후보 포함")
    ap.add_argument("--synth-demo", action="store_true", help="격리 합성 end-to-end 데모")
    a = ap.parse_args(argv)
    if a.synth_demo:
        print(json.dumps(synth_demo(), ensure_ascii=False, default=str))
        return 0
    if a.status:
        print(json.dumps(status(a.db), ensure_ascii=False, default=str))
        return 0
    c = connect(a.db)
    out = {}
    try:
        if a.sync:
            out["sync"] = sync(c, a.market, include_synthetic=a.include_synthetic)
        if a.scan:
            out["scan"] = scan(c, a.market, op_db=a.op_db)
        if a.settle:
            out["settle"] = settle(c, a.market, op_db=a.op_db)
        if a.evaluate:
            out["evaluate"] = evaluate(c, a.market)
    finally:
        c.close()
    print(json.dumps(out, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
