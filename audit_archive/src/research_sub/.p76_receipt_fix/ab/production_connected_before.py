#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/production_connected.py — 30차 P1-E: **운영 스케줄에 실제로 연결된** 3시장 자기발전.

`e2e_connected` (29차: 격리 `.p1_e2e_test/` 에서 한 번 돌린 계약 실증) 와
`production_connected` (이 모듈: 운영 30분/5분 스케줄 안에서 계속 도는 세대교체 + **진짜 미래 Shadow**)
를 엄격히 구분하기 위한 실행기다.

한 회차 = 한 시장 · 한 단계 (예산 초과 시 커서 저장 → 다음 회차 재개)
  rotate          generation_rotation.rotate() — 적재·국면 갱신·272 격자·동결·Shadow 등록·실패 원장
  shadow_sync     동결 후보 → prod_shadow 등록(등록 시각 이후 데이터만 관측)
  shadow_scan     등록 **이후** 새 봉에서 신호 수집. first_received/decision 은 **실제 실행 시각**,
                  봉 마감 대비 지연(staleness_sec)을 그대로 기록. US 는 동결 `stale_max_sec` 초과 시
                  신호 대신 `expired` 로 남기고 would-be 수치를 별도 보존한다.
  shadow_settle   60분이 실제로 지난 신호만 라벨 확정(+5% 사건 시각·entry/decision 대비 초·상승폭 오차)
  shadow_evaluate 등록 시 고정한 검증계획으로 유지/자동기각(승격 없음)

경계
  · 운영 1분봉 DB 는 mode=ro/query_only. 쓰기는 --db 원장 하나.
  · 미래 데이터 누수 없음: 스캔은 last_scanned 이후, 라벨은 봉 마감+60분 이후에만.
  · 실거래·알림·승격 없음. 자동 기각만.
  · 60초 셸 상한: 호출자가 --budget(초)을 주고, 이 모듈은 단계 중간중간 예산을 확인해 커서를 남긴다.

사용
  python3 research/production_connected.py --db <원장> --stage next --budget 12
  python3 research/production_connected.py --db <원장> --stage rotate --market KR --budget 30
  python3 research/production_connected.py --db <원장> --status
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import auto_researcher as AR          # noqa: E402
import generation_rotation as GR      # noqa: E402
import shadow_engine as SE            # noqa: E402
import research_universe as RU        # noqa: E402

VERSION = "production_connected/1.0.0"
KST = _dt.timezone(_dt.timedelta(hours=9))
MARKETS = ("UP", "KR", "US")
STAGES = ("rotate", "shadow_sync", "shadow_scan", "shadow_settle", "shadow_evaluate")
HOLD_MIN = 60
TP, SL = 0.05, 0.03
BUDGET_PER_DAY = 10
COOLDOWN_SEC = 1800
# P1-C: 미국 신호의 데이터 지연 상한. **사전 동결**값(등록 시각·근거·해시를 남긴다).
STALE_MAX_SEC = {"US": 420, "KR": None, "UP": None}
STALE_FREEZE = dict(
    version="stale_gate/1.0.0",
    values={"US": 420},
    basis=("5분 수집 주기(300s) + 수집·계산 여유 120s. 이보다 오래된 봉은 '지금 진입 가능한 가격'이 아니다. "
           "실측된 수집 지연(466~770s)은 이 한도를 넘으며, 그런 봉으로 만든 신호는 사후 관측이지 사전포착이 아니다."),
    frozen_at="2026-11-20T22:30:00+09:00",
    change_rule="관측 중 변경 금지. 바꾸려면 새 전략 ID로 등록하고 미래 데이터로만 검증한다.",
)
def _load_stale_freeze() -> dict:
    """사전 동결 파일(stale_gate_freeze_20261120.json)을 **단일 출처**로 쓴다.

    31차 검증에서 인라인 사본의 해시(ae6139…)가 동결 파일 해시(f0c02b7…)와 달랐다 —
    같은 값을 두 곳에 두면 반드시 갈라진다. 파일이 없거나 값이 다르면 인라인 사본을 쓰고
    그 사실을 `source` 로 남긴다(값은 항상 420 으로 같다).
    """
    p = RES / "stale_gate_freeze_20261120.json"
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        if d.get("values") == STALE_FREEZE["values"]:
            return dict(d, source="stale_gate_freeze_20261120.json")
    except Exception:
        pass
    return dict(STALE_FREEZE, source="inline_fallback")


STALE_FROZEN = _load_stale_freeze()
STALE_HASH = STALE_FROZEN.get("hash") or SE.hashlib.sha1(
    json.dumps(STALE_FREEZE, sort_keys=True).encode()).hexdigest()[:16]

SCHEMA = """
CREATE TABLE IF NOT EXISTS prod_state(
  market TEXT NOT NULL, key TEXT NOT NULL, value TEXT, updated_at TEXT NOT NULL,
  PRIMARY KEY(market,key));
CREATE TABLE IF NOT EXISTS prod_shadow(
  prod_id TEXT PRIMARY KEY, market TEXT NOT NULL, shadow_id TEXT, rule_id TEXT,
  params_json TEXT NOT NULL, conditions_json TEXT, registered_at TEXT NOT NULL,
  shadow_start_ts INTEGER NOT NULL, data_cutoff_ts INTEGER,
  status TEXT NOT NULL DEFAULT 'shadow', last_scanned_ts INTEGER, symbol_cursor INTEGER DEFAULT 0,
  fee_pct REAL, stale_max_sec INTEGER, verify_plan_json TEXT, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS prod_signals(
  prod_id TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
  bar_close_ts INTEGER, first_received_ts INTEGER, analysis_available_ts INTEGER,
  entry_available_ts INTEGER, decision_at INTEGER, staleness_sec INTEGER,
  status TEXT NOT NULL, ref_price REAL, entry_price REAL, tp_price REAL,
  feats_json TEXT, budget_day TEXT, source TEXT NOT NULL DEFAULT 'live', recorded_at TEXT NOT NULL,
  lab INTEGER, code TEXT, net_pct REAL, fwd_max_pct REAL, event_ts INTEGER,
  event_offset_sec INTEGER, event_vs_decision_sec INTEGER, event_vs_entry_sec INTEGER,
  price_gain_err_pct REAL, censored INTEGER DEFAULT 0, settled_at TEXT,
  bar_close_at INTEGER, collector_received_at INTEGER, feature_ready_at INTEGER,
  event_at INTEGER, scan_at INTEGER, capture_class TEXT, late_reason TEXT,
  latency_source_json TEXT, gate_state TEXT,
  PRIMARY KEY(prod_id, market, symbol, bar_ts));
CREATE INDEX IF NOT EXISTS ix_prod_sig_mkt ON prod_signals(market, bar_ts);
CREATE TABLE IF NOT EXISTS prod_late_observations(
  prod_id TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
  capture_class TEXT NOT NULL, late_reason TEXT, bar_close_at INTEGER, collector_received_at INTEGER,
  decision_at INTEGER, staleness_sec INTEGER, event_at INTEGER, lab INTEGER, net_pct REAL,
  moved_at TEXT, PRIMARY KEY(prod_id, market, symbol, bar_ts));
CREATE TABLE IF NOT EXISTS prod_runs(
  run_id TEXT PRIMARY KEY, market TEXT, stage TEXT NOT NULL, status TEXT NOT NULL,
  detail_json TEXT, sec REAL, at TEXT NOT NULL);
"""


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_s():
    return int(time.time())


def connect(db):
    c = sqlite3.connect(str(db), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=15000")
    c.executescript(SCHEMA)
    c.commit()
    migrate(c)
    return c


SIG_EXTRA_COLS = (
    ("bar_close_at", "INTEGER"), ("collector_received_at", "INTEGER"),
    ("feature_ready_at", "INTEGER"), ("event_at", "INTEGER"), ("scan_at", "INTEGER"),
    ("capture_class", "TEXT"), ("late_reason", "TEXT"),
    ("latency_source_json", "TEXT"), ("gate_state", "TEXT"),
)


def migrate(c):
    """기존 원장에 31차 P0-3 시각 열을 추가한다(값은 이후 스캔분부터 채운다)."""
    have = {r[1] for r in c.execute("PRAGMA table_info(prod_signals)")}
    for name, typ in SIG_EXTRA_COLS:
        if name not in have:
            c.execute(f"ALTER TABLE prod_signals ADD COLUMN {name} {typ}")
    c.commit()


def gate_state(market: str) -> dict:
    """WAL 복제 컷오프 게이트 상태(32차 P0-4). 복제본이 없으면 **원본 직독**으로 표기한다.

    · open          복제본 manifest 가 있고 cutoff_gate.state=open
    · pause         지연·schema 초과 → 복제본 신호는 평가에서 제외
    · unknown       manifest 가 있는데 상태를 못 읽음 / 복제본 경로인데 근거 없음 → 격리
    · source_direct 복제본을 쓰지 않고 원본 DB 를 직접 읽음(무결성=원본 그 자체, 신선도=staleness_sec)
    """
    dbp = (SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["db"]
    try:
        import wal_replica as WR
        man = WR.read_manifest(dbp)
    except Exception:
        man = None
    if man:
        g = (man.get("cutoff_gate") or {}).get("state")
        if g in ("open", "pause", "unknown"):
            return dict(state=g, source="replica_manifest", reason=(man.get("cutoff_gate") or {}).get("reason"),
                        manifest_at=man.get("generated_at"))
        return dict(state="unknown", source="replica_manifest", reason="gate_state_missing")
    return dict(state="source_direct", source="source_db", reason="no_replica_manifest",
                manifest_at=None)


def _ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    return c


def _universe_cache_path(market: str, n: int, db_path=None) -> Path:
    """(72차 P0-1) 유니버스 캐시의 **출력 경로**만 예약이 쓸 수 있는 state/ 로 옮긴다.

    예약 실행(check.sh 샌드박스)은 research/ 가 읽기전용이라, 컷오프가 하루 넘게 지나 재생성이
    필요한 날에는 기존 `research/reports/universe_*.tmp` 쓰기가 `OSError: [Errno 30]` 로 죽었다.
    종목 정의·시장 필터·데이터 컷오프·선정 순서는 research_universe 가 그대로 결정하며
    이 함수는 저장 위치만 정한다(db_path 의 부모인 state/).
    """
    d = os.environ.get("PROD_UNIVERSE_CACHE_DIR")
    base = Path(d) if d else ((Path(db_path).parent / "universe_cache") if db_path else None)
    if base is None:            # 원장 경로가 없는 수동 실행은 기존 경로를 그대로 쓴다
        return _legacy_universe_cache_path(market, n)
    return base / f"universe_{market}_{n}_20261120.json"


def _legacy_universe_cache_path(market: str, n: int) -> Path:
    return RU.RES / "reports" / f"universe_{market}_{n}_20261120.json"


def universe_symbols(market: str, n: int = 60, db_path=None) -> list[str]:
    """운영 자기발전용 유니버스 — 컷오프 고정 연구 유니버스 상위 n(거래대금 순)."""
    cache = _universe_cache_path(market, 150, db_path)
    legacy = _legacy_universe_cache_path(market, 150)
    u = RU.load_or_build(market, 150, path=cache,
                         seed_from=(legacy if cache != legacy else None))
    return list(u["symbols"][:n])


# ───────────────────────────────────────────────── 상태
def get_state(c, market):
    rows = c.execute("select key, value from prod_state where market=?", (market,)).fetchall()
    return {k: json.loads(v) if v and v[:1] in "[{\"" else v for k, v in rows}


def set_state(c, market, **kv):
    at = now_iso()
    for k, v in kv.items():
        c.execute("insert into prod_state(market,key,value,updated_at) values(?,?,?,?) "
                  "on conflict(market,key) do update set value=excluded.value, updated_at=excluded.updated_at",
                  (market, k, json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else v, at))
    c.commit()


def next_stage(c, market):
    st = get_state(c, market)
    s = st.get("next_stage") or "rotate"
    if s not in STAGES:
        s = "rotate"
    return s


def advance(c, market, stage):
    i = STAGES.index(stage)
    set_state(c, market, next_stage=STAGES[(i + 1) % len(STAGES)])


# ───────────────────────────────────────────── 단계 1: 세대교체
def stage_rotate(c, market, budget, log, db_path=None):
    env = os.environ.get("AR_UNIVERSE_FILE")
    if market != "UP":
        syms = universe_symbols(market, 60, db_path=db_path)
        path = Path(os.environ.get("PROD_UNIVERSE_PATH") or
                    (Path(db_path or "tmp").parent / f"prod_universe_{market}.json"))
        try:
            path.write_text(json.dumps({market: syms}), encoding="utf-8")
            os.environ["AR_UNIVERSE_FILE"] = str(path)
            AR.set_universe({market: syms})
        except OSError:
            AR.set_universe({market: syms})
    try:
        out = GR.rotate(str(db_path), market=market, budget=budget, quiet=True,
                        # 40차 P0-1: 이 단계도 회차 전체 예산을 지켜 **반드시 JSON 을 출력**하게 한다
                        total_budget=max(6.0, float(budget) + 2.0),
                        state_dir=(str(Path(db_path).parent) if db_path else None))
    finally:
        if env is None:
            os.environ.pop("AR_UNIVERSE_FILE", None)
    return dict(status=out.get("status"), engine_status=out.get("engine_status"),
                new_gen=out.get("new_gen"), tested=out.get("tested"), passed=out.get("passed"),
                new_rows=(out.get("engine") or {}).get("new_rows"),
                panel_total=(out.get("engine") or {}).get("panel_total"),
                shadow_registered=(out.get("shadow") or {}).get("registered"),
                shadow_scan=(out.get("shadow") or {}).get("scan"),
                rotation_id=out.get("rotation_id"), sec=out.get("sec"))


# ───────────────────────────────────────────── 단계 2: Shadow 등록
def stage_shadow_sync(c, market, budget, log):
    got = SE.sync(c, market, source="live")
    registered = []
    for sid in got.get("shadow_ids") or []:
        row = c.execute("select shadow_id,rule_id,params_json,found_at,data_cutoff_ts,verify_plan_json,"
                        "shadow_start_ts,evidence_json from shadow_registry where shadow_id=?", (sid,)).fetchone()
        if not row:
            continue
        sid_, rule, params, found, cut, plan, start, ev = row
        prod_id = "P_" + str(sid_).replace("SH_", "")
        conds = None
        try:
            conds = json.loads(ev or "{}").get("conditions")
        except Exception:
            pass
        fee = (SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["fee"] * 100
        c.execute("""insert or replace into prod_shadow
          (prod_id,market,shadow_id,rule_id,params_json,conditions_json,registered_at,shadow_start_ts,
           data_cutoff_ts,status,last_scanned_ts,symbol_cursor,fee_pct,stale_max_sec,verify_plan_json,updated_at)
          values(?,?,?,?,?,?,?,?,?,'shadow',?,0,?,?,?,?)""",
                  (prod_id, market, sid_, rule, params,
                   json.dumps(conds, ensure_ascii=False) if conds else None,
                   now_iso(), int(start), cut, int(start), fee, STALE_MAX_SEC.get(market),
                   plan, now_iso()))
        registered.append(prod_id)
    c.commit()
    return dict(candidates=got.get("candidates"), registered=len(registered), prod_ids=registered)


# ───────────────────────────────────────────── 단계 3: 진짜 미래 신호 스캔
def _market_conn(market):
    return _ro((SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["db"])


def _feat(c, market, sym, lo, hi, conn=None):
    """한 종목 구간 읽기. conn 을 넘기면 재사용한다(종목마다 연결을 열면 60종목에 30초가 든다)."""
    if conn is not None:
        return SE._read_sym(conn, market, sym, lo, hi)
    cn = _market_conn(market)
    try:
        return SE._read_sym(cn, market, sym, lo, hi)
    finally:
        cn.close()


def _receipts(conn, market, sym, bar_ts_list) -> dict:
    """수집기가 남긴 **봉별 최초 수신 시각**(bar_receipts). 없으면 빈 dict(=미측정)."""
    if not bar_ts_list:
        return {}
    try:
        q = ("select bar_ts, received_at from bar_receipts where symbol=? and bar_ts between ? and ?")
        lo, hi = min(bar_ts_list), max(bar_ts_list)
        return {int(r[0]): int(r[1]) for r in conn.execute(q, (sym, lo, hi))}
    except Exception:
        return {}


LATE_MAX_SEC_DEFAULT = 900      # 시장별 stale_max_sec 가 없을 때의 '늦은 관측' 기준(15분)


def classify_signal(market, bt, bar_close, now, stale_max, registered_ts, gate, status) -> tuple:
    """capture_class 를 코드로 확정한다(추측 없이 각 근거를 문자열로 남긴다).

    prospective_early_capture : 게이트 정상 · 봉 마감 후 stale 한도 내 · 등록 이후 봉
    late_observation          : 게이트 정상 · stale 한도 초과(수집 지연으로 늦게 관측됨)
    catch_up_window           : 등록 시점보다 **이전** 봉(백데이트 시작 창을 따라잡은 것)
    blocked_by_cutoff_gate    : cutoff_gate 가 pause/unknown → 신선도·무결성 미확인
    """
    gs = (gate or {}).get("state")
    if gs in ("pause", "unknown"):
        return "blocked_by_cutoff_gate", "cutoff_gate_%s(%s)" % (gs, (gate or {}).get("reason"))
    if registered_ts and int(bar_close) < int(registered_ts):
        return "catch_up_window", "bar_closed_before_registration(+%ds)" % (int(registered_ts) - int(bar_close))
    lim = int(stale_max) if stale_max is not None else LATE_MAX_SEC_DEFAULT
    if int(now - bar_close) > lim:
        return "late_observation", "staleness_%ds_over_limit_%ds" % (int(now - bar_close), lim)
    return "prospective_early_capture", None


def stage_shadow_scan(c, market, budget, deadline, log, symbols=None, now_ts=None,
                      db_path=None):
    rows = c.execute("select prod_id,params_json,shadow_start_ts,last_scanned_ts,symbol_cursor,"
                     "stale_max_sec,fee_pct,registered_at from prod_shadow "
                     "where market=? and status in ('shadow','watching')",
                     (market,)).fetchall()
    syms = symbols or universe_symbols(market, 60, db_path=db_path)
    if not syms:
        return dict(status="no_universe", added=0)
    now = int(now_ts or now_s())
    t_scan0 = time.monotonic()          # 측정 기준(스캔 시작). 시각은 now + 경과로 일관되게 매긴다.
    gate = gate_state(market)
    added = expired = blocked = 0
    scanned_syms = 0
    details = []
    conn = _market_conn(market)
    try:
      for (pid, params_json, start, last_scan, cursor, stale_max, fee, reg_at) in rows:
        try:
            reg_ts = int(_dt.datetime.strptime(str(reg_at)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
        except Exception:
            reg_ts = None
        params = json.loads(params_json or "[]")
        lo_ts = int(max(int(start), int(last_scan or start)))
        hi = now
        # 신호는 관측 즉시 기록한다(라벨은 60분 뒤 settle). 지연(staleness)은 그대로 남긴다.
        hi_sig = now
        if hi_sig <= lo_ts:
            details.append(dict(prod_id=pid, added=0, why="no_new_window", lo=lo_ts, hi=hi_sig))
            continue
        day_used = dict(c.execute(
            "select budget_day, count(*) from prod_signals where prod_id=? and status='signal' group by 1",
            (pid,)).fetchall())
        last_sym = {r[0]: int(r[1]) for r in c.execute(
            "select symbol, max(bar_ts) from prod_signals where prod_id=? group by symbol", (pid,))}
        begin = int(cursor or 0) % len(syms)
        order = syms[begin:] + syms[:begin]
        done_syms = 0
        hit_rows = []
        for sm in order:
            if time.monotonic() > deadline:
                break
            done_syms += 1
            A = _feat(c, market, sm, lo_ts - 7200, hi + 7200, conn)
            if A is None or len(A["ts"]) < 130:
                continue
            ts = A["ts"]
            i0 = int(np.searchsorted(ts, lo_ts, side="left"))
            i1 = int(np.searchsorted(ts, hi_sig, side="right"))
            idx = np.arange(max(60, i0), min(i1, len(ts)))
            if len(idx) == 0:
                continue
            sess = SE._sessions(market, ts[idx])
            idx = idx[sess == ("24h" if market == "UP" else "reg")]
            if len(idx) == 0:
                continue
            F = SE._feat_at(A, idx, market)
            feat_ready = int(now + (time.monotonic() - t_scan0))   # 특징 계산 완료(측정된 경과)
            hit = idx[SE._mask_from_params(F, params)]
            for i in hit:
                ent = float(A["c"][i + 1]) if int(i) + 1 < len(A["c"]) else None
                hit_rows.append((int(ts[i]), sm, float(A["c"][i]), int(i), ent))
        hit_rows.sort()
        ent_map = {(sm_, bt_): ent_ for (bt_, sm_, _px, _i, ent_) in hit_rows}
        by_sym = {}
        for row in hit_rows:
            by_sym.setdefault(row[1], []).append(row[0])
        receipts = {sm_: _receipts(conn, market, sm_, by_sym.get(sm_) or []) for sm_ in by_sym}
        for (bt, sm, px, i, _ent) in hit_rows:
            day = _dt.datetime.fromtimestamp(bt, KST).strftime("%Y-%m-%d")
            if int(day_used.get(day, 0)) >= BUDGET_PER_DAY:
                continue
            if bt - int(last_sym.get(sm, -10 ** 12)) < COOLDOWN_SEC:
                continue
            bar_close = bt + 60
            stale = int(now - bar_close)
            status = "signal"
            cls, why = classify_signal(market, bt, bar_close, now, stale_max, reg_ts, gate, status)
            # US 등 stale 게이트가 있는 시장: 늦은 관측은 `expired`(신호 아님)로 남긴다(기존 규칙 유지).
            if stale_max is not None and stale > int(stale_max) and cls != "blocked_by_cutoff_gate":
                status = "expired"
            ent = ent_map.get((sm, bt))
            decision_ts = max(int(feat_ready), int(now + (time.monotonic() - t_scan0)))
            entry_avail = (bt + 120) if ent is not None else None
            cr = receipts.get(sm, {}).get(int(bt))
            latency_src = dict(
                bar_close_at="derived(bar_ts+60s) — 봉 마감은 정의상 정확",
                collector_received_at=("measured:bar_receipts" if cr is not None
                                       else "unmeasured:collector_did_not_record_receipt"),
                feature_ready_at="measured:scan_feature_compute_end",
                decision_at="measured:scan_wall_clock",
                entry_available_at=("derived:next_bar_close(bar_ts+120s)" if entry_avail else "unavailable:no_next_bar"),
                event_at="measured:settle_from_bars(+5% first touch)",
            )
            c.execute("""insert or ignore into prod_signals
              (prod_id,market,symbol,bar_ts,bar_close_ts,first_received_ts,analysis_available_ts,
               entry_available_ts,decision_at,staleness_sec,status,ref_price,entry_price,tp_price,
               feats_json,budget_day,source,recorded_at,bar_close_at,collector_received_at,
               feature_ready_at,scan_at,capture_class,late_reason,latency_source_json,gate_state)
              values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'live',?,?,?,?,?,?,?,?,?)""",
                      (pid, market, sm, bt, bar_close, cr, decision_ts, entry_avail, decision_ts, stale, status,
                       px, ent, px * (1 + TP),
                       json.dumps({"note": "가설 조건 통과 시점의 트레일링 특징(미래값 없음)"}), day,
                       now_iso(), bar_close, cr, feat_ready, now, cls, why,
                       json.dumps(latency_src, ensure_ascii=False), gate.get("state")))
            if cls == "blocked_by_cutoff_gate":
                blocked += 1
            elif status == "signal":
                added += 1
                day_used[day] = int(day_used.get(day, 0)) + 1
                last_sym[sm] = bt
            else:
                expired += 1
        c.execute("update prod_shadow set last_scanned_ts=?, symbol_cursor=?, updated_at=? where prod_id=?",
                  (hi_sig, (begin + done_syms) % len(syms), now_iso(), pid))
        scanned_syms += done_syms
        details.append(dict(prod_id=pid, added=len(hit_rows), scanned=done_syms,
                            cursor=(begin + done_syms) % len(syms)))
        c.commit()
    finally:
        conn.close()
    set_state(c, market, last_scan_at=now_iso(), last_scan_added=added,
              last_scan_expired=expired, last_scan_blocked=blocked, cutoff_gate=gate)
    return dict(status="ok", signals_added=added, expired=expired, blocked=blocked,
                cutoff_gate=gate, shadows=len(rows), symbols=len(syms),
                scanned_symbols=scanned_syms, details=details)


# ───────────────────────────────────────────── 단계 4: 라벨 확정
def stage_shadow_settle(c, market, budget, deadline, log, now_ts=None):
    now = int(now_ts or now_s())
    rows = c.execute("select prod_id,symbol,bar_ts,ref_price,entry_price,decision_at,status "
                     "from prod_signals where market=? and lab is null and censored=0 "
                     "and bar_ts + ? <= ?", (market, (HOLD_MIN + 2) * 60, now)).fetchall()
    settled = censored = 0
    conn = _market_conn(market)
    try:
      for (pid, sm, bt, ref, entry, dec, status) in rows:
        if time.monotonic() > deadline:
            break
        A = _feat(c, market, sm, int(bt), int(bt) + (HOLD_MIN + 10) * 60, conn)
        if A is None:
            continue
        ts = A["ts"]
        k = int(np.searchsorted(ts, int(bt)))
        if k >= len(ts):
            continue
        # 세션 경계: 60분 창이 같은 세션 안에서 끝나야 라벨이 유효하다.
        sess = SE._sessions(market, ts[k:k + HOLD_MIN + 1])
        if market != "UP" and (len(ts) < k + HOLD_MIN + 1 or len(set(sess)) != 1):
            c.execute("update prod_signals set censored=1, code='session_boundary', settled_at=? "
                      "where prod_id=? and market=? and symbol=? and bar_ts=?",
                      (now_iso(), pid, market, sm, int(bt)))
            censored += 1
            continue
        if len(ts) < k + HOLD_MIN + 1:
            # 데이터가 60분치 없이 끊긴 경우(수집 공백) — 영원히 pending 으로 두지 않고 censored 로 남긴다.
            if int(bt) + (HOLD_MIN + 20) * 60 <= now:
                c.execute("update prod_signals set censored=1, code='data_missing', settled_at=? "
                          "where prod_id=? and market=? and symbol=? and bar_ts=?",
                          (now_iso(), pid, market, sm, int(bt)))
                censored += 1
            continue
        base = float(ref or A["c"][k])
        hi = A["h"][k + 1:k + HOLD_MIN + 1]
        lo = A["l"][k + 1:k + HOLD_MIN + 1]
        fmax = float(hi.max()) / base - 1.0
        lab = 1 if fmax >= TP else 0
        ev_off = int(np.argmax(hi >= base * (1 + TP))) + 1 if lab else None
        ev_ts = int(ts[k + ev_off]) if ev_off else None
        # 진입가: 신호봉 다음 봉 종가(그 봉이 없으면 라벨 확정 시점의 다음 봉)
        ent = float(entry) if entry else float(A["c"][k + 1]) if len(ts) > k + 1 else None
        feep = float((SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["fee"] * 100)
        code, net = "time", None
        if ent and ent > 0:
            hit_tp = hi >= ent * (1 + TP)
            hit_sl = lo <= ent * (1 - SL)
            it = int(np.argmax(hit_tp)) if hit_tp.any() else 10 ** 6
            isl = int(np.argmax(hit_sl)) if hit_sl.any() else 10 ** 6
            if it < isl:
                code, net = "tp", TP * 100 - feep
            elif isl < it or (hit_tp.any() and hit_sl.any()):
                code, net = "sl", -SL * 100 - feep
            else:
                net = (float(A["c"][k + HOLD_MIN]) / ent - 1.0) * 100 - feep
        ev_vs_dec = int(ev_ts - int(dec)) if ev_ts and dec else None
        ev_vs_ent = int(ev_ts - (int(ts[k + 1]))) if ev_ts and len(ts) > k + 1 else None
        err = round(abs(fmax * 100 - TP * 100), 4)          # 예상 +5% vs 실제 최대 상승폭
        c.execute("""update prod_signals set lab=?, code=?, net_pct=?, fwd_max_pct=?, event_ts=?, event_at=?,
                     event_offset_sec=?, event_vs_decision_sec=?, event_vs_entry_sec=?,
                     price_gain_err_pct=?, entry_price=coalesce(entry_price,?), settled_at=?
                     where prod_id=? and market=? and symbol=? and bar_ts=?""",
                  (lab, code, net, round(fmax * 100, 4), ev_ts, ev_ts, ev_off, ev_vs_dec, ev_vs_ent, err,
                   ent, now_iso(), pid, market, sm, int(bt)))
        settled += 1
        if settled % 20 == 0:
            c.commit()
    finally:
        conn.close()
    c.commit()
    return dict(status="ok", settled=settled, censored=censored, pending=len(rows) - settled - censored)


# ───────────────────────────────────── 기존 신호 재분류(31차 P0-3 / 32차 P0-1·2)
def classify_saved(db, market=None) -> dict:
    """이미 기록된 신호를 6시각·capture_class 로 정리한다(삭제 없음, 값 보존).

    · `first_received_ts` 는 지금까지 **30분 연구 스캔 시각**이 들어 있었다(수집기 최초 수신이 아님).
      → scan_at 으로 옮기고 first_received_ts 는 NULL(미측정)로 비운다. latency_source_json 에 사유를 남긴다.
    · bar_receipts 가 있는 봉만 collector_received_at 을 채운다(없으면 null).
    """
    c = connect(db)
    out = dict(markets={})
    try:
        mkts = [market] if market else [r[0] for r in c.execute("select distinct market from prod_signals")]
        for mk in mkts:
            gate = gate_state(mk)
            regs = {r[0]: r[1] for r in c.execute(
                "select prod_id, registered_at from prod_shadow where market=?", (mk,))}
            rows = c.execute("select prod_id,symbol,bar_ts,bar_close_ts,first_received_ts,decision_at,"
                             "staleness_sec,status,event_ts,lab,net_pct,capture_class "
                             "from prod_signals where market=?", (mk,)).fetchall()
            smax = {r[0]: r[1] for r in c.execute(
                "select prod_id, stale_max_sec from prod_shadow where market=?", (mk,))}
            conn = _market_conn(mk)
            cnt = {}
            try:
                for (pid, sm, bt, bc, fr, dec, stale, status, ev, lab, net, cls_old) in rows:
                    reg = regs.get(pid)
                    try:
                        reg_ts = int(_dt.datetime.strptime(str(reg)[:19], "%Y-%m-%dT%H:%M:%S")
                                     .replace(tzinfo=KST).timestamp()) if reg else None
                    except Exception:
                        reg_ts = None
                    bar_close = int(bc or (int(bt) + 60))
                    cr = _receipts(conn, mk, sm, [int(bt)]).get(int(bt))
                    cls, why = classify_signal(mk, int(bt), bar_close, int(dec or bar_close),
                                               smax.get(pid), reg_ts, gate, status)
                    if cr is not None and cls == "late_observation":
                        why = (why or "") + ";collector_receipt_known"
                    latency_src = dict(
                        bar_close_at="derived(bar_ts+60s)",
                        collector_received_at=("measured:bar_receipts" if cr is not None
                                               else "unmeasured:collector_did_not_record_receipt"),
                        feature_ready_at="measured:scan_feature_compute_end(=decision_at for legacy rows)",
                        decision_at="measured:scan_wall_clock",
                        entry_available_at="derived:next_bar_close(bar_ts+120s)",
                        event_at="measured:settle_from_bars(+5% first touch)",
                        legacy_first_received_ts="deprecated:held_the_30min_scan_time,not_collector_receipt",
                    )
                    c.execute("""update prod_signals set scan_at=coalesce(scan_at,?), first_received_ts=?,
                                   bar_close_at=?, collector_received_at=?, feature_ready_at=coalesce(feature_ready_at,?),
                                   event_at=coalesce(event_at,?), capture_class=?, late_reason=?,
                                   latency_source_json=?, gate_state=coalesce(gate_state,?)
                                 where prod_id=? and market=? and symbol=? and bar_ts=?""",
                              (int(dec or 0) or None, cr, bar_close, cr, int(dec or 0) or None, ev,
                               cls, why, json.dumps(latency_src, ensure_ascii=False), gate.get("state"),
                               pid, mk, sm, int(bt)))
                    cnt[cls] = cnt.get(cls, 0) + 1
                    if cls != "prospective_early_capture":
                        c.execute("""insert or replace into prod_late_observations
                          (prod_id,market,symbol,bar_ts,capture_class,late_reason,bar_close_at,
                           collector_received_at,decision_at,staleness_sec,event_at,lab,net_pct,moved_at)
                          values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                                  (pid, mk, sm, int(bt), cls, why, bar_close, cr, dec, stale, ev,
                                   lab, net, now_iso()))
                    else:
                        c.execute("delete from prod_late_observations where prod_id=? and market=? "
                                  "and symbol=? and bar_ts=?", (pid, mk, sm, int(bt)))
            finally:
                conn.close()
            c.commit()
            out["markets"][mk] = dict(capture_classes=cnt, gate=gate, rows=len(rows))
    finally:
        c.close()
    return out


# ───────────────────────────────────────────── 단계 5: 유지/기각
def stage_shadow_evaluate(c, market, budget, log):
    rows = c.execute("select prod_id,verify_plan_json from prod_shadow where market=? "
                     "and status in ('shadow','watching')", (market,)).fetchall()
    judged = []
    for (pid, plan_json) in rows:
        plan = json.loads(plan_json or "{}")
        agg = c.execute("""select count(*), sum(lab=1), sum(lab=0), avg(net_pct), avg(price_gain_err_pct),
                                  avg(event_vs_decision_sec), avg(event_vs_entry_sec),
                                  count(distinct budget_day)
                           from prod_signals where prod_id=? and lab is not null""", (pid,)).fetchone()
        n, tp, fp, net, mae, d2e, e2e, days = agg
        n = int(n or 0)
        prec = (tp / n) if n else None
        verdict, reason = "keep", "관측 계속(표본 부족 또는 기각 기준 미달 아님)"
        if n >= int(plan.get("min_labelled", 20)) and int(days or 0) >= int(plan.get("min_days", 2)):
            if prec is not None and prec < float(plan.get("reject_precision_below", 0.15)):
                verdict, reason = "reject", f"정밀도 {prec:.3f} < {plan.get('reject_precision_below')}"
            elif net is not None and net < float(plan.get("reject_mean_net_below", -0.5)):
                verdict, reason = "reject", f"평균 순손익 {net:.2f}% < {plan.get('reject_mean_net_below')}%"
        st = "rejected" if verdict == "reject" else ("watching" if n else "shadow")
        c.execute("update prod_shadow set status=?, updated_at=? where prod_id=?", (st, now_iso(), pid))
        judged.append(dict(prod_id=pid, status=st, n_labelled=n, tp=int(tp or 0), precision=prec,
                           net_mean=round(net, 4) if net is not None else None,
                           price_gain_mae=round(mae, 4) if mae is not None else None,
                           decision_to_event_sec=round(d2e, 1) if d2e is not None else None,
                           entry_to_event_sec=round(e2e, 1) if e2e is not None else None,
                           days=int(days or 0), reason=reason))
    c.commit()
    return dict(status="ok", judged=len(judged), results=judged)


# ───────────────────────────────── 사전 등록 Shadow(동결 후보가 없을 때의 정직한 경로)
PREREG_BASELINE = dict(
    rule_id="PREREG_BASE_ZVOL25",
    name="기준선 ZVOL2.5 (기존 기준선의 Shadow 참조)",
    # z_vol >= 2.5 & ret5 >= 1%
    conditions=[dict(col=8, op=">=", thr=2.5), dict(col=0, op=">=", thr=0.01)],
    source="prereg:baseline_reference",
    note=("동결 후보가 아닌 **기준선 참조**. 운영 연결 Shadow 경로가 실제로 신호·라벨을 만드는지 확인하는 "
          "참조선이며, 어떤 승격·알림에도 쓰지 않는다."),
)

PREREG_DEFAULT = dict(
    rule_id="PREREG_H60_MOMVOL",
    name="H=60 선행 가설(horizon_lab 30차 P1-F, UP DEV→VAL→HOLD 통과)",
    # ret60 >= +1.714% & vcontract >= 1.278 (특징 열 인덱스: FEATURE_NAMES 순서)
    conditions=[dict(col=3, op=">=", thr=0.017114), dict(col=9, op=">=", thr=1.27803)],
    source="prereg:horizon_lab_20261120",
    note=("동결 후보(candidate)가 0건인 시장에서도 '진짜 미래 Shadow' 경로를 실제로 돌리기 위해, "
          "30차 P1-F 연구에서 DEV·VAL·HOLD를 통과한 가설을 **승격 없이** 관측 전용으로 등록한다. "
          "시장별 동일 규칙(교차시장 재현 검증)이며 결과는 어디에도 승격되지 않는다."),
)


def register_prereg(db, market, spec=None, quiet=False, start_back_sec=0, tag="PREREG"):
    spec = dict(PREREG_DEFAULT, **(spec or {}))
    c = connect(db)
    try:
        pid = "P_" + tag + "_" + market
        now = now_iso()
        start = now_s() - int(start_back_sec or 0)
        plan = dict(min_labelled=20, min_days=2, reject_precision_below=0.15,
                    reject_mean_net_below=-0.50, horizon_bars=HOLD_MIN,
                    fee_pct=round((SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["fee"] * 100, 3),
                    note="사전 등록(사후 변경 금지).")
        fee = round((SE.MARKET_CFG.get(market) or SE.MARKET_CFG["UP"])["fee"] * 100, 3)
        c.execute("""insert or replace into prod_shadow
          (prod_id,market,shadow_id,rule_id,params_json,conditions_json,registered_at,shadow_start_ts,
           data_cutoff_ts,status,last_scanned_ts,symbol_cursor,fee_pct,stale_max_sec,verify_plan_json,updated_at)
          values(?,?,NULL,?,?,?,?,?,NULL,'shadow',?,0,?,?,?,?)""",
                  (pid, market, spec["rule_id"], json.dumps(spec["conditions"], ensure_ascii=False),
                   json.dumps(dict(name=spec["name"], source=spec["source"], note=spec["note"]),
                              ensure_ascii=False),
                   now, start, start, fee, STALE_MAX_SEC.get(market), json.dumps(plan), now))
        c.commit()
        out = dict(prod_id=pid, market=market, registered_at=now, shadow_start_ts=start,
                   rule_id=spec["rule_id"], stale_max_sec=STALE_MAX_SEC.get(market))
    finally:
        c.close()
    if not quiet:
        print(json.dumps(out, ensure_ascii=False))
    return out


# ───────────────────────────────────────────────── 실행
def run(db, stage="next", market=None, budget=12.0, quiet=False, now_ts=None):
    t0 = time.monotonic()
    deadline = t0 + max(2.0, float(budget))
    c = connect(db)
    try:
        st = get_state(c, "GLOBAL")
        # stage=next 의 순환은 KR·US 만 돈다 — UP 은 기존 UP 세대교체 회차가 이미 매 30분 돈다(중복 금지).
        prod_markets = tuple(m for m in (st.get("prod_markets") or ["KR", "US"]) if m in MARKETS)
        if market is None:
            order = st.get("market_cursor") or prod_markets[0]
            market = order if order in prod_markets else prod_markets[0]
        if stage == "next":
            stage = next_stage(c, market)
        log = (lambda *a: None) if quiet else (lambda m: print(m, flush=True))
        run_id = ("R_" + _dt.datetime.now().strftime("%Y%m%d%H%M%S%f") + "_" + market + "_"
                  + stage[:6] + "_" + str(int(time.time() * 1000) % 1000))
        detail = {}
        try:
            if stage == "rotate":
                detail = stage_rotate(c, market, min(30.0, budget), log, db_path=str(db))
            elif stage == "shadow_sync":
                detail = stage_shadow_sync(c, market, budget, log)
            elif stage == "shadow_scan":
                detail = stage_shadow_scan(c, market, budget, deadline, log, now_ts=now_ts,
                                           db_path=str(db))
            elif stage == "shadow_settle":
                detail = stage_shadow_settle(c, market, budget, deadline, log, now_ts=now_ts)
            elif stage == "shadow_evaluate":
                detail = stage_shadow_evaluate(c, market, budget, log)
            status = "ok" if detail.get("status") not in ("error",) else "error"
        except Exception as exc:
            status = "error"
            detail = dict(status="error", error=f"{type(exc).__name__}: {str(exc)[:300]}")
        sec = round(time.monotonic() - t0, 2)
        c.execute("insert into prod_runs(run_id,market,stage,status,detail_json,sec,at) values(?,?,?,?,?,?,?)",
                  (run_id, market, stage, status, json.dumps(detail, ensure_ascii=False, default=str),
                   sec, now_iso()))
        if status == "ok":
            # 적재가 끝나지 않은 rotate 는 다음 회차도 rotate 를 이어간다(단계 순환으로 밀려
            # 백필이 몇 시간씩 늘어지는 것을 막는다). 그 밖의 단계는 정상 순환한다.
            if stage == "rotate" and str(detail.get("status")) in ("ingest_partial", "budget_stop", "partial"):
                set_state(c, market, next_stage="rotate")
            else:
                advance(c, market, stage)
        # 다음 회차는 다음 시장으로 (한 회차 = 한 시장 한 단계)
        pm = tuple(m for m in (get_state(c, "GLOBAL").get("prod_markets") or ["KR", "US"]) if m in MARKETS)
        nxt = pm[(pm.index(market) + 1) % len(pm)] if market in pm else pm[0]
        set_state(c, "GLOBAL", market_cursor=nxt)
        c.commit()
        return dict(version=VERSION, run_id=run_id, market=market, stage=stage, status=status,
                    sec=sec, detail=detail, stale_gate=dict(values=STALE_MAX_SEC, hash=STALE_HASH))
    finally:
        c.close()


def _tables(c) -> set:
    return {r[0] for r in c.execute("select name from sqlite_master where type='table'")}


def status(db) -> dict:
    c = _ro(db)
    tabs = _tables(c)
    out = dict(version=VERSION, stale_gate=dict(values=STALE_MAX_SEC, hash=STALE_HASH,
                                               source=STALE_FROZEN.get("source")), markets={})
    try:
        for m in MARKETS:
            row = c.execute("select rotation_id,status,started_at,finished_at,new_gen,tested,passed,sec "
                            "from rotation_runs where market=? order by started_at desc limit 1",
                            (m,)).fetchone() if "rotation_runs" in tabs else None
            err = c.execute("select exc_type,failed_at from rotation_errors where market=? "
                            "order by id desc limit 1", (m,)).fetchone() \
                if "rotation_errors" in tabs else None
            gen = c.execute("select generation_id,dev_start,dev_end,hold_start,hold_end,n_dev_rows "
                            "from research_generations where market=? order by gen desc limit 1",
                            (m,)).fetchone() if "research_generations" in tabs else None
            cand = c.execute("select count(*) from strategy_registry where market=? and status='candidate'",
                             (m,)).fetchone()[0] if "strategy_registry" in tabs else 0
            frozen = c.execute("select count(*) from strategy_registry where market=? and status in "
                               "('candidate','shadow')", (m,)).fetchone()[0] \
                if "strategy_registry" in tabs else 0
            shadows = c.execute("select count(*) from prod_shadow where market=?", (m,)).fetchone()
            sh = (shadows[0] if shadows else 0)
            sig = c.execute("select count(*), sum(status='expired'), sum(lab=1), sum(lab=0), "
                            "avg(price_gain_err_pct), avg(event_vs_decision_sec), "
                            "avg(event_vs_entry_sec), avg(net_pct), sum(censored=1), "
                            "sum(status='signal') from prod_signals where market=?", (m,)).fetchone()
            last = c.execute("select stage,status,at,sec from prod_runs where market=? order by at desc limit 1",
                             (m,)).fetchone()
            n_stage = c.execute("select count(*) from prod_runs where market=?", (m,)).fetchone()[0] \
                if "prod_runs" in tabs else 0
            out["markets"][m] = dict(
                production_connected=bool(row is not None and int(n_stage or 0) > 0),
                prod_stages=int(n_stage or 0),
                e2e_connected=True,
                rotation=dict(run=row[0], status=row[1], started_at=row[2], finished_at=row[3],
                              generation=row[4], tested=row[5], passed=row[6], sec=row[7]) if row else None,
                last_error=(dict(type=err[0], at=err[1]) if err else None),
                generation=dict(id=gen[0], dev=gen[1], dev_end=gen[2], hold=gen[3], hold_end=gen[4],
                                dev_rows=gen[5]) if gen else None,
                candidate_count=cand, frozen_count=frozen, shadow_registered=sh,
                signals_measured=int(sig[9] or 0) if sig else 0,
                rows_total=int(sig[0] or 0) if sig else 0,
                expired_stale=int(sig[1] or 0) if sig else 0,
                tp=int(sig[2] or 0) if sig else 0, fp=int(sig[3] or 0) if sig else 0,
                price_gain_mae=round(sig[4], 3) if sig and sig[4] is not None else None,
                decision_to_event_sec=round(sig[5], 1) if sig and sig[5] is not None else None,
                entry_to_event_sec=round(sig[6], 1) if sig and sig[6] is not None else None,
                execution_net=round(sig[7], 4) if sig and sig[7] is not None else None,
                censored=int(sig[8] or 0) if sig else 0,
                last_stage=dict(stage=last[0], status=last[1], at=last[2], sec=last[3]) if last else None,
                capture_classes=dict(c.execute(
                    "select capture_class, count(*) from prod_signals where market=? group by 1", (m,)).fetchall()),
                late_observations=int(c.execute(
                    "select count(*) from prod_late_observations where market=?", (m,)).fetchone()[0])
                if "prod_late_observations" in tabs else None,
                cutoff_gate=gate_state(m),
                measured_at=now_iso(),
            )
    finally:
        c.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="운영 연결 자기발전(세대교체 + 진짜 미래 Shadow)")
    ap.add_argument("--db", required=True)
    ap.add_argument("--stage", default="next",
                    choices=list(STAGES) + ["next", "status", "register_prereg", "classify"])
    ap.add_argument("--market", default=None, choices=list(MARKETS) + [None])
    ap.add_argument("--budget", type=float, default=12.0)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--spec", default=None, help="prereg 스펙(JSON). baseline 이면 기준선 ZVOL")
    ap.add_argument("--start-back", type=int, default=0, help="[첫 관측 전용] 시작을 몇 초 과거로 둘지")
    ap.add_argument("--tag", default="PREREG")
    a = ap.parse_args(argv)
    if a.stage == "status":
        print(json.dumps(status(a.db), ensure_ascii=False, indent=1))
        return 0
    if a.stage == "classify":
        print(json.dumps(classify_saved(a.db, a.market), ensure_ascii=False, indent=1))
        return 0
    if a.stage == "register_prereg":
        spec = None
        if a.spec == "baseline":
            spec = PREREG_BASELINE
        elif a.spec:
            spec = json.loads(a.spec)
        register_prereg(a.db, a.market or "UP", spec=spec, quiet=a.quiet,
                        start_back_sec=a.start_back, tag=a.tag)
        return 0
    out = run(a.db, stage=a.stage, market=a.market, budget=a.budget, quiet=a.quiet)
    print(json.dumps(out, ensure_ascii=False, default=str))
    return 0 if out["status"] == "ok" else 2


if __name__ == "__main__":
    sys.exit(main())
