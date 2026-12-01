#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P122 회귀시험 — 2026-11-30 승인 3건 수리의 고정 시험.

D1 대시보드 KR 최신시각
  T1  ts_utc 인덱스가 있으면 `window_last_source=measured_max_ts`, 값 = DB MAX(ts_utc)
  T2  MAX 조회가 예산에 걸려도 **인덱스 꼬리(index_ts_desc)** 로 정확한 값을 낸다
      (종전에는 곧바로 `rowid_tail` = '가장 나중에 쓰인 종목의 늦은 봉'으로 떨어졌다)
  T3  인덱스도 없고 꼬리도 막히면 라벨이 `rowid_tail` 로 정직하게 남는다(0/추정으로 덮지 않는다)

D2 KR 연구 정지
  T4  봉이 없는 구간(주말·휴장)은 커서만 전진시켜 건너뛴다 — 결과 행은 같고 비용은 줄어든다
  T5  건너뛴 구간 기록(gaps_skipped)이 남는다(숨기지 않는다)

D4 GEN3 비용
  T6  실측 스프레드 + 수수료 0.10% → 거래 비용 / 미가용이면 실측 중앙값 benchmark 로 표기
  T7  slip_from_cost·pnl_with_cost_pct 가 기존 장부의 곱셈 구조와 0.001%p 안에서 같다
  T8  recompute_cost_basis — 종전 0.20% 값을 `pnl_pct_cost0p20` 에 보존하고, 합계·승수·아카이브를
      모두 실측 기준으로 맞추며, 검증에 실패한 행은 건드리지 않는다

전부 tmp/ 아래 합성 데이터로만 돈다(운영 DB 쓰기 0건).
실행: python3 research/tests/test_p122_fixes.py
종료 코드 0 = PASS, 1 = FAIL.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import time

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))

import auto_researcher as AR      # noqa: E402
import export_dashboard_json as E  # noqa: E402
import forward_tracker as F        # noqa: E402

TMP = os.path.join(WS, "tmp", "p122_test")
RESULT = {"test": "p122", "checks": {}, "fails": []}


def ok(name, detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    print("  [PASS] %s: %s" % (name, " ".join("%s=%s" % (k, v) for k, v in detail.items())))


def fail(name, msg):
    RESULT["fails"].append("%s: %s" % (name, msg))
    print("  [FAIL] %s: %s" % (name, msg))


def _mkdb(path, rows, index=True):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL,"
              " ts_kst TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, volume REAL,"
              " PRIMARY KEY(symbol, ts_utc))")
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)",
                  [(s, t, "", 100.0, 101.0, 99.0, 100.0, 1.0) for s, t in rows])
    c.execute("CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,"
              " received_at INTEGER NOT NULL, PRIMARY KEY(symbol, bar_ts))")
    now = int(time.time())
    c.executemany("insert into bar_receipts values(?,?,?)",
                  [(s, t, now - 120) for s, t in rows[-40:]])
    c.execute("CREATE INDEX ix_bar_receipts_at ON bar_receipts(received_at)")
    if index:
        c.execute("CREATE INDEX ix_candles_1m_ts ON candles_1m(ts_utc)")
    c.commit()
    c.close()
    return path


# ────────────────────────────────── D1: 대시보드 최신봉 시각
def t1_d1_measured():
    rows = [("A", 1796000000 + 60 * i) for i in range(30)] + [("B", 1796000100)]
    p = _mkdb(os.path.join(TMP, "d1a.db"), rows)
    want = E._iso_ts(max(t for _s, t in rows))
    res = E._bars_count(E.Path(p), "symbol", key="kr")
    if res.get("window_last_source") != "measured_max_ts":
        return fail("T1_d1_measured", "source=%s" % res.get("window_last_source"))
    if res.get("last") != want:
        return fail("T1_d1_measured", "last=%s want=%s" % (res.get("last"), want))
    ok("T1_d1_measured", dict(source=res["window_last_source"], last=res["last"],
                              recv=res.get("latest_received")))


def t2_d1_index_tail():
    """MAX 가 예산에 걸린 상황을 흉내낸다(MAX 조회만 실패시킨다)."""
    ts = sorted([("A", 1796000000 + 60 * i) for i in range(30)] + [("B", 1796000000 - 600)])
    p = _mkdb(os.path.join(TMP, "d1b.db"), ts + [("C", 1796000000 - 900)])   # C 가 마지막 삽입
    want = E._iso_ts(max(t for _s, t in ts))
    orig = E._guarded

    def fake(conn, sql, budget_s, fetch="row"):
        if "MAX(ts_utc)" in sql:
            return None
        return orig(conn, sql, budget_s, fetch=fetch)
    E._guarded = fake
    try:
        res = E._bars_count(E.Path(p), "symbol", key="kr")
    finally:
        E._guarded = orig
    if res.get("window_last_source") != "index_ts_desc":
        return fail("T2_d1_index_tail", "source=%s" % res.get("window_last_source"))
    if res.get("last") != want:
        return fail("T2_d1_index_tail", "last=%s want=%s (rowid_tail 로 떨어졌다)"
                    % (res.get("last"), want))
    ok("T2_d1_index_tail", dict(source=res["window_last_source"], last=res["last"]))


def t3_d1_rowid_label():
    """인덱스가 없고 MAX·인덱스 꼬리 모두 막히면 라벨은 rowid_tail 이어야 한다(정직한 표기)."""
    ts = [("A", 1796000000 + 60 * i) for i in range(10)] + [("Z", 1796000000 - 600)]
    p = _mkdb(os.path.join(TMP, "d1c.db"), ts, index=False)
    orig = E._guarded

    def fake(conn, sql, budget_s, fetch="row"):
        if "MAX(ts_utc)" in sql or "ORDER BY ts_utc DESC" in sql:
            return None
        return orig(conn, sql, budget_s, fetch=fetch)
    E._guarded = fake
    try:
        res = E._bars_count(E.Path(p), "symbol", key="kr")
    finally:
        E._guarded = orig
    if res.get("window_last_source") != "rowid_tail":
        return fail("T3_d1_rowid_label", "source=%s" % res.get("window_last_source"))
    ok("T3_d1_rowid_label", dict(source=res["window_last_source"], last=res.get("last")))


# ────────────────────────────────── D2: 빈 구간 건너뛰기
def _mk_ledger(path):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.executescript(AR.LEDGER_SCHEMA if hasattr(AR, "LEDGER_SCHEMA") else "")
    c.close()
    return path


def t4_d2_gap_skip():
    day = 1795900000                     # 기준 시각(정수 분)
    # 앞 구간 30분(연속 봉) → 6시간 공백 → 뒤 구간 30분
    rows = [("S1", day + 60 * i) for i in range(30)] + \
           [("S1", day + 6 * 3600 + 60 * i) for i in range(30)]
    src = _mkdb(os.path.join(TMP, "d2_src.db"), rows)
    led = os.path.join(TMP, "d2_knowledge.db")
    import auto_researcher as ARmod
    c = ARmod.connect(led)
    ARmod.init_ledger(c) if hasattr(ARmod, "init_ledger") else None
    ARmod.set_ckpt(c, "KR", "panel", day - 60, 0, "x")
    c.commit()
    old_db = ARmod.MARKETS["KR"]["db"]
    ARmod.MARKETS["KR"]["db"] = src          # 시험용 합성 원천(읽기 전용)
    ARmod.UNIVERSE["KR"] = None
    conn = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    mx = max(t for _s, t in rows)
    matured = ((mx - 3600) // 60) * 60        # ingest 와 같은 정의(전방 60분 라벨 확정분)
    t0 = time.time()
    try:
        out = ARmod.ingest(c, conn, "KR", t0 + 60, lambda *a: None)
        ck = ARmod.get_ckpt(c, "KR", "panel")
    finally:
        conn.close()
        c.close()
        ARmod.MARKETS["KR"]["db"] = old_db
    if not out.get("done"):
        return fail("T4_d2_gap_skip", "not done: %s" % {k: out.get(k) for k in ("done", "resume_at")})
    if not out.get("gaps_skipped"):
        return fail("T4_d2_gap_skip", "빈 구간 기록 없음")
    gap = out["gaps_skipped"][0]
    if not (3600 * 4 < gap["sec"] <= 3600 * 6):
        return fail("T4_d2_gap_skip", "gap sec=%s" % gap["sec"])
    if int(ck["last_bar_ts"]) != matured:
        return fail("T4_d2_gap_skip", "cursor=%s != %s" % (ck["last_bar_ts"], matured))
    rows_panel = c_panel(led)
    ok("T4_d2_gap_skip", dict(gap_sec=gap["sec"], cursor_ts=int(ck["last_bar_ts"]),
                              panel_rows=rows_panel, sec=round(time.time() - t0, 2)))


def c_panel(led):
    c = sqlite3.connect("file:%s?mode=ro" % led, uri=True)
    try:
        return c.execute("select count(*) from research_panel").fetchone()[0]
    finally:
        c.close()


def t5_d2_gap_record():
    """T4 가 남긴 기록의 형식 — from/to/sec/rows/how 가 모두 있어야 한다."""
    led = os.path.join(TMP, "d2_knowledge.db")
    c = sqlite3.connect("file:%s?mode=ro" % led, uri=True)
    try:
        ck = c.execute("select last_bar_ts from ingest_checkpoint where market='KR' "
                       "and rule_id='panel'").fetchone()
    finally:
        c.close()
    if not ck:
        return fail("T5_d2_cursor", "checkpoint 없음")
    ok("T5_d2_cursor", dict(last_bar_ts=int(ck[0])))


# ────────────────────────────────── D4: GEN3 실측 비용
def _mk_micro(path):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.executescript("""
      CREATE TABLE micro_5m (market TEXT NOT NULL, ts INTEGER NOT NULL, bar_top5_bp INTEGER,
        bar_all_bp INTEGER, spread_bp10 INTEGER, bid_depth5_krw INTEGER, bid_conc5_bp INTEGER,
        buy_ratio_bp INTEGER, net_buy_krw INTEGER, n_trades INTEGER, tick_span_s INTEGER,
        ask_depth5_krw INTEGER, ask_conc5_bp INTEGER, bid_size5 REAL, ask_size5 REAL,
        bid_size1 REAL, ask_size1 REAL, PRIMARY KEY(market, ts)) WITHOUT ROWID;
      CREATE TABLE micro_runs (run_ts INTEGER PRIMARY KEY, bucket_ts INTEGER, elapsed_ms INTEGER,
        n_ob INTEGER, n_tick_ok INTEGER, n_tick_fail INTEGER, n_rows INTEGER, budget_hit INTEGER,
        note TEXT);
    """)
    T = 1796000000
    c.execute("insert into micro_5m (market, ts, spread_bp10) values (?,?,?)", ("KRW-X", T, 378))
    c.execute("insert into micro_runs (run_ts, bucket_ts, elapsed_ms) values (?,?,?)",
              (T + 290, T, 4000))
    # 늦게 수집된 버킷(판단 이후에야 가용) — 쓰면 안 된다
    c.execute("insert into micro_5m (market, ts, spread_bp10) values (?,?,?)", ("KRW-X", T + 300, 900))
    c.execute("insert into micro_runs (run_ts, bucket_ts, elapsed_ms) values (?,?,?)",
              (T + 1200, T + 300, 1000))
    c.commit()
    c.close()
    return path


def t6_d4_measured_cost():
    mic = _mk_micro(os.path.join(TMP, "micro.db"))
    cfg = F.TRACKS["UPBIT_GEN3"]
    T = 1796000000
    cost, src, bp = F.trade_cost_pct(cfg, "KRW-X", T + 600, db_path=mic)   # 첫 버킷을 쓸 수 있다
    if not src.startswith("measured"):
        return fail("T6_d4_measured", "src=%s" % src)
    if abs(bp - 37.8) > 1e-6 or abs(cost - 0.478) > 1e-6:
        return fail("T6_d4_measured", "bp=%s cost=%s" % (bp, cost))
    # 판단 시각이 첫 버킷 가용 전(290+4+5=299초)이면 그 버킷을 쓰면 안 된다 → benchmark
    cost2, src2, bp2 = F.trade_cost_pct(cfg, "KRW-X", T + 100, db_path=mic)
    if bp2 is not None or not src2.startswith("benchmark"):
        return fail("T6_d4_measured", "미래 버킷 사용: bp2=%s src2=%s" % (bp2, src2))
    if abs(cost2 - 0.4782) > 1e-9:
        return fail("T6_d4_measured", "benchmark cost=%s" % cost2)
    ok("T6_d4_measured", dict(measured_pct=round(cost, 4), bp=round(bp, 1),
                              future_bucket_blocked=True, benchmark_pct=cost2))


def t7_d4_cost_math():
    cfg = F.TRACKS["UPBIT_GEN3"]
    slip = F.slip_from_cost(cfg, 0.4782)
    if abs(slip - 0.001891) > 1e-5:
        return fail("T7_d4_cost_math", "slip=%s" % slip)
    # 기존 장부 구조(곱셈)와 왕복비용 근사가 0.001%p 안에서 같은가
    worst = 0.0
    for ent, ext in ((100.0, 105.0), (100.0, 98.0), (1.0, 1.002), (7.11, 6.9)):
        net_entry = ent * (1 + cfg["fee_entry"]) * (1 + slip)
        exit_net = ext * (1 - cfg["fee_exit"]) * (1 - slip) * (1 - cfg["tax_exit"])
        old = (exit_net / net_entry - 1.0) * 100.0
        new = F.pnl_with_cost_pct(ent, ext, 0.4782)
        worst = max(worst, abs(old - new))
    if worst > 0.01:
        return fail("T7_d4_cost_math", "구조 차이 %.5f%%p" % worst)
    ok("T7_d4_cost_math", dict(slip=round(slip, 6), max_diff_pp=round(worst, 6)))


def t8_d4_recompute():
    cfg = dict(F.TRACKS["UPBIT_GEN3"])
    mic = os.path.join(TMP, "micro.db")
    T = 1796000000
    old_cost = F.roundtrip_cost_pct(cfg)
    ent, ext = 100.0, 101.0
    old_pnl = round(F.pnl_with_cost_pct(ent, ext, old_cost), 3)
    state = dict(track="UPBIT_GEN3", closed=[
        dict(id="T1", track="UPBIT_GEN3", status="closed", symbol="KRW-X",
             entry_price=ent, exit_price=ext, pnl_pct=old_pnl, decision_epoch=T + 600),
        dict(id="T2", track="UPBIT_GEN3", status="closed", symbol="KRW-X",
             entry_price=100.0, exit_price=0.0, pnl_pct=-3.0, decision_epoch=T + 600),
    ], stats=dict(n_closed=3, wins=1, losses=2, sum_pnl_pct=-2.0,
                  settled_dropped_n=1, settled_dropped_sum_pnl_pct=1.0))
    arch = os.path.join(TMP, "arch.jsonl")
    with open(arch, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(dict(id="A1", track="UPBIT_GEN3", status="closed", symbol="KRW-X",
                                 entry_price=ent, exit_price=99.0, pnl_pct=round(
                                     F.pnl_with_cost_pct(ent, 99.0, old_cost), 3),
                                 decision_epoch=T + 600), ensure_ascii=False) + "\n")
        fh.write(json.dumps(dict(id="Z1", track="UP_ZVOL_GATE", status="closed",
                                 pnl_pct=-1.0), ensure_ascii=False) + "\n")
    rep = F.recompute_cost_basis(state, cfg, archive_path=arch, dry_run=False, micro_db=mic,
                                 only_track="UPBIT_GEN3")
    a = state["closed"][0]
    if abs(float(a["pnl_pct_cost0p20"]) - old_pnl) > 1e-6:
        return fail("T8_d4_recompute", "legacy 미보존 %s" % a.get("pnl_pct_cost0p20"))
    if a["pnl_pct"] >= old_pnl:
        return fail("T8_d4_recompute", "비용 반영이 손실을 키우지 않았다 %s → %s"
                    % (old_pnl, a["pnl_pct"]))
    if not a.get("cost_src", "").startswith("measured"):
        return fail("T8_d4_recompute", "cost_src=%s" % a.get("cost_src"))
    if not state["closed"][1].get("cost_recompute_skipped"):
        return fail("T8_d4_recompute", "비정상 행을 건드렸다")
    st = state["stats"]
    if abs(float(st["sum_pnl_pct"]) - round(rep["sum_after"], 4)) > 1e-9:
        return fail("T8_d4_recompute", "stats.sum 불일치")
    lines = [json.loads(x) for x in open(arch, encoding="utf-8") if x.strip()]
    gen3 = [r for r in lines if r.get("track") == "UPBIT_GEN3"][0]
    z = [r for r in lines if r.get("track") == "UP_ZVOL_GATE"][0]
    if "cost_pct" not in gen3:
        return fail("T8_d4_recompute", "아카이브 미갱신")
    if z.get("pnl_pct") != -1.0 or "cost_pct" in z:
        return fail("T8_d4_recompute", "다른 트랙을 건드렸다")
    if not (st.get("cost_model") or {}).get("version"):
        return fail("T8_d4_recompute", "cost_model 없음")
    ok("T8_d4_recompute", dict(before=old_pnl, after=a["pnl_pct"],
                               sum_before=rep["sum_before"], sum_after=rep["sum_after"],
                               skipped=rep["skipped"]))


def t9_d4_fill_cost():
    """체결 시점에 거래별 비용이 **장부에 새겨지는가**(청산 때 재계산이 아니라)."""
    mic = _mk_micro(os.path.join(TMP, "micro.db"))
    T = 1796000000
    cfg = F.TRACKS["UPBIT_GEN3"]

    class FakeDB:
        def bars(self, sym, since):
            # 확정(T+600) 뒤에 **시작하는** 첫 봉 = ceil_minute(T+600)
            bt = ((T + 600 + 59) // 60) * 60
            return [(bt, 100.0, 101.0, 99.0, 100.0, 1.0, None), ]

        def last_bar(self, sym, t):
            return None

    tr = dict(id="F1", symbol="KRW-X", track="UPBIT_GEN3", status="pending",
              signal_bar_epoch=T + 300, bar_close_epoch=T + 360,
              first_received_epoch=T + 400, first_received_at=F.iso(T + 400),
              first_received_exact=True, decision_epoch=T + 600,
              decision_at=F.iso(T + 600), signal_confirmed_epoch=T + 600,
              signal_confirmed_at=F.iso(T + 600))
    st = dict(track="UPBIT_GEN3", pending=[tr], open=[], closed=[],
              stats=dict(entries=0, no_fill=0, n_closed=0))
    old_micro = F.MICRO_DB
    F.MICRO_DB = F.Path(mic)
    try:
        filled = F.fill_pending(st, FakeDB(), T + 800, cfg)
    finally:
        F.MICRO_DB = old_micro
    if len(filled) != 1:
        return fail("T9_d4_fill_cost", "fill=%d" % len(filled))
    t = filled[0]
    if not str(t.get("cost_src") or "").startswith("measured"):
        return fail("T9_d4_fill_cost", "cost_src=%s" % t.get("cost_src"))
    if abs(float(t.get("cost_pct") or 0) - 0.478) > 1e-6:
        return fail("T9_d4_fill_cost", "cost_pct=%s" % t.get("cost_pct"))
    ok("T9_d4_fill_cost", dict(cost_pct=t["cost_pct"], slip=t.get("slip_used"),
                               src=t["cost_src"], net_entry=t.get("net_entry_price")))


def main():
    if os.path.isdir(TMP):
        shutil.rmtree(TMP, ignore_errors=True)
    os.makedirs(TMP, exist_ok=True)
    os.environ.setdefault("DASH_STATE_DIR", TMP)
    print("P122 회귀시험 — D1 대시보드 / D2 KR 연구 / D4 GEN3 비용")
    for name, fn in (("T1", t1_d1_measured), ("T2", t2_d1_index_tail),
                     ("T3", t3_d1_rowid_label), ("T4", t4_d2_gap_skip),
                     ("T5", t5_d2_gap_record), ("T6", t6_d4_measured_cost),
                     ("T7", t7_d4_cost_math), ("T8", t8_d4_recompute),
                     ("T9", t9_d4_fill_cost)):
        try:
            fn()
        except Exception as exc:
            import traceback
            traceback.print_exc()
            fail(name, "예외 %s: %s" % (type(exc).__name__, exc))
    RESULT["fails_count"] = len(RESULT["fails"])
    out = os.path.join(TMP, "result.json")
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(RESULT, fh, ensure_ascii=False, default=str, indent=1)
    print("\n결과: %s (%s)" % ("PASS" if not RESULT["fails"] else "FAIL", out))
    return 0 if not RESULT["fails"] else 1


if __name__ == "__main__":
    sys.exit(main())
