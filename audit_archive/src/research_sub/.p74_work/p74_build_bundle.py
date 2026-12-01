#!/usr/bin/env python3
"""P74 백데이터 빌더 — 읽기 전용. research/evaluation_summaries/gpt_74th_bundle_20261123.json 생성.

원본 DB·원장은 mode=ro 로만 읽는다. 산출물은 research/evaluation_summaries/ 와
research/.p74_work/ 에만 쓴다.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
KN = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
WORK = WS / "research/.p74_work"
OUT = WS / "research/evaluation_summaries/gpt_74th_bundle_20261123.json"

LEDGERS = {
    "UPBIT_GEN3": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
    "UP_ZVOL_GATE": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_zvol.json",
    "UPBIT_GEN2": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen2.json",
    "US_GEN16": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
    "US_WAVE_RANK": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json",
    "KR_S16": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json",
    "KR_VCP": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json",
}
HORIZON = {"UPBIT_GEN3": "120m", "UP_ZVOL_GATE": "60m", "UPBIT_GEN2": "-", "US_GEN16": "60m",
           "US_WAVE_RANK": "60m", "KR_S16": "20거래일", "KR_VCP": "20거래일"}


def ro(p: Path):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    c.execute("PRAGMA query_only=ON")
    return c


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def iso_min(t) -> str | None:
    if t is None:
        return None
    return datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def ledger_stats() -> dict:
    out = {}
    for name, rel in LEDGERS.items():
        d = json.loads((WS / rel).read_text(encoding="utf-8"))
        closed = d.get("closed") or []
        real = [c for c in closed if c.get("status") == "closed"]
        pnl = [c["pnl_pct"] for c in real if isinstance(c.get("pnl_pct"), (int, float))]
        st = d.get("stats") or {}
        out[name] = dict(
            horizon=HORIZON[name], path=rel,
            signals=st.get("signals_detected"), entries=st.get("entries"), no_fill=st.get("no_fill"),
            n_closed=st.get("n_closed"), wins=st.get("wins"), losses=st.get("losses"),
            closed_array=len(closed), closed_array_no_fill=len(closed) - len(real),
            open=len([o for o in (d.get("open") or []) if o.get("status") == "open"]),
            pending=len(d.get("pending") or []),
            avg_net_pct=round(statistics.mean(pnl), 4) if pnl else None,
            sum_net_pct=round(sum(pnl), 3) if pnl else None,
            median_net_pct=round(statistics.median(pnl), 4) if pnl else None,
            win_rate_pct=round(sum(1 for v in pnl if v > 0) / len(pnl) * 100, 1) if pnl else None,
            last_run_at=d.get("last_run_at"), run_count=d.get("run_count"),
            cost_pct=d.get("stats", {}).get("cost_pct"),
        )
    return out


def kr_s16_breakdown() -> dict:
    d = json.loads((WS / LEDGERS["KR_S16"]).read_text(encoding="utf-8"))
    sig = d["signals"]
    from collections import Counter
    statuses = Counter(s.get("status") for s in sig)
    by_date = {}
    for s in sig:
        by_date.setdefault(s.get("signal_date"), Counter())[s.get("status")] += 1
    return dict(
        total=len(sig), statuses=statuses, by_signal_date=by_date,
        stats=d.get("stats"),
        identity_gap=dict(
            stats_entries_plus_no_fill=(d["stats"].get("entries", 0) + d["stats"].get("no_fill", 0)),
            total=len(sig),
            unexplained=len(sig) - (d["stats"].get("entries", 0) + d["stats"].get("no_fill", 0)),
            explanation="recovery_backfill 6 + initialization_replay 3 이 '전진 제외 체결'로 어느 집계에도 잡히지 않는다",
        ),
        no_fill_decomposition=dict(
            skipped_slots=statuses.get("skipped_slots", 0),
            pending=statuses.get("pending", 0),
            skipped_duplicate=statuses.get("skipped_duplicate", 0),
            sum=statuses.get("skipped_slots", 0) + statuses.get("pending", 0) + statuses.get("skipped_duplicate", 0),
        ),
        runs_dirs=sorted(p.name for p in (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/runs").iterdir() if p.is_dir()),
        entry_model=d["rule"].get("entry"), exit_model=d["rule"].get("exit"),
    )


def receipts_analysis() -> dict:
    k = ro(KN)
    up = ro(UP_DB)
    us = ro(US_DB)
    rows = k.execute("SELECT prod_id, market, symbol, bar_ts, bar_close_ts, decision_at, status,"
                     " capture_class, staleness_sec, first_received_ts FROM prod_signals").fetchall()
    groups: dict = {}
    for pid, m, sym, bt, bc, dec, st, cls, stale, fr in rows:
        conn, col = (up, "market") if m == "UP" else (us, "symbol") if m == "US" else (None, None)
        rec = None
        if conn is not None:
            r = conn.execute(f"SELECT received_at FROM bar_receipts WHERE {col}=? AND bar_ts=?",
                             (sym, int(bt))).fetchone()
            rec = int(r[0]) if r else None
        g = groups.setdefault((pid, m, st), dict(n=0, stored=0, posthoc=0, lats=[], decisions=[]))
        g["n"] += 1
        if fr is not None:
            g["stored"] += 1
        if rec is not None:
            g["posthoc"] += 1
            g["lats"].append(rec - int(bc))
            g["decisions"].append(int(dec) - rec)
    for g in groups.values():
        g["lat_min_s"] = min(g["lats"]) if g["lats"] else None
        g["lat_median_s"] = int(statistics.median(g["lats"])) if g["lats"] else None
        g["lat_max_s"] = max(g["lats"]) if g["lats"] else None
        g["decision_minus_receipt_min_s"] = min(g["decisions"]) if g["decisions"] else None
        g.pop("lats"), g.pop("decisions")
    totals = dict(
        rows=len(rows), null=sum(1 for r in rows if r[9] is None),
        up=sum(1 for r in rows if r[1] == "UP"), us=sum(1 for r in rows if r[1] == "US"),
        kr=sum(1 for r in rows if r[1] == "KR"),
    )
    up_rec = up.execute("SELECT min(bar_ts), max(bar_ts), count(*) FROM bar_receipts").fetchone()
    us_rec = us.execute("SELECT min(bar_ts), max(bar_ts), count(*) FROM bar_receipts").fetchone()
    k.close(); up.close(); us.close()
    return dict(totals=totals, groups={f"{a}|{b}|{c}": v for (a, b, c), v in groups.items()},
                receipt_window=dict(up=dict(start=iso_min(up_rec[0]), end=iso_min(up_rec[1]), rows=up_rec[2]),
                                    us=dict(start=iso_min(us_rec[0]), end=iso_min(us_rec[1]), rows=us_rec[2])),
                root_cause=dict(
                    code_site="research/production_connected.py:322 _receipts()",
                    query="select bar_ts, received_at from bar_receipts where symbol=? and bar_ts between ? and ?",
                    error="sqlite3.OperationalError: no such column: symbol (upbit_1m.db bar_receipts 컬럼명은 market)",
                    swallowed_by="except Exception: return {}",
                    effect="UP 전 행 first_received_ts=NULL",
                    us_reason="컬럼명은 맞으나 보존창(종목당 약 3,600행·11-21 04:00 KST 이후) 밖 행은 영수증 없음",
                ))


def prod_state() -> dict:
    k = ro(KN)
    out = dict(prod_state={}, prod_runs={}, panel={}, checklist={})
    for m, key, val, at in k.execute("SELECT market,key,value,updated_at FROM prod_state ORDER BY market,key"):
        out["prod_state"].setdefault(m, {})[key] = dict(value=val, at=at)
    for m in ("UP", "KR", "US"):
        rows = k.execute("SELECT at,stage,status,sec,detail_json FROM prod_runs WHERE market=?"
                         " ORDER BY at DESC LIMIT 12", (m,)).fetchall()
        out["prod_runs"][m] = [dict(at=a, stage=s, status=st, sec=sec,
                                    detail=json.loads(dj or "{}")) for a, s, st, sec, dj in rows]
    for m, n, mn, mx in k.execute("SELECT market, count(*), min(bar_ts), max(bar_ts) FROM research_panel GROUP BY market"):
        out["panel"][m] = dict(rows=n, min_bar=iso_min(mn), max_bar=iso_min(mx))
    for ds, m, rule, last, nsig, nev, rh, upd in k.execute("SELECT * FROM ingest_checkpoint"):
        out["checklist"][f"{ds}|{m}|{rule}"] = dict(last_bar_ts=last, last_bar=iso_min(last), n_signal=nsig, updated_at=upd)
    ct = k.execute("SELECT count(*), sum(verdict='rejected') FROM candidate_trials").fetchone()
    out["candidate_trials"] = dict(total=ct[0], rejected=ct[1])
    sr = k.execute("SELECT count(*), sum(status='rejected') FROM strategy_registry").fetchone()
    out["strategy_registry"] = dict(total=sr[0], rejected=sr[1])
    out["shadow_registry_rows"] = k.execute("SELECT count(*) FROM shadow_registry").fetchone()[0]
    out["shadow_evaluations_rows"] = k.execute("SELECT count(*) FROM shadow_evaluations").fetchone()[0]
    out["shadow_signals_rows"] = k.execute("SELECT count(*) FROM shadow_signals").fetchone()[0]
    out["prod_shadow"] = [dict(zip(("prod_id", "market", "rule_id", "status", "registered_at", "stale_max_sec", "fee_pct"), r))
                          for r in k.execute("SELECT prod_id,market,rule_id,status,registered_at,stale_max_sec,fee_pct FROM prod_shadow")]
    k.close()
    # 수집기 최신봉 도달 여부
    kr = ro(KR_DB)
    out["kr_collector"] = dict(
        max_bar=iso_min(kr.execute("SELECT max(ts_utc) FROM candles_1m").fetchone()[0]),
        rows=kr.execute("SELECT count(*) FROM candles_1m").fetchone()[0])
    kr.close()
    return out


def research_horizons() -> dict:
    """P70 연구 원장(2h/6h/24h/72h) — 70차 통합보고서 표를 원문 그대로 옮긴다."""
    return dict(
        source="research/reports/gpt_70th_unified_report_20261123.md §1.4 (V2 인과 진입 재산출)",
        ledger="research/.p70_track_b/p70_multimarket_ledger.db",
        kind="research_replay (134,530 이벤트 · purged 모델 고정 · top-1% 동일비중)",
        rows=[
            dict(cell="UP 2h", n_before=74958, n_after=74659, net_before_pct=-2.156, net_after_pct=-1.965),
            dict(cell="UP 6h", n_before=67531, n_after=67179, net_before_pct=-1.535, net_after_pct=-1.012),
            dict(cell="UP 24h", n_before=44257, n_after=44003, net_before_pct=-2.727, net_after_pct=-2.717),
            dict(cell="KR 2h", n_before=10179, n_after=9950, net_before_pct=-1.933, net_after_pct=-1.642),
            dict(cell="KR 6h", n_before=319, n_after=223, net_before_pct=-3.724, net_after_pct=-3.058),
            dict(cell="KR 24h", n_before=4664, n_after=4532, net_before_pct=-3.087, net_after_pct=-2.982),
            dict(cell="KR 72h", n_before=6179, n_after=6092, net_before_pct=-3.003, net_after_pct=-2.885),
            dict(cell="US 2h", n_before=13097, n_after=12797, net_before_pct=-1.970, net_after_pct=-1.823),
            dict(cell="US 6h", n_before=829, n_after=679, net_before_pct=-7.912, net_after_pct=-7.800),
            dict(cell="US 24h", n_before=18293, n_after=18139, net_before_pct=-7.155, net_after_pct=-7.147),
        ],
        gaps="UP 72h·US 72h 표본 0(라벨 미도래). 70차 보고서 말미 'UP/KR/US 72h 0' 행과 KR 72h 6,092 가 서로 어긋나므로 KR 72h 만 표본이 있다고 읽는 것이 타당(원문 불일치로 기록).",
        live_status="research/.p70_track_b/p70_multimarket_ledger.db status: 2h CONFIRMED 299, 6h/24h/72h 전부 NOT_MATURED",
    )


def p70_live() -> dict:
    """P70 라이브 원장: 수신 증명률·호라이즌별 상태·확정 결과."""
    from urllib.parse import quote
    p = WS / "research/.p70_track_b/p70_multimarket_ledger.db"
    if not p.exists():
        return dict(available=False)
    c = sqlite3.connect("file:" + quote(str(p), safe="/") + "?mode=ro", uri=True)
    pred = c.execute("SELECT count(*), sum(receipt_proven=1) FROM predictions").fetchone()
    per_market = c.execute("SELECT market, count(*) FROM predictions GROUP BY market").fetchall()
    status = c.execute("SELECT horizon, status, count(*) FROM prediction_status GROUP BY 1,2").fetchall()
    outcomes = c.execute("SELECT market, horizon, count(*), round(avg(net_pct),3), sum(net_pct>0),"
                         " round(avg(entry_delay_s),1) FROM outcomes GROUP BY 1,2").fetchall()
    latest = c.execute("SELECT max(decision_ts) FROM predictions").fetchone()[0]
    receipts = c.execute("SELECT count(*) FROM symbol_receipts").fetchone()[0]
    c.close()
    return dict(available=True, path=str(p.relative_to(WS)),
                predictions=dict(total=pred[0], receipt_proven=pred[1], by_market=dict(per_market)),
                symbol_receipts_rows=receipts,
                latest_prediction=iso_min(latest),
                status_by_horizon={f"{h}:{s}": n for h, s, n in status},
                confirmed_outcomes=[dict(market=m, horizon=h, n=n, avg_net_pct=avg, wins=w, avg_entry_delay_s=d)
                                    for m, h, n, avg, w, d in outcomes],
                note="이 러너는 예약 미등록(마지막 예측 16:57). 6h/24h/72h 는 전부 NOT_MATURED.")


def horizon_lab() -> dict:
    out = {}
    for mk, f in (("UP", "horizon_UP_20261120.json"), ("KR", "horizon_KR_20261120.json"), ("US", "horizon_US_20261120.json")):
        d = json.loads((WS / "research/reports" / f).read_text(encoding="utf-8"))
        rows = []
        for h, blk in d.get("horizons", {}).items():
            for name, phases in (blk.get("baselines") or {}).items():
                hold = phases.get("hold") or {}
                rows.append(dict(market=mk, horizon_min=int(h), baseline=name,
                                 hold_n=hold.get("n"), hold_precision=hold.get("precision"),
                                 hold_net_pct=hold.get("net_mean"), hold_win=hold.get("win")))
        out[mk] = dict(generated_at=d.get("generated_at"), universe=d.get("universe"), rows=rows)
    return out


def main() -> int:
    now = datetime.now(KST)
    bundle = dict(
        bundle_version="2026-11-23-74th",
        generated_at=now.isoformat(timespec="seconds"),
        boundary=dict(read_only=True, operating_change=0, scheduled_action_change=0,
                      auto_trade=0, forced_runs=0, db_write=0, strategy_change=0),
        p1_performance_table=ledger_stats(),
        p2_kr_s16=kr_s16_breakdown(),
        p3_receipts=receipts_analysis(),
        p4_ops_state=prod_state(),
        p5_research_horizons=research_horizons(),
        p6_horizon_lab=horizon_lab(),
        p5b_p70_live=p70_live(),
    )
    for name in ("p74_preflight.json", "p74_universe_edge_tests.json", "p74_collector_bench.json",
                 "p74_fresh_symbol_coverage.json", "p74_signal_mismatch_reconcile.json",
                 "p74_live_gen3_history.json"):
        p = WORK / name
        if p.exists():
            bundle.setdefault("p7_work_files", {})[name] = json.loads(p.read_text(encoding="utf-8"))
    OUT.write_text(json.dumps(bundle, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", OUT, round(OUT.stat().st_size / 1024, 1), "KiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
