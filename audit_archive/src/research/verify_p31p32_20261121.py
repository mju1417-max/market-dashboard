#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p31p32_20261121.py — 31차 P0-1~3·P1-4~7 + 32차 P0-1~4 회귀 검증.

각 검사는 실제 산출물(JSON·SQLite·코드 경로)을 읽어 PASS/FAIL 을 낸다.
실패는 숨기지 않는다 — 결과는 `research/test_results/verify_p31p32_20261121.json`.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

RESULTS = []


def check(name, fn):
    try:
        ok, detail = fn()
    except Exception as exc:                      # 검사 자체가 깨지면 FAIL 로 남긴다
        ok, detail = False, "%s: %s" % (type(exc).__name__, str(exc)[:300])
    RESULTS.append(dict(name=name, pass_=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + " — " + str(detail)[:180])


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


# ───────────────────────────── P0-1 유니버스 인과성
def t_universe_clamped():
    import research_universe as RU
    doc = RU.build_universe("US", n=20)
    db_max = doc["selection_window"]["end_epoch"]
    ok = (doc["cutoff_epoch"] <= db_max) and doc["cutoff_label_epoch"] >= doc["cutoff_epoch"]
    ok = ok and (doc["selection_window"]["end_epoch"] <= doc["cutoff_epoch"])
    return ok, dict(cutoff=doc["cutoff_kst"], label=doc["cutoff_label_kst"],
                    source=doc["cutoff_source"], selection=doc["selection_window"])


def t_predev_windows():
    d = load(RES / "reports/p0_universe_causality_20261121.json")
    rows, ok = {}, True
    for m, v in d["markets"].items():
        pre = v["predev"]
        facts = v["facts"]
        end = (pre["selection_window"] or {}).get("end_epoch")
        if end is not None:
            ok = ok and end <= facts["pre_dev_cutoff_epoch"]
        ok = ok and pre["n"] == 150 and len(pre["hash"]) == 16
        rows[m] = dict(predev_cutoff=pre["cutoff_kst"], sel_end=pre["selection_window"],
                       source=pre["source"], hash=pre["hash"],
                       lookahead_post_share=v["lookahead"]["dev_turnover_share"]["selected_150"])
    return ok, rows


def t_universe_bias_documented():
    d = load(RES / "reports/p0_universe_causality_20261121.json")
    shares = {m: v["lookahead"]["dev_turnover_share"]["selected_150"] for m, v in d["markets"].items()}
    ok = all(s is not None and s > 0.5 for s in shares.values())
    return ok, dict(post_dev_turnover_share=shares,
                    us_cutoff_future_sec=d["markets"]["US"]["facts"]["cutoff_future_sec"])


# ───────────────────────────── P0-2 DEV/VAL/HOLD
def _cells():
    out = {}
    for m in ("UP", "KR", "US"):
        d = load(RES / f"reports/horizon_predev_{m}_20261121.json")
        for H, r in d["horizons"].items():
            out[f"{m}_H{H}"] = r
    d = load(RES / "reports/horizon_olduni_gated_UP_20261121.json")
    for H, r in d["horizons"].items():
        out[f"UP_OLD_H{H}"] = r
    return out


def t_val_hold_gate():
    bad, rows = [], {}
    for k, r in _cells().items():
        g = r["grid"]
        hold = set(g.get("hold_evaluated_ids") or [])
        val = set(g.get("val_pass_ids") or [])
        n_cand = len(g.get("candidates") or [])
        okc = hold <= val
        okc = okc and (len(val) + len(g.get("hold_skipped_val_failed_ids") or []) == n_cand)
        rows[k] = dict(candidates=n_cand, val=len(val), hold=len(hold),
                       skipped=g.get("hold_skipped_val_failed_ids") or [],
                       passed_hold=g["passed_hold"], gate_ok=bool(okc))
        if not okc:
            bad.append(k)
    return (not bad), dict(cells=rows, violations=bad)


def t_bug_before_after():
    old = load(RES / "reports/horizon_UP_20261120.json")["horizons"]["30"]["grid"]
    new = load(RES / "reports/horizon_olduni_gated_UP_20261121.json")["horizons"]["30"]["grid"]
    ok = (old["passed_val"] == 0 and old["passed_hold"] == 3
          and new["passed_val"] == 0 and new["passed_hold"] == 0)
    return ok, dict(before=dict(passed_val=old["passed_val"], passed_hold=old["passed_hold"]),
                    after=dict(passed_val=new["passed_val"], passed_hold=new["passed_hold"],
                               skipped=new["hold_skipped_val_failed_ids"]))


def t_freeze_artifacts():
    jdir = RES / "reports/freeze"
    files = sorted(jdir.glob("freeze_*_20261121.json"))
    rows, ok = {}, len(files) == 9
    cells = _cells()
    for f in files:
        d = load(f)
        rows[f.name] = dict(hash=d["freeze_hash"], at=d["frozen_at"], n=len(d["candidates"]))
        key = f.name.replace("freeze_", "").replace("_20261121.json", "")
        m, H = key.split("_H")
        if m == "UP" and f"UP_H{H}" in cells:
            ok = ok and cells[f"UP_H{H}"]["grid"]["freeze"]["hash"] == d["freeze_hash"]
    return ok, dict(files=len(files), cells=rows)


def t_split_frozen():
    rows, ok = {}, True
    for m in ("UP", "KR", "US"):
        d = load(RES / f"reports/horizon_predev_{m}_20261121.json")
        r = next(iter(d["horizons"].values()))
        ok = ok and (r["days"].get("missing") == []) and d["data_frame"]["split_fixed"]
        rows[m] = r["days"]
    return ok, rows


# ───────────────────────────── P0-3 Shadow 시각
SIX = ("bar_close_at", "collector_received_at", "feature_ready_at",
       "decision_at", "entry_available_ts", "event_at")


def t_shadow_schema():
    db = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    cols = {r[1] for r in c.execute("PRAGMA table_info(prod_signals)")}
    n_all, n_cls, n_lat = c.execute(
        "select count(*), sum(capture_class is not null), sum(latency_source_json is not null) "
        "from prod_signals").fetchone()
    tabs = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
    n_late = c.execute("select count(*) from prod_late_observations").fetchone()[0]
    samples = c.execute("select capture_class, count(*) from prod_signals group by 1").fetchall()
    c.close()
    ok = all(k in cols for k in SIX) and n_cls == n_all and n_lat == n_all
    ok = ok and "prod_late_observations" in tabs and n_late >= 35
    return ok, dict(columns=sorted(c for c in SIX if c in cols), rows=n_all, classified=n_cls,
                    latency_source=n_lat, late_ledger=n_late, classes=samples)


def t_classifier():
    import production_connected as PC
    now = 100000
    cases = {
        "prospective": (PC.classify_signal("UP", 99940, 100000, 100120, None, 99000,
                                           {"state": "open"}, "signal"), "prospective_early_capture"),
        "late": (PC.classify_signal("US", 99000, 99060, 100120, 420, 98000,
                                    {"state": "source_direct"}, "expired"), "late_observation"),
        "catch_up": (PC.classify_signal("UP", 98000, 98060, 98000, None, 99000,
                                        {"state": "open"}, "signal"), "catch_up_window"),
        "gate_unknown": (PC.classify_signal("US", 99940, 100000, 100120, 420, 99000,
                                            {"state": "unknown", "reason": "x"}, "signal"),
                         "blocked_by_cutoff_gate"),
        "gate_pause": (PC.classify_signal("KR", 99940, 100000, 100120, None, 99000,
                                          {"state": "pause", "reason": "lag"}, "signal"),
                       "blocked_by_cutoff_gate"),
    }
    bad = {k: v[0] for k, v in cases.items() if v[0][0] != v[1]}
    return (not bad), dict(cases={k: v[0] for k, v in cases.items()}, violations=bad)


def t_first_received_semantics():
    db = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n_bad = c.execute("select count(*) from prod_signals where capture_class is not null "
                      "and first_received_ts is not null "
                      "and first_received_ts = coalesce(decision_at,-1)").fetchone()[0]
    n = c.execute("select count(*) from prod_signals where scan_at is not null").fetchone()[0]
    tot = c.execute("select count(*) from prod_signals").fetchone()[0]
    c.close()
    return (n_bad == 0 and n == tot), dict(legacy_scan_in_first_received=n_bad, scan_at_rows=n, rows=tot)


# ───────────────────────────── P1-4 / P1-5 / P1-6 / P1-7
def t_h60_compare():
    d = load(RES / "reports/p1_analysis_20261121.json")["up_h60"]
    r = d["rules"]
    ok = all(set(v) == {"dev", "val", "hold"} for v in r.values())
    ok = ok and d["panel"]["rows"] > 0 and d["bootstrap"]["diff_frozen_minus_zvol"] is not None
    return ok, dict(frozen_hold=r["FROZEN_PREDEV_H60_TOP"]["hold"],
                    zvol_hold=r["ZVOL2.5"]["hold"],
                    prev_hero_hold=r["PREV30_H60_HERO"]["hold"],
                    diff=d["bootstrap"]["diff_frozen_minus_zvol"],
                    fee=d["fee_roundtrip_pct"])


def t_kr_cost():
    d = load(RES / "reports/p1_analysis_20261121.json")["kr_cost"]
    s = sum(d["current_components_pct"].values())
    ok = abs(s - d["fee_roundtrip_pct"]) < 1e-6
    ok = ok and sum(d["alternative_components_pct"].values()) < d["fee_roundtrip_pct"]
    sample = d["horizons"]["60"]["rules"]["ACCEL"]["hold"]
    ok = ok and sample.get("gross_mean_pct") is not None and sample.get("mfe_mean_pct") is not None
    return ok, dict(current_sum=round(s, 4), fee=d["fee_roundtrip_pct"],
                    alt_sum=round(sum(d["alternative_components_pct"].values()), 4),
                    accel_hold=sample)


def t_us_gate():
    d = load(RES / "reports/p1_analysis_20261121.json")["us_stale"]
    fr = load(RES / "stale_gate_freeze_20261120.json")
    import production_connected as PC
    ok = d["stale_max_sec"] == 420 and fr["values"] == {"US": 420}
    ok = ok and PC.STALE_MAX_SEC["US"] == 420 and PC.STALE_HASH == fr["hash"] if "hash" in fr else ok
    return ok, dict(frozen=fr.get("values"), code=PC.STALE_MAX_SEC, code_hash=PC.STALE_HASH,
                    file_hash=fr.get("hash"),
                    expired=d["shadow_signal_staleness_sec"],
                    freshness_lag=d.get("receipt_freshness_lag_sec"),
                    cycle=d.get("cycle_estimate"))


def t_multiple_testing():
    d = load(RES / "reports/p1_analysis_20261121.json")["multiple_testing"]
    f = d["family"]
    ok = (f["total"] == 675 and abs(f["alpha_per_cell"] - 7.407407e-05) < 1e-9
          and f["pooled_family"] == 6075 and len(d["post_hoc_procedure"]) == 5)
    oos = d["oos"]
    ok = ok and all(v["rows"] > 0 for v in oos.values())
    return ok, dict(family=f, oos={k: dict(rows=v["rows"], events=v["events"],
                                           rules={n: dict(n=x.get("n"), tp=x.get("tp"),
                                                          net=x.get("net_mean"))
                                                  for n, x in v["rules"].items()})
                                  for k, v in oos.items()})


# ───────────────────────────── 32차
def t_p32_ledger():
    d = load(RES / "evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json")
    need = ("signal_id", "registration_at", "bar_close_at", "collector_received_at", "decision_at",
            "entry_available_at", "staleness_sec", "event_at", "result", "capture_class")
    ok = d["n_signals"] == 27 and all(k in d["rows"][0] for k in need)
    ok = ok and d["counts"]["prospective_early_capture"] == 0 and d["prospective_tp"] == 0
    ok = ok and all(r["stale_max_sec"] == 420 for r in d["rows"])
    return ok, dict(n=d["n_signals"], counts=d["counts"], prospective_tp=d["prospective_tp"],
                    comparison=d["comparison"]["difference"])


def t_p32_exact_match_flag():
    import collab_ledger as CL
    status = dict(markets={}, forward_tracks=[
        dict(track="A", market="upbit", signals=10, closed=5),
        dict(track="B", market="us", signals=4, closed=2)])
    status["markets"] = {"upbit": dict(label="업비트", forward_tracks=[dict(signals=10, closed=5)]),
                         "us": dict(label="미국", forward_tracks=[dict(signals=4, closed=2)]),
                         "kr": dict(label="한국", forward_tracks=[])}
    res = dict(generated_at="2026-11-21T04:00:00+09:00", markets={
        "upbit": dict(forward_signals_observed=10, forward_closed=4),
        "kr": dict(forward_signals_observed=0, forward_closed=0),
        "us": dict(forward_signals_observed=4, forward_closed=2)},
        consistency=dict(forward_signals_sum=14, forward_closed_sum=6,
                         research_shadow_prospective_sum=0, forward_by_market={}))
    doc = CL.build_latest(status, res)
    t = doc["totals"]
    ok = (t["forward_research_consistent"] is True and t["forward_totals_exact_match"] is False
          and t["consistency_mode"] == "signal_exact_closed_snapshot_skew"
          and t["forward_research_delta"]["closed"] == 1)
    # 일치하는 경우
    res2 = dict(res)
    res2["markets"] = {k: dict(v) for k, v in res["markets"].items()}
    res2["markets"]["upbit"]["forward_closed"] = 5
    res2["consistency"] = dict(res["consistency"], forward_closed_sum=7)
    doc2 = CL.build_latest(status, res2)
    ok = ok and doc2["totals"]["forward_totals_exact_match"] is True
    ok = ok and doc2["totals"]["consistency_mode"] == "exact"
    return ok, dict(skew=dict(signals=t["forward_research_consistent"],
                              exact=t["forward_totals_exact_match"], mode=t["consistency_mode"]),
                    exact_case=dict(exact=doc2["totals"]["forward_totals_exact_match"],
                                    mode=doc2["totals"]["consistency_mode"]))


def t_monitor_consistency():
    d = load(RES / "monitor_research_20261120.json")
    cons = d["consistency"]
    ok = ("forward_closed_equals_tracks" in cons and cons["forward_closed_equals_tracks"] is True
          and cons["forward_closed_sum"] == cons["tracks_closed_sum"])
    return ok, dict(closed=cons["forward_closed_sum"], tracks=cons["tracks_closed_sum"],
                    equal=cons["forward_closed_equals_tracks"])


def _mini_ledger(path):
    c = sqlite3.connect(path)
    c.executescript("""
    CREATE TABLE prod_shadow(prod_id TEXT PRIMARY KEY, market TEXT, rule_id TEXT, status TEXT,
      registered_at TEXT, shadow_start_ts INTEGER, data_cutoff_ts INTEGER, stale_max_sec INTEGER);
    CREATE TABLE prod_signals(prod_id TEXT, market TEXT, symbol TEXT, bar_ts INTEGER,
      bar_close_ts INTEGER, first_received_ts INTEGER, analysis_available_ts INTEGER,
      entry_available_ts INTEGER, decision_at INTEGER, staleness_sec INTEGER, status TEXT,
      ref_price REAL, entry_price REAL, tp_price REAL, feats_json TEXT, budget_day TEXT,
      source TEXT, recorded_at TEXT, lab INTEGER, code TEXT, net_pct REAL, fwd_max_pct REAL,
      event_ts INTEGER, event_offset_sec INTEGER, event_vs_decision_sec INTEGER,
      event_vs_entry_sec INTEGER, price_gain_err_pct REAL, censored INTEGER DEFAULT 0,
      settled_at TEXT, capture_class TEXT, collector_received_at INTEGER, bar_close_at INTEGER,
      event_at INTEGER, scan_at INTEGER, latency_source_json TEXT, late_reason TEXT, gate_state TEXT);
    """)
    c.execute("insert into prod_shadow values('P1','US','R1','shadow','2026-11-20T22:00:00+09:00',0,NULL,420)")
    rows = [
        ("P1", "US", "AAA", 1000, 1060, None, 1100, 1120, 1100, 40, "signal", 1, 1, 1.05, "{}", "d", "live", "t",
         1, "tp", 3.0, 5.0, 1120, 1, -20, 0, 0.1, 0, "t", "prospective_early_capture", None, 1060, 1120, 1100, "{}", None, "open"),
        ("P1", "US", "BBB", 2000, 2060, 3000, 3000, 2080, 3000, 940, "expired", 1, 1, 1.05, "{}", "d", "live", "t",
         1, "sl", -3.0, 2.0, 2060, 1, 900, 900, 2.0, 0, "t", "late_observation", 3000, 2060, 2060, 3000, "{}", "x", "open"),
        ("P1", "US", "CCC", 4000, 4060, None, 5000, 4080, 5000, 940, "signal", 1, 1, 1.05, "{}", "d", "live", "t",
         None, None, None, None, None, None, None, None, None, 0, None, "blocked_by_cutoff_gate", None, 4060, None, 5000, "{}", "gate", "unknown"),
        ("P1", "US", "DDD", 6000, 6060, None, 7000, 6080, 7000, 940, "signal", 1, 1, 1.05, "{}", "d", "live", "t",
         0, "sl", -3.0, 1.0, None, None, None, None, 4.0, 0, "t", "catch_up_window", None, 6060, None, 7000, "{}", "reg", "open"),
    ]
    c.executemany("insert into prod_signals (prod_id,market,symbol,bar_ts,bar_close_ts,first_received_ts,"
                  "analysis_available_ts,entry_available_ts,decision_at,staleness_sec,status,ref_price,"
                  "entry_price,tp_price,feats_json,budget_day,source,recorded_at,lab,code,net_pct,"
                  "fwd_max_pct,event_ts,event_offset_sec,event_vs_decision_sec,event_vs_entry_sec,"
                  "price_gain_err_pct,censored,settled_at,capture_class,collector_received_at,"
                  "bar_close_at,event_at,scan_at,latency_source_json,late_reason,gate_state) "
                  "values (" + ",".join(["?"] * 37) + ")", rows)
    c.commit()
    c.close()


def t_monitor_prospective_rule():
    import monitor_research_20261120 as MR
    tmp = Path(tempfile.mkdtemp()) / "mini.db"
    _mini_ledger(tmp)
    old = MR.UP_LEDGER
    MR.UP_LEDGER = tmp
    try:
        blk = MR.shadow_block("us")
    finally:
        MR.UP_LEDGER = old
    ok = (blk["signals_recorded"] == 4 and blk["signals_prospective"] == 1
          and blk["signals_late_observation"] == 1 and blk["signals_catch_up_window"] == 1
          and blk["signals_blocked_by_cutoff_gate"] == 1
          and blk["labelled"] == 1 and blk["tp"] == 1)
    return ok, dict(recorded=blk["signals_recorded"], prospective=blk["signals_prospective"],
                    late=blk["signals_late_observation"], catch=blk["signals_catch_up_window"],
                    blocked=blk["signals_blocked_by_cutoff_gate"], labelled=blk["labelled"],
                    tp=blk["tp"], status=blk["status"])


def t_gate_unknown_blocks():
    """cutoff_gate=unknown 상태에서는 신호가 정상 prospective 로 세어지지 않는다(32차 P0-4)."""
    import monitor_research_20261120 as MR
    import production_connected as PC
    cls, why = PC.classify_signal("US", 99940, 100000, 100120, 420, 99000,
                                  {"state": "unknown", "reason": "manifest_missing"}, "signal")
    tmp = Path(tempfile.mkdtemp()) / "mini.db"
    _mini_ledger(tmp)
    c = sqlite3.connect(tmp)
    c.execute("update prod_signals set capture_class='blocked_by_cutoff_gate', gate_state='unknown' "
              "where symbol='AAA'")
    c.commit(); c.close()
    old = MR.UP_LEDGER
    MR.UP_LEDGER = tmp
    try:
        blk = MR.shadow_block("us")
    finally:
        MR.UP_LEDGER = old
    ok = (cls == "blocked_by_cutoff_gate" and blk["signals_prospective"] == 0
          and blk["signals_blocked_by_cutoff_gate"] == 2)
    return ok, dict(classifier=cls, prospective=blk["signals_prospective"],
                    blocked=blk["signals_blocked_by_cutoff_gate"], why=why)


def t_receipts_live():
    hits, ok = {}, True
    for lab, p in (("upbit", "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"),
                   ("kr", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"),
                   ("us", "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")):
        c = sqlite3.connect(f"file:{WS / p}?mode=ro", uri=True, timeout=10)
        try:
            n = c.execute("select count(*) from bar_receipts").fetchone()[0]
        except sqlite3.Error:
            n = None
        c.close()
        hits[lab] = n
        if n is None:
            ok = False
    # 계측 코드가 3개 수집기 모두에 실제로 들어갔는지(코드 경로 검사)
    for rel in ("scheduled-actions/📈-업비트-모의투자-분석/check.sh",
                "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
                "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh"):
        src = (WS / rel).read_text(encoding="utf-8")
        ok = ok and ("def record_receipts(" in src) and ("record_receipts(conn, rows" in src) \
            and ("CREATE TABLE IF NOT EXISTS bar_receipts" in src)
    hits["code_hooked_all_collectors"] = ok
    return ok, hits


def main():
    check("P0-1.유니버스_컷오프_클램프", t_universe_clamped)
    check("P0-1.preDEV_동결_유니버스", t_predev_windows)
    check("P0-1.선택편향_계량", t_universe_bias_documented)
    check("P0-2.VAL→HOLD_게이트", t_val_hold_gate)
    check("P0-2.버그_전후_수치", t_bug_before_after)
    check("P0-2.동결_산출물", t_freeze_artifacts)
    check("P0-2.분할_날짜_고정", t_split_frozen)
    check("P0-3.Shadow_6시각_스키마", t_shadow_schema)
    check("P0-3.capture_class_분류기", t_classifier)
    check("P0-3.first_received_의미_정정", t_first_received_semantics)
    check("P1-4.H60_1대1_비교", t_h60_compare)
    check("P1-5.KR_비용_분해", t_kr_cost)
    check("P1-6.US_stale_게이트_유지", t_us_gate)
    check("P1-7.675_family_OOS", t_multiple_testing)
    check("P32-1.US_27건_원장", t_p32_ledger)
    check("P32-3.총계_완전일치_분리", t_p32_exact_match_flag)
    check("P32-3.monitor_합계_일치", t_monitor_consistency)
    check("P32-4.unknown_게이트_격리", t_gate_unknown_blocks)
    check("P0-3.prospective_등급_집계", t_monitor_prospective_rule)
    check("P0-3.수집기_봉별_수신_계측", t_receipts_live)
    n_pass = sum(1 for r in RESULTS if r["pass_"])
    out = dict(generated_at=dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               total=len(RESULTS), passed=n_pass, failed=len(RESULTS) - n_pass, results=RESULTS)
    p = RES / "test_results/verify_p31p32_20261121.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("\n%d/%d PASS — saved %s" % (n_pass, len(RESULTS), p))
    return 0 if n_pass == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
